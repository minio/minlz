// Copyright 2026 MinIO Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"bufio"
	"bytes"
	"cmp"
	"encoding/binary"
	"encoding/csv"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/bits"
	"os"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/minio/minlz"
	"github.com/minio/minlz/cmd/internal/filepathx"
	"github.com/minio/minlz/internal/reference"
)

// Chunk types (redeclared from minlz package; spec-stable).
const (
	chunkLegacy        = 0x00
	chunkUncompressed  = 0x01
	chunkMinLZ         = 0x02
	chunkMinLZCompCRC  = 0x03
	chunkMinLZSIMD     = 0x10
	chunkEOF           = 0x20
	chunkDict          = 0x21
	chunkDictID        = 0x22
	chunkIndex         = 0x40
	chunkIndexDict     = 0x41
	chunkSearchInfo    = 0x44
	chunkSearchTable   = 0x45
	chunkPadding       = 0xfe
	chunkStreamID      = 0xff
	chunkUserSkipLo    = 0x80
	chunkUserSkipHi    = 0xbf
	chunkUserNoSkipLo  = 0xc0
	chunkUserNoSkipHi  = 0xfd
	maxNonSkippableChk = 0x3f
)

const (
	minCopy2Offset = 64
	minCopy3Offset = 65536
	maxBlockLog    = 23

	numHistBuckets = 25
)

// Op type indices.
const (
	opLiteral = iota
	opRepeat
	opCopy1
	opCopy2
	opCopy2F
	opCopy3
	opCopy3F
	opFusedLit
	opMatch  // SIMD match with a new offset.
	opEntry  // Phrase of a phrase book.
	opEntryF // Phrase with fused literals, in MinLZ blocks.
	numOpTypes
)

var opNames = [numOpTypes]string{"Literal", "Repeat", "Copy1", "Copy2", "Copy2-F", "Copy3", "Copy3-F", "FusedLit", "Match", "Phrase", "Phrase-F"}

// hasOffset reports whether operations of type op copy from an offset.
func hasOffset(op int) bool {
	return op != opLiteral && op != opFusedLit && op != opEntry && op != opEntryF
}

var (
	simdStreamNames = [...]string{"tokens", "literal lengths", "offset symbols", "escapes", "offset bits", "literals"}
	// Records of blocks with a dictionary may select a dictionary table instead (SPEC_DICT.md 2.3).
	simdModeNames  = [...]string{"stored", "current", "code lengths", "class lengths", "delta lengths", "dictionary"}
	blockTypeNames = [...]string{"MinLZ", "SIMD", "SIMD with dictionary", "MinLZ with dictionary",
		"SIMD with dictionary and phrase book", "MinLZ with dictionary and phrase book"}
)

const (
	modeDict = 5 // simdModeNames index of dictionary tables.
	// tableStreams is the number of streams that dictionary tables have: all but the offset bits (SPEC_DICT.md 1.3).
	tableStreams = 5
	// tableCols are the ways a record of those streams stores them: stored, with the current table,
	// with a table of the block's own, or with dictionary table 0-3.
	tableCols = 3 + 4
	// maxStatsDicts is the most dictionaries of a file that get stats of their own, which bounds their memory.
	maxStatsDicts = 64
	// topEntries is the number of most used entries of a phrase book that are listed.
	topEntries = 10
)

func opTypeName(i int) string {
	if i < 0 || i >= numOpTypes {
		return "?"
	}
	return opNames[i]
}

// opStats accumulates statistics for a single op type within a block (or aggregated).
type opStats struct {
	Count          uint64                 `json:"count"`
	OutBytes       uint64                 `json:"outBytes"`
	HeaderBytes    uint64                 `json:"headerBytes"`
	FusedLitBytes  uint64                 `json:"fusedLitBytes,omitempty"`
	FusedOpCount   uint64                 `json:"fusedOpCount,omitempty"`
	MinLen         uint32                 `json:"minLen,omitempty"`
	MaxLen         uint32                 `json:"maxLen,omitempty"`
	SumLen         uint64                 `json:"sumLen,omitempty"`
	MinOff         uint32                 `json:"minOff,omitempty"`
	MaxOff         uint32                 `json:"maxOff,omitempty"`
	SumOff         uint64                 `json:"sumOff,omitempty"`
	LenHist        [numHistBuckets]uint64 `json:"lenHist"`
	OffHist        [numHistBuckets]uint64 `json:"offHist,omitempty"`
	HeaderSizeHist [8]uint64              `json:"headerSizeHist"`
	FusedLenHist   [5]uint64              `json:"fusedLenHist,omitempty"`
}

func (s *opStats) addLen(v uint32) {
	if s.MinLen == 0 || v < s.MinLen {
		s.MinLen = v
	}
	if v > s.MaxLen {
		s.MaxLen = v
	}
	s.SumLen += uint64(v)
	s.LenHist[bucket(v)]++
}

func (s *opStats) addOff(v uint32) {
	if s.MinOff == 0 || v < s.MinOff {
		s.MinOff = v
	}
	if v > s.MaxOff {
		s.MaxOff = v
	}
	s.SumOff += uint64(v)
	s.OffHist[bucket(v)]++
}

func (s *opStats) merge(o *opStats) {
	if o.Count == 0 {
		return
	}
	if s.MinLen == 0 || (o.MinLen > 0 && o.MinLen < s.MinLen) {
		s.MinLen = o.MinLen
	}
	if o.MaxLen > s.MaxLen {
		s.MaxLen = o.MaxLen
	}
	if s.MinOff == 0 || (o.MinOff > 0 && o.MinOff < s.MinOff) {
		s.MinOff = o.MinOff
	}
	if o.MaxOff > s.MaxOff {
		s.MaxOff = o.MaxOff
	}
	s.Count += o.Count
	s.OutBytes += o.OutBytes
	s.HeaderBytes += o.HeaderBytes
	s.FusedLitBytes += o.FusedLitBytes
	s.FusedOpCount += o.FusedOpCount
	s.SumLen += o.SumLen
	s.SumOff += o.SumOff
	for i := range s.LenHist {
		s.LenHist[i] += o.LenHist[i]
	}
	for i := range s.OffHist {
		s.OffHist[i] += o.OffHist[i]
	}
	for i := range s.HeaderSizeHist {
		s.HeaderSizeHist[i] += o.HeaderSizeHist[i]
	}
	for i := range s.FusedLenHist {
		s.FusedLenHist[i] += o.FusedLenHist[i]
	}
}

// blockStats holds the result of analyzing one block.
type blockStats struct {
	Index         int                 `json:"index"`
	ChunkType     uint8               `json:"chunkType"`
	CompSize      int                 `json:"compSize"`
	UncompSize    int                 `json:"uncompSize"`
	Ops           [numOpTypes]opStats `json:"ops"`
	RepeatPrev    [numOpTypes]uint64  `json:"repeatPrev"`
	LongestCopy   uint32              `json:"longestCopy"`
	LongestLitRun uint32              `json:"longestLitRun"`
	SIMDSize      int                 `json:"simdSize,omitempty"` // SIMD block size without chunk framing.
}

// simdStats holds the contents of SIMD blocks, which entropy code their operations in separate streams.
type simdStats struct {
	Blocks          uint64
	BlockBytes      uint64
	Chunks          uint64
	DeltaChunks     uint64
	NoOverlapChunks uint64
	Operations      uint64
	NoMatch         uint64
	Streams         [len(simdStreamNames)]simdStreamStats
}

type simdStreamStats struct {
	Entries, Values, Data, Table uint64
	Modes                        [len(simdModeNames)]uint64
}

func (s *simdStreamStats) bitsPerValue() float64 {
	if s.Values == 0 {
		return 0
	}
	return float64(8*(s.Data+s.Table)) / float64(s.Values)
}

// otherBytes returns the bytes of headers and entry records.
func (s *simdStats) otherBytes() uint64 {
	n := s.BlockBytes
	for _, st := range s.Streams {
		n -= st.Data + st.Table
	}
	return n
}

func (s *simdStats) merge(o *simdStats) {
	s.Blocks += o.Blocks
	s.BlockBytes += o.BlockBytes
	s.Chunks += o.Chunks
	s.DeltaChunks += o.DeltaChunks
	s.NoOverlapChunks += o.NoOverlapChunks
	s.Operations += o.Operations
	s.NoMatch += o.NoMatch
	for i := range s.Streams {
		a, b := &s.Streams[i], &o.Streams[i]
		a.Entries += b.Entries
		a.Values += b.Values
		a.Data += b.Data
		a.Table += b.Table
		for m := range a.Modes {
			a.Modes[m] += b.Modes[m]
		}
	}
}

func (b *blockStats) totalOps() uint64 {
	var n uint64
	for i := range b.Ops {
		if i == opFusedLit {
			continue
		}
		n += b.Ops[i].Count
	}
	return n
}

// out returns the output of the block, by its operations.
func (b *blockStats) out() (n uint64) {
	for i := range b.Ops {
		n += b.Ops[i].OutBytes
	}
	return n
}

// typeStats counts the blocks of a block type.
type typeStats struct {
	Blocks, Out, Comp uint64
}

// statsDict is a dictionary that blocks of a file use.
type statsDict struct {
	d       *minlz.Dict
	ref     *reference.Dict
	entries [][]byte // the phrase book, nil without one
	base    int      // the content size
	repeat  int      // the repeat offset that blocks start with
	rep     *dictReport
}

// dictReport holds the stats of a dictionary of a file.
type dictReport struct {
	ID              uint64
	Info            minlz.DictInfo
	Size            int    // stored
	Included, Named uint64 // the 0x21 and 0x22 chunks that give it
	Given           bool   // given with -dict for a block
	// Types counts the blocks of the streams with the dictionary, or the block given it, by type.
	Types [len(blockTypeNames)]typeStats
	// The output of the blocks of types 2-5, which use it, by source. Content is the part of Matches from the content.
	Literals, Matches, Content, Entries uint64
	Covered                             []uint64 // the content bytes that matches copy from, one bit per byte
	// Reach counts the matches from the content by how many bytes before its end they start.
	Reach  [numHistBuckets]uint64
	Uses   []uint64 // the uses of each entry
	Beyond uint64   // uses of entry numbers at or above the count, which copy nothing
	// Tables counts the records of SIMD blocks of each stream but the offset bits, by how they store it.
	Tables  [tableStreams][tableCols]uint64
	entries [][]byte
}

// dictBlock holds what a block of type 2-5 takes from its dictionary.
type dictBlock struct {
	content uint64   // bytes output by matches from the content
	covered []uint64 // as dictReport.Covered, nil until a match copies from the content
	reach   [numHistBuckets]uint64
	uses    []uint16 // the numbers of the entries used below the count
	beyond  uint64
	tables  [tableStreams][tableCols]uint64
}

// copied records a match at pos of the block, of length bytes from offset, after a content of base bytes.
func (b *dictBlock) copied(base, pos, length, offset int) {
	n := min(length, offset-pos)
	if b.covered == nil {
		b.covered = make([]uint64, (base+63)/64)
	}
	for lo, hi := base+pos-offset, base+pos-offset+n; lo < hi; {
		k := min(64-lo%64, hi-lo)
		b.covered[lo/64] |= ^uint64(0) >> (64 - k) << (lo % 64)
		lo += k
	}
	b.content += uint64(n)
	b.reach[bucket(uint32(offset-pos))]++
}

// entry records the use of entry num of a phrase book of count entries.
func (b *dictBlock) entry(num, count int) {
	if num < count {
		b.uses = append(b.uses, uint16(num))
	} else {
		b.beyond++
	}
}

// streamStats holds chunk-level statistics for a .mz stream.
type streamStats struct {
	ChunkCount     [256]uint64            `json:"chunkCount"`
	ChunkBytes     [256]uint64            `json:"chunkBytes"`
	DeclaredMaxBlk int                    `json:"declaredMaxBlk"`
	StreamIDCount  int                    `json:"streamIDCount"`
	DictStreams    int                    `json:"dictStreams"`
	CrcMode02      uint64                 `json:"crcMode02"`
	CrcMode03      uint64                 `json:"crcMode03"`
	BlockSizeHist  [numHistBuckets]uint64 `json:"blockSizeHist"`
	UncompSizeHist [numHistBuckets]uint64 `json:"uncompSizeHist"`
	RatioBuckets   [11]uint64             `json:"ratioBuckets"`
	LegacyBlocks   uint64                 `json:"legacyBlocks"`
	UncompBlocks   uint64                 `json:"uncompBlocks"`
	MinlzBlocks    uint64                 `json:"minlzBlocks"`
	SimdBlocks     uint64                 `json:"simdBlocks"`
}

// fileReport is the per-file result.
type fileReport struct {
	Name             string              `json:"name"`
	InputSize        int64               `json:"inputSize"`
	Format           string              `json:"format"`
	Elapsed          string              `json:"elapsed"`
	Stream           streamStats         `json:"stream"`
	OpTotals         [numOpTypes]opStats `json:"opTotals"`
	Blocks           []blockStats        `json:"blocks,omitempty"`
	TotalOps         uint64              `json:"totalOps"`
	TotalOut         uint64              `json:"totalOut"`
	TotalEnc         uint64              `json:"totalEnc"`
	TotalLitBytes    uint64              `json:"totalLitBytes"`
	TotalCopyBytes   uint64              `json:"totalCopyBytes"`
	TotalRepeatBytes uint64              `json:"totalRepeatBytes"`
	LongestCopy      uint32              `json:"longestCopy"`
	LongestLitRun    uint32              `json:"longestLitRun"`
	RepeatPrev       [numOpTypes]uint64  `json:"repeatPrev"`
	SIMD             simdStats           `json:"simd"`

	TotalEntryBytes uint64
	ContentBytes    uint64 // of the copy and repeat bytes, those from the content of dictionaries
	BlockTypes      [len(blockTypeNames)]typeStats
	Dicts           []*dictReport
	MoreDicts       int // dictionaries beyond maxStatsDicts
}

type statsOpts struct {
	json     bool
	csv      bool
	perBlock bool
	noHist   bool
	quiet    bool
	cpu      int

	// dicts are the dictionaries of -dict, and resolve finds the others that streams name, as for mz d.
	dicts      []*minlz.Dict
	resolve    func(id uint64) (*minlz.Dict, error)
	allEntries bool
}

func mainStats(args []string) {
	var (
		fs       = flag.NewFlagSet("stats", flag.ExitOnError)
		asJSON   = fs.Bool("json", false, "Emit JSON instead of text")
		asCSV    = fs.Bool("csv", false, "Emit CSV instead of text")
		perBlock = fs.Bool("per-block", false, "Include per-block one-line summary")
		noHist   = fs.Bool("no-hist", false, "Omit histograms")
		quiet    = fs.Bool("q", false, "Quiet: don't print filenames/timing")
		cpu      = fs.Int("cpu", runtime.GOMAXPROCS(0), "Maximum number of threads to use")
		help     = fs.Bool("help", false, "Display help")

		dictFiles  = fs.String("dict", "", "Dictionaries: comma-separated "+minlzDictExt+" files. Blocks need the one they were compressed with")
		dictDir    = fs.String("dict.dir", "", "Look for the dictionaries that streams need in this directory too")
		allEntries = fs.Bool("dict.phrases", false, fmt.Sprintf("List the uses of every phrase of phrase books, not only of the %d most used", topEntries))
	)
	fs.Usage = func() {
		w := fs.Output()
		_, _ = fmt.Fprintln(w, `Analyze a MinLZ stream (.mz) or raw block (.mzb) and print a breakdown
of how the input was encoded: operation mix, encoding overhead, length and
offset distributions.

With dictionaries, it shows what the blocks take from each: how much of the
content they copy from, which phrases of the phrase book they use and how
often SIMD blocks choose its tables.

Format is auto-detected. Use - to read from stdin. Wildcards accepted.

Streams compressed with a dictionary that they don't include need it. It is given
with -dict, or found as <id>`+minlzDictExt+` next to the input, in the current directory,
in -dict.dir or in the directories of MZ_DICT_PATH, in this order.
Blocks compressed with a dictionary need it given with -dict.

Options:`)
		fs.PrintDefaults()
		fmt.Fprintf(w, "\nUsage: %v stats [options] <input...>\n", os.Args[0])
	}
	fs.Parse(args)
	args = fs.Args()
	if *help || len(args) == 0 {
		fs.Usage()
		if *help {
			os.Exit(0)
		}
		os.Exit(1)
	}
	if *asJSON && *asCSV {
		exitErr(errors.New("-json and -csv are mutually exclusive"))
	}
	opts := statsOpts{json: *asJSON, csv: *asCSV, perBlock: *perBlock, noHist: *noHist, quiet: *quiet, cpu: *cpu, allEntries: *allEntries}
	for name := range strings.SplitSeq(*dictFiles, ",") {
		if name != "" {
			opts.dicts = append(opts.dicts, loadDict(name))
		}
	}
	if *dictDir != "" {
		if st, err := os.Stat(*dictDir); err != nil || !st.IsDir() {
			exitErr(fmt.Errorf("-dict.dir %q is not a directory", *dictDir))
		}
	}
	// input is the file being analyzed, next to which dictionaries are looked for first.
	var input string
	opts.resolve = dictResolver(&input, *dictDir)

	var files []string
	for _, p := range args {
		if p == "-" || isHTTP(p) {
			files = append(files, p)
			continue
		}
		if strings.ContainsAny(p, "*?[") {
			matches, err := filepathx.Glob(p)
			exitErr(err)
			if len(matches) == 0 {
				exitErr(fmt.Errorf("no files matched %v", p))
			}
			files = append(files, matches...)
			continue
		}
		files = append(files, p)
	}

	// Each report is rendered before the next file: with a phrase book, a report holds counters for all its phrases.
	out := jsonReport{Files: make([]jsonFile, 0, len(files))}
	for _, file := range files {
		input = file
		rep, err := statsFile(file, opts)
		if err != nil {
			fmt.Fprintf(os.Stderr, "%s: %v\n", file, err)
			continue
		}
		switch {
		case opts.json:
			out.Files = append(out.Files, buildJSONFile(&rep, opts))
		case opts.csv:
			exitErr(renderCSV(os.Stdout, []fileReport{rep}, opts))
		default:
			renderText(os.Stdout, &rep, opts)
		}
	}
	if opts.json {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		exitErr(enc.Encode(out))
	}
}

func statsFile(file string, opts statsOpts) (fileReport, error) {
	rep := fileReport{Name: file}
	var rc io.ReadCloser
	var size int64
	switch {
	case file == "-":
		rc = io.NopCloser(os.Stdin)
		size = -1
	case isHTTP(file):
		rc, size, _ = openFile(file, false)
	default:
		f, err := os.Open(file)
		if err != nil {
			return rep, err
		}
		st, err := f.Stat()
		if err != nil {
			f.Close()
			return rep, err
		}
		rc = f
		size = st.Size()
	}
	defer rc.Close()
	rep.InputSize = size

	var rd io.Reader = rc
	var counter *rCounter
	if size < 0 {
		counter = &rCounter{in: rd}
		rd = counter
	}
	br := bufio.NewReaderSize(rd, 1<<20)
	first, err := br.Peek(1)
	if err != nil {
		return rep, fmt.Errorf("read: %w", err)
	}

	start := time.Now()
	switch first[0] {
	case 0xff:
		rep.Format = "stream"
		if err := analyzeStream(br, &rep, opts); err != nil {
			return rep, err
		}
	case 0x00:
		rep.Format = "block"
		data, err := io.ReadAll(br)
		if err != nil {
			return rep, err
		}
		if err := analyzeRawBlock(data, &rep, opts); err != nil {
			return rep, err
		}
	default:
		return rep, fmt.Errorf("not a MinLZ stream or block (first byte 0x%02x)", first[0])
	}
	if counter != nil {
		rep.InputSize = counter.BytesRead() - int64(br.Buffered())
	}
	rep.Elapsed = time.Since(start).Round(time.Microsecond).String()
	return rep, nil
}

// analyzeRawBlock parses a .mzb file: leading 0x00, varint decoded size, then ops.
func analyzeRawBlock(data []byte, rep *fileReport, opts statsOpts) error {
	if len(data) == 0 || data[0] != 0 {
		return errors.New("not a MinLZ block: missing 0x00 header byte")
	}
	if len(data) == 1 {
		return nil // empty block
	}
	uncomp, n := binary.Uvarint(data[1:])
	if n <= 0 {
		return errors.New("corrupt varint length in block")
	}
	if uncomp>>24 >= uint64(len(blockTypeNames)) {
		return fmt.Errorf("reserved block type %d: %w", uncomp>>24, minlz.ErrUnsupported)
	}
	typ, size := int(uncomp>>24), int(uncomp&(1<<24-1))
	hdr := 1 + n
	body := data[hdr:]
	j := blockJob{typ: typ, block: body, bs: blockStats{Index: 0, ChunkType: 0, CompSize: len(data), UncompSize: size}}
	// As mz d: blocks don't name their dictionary.
	switch {
	case len(opts.dicts) > 1 && typ >= 2:
		return errors.New("blocks don't name their dictionary: give one -dict file")
	case len(opts.dicts) == 1:
		ds := newDictSet(rep, opts)
		sd, err := ds.add(opts.dicts[0])
		if err != nil {
			return err
		}
		if sd.rep != nil {
			sd.rep.Given = true
		}
		j.dict = sd
		if err := checkDictBlock(typ, size, sd, minlz.MaxBlockSize); err != nil {
			return err
		}
	case typ >= 2:
		return fmt.Errorf("%w: give the dictionary of the block with -dict", minlz.ErrDictMissing)
	}
	if typ == 1 || typ == 2 || typ == 4 {
		rep.Format = "simd block"
		j.bs.ChunkType = chunkMinLZSIMD
		j.block = data
	} else if uncomp == 0 {
		// All literals.
		bs := &j.bs
		bs.Ops[opLiteral].Count = 1
		bs.Ops[opLiteral].OutBytes = uint64(len(body))
		bs.Ops[opLiteral].HeaderBytes = uint64(hdr)
		bs.Ops[opLiteral].SumLen = uint64(len(body))
		bs.Ops[opLiteral].MinLen = uint32(len(body))
		bs.Ops[opLiteral].MaxLen = uint32(len(body))
		bs.Ops[opLiteral].LenHist[bucket(uint32(len(body)))]++
		bs.Ops[opLiteral].HeaderSizeHist[clampHdr(hdr)]++
		bs.LongestLitRun = uint32(len(body))
	}
	if err := j.walk(); err != nil {
		return err
	}
	rep.merge(&j, opts)
	return nil
}

// blockJob is a MinLZ or SIMD block walked by a stats worker.
type blockJob struct {
	bs    blockStats
	ss    simdStats
	typ   int        // the block type
	dict  *statsDict // the dictionary of the stream, or of a block given one
	db    dictBlock
	block []byte // MinLZ block ops, or a SIMD block with its indicator byte.
	err   error
	done  chan struct{}
}

// walk walks the block: one of type 2-5 with its dictionary.
func (j *blockJob) walk() error {
	var sd *statsDict
	if j.typ >= 2 {
		sd = j.dict
	}
	switch {
	case j.bs.ChunkType == chunkMinLZSIMD:
		return walkSIMDBlock(j.block, sd, &j.bs, &j.ss, &j.db)
	case j.bs.UncompSize > 0:
		return walkBlock(j.block, j.bs.UncompSize, &j.bs, sd, j.typ == 5, &j.db)
	}
	return nil
}

func (j *blockJob) analyze() {
	if j.err = j.walk(); j.err != nil {
		j.err = fmt.Errorf("block %d: %w", j.bs.Index, j.err)
	}
	close(j.done)
}

// merge adds the stats of the walked block j.
func (rep *fileReport) merge(j *blockJob, opts statsOpts) {
	rep.SIMD.merge(&j.ss)
	mergeBlockIntoReport(rep, &j.bs, opts)
	out, comp := j.bs.out(), uint64(j.bs.CompSize)
	rep.BlockTypes[j.typ].add(out, comp)
	rep.ContentBytes += j.db.content
	if j.dict == nil || j.dict.rep == nil {
		return
	}
	r, db := j.dict.rep, &j.db
	r.Types[j.typ].add(out, comp)
	if j.typ < 2 {
		return
	}
	ops := &j.bs.Ops
	for op := range ops {
		switch op {
		case opLiteral, opFusedLit:
			r.Literals += ops[op].OutBytes
		case opEntry, opEntryF:
			r.Entries += ops[op].OutBytes
		default:
			r.Matches += ops[op].OutBytes
		}
	}
	r.Content += db.content
	for i, v := range db.covered {
		r.Covered[i] |= v
	}
	for i, v := range db.reach {
		r.Reach[i] += v
	}
	for _, num := range db.uses {
		r.Uses[num]++
	}
	r.Beyond += db.beyond
	for k := range db.tables {
		for m, v := range db.tables[k] {
			r.Tables[k][m] += v
		}
	}
}

func (t *typeStats) add(out, comp uint64) {
	t.Blocks++
	t.Out += out
	t.Comp += comp
}

// dictSet resolves the dictionaries of the streams of a file as mz d does, and gives them their stats.
type dictSet struct {
	rep  *fileReport
	opts statsOpts
	// list holds the dictionaries of the last 0x21 chunks, most recently used first, so that a 0x21 chunk with
	// the same bytes is parsed once. 0x22 chunks don't resolve to them: streams are independent (SPEC_DICT.md 3.2).
	list [8]*statsDict
	// app holds the dictionaries that 0x22 chunks found in -dict or with opts.resolve, by ID.
	app map[uint64]*statsDict
	// more holds the IDs of the dictionaries beyond maxStatsDicts.
	more map[uint64]bool
}

func newDictSet(rep *fileReport, opts statsOpts) *dictSet {
	return &dictSet{rep: rep, opts: opts, app: map[uint64]*statsDict{}, more: map[uint64]bool{}}
}

// included returns the dictionary of a 0x21 chunk of the bytes b, and puts it first in the list.
func (s *dictSet) included(b []byte) (*statsDict, error) {
	sd := s.find(binary.LittleEndian.Uint64(b))
	if sd == nil || !bytes.Equal(sd.d.Bytes(), b) {
		d, err := minlz.ParseDict(b)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid dictionary", err)
		}
		if sd, err = s.add(d); err != nil {
			return nil, err
		}
	}
	s.use(sd)
	if sd.rep != nil {
		sd.rep.Included++
	}
	return sd, nil
}

// named returns the dictionary that a 0x22 chunk names by its ID, from the application.
func (s *dictSet) named(id uint64) (*statsDict, error) {
	sd := s.app[id]
	if sd == nil {
		d, err := s.appDict(id)
		if err != nil {
			return nil, err
		}
		if sd, err = s.add(d); err != nil {
			return nil, err
		}
		s.app[id] = sd
	}
	if sd.rep != nil {
		sd.rep.Named++
	}
	return sd, nil
}

// appDict returns the dictionary with the ID id of -dict, or else of opts.resolve, as the minlz Reader does.
func (s *dictSet) appDict(id uint64) (*minlz.Dict, error) {
	for _, d := range s.opts.dicts {
		if d.ID() == id {
			return d, nil
		}
	}
	if s.opts.resolve == nil {
		return nil, minlz.DictMissingError{ID: id}
	}
	d, err := s.opts.resolve(id)
	switch {
	case err != nil:
		return nil, err
	case d == nil:
		return nil, minlz.DictMissingError{ID: id}
	case d.ID() != id:
		return nil, fmt.Errorf("dictionary %s given for %s", dictIDString(d.ID()), dictIDString(id))
	}
	return d, nil
}

func (s *dictSet) find(id uint64) *statsDict {
	for _, sd := range s.list {
		if sd != nil && sd.d.ID() == id {
			return sd
		}
	}
	return nil
}

// use puts sd first in the list, and removes it from where it was, or else the last one.
func (s *dictSet) use(sd *statsDict) {
	i := len(s.list) - 1
	for j, e := range s.list {
		if e == nil || e.d.ID() == sd.d.ID() {
			i = j
			break
		}
	}
	copy(s.list[1:i+1], s.list[:i])
	s.list[0] = sd
}

// add returns d ready to walk blocks with, and with the stats of its ID, or new ones.
func (s *dictSet) add(d *minlz.Dict) (*statsDict, error) {
	ref, err := reference.ParseDict(d.Bytes())
	if err != nil {
		return nil, fmt.Errorf("dictionary %s: %w", dictIDString(d.ID()), err)
	}
	info := d.Info()
	sd := &statsDict{d: d, ref: ref, entries: ref.Entries(), base: info.ContentSize, repeat: 1}
	if info.RepeatPosition >= 0 {
		sd.repeat = info.ContentSize - info.RepeatPosition
	}
	for _, r := range s.rep.Dicts {
		// The same ID is the same dictionary (SPEC_DICT.md 1.1), also with another comment.
		if r.ID == d.ID() {
			sd.rep = r
			return sd, nil
		}
	}
	if len(s.rep.Dicts) == maxStatsDicts {
		s.more[d.ID()] = true
		s.rep.MoreDicts = len(s.more)
		return sd, nil
	}
	// The report has the dictionary without its comment, as streams carry it.
	bare, _ := d.WithComment("")
	sd.rep = &dictReport{ID: d.ID(), Info: bare.Info(), Size: len(bare.Bytes()), Covered: make([]uint64, (sd.base+63)/64), entries: sd.entries}
	if sd.entries != nil {
		sd.rep.Uses = make([]uint64, len(sd.entries))
	}
	s.rep.Dicts = append(s.rep.Dicts, sd.rep)
	return sd, nil
}

// checkDictBlock checks that a block of type typ and decoded size size can use the dictionary sd,
// with the maximum block size maxBlock. Blocks of types 0 and 1 use none.
func checkDictBlock(typ, size int, sd *statsDict, maxBlock int) error {
	switch {
	case typ < 2:
		return nil
	case sd == nil:
		return fmt.Errorf("block of type %d in a stream without a dictionary: %w", typ, minlz.ErrCorrupt)
	case typ >= 4 && sd.entries == nil:
		return fmt.Errorf("block of type %d with a dictionary without a phrase book: %w", typ, minlz.ErrCorrupt)
	case size == 0:
		return fmt.Errorf("block of type %d with decoded size 0: %w", typ, minlz.ErrCorrupt)
	case sd.base+size > maxBlock:
		return fmt.Errorf("dictionary content of %d bytes and block of %d above the maximum block size %d: %w", sd.base, size, maxBlock, minlz.ErrTooLarge)
	}
	return nil
}

// analyzeStream parses .mz framing chunks. opts.cpu workers walk the blocks,
// which are merged in stream order, so the first error in the stream is returned.
func analyzeStream(br *bufio.Reader, rep *fileReport, opts statsOpts) error {
	cpu := max(opts.cpu, 1)
	jobs := make(chan *blockJob)
	defer close(jobs)
	for range cpu {
		go func() {
			for j := range jobs {
				j.analyze()
			}
		}()
	}
	var queue []*blockJob
	merge := func(keep int) error {
		for len(queue) > keep {
			j := queue[0]
			queue = queue[1:]
			<-j.done
			if j.err != nil {
				queue = nil
				return j.err
			}
			rep.merge(j, opts)
		}
		return nil
	}
	err := streamChunks(br, rep, opts, func(j *blockJob) error {
		j.done = make(chan struct{})
		queue = append(queue, j)
		jobs <- j
		return merge(cpu)
	})
	// Queued blocks precede a framing error.
	if mErr := merge(0); mErr != nil {
		return mErr
	}
	return err
}

// streamChunks parses the chunks and submits MinLZ and SIMD blocks in stream order.
func streamChunks(br *bufio.Reader, rep *fileReport, opts statsOpts, submit func(*blockJob) error) error {
	var hdr [4]byte
	streamSawID := false
	streamSIMD := false
	wantEOF := false
	var uncompEmitted uint64
	// dict is the dictionary of the stream. wantDict is set from an identifier with the dictionary flag to its dictionary chunk.
	var dict *statsDict
	wantDict := false
	dicts := newDictSet(rep, opts)
	for {
		_, err := io.ReadFull(br, hdr[:])
		if err == io.EOF {
			if wantEOF {
				return errors.New("unexpected EOF: stream ended without 0x20 EOF chunk")
			}
			return nil
		}
		if err != nil {
			return err
		}
		ct := hdr[0]
		clen := int(hdr[1]) | int(hdr[2])<<8 | int(hdr[3])<<16
		rep.Stream.ChunkCount[ct]++
		rep.Stream.ChunkBytes[ct] += uint64(clen) + 4
		if wantDict && ct != chunkDict && ct != chunkDictID {
			return fmt.Errorf("stream identifier with the dictionary flag without a dictionary chunk after it: %w", minlz.ErrCorrupt)
		}

		switch ct {
		case chunkStreamID:
			if wantEOF {
				return fmt.Errorf("stream identifier before the 0x20 EOF chunk of the stream: %w", minlz.ErrCorrupt)
			}
			body := make([]byte, clen)
			if _, err := io.ReadFull(br, body); err != nil {
				return err
			}
			if clen < 6 {
				return fmt.Errorf("invalid stream identifier length %d", clen)
			}
			magic := string(body[:5])
			if magic != "MinLz" {
				if clen > 6 {
					return errors.New("stream identifier of a later format version is not supported")
				}
				return fmt.Errorf("unsupported stream magic %q (only MinLz supported by stats)", magic)
			}
			szByte, hasDict, err := streamInfo(body)
			if err != nil {
				return err
			}
			streamSIMD = szByte&0x40 != 0
			n := int(szByte&15) + 10
			if n > maxBlockLog {
				return fmt.Errorf("invalid declared block size byte 0x%02x", szByte)
			}
			rep.Stream.DeclaredMaxBlk = 1 << n
			rep.Stream.StreamIDCount++
			streamSawID = true
			wantEOF = true
			uncompEmitted = 0
			dict, wantDict = nil, hasDict

		case chunkDict, chunkDictID:
			if !wantDict {
				return fmt.Errorf("dictionary chunk 0x%02x not directly after a stream identifier with the dictionary flag: %w", ct, minlz.ErrCorrupt)
			}
			wantDict = false
			rep.Stream.DictStreams++
			// The smallest dictionary has 10 bytes, an ID 8.
			switch {
			case ct == chunkDict && clen < 10, ct == chunkDictID && clen != 8:
				return fmt.Errorf("dictionary chunk 0x%02x of %d bytes: %w", ct, clen, minlz.ErrCorrupt)
			case clen > maxDictFile:
				return fmt.Errorf("dictionary chunk of %d bytes: %w", clen, minlz.ErrTooLarge)
			}
			body := make([]byte, clen)
			if _, err := io.ReadFull(br, body); err != nil {
				return err
			}
			if ct == chunkDict {
				dict, err = dicts.included(body)
			} else {
				dict, err = dicts.named(binary.LittleEndian.Uint64(body))
			}
			if err != nil {
				return err
			}

		case chunkMinLZ, chunkMinLZCompCRC:
			if !streamSawID {
				return errors.New("compressed chunk before stream identifier")
			}
			if clen < 4 {
				return fmt.Errorf("compressed chunk too short %d", clen)
			}
			buf := make([]byte, clen)
			if _, err := io.ReadFull(br, buf); err != nil {
				return err
			}
			// Skip 4-byte CRC.
			payload := buf[4:]
			v, n := binary.Uvarint(payload)
			if n <= 0 {
				return errors.New("corrupt varint in compressed chunk")
			}
			if t := v >> 24; t != 0 && t != 3 && t != 5 {
				return fmt.Errorf("block type %d in MinLZ chunk: %w", t, minlz.ErrCorrupt)
			}
			typ, uncomp := int(v>>24), v&(1<<24-1)
			if err := checkDictBlock(typ, int(uncomp), dict, rep.Stream.DeclaredMaxBlk); err != nil {
				return err
			}
			if uncomp == 0 {
				// Streams have no all-literals form (SPEC.md 4.4).
				return fmt.Errorf("compressed chunk of decoded size 0: %w", minlz.ErrCorrupt)
			}
			j := &blockJob{block: payload[n:], typ: typ, dict: dict, bs: blockStats{
				Index:      int(rep.Stream.MinlzBlocks + rep.Stream.SimdBlocks),
				ChunkType:  ct,
				CompSize:   clen, // chunk payload size (4 CRC + varint + ops)
				UncompSize: int(uncomp),
			}}
			rep.Stream.MinlzBlocks++
			if ct == chunkMinLZ {
				rep.Stream.CrcMode02++
			} else {
				rep.Stream.CrcMode03++
			}
			rep.Stream.BlockSizeHist[bucket(uint32(clen))]++
			rep.Stream.UncompSizeHist[bucket(uint32(uncomp))]++
			rep.Stream.RatioBuckets[ratioBucket(int(uncomp), clen)]++
			if err := submit(j); err != nil {
				return err
			}
			uncompEmitted += uncomp

		case chunkMinLZSIMD:
			if !streamSawID || !streamSIMD {
				return errors.New("SIMD chunk without stream identifier SIMD flag")
			}
			if clen < 8 {
				return fmt.Errorf("SIMD chunk too short %d", clen)
			}
			buf := make([]byte, clen)
			if _, err := io.ReadFull(br, buf); err != nil {
				return err
			}
			// Skip 8-byte hash.
			v, n := binary.Uvarint(buf[8:])
			if t := v >> 24; n <= 0 || t != 1 && t != 2 && t != 4 {
				return fmt.Errorf("corrupt SIMD block header: %w", minlz.ErrCorrupt)
			}
			typ, uncomp := int(v>>24), v&(1<<24-1)
			if err := checkDictBlock(typ, int(uncomp), dict, rep.Stream.DeclaredMaxBlk); err != nil {
				return err
			}
			// The chunk has no indicator byte; put it over the last hash byte, which isn't checked.
			buf[7] = 0
			j := &blockJob{block: buf[7:], typ: typ, dict: dict, bs: blockStats{
				Index:      int(rep.Stream.MinlzBlocks + rep.Stream.SimdBlocks),
				ChunkType:  ct,
				CompSize:   clen,
				UncompSize: int(uncomp),
			}}
			rep.Stream.SimdBlocks++
			rep.Stream.BlockSizeHist[bucket(uint32(clen))]++
			rep.Stream.UncompSizeHist[bucket(uint32(uncomp))]++
			rep.Stream.RatioBuckets[ratioBucket(int(uncomp), clen)]++
			if err := submit(j); err != nil {
				return err
			}
			uncompEmitted += uncomp

		case chunkUncompressed:
			if clen < 4 {
				return fmt.Errorf("uncompressed chunk too short %d", clen)
			}
			// Skip CRC + body.
			if _, err := io.CopyN(io.Discard, br, int64(clen)); err != nil {
				return err
			}
			rep.Stream.UncompBlocks++
			n := clen - 4
			rep.Stream.BlockSizeHist[bucket(uint32(clen))]++
			rep.Stream.UncompSizeHist[bucket(uint32(n))]++
			rep.Stream.RatioBuckets[ratioBucket(n, clen)]++
			uncompEmitted += uint64(n)

		case chunkLegacy:
			if _, err := io.CopyN(io.Discard, br, int64(clen)); err != nil {
				return err
			}
			rep.Stream.LegacyBlocks++

		case chunkEOF:
			if clen > binary.MaxVarintLen64 {
				return fmt.Errorf("EOF chunk too long: %d", clen)
			}
			if clen > 0 {
				buf := make([]byte, clen)
				if _, err := io.ReadFull(br, buf); err != nil {
					return err
				}
				wantSize, n := binary.Uvarint(buf)
				if n != clen {
					return fmt.Errorf("EOF chunk varint length mismatch: parsed %d of %d", n, clen)
				}
				if wantSize != uncompEmitted {
					return fmt.Errorf("EOF size mismatch: declared %d, emitted %d", wantSize, uncompEmitted)
				}
			}
			wantEOF = false
			streamSawID = false
			// An EOF chunk that follows is an empty stream.
			uncompEmitted = 0

		case chunkPadding, chunkIndex, chunkSearchInfo, chunkSearchTable:
			if _, err := io.CopyN(io.Discard, br, int64(clen)); err != nil {
				return err
			}

		default:
			if ct <= maxNonSkippableChk {
				return fmt.Errorf("unknown non-skippable chunk 0x%02x", ct)
			}
			if ct >= chunkUserNoSkipLo && ct <= chunkUserNoSkipHi {
				// User-non-skippable: we don't know how to interpret; record and skip.
			}
			if _, err := io.CopyN(io.Discard, br, int64(clen)); err != nil {
				return err
			}
		}
	}
}

// streamInfo returns the stream info byte of b, the body of a MinLz stream identifier, and whether its stream has
// a dictionary: the flag of its extension bytes, which may set no other (SPEC.md 4.1.2).
func streamInfo(b []byte) (info byte, dict bool, err error) {
	info, ext := b[5], b[6:]
	n := 0
	for more := info&0x80 != 0; more; n++ {
		if n == len(ext) {
			return 0, false, fmt.Errorf("stream identifier ends in its extension bytes: %w", minlz.ErrCorrupt)
		}
		flags := ext[n] &^ 0x80
		if flags&^1 != 0 || n > 0 && flags != 0 {
			return 0, false, errors.New("stream identifier of a later format version is not supported")
		}
		if more = ext[n]&0x80 != 0; !more && flags == 0 {
			return 0, false, fmt.Errorf("stream identifier with a last extension byte without flags: %w", minlz.ErrCorrupt)
		}
		dict = dict || flags != 0
	}
	if n != len(ext) {
		return 0, false, fmt.Errorf("stream identifier of %d bytes with %d extension bytes: %w", len(b), n, minlz.ErrCorrupt)
	}
	return info, dict, nil
}

// walkBlock walks ops in body using the declared decompressed size.
// A block of type 3 or 5 uses the dictionary sd, and with phrases, of type 5, its phrase book.
// It updates bs.Ops, bs.RepeatPrev, bs.LongestCopy, bs.LongestLitRun, and db with what the block takes from sd.
func walkBlock(src []byte, wantSize int, bs *blockStats, sd *statsDict, phrases bool, db *dictBlock) error {
	if len(src) > wantSize {
		// SPEC.md 1.1, also with a dictionary (SPEC_DICT.md 2.2).
		return fmt.Errorf("block of %d bytes above its decoded size %d: %w", len(src), wantSize, minlz.ErrCorrupt)
	}
	var d, s int
	// Copies may reach base bytes back, into the content (SPEC_DICT.md 2.1).
	base, offset := 0, 1
	var entries [][]byte
	if sd != nil {
		base, offset, entries = sd.base, sd.repeat, sd.entries
	}
	prevOp := -1
	prevSet := false
	litRun := uint32(0)

	emit := func(op int, hdr int, length uint32, fusedLits uint32, off uint32) {
		st := &bs.Ops[op]
		st.Count++
		st.OutBytes += uint64(length)
		st.HeaderBytes += uint64(hdr)
		if op != opFusedLit {
			st.HeaderSizeHist[clampHdr(hdr)]++
		}
		if length > 0 {
			st.addLen(length)
		}
		if op == opCopy2F || op == opCopy3F || op == opEntryF {
			st.FusedLitBytes += uint64(fusedLits)
			st.FusedOpCount++
			st.FusedLenHist[fusedLits]++
		}
		if hasOffset(op) {
			st.addOff(off)
			if length > bs.LongestCopy {
				bs.LongestCopy = length
			}
			if int(off) > d {
				db.copied(base, d, int(length), int(off))
			}
		}
		if op == opRepeat && prevSet {
			bs.RepeatPrev[prevOp]++
		}
		switch op {
		case opLiteral:
			litRun += length
			if litRun > bs.LongestLitRun {
				bs.LongestLitRun = litRun
			}
		case opCopy2F, opCopy3F, opEntryF:
			lr := litRun + fusedLits
			if lr > bs.LongestLitRun {
				bs.LongestLitRun = lr
			}
			litRun = 0
			if length == 0 {
				// A phrase of no bytes doesn't end the literals around it.
				litRun = lr
			}
		case opEntry:
			if length > 0 {
				litRun = 0
			}
		case opFusedLit:
			// Handled by the parent fused copy above; this pseudo-op tracks
			// fused-lit stats without disturbing the litRun chain.
		default:
			litRun = 0
		}
		if op != opFusedLit {
			prevOp = op
			prevSet = true
		}
	}

	for s < len(src) {
		opStart := s
		tag := src[s]
		switch tag & 0x03 {
		case 0x00: // literal or repeat
			isRepeat := tag&4 != 0
			x := uint32(tag >> 3)
			if isRepeat && phrases && x >= 25 && x <= 28 {
				// In type 5, repeat length values 25-28 copy an entry, after up to 4 literals (SPEC_DICT.md 2.5).
				n := 2 // the tag and 1 or 2 bytes of entry number
				if x >= 27 {
					n = 3
				}
				if s+n > len(src) {
					return fmt.Errorf("truncated phrase, length value %d", x)
				}
				num, lits := uint32(src[s+1]), uint32(0)
				if n == 3 {
					num |= uint32(src[s+2]) << 8
				}
				switch x {
				case 25:
					num, lits = num&63, num>>6+1
				case 27:
					num, lits = num&(1<<14-1), num>>14+1
				}
				s += n
				if s+int(lits) > len(src) || int(lits) > wantSize-d {
					return fmt.Errorf("phrase: bad lit len %d at dst %d", lits, d)
				}
				s += int(lits)
				d += int(lits)
				var length uint32
				if int(num) < len(entries) {
					length = uint32(len(entries[num]))
				}
				if length > uint32(wantSize-d) {
					return fmt.Errorf("phrase %d: bad length %d at dst %d", num, length, d)
				}
				op := opEntry
				if lits > 0 {
					op = opEntryF
				}
				emit(op, n, length, lits, 0)
				if lits > 0 {
					emit(opFusedLit, 0, lits, 0, 0)
				}
				db.entry(int(num), len(entries))
				d += int(length)
				continue
			}
			var length uint32
			switch {
			case x < 29:
				s++
				length = x + 1
			case x == 29:
				if s+2 > len(src) {
					return errors.New("truncated literal length (1)")
				}
				length = 30 + uint32(src[s+1])
				s += 2
			case x == 30:
				if s+3 > len(src) {
					return errors.New("truncated literal length (2)")
				}
				length = 30 + (uint32(src[s+1]) | uint32(src[s+2])<<8)
				s += 3
			default: // x == 31
				if s+4 > len(src) {
					return errors.New("truncated literal length (3)")
				}
				length = 30 + (uint32(src[s+1]) | uint32(src[s+2])<<8 | uint32(src[s+3])<<16)
				s += 4
			}
			hdr := s - opStart
			if isRepeat {
				if !prevSet && offset == 1 {
					// allowed; repeat after no prior copy uses offset=1
				}
				if length == 0 || length > uint32(wantSize-d) || offset > d+base {
					return fmt.Errorf("repeat: bad length %d offset %d at dst %d", length, offset, d)
				}
				emit(opRepeat, hdr, length, 0, uint32(offset))
				d += int(length)
				continue
			}
			if int(length) > wantSize-d || s+int(length) > len(src) {
				return fmt.Errorf("literal: bad length %d at dst %d (avail %d, src %d)", length, d, wantSize-d, len(src)-s)
			}
			emit(opLiteral, hdr, length, 0, 0)
			d += int(length)
			s += int(length)

		case 0x01: // copy1
			if s+2 > len(src) {
				return errors.New("truncated copy1")
			}
			length := uint32(tag>>2) & 15
			offset = int(uint16(src[s])|uint16(src[s+1])<<8)>>6 + 1
			if length == 15 {
				if s+3 > len(src) {
					return errors.New("truncated copy1 ext")
				}
				length = uint32(src[s+2]) + 18
				s += 3
			} else {
				length += 4
				s += 2
			}
			hdr := s - opStart
			if length > uint32(wantSize-d) || offset > d+base {
				return fmt.Errorf("copy1: bad length %d offset %d at dst %d", length, offset, d)
			}
			emit(opCopy1, hdr, length, 0, uint32(offset))
			d += int(length)

		case 0x02: // copy2
			if s+3 > len(src) {
				return errors.New("truncated copy2")
			}
			length := uint32(tag) >> 2
			off := int(uint16(src[s+1]) | uint16(src[s+2])<<8)
			switch {
			case length <= 60:
				length += 4
				s += 3
			case length == 61:
				if s+4 > len(src) {
					return errors.New("truncated copy2.61")
				}
				length = uint32(src[s+3]) + 64
				s += 4
			case length == 62:
				if s+5 > len(src) {
					return errors.New("truncated copy2.62")
				}
				length = uint32(src[s+3]) | uint32(src[s+4])<<8 + 64
				s += 5
			default: // 63
				if s+6 > len(src) {
					return errors.New("truncated copy2.63")
				}
				length = uint32(src[s+3]) | uint32(src[s+4])<<8 | uint32(src[s+5])<<16 + 64
				s += 6
			}
			offset = off + minCopy2Offset
			hdr := s - opStart
			if length > uint32(wantSize-d) || offset > d+base {
				return fmt.Errorf("copy2: bad length %d offset %d at dst %d", length, offset, d)
			}
			emit(opCopy2, hdr, length, 0, uint32(offset))
			d += int(length)

		case 0x03: // copy2-fused or copy3
			if s+4 > len(src) {
				return errors.New("truncated copy3/copy2f")
			}
			val := binary.LittleEndian.Uint32(src[s:])
			isCopy3 := val&4 != 0
			litLen := uint32(val>>3) & 3
			var length uint32
			var op int
			if !isCopy3 {
				op = opCopy2F
				length = 4 + (val>>5)&7
				offset = int((val>>8)&65535) + minCopy2Offset
				s += 3
				litLen++ // copy2-fused encodes (litLen-1) in bits, so adjust
			} else {
				op = opCopy3
				lengthTmp := (val >> 5) & 63
				offset = int(val>>11) + minCopy3Offset
				switch {
				case lengthTmp < 61:
					length = lengthTmp + 4
					s += 4
				case lengthTmp == 61:
					if s+5 > len(src) {
						return errors.New("truncated copy3.61")
					}
					length = uint32(src[s+4]) + 64
					s += 5
				case lengthTmp == 62:
					if s+6 > len(src) {
						return errors.New("truncated copy3.62")
					}
					length = uint32(src[s+4]) | uint32(src[s+5])<<8 + 64
					s += 6
				default: // 63
					if s+7 > len(src) {
						return errors.New("truncated copy3.63")
					}
					length = uint32(src[s+4]) | uint32(src[s+5])<<8 | uint32(src[s+6])<<16 + 64
					s += 7
				}
				if litLen > 0 {
					op = opCopy3F
				}
			}
			hdr := s - opStart
			if litLen > 0 {
				if s+int(litLen) > len(src) || d+int(litLen) > wantSize {
					return fmt.Errorf("copy-fused: bad lit len %d at dst %d", litLen, d)
				}
				s += int(litLen)
				d += int(litLen)
			}
			if length > uint32(wantSize-d) || offset > d+base {
				return fmt.Errorf("copy3/2f: bad length %d offset %d at dst %d", length, offset, d)
			}
			emit(op, hdr, length, litLen, uint32(offset))
			if litLen > 0 {
				emit(opFusedLit, 0, litLen, 0, 0)
			}
			d += int(length)
		}
	}

	if d != wantSize {
		return fmt.Errorf("block ended with d=%d want=%d", d, wantSize)
	}
	return nil
}

// walkSIMDBlock walks a SIMD block, including its indicator byte, with the reference decoder.
// A block of type 2 or 4 uses the dictionary sd, and db gets what it takes from it.
// The literals of each operation count as a Literal op; trailing literals as one more.
func walkSIMDBlock(block []byte, sd *statsDict, bs *blockStats, ss *simdStats, db *dictBlock) error {
	prevOp, offsets, ops, copies, entryOps := -1, 0, 0, 0, 0
	var litRun uint32
	add := func(op int, length, off uint32) {
		st := &bs.Ops[op]
		st.Count++
		st.OutBytes += uint64(length)
		if length > 0 {
			st.addLen(length)
		}
		switch op {
		case opLiteral:
			litRun += length
			bs.LongestLitRun = max(bs.LongestLitRun, litRun)
		case opEntry:
			// A phrase of no bytes doesn't end the literals around it.
			if length > 0 {
				litRun = 0
			}
		default:
			st.addOff(off)
			bs.LongestCopy = max(bs.LongestCopy, length)
			if op == opRepeat && prevOp >= 0 {
				bs.RepeatPrev[prevOp]++
			}
			litRun = 0
		}
		prevOp = op
	}
	var rd *reference.Dict
	var base int
	var entries [][]byte
	if sd != nil {
		rd, base, entries = sd.ref, sd.base, sd.entries
	}
	w := reference.DictWalker{
		Literals: func(_, n int) { add(opLiteral, uint32(n), 0) },
		Copy: func(pos, length, offset int, repeat bool) {
			copies++
			if repeat {
				add(opRepeat, uint32(length), uint32(offset))
			} else {
				add(opMatch, uint32(length), uint32(offset))
			}
			if offset > pos {
				db.copied(base, pos, length, offset)
			}
		},
		Entry: func(_, num int) {
			entryOps++
			var n int
			if num < len(entries) {
				n = len(entries[num])
			}
			add(opEntry, uint32(n), 0)
			db.entry(num, len(entries))
		},
		SIMD: &reference.SIMDWalker{
			Entry: func(stream, mode, values, data, table int) {
				// Offset bits count per offset, and per entry operation after the walk, so bits per value includes all their raw bits.
				switch stream {
				case 2:
					offsets = values
				case 4:
					values = offsets
				}
				// Mode 4+t selects dictionary table t, 5+t for the literals, where mode 4 is delta lengths (SPEC_DICT.md 2.3).
				t := mode - 4
				if stream == 5 {
					t--
				}
				s := &ss.Streams[stream]
				s.Entries++
				if t >= 0 {
					s.Modes[modeDict]++
				} else {
					s.Modes[mode]++
				}
				s.Values += uint64(values)
				s.Data += uint64(data)
				s.Table += uint64(table)
				if sd != nil && stream != 4 {
					// Stored, current, a table of the block's own, or dictionary table t.
					col := min(mode, 2)
					if t >= 0 {
						col = 3 + t
					}
					db.tables[min(stream, tableStreams-1)][col]++
				}
			},
			Chunk: func(flags byte, n int) {
				ss.Chunks++
				ss.DeltaChunks += uint64(flags & 1)
				ss.NoOverlapChunks += uint64(flags >> 1 & 1)
				ss.Operations += uint64(n)
				ops += n
			},
		},
	}
	if _, err := reference.WalkBlockDict(rd, block, &w); err != nil {
		return err
	}
	ss.NoMatch += uint64(ops - copies - entryOps)
	// Entry operations of type 4 read their numbers from the offset bits (SPEC_DICT.md 2.4).
	ss.Streams[4].Values += uint64(entryOps)
	ss.Blocks++
	ss.BlockBytes += uint64(len(block) - 1)
	bs.SIMDSize = len(block) - 1
	return nil
}

func mergeBlockIntoReport(rep *fileReport, bs *blockStats, opts statsOpts) {
	for i := range bs.Ops {
		rep.OpTotals[i].merge(&bs.Ops[i])
		// FusedLit is a pseudo-op (one emission per fused copy); don't count
		// in TotalOps which represents real codec operations.
		if i != opFusedLit {
			rep.TotalOps += bs.Ops[i].Count
		}
		rep.TotalOut += bs.Ops[i].OutBytes
		rep.TotalEnc += bs.Ops[i].HeaderBytes
	}
	if bs.ChunkType == chunkMinLZSIMD {
		// Literals and operations share entropy coded streams; only the block size is known.
		rep.TotalEnc += uint64(bs.SIMDSize)
	} else {
		// Literal bodies and fused-lit bytes are in the compressed stream too.
		rep.TotalEnc += bs.Ops[opLiteral].OutBytes + bs.Ops[opFusedLit].OutBytes
	}
	rep.TotalLitBytes += bs.Ops[opLiteral].OutBytes + bs.Ops[opFusedLit].OutBytes
	for _, o := range []int{opCopy1, opCopy2, opCopy2F, opCopy3, opCopy3F, opMatch} {
		rep.TotalCopyBytes += bs.Ops[o].OutBytes
	}
	rep.TotalRepeatBytes += bs.Ops[opRepeat].OutBytes
	rep.TotalEntryBytes += bs.Ops[opEntry].OutBytes + bs.Ops[opEntryF].OutBytes
	if bs.LongestCopy > rep.LongestCopy {
		rep.LongestCopy = bs.LongestCopy
	}
	if bs.LongestLitRun > rep.LongestLitRun {
		rep.LongestLitRun = bs.LongestLitRun
	}
	for i := range bs.RepeatPrev {
		rep.RepeatPrev[i] += bs.RepeatPrev[i]
	}
	if opts.perBlock {
		rep.Blocks = append(rep.Blocks, *bs)
	}
}

// bucket returns the log2 bucket index for v (capped at numHistBuckets-1).
func bucket(v uint32) int {
	if v == 0 {
		return 0
	}
	b := bits.Len32(v) - 1
	if b >= numHistBuckets {
		b = numHistBuckets - 1
	}
	return b
}

func bucketLabel(i int) string {
	if i == 0 {
		return "1"
	}
	if i >= numHistBuckets-1 {
		return fmt.Sprintf(">=%s", abbrevSize(uint64(1)<<i))
	}
	lo := uint64(1) << i
	hi := (uint64(1) << (i + 1)) - 1 // inclusive
	return fmt.Sprintf("%s-%s", abbrevSize(lo), abbrevHi(hi))
}

// abbrevSize abbreviates only clean K/M multiples; below 1K stays raw.
func abbrevSize(v uint64) string {
	if v >= 1<<20 && v%(1<<20) == 0 {
		return fmt.Sprintf("%dM", v>>20)
	}
	if v >= 1024 && v%1024 == 0 {
		return fmt.Sprintf("%dK", v>>10)
	}
	return strconv.FormatUint(v, 10)
}

// abbrevHi renders an inclusive upper bound. When v+1 is a clean K/M boundary,
// display as that abbreviation (technically off by one). Otherwise raw.
func abbrevHi(v uint64) string {
	next := v + 1
	if next >= 1<<20 && next%(1<<20) == 0 {
		return fmt.Sprintf("%dM", next>>20)
	}
	if next >= 1024 && next%1024 == 0 {
		return fmt.Sprintf("%dK", next>>10)
	}
	return strconv.FormatUint(v, 10)
}

// ratioBucket returns 0..10 for compressed/uncompressed ratio.
// 0 = 0-10%, 9 = 90-100%, 10 = >100% (expanded).
func ratioBucket(uncomp, comp int) int {
	if uncomp <= 0 {
		return 10
	}
	r := comp * 100 / uncomp
	if r >= 100 {
		return 10
	}
	return r / 10
}

func clampHdr(n int) int {
	if n < 0 {
		return 0
	}
	if n > 7 {
		return 7
	}
	return n
}

// ============================================================================
// JSON output
// ============================================================================

type jsonReport struct {
	Files []jsonFile `json:"files"`
}

type jsonFile struct {
	Name              string               `json:"name"`
	InputSize         int64                `json:"inputSize"`
	Format            string               `json:"format"`
	Elapsed           string               `json:"elapsed"`
	Totals            jsonTotals           `json:"totals"`
	Ops               []jsonOp             `json:"ops"`
	FusedLitBreakdown []jsonFusedBreakdown `json:"fusedLitBreakdown,omitempty"`
	RepeatLineage     []jsonRepeatLineage  `json:"repeatLineage,omitempty"`
	Stream            *jsonStream          `json:"stream,omitempty"`
	SIMD              *jsonSIMD            `json:"simd,omitempty"`
	BlockTypes        []jsonBlockType      `json:"blockTypes,omitempty"`
	OutputBySource    *jsonSources         `json:"outputBySource,omitempty"`
	Dictionaries      []jsonDict           `json:"dictionaries,omitempty"`
	MoreDictionaries  int                  `json:"moreDictionaries,omitempty"`
	Blocks            []jsonBlock          `json:"blocks,omitempty"`
}

type jsonBlockType struct {
	Type            int    `json:"type"`
	Name            string `json:"name"`
	Blocks          uint64 `json:"blocks"`
	OutputBytes     uint64 `json:"outputBytes"`
	CompressedBytes uint64 `json:"compressedBytes"`
}

// jsonSources is the output of blocks by source. Matches are those within the output, and from the content.
type jsonSources struct {
	Literals       uint64 `json:"literals"`
	OutputMatches  uint64 `json:"outputMatches"`
	ContentMatches uint64 `json:"contentMatches"`
	Entries        uint64 `json:"phrases"`
}

type jsonDict struct {
	ID             string          `json:"id"`
	Given          bool            `json:"given,omitempty"`
	Included       uint64          `json:"included"`
	Named          uint64          `json:"named"`
	StoredSize     int             `json:"storedSize"`
	ContentSize    int             `json:"contentSize"`
	RepeatPosition int             `json:"repeatPosition"`
	PhraseEntries  int             `json:"phrases"`
	PhraseBytes    int             `json:"phraseBytes"`
	Tables         [5]int          `json:"tables"`
	BlockTypes     []jsonBlockType `json:"blockTypes"`
	OutputBySource jsonSources     `json:"outputBySource"`
	Content        jsonContent     `json:"content"`
	PhraseBook     *jsonPhraseBook `json:"phraseBook,omitempty"`
	TableUse       []jsonTableUse  `json:"tableUse,omitempty"`
}

type jsonContent struct {
	CopiedFrom    int          `json:"copiedFrom"`
	CopiedFromPct float64      `json:"copiedFromPct"`
	Matches       uint64       `json:"matches"`
	OutputBytes   uint64       `json:"outputBytes"`
	Reach         []jsonBucket `json:"reach,omitempty"`
}

type jsonPhraseBook struct {
	Uses           uint64      `json:"uses"`
	UsesBelowCount uint64      `json:"usesBelowCount"`
	OutputBytes    uint64      `json:"outputBytes"`
	EntriesUsed    int         `json:"phrasesUsed"`
	EntriesUsedPct float64     `json:"phrasesUsedPct"`
	Cover          []jsonCover `json:"cover,omitempty"`
	BeyondCount    uint64      `json:"beyondCount"`
	Entries        []jsonEntry `json:"phrases,omitempty"`
}

// jsonCover is the number of most used phrases that make a share of the uses below the count.
type jsonCover struct {
	UsesPct uint64 `json:"usesPct"`
	Entries int    `json:"phrases"`
}

type jsonEntry struct {
	Entry  int    `json:"phrase"`
	Uses   uint64 `json:"uses"`
	Length int    `json:"length"`
	Bytes  uint64 `json:"bytes"`
	Text   string `json:"text"`
}

type jsonTableUse struct {
	Stream     string   `json:"stream"`
	Stored     uint64   `json:"stored"`
	Current    uint64   `json:"current"`
	Own        uint64   `json:"own"`
	Dictionary []uint64 `json:"dictionaryTables,omitempty"`
}

type jsonSIMD struct {
	Blocks          uint64           `json:"blocks"`
	BlockBytes      uint64           `json:"blockBytes"`
	Chunks          uint64           `json:"chunks"`
	DeltaChunks     uint64           `json:"deltaChunks"`
	NoOverlapChunks uint64           `json:"noOverlapChunks"`
	Operations      uint64           `json:"operations"`
	NoMatch         uint64           `json:"noMatch"`
	OtherBytes      uint64           `json:"otherBytes"`
	Streams         []jsonSIMDStream `json:"streams"`
}

type jsonSIMDStream struct {
	Name         string            `json:"name"`
	Entries      uint64            `json:"entries"`
	Values       uint64            `json:"values"`
	DataBytes    uint64            `json:"dataBytes"`
	TableBytes   uint64            `json:"tableBytes"`
	BitsPerValue float64           `json:"bitsPerValue"`
	Modes        map[string]uint64 `json:"modes"`
}

type jsonTotals struct {
	Ops            uint64  `json:"ops"`
	OutputBytes    uint64  `json:"outputBytes"`
	EncodingBytes  uint64  `json:"encodingBytes"`
	BytesPerOutput float64 `json:"bytesPerOutput"`
	OutputPerOp    float64 `json:"outputPerOp"`
	OpsPerKBOutput float64 `json:"opsPerKBOutput"`
	LiteralBytes   uint64  `json:"literalBytes"`
	LiteralPct     float64 `json:"literalPct"`
	CopyBytes      uint64  `json:"copyBytes"`
	CopyPct        float64 `json:"copyPct"`
	RepeatBytes    uint64  `json:"repeatBytes"`
	RepeatPct      float64 `json:"repeatPct"`
	EntryBytes     uint64  `json:"phraseBytes,omitempty"`
	EntryPct       float64 `json:"phrasePct,omitempty"`
	LongestCopy    uint32  `json:"longestCopy"`
	LongestLitRun  uint32  `json:"longestLitRun"`
}

type jsonOp struct {
	Type           string        `json:"type"`
	Count          uint64        `json:"count"`
	OutBytes       uint64        `json:"outBytes"`
	EncBytes       uint64        `json:"encBytes"`
	HeaderBytes    uint64        `json:"headerBytes"`
	AvgOut         float64       `json:"avgOut"`
	AvgEnc         float64       `json:"avgEnc"`
	PctOps         float64       `json:"pctOps,omitempty"`
	PctOut         float64       `json:"pctOut"`
	PctEnc         float64       `json:"pctEnc"`
	Saved          int64         `json:"saved"`
	MinLen         uint32        `json:"minLen,omitempty"`
	MaxLen         uint32        `json:"maxLen,omitempty"`
	AvgLen         float64       `json:"avgLen,omitempty"`
	MinOff         uint32        `json:"minOff,omitempty"`
	MaxOff         uint32        `json:"maxOff,omitempty"`
	AvgOff         float64       `json:"avgOff,omitempty"`
	HeaderSizeHist []jsonHdrSize `json:"headerSizeHist,omitempty"`
	LenHist        []jsonBucket  `json:"lenHist,omitempty"`
	OffHist        []jsonBucket  `json:"offHist,omitempty"`
}

type jsonHdrSize struct {
	Bytes int    `json:"bytes"`
	Count uint64 `json:"count"`
}

type jsonBucket struct {
	Label string  `json:"label"`
	Lo    uint64  `json:"lo"`
	Hi    uint64  `json:"hi,omitempty"` // 0 = open-ended
	Count uint64  `json:"count"`
	Pct   float64 `json:"pct"`
}

type jsonFusedBreakdown struct {
	Type     string         `json:"type"`
	Count    uint64         `json:"count"`
	Bytes    uint64         `json:"bytes"`
	AvgBytes float64        `json:"avgBytes"`
	Lengths  []jsonFusedLen `json:"lengths"`
}

type jsonFusedLen struct {
	Length int     `json:"length"`
	Count  uint64  `json:"count"`
	Pct    float64 `json:"pct"`
}

type jsonRepeatLineage struct {
	PrevType string  `json:"prevType"`
	Count    uint64  `json:"count"`
	Pct      float64 `json:"pct"`
}

type jsonStream struct {
	DeclaredMaxBlockSize int               `json:"declaredMaxBlockSize"`
	StreamIdentifiers    int               `json:"streamIdentifiers"`
	DictionaryStreams    int               `json:"dictionaryStreams,omitempty"`
	Blocks               jsonStreamBlocks  `json:"blocks"`
	ChunkTypes           []jsonChunkType   `json:"chunkTypes"`
	CompBlockSizeHist    []jsonBucket      `json:"compressedBlockSizeHist,omitempty"`
	UncompBlockSizeHist  []jsonBucket      `json:"uncompressedBlockSizeHist,omitempty"`
	RatioHist            []jsonRatioBucket `json:"ratioHist,omitempty"`
}

type jsonStreamBlocks struct {
	Minlz           uint64 `json:"minlz"`
	CrcUncompressed uint64 `json:"crcUncompressed"`
	CrcCompressed   uint64 `json:"crcCompressed"`
	Simd            uint64 `json:"simd"`
	Uncompressed    uint64 `json:"uncompressed"`
	LegacyS2        uint64 `json:"legacyS2"`
}

type jsonChunkType struct {
	ID    string `json:"id"`
	Name  string `json:"name"`
	Count uint64 `json:"count"`
	Bytes uint64 `json:"bytes"`
}

type jsonRatioBucket struct {
	Label string `json:"label"`
	Count uint64 `json:"count"`
}

type jsonBlock struct {
	Index      int           `json:"index"`
	ChunkType  string        `json:"chunkType"`
	CompSize   int           `json:"compSize"`
	UncompSize int           `json:"uncompSize"`
	RatioPct   float64       `json:"ratioPct"`
	Ops        uint64        `json:"ops"`
	OpCounts   []jsonOpCount `json:"opCounts"`
}

type jsonOpCount struct {
	Type  string `json:"type"`
	Count uint64 `json:"count"`
}

func buildJSONFile(rep *fileReport, opts statsOpts) jsonFile {
	jf := jsonFile{
		Name:      rep.Name,
		InputSize: rep.InputSize,
		Format:    rep.Format,
		Elapsed:   rep.Elapsed,
	}

	jf.Totals = jsonTotals{
		Ops:           rep.TotalOps,
		OutputBytes:   rep.TotalOut,
		EncodingBytes: rep.TotalEnc,
		LiteralBytes:  rep.TotalLitBytes,
		CopyBytes:     rep.TotalCopyBytes,
		RepeatBytes:   rep.TotalRepeatBytes,
		LongestCopy:   rep.LongestCopy,
		LongestLitRun: rep.LongestLitRun,
	}
	if rep.TotalOut > 0 {
		jf.Totals.BytesPerOutput = float64(rep.TotalEnc) / float64(rep.TotalOut)
		jf.Totals.LiteralPct = float64(rep.TotalLitBytes) * 100 / float64(rep.TotalOut)
		jf.Totals.CopyPct = float64(rep.TotalCopyBytes) * 100 / float64(rep.TotalOut)
		jf.Totals.RepeatPct = float64(rep.TotalRepeatBytes) * 100 / float64(rep.TotalOut)
		jf.Totals.EntryBytes = rep.TotalEntryBytes
		jf.Totals.EntryPct = float64(rep.TotalEntryBytes) * 100 / float64(rep.TotalOut)
	}
	if rep.TotalOps > 0 {
		jf.Totals.OutputPerOp = float64(rep.TotalOut) / float64(rep.TotalOps)
		if rep.TotalOut > 0 {
			jf.Totals.OpsPerKBOutput = float64(rep.TotalOps) * 1024 / float64(rep.TotalOut)
		}
	}

	for i := range numOpTypes {
		s := &rep.OpTotals[i]
		if s.Count == 0 {
			continue
		}
		enc := s.HeaderBytes
		if i == opLiteral || i == opFusedLit {
			enc += s.OutBytes
		}
		jo := jsonOp{
			Type:        opNames[i],
			Count:       s.Count,
			OutBytes:    s.OutBytes,
			EncBytes:    enc,
			HeaderBytes: s.HeaderBytes,
			MinLen:      s.MinLen,
			MaxLen:      s.MaxLen,
			AvgOut:      float64(s.OutBytes) / float64(s.Count),
			AvgEnc:      float64(enc) / float64(s.Count),
		}
		if s.SumLen > 0 {
			jo.AvgLen = float64(s.SumLen) / float64(s.Count)
		}
		if rep.TotalOps > 0 && i != opFusedLit {
			jo.PctOps = float64(s.Count) * 100 / float64(rep.TotalOps)
		}
		if rep.TotalOut > 0 {
			jo.PctOut = float64(s.OutBytes) * 100 / float64(rep.TotalOut)
		}
		if rep.TotalEnc > 0 {
			jo.PctEnc = float64(enc) * 100 / float64(rep.TotalEnc)
		}
		if rep.SIMD.Blocks > 0 {
			// Operations of SIMD blocks have no encoding of their own; see the SIMD streams.
			jo.EncBytes, jo.AvgEnc, jo.PctEnc = 0, 0, 0
		}
		if i != opLiteral && i != opFusedLit && rep.SIMD.Blocks == 0 {
			jo.Saved = int64(s.OutBytes) - int64(enc)
		}
		if hasOffset(i) {
			jo.MinOff = s.MinOff
			jo.MaxOff = s.MaxOff
			if s.SumOff > 0 {
				jo.AvgOff = float64(s.SumOff) / float64(s.Count)
			}
		}
		if !opts.noHist {
			jo.LenHist = buildJSONBuckets(s.LenHist[:], s.Count)
			if hasOffset(i) {
				jo.OffHist = buildJSONBuckets(s.OffHist[:], s.Count)
			}
		}
		if i != opFusedLit {
			for n := 1; n <= 7; n++ {
				if s.HeaderSizeHist[n] > 0 {
					jo.HeaderSizeHist = append(jo.HeaderSizeHist, jsonHdrSize{Bytes: n, Count: s.HeaderSizeHist[n]})
				}
			}
		}
		jf.Ops = append(jf.Ops, jo)
	}

	for _, i := range []int{opCopy2F, opCopy3F, opEntryF} {
		s := &rep.OpTotals[i]
		if s.Count == 0 {
			continue
		}
		fb := jsonFusedBreakdown{
			Type:     opNames[i],
			Count:    s.Count,
			Bytes:    s.FusedLitBytes,
			AvgBytes: float64(s.FusedLitBytes) / float64(s.Count),
		}
		for n := 1; n <= 4; n++ {
			if s.FusedLenHist[n] == 0 {
				continue
			}
			fb.Lengths = append(fb.Lengths, jsonFusedLen{
				Length: n,
				Count:  s.FusedLenHist[n],
				Pct:    float64(s.FusedLenHist[n]) * 100 / float64(s.Count),
			})
		}
		jf.FusedLitBreakdown = append(jf.FusedLitBreakdown, fb)
	}

	if rep.OpTotals[opRepeat].Count > 0 {
		var total uint64
		for i := range numOpTypes {
			total += rep.RepeatPrev[i]
		}
		for i := range numOpTypes {
			c := rep.RepeatPrev[i]
			if c == 0 {
				continue
			}
			var pct float64
			if total > 0 {
				pct = float64(c) * 100 / float64(total)
			}
			jf.RepeatLineage = append(jf.RepeatLineage, jsonRepeatLineage{
				PrevType: opNames[i],
				Count:    c,
				Pct:      pct,
			})
		}
	}

	if rep.Format == "stream" {
		js := &jsonStream{
			DeclaredMaxBlockSize: rep.Stream.DeclaredMaxBlk,
			StreamIdentifiers:    rep.Stream.StreamIDCount,
			DictionaryStreams:    rep.Stream.DictStreams,
			Blocks: jsonStreamBlocks{
				Minlz:           rep.Stream.MinlzBlocks,
				CrcUncompressed: rep.Stream.CrcMode02,
				CrcCompressed:   rep.Stream.CrcMode03,
				Simd:            rep.Stream.SimdBlocks,
				Uncompressed:    rep.Stream.UncompBlocks,
				LegacyS2:        rep.Stream.LegacyBlocks,
			},
		}
		for i := range 256 {
			if rep.Stream.ChunkCount[i] == 0 {
				continue
			}
			js.ChunkTypes = append(js.ChunkTypes, jsonChunkType{
				ID:    fmt.Sprintf("0x%02x", i),
				Name:  chunkTypeName(byte(i)),
				Count: rep.Stream.ChunkCount[i],
				Bytes: rep.Stream.ChunkBytes[i],
			})
		}
		if !opts.noHist {
			js.CompBlockSizeHist = buildJSONBuckets(rep.Stream.BlockSizeHist[:], sumU64(rep.Stream.BlockSizeHist[:]))
			js.UncompBlockSizeHist = buildJSONBuckets(rep.Stream.UncompSizeHist[:], sumU64(rep.Stream.UncompSizeHist[:]))
			ratioLabels := []string{"0-10%", "10-20%", "20-30%", "30-40%", "40-50%", "50-60%", "60-70%", "70-80%", "80-90%", "90-100%", ">=100%"}
			for i, l := range ratioLabels {
				if rep.Stream.RatioBuckets[i] == 0 {
					continue
				}
				js.RatioHist = append(js.RatioHist, jsonRatioBucket{Label: l, Count: rep.Stream.RatioBuckets[i]})
			}
		}
		jf.Stream = js
	}

	if ss := &rep.SIMD; ss.Blocks > 0 {
		js := &jsonSIMD{
			Blocks:          ss.Blocks,
			BlockBytes:      ss.BlockBytes,
			Chunks:          ss.Chunks,
			DeltaChunks:     ss.DeltaChunks,
			NoOverlapChunks: ss.NoOverlapChunks,
			Operations:      ss.Operations,
			NoMatch:         ss.NoMatch,
			OtherBytes:      ss.otherBytes(),
		}
		for i, st := range ss.Streams {
			jst := jsonSIMDStream{
				Name:         simdStreamNames[i],
				Entries:      st.Entries,
				Values:       st.Values,
				DataBytes:    st.Data,
				TableBytes:   st.Table,
				BitsPerValue: st.bitsPerValue(),
				Modes:        map[string]uint64{},
			}
			for m, n := range st.Modes {
				if n > 0 {
					jst.Modes[simdModeNames[m]] = n
				}
			}
			js.Streams = append(js.Streams, jst)
		}
		jf.SIMD = js
	}

	if rep.hasDicts() {
		jf.BlockTypes = jsonBlockTypes(rep.BlockTypes[:])
		jf.OutputBySource = &jsonSources{rep.TotalLitBytes, rep.TotalCopyBytes + rep.TotalRepeatBytes - rep.ContentBytes, rep.ContentBytes, rep.TotalEntryBytes}
		for _, r := range rep.Dicts {
			jf.Dictionaries = append(jf.Dictionaries, buildJSONDict(r, opts))
		}
		jf.MoreDictionaries = rep.MoreDicts
	}

	if opts.perBlock {
		for bi := range rep.Blocks {
			b := &rep.Blocks[bi]
			jb := jsonBlock{
				Index:      b.Index,
				ChunkType:  fmt.Sprintf("0x%02x", b.ChunkType),
				CompSize:   b.CompSize,
				UncompSize: b.UncompSize,
				Ops:        b.totalOps(),
			}
			if b.UncompSize > 0 {
				jb.RatioPct = float64(b.CompSize) * 100 / float64(b.UncompSize)
			}
			for i := range numOpTypes {
				if b.Ops[i].Count == 0 {
					continue
				}
				jb.OpCounts = append(jb.OpCounts, jsonOpCount{
					Type:  opNames[i],
					Count: b.Ops[i].Count,
				})
			}
			jf.Blocks = append(jf.Blocks, jb)
		}
	}

	return jf
}

// jsonBlockTypes returns the block types with blocks.
func jsonBlockTypes(types []typeStats) []jsonBlockType {
	var out []jsonBlockType
	for t, s := range types {
		if s.Blocks > 0 {
			out = append(out, jsonBlockType{Type: t, Name: blockTypeNames[t], Blocks: s.Blocks, OutputBytes: s.Out, CompressedBytes: s.Comp})
		}
	}
	return out
}

func buildJSONDict(r *dictReport, opts statsOpts) jsonDict {
	i := r.Info
	jd := jsonDict{
		ID:             dictIDString(r.ID),
		Given:          r.Given,
		Included:       r.Included,
		Named:          r.Named,
		StoredSize:     r.Size,
		ContentSize:    i.ContentSize,
		RepeatPosition: i.RepeatPosition,
		PhraseEntries:  i.PhraseEntries,
		PhraseBytes:    i.PhraseBytes,
		Tables:         i.Tables,
		BlockTypes:     jsonBlockTypes(r.Types[:]),
		OutputBySource: jsonSources{r.Literals, r.Matches - r.Content, r.Content, r.Entries},
	}
	matches := sumU64(r.Reach[:])
	jd.Content = jsonContent{CopiedFrom: r.covered(), Matches: matches, OutputBytes: r.Content}
	if i.ContentSize > 0 {
		jd.Content.CopiedFromPct = float64(jd.Content.CopiedFrom) * 100 / float64(i.ContentSize)
	}
	if !opts.noHist {
		jd.Content.Reach = buildJSONBuckets(r.Reach[:], matches)
	}
	if r.Uses != nil {
		p := r.phraseUse(opts.allEntries)
		pb := &jsonPhraseBook{Uses: p.uses + r.Beyond, UsesBelowCount: p.uses, OutputBytes: p.bytes, EntriesUsed: p.used, BeyondCount: r.Beyond}
		if len(r.Uses) > 0 {
			pb.EntriesUsedPct = float64(p.used) * 100 / float64(len(r.Uses))
		}
		if p.uses > 0 {
			for k, pct := range coverPcts {
				pb.Cover = append(pb.Cover, jsonCover{UsesPct: pct, Entries: p.cover[k]})
			}
		}
		for _, n := range p.list {
			e := r.entries[n]
			pb.Entries = append(pb.Entries, jsonEntry{Entry: n, Uses: r.Uses[n], Length: len(e), Bytes: r.Uses[n] * uint64(len(e)), Text: strconv.Quote(string(e))})
		}
		jd.PhraseBook = pb
	}
	cols := len(r.tableColumns())
	for k, t := range r.Tables {
		if sumU64(t[:]) > 0 {
			jd.TableUse = append(jd.TableUse, jsonTableUse{Stream: tableStreamName(k), Stored: t[0], Current: t[1], Own: t[2], Dictionary: t[3:cols]})
		}
	}
	return jd
}

func buildJSONBuckets(h []uint64, total uint64) []jsonBucket {
	var out []jsonBucket
	for i, c := range h {
		if c == 0 {
			continue
		}
		var pct float64
		if total > 0 {
			pct = float64(c) * 100 / float64(total)
		}
		var lo, hi uint64
		switch {
		case i == 0:
			lo, hi = 1, 1
		case i >= numHistBuckets-1:
			lo = uint64(1) << i
			// hi left 0 = open-ended
		default:
			lo = uint64(1) << i
			hi = (uint64(1) << (i + 1)) - 1
		}
		out = append(out, jsonBucket{
			Label: bucketLabel(i),
			Lo:    lo,
			Hi:    hi,
			Count: c,
			Pct:   pct,
		})
	}
	return out
}

// ============================================================================
// Renderers
// ============================================================================

func renderText(w io.Writer, rep *fileReport, opts statsOpts) {
	bw := bufio.NewWriter(w)
	defer bw.Flush()

	if !opts.quiet {
		fmt.Fprintf(bw, "\n========== %s ==========\n", rep.Name)
		fmt.Fprintf(bw, "Input size:  %s (%d bytes)\n", humanSize(rep.InputSize), rep.InputSize)
		fmt.Fprintf(bw, "Format:      %s\n", rep.Format)
		fmt.Fprintf(bw, "Elapsed:     %s\n", rep.Elapsed)
	}

	if rep.Format == "stream" {
		renderStreamSummary(bw, &rep.Stream)
	}
	if rep.SIMD.Blocks > 0 {
		renderSIMD(bw, &rep.SIMD)
	}
	if rep.hasDicts() {
		renderDicts(bw, rep, opts)
	}

	// Aggregate compression
	fmt.Fprintln(bw, "\n--- Aggregate ---")
	fmt.Fprintf(bw, "Total ops:        %d\n", rep.TotalOps)
	fmt.Fprintf(bw, "Output bytes:     %s (%d)\n", humanSize(int64(rep.TotalOut)), rep.TotalOut)
	fmt.Fprintf(bw, "Encoding bytes:   %s (%d)  (headers + literal bodies + fused lits + SIMD blocks)\n", humanSize(int64(rep.TotalEnc)), rep.TotalEnc)
	if rep.TotalOut > 0 {
		fmt.Fprintf(bw, "Bytes/output:     %.4f  (lower = better)\n", float64(rep.TotalEnc)/float64(rep.TotalOut))
		fmt.Fprintf(bw, "Output/op:        %.2f bytes/op\n", float64(rep.TotalOut)/float64(rep.TotalOps))
		fmt.Fprintf(bw, "Ops/KB out:       %.2f\n", float64(rep.TotalOps)*1024/float64(rep.TotalOut))
		fmt.Fprintf(bw, "Literal bytes:    %s  (%.1f%% of output)\n", humanSize(int64(rep.TotalLitBytes)), float64(rep.TotalLitBytes)*100/float64(rep.TotalOut))
		fmt.Fprintf(bw, "Copy bytes:       %s  (%.1f%%)\n", humanSize(int64(rep.TotalCopyBytes)), float64(rep.TotalCopyBytes)*100/float64(rep.TotalOut))
		fmt.Fprintf(bw, "Repeat bytes:     %s  (%.1f%%)\n", humanSize(int64(rep.TotalRepeatBytes)), float64(rep.TotalRepeatBytes)*100/float64(rep.TotalOut))
		if rep.TotalEntryBytes > 0 {
			fmt.Fprintf(bw, "Phrase bytes:     %s  (%.1f%%)\n", humanSize(int64(rep.TotalEntryBytes)), float64(rep.TotalEntryBytes)*100/float64(rep.TotalOut))
		}
	}
	fmt.Fprintf(bw, "Longest copy:     %d bytes\n", rep.LongestCopy)
	fmt.Fprintf(bw, "Longest lit run:  %d bytes\n", rep.LongestLitRun)

	// Per-op table
	fmt.Fprintln(bw, "\n--- Per-op breakdown ---")
	fmt.Fprintf(bw, "%-8s %10s %6s %12s %6s %12s %6s %8s %8s %12s\n",
		"Type", "Count", "%Ops", "OutBytes", "%Out", "EncBytes", "%Enc", "AvgOut", "AvgEnc", "Saved")
	for i := range numOpTypes {
		s := &rep.OpTotals[i]
		if s.Count == 0 {
			continue
		}
		pctOut := float64(s.OutBytes) * 100 / float64(rep.TotalOut)
		encTotal := s.HeaderBytes
		if i == opLiteral || i == opFusedLit {
			encTotal += s.OutBytes
		}
		pctEnc := float64(encTotal) * 100 / float64(rep.TotalEnc)
		avgOut := float64(s.OutBytes) / float64(s.Count)
		avgEnc := float64(encTotal) / float64(s.Count)
		var saved int64
		if i != opLiteral && i != opFusedLit {
			saved = int64(s.OutBytes) - int64(encTotal)
		}
		// FusedLit is a pseudo-op derived from Copy2-F/Copy3-F counts and is
		// excluded from TotalOps, so a %Ops figure would inflate the column past 100%.
		pctOpsStr := "      —"
		if i != opFusedLit {
			pctOpsStr = fmt.Sprintf("%5.1f%% ", float64(s.Count)*100/float64(rep.TotalOps))
		}
		encStr := fmt.Sprintf("%12d %5.1f%%", encTotal, pctEnc)
		avgEncStr, savedStr := fmt.Sprintf("%8.2f", avgEnc), strconv.FormatInt(saved, 10)
		if rep.SIMD.Blocks > 0 {
			// Operations of SIMD blocks have no encoding of their own; see the SIMD streams.
			encStr, avgEncStr, savedStr = fmt.Sprintf("%12s %6s", "—", "—"), fmt.Sprintf("%8s", "—"), "—"
		}
		fmt.Fprintf(bw, "%-8s %10d %s %12d %5.1f%% %s %8.2f %s %12s\n",
			opNames[i], s.Count, pctOpsStr, s.OutBytes, pctOut, encStr, avgOut, avgEncStr, savedStr)
	}

	// Fused stats
	if rep.OpTotals[opCopy2F].Count > 0 || rep.OpTotals[opCopy3F].Count > 0 || rep.OpTotals[opEntryF].Count > 0 {
		fmt.Fprintln(bw, "\n--- Fused literal stats ---")
		for _, i := range []int{opCopy2F, opCopy3F, opEntryF} {
			s := &rep.OpTotals[i]
			if s.Count == 0 {
				continue
			}
			fmt.Fprintf(bw, "%s: %d ops, %d fused-lit bytes (%.2f avg/op)\n",
				opNames[i], s.Count, s.FusedLitBytes, float64(s.FusedLitBytes)/float64(s.Count))
			for n := 0; n <= 4; n++ {
				if s.FusedLenHist[n] == 0 {
					continue
				}
				fmt.Fprintf(bw, "    lit=%d: %d (%.1f%%)\n", n, s.FusedLenHist[n], float64(s.FusedLenHist[n])*100/float64(s.Count))
			}
		}
	}

	// Header-size dist. FusedLit and SIMD operations have no headers.
	var withHdr []int
	for i := range numOpTypes {
		if sumU64(rep.OpTotals[i].HeaderSizeHist[:]) > 0 {
			withHdr = append(withHdr, i)
		}
	}
	if len(withHdr) > 0 {
		fmt.Fprintln(bw, "\n--- Header-size distribution (bytes/op) ---")
		fmt.Fprintf(bw, "%-8s", "Type")
		for n := 1; n <= 7; n++ {
			fmt.Fprintf(bw, " %8d", n)
		}
		fmt.Fprintln(bw)
	}
	for _, i := range withHdr {
		fmt.Fprintf(bw, "%-8s", opNames[i])
		for n := 1; n <= 7; n++ {
			fmt.Fprintf(bw, " %8d", rep.OpTotals[i].HeaderSizeHist[n])
		}
		fmt.Fprintln(bw)
	}

	// Repeat lineage
	if rep.OpTotals[opRepeat].Count > 0 {
		fmt.Fprintln(bw, "\n--- Repeat lineage (op preceding each repeat) ---")
		total := uint64(0)
		for i := range numOpTypes {
			total += rep.RepeatPrev[i]
		}
		for i := range numOpTypes {
			c := rep.RepeatPrev[i]
			if c == 0 {
				continue
			}
			fmt.Fprintf(bw, "%-8s %10d  %5.1f%%\n", opNames[i], c, float64(c)*100/float64(total))
		}
	}

	if !opts.noHist {
		// Length histograms
		fmt.Fprintln(bw, "\n--- Length histograms (log2 buckets) ---")
		for i := range numOpTypes {
			s := &rep.OpTotals[i]
			if s.Count == 0 {
				continue
			}
			fmt.Fprintf(bw, "\n%s: count=%d  min=%d max=%d avg=%.2f\n", opNames[i], s.Count, s.MinLen, s.MaxLen, float64(s.SumLen)/float64(s.Count))
			renderHist(bw, s.LenHist[:], s.Count)
		}

		// Offset histograms
		fmt.Fprintln(bw, "\n--- Offset histograms (log2 buckets) ---")
		for i := range numOpTypes {
			if !hasOffset(i) {
				continue
			}
			s := &rep.OpTotals[i]
			if s.Count == 0 {
				continue
			}
			fmt.Fprintf(bw, "\n%s: count=%d  min=%d max=%d avg=%.2f\n", opNames[i], s.Count, s.MinOff, s.MaxOff, float64(s.SumOff)/float64(s.Count))
			renderHist(bw, s.OffHist[:], s.Count)
		}
	}

	if rep.Format == "stream" && !opts.noHist {
		fmt.Fprintln(bw, "\n--- Block size histogram (compressed chunk bytes) ---")
		renderHist(bw, rep.Stream.BlockSizeHist[:], sumU64(rep.Stream.BlockSizeHist[:]))
		fmt.Fprintln(bw, "\n--- Block size histogram (uncompressed bytes) ---")
		renderHist(bw, rep.Stream.UncompSizeHist[:], sumU64(rep.Stream.UncompSizeHist[:]))
		fmt.Fprintln(bw, "\n--- Per-block ratio buckets (comp/uncomp) ---")
		ratioLabels := []string{"0-10%", "10-20%", "20-30%", "30-40%", "40-50%", "50-60%", "60-70%", "70-80%", "80-90%", "90-100%", ">=100%"}
		total := sumU64(rep.Stream.RatioBuckets[:])
		for i, l := range ratioLabels {
			c := rep.Stream.RatioBuckets[i]
			if c == 0 {
				continue
			}
			fmt.Fprintf(bw, "  %-8s %8d  %s\n", l, c, bar(c, total, 40))
		}
	}

	if opts.perBlock && len(rep.Blocks) > 0 {
		ops, names := rep.opTypes(), "L/R/C1/C2/C2F/C3/C3F/FL/M"
		if ops > opEntry {
			names += "/P/PF"
		}
		fmt.Fprintln(bw, "\n--- Per-block summary ---")
		fmt.Fprintf(bw, "%-6s %-6s %10s %10s %7s %8s   %s\n",
			"idx", "ct", "comp", "uncomp", "ratio", "ops", names)
		for _, b := range rep.Blocks {
			ratio := 0.0
			if b.UncompSize > 0 {
				ratio = float64(b.CompSize) * 100 / float64(b.UncompSize)
			}
			counts := make([]string, ops)
			for i := range counts {
				counts[i] = strconv.FormatUint(b.Ops[i].Count, 10)
			}
			fmt.Fprintf(bw, "%-6d 0x%02x   %10d %10d %6.1f%% %8d   %s\n",
				b.Index, b.ChunkType, b.CompSize, b.UncompSize, ratio, b.totalOps(),
				strings.Join(counts, "/"))
		}
	}
}

func renderStreamSummary(bw *bufio.Writer, ss *streamStats) {
	fmt.Fprintln(bw, "\n--- Stream ---")
	fmt.Fprintf(bw, "Declared max block size: %s\n", humanSize(int64(ss.DeclaredMaxBlk)))
	fmt.Fprintf(bw, "Stream identifiers seen: %d\n", ss.StreamIDCount)
	if ss.DictStreams > 0 {
		fmt.Fprintf(bw, "With a dictionary:       %d\n", ss.DictStreams)
	}
	fmt.Fprintf(bw, "MinLZ blocks:            %d  (0x02 CRC-uncomp: %d, 0x03 CRC-comp: %d)\n",
		ss.MinlzBlocks, ss.CrcMode02, ss.CrcMode03)
	if ss.SimdBlocks > 0 {
		fmt.Fprintf(bw, "SIMD blocks:             %d\n", ss.SimdBlocks)
	}
	fmt.Fprintf(bw, "Uncompressed blocks:     %d\n", ss.UncompBlocks)
	if ss.LegacyBlocks > 0 {
		fmt.Fprintf(bw, "Legacy S2 blocks:        %d\n", ss.LegacyBlocks)
	}

	fmt.Fprintln(bw, "\nChunk type breakdown:")
	type ctRow struct{ id, count, bytes uint64 }
	var rows []ctRow
	for i := range 256 {
		if ss.ChunkCount[i] == 0 {
			continue
		}
		rows = append(rows, ctRow{uint64(i), ss.ChunkCount[i], ss.ChunkBytes[i]})
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].id < rows[j].id })
	fmt.Fprintf(bw, "  %-4s %-22s %10s %14s\n", "id", "name", "count", "bytes")
	for _, r := range rows {
		fmt.Fprintf(bw, "  0x%02x %-22s %10d %14d\n", r.id, chunkTypeName(byte(r.id)), r.count, r.bytes)
	}
}

func renderSIMD(bw *bufio.Writer, ss *simdStats) {
	fmt.Fprintln(bw, "\n--- SIMD blocks ---")
	fmt.Fprintf(bw, "Blocks:      %d, %s (%d bytes)\n", ss.Blocks, humanSize(int64(ss.BlockBytes)), ss.BlockBytes)
	fmt.Fprintf(bw, "Chunks:      %d (delta literals: %d, no overlap: %d)\n", ss.Chunks, ss.DeltaChunks, ss.NoOverlapChunks)
	fmt.Fprintf(bw, "Operations:  %d (without a match: %d)\n", ss.Operations, ss.NoMatch)
	pct := func(n uint64) float64 { return float64(n) * 100 / float64(max(ss.BlockBytes, 1)) }
	n, names := ss.modes(), "Stored/Current/Code/Class/Delta"
	if n > modeDict {
		names += "/Dict"
	}
	fmt.Fprintf(bw, "\n%-16s %8s %12s %12s %10s %6s %8s   %s\n", "Stream", "Entries", "Values", "DataBytes", "TableBytes", "%Blk", "Bits/val", names)
	for i, st := range ss.Streams {
		modes := make([]string, n)
		for m := range modes {
			modes[m] = strconv.FormatUint(st.Modes[m], 10)
		}
		fmt.Fprintf(bw, "%-16s %8d %12d %12d %10d %5.1f%% %8.3f   %s\n", simdStreamNames[i], st.Entries, st.Values, st.Data, st.Table,
			pct(st.Data+st.Table), st.bitsPerValue(), strings.Join(modes, "/"))
	}
	fmt.Fprintf(bw, "%-16s %8s %12s %12d %10s %5.1f%%\n", "headers/records", "", "", ss.otherBytes(), "", pct(ss.otherBytes()))
}

// hasDicts reports whether rep has dictionaries.
func (rep *fileReport) hasDicts() bool {
	return len(rep.Dicts) > 0 || rep.MoreDicts > 0
}

// opTypes returns the number of op types to report: entries only with dictionaries,
// which keeps the output of files without them.
func (rep *fileReport) opTypes() int {
	if rep.hasDicts() {
		return numOpTypes
	}
	return opEntry
}

// modes returns the number of modes to report: dictionary tables only if records selected one.
func (ss *simdStats) modes() int {
	for _, st := range ss.Streams {
		if st.Modes[modeDict] > 0 {
			return len(simdModeNames)
		}
	}
	return modeDict
}

// blocks returns the blocks of the streams of the dictionary, or of the block given it, and those that use it.
func (r *dictReport) blocks() (all, used typeStats) {
	for t, s := range r.Types {
		all.Blocks, all.Out, all.Comp = all.Blocks+s.Blocks, all.Out+s.Out, all.Comp+s.Comp
		if t >= 2 {
			used.Blocks, used.Out, used.Comp = used.Blocks+s.Blocks, used.Out+s.Out, used.Comp+s.Comp
		}
	}
	return all, used
}

// covered returns the number of content bytes that matches copy from.
func (r *dictReport) covered() (n int) {
	for _, v := range r.Covered {
		n += bits.OnesCount64(v)
	}
	return n
}

// coverPcts are the shares of the uses of a phrase book that phraseUse counts the most used entries for.
var coverPcts = [...]uint64{50, 80, 90}

// phraseUse sums up the uses of a phrase book.
type phraseUse struct {
	uses, bytes uint64 // of entries below the count
	used        int    // entries used at least once
	cover       [len(coverPcts)]int
	list        []int // the most used entries, or all
}

// phraseUse returns the uses of the phrase book, with the most used entries first in list, or all entries with all.
func (r *dictReport) phraseUse(all bool) (p phraseUse) {
	order := make([]int, len(r.Uses))
	for n, u := range r.Uses {
		order[n] = n
		p.uses += u
		p.bytes += u * uint64(len(r.entries[n]))
		if u > 0 {
			p.used++
		}
	}
	// Ties keep the order of the numbers, so the list is the same for any -cpu.
	slices.SortStableFunc(order, func(a, b int) int { return cmp.Compare(r.Uses[b], r.Uses[a]) })
	var sum uint64
	k := 0
	for i, n := range order {
		sum += r.Uses[n]
		for ; p.uses > 0 && k < len(coverPcts) && sum*100 >= p.uses*coverPcts[k]; k++ {
			p.cover[k] = i + 1
		}
	}
	p.list = order
	if !all {
		p.list = order[:min(p.used, topEntries)]
	}
	return p
}

// tableColumns returns the names of the columns of dictReport.Tables, with the dictionary tables that r has.
func (r *dictReport) tableColumns() []string {
	cols := []string{"Stored", "Current", "Own"}
	for t := range slices.Max(r.Info.Tables[:]) {
		cols = append(cols, fmt.Sprint("Dict ", t))
	}
	return cols
}

// tableStreamName returns the name of row k of dictReport.Tables.
func tableStreamName(k int) string {
	if k == tableStreams-1 {
		k = len(simdStreamNames) - 1
	}
	return simdStreamNames[k]
}

// renderDicts writes the block types of rep and the stats of its dictionaries.
func renderDicts(bw *bufio.Writer, rep *fileReport, opts statsOpts) {
	fmt.Fprintln(bw, "\n--- Block types ---")
	fmt.Fprintf(bw, "%-42s %8s %14s %14s\n", "Type", "Blocks", "Output", "Compressed")
	for t, s := range rep.BlockTypes {
		if s.Blocks > 0 {
			fmt.Fprintf(bw, "%d %-40s %8d %14s %14s\n", t, blockTypeNames[t], s.Blocks, humanSize(int64(s.Out)), humanSize(int64(s.Comp)))
		}
	}
	fmt.Fprintln(bw, "\nOutput by source:")
	renderSources(bw, rep.TotalLitBytes, rep.TotalCopyBytes+rep.TotalRepeatBytes, rep.ContentBytes, rep.TotalEntryBytes)
	for _, r := range rep.Dicts {
		renderDict(bw, r, opts)
	}
	if rep.MoreDicts > 0 {
		fmt.Fprintf(bw, "\n%d more dictionaries are used, which get no stats of their own beyond %d\n", rep.MoreDicts, maxStatsDicts)
	}
}

// renderSources writes the output of blocks by source: literals, matches, of which some from the content, and phrases.
func renderSources(bw *bufio.Writer, lits, matches, content, entries uint64) {
	total := float64(max(lits+matches+entries, 1))
	for _, s := range []struct {
		name string
		n    uint64
	}{{"Literals", lits}, {"Matches within the output", matches - content}, {"Dictionary content", content}, {"Phrases", entries}} {
		if s.n > 0 || s.name != "Phrases" {
			fmt.Fprintf(bw, "  %-27s %12s  %5.1f%%\n", s.name+":", humanSize(int64(s.n)), float64(s.n)*100/total)
		}
	}
}

func renderDict(bw *bufio.Writer, r *dictReport, opts statsOpts) {
	i := r.Info
	fmt.Fprintf(bw, "\n--- Dictionary %s ---\n", dictIDString(r.ID))
	if r.Given {
		fmt.Fprintln(bw, "Given:            with -dict")
	}
	if r.Included+r.Named > 0 {
		fmt.Fprintf(bw, "Streams:          %d (included in %d, named by ID in %d)\n", r.Included+r.Named, r.Included, r.Named)
	}
	fmt.Fprintf(bw, "Stored size:      %s (%d bytes)\n", humanSize(int64(r.Size)), r.Size)
	fmt.Fprintf(bw, "Content:          %s (%d bytes), repeat position %s\n", humanSize(int64(i.ContentSize)), i.ContentSize, repeatString(i.RepeatPosition))
	phrases, tables := "none", "none"
	if i.PhraseEntries >= 0 {
		phrases = fmt.Sprintf("%d phrases, %s (%d bytes)", i.PhraseEntries, humanSize(int64(i.PhraseBytes)), i.PhraseBytes)
	}
	if t := i.Tables; t != [5]int{} {
		tables = fmt.Sprintf("%d tokens, %d literal lengths, %d offset symbols, %d escapes, %d literals", t[0], t[1], t[2], t[3], t[4])
	}
	fmt.Fprintf(bw, "Phrase book:      %s\n", phrases)
	fmt.Fprintf(bw, "Tables:           %s\n", tables)
	all, used := r.blocks()
	fmt.Fprintf(bw, "Blocks using it:  %d of %d compressed, %s output from %s\n", used.Blocks, all.Blocks, humanSize(int64(used.Out)), humanSize(int64(used.Comp)))
	if used.Blocks == 0 {
		return
	}
	fmt.Fprintln(bw, "\nOutput of the blocks using it, by source:")
	renderSources(bw, r.Literals, r.Matches, r.Content, r.Entries)

	matches := sumU64(r.Reach[:])
	fmt.Fprintln(bw, "\nContent:")
	if i.ContentSize > 0 {
		c := r.covered()
		fmt.Fprintf(bw, "  Copied from:      %.1f%% of the content (%d of %d bytes)\n", float64(c)*100/float64(i.ContentSize), c, i.ContentSize)
	}
	fmt.Fprintf(bw, "  Matches from it:  %d, %s output\n", matches, humanSize(int64(r.Content)))
	if matches > 0 && !opts.noHist {
		fmt.Fprintln(bw, "  Where they start, in bytes back from the end of the content:")
		renderHist(bw, r.Reach[:], matches)
	}

	if r.Uses != nil {
		p := r.phraseUse(opts.allEntries)
		fmt.Fprintln(bw, "\nPhrase book:")
		fmt.Fprintf(bw, "  Uses:             %d, %s output\n", p.uses+r.Beyond, humanSize(int64(p.bytes)))
		fmt.Fprintf(bw, "  Phrases used:     %d of %d (%.1f%%)\n", p.used, len(r.Uses), float64(p.used)*100/float64(max(len(r.Uses), 1)))
		if p.uses > 0 {
			fmt.Fprintf(bw, "  Most used:        %d%% of the %d uses below the count by the top %d, %d%% by the top %d, %d%% by the top %d\n",
				coverPcts[0], p.uses, p.cover[0], coverPcts[1], p.cover[1], coverPcts[2], p.cover[2])
		}
		fmt.Fprintf(bw, "  Beyond the count: %d (uses of phrase numbers at or above the count, which copy nothing)\n", r.Beyond)
		if len(p.list) > 0 {
			fmt.Fprintf(bw, "\n  %8s %12s %6s %12s  %s\n", "Phrase", "Uses", "Length", "Bytes", "Text")
			for _, n := range p.list {
				e := r.entries[n]
				fmt.Fprintf(bw, "  %8d %12d %6d %12d  %q\n", n, r.Uses[n], len(e), r.Uses[n]*uint64(len(e)), e)
			}
		}
	}

	var records uint64
	for k := range r.Tables {
		records += sumU64(r.Tables[k][:])
	}
	if records > 0 {
		cols := r.tableColumns()
		fmt.Fprintln(bw, "\nTables of the records of SIMD blocks using it:")
		fmt.Fprintf(bw, "  %-16s", "Stream")
		for _, c := range cols {
			fmt.Fprintf(bw, " %8s", c)
		}
		fmt.Fprintln(bw)
		for k := range r.Tables {
			fmt.Fprintf(bw, "  %-16s", tableStreamName(k))
			for _, v := range r.Tables[k][:len(cols)] {
				fmt.Fprintf(bw, " %8d", v)
			}
			fmt.Fprintln(bw)
		}
	}
}

func renderHist(bw *bufio.Writer, h []uint64, total uint64) {
	if total == 0 {
		return
	}
	var maxV uint64
	for _, v := range h {
		if v > maxV {
			maxV = v
		}
	}
	for i, c := range h {
		if c == 0 {
			continue
		}
		fmt.Fprintf(bw, "  %-12s %10d  %s  %.1f%%\n", bucketLabel(i), c, bar(c, maxV, 40), float64(c)*100/float64(total))
	}
}

func bar(v, max uint64, width int) string {
	if max == 0 {
		return ""
	}
	n := int(uint64(width) * v / max)
	if n < 1 && v > 0 {
		n = 1
	}
	return strings.Repeat("█", n)
}

func sumU64(h []uint64) uint64 {
	var n uint64
	for _, v := range h {
		n += v
	}
	return n
}

func humanSize(b int64) string {
	if b < 0 {
		return "?"
	}
	const k = 1024.0
	v := float64(b)
	switch {
	case v < k:
		return fmt.Sprintf("%d B", b)
	case v < k*k:
		return fmt.Sprintf("%.2f KiB", v/k)
	case v < k*k*k:
		return fmt.Sprintf("%.2f MiB", v/k/k)
	default:
		return fmt.Sprintf("%.2f GiB", v/k/k/k)
	}
}

func chunkTypeName(b byte) string {
	switch b {
	case chunkLegacy:
		return "legacy-comp(s2)"
	case chunkUncompressed:
		return "uncompressed"
	case chunkMinLZ:
		return "minlz(crc-unc)"
	case chunkMinLZCompCRC:
		return "minlz(crc-cmp)"
	case chunkMinLZSIMD:
		return "simd(xxh3)"
	case chunkEOF:
		return "eof"
	case chunkDict:
		return "dictionary"
	case chunkDictID:
		return "dictionary-id"
	case chunkIndex:
		return "index"
	case chunkIndexDict:
		return "index(dict)"
	case chunkSearchInfo:
		return "search-info"
	case chunkSearchTable:
		return "search-table"
	case chunkPadding:
		return "padding"
	case chunkStreamID:
		return "stream-id"
	}
	switch {
	case b >= chunkUserSkipLo && b <= chunkUserSkipHi:
		return "user-skippable"
	case b >= chunkUserNoSkipLo && b <= chunkUserNoSkipHi:
		return "user-non-skip"
	case b <= maxNonSkippableChk:
		return "reserved-non-skip"
	}
	return "reserved-skippable"
}

// ============================================================================
// CSV renderer
// ============================================================================

func renderCSV(out io.Writer, reps []fileReport, opts statsOpts) error {
	bw := bufio.NewWriter(out)
	w := csv.NewWriter(bw)

	for _, rep := range reps {
		ops := rep.opTypes()
		file := []string{"# file", rep.Name, "format", rep.Format, "inputSize", strconv.FormatInt(rep.InputSize, 10)}
		if rep.MoreDicts > 0 {
			file = append(file, "moreDictionaries", strconv.Itoa(rep.MoreDicts))
		}
		w.Write(file)
		w.Write([]string{"# section", "per-op"})
		w.Write([]string{"type", "count", "outBytes", "headerBytes", "fusedLitBytes", "fusedOps", "minLen", "maxLen", "sumLen", "minOff", "maxOff", "sumOff"})
		for i := range ops {
			s := &rep.OpTotals[i]
			w.Write([]string{
				opNames[i],
				strconv.FormatUint(s.Count, 10),
				strconv.FormatUint(s.OutBytes, 10),
				strconv.FormatUint(s.HeaderBytes, 10),
				strconv.FormatUint(s.FusedLitBytes, 10),
				strconv.FormatUint(s.FusedOpCount, 10),
				strconv.FormatUint(uint64(s.MinLen), 10),
				strconv.FormatUint(uint64(s.MaxLen), 10),
				strconv.FormatUint(s.SumLen, 10),
				strconv.FormatUint(uint64(s.MinOff), 10),
				strconv.FormatUint(uint64(s.MaxOff), 10),
				strconv.FormatUint(s.SumOff, 10),
			})
		}

		w.Write([]string{"# section", "len-hist"})
		hdr := []string{"type"}
		for i := range numHistBuckets {
			hdr = append(hdr, bucketLabel(i))
		}
		w.Write(hdr)
		for i := range ops {
			s := &rep.OpTotals[i]
			row := []string{opNames[i]}
			for _, v := range s.LenHist {
				row = append(row, strconv.FormatUint(v, 10))
			}
			w.Write(row)
		}

		w.Write([]string{"# section", "off-hist"})
		w.Write(hdr)
		for i := range ops {
			s := &rep.OpTotals[i]
			row := []string{opNames[i]}
			for _, v := range s.OffHist {
				row = append(row, strconv.FormatUint(v, 10))
			}
			w.Write(row)
		}

		w.Write([]string{"# section", "header-size-hist"})
		hdrSz := []string{"type", "1", "2", "3", "4", "5", "6", "7"}
		w.Write(hdrSz)
		for i := range ops {
			s := &rep.OpTotals[i]
			row := []string{opNames[i]}
			for n := 1; n <= 7; n++ {
				row = append(row, strconv.FormatUint(s.HeaderSizeHist[n], 10))
			}
			w.Write(row)
		}

		if rep.Format == "stream" {
			w.Write([]string{"# section", "chunk-types"})
			w.Write([]string{"id", "name", "count", "bytes"})
			for i := range 256 {
				if rep.Stream.ChunkCount[i] == 0 {
					continue
				}
				w.Write([]string{
					fmt.Sprintf("0x%02x", i),
					chunkTypeName(byte(i)),
					strconv.FormatUint(rep.Stream.ChunkCount[i], 10),
					strconv.FormatUint(rep.Stream.ChunkBytes[i], 10),
				})
			}
			w.Write([]string{"# section", "block-size-hist"})
			w.Write(hdr)
			row := []string{"compressed"}
			for _, v := range rep.Stream.BlockSizeHist {
				row = append(row, strconv.FormatUint(v, 10))
			}
			w.Write(row)
			row = []string{"uncompressed"}
			for _, v := range rep.Stream.UncompSizeHist {
				row = append(row, strconv.FormatUint(v, 10))
			}
			w.Write(row)
		}

		if ss := &rep.SIMD; ss.Blocks > 0 {
			w.Write([]string{"# section", "simd"})
			w.Write([]string{"blocks", "blockBytes", "chunks", "deltaChunks", "noOverlapChunks", "operations", "noMatch", "otherBytes"})
			var row []string
			for _, v := range []uint64{ss.Blocks, ss.BlockBytes, ss.Chunks, ss.DeltaChunks, ss.NoOverlapChunks, ss.Operations, ss.NoMatch, ss.otherBytes()} {
				row = append(row, strconv.FormatUint(v, 10))
			}
			w.Write(row)
			w.Write([]string{"# section", "simd-streams"})
			modes := []string{"stored", "current", "codeLengths", "classLengths", "deltaLengths", "dictionaryTables"}[:ss.modes()]
			w.Write(append([]string{"stream", "entries", "values", "dataBytes", "tableBytes"}, modes...))
			for i, st := range ss.Streams {
				row := []string{simdStreamNames[i]}
				for _, v := range append([]uint64{st.Entries, st.Values, st.Data, st.Table}, st.Modes[:len(modes)]...) {
					row = append(row, strconv.FormatUint(v, 10))
				}
				w.Write(row)
			}
		}

		if rep.hasDicts() {
			csvDicts(w, &rep, opts)
		}

		if opts.perBlock {
			w.Write([]string{"# section", "per-block"})
			w.Write([]string{"index", "chunkType", "compSize", "uncompSize", "ops", "lit", "rep", "c1", "c2", "c2f", "c3", "c3f", "fl", "m", "p", "pf"}[:5+ops])
			for _, b := range rep.Blocks {
				row := []string{
					strconv.Itoa(b.Index),
					fmt.Sprintf("0x%02x", b.ChunkType),
					strconv.Itoa(b.CompSize),
					strconv.Itoa(b.UncompSize),
					strconv.FormatUint(b.totalOps(), 10),
				}
				for i := range ops {
					row = append(row, strconv.FormatUint(b.Ops[i].Count, 10))
				}
				w.Write(row)
			}
		}
		w.Write([]string{}) // blank line between files
	}
	// Small reports reach out only here.
	w.Flush()
	if err := w.Error(); err != nil {
		return err
	}
	return bw.Flush()
}

// csvDicts writes the block types of rep and the stats of its dictionaries.
func csvDicts(w *csv.Writer, rep *fileReport, opts statsOpts) {
	u := func(v uint64) string { return strconv.FormatUint(v, 10) }
	w.Write([]string{"# section", "block-types"})
	w.Write([]string{"type", "name", "blocks", "outputBytes", "compressedBytes"})
	for t, s := range rep.BlockTypes {
		w.Write([]string{strconv.Itoa(t), blockTypeNames[t], u(s.Blocks), u(s.Out), u(s.Comp)})
	}
	w.Write([]string{"# section", "dictionaries"})
	w.Write([]string{"id", "included", "named", "given", "storedSize", "contentSize", "repeatPosition", "phrases", "phraseBytes",
		"tokenTables", "literalLengthTables", "offsetTables", "escapeTables", "literalTables", "blocks", "blocksUsing", "outputUsing", "compressedUsing",
		"literals", "outputMatches", "contentMatches", "phraseOutput", "contentCopiedFrom", "contentMatchCount", "phraseUses", "phrasesUsed", "beyondCount"})
	for _, r := range rep.Dicts {
		i := r.Info
		all, used := r.blocks()
		row := []string{dictIDString(r.ID), u(r.Included), u(r.Named), strconv.FormatBool(r.Given)}
		for _, v := range append([]int{r.Size, i.ContentSize, i.RepeatPosition, i.PhraseEntries, i.PhraseBytes}, i.Tables[:]...) {
			row = append(row, strconv.Itoa(v))
		}
		p := r.phraseUse(false)
		for _, v := range []uint64{all.Blocks, used.Blocks, used.Out, used.Comp, r.Literals, r.Matches - r.Content, r.Content, r.Entries,
			uint64(r.covered()), sumU64(r.Reach[:]), p.uses + r.Beyond, uint64(p.used), r.Beyond} {
			row = append(row, u(v))
		}
		w.Write(row)
	}
	w.Write([]string{"# section", "dict-reach"})
	hdr := []string{"id"}
	for i := range numHistBuckets {
		hdr = append(hdr, bucketLabel(i))
	}
	w.Write(hdr)
	for _, r := range rep.Dicts {
		row := []string{dictIDString(r.ID)}
		for _, v := range r.Reach {
			row = append(row, u(v))
		}
		w.Write(row)
	}
	w.Write([]string{"# section", "dict-tables"})
	w.Write([]string{"id", "stream", "stored", "current", "own", "dict0", "dict1", "dict2", "dict3"})
	for _, r := range rep.Dicts {
		for k, t := range r.Tables {
			row := []string{dictIDString(r.ID), tableStreamName(k)}
			for _, v := range t {
				row = append(row, u(v))
			}
			w.Write(row)
		}
	}
	w.Write([]string{"# section", "dict-phrases"})
	w.Write([]string{"id", "phrase", "uses", "length", "bytes", "text"})
	for _, r := range rep.Dicts {
		for _, n := range r.phraseUse(opts.allEntries).list {
			e := r.entries[n]
			w.Write([]string{dictIDString(r.ID), strconv.Itoa(n), u(r.Uses[n]), strconv.Itoa(len(e)), u(r.Uses[n] * uint64(len(e))), strconv.Quote(string(e))})
		}
	}
}
