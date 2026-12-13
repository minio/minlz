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
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math/bits"
	"math/rand/v2"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/minio/minlz"
	"github.com/minio/minlz/internal/pivco"
	"github.com/minio/minlz/internal/reference"
	"github.com/zeebo/xxh3"
)

// TestStatsBlockTypeMismatch checks that stats rejects a block whose type doesn't match its chunk type,
// as corrupt, and a raw block of a reserved type as unsupported, like the block API.
func TestStatsBlockTypeMismatch(t *testing.T) {
	data := bytes.Repeat([]byte("Hello SIMD chunk, hello SIMD stream. "), 300)
	simd, err := minlz.Encode(nil, data, minlz.LevelBalancedSIMD)
	if err != nil {
		t.Fatal(err)
	}
	minLZ, err := minlz.Encode(nil, data, minlz.LevelBalanced)
	if err != nil {
		t.Fatal(err)
	}
	// Streams store blocks without the indicator byte.
	simd, minLZ = simd[1:], minLZ[1:]
	if v, _ := binary.Uvarint(simd); v>>24 != 1 {
		t.Fatal("not a SIMD block")
	}
	// Stats doesn't check checksums, so they are zero.
	chunk := func(typ byte, block []byte) []byte {
		n := 4 + len(block)
		if typ == chunkMinLZSIMD {
			n += 4
		}
		return slices.Concat([]byte{typ, byte(n), byte(n >> 8), byte(n >> 16)}, make([]byte, n-len(block)), block)
	}
	size := binary.AppendUvarint(nil, uint64(len(data)))
	analyze := func(c []byte) error {
		stream := slices.Concat([]byte("\xff\x06\x00\x00MinLz\x46"), c, []byte{chunkEOF, byte(len(size)), 0, 0}, size)
		return analyzeStream(bufio.NewReader(bytes.NewReader(stream)), &fileReport{}, statsOpts{})
	}
	for _, c := range [][]byte{chunk(chunkMinLZSIMD, simd), chunk(chunkMinLZ, minLZ)} {
		if err := analyze(c); err != nil {
			t.Fatalf("chunk type 0x%02x: %v", c[0], err)
		}
	}
	raw := func(block []byte) error {
		return analyzeRawBlock(append([]byte{0}, block...), &fileReport{}, statsOpts{})
	}
	for _, b := range [][]byte{simd, minLZ} {
		if err := raw(b); err != nil {
			t.Fatal("raw block:", err)
		}
	}

	type mismatch struct {
		name  string
		chunk []byte
	}
	tests := []mismatch{
		{"simd-in-0x02", chunk(chunkMinLZ, simd)},
		{"simd-in-0x03", chunk(chunkMinLZCompCRC, simd)},
		{"minlz-in-0x10", chunk(chunkMinLZSIMD, minLZ)},
	}
	// Streams without a dictionary have no blocks of types 2-5, and raw blocks of these types need one.
	_, h := binary.Uvarint(simd)
	for _, typ := range []uint64{2, 3, 6, 255} {
		reserved := append(binary.AppendUvarint(nil, typ<<24|uint64(len(data))), simd[h:]...)
		for _, ct := range []byte{chunkMinLZ, chunkMinLZCompCRC, chunkMinLZSIMD} {
			tests = append(tests, mismatch{fmt.Sprintf("type-%d-in-0x%02x", typ, ct), chunk(ct, reserved)})
		}
		want := minlz.ErrUnsupported
		if typ < 6 {
			want = minlz.ErrDictMissing
		}
		if err := raw(reserved); !errors.Is(err, want) {
			t.Errorf("raw type-%d: got error %v, want %v", typ, err, want)
		}
	}
	for _, tt := range tests {
		if err := analyze(tt.chunk); !errors.Is(err, minlz.ErrCorrupt) {
			t.Errorf("%s: got error %v, want %v", tt.name, err, minlz.ErrCorrupt)
		}
	}
}

// TestStatsEmptyStream checks that an EOF chunk directly after an EOF chunk is an empty stream,
// which must have size 0. The Writer writes only an EOF chunk for empty input.
func TestStatsEmptyStream(t *testing.T) {
	var a, empty bytes.Buffer
	w := minlz.NewWriter(&a)
	if _, err := w.Write(bytes.Repeat([]byte("Hello empty stream. "), 1000)); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := minlz.NewWriter(&empty).Close(); err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		name   string
		stream [][]byte
		ok     bool
	}{
		{"a+empty", [][]byte{a.Bytes(), empty.Bytes()}, true},
		{"empty+a", [][]byte{empty.Bytes(), a.Bytes()}, true},
		{"empty+empty", [][]byte{empty.Bytes(), empty.Bytes()}, true},
		{"a+nonzero-size", [][]byte{a.Bytes(), {chunkEOF, 1, 0, 0, 1}}, false},
	} {
		err := analyzeStream(bufio.NewReader(bytes.NewReader(bytes.Join(tt.stream, nil))), &fileReport{}, statsOpts{})
		if (err == nil) != tt.ok {
			t.Errorf("%s: got error %v, want ok %v", tt.name, err, tt.ok)
		}
	}
}

// TestStatsSIMD checks that the stats of SIMD blocks add up: the output, and the operations against their streams.
func TestStatsSIMD(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	words := strings.Fields("Hello SIMD chunk, hello SIMD stream. The quick brown fox jumps over the lazy dog 0123456789")
	var data []byte
	for len(data) < 300<<10 {
		data = append(data, words[rng.IntN(len(words))]...)
		data = append(data, byte(' '+rng.IntN(3)))
	}
	for _, level := range []int{minlz.LevelSuperFastSIMD, minlz.LevelFastestSIMD | minlz.LevelSIMDDelta, minlz.LevelBalancedSIMD, minlz.LevelSmallestSIMD, minlz.LevelUltraSIMD} {
		block, err := minlz.Encode(nil, data, level)
		if err != nil {
			t.Fatal(err)
		}
		var rep fileReport
		if err := analyzeRawBlock(block, &rep, statsOpts{}); err != nil {
			t.Fatal(level, err)
		}
		ss, ops := &rep.SIMD, &rep.OpTotals
		got := []uint64{rep.TotalOut, rep.TotalEnc, ss.BlockBytes, ss.Streams[5].Values, ss.Operations, ss.Streams[2].Values, ss.Streams[4].Values}
		want := []uint64{uint64(len(data)), uint64(len(block) - 1), uint64(len(block) - 1), ops[opLiteral].OutBytes, ops[opRepeat].Count + ops[opMatch].Count + ss.NoMatch, ops[opMatch].Count, ops[opMatch].Count}
		if !slices.Equal(got, want) || ss.Blocks != 1 || ss.otherBytes() == 0 || ss.otherBytes() > 64 {
			t.Errorf("level %d: got %v, want %v; %d blocks, %d other bytes", level, got, want, ss.Blocks, ss.otherBytes())
		}
		// The literals after the last operation are one more Literal op.
		if n := ops[opLiteral].Count - ss.Streams[1].Values; n > 1 {
			t.Errorf("level %d: %d literal ops for %d literal lengths", level, ops[opLiteral].Count, ss.Streams[1].Values)
		}
	}
}

// TestStatsConcurrent checks that concurrent stream stats equal single-threaded ones, block order included,
// and that the first corrupt block is reported before later corrupt blocks and framing errors.
func TestStatsConcurrent(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 4))
	words := strings.Fields("Hello concurrent stats. The quick brown fox jumps over the lazy dog 0123456789")
	var data []byte
	for len(data) < 1<<20 {
		data = append(data, words[rng.IntN(len(words))]...)
		data = append(data, ' ')
	}
	var stream []byte
	for _, level := range []int{minlz.LevelBalanced, minlz.LevelBalancedSIMD} {
		var buf bytes.Buffer
		w := minlz.NewWriter(&buf, minlz.WriterLevel(level), minlz.WriterBlockSize(64<<10))
		if _, err := w.Write(data); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		stream = append(stream, buf.Bytes()...)
	}
	analyze := func(stream []byte, cpu int) (fileReport, error) {
		var rep fileReport
		err := analyzeStream(bufio.NewReader(bytes.NewReader(stream)), &rep, statsOpts{perBlock: true, cpu: cpu})
		return rep, err
	}
	want, err := analyze(stream, 1)
	if err != nil {
		t.Fatal(err)
	}
	if want.Stream.MinlzBlocks < 8 || want.Stream.SimdBlocks < 8 {
		t.Fatalf("got %d MinLZ and %d SIMD blocks", want.Stream.MinlzBlocks, want.Stream.SimdBlocks)
	}
	got, err := analyze(stream, 8)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Error("concurrent stats differ from single-threaded")
	}

	// Offsets of the decoded size varints of the MinLZ blocks.
	var sizes []int
	for i := 0; i < len(stream); i += 4 + (int(stream[i+1]) | int(stream[i+2])<<8 | int(stream[i+3])<<16) {
		if stream[i] == chunkMinLZ || stream[i] == chunkMinLZCompCRC {
			sizes = append(sizes, i+8)
		}
	}
	bad := slices.Clone(stream)
	bad[sizes[3]]++
	bad[sizes[6]]++
	for _, b := range [][]byte{bad, bad[:sizes[6]]} {
		if _, err := analyze(b, 8); err == nil || !strings.HasPrefix(err.Error(), "block 3:") {
			t.Errorf("%d bytes: got error %v, want block 3", len(b), err)
		}
	}
}

// testStatsDict returns the dictionary of SPEC_DICT.md 1 with the repeat position repeat, or none if negative,
// the dictionary tables section tables, or none if nil, the phrase book of entries, or none if nil, and content.
// The phrase book and the content are stored as they are.
func testStatsDict(t *testing.T, repeat int, tables []byte, entries []string, content string) *minlz.Dict {
	t.Helper()
	stored := func(b []byte) []byte { return append([]byte{0, 0}, b...) }
	body := []byte{0}
	if repeat >= 0 {
		body[0] |= 1
		body = binary.AppendUvarint(body, uint64(repeat))
	}
	if tables != nil {
		body[0] |= 2
		body = append(binary.AppendUvarint(body, uint64(len(tables))), tables...)
	}
	if entries != nil {
		book := binary.LittleEndian.AppendUint16(nil, uint16(len(entries)))
		for _, e := range entries {
			book = append(book, byte(len(e)))
		}
		book = stored(append(book, strings.Join(entries, "")...))
		body[0] |= 4
		body = append(binary.AppendUvarint(body, uint64(len(book))), book...)
	}
	body = append(body, stored([]byte(content))...)
	d, err := minlz.ParseDict(append(binary.LittleEndian.AppendUint64(nil, xxh3.Hash(body)), body...))
	if err != nil {
		t.Fatal(err)
	}
	return d
}

// Operations of MinLZ blocks with short lengths (SPEC.md 2), and entries of type 5 blocks (SPEC_DICT.md 2.5).
func blkLits(s string) []byte { return append([]byte{byte(len(s)-1) << 3}, s...) }
func blkRepeat(n int) []byte  { return []byte{byte(n-1)<<3 | 4} }
func blkCopy1(off, n int) []byte {
	v := (off-1)<<6 | (n-4)<<2 | 1
	return []byte{byte(v), byte(v >> 8)}
}

// blkEntry returns an entry operation with repeat length value 25-28, entry num and the literals lits.
func blkEntry(value, num int, lits string) []byte {
	b := []byte{byte(value<<3 | 4)}
	switch value {
	case 25:
		b = append(b, byte(num|(len(lits)-1)<<6))
	case 26:
		b = append(b, byte(num))
	case 27:
		b = binary.LittleEndian.AppendUint16(b, uint16(num|(len(lits)-1)<<14))
	case 28:
		b = binary.LittleEndian.AppendUint16(b, uint16(num))
	}
	return append(b, lits...)
}

// testBlock returns a MinLZ block of type typ with the decoded size size and the operations ops.
func testBlock(typ, size int, ops ...[]byte) []byte {
	return append(binary.AppendUvarint([]byte{0}, uint64(typ<<24|size)), slices.Concat(ops...)...)
}

// simdOp is an operation of a hand-made SIMD block: its literals, then ml bytes from offset off, or repeating
// the offset if off is 0, or with entry set, entry num. Lengths are below 33, so there are no escapes.
type simdOp struct {
	lits    string
	off, ml int
	entry   bool
	num     int
}

// pivcoBlock returns vals coded with the code lengths lens, after their number (SPEC_SIMD.md 2.2).
func pivcoBlock(t *testing.T, vals []byte, lens *[256]uint8) []byte {
	t.Helper()
	var tab pivco.Table
	if err := tab.SetLengths(lens); err != nil {
		t.Fatal(err)
	}
	var h [256]uint64
	for _, v := range vals {
		h[v]++
	}
	blk := make([]byte, tab.BlockSize(h[:]))
	var e pivco.Encoder
	if err := e.Encode(blk, vals, &tab); err != nil {
		t.Fatal(err)
	}
	return append(binary.LittleEndian.AppendUint16(nil, uint16(len(vals))), blk...)
}

func appendRvarint(b []byte, v int) []byte {
	r := binary.AppendUvarint(nil, uint64(v))
	slices.Reverse(r)
	return append(b, r...)
}

// testSIMDBlock returns a SIMD block of type typ and decoded size size with a chunk of each of chunks (SPEC_SIMD.md),
// the tokens of the first coded with dictionary token table 0 of tok, and the literals, then tail, with dictionary
// literal table 0 of lits (SPEC_DICT.md 2.3). The other streams are stored.
func testSIMDBlock(t *testing.T, typ, size int, tok, lits *[256]uint8, tail string, chunks ...[]simdOp) []byte {
	var lz, recs, litv []byte
	for i, ops := range chunks {
		var s [5][]byte // tokens, literal lengths, offset symbols, escapes, offset bits
		nbits := 0
		put := func(v, n int) {
			for j := range n {
				if nbits%8 == 0 {
					s[4] = append(s[4], 0)
				}
				s[4][nbits/8] |= byte(v>>j&1) << (nbits % 8)
				nbits++
			}
		}
		for _, op := range ops {
			var tk byte
			if op.lits != "" {
				tk = 2
				s[1] = append(s[1], byte(len(op.lits)))
				litv = append(litv, op.lits...)
			}
			switch {
			case op.entry:
				n := bits.Len(uint(op.num+1)) - 1
				tk |= byte(34+n) << 2
				put(op.num+1-1<<n, n)
			case op.off == 0:
				tk |= 1 | byte(op.ml)<<2
			case op.off < 16:
				tk |= byte(op.ml) << 2
				s[2] = append(s[2], byte(op.off))
			default:
				tk |= byte(op.ml) << 2
				hb := bits.Len(uint(op.off)) - 1
				s[2] = append(s[2], byte(8*hb+op.off>>(hb-3)-24))
				put(op.off, hb-3)
			}
			s[0] = append(s[0], tk)
		}
		recs = append(recs, 0)
		for k, v := range s {
			mode := 0
			if k == 0 && i == 0 {
				mode, v = 4, pivcoBlock(t, v, tok)
			}
			lz = append(lz, v...)
			recs = binary.AppendUvarint(recs, uint64(len(v)*8+mode))
		}
	}
	lz = appendRvarint(append(lz, recs...), len(recs))
	ld := pivcoBlock(t, append(litv, tail...), lits)
	lrec := binary.AppendUvarint(nil, uint64(len(ld)*8+5))
	blk := append(binary.AppendUvarint([]byte{0}, uint64(typ<<24|size)), 0)
	return appendRvarint(append(append(blk, lz...), appendRvarint(append(ld, lrec...), len(lrec))...), len(lz))
}

// testDictStreamOf returns a stream of blocks, which use d. The stream includes d, or with named only names it.
// The chunks have the checksums of the output, so readers decode the stream.
func testDictStreamOf(t *testing.T, d *minlz.Dict, named bool, blocks ...[]byte) []byte {
	t.Helper()
	chunk := func(typ byte, b []byte) []byte {
		return append([]byte{typ, byte(len(b)), byte(len(b) >> 8), byte(len(b) >> 16)}, b...)
	}
	// Maximum block size 1 MiB, SIMD blocks, and the dictionary flag in an extension byte.
	s := chunk(chunkStreamID, []byte("MinLz\xca\x01"))
	if named {
		s = append(s, chunk(chunkDictID, binary.LittleEndian.AppendUint64(nil, d.ID()))...)
	} else {
		s = append(s, chunk(chunkDict, d.Bytes())...)
	}
	var size int
	for _, b := range blocks {
		out, err := d.Decode(nil, b)
		if err != nil {
			t.Fatal(err)
		}
		size += len(out)
		if v, _ := binary.Uvarint(b[1:]); v>>24 == 1 || v>>24 == 2 || v>>24 == 4 {
			s = append(s, chunk(chunkMinLZSIMD, append(binary.LittleEndian.AppendUint64(nil, xxh3.Hash(out)), b[1:]...))...)
			continue
		}
		c := crc32.Checksum(out, crc32.MakeTable(crc32.Castagnoli))
		s = append(s, chunk(chunkMinLZ, append(binary.LittleEndian.AppendUint32(nil, c>>15|c<<17+0xa282ead8), b[1:]...))...)
	}
	return append(s, chunk(chunkEOF, binary.AppendUvarint(nil, uint64(size)))...)
}

// testStatsStream returns the stats of stream with opts, and checks that the stream decodes to want with opts.dicts.
func testStatsStream(t *testing.T, stream []byte, want string, opts statsOpts) fileReport {
	t.Helper()
	got, err := io.ReadAll(minlz.NewReader(bytes.NewReader(stream), minlz.ReaderDicts(opts.dicts...)))
	if err != nil || string(got) != want {
		t.Fatalf("stream decodes to %q, %v; want %q", got, err, want)
	}
	var rep fileReport
	if err := analyzeStream(bufio.NewReader(bytes.NewReader(stream)), &rep, opts); err != nil {
		t.Fatal(err)
	}
	return rep
}

// TestStatsDictMinLZ checks the stats of hand-made blocks of types 3 and 5: what they copy from the content,
// which entries they use, and how their operations add up.
func TestStatsDictMinLZ(t *testing.T) {
	// The repeat position 5 starts blocks with repeat offset 15. Entry 0 is empty.
	const content = "0123456789abcdefghij"
	d := testStatsDict(t, 5, nil, []string{"", "ab", "cde", "fghi"}, content)
	blk5 := testBlock(5, 30,
		blkCopy1(10, 4),       // "abcd": content 10-13, from 10 bytes before its end
		blkEntry(26, 1, ""),   // "ab"
		blkEntry(25, 2, "x"),  // "x", then "cde"
		blkRepeat(4),          // "abcd" of the block
		blkEntry(28, 3, ""),   // "fghi"
		blkEntry(27, 4, "yz"), // "yz", then entry 4, the count, which copies nothing
		blkEntry(26, 0, ""),   // the empty entry
		blkEntry(26, 1, ""),   // "ab"
		blkCopy1(30, 5),       // "cdefg": content 12-16, from 8 bytes before its end
		blkLits("end"))
	blk3 := testBlock(3, 14,
		blkRepeat(3), // "567": the repeat at the start copies content 5-7, from 15 bytes before its end
		blkLits("xyz"),
		blkCopy1(7, 4),  // "j567": content 19, from 1 byte before its end, then the block
		blkCopy1(10, 4)) // "567x": the block from its start
	rd, err := reference.ParseDict(d.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	for _, b := range [][]byte{blk5, blk3} {
		if _, err := reference.DecodeBlockDict(rd, b); err != nil {
			t.Fatal(err)
		}
	}

	check := func(name string, rep *fileReport, blocks int) {
		t.Helper()
		if len(rep.Dicts) != 1 {
			t.Fatalf("%s: %d dictionaries", name, len(rep.Dicts))
		}
		r := rep.Dicts[0]
		// Block 5 alone, and then block 3. Matches from the content start 8-15 bytes before its end, but one 1 byte.
		lits, matches, content, covered, reach3, reach := uint64(6), uint64(13), uint64(9), uint64(7), uint64(2), uint64(2)
		if blocks == 2 {
			lits, matches, content, covered, reach3, reach = 9, 24, 13, 11, 3, 4
		}
		got := []uint64{r.Literals, r.Matches, r.Content, r.Entries, uint64(r.covered()), r.Reach[3], sumU64(r.Reach[:]), r.Beyond, rep.ContentBytes, rep.TotalEntryBytes}
		want := []uint64{lits, matches, content, 11, covered, reach3, reach, 1, content, 11}
		if !slices.Equal(got, want) || !slices.Equal(r.Uses, []uint64{1, 2, 1, 1}) {
			t.Errorf("%s: got %v, uses %v; want %v, uses [1 2 1 1]", name, got, r.Uses, want)
		}
		ops := &rep.OpTotals
		got = []uint64{ops[opEntry].Count, ops[opEntry].OutBytes, ops[opEntry].HeaderBytes, ops[opEntryF].Count, ops[opEntryF].OutBytes,
			ops[opEntryF].HeaderBytes, ops[opEntryF].FusedLitBytes, ops[opFusedLit].Count, ops[opFusedLit].OutBytes}
		if want := []uint64{4, 8, 9, 2, 3, 5, 3, 2, 3}; !slices.Equal(got, want) {
			t.Errorf("%s: entry operations %v, want %v", name, got, want)
		}
		p := r.phraseUse(false)
		if p.uses != 5 || p.bytes != 11 || p.used != 4 || p.cover != [3]int{2, 3, 4} || !slices.Equal(p.list, []int{1, 0, 2, 3}) {
			t.Errorf("%s: phrase book uses %+v", name, p)
		}
	}

	// A block file with -dict.
	var rep fileReport
	if err := analyzeRawBlock(blk5, &rep, statsOpts{dicts: []*minlz.Dict{d}}); err != nil {
		t.Fatal(err)
	}
	check("block", &rep, 1)
	// The encoding is the operations, after the indicator byte and the header.
	_, h := binary.Uvarint(blk5[1:])
	if r := rep.Dicts[0]; !r.Given || r.Types[5].Blocks != 1 || rep.TotalOut != 30 || rep.TotalEnc != uint64(len(blk5)-1-h) {
		t.Errorf("block: given %v, %d blocks of type 5, %d bytes output, %d encoded", r.Given, r.Types[5].Blocks, rep.TotalOut, rep.TotalEnc)
	}
	for _, dicts := range [][]*minlz.Dict{nil, {d, d}} {
		err := analyzeRawBlock(blk5, &fileReport{}, statsOpts{dicts: dicts})
		if err == nil || errors.Is(err, minlz.ErrDictMissing) != (dicts == nil) {
			t.Errorf("block with %d dictionaries: %v", len(dicts), err)
		}
	}
	// Decoders reject a block bigger than its decoded size, as 4 literals and their tag are.
	for _, typ := range []int{0, 3, 5} {
		b := testBlock(typ, 4, blkLits("abcd"))
		if _, err := d.Decode(nil, b); err == nil {
			t.Fatalf("type %d: decoded", typ)
		}
		if err := analyzeRawBlock(b, &fileReport{}, statsOpts{dicts: []*minlz.Dict{d}}); !errors.Is(err, minlz.ErrCorrupt) {
			t.Errorf("type %d block above its decoded size: %v", typ, err)
		}
	}

	// A phrase of no bytes doesn't end a run of literals: "abc", "", "de", "fg" and "" make one of 7 bytes.
	run := testBlock(5, 45, blkLits("abc"), blkEntry(26, 0, ""), blkLits("de"), blkEntry(25, 0, "fg"), blkEntry(26, 1, ""),
		blkCopy1(9, 18), blkCopy1(9, 18))
	if out, err := d.Decode(nil, run); err != nil || !strings.HasPrefix(string(out), "abcdefgab") {
		t.Fatalf("run block decodes to %q: %v", out, err)
	}
	rep = fileReport{}
	if err := analyzeRawBlock(run, &rep, statsOpts{dicts: []*minlz.Dict{d}}); err != nil || rep.LongestLitRun != 7 {
		t.Errorf("longest literal run %d (%v), want 7", rep.LongestLitRun, err)
	}

	// A stream that includes the dictionary.
	rep = testStatsStream(t, testDictStreamOf(t, d, false, blk5, blk3), "abcdabxcdeabcdfghiyzabcdefgend"+"567xyzj567567x", statsOpts{cpu: 2})
	check("stream", &rep, 2)
	r := rep.Dicts[0]
	if r.Included != 1 || r.Named != 0 || r.Types[5].Blocks != 1 || r.Types[3].Blocks != 1 || rep.BlockTypes != r.Types || rep.Stream.DictStreams != 1 {
		t.Errorf("stream: included %d, named %d, types %v, file types %v", r.Included, r.Named, r.Types, rep.BlockTypes)
	}
	var buf bytes.Buffer
	renderText(&buf, &rep, statsOpts{})
	for _, want := range []string{
		"5 MinLZ with dictionary and phrase book",
		"Content:          20 B (20 bytes), repeat position 5\nPhrase book:      4 phrases, 9 B (9 bytes)\n",
		"Copied from:      55.0% of the content (11 of 20 bytes)\n  Matches from it:  4, 13 B output\n",
		"  Uses:             6, 11 B output\n  Phrases used:     4 of 4 (100.0%)\n  Most used:        50% of the 5 uses below the count by the top 2, 80% by the top 3, 90% by the top 4\n" +
			"  Beyond the count: 1 (uses of phrase numbers at or above the count, which copy nothing)\n",
		fmt.Sprintf("  %8d %12d %6d %12d  %q\n", 1, 2, 2, 4, "ab"),
		fmt.Sprintf("  %8d %12d %6d %12d  %q\n", 0, 1, 0, 0, ""),
	} {
		if !strings.Contains(buf.String(), want) {
			t.Errorf("want %q in:\n%s", want, buf.String())
		}
	}
	// The shares of cover are of the uses below the count.
	if pb := buildJSONDict(r, statsOpts{}).PhraseBook; pb.Uses != 6 || pb.UsesBelowCount != 5 || pb.BeyondCount != 1 {
		t.Errorf("JSON phrase book %+v", pb)
	}
}

// testTokenLens returns code lengths for all tokens of type 4 blocks (SPEC_DICT.md 2.4):
// 88 codes of 7 bits and 80 of 8 bits for the 168 tokens, a complete code.
func testTokenLens() (tok [256]uint8) {
	n := 0
	for v := range 200 {
		if v>>2 < 34 || v&1 == 0 {
			tok[v] = 7 + uint8(min(n/88, 1))
			n++
		}
	}
	return tok
}

// nibbles stores lengths as tables do: two per byte, the first in the low nibble (SPEC_SIMD.md 2.3).
func nibbles(l []uint8) []byte {
	b := make([]byte, (len(l)+1)/2)
	for i, v := range l {
		b[i/2] |= v << (4 * (i % 2))
	}
	return b
}

// TestStatsDictSIMD checks the stats of a hand-made block of type 4 that selects dictionary tables.
func TestStatsDictSIMD(t *testing.T) {
	// Dictionary tables of the tokens of type 4 blocks and of the literals, with codes for all their values.
	tok, lit := testTokenLens(), [256]uint8{}
	for v := range lit {
		lit[v] = 8
	}
	tables := slices.Concat([]byte{1, 0, 0, 0, 1, 2}, nibbles(tok[:200]), []byte{2}, nibbles(lit[:]))
	const content = "The content that blocks copy from: 0123."
	d := testStatsDict(t, -1, tables, []string{"", "<1>", "<2>", "<3>"}, content)
	if i := d.Info(); i.Tables != [5]int{1, 0, 0, 0, 1} || i.PhraseEntries != 4 {
		t.Fatalf("dictionary %+v", i)
	}
	want := "abc" + content[3:11] + "d<1><2><2>e" + content[22:26] + ".abc" + "abc " + strings.Repeat(" ", 128) + "end"
	blk := testSIMDBlock(t, 4, len(want), &tok, &lit, "end", []simdOp{
		{lits: "abc", off: 40, ml: 8},    // content 3-10, from 37 bytes before its end
		{lits: "d", entry: true, num: 1}, // "<1>"
		{entry: true, num: 2},            // "<2>"
		{entry: true, num: 2},            // "<2>"
		{entry: true, num: 9},            // copies nothing
		{lits: "e", ml: 4},               // the repeat offset 40: content 22-25, from 18 bytes before its end
		{off: 27, ml: 4},                 // ".abc": content 39, from 1 byte before its end, then the block
		{off: 30, ml: 4},                 // "abc ": the block from its start
	}, []simdOp{{off: 1, ml: 32}, {ml: 32}, {ml: 32}, {ml: 32}}) // 128 spaces, so the block is 64 bytes smaller than its output

	rep := testStatsStream(t, testDictStreamOf(t, d, false, blk), want, statsOpts{cpu: 1})
	r := rep.Dicts[0]
	// Each chunk has a record of each stream, and the block one literal record.
	// The first chunk codes its tokens with dictionary table 0, as the block does its literals.
	wantTables := [tableStreams][tableCols]uint64{{1, 0, 0, 1}, {2}, {2}, {2}, {0, 0, 0, 1}}
	if r.Tables != wantTables || r.Types[4].Blocks != 1 {
		t.Errorf("tables %v, want %v", r.Tables, wantTables)
	}
	got := []uint64{r.Literals, r.Matches, r.Content, r.Entries, uint64(r.covered()), r.Reach[5], r.Reach[4], r.Reach[0], sumU64(r.Reach[:]), r.Beyond}
	if want := []uint64{8, 148, 13, 9, 13, 1, 1, 1, 3, 1}; !slices.Equal(got, want) || !slices.Equal(r.Uses, []uint64{0, 1, 2, 0}) {
		t.Errorf("got %v, uses %v; want %v, uses [0 1 2 0]", got, r.Uses, want)
	}
	ops, ss := &rep.OpTotals, &rep.SIMD
	got = []uint64{ops[opLiteral].Count, ops[opLiteral].OutBytes, ops[opMatch].Count, ops[opMatch].OutBytes, ops[opRepeat].Count, ops[opRepeat].OutBytes,
		ops[opEntry].Count, ops[opEntry].OutBytes, ss.Operations, ss.NoMatch, ss.Streams[0].Modes[0], ss.Streams[0].Modes[modeDict], ss.Streams[5].Modes[modeDict],
		ss.Streams[4].Values}
	// The values of the offset bits are those of the 4 offsets and of the 4 entry operations, which read bits there too.
	if want := []uint64{4, 8, 4, 48, 4, 100, 4, 9, 12, 0, 1, 1, 1, 8}; !slices.Equal(got, want) {
		t.Errorf("operations and modes %v, want %v", got, want)
	}
	// A phrase of no bytes doesn't end a run of literals: "ab", "" and "cd" make one of 4 bytes.
	runWant := "abcd<1>" + strings.Repeat(" ", 129) + "end"
	run := testSIMDBlock(t, 4, len(runWant), &tok, &lit, "end", []simdOp{
		{lits: "ab", entry: true, num: 0},
		{lits: "cd", entry: true, num: 1},
		{lits: " ", off: 1, ml: 32},
	}, []simdOp{{ml: 32}, {ml: 32}, {ml: 32}})
	if runRep := testStatsStream(t, testDictStreamOf(t, d, false, run), runWant, statsOpts{cpu: 1}); runRep.LongestLitRun != 4 {
		t.Errorf("longest literal run %d, want 4", runRep.LongestLitRun)
	}
	var buf bytes.Buffer
	renderText(&buf, &rep, statsOpts{})
	for _, want := range []string{
		"4 SIMD with dictionary and phrase book",
		"Bits/val   Stored/Current/Code/Class/Delta/Dict\ntokens                  2",
		"  Stream             Stored  Current      Own   Dict 0\n  tokens                  1        0        0        1\n",
		"  literals                0        0        0        1\n",
	} {
		if !strings.Contains(buf.String(), want) {
			t.Errorf("want %q in:\n%s", want, buf.String())
		}
	}
}

// TestStatsDictStreams checks concatenated streams with two dictionaries, which streams include or name by ID,
// with blocks of MinLZ and SIMD levels: the stats add up, and are the same for any -cpu.
func TestStatsDictStreams(t *testing.T) {
	data := testDictRecords(0, 1500)
	var dicts []*minlz.Dict
	for i, n := range []int{80, 120} {
		d, err := minlz.NewDict(testDictRecords(100000*(i+1), n), 100)
		if err != nil {
			t.Fatal(err)
		}
		dicts = append(dicts, d)
	}
	stream := func(opt func(*minlz.Dict) minlz.WriterOption, d *minlz.Dict, level int) []byte {
		return testDictStream(t, data, opt(d), minlz.WriterLevel(level), minlz.WriterBlockSize(32<<10))
	}
	// The second stream of each dictionary names it, which the application gives, though the first includes it.
	cat := slices.Concat(stream(minlz.WriterDict, dicts[0], minlz.LevelBalanced), stream(minlz.WriterDict, dicts[1], minlz.LevelBalancedSIMD),
		stream(minlz.WriterDictID, dicts[0], minlz.LevelSmallestSIMD), stream(minlz.WriterDictID, dicts[1], minlz.LevelSmallest))
	analyze := func(stream []byte, cpu int, opts statsOpts) (fileReport, error) {
		var rep fileReport
		opts.cpu, opts.perBlock = cpu, true
		err := analyzeStream(bufio.NewReader(bytes.NewReader(stream)), &rep, opts)
		return rep, err
	}
	want, err := analyze(cat, 1, statsOpts{dicts: dicts})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := analyze(cat, 8, statsOpts{dicts: dicts}); err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("concurrent stats differ from single-threaded: %v", err)
	}
	if len(want.Dicts) != 2 || want.TotalOut != 4*uint64(len(data)) {
		t.Fatalf("%d dictionaries, %d bytes output", len(want.Dicts), want.TotalOut)
	}
	var types [len(blockTypeNames)]typeStats
	var content uint64
	for i, r := range want.Dicts {
		all, used := r.blocks()
		if r.ID != dicts[i].ID() || r.Included != 1 || r.Named != 1 || used.Blocks == 0 || used.Out != r.Literals+r.Matches+r.Entries ||
			r.Content == 0 || r.Content > r.Matches || r.covered() == 0 || r.covered() > r.Info.ContentSize || sumU64(r.Reach[:]) == 0 {
			t.Errorf("dictionary %d: %+v", i, r)
		}
		if all.Out != 2*uint64(len(data)) {
			t.Errorf("dictionary %d: %d bytes output in its streams", i, all.Out)
		}
		for k, s := range r.Types {
			types[k].Blocks += s.Blocks
			types[k].Out += s.Out
			types[k].Comp += s.Comp
		}
		content += r.Content
	}
	// All blocks are in streams with a dictionary.
	if types != want.BlockTypes || content != want.ContentBytes || want.BlockTypes[2].Blocks == 0 || want.BlockTypes[3].Blocks == 0 {
		t.Errorf("block types %v, want %v; content %d, want %d", types, want.BlockTypes, content, want.ContentBytes)
	}

	// A stream that names a dictionary needs it from the application.
	named := stream(minlz.WriterDictID, dicts[1], minlz.LevelFastest)
	if _, err := analyze(named, 2, statsOpts{}); !errors.Is(err, minlz.ErrDictMissing) || !strings.Contains(err.Error(), dictIDString(dicts[1].ID())) {
		t.Errorf("named dictionary not given: %v", err)
	}
	rep, err := analyze(named, 2, statsOpts{dicts: dicts})
	if err != nil || len(rep.Dicts) != 1 || rep.Dicts[0].Named != 1 || rep.Dicts[0].Included != 0 {
		t.Errorf("named dictionary given: %v", err)
	}

	// A stream that names a dictionary that a stream before it includes needs it from the application too,
	// as streams are independent (SPEC_DICT.md 3.2).
	small, err := minlz.NewDict(testDictRecords(300000, 20), -1)
	if err != nil {
		t.Fatal(err)
	}
	both := slices.Concat(testDictStream(t, data[:2000], minlz.WriterDict(small)), testDictStream(t, data[:2000], minlz.WriterDictID(small)))
	if _, err := analyze(both, 2, statsOpts{}); !errors.Is(err, minlz.ErrDictMissing) {
		t.Errorf("naming an included dictionary: %v", err)
	}
	if rep, err := analyze(both, 2, statsOpts{dicts: []*minlz.Dict{small}}); err != nil || len(rep.Dicts) != 1 || rep.Dicts[0].Included != 1 || rep.Dicts[0].Named != 1 {
		t.Errorf("naming an included dictionary, given: %v", err)
	}

	// Stats are kept for at most maxStatsDicts dictionaries of a file.
	var many []byte
	for i := range maxStatsDicts + 2 {
		d, err := minlz.NewDict([]byte(fmt.Sprint("dictionary ", i)), -1)
		if err != nil {
			t.Fatal(err)
		}
		many = append(many, testDictStream(t, data[:500], minlz.WriterDict(d))...)
	}
	rep, err = analyze(many, 2, statsOpts{})
	if err != nil || len(rep.Dicts) != maxStatsDicts || rep.MoreDicts != 2 || rep.TotalOut != 500*(maxStatsDicts+2) {
		t.Errorf("%d dictionaries and %d more: %v", len(rep.Dicts), rep.MoreDicts, err)
	}
	var buf bytes.Buffer
	if err := renderCSV(&buf, []fileReport{rep}, statsOpts{}); err != nil || !strings.Contains(buf.String(), ",moreDictionaries,2\n") {
		t.Errorf("CSV doesn't count the 2 more dictionaries (%v):\n%.300s", err, buf.String())
	}
}

// TestStatsDictCLI checks the dictionary flags of mz stats, and that missing dictionaries give the errors of mz d.
func TestStatsDictCLI(t *testing.T) {
	t.Setenv("MZ_DICT_PATH", "")
	data := testDictRecords(0, 1000)
	d, err := minlz.NewDict(testDictRecords(100000, 80), -1)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	testWriteFiles(t, dir, map[string][]byte{"x": data, "d.mzd": d.Bytes(), "in/s.mz": testDictStream(t, data, minlz.WriterDictID(d)), "plain.mz": testDictStream(t, data)})
	mzOK(t, dir, "c", "-q", "-block", "-dict", "d.mzd", "-o", "x.mzb", "x")
	for _, file := range []string{"in/s.mz", "x.mzb"} {
		out, _ := runMZ(t, dir, "", "d", "-o", "y", file)
		_, msg, ok := strings.Cut(string(out), "ERROR: ")
		if msg = strings.TrimSpace(msg); !ok || !strings.Contains(msg, "missing") {
			t.Fatalf("mz d %s:\n%s", file, out)
		}
		// mz stats goes on with the next file.
		if out := mzOK(t, dir, "stats", file, "plain.mz"); !strings.Contains(string(out), file+": "+msg+"\n") || !strings.Contains(string(out), "========== plain.mz ==========") {
			t.Errorf("mz stats %s: want %q in:\n%s", file, msg, out)
		}
	}
	header := "--- Dictionary " + dictIDString(d.ID()) + " ---\n"
	testWriteFiles(t, dir, map[string][]byte{filepath.Join("dd", dictFileName(d.ID())): d.Bytes()})
	if out := mzOK(t, dir, "stats", "-csv", "-dict.dir", "dd", "in/s.mz"); !bytes.Contains(out, []byte("\n"+dictIDString(d.ID())+",0,1,false,")) {
		t.Errorf("CSV:\n%s", out)
	}
	testWriteFiles(t, dir, map[string][]byte{filepath.Join("in", dictFileName(d.ID())): d.Bytes()})
	if out := mzOK(t, dir, "stats", "in/s.mz"); !bytes.Contains(out, []byte(header+"Streams:          1 (included in 0, named by ID in 1)\n")) {
		t.Errorf("stream with its dictionary next to it:\n%s", out)
	}
	// A stream that takes the dictionary from a file with a comment, and one that includes it without: one dictionary.
	dc, err := d.WithComment("for the tests")
	if err != nil {
		t.Fatal(err)
	}
	testWriteFiles(t, dir, map[string][]byte{filepath.Join("c", dictFileName(d.ID())): dc.Bytes(),
		"c/s.mz": slices.Concat(testDictStream(t, data, minlz.WriterDictID(d)), testDictStream(t, data, minlz.WriterDict(d)))})
	if out := mzOK(t, dir, "stats", "c/s.mz"); bytes.Count(out, []byte(header)) != 1 || !bytes.Contains(out, []byte(header+"Streams:          2 (included in 1, named by ID in 1)\n")) {
		t.Errorf("dictionary with and without a comment:\n%s", out)
	}
	if out := mzOK(t, dir, "stats", "-dict", "d.mzd", "x.mzb"); !bytes.Contains(out, []byte(header+"Given:            with -dict\n")) ||
		!bytes.Contains(out, []byte("Blocks using it:  1 of 1 compressed,")) {
		t.Errorf("block with -dict:\n%s", out)
	}
	if out := mzOK(t, dir, "stats", "-dict", "d.mzd,d.mzd", "x.mzb"); !bytes.Contains(out, []byte("x.mzb: blocks don't name their dictionary: give one -dict file")) {
		t.Errorf("block with two -dict:\n%s", out)
	}
	var rep jsonReport
	if err := json.Unmarshal(mzOK(t, dir, "stats", "-json", "-dict", "d.mzd", "-dict.phrases", "x.mzb"), &rep); err != nil ||
		len(rep.Files) != 1 || len(rep.Files[0].Dictionaries) != 1 || !rep.Files[0].Dictionaries[0].Given {
		t.Errorf("JSON: %v %+v", err, rep)
	}
	mzFail(t, dir, "not a directory", "stats", "-dict.dir", "nodir", "in/s.mz")
}

// TestStatsFiles checks that mz stats writes the text or CSV report of each file before it reads the next, so it
// doesn't keep the phrase counters of all files, and that JSON has all files. A file that fails is left out.
func TestStatsFiles(t *testing.T) {
	d, err := minlz.NewDict(testDictRecords(100000, 80), -1)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	testWriteFiles(t, dir, map[string][]byte{"a.mz": testDictStream(t, testDictRecords(0, 500), minlz.WriterDict(d)),
		"b": []byte("not a stream"), "c.mz": testDictStream(t, testDictRecords(500, 500))})
	fail := []byte("b: not a MinLZ stream or block (first byte 0x6e)\n")
	for _, format := range []string{"-q", "-csv"} {
		want := slices.Concat(mzOK(t, dir, "stats", format, "a.mz"), fail, mzOK(t, dir, "stats", format, "c.mz"))
		if got := mzOK(t, dir, "stats", format, "a.mz", "b", "c.mz"); !bytes.Equal(got, want) {
			t.Errorf("mz stats %s: got:\n%s\nwant:\n%s", format, got, want)
		}
	}
	out, ok := bytes.CutPrefix(mzOK(t, dir, "stats", "-json", "a.mz", "b", "c.mz"), fail)
	var rep jsonReport
	if err := json.Unmarshal(out, &rep); !ok || err != nil || len(rep.Files) != 2 || rep.Files[0].Name != "a.mz" || rep.Files[1].Name != "c.mz" ||
		len(rep.Files[0].Dictionaries) != 1 {
		t.Errorf("JSON (%v):\n%s", err, out)
	}
	// A failed write is an error, also for a report smaller than the buffers.
	var small fileReport
	if err := analyzeStream(bufio.NewReader(bytes.NewReader(testDictStream(t, testDictRecords(500, 500)))), &small, statsOpts{}); err != nil {
		t.Fatal(err)
	}
	if err := renderCSV(failWriter{}, []fileReport{small}, statsOpts{}); err == nil {
		t.Error("renderCSV: no error from a failed write")
	}
}

type failWriter struct{}

func (failWriter) Write([]byte) (int, error) { return 0, errors.New("write failed") }

// TestStatsDictFraming checks the stream identifiers and dictionary chunks of streams with dictionaries,
// and the blocks that may use them (SPEC.md 4.1.2, SPEC_DICT.md 3, A.3).
func TestStatsDictFraming(t *testing.T) {
	chunk := func(typ byte, b ...[]byte) []byte {
		c := slices.Concat(b...)
		return append([]byte{typ, byte(len(c)), byte(len(c) >> 8), byte(len(c) >> 16)}, c...)
	}
	d := testStatsDict(t, -1, nil, nil, "0123456789abcdefghij")
	dict := chunk(chunkDict, d.Bytes())
	// A type 3 block that repeats the last byte of the content 4 times, in a 0x02 chunk, whose checksum stats doesn't check.
	block := func(size int) []byte {
		return chunk(chunkMinLZ, make([]byte, 4), binary.AppendUvarint(nil, uint64(3<<24|size)), blkRepeat(4))
	}
	eof := chunk(chunkEOF, []byte{4})
	for _, tc := range []struct {
		name   string
		stream [][]byte
		want   error // nil for no error, or a wrapped error
		msg    string
	}{
		{"dictionary", [][]byte{chunk(chunkStreamID, []byte("MinLz\x8a\x01")), dict, block(4), eof}, nil, ""},
		{"reserved flag", [][]byte{chunk(chunkStreamID, []byte("MinLz\x8a\x03")), dict, block(4), eof}, nil, "later format version"},
		{"flag in a second extension byte", [][]byte{chunk(chunkStreamID, []byte("MinLz\x8a\x81\x01")), dict, block(4), eof}, nil, "later format version"},
		{"last extension byte without flags", [][]byte{chunk(chunkStreamID, []byte("MinLz\x8a\x81\x00")), dict, block(4), eof}, minlz.ErrCorrupt, ""},
		{"no extension byte", [][]byte{chunk(chunkStreamID, []byte("MinLz\x8a")), dict, block(4), eof}, minlz.ErrCorrupt, ""},
		{"unannounced extension byte", [][]byte{chunk(chunkStreamID, []byte("MinLz\x0a\x01")), dict, block(4), eof}, minlz.ErrCorrupt, ""},
		{"no dictionary chunk", [][]byte{chunk(chunkStreamID, []byte("MinLz\x8a\x01")), block(4), eof}, minlz.ErrCorrupt, ""},
		{"padding before the dictionary chunk", [][]byte{chunk(chunkStreamID, []byte("MinLz\x8a\x01")), chunk(chunkPadding), dict, block(4), eof}, minlz.ErrCorrupt, ""},
		{"dictionary chunk without the flag", [][]byte{chunk(chunkStreamID, []byte("MinLz\x0a")), dict, block(4), eof}, minlz.ErrCorrupt, ""},
		{"second dictionary chunk", [][]byte{chunk(chunkStreamID, []byte("MinLz\x8a\x01")), dict, dict, block(4), eof}, minlz.ErrCorrupt, ""},
		{"short ID", [][]byte{chunk(chunkStreamID, []byte("MinLz\x8a\x01")), chunk(chunkDictID, make([]byte, 7)), block(4), eof}, minlz.ErrCorrupt, ""},
		{"invalid dictionary", [][]byte{chunk(chunkStreamID, []byte("MinLz\x8a\x01")), chunk(chunkDict, d.Bytes()[:len(d.Bytes())-1]), block(4), eof}, minlz.ErrCorrupt, ""},
		{"type 5 without a phrase book", [][]byte{chunk(chunkStreamID, []byte("MinLz\x8a\x01")), dict,
			chunk(chunkMinLZ, make([]byte, 4), binary.AppendUvarint(nil, 5<<24|4), blkRepeat(4)), eof}, minlz.ErrCorrupt, ""},
		// Decoders reject a block bigger than its decoded size, as 4 literals and their tag are.
		{"block above its decoded size", [][]byte{chunk(chunkStreamID, []byte("MinLz\x8a\x01")), dict,
			chunk(chunkMinLZ, make([]byte, 4), binary.AppendUvarint(nil, 3<<24|4), blkLits("abcd")), eof}, minlz.ErrCorrupt, ""},
		{"type 0 block above its decoded size", [][]byte{chunk(chunkStreamID, []byte("MinLz\x8a\x01")), dict,
			chunk(chunkMinLZ, make([]byte, 4), binary.AppendUvarint(nil, 4), blkLits("abcd")), eof}, minlz.ErrCorrupt, ""},
		// Streams have no all-literals form.
		{"block of decoded size 0", [][]byte{chunk(chunkStreamID, []byte("MinLz\x8a\x01")), dict,
			chunk(chunkMinLZ, make([]byte, 4), []byte{0}, []byte("abcd")), chunk(chunkEOF, []byte{0})}, minlz.ErrCorrupt, ""},
		// The content and the block must fit the maximum block size of 1 KiB. The walk finds this block too short.
		{"block of the maximum size", [][]byte{chunk(chunkStreamID, []byte("MinLz\x80\x01")), dict, block(1004)}, nil, "block 0: block ended with d=4 want=1004"},
		{"block above the maximum size", [][]byte{chunk(chunkStreamID, []byte("MinLz\x80\x01")), dict, block(1005), eof}, minlz.ErrTooLarge, ""},
		{"block after the stream", [][]byte{chunk(chunkStreamID, []byte("MinLz\x8a\x01")), dict, block(4), eof, block(4)}, nil, "before stream identifier"},
		{"stream without a dictionary after one", [][]byte{chunk(chunkStreamID, []byte("MinLz\x8a\x01")), dict, block(4), eof,
			chunk(chunkStreamID, []byte("MinLz\x0a")), block(4), eof}, minlz.ErrCorrupt, ""},
		// As readers do, a stream must end with its EOF chunk before the next starts.
		{"identifier before the EOF chunk", [][]byte{chunk(chunkStreamID, []byte("MinLz\x8a\x01")), dict, block(4),
			chunk(chunkStreamID, []byte("MinLz\x8a\x01")), dict, block(4), eof}, minlz.ErrCorrupt, ""},
	} {
		err := analyzeStream(bufio.NewReader(bytes.NewReader(slices.Concat(tc.stream...))), &fileReport{}, statsOpts{cpu: 1})
		switch {
		case tc.want == nil && tc.msg == "" && err != nil:
			t.Errorf("%s: %v", tc.name, err)
		case tc.want != nil && !errors.Is(err, tc.want), tc.msg != "" && (err == nil || !strings.Contains(err.Error(), tc.msg)):
			t.Errorf("%s: got error %v, want %v %q", tc.name, err, tc.want, tc.msg)
		}
	}
}
