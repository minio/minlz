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

package minlz

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/bits"
	"slices"
	"sync"

	"github.com/minio/minlz/internal/pivco"
)

const (
	// simdChunkLimit is the chunk limit value of the header flags, and simdChunkOps the operations of its chunks.
	// With EncoderBigChunks, chunks have 2*simdChunkOps-1 operations, chunk limit simdBigChunkLimit: the streams
	// fill twice, see endChunk. With EncoderSmallChunks, chunks have simdSmallChunkOps, chunk limit simdSmallChunkLimit:
	// their tokens start at simdChunkOps-simdSmallChunkOps, so the parsers see the streams full where they end.
	simdChunkLimit      = 5
	simdChunkOps        = 1024 << simdChunkLimit
	simdBigChunkLimit   = 6
	simdSmallChunkLimit = 4
	simdSmallChunkOps   = 1024 << simdSmallChunkLimit
	// simdRawSize is a power of 2 that holds the raw offset bits of a chunk, at most 20 per operation.
	simdRawSize = 1 << 17
	// simdMaxLong is the longest literal run or match of an operation, with an escape.
	simdMaxLong = simdMaxLen + 1 + 255
	// simdBlockBits estimates the overhead of a pivco block.
	simdBlockBits = 32 * 8
	// simdFastBlockBits is the overhead SuperFast and Fastest assume. They store more small streams,
	// which encodes ~5% faster at 4 KB and costs at most 0.2% size.
	simdFastBlockBits = 40 * 8
	// simdMinCoded is the fewest values that, at one bit each, code smaller than stored.
	simdMinCoded = simdBlockBits/7 + 1
	// simdRecordMax is the size of the largest chunk record: flags, 5 sizes and 4 tables,
	// with a token table of a block with entries.
	simdRecordMax = 1 + 5*3 + simdEntToks/2 + 17 + 88 + 128
	// simdEntToks is the number of token values of blocks with entries, and simdEntClassBytes the size of
	// their token class lengths. simdEntCode is the match length code of entry numbers without raw bits (SPEC_DICT.md 2.4).
	simdEntToks       = 200
	simdEntClassBytes = 15
	simdEntCode       = simdMaxLen + 2
	// simdTableBits is added to the cost of a new table, since every table costs decode time.
	simdTableBits = 64 * 8
	// simdLitSeg is the step of the literal block splits of LevelSmallestSIMD.
	simdLitSeg = 8192
)

// simdTable is a table with its code lengths and its serialized form.
// A dictionary table has the mode that selects it, and no serialized form.
type simdTable struct {
	t    pivco.Table
	lens [256]uint8
	mode int // simdCodeLens, simdClassLens or simdDeltaLens
	n    int
	b    [128]byte
}

// simdClassBytes is the size of the class lengths of each layout.
var simdClassBytes = [...]int{simdTok: 11, simdLL: 6, simdOffc: 12, simdEsc: 8, simdLits: 7, simdDelta: 5}

// simdStreams holds the streams of the current chunk and the parser state that the assembly parsers share.
// _generate/gen-simd-enc.go mirrors its layout, see TestSIMDAsmLayout.
// simdSpill holds a big chunk (EncoderBigChunks): the streams of its first fill, and at its end the second after them.
type simdSpill struct {
	tok, ll, offc          [2 * simdChunkOps]byte
	esc                    [4 * simdChunkOps]byte
	raw                    [2 * simdRawSize]byte
	nLL, nOffc, nEsc, nRaw int
}

type simdStreams struct {
	nTok, nLL, nOffc, nEsc, nRaw, nLits, nacc int
	acc                                       uint64
	pos, rep                                  int
	// lits holds the literals of the block.
	lits    []byte
	overlap bool // a match of the chunk overlaps its output

	// The arrays follow the fields of every operation, so those and tok have offsets below 128,
	// which amd64 encodes in a byte.
	// An offset has at most 20 raw bits.
	// The fast paths mask their indexes, so the compiler drops the bounds checks.
	tok, ll, offc [simdChunkOps]byte
	esc           [2 * simdChunkOps]byte
	raw           [simdRawSize + 3]byte // room for a 4 byte store at any index below simdRawSize

	// An assembly parser resumes at asmSite. It leaves operations to Go as the literals src[pos:asmBase],
	// then a match of asmLen bytes at offset asmOff, or at the repeat offset, or entry asmOff of asmLen bytes.
	asmSite, asmBase, asmLen, asmOff int
	// ents counts the entries of the block, which make it of type 4.
	ents int
}

// simdEncoder builds SIMD blocks. Parsers emit operations, which are coded a chunk at a time,
// then finish codes the literals and writes the block.
type simdEncoder struct {
	// First, so the parsers' fields have short offsets.
	simdStreams

	pv pivco.Encoder
	// align moves near matches that stall the decoder, with EncoderNearAlign.
	align nearAligner
	// shaper, made when first used, shapes tables with EncoderShapeTables.
	shaper *pivco.Shaper
	src    []byte
	chunks int
	// tail holds the literals after the last operation, which finish adds to lits once the block can fit.
	tail []byte

	// buf holds lits and dlits, the literals of the block as delta literals. With delta literals only, dlits is lits.
	buf, dlits []byte
	// opLits ends the literals of the operations, and chunkLits starts those of the current chunk.
	// switches holds the literal positions where plain and delta literals take turns, starting with plain.
	opLits, chunkLits int
	switches          []int
	// splitLits chooses the literal block splits by size, using cuts, segs and dp.
	splitLits bool
	cuts, dp  []int
	segs      [][256]uint32
	// fastCode, when set, makes put build one table at most: code lengths for at least fastCode values,
	// else class lengths. Building tables dominates the encoding of small blocks.
	fastCode int
	// freeTables costs new tables only their size, without simdTableBits: LevelUltraSIMD doesn't trade size for decode time.
	// encodeBlockSIMD sets it, so it holds for the fallback parse of LevelUltraSIMD too.
	freeTables bool
	// ultraLong makes LevelUltraSIMD parse without short matches, see parseSIMD.
	ultraLong bool
	// dict is the dictionary of a block of type 2 or 4, or nil. src then starts with its content,
	// and the block, at e.pos when it starts, follows it (SPEC_DICT.md 2.1).
	dict *Dict
	// chains is the index of the phrase book of dict that Smallest and Ultra take entries from, or nil.
	chains *phraseChains
	// keys has where the fast levels look for entries of the phrase book of dict (phraseKeys), or 0.
	keys uint8
	// tokTabs has the offsets in chunkRecs of the token tables that the block set while it had no entries,
	// shifted left by one, with bit 0 set for class lengths. They have the form of blocks without entries,
	// which the first chunk with entries expands (see endChunk).
	tokTabs []int
	// sink, when set, gets what the encoder does, for the dictionary builder (see dictSink).
	sink *dictSink
	// copies makes the emitters take every match, as the sink wants them.
	copies bool
	// litSave, when set, makes put store a literal block unless coding it saves more than 1/(1<<litSave)
	// of its size, on top of the cost of its table. Literals that hardly compress take the longest to decode
	// for the least gain, and stored literals are read in place.
	litSave uint

	deltaDiv int // delta literals must save 1/deltaDiv of a chunk; 0 disables them, -1 uses only them
	// splitBelow is the offset below which matches that overlap their output are split (EncoderNoOverlap).
	// noOverlap is set when it is at least 32, so every chunk has the no-overlap flag: longer matches have
	// offsets of at least 32, which the flag allows.
	// With budget, a chunk stops splitting once that cost it more than simdSplitBudget, and overlaps.
	// splitCost is what splitting cost the chunk: operations and offsets, against operations of 32 bytes.
	noOverlap, budget bool
	splitBelow        int
	splitCost         int
	chunkPos          int // where the current chunk starts
	// deltaShort is set when a delta literal of the chunk references an offset that the no-overlap flag would raise.
	deltaShort bool
	limit      int // largest size of the encoded block
	// opts are the options of the block. Literal runs and matches of 33 to 32+splitLen bytes take operations of 32 bytes
	// (EncoderSplitLong). ent are the limits of coded streams (EncoderEntropyLimit).
	opts     encodeOpts
	splitLen uint
	ent      simdEntLimit
	// maxOp is the longest literal run or match of an operation (EncoderMaxLength), simdMaxLong without the option.
	maxOp int
	// fastOK is set without delta literals and splits: fast and putEntryLits take operations then.
	fastOK bool
	// backRef is the largest offset of a match (EncoderLimitBackRef).
	backRef int
	// minMatch is the shortest match the parsers take (EncoderMinMatch), and minRep the shortest at the repeat offset.
	minMatch, minRep int
	// minNear is set with EncoderMinMatch(1): see simdTooShort.
	minNear bool
	// tok0 is nTok less the operations of the chunk: tokStart, or 1-simdChunkOps in the second fill of a big chunk.
	// tokStart is where the tokens of a chunk start: simdChunkOps-simdSmallChunkOps with EncoderSmallChunks, else 0.
	tok0, tokStart int
	// spill holds the first fill of the streams of a big chunk (EncoderBigChunks).
	spill *simdSpill
	// parseOpts is set if backRef, minMatch or EncoderNearAlign apply: Balanced checks them behind it.
	parseOpts bool

	out, litRecs, chunkRecs []byte
	cur                     [simdLits + 1]simdTable
	have                    [simdLits + 1]bool
	tmp                     [2]simdTable
	hist                    [256]uint64
	sample                  [4096]byte
}

// simdBigEncoders holds the encoders with a spill for EncoderBigChunks, so the others don't carry one.
var simdEncoders, simdBigEncoders sync.Pool

// encodeBlockSIMD encodes src to dst as a SIMD block without its indicator byte, and returns its size.
// It returns 0 if the block would not save the level's minimum, and at least simdMinSaving bytes.
func encodeBlockSIMD(dst, src []byte, level int, o encodeOpts) int {
	if len(src) <= simdMinSaving {
		return 0
	}
	return encodeBlockSIMDDict(dst, src, level, nil, nil, o)
}

// encodeBlockSIMDDict is encodeBlockSIMD for a block of type 2 or 4 that uses d, or of type 1 if d is nil.
// With d, src is the content of d, followed by the block, and has a capacity of 8 bytes more, as dictRun reads.
// sink, if set, gets what the encoder does (see dictSink). o are the options of the block.
func encodeBlockSIMDDict(dst, src []byte, level int, d *Dict, sink *dictSink, o encodeOpts) int {
	pool := &simdEncoders
	if o.bigChunks && !o.litOnly {
		pool = &simdBigEncoders
	}
	e, _ := pool.Get().(*simdEncoder)
	if e == nil {
		e = new(simdEncoder)
	}
	if pool == &simdBigEncoders && e.spill == nil {
		e.spill = new(simdSpill)
	}
	e.opts = o
	block := src
	if d != nil {
		block = src[len(d.content):]
	}
	e.freeTables = level == LevelUltraSIMD
	// Ultra's sampling and fallback parse: with only literals there is nothing to parse.
	ultra := level == LevelUltraSIMD && !o.litOnly
	if ultra {
		// Smaller blocks gain less from short matches than their operations cost to decode.
		// The samples are parsed without the content.
		e.ultraLong = len(block) <= ultraSampled || !e.ultraSampleShort(block)
	}
	e.dict, e.sink = d, sink
	e.out = dst[:0:len(dst)]
	e.parse(src, level)
	n := e.finish()
	if ultra {
		if e.ultraTryFallback(block, n) {
			n = e.ultraFallback(dst, src, n)
		}
		e.ultraLong = false
	}
	// Don't keep the buffers or the dictionary alive in the pool.
	e.src, e.tail, e.out, e.dict, e.chains, e.keys, e.sink = nil, nil, nil, nil, nil, 0, nil
	pool.Put(e)
	return n
}

// encodeSIMD encodes src at a SIMD level as a block of type 2 that uses d, or of type 4 if it copies entries
// of the phrase book of d, and returns it from its indicator byte, or src as a stored block if that is not larger.
// The content of d and src must not exceed MaxBlockSize.
func (d *Dict) encodeSIMD(dst, src []byte, level int) ([]byte, error) {
	return d.encodeSIMDSink(dst, src, level, nil, encodeOpts{})
}

// encodeSIMDSink is encodeSIMD with the options o, which gives sink, if set, what the encoder does (see dictSink).
func (d *Dict) encodeSIMDSink(dst, src []byte, level int, sink *dictSink, o encodeOpts) ([]byte, error) {
	if !dictBlockFits(len(d.content), len(src)) {
		return nil, ErrTooLarge
	}
	n := MaxEncodedLen(len(src))
	if cap(dst) < n {
		dst = make([]byte, n)
	}
	dst = dst[:n]
	// No SIMD block saves enough of so few bytes (encodeBlockSIMD), so they don't build the tables of d.
	if len(src) <= simdMinSaving {
		return encodeUncompressed(dst[:0], src), nil
	}
	buf := src
	if len(d.content) > 0 {
		var b *dictBuf
		b, buf = d.blockBuf(src)
		defer d.enc.bufs.Put(b)
	}
	dst[0] = 0
	if m := encodeBlockSIMDDict(dst[1:], buf, level, d, sink, o); m > 0 {
		return dst[:1+m], nil
	}
	return encodeUncompressed(dst[:0], src), nil
}

// simdEncAsm makes blocks without delta literals use the assembly parsers, which parse as the Go parsers.
var simdEncAsm = hasAsm

// simdNoOverlap sets noOverlap, without budget. LevelSuperFastSIMD has it with budget, except with delta literals:
// the no-overlap flag raises their references, so a chunk can't drop it.
// The assembly parsers of the other levels don't split this way, or as simdLongRuns, so neither uses them.
var simdNoOverlap = false

// EncoderNoOverlap makes SIMD blocks split the matches that overlap their own output at offsets below 16 (n 1),
// 32 (2) or 64 (3) into operations that don't, so decoders that copy 16, 32 or 64 bytes at a time, as NEON, AVX2
// and AVX-512, copy each whole. That decodes faster on some platforms, for larger blocks of short repeats.
// With 0, LevelSuperFastSIMD splits them below 32 where that costs few operations, except with LevelSIMDDelta.
func EncoderNoOverlap(n uint8) EncodeOption {
	return func(o *encodeOpts) error {
		if int(n) >= len(simdSplitBelow) {
			return fmt.Errorf("minlz: EncoderNoOverlap(%d) is above %d", n, len(simdSplitBelow)-1)
		}
		o.noOverlap = n
		return nil
	}
}

// simdSplitBelow is the offset that EncoderNoOverlap(n) splits the matches below that overlap their output.
// Offsets from 64 are never split.
var simdSplitBelow = [...]int{0, 16, simdMaxLen, 64}

// EncoderSplitLong makes SIMD blocks code literal runs and matches of 33 bytes or more as operations of 32 bytes,
// which decoders that leave their main loop for longer ones run faster, for a larger size.
// n is 0 (no parts), 1 (lengths of 33 to 63 bytes) or 2 (every length over 32 bytes). See EncoderMaxLength for longer.
func EncoderSplitLong(n uint8) EncodeOption {
	return func(o *encodeOpts) error {
		if int(n) >= len(simdSplit) {
			return fmt.Errorf("minlz: EncoderSplitLong(%d) is above %d", n, len(simdSplit)-1)
		}
		o.splitLong = n
		return nil
	}
}

// EncoderMaxLength limits the literal runs and matches of an operation of SIMD blocks, which can be 288 bytes, to 128 (n 1),
// 96 (2) or 64 bytes (3), in parts of that length. Decoders copy the bytes over 32 or 64 of an operation in a loop,
// which then takes one or a few passes, and some never leave their main loop for 64 bytes. Blocks get larger.
// With EncoderSplitLong(1), the operations are then of up to 32 bytes or of this length.
func EncoderMaxLength(n uint8) EncodeOption {
	return func(o *encodeOpts) error {
		if int(n) >= len(simdMaxOps) {
			return fmt.Errorf("minlz: EncoderMaxLength(%d) is above %d", n, len(simdMaxOps)-1)
		}
		o.maxLen = n
		return nil
	}
}

// EncoderEntropyLimit makes SIMD blocks leave data uncompressed where compression saves few bytes,
// or few bits per byte, and keep their Huffman tables unless new ones save more. Both decode faster for a larger size.
// n is 0 (as the level does) to 6 (no compression beyond matches). Step 1 only leaves data that compresses by less than
// 1/16 uncompressed.
func EncoderEntropyLimit(n uint8) EncodeOption {
	return func(o *encodeOpts) error {
		if int(n) >= len(simdEntropyLimit) {
			return fmt.Errorf("minlz: EncoderEntropyLimit(%d) is above %d", n, len(simdEntropyLimit)-1)
		}
		o.entropy = n
		return nil
	}
}

// EncoderOpCost makes LevelSmallestSIMD and LevelUltraSIMD take fewer, longer matches, which decode faster
// for a larger size. n is 0 (as the level does) to 4 (the fewest).
func EncoderOpCost(n uint8) EncodeOption {
	return func(o *encodeOpts) error {
		if int(n) >= len(simdOpCost) {
			return fmt.Errorf("minlz: EncoderOpCost(%d) is above %d", n, len(simdOpCost)-1)
		}
		o.opCost = n
		return nil
	}
}

// EncoderNearAlign sets whether LevelBalancedSIMD, LevelSmallestSIMD and LevelUltraSIMD copy some short matches from
// farther back, where the decoder doesn't wait for the bytes it has just written. This decodes faster on some platforms,
// such as Neoverse V2 and V3 and Zen 3, for a slightly larger size. LevelBalancedSIMD then encodes slower.
// It is off by default.
func EncoderNearAlign(on bool) EncodeOption {
	return func(o *encodeOpts) error {
		o.nearAlign = on
		return nil
	}
}

// EncoderShapeTables sets whether SIMD blocks shape their entropy codes to decode faster, for slightly larger blocks
// and slower encoding. It is off by default.
func EncoderShapeTables(on bool) EncodeOption {
	return func(o *encodeOpts) error {
		o.shape = on
		return nil
	}
}

// EncoderLiteralsOnly sets whether SIMD blocks code every byte as a literal, with no matches: only Huffman codes
// compress them. Compressing is then very fast and decompressing needs no matches, for a larger size on most data.
// It is off by default. Options for matches have no effect with it.
func EncoderLiteralsOnly(on bool) EncodeOption {
	return func(o *encodeOpts) error {
		o.litOnly = on
		return nil
	}
}

// EncoderDelta sets whether LevelSmallestSIMD and LevelUltraSIMD may store the literals of a chunk as deltas where that
// makes it smaller, as they do by default. Delta literals decode slower. LevelSIMDDelta asks for them at the other levels.
func EncoderDelta(on bool) EncodeOption {
	return func(o *encodeOpts) error {
		o.noDelta = !on
		return nil
	}
}

// EncoderBigChunks sets whether SIMD blocks have chunks of up to 65535 operations instead of 32768.
// Fewer chunks decode faster where a decoder's cache holds the larger streams of a chunk. It is off by default.
// Of EncoderBigChunks(true) and EncoderSmallChunks(true), the last one applies.
func EncoderBigChunks(on bool) EncodeOption {
	return func(o *encodeOpts) error {
		o.bigChunks, o.smallChunks = on, o.smallChunks && !on
		return nil
	}
}

// EncoderSmallChunks sets whether SIMD blocks have chunks of up to 16384 operations instead of 32768.
// Smaller chunks can decode faster where a decoder's cache holds only their smaller streams. It is off by default.
// Of EncoderBigChunks(true) and EncoderSmallChunks(true), the last one applies.
func EncoderSmallChunks(on bool) EncodeOption {
	return func(o *encodeOpts) error {
		o.smallChunks, o.bigChunks = on, o.bigChunks && !on
		return nil
	}
}

// EncoderMinMatch makes SIMD blocks leave shorter matches as literals, so they take fewer, longer matches, which decode
// faster for a larger size. n is 0 (as the level does), 1 (5 bytes, and 6 from 1 KiB back), 2 (6 bytes), 3 (8), 4 (10)
// or 5 (12). From step 2, matches at the repeat offset may be 2 bytes shorter, as they code no offset.
// LevelSuperFastSIMD and LevelFastestSIMD ignore step 1, as they take few matches that short.
func EncoderMinMatch(n uint8) EncodeOption {
	return func(o *encodeOpts) error {
		if int(n) >= len(simdMinMatch) {
			return fmt.Errorf("minlz: EncoderMinMatch(%d) is above %d", n, len(simdMinMatch)-1)
		}
		o.minMatch = n
		return nil
	}
}

// simdMinMatch is the shortest match of EncoderMinMatch(n), or 0. 6 bytes changes little at SuperFast and Fastest,
// whose hashes take matches of about that length; 8 is the knee at Fastest to Smallest. Step 1 is simdTooShort.
var simdMinMatch = [...]int{0, 0, 6, 8, 10, 12}

// simdNearOff is the largest offset of a new match of 5 bytes with EncoderMinMatch(1).
const simdNearOff = 1023

// simdTooShort reports whether EncoderMinMatch(1) leaves a new match of n bytes at offset off as literals. The short
// matches that save the least go: a far offset costs more bits. Balanced already limits them by offset (simdBetterMaxOff).
func simdTooShort(n, off int) bool {
	return n < 5 || n < 6 && off > simdNearOff
}

// simdMinRepLess is how much shorter than the EncoderMinMatch length a match at the repeat offset may be:
// it codes no offset, so it saves more than a new one. A variable, so measurements can compare.
var simdMinRepLess = 2

// simdOpCost is what EncoderOpCost(n) adds to the cost of an operation, in bits. On Zen 5, steps 1 and 2 cost under
// 1% in size for 3-17% faster decoding at Smallest and Ultra; step 4 costs 7-12% for a few points more than step 3.
var simdOpCost = [...]int{0, 4, 8, 16, 32}

// simdSplit is the split of EncoderSplitLong(n): literal runs and matches of 33 to 32+split bytes take operations of 32 bytes.
// uint(n-33) of runs up to 32 is above MaxInt, so they never split.
var simdSplit = [...]uint{0, simdMaxLen - 1, math.MaxInt}

// simdMaxOps is the longest literal run or match of an operation with EncoderMaxLength(n).
var simdMaxOps = [...]int{simdMaxLong, 128, 96, 64}

// simdEntLimit limits coded streams: coding must save more than save bytes, and take at most bits/8 bits a value.
// A new table must save tab bytes more than the current table or storing, as tables cost decode time.
type simdEntLimit struct{ save, bits, tab int }

// simdEntropyLimit has the limits of EncoderEntropyLimit(n). The last stores every stream. Step 1 stores streams that
// save less than 1/16, as literals of random IDs: on Zen 5 in 1 MiB blocks, +0.2% size for +2% decode at Balanced, but
// +0.5% for +37-55% on such IDs. A table threshold or byte minimum added little. The later steps spread the size cost
// about evenly in decode speed: +1, +4, +9, +18 and +33% size for +3, +7, +11, +16 and +20%, measured before the
// steps raised the table threshold.
var simdEntropyLimit = [...]simdEntLimit{{0, 64, simdTableBits / 8}, {0, 60, simdTableBits / 8}, {256, 56, 128}, {1024, 50, 256}, {2048, 44, 512}, {4096, 38, 1024}, {0, 0, 0}}

// simdSplitBudget returns the split cost a chunk of n operations allows with budget.
// Data of short runs can otherwise take several times the operations, each loading again. Few chunks of real data
// reach it.
func simdSplitBudget(n int) int {
	return 64 + n/32
}

// The assembly parsers, see parseAsm.
const (
	simdAsmFast      = iota // encodeFastBlockGo
	simdAsmBlock            // encodeBlockGo
	simdAsmBetter           // encodeBlockBetterGo
	simdAsmFast64K          // encodeFastBlockGo64K
	simdAsmBlock64K         // encodeBlockGo64K
	simdAsmBetter64K        // encodeBlockBetterGo64K
)

// parse codes the operations of src, which starts with the content of e.dict, if any.
// The tables of 16 bit positions, for src of up to 64 KB, hold the positions of the content too.
func (e *simdEncoder) parse(src []byte, level int) {
	delta := 0
	if level&LevelSIMDDelta != 0 {
		delta = -1
	}
	// The block size sets what it must save.
	n := len(src)
	if e.dict != nil {
		n -= len(e.dict.content)
	}
	// The assembly parsers don't report to a sink.
	asmOK := simdEncAsm && e.sink == nil
	e.copies = e.sink != nil && (e.sink.content > 0 || e.sink.copies != nil)
	o := e.opts
	// The assembly parsers don't split long operations, limit offsets or skip short matches, except as Balanced's
	// limits by offset, which take EncoderMinMatch(1).
	asmOK = asmOK && o.splitLong == 0 && o.maxLen == 0 && o.backRef == 0 && o.minMatch <= 1
	asm := asmOK && delta == 0 && !simdNoOverlap && o.noOverlap == 0 && !simdLongRuns
	// Smallest and Ultra try delta literals per chunk, unless the options say no.
	autoDelta := 256
	if o.noDelta {
		autoDelta = 0
	}
	e.splitLits = level == LevelSmallestSIMD || level == LevelUltraSIMD
	e.chains, e.keys = nil, 0
	if e.dict != nil && e.dict.phrases != nil {
		switch l := level &^ LevelSIMDDelta; {
		case e.splitLits:
			e.chains = e.dict.phrases.chainIndex()
		case l <= LevelBalancedSIMD:
			e.keys = phraseKeys[l+1]
		}
	}
	e.fastCode, e.litSave = 0, 0
	if o.litOnly {
		e.literalsOnly(src, level, n)
		return
	}
	// EncoderNoOverlap splits every match below its offset that overlaps, whatever the operations cost.
	e.noOverlap, e.budget = simdNoOverlap || simdSplitBelow[o.noOverlap] >= simdMaxLen, false
	// After the content of a dictionary, at e.pos > 0, the tables come from the dictionary.
	switch level &^ LevelSIMDDelta {
	case LevelSuperFastSIMD:
		e.fastCode, e.litSave = 1, 4
		if delta == 0 && o.noOverlap < 3 {
			// Without the option, it splits the matches below 32 that overlap while a chunk's budget lasts. Not with
			// delta literals: the no-overlap flag raises their references, so a chunk can't drop it at the budget.
			// Its assembly parsers leave the matches below 32 that overlap to Go, which makes simdLongRuns moot.
			asm = asmOK
			if o.noOverlap == 0 {
				e.noOverlap, e.budget = true, !simdNoOverlap
			}
		}
		e.reset(src, delta, n>>3)
		switch {
		case e.keys != 0:
			e.parsePhrases(src, level, simdAsmFast, asm)
		case e.pos > 0:
			e.parseDict(src, level, simdAsmFast, asm)
		case asm && len(src) <= 64<<10:
			e.parseAsm(src, simdAsmFast64K)
		case len(src) <= 64<<10:
			e.encodeFastBlockGo64K(src, nil)
		case asm:
			e.parseAsm(src, simdAsmFast)
		default:
			e.encodeFastBlockGo(src, nil)
		}
	case LevelFastestSIMD:
		e.fastCode, e.litSave = 4096, 5
		e.reset(src, delta, n>>5)
		switch {
		case e.keys != 0:
			e.parsePhrases(src, level, simdAsmBlock, asm)
		case e.pos > 0:
			e.parseDict(src, level, simdAsmBlock, asm)
		case asm && len(src) <= 64<<10:
			e.parseAsm(src, simdAsmBlock64K)
		case len(src) <= 64<<10:
			e.encodeBlockGo64K(src, nil)
		case asm:
			e.parseAsm(src, simdAsmBlock)
		default:
			e.encodeBlockGo(src, nil)
		}
	case LevelBalancedSIMD:
		// Its assembly parsers don't move near matches.
		asm = asm && !o.nearAlign
		e.reset(src, delta, n>>5)
		switch {
		case e.keys != 0:
			e.parsePhrases(src, level, simdAsmBetter, asm)
		case e.pos > 0:
			e.parseDict(src, level, simdAsmBetter, asm)
		case asm && len(src) <= 64<<10:
			e.parseAsm(src, simdAsmBetter64K)
		case len(src) <= 64<<10:
			e.encodeBlockBetterGo64K(src, nil, nil)
		case asm:
			e.parseAsm(src, simdAsmBetter)
		default:
			e.encodeBlockBetterGo(src, nil, nil)
		}
	case LevelUltraSIMD:
		e.reset(src, autoDelta, 0)
		e.encodeBlockUltra(src)
	default:
		e.reset(src, autoDelta, 0)
		if e.pos == 0 {
			e.encodeBlockBest(src, nil, nil)
		} else {
			e.dict.bestRun(dictSetupFor(level, n), src, e.pos, func(l *[1 << bestLTableBits]uint64, s *[1 << bestSTableBits]uint64) int {
				e.encodeBlockBest(src, l, s)
				return 0
			})
		}
	}
	if e.nTok > e.tok0 {
		e.endChunk()
	}
	if debugEncode && e.pos != len(e.src) {
		panic("operations do not cover the block")
	}
}

// parseDict parses src, which starts with the content of e.dict, with parser k of parseAsm, or its version for 64 KB,
// in assembly if asm. The tables hold the content as the setup of level says.
func (e *simdEncoder) parseDict(src []byte, level, k int, asm bool) {
	if dictSetupFor(level, len(src)-e.pos) == dictSetupB {
		e.parseDictB(src, k, asm)
		return
	}
	if len(src) <= 64<<10 {
		k += simdAsmFast64K
	}
	c := dictSIMDClasses[0][k]
	if asm {
		c = dictSIMDClasses[1][k]
	}
	e.dict.dictRun(c, dictSetupFor(level, len(src)-e.pos), src, e.pos, func(w *dictWork) int {
		switch {
		case asm:
			e.runAsm(src, k, w.b)
		case k == simdAsmFast:
			e.encodeFastBlockGo(src, (*[1 << 13]uint32)(w.u32[0]))
		case k == simdAsmBlock:
			e.encodeBlockGo(src, (*[1 << 15]uint32)(w.u32[0]))
		case k == simdAsmBetter:
			e.encodeBlockBetterGo(src, (*[1 << 17]uint32)(w.u32[0]), (*[1 << 14]uint32)(w.u32[1]))
		case k == simdAsmFast64K:
			e.encodeFastBlockGo64K(src, (*[1 << 13]uint16)(w.u16[0]))
		case k == simdAsmBlock64K:
			e.encodeBlockGo64K(src, (*[1 << 14]uint16)(w.u16[0]))
		default:
			e.encodeBlockBetterGo64K(src, (*[1 << 16]uint16)(w.u16[0]), (*[1 << 13]uint16)(w.u16[1]))
		}
		return 0
	})
}

// parseDictB parses src, which starts with the content of e.dict, with setup B at LevelFastestSIMD or LevelBalancedSIMD,
// k simdAsmBlock or simdAsmBetter, in assembly if asm. With e.keys, the parsers take entries where they say.
func (e *simdEncoder) parseDictB(src []byte, k int, asm bool) {
	c := dictBClassOf(len(src) - e.pos)
	l, dt, dts := dictBFastestSIMD, e.dict.dictBContent(dictBLong), []uint32(nil)
	if k == simdAsmBetter {
		l, dts = dictBBalancedSIMD, e.dict.dictBContent(dictBShort)
	}
	dictBRun(l, c, func(t []uint32) int {
		cl := &dictBClasses[l][c]
		n := 1 << cl.bits[0]
		switch {
		case asm:
			e.runAsmB(src, k, c, t, dt, dts)
		case k == simdAsmBlock && e.keys != 0:
			simdBlockPhrases(e, src, t, dt, cl, e.dict.phrases.keyTab(cl.hash, cl.bits[0]))
		case k == simdAsmBlock:
			e.encodeBlockGoB(src, t, dt, cl)
		case e.keys != 0:
			p := e.dict.phrases
			simdBetterPhrases(e, src, t[:n], t[n:], dt, dts, cl, p.keyTab(cl.hash, cl.bits[0]), p.keyTab(4, cl.bits[1]))
		default:
			e.encodeBlockBetterGoB(src, t[:n], t[n:], dt, dts, cl)
		}
		return 0
	})
}

// reset starts a block for src, which must save at least save bytes. deltaDiv is as e.deltaDiv.
// With e.dict, the block starts after the content, with the repeat offset of the dictionary.
func (e *simdEncoder) reset(src []byte, deltaDiv, save int) {
	s0, rep, typ := 0, 1, uint64(simdBlockType)
	if e.dict != nil {
		s0, rep, typ = len(e.dict.content), e.dict.repeat, simdDictBlockType
	}
	n := len(src) - s0
	size := n
	if deltaDiv > 0 {
		size += n
	}
	if cap(e.buf) < size {
		e.buf = make([]byte, size)
	}
	e.lits, e.dlits = e.buf[:n], e.buf[n:size]
	if deltaDiv < 0 {
		e.dlits = e.lits
	}
	e.out = binary.AppendUvarint(e.out[:0], typ<<24|uint64(n))
	e.out = append(e.out, simdChunkLimit)
	e.tokStart = 0
	switch {
	case e.opts.litOnly:
		// Literals only have no chunks.
	case e.opts.bigChunks:
		e.out[len(e.out)-1] = simdBigChunkLimit
	case e.opts.smallChunks:
		e.out[len(e.out)-1], e.tokStart = simdSmallChunkLimit, simdChunkOps-simdSmallChunkOps
	}
	// Operations are fewer than n/2, so this bounds the chunks and literal blocks.
	// Each chunk can switch between plain and delta literals, which starts a literal block.
	chunks := n/2/simdChunkOps + 2
	parts := n/pivco.MaxBlockSize + chunks + 2
	if cap(e.chunkRecs) < chunks*simdRecordMax {
		e.chunkRecs, e.switches = make([]byte, 0, chunks*simdRecordMax), make([]int, 0, chunks+2)
	}
	if cap(e.litRecs) < parts*(3+128) {
		e.litRecs = make([]byte, 0, parts*(3+128))
	}
	e.chunkRecs, e.switches, e.tokTabs = e.chunkRecs[:0], e.switches[:0], e.tokTabs[:0]
	e.nTok, e.tok0, e.nLL, e.nOffc, e.nEsc, e.nRaw, e.nLits, e.chunks, e.ents = e.tokStart, e.tokStart, 0, 0, 0, 0, 0, 0, 0
	e.opLits, e.chunkLits = 0, 0
	e.acc, e.nacc, e.overlap, e.deltaShort, e.splitCost, e.chunkPos = 0, 0, false, false, 0, s0
	e.src, e.tail, e.pos, e.rep, e.deltaDiv, e.limit = src, nil, s0, rep, deltaDiv, n-max(simdMinSaving, save)
	e.have = [len(e.have)]bool{}
	// From the options here, so encoders that tests set up parse without options.
	o := &e.opts
	e.splitLen, e.ent, e.backRef, e.minMatch = simdSplit[o.splitLong], simdEntropyLimit[o.entropy], backRefLimits[o.backRef], simdMinMatch[o.minMatch]
	e.minRep = max(0, e.minMatch-simdMinRepLess)
	e.minNear = o.minMatch == 1
	e.parseOpts = o.backRef != 0 || e.minMatch != 0 || o.nearAlign
	e.maxOp = simdMaxOps[o.maxLen]
	e.fastOK = deltaDiv == 0 && e.splitLen == 0 && e.maxOp == simdMaxLong
	e.align.reset(e.backRef, e.minMatch, e.minNear)
	e.splitBelow = simdSplitBelow[o.noOverlap]
	if e.noOverlap {
		e.splitBelow = max(e.splitBelow, simdMaxLen)
	}
}

// literalsOnly makes the block of src only literals (EncoderLiteralsOnly): with no operations, they all follow the
// last one. The level sets how the literals are coded and what the block must save, as for its parsers. n is the size
// the saving is of.
func (e *simdEncoder) literalsOnly(src []byte, level, n int) {
	save := n >> 5
	switch level &^ LevelSIMDDelta {
	case LevelSuperFastSIMD:
		e.fastCode, e.litSave, save = 1, 4, n>>3
	case LevelFastestSIMD:
		e.fastCode, e.litSave = 4096, 5
	case LevelSmallestSIMD, LevelUltraSIMD:
		save = 0
	}
	e.reset(src, 0, save)
	e.emitLiterals(src[e.pos:])
}

// emitLiterals adds the literals after the last operation.
func (e *simdEncoder) emitLiterals(lits []byte) {
	e.tail = lits
	e.pos += len(lits)
}

// The parsers add the common operations with fast, putOffset, putBits, putLits and putMatch,
// which must stay inlinable to save the calls, and leave the others to the emitters.

// fast reports whether the plain literals src[from:base], and a match at offset that ends at s, fit putLits and putMatch.
// Delta literals and splits are rare, so they are left to the emitters.
func (e *simdEncoder) fast(src []byte, from, base, s, offset int) bool {
	return e.fastOK && base-from <= simdMaxLong && len(src)-from >= simdMaxLen && e.oneOp(offset, s-base)
}

// oneOp reports whether putMatch can add a match of length bytes at offset.
// With copies, the emitters take every match, as they report it.
func (e *simdEncoder) oneOp(offset, length int) bool {
	return !e.copies && (offset >= length || offset >= e.splitBelow) && (length <= simdMaxLen || e.oneLen(length) && offset >= simdMaxLen)
}

// oneLen reports whether a literal run or match of n bytes fits one operation: at most simdMaxLong bytes, and no split.
func (e *simdEncoder) oneLen(n int) bool {
	return n <= e.maxOp && uint(n-simdMaxLen-1) >= e.splitLen
}

// matchAt returns how many bytes match at src[a:] and src[b:], with b < a, like matchLen.
// It inlines, where matchLen is an assembly call on amd64.
func matchAt(src []byte, a, b int) (n int) {
	for ; a+n <= len(src)-8; n += 8 {
		if diff := load64(src, a+n) ^ load64(src, b+n); diff != 0 {
			return n + bits.TrailingZeros64(diff)>>3
		}
	}
	for a+n < len(src) && src[a+n] == src[b+n] {
		n++
	}
	return n
}

// putOffset adds the symbol of a match offset, and returns its raw bits and their count for putBits.
func (e *simdEncoder) putOffset(offset int) (uint64, int) {
	// With the 8, offsets below 16 code as themselves without raw bits, and need no branch.
	b := bits.Len(uint(offset)|8) - 4
	e.offc[e.nOffc&(simdChunkOps-1)] = byte(8*b + offset>>b)
	e.nOffc++
	return uint64(offset & (1<<b - 1)), b
}

// putBits adds the n raw bits of v.
func (e *simdEncoder) putBits(v uint64, n int) {
	// Store and advance without a branch, since the stores come at an irregular pace.
	// e.raw has room, as the offsets of a chunk have at most 20 raw bits each.
	acc := e.acc | v<<(e.nacc&63)
	n += e.nacc
	binary.LittleEndian.PutUint32(e.raw[e.nRaw&(simdRawSize-1):], uint32(acc))
	k := n >> 5
	e.nRaw += k << 2
	e.acc, e.nacc = acc>>(k<<5&63), n&31
}

// putLL adds the literal length ll, at most simdMaxLong, and returns the literal bit of the operation.
func (e *simdEncoder) putLL(ll int) byte {
	// Operations with and without literals alternate unpredictably, so don't branch on it.
	n := min(ll, 1)
	e.ll[e.nLL&(simdChunkOps-1)] = byte(min(ll, simdMaxLen+1))
	e.nLL += n
	if ll > simdMaxLen {
		e.esc[e.nEsc&(2*simdChunkOps-1)] = byte(ll - simdMaxLen - 1)
		e.nEsc++
	}
	return byte(n) << 1
}

// putLits adds the ll plain literals at src[from:], where ll is at most simdMaxLong.
// src has at least simdMaxLen bytes from from, so e.lits, as long as src, has as much room after its literals.
func (e *simdEncoder) putLits(src []byte, from, ll int) {
	if ll > simdMaxLen {
		copy(e.lits[e.nLits:], src[from:from+ll])
	} else {
		store256(e.lits, e.nLits, load256(src, from))
	}
	e.nLits += ll
	e.pos += ll
}

// putMatch adds an operation with the literal and repeat bits t, and a match at offset that satisfies oneOp.
// The offset becomes the repeat offset. It returns whether the chunk is full.
func (e *simdEncoder) putMatch(t byte, offset, length int) bool {
	e.rep = offset
	if length > simdMaxLen {
		e.esc[e.nEsc&(2*simdChunkOps-1)] = byte(length - simdMaxLen - 1)
		e.nEsc++
		t |= (simdMaxLen + 1) << 2
	} else {
		t |= byte(length) << 2
		e.overlap = e.overlap || offset < length
	}
	e.tok[e.nTok&(simdChunkOps-1)] = t
	e.nTok++
	e.pos += length
	return e.nTok == simdChunkOps
}

// putEntry adds an operation with the literal bit t that copies entry idx of the phrase book, of length bytes
// (SPEC_DICT.md 2.4): its number in raw bits, and no offset. The repeat offset stays. It returns whether the chunk is full.
// An entry of no bytes would break the chunk's rule of a byte of output for each operation.
func (e *simdEncoder) putEntry(t byte, idx, length int) bool {
	b := bits.Len(uint(idx+1)) - 1
	e.putBits(uint64(idx+1-1<<b), b)
	e.tok[e.nTok&(simdChunkOps-1)] = t | byte(simdEntCode+b)<<2
	e.nTok++
	e.ents++
	e.sink.entry(idx)
	e.pos += length
	return e.nTok == simdChunkOps
}

// emitEntryLits adds lits, then an operation that copies entry idx of the phrase book, of length bytes.
func (e *simdEncoder) emitEntryLits(lits []byte, idx, length int) {
	if !e.oneLen(len(lits)) {
		lits = e.longLits(lits)
	}
	var t byte
	if len(lits) > 0 {
		t = e.putLL(len(lits))
		if e.deltaDiv != 0 {
			e.deltaLits(lits, e.rep)
		} else {
			e.nLits += copy(e.lits[e.nLits:], lits)
		}
		e.pos += len(lits)
	}
	if e.putEntry(t, idx, length) {
		e.endChunk()
	}
}

// emitCopyLits adds lits, then a match of length bytes at offset.
func (e *simdEncoder) emitCopyLits(lits []byte, offset, length int) {
	if !e.oneLen(len(lits)) {
		lits = e.longLits(lits)
	}
	e.copied(e.pos+len(lits), offset, length, false)
	prev := e.rep
	e.rep = offset
	e.putBits(e.putOffset(offset))
	if len(lits) > simdMaxLen || length > simdMaxLen || offset < length && offset < e.splitBelow {
		e.emitLong(lits, prev, 0, length)
		return
	}
	var t byte
	if len(lits) > 0 {
		t = 2
		e.ll[e.nLL] = byte(len(lits))
		e.nLL++
		if e.deltaDiv != 0 {
			e.deltaLits(lits, prev)
		} else {
			e.nLits += copy(e.lits[e.nLits:], lits)
		}
		e.pos += len(lits)
	}
	e.overlap = e.overlap || offset < length
	e.tok[e.nTok] = t | byte(length)<<2
	e.nTok++
	e.pos += length
	if e.nTok == simdChunkOps {
		e.endChunk()
	}
}

// emitRepeatLits adds lits, then a match of length bytes at the repeat offset.
func (e *simdEncoder) emitRepeatLits(lits []byte, length int) {
	if !e.oneLen(len(lits)) {
		lits = e.longLits(lits)
	}
	e.copied(e.pos+len(lits), e.rep, length, true)
	if len(lits) > simdMaxLen || length > simdMaxLen || e.rep < length && e.rep < e.splitBelow {
		e.emitLong(lits, e.rep, 1, length)
		return
	}
	t := byte(1)
	if len(lits) > 0 {
		t |= 2
		e.ll[e.nLL] = byte(len(lits))
		e.nLL++
		if e.deltaDiv != 0 {
			e.deltaLits(lits, e.rep)
		} else {
			e.nLits += copy(e.lits[e.nLits:], lits)
		}
		e.pos += len(lits)
	}
	e.overlap = e.overlap || e.rep < length
	e.tok[e.nTok] = t | byte(length)<<2
	e.nTok++
	e.pos += length
	if e.nTok == simdChunkOps {
		e.endChunk()
	}
}

// emitCopy adds a match of length bytes at offset, without literals.
func (e *simdEncoder) emitCopy(offset, length int) {
	if debugEncode && e.pos == 0 {
		panic("first operation without literals")
	}
	e.copied(e.pos, offset, length, false)
	e.rep = offset
	e.putBits(e.putOffset(offset))
	e.emitLong(nil, 0, 0, length)
}

// copied gives the sink, if set, the match of length bytes at offset that starts at pos of the content and the block.
func (e *simdEncoder) copied(pos, offset, length int, repeat bool) {
	if e.sink != nil {
		if e.dict != nil {
			pos -= len(e.dict.content)
		}
		e.sink.addCopy(pos, length, offset, repeat)
	}
}

// longLits adds operations of only literals from lits, until the rest fits the operation of the match after them.
func (e *simdEncoder) longLits(lits []byte) []byte {
	for !e.oneLen(len(lits)) {
		n := e.maxOp
		if uint(len(lits)-simdMaxLen-1) < e.splitLen {
			n = simdMaxLen
		}
		e.emitLong(lits[:n], e.rep, 1, 0)
		lits = lits[n:]
	}
	return lits
}

// emitLong adds an operation with lits, at most simdMaxLong of them, and a match of length bytes at e.rep,
// split into more operations if needed. t is the repeat bit of the operation, and prev the repeat offset before it.
// The offset of the match must already be added.
func (e *simdEncoder) emitLong(lits []byte, prev int, t byte, length int) {
	if n := len(lits); n > 0 {
		t |= 2
		if n > simdMaxLen {
			e.esc[e.nEsc] = byte(n - simdMaxLen - 1)
			e.nEsc++
			n = simdMaxLen + 1
		}
		e.ll[e.nLL] = byte(n)
		e.nLL++
		if e.deltaDiv != 0 {
			e.deltaLits(lits, prev)
		} else {
			e.nLits += copy(e.lits[e.nLits:], lits)
		}
		e.pos += len(lits)
	}
	step, split, offset := simdMaxLen, false, e.rep
	switch {
	case length == 0 || e.rep >= e.splitBelow:
		if e.rep >= simdMaxLen {
			step = simdMaxLong
		}
	case e.budget && e.splitCost > simdSplitBudget(e.nTok-e.tok0):
		e.noOverlap, e.splitBelow = false, 0
	default:
		step, split = e.rep, true
	}
	cost := -(length + simdMaxLen - 1) / simdMaxLen
	for {
		n := min(length, step, e.maxOp)
		if uint(n-simdMaxLen-1) < e.splitLen {
			n = min(n, simdMaxLen)
		}
		if n > simdMaxLen {
			e.esc[e.nEsc] = byte(n - simdMaxLen - 1)
			e.nEsc++
			t |= (simdMaxLen + 1) << 2
		} else {
			t |= byte(n) << 2
			e.overlap = e.overlap || e.rep < n
		}
		e.tok[e.nTok] = t
		e.nTok++
		e.pos += n
		length -= n
		cost++
		if e.nTok == simdChunkOps {
			e.endChunk()
		}
		if length == 0 {
			if split {
				// The parsers continue from the offset of the match as the repeat offset, as without the split:
				// they find most matches of short runs by it. An operation of no bytes sets it, while the chunk
				// outputs more bytes than it has operations. Else the parsers take the multiple.
				if e.rep != offset && e.pos-e.chunkPos > e.nTok-e.tok0 {
					e.putBits(e.putOffset(offset))
					e.rep = offset
					e.tok[e.nTok] = 0
					e.nTok++
					cost += 2
					if e.nTok == simdChunkOps {
						e.endChunk()
					}
				}
				e.splitCost += cost
			}
			return
		}
		t = 1
		switch {
		case split && step < length && n == step && (step < e.splitBelow || step < simdMaxLen && length > 2*simdMaxLen):
			// The output repeats every e.rep bytes, and now holds at least twice that, so twice the offset matches too.
			// A piece that EncoderSplitLong cut shorter than the offset doesn't; the next piece then can't overlap.
			// Below 32, a long rest goes on doubling past splitBelow, to operations of up to 288 bytes.
			e.rep *= 2
			e.putBits(e.putOffset(e.rep))
			t, step = 0, e.rep
			cost++
			switch {
			case step < e.splitBelow:
			case step >= simdMaxLen:
				step = simdMaxLong
			case length <= 2*simdMaxLen:
				// The rest goes as without splits.
				step = simdMaxLen
			}
		case step == simdMaxLen && (simdLongRuns && length > 2*simdMaxLen || e.noOverlap && e.nTok == e.tok0 && e.rep < simdMaxLen):
			// The output now holds 32 bytes of the period, so the first multiple of it from 32 matches too,
			// in operations of up to 288 bytes. A chunk that the budget stopped splitting ended in the match,
			// and the next continues it so, as it splits.
			e.rep *= (simdMaxLen + e.rep - 1) / e.rep
			e.putBits(e.putOffset(e.rep))
			t, step, split = 0, simdMaxLong, e.noOverlap
		}
	}
}

// simdSplitCost makes LevelSmallestSIMD price the splits of noOverlap.
var simdSplitCost = false

// simdLongRuns makes the parsers continue matches longer than 64 bytes at offsets below 32 at a multiple of the offset,
// as LevelSmallestSIMD does, instead of in operations of 32 bytes.
var simdLongRuns = false

// deltaLits adds lits, and their delta literals (SPEC_SIMD.md 4.5), for an operation at e.pos with repeat offset rep.
func (e *simdEncoder) deltaLits(lits []byte, rep int) {
	n := e.nLits
	e.nLits += copy(e.lits[n:], lits)
	e.opLits = e.nLits
	dl := e.dlits[n:e.nLits]
	if e.deltaDiv > 0 {
		copy(dl, lits)
	}
	// The no-overlap flag raises the references to 32 (SPEC_SIMD.md 4.5), so a chunk that doesn't can't have it.
	r := min(rep, e.pos)
	if raised := min(max(rep, simdMaxLen), e.pos); e.noOverlap {
		r = raised
	} else if r != raised {
		e.deltaShort = true
	}
	if r == 0 {
		return
	}
	dl, ref := dl[:min(len(lits), simdMaxLen)], e.src[e.pos-r:]
	if r >= simdMaxLen {
		for j := range dl {
			dl[j] -= ref[j]
		}
		return
	}
	for j := range dl {
		dl[j] -= ref[j%r]
	}
}

// endChunk codes the streams of the current chunk to e.out and its record to e.chunkRecs.
// With EncoderBigChunks, the first fill of the streams moves to e.spill instead, and the second starts at 1,
// so the chunk has 2*simdChunkOps-1 operations. The raw bits go on in e.acc.
func (e *simdEncoder) endChunk() {
	if e.opts.bigChunks && e.tok0 == 0 && e.nTok == simdChunkOps {
		s := e.spill
		copy(s.tok[:], e.tok[:])
		s.nLL, s.nOffc, s.nEsc = copy(s.ll[:], e.ll[:e.nLL]), copy(s.offc[:], e.offc[:e.nOffc]), copy(s.esc[:], e.esc[:e.nEsc])
		s.nRaw = copy(s.raw[:], e.raw[:e.nRaw])
		e.nTok, e.tok0, e.nLL, e.nOffc, e.nEsc, e.nRaw = 1, 1-simdChunkOps, 0, 0, 0, 0
		return
	}
	for ; e.nacc > 0; e.nacc -= 8 {
		e.raw[e.nRaw] = byte(e.acc)
		e.nRaw++
		e.acc >>= 8
	}
	e.acc, e.nacc = 0, 0
	tok, ll, offc, esc, raw := e.tok[e.tokStart:e.nTok], e.ll[:e.nLL], e.offc[:e.nOffc], e.esc[:e.nEsc], e.raw[:e.nRaw]
	if e.tok0 < 0 {
		s := e.spill
		tok = append(s.tok[:simdChunkOps], tok[1:]...)
		ll, offc = append(s.ll[:s.nLL], ll...), append(s.offc[:s.nOffc], offc...)
		esc, raw = append(s.esc[:s.nEsc], esc...), append(s.raw[:s.nRaw], raw...)
	}
	// The parsers' operations average at least 4 bytes, so 8 MiB fits in simdMaxChunks chunks. Fail the block if not.
	if e.chunks++; e.chunks > simdMaxChunks {
		e.limit = -1
	}
	// A block that is already too large fails, so don't code more.
	if len(e.out)+len(e.chunkRecs) <= e.limit {
		if e.ents > 0 && len(e.tokTabs) > 0 {
			e.expandTokTabs()
		}
		var flags byte
		if !e.overlap && (e.deltaDiv >= 0 || !e.deltaShort) {
			flags = 2
		}
		if e.deltaDiv < 0 {
			flags |= 1
		}
		rec, size := len(e.chunkRecs), len(e.out)+len(e.chunkRecs)
		e.chunkRecs = append(e.chunkRecs, flags)
		e.chunkRecs = e.put(e.chunkRecs, simdTok, tok)
		e.chunkRecs = e.put(e.chunkRecs, simdLL, ll)
		e.chunkRecs = e.put(e.chunkRecs, simdOffc, offc)
		e.chunkRecs = e.put(e.chunkRecs, simdEsc, esc)
		if cap(e.out)-len(e.out) < len(raw) {
			e.limit = -1
		} else {
			e.out = append(e.out, raw...)
			e.chunkRecs = binary.AppendUvarint(e.chunkRecs, uint64(len(raw))<<3)
		}
		if e.deltaDiv > 0 && e.deltaChunk(len(e.out)+len(e.chunkRecs)-size) {
			e.chunkRecs[rec] |= 1
			if e.deltaShort {
				e.chunkRecs[rec] &^= 2
			}
		}
	}
	e.nTok, e.tok0, e.nLL, e.nOffc, e.nEsc, e.nRaw, e.overlap, e.deltaShort = e.tokStart, e.tokStart, 0, 0, 0, 0, false, false
	e.splitCost, e.chunkPos = 0, e.pos
	if e.budget {
		e.noOverlap, e.splitBelow = true, simdMaxLen
	}
}

// expandTokTabs gives the token tables of tokTabs the form of a block with entries (SPEC_DICT.md 2.4):
// code lengths of 200 tokens, the last 64 without codes, and class lengths with the groups of entry codes,
// without codes, and their flag code. The tables keep their codes, so the chunks code as they are.
// Only a block whose first chunks have no entries has such tables, so this is rare.
func (e *simdEncoder) expandTokTabs() {
	// The sizes of code and class lengths, without and with entries.
	sizes := [2][2]int{{simdCodeBytes[simdTok], simdEntToks / 2}, {simdClassBytes[simdTok], simdEntClassBytes}}
	grow := 0
	for _, t := range e.tokTabs {
		grow += sizes[t&1][1] - sizes[t&1][0]
	}
	r := len(e.chunkRecs)
	recs := slices.Grow(e.chunkRecs, grow)[:r+grow]
	// From the last table back, the records after each table move up to w, and the table goes below them.
	w := len(recs)
	for _, t := range slices.Backward(e.tokTabs) {
		at, s := t>>1, sizes[t&1]
		end := at + s[0]
		w -= r - end
		copy(recs[w:], recs[end:r])
		// Code lengths keep their bytes, and the tokens after them have none.
		var b [simdEntToks / 2]byte
		copy(b[:], recs[at:end])
		if t&1 == 1 {
			// Class lengths keep groups 0-13, then have the 4 entry groups, the flag codes of
			// match length codes 0-31 and 32-33, and the flag code of entries (see simdTokClassLens).
			var l [2 * simdEntClassBytes]uint8
			for i := range 2 * s[0] {
				l[i+i/14*4] = b[i/2] >> (4 * (i & 1)) & 15
			}
			l[26], l[28] = 1, 1
			b = [len(b)]byte{}
			for i, v := range l {
				b[i/2] |= v << (4 * (i & 1))
			}
		}
		w -= s[1]
		copy(recs[w:], b[:s[1]])
		r = at
	}
	e.chunkRecs, e.tokTabs = recs, e.tokTabs[:0]
}

// finish codes the literals and completes the block. It returns its size, or 0 if it is too large.
func (e *simdEncoder) finish() int {
	if len(e.out)+len(e.chunkRecs) > e.limit {
		return 0
	}
	// On incompressible data, coding the literals takes most of the time, only to fail the block.
	if e.deltaDiv <= 0 && !e.litsFit(e.limit-len(e.out)-len(e.chunkRecs)) {
		return 0
	}
	e.nLits += copy(e.lits[e.nLits:], e.tail)
	if e.ents > 0 {
		// The header of 4 bytes that reset wrote. A block without entries stays of type 2, with the tables of one.
		binary.PutUvarint(e.out, simdPhraseBlockType<<24|uint64(len(e.lits)))
	}
	if len(e.chunkRecs) > 0 {
		e.out = appendRvarint(append(e.out, e.chunkRecs...), uint64(len(e.chunkRecs)))
	}
	// The LZ section starts after the 4 byte size and the flags.
	lz := len(e.out) - 5
	e.litRecs = e.litRecs[:0]
	// Plain and delta literals go in separate literal blocks. The literals after the operations are plain.
	if len(e.switches)&1 == 1 {
		e.switches = append(e.switches, e.opLits)
	}
	e.switches = append(e.switches, e.nLits)
	cuts, i := e.litBlocks(e.splitLits), 0
	for j := 1; j < len(cuts); j++ {
		// Blocks don't span runs.
		for e.switches[i] <= cuts[j-1] {
			i++
		}
		k, lits := simdLits, e.lits
		if i&1 == 1 || e.deltaDiv < 0 {
			k, lits = simdDelta, e.dlits
		}
		e.litRecs = e.put(e.litRecs, k, lits[cuts[j-1]:cuts[j]])
		if len(e.out)+len(e.litRecs) > e.limit {
			return 0
		}
	}
	e.out = appendRvarint(append(e.out, e.litRecs...), uint64(len(e.litRecs)))
	e.out = appendRvarint(e.out, uint64(lz))
	if len(e.out) > e.limit {
		return 0
	}
	return len(e.out)
}

// litsFit reports whether the literals, with the tail, can fit in room bytes.
func (e *simdEncoder) litsFit(room int) bool {
	need := e.nLits + len(e.tail) - room
	return need <= 0 || e.sampleSave(e.tail, e.sampleSave(e.lits[:e.nLits], need)) <= 0
}

// sampleSave returns need less the bytes that coding lits in blocks of up to pivco.MaxBlockSize saves,
// estimated from the entropy of 16 samples of 256 bytes spread over each block. It stops when need is met,
// as no block codes larger than stored. The samples' entropy is lower than the block's on average,
// so literals that coding would fit rarely fail.
func (e *simdEncoder) sampleSave(lits []byte, need int) int {
	const runs, run = 16, len(e.sample) / 16
	for len(lits) > 0 && need > 0 {
		v := lits[:min(len(lits), pivco.MaxBlockSize)]
		lits = lits[len(v):]
		s := v
		if len(v) > len(e.sample) {
			// One histogram of all samples is faster than one per sample.
			for i := range runs {
				copy(e.sample[i*run:], v[i*(len(v)-run)/(runs-1):][:run])
			}
			s = e.sample[:]
		}
		clear(e.hist[:])
		e.pv.Histogram(&e.hist, s)
		need -= len(v) - simdEntropyBits(e.hist[:], len(s))*len(v)/len(s)/8
	}
	return need
}

// litBlocks returns the boundaries of the literal blocks of the runs that switches ends, from 0.
// Run i holds lits if i is even, else dlits, from the end of run i-1.
// With splitLits, the blocks are on simdLitSeg boundaries of each run, chosen for the smallest estimated size.
// Otherwise, or if that takes more than simdMaxLitBlocks blocks, the blocks of each run are equal.
func (e *simdEncoder) litBlocks(splitLits bool) []int {
	e.cuts = append(e.cuts[:0], 0)
	if splitLits {
		start := 0
		for i, end := range e.switches {
			lits := e.lits
			if i&1 == 1 {
				lits = e.dlits
			}
			e.split(lits[start:end], start)
			start = end
		}
		// A run of n literals takes up to ceil(n/simdLitSeg) blocks, so runs that end in partial segments
		// can take a few more than simdMaxLitBlocks. Equal blocks take fewer than 8 MiB/65535 plus one per run,
		// at most 257: chunks switch between plain and delta literals at most once each,
		// which leaves at most simdMaxChunks+1 runs with literals.
		if len(e.cuts) <= simdMaxLitBlocks+1 {
			return e.cuts
		}
		e.cuts = e.cuts[:1]
	}
	start := 0
	for _, end := range e.switches {
		if end > start {
			parts := (end - start + pivco.MaxBlockSize - 1) / pivco.MaxBlockSize
			size := (end - start + parts - 1) / parts
			for j := start + size; j < end; j += size {
				e.cuts = append(e.cuts, j)
			}
			e.cuts = append(e.cuts, end)
		}
		start = end
	}
	return e.cuts
}

// split adds the ends of the literal blocks of lits, which start at start,
// on simdLitSeg boundaries chosen for the smallest estimated size.
func (e *simdEncoder) split(lits []byte, start int) {
	n := (len(lits) + simdLitSeg - 1) / simdLitSeg
	e.segs = slices.Grow(e.segs[:0], n)[:n]
	for i := range e.segs {
		e.segs[i] = [256]uint32{}
		for _, b := range lits[i*simdLitSeg : min((i+1)*simdLitSeg, len(lits))] {
			e.segs[i][b]++
		}
	}
	// cost[i] is the smallest size of the first i segments, and from[i] where its last block starts.
	e.dp = slices.Grow(e.dp[:0], 2*n+2)[:2*n+2]
	cost, from := e.dp[:n+1], e.dp[n+1:]
	cost[0] = 0
	for i := 1; i <= n; i++ {
		cost[i] = math.MaxInt
		var h [256]uint64
		for j := i - 1; j >= max(0, i-pivco.MaxBlockSize/simdLitSeg); j-- {
			for v, f := range &e.segs[j] {
				h[v] += uint64(f)
			}
			// An entry is about 3 bytes.
			if c := cost[j] + 3*8 + simdLitBits(&h, min(i*simdLitSeg, len(lits))-j*simdLitSeg, e.tableBits()); c < cost[i] {
				cost[i], from[i] = c, j
			}
		}
	}
	k := len(e.cuts)
	for i := n; i > 0; i = from[i] {
		e.cuts = append(e.cuts, start+min(i*simdLitSeg, len(lits)))
	}
	slices.Reverse(e.cuts[k:])
}

// simdLitBits estimates the size in bits of a literal block of n values with histogram h:
// stored, or its entropy plus the overhead of a block with a new table of about 16 bytes, which costs tableBits more.
// The entropy is cheaper than building the tables, which would dominate the encoding of literal-heavy data.
func simdLitBits(h *[256]uint64, n, tableBits int) int {
	if n < simdMinCoded {
		return 8 * n
	}
	// n*log2(n) - sum(f*log2(f)), in 1/256 bits.
	e := n * simdLog2(uint64(n))
	for _, f := range h {
		if f > 1 {
			e -= int(f) * simdLog2(f)
		}
	}
	return min(8*n, max(e>>8, 0)+simdBlockBits+tableBits+16*8)
}

// tableBits returns what a new table costs on top of its size. LevelUltraSIMD costs it nothing, unless EncoderEntropyLimit
// asks to trade size for decode time.
func (e *simdEncoder) tableBits() int {
	if e.freeTables && e.opts.entropy == 0 {
		return 0
	}
	return 8 * e.ent.tab
}

// simdEntropyBits returns a lower bound of the entropy in bits of the counts h of n values.
// simdLog2 is within -1.88 and +0.5 of 256*log2, so n*log2(n) - sum(f*log2(f)) in 1/256 bits, as simdLitBits
// computes it, is at most 2.38n above 256 times the entropy.
func simdEntropyBits(h []uint64, n int) int {
	e := n*simdLog2(uint64(n)) - (5*n+1)/2
	for _, f := range h {
		if f > 1 {
			e -= int(f) * simdLog2(f)
		}
	}
	return max(e, 0) >> 8
}

// simdMaxEntropy is log2 of the alphabet size 2*simdCodeBytes[k] of each stream, in 1/256 bits, rounded up.
// The log2 tables are literals, so the float math of a platform can't change the output. TestSIMDLog2Tables checks them.
var simdMaxEntropy = [simdLits + 1]int{simdTok: 1815, simdLL: 1303, simdOffc: 1910, simdEsc: 2048, simdLits: 2048}

// simdEntMaxEntropy is simdMaxEntropy of the tokens of blocks with entries, simdEntToks of them.
const simdEntMaxEntropy = 1957

// simdLog2Frac holds log2(1+i/256) in 1/256 units, rounded.
var simdLog2Frac = [256]uint8{
	0, 1, 3, 4, 6, 7, 9, 10, 11, 13, 14, 16, 17, 18, 20, 21,
	22, 24, 25, 26, 28, 29, 30, 32, 33, 34, 36, 37, 38, 40, 41, 42,
	44, 45, 46, 47, 49, 50, 51, 52, 54, 55, 56, 57, 59, 60, 61, 62,
	63, 65, 66, 67, 68, 69, 71, 72, 73, 74, 75, 77, 78, 79, 80, 81,
	82, 84, 85, 86, 87, 88, 89, 90, 92, 93, 94, 95, 96, 97, 98, 99,
	100, 102, 103, 104, 105, 106, 107, 108, 109, 110, 111, 112, 113, 114, 116, 117,
	118, 119, 120, 121, 122, 123, 124, 125, 126, 127, 128, 129, 130, 131, 132, 133,
	134, 135, 136, 137, 138, 139, 140, 141, 142, 143, 144, 145, 146, 147, 148, 149,
	150, 151, 152, 153, 154, 155, 155, 156, 157, 158, 159, 160, 161, 162, 163, 164,
	165, 166, 167, 168, 169, 169, 170, 171, 172, 173, 174, 175, 176, 177, 178, 178,
	179, 180, 181, 182, 183, 184, 185, 185, 186, 187, 188, 189, 190, 191, 192, 192,
	193, 194, 195, 196, 197, 198, 198, 199, 200, 201, 202, 203, 203, 204, 205, 206,
	207, 208, 208, 209, 210, 211, 212, 212, 213, 214, 215, 216, 216, 217, 218, 219,
	220, 220, 221, 222, 223, 224, 224, 225, 226, 227, 228, 228, 229, 230, 231, 231,
	232, 233, 234, 234, 235, 236, 237, 238, 238, 239, 240, 241, 241, 242, 243, 244,
	244, 245, 246, 247, 247, 248, 249, 249, 250, 251, 252, 252, 253, 254, 255, 255,
}

// simdLog2 returns log2(x) for x > 0 in 1/256 units, from the 9 top bits of x.
func simdLog2(x uint64) int {
	b := bits.Len64(x) - 1
	return b<<8 + int(simdLog2Frac[x<<(63-b)>>55&0xff])
}

// deltaChunk reports whether the current chunk, with lz bytes of operations, takes delta literals:
// when they are estimated to save 1/e.deltaDiv of the chunk. It records where the literals switch.
func (e *simdEncoder) deltaChunk(lz int) bool {
	start := e.chunkLits
	e.chunkLits = e.opLits
	if start == e.opLits {
		return false
	}
	raw, delta := e.litBits(e.lits[start:e.opLits]), e.litBits(e.dlits[start:e.opLits])
	d := raw-delta > (raw+8*lz)/e.deltaDiv
	if d != (len(e.switches)&1 == 1) {
		e.switches = append(e.switches, start)
	}
	return d
}

// litBits returns the estimated size of lits in bits.
func (e *simdEncoder) litBits(lits []byte) int {
	e.histogram(lits, 256)
	e.tmp[0].setCode(&e.hist, 256)
	n, _ := e.tmp[0].cost(&e.hist, 256)
	return n
}

// histogram sets e.hist[:syms] to the counts of v, whose values are below syms.
func (e *simdEncoder) histogram(v []byte, syms int) {
	clear(e.hist[:syms])
	e.pv.Histogram(&e.hist, v)
}

// put appends the values v of stream k to e.out, and their entry to recs. k is simdDelta for delta literals.
// It takes the smallest of storing v, the current table and new tables for v.
// With e.litSave, literals are stored unless coding them saves more than that part of their size.
// With e.fastCode, it takes the current table when that is smaller than storing,
// and otherwise only tries one new table.
// If v doesn't fit, the block fails.
func (e *simdEncoder) put(recs []byte, k int, v []byte) []byte {
	layout := k
	k = min(k, simdLits)
	// The values of the stream are below syms. New tables take codeBytes or classBytes.
	syms, codeBytes, classBytes, maxEntropy := 2*simdCodeBytes[k], simdCodeBytes[k], simdClassBytes[layout], simdMaxEntropy[k]
	if k == simdTok && e.ents > 0 {
		// The tokens of a block with entries (SPEC_DICT.md 2.4).
		syms, codeBytes, classBytes, maxEntropy = simdEntToks, simdEntToks/2, simdEntClassBytes, simdEntMaxEntropy
	}
	var best *simdTable
	// Coding v must take fewer bytes than limit.
	limit := len(v)
	if k == simdLits && e.litSave > 0 {
		limit -= len(v) >> e.litSave
	}
	limit = min(limit, len(v)-e.ent.save, len(v)*e.ent.bits>>6)
	bestBits := 8 * limit
	blockBits := simdBlockBits
	if e.fastCode != 0 {
		blockBits = simdFastBlockBits
	}
	try := func(t *simdTable, extra int) {
		if n, ok := t.cost(&e.hist, syms); ok && n+extra+blockBits < bestBits {
			best, bestBits = t, n+extra+blockBits
		}
	}
	// As simdMinCoded, for blockBits. The escapes of a chunk can be more than a pivco block holds.
	coded := limit > 0 && len(v) > blockBits/7 && len(v) <= pivco.MaxBlockSize
	if coded {
		e.histogram(v, syms)
		if e.have[k] {
			try(&e.cur[k], 0)
		}
		// Dictionary tables cost no table bytes, as decoders build them once (SPEC_DICT.md 2.3).
		if e.dict != nil && e.dict.tabs != nil {
			for i := range e.dict.tabs.n[k] {
				try(&e.dict.tabs.tab[k][i], 0)
			}
		}
		if e.fastCode == 0 || best == nil {
			// No prefix code codes v in fewer bits than its entropy, so new tables that can't win with that aren't built.
			// The entropy is at most simdMaxEntropy per value, so it is only computed when it can stop a table.
			low := e.tableBits() + blockBits
			if low < bestBits && bestBits <= low+(len(v)*maxEntropy+255)>>8+8*codeBytes {
				low += simdEntropyBits(e.hist[:syms], len(v))
			}
			if len(v) >= e.fastCode && low+8*codeBytes < bestBits {
				e.tmp[0].setCode(&e.hist, syms)
				try(&e.tmp[0], e.tableBits()+8*e.tmp[0].n)
			}
			if (e.fastCode == 0 || len(v) < e.fastCode) && low+8*classBytes < bestBits {
				e.tmp[1].setClass(layout, &e.hist, syms)
				try(&e.tmp[1], e.tableBits()+8*e.tmp[1].n)
			}
		}
	}
	room := cap(e.out) - len(e.out)
	if best != nil {
		if best == &e.tmp[0] && e.opts.shape {
			e.shape(best, k, syms)
		}
		mode, n := simdCurrent, 0
		if best != &e.cur[k] {
			mode, n = best.mode, best.n
			// Tables are only built when used. Dictionary tables have no table bytes:
			// they are built and shared, and never become current.
			if n > 0 && best.t.SetLengths(&best.lens) != nil {
				panic("invalid table")
			}
		}
		// Only tokens and literal blocks store their number of values (SPEC_SIMD.md 2.2).
		hdr := 0
		if k == simdTok || k == simdLits {
			hdr = 2
		}
		if size := hdr + best.t.BlockSize(e.hist[:syms]); size <= room && size+n < limit {
			out := e.out[len(e.out):][:size]
			if hdr > 0 {
				binary.LittleEndian.PutUint16(out, uint16(len(v)))
			}
			if e.pv.Encode(out[hdr:], v, &best.t) == nil {
				recs = binary.AppendUvarint(recs, uint64(size)<<3|uint64(mode))
				e.out = e.out[:len(e.out)+size]
				if n > 0 {
					if k == simdTok && e.ents == 0 && (e.chains != nil || e.keys != 0) {
						e.tokTabs = append(e.tokTabs, len(recs)<<1|(mode-simdCodeLens))
					}
					recs = append(recs, best.b[:n]...)
					e.cur[k], e.have[k] = *best, true
				}
				if e.sink != nil {
					e.sink.add(e, layout, e.hist[:syms], mode, size+n)
				}
				return recs
			}
		}
	}
	if room < len(v) {
		e.limit = -1
		return recs
	}
	if e.sink != nil && coded {
		e.sink.add(e, layout, e.hist[:syms], simdStored, len(v))
	}
	e.out = append(e.out, v...)
	return binary.AppendUvarint(recs, uint64(len(v))<<3)
}

// cost returns the size in bits of histogram h[:syms] coded with t, and false if a value has no code.
func (t *simdTable) cost(h *[256]uint64, syms int) (int, bool) {
	var n uint64
	ok := true
	for v, f := range h[:syms] {
		n += f * uint64(t.lens[v])
		ok = ok && (f == 0 || t.lens[v] != 0)
	}
	return int(n), ok
}

// setCode sets t to the Huffman code of h, as code lengths of a stream of values below syms. h must not be empty.
func (t *simdTable) setCode(h *[256]uint64, syms int) {
	if !pivco.BuildLengths(h[:syms], &t.lens) {
		panic("empty histogram")
	}
	t.mode = simdCodeLens
	t.setNibbles(t.lens[:syms])
}

// shape reshapes the new code lengths t of stream k, whose values are below syms, to decode faster (EncoderShapeTables).
// Its unused values that may get codes are those valid in the stream.
func (e *simdEncoder) shape(t *simdTable, k, syms int) {
	if e.shaper == nil {
		e.shaper = new(pivco.Shaper)
	}
	lo, hi := 0, syms
	switch k {
	case simdTok:
		hi = 2 * simdCodeBytes[simdTok]
	case simdLL, simdOffc:
		lo = 1
	}
	// The counts above syms are those of earlier streams.
	h := e.hist
	clear(h[syms:])
	if e.shaper.Shape(&h, &t.lens, lo, hi) {
		t.setNibbles(t.lens[:syms])
	}
}

// setClass sets t to the class lengths of h for layout k (SPEC_SIMD.md 2.3).
// The values of the stream are below syms.
func (t *simdTable) setClass(k int, h *[256]uint64, syms int) {
	var cl [2 * simdEntClassBytes]uint8
	n := 0
	if k == simdTok {
		n = simdTokClassLens(h, syms, &cl, &t.lens)
	} else {
		lay := &simdLayouts[k]
		var w [24]uint64
		var lim [24]uint8
		for v, c := range lay.class[:syms] {
			if c != 0xff {
				w[c] += h[v]
				lim[c] = max(lim[c], lay.in[v])
			}
		}
		n = lay.n
		for c := range lim[:n] {
			lim[c] = pivco.MaxCodeLen - lim[c]
		}
		simdLimitedLens(w[:n], lim[:n], cl[:n])
		t.lens = [256]uint8{}
		for v, c := range lay.class[:syms] {
			if c != 0xff && cl[c] != 0 {
				t.lens[v] = cl[c] + lay.in[v]
			}
		}
	}
	t.mode = simdClassLens
	if k == simdDelta {
		t.mode = simdDeltaLens
	}
	t.setNibbles(cl[:n])
}

// simdTokClassLens sets cl to the token class lengths of h (SPEC_SIMD.md A.4), and lens to the code lengths.
// The tokens are below syms: 136, or simdEntToks in a block with entries, whose class lengths add the groups
// of entry codes and their flag code (SPEC_DICT.md 2.4). It returns the number of class lengths.
func simdTokClassLens(h *[256]uint64, syms int, cl *[2 * simdEntClassBytes]uint8, lens *[256]uint8) int {
	// The layout of entry codes adds 4 groups, and has those of SPEC_SIMD.md A.4 for codes 0-33.
	grp, groups := &simdTok4, 14
	if syms > 136 {
		groups = 18
	}
	// fset is the flag code of match length code ml: of codes 0-31, 32-33 or entry codes.
	fset := func(ml int) int { return ml>>5 + ml/simdEntCode }
	var w [18]uint64
	var fw [2][4]uint64
	for v := range syms {
		w[grp.class[v>>2]] += h[v]
		if v < 136 {
			fw[v>>7][v&3] += h[v]
		}
	}
	f := [3][]uint8{cl[groups : groups+4], cl[groups+4 : groups+8], cl[groups+8 : groups+12]}
	var maxF [3]uint8
	for i := range fw {
		simdLimitedLens(fw[i][:], []uint8{3, 3, 3, 3}, f[i])
		maxF[i] = slices.Max(f[i])
	}
	n := groups + 8
	if groups > 14 {
		// Entry codes have no flags 1 and 3, as their bit 0 must be 0, so the only complete code has 1 bit for flags 0 and 2,
		// whichever are used. simdLimitedLens would give a code to flag 1 with fewer than two of them.
		f[2][0], f[2][2], maxF[2] = 1, 1, 1
		n += 4
	}
	var lim [18]uint8
	for c := range lim {
		lim[c] = pivco.MaxCodeLen
	}
	for ml := range syms / 4 {
		c := grp.class[ml]
		lim[c] = min(lim[c], pivco.MaxCodeLen-grp.in[ml]-maxF[fset(ml)])
	}
	simdLimitedLens(w[:groups], lim[:groups], cl[:groups])
	*lens = [256]uint8{}
	for v := range syms {
		ml := v >> 2
		if g, fl := cl[grp.class[ml]], f[fset(ml)][v&3]; g != 0 && fl != 0 {
			lens[v] = g + grp.in[ml] + fl
		}
	}
	return n
}

func (t *simdTable) setNibbles(l []uint8) {
	t.n = (len(l) + 1) / 2
	clear(t.b[:t.n])
	for i, v := range l {
		t.b[i/2] |= v << (4 * (i & 1))
	}
}

// simdLimitedLens sets l to the lengths of an optimal complete prefix code for the weights w,
// with l[i] <= lim[i], using package-merge. Weights of 0 get no code,
// except that a code always has at least 2 lengths. len(w) must be at most 24.
func simdLimitedLens(w []uint64, lim, l []uint8) {
	clear(l)
	var sym [24]uint8
	n, maxLim := 0, uint8(0)
	for i, x := range w {
		if x > 0 {
			sym[n] = uint8(i)
			n++
			maxLim = max(maxLim, lim[i])
		}
	}
	if n < 2 {
		for i := range l {
			if w[i] > 0 || n < 2 {
				if w[i] == 0 {
					n++
				}
				l[i] = 1
			}
		}
		return
	}
	s := sym[:n]
	for i := 1; i < n; i++ {
		for j := i; j > 0 && w[s[j]] < w[s[j-1]]; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
	// items holds the symbol of each item of a level, or -1 for a package of two items of the level below.
	// The selected items of a level are a prefix, and so are the items their packages select below.
	var items [pivco.MaxCodeLen + 1][48]int8
	var a, b [48]uint64
	prev, cur := a[:0], b[:0]
	for lev := maxLim; lev > 0; lev-- {
		cur = cur[:0]
		it := &items[lev]
		for i, j := 0, 0; ; {
			for i < n && lim[s[i]] < lev {
				i++
			}
			if i < n && (j == len(prev) || w[s[i]] <= prev[j]) {
				it[len(cur)] = int8(s[i])
				cur = append(cur, w[s[i]])
				i++
			} else if j < len(prev) {
				it[len(cur)] = -1
				cur = append(cur, prev[j])
				j++
			} else {
				break
			}
		}
		prev = prev[:0]
		for i := 0; i+1 < len(cur); i += 2 {
			prev = append(prev, cur[i]+cur[i+1])
		}
	}
	for lev, k := 1, 2*n-2; k > 0; lev++ {
		p := 0
		for _, x := range items[lev][:k] {
			if x < 0 {
				p++
			} else {
				l[x]++
			}
		}
		k = 2 * p
	}
}

func appendRvarint(b []byte, v uint64) []byte {
	n := len(b)
	b = binary.AppendUvarint(b, v)
	slices.Reverse(b[n:])
	return b
}
