// Copyright 2025 MinIO Inc.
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
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math"
	"math/bits"
	"os"
	"sync"

	"github.com/minio/minlz/internal/race"
)

const (
	// LevelSuperFast is the fastest compression level.
	// This will take significant shortcuts and usually provide much worse compression.
	// Use only if LevelFastest is confirmed to be too slow.
	LevelSuperFast = -1

	// LevelUncompressed will bypass compression.
	LevelUncompressed = 0

	// LevelFastest is the fastest compression level.
	LevelFastest = 1

	// LevelBalanced is the balanced compression level.
	// This is targeted to be approximately half the speed of LevelFastest.
	LevelBalanced = 2

	// LevelSmallest will attempt the best possible compression.
	// There is no speed target for this level.
	LevelSmallest = 3

	// The SIMD levels write SIMD blocks (SPEC_SIMD.md), which need a decoder for MinLZ format specification v1.1 or later.
	// They can be used for blocks and for streams with WriterLevel.

	// LevelSuperFastSIMD is the fastest compression level.
	// This will take significant shortcuts and usually provide much worse compression.
	// Use only if LevelFastestSIMD is confirmed to be too slow.
	LevelSuperFastSIMD = 4

	// LevelFastestSIMD is a fast compression level with a good compression ratio.
	// SIMD blocks typically compress better, and decompress faster
	// on platforms where SIMD is available when blocks are 64KB or more.
	// See the README for details.
	LevelFastestSIMD = 5

	// LevelBalancedSIMD is the balanced compression level.
	// This is targeted to be approximately half the speed of LevelFastestSIMD.
	// SIMD blocks typically compress better, and decompress faster
	// on platforms where SIMD is available when blocks are 64KB or more.
	// See the README for details.
	LevelBalancedSIMD = 6

	// LevelSmallestSIMD will attempt the best possible compression.
	// There is no speed target for this level.
	// SIMD blocks typically compress better, and decompress faster
	// on platforms where SIMD is available when blocks are 64KB or more.
	// See the README for details.
	LevelSmallestSIMD = 7

	// LevelUltra searches much harder for matches than LevelSmallest, and picks the combination
	// of matches and literals that codes smallest. Output is on average 1-11% smaller than LevelSmallest,
	// more with larger blocks. Compressing blocks of 2MB and more is about 20 times slower,
	// and up to 75 times on very compressible data, such as logs.
	// Compressing a block of 8MB takes about 90MB of memory.
	LevelUltra = 8

	// LevelUltraSIMD is LevelUltra for SIMD blocks. Output is on average 4-13% smaller than LevelSmallestSIMD,
	// and practically never larger. Compressing a block of 8MB takes about 150MB of memory.
	LevelUltraSIMD = 9

	// LevelSIMDDelta will encode delta literals in SIMD mode.
	// This is mainly useful for binary encoded data and has a small decode penalty.
	// Use as a flag, ie LevelSIMDDelta | LevelBalancedSIMD.
	// LevelSmallestSIMD will always try both modes.
	// Valid with LevelSuperFastSIMD, LevelFastestSIMD and LevelBalancedSIMD.
	LevelSIMDDelta = 256

	// Internal use only
	copyLitBits = 2

	maxCopy1Offset = 1024

	minCopy2Offset = 64
	maxCopy2Offset = minCopy2Offset + 65535 // 2MiB
	copy2LitMaxLen = 7 + 4                  // max length
	maxCopy2Lits   = 1 << copyLitBits
	minCopy2Length = 64

	maxCopy3Lits   = 1<<copyLitBits - 1
	minCopy3Offset = 65536
	maxCopy3Offset = 2<<20 + 65535 // 2MiB
	minCopy3Length = 64
)

// isSIMDLevel reports whether level writes SIMD blocks.
func isSIMDLevel(level int) bool {
	return level >= LevelSuperFastSIMD && level != LevelUltra
}

// EncodeOption is an option of block encoding.
// Options are hints: levels that an option doesn't apply to ignore it.
type EncodeOption func(*encodeOpts) error

// encodeOpts are the options of a block encode. The zero value is the encoding without options.
type encodeOpts struct {
	noOverlap   uint8
	splitLong   uint8
	maxLen      uint8
	entropy     uint8
	opCost      uint8
	nearAlign   bool
	shape       bool
	backRef     uint8
	minMatch    uint8
	noDelta     bool
	bigChunks   bool
	smallChunks bool
	litOnly     bool
}

// EncoderLimitBackRef limits how far back matches copy from, so they read memory closer to what they write.
// n is 0 (no limit), 1 (1 MiB), 2 (256 KiB) or 3 (64 KiB). Blocks get larger. It applies to the SIMD levels.
func EncoderLimitBackRef(n uint8) EncodeOption {
	return func(o *encodeOpts) error {
		if int(n) >= len(backRefLimits) {
			return fmt.Errorf("minlz: EncoderLimitBackRef(%d) is above %d", n, len(backRefLimits)-1)
		}
		o.backRef = n
		return nil
	}
}

// backRefLimits are the largest offsets of EncoderLimitBackRef(n).
var backRefLimits = [...]int{math.MaxInt, 1 << 20, 256 << 10, 64 << 10}

// encodeOptions returns opts applied to the zero options.
func encodeOptions(opts []EncodeOption) (encodeOpts, error) {
	if len(opts) == 0 {
		return encodeOpts{}, nil
	}
	// The options take a pointer, so o escapes: only calls with options allocate it.
	o := new(encodeOpts)
	for _, opt := range opts {
		if err := opt(o); err != nil {
			return *o, err
		}
	}
	return *o, nil
}

// Encode returns the encoded form of src. The returned slice may be a sub-
// slice of dst if dst was large enough to hold the entire encoded block.
// Otherwise, a newly allocated slice will be returned.
//
// src must not overlap dst, including its spare capacity: no byte of src may be in dst[:cap(dst)].
// It is valid to pass a nil dst.
//
// The blocks will require the same amount of memory to decode as encoding,
// and does not make for concurrent decoding.
// Also note that blocks do not contain CRC information, so corruption may be undetected.
//
// If you need to encode larger amounts of data, consider using
// the streaming interface which gives all of these features.
func Encode(dst, src []byte, level int) ([]byte, error) {
	return encode(dst, src, level, encodeOpts{})
}

// EncodeOpt is Encode with options.
func EncodeOpt(dst, src []byte, level int, opts ...EncodeOption) ([]byte, error) {
	o, err := encodeOptions(opts)
	if err != nil {
		return nil, err
	}
	return encode(dst, src, level, o)
}

// encode is Encode with the options o.
func encode(dst, src []byte, level int, o encodeOpts) ([]byte, error) {
	if n := MaxEncodedLen(len(src)); n < 0 {
		return nil, ErrTooLarge
	} else if cap(dst) < n {
		dst = make([]byte, n)
	} else {
		dst = dst[:n]
	}

	if len(src) < minNonLiteralBlockSize {
		return encodeUncompressed(dst[:0], src), nil
	}

	dst[0] = 0
	d := 1
	// The block starts with the varint-encoded length of the decompressed bytes.
	d += binary.PutUvarint(dst[d:], uint64(len(src)))

	var n int
	switch level {
	case LevelUncompressed:
		return encodeUncompressed(dst[:0], src), nil
	case LevelSuperFast:
		n = encodeBlockFast(dst[d:], src)
	case LevelFastest:
		n = encodeBlock(dst[d:], src)
	case LevelBalanced:
		n = encodeBlockBetter(dst[d:], src)
	case LevelSmallest:
		n, _ = encodeBlockBest(dst[d:], src, nil, nil, 0, 1, nil, nil)
	case LevelUltra:
		n = encodeBlockUltra(dst[d:], src)
	case LevelSuperFastSIMD, LevelFastestSIMD, LevelBalancedSIMD, LevelSmallestSIMD, LevelUltraSIMD,
		LevelSuperFastSIMD | LevelSIMDDelta, LevelFastestSIMD | LevelSIMDDelta, LevelBalancedSIMD | LevelSIMDDelta:
		d = 1
		n = encodeBlockSIMD(dst[d:], src, level, o)
	default:
		return nil, ErrInvalidLevel
	}
	if n > 0 {
		if debugValidateBlocks {
			if n+d > len(dst) {
				x := crc32.ChecksumIEEE(src)
				name := fmt.Sprintf("errs/block-%08x", x)
				os.WriteFile(name+"src.bin", src, 0o644)
				os.WriteFile(name+"dst.mzb", dst, 0o644)

				panic(fmt.Sprintf("level %d encoded block too large: %d > %d", level, n+d, len(dst)))
			}

			block := dst[d : d+n]
			dst := make([]byte, len(src))
			ret := 0
			if isSIMDLevel(level) {
				if _, b, err := simdHeader(block); err != nil || decodeSIMD(dst, b) != nil {
					ret = 1
				}
			} else {
				ret = minLZDecode(dst, block)
			}
			if !bytes.Equal(dst, src) {
				n := matchLen(dst, src)
				x := crc32.ChecksumIEEE(src)
				name := fmt.Sprintf("errs/block-%08x", x)
				fmt.Println(name, "mismatch at pos", n)
				os.WriteFile(name+"input.bin", src, 0o644)
				os.WriteFile(name+"decoded.bin", dst, 0o644)
				os.WriteFile(name+"compressed.bin", block, 0o644)
			}
			if ret != 0 {
				panic("decode error")
			}
		}
		d += n
		return dst[:d], nil
	}
	// Not compressible, emit as uncompressed.
	return encodeUncompressed(dst[:0], src), nil
}

// AppendEncoded will append the encoded version of src to dst.
// If dst has MaxEncodedLen(len(src)) capacity left it will be done without allocation.
// src must not overlap dst, including its spare capacity: no byte of src may be in dst[:cap(dst)].
// See Encode for more information.
func AppendEncoded(dst, src []byte, level int) ([]byte, error) {
	wantDst := MaxEncodedLen(len(src))
	if wantDst < 0 {
		return nil, ErrTooLarge
	}
	d := len(dst)
	if cap(dst) < wantDst+d {
		dst = append(dst, make([]byte, wantDst)...)
	}
	dst = dst[:d+wantDst]
	res, err := Encode(dst[d:], src, level)
	if err != nil {
		return nil, err
	}
	if len(res) > wantDst {
		panic("overflow")
	}
	return dst[:d+len(res)], nil
}

// TryEncode returns the encoded form of src, if compressible.
// The same limitations apply as the Encode function.
// If the block is incompressible or another error occurs,
// nil will be returned.
func TryEncode(dst, src []byte, level int) []byte {
	if n := MaxEncodedLen(len(src)); n < 0 {
		return nil
	} else if cap(dst) < n {
		dst = make([]byte, n)
	} else {
		dst = dst[:n]
	}

	if len(src) < minNonLiteralBlockSize {
		return nil
	}

	dst[0] = 0
	d := 1
	// The block starts with the varint-encoded length of the decompressed bytes.
	d += binary.PutUvarint(dst[d:], uint64(len(src)))

	var n int
	switch level {
	case LevelSuperFast:
		n = encodeBlockFast(dst[d:], src)
	case LevelFastest:
		n = encodeBlock(dst[d:], src)
	case LevelBalanced:
		n = encodeBlockBetter(dst[d:], src)
	case LevelSmallest:
		n, _ = encodeBlockBest(dst[d:], src, nil, nil, 0, 1, nil, nil)
	case LevelUltra:
		n = encodeBlockUltra(dst[d:], src)
	case LevelSuperFastSIMD, LevelFastestSIMD, LevelBalancedSIMD, LevelSmallestSIMD, LevelUltraSIMD,
		LevelSuperFastSIMD | LevelSIMDDelta, LevelFastestSIMD | LevelSIMDDelta, LevelBalancedSIMD | LevelSIMDDelta:
		d = 1
		n = encodeBlockSIMD(dst[d:], src, level, encodeOpts{})
	default:
		return nil
	}

	if n > 0 && d+n < len(src) {
		d += n
		return dst[:d]
	}
	// Not compressible
	return nil
}

// inputMargin is the minimum number of extra input bytes to keep, inside
// encodeBlock's inner loop. On some architectures, this margin lets us
// implement a fast path for emitLiteral, where the copy of short (<= 16 byte)
// literals can be implemented as a single load to and store from a 16-byte
// register. That literal's actual length can be as short as 1 byte, so this
// can copy up to 15 bytes too much, but that's OK as subsequent iterations of
// the encoding loop will fix up the copy overrun, and this inputMargin ensures
// that we don't overrun the dst and src buffers.
const inputMargin = 8

// minNonLiteralBlockSize is the minimum size of the input to encodeBlock that
// will be accepted by the encoder.
const minNonLiteralBlockSize = 16

// Scratch tables for the assembly block encoders in encode_asm.go, indexed by
// size class. Declared for every build so tests can inspect them; they stay
// empty where the pure-Go encoders are used.
var (
	encFastPools   [7]sync.Pool
	encPools       [7]sync.Pool
	encBetterPools [6]sync.Pool
)

// The hash tables of the Go encoders, by entry size and bits. Pooled tables don't grow goroutine stacks,
// and the GC can reclaim them.
var (
	u32Tables13 tablePool[[1 << 13]uint32]
	u32Tables14 tablePool[[1 << 14]uint32]
	u32Tables15 tablePool[[1 << 15]uint32]
	u16Tables12 tablePool[[1 << 12]uint16]
	u16Tables13 tablePool[[1 << 13]uint16]
	u16Tables14 tablePool[[1 << 14]uint16]
)

// tablePool holds hash tables of type T, which must be at most 128 KB:
// get's zero value would be allocated on the heap otherwise.
type tablePool[T any] struct{ sync.Pool }

// get returns a zeroed table.
func (p *tablePool[T]) get() *T {
	if t, ok := p.Get().(*T); ok {
		var zero T
		*t = zero
		return t
	}
	return new(T)
}

// encodeUncompressed will append src to dst as uncompressed data and return it.
func encodeUncompressed(dst, src []byte) []byte {
	if len(src) == 0 {
		return append(dst, 0)
	}
	return append(append(dst, 0, 0), src...)
}

// MaxEncodedLen returns the maximum length of a snappy block, given its
// uncompressed length.
//
// It will return a negative value if srcLen is too large to encode.
func MaxEncodedLen(srcLen int) int {
	n := uint64(srcLen)
	if n > MaxBlockSize {
		return -1
	}
	if srcLen == 0 {
		return 1
	}
	// Maximum overhead is 2 bytes.
	return int(n + 2)
}

// encodeCopy2 encodes a length and returns the number of bytes written.
func encodeCopy2(dst []byte, offset, length int) int {
	// Repeat offset, make length cheaper
	length -= 4
	offset -= minCopy2Offset
	if debugEncode {
		if length < 0 {
			panic(fmt.Sprintf("invalid length %d", length))
		}
		if offset < 0 {
			panic(fmt.Sprintf("invalid offset %d", offset))
		}
	}
	store16(dst, 1, uint16(offset))
	if length <= 60 {
		store8(dst, 0, uint8(length)<<2|tagCopy2)
		return 3
	}
	length -= 60
	if length < 256 {
		store8(dst, 3, uint8(length>>0))
		store8(dst, 0, 61<<2|tagCopy2)
		return 4
	}

	if length < 65536 {
		dst[4] = uint8(length >> 8)
		dst[3] = uint8(length >> 0)
		dst[0] = 62<<2 | tagCopy2
		return 5
	}
	dst[5] = uint8(length >> 16)
	dst[4] = uint8(length >> 8)
	dst[3] = uint8(length >> 0)
	dst[0] = 63<<2 | tagCopy2
	return 6
}

// emitLiteralSizeN returns the overhead of emitting n literal.
func emitLiteralSizeN(n int) int {
	if n == 0 {
		return 0
	}
	switch {
	case n <= 29:
		return 1
	case n <= 29+(1<<8):
		return 2
	case n <= 29+(1<<16):
		return 3
	default:
		return 4
	}
}

// dictSmallBlock is the block size below which encodeMinLZ needs more room than MaxEncodedLen.
// The encoders write up to their output margins past their size limits. MaxEncodedLen has room for that
// in small blocks only after a header of up to 2 bytes, and the header of a block of type 3 is 5 bytes.
const dictSmallBlock = 256

// dictBlockFits reports whether a block of n bytes fits in MaxBlockSize after content bytes of content.
// content+n could overflow an int on 32-bit platforms.
func dictBlockFits(content, n int) bool {
	return n <= MaxBlockSize-content
}

// encodeMinLZ encodes src as a MinLZ block with the dictionary, at a MinLZ level.
// Blocks are encoded after the content, as type 5 at levels that take entries of the phrase book,
// otherwise as type 3. A block of type 5 without entries is one of type 3, and without content one of type 0.
// Blocks are stored as type 0 when that isn't smaller. sink, if set, gets what the encoders do (see dictSink).
func (d *Dict) encodeMinLZ(dst, src []byte, level int, sink *dictSink) ([]byte, error) {
	n, s0 := len(src), len(d.content)
	if !dictBlockFits(s0, n) {
		return nil, ErrTooLarge
	}
	phrases := d.usesPhrases(level)
	// Without content or entries, a block of type 3 would decode as one of type 0.
	if s0 == 0 && !phrases || n < minNonLiteralBlockSize {
		if sink != nil {
			return encodeGoPlain(dst, src, level, sink)
		}
		return Encode(dst, src, level)
	}
	b, buf := d.blockBuf(src)
	defer d.enc.bufs.Put(b)
	small := n < dictSmallBlock && cap(dst) < n+5
	out := dst
	switch {
	case small:
		out = b.out[:]
	case cap(dst) < n+2:
		out = make([]byte, n+5)
	}
	out = out[:min(cap(out), n+5)]
	m := d.encodeMinLZBlock(out[1:], buf, level, sink)
	if m == 0 || 1+m >= n+2 {
		// Other than the buffer of the pool, out has room for the stored block.
		if small {
			out = dst
		}
		return encodeUncompressed(out[:0], src), nil
	}
	out[0] = 0
	if small {
		return append(dst[:0], out[:1+m]...), nil
	}
	return out[:1+m], nil
}

// encodeMinLZBlock encodes buf, the content of d followed by a block, at a MinLZ level to dst as a block
// from its header varint, as encodeMinLZ does, and returns its size, or 0 if the encoder gives up.
// dst has room for the block plus 4 bytes, and more below dictSmallBlock (see encodeMinLZ).
func (d *Dict) encodeMinLZBlock(dst, buf []byte, level int, sink *dictSink) int {
	s0 := len(d.content)
	n := len(buf) - s0
	if n < minNonLiteralBlockSize {
		return 0
	}
	var m int
	ents := false
	switch {
	case d.usesPhrases(level) && level <= LevelBalanced:
		m, ents = d.encodePhrases(dst[4:], buf, level, sink)
	// A sink takes the Go encoders, as builds without assembly do.
	case level == LevelSuperFast && sink != nil:
		m = d.encodeFastGo(dst[4:], buf)
	case level == LevelFastest && sink != nil:
		m = d.encodeBlockGo(dst[4:], buf)
	case level == LevelBalanced && sink != nil:
		m = d.encodeBetterGo(dst[4:], buf)
	case level == LevelSuperFast:
		m = d.encodeBlockFast(dst[4:], buf)
	case level == LevelFastest:
		m = d.encodeBlock(dst[4:], buf)
	case level == LevelBalanced:
		m = d.encodeBlockBetter(dst[4:], buf)
	case level == LevelSmallest:
		m, ents = d.encodeBlockBest(dst[4:], buf, sink)
	case level == LevelUltra:
		m, ents = d.encodeBlockUltra(dst[4:], buf, sink)
	}
	switch {
	case m == 0:
		return 0
	case ents:
		binary.PutUvarint(dst, minLZPhraseBlockType<<24|uint64(n))
	case s0 > 0:
		binary.PutUvarint(dst, minLZDictBlockType<<24|uint64(n))
	default:
		h := binary.PutUvarint(dst, uint64(n))
		copy(dst[h:], dst[4:4+m])
		return h + m
	}
	return 4 + m
}

// dictBuf is a buffer of the encoders: the content and a block, and room to encode a small block.
type dictBuf struct {
	buf []byte
	out [dictSmallBlock + 5]byte
}

// blockBuf returns a buffer from the pool of d, which the caller returns, and in it the content followed by src.
func (d *Dict) blockBuf(src []byte) (*dictBuf, []byte) {
	s0, n := len(d.content), len(src)
	b, _ := d.encoder().bufs.Get().(*dictBuf)
	if b == nil {
		b = new(dictBuf)
	}
	// The content is copied once per buffer. F reads up to 8 bytes past the block.
	if cap(b.buf) < s0+n+8 {
		b.buf = append(make([]byte, 0, s0+n+dictPad), d.content...)
	}
	buf := b.buf[:s0+n]
	copy(buf[s0:], src)
	return b, buf
}

// Setups of the hash tables of a block with a dictionary: how they come to hold the content.
const (
	dictSetupDefault = iota
	// dictSetupC inserts the content into cleared tables for each block.
	dictSetupC
	// dictSetupA copies master tables, which the dictionary builds at first use.
	// The Ultra levels copy the tree of the content.
	dictSetupA
	// dictSetupF keeps tables in the state of the masters: after a block, it restores the slots
	// of the positions the block could have written, or copies the masters when that is cheaper.
	// The Ultra levels copy the nodes of the tree of the content, and restore its heads after small blocks.
	dictSetupF
	// dictSetupB keeps the positions of the content in read-only tables of the dictionary, which the encoder probes
	// next to tables of the block, cleared and sized as without a dictionary, so a block costs no table setup.
	// LevelSuperFast, LevelFastest, LevelBalanced, LevelFastestSIMD and LevelBalancedSIMD have it for blocks of up to
	// dictBLimit bytes.
	dictSetupB
)

// dictSetup, when not dictSetupDefault, is the setup of every level. It is for measurements and tests.
// dictSetupB applies where a level has it, and the others keep their default.
var dictSetup = dictSetupDefault

// dictBLimit is the largest block of setup B, whose tables have the size classes of blocks of up to 64 KiB.
const dictBLimit = 64 << 10

// The largest blocks that the levels with setup B encode with it by default. Larger blocks take setup A.
var (
	dictBMaxSuperFast    = 16 << 10
	dictBMaxFastest      = 32 << 10
	dictBMaxBalanced     = 16 << 10
	dictBMaxFastestSIMD  = 16 << 10
	dictBMaxBalancedSIMD = 16 << 10
)

// dictBMaxFor returns the largest block that level encodes with setup B by default, or -1 if it has no setup B.
//
//lean:ensures atLevel(level, LevelSuperFastSIMD) ==> result == -1
func dictBMaxFor(level int) int {
	switch level {
	case LevelSuperFast:
		return dictBMaxSuperFast
	case LevelFastest:
		return dictBMaxFastest
	case LevelBalanced:
		return dictBMaxBalanced
	case LevelFastestSIMD, LevelFastestSIMD | LevelSIMDDelta:
		return dictBMaxFastestSIMD
	case LevelBalancedSIMD, LevelBalancedSIMD | LevelSIMDDelta:
		return dictBMaxBalancedSIMD
	}
	return -1
}

// dictSetupFor returns the setup of level for a block of n bytes.
//
//lean:requires (atLevel(level, LevelSuperFastSIMD) || atLevel(level, LevelFastestSIMD) || atLevel(level, LevelBalancedSIMD)) && 0 <= n
//lean:ensures (result == dictSetupA || result == dictSetupB) && (atLevel(level, LevelSuperFastSIMD) ==> result == dictSetupA)
func dictSetupFor(level, n int) int {
	bMax := dictBMaxFor(level)
	hasB := bMax >= 0 && n <= dictBLimit
	switch {
	case dictSetup == dictSetupB && hasB:
		return dictSetupB
	case dictSetup != dictSetupDefault && dictSetup != dictSetupB:
		return dictSetup
	case hasB && n <= bMax:
		return dictSetupB
	case level == LevelUltra || level == LevelUltraSIMD:
		return dictSetupF
	case level != LevelSmallest && level != LevelSmallestSIMD:
		return dictSetupA
	case n <= bestRehashMax:
		return dictSetupF
	}
	return dictSetupC
}

// dictBClass is a size class of the tables of blocks with setup B, for blocks of up to 1, 4, 16 and 64 KiB.
// The MinLZ levels have the tables and parameters of their assembly encoders of those classes, with 32 bit entries:
// positions in the buffer of the content and the block.
type dictBClass struct {
	// bits are those of the table, or of the long and the short table of the Balanced levels.
	bits [2]uint8
	// hash is the number of bytes the (long) table hashes.
	hash uint8
	// The search steps from s by (s-nextEmit)>>skipLog + inc.
	skipLog, inc uint8
}

// The levels with setup B, as indexes of dictBClasses and dictBTables.
const (
	dictBSuperFast = iota
	dictBFastest
	dictBBalanced
	dictBFastestSIMD
	dictBBalancedSIMD
)

// dictBClasses has the size classes of setup B by level and class. _generate/gen.go and gen-simd-enc.go mirror them.
var dictBClasses = [5][4]dictBClass{
	dictBSuperFast: {{[2]uint8{9}, 8, 3, 4}, {[2]uint8{10}, 8, 4, 4}, {[2]uint8{11}, 8, 4, 4}, {[2]uint8{12}, 8, 4, 4}},
	dictBFastest:   {{[2]uint8{9}, 4, 4, 3}, {[2]uint8{10}, 4, 5, 3}, {[2]uint8{12}, 5, 5, 3}, {[2]uint8{13}, 6, 5, 3}},
	dictBBalanced:  {{[2]uint8{11, 8}, 6, 4, 1}, {[2]uint8{12, 10}, 6, 5, 1}, {[2]uint8{14, 11}, 6, 6, 1}, {[2]uint8{15, 12}, 6, 6, 1}},
	// The SIMD parsers step as for larger blocks. FastestSIMD has the tables of Fastest: the hashes of fewer bytes
	// in smaller blocks gain more than larger tables.
	dictBFastestSIMD:  {{[2]uint8{9}, 4, 6, 4}, {[2]uint8{10}, 4, 6, 4}, {[2]uint8{12}, 5, 6, 4}, {[2]uint8{13}, 6, 6, 4}},
	dictBBalancedSIMD: {{[2]uint8{12, 9}, 7, 7, 1}, {[2]uint8{13, 11}, 7, 7, 1}, {[2]uint8{15, 12}, 7, 7, 1}, {[2]uint8{16, 13}, 7, 7, 1}},
}

// dictBClassOf returns the size class of setup B of a block of n bytes.
//
//lean:ensures 0 <= result && result <= 3
func dictBClassOf(n int) int {
	switch {
	case n <= 1<<10:
		return 0
	case n <= 4<<10:
		return 1
	case n <= 16<<10:
		return 2
	}
	return 3
}

// dictBTables pools the tables of blocks of setup B, as *dictBWork, by level and size class.
var dictBTables [len(dictBClasses)][4]sync.Pool

// dictBWork holds the tables of a block of setup B: the table, or the long table followed by the short one.
type dictBWork struct {
	t []uint32
}

// dictBRun calls enc with the cleared tables of level l and class c, and returns its result.
func dictBRun(l, c int, enc func(t []uint32) int) int {
	p := &dictBTables[l][c]
	w, _ := p.Get().(*dictBWork)
	if w == nil {
		b := dictBClasses[l][c].bits
		n := 1 << b[0]
		if b[1] > 0 {
			n += 1 << b[1]
		}
		w = &dictBWork{t: make([]uint32, n)}
	} else {
		clear(w.t)
	}
	r := enc(w.t)
	p.Put(w)
	return r
}

// The bytes that the content tables of setup B hash. Every level probes the long table,
// and the Balanced levels also the short one, where their tables of the block find no long match.
const (
	dictBLong  = 8
	dictBShort = 4
)

// dictBTab is a read-only table of the positions of the content, built at first use.
type dictBTab struct {
	once sync.Once
	t    []uint32
}

// dictBContent returns the content table of setup B of the content hashed on hash bytes, dictBLong or dictBShort.
// It has 1<<dictBBits(len(d.content)) entries, each with the last position of its hash.
func (d *Dict) dictBContent(hash uint8) []uint32 {
	t := &d.encoder().bTabs[hash/dictBLong]
	t.once.Do(func() {
		bits := dictBBits(len(d.content))
		tab := make([]uint32, 1<<bits)
		h := newDictHasher(hash, bits)
		// Each position hashes bytes of the content only. The loads reach into the padding after it.
		c := d.content[:len(d.content)+8]
		for p := 0; p+int(hash) <= len(d.content); p++ {
			tab[h.at(c, p)] = uint32(p)
		}
		t.t = tab
	})
	return t.t
}

// dictBBits returns the bits of the content tables of setup B for content of n bytes:
// a slot for each position, but at least 2^8 and at most 2^16 slots.
//
//lean:ensures 8 <= result && result <= 16
func dictBBits(n int) uint8 {
	return uint8(min(16, max(8, bits.Len(uint(max(n, 2)-1)))))
}

// dictBHasher returns the hasher of dt, a content table of setup B of the content hashed on hash bytes.
func dictBHasher(dt []uint32, hash uint8) dictHasher {
	return newDictHasher(hash, uint8(bits.Len(uint(len(dt)))-1))
}

// dictTail is the number of positions at the end of the content whose hashes read bytes of the block.
// Masters leave them out, and each block inserts them.
const dictTail = 7

// dictEnc is the encoder state of a dictionary, built at first use.
type dictEnc struct {
	// bufs holds *dictBuf.
	bufs sync.Pool
	// bTabs has the content tables of setup B, short and long.
	bTabs [2]dictBTab
	tabs  [dictClassCount]dictTabs
	// ultra has the trees of LevelUltra by their bits of heads.
	ultra [21]ultraSnap
}

// dictTabs are the hash tables of a dictionary for one size class of an encoder.
type dictTabs struct {
	once   sync.Once
	master *dictWork
	// work has working tables for setups A and C, clean has those for F, in the state of master.
	work, clean sync.Pool
}

func (d *Dict) encoder() *dictEnc {
	d.encOnce.Do(func() { d.enc = new(dictEnc) })
	return d.enc
}

// dictRun calls enc with tables of class c that hold the content before s0 in buf, as setup says,
// and returns its result.
func (d *Dict) dictRun(c, setup int, buf []byte, s0 int, enc func(w *dictWork) int) int {
	t, cl := &d.encoder().tabs[c], &dictClasses[c]
	pool := &t.work
	if setup == dictSetupF {
		pool = &t.clean
	}
	w, _ := pool.Get().(*dictWork)
	zero := w == nil
	if zero {
		w = cl.alloc()
	}
	d.dictPrepare(c, setup, w, zero, buf, s0)
	race.WriteSlice(w.b)
	r := enc(w)
	if setup == dictSetupF {
		if len(buf)-s0 <= cl.replayMax {
			// Blocks write positions up to 4 bytes before their end, hashed with loads of 8 bytes.
			cl.restore(w, d.dictMaster(c), buf[:len(buf)+8], max(0, s0-dictTail), len(buf)-3)
		} else {
			w.load(d.dictMaster(c))
		}
	}
	pool.Put(w)
	return r
}

// dictPrepare makes the tables w of class c hold the content before s0 in buf, as setup says.
// zero tells that w is zeroed. Otherwise it is in the state that setup leaves.
func (d *Dict) dictPrepare(c, setup int, w *dictWork, zero bool, buf []byte, s0 int) {
	cl := &dictClasses[c]
	switch {
	case setup == dictSetupC:
		if !zero {
			w.clear()
		}
		cl.insert(w, buf, 0, s0-dictTail)
	// Encoders without setup B use A.
	case setup == dictSetupA || setup == dictSetupB || zero:
		w.load(d.dictMaster(c))
	}
	cl.insert(w, buf, max(0, s0-dictTail), s0)
}

// dictMaster returns the master tables of class c: the positions of the content that hash only its bytes.
func (d *Dict) dictMaster(c int) *dictWork {
	t := &d.encoder().tabs[c]
	t.once.Do(func() {
		t.master = dictClasses[c].alloc()
		dictClasses[c].insert(t.master, d.content, 0, len(d.content)-dictTail)
	})
	return t.master
}

// dictWork holds the hash tables of a size class: the typed tables of a Go encoder,
// or the byte array of an assembly encoder.
type dictWork struct {
	b   []byte
	u16 [2][]uint16
	u32 [2][]uint32
	u64 [2][]uint64
}

func (w *dictWork) load(m *dictWork) {
	copy(w.b, m.b)
	for i := range 2 {
		copy(w.u16[i], m.u16[i])
		copy(w.u32[i], m.u32[i])
		copy(w.u64[i], m.u64[i])
	}
}

func (w *dictWork) clear() {
	clear(w.b)
	for i := range 2 {
		clear(w.u16[i])
		clear(w.u32[i])
		clear(w.u64[i])
	}
}

// dictTab is the size of a hash table, and the number of bytes that it hashes.
type dictTab struct{ bits, hash uint8 }

// dictClass describes the hash tables of an encoder size class.
type dictClass struct {
	// tabs has the bits and the hashed bytes of each table. A class with one table has bits 0 in tabs[1].
	tabs [2]dictTab
	// kind is the type of the entries: dictU16-dictU64 in typed tables, dictB16 or dictB32 in a byte array,
	// where the tables follow each other.
	kind uint8
	// replayMax is the largest block whose slots dictSetupF restores one by one. Larger blocks copy the masters.
	replayMax int
}

// Kinds of dictClass. dictU64 entries hold the position in the low 32 bits, and the previous one in the high.
const (
	dictU16 = iota
	dictU32
	dictU64
	dictB16
	dictB32
)

// The size classes of the encoders, which have masters of their own.
// The assembly encoders have 7 classes each, for blocks of up to 8MB, 2MB, 512K, 64K, 16K, 4K and 1K.
// The SIMD parsers have the tables of the MinLZ encoders, but for 64K: 3 classes in Go, and 3 in assembly.
// The Go encoders of blocks of type 5 with setup A have the tables of the first 4 assembly classes, in 32 bit entries.
const (
	dictFastGo64K = iota
	dictFastGo
	dictBlockGo64K
	dictBlockGo
	dictBetterGo64K
	dictBetterGo
	dictBest
	dictFastAsm
	dictBlockAsm   = dictFastAsm + 7
	dictBetterAsm  = dictBlockAsm + 7
	dictSIMDGo64K  = dictBetterAsm + 7
	dictSIMDAsm64K = dictSIMDGo64K + 3
	dictFast5Go    = dictSIMDAsm64K + 3
	dictBlock5Go   = dictFast5Go + 4
	dictBetter5Go  = dictBlock5Go + 4
	dictClassCount = dictBetter5Go + 4
)

// dictSIMDClasses has the classes of the SIMD parsers of parseAsm, in Go and in assembly.
var dictSIMDClasses = [2][6]int{
	{dictFastGo, dictBlockGo, dictBetterGo, dictSIMDGo64K, dictSIMDGo64K + 1, dictSIMDGo64K + 2},
	{dictFastAsm + 1, dictBlockAsm, dictBetterAsm, dictSIMDAsm64K, dictSIMDAsm64K + 1, dictSIMDAsm64K + 2},
}

// dictClasses has the tables of the encoders in encode_l0.go to encode_l3.go, _generate/gen.go and gen-simd-enc.go.
var dictClasses = func() (cs [dictClassCount]dictClass) {
	set := func(i int, kind uint8, tabs ...uint8) {
		c := &cs[i]
		c.kind = kind
		bytes := 0
		for j := 0; j < len(tabs); j += 2 {
			c.tabs[j/2].bits, c.tabs[j/2].hash = tabs[j], tabs[j+1]
			bytes += [...]int{2, 4, 8, 2, 4}[kind] << tabs[j]
		}
		// A restored slot costs about as much as copying 64 bytes.
		c.replayMax = bytes / 64
	}
	set(dictFastGo64K, dictU16, 12, 8)
	set(dictFastGo, dictU32, 13, 8)
	set(dictBlockGo64K, dictU16, 13, 5)
	set(dictBlockGo, dictU32, 15, 6)
	set(dictBetterGo64K, dictU16, 15, 6, 12, 4)
	set(dictBetterGo, dictU32, 17, 7, 14, 4)
	set(dictBest, dictU64, bestLTableBits, 8, bestSTableBits, 4)
	cs[dictBest].replayMax = bestRehashMax
	for i := range 7 {
		// Classes up to 64K have 16 bit entries.
		kind := uint8(dictB32)
		if i >= 3 {
			kind = dictB16
		}
		set(dictFastAsm+i, kind, [...]uint8{14, 13, 13, 12, 11, 10, 9}[i], 8)
		set(dictBlockAsm+i, kind, [...]uint8{15, 15, 14, 13, 12, 10, 9}[i], [...]uint8{6, 6, 6, 6, 5, 4, 4}[i])
		set(dictBetterAsm+i, kind, [...]uint8{17, 17, 16, 15, 14, 12, 11}[i], [...]uint8{7, 7, 7, 6, 6, 6, 6}[i],
			[...]uint8{14, 14, 13, 12, 11, 10, 8}[i], 4)
	}
	for i, c := range []int{dictSIMDGo64K, dictSIMDAsm64K} {
		kind := [...]uint8{dictU16, dictB16}[i]
		set(c, kind, 13, 8)
		set(c+1, kind, 14, 6)
		set(c+2, kind, 16, 7, 13, 4)
	}
	for i := range 4 {
		f, k, b := cs[dictFastAsm+i].tabs, cs[dictBlockAsm+i].tabs, cs[dictBetterAsm+i].tabs
		set(dictFast5Go+i, dictU32, f[0].bits, f[0].hash)
		set(dictBlock5Go+i, dictU32, k[0].bits, k[0].hash)
		set(dictBetter5Go+i, dictU32, b[0].bits, b[0].hash, b[1].bits, b[1].hash)
	}
	return cs
}()

func (c *dictClass) alloc() *dictWork {
	w := new(dictWork)
	size := 0
	for i, t := range c.tabs {
		if t.bits == 0 {
			break
		}
		switch c.kind {
		case dictU16:
			w.u16[i] = make([]uint16, 1<<t.bits)
		case dictU32:
			w.u32[i] = make([]uint32, 1<<t.bits)
		case dictU64:
			w.u64[i] = make([]uint64, 1<<t.bits)
		case dictB16:
			size += 2 << t.bits
		case dictB32:
			size += 4 << t.bits
		}
	}
	if size > 0 {
		w.b = make([]byte, size)
	}
	return w
}

// dictHasher is hash4 to hash8 of the encoders, for hash bytes and a table of bits bits.
type dictHasher struct {
	shl, shr uint8
	prime    uint64
}

// newDictHasher returns the hash of hash bytes, from 4 to 8, to bits bits.
//
//lean:requires 4 <= hash && hash <= 8 && 8 <= bits && bits <= 17
//lean:ensures result.shr == 64-bits
func newDictHasher(hash, bits uint8) dictHasher {
	primes := [...]uint64{4: 2654435761, 5: 889523592379, 6: 227718039650203, 7: 58295818150454627, 8: 0xcf1bbcdcb7a56463}
	return dictHasher{shl: 64 - 8*hash, shr: 64 - bits, prime: primes[hash]}
}

// at is the hash of the bytes of b from p.
//
//lean:requires 47 <= h.shr && h.shr <= 56 && 0 <= p && p+8 <= len(b)
//lean:ensures 0 <= result && result < hashes(h.shr)
func (h dictHasher) at(b []byte, p int) int {
	return h.hash(load64(b, p))
}

//lean:requires 47 <= h.shr && h.shr <= 56
//lean:ensures 0 <= result && result < hashes(h.shr)
func (h dictHasher) hash(u uint64) int {
	return int(((u << (h.shl & 63)) * h.prime) >> (h.shr & 63))
}

// insert writes the positions from to to of buf to the tables of w, as the encoders do.
func (c *dictClass) insert(w *dictWork, buf []byte, from, to int) {
	tab := w.b
	for i, t := range c.tabs {
		if t.bits == 0 {
			break
		}
		h := newDictHasher(t.hash, t.bits)
		switch c.kind {
		case dictU16:
			dictInsert(w.u16[i], buf, from, to, h)
		case dictU32:
			dictInsert(w.u32[i], buf, from, to, h)
		case dictU64:
			for p, t64 := from, w.u64[i]; p < to; p++ {
				x := h.at(buf, p)
				t64[x] = uint64(p) | t64[x]<<32
			}
		case dictB16:
			for p := from; p < to; p++ {
				binary.LittleEndian.PutUint16(tab[2*h.at(buf, p):], uint16(p))
			}
			tab = tab[2<<t.bits:]
		case dictB32:
			for p := from; p < to; p++ {
				binary.LittleEndian.PutUint32(tab[4*h.at(buf, p):], uint32(p))
			}
			tab = tab[4<<t.bits:]
		}
	}
}

func dictInsert[E uint16 | uint32](t []E, buf []byte, from, to int, h dictHasher) {
	for p := from; p < to; p++ {
		t[h.at(buf, p)] = E(p)
	}
}

// restore copies the slots of the positions from to to of buf from m to w.
func (c *dictClass) restore(w, m *dictWork, buf []byte, from, to int) {
	tab, mtab := w.b, m.b
	for i, t := range c.tabs {
		if t.bits == 0 {
			break
		}
		h := newDictHasher(t.hash, t.bits)
		switch c.kind {
		case dictU16:
			dictRestore(w.u16[i], m.u16[i], buf, from, to, h)
		case dictU32:
			dictRestore(w.u32[i], m.u32[i], buf, from, to, h)
		case dictU64:
			dictRestore(w.u64[i], m.u64[i], buf, from, to, h)
		case dictB16:
			for p := from; p < to; p++ {
				x := 2 * h.at(buf, p)
				tab[x], tab[x+1] = mtab[x], mtab[x+1]
			}
			tab, mtab = tab[2<<t.bits:], mtab[2<<t.bits:]
		case dictB32:
			for p := from; p < to; p++ {
				x := 4 * h.at(buf, p)
				binary.LittleEndian.PutUint32(tab[x:], binary.LittleEndian.Uint32(mtab[x:]))
			}
			tab, mtab = tab[4<<t.bits:], mtab[4<<t.bits:]
		}
	}
}

func dictRestore[E uint16 | uint32 | uint64](t, m []E, buf []byte, from, to int, h dictHasher) {
	for p := from; p < to; p++ {
		x := h.at(buf, p)
		t[x] = m[x]
	}
}
