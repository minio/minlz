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
	"math"
	"math/bits"
	"sync"

	"github.com/minio/minlz/internal/cpu"
	"github.com/minio/minlz/internal/pivco"
	"github.com/minio/minlz/internal/race"
	"github.com/zeebo/xxh3"
)

// SIMD blocks are described in SPEC_SIMD.md.

const (
	simdBlockType = 1
	simdMinSaving = 64
	// simdMaxChunk is the most operations of a chunk: a chunk limit value of 6, capped to what a pivco block holds.
	simdMaxChunk = pivco.MaxBlockSize
	// simdMaxChunks is the most chunks of a block.
	simdMaxChunks = 128
	// simdMaxLitBlocks is the most literal blocks of a block.
	simdMaxLitBlocks = 1024
	simdMaxLen       = 32
	// simdSlack is how far the fast loops write past the end of an operation:
	// the AVX-512 loops for chunks with many escapes copy 64 bytes at a time,
	// and the other amd64 loops and the batched NEON loops copy escaped lengths in steps of 64 bytes.
	simdSlack = 64
	// simdPad is the number of readable bytes after decoded streams and literals.
	simdPad = 64
)

// Streams, in chunk order, then the literals.
// simdDelta is only a class layout, used by literals.
const (
	simdTok = iota
	simdLL
	simdOffc
	simdEsc
	simdLits
	simdDelta
)

// Entry modes.
const (
	simdStored = iota
	simdCurrent
	simdCodeLens
	simdClassLens
	simdDeltaLens
)

var simdCodeBytes = [...]int{simdTok: 68, simdLL: 17, simdOffc: 88, simdEsc: 128, simdLits: 128}

// simdOffTab holds the base offset of each offset symbol, and the number of raw bits in the top byte.
// Symbol 0 and symbols above 175 decode as offset 1.
var simdOffTab = func() (t [256]uint32) {
	for s := range t {
		switch {
		case s == 0 || s > 175:
			t[s] = 1
		case s < 16:
			t[s] = uint32(s)
		default:
			b, m := (s+16)>>3, (s+16)&7
			t[s] = uint32(8+m)<<(b-3) | uint32(b-3)<<24
		}
	}
	return t
}()

// simdLayout is a class layout. Values outside the stream's range have class 0xff.
type simdLayout struct {
	class, in [256]uint8
	n         int
}

// simdLayouts are indexed by stream. For tokens, the classes are the match length code groups.
var simdLayouts = [...]simdLayout{
	simdTok: newSIMDLayout(0, 33, simdClassBounds(0, 3, 4, 5, 6, 7, 8, 10, 12, 16, 24, 31, 32, 33)),
	simdLL:  newSIMDLayout(1, 33, simdClassBounds(1, 2, 3, 4, 6, 8, 12, 16, 24, 32, 33)),
	simdOffc: newSIMDLayout(1, 175, func(s int) int {
		if s < 16 {
			return bits.Len(uint(s)) - 1
		}
		return (s + 16) >> 3
	}),
	simdEsc:  newSIMDLayout(0, 255, simdClassBounds(0, 1, 2, 4, 6, 10, 14, 22, 30, 46, 62, 94, 126, 190, 254, 255)),
	simdLits: newSIMDLayout(0, 255, simdLitClass),
	simdDelta: newSIMDLayout(0, 255, func(b int) int {
		if b == 128 {
			return 8
		}
		return bits.Len(uint(min(b, 256-b)))
	}),
}

// simdTok4 is the layout of the match length codes of blocks with entries, 0-49 (SPEC_DICT.md 2.4).
// Its classes are the groups: those of simdLayouts[simdTok], then 4 of entry codes.
var simdTok4 = newSIMDLayout(0, 49, simdClassBounds(0, 3, 4, 5, 6, 7, 8, 10, 12, 16, 24, 31, 32, 33, 37, 41, 45, 49))

// newSIMDLayout returns the layout of values lo to hi. Inside a class, values are in ascending order
// and use a complete code of k or k+1 bits.
func newSIMDLayout(lo, hi int, class func(v int) int) (l simdLayout) {
	var cnt, idx [24]int
	for v := range l.class {
		l.class[v] = 0xff
	}
	for v := lo; v <= hi; v++ {
		c := class(v)
		l.class[v] = uint8(c)
		cnt[c]++
		l.n = max(l.n, c+1)
	}
	for v := lo; v <= hi; v++ {
		c := l.class[v]
		k := bits.Len(uint(cnt[c])) - 1
		l.in[v] = uint8(k)
		if idx[c] >= 1<<(k+1)-cnt[c] {
			l.in[v]++
		}
		idx[c]++
	}
	return l
}

// simdClassBounds returns the class of a value, given the last value of each class.
func simdClassBounds(last ...int) func(v int) int {
	return func(v int) int {
		c := 0
		for last[c] < v {
			c++
		}
		return c
	}
}

func simdLitClass(b int) int {
	switch {
	case b == 0:
		return 0
	case b == '\t' || b == '\n' || b == '\r':
		return 1
	case b < ' ' || b == 0x7f:
		return 2
	case b == ' ':
		return 3
	case b >= '0' && b <= '9':
		return 4
	case b == 'a' || b == 'e' || b == 'i' || b == 'n' || b == 'o' || b == 'r' || b == 's' || b == 't':
		return 5
	case b >= 'a' && b <= 'z':
		return 6
	case b >= 'A' && b <= 'Z':
		return 7
	case b == '"' || b == ',' || b == '-' || b == '.' || b == '/' || b == ':' || b == '_':
		return 8
	case b < 0x7f:
		return 9
	case b < 0xc0:
		return 10
	case b >= 0xc2 && b <= 0xf4:
		return 11
	}
	return 12
}

// rvarint reads the reverse varint that ends at the end of b.
// It returns the value and its size, or a size of 0 if it is invalid.
func rvarint(b []byte) (uint64, int) {
	var x uint64
	var s uint
	for i := range min(len(b), binary.MaxVarintLen64) {
		c := b[len(b)-1-i]
		if c < 0x80 {
			if i == binary.MaxVarintLen64-1 && c > 1 {
				return 0, 0
			}
			return x | uint64(c)<<s, i + 1
		}
		x |= uint64(c&0x7f) << s
		s += 7
	}
	return 0, 0
}

// simdHeader parses the header of a SIMD block without its indicator byte.
// It returns the decoded size and the block from its flags byte.
func simdHeader(src []byte) (size int, block []byte, err error) {
	size, _, block, err = simdHeaderOf(src, false)
	return size, block, err
}

// simdHeaderOf is simdHeader, which also takes the types of SIMD blocks with a dictionary (2 and 4) if dict is set,
// and returns the type.
func simdHeaderOf(src []byte, dict bool) (size, typ int, block []byte, err error) {
	v, n := binary.Uvarint(src)
	t := v >> 24
	switch {
	case n <= 0 || n >= len(src) || v > math.MaxUint32:
		return 0, 0, nil, ErrCorrupt
	case t != simdBlockType && (!dict || t != simdDictBlockType && t != simdPhraseBlockType):
		return 0, 0, nil, ErrUnsupported
	case v&(1<<24-1) > MaxBlockSize:
		return 0, 0, nil, ErrTooLarge
	}
	size = int(v & (1<<24 - 1))
	if f := src[n]; len(src)+simdMinSaving > size || f&0xe0 != 0 || f&7 > 6 {
		return 0, 0, nil, ErrCorrupt
	}
	return size, int(t), src[n:], nil
}

type simdDecoder struct {
	pv   pivco.Decoder
	tab  [simdLits + 1]pivco.Table
	have [simdLits + 1]bool
	// dict is the dictionary of a block of type 2 or 4, and ent its phrase book in a block of type 4.
	// cont is its content when it stays in place, so dst holds only the output.
	dict *Dict
	ent  *dictPhrases
	cont []byte
	// lits holds the literals decoded so far. Its capacity holds every literal of the block and simdPad.
	// Stored literal blocks are not copied to it unless a chunk needs that (see chunkLits).
	lits []byte
	// litBlocks is the number of literal blocks decoded so far.
	litBlocks int
	// stored holds the runs of stored literal blocks, of the literal section litSec. Runs before run are read.
	stored []simdLitRun
	run    int
	litSec []byte

	tok, ll, offc [simdMaxChunk + simdPad]byte
	esc           [2*simdMaxChunk + simdPad]byte

	h *xxh3.Hasher
}

// simdChunk holds the streams of a chunk. Its streams stay readable past their values: decoded streams
// have simdPad bytes after them, and stored streams are followed by at least the chunk records and literals.
type simdChunk struct {
	tok, ll, offc, esc, raw []byte
	nLL, nOff, nEsc, bits   int
	delta                   bool
	// flat is set for chunks with the no-overlap flag. Their offsets are raised to the match length or 32,
	// so copying 32 bytes at a time needs no overlap test. Longer matches can still overlap their output.
	flat bool

	// What the simdCount functions found in the streams: the sum of the match length codes, how many operations have
	// literals and new offsets, how many lengths and literal lengths have an escape, the sums of the literal lengths
	// and the escapes, and the raw bits of the offset symbols.
	cOut, cLit, cOff, cEsc, cLLEsc, cSumLL, cSumEsc, cBits int
	// counted has a bit for each of tok, ll, offc and esc that is counted and holds only valid values.
	counted int
	// cut holds the stream positions at which a run loop stopped.
	cut [4]int
}

// simdLitRun is a run of consecutive stored literal blocks: the literals at to at+n, stored at litSec[off:off+n].
type simdLitRun struct{ at, off, n int }

// simdReader reads stream entries from recs, and their data from body[pos:end].
type simdReader struct {
	recs     []byte
	body     []byte
	pos, end int
}

var simdDecoders sync.Pool

// decodeSIMD decodes a SIMD block, from its flags byte, into dst, which must have the decoded size.
func decodeSIMD(dst, block []byte) error {
	_, err := decodeSIMDHash(dst, block, false)
	return err
}

// decodeSIMDHash is decodeSIMD, which with hash also returns the XXH3 hash of dst.
// It hashes the output of each chunk as soon as the chunk has run, while it is still in cache:
// hashing a large block after decoding it reads it back from memory.
func decodeSIMDHash(dst, block []byte, hash bool) (uint64, error) {
	return decodeSIMDDict(dst, block, nil, false, false, hash)
}

// decodeSIMDDict is decodeSIMDHash for a block of type 2 that uses dictionary d, or of type 4 with ent,
// or of type 1 if d is nil. Positions count from the start of the content of d (SPEC_DICT.md 2.1).
// dst holds the content and the output after it, or with inPlace only the output: the content then stays in d.
// The hash is of the output alone.
func decodeSIMDDict(dst, block []byte, d *Dict, ent, inPlace, hash bool) (uint64, error) {
	s, _ := simdDecoders.Get().(*simdDecoder)
	if s == nil {
		s = new(simdDecoder)
	}
	race.ReadSlice(block)
	race.WriteSlice(dst)
	// The loops read past the end of a stream, up to its capacity. What follows block isn't the decoder's to read:
	// the caller may be writing to it.
	block = block[:len(block):len(block)]
	var h *xxh3.Hasher
	if hash {
		if s.h == nil {
			s.h = xxh3.New()
		}
		h = s.h
		h.Reset()
	}
	base := 0
	if s.dict = d; d != nil {
		base = len(d.content)
		if ent {
			s.ent = d.phrases
		}
		if inPlace && base > 0 {
			s.cont, base = d.content, 0
		}
	}
	ok := s.decode(dst, block, h)
	var sum uint64
	if h != nil {
		sum = h.Sum64()
	}
	// The pooled decoder must not keep the input or the dictionary alive.
	s.litSec, s.dict, s.ent, s.cont = nil, nil, nil, nil
	simdDecoders.Put(s)
	if !ok {
		// Literals of earlier blocks may have been copied. The content stays.
		clear(dst[base:])
		return 0, ErrCorrupt
	}
	return sum, nil
}

// decode decodes block into dst, and adds the output to h unless h is nil.
func (s *simdDecoder) decode(dst, block []byte, h *xxh3.Hasher) bool {
	limit := min(1024<<(block[0]&7), simdMaxChunk)
	body := block[1:]
	lz, n := rvarint(body)
	if n == 0 || lz > uint64(len(body)-n) {
		return false
	}
	base, rep := 0, 1
	if s.dict != nil {
		base, rep = len(s.dict.content), s.dict.repeat
	}
	// Position p is dst[p-o]: with the content in place, dst starts at the output.
	o := len(s.cont)
	size := len(dst) + o - base
	lr, ok := s.literals(body[lz:len(body)-n], size)
	if !ok {
		return false
	}
	// Offset 0 only occurs at position 0, as the delta reference of literals, which is 0.
	// With a content, no operation starts there.
	if base == 0 {
		dst[0] = 0
	}
	st := [4]int{base, 0, rep, 0}
	if lz == 0 {
		// Without operations the literals are the output, so they decode to it directly.
		out := dst[base-o:]
		if !s.direct(&lr, out) || lr.pos != lr.end || len(out) == 0 && s.dict == nil {
			return false
		}
		if h != nil {
			h.Write(out)
		}
		return true
	}
	if !s.ops(dst, body, int(lz), limit, size, &st, &lr, h) {
		return false
	}
	if len(lr.recs) > 0 && !s.fill(&lr, 0, math.MaxInt, size) {
		return false
	}
	d, l, nLits := st[0], st[1], len(s.lits)
	// Blocks with a dictionary may have no literal blocks (SPEC_DICT.md 2.1).
	if nLits == 0 && s.dict == nil || lr.pos != lr.end || d+nLits-l != o+len(dst) {
		return false
	}
	s.copyStored(l, nLits)
	copy(dst[d-o:], s.lits[l:nLits])
	if h != nil {
		// ops added the output before d.
		h.Write(dst[d-o:])
	}
	return true
}

// literals starts the literal section sec of a block of size bytes, and returns the reader of its literal blocks.
func (s *simdDecoder) literals(sec []byte, size int) (simdReader, bool) {
	s.have = [len(s.have)]bool{}
	t, n := rvarint(sec)
	if n == 0 || t > uint64(len(sec)-n) {
		return simdReader{}, false
	}
	end := len(sec) - n - int(t)
	if cap(s.lits) < size+simdPad {
		s.lits = make([]byte, 0, size+simdPad)
	}
	s.lits, s.litBlocks = s.lits[:0], 0
	s.stored, s.run, s.litSec = s.stored[:0], 0, sec
	return simdReader{recs: sec[end : len(sec)-n], body: sec, end: end}, true
}

// fill decodes literal blocks of r until need literals follow position l, or none are left.
// Decoding them just before the chunk that reads them keeps them in cache.
func (s *simdDecoder) fill(r *simdReader, l, need, size int) bool {
	lits := s.lits
	for len(r.recs) > 0 && len(lits)-l < need {
		if s.litBlocks == simdMaxLitBlocks {
			return false
		}
		s.litBlocks++
		pos := r.pos
		_, nv, stored, ok := s.stream(r, simdLits, 1, min(pivco.MaxBlockSize, size-len(lits)), lits[len(lits):])
		if !ok {
			return false
		}
		if stored {
			// Literal blocks are stored back to back, so stored blocks in a row are one run.
			if k := len(s.stored) - 1; k >= s.run && s.stored[k].off+s.stored[k].n == pos {
				s.stored[k].n += nv
			} else {
				s.stored = append(s.stored, simdLitRun{at: len(lits), off: pos, n: nv})
			}
		}
		lits = lits[:len(lits)+nv]
	}
	// The executors read up to 32 bytes past the literals of a chunk.
	clear(lits[len(lits) : len(lits)+simdPad])
	s.lits = lits
	return true
}

// direct decodes the literal blocks of r to out, the output of a block without operations.
func (s *simdDecoder) direct(r *simdReader, out []byte) bool {
	n := 0
	for len(r.recs) > 0 {
		if s.litBlocks == simdMaxLitBlocks {
			return false
		}
		s.litBlocks++
		v, nv, stored, ok := s.stream(r, simdLits, 1, min(pivco.MaxBlockSize, len(out)-n), out[n:])
		if !ok {
			return false
		}
		if stored {
			copy(out[n:], v[:nv])
		}
		n += nv
	}
	return n == len(out)
}

// chunkLits returns the literals for a chunk that reads literals a to b, and the position of their first literal.
// The executors read up to simdPad bytes past b. A run of stored literal blocks is read in place when it holds
// a to b and the literal section holds the bytes after them. Otherwise the stored literals read are copied to lits.
func (s *simdDecoder) chunkLits(a, b int) ([]byte, int) {
	for s.run < len(s.stored) && s.stored[s.run].at+s.stored[s.run].n <= a {
		s.run++
	}
	if s.run < len(s.stored) {
		if r := s.stored[s.run]; r.at <= a && b <= r.at+r.n && r.off+b-r.at+simdPad <= len(s.litSec) {
			return s.litSec[r.off:], r.at
		}
	}
	s.copyStored(a, b+simdPad)
	return s.lits[:cap(s.lits)], 0
}

// copyStored copies the stored literals from position a to b to lits.
func (s *simdDecoder) copyStored(a, b int) {
	lits := s.lits[:cap(s.lits)]
	for _, r := range s.stored[s.run:] {
		if r.at >= b {
			break
		}
		if from, to := max(r.at, a), min(r.at+r.n, b); from < to {
			copy(lits[from:to], s.litSec[r.off+from-r.at:])
		}
	}
}

// ops runs the chunks of the LZ section body[:end], with the literal blocks of lr.
// It adds the output of each chunk to h unless h is nil.
func (s *simdDecoder) ops(dst, body []byte, end, limit, size int, st *[4]int, lr *simdReader, h *xxh3.Hasher) bool {
	t, n := rvarint(body[:end])
	if n == 0 || t > uint64(end-n) {
		return false
	}
	r := simdReader{recs: body[end-n-int(t) : end-n], body: body, end: end - n - int(t)}
	// Position p is dst[p-o].
	o := len(s.cont)
	for i := 0; len(r.recs) > 0; i++ {
		flags := r.recs[0]
		r.recs = r.recs[1:]
		if flags&0xf0 != 0 || i == simdMaxChunks {
			return false
		}
		c := simdChunk{delta: flags&1 != 0, flat: flags&2 != 0}
		tok, nTok, _, ok := s.stream(&r, simdTok, 1, limit, s.tok[:])
		if !ok {
			return false
		}
		c.tok = tok[:nTok]
		counts := s.ent == nil && simdCounts()
		var out, nLit, nOff, nEsc, nEnt, entBits int
		if s.ent != nil {
			// Tokens above 135 copy entries, which only blocks of type 4 have.
			out, nLit, nOff, nEsc, nEnt, entBits, ok = simdEntStats(c.tok)
		} else {
			if counts {
				simdCountTok(&c)
				out, nLit, nOff, nEsc, ok = c.cOut, c.cLit, c.cOff, c.cEsc, c.counted&1 != 0
			} else {
				out, nLit, nOff, nEsc, ok = simdTokStats(c.tok)
			}
		}
		// Only blocks with a dictionary may start with an operation without literals (SPEC_DICT.md 2.1).
		// Without content, the kernels' stores past such operations at position 0 could overwrite the 0 there
		// that the delta references of a later operation at position 0 read, so the chunk runs exactly.
		exact := st[0] == 0 && c.tok[0]&2 == 0
		if !ok || exact && s.dict == nil {
			return false
		}
		if c.ll, c.nLL, _, ok = s.stream(&r, simdLL, nLit, nLit, s.ll[:]); !ok {
			return false
		}
		var sumLL, nLLEsc int
		if counts {
			simdCountLL(&c)
			sumLL, nLLEsc, ok = c.cSumLL, c.cLLEsc, c.counted&2 != 0
		} else {
			sumLL, nLLEsc, ok = simdLLStats(c.ll[:nLit])
		}
		if !ok {
			return false
		}
		if c.offc, c.nOff, _, ok = s.stream(&r, simdOffc, nOff, nOff, s.offc[:]); !ok {
			return false
		}
		if counts {
			simdCountOffc(&c)
			c.bits, ok = c.cBits, c.counted&4 != 0
		} else {
			c.bits, ok = simdOffStats(c.offc[:nOff])
		}
		if !ok {
			return false
		}
		nEsc += nLLEsc
		if c.esc, c.nEsc, _, ok = s.stream(&r, simdEsc, nEsc, nEsc, s.esc[:]); !ok {
			return false
		}
		// Escapes may be any value, so only their sum is used.
		var sumEsc int
		if counts {
			simdCountEsc(&c)
			sumEsc = c.cSumEsc
		} else {
			sumEsc, _, _ = simdLLStats(c.esc[:nEsc])
		}
		out += sumLL + sumEsc
		e, m := binary.Uvarint(r.recs)
		// Entry numbers are raw bits too. Entries only add output, so out is exact without them (SPEC_DICT.md 2.4).
		nb := (c.bits + entBits + 7) / 8
		if m <= 0 || e != uint64(nb)<<3 || nb > r.end-r.pos || st[0]+out > o+len(dst) || out < len(c.tok) && nEnt == 0 {
			return false
		}
		r.recs = r.recs[m:]
		c.raw = body[r.pos:]
		r.pos += nb
		// Each literal escape adds at most 255; the escapes of long matches can add far more.
		need := sumLL + min(sumEsc, 255*nLLEsc)
		if st[1]+need > len(s.lits) && !s.fill(lr, st[1], need, size) {
			return false
		}
		lits, at := s.chunkLits(st[1], st[1]+need)
		d := st[0]
		st[1] -= at
		switch {
		case nEnt > 0 || o > 0:
			c.runEnt(dst, s.cont, lits, s.ent, out, nEnt, st)
		case exact:
			simdExecExact(dst, lits, &c, 0, len(c.tok), [4]int{}, st)
		default:
			c.run(dst, lits, out, st)
		}
		st[1] += at
		// Chunks only use more literals than are decoded once the literal blocks run out.
		// Only now is the output of a chunk with entries known.
		if st[3] != 0 || st[1] > len(s.lits) || st[0]-d < len(c.tok) {
			return false
		}
		if h != nil {
			// The output before st[0] is final: the executors only write past it.
			h.Write(dst[d-o : st[0]-o])
		}
	}
	return r.pos == r.end
}

// stream reads the entry of stream k, which must have lo to hi values, and returns the values.
// Coded values are decoded into buf.
func (s *simdDecoder) stream(r *simdReader, k, lo, hi int, buf []byte) (v []byte, n int, stored, ok bool) {
	e, m := binary.Uvarint(r.recs)
	if m <= 0 || e>>3 > uint64(r.end-r.pos) {
		return nil, 0, false, false
	}
	r.recs = r.recs[m:]
	size, mode := int(e>>3), int(e&7)
	data := r.body[r.pos:]
	r.pos += size
	t := &s.tab[k]
	switch mode {
	case simdStored:
		return data, size, true, size >= lo && size <= hi
	case simdCurrent:
		if !s.have[k] {
			return nil, 0, false, false
		}
	case simdCodeLens, simdClassLens, simdDeltaLens:
		if mode != simdDeltaLens || k == simdLits {
			n, ok := s.setTable(k, mode, r.recs)
			if !ok {
				return nil, 0, false, false
			}
			r.recs = r.recs[n:]
			break
		}
		fallthrough
	default:
		// The other modes select a dictionary table, which doesn't become current (SPEC_DICT.md 2.3).
		if t = s.dictTable(k, mode); t == nil {
			return nil, 0, false, false
		}
	}
	// Only tokens and literal blocks store their number of values; lo == hi for the others.
	n, data = lo, data[:size]
	if k == simdTok || k == simdLits {
		if size < 2 {
			return nil, 0, false, false
		}
		n, data = int(binary.LittleEndian.Uint16(data)), data[2:]
		if n < lo || n > hi {
			return nil, 0, false, false
		}
	}
	if s.pv.Decode(buf[:n], data, t) != nil {
		return nil, 0, false, false
	}
	return buf, n, false, true
}

// dictTable returns the dictionary table that mode selects for stream k, or nil if the block has none:
// table mode-4 of chunk streams, and mode-5 of the literals, whose mode 4 is the delta layout.
func (s *simdDecoder) dictTable(k, mode int) *pivco.Table {
	i := mode - 4
	if k == simdLits {
		i--
	}
	if s.dict == nil || s.dict.tabs == nil || i >= s.dict.tabs.n[k] {
		return nil
	}
	return &s.dict.tabs.tab[k][i].t
}

// setTable reads a new table for stream k from b and returns its size.
func (s *simdDecoder) setTable(k, mode int, b []byte) (int, bool) {
	var lens [256]uint8
	n, ok := simdTableLens(k, mode, b, k == simdTok && s.ent != nil, &lens)
	if !ok || s.tab[k].SetLengths(&lens) != nil {
		return 0, false
	}
	s.have[k] = true
	return n, true
}

// simdTableLens reads a table of stream k in mode from b to lens, which must be zero, and returns its size.
// With tok4, tokens have the range of blocks with entries, 0-199 (SPEC_DICT.md 2.4).
// pivco.Table.SetLengths makes the remaining checks: lengths up to 11 that form a complete code.
func simdTableLens(k, mode int, b []byte, tok4 bool, lens *[256]uint8) (int, bool) {
	var n int
	vals := 2 * simdCodeBytes[min(k, simdLits)]
	if tok4 {
		vals = 200
	}
	switch {
	case mode == simdCodeLens:
		n = vals / 2
		if len(b) < n {
			return 0, false
		}
		for i, v := range b[:n] {
			lens[2*i], lens[2*i+1] = v&15, v>>4
		}
		if (k == simdLL || k == simdOffc) && lens[0] != 0 {
			return 0, false
		}
		if tok4 {
			// Entry tokens with bit 0 set have no code.
			var or uint8
			for v := 137; v < 200; v += 2 {
				or |= lens[v]
			}
			if or != 0 {
				return 0, false
			}
		}
	case tok4:
		// 18 groups, then the flag codes of match length codes 0-31, 32-33 and of entries.
		var g [30]uint8
		n = len(g) / 2
		if len(b) < n {
			return 0, false
		}
		for i, v := range b[:n] {
			g[2*i], g[2*i+1] = v&15, v>>4
		}
		if !simdComplete(g[:18]) || !simdComplete(g[18:22]) || !simdComplete(g[22:26]) || !simdComplete(g[26:]) || g[27]|g[29] != 0 {
			return 0, false
		}
		for v := range vals {
			ml := v >> 2
			// The flag code of codes 0-31, 32-33 and 34-49.
			gl, f := g[simdTok4.class[ml]], g[18+4*(ml>>5+(ml+30)>>6)+v&3]
			lens[v] = (gl + simdTok4.in[ml] + f) & -((gl + 15) >> 4) & -((f + 15) >> 4)
		}
	case k == simdTok:
		var g [22]uint8
		n = len(g) / 2
		if len(b) < n {
			return 0, false
		}
		for i, v := range b[:n] {
			g[2*i], g[2*i+1] = v&15, v>>4
		}
		if !simdComplete(g[:14]) || !simdComplete(g[14:18]) || !simdComplete(g[18:]) {
			return 0, false
		}
		grp := &simdLayouts[simdTok]
		for v := range 136 {
			ml := v >> 2
			gl, f := g[grp.class[ml]], g[14+4*(v>>7)+v&3]
			lens[v] = (gl + grp.in[ml] + f) & -((gl + 15) >> 4) & -((f + 15) >> 4)
		}
	default:
		lay := &simdLayouts[k]
		if mode == simdDeltaLens {
			lay = &simdLayouts[simdDelta]
		}
		// Class 0xff, outside the stream's range, has length 0.
		var cl [256]uint8
		n = (lay.n + 1) / 2
		if len(b) < n || lay.n&1 != 0 && b[n-1]>>4 != 0 {
			return 0, false
		}
		for i, v := range b[:n] {
			cl[2*i], cl[2*i+1] = v&15, v>>4
		}
		// Branch-free: which classes have codes is data. x+15 has bit 4 set unless x is 0.
		for v, c := range lay.class[:vals] {
			x := cl[c]
			lens[v] = (x + lay.in[v]) & -((x + 15) >> 4)
		}
	}
	// Lengths are at most 22, a class length of 15 plus an in-class length of up to 7, so
	// adding 15 to a byte doesn't carry out of it, and the sum of 8 lengths fits a byte.
	// used misses lengths above 16, but SetLengths rejects any length above 11.
	used, sum := 0, 0
	for i := 0; i < vals; i += 8 {
		x := load64(lens[:], i)
		used += bits.OnesCount64((x + 0x0f0f0f0f0f0f0f0f) & 0x1010101010101010)
		sum += int(x * 0x0101010101010101 >> 56)
	}
	// pivco accepts any length for a lone value.
	return n, used != 1 || sum == 1
}

// simdComplete reports whether the lengths l, up to 15, form a complete code.
func simdComplete(l []uint8) bool {
	k := 0
	for _, v := range l {
		if v != 0 {
			k += 1 << (15 - v)
		}
	}
	return k == 1<<15
}

// simdTokStats returns the summed match length codes of tok, and the number of operations with
// literals, with new offsets and with escaped matches. ok is false for tokens above 135.
func simdTokStats(tok []byte) (out, nLit, nOff, nEsc int, ok bool) {
	const lo, hi = 0x0101010101010101, 0x8080808080808080
	out, nLit, nRep, nEsc, i, ok := simdTokStatsAsm(tok)
	var bad uint64
	if !ok {
		bad = hi
	}
	for ; i+8 <= len(tok); i += 8 {
		x := load64(tok, i)
		nLit += bits.OnesCount64(x & (lo << 1))
		nRep += bits.OnesCount64(x & lo)
		// Match length code 33 is 132-135: bits 7 and 2.
		nEsc += bits.OnesCount64(x & (x << 5) & hi)
		bad |= x & ((x & 0x7878787878787878) + 0x7878787878787878)
		y := x >> 2 & 0x3f3f3f3f3f3f3f3f
		y = y&0x00ff00ff00ff00ff + y>>8&0x00ff00ff00ff00ff
		out += int(y * 0x0001000100010001 >> 48)
	}
	for _, t := range tok[i:] {
		out += int(t >> 2)
		nLit += int(t>>1) & 1
		nRep += int(t) & 1
		nEsc += int(t>>7) & int(t>>2) & 1
		bad |= uint64(t) & ((uint64(t) & 0x78) + 0x78)
	}
	return out, nLit, len(tok) - nRep, nEsc, bad&hi == 0
}

// simdLLStats returns the sum of the literal lengths ll, and the number of escapes.
// ok is false for lengths outside 1-33.
func simdLLStats(ll []byte) (sum, nEsc int, ok bool) {
	const lo7, hi = 0x7f7f7f7f7f7f7f7f, 0x8080808080808080
	sum, nEsc, i, ok := simdLLStatsAsm(ll)
	var bad uint64
	if !ok {
		bad = hi
	}
	for ; i+8 <= len(ll); i += 8 {
		x := load64(ll, i)
		z := x ^ 0x2121212121212121
		nEsc += bits.OnesCount64(^(z&lo7 + lo7 | z) & hi)
		bad |= ^(x&lo7 + lo7 | x) | (x&lo7 + 0x5e5e5e5e5e5e5e5e) | x
		y := x&0x00ff00ff00ff00ff + x>>8&0x00ff00ff00ff00ff
		sum += int(y * 0x0001000100010001 >> 48)
	}
	for _, v := range ll[i:] {
		sum += int(v)
		if v == simdMaxLen+1 {
			nEsc++
		}
		if v-1 > simdMaxLen {
			bad = hi
		}
	}
	return sum, nEsc, bad&hi == 0
}

// simdOffStats returns the number of raw bits of the offset symbols offc.
// ok is false for symbols outside 1-175.
func simdOffStats(offc []byte) (n int, ok bool) {
	const lo7, hi = 0x7f7f7f7f7f7f7f7f, 0x8080808080808080
	n, i, ok := simdOffStatsAsm(offc)
	var bad uint64
	if !ok {
		bad = hi
	}
	for ; i+8 <= len(offc); i += 8 {
		x := load64(offc, i)
		// Zero bytes, and bytes of 176 and above.
		bad |= ^(x&lo7 + lo7 | x) | x&(x&lo7+0x5050505050505050)
		// The raw bits of symbol s are max(s>>3 - 1, 0).
		y := x >> 3 & 0x1f1f1f1f1f1f1f1f
		n += int(y*0x0101010101010101>>56) - bits.OnesCount64((y&lo7+lo7|y)&hi)
	}
	for _, s := range offc[i:] {
		n += int(simdOffTab[s] >> 24)
		if s-1 >= 175 {
			bad = hi
		}
	}
	return n, bad&hi == 0
}

// simdEntStats is simdTokStats for the tokens of a block of type 4, 0-199, whose match length codes 34-49
// copy entries (SPEC_DICT.md 2.4). It also returns the number of entries, and the raw bits of their numbers.
// out doesn't count the entries. ok is false for tokens above 199, and for entries with bit 0 set.
func simdEntStats(tok []byte) (out, nLit, nOff, nEsc, nEnt, bits int, ok bool) {
	out, nLit, nOff, nEsc, nEnt, bits, i, ok := simdEntStatsAsm(tok)
	bad := 0
	if !ok {
		bad = 1
	}
	for tok = tok[i:]; len(tok) > 0; {
		// The fields of 64 tokens don't carry into each other.
		var acc uint64
		n := min(len(tok), 64)
		for _, t := range tok[:n] {
			acc += simdEntTab[t]
		}
		tok = tok[n:]
		out += int(acc & 0xfff)
		nLit += int(acc >> 12 & 0x7f)
		nOff += int(acc >> 19 & 0x7f)
		nEsc += int(acc >> 26 & 0x7f)
		nEnt += int(acc >> 33 & 0x7f)
		bits += int(acc >> 40 & 0x3ff)
		bad += int(acc >> 50 & 0x7f)
	}
	return out, nLit, nOff, nEsc, nEnt, bits, bad == 0
}

// simdEntTab holds what each token adds to the results of simdEntStats, in fields of 12 bits for out,
// 7 bits for nLit, nOff, nEsc and nEnt, 10 bits for the raw bits of entries and 7 bits for bad tokens.
var simdEntTab = func() (tab [256]uint64) {
	for t := range tab {
		ml := t >> 2
		v := uint64(t>>1&1) << 12
		switch {
		case t > 199 || ml > 33 && t&1 != 0:
			v |= 1 << 50
		case ml > 33:
			v |= 1<<33 | uint64(ml-34)<<40
		default:
			v |= uint64(ml) | uint64(t&1^1)<<19
			if ml == simdMaxLen+1 {
				v |= 1 << 26
			}
		}
		tab[t] = v
	}
	return tab
}()

// run executes the operations of c, which output out bytes.
func (c *simdChunk) run(dst, lits []byte, out int, st *[4]int) {
	if c.counted == 15 {
		c.runChecked(dst, lits, st)
		return
	}
	k, cur := len(c.tok), [4]int{c.nLL, c.nOff, c.nEsc, c.bits}
	if end := st[0] + out; end+simdSlack > len(dst) {
		k, cur = c.split(end, len(dst))
	}
	switch {
	case !c.flat:
		if k > 0 {
			simdExec(dst, lits, c, k, st)
		}
	case k > 0:
		// Before position simdMaxLen, clamping can still make a match overlap, or a delta reference repeat.
		var k0 int
		var cur0 [4]int
		if st[0] < simdMaxLen {
			k0, cur0 = c.head(st[0], k)
			simdExecExact(dst, lits, c, 0, k0, [4]int{}, st)
		}
		if k > k0 {
			simdExecFlat(dst, lits, c, k0, k, cur0, st)
		}
	}
	if k < len(c.tok) {
		simdExecExact(dst, lits, c, k, len(c.tok), cur, st)
	}
}

// head returns how many of the first k operations of c start before position simdMaxLen,
// with the chunk starting at output position d, and the stream positions after them.
func (c *simdChunk) head(d, k int) (n int, cur [4]int) {
	li, oi, gi, pos := 0, 0, 0, 0
	for ; n < k && d < simdMaxLen; n++ {
		t := c.tok[n]
		if t&2 != 0 {
			ll := int(c.ll[li])
			li++
			if ll > simdMaxLen {
				ll += int(c.esc[gi])
				gi++
			}
			d += ll
		}
		ml := int(t >> 2)
		if ml > simdMaxLen {
			ml += int(c.esc[gi])
			gi++
		}
		if t&1 == 0 {
			pos += int(simdOffTab[c.offc[oi]] >> 24)
			oi++
		}
		d += ml
	}
	return n, [4]int{li, oi, gi, pos}
}

// split returns how many operations of c end at least simdSlack bytes before limit,
// and the stream positions after them. end is the output position after c.
func (c *simdChunk) split(end, limit int) (k int, cur [4]int) {
	li, oi, gi, pos := c.nLL, c.nOff, c.nEsc, c.bits
	for k = len(c.tok); k > 0 && end+simdSlack > limit; {
		k--
		t := c.tok[k]
		n := int(t >> 2)
		// The match escape follows the literal length escape.
		if n > simdMaxLen {
			gi--
			n += int(c.esc[gi])
		}
		if t&2 != 0 {
			li--
			ll := int(c.ll[li])
			if ll > simdMaxLen {
				gi--
				ll += int(c.esc[gi])
			}
			n += ll
		}
		if t&1 == 0 {
			oi--
			pos -= int(simdOffTab[c.offc[oi]] >> 24)
		}
		end -= n
	}
	return k, [4]int{li, oi, gi, pos}
}

// simdExecGo runs the first n operations of c.
// They must end at least simdSlack bytes before the end of dst.
func simdExecGo(dst, lits []byte, c *simdChunk, n int, st *[4]int) {
	d, l, last := st[0], st[1], st[2]
	li, oi, gi, pos := 0, 0, 0, 0
	for _, t := range c.tok[:n] {
		lit := int(t>>1) & 1
		nrep := int(t&1) ^ 1
		ll := int(load8(c.ll, li)) & -lit
		li += lit
		ot := simdOffTab[load8(c.offc, oi)]
		oi += nrep
		nb := int(ot >> 24)
		o := int(ot&0xffffff) + int(load64(c.raw, pos>>3)>>(pos&7)&(1<<nb-1))
		pos += nb & -nrep
		lv := load256(lits, l)
		if c.delta {
			simdDeltaRef(&lv, dst, d, min(last, d))
		}
		store256(dst, d, lv)
		if ll > simdMaxLen {
			ll += int(c.esc[gi])
			gi++
			for j := 32; j < ll; j += 32 {
				store256(dst, d+j, load256(lits, l+j))
			}
		}
		d += ll
		l += ll
		if nrep != 0 {
			last = o
		}
		r := min(last, d)
		ml := int(t >> 2)
		if ml > simdMaxLen {
			ml += int(c.esc[gi])
			gi++
			if r < simdMaxLen {
				st[3] = 1
			}
		}
		if r < min(ml, simdMaxLen) {
			for j := range ml {
				store8(dst, d+j, load8(dst, d-r+j))
			}
		} else {
			for j := 0; j == 0 || j < ml; j += 32 {
				store256(dst, d+j, load256(dst, d-r+j))
			}
		}
		d += ml
	}
	st[0], st[1], st[2] = d, l, last
}

// simdExecFlatGo runs operations k0 to k of c, which has the no-overlap flag, from stream positions cur.
// They must end at least simdSlack bytes before the end of dst, and start at simdMaxLen or later.
func simdExecFlatGo(dst, lits []byte, c *simdChunk, k0, k int, cur [4]int, st *[4]int) {
	d, l, last := st[0], st[1], st[2]
	li, oi, gi, pos := cur[0], cur[1], cur[2], cur[3]
	for _, t := range c.tok[k0:k] {
		lit := int(t>>1) & 1
		nrep := int(t&1) ^ 1
		ll := int(load8(c.ll, li)) & -lit
		li += lit
		ot := simdOffTab[load8(c.offc, oi)]
		oi += nrep
		nb := int(ot >> 24)
		o := int(ot&0xffffff) + int(load64(c.raw, pos>>3)>>(pos&7)&(1<<nb-1))
		pos += nb & -nrep
		lv := load256(lits, l)
		if c.delta {
			// The references are raised to 32 as well, and d is at least 32, so they don't repeat.
			ref := load256(dst, d-min(max(last, simdMaxLen), d))
			for j := range lv {
				lv[j] += ref[j]
			}
		}
		store256(dst, d, lv)
		if ll > simdMaxLen {
			ll += int(c.esc[gi])
			gi++
			for j := 32; j < ll; j += 32 {
				store256(dst, d+j, load256(lits, l+j))
			}
		}
		d += ll
		l += ll
		if nrep != 0 {
			last = o
		}
		ml := int(t >> 2)
		// The raised offset is at least min(ml, 32), as d is.
		r := min(max(last, min(ml, simdMaxLen)), d)
		if ml > simdMaxLen {
			ml += int(c.esc[gi])
			gi++
		}
		for j := 0; j == 0 || j < ml; j += 32 {
			store256(dst, d+j, load256(dst, d-r+j))
		}
		d += ml
	}
	st[0], st[1], st[2] = d, l, last
}

// simdDeltaRef adds the delta references of literals at d to lv, for repeat offset r.
func simdDeltaRef(lv *[32]byte, dst []byte, d, r int) {
	if r >= 32 {
		ref := load256(dst, d-r)
		for j := range lv {
			lv[j] += ref[j]
		}
		return
	}
	// r is only 0 at position 0, where dst[0] is 0.
	rs, r := d-r, max(r, 1)
	for j, k := 0, 0; j < len(lv); j++ {
		lv[j] += load8(dst, rs+k)
		if k++; k == r {
			k = 0
		}
	}
}

// simdExecExact runs operations k to end of c, from stream positions cur.
// It writes nothing past the operations.
func simdExecExact(dst, lits []byte, c *simdChunk, k, end int, cur [4]int, st *[4]int) {
	d, l, last := st[0], st[1], st[2]
	li, oi, gi, pos := cur[0], cur[1], cur[2], cur[3]
	for _, t := range c.tok[k:end] {
		if t&2 != 0 {
			ll := int(c.ll[li])
			li++
			if ll > simdMaxLen {
				ll += int(c.esc[gi])
				gi++
			}
			copy(dst[d:d+ll], lits[l:l+ll])
			r := min(last, d)
			if c.flat {
				r = min(max(last, simdMaxLen), d)
			}
			if c.delta && r > 0 {
				for j := range min(ll, 32) {
					dst[d+j] += dst[d-r+j%r]
				}
			}
			d += ll
			l += ll
		}
		if t&1 == 0 {
			ot := simdOffTab[c.offc[oi]]
			oi++
			nb := int(ot >> 24)
			last = int(ot&0xffffff) + int(load64(c.raw, pos>>3)>>(pos&7)&(1<<nb-1))
			pos += nb
		}
		ml := int(t >> 2)
		r := min(last, d)
		if c.flat {
			r = min(max(last, min(ml, simdMaxLen)), d)
		}
		if ml > simdMaxLen {
			ml += int(c.esc[gi])
			gi++
			if r < simdMaxLen {
				st[3] = 1
			}
		}
		// A match at position 0, which blocks without content can have, is invalid (SPEC_DICT.md 2.1).
		if r == 0 && ml > 0 {
			st[3] = 1
		}
		if r >= ml {
			copy(dst[d:d+ml], dst[d-r:])
		} else {
			for j := range ml {
				dst[d+j] = dst[d-r+j]
			}
		}
		d += ml
	}
	st[0], st[1], st[2] = d, l, last
}

// simdWin is the output of a block: position p is dst[p-o]. With the content in place, o is its size,
// and the positions before o are in cont, which holds dictPad bytes after the content.
type simdWin struct {
	dst, cont []byte
	o         int
}

// at returns the byte at position p.
func (w *simdWin) at(p int) byte {
	if p < w.o {
		return w.cont[p]
	}
	return w.dst[p-w.o]
}

// load returns the 32 bytes from position p, which must be at least 32 bytes before the end of dst.
func (w *simdWin) load(p int) [32]byte {
	switch {
	case p >= w.o:
		return load256(w.dst, p-w.o)
	case p+32 <= w.o:
		return load256(w.cont, p)
	}
	var v [32]byte
	copy(v[copy(v[:], w.cont[p:w.o]):], w.dst)
	return v
}

// deltaRef adds the delta references of literals at d to lv, for repeat offset r above 0.
func (w *simdWin) deltaRef(lv *[32]byte, d, r int) {
	if r >= 32 {
		ref := w.load(d - r)
		for j := range lv {
			lv[j] += ref[j]
		}
		return
	}
	for j, k := 0, 0; j < len(lv); j++ {
		lv[j] += w.at(d - r + k)
		if k++; k == r {
			k = 0
		}
	}
}

// simdExecEnt runs operations k to n of c from stream positions cur, and returns where it stopped and the stream
// positions there. It stops before an operation that starts at position stop or later. It runs the chunks of blocks
// of type 4, with entries of book (SPEC_DICT.md 2.4), and the chunks of blocks whose content cont stays in place:
// then dst holds the output from position len(cont) on. Otherwise cont is nil, and dst holds all positions.
// The lengths of entries are only known as they run, so it flags an operation that would end past dst.
// Operations that start far enough from the end copy 32 bytes at a time, and entries 64.
func simdExecEnt(dst, cont, lits []byte, c *simdChunk, book *dictPhrases, k, n int, cur [4]int, stop int, st *[4]int) (int, [4]int) {
	w := simdWin{dst: dst, cont: cont[:cap(cont)], o: len(cont)}
	end := w.o + len(dst)
	d, l, last := st[0], st[1], st[2]
	li, oi, gi, pos := cur[0], cur[1], cur[2], cur[3]
	var buf []byte
	if book != nil {
		buf = book.buf[:cap(book.buf)]
	}
	for ; k < n && d < stop; k++ {
		t := c.tok[k]
		// Literals and a match of up to simdMaxLong bytes each, rounded up to 32.
		fast := d+2*simdMaxLong+simdSlack <= end
		ll := 0
		if t&2 != 0 {
			ll = int(c.ll[li])
			li++
			if ll > simdMaxLen {
				ll += int(c.esc[gi])
				gi++
			}
		}
		r := min(last, d)
		if c.flat {
			r = min(max(last, simdMaxLen), d)
		}
		// Without content, entries of no bytes and their 64 byte stores can come before the first output byte,
		// so position 0 needn't hold 0: skip the references at r = 0, which are 0.
		if fast {
			lv := load256(lits, l)
			if c.delta && r > 0 {
				w.deltaRef(&lv, d, r)
			}
			store256(dst, d-w.o, lv)
			for j := 32; j < ll; j += 32 {
				store256(dst, d-w.o+j, load256(lits, l+j))
			}
		} else {
			if d+ll > end {
				st[3] = 1
				break
			}
			copy(dst[d-w.o:d-w.o+ll], lits[l:l+ll])
			if c.delta && r > 0 {
				for j := range min(ll, simdMaxLen) {
					dst[d-w.o+j] += w.at(d - r + j%r)
				}
			}
		}
		d += ll
		l += ll
		ml := int(t >> 2)
		if ml > simdMaxLen+1 {
			// An entry: n raw bits of its number, and no offset or escape. The repeat offset stays.
			nb := ml - 34
			e := book.dir[1<<nb-1+int(load64(c.raw, pos>>3)>>(pos&7)&(1<<nb-1))]
			pos += nb
			from, m := int(e&(1<<24-1)), int(e>>24)
			if fast {
				store256(dst, d-w.o, load256(buf, from))
				store256(dst, d-w.o+32, load256(buf, from+32))
			} else {
				if d+m > end {
					st[3] = 1
					break
				}
				copy(dst[d-w.o:d-w.o+m], buf[from:from+m])
			}
			d += m
			continue
		}
		if t&1 == 0 {
			ot := simdOffTab[c.offc[oi]]
			oi++
			nb := int(ot >> 24)
			last = int(ot&0xffffff) + int(load64(c.raw, pos>>3)>>(pos&7)&(1<<nb-1))
			pos += nb
		}
		r = min(last, d)
		if c.flat {
			r = min(max(last, min(ml, simdMaxLen)), d)
		}
		if ml > simdMaxLen {
			ml += int(c.esc[gi])
			gi++
			if r < simdMaxLen {
				st[3] = 1
			}
		}
		if r == 0 && ml > 0 {
			st[3] = 1
		}
		switch {
		case fast && r >= min(ml, simdMaxLen):
			for j := 0; j < ml; j += 32 {
				store256(dst, d-w.o+j, w.load(d-r+j))
			}
		case d+ml > end:
			st[3] = 1
		default:
			for j := range ml {
				dst[d-w.o+j] = w.at(d - r + j)
			}
		}
		if st[3] != 0 {
			break
		}
		d += ml
	}
	st[0], st[1], st[2] = d, l, last
	return k, [4]int{li, oi, gi, pos}
}

// simdUnlimited is the end that lets the assembly loops for entries run every operation. It is far past any block,
// and fits an int on 32-bit platforms.
const simdUnlimited = 1 << (bits.UintSize - 2)

// runEnt runs the operations of c, which output out bytes besides its nEnt entries of book, in a block of type 4,
// or in a block whose content cont stays in place: then dst holds the output from position len(cont) on.
// The assembly loops run the operations that end far enough before the end of the output, and simdExecEnt the others.
// It returns how many operations the assembly loops ran.
func (c *simdChunk) runEnt(dst, cont, lits []byte, book *dictPhrases, out, nEnt int, st *[4]int) (asm int) {
	n, k, cur := len(c.tok), 0, [4]int{}
	end, chunkEnd := len(cont)+len(dst), st[0]+out
	// Before position simdMaxLen, clamping can still make a match overlap in chunks with the no-overlap flag.
	// Without content, the 0 at position 0 that delta references read must stay until an operation outputs it,
	// while the loops store past operations without output.
	head := 1
	if c.flat {
		head = simdMaxLen
	}
	if st[0] < head {
		k, cur = simdExecEnt(dst, cont, lits, c, book, 0, n, cur, head, st)
	}
	if k < n && st[3] == 0 {
		if nEnt == 0 {
			// The output of each operation is known, so the loops run all but the last few.
			if kk, curk := c.split(chunkEnd, end); kk > k && simdEntAsm(dst, cont, lits, c, book, k, kk, cur, simdUnlimited, st) == kk {
				asm, k, cur = kk-k, kk, curk
			}
		} else {
			// Entries add up to 64 bytes each.
			lim := end
			if chunkEnd+simdSlack+dictMaxEntry*nEnt <= end {
				lim = simdUnlimited
			}
			if kk := simdEntAsm(dst, cont, lits, c, book, k, n, cur, lim, st); kk > k {
				if kk < n {
					cur = c.advance(k, kk, cur)
				}
				asm, k = kk-k, kk
			}
		}
	}
	if k < n && st[3] == 0 {
		simdExecEnt(dst, cont, lits, c, book, k, n, cur, math.MaxInt, st)
	}
	return asm
}

// advance returns the stream positions after operations k to kk of c, from the positions cur before them.
func (c *simdChunk) advance(k, kk int, cur [4]int) [4]int {
	_, nLit, nOff, nEsc, _, bits, _ := simdEntStats(c.tok[k:kk])
	li, oi := cur[0]+nLit, cur[1]+nOff
	_, llEsc, _ := simdLLStats(c.ll[cur[0]:li])
	ob, _ := simdOffStats(c.offc[cur[1]:oi])
	return [4]int{li, oi, cur[2] + nEsc + llEsc, cur[3] + ob + bits}
}

// decodeSIMD decodes block, a SIMD block with the dictionary (type 2, or 4 with phrases) of size bytes,
// from its header varint. The output follows a copy of the content in dst, or starts at dst[0] with the content in place.
func (d *Dict) decodeSIMD(dst, block []byte, size int, phrases bool) ([]byte, error) {
	_, n := binary.Uvarint(block)
	// The block without the content must be 64 bytes smaller than its output (SPEC_DICT.md 2.2), as simdHeader checks.
	if n <= 0 || n >= len(block) || len(block)+simdMinSaving > size || block[n]&0xe0 != 0 || block[n]&7 > 6 {
		return nil, ErrCorrupt
	}
	// Operations cost more when the content stays in place, so large blocks copy it in front, as decodeMinLZ does.
	// With AVX-512 they also lose its loops: there are none for the content in place. Measured on records and on sets
	// with built dictionaries, copying wins from about cl/4 on with AVX-512, and from cl/2 on with AVX2.
	// Without room in dst, the content stays in place, as decodeMinLZ keeps it.
	cl := len(d.content)
	lim := cl / 2
	if cpu.AVX512 {
		lim = cl / 4
	}
	inPlace := size < lim || cap(dst) < cl+size
	if dictDecodePlace != 0 {
		inPlace = dictDecodePlace == 1
	}
	if inPlace {
		if cap(dst) < size {
			dst = make([]byte, size)
		}
		dst = dst[:size]
		if _, err := decodeSIMDDict(dst, block[n:], d, phrases, true, false); err != nil {
			return nil, err
		}
		return dst, nil
	}
	if cap(dst) < cl+size {
		dst = make([]byte, cl+size)
	}
	dst = dst[:cl+size]
	copy(dst, d.content)
	if _, err := decodeSIMDDict(dst, block[n:], d, phrases, false, false); err != nil {
		return nil, err
	}
	return dst[cl:], nil
}
