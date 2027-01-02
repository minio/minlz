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
	"math/bits"
	"slices"
)

// Entries of a phrase book in MinLZ blocks of type 5 (SPEC_DICT.md 2.5), and in SIMD blocks of type 4 (2.4).
// The indexes are read-only and built once per dictionary, and both block types share them.

const (
	// phraseMinEntry is the shortest entry the chains hold. The chains key entries by their first 4 bytes,
	// and a shorter entry only saves bytes between two other operations.
	phraseMinEntry = 4

	// phraseChainMax is the most entries a walk of phraseChains looks at.
	// Chains are long where many entries share their first 4 bytes, as the keys of JSON do.
	phraseChainMax = 64

	// phraseKeyMin is the shortest entry of phraseTab, whose slots hold 6 bytes of it.
	phraseKeyMin = 6
)

// Where the fast levels look for entries, in the tables keyed as their match tables (phraseTab).
const (
	// keyS0 checks matches found at s against the slot of the hash of s, and in the loop after a match,
	// matches against the slot of the hash it computes.
	keyS0 = 1 << iota
	// keyS1 and keyS2 check matches found at s+1 and s+2 against the slots of their hashes.
	keyS1
	keyS2
	// keyLong checks matches of the Balanced levels against the slot of their long hash too.
	keyLong
	// keyStart looks up the slot of the start of matches that the slots above don't check.
	keyStart
	// keyMiss takes the entry of the slots of s where the search finds no match, if it gains.
	keyMiss
	// keyPostMiss takes the entry of the slot of the loop after a match where it finds no match.
	keyPostMiss
)

// The places of the assembly encoders and parsers of LevelFastest, LevelBalanced, LevelFastestSIMD,
// LevelBalancedSIMD and LevelSuperFastSIMD, the defaults of phraseKeys. _generate/gen.go has them too.
const (
	fastKeys       = keyS0 | keyS1 | keyS2 | keyMiss | keyPostMiss
	betterKeys     = keyS0 | keyLong | keyMiss
	simdFastKeys   = keyS0 | keyS1 | keyS2 | keyMiss | keyPostMiss
	simdBetterKeys = keyS0 | keyLong | keyMiss
	// simdSuperFastKeys are those of LevelSuperFastSIMD.
	simdSuperFastKeys = keyS0 | keyMiss | keyPostMiss
)

// phraseKeys has where the levels from LevelSuperFast to LevelBalancedSIMD look for entries, by level+1.
// A level without places takes none. The assembly encoders and parsers take only the defaults:
// other places take Go. It is a variable for measurements.
var phraseKeys = [LevelBalancedSIMD + 2]uint8{
	LevelFastest + 1:       fastKeys,
	LevelBalanced + 1:      betterKeys,
	LevelSuperFastSIMD + 1: simdSuperFastKeys,
	LevelFastestSIMD + 1:   simdFastKeys,
	LevelBalancedSIMD + 1:  simdBetterKeys,
}

// phraseChains is the index of Smallest and Ultra (P2): the entries in chains, one for each hash of their first 4 bytes,
// longest first, then lowest number first, so the first entry that matches is the longest and the cheapest of its length.
// A chain is a run of ents, which walks read in order. Most entries that don't match differ in their first 8 bytes,
// which ents holds, so walks seldom read the phrase book.
type phraseChains struct {
	// buf is the phrase book with its padding, as in dictPhrases.
	buf  []byte
	bits uint8
	// start has the index in ents of the first entry of each chain, and then len(ents), at most 65535.
	start []uint16
	ents  []phraseLink
}

// phraseLink is an entry in phraseChains: its first 8 bytes, or as many as it has, its offset in buf, its number,
// its length, and the shift that drops the bytes past the entry from a compare of 8.
type phraseLink struct {
	b8     uint64
	off    uint32
	idx    uint16
	n, shl uint8
}

func newPhraseChains(p *dictPhrases) *phraseChains {
	var order []uint16
	for i := range p.count {
		if p.dir[i]>>24 >= phraseMinEntry {
			order = append(order, uint16(i))
		}
	}
	b := uint8(min(16, max(8, bits.Len(uint(len(order)))+1)))
	c := &phraseChains{buf: p.buf, bits: b, start: make([]uint16, 1<<b+1), ents: make([]phraseLink, len(order))}
	hash := func(i uint16) uint32 { return hash4(load64(c.buf, int(p.dir[i]&(1<<24-1))), b) }
	slices.SortFunc(order, func(x, y uint16) int {
		if hx, hy := hash(x), hash(y); hx != hy {
			return int(hx) - int(hy)
		}
		if lx, ly := p.dir[x]>>24, p.dir[y]>>24; lx != ly {
			return int(ly) - int(lx)
		}
		return int(x) - int(y)
	})
	for k, i := range order {
		e := p.dir[i]
		off, n := e&(1<<24-1), e>>24
		shl := 64 - 8*min(n, 8)
		c.ents[k] = phraseLink{b8: load64(c.buf, int(off)) << shl >> shl, off: off, idx: i, n: uint8(n), shl: uint8(shl)}
		c.start[hash(i)+1]++
	}
	for h := range 1 << b {
		c.start[h+1] += c.start[h]
	}
	return c
}

// chain returns the entries that a walk from the 4 bytes in the low bits of cv looks at.
func (c *phraseChains) chain(cv uint64) []phraseLink {
	h := hash4(cv, c.bits)
	from := int(c.start[h])
	return c.ents[from:min(int(c.start[h+1]), from+phraseChainMax)]
}

// starts reports whether the first 8 bytes of e, or as many as it has, are those in cv.
// Entries of more than 8 bytes then compare the rest with phraseEq.
func (e *phraseLink) starts(cv uint64) bool {
	return (cv^e.b8)<<(e.shl&63) == 0
}

// longest returns the number and length of the longest entry at src[p:], of the lowest number of its length,
// or a length of 0. src has 8 bytes to read at p.
func (c *phraseChains) longest(src []byte, p int) (idx, n int) {
	cv := load64(src, p)
	ch := c.chain(cv)
	for i := range ch {
		e := &ch[i]
		n = int(e.n)
		if p+n <= len(src) && e.starts(cv) && (n <= 8 || phraseEq(src, p, c.buf, int(e.off), n)) {
			return int(e.idx), n
		}
	}
	return 0, 0
}

// phraseTab is the index of the fast levels: a slot for each hash of the match table of a parser, which the parser
// loads next to its match candidate. The slot holds the entry of phraseKeyMin bytes or more with the lowest number,
// so the most used, whose first bytes have that hash.
type phraseTab struct {
	// t has the slots, which the assembly encoders read too: the first 6 bytes of the entry, and 0xffff less its number
	// in the top 16 bits. An empty slot, 0, has number 0xffff, which no entry has, so dir gives it length 0.
	t   []uint64
	dir *[65536]uint32
	buf []byte
}

// newPhraseSlots returns the slots of the phrase book with the parts buf, dir and count, for a hash of hash bytes and
// b bits.
//
//lean:requires phrases(buf, dir, count) && 4 <= hash && hash <= 8 && 8 <= b && b <= 17
//lean:ensures len(result) == slots(b)
func newPhraseSlots(buf []byte, dir *[65536]uint32, count int, hash, b uint8) []uint64 {
	t := make([]uint64, 1<<b)
	h := newDictHasher(hash, b)
	//lean:invariant len(t) == slots(b) && phrases(buf, dir, count)
	for i := range count {
		e := dir[i]
		if int(e>>24) < max(phraseKeyMin, int(hash)) {
			continue
		}
		// The hash reads no bytes past the entry.
		first := load64(buf, int(e&(1<<24-1)))
		if k := h.hash(first); t[k] == 0 {
			t[k] = first&(1<<48-1) | uint64(0xffff-i)<<48
		}
	}
	return t
}

// at returns the number and length of the entry of slot v if it is at src[s:], whose first 8 bytes are cv,
// or a length of 0. src has 8 bytes to read at s.
func (x *phraseTab) at(src []byte, s int, cv, v uint64) (idx, n int) {
	if (cv^v)<<16 != 0 {
		return 0, 0
	}
	return x.rest(src, s, cv, v)
}

// rest is at for a slot v whose 6 bytes match.
func (x *phraseTab) rest(src []byte, s int, cv, v uint64) (idx, n int) {
	idx = 0xffff - int(v>>48)
	e := x.dir[idx]
	n, off := int(e>>24), int(e&(1<<24-1))
	if n < phraseKeyMin || (cv^load64(x.buf, off))<<((64-8*min(n, 8))&63) != 0 || n > 8 && (s+n > len(src) || !phraseEq(src, s, x.buf, off, n)) {
		return 0, 0
	}
	return idx, n
}

// phraseEq reports whether the n > 8 bytes at src[s:] are those at buf[off:], whose first 8 are known to be equal:
// the indexes compare them first. It inlines, where a loop from the start didn't.
func phraseEq(src []byte, s int, buf []byte, off, n int) bool {
	for k := 8; k < n-8; k += 8 {
		if load64(src, s+k) != load64(buf, off+k) {
			return false
		}
	}
	return load64(src, s+n-8) == load64(buf, off+n-8)
}

// emitEntry writes the literals lits and an operation that copies entry idx in a block of type 5,
// with the literals fused where a form allows (SPEC_DICT.md 2.5). It returns the number of bytes written.
func emitEntry(dst, lits []byte, idx int) int {
	if ll := len(lits); ll > 0 && ll <= 4 && idx < 1<<14 {
		if idx < 64 {
			dst[0], dst[1] = 25<<3|tagRepeat, uint8(idx)|uint8(ll-1)<<6
			return 2 + copy(dst[2:], lits)
		}
		// Ties with the literals and value 26, and decodes faster.
		dst[0] = 27<<3 | tagRepeat
		store16(dst, 1, uint16(idx|(ll-1)<<14))
		return 3 + copy(dst[3:], lits)
	}
	d := emitLiteral(dst, lits)
	if idx < 256 {
		dst[d], dst[d+1] = 26<<3|tagRepeat, uint8(idx)
		return d + 2
	}
	dst[d] = 28<<3 | tagRepeat
	store16(dst, d+1, uint16(idx))
	return d + 3
}

// entryCost returns the size of an operation that copies entry idx after ll literals,
// with the header of the literals but not the literals.
func entryCost(ll, idx int) int {
	switch {
	case ll > 0 && ll <= 4 && idx < 64:
		return 2
	case ll > 0 && ll <= 4 && idx < 1<<14:
		return 3
	case idx < 256:
		return emitLiteralSizeN(ll) + 2
	}
	return emitLiteralSizeN(ll) + 3
}

// emitRepeatT5 is emitRepeat for blocks of type 5, where a repeat of 26-29 bytes takes two (SPEC_DICT.md 2.5).
// A first part of 22 bytes avoids repeats of 1 and 2 bytes.
func emitRepeatT5(dst []byte, length int) int {
	if uint(length-26) < 4 {
		dst[0], dst[1] = 21<<3|tagRepeat, uint8(length-23)<<3|tagRepeat
		return 2
	}
	return emitRepeat(dst, length)
}

// emitRepeatSizeT5 is emitRepeatSize for blocks of type 5.
func emitRepeatSizeT5(length int) int {
	if uint(length-26) < 4 {
		return 2
	}
	return emitRepeatSize(length)
}

// emitCopyLits2T5 is emitCopyLits2 for blocks of type 5: the repeat that continues a copy of more than
// copy2LitMaxLen bytes is one of type 5.
func emitCopyLits2T5(dst, lits []byte, offset, length int) int {
	if length <= copy2LitMaxLen {
		return emitCopyLits2(dst, lits, offset, length)
	}
	d := emitCopyLits2(dst, lits, offset, copy2LitMaxLen)
	return d + emitRepeatT5(dst[d:], length-copy2LitMaxLen)
}

// phraseCopyCost returns the size of a copy of length bytes at offset after ll literals at the fast levels,
// with the header of the literals but not the literals.
func phraseCopyCost(ll, offset, length int) int {
	switch {
	case ll == 0:
		return emitCopySize(offset, length)
	case ll <= maxCopy2Lits && offset >= minCopy2Offset && offset <= maxCopy2Offset:
		if length <= copy2LitMaxLen {
			return 3
		}
		return 3 + emitRepeatSizeT5(length-copy2LitMaxLen)
	case ll <= maxCopy3Lits && offset > maxCopy2Offset:
		return emitCopySize(offset, length)
	}
	return emitLiteralSizeN(ll) + emitCopySize(offset, length)
}

// usesPhrases reports whether level looks for entries of the phrase book of d.
func (d *Dict) usesPhrases(level int) bool {
	if level > 0 {
		level &^= LevelSIMDDelta
	}
	return d.phrases != nil && (level == LevelSmallest || level >= LevelSmallestSIMD ||
		level >= LevelSuperFast && level <= LevelBalancedSIMD && phraseKeys[level+1] != 0)
}

// keyBare makes a level take its parser that looks for entries, but look for none. It is for measurements.
const keyBare = 1 << 7

// encodePhrases encodes the block after the content in buf at LevelSuperFast, LevelFastest or LevelBalanced
// as a block of type 5, and reports whether it has entries. sink, if set, gets what the encoder does (see dictSink).
func (d *Dict) encodePhrases(dst, buf []byte, level int, sink *dictSink) (int, bool) {
	if len(buf)-len(d.content) <= minNonLiteralBlockSize {
		return 0, false
	}
	switch level {
	case LevelSuperFast:
		return d.encodeFast5(dst, buf, sink)
	case LevelFastest:
		return d.encodeBlock5(dst, buf, sink)
	}
	return d.encodeBetter5(dst, buf, sink)
}

// dict5Class is a class of the encoders of blocks of type 5, which _generate/gen.go mirrors:
// the tables and the search of dictBClass, the margins of the input and of the output, the largest literal header,
// and the longest step of the search, or 0 for no limit.
type dict5Class struct {
	dictBClass
	in, out, lits, maxSkip uint8
}

// dict5Classes has the classes of the encoders of blocks of type 5 at LevelSuperFast, LevelFastest and LevelBalanced:
// setup B for blocks of up to 1K, 4K, 16K and 64K, then setup A for content and block of up to 8M, 2M, 512K and 64K,
// with the tables of the assembly encoders without a dictionary (dictFastAsm, dictBlockAsm and dictBetterAsm).
var dict5Classes = [3][8]dict5Class{
	{
		{dictBClasses[dictBSuperFast][0], 17, 17, 3, 0},
		{dictBClasses[dictBSuperFast][1], 17, 17, 3, 0},
		{dictBClasses[dictBSuperFast][2], 17, 17, 3, 0},
		{dictBClasses[dictBSuperFast][3], 17, 17, 3, 0},
		{dictBClass{[2]uint8{14}, 8, 5, 4}, 17, 17, 4, 0},
		{dictBClass{[2]uint8{13}, 8, 5, 4}, 17, 17, 4, 0},
		{dictBClass{[2]uint8{13}, 8, 5, 4}, 17, 17, 4, 0},
		{dictBClass{[2]uint8{12}, 8, 4, 4}, 17, 17, 3, 0},
	},
	{
		{dictBClasses[dictBFastest][0], 17, 17, 3, 0},
		{dictBClasses[dictBFastest][1], 17, 17, 3, 0},
		{dictBClasses[dictBFastest][2], 17, 17, 3, 0},
		{dictBClasses[dictBFastest][3], 17, 17, 3, 0},
		{dictBClass{[2]uint8{15}, 6, 6, 4}, 17, 17, 4, 0},
		{dictBClass{[2]uint8{15}, 6, 6, 4}, 17, 17, 4, 0},
		{dictBClass{[2]uint8{14}, 6, 6, 4}, 17, 17, 4, 0},
		{dictBClass{[2]uint8{13}, 6, 5, 3}, 17, 17, 3, 0},
	},
	{
		{dictBClasses[dictBBalanced][0], 8, 11, 3, 0},
		{dictBClasses[dictBBalanced][1], 8, 11, 3, 0},
		{dictBClasses[dictBBalanced][2], 8, 11, 3, 0},
		{dictBClasses[dictBBalanced][3], 8, 11, 3, 0},
		{dictBClass{[2]uint8{17, 14}, 7, 8, 1}, 17, 17, 4, 100},
		{dictBClass{[2]uint8{17, 14}, 7, 7, 1}, 17, 17, 4, 100},
		{dictBClass{[2]uint8{16, 13}, 7, 7, 1}, 8, 11, 4, 100},
		{dictBClass{[2]uint8{15, 12}, 6, 6, 1}, 8, 11, 3, 0},
	},
}

// dictClassA5 returns the class of setup A of blocks of type 5 for n bytes of content and block:
// 0-3 for up to 8M, 2M, 512K and 64K.
func dictClassA5(n int) int {
	switch {
	case n > 2<<20:
		return 0
	case n > 512<<10:
		return 1
	case n > 64<<10:
		return 2
	}
	return 3
}

// dict5Run calls enc with the tables of the encoder of type 5 at level, LevelSuperFast to LevelBalanced, for buf,
// the class of dict5Classes, and the content tables dt and dts of setup B, which are nil with setup A.
// With setup B, the tables hold the block, else the content too.
func (d *Dict) dict5Run(level int, buf []byte, enc func(t []uint32, t2 []uint32, c *dict5Class, dt, dts []uint32) int) int {
	s0, n := len(d.content), len(buf)-len(d.content)
	if n <= minNonLiteralBlockSize {
		return 0
	}
	l := max(level, 0)
	if setup := dictSetupFor(level, n); setup != dictSetupB {
		c := dictClassA5(len(buf))
		return d.dictRun(dictFast5Go+4*l+c, setup, buf, s0, func(w *dictWork) int {
			return enc(w.u32[0], w.u32[1], &dict5Classes[l][4+c], nil, nil)
		})
	}
	c := dictBClassOf(n)
	dt, dts := d.dictBContent(dictBLong), []uint32(nil)
	if level == LevelBalanced {
		dts = d.dictBContent(dictBShort)
	}
	return dictBRun(dictBSuperFast+l, c, func(t []uint32) int {
		cl := &dict5Classes[l][c]
		k := 1 << cl.bits[0]
		return enc(t[:k], t[k:], cl, dt, dts)
	})
}

// encodeFastGo5 encodes the block after the content in buf at LevelSuperFast as a block of type 5 with the Go encoder,
// and reports whether it has entries. sink, if set, gets its entries.
func (d *Dict) encodeFastGo5(dst, buf []byte, sink *dictSink) (m int, ents bool) {
	keys := phraseKeys[LevelSuperFast+1]
	m = d.dict5Run(LevelSuperFast, buf, func(t, _ []uint32, c *dict5Class, dt, _ []uint32) (r int) {
		r, ents = encodeFastBlockDict5(dst, buf, t, dt, c, len(d.content), d.repeat, d.phrases.keyTab(c.hash, c.bits[0]), keys, sink)
		return r
	})
	return m, ents
}

// encodeFastBlockDict5 encodes a block of type 5 at LevelSuperFast with class c and table, which holds the positions
// of the block with setup B, and dt those of the content, or with setup A (dt nil) those of the content too.
// It looks for entries in pt where keys says. An entry replaces a match where it gains more, as phraseCopyCost counts.
// It reports whether the block has entries, which sink, if set, gets.
func encodeFastBlockDict5(dst, src []byte, table, dt []uint32, c *dict5Class, s0, r0 int, pt *phraseTab, keys uint8, sink *dictSink) (d int, ents bool) {
	th, ch := newDictHasher(c.hash, c.bits[0]), dictBHasher(dt, dictBLong)
	skipLog, inc, litMax := c.skipLog&31, int(c.inc), int(c.lits)
	sLimit := len(src) - int(c.in)
	n := len(src) - s0
	dstLimit := n - int(c.out) - n>>3
	nextEmit, s, repeat := s0, max(s0, 1), r0
	for {
		candidate, at, ent, eLen := 0, -1, 0, 0
		var ps uint64
		for {
			nextS := s + (s-nextEmit)>>skipLog + inc
			if nextS >= sLimit {
				goto emitRemainder
			}
			// The assembly of blocks over 2 MiB replaces candidates that a copy can't reach by the furthest it can.
			minPos := s - maxCopy3Offset + 2
			cv, cv1 := load64(src, s), load64(src, s+1)
			h0, h1 := th.hash(cv), th.hash(cv1)
			candidate = max(int(table[h0]), minPos)
			candidate2 := max(int(table[h1]), minPos)
			var p0 uint64
			if keys&(keyS0|keyMiss) != 0 {
				p0 = pt.t[h0]
			}
			table[h0], table[h1] = uint32(s), uint32(s+1)
			cv2 := load64(src, s+2)
			h2 := th.hash(cv2)
			if uint32(cv1) == load32(src, s-repeat+1) {
				base := s + 1
				if d+base-nextEmit+litMax >= dstLimit {
					return 0, false
				}
				d += emitLiteral(dst[d:], src[nextEmit:base])
				s += 5
				s += matchAt(src, s, s-repeat)
				d += emitRepeatT5(dst[d:], s-base)
				nextEmit = s
				continue
			}
			if cv == load64(src, candidate) {
				ps, at = p0, s
				break
			}
			candidate = max(int(table[h2]), minPos)
			if cv1 == load64(src, candidate2) {
				table[h2] = uint32(s + 2)
				candidate = candidate2
				if keys&keyS1 != 0 {
					ps = pt.t[h1]
				}
				at = s + 1
				s++
				break
			}
			table[h2] = uint32(s + 2)
			if cv2 == load64(src, candidate) {
				if keys&keyS2 != 0 {
					ps = pt.t[h2]
				}
				at = s + 2
				s += 2
				break
			}
			if dt != nil {
				if candidate = int(dt[ch.hash(cv)]); cv == load64(src, candidate) {
					ps, at = p0, s
					break
				}
				if candidate = int(dt[ch.hash(cv1)]); cv1 == load64(src, candidate) {
					if keys&keyS1 != 0 {
						ps = pt.t[h1]
					}
					at = s + 1
					s++
					break
				}
			}
			if keys&keyMiss != 0 {
				if e, l := pt.at(src, s, cv, p0); l > entryCost(s-nextEmit, e) {
					ent, eLen = e, l
					break
				}
			}
			s = nextS
		}

		if eLen == 0 {
			if d >= dstLimit {
				return 0, false
			}
			base := s
			offset := base - candidate
			s += 8 + matchAt(src, s+8, candidate+8)
			length, ll := s-base, base-nextEmit
			if at != base && keys&keyStart != 0 {
				ps, at = pt.t[th.at(src, base)], base
			}
			if at == base {
				if e, l := pt.at(src, base, load64(src, base), ps); l > 0 && l-entryCost(ll, e) > length-phraseCopyCost(ll, offset, length) {
					ent, eLen, s = e, l, base
				}
			}
			if eLen == 0 {
				repeat = offset
				if ll > 0 {
					if d+ll+litMax >= dstLimit {
						return 0, false
					}
					d += emitLiteral(dst[d:], src[nextEmit:base])
				}
				d += emitCopy(dst[d:], offset, length)
			}
		}
		if eLen > 0 {
			if d+s-nextEmit+litMax >= dstLimit {
				return 0, false
			}
			d += emitEntry(dst[d:], src[nextEmit:s], ent)
			s += eLen
			ents = true
			sink.entry(ent)
		}
		nextEmit = s

		for {
			if s >= sLimit {
				goto emitRemainder
			}
			if d >= dstLimit {
				return 0, false
			}
			x := load64(src, s-2)
			cv := load64(src, s)
			h1 := th.hash(cv)
			candidate = int(table[h1])
			var p1 uint64
			if keys&(keyS0|keyPostMiss) != 0 {
				p1 = pt.t[h1]
			}
			table[th.hash(x)] = uint32(s - 2)
			table[h1] = uint32(s)
			base := s
			s++
			hit := candidate > base-maxCopy3Offset && cv == load64(src, candidate)
			if !hit && dt != nil {
				candidate = int(dt[ch.hash(cv)])
				hit = cv == load64(src, candidate)
			}
			if !hit {
				if keys&keyPostMiss != 0 {
					if e, l := pt.at(src, base, cv, p1); l > entryCost(0, e) {
						if d+litMax >= dstLimit {
							return 0, false
						}
						d += emitEntry(dst[d:], nil, e)
						s = base + l
						ents = true
						sink.entry(e)
						nextEmit = s
						continue
					}
				}
				break
			}
			offset := base - candidate
			s = base + 8 + matchAt(src, base+8, candidate+8)
			if keys&keyS0 != 0 {
				if e, l := pt.at(src, base, cv, p1); l > 0 && l-entryCost(0, e) > s-base-phraseCopyCost(0, offset, s-base) {
					if d+litMax >= dstLimit {
						return 0, false
					}
					d += emitEntry(dst[d:], nil, e)
					s = base + l
					ents = true
					sink.entry(e)
					nextEmit = s
					continue
				}
			}
			repeat = offset
			d += emitCopy(dst[d:], offset, s-base)
			nextEmit = s
		}
	}

emitRemainder:
	if nextEmit < len(src) {
		if d+len(src)-nextEmit+litMax >= dstLimit {
			return 0, false
		}
		d += emitLiteral(dst[d:], src[nextEmit:])
	}
	return d, ents
}

// encodeBlockGo5 encodes the block after the content in buf at LevelFastest as a block of type 5 with the Go encoder,
// and reports whether it has entries. sink, if set, gets its entries.
func (d *Dict) encodeBlockGo5(dst, buf []byte, sink *dictSink) (m int, ents bool) {
	keys := phraseKeys[LevelFastest+1]
	m = d.dict5Run(LevelFastest, buf, func(t, _ []uint32, c *dict5Class, dt, _ []uint32) (r int) {
		r, ents = encodeBlockDict5(dst, buf, t, dt, c, len(d.content), d.repeat, d.phrases.keyTab(c.hash, c.bits[0]), keys, sink)
		return r
	})
	return m, ents
}

// encodeBlockDict5 encodes a block of type 5 at LevelFastest with class c and table, which holds the positions
// of the block with setup B, and dt those of the content, or with setup A (dt nil) those of the content too.
// It looks for entries in pt where keys says: by default, a match that starts where the search found it is checked
// against the slot of the hash there, and a match of the loop after a match against the slot of its hash.
// An entry replaces a match where it gains more, as phraseCopyCost counts. With the default keys, it encodes
// exactly as encodeBlockDictB5Asm1K to 64K and encodeBlockDictA5Asm64K to 8M, and reports whether the block has
// entries, which sink, if set, gets.
func encodeBlockDict5(dst, src []byte, table, dt []uint32, c *dict5Class, s0, r0 int, pt *phraseTab, keys uint8, sink *dictSink) (d int, ents bool) {
	th, ch := newDictHasher(c.hash, c.bits[0]), dictBHasher(dt, dictBLong)
	skipLog, inc, litMax := c.skipLog&31, int(c.inc), int(c.lits)
	sLimit := len(src) - int(c.in)
	n := len(src) - s0
	dstLimit := n - int(c.out) - n>>5
	nextEmit, s, repeat := s0, max(s0, 1), r0
	for {
		candidate, at, ent, eLen := 0, -1, 0, 0
		var ps uint64
		for {
			nextS := s + (s-nextEmit)>>skipLog + inc
			if nextS >= sLimit {
				goto emitRemainder
			}
			// The assembly of blocks over 2 MiB replaces candidates that a copy can't reach by the furthest it can.
			minPos := s - maxCopy3Offset + 2
			cv := load64(src, s)
			h0, h1 := th.hash(cv), th.hash(cv>>8)
			candidate = max(int(table[h0]), minPos)
			candidate2 := max(int(table[h1]), minPos)
			var p0 uint64
			if keys&(keyS0|keyMiss) != 0 {
				p0 = pt.t[h0]
			}
			table[h0], table[h1] = uint32(s), uint32(s+1)
			h2 := th.hash(cv >> 16)
			if uint32(cv>>8) == load32(src, s-repeat+1) {
				base := s + 1
				for i := base - repeat; i > 0 && base > nextEmit && src[i-1] == src[base-1]; i-- {
					base--
				}
				if d+base-nextEmit+litMax >= dstLimit {
					return 0, false
				}
				d += emitLiteral(dst[d:], src[nextEmit:base])
				s += 5
				s += matchAt(src, s, s-repeat)
				d += emitRepeatT5(dst[d:], s-base)
				nextEmit = s
				continue
			}
			if uint32(cv) == load32(src, candidate) {
				ps, at = p0, s
				break
			}
			candidate = max(int(table[h2]), minPos)
			if uint32(cv>>8) == load32(src, candidate2) {
				table[h2] = uint32(s + 2)
				candidate = candidate2
				if keys&keyS1 != 0 {
					ps = pt.t[h1]
				}
				at = s + 1
				s++
				break
			}
			table[h2] = uint32(s + 2)
			if uint32(cv>>16) == load32(src, candidate) {
				if keys&keyS2 != 0 {
					ps = pt.t[h2]
				}
				at = s + 2
				s += 2
				break
			}
			if dt != nil {
				if candidate = int(dt[ch.hash(cv)]); uint32(cv) == load32(src, candidate) {
					ps, at = p0, s
					break
				}
				cv1 := load64(src, s+1)
				if candidate = int(dt[ch.hash(cv1)]); uint32(cv1) == load32(src, candidate) {
					if keys&keyS1 != 0 {
						ps = pt.t[h1]
					}
					at = s + 1
					s++
					break
				}
			}
			if keys&keyMiss != 0 {
				if e, l := pt.at(src, s, cv, p0); l > entryCost(s-nextEmit, e) {
					ent, eLen = e, l
					break
				}
			}
			s = nextS
		}

		if eLen == 0 {
			for candidate > 0 && s > nextEmit && src[candidate-1] == src[s-1] {
				candidate--
				s--
			}
			if d >= dstLimit {
				return 0, false
			}
			base := s
			offset := base - candidate
			s += 4 + matchAt(src, s+4, candidate+4)
			length, ll := s-base, base-nextEmit
			if at != base && keys&keyStart != 0 {
				ps, at = pt.t[th.at(src, base)], base
			}
			if at == base {
				if e, l := pt.at(src, base, load64(src, base), ps); l > 0 && l-entryCost(ll, e) > length-phraseCopyCost(ll, offset, length) {
					ent, eLen, s = e, l, base
				}
			}
			if eLen == 0 {
				repeat = offset
				switch {
				case ll == 0:
					d += emitCopy(dst[d:], offset, length)
				case ll <= maxCopy3Lits && offset >= minCopy2Offset:
					if offset > maxCopy2Offset {
						d += emitCopyLits3(dst[d:], src[nextEmit:base], offset, length)
					} else {
						d += emitCopyLits2T5(dst[d:], src[nextEmit:base], offset, length)
					}
				default:
					if d+ll+litMax >= dstLimit {
						return 0, false
					}
					d += emitLiteral(dst[d:], src[nextEmit:base])
					d += emitCopy(dst[d:], offset, length)
				}
			}
		}
		if eLen > 0 {
			if d+s-nextEmit+litMax >= dstLimit {
				return 0, false
			}
			d += emitEntry(dst[d:], src[nextEmit:s], ent)
			s += eLen
			ents = true
			sink.entry(ent)
		}
		nextEmit = s

		for {
			if s >= sLimit {
				goto emitRemainder
			}
			if d >= dstLimit {
				return 0, false
			}
			x := load64(src, s-2)
			cv := load64(src, s)
			h1 := th.hash(cv)
			candidate = int(table[h1])
			var p1 uint64
			if keys&(keyS0|keyPostMiss) != 0 {
				p1 = pt.t[h1]
			}
			table[th.hash(x)] = uint32(s - 2)
			table[h1] = uint32(s)
			base := s
			s++
			hit := candidate > base-maxCopy3Offset && uint32(cv) == load32(src, candidate)
			if !hit && dt != nil {
				candidate = int(dt[ch.hash(cv)])
				hit = uint32(cv) == load32(src, candidate)
			}
			if !hit {
				if keys&keyPostMiss != 0 {
					if e, l := pt.at(src, base, cv, p1); l > entryCost(0, e) {
						if d+litMax >= dstLimit {
							return 0, false
						}
						d += emitEntry(dst[d:], nil, e)
						s = base + l
						ents = true
						sink.entry(e)
						nextEmit = s
						continue
					}
				}
				break
			}
			offset := base - candidate
			s = base + 4 + matchAt(src, base+4, candidate+4)
			if keys&keyS0 != 0 {
				if e, l := pt.at(src, base, cv, p1); l > 0 && l-entryCost(0, e) > s-base-phraseCopyCost(0, offset, s-base) {
					if d+litMax >= dstLimit {
						return 0, false
					}
					d += emitEntry(dst[d:], nil, e)
					s = base + l
					ents = true
					sink.entry(e)
					nextEmit = s
					continue
				}
			}
			repeat = offset
			d += emitCopy(dst[d:], offset, s-base)
			nextEmit = s
		}
	}

emitRemainder:
	if nextEmit < len(src) {
		if d+len(src)-nextEmit+litMax >= dstLimit {
			return 0, false
		}
		d += emitLiteral(dst[d:], src[nextEmit:])
	}
	return d, ents
}

// encodeBetterGo5 encodes the block after the content in buf at LevelBalanced as a block of type 5 with the Go encoder,
// and reports whether it has entries. sink, if set, gets its entries and copies.
func (d *Dict) encodeBetterGo5(dst, buf []byte, sink *dictSink) (m int, ents bool) {
	keys := phraseKeys[LevelBalanced+1]
	m = d.dict5Run(LevelBalanced, buf, func(l, s []uint32, c *dict5Class, dt, dts []uint32) (r int) {
		ptL, ptS := d.phrases.keyTab(c.hash, c.bits[0]), d.phrases.keyTab(4, c.bits[1])
		r, ents = encodeBetterBlockDict5(dst, buf, l, s, dt, dts, c, len(d.content), d.repeat, ptL, ptS, keys, sink)
		return r
	})
	return m, ents
}

// encodeBetterBlockDict5 encodes a block of type 5 at LevelBalanced with class c and the long and short tables
// of the block: with setup B, they are cleared and dt and dts hold the positions of the content, with setup A,
// they hold them and dt and dts are nil. It looks for entries in ptL and ptS, keyed as the long and the short table,
// where keys says: by default, a match that starts where the search found it is checked against the slots of
// the hashes there. An entry replaces a match where it gains more, as phraseCopyCost counts. With the default keys,
// it encodes exactly as encodeBetterBlockDictB5Asm1K to 64K and encodeBetterBlockDictA5Asm64K to 8M.
// It reports whether the block has entries. sink, if set, gets its entries and copies.
func encodeBetterBlockDict5(dst, src []byte, lTable, sTable, dt, dts []uint32, c *dict5Class, s0, r0 int, ptL, ptS *phraseTab, keys uint8, sink *dictSink) (d int, ents bool) {
	// The repeat is checked at s+1, for 4 bytes.
	const repeatMask = 0xffffffff << 8
	lh, sh := newDictHasher(c.hash, c.bits[0]), newDictHasher(4, c.bits[1])
	ch, chs := dictBHasher(dt, dictBLong), dictBHasher(dts, dictBShort)
	skipLog, litMax, maxSkip := c.skipLog&31, int(c.lits), int(c.maxSkip)
	if maxSkip == 0 {
		maxSkip = MaxBlockSize
	}
	sLimit := len(src) - int(c.in)
	n := len(src) - s0
	dstLimit := n - int(c.out) - n>>5
	nextEmit, s, repeat := s0, max(s0, 1), r0
	for {
		candidate, nextS, atL, atS, ent, eLen := 0, 0, -1, -1, 0, 0
		var pL, pS uint64
		for {
			nextS = s + min((s-nextEmit)>>skipLog+1, maxSkip)
			if nextS >= sLimit {
				goto emitRemainder
			}
			// The assembly of blocks over 2 MiB replaces candidates that a copy can't reach by the furthest it can.
			minPos := s - maxCopy3Offset + 2
			cv := load64(src, s)
			hl, hs := lh.hash(cv), sh.hash(cv)
			candidate = max(int(lTable[hl]), minPos)
			candidateS := max(int(sTable[hs]), minPos)
			if keys&keyLong != 0 {
				pL = ptL.t[hl]
			}
			if keys&(keyS0|keyMiss) != 0 {
				pS = ptS.t[hs]
			}
			lTable[hl], sTable[hs] = uint32(s), uint32(s)
			longVal := load64(src, candidate)
			if longVal == cv {
				atL, atS = s, s
				break
			}
			if (load64(src, s-repeat)^cv)&repeatMask == 0 {
				base := s + 1
				for i := base - repeat; i > 0 && base > nextEmit && src[i-1] == src[base-1]; i-- {
					base--
				}
				if d+base-nextEmit+litMax >= dstLimit {
					return 0, false
				}
				d += emitLiteral(dst[d:], src[nextEmit:base])
				s += 5
				s += matchAt(src, s, s-repeat)
				d += emitRepeatT5(dst[d:], s-base)
				sink.copy(base-s0, s-base, repeat, true)
				nextEmit = s
				if s >= sLimit {
					goto emitRemainder
				}
				for i0, i1 := base+1, s-2; i0 < i1; i0, i1 = i0+2, i1-2 {
					lTable[lh.at(src, i0)] = uint32(i0)
					sTable[sh.at(src, i0+1)] = uint32(i0 + 1)
					lTable[lh.at(src, i1)] = uint32(i1)
					sTable[sh.at(src, i1+1)] = uint32(i1 + 1)
				}
				continue
			}
			if uint32(longVal) == uint32(cv) {
				atL, atS = s, s
				break
			}
			if dt != nil {
				if candidate = int(dt[ch.hash(cv)]); uint32(cv) == load32(src, candidate) {
					atL, atS = s, s
					break
				}
			}
			if uint32(cv) == load32(src, candidateS) {
				// A long match at s+1 goes first.
				h := lh.hash(cv >> 8)
				candidate = max(int(lTable[h]), minPos)
				lTable[h] = uint32(s + 1)
				if uint32(cv>>8) == load32(src, candidate) {
					if keys&keyLong != 0 {
						pL, atL = ptL.t[h], s+1
					}
					s++
					break
				}
				candidate = candidateS
				atL, atS = s, s
				break
			}
			if dts != nil {
				if candidate = int(dts[chs.hash(cv)]); uint32(cv) == load32(src, candidate) {
					atL, atS = s, s
					break
				}
			}
			if keys&keyMiss != 0 {
				ll := s - nextEmit
				if e, l := ptL.at(src, s, cv, pL); l > entryCost(ll, e) {
					ent, eLen = e, l
				}
				if e, l := ptS.at(src, s, cv, pS); l > entryCost(ll, e) && (eLen == 0 || l-entryCost(ll, e) > eLen-entryCost(ll, ent)) {
					ent, eLen = e, l
				}
				if eLen > 0 {
					break
				}
			}
			s = nextS
		}

		base := s
		if eLen == 0 {
			for candidate > 0 && s > nextEmit && src[candidate-1] == src[s-1] {
				candidate--
				s--
			}
			if d+s-nextEmit+litMax >= dstLimit {
				return 0, false
			}
			base = s
			length := 4 + matchAt(src, s+4, candidate+4)
			offset := base - candidate
			// A match of 4 bytes at a copy3 offset saves nothing, unless it is a repeat.
			if length == 4 && offset > maxCopy2Offset && offset != repeat {
				s = nextS + 1
				continue
			}
			ll := base - nextEmit
			// The long slot first, then the short one if its entry gains more.
			gain := 0
			cvb := load64(src, base)
			if atL == base {
				if e, l := ptL.at(src, base, cvb, pL); l > 0 {
					ent, eLen, gain = e, l, l-entryCost(ll, e)
				}
			}
			if atS != base && keys&keyStart != 0 {
				pS, atS = ptS.t[sh.hash(cvb)], base
			}
			if atS == base {
				if e, l := ptS.at(src, base, cvb, pS); l > 0 && (eLen == 0 || l-entryCost(ll, e) > gain) {
					ent, eLen, gain = e, l, l-entryCost(ll, e)
				}
			}
			if eLen > 0 && gain <= length-phraseCopyCost(ll, offset, length) {
				eLen = 0
			}
			if eLen == 0 {
				repeat = offset
				s = base + length
				switch {
				case ll == 0:
					d += emitCopy(dst[d:], offset, length)
				case offset < minCopy2Offset || ll > maxCopy2Lits || offset > maxCopy2Offset && ll > maxCopy3Lits:
					d += emitLiteral(dst[d:], src[nextEmit:base])
					d += emitCopy(dst[d:], offset, length)
				case offset > maxCopy2Offset:
					d += emitCopyLits3(dst[d:], src[nextEmit:base], offset, length)
				default:
					d += emitCopyLits2T5(dst[d:], src[nextEmit:base], offset, length)
				}
				sink.copy(base-s0, length, offset, false)
			}
		}
		if eLen > 0 {
			if d+base-nextEmit+litMax >= dstLimit {
				return 0, false
			}
			d += emitEntry(dst[d:], src[nextEmit:base], ent)
			s = base + eLen
			ents = true
			sink.entry(ent)
		}
		nextEmit = s
		if s >= sLimit {
			goto emitRemainder
		}
		if d >= dstLimit {
			return 0, false
		}
		// The two ends of the match or entry, then every other position from base+2 and from the middle in the long table.
		i0, i1 := base+1, s-2
		x0, x1 := load64(src, i0), load64(src, i1)
		lTable[lh.hash(x0)] = uint32(i0)
		lTable[lh.hash(x1)] = uint32(i1)
		sTable[sh.hash(x0>>8)] = uint32(i0 + 1)
		sTable[sh.hash(x1>>8)] = uint32(i1 + 1)
		for i0, i2 := i0+1, (i0+i1+1)>>1; i2 < i1-1; i0, i2 = i0+2, i2+2 {
			lTable[lh.at(src, i0)] = uint32(i0)
			lTable[lh.at(src, i2)] = uint32(i2)
		}
	}

emitRemainder:
	if d+len(src)-nextEmit+litMax >= dstLimit {
		return 0, false
	}
	d += emitLiteral(dst[d:], src[nextEmit:])
	return d, ents
}

// simdEntryMatchMax is the longest match that an entry can replace (simdEntryWins): an entry of dictMaxEntry bytes
// against a match at an offset of 23 bits, as blocks have. The parsers check no entries against longer matches,
// which are many in data that repeats much. _generate/gen-simd-enc.go has it too.
const simdEntryMatchMax = 68

// simdEntryWins reports whether entry idx of n bytes saves more than a match of length bytes at offset in a SIMD block,
// or at the repeat offset if rep. Both take a token. An entry takes the raw bits of its number, and a new offset
// a symbol of about 7 bits and its raw bits. A match over 32 bytes takes an escape of about 8 bits.
func simdEntryWins(idx, n, offset, length int, rep bool) bool {
	m := 0
	if !rep {
		m = 7 + max(bits.Len(uint(offset))-4, 0)
	}
	if length > simdMaxLen {
		m += 8
	}
	return 8*n-bits.Len(uint(idx+1))+1 > 8*length-m
}

// putEntryLits adds the literals src[from:base], then an operation that copies entry idx of n bytes.
func (e *simdEncoder) putEntryLits(src []byte, from, base, idx, n int) {
	if e.fastOK && base-from <= simdMaxLong && len(src)-from >= simdMaxLen {
		e.putLits(src, from, base-from)
		if e.putEntry(e.putLL(base-from), idx, n) {
			e.endChunk()
		}
		return
	}
	e.emitEntryLits(src[from:base], idx, n)
}

// parsePhrases parses src, which starts with the content of e.dict, at LevelSuperFastSIMD, LevelFastestSIMD or
// LevelBalancedSIMD, k simdAsmFast, simdAsmBlock or simdAsmBetter, with the parsers that take entries where e.keys says:
// in assembly if asm and e.keys are the default keys of the level.
// The parsers have the tables of those that parse and parseDict take without a phrase book, and parse as those where
// they find no entries: setup B, the classes of up to 64 KiB of content and block, or those of larger blocks.
func (e *simdEncoder) parsePhrases(src []byte, level, k int, asm bool) {
	asm = asm && (k == simdAsmFast && e.keys == simdSuperFastKeys || k == simdAsmBlock && e.keys == simdFastKeys ||
		k == simdAsmBetter && e.keys == simdBetterKeys)
	setup := dictSetupFor(level, len(src)-e.pos)
	if e.pos > 0 && setup == dictSetupB {
		e.parseDictB(src, k, asm)
		return
	}
	if e.pos == 0 {
		// Without content, src has no padding, which setup F reads past it to restore the tables. Setup A clears them.
		setup = dictSetupA
	}
	if len(src) <= 64<<10 {
		k += simdAsmFast64K
	}
	c := dictSIMDClasses[0][k]
	if asm {
		c = dictSIMDClasses[1][k]
	}
	e.dict.dictRun(c, setup, src, e.pos, func(w *dictWork) int {
		if asm {
			e.runAsm(src, k, w.b)
			return 0
		}
		p := e.dict.phrases
		switch k {
		case simdAsmFast:
			simdFastPhrases(e, src, w.u32[0], p.keyTab(8, 13))
		case simdAsmFast64K:
			simdFastPhrases(e, src, w.u16[0], p.keyTab(8, 13))
		case simdAsmBlock:
			simdBlockPhrases(e, src, w.u32[0], nil, &simdBlockA, p.keyTab(6, 15))
		case simdAsmBlock64K:
			simdBlockPhrases(e, src, w.u16[0], nil, &simdBlockA64K, p.keyTab(6, 14))
		case simdAsmBetter:
			simdBetterPhrases(e, src, w.u32[0], w.u32[1], nil, nil, &simdBetterA, p.keyTab(7, 17), p.keyTab(4, 14))
		default:
			simdBetterPhrases(e, src, w.u16[0], w.u16[1], nil, nil, &simdBetterA64K, p.keyTab(7, 16), p.keyTab(4, 13))
		}
		return 0
	})
}

// The classes of the Go parsers of blocks of type 4 with setup A, as dictBClass: those of encodeBlockGo,
// encodeBlockGo64K, encodeBlockBetterGo and encodeBlockBetterGo64K.
var (
	simdBlockA     = dictBClass{[2]uint8{15}, 6, 6, 4}
	simdBlockA64K  = dictBClass{[2]uint8{14}, 6, 6, 4}
	simdBetterA    = dictBClass{[2]uint8{17, 14}, 7, 7, 1}
	simdBetterA64K = dictBClass{[2]uint8{16, 13}, 7, 7, 1}
)

// simdFastPhrases is encodeFastBlockGo, or encodeFastBlockGo64K, for blocks of type 4 at LevelSuperFastSIMD:
// it also takes entries of pt, keyed as table, where e.keys says.
func simdFastPhrases[T uint16 | uint32](e *simdEncoder, src []byte, table []T, pt *phraseTab) {
	const (
		tableBits = 13
		skipLog   = 5
	)
	table = table[:1<<tableBits]
	keys := e.keys
	sLimit := len(src) - inputMargin
	nextEmit, s, repeat := e.pos, max(e.pos, 1), e.rep
	cv := load64(src, s)
	for {
		candidate, at, ent, eLen := 0, -1, 0, 0
		var ps uint64
		for {
			nextS := s + (s-nextEmit)>>skipLog + 5
			if nextS > sLimit {
				goto emitRemainder
			}
			hash0 := hash8(cv, tableBits)
			cv1 := load64(src, s+1)
			hash1 := hash8(cv1, tableBits)
			candidate = int(table[hash0])
			candidate2 := int(table[hash1])
			var p0 uint64
			if keys&(keyS0|keyMiss) != 0 {
				p0 = pt.t[hash0]
			}
			table[hash0] = T(s)
			table[hash1] = T(s + 1)
			cv2 := load64(src, s+2)
			hash2 := hash8(cv2, tableBits)

			const checkRep = 1
			if uint32(cv1) == load32(src, s-repeat+checkRep) {
				base := s + checkRep
				for i := base - repeat; base > nextEmit && i > 0 && load8(src, i-1) == load8(src, base-1); {
					i--
					base--
				}
				candidate := s - repeat + 4 + checkRep
				s += 4 + checkRep
				for s <= sLimit {
					if diff := load64(src, s) ^ load64(src, candidate); diff != 0 {
						s += bits.TrailingZeros64(diff) >> 3
						break
					}
					s += 8
					candidate += 8
				}
				if s-base < e.minRep {
					// The match stays literals (EncoderMinMatch), and the search resumes after it.
					repeat = e.rep
					if s >= sLimit {
						goto emitRemainder
					}
					cv = load64(src, s)
					continue
				}
				if e.fast(src, nextEmit, base, s, repeat) {
					e.putLits(src, nextEmit, base-nextEmit)
					if e.putMatch(1|e.putLL(base-nextEmit), repeat, s-base) {
						e.endChunk()
					}
				} else {
					e.emitRepeatLits(src[nextEmit:base], s-base)
					repeat = e.rep
				}
				nextEmit = s
				if s >= sLimit {
					goto emitRemainder
				}
				cv = load64(src, s)
				continue
			}

			if cv == load64(src, candidate) {
				ps, at = p0, s
				break
			}
			candidate = int(table[hash2])
			if cv1 == load64(src, candidate2) {
				table[hash2] = T(s + 2)
				candidate = candidate2
				if keys&keyS1 != 0 {
					ps = pt.t[hash1]
				}
				at = s + 1
				s++
				break
			}
			table[hash2] = T(s + 2)
			if cv2 == load64(src, candidate) {
				if keys&keyS2 != 0 {
					ps = pt.t[hash2]
				}
				at = s + 2
				s += 2
				break
			}
			if keys&keyMiss != 0 {
				if i, l := pt.at(src, s, cv, p0); l > entryCost(s-nextEmit, i) {
					ent, eLen = i, l
					break
				}
			}
			cv = load64(src, nextS)
			s = nextS
		}

		if eLen == 0 && s-candidate > e.backRef {
			// The search has put s up to 2 positions on in the table, which would match themselves.
			s += 3
			if s >= sLimit {
				goto emitRemainder
			}
			cv = load64(src, s)
			continue
		}
		if eLen == 0 {
			base := s
			offset := base - candidate
			s += 8
			candidate += 8
			for s <= len(src)-8 {
				if diff := load64(src, s) ^ load64(src, candidate); diff != 0 {
					s += bits.TrailingZeros64(diff) >> 3
					break
				}
				s += 8
				candidate += 8
			}
			if at != base && keys&keyStart != 0 {
				ps, at = pt.t[hash8(load64(src, base), tableBits)], base
			}
			if at == base && s-base <= simdEntryMatchMax {
				if i, l := pt.at(src, base, load64(src, base), ps); l > 0 && simdEntryWins(i, l, offset, s-base, false) {
					ent, eLen, s = i, l, base
				}
			}
			if eLen == 0 {
				repeat = offset
				if s-base < e.minMatch {
					// The match stays literals (EncoderMinMatch), and the search resumes after it.
					repeat = e.rep
					if s >= sLimit {
						goto emitRemainder
					}
					cv = load64(src, s)
					continue
				}
				if e.fast(src, nextEmit, base, s, repeat) {
					e.putBits(e.putOffset(repeat))
					e.putLits(src, nextEmit, base-nextEmit)
					if e.putMatch(e.putLL(base-nextEmit), repeat, s-base) {
						e.endChunk()
					}
				} else {
					e.emitCopyLits(src[nextEmit:base], repeat, s-base)
					repeat = e.rep
				}
			}
		}
		if eLen > 0 {
			e.putEntryLits(src, nextEmit, s, ent, eLen)
			s += eLen
		}
		for {
			nextEmit = s
			if s >= sLimit {
				goto emitRemainder
			}
			x := load64(src, s-2)
			m2Hash := hash8(x, tableBits)
			x = load64(src, s)
			currHash := hash8(x, tableBits)
			candidate = int(table[currHash])
			var p1 uint64
			if keys&(keyS0|keyPostMiss) != 0 {
				p1 = pt.t[currHash]
			}
			table[m2Hash] = T(s - 2)
			table[currHash] = T(s)
			if x != load64(src, candidate) || s-candidate > e.backRef {
				if keys&keyPostMiss != 0 {
					if i, l := pt.at(src, s, x, p1); l > entryCost(0, i) {
						e.putEntryLits(src, s, s, i, l)
						s += l
						continue
					}
				}
				cv = load64(src, s+1)
				s++
				break
			}
			offset := s - candidate
			base := s
			s += 8
			candidate += 8
			for s <= len(src)-8 {
				if diff := load64(src, s) ^ load64(src, candidate); diff != 0 {
					s += bits.TrailingZeros64(diff) >> 3
					break
				}
				s += 8
				candidate += 8
			}
			if keys&keyS0 != 0 && s-base <= simdEntryMatchMax {
				if i, l := pt.at(src, base, x, p1); l > 0 && simdEntryWins(i, l, offset, s-base, false) {
					e.putEntryLits(src, base, base, i, l)
					s = base + l
					continue
				}
			}
			repeat = offset
			if s-base < e.minMatch {
				// The match stays literals (EncoderMinMatch), and the search resumes after it.
				repeat = e.rep
				if s >= sLimit {
					goto emitRemainder
				}
				cv = load64(src, s)
				break
			}
			if e.oneOp(repeat, s-base) {
				e.putBits(e.putOffset(repeat))
				if e.putMatch(0, repeat, s-base) {
					e.endChunk()
				}
			} else {
				e.emitCopy(repeat, s-base)
				repeat = e.rep
			}
		}
	}

emitRemainder:
	if nextEmit < len(src) {
		e.emitLiterals(src[nextEmit:])
	}
}

// simdBlockPhrases is encodeBlockGo, encodeBlockGo64K or encodeBlockGoB for blocks of type 4 at LevelFastestSIMD,
// with class c and table, and with setup B dt, the long content table: it also takes entries of pt, keyed as table,
// where e.keys says.
func simdBlockPhrases[T uint16 | uint32](e *simdEncoder, src []byte, table []T, dt []uint32, c *dictBClass, pt *phraseTab) {
	th, ch := newDictHasher(c.hash, c.bits[0]), dictBHasher(dt, dictBLong)
	skipLog, inc := c.skipLog&63, int(c.inc)
	keys := e.keys
	sLimit := len(src) - inputMargin
	nextEmit, s, repeat := e.pos, max(e.pos, 1), e.rep
	cv := load64(src, s)
	for {
		candidate, at, ent, eLen := 0, -1, 0, 0
		var ps uint64
		for {
			nextS := s + (s-nextEmit)>>skipLog + inc
			if nextS > sLimit {
				goto emitRemainder
			}
			hash0 := th.hash(cv)
			hash1 := th.hash(cv >> 8)
			candidate = int(table[hash0])
			candidate2 := int(table[hash1])
			var p0 uint64
			if keys&(keyS0|keyMiss) != 0 {
				p0 = pt.t[hash0]
			}
			table[hash0] = T(s)
			table[hash1] = T(s + 1)
			hash2 := th.hash(cv >> 16)

			const checkRep = 1
			if uint32(cv>>(checkRep*8)) == load32(src, s-repeat+checkRep) {
				base := s + checkRep
				for i := base - repeat; base > nextEmit && i > 0 && load8(src, i-1) == load8(src, base-1); {
					i--
					base--
				}
				candidate := s - repeat + 4 + checkRep
				s += 4 + checkRep
				for s <= sLimit {
					if diff := load64(src, s) ^ load64(src, candidate); diff != 0 {
						s += bits.TrailingZeros64(diff) >> 3
						break
					}
					s += 8
					candidate += 8
				}
				if s-base < e.minRep {
					// The match stays literals (EncoderMinMatch), and the search resumes after it.
					repeat = e.rep
					if s >= sLimit {
						goto emitRemainder
					}
					cv = load64(src, s)
					continue
				}
				if e.fast(src, nextEmit, base, s, repeat) {
					e.putLits(src, nextEmit, base-nextEmit)
					if e.putMatch(1|e.putLL(base-nextEmit), repeat, s-base) {
						e.endChunk()
					}
				} else {
					e.emitRepeatLits(src[nextEmit:base], s-base)
					repeat = e.rep
				}
				nextEmit = s
				if s >= sLimit {
					goto emitRemainder
				}
				cv = load64(src, s)
				continue
			}

			if uint32(cv) == load32(src, candidate) {
				ps, at = p0, s
				break
			}
			candidate = int(table[hash2])
			if uint32(cv>>8) == load32(src, candidate2) {
				table[hash2] = T(s + 2)
				candidate = candidate2
				if keys&keyS1 != 0 {
					ps = pt.t[hash1]
				}
				at = s + 1
				s++
				break
			}
			table[hash2] = T(s + 2)
			if uint32(cv>>16) == load32(src, candidate) {
				if keys&keyS2 != 0 {
					ps = pt.t[hash2]
				}
				at = s + 2
				s += 2
				break
			}
			if dt != nil {
				if candidate = int(dt[ch.hash(cv)]); uint32(cv) == load32(src, candidate) {
					ps, at = p0, s
					break
				}
				x := load64(src, s+1)
				if candidate = int(dt[ch.hash(x)]); uint32(x) == load32(src, candidate) {
					if keys&keyS1 != 0 {
						ps = pt.t[hash1]
					}
					at = s + 1
					s++
					break
				}
			}
			if keys&keyMiss != 0 {
				if i, l := pt.at(src, s, cv, p0); l > entryCost(s-nextEmit, i) {
					ent, eLen = i, l
					break
				}
			}
			cv = load64(src, nextS)
			s = nextS
		}

		if eLen == 0 && s-candidate > e.backRef {
			// The search has put s up to 2 positions on in the table, which would match themselves.
			s += 3
			if s >= sLimit {
				goto emitRemainder
			}
			cv = load64(src, s)
			continue
		}
		if eLen == 0 {
			for candidate > 0 && s > nextEmit && load8(src, candidate-1) == load8(src, s-1) {
				candidate--
				s--
			}
			base := s
			offset := base - candidate
			s += 4
			candidate += 4
			for s <= len(src)-8 {
				if diff := load64(src, s) ^ load64(src, candidate); diff != 0 {
					s += bits.TrailingZeros64(diff) >> 3
					break
				}
				s += 8
				candidate += 8
			}
			if at != base && keys&keyStart != 0 {
				ps, at = pt.t[th.at(src, base)], base
			}
			if at == base && s-base <= simdEntryMatchMax {
				if i, l := pt.at(src, base, load64(src, base), ps); l > 0 && simdEntryWins(i, l, offset, s-base, false) {
					ent, eLen, s = i, l, base
				}
			}
			if eLen == 0 {
				repeat = offset
				if s-base < e.minMatch {
					// The match stays literals (EncoderMinMatch), and the search resumes after it.
					repeat = e.rep
					if s >= sLimit {
						goto emitRemainder
					}
					cv = load64(src, s)
					continue
				}
				if e.fast(src, nextEmit, base, s, repeat) {
					e.putBits(e.putOffset(repeat))
					e.putLits(src, nextEmit, base-nextEmit)
					if e.putMatch(e.putLL(base-nextEmit), repeat, s-base) {
						e.endChunk()
					}
				} else {
					e.emitCopyLits(src[nextEmit:base], repeat, s-base)
					repeat = e.rep
				}
			}
		}
		if eLen > 0 {
			e.putEntryLits(src, nextEmit, s, ent, eLen)
			s += eLen
		}
		for {
			nextEmit = s
			if s >= sLimit {
				goto emitRemainder
			}
			x := load64(src, s-2)
			m2Hash := th.hash(x)
			x = x >> 16
			currHash := th.hash(x)
			candidate = int(table[currHash])
			var p1 uint64
			if keys&(keyS0|keyPostMiss) != 0 {
				p1 = pt.t[currHash]
			}
			table[m2Hash] = T(s - 2)
			table[currHash] = T(s)
			hit := uint32(x) == load32(src, candidate)
			if !hit && dt != nil {
				candidate = int(dt[ch.at(src, s)])
				hit = uint32(x) == load32(src, candidate)
			}
			hit = hit && s-candidate <= e.backRef
			if !hit {
				if keys&keyPostMiss != 0 {
					if i, l := pt.at(src, s, load64(src, s), p1); l > entryCost(0, i) {
						e.putEntryLits(src, s, s, i, l)
						s += l
						continue
					}
				}
				cv = load64(src, s+1)
				s++
				break
			}
			base := s
			offset := s - candidate
			s += 4
			candidate += 4
			for s <= len(src)-8 {
				if diff := load64(src, s) ^ load64(src, candidate); diff != 0 {
					s += bits.TrailingZeros64(diff) >> 3
					break
				}
				s += 8
				candidate += 8
			}
			if keys&keyS0 != 0 && s-base <= simdEntryMatchMax {
				if i, l := pt.at(src, base, load64(src, base), p1); l > 0 && simdEntryWins(i, l, offset, s-base, false) {
					e.putEntryLits(src, base, base, i, l)
					s = base + l
					continue
				}
			}
			repeat = offset
			if s-base < e.minMatch {
				// The match stays literals (EncoderMinMatch), and the search resumes after it.
				repeat = e.rep
				if s >= sLimit {
					goto emitRemainder
				}
				cv = load64(src, s)
				break
			}
			if e.oneOp(repeat, s-base) {
				e.putBits(e.putOffset(repeat))
				if e.putMatch(0, repeat, s-base) {
					e.endChunk()
				}
			} else {
				e.emitCopy(repeat, s-base)
				repeat = e.rep
			}
		}
	}

emitRemainder:
	if nextEmit < len(src) {
		e.emitLiterals(src[nextEmit:])
	}
}

// simdBetterPhrases is encodeBlockBetterGo, encodeBlockBetterGo64K or encodeBlockBetterGoB for blocks of type 4
// at LevelBalancedSIMD, with class c and the long and short tables, and with setup B dt and dts, the content tables:
// it also takes entries of ptL and ptS, keyed as the long and the short table, where e.keys says.
func simdBetterPhrases[T uint16 | uint32](e *simdEncoder, src []byte, lTable, sTable []T, dt, dts []uint32, c *dictBClass, ptL, ptS *phraseTab) {
	lh, sh := newDictHasher(c.hash, c.bits[0]), newDictHasher(4, c.bits[1])
	ch, chs := dictBHasher(dt, dictBLong), dictBHasher(dts, dictBShort)
	keys := e.keys
	sLimit := len(src) - inputMargin
	nextEmit, s, repeat := e.pos, max(e.pos, 1), e.rep
	cv := load64(src, s)

	maxOff := e.betterMaxOff(len(src) - e.pos)
	for {
		candidateL := 0
		nextS := 0
		base, offset, length, rep := 0, 0, 0, false
		atL, atS, ent, eLen := -1, -1, 0, 0
		var pL, pS uint64
		for {
			nextS = s + min(100, (s-nextEmit)>>7+1)
			if nextS > sLimit {
				goto emitRemainder
			}
			hashL, hashS := lh.hash(cv), sh.hash(cv)
			candidateL = int(lTable[hashL])
			candidateS := int(sTable[hashS])
			if keys&keyLong != 0 {
				pL = ptL.t[hashL]
			}
			if keys&(keyS0|keyMiss) != 0 {
				pS = ptS.t[hashS]
			}
			lTable[hashL] = T(s)
			sTable[hashS] = T(s)

			valLong := load64(src, candidateL)
			valShort := load64(src, candidateS)
			if cv == valLong {
				atL, atS = s, s
				break
			}

			const checkRep = 1
			const wantRepeatBytes = 4
			const repeatMask = ((1 << (wantRepeatBytes * 8)) - 1) << (8 * checkRep)
			if cv&repeatMask == load64(src, s-repeat)&repeatMask {
				base = s + checkRep
				for i := base - repeat; base > nextEmit && i > 0 && load8(src, i-1) == load8(src, base-1); {
					i--
					base--
				}
				offset, length, rep = repeat, matchAt(src, base, base-repeat), true
				break
			}

			if uint32(cv) == uint32(valLong) {
				atL, atS = s, s
				break
			}
			if dt != nil {
				if candidateL = int(dt[ch.hash(cv)]); uint32(cv) == load32(src, candidateL) {
					atL, atS = s, s
					break
				}
			}
			if uint32(cv) == uint32(valShort) {
				hashL = lh.hash(cv >> 8)
				candidateL = int(lTable[hashL])
				lTable[hashL] = T(s + 1)
				if uint32(cv>>8) == load32(src, candidateL) {
					if keys&keyLong != 0 {
						pL = ptL.t[hashL]
					}
					atL = s + 1
					s++
					break
				}
				candidateL = candidateS
				atL, atS = s, s
				break
			}
			if dts != nil {
				if candidateL = int(dts[chs.hash(cv)]); uint32(cv) == load32(src, candidateL) {
					atL, atS = s, s
					break
				}
			}
			if keys&keyMiss != 0 {
				// The entry that saves the most, the long one on a tie, if it gains after the literals.
				v := 0
				if i, l := ptL.at(src, s, cv, pL); l > 0 {
					ent, eLen, v = i, l, 8*l-bits.Len(uint(i+1))
				}
				if i, l := ptS.at(src, s, cv, pS); l > 0 && (eLen == 0 || 8*l-bits.Len(uint(i+1)) > v) {
					ent, eLen = i, l
				}
				if eLen > entryCost(s-nextEmit, ent) {
					base = s
					break
				}
				eLen = 0
			}
			cv = load64(src, nextS)
			s = nextS
		}

		if eLen == 0 && !rep {
			for candidateL > 0 && s > nextEmit && load8(src, candidateL-1) == load8(src, s-1) {
				candidateL--
				s--
			}
			base = s
			offset = base - candidateL
			length = matchAt(src, base, candidateL)
		}
		if eLen == 0 && length <= simdEntryMatchMax {
			// The long slot first, then the short one if its entry saves more.
			cvb, v := load64(src, base), 0
			if atL == base {
				if i, l := ptL.at(src, base, cvb, pL); l > 0 {
					ent, eLen, v = i, l, 8*l-bits.Len(uint(i+1))
				}
			}
			if atS != base && keys&keyStart != 0 {
				pS, atS = ptS.t[sh.hash(cvb)], base
			}
			if atS == base {
				if i, l := ptS.at(src, base, cvb, pS); l > 0 && (eLen == 0 || 8*l-bits.Len(uint(i+1)) > v) {
					ent, eLen = i, l
				}
			}
			if eLen > 0 && !simdEntryWins(ent, eLen, offset, length, rep) {
				eLen = 0
			}
		}
		if eLen > 0 {
			e.putEntryLits(src, nextEmit, base, ent, eLen)
			s = base + eLen
			rep = false
		} else {
			// Bail if the match is equal or worse to the encoding.
			if !rep && length <= 5 && offset > maxOff[length&1] && repeat != offset {
				s = nextS + 1
				if s >= sLimit {
					goto emitRemainder
				}
				cv = load64(src, s)
				continue
			}
			// A match of simdMaxLen+1 bytes needs an escape, so leave its last byte as a literal.
			if length == simdMaxLen+1 {
				length--
			}
			// One branch for the options, which cost about 1% each where checked one by one.
			if e.parseOpts {
				if offset > e.backRef {
					s = nextS + 1
					if s >= sLimit {
						goto emitRemainder
					}
					cv = load64(src, s)
					continue
				}
				if length < e.minMatch && (!rep || length < e.minRep) {
					// The match stays literals (EncoderMinMatch), and the search resumes after it.
					s = base + length
					if s >= sLimit {
						goto emitRemainder
					}
					cv = load64(src, s)
					continue
				}
				if e.opts.nearAlign {
					e.emitNear(src, nextEmit, base, offset, length, rep)
					goto emitted
				}
			}
			if !e.fast(src, nextEmit, base, base+length, offset) {
				if rep {
					e.emitRepeatLits(src[nextEmit:base], length)
				} else {
					e.emitCopyLits(src[nextEmit:base], offset, length)
				}
			} else if rep {
				e.putLits(src, nextEmit, base-nextEmit)
				if e.putMatch(1|e.putLL(base-nextEmit), offset, length) {
					e.endChunk()
				}
			} else {
				e.putBits(e.putOffset(offset))
				e.putLits(src, nextEmit, base-nextEmit)
				if e.putMatch(e.putLL(base-nextEmit), offset, length) {
					e.endChunk()
				}
			}
		emitted:
			repeat = e.rep
			s = base + length
		}
		nextEmit = s
		if s >= sLimit {
			goto emitRemainder
		}

		if rep {
			index0 := base + 1
			index1 := s - 2
			for index0 < index1 {
				cv0 := load64(src, index0)
				cv1 := load64(src, index1)
				lTable[lh.hash(cv0)] = T(index0)
				sTable[sh.hash(cv0>>8)] = T(index0 + 1)
				lTable[lh.hash(cv1)] = T(index1)
				sTable[sh.hash(cv1>>8)] = T(index1 + 1)
				index0 += 2
				index1 -= 2
			}
			cv = load64(src, s)
			continue
		}

		index0 := base + 1
		index1 := s - 2
		cv0 := load64(src, index0)
		cv1 := load64(src, index1)
		lTable[lh.hash(cv0)] = T(index0)
		sTable[sh.hash(cv0>>8)] = T(index0 + 1)
		lTable[lh.hash(cv1)] = T(index1)
		sTable[sh.hash(cv1>>8)] = T(index1 + 1)
		index0 += 1
		index1 -= 1
		cv = load64(src, s)

		index2 := (index0 + index1 + 1) >> 1
		for index2 < index1 {
			lTable[lh.at(src, index0)] = T(index0)
			lTable[lh.at(src, index2)] = T(index2)
			index0 += 2
			index2 += 2
		}
	}

emitRemainder:
	if nextEmit < len(src) {
		e.emitLiterals(src[nextEmit:])
	}
}
