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
	// phraseMinEntry is the shortest entry the encoders look for. The indexes key entries by their first 4 bytes,
	// and a shorter entry only saves bytes between two other operations.
	phraseMinEntry = 4

	// phraseChainMax is the most entries a walk of phraseChains looks at.
	// Chains are long where many entries share their first 4 bytes, as the keys of JSON do.
	phraseChainMax = 64

	// phraseBucketBits is the most bits of phraseBuckets: 256 KiB of buckets.
	phraseBucketBits = 12

	// phraseGateShift stops the probes of the fast levels in a block when fewer than 1 in 1<<phraseGateShift find an entry,
	// as brotli does with its dictionary. On data that the phrase book doesn't fit, a block probes about 1<<phraseGateShift times.
	phraseGateShift = 7
)

// Places where the fast levels probe for entries.
const (
	// probeSearch probes where the level's own probes find no match.
	probeSearch = 1 << iota
	// probePost probes where an operation ends and the level's own probes find no match.
	probePost
	// probeMatch probes at the start of each match found, and takes the entry if it gains more.
	probeMatch
)

// dictProbes has the places where LevelSuperFast, LevelFastest and LevelBalanced probe for entries, by level+1.
// A level without places writes blocks of type 3, as without a phrase book. It is a variable for measurements.
var dictProbes = [LevelBalanced + 2]uint8{
	LevelFastest + 1:  probeSearch | probeMatch,
	LevelBalanced + 1: probeSearch | probeMatch,
}

// phraseChains is the index of Smallest and Ultra (P2): the entries in chains, one for each hash of their first 4 bytes,
// longest first, then lowest number first, so the first entry that matches is the longest and the cheapest of its length.
// A walk looks at the first phraseChainMax entries of a chain, which the index keeps.
//
// The index holds a chain in two runs of ents, which have the first bytes of their entries: its entries of 8 bytes
// or more by a hash of their first 8 bytes, then its shorter ones. A walk rejects entries without the book, and passes
// over most entries with other first 8 bytes, which make chains long, without a look.
type phraseChains struct {
	// buf is the phrase book with its padding, as in dictPhrases.
	buf []byte
	// bits are those of the hashes of 4 bytes, and long those of the hashes of 8.
	bits, long uint8
	// The entries of 4-7 bytes of the chain of hash h are ents[2*short[h] : 2*short[h+1]], and those of 8 bytes or more
	// whose first 8 hash to h ents[2*heads[h] : 2*heads[h+1]]. Entries number at most 65535.
	short, heads []uint16
	// ents has 2 words for each entry: its first 8 bytes, or as many as it has, then its offset in buf, its length
	// in bits 24-31, its number in bits 32-47, in bits 48-55 the shift that drops the bytes past the entry from a compare
	// of 8, as phraseBuckets, and bit 63 set if it has more than 8 bytes.
	ents []uint64
}

func newPhraseChains(p *dictPhrases) *phraseChains {
	type ent struct {
		h     uint32
		i     uint16
		l     uint8
		first uint64
	}
	var order []ent
	buf := p.buf[:cap(p.buf)]
	for i := range p.count {
		if e := p.dir[i]; e>>24 >= phraseMinEntry {
			l := uint8(e >> 24)
			sh := 64 - 8*min(l, 8)
			order = append(order, ent{i: uint16(i), l: l, first: load64(buf, int(e&(1<<24-1))) << sh >> sh})
		}
	}
	byHash := func(x, y ent) int {
		switch {
		case x.h != y.h:
			return int(x.h) - int(y.h)
		case x.l != y.l:
			return int(y.l) - int(x.l)
		}
		return int(x.i) - int(y.i)
	}
	b := uint8(min(16, max(8, bits.Len(uint(len(order)))+1)))
	for k := range order {
		order[k].h = hash4(order[k].first, b)
	}
	slices.SortFunc(order, byHash)
	var short, long []ent
	for k, o := range order {
		switch {
		case k >= phraseChainMax && order[k-phraseChainMax].h == o.h:
			// No walk gets this far into its chain.
		case o.l < 8:
			short = append(short, o)
		default:
			long = append(long, o)
		}
	}
	bl := uint8(min(16, max(8, bits.Len(uint(len(long)))+1)))
	for k := range long {
		long[k].h = hash8(long[k].first, bl)
	}
	slices.SortFunc(long, byHash)
	c := &phraseChains{buf: buf, bits: b, long: bl, short: make([]uint16, 1<<b+1), heads: make([]uint16, 1<<bl+1),
		ents: make([]uint64, 0, 2*(len(short)+len(long)))}
	for _, r := range [2]struct {
		head []uint16
		ents []ent
	}{{c.heads, long}, {c.short, short}} {
		r.head[0] = uint16(len(c.ents) / 2)
		for _, o := range r.ents {
			e := p.dir[o.i]
			m := uint64(e) | uint64(o.i)<<32 | uint64(64-8*min(o.l, 8))<<48
			if o.l > 8 {
				m |= 1 << 63
			}
			c.ents = append(c.ents, o.first, m)
			r.head[o.h+1] = uint16(len(c.ents) / 2)
		}
		// Hashes without entries start where the run before them ends.
		for h := range len(r.head) - 1 {
			r.head[h+1] = max(r.head[h+1], r.head[h])
		}
	}
	return c
}

// chains returns the runs of the chain of the entries that may be at the 8 bytes cv: the long entries, then the short.
func (c *phraseChains) chains(cv uint64) (long, short []uint64) {
	h, s := hash8(cv, c.long), hash4(cv, c.bits)
	return c.ents[2*int(c.heads[h]) : 2*int(c.heads[h+1])], c.ents[2*int(c.short[s]) : 2*int(c.short[s+1])]
}

// at reports whether entry m of a chain, with first bytes first, is at src[p:], whose 8 bytes are cv.
// src has 8 bytes to read at p.
func (c *phraseChains) at(src []byte, p int, cv, first, m uint64) bool {
	return (cv^first)<<(m>>48&63) == 0 && (int64(m) >= 0 || c.rest(src, p, m))
}

// rest reports whether the bytes after the first 8 of entry m of a chain, of more than 8, are at src[p+8:].
func (c *phraseChains) rest(src []byte, p int, m uint64) bool {
	n := int(m >> 24 & 0xff)
	return p+n <= len(src) && phraseEq8(src, p, c.buf, int(m&(1<<24-1)), n)
}

// longest returns the number and length of the longest entry at src[p:], of the lowest number of its length,
// or a length of 0. src has 8 bytes to read at p.
func (c *phraseChains) longest(src []byte, p int) (idx, n int) {
	cv := load64(src, p)
	long, short := c.chains(cv)
	for _, ch := range [2][]uint64{long, short} {
		for k := 0; k < len(ch); k += 2 {
			if m := ch[k+1]; c.at(src, p, cv, ch[k], m) {
				return int(m >> 32 & 0xffff), int(m >> 24 & 0xff)
			}
		}
	}
	return 0, 0
}

// phraseBuckets is the index of the fast levels (P1): a bucket of one cache line for each hash of 4 bytes,
// with the first entries that hash there by number, so the most used.
type phraseBuckets struct {
	buf  []byte
	bits uint8
	// b has the buckets, of phraseSlots slots of 2 words, which the assembly encoders read too:
	// the first 8 bytes of the entry, or as many as it has, then its dir (as in dictPhrases.dir, 0 for an empty slot),
	// its number in bits 32-47, and in bits 48-55 the shift that drops the bytes past the entry from a compare of 8.
	// The filter f follows the buckets.
	b []uint64
	// f has a bit for each hash of 4 bytes of phraseFilterBits more bits than the buckets, set if an entry in the bucket
	// has that hash. Many probes find no entry, and a clear bit spares them the bucket, which is rarely in the L1 cache.
	f []uint64
}

const (
	// phraseSlots is the number of slots of a bucket of phraseBuckets.
	phraseSlots = 4
	// phraseFilterBits is the number of bits that the filter of phraseBuckets hashes more than its buckets.
	// It takes 1/32 of their size.
	phraseFilterBits = 4
)

func newPhraseBuckets(p *dictPhrases) *phraseBuckets {
	n := 0
	for i := range p.count {
		if p.dir[i]>>24 >= phraseMinEntry {
			n++
		}
	}
	b := uint8(min(phraseBucketBits, max(4, bits.Len(uint(n))-1)))
	nb := 2 * phraseSlots << b
	x := &phraseBuckets{buf: p.buf[:cap(p.buf)], bits: b, b: make([]uint64, nb+1<<(b+phraseFilterBits)/64)}
	x.f = x.b[nb:]
	for i := range p.count {
		e := p.dir[i]
		l := int(e >> 24)
		if l < phraseMinEntry {
			continue
		}
		sh := uint64(64 - 8*min(l, 8))
		first := load64(x.buf, int(e&(1<<24-1))) << sh >> sh
		h := hash4(first, b+phraseFilterBits)
		bk := x.b[2*phraseSlots*int(h>>phraseFilterBits):][:2*phraseSlots]
		for j := 0; j < len(bk); j += 2 {
			if bk[j+1] == 0 {
				bk[j], bk[j+1] = first, uint64(e)|uint64(i)<<32|sh<<48
				x.f[h>>6] |= 1 << (h & 63)
				break
			}
		}
	}
	return x
}

// find returns the number and length of the entry at src[s:] that gains the most after ll literals, or a length of 0.
// cv has the 8 bytes at s.
func (x *phraseBuckets) find(src []byte, s int, cv uint64, ll int) (idx, n int) {
	h := hash4(cv, x.bits+phraseFilterBits)
	if x.f[h>>6]>>(h&63)&1 == 0 {
		return 0, 0
	}
	bk := (*[2 * phraseSlots]uint64)(x.b[2*phraseSlots*int(h>>phraseFilterBits):])
	// The slots whose first bytes match, without a branch for each, as which match is hard to predict.
	// An empty slot matches only 8 zero bytes, as an entry of no bytes, which gains nothing.
	var match uint64
	for i := range phraseSlots {
		d := (cv ^ bk[2*i]) << (bk[2*i+1] >> 48 & 63)
		match |= ((d|-d)>>63 ^ 1) << i
	}
	gain := 0
	for ; match != 0; match &= match - 1 {
		m := bk[2*bits.TrailingZeros64(match)+1]
		l := int(m >> 24 & 0xff)
		if l > 8 && (s+l > len(src) || !phraseEq8(src, s, x.buf, int(m&(1<<24-1)), l)) {
			continue
		}
		if g := l - entryCost(ll, int(m>>32&0xffff)); g > gain {
			idx, n, gain = int(m>>32&0xffff), l, g
		}
	}
	return idx, n
}

// phraseEq reports whether the n >= 4 bytes at src[s:] are those at buf[off:].
// Both have 8 bytes to read there, also when n is less.
func phraseEq(src []byte, s int, buf []byte, off, n int) bool {
	if n < 8 {
		return (load64(src, s)^load64(buf, off))<<(64-8*n) == 0
	}
	for k := 0; k < n-8; k += 8 {
		if load64(src, s+k) != load64(buf, off+k) {
			return false
		}
	}
	return load64(src, s+n-8) == load64(buf, off+n-8)
}

// phraseEq8 is phraseEq for n > 8 bytes whose first 8 are known to be equal.
func phraseEq8(src []byte, s int, buf []byte, off, n int) bool {
	for k := 8; k < n-8; k += 8 {
		if load64(src, s+k) != load64(buf, off+k) {
			return false
		}
	}
	return load64(src, s+n-8) == load64(buf, off+n-8)
}

// phraseGate counts the probes of a block and the entries they find, see phraseGateShift.
type phraseGate struct{ lookups, hits int }

func (g *phraseGate) open() bool { return g.hits >= g.lookups>>phraseGateShift }

// wants reports whether to probe where the level's own probes found no match: probes has probeSearch,
// or probePost and post, which tells that an operation ends there.
func (g *phraseGate) wants(probes uint8, post bool) bool {
	return (probes&probeSearch != 0 || probes&probePost != 0 && post) && g.open()
}

// find is x.find, counted.
func (g *phraseGate) find(x *phraseBuckets, src []byte, s int, cv uint64, ll int) (idx, n int) {
	g.lookups++
	idx, n = x.find(src, s, cv, ll)
	if n > 0 {
		g.hits++
	}
	return idx, n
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

// usesPhrases reports whether blocks of level look for entries of the phrase book of d.
func (d *Dict) usesPhrases(level int) bool {
	return d.phrases != nil && (level > LevelBalanced || dictProbes[level+1] != 0)
}

// encodePhrases encodes the block after the content in buf at LevelSuperFast, LevelFastest or LevelBalanced
// as a block of type 5, and reports whether it has entries: with setup B where the level has it, else as encodePhrasesGo.
// sink, if set, gets what the encoder does (see dictSink).
func (d *Dict) encodePhrases(dst, buf []byte, level int, sink *dictSink) (int, bool) {
	if level != LevelSuperFast && dictSetupFor(level, len(buf)-len(d.content)) == dictSetupB {
		if level == LevelFastest {
			return d.encodeBlockB5(dst, buf, sink)
		}
		return d.encodeBetterB5(dst, buf, sink)
	}
	return d.encodePhrasesGo(dst, buf, level, sink)
}

// encodePhrasesGo encodes the block after the content in buf at LevelSuperFast, LevelFastest or LevelBalanced
// as a block of type 5, and reports whether it has entries.
// It takes the Go encoders and their tables, also in builds with assembly: the assembly encoders don't take entries yet.
func (d *Dict) encodePhrasesGo(dst, buf []byte, level int, sink *dictSink) (m int, ents bool) {
	s0, r0 := len(d.content), d.repeat
	ph, probes := d.phrases.bucketIndex(), dictProbes[level+1]
	c := dictBetterGo
	switch level {
	case LevelSuperFast:
		c = dictFastGo
	case LevelFastest:
		c = dictBlockGo
	}
	m = d.dictRun(c, dictSetupFor(level, len(buf)-s0), buf, s0, func(w *dictWork) (n int) {
		switch level {
		case LevelSuperFast:
			n, ents = encodeFastBlockPhrases(dst, buf, (*[1 << 13]uint32)(w.u32[0]), s0, r0, ph, probes, sink)
		case LevelFastest:
			n, ents = encodeBlockPhrases(dst, buf, (*[1 << 15]uint32)(w.u32[0]), s0, r0, ph, probes, sink)
		default:
			n, ents = encodeBetterBlockPhrases(dst, buf, (*[1 << 17]uint32)(w.u32[0]), (*[1 << 14]uint32)(w.u32[1]), s0, r0, ph, probes, sink)
		}
		return n
	})
	return m, ents
}

// encodeFastBlockPhrases is encodeFastBlockGo for blocks of type 5: it also takes entries of ph,
// where probes says to look for them. It reports whether the block has entries, which sink, if set, gets.
func encodeFastBlockPhrases(dst, src []byte, table *[1 << 13]uint32, s0, r0 int, ph *phraseBuckets, probes uint8, sink *dictSink) (d int, ents bool) {
	const (
		tableBits = 13
		skipLog   = 5
	)
	sLimit := len(src) - inputMargin
	n := len(src) - s0
	dstLimit := n - n>>3 - 6
	nextEmit := s0
	s := max(s0, 1)
	cv := load64(src, s)
	repeat := r0
	var g phraseGate
	for {
		candidate, ent, eLen := 0, 0, 0
		for {
			nextS := s + (s-nextEmit)>>skipLog + 5
			if nextS > sLimit {
				goto emitRemainder
			}
			minSrcPos := s - maxCopy3Offset
			hash0 := hash8(cv, tableBits)
			cv1 := load64(src, s+1)
			hash1 := hash8(cv1, tableBits)
			candidate = int(table[hash0])
			candidate2 := int(table[hash1])
			table[hash0] = uint32(s)
			table[hash1] = uint32(s + 1)
			cv2 := load64(src, s+2)
			hash2 := hash8(cv2, tableBits)

			const checkRep = 1
			if uint32(cv1) == load32(src, s-repeat+checkRep) {
				base := s + checkRep
				for i := base - repeat; base > nextEmit && i > 0 && src[i-1] == src[base-1]; {
					i--
					base--
				}
				if d+(base-nextEmit) > dstLimit {
					return 0, false
				}
				d += emitLiteral(dst[d:], src[nextEmit:base])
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
				d += emitRepeatT5(dst[d:], s-base)
				nextEmit = s
				if s >= sLimit {
					goto emitRemainder
				}
				cv = load64(src, s)
				continue
			}
			if candidate >= minSrcPos && cv == load64(src, candidate) {
				break
			}
			candidate = int(table[hash2])
			if candidate2 > minSrcPos && cv1 == load64(src, candidate2) {
				table[hash2] = uint32(s + 2)
				candidate = candidate2
				s++
				break
			}
			table[hash2] = uint32(s + 2)
			if candidate >= minSrcPos+2 && cv2 == load64(src, candidate) {
				s += 2
				break
			}
			if g.wants(probes, s == nextEmit) {
				if ent, eLen = g.find(ph, src, s, cv, s-nextEmit); eLen > 0 {
					break
				}
			}
			cv = load64(src, nextS)
			s = nextS
		}

		if eLen == 0 {
			// An 8-byte match.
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
			length, ll := s-base, base-nextEmit
			if probes&probeMatch != 0 && g.open() {
				if e, l := g.find(ph, src, base, load64(src, base), ll); l > 0 && l-entryCost(ll, e) > length-phraseCopyCost(ll, offset, length) {
					ent, eLen, s = e, l, base
				}
			}
			if eLen == 0 {
				switch {
				case ll == 0:
					d += emitCopy(dst[d:], offset, length)
				case ll > maxCopy3Lits || offset < minCopy2Offset:
					if d+ll > dstLimit {
						return 0, false
					}
					d += emitLiteral(dst[d:], src[nextEmit:base])
					d += emitCopy(dst[d:], offset, length)
				case offset <= maxCopy2Offset:
					d += emitCopyLits2T5(dst[d:], src[nextEmit:base], offset, length)
				default:
					d += emitCopyLits3(dst[d:], src[nextEmit:base], offset, length)
				}
				repeat = offset
			}
		}
		if eLen > 0 {
			if d+(s-nextEmit) > dstLimit {
				return 0, false
			}
			d += emitEntry(dst[d:], src[nextEmit:s], ent)
			s += eLen
			ents = true
			sink.entry(ent)
		}

		for {
			nextEmit = s
			if s >= sLimit {
				goto emitRemainder
			}
			x := load64(src, s-2)
			if d > dstLimit {
				return 0, false
			}
			m2Hash := hash8(x, tableBits)
			x = load64(src, s)
			currHash := hash8(x, tableBits)
			candidate = int(table[currHash])
			table[m2Hash] = uint32(s - 2)
			table[currHash] = uint32(s)
			if s-candidate > maxCopy3Offset || x != load64(src, candidate) {
				if g.wants(probes, true) {
					if e, l := g.find(ph, src, s, x, 0); l > 0 {
						d += emitEntry(dst[d:], nil, e)
						s += l
						ents = true
						sink.entry(e)
						continue
					}
				}
				cv = load64(src, s+1)
				s++
				break
			}
			base := s
			offset := s - candidate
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
			if probes&probeMatch != 0 && g.open() {
				if e, l := g.find(ph, src, base, x, 0); l > 0 && l-entryCost(0, e) > s-base-emitCopySize(offset, s-base) {
					d += emitEntry(dst[d:], nil, e)
					s = base + l
					ents = true
					sink.entry(e)
					continue
				}
			}
			d += emitCopy(dst[d:], offset, s-base)
			repeat = offset
		}
	}

emitRemainder:
	if nextEmit < len(src) {
		if d+len(src)-nextEmit > dstLimit {
			return 0, false
		}
		d += emitLiteral(dst[d:], src[nextEmit:])
	}
	return d, ents
}

// encodeBlockPhrases is encodeBlockGo for blocks of type 5: it also takes entries of ph,
// where probes says to look for them. It reports whether the block has entries, which sink, if set, gets.
func encodeBlockPhrases(dst, src []byte, table *[1 << 15]uint32, s0, r0 int, ph *phraseBuckets, probes uint8, sink *dictSink) (d int, ents bool) {
	const (
		tableBits = 15
		skipLog   = 6
	)
	sLimit := len(src) - inputMargin
	n := len(src) - s0
	dstLimit := n - n>>5 - 6
	nextEmit := s0
	s := max(s0, 1)
	cv := load64(src, s)
	repeat := r0
	var g phraseGate
	for {
		candidate, ent, eLen := 0, 0, 0
		for {
			nextS := s + (s-nextEmit)>>skipLog + 4
			if nextS > sLimit {
				goto emitRemainder
			}
			minSrcPos := s - maxCopy3Offset
			hash0 := hash6(cv, tableBits)
			hash1 := hash6(cv>>8, tableBits)
			candidate = int(table[hash0])
			candidate2 := int(table[hash1])
			table[hash0] = uint32(s)
			table[hash1] = uint32(s + 1)
			hash2 := hash6(cv>>16, tableBits)

			const checkRep = 1
			if uint32(cv>>(checkRep*8)) == load32(src, s-repeat+checkRep) {
				base := s + checkRep
				for i := base - repeat; base > nextEmit && i > 0 && src[i-1] == src[base-1]; {
					i--
					base--
				}
				if d+(base-nextEmit) > dstLimit {
					return 0, false
				}
				d += emitLiteral(dst[d:], src[nextEmit:base])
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
				d += emitRepeatT5(dst[d:], s-base)
				nextEmit = s
				if s >= sLimit {
					goto emitRemainder
				}
				cv = load64(src, s)
				continue
			}
			if candidate >= minSrcPos && uint32(cv) == load32(src, candidate) {
				break
			}
			candidate = int(table[hash2])
			if candidate2 > minSrcPos && uint32(cv>>8) == load32(src, candidate2) {
				table[hash2] = uint32(s + 2)
				candidate = candidate2
				s++
				break
			}
			table[hash2] = uint32(s + 2)
			if candidate >= minSrcPos+2 && uint32(cv>>16) == load32(src, candidate) {
				s += 2
				break
			}
			if g.wants(probes, s == nextEmit) {
				if ent, eLen = g.find(ph, src, s, cv, s-nextEmit); eLen > 0 {
					break
				}
			}
			cv = load64(src, nextS)
			s = nextS
		}

		if eLen == 0 {
			for candidate > 0 && s > nextEmit && src[candidate-1] == src[s-1] {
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
			length, ll := s-base, base-nextEmit
			if probes&probeMatch != 0 && g.open() {
				if e, l := g.find(ph, src, base, load64(src, base), ll); l > 0 && l-entryCost(ll, e) > length-phraseCopyCost(ll, offset, length) {
					ent, eLen, s = e, l, base
				}
			}
			if eLen == 0 {
				switch {
				case ll == 0:
					d += emitCopy(dst[d:], offset, length)
				case ll > maxCopy3Lits || offset < minCopy2Offset:
					if d+ll > dstLimit {
						return 0, false
					}
					d += emitLiteral(dst[d:], src[nextEmit:base])
					d += emitCopy(dst[d:], offset, length)
				case offset <= maxCopy2Offset:
					d += emitCopyLits2T5(dst[d:], src[nextEmit:base], offset, length)
				default:
					d += emitCopyLits3(dst[d:], src[nextEmit:base], offset, length)
				}
				repeat = offset
			}
		}
		if eLen > 0 {
			if d+(s-nextEmit) > dstLimit {
				return 0, false
			}
			d += emitEntry(dst[d:], src[nextEmit:s], ent)
			s += eLen
			ents = true
			sink.entry(ent)
		}

		for {
			nextEmit = s
			if s >= sLimit {
				goto emitRemainder
			}
			x := load64(src, s-2)
			if d > dstLimit {
				return 0, false
			}
			m2Hash := hash6(x, tableBits)
			x = x >> 16
			currHash := hash6(x, tableBits)
			candidate = int(table[currHash])
			table[m2Hash] = uint32(s - 2)
			table[currHash] = uint32(s)
			if s-candidate > maxCopy3Offset || uint32(x) != load32(src, candidate) {
				if g.wants(probes, true) {
					if e, l := g.find(ph, src, s, load64(src, s), 0); l > 0 {
						d += emitEntry(dst[d:], nil, e)
						s += l
						ents = true
						sink.entry(e)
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
			if probes&probeMatch != 0 && g.open() {
				if e, l := g.find(ph, src, base, load64(src, base), 0); l > 0 && l-entryCost(0, e) > s-base-emitCopySize(offset, s-base) {
					d += emitEntry(dst[d:], nil, e)
					s = base + l
					ents = true
					sink.entry(e)
					continue
				}
			}
			d += emitCopy(dst[d:], offset, s-base)
			repeat = offset
		}
	}

emitRemainder:
	if nextEmit < len(src) {
		if d+len(src)-nextEmit > dstLimit {
			return 0, false
		}
		d += emitLiteral(dst[d:], src[nextEmit:])
	}
	return d, ents
}

// encodeBetterBlockPhrases is encodeBlockBetterGo for blocks of type 5: it also takes entries of ph,
// where probes says to look for them. It reports whether the block has entries. sink, if set, gets its entries
// and copies.
func encodeBetterBlockPhrases(dst, src []byte, lTable *[1 << 17]uint32, sTable *[1 << 14]uint32, s0, r0 int, ph *phraseBuckets, probes uint8, sink *dictSink) (d int, ents bool) {
	const (
		lTableBits = 17
		sTableBits = 14
	)
	sLimit := len(src) - inputMargin
	n := len(src) - s0
	dstLimit := n - n>>5 - 6
	nextEmit := s0
	s := max(s0, 1)
	cv := load64(src, s)
	repeat := r0
	var g phraseGate
	for {
		candidateL, nextS, ent, eLen := 0, 0, 0, 0
		for {
			nextS = s + min(100, (s-nextEmit)>>7+1)
			if nextS > sLimit {
				goto emitRemainder
			}
			minSrcPos := s - maxCopy3Offset + 1
			hashL := hash7(cv, lTableBits)
			hashS := hash4(cv, sTableBits)
			candidateL = int(lTable[hashL])
			candidateS := int(sTable[hashS])
			lTable[hashL] = uint32(s)
			sTable[hashS] = uint32(s)

			valLong := load64(src, candidateL)
			valShort := load64(src, candidateS)
			if candidateL > minSrcPos && cv == valLong {
				break
			}

			const checkRep = 1
			const wantRepeatBytes = 4
			const repeatMask = ((1 << (wantRepeatBytes * 8)) - 1) << (8 * checkRep)
			if repeat > 0 && cv&repeatMask == load64(src, s-repeat)&repeatMask {
				base := s + checkRep
				for i := base - repeat; base > nextEmit && i > 0 && src[i-1] == src[base-1]; {
					i--
					base--
				}
				if d+(base-nextEmit) > dstLimit {
					return 0, false
				}
				d += emitLiteral(dst[d:], src[nextEmit:base])
				candidate := s - repeat + wantRepeatBytes + checkRep
				s += wantRepeatBytes + checkRep
				for s < len(src) {
					if len(src)-s < 8 {
						if src[s] == src[candidate] {
							s++
							candidate++
							continue
						}
						break
					}
					if diff := load64(src, s) ^ load64(src, candidate); diff != 0 {
						s += bits.TrailingZeros64(diff) >> 3
						break
					}
					s += 8
					candidate += 8
				}
				d += emitRepeatT5(dst[d:], s-base)
				sink.copy(base-s0, s-base, repeat, true)
				nextEmit = s
				if s >= sLimit {
					goto emitRemainder
				}
				index0 := base + 1
				index1 := s - 2
				for index0 < index1 {
					cv0 := load64(src, index0)
					cv1 := load64(src, index1)
					lTable[hash7(cv0, lTableBits)] = uint32(index0)
					sTable[hash4(cv0>>8, sTableBits)] = uint32(index0 + 1)
					lTable[hash7(cv1, lTableBits)] = uint32(index1)
					sTable[hash4(cv1>>8, sTableBits)] = uint32(index1 + 1)
					index0 += 2
					index1 -= 2
				}
				cv = load64(src, s)
				continue
			}

			if candidateL >= minSrcPos && uint32(cv) == uint32(valLong) {
				break
			}
			if candidateS >= minSrcPos && uint32(cv) == uint32(valShort) {
				hashL = hash7(cv>>8, lTableBits)
				candidateL = int(lTable[hashL])
				lTable[hashL] = uint32(s + 1)
				if candidateL > minSrcPos && uint32(cv>>8) == load32(src, candidateL) {
					s++
					break
				}
				candidateL = candidateS
				break
			}
			if g.wants(probes, s == nextEmit) {
				if ent, eLen = g.find(ph, src, s, cv, s-nextEmit); eLen > 0 {
					break
				}
			}
			cv = load64(src, nextS)
			s = nextS
		}

		base := s
		if eLen == 0 {
			for candidateL > 0 && s > nextEmit && src[candidateL-1] == src[s-1] {
				candidateL--
				s--
			}
			if d+(s-nextEmit) > dstLimit {
				return 0, false
			}
			base = s
			offset := base - candidateL
			s += 4
			candidateL += 4
			for s < len(src) {
				if len(src)-s < 8 {
					if src[s] == src[candidateL] {
						s++
						candidateL++
						continue
					}
					break
				}
				if diff := load64(src, s) ^ load64(src, candidateL); diff != 0 {
					s += bits.TrailingZeros64(diff) >> 3
					break
				}
				s += 8
				candidateL += 8
			}
			length, ll := s-base, base-nextEmit
			// Bail if the match is equal or worse to the encoding.
			if offset > 65535 && length <= 4 && repeat != offset {
				s = nextS + 1
				if s >= sLimit {
					goto emitRemainder
				}
				cv = load64(src, s)
				continue
			}
			if probes&probeMatch != 0 && g.open() {
				if e, l := g.find(ph, src, base, load64(src, base), ll); l > 0 && l-entryCost(ll, e) > length-phraseCopyCost(ll, offset, length) {
					ent, eLen = e, l
				}
			}
			if eLen == 0 {
				lits := src[nextEmit:base]
				switch {
				case ll == 0:
					d += emitCopy(dst[d:], offset, length)
				case offset <= maxCopy2Offset && (ll > maxCopy2Lits || offset < 64):
					d += emitLiteral(dst[d:], lits)
					d += emitCopy(dst[d:], offset, length)
				case offset <= maxCopy2Offset:
					d += emitCopyLits2T5(dst[d:], lits, offset, length)
				case ll > maxCopy3Lits:
					d += emitLiteral(dst[d:], lits)
					d += emitCopy(dst[d:], offset, length)
				default:
					d += emitCopyLits3(dst[d:], lits, offset, length)
				}
				sink.copy(base-s0, length, offset, false)
				repeat = offset
			}
		}
		if eLen > 0 {
			if d+(base-nextEmit) > dstLimit {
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
		if d > dstLimit {
			return 0, false
		}
		// Index short & long
		index0 := base + 1
		index1 := s - 2
		cv0 := load64(src, index0)
		cv1 := load64(src, index1)
		lTable[hash7(cv0, lTableBits)] = uint32(index0)
		sTable[hash4(cv0>>8, sTableBits)] = uint32(index0 + 1)
		lTable[hash7(cv1, lTableBits)] = uint32(index1)
		sTable[hash4(cv1>>8, sTableBits)] = uint32(index1 + 1)
		index0 += 1
		index1 -= 1
		cv = load64(src, s)

		// Index large values sparsely in between.
		index2 := (index0 + index1 + 1) >> 1
		for index2 < index1 {
			lTable[hash7(load64(src, index0), lTableBits)] = uint32(index0)
			lTable[hash7(load64(src, index2), lTableBits)] = uint32(index2)
			index0 += 2
			index2 += 2
		}
	}

emitRemainder:
	if nextEmit < len(src) {
		if d+len(src)-nextEmit > dstLimit {
			return 0, false
		}
		d += emitLiteral(dst[d:], src[nextEmit:])
	}
	return d, ents
}

// encodeBlockGoB5 encodes the block after the content in buf at LevelFastest with setup B as a block of type 5, in Go.
// sink, if set, gets its entries.
func (d *Dict) encodeBlockGoB5(dst, buf []byte, sink *dictSink) (m int, ents bool) {
	s0 := len(d.content)
	c := dictBClassOf(len(buf) - s0)
	dt, ph := d.dictBContent(dictBLong), d.phrases.bucketIndex()
	m = dictBRun(dictBFastest, c, func(t []uint32) (n int) {
		n, ents = encodeBlockDictB5(dst, buf, t, dt, &dictBClasses[dictBFastest][c], s0, d.repeat, ph, dictProbes[LevelFastest+1], sink)
		return n
	})
	return m, ents
}

// encodeBlockDictB5 is encodeBlockDictB for blocks of type 5: it also takes entries of ph where probes says,
// gated as encodeBlockPhrases does. An entry replaces a match where it gains more, as phraseCopyCost counts.
// It encodes exactly as encodeBlockDictB5Asm1K to 64K with probeSearch|probeMatch, and reports whether the block has entries,
// which sink, if set, gets.
func encodeBlockDictB5(dst, src []byte, table, dt []uint32, c *dictBClass, s0, r0 int, ph *phraseBuckets, probes uint8, sink *dictSink) (d int, ents bool) {
	const (
		margin = 17 // of the input and the output
		litMax = 3  // the largest literal header in blocks of up to 64 KiB
	)
	th, ch := newDictHasher(c.hash, c.bits[0]), dictBHasher(dt, dictBLong)
	skipLog, inc := c.skipLog&31, int(c.inc)
	sLimit := len(src) - margin
	n := len(src) - s0
	dstLimit := n - margin - n>>5
	nextEmit, s, repeat := s0, max(s0, 1), r0
	var g phraseGate
	for {
		candidate, ent, eLen := 0, 0, 0
		for {
			nextS := s + (s-nextEmit)>>skipLog + inc
			if nextS >= sLimit {
				goto emitRemainder
			}
			cv := load64(src, s)
			h0, h1 := th.hash(cv), th.hash(cv>>8)
			candidate = int(table[h0])
			candidate2 := int(table[h1])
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
				break
			}
			candidate = int(table[h2])
			if uint32(cv>>8) == load32(src, candidate2) {
				table[h2] = uint32(s + 2)
				candidate = candidate2
				s++
				break
			}
			table[h2] = uint32(s + 2)
			if uint32(cv>>16) == load32(src, candidate) {
				s += 2
				break
			}
			if candidate = int(dt[ch.hash(cv)]); uint32(cv) == load32(src, candidate) {
				break
			}
			cv1 := load64(src, s+1)
			if candidate = int(dt[ch.hash(cv1)]); uint32(cv1) == load32(src, candidate) {
				s++
				break
			}
			if g.wants(probes, s == nextEmit) {
				if ent, eLen = g.find(ph, src, s, cv, s-nextEmit); eLen > 0 {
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
			if probes&probeMatch != 0 && g.open() {
				if e, l := g.find(ph, src, base, load64(src, base), ll); l > 0 && l-entryCost(ll, e) > length-phraseCopyCost(ll, offset, length) {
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
			table[th.hash(x)] = uint32(s - 2)
			table[h1] = uint32(s)
			base := s
			s++
			if uint32(cv) != load32(src, candidate) {
				if candidate = int(dt[ch.hash(cv)]); uint32(cv) != load32(src, candidate) {
					if probes&probePost != 0 && g.open() {
						if e, l := g.find(ph, src, base, cv, 0); l > 0 {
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
			}
			offset := base - candidate
			s = base + 4 + matchAt(src, base+4, candidate+4)
			if probes&probeMatch != 0 && g.open() {
				if e, l := g.find(ph, src, base, cv, 0); l > 0 && l-entryCost(0, e) > s-base-phraseCopyCost(0, offset, s-base) {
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

// encodeBetterGoB5 encodes the block after the content in buf at LevelBalanced with setup B as a block of type 5, in Go.
// sink, if set, gets its entries and copies.
func (d *Dict) encodeBetterGoB5(dst, buf []byte, sink *dictSink) (m int, ents bool) {
	s0 := len(d.content)
	if len(buf)-s0 <= minNonLiteralBlockSize {
		return 0, false
	}
	c := dictBClassOf(len(buf) - s0)
	dt, dts, ph := d.dictBContent(dictBLong), d.dictBContent(dictBShort), d.phrases.bucketIndex()
	m = dictBRun(dictBBalanced, c, func(t []uint32) (n int) {
		cl := &dictBClasses[dictBBalanced][c]
		l := 1 << cl.bits[0]
		n, ents = encodeBetterBlockDictB5(dst, buf, t[:l], t[l:], dt, dts, cl, s0, d.repeat, ph, dictProbes[LevelBalanced+1], sink)
		return n
	})
	return m, ents
}

// encodeBetterBlockDictB5 is encodeBetterBlockDictB for blocks of type 5: it also takes entries of ph where probes says,
// gated as encodeBetterBlockPhrases does. An entry replaces a match where it gains more, as phraseCopyCost counts.
// It encodes exactly as encodeBetterBlockDictB5Asm1K to 64K with probeSearch|probeMatch, and reports whether the block has entries.
// sink, if set, gets its entries and copies.
func encodeBetterBlockDictB5(dst, src []byte, lTable, sTable, dt, dts []uint32, c *dictBClass, s0, r0 int, ph *phraseBuckets, probes uint8, sink *dictSink) (d int, ents bool) {
	const (
		inputMargin  = 8
		outputMargin = 11
		litMax       = 3 // the largest literal header in blocks of up to 64 KiB
		// The repeat is checked at s+1, for 4 bytes.
		repeatMask = 0xffffffff << 8
	)
	lh, sh := newDictHasher(c.hash, c.bits[0]), newDictHasher(4, c.bits[1])
	ch, chs := dictBHasher(dt, dictBLong), dictBHasher(dts, dictBShort)
	skipLog := c.skipLog & 31
	sLimit := len(src) - inputMargin
	n := len(src) - s0
	dstLimit := n - outputMargin - n>>5
	nextEmit, s, repeat := s0, max(s0, 1), r0
	var g phraseGate
	for {
		candidate, nextS, ent, eLen := 0, 0, 0, 0
		for {
			nextS = s + (s-nextEmit)>>skipLog + 1
			if nextS >= sLimit {
				goto emitRemainder
			}
			cv := load64(src, s)
			hl, hs := lh.hash(cv), sh.hash(cv)
			candidate = int(lTable[hl])
			candidateS := int(sTable[hs])
			lTable[hl], sTable[hs] = uint32(s), uint32(s)
			longVal := load64(src, candidate)
			if longVal == cv {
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
				break
			}
			if candidate = int(dt[ch.hash(cv)]); uint32(cv) == load32(src, candidate) {
				break
			}
			if uint32(cv) == load32(src, candidateS) {
				// A long match at s+1 goes first.
				h := lh.hash(cv >> 8)
				candidate = int(lTable[h])
				lTable[h] = uint32(s + 1)
				if uint32(cv>>8) == load32(src, candidate) {
					s++
					break
				}
				candidate = candidateS
				break
			}
			if candidate = int(dts[chs.hash(cv)]); uint32(cv) == load32(src, candidate) {
				break
			}
			if g.wants(probes, s == nextEmit) {
				if ent, eLen = g.find(ph, src, s, cv, s-nextEmit); eLen > 0 {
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
			if probes&probeMatch != 0 && g.open() {
				if e, l := g.find(ph, src, base, load64(src, base), ll); l > 0 && l-entryCost(ll, e) > length-phraseCopyCost(ll, offset, length) {
					ent, eLen = e, l
				}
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

// simdProbes has the places where LevelFastestSIMD and LevelBalancedSIMD probe for entries, by level-LevelFastestSIMD,
// as dictProbes for the MinLZ levels. A level without places takes no entries. It is a variable for measurements.
var simdProbes = [2]uint8{probeSearch | probeMatch, probeSearch | probeMatch}

// simdEntryMatchMax is the longest match that an entry can replace (simdEntryWins): an entry of dictMaxEntry bytes
// against a match at an offset of 23 bits, as blocks have. probeMatch passes longer matches, which are many in data
// that repeats much, and doesn't count them in the gate. _generate/gen-simd-enc.go has it too.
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
	if e.deltaDiv == 0 && base-from <= simdMaxLong && len(src)-from >= simdMaxLen {
		e.putLits(src, from, base-from)
		if e.putEntry(e.putLL(base-from), idx, n) {
			e.endChunk()
		}
		return
	}
	e.emitEntryLits(src[from:base], idx, n)
}

// parsePhrases parses src, which starts with the content of e.dict, at LevelFastestSIMD or LevelBalancedSIMD,
// k simdAsmBlock or simdAsmBetter, with the parsers that take entries of e.buckets: in assembly if asm,
// where the level probes as the assembly parsers do, as the default simdProbes.
// The parsers have the tables of those that parse and parseDict take without a phrase book, and parse as those where
// they find no entries: setup B, the classes of up to 64 KiB of content and block, or those of larger blocks.
func (e *simdEncoder) parsePhrases(src []byte, level, k int, asm bool) {
	probes := simdProbes[(level&^LevelSIMDDelta)-LevelFastestSIMD]
	asm = asm && probes == probeSearch|probeMatch
	setup := dictSetupFor(level, len(src)-e.pos)
	if e.pos > 0 && setup == dictSetupB {
		e.parseDictB(src, k, asm, probes)
		return
	}
	if len(src) <= 64<<10 {
		k += simdAsmFast64K
	}
	switch {
	case e.pos == 0 && asm:
		e.parseAsm(src, k)
	case e.pos == 0:
		e.parsePhrasesGo(src, k, nil, probes)
	default:
		c := dictSIMDClasses[0][k]
		if asm {
			c = dictSIMDClasses[1][k]
		}
		e.dict.dictRun(c, setup, src, e.pos, func(w *dictWork) int {
			if asm {
				e.runAsm(src, k, w.b)
			} else {
				e.parsePhrasesGo(src, k, w, probes)
			}
			return 0
		})
	}
}

// parsePhrasesGo parses src with the Go parser of parseAsm's k that takes entries of e.buckets where probes says,
// with the tables of w, or new tables if w is nil.
func (e *simdEncoder) parsePhrasesGo(src []byte, k int, w *dictWork, probes uint8) {
	switch k {
	case simdAsmBlock:
		var t *[1 << 15]uint32
		if w != nil {
			t = (*[1 << 15]uint32)(w.u32[0])
		}
		e.encodeBlockGoPhrases(src, t, e.buckets, probes)
	case simdAsmBetter:
		var l *[1 << 17]uint32
		var s *[1 << 14]uint32
		if w != nil {
			l, s = (*[1 << 17]uint32)(w.u32[0]), (*[1 << 14]uint32)(w.u32[1])
		}
		e.encodeBlockBetterGoPhrases(src, l, s, e.buckets, probes)
	case simdAsmBlock64K:
		var t *[1 << 14]uint16
		if w != nil {
			t = (*[1 << 14]uint16)(w.u16[0])
		}
		e.encodeBlockGo64KPhrases(src, t, e.buckets, probes)
	default:
		var l *[1 << 16]uint16
		var s *[1 << 13]uint16
		if w != nil {
			l, s = (*[1 << 16]uint16)(w.u16[0]), (*[1 << 13]uint16)(w.u16[1])
		}
		e.encodeBlockBetterGo64KPhrases(src, l, s, e.buckets, probes)
	}
}

// encodeBlockGoPhrases is encodeBlockGo for blocks of type 4: it also takes entries of pb, where probes says.
func (e *simdEncoder) encodeBlockGoPhrases(src []byte, table *[1 << 15]uint32, pb *phraseBuckets, probes uint8) {
	const (
		tableBits = 15
		skipLog   = 6
	)
	if table == nil {
		table = u32Tables15.get()
		defer u32Tables15.Put(table)
	}
	sLimit := len(src) - inputMargin
	nextEmit, s, repeat := e.pos, max(e.pos, 1), e.rep
	cv := load64(src, s)
	var g phraseGate
	for {
		candidate, ent, eLen := 0, 0, 0
		for {
			nextS := s + (s-nextEmit)>>skipLog + 4
			if nextS > sLimit {
				goto emitRemainder
			}
			hash0 := hash6(cv, tableBits)
			hash1 := hash6(cv>>8, tableBits)
			candidate = int(table[hash0])
			candidate2 := int(table[hash1])
			table[hash0] = uint32(s)
			table[hash1] = uint32(s + 1)
			hash2 := hash6(cv>>16, tableBits)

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
				break
			}
			candidate = int(table[hash2])
			if uint32(cv>>8) == load32(src, candidate2) {
				table[hash2] = uint32(s + 2)
				candidate = candidate2
				s++
				break
			}
			table[hash2] = uint32(s + 2)
			if uint32(cv>>16) == load32(src, candidate) {
				s += 2
				break
			}
			if g.wants(probes, s == nextEmit) {
				if ent, eLen = g.find(pb, src, s, cv, s-nextEmit); eLen > 0 {
					break
				}
			}
			cv = load64(src, nextS)
			s = nextS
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
			if probes&probeMatch != 0 && s-base <= simdEntryMatchMax && g.open() {
				if i, l := g.find(pb, src, base, load64(src, base), base-nextEmit); l > 0 && simdEntryWins(i, l, offset, s-base, false) {
					ent, eLen, s = i, l, base
				}
			}
			if eLen == 0 {
				repeat = offset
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
			m2Hash := hash6(x, tableBits)
			x = x >> 16
			currHash := hash6(x, tableBits)
			candidate = int(table[currHash])
			table[m2Hash] = uint32(s - 2)
			table[currHash] = uint32(s)
			if uint32(x) != load32(src, candidate) {
				if g.wants(probes, true) {
					if i, l := g.find(pb, src, s, load64(src, s), 0); l > 0 {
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
			if probes&probeMatch != 0 && s-base <= simdEntryMatchMax && g.open() {
				if i, l := g.find(pb, src, base, load64(src, base), 0); l > 0 && simdEntryWins(i, l, offset, s-base, false) {
					e.putEntryLits(src, base, base, i, l)
					s = base + l
					continue
				}
			}
			repeat = offset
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

// encodeBlockBetterGoPhrases is encodeBlockBetterGo for blocks of type 4: it also takes entries of pb, where probes says.
func (e *simdEncoder) encodeBlockBetterGoPhrases(src []byte, lTable *[1 << 17]uint32, sTable *[1 << 14]uint32, pb *phraseBuckets, probes uint8) {
	const (
		lTableBits    = 17
		maxLTableSize = 1 << lTableBits
		sTableBits    = 14
	)
	if lTable == nil {
		if t := encLPool.Get(); t != nil {
			lTable = t.(*[maxLTableSize]uint32)
			*lTable = [maxLTableSize]uint32{}
		} else {
			lTable = new([maxLTableSize]uint32)
		}
		defer encLPool.Put(lTable)
		sTable = u32Tables14.get()
		defer u32Tables14.Put(sTable)
	}

	sLimit := len(src) - inputMargin
	nextEmit, s, repeat := e.pos, max(e.pos, 1), e.rep
	cv := load64(src, s)

	maxOff := simdBetterMaxOff(len(src) - e.pos)
	var g phraseGate
	for {
		candidateL := 0
		nextS := 0
		base, offset, length, rep := 0, 0, 0, false
		ent, eLen := 0, 0
		for {
			nextS = s + min(100, (s-nextEmit)>>7+1)
			if nextS > sLimit {
				goto emitRemainder
			}
			hashL := hash7(cv, lTableBits)
			hashS := hash4(cv, sTableBits)
			candidateL = int(lTable[hashL])
			candidateS := int(sTable[hashS])
			lTable[hashL] = uint32(s)
			sTable[hashS] = uint32(s)

			valLong := load64(src, candidateL)
			valShort := load64(src, candidateS)
			if cv == valLong {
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
				break
			}
			if uint32(cv) == uint32(valShort) {
				hashL = hash7(cv>>8, lTableBits)
				candidateL = int(lTable[hashL])
				lTable[hashL] = uint32(s + 1)
				if uint32(cv>>8) == load32(src, candidateL) {
					s++
					break
				}
				candidateL = candidateS
				break
			}
			if g.wants(probes, s == nextEmit) {
				if ent, eLen = g.find(pb, src, s, cv, s-nextEmit); eLen > 0 {
					base = s
					break
				}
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
		if eLen == 0 && probes&probeMatch != 0 && length <= simdEntryMatchMax && g.open() {
			if i, l := g.find(pb, src, base, load64(src, base), base-nextEmit); l > 0 && simdEntryWins(i, l, offset, length, rep) {
				ent, eLen = i, l
			}
		}
		if eLen > 0 {
			e.putEntryLits(src, nextEmit, base, ent, eLen)
			s = base + eLen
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
			repeat = e.rep
			s = base + length
		}
		nextEmit = s
		if s >= sLimit {
			goto emitRemainder
		}

		if rep && eLen == 0 {
			index0 := base + 1
			index1 := s - 2
			for index0 < index1 {
				cv0 := load64(src, index0)
				cv1 := load64(src, index1)
				lTable[hash7(cv0, lTableBits)] = uint32(index0)
				sTable[hash4(cv0>>8, sTableBits)] = uint32(index0 + 1)
				lTable[hash7(cv1, lTableBits)] = uint32(index1)
				sTable[hash4(cv1>>8, sTableBits)] = uint32(index1 + 1)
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
		lTable[hash7(cv0, lTableBits)] = uint32(index0)
		sTable[hash4(cv0>>8, sTableBits)] = uint32(index0 + 1)
		lTable[hash7(cv1, lTableBits)] = uint32(index1)
		sTable[hash4(cv1>>8, sTableBits)] = uint32(index1 + 1)
		index0 += 1
		index1 -= 1
		cv = load64(src, s)

		index2 := (index0 + index1 + 1) >> 1
		for index2 < index1 {
			lTable[hash7(load64(src, index0), lTableBits)] = uint32(index0)
			lTable[hash7(load64(src, index2), lTableBits)] = uint32(index2)
			index0 += 2
			index2 += 2
		}
	}

emitRemainder:
	if nextEmit < len(src) {
		e.emitLiterals(src[nextEmit:])
	}
}

// encodeBlockBetterGoBPhrases is encodeBlockBetterGoB for blocks of type 4: it also takes entries of pb, where probes says.
func (e *simdEncoder) encodeBlockBetterGoBPhrases(src []byte, lTable, sTable, dt, dts []uint32, c *dictBClass, pb *phraseBuckets, probes uint8) {
	lh, sh := newDictHasher(c.hash, c.bits[0]), newDictHasher(4, c.bits[1])
	ch, chs := dictBHasher(dt, dictBLong), dictBHasher(dts, dictBShort)
	sLimit := len(src) - inputMargin
	nextEmit, s, repeat := e.pos, max(e.pos, 1), e.rep
	cv := load64(src, s)

	maxOff := simdBetterMaxOff(len(src) - e.pos)
	var g phraseGate
	for {
		candidateL := 0
		nextS := 0
		base, offset, length, rep := 0, 0, 0, false
		ent, eLen := 0, 0
		for {
			nextS = s + min(100, (s-nextEmit)>>7+1)
			if nextS > sLimit {
				goto emitRemainder
			}
			hashL, hashS := lh.hash(cv), sh.hash(cv)
			candidateL = int(lTable[hashL])
			candidateS := int(sTable[hashS])
			lTable[hashL] = uint32(s)
			sTable[hashS] = uint32(s)

			valLong := load64(src, candidateL)
			valShort := load64(src, candidateS)
			if cv == valLong {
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
				break
			}
			if candidateL = int(dt[ch.hash(cv)]); uint32(cv) == load32(src, candidateL) {
				break
			}
			if uint32(cv) == uint32(valShort) {
				hashL = lh.hash(cv >> 8)
				candidateL = int(lTable[hashL])
				lTable[hashL] = uint32(s + 1)
				if uint32(cv>>8) == load32(src, candidateL) {
					s++
					break
				}
				candidateL = candidateS
				break
			}
			if candidateL = int(dts[chs.hash(cv)]); uint32(cv) == load32(src, candidateL) {
				break
			}
			if g.wants(probes, s == nextEmit) {
				if ent, eLen = g.find(pb, src, s, cv, s-nextEmit); eLen > 0 {
					base = s
					break
				}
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
		if eLen == 0 && probes&probeMatch != 0 && length <= simdEntryMatchMax && g.open() {
			if i, l := g.find(pb, src, base, load64(src, base), base-nextEmit); l > 0 && simdEntryWins(i, l, offset, length, rep) {
				ent, eLen = i, l
			}
		}
		if eLen > 0 {
			e.putEntryLits(src, nextEmit, base, ent, eLen)
			s = base + eLen
		} else {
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
			repeat = e.rep
			s = base + length
		}
		nextEmit = s
		if s >= sLimit {
			goto emitRemainder
		}

		if rep && eLen == 0 {
			index0 := base + 1
			index1 := s - 2
			for index0 < index1 {
				cv0 := load64(src, index0)
				cv1 := load64(src, index1)
				lTable[lh.hash(cv0)] = uint32(index0)
				sTable[sh.hash(cv0>>8)] = uint32(index0 + 1)
				lTable[lh.hash(cv1)] = uint32(index1)
				sTable[sh.hash(cv1>>8)] = uint32(index1 + 1)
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
		lTable[lh.hash(cv0)] = uint32(index0)
		sTable[sh.hash(cv0>>8)] = uint32(index0 + 1)
		lTable[lh.hash(cv1)] = uint32(index1)
		sTable[sh.hash(cv1>>8)] = uint32(index1 + 1)
		index0 += 1
		index1 -= 1
		cv = load64(src, s)

		index2 := (index0 + index1 + 1) >> 1
		for index2 < index1 {
			lTable[lh.at(src, index0)] = uint32(index0)
			lTable[lh.at(src, index2)] = uint32(index2)
			index0 += 2
			index2 += 2
		}
	}

emitRemainder:
	if nextEmit < len(src) {
		e.emitLiterals(src[nextEmit:])
	}
}

// encodeBlockGo64KPhrases is encodeBlockGo64K for blocks of type 4: it also takes entries of pb, where probes says.
func (e *simdEncoder) encodeBlockGo64KPhrases(src []byte, table *[1 << 14]uint16, pb *phraseBuckets, probes uint8) {
	const (
		tableBits = 14
		skipLog   = 6
	)
	if table == nil {
		table = u16Tables14.get()
		defer u16Tables14.Put(table)
	}
	sLimit := len(src) - inputMargin
	nextEmit, s, repeat := e.pos, max(e.pos, 1), e.rep
	cv := load64(src, s)
	var g phraseGate
	for {
		candidate, ent, eLen := 0, 0, 0
		for {
			nextS := s + (s-nextEmit)>>skipLog + 4
			if nextS > sLimit {
				goto emitRemainder
			}
			hash0 := hash6(cv, tableBits)
			hash1 := hash6(cv>>8, tableBits)
			candidate = int(table[hash0])
			candidate2 := int(table[hash1])
			table[hash0] = uint16(s)
			table[hash1] = uint16(s + 1)
			hash2 := hash6(cv>>16, tableBits)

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
				break
			}
			candidate = int(table[hash2])
			if uint32(cv>>8) == load32(src, candidate2) {
				table[hash2] = uint16(s + 2)
				candidate = candidate2
				s++
				break
			}
			table[hash2] = uint16(s + 2)
			if uint32(cv>>16) == load32(src, candidate) {
				s += 2
				break
			}
			if g.wants(probes, s == nextEmit) {
				if ent, eLen = g.find(pb, src, s, cv, s-nextEmit); eLen > 0 {
					break
				}
			}
			cv = load64(src, nextS)
			s = nextS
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
			if probes&probeMatch != 0 && s-base <= simdEntryMatchMax && g.open() {
				if i, l := g.find(pb, src, base, load64(src, base), base-nextEmit); l > 0 && simdEntryWins(i, l, offset, s-base, false) {
					ent, eLen, s = i, l, base
				}
			}
			if eLen == 0 {
				repeat = offset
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
			m2Hash := hash6(x, tableBits)
			x = x >> 16
			currHash := hash6(x, tableBits)
			candidate = int(table[currHash])
			table[m2Hash] = uint16(s - 2)
			table[currHash] = uint16(s)
			if uint32(x) != load32(src, candidate) {
				if g.wants(probes, true) {
					if i, l := g.find(pb, src, s, load64(src, s), 0); l > 0 {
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
			if probes&probeMatch != 0 && s-base <= simdEntryMatchMax && g.open() {
				if i, l := g.find(pb, src, base, load64(src, base), 0); l > 0 && simdEntryWins(i, l, offset, s-base, false) {
					e.putEntryLits(src, base, base, i, l)
					s = base + l
					continue
				}
			}
			repeat = offset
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

// encodeBlockBetterGo64KPhrases is encodeBlockBetterGo64K for blocks of type 4: it also takes entries of pb, where probes says.
func (e *simdEncoder) encodeBlockBetterGo64KPhrases(src []byte, lTable *[1 << 16]uint16, sTable *[1 << 13]uint16, pb *phraseBuckets, probes uint8) {
	const (
		lTableBits    = 16
		maxLTableSize = 1 << lTableBits
		sTableBits    = 13
	)
	if lTable == nil {
		if t := encLPoolSIMD64K.Get(); t != nil {
			lTable = t.(*[maxLTableSize]uint16)
			*lTable = [maxLTableSize]uint16{}
		} else {
			lTable = new([maxLTableSize]uint16)
		}
		defer encLPoolSIMD64K.Put(lTable)
		sTable = u16Tables13.get()
		defer u16Tables13.Put(sTable)
	}

	sLimit := len(src) - inputMargin
	nextEmit, s, repeat := e.pos, max(e.pos, 1), e.rep
	cv := load64(src, s)

	maxOff := simdBetterMaxOff(len(src) - e.pos)
	var g phraseGate
	for {
		candidateL := 0
		nextS := 0
		base, offset, length, rep := 0, 0, 0, false
		ent, eLen := 0, 0
		for {
			nextS = s + min(100, (s-nextEmit)>>7+1)
			if nextS > sLimit {
				goto emitRemainder
			}
			hashL := hash7(cv, lTableBits)
			hashS := hash4(cv, sTableBits)
			candidateL = int(lTable[hashL])
			candidateS := int(sTable[hashS])
			lTable[hashL] = uint16(s)
			sTable[hashS] = uint16(s)

			valLong := load64(src, candidateL)
			valShort := load64(src, candidateS)
			if cv == valLong {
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
				break
			}
			if uint32(cv) == uint32(valShort) {
				hashL = hash7(cv>>8, lTableBits)
				candidateL = int(lTable[hashL])
				lTable[hashL] = uint16(s + 1)
				if uint32(cv>>8) == load32(src, candidateL) {
					s++
					break
				}
				candidateL = candidateS
				break
			}
			if g.wants(probes, s == nextEmit) {
				if ent, eLen = g.find(pb, src, s, cv, s-nextEmit); eLen > 0 {
					base = s
					break
				}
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
		if eLen == 0 && probes&probeMatch != 0 && length <= simdEntryMatchMax && g.open() {
			if i, l := g.find(pb, src, base, load64(src, base), base-nextEmit); l > 0 && simdEntryWins(i, l, offset, length, rep) {
				ent, eLen = i, l
			}
		}
		if eLen > 0 {
			e.putEntryLits(src, nextEmit, base, ent, eLen)
			s = base + eLen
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
			repeat = e.rep
			s = base + length
		}
		nextEmit = s
		if s >= sLimit {
			goto emitRemainder
		}

		if rep && eLen == 0 {
			index0 := base + 1
			index1 := s - 2
			for index0 < index1 {
				cv0 := load64(src, index0)
				cv1 := load64(src, index1)
				lTable[hash7(cv0, lTableBits)] = uint16(index0)
				sTable[hash4(cv0>>8, sTableBits)] = uint16(index0 + 1)
				lTable[hash7(cv1, lTableBits)] = uint16(index1)
				sTable[hash4(cv1>>8, sTableBits)] = uint16(index1 + 1)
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
		lTable[hash7(cv0, lTableBits)] = uint16(index0)
		sTable[hash4(cv0>>8, sTableBits)] = uint16(index0 + 1)
		lTable[hash7(cv1, lTableBits)] = uint16(index1)
		sTable[hash4(cv1>>8, sTableBits)] = uint16(index1 + 1)
		index0 += 1
		index1 -= 1
		cv = load64(src, s)

		index2 := (index0 + index1 + 1) >> 1
		for index2 < index1 {
			lTable[hash7(load64(src, index0), lTableBits)] = uint16(index0)
			lTable[hash7(load64(src, index2), lTableBits)] = uint16(index2)
			index0 += 2
			index2 += 2
		}
	}

emitRemainder:
	if nextEmit < len(src) {
		e.emitLiterals(src[nextEmit:])
	}
}

// encodeBlockGoBPhrases is encodeBlockGoB for blocks of type 4: it also takes entries of pb, where probes says.
func (e *simdEncoder) encodeBlockGoBPhrases(src []byte, table, dt []uint32, c *dictBClass, pb *phraseBuckets, probes uint8) {
	th, ch := newDictHasher(c.hash, c.bits[0]), dictBHasher(dt, dictBLong)
	skipLog, inc := c.skipLog&63, int(c.inc)
	sLimit := len(src) - inputMargin
	nextEmit, s, repeat := e.pos, max(e.pos, 1), e.rep
	cv := load64(src, s)
	var g phraseGate
	for {
		candidate, ent, eLen := 0, 0, 0
		for {
			nextS := s + (s-nextEmit)>>skipLog + inc
			if nextS > sLimit {
				goto emitRemainder
			}
			hash0 := th.hash(cv)
			hash1 := th.hash(cv >> 8)
			candidate = int(table[hash0])
			candidate2 := int(table[hash1])
			table[hash0] = uint32(s)
			table[hash1] = uint32(s + 1)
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
				break
			}
			candidate = int(table[hash2])
			if uint32(cv>>8) == load32(src, candidate2) {
				table[hash2] = uint32(s + 2)
				candidate = candidate2
				s++
				break
			}
			table[hash2] = uint32(s + 2)
			if uint32(cv>>16) == load32(src, candidate) {
				s += 2
				break
			}
			if candidate = int(dt[ch.hash(cv)]); uint32(cv) == load32(src, candidate) {
				break
			}
			x := load64(src, s+1)
			if candidate = int(dt[ch.hash(x)]); uint32(x) == load32(src, candidate) {
				s++
				break
			}
			if g.wants(probes, s == nextEmit) {
				if ent, eLen = g.find(pb, src, s, cv, s-nextEmit); eLen > 0 {
					break
				}
			}
			cv = load64(src, nextS)
			s = nextS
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
			if probes&probeMatch != 0 && s-base <= simdEntryMatchMax && g.open() {
				if i, l := g.find(pb, src, base, load64(src, base), base-nextEmit); l > 0 && simdEntryWins(i, l, offset, s-base, false) {
					ent, eLen, s = i, l, base
				}
			}
			if eLen == 0 {
				repeat = offset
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
			table[m2Hash] = uint32(s - 2)
			table[currHash] = uint32(s)
			if uint32(x) != load32(src, candidate) {
				if candidate = int(dt[ch.at(src, s)]); uint32(x) != load32(src, candidate) {
					if g.wants(probes, true) {
						if i, l := g.find(pb, src, s, load64(src, s), 0); l > 0 {
							e.putEntryLits(src, s, s, i, l)
							s += l
							continue
						}
					}
					cv = load64(src, s+1)
					s++
					break
				}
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
			if probes&probeMatch != 0 && s-base <= simdEntryMatchMax && g.open() {
				if i, l := g.find(pb, src, base, load64(src, base), 0); l > 0 && simdEntryWins(i, l, offset, s-base, false) {
					e.putEntryLits(src, base, base, i, l)
					s = base + l
					continue
				}
			}
			repeat = offset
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
