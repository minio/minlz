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
	"fmt"
	"math/bits"
	"sync"
)

// hash4 returns the hash of the lowest 4 bytes of u to fit in a hash table with h bits.
// Preferably h should be a constant and should always be <32.
func hash4(u uint64, h uint8) uint32 {
	const prime4bytes = 2654435761
	return (uint32(u) * prime4bytes) >> ((32 - h) & 31)
}

// hash5 returns the hash of the lowest 5 bytes of u to fit in a hash table with h bits.
// Preferably h should be a constant and should always be <64.
func hash5(u uint64, h uint8) uint32 {
	const prime5bytes = 889523592379
	return uint32(((u << (64 - 40)) * prime5bytes) >> ((64 - h) & 63))
}

// hash7 returns the hash of the lowest 7 bytes of u to fit in a hash table with h bits.
// Preferably h should be a constant and should always be <64.
func hash7(u uint64, h uint8) uint32 {
	const prime7bytes = 58295818150454627
	return uint32(((u << (64 - 56)) * prime7bytes) >> ((64 - h) & 63))
}

// hash8 returns the hash of u to fit in a hash table with h bits.
// Preferably h should be a constant and should always be <64.
func hash8(u uint64, h uint8) uint32 {
	const prime8bytes = 0xcf1bbcdcb7a56463
	return uint32((u * prime8bytes) >> ((64 - h) & 63))
}

var encLPool sync.Pool

// encodeBetterGo encodes the block after the content in buf with the Go encoders of LevelBalanced.
func (d *Dict) encodeBetterGo(dst, buf []byte) int {
	s0, r0 := len(d.content), d.repeat
	setup := dictSetupFor(LevelBalanced, len(buf)-s0)
	if setup == dictSetupB {
		return d.encodeBetterGoB(dst, buf)
	}
	if len(buf) <= 64<<10 {
		return d.dictRun(dictBetterGo64K, setup, buf, s0, func(w *dictWork) int {
			return encodeBlockBetterGo64K(dst, buf, (*[1 << 15]uint16)(w.u16[0]), (*[1 << 12]uint16)(w.u16[1]), s0, r0)
		})
	}
	return d.dictRun(dictBetterGo, setup, buf, s0, func(w *dictWork) int {
		return encodeBlockBetterGo(dst, buf, (*[1 << 17]uint32)(w.u32[0]), (*[1 << 14]uint32)(w.u32[1]), s0, r0)
	})
}

// encodeBlockBetter encodes a non-empty src to a guaranteed-large-enough dst. It
// assumes that the varint-encoded length of the decompressed bytes has already
// been written.
//
// It encodes src[s0:] after the content of a dictionary, src[:s0], starting with repeat offset r0.
// The tables hold positions of the content; nil tables take zeroed ones, for s0 = 0.
//
// It also assumes that:
//
//	len(dst) >= MaxEncodedLen(len(src)) &&
//	minNonLiteralBlockSize <= len(src) && len(src) <= maxBlockSize
//
// It mirrors the assembly encoders that _generate/gen.go makes with genEncodeBetterBlockAsm
// ("encodeBetterBlockAsm…"): the two are independent implementations that may disagree.
func encodeBlockBetterGo(dst, src []byte, lTable *[1 << 17]uint32, sTable *[1 << 14]uint32, s0, r0 int) (d int) {
	// sLimit is when to stop looking for offset/length copies. The inputMargin
	// lets us use a fast path for emitLiteral in the main loop, while we are
	// looking for copies.
	sLimit := len(src) - inputMargin
	if len(src) < minNonLiteralBlockSize {
		return 0
	}

	// Initialize the hash tables.
	const (
		// Long hash matches.
		lTableBits    = 17
		maxLTableSize = 1 << lTableBits

		// Short hash matches.
		sTableBits    = 14
		maxSTableSize = 1 << sTableBits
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

	// Bail if we can't compress to at least this.
	n := len(src) - s0
	dstLimit := n - n>>5 - 6

	// nextEmit is where in src the next emitLiteral should start from.
	nextEmit := s0

	// Without a dictionary the encoded form must start with a literal, as there are no previous
	// bytes to copy, so we start looking for hash matches at s == 1.
	s := max(s0, 1)
	cv := load64(src, s)

	repeat := r0

	if debugEncode {
		fmt.Println("encodeBlockBetterGo: Starting encode")
	}

	for {
		candidateL := 0
		nextS := 0
		for {
			// Next src position to check. Blocks can be long, limit max skipping.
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

			// If long matches at least 8 bytes, use that.
			if candidateL > minSrcPos && cv == valLong {
				break
			}

			// Check repeat at offset checkRep.
			const checkRep = 1
			// Minimum length of a repeat. Tested with various values.
			const wantRepeatBytes = 4
			const repeatMask = ((1 << (wantRepeatBytes * 8)) - 1) << (8 * checkRep)
			if repeat > 0 && cv&repeatMask == load64(src, s-repeat)&repeatMask {
				base := s + checkRep
				// Extend back
				for i := base - repeat; base > nextEmit && i > 0 && src[i-1] == src[base-1]; {
					i--
					base--
				}
				// Bail if we exceed the maximum size.
				if d+(base-nextEmit) > dstLimit {
					return 0
				}

				d += emitLiteral(dst[d:], src[nextEmit:base])

				// Extend forward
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
				// same as `add := emitCopy(dst[d:], repeat, s-base)` but skips storing offset.
				d += emitRepeat(dst[d:], s-base)
				nextEmit = s
				if s >= sLimit {
					goto emitRemainder
				}
				// Index in-between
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

			// Long likely matches 7, so take that.
			if candidateL >= minSrcPos && uint32(cv) == uint32(valLong) {
				break
			}

			// Check our short candidate
			if candidateS >= minSrcPos && uint32(cv) == uint32(valShort) {
				// Try a long candidate at s+1
				hashL = hash7(cv>>8, lTableBits)
				candidateL = int(lTable[hashL])
				lTable[hashL] = uint32(s + 1)
				if candidateL > minSrcPos && uint32(cv>>8) == load32(src, candidateL) {
					s++
					break
				}
				// Use our short candidate.
				candidateL = candidateS
				break
			}

			cv = load64(src, nextS)
			s = nextS
		}

		// Extend backwards
		for candidateL > 0 && s > nextEmit && src[candidateL-1] == src[s-1] {
			candidateL--
			s--
		}

		// Bail if we exceed the maximum size.
		if d+(s-nextEmit) > dstLimit {
			return 0
		}

		base := s
		offset := base - candidateL

		// Extend the 4-byte match as long as possible.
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

		// Bail if the match is equal or worse to the encoding.
		if offset > 65535 && s-base <= 4 && repeat != offset {
			s = nextS + 1
			if s >= sLimit {
				goto emitRemainder
			}
			cv = load64(src, s)
			continue
		}

		lits := src[nextEmit:base]
		if len(lits) > 0 {
			if offset <= maxCopy2Offset {
				// 2 byte offsets.
				// In rare cases, literal + copy1 will be smaller, but
				// this is faster to decode and it is rare, so we accept that.
				if len(lits) > maxCopy2Lits || offset < 64 {
					d += emitLiteral(dst[d:], lits)
					d += emitCopy(dst[d:], offset, s-base)
				} else {
					d += emitCopyLits2(dst[d:], lits, offset, s-base)
				}
			} else {
				// 3 byte offset
				if len(lits) > maxCopy3Lits {
					d += emitLiteral(dst[d:], lits)
					d += emitCopy(dst[d:], offset, s-base)
				} else {
					d += emitCopyLits3(dst[d:], lits, offset, s-base)
				}
			}
		} else {
			d += emitCopy(dst[d:], offset, s-base)
		}
		repeat = offset

		nextEmit = s
		if s >= sLimit {
			goto emitRemainder
		}

		if d > dstLimit {
			// Do we have space for more, if not bail.
			return 0
		}

		// Index short & long
		index0 := base + 1
		index1 := s - 2

		cv0 := load64(src, index0)
		cv1 := load64(src, index1)
		lTable[hash7(cv0, lTableBits)] = uint32(index0)
		sTable[hash4(cv0>>8, sTableBits)] = uint32(index0 + 1)

		// lTable could be postponed, but very minor difference.
		lTable[hash7(cv1, lTableBits)] = uint32(index1)
		sTable[hash4(cv1>>8, sTableBits)] = uint32(index1 + 1)
		index0 += 1
		index1 -= 1
		cv = load64(src, s)

		// Index large values sparsely in between.
		// We do two starting from different offsets for speed.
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
		// Bail if we exceed the maximum size.
		if d+len(src)-nextEmit > dstLimit {
			return 0
		}
		d += emitLiteral(dst[d:], src[nextEmit:])
	}
	return d
}

// simdBetterMaxOff returns the largest offsets of new 4 and 5 byte matches that Balanced SIMD takes in a block of n bytes,
// indexed by length&1. Farther short matches cost more than their literals: up to 2 KB the operation streams are stored,
// so every token, literal length and offset symbol costs 8 bits; in larger blocks the offset bits grow with the offset.
// Between 2 and 8 KB fewer operations can make a coded stream go stored, so the bound is looser there.
func simdBetterMaxOff(n int) [2]int {
	switch {
	case n <= 2<<10:
		return [2]int{127, 511}
	case n <= 8<<10:
		return [2]int{2047, 16383}
	}
	return [2]int{1023, 16383}
}

// betterMaxOff returns simdBetterMaxOff(n), with the limits of EncoderMinMatch(1).
func (e *simdEncoder) betterMaxOff(n int) [2]int {
	m := simdBetterMaxOff(n)
	if e.minNear {
		m = [2]int{0, min(m[1], simdNearOff)}
	}
	return m
}

// encodeBlockBetterGo parses src like the function encodeBlockBetterGo, without its size and offset limits.
// A block after the content of a dictionary starts at e.pos, and the tables hold the content; nil takes zeroed tables.
func (e *simdEncoder) encodeBlockBetterGo(src []byte, lTable *[1 << 17]uint32, sTable *[1 << 14]uint32) {
	const (
		lTableBits    = 17
		maxLTableSize = 1 << lTableBits
		sTableBits    = 14
		maxSTableSize = 1 << sTableBits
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

	maxOff := e.betterMaxOff(len(src) - e.pos)
	for {
		candidateL := 0
		nextS := 0
		base, offset, length, rep := 0, 0, 0, false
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
			cv = load64(src, nextS)
			s = nextS
		}

		if !rep {
			for candidateL > 0 && s > nextEmit && load8(src, candidateL-1) == load8(src, s-1) {
				candidateL--
				s--
			}
			base = s
			offset = base - candidateL
			length = matchAt(src, base, candidateL)
			// Bail if the match is equal or worse to the encoding.
			if length <= 5 && offset > maxOff[length&1] && repeat != offset {
				s = nextS + 1
				if s >= sLimit {
					goto emitRemainder
				}
				cv = load64(src, s)
				continue
			}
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

var encLPoolSIMD64K sync.Pool

// encodeBlockBetterGo64K is encodeBlockBetterGo for blocks of at most 64 KB, with fewer and 16 bit table entries.
func (e *simdEncoder) encodeBlockBetterGo64K(src []byte, lTable *[1 << 16]uint16, sTable *[1 << 13]uint16) {
	const (
		lTableBits    = 16
		maxLTableSize = 1 << lTableBits
		sTableBits    = 13
		maxSTableSize = 1 << sTableBits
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

	maxOff := e.betterMaxOff(len(src) - e.pos)
	for {
		candidateL := 0
		nextS := 0
		base, offset, length, rep := 0, 0, 0, false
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
			cv = load64(src, nextS)
			s = nextS
		}

		if !rep {
			for candidateL > 0 && s > nextEmit && load8(src, candidateL-1) == load8(src, s-1) {
				candidateL--
				s--
			}
			base = s
			offset = base - candidateL
			length = matchAt(src, base, candidateL)
			if length <= 5 && offset > maxOff[length&1] && repeat != offset {
				s = nextS + 1
				if s >= sLimit {
					goto emitRemainder
				}
				cv = load64(src, s)
				continue
			}
		}

		// A match of simdMaxLen+1 bytes needs an escape, so leave its last byte as a literal.
		if length == simdMaxLen+1 {
			length--
		}
		// One branch for the options, which cost about 1% each where checked one by one.
		if e.parseOpts {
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

// encLPool64K holds clean long tables of encodeBlockBetterGo64K.
var encLPool64K sync.Pool

// betterRehashMax is the largest block whose long-table slots putBetterLTable64K clears one by one.
// A slot costs about 0.4 ns and the clear 230 ns: 2x faster at 100 bytes, 9% slower at 1 KiB.
const betterRehashMax = 512

// putBetterLTable64K clears the long table that encoded src and returns it to its pool.
// encodeBlockBetterGo64K only writes the slots of positions in src: on small blocks zeroing those
// is faster than clearing 64 KiB.
func putBetterLTable64K(t *[1 << 15]uint16, src []byte) {
	if len(src) <= betterRehashMax {
		for i := 0; i+8 <= len(src); i++ {
			t[hash6(load64(src, i), 15)] = 0
		}
	} else {
		clear(t[:])
	}
	encLPool64K.Put(t)
}

// encodeBlockBetterGo64K is encodeBlockBetterGo for src of at most 64 KB.
func encodeBlockBetterGo64K(dst, src []byte, lTable *[1 << 15]uint16, sTable *[1 << 12]uint16, s0, r0 int) (d int) {
	// sLimit is when to stop looking for offset/length copies. The inputMargin
	// lets us use a fast path for emitLiteral in the main loop, while we are
	// looking for copies.
	sLimit := len(src) - inputMargin

	// Initialize the hash tables.
	const (
		// Long hash matches.
		lTableBits    = 15
		maxLTableSize = 1 << lTableBits

		// Short hash matches.
		sTableBits    = 12
		maxSTableSize = 1 << sTableBits
	)

	if lTable == nil {
		lTable, _ = encLPool64K.Get().(*[maxLTableSize]uint16)
		if lTable == nil {
			lTable = new([maxLTableSize]uint16)
		}
		defer putBetterLTable64K(lTable, src)
		sTable = u16Tables12.get()
		defer u16Tables12.Put(sTable)
	}

	// Bail if we can't compress to at least this.
	n := len(src) - s0
	dstLimit := n - n>>5 - 6

	// nextEmit is where in src the next emitLiteral should start from.
	nextEmit := s0

	// Without a dictionary the encoded form must start with a literal, as there are no previous
	// bytes to copy, so we start looking for hash matches at s == 1.
	s := max(s0, 1)
	cv := load64(src, s)

	repeat := r0

	if debugEncode {
		fmt.Println("encodeBlockBetterGo64K: Starting encode")
	}

	for {
		candidateL := 0
		nextS := 0
		for {
			// Next src position to check
			nextS = s + (s-nextEmit)>>7 + 1
			if nextS > sLimit {
				goto emitRemainder
			}
			hashL := hash6(cv, lTableBits)
			hashS := hash4(cv, sTableBits)
			candidateL = int(lTable[hashL])
			candidateS := int(sTable[hashS])
			lTable[hashL] = uint16(s)
			sTable[hashS] = uint16(s)

			valLong := load64(src, candidateL)
			valShort := load64(src, candidateS)

			// If long matches at least 8 bytes, use that.
			if cv == valLong {
				break
			}

			// Check repeat at offset checkRep.
			const checkRep = 1
			// Minimum length of a repeat. Tested with various values.
			const wantRepeatBytes = 4
			const repeatMask = ((1 << (wantRepeatBytes * 8)) - 1) << (8 * checkRep)
			if repeat > 0 && cv&repeatMask == load64(src, s-repeat)&repeatMask {
				base := s + checkRep
				// Extend back
				for i := base - repeat; base > nextEmit && i > 0 && load8(src, i-1) == load8(src, base-1); {
					i--
					base--
				}
				// Bail if we exceed the maximum size.
				if d+(base-nextEmit) > dstLimit {
					return 0
				}

				d += emitLiteral(dst[d:], src[nextEmit:base])

				// Extend forward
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
				// same as `add := emitCopy(dst[d:], repeat, s-base)` but skips storing offset.
				d += emitRepeat(dst[d:], s-base)
				nextEmit = s
				if s >= sLimit {
					goto emitRemainder
				}
				// Index in-between
				index0 := base + 1
				index1 := s - 2

				for index0 < index1 {
					cv0 := load64(src, index0)
					cv1 := load64(src, index1)
					lTable[hash6(cv0, lTableBits)] = uint16(index0)
					sTable[hash4(cv0>>8, sTableBits)] = uint16(index0 + 1)

					lTable[hash6(cv1, lTableBits)] = uint16(index1)
					sTable[hash4(cv1>>8, sTableBits)] = uint16(index1 + 1)
					index0 += 2
					index1 -= 2
				}

				cv = load64(src, s)
				continue
			}

			// Long likely matches 7, so take that.
			if uint32(cv) == uint32(valLong) {
				break
			}

			// Check our short candidate
			if uint32(cv) == uint32(valShort) {
				// Try a long candidate at s+1
				hashL = hash6(cv>>8, lTableBits)
				candidateL = int(lTable[hashL])
				lTable[hashL] = uint16(s + 1)
				if uint32(cv>>8) == load32(src, candidateL) {
					s++
					break
				}
				// Use our short candidate.
				candidateL = candidateS
				break
			}

			cv = load64(src, nextS)
			s = nextS
		}

		// Extend backwards
		for candidateL > 0 && s > nextEmit && load8(src, candidateL-1) == load8(src, s-1) {
			candidateL--
			s--
		}

		// Bail if we exceed the maximum size.
		if d+(s-nextEmit) > dstLimit {
			return 0
		}

		base := s
		offset := base - candidateL

		// Extend the 4-byte match as long as possible.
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

		lits := src[nextEmit:base]
		if len(lits) > 0 {
			// 2 byte offsets.
			// In rare cases, literal + copy1 will be smaller, but
			// this is faster to decode and it is rare, so we accept that.
			if len(lits) > maxCopy2Lits || offset < 64 {
				d += emitLiteral(dst[d:], lits)
				d += emitCopy(dst[d:], offset, s-base)
			} else {
				d += emitCopyLits2(dst[d:], lits, offset, s-base)
			}
		} else {
			d += emitCopy(dst[d:], offset, s-base)
		}
		repeat = offset

		nextEmit = s
		if s >= sLimit {
			goto emitRemainder
		}

		if d > dstLimit {
			// Do we have space for more, if not bail.
			return 0
		}

		// Index short & long
		index0 := base + 1
		index1 := s - 2

		cv0 := load64(src, index0)
		cv1 := load64(src, index1)
		lTable[hash6(cv0, lTableBits)] = uint16(index0)
		sTable[hash4(cv0>>8, sTableBits)] = uint16(index0 + 1)

		// lTable could be postponed, but very minor difference.
		lTable[hash6(cv1, lTableBits)] = uint16(index1)
		sTable[hash4(cv1>>8, sTableBits)] = uint16(index1 + 1)
		index0 += 1
		index1 -= 1
		cv = load64(src, s)

		// Index large values sparsely in between.
		// We do two starting from different offsets for speed.
		index2 := (index0 + index1 + 1) >> 1
		for index2 < index1 {
			lTable[hash6(load64(src, index0), lTableBits)] = uint16(index0)
			lTable[hash6(load64(src, index2), lTableBits)] = uint16(index2)
			index0 += 2
			index2 += 2
		}
	}

emitRemainder:
	if nextEmit < len(src) {
		// Bail if we exceed the maximum size.
		if d+len(src)-nextEmit > dstLimit {
			return 0
		}
		d += emitLiteral(dst[d:], src[nextEmit:])
	}
	return d
}

// encodeBetterGoB encodes the block after the content in buf at LevelBalanced with setup B, in Go.
func (d *Dict) encodeBetterGoB(dst, buf []byte) int {
	s0 := len(d.content)
	if len(buf)-s0 <= minNonLiteralBlockSize {
		return 0
	}
	c := dictBClassOf(len(buf) - s0)
	dt, dts := d.dictBContent(dictBLong), d.dictBContent(dictBShort)
	return dictBRun(dictBBalanced, c, func(t []uint32) int {
		cl := &dictBClasses[dictBBalanced][c]
		l := 1 << cl.bits[0]
		return encodeBetterBlockDictB(dst, buf, t[:l], t[l:], dt, dts, cl, s0, d.repeat)
	})
}

// encodeBetterBlockDictB encodes the block after the content in src[:s0] at LevelBalanced with setup B, starting with
// repeat offset r0, as encodeBetterBlockAsm1K to encodeBetterBlockAsm64K do with size class c, and exactly as
// encodeBetterBlockDictBAsm1K to 64K. The tables hold positions of the block, and dt and dts those of the content,
// hashed as the long and the short table. Where the long table has no match at s, dt is probed before the short table,
// and dts where neither table has a match.
func encodeBetterBlockDictB(dst, src []byte, lTable, sTable, dt, dts []uint32, c *dictBClass, s0, r0 int) (d int) {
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
	for {
		candidate, nextS := 0, 0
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
					return 0
				}
				d += emitLiteral(dst[d:], src[nextEmit:base])
				s += 5
				s += matchAt(src, s, s-repeat)
				d += emitRepeat(dst[d:], s-base)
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
			s = nextS
		}

		for candidate > 0 && s > nextEmit && src[candidate-1] == src[s-1] {
			candidate--
			s--
		}
		if d+s-nextEmit+litMax >= dstLimit {
			return 0
		}
		base := s
		length := 4 + matchAt(src, s+4, candidate+4)
		offset := base - candidate
		// A match of 4 bytes at a copy3 offset saves nothing, unless it is a repeat.
		if length == 4 && offset > maxCopy2Offset && offset != repeat {
			s = nextS + 1
			continue
		}
		repeat = offset
		s = base + length
		switch litLen := base - nextEmit; {
		case litLen == 0:
			d += emitCopy(dst[d:], offset, length)
		case offset < minCopy2Offset || litLen > maxCopy2Lits || offset > maxCopy2Offset && litLen > maxCopy3Lits:
			d += emitLiteral(dst[d:], src[nextEmit:base])
			d += emitCopy(dst[d:], offset, length)
		case offset > maxCopy2Offset:
			d += emitCopyLits3(dst[d:], src[nextEmit:base], offset, length)
		default:
			d += emitCopyLits2(dst[d:], src[nextEmit:base], offset, length)
		}
		nextEmit = s
		if s >= sLimit {
			goto emitRemainder
		}
		if d >= dstLimit {
			return 0
		}
		// The two ends of the match, then every other position from base+2 and from the middle in the long table.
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
		return 0
	}
	d += emitLiteral(dst[d:], src[nextEmit:])
	return d
}

// encodeBlockBetterGoB parses the block after the content in src at e.pos like encodeBlockBetterGo64K, with setup B,
// and exactly as encodeBetterBlockSIMDDictBAsm1K to 64K. The tables of size class c hold positions of the block,
// and dt and dts those of the content, probed as encodeBetterBlockDictB does.
func (e *simdEncoder) encodeBlockBetterGoB(src []byte, lTable, sTable, dt, dts []uint32, c *dictBClass) {
	lh, sh := newDictHasher(c.hash, c.bits[0]), newDictHasher(4, c.bits[1])
	ch, chs := dictBHasher(dt, dictBLong), dictBHasher(dts, dictBShort)
	sLimit := len(src) - inputMargin
	nextEmit, s, repeat := e.pos, max(e.pos, 1), e.rep
	cv := load64(src, s)

	maxOff := e.betterMaxOff(len(src) - e.pos)
	for {
		candidateL := 0
		nextS := 0
		base, offset, length, rep := 0, 0, 0, false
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
			cv = load64(src, nextS)
			s = nextS
		}

		if !rep {
			for candidateL > 0 && s > nextEmit && load8(src, candidateL-1) == load8(src, s-1) {
				candidateL--
				s--
			}
			base = s
			offset = base - candidateL
			length = matchAt(src, base, candidateL)
			if length <= 5 && offset > maxOff[length&1] && repeat != offset {
				s = nextS + 1
				if s >= sLimit {
					goto emitRemainder
				}
				cv = load64(src, s)
				continue
			}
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

/*
// encodeBlockBetterDict encodes a non-empty src to a guaranteed-large-enough dst. It
// assumes that the varint-encoded length of the decompressed bytes has already
// been written.
//
// It also assumes that:
//
//	len(dst) >= MaxEncodedLen(len(src)) &&
//	minNonLiteralBlockSize <= len(src) && len(src) <= maxBlockSize
func encodeBlockBetterDict(dst, src []byte, dict *dict) (d int) {
	// sLimit is when to stop looking for offset/length copies. The inputMargin
	// lets us use a fast path for emitLiteral in the main loop, while we are
	// looking for copies.
	// Initialize the hash tables.
	const (
		// Long hash matches.
		lTableBits    = 17
		maxLTableSize = 1 << lTableBits

		// Short hash matches.
		sTableBits    = 14
		maxSTableSize = 1 << sTableBits

		maxAhead = 8 // maximum bytes ahead without checking sLimit

		debug = false
	)

	sLimit := len(src) - inputMargin
	if sLimit > maxDictSrcOffset-maxAhead {
		sLimit = maxDictSrcOffset - maxAhead
	}
	if len(src) < minNonLiteralBlockSize {
		return 0
	}

	dict.initBetter()

	var lTable *[maxLTableSize]uint32
	if t := encLPool.Get(); t != nil {
		lTable = t.(*[maxLTableSize]uint32)
		*lTable = [maxLTableSize]uint32{}
	} else {
		lTable = new([maxLTableSize]uint32)
	}
	defer encLPool.Put(lTable)
	sTable := u32Tables14.get()
	defer u32Tables14.Put(sTable)

	// Bail if we can't compress to at least this.
	dstLimit := len(src) - len(src)>>5 - 6

	// nextEmit is where in src the next emitLiteral should start from.
	nextEmit := 0

	// The encoded form must start with a literal, as there are no previous
	// bytes to copy, so we start looking for hash matches at s == 1.
	s := 0
	cv := load64(src, s)

	// We initialize repeat to 0, so we never match on first attempt
	repeat := len(dict.dict) - dict.repeat

	// While in dict
searchDict:
	for {
		candidateL := 0
		nextS := 0
		for {
			// Next src position to check
			nextS = s + (s-nextEmit)>>7 + 1
			if nextS > sLimit {
				break searchDict
			}
			hashL := hash7(cv, lTableBits)
			hashS := hash4(cv, sTableBits)
			candidateL = int(lTable[hashL])
			candidateS := int(sTable[hashS])
			dictL := int(dict.betterTableLong[hashL])
			dictS := int(dict.betterTableShort[hashS])
			lTable[hashL] = uint32(s)
			sTable[hashS] = uint32(s)

			valLong := load64(src, candidateL)
			valShort := load64(src, candidateS)

			// If long matches at least 8 bytes, use that.
			if s != 0 {
				if cv == valLong {
					goto emitMatch
				}
				if cv == valShort {
					candidateL = candidateS
					goto emitMatch
				}
			}

			// Check dict repeat.
			if repeat >= s+4 {
				candidate := len(dict.dict) - repeat + s
				if candidate > 0 && uint32(cv) == load32(dict.dict, candidate) {
					// Extend back
					base := s
					for i := candidate; base > nextEmit && i > 0 && dict.dict[i-1] == src[base-1]; {
						i--
						base--
					}
					// Bail if we exceed the maximum size.
					if d+(base-nextEmit) > dstLimit {
						return 0
					}

					d += emitLiteral(dst[d:], src[nextEmit:base])
					if debug && nextEmit != base {
						fmt.Println("emitted ", base-nextEmit, "literals")
					}
					s += 4
					candidate += 4
					for candidate < len(dict.dict)-8 && s <= len(src)-8 {
						if diff := load64(src, s) ^ load64(dict.dict, candidate); diff != 0 {
							s += bits.TrailingZeros64(diff) >> 3
							break
						}
						s += 8
						candidate += 8
					}
					d += emitRepeat(dst[d:], s-base)
					if debug {
						fmt.Println("emitted dict repeat length", s-base, "offset:", repeat, "s:", s)
					}
					nextEmit = s
					if s >= sLimit {
						break searchDict
					}
					// Index in-between
					index0 := base + 1
					index1 := s - 2

					cv = load64(src, s)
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
					continue
				}
			}
			// Don't try to find match at s==0
			if s == 0 {
				cv = load64(src, nextS)
				s = nextS
				continue
			}

			// Long likely matches 7, so take that.
			if uint32(cv) == uint32(valLong) {
				goto emitMatch
			}

			// Long dict...
			if uint32(cv) == load32(dict.dict, dictL) {
				candidateL = dictL
				goto emitDict
			}

			// Check our short candidate
			if uint32(cv) == uint32(valShort) {
				// Try a long candidate at s+1
				hashL = hash7(cv>>8, lTableBits)
				candidateL = int(lTable[hashL])
				lTable[hashL] = uint32(s + 1)
				if uint32(cv>>8) == load32(src, candidateL) {
					s++
					goto emitMatch
				}
				// Use our short candidate.
				candidateL = candidateS
				goto emitMatch
			}
			if uint32(cv) == load32(dict.dict, dictS) {
				// Try a long candidate at s+1
				hashL = hash7(cv>>8, lTableBits)
				candidateL = int(lTable[hashL])
				lTable[hashL] = uint32(s + 1)
				if uint32(cv>>8) == load32(src, candidateL) {
					s++
					goto emitMatch
				}
				candidateL = dictS
				goto emitDict
			}
			cv = load64(src, nextS)
			s = nextS
		}
	emitDict:
		{
			if debug {
				if load32(dict.dict, candidateL) != load32(src, s) {
					panic("dict emit mismatch")
				}
			}
			// Extend backwards.
			// The top bytes will be rechecked to get the full match.
			for candidateL > 0 && s > nextEmit && dict.dict[candidateL-1] == src[s-1] {
				candidateL--
				s--
			}

			// Bail if we exceed the maximum size.
			if d+(s-nextEmit) > dstLimit {
				return 0
			}

			// A 4-byte match has been found. We'll later see if more than 4 bytes
			// match. But, prior to the match, src[nextEmit:s] are unmatched. Emit
			// them as literal bytes.

			d += emitLiteral(dst[d:], src[nextEmit:s])
			if debug && nextEmit != s {
				fmt.Println("emitted ", s-nextEmit, "literals")
			}
			{
				// Invariant: we have a 4-byte match at s, and no need to emit any
				// literal bytes prior to s.
				base := s
				offset := s + (len(dict.dict)) - candidateL

				// Extend the 4-byte match as long as possible.
				s += 4
				candidateL += 4
				for s <= len(src)-8 && len(dict.dict)-candidateL >= 8 {
					if diff := load64(src, s) ^ load64(dict.dict, candidateL); diff != 0 {
						s += bits.TrailingZeros64(diff) >> 3
						break
					}
					s += 8
					candidateL += 8
				}

				if repeat == offset {
					if debug {
						fmt.Println("emitted dict repeat, length", s-base, "offset:", offset, "s:", s, "dict offset:", candidateL)
					}
					d += emitRepeat(dst[d:], s-base)
				} else {
					if debug {
						fmt.Println("emitted dict copy, length", s-base, "offset:", offset, "s:", s, "dict offset:", candidateL)
					}
					// Matches longer than 64 are split.
					if s <= sLimit || s-base < 8 {
						d += emitCopy(dst[d:], offset, s-base)
					} else {
						// Split to ensure we don't start a copy within next block.
						d += emitCopy(dst[d:], offset, 4)
						d += emitRepeat(dst[d:], s-base-4)
					}
					repeat = offset
				}
				if false {
					// Validate match.
					if s <= candidateL {
						panic("s <= candidate")
					}
					a := src[base:s]
					b := dict.dict[base-repeat : base-repeat+(s-base)]
					if !bytes.Equal(a, b) {
						panic("mismatch")
					}
				}

				nextEmit = s
				if s >= sLimit {
					break searchDict
				}

				if d > dstLimit {
					// Do we have space for more, if not bail.
					return 0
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

				// index every second long in between.
				for index0 < index1 {
					lTable[hash7(load64(src, index0), lTableBits)] = uint32(index0)
					lTable[hash7(load64(src, index1), lTableBits)] = uint32(index1)
					index0 += 2
					index1 -= 2
				}
			}
			continue
		}
	emitMatch:

		// Extend backwards
		for candidateL > 0 && s > nextEmit && load8(src, candidateL-1) == load8(src, s-1) {
			candidateL--
			s--
		}

		// Bail if we exceed the maximum size.
		if d+(s-nextEmit) > dstLimit {
			return 0
		}

		base := s
		offset := base - candidateL

		// Extend the 4-byte match as long as possible.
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

		if offset > 65535 && s-base <= 5 && repeat != offset {
			// Bail if the match is equal or worse to the encoding.
			s = nextS + 1
			if s >= sLimit {
				goto emitRemainder
			}
			cv = load64(src, s)
			continue
		}

		d += emitLiteral(dst[d:], src[nextEmit:base])
		if debug && nextEmit != s {
			fmt.Println("emitted ", s-nextEmit, "literals")
		}
		if repeat == offset {
			if debug {
				fmt.Println("emitted match repeat, length", s-base, "offset:", offset, "s:", s)
			}
			d += emitRepeat(dst[d:], s-base)
		} else {
			if debug {
				fmt.Println("emitted match copy, length", s-base, "offset:", offset, "s:", s)
			}
			d += emitCopy(dst[d:], offset, s-base)
			repeat = offset
		}

		nextEmit = s
		if s >= sLimit {
			goto emitRemainder
		}

		if d > dstLimit {
			// Do we have space for more, if not bail.
			return 0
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
		// We do two starting from different offsets for speed.
		index2 := (index0 + index1 + 1) >> 1
		for index2 < index1 {
			lTable[hash7(load64(src, index0), lTableBits)] = uint32(index0)
			lTable[hash7(load64(src, index2), lTableBits)] = uint32(index2)
			index0 += 2
			index2 += 2
		}
	}

	// Search without dict:
	if repeat > s {
		repeat = 0
	}

	// No more dict
	sLimit = len(src) - inputMargin
	if s >= sLimit {
		goto emitRemainder
	}
	cv = load64(src, s)
	if debug {
		fmt.Println("now", s, "->", sLimit, "out:", d, "left:", len(src)-s, "nextemit:", nextEmit, "dstLimit:", dstLimit, "s:", s)
	}
	for {
		candidateL := 0
		nextS := 0
		for {
			// Next src position to check
			nextS = s + (s-nextEmit)>>7 + 1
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

			// If long matches at least 8 bytes, use that.
			if cv == valLong {
				break
			}
			if cv == valShort {
				candidateL = candidateS
				break
			}

			// Check repeat at offset checkRep.
			const checkRep = 1
			// Minimum length of a repeat. Tested with various values.
			const wantRepeatBytes = 4
			const repeatMask = ((1 << (wantRepeatBytes * 8)) - 1) << (8 * checkRep)
			if cv&repeatMask == load64(src, s-repeat)&repeatMask {
				base := s + checkRep
				// Extend back
				for i := base - repeat; base > nextEmit && i > 0 && load8(src, i-1) == load8(src, base-1); {
					i--
					base--
				}
				// Bail if we exceed the maximum size.
				if d+(base-nextEmit) > dstLimit {
					return 0
				}

				d += emitLiteral(dst[d:], src[nextEmit:base])

				// Extend forward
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
				// same as `add := emitCopy(dst[d:], repeat, s-base)` but skips storing offset.
				d += emitRepeat(dst[d:], s-base)
				nextEmit = s
				if s >= sLimit {
					goto emitRemainder
				}
				// Index in-between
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

			// Long likely matches 7, so take that.
			if uint32(cv) == uint32(valLong) {
				break
			}

			// Check our short candidate
			if uint32(cv) == uint32(valShort) {
				// Try a long candidate at s+1
				hashL = hash7(cv>>8, lTableBits)
				candidateL = int(lTable[hashL])
				lTable[hashL] = uint32(s + 1)
				if uint32(cv>>8) == load32(src, candidateL) {
					s++
					break
				}
				// Use our short candidate.
				candidateL = candidateS
				break
			}

			cv = load64(src, nextS)
			s = nextS
		}

		// Extend backwards
		for candidateL > 0 && s > nextEmit && load8(src, candidateL-1) == load8(src, s-1) {
			candidateL--
			s--
		}

		// Bail if we exceed the maximum size.
		if d+(s-nextEmit) > dstLimit {
			return 0
		}

		base := s
		offset := base - candidateL

		// Extend the 4-byte match as long as possible.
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

		if offset > 65535 && s-base <= 5 && repeat != offset {
			// Bail if the match is equal or worse to the encoding.
			s = nextS + 1
			if s >= sLimit {
				goto emitRemainder
			}
			cv = load64(src, s)
			continue
		}

		d += emitLiteral(dst[d:], src[nextEmit:base])
		if repeat == offset {
			d += emitRepeat(dst[d:], s-base)
		} else {
			d += emitCopy(dst[d:], offset, s-base)
			repeat = offset
		}

		nextEmit = s
		if s >= sLimit {
			goto emitRemainder
		}

		if d > dstLimit {
			// Do we have space for more, if not bail.
			return 0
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
		// We do two starting from different offsets for speed.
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
		// Bail if we exceed the maximum size.
		if d+len(src)-nextEmit > dstLimit {
			return 0
		}
		d += emitLiteral(dst[d:], src[nextEmit:])
	}
	return d
}
*/
