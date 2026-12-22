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
	"encoding/hex"
	"fmt"
	"math/bits"
)

// hash6 returns the hash of the lowest 6 bytes of u to fit in a hash table with h bits.
// Preferably h should be a constant and should always be <64.
func hash6(u uint64, h uint8) uint32 {
	const prime6bytes = 227718039650203
	return uint32(((u << (64 - 48)) * prime6bytes) >> ((64 - h) & 63))
}

// encodeBlockGo encodes the block after the content in buf with the Go encoders of LevelFastest.
func (d *Dict) encodeBlockGo(dst, buf []byte) int {
	s0, r0 := len(d.content), d.repeat
	setup := dictSetupFor(LevelFastest, len(buf)-s0)
	if setup == dictSetupB {
		return d.encodeBlockGoB(dst, buf)
	}
	if len(buf) <= 64<<10 {
		return d.dictRun(dictBlockGo64K, setup, buf, s0, func(w *dictWork) int {
			return encodeBlockGo64K(dst, buf, (*[1 << 13]uint16)(w.u16[0]), s0, r0)
		})
	}
	return d.dictRun(dictBlockGo, setup, buf, s0, func(w *dictWork) int {
		return encodeBlockGo(dst, buf, (*[1 << 15]uint32)(w.u32[0]), s0, r0)
	})
}

// encodeBlockGo encodes a non-empty src to a guaranteed-large-enough dst. It
// assumes that the varint-encoded length of the decompressed bytes has already
// been written.
//
// It encodes src[s0:] after the content of a dictionary, src[:s0], starting with repeat offset r0.
// table holds positions of the content; nil takes a zeroed table, for s0 = 0.
//
// It also assumes that:
//
//	len(dst) >= MaxEncodedLen(len(src)) &&
//	minNonLiteralBlockSize <= len(src) && len(src) <= maxBlockSize
//
// It mirrors the assembly encoders that _generate/gen.go makes with genEncodeBlockAsm
// ("encodeBlockAsm…"): the two are independent implementations that may disagree.
func encodeBlockGo(dst, src []byte, table *[1 << 15]uint32, s0, r0 int) (d int) {
	// Initialize the hash table.
	const (
		tableBits    = 15
		maxTableSize = 1 << tableBits
		skipLog      = 6

		debug = debugEncode
	)

	// Having values inside the table is ~the same speed as looking up
	// - maybe slightly faster on bigger blocks.
	// We go for the smaller stack allocation for now.
	if table == nil {
		table = u32Tables15.get()
		defer u32Tables15.Put(table)
	}

	// sLimit is when to stop looking for offset/length copies. The inputMargin
	// lets us use a fast path for emitLiteral in the main loop, while we are
	// looking for copies.
	sLimit := len(src) - inputMargin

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
		fmt.Println("encodeBlockGo: Starting encode")
	}
	for {
		candidate := 0
		for {
			// Next src position to check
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

			// Check repeat at offset checkRep.
			// Speed impact is very small.
			const checkRep = 1
			if uint32(cv>>(checkRep*8)) == load32(src, s-repeat+checkRep) {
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
				if debugEncode {
					fmt.Println(nextEmit, "(lits) length:", base-nextEmit, "d-after:", d)
				}

				// Extend forward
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
				if debug {
					// Validate match.
					if s <= candidate {
						panic("s <= candidate")
					}
					a := src[base:s]
					b := src[base-repeat : base-repeat+(s-base)]
					if !bytes.Equal(a, b) {
						panic("mismatch")
					}
				}
				d += emitRepeat(dst[d:], s-base)
				if debugEncode {
					fmt.Println(base, "(repeat) length:", s-base, "offset:", repeat, "d-after:", d)
				}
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

			cv = load64(src, nextS)
			s = nextS
		}

		// Extend backwards.
		// The top bytes will be rechecked to get the full match.
		for candidate > 0 && s > nextEmit && src[candidate-1] == src[s-1] {
			candidate--
			s--
		}

		// A 4-byte match has been found. We'll later see if more than 4 bytes match.
		base := s
		repeat = base - candidate

		// Extend the 4-byte match as long as possible.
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
		length := s - base
		if nextEmit != base {
			if base-nextEmit > maxCopy3Lits || repeat < minCopy2Offset {
				// Bail if we exceed the maximum size.
				// We will not exceed dstLimit with the other encodings.
				if d+(base-nextEmit) > dstLimit {
					return 0
				}
				d += emitLiteral(dst[d:], src[nextEmit:base])
				d += emitCopy(dst[d:], repeat, length)
			} else if repeat <= maxCopy2Offset {
				d += emitCopyLits2(dst[d:], src[nextEmit:base], repeat, length)
			} else {
				d += emitCopyLits3(dst[d:], src[nextEmit:base], repeat, length)
			}
		} else {
			d += emitCopy(dst[d:], repeat, length)
		}
		if debugEncode {
			fmt.Println(base, "(copy) length:", s-base, "offset:", repeat, "d-after:", d)
		}
		if debug {
			// Validate match.
			if s <= candidate {
				panic("s <= candidate")
			}
			a := src[base:s]
			b := src[base-repeat : base-repeat+(s-base)]
			if !bytes.Equal(a, b) {
				panic(fmt.Sprintf("mismatch: source: %v != target: %v", hex.EncodeToString(a), hex.EncodeToString(b)))
			}
		}

		for {
			nextEmit = s
			if s >= sLimit {
				goto emitRemainder
			}
			x := load64(src, s-2)

			if d > dstLimit {
				// Do we have space for more, if not bail.
				return 0
			}
			// Check for an immediate match, otherwise start search at s+1
			m2Hash := hash6(x, tableBits)
			x = x >> 16
			currHash := hash6(x, tableBits)
			candidate = int(table[currHash])
			table[m2Hash] = uint32(s - 2)
			table[currHash] = uint32(s)
			if debug && s == candidate {
				panic("s == candidate")
			}
			if s-candidate > maxCopy3Offset || uint32(x) != load32(src, candidate) {
				cv = load64(src, s+1)
				s++
				break
			}

			repeat = s - candidate
			base = s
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
			d += emitCopy(dst[d:], repeat, s-base)
			if debugEncode {
				fmt.Println(base, "(copy) length:", s-base, "offset:", repeat, "d-after:", d)
			}
		}
	}

emitRemainder:
	if nextEmit < len(src) {
		if debugEncode {
			fmt.Println(nextEmit, "emit remainder", len(src)-nextEmit, "d:", d)
		}
		// Bail if we exceed the maximum size.
		if d+len(src)-nextEmit > dstLimit {
			if debugEncode {
				fmt.Println("emit remainder", d+len(src)-nextEmit, " exceeds limit", dstLimit)
			}
			return 0
		}
		d += emitLiteral(dst[d:], src[nextEmit:])
	}
	return d
}

// encodeBlockGo parses src like the function encodeBlockGo, without its size and offset limits.
// A block after the content of a dictionary starts at e.pos, and table holds the content; nil takes a zeroed table.
func (e *simdEncoder) encodeBlockGo(src []byte, table *[1 << 15]uint32) {
	const (
		tableBits    = 15
		maxTableSize = 1 << tableBits
		skipLog      = 6
	)
	if table == nil {
		table = u32Tables15.get()
		defer u32Tables15.Put(table)
	}
	sLimit := len(src) - inputMargin
	nextEmit, s, repeat := e.pos, max(e.pos, 1), e.rep
	cv := load64(src, s)
	for {
		candidate := 0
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
			cv = load64(src, nextS)
			s = nextS
		}

		if s-candidate > e.backRef {
			// The search has put s up to 2 positions on in the table, which would match themselves.
			s += 3
			if s >= sLimit {
				goto emitRemainder
			}
			cv = load64(src, s)
			continue
		}
		for candidate > 0 && s > nextEmit && load8(src, candidate-1) == load8(src, s-1) {
			candidate--
			s--
		}
		base := s
		repeat = base - candidate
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
			if uint32(x) != load32(src, candidate) || s-candidate > e.backRef {
				cv = load64(src, s+1)
				s++
				break
			}
			repeat = s - candidate
			base = s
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

// encodeBlockGo64K is encodeBlockGo for blocks of at most 64 KB, with fewer and 16 bit table entries.
func (e *simdEncoder) encodeBlockGo64K(src []byte, table *[1 << 14]uint16) {
	const (
		tableBits    = 14
		maxTableSize = 1 << tableBits
		skipLog      = 6
	)
	if table == nil {
		table = u16Tables14.get()
		defer u16Tables14.Put(table)
	}
	sLimit := len(src) - inputMargin
	nextEmit, s, repeat := e.pos, max(e.pos, 1), e.rep
	cv := load64(src, s)
	for {
		candidate := 0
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
			cv = load64(src, nextS)
			s = nextS
		}

		for candidate > 0 && s > nextEmit && load8(src, candidate-1) == load8(src, s-1) {
			candidate--
			s--
		}
		base := s
		repeat = base - candidate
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
				cv = load64(src, s+1)
				s++
				break
			}
			repeat = s - candidate
			base = s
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

// encodeBlockGo64K is encodeBlockGo for src of at most 64 KB.
func encodeBlockGo64K(dst, src []byte, table *[1 << 13]uint16, s0, r0 int) (d int) {
	// Initialize the hash table.
	const (
		tableBits    = 13
		maxTableSize = 1 << tableBits
		skipLog      = 5
		debug        = debugEncode
	)
	// Having values inside the table is ~the same speed as looking up
	// - maybe slightly faster on bigger blocks.
	// We go for the smaller stack allocation for now.
	if table == nil {
		table = u16Tables13.get()
		defer u16Tables13.Put(table)
	}

	// sLimit is when to stop looking for offset/length copies. The inputMargin
	// lets us use a fast path for emitLiteral in the main loop, while we are
	// looking for copies.
	sLimit := len(src) - inputMargin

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
		fmt.Println("encodeBlockGo: Starting encode")
	}
	for {
		candidate := 0
		for {
			// Next src position to check
			nextS := s + (s-nextEmit)>>skipLog + 4
			if nextS > sLimit {
				goto emitRemainder
			}
			hash0 := hash5(cv, tableBits)
			hash1 := hash5(cv>>8, tableBits)
			candidate = int(table[hash0])
			candidate2 := int(table[hash1])
			table[hash0] = uint16(s)
			table[hash1] = uint16(s + 1)
			hash2 := hash5(cv>>16, tableBits)

			// Check repeat at offset checkRep.
			// Speed impact is very small.
			const checkRep = 1
			if uint32(cv>>(checkRep*8)) == load32(src, s-repeat+checkRep) {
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
				if debugEncode {
					fmt.Println(nextEmit, "(lits) length:", base-nextEmit, "d-after:", d)
				}

				// Extend forward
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
				if debug {
					// Validate match.
					if s <= candidate {
						panic("s <= candidate")
					}
					a := src[base:s]
					b := src[base-repeat : base-repeat+(s-base)]
					if !bytes.Equal(a, b) {
						panic("mismatch")
					}
				}
				d += emitRepeat(dst[d:], s-base)
				if debugEncode {
					fmt.Println(base, "(repeat) length:", s-base, "offset:", repeat, "d-after:", d)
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

			cv = load64(src, nextS)
			s = nextS
		}

		// Extend backwards.
		// The top bytes will be rechecked to get the full match.
		for candidate > 0 && s > nextEmit && load8(src, candidate-1) == load8(src, s-1) {
			candidate--
			s--
		}

		// A 4-byte match has been found. We'll later see if more than 4 bytes match.
		base := s
		repeat = base - candidate

		// Extend the 4-byte match as long as possible.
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
		length := s - base
		if nextEmit != base {
			if base-nextEmit > maxCopy2Lits || repeat < minCopy2Offset {
				// Bail if we exceed the maximum size.
				// We will not exceed dstLimit with the other encodings.
				if d+(base-nextEmit) > dstLimit {
					return 0
				}
				d += emitLiteral(dst[d:], src[nextEmit:base])
				d += emitCopy(dst[d:], repeat, length)
			} else {
				d += emitCopyLits2(dst[d:], src[nextEmit:base], repeat, length)
			}
		} else {
			d += emitCopy(dst[d:], repeat, length)
		}
		if debugEncode {
			fmt.Println(base, "(copy) length:", s-base, "offset:", repeat, "d-after:", d)
		}
		if debug {
			// Validate match.
			if s <= candidate {
				panic("s <= candidate")
			}
			a := src[base:s]
			b := src[base-repeat : base-repeat+(s-base)]
			if !bytes.Equal(a, b) {
				panic(fmt.Sprintf("mismatch: source: %v != target: %v", hex.EncodeToString(a), hex.EncodeToString(b)))
			}
		}

		for {
			nextEmit = s
			if s >= sLimit {
				goto emitRemainder
			}
			x := load64(src, s-2)

			if d > dstLimit {
				// Do we have space for more, if not bail.
				return 0
			}
			// Check for an immediate match, otherwise start search at s+1
			m2Hash := hash5(x, tableBits)
			x = x >> 16
			currHash := hash5(x, tableBits)
			candidate = int(table[currHash])
			table[m2Hash] = uint16(s - 2)
			table[currHash] = uint16(s)
			if debug && s == candidate {
				panic("s == candidate")
			}
			if uint32(x) != load32(src, candidate) {
				cv = load64(src, s+1)
				s++
				break
			}

			repeat = s - candidate
			base = s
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
			d += emitCopy(dst[d:], repeat, s-base)
			if debugEncode {
				fmt.Println(base, "(copy) length:", s-base, "offset:", repeat, "d-after:", d)
			}
		}
	}

emitRemainder:
	if nextEmit < len(src) {
		if debugEncode {
			fmt.Println(nextEmit, "emit remainder", len(src)-nextEmit, "d:", d)
		}
		// Bail if we exceed the maximum size.
		if d+len(src)-nextEmit > dstLimit {
			if debugEncode {
				fmt.Println("emit remainder", d+len(src)-nextEmit, " exceeds limit", dstLimit)
			}
			return 0
		}
		d += emitLiteral(dst[d:], src[nextEmit:])
	}
	return d
}

// encodeBlockGoB encodes the block after the content in buf at LevelFastest with setup B, in Go.
func (d *Dict) encodeBlockGoB(dst, buf []byte) int {
	s0 := len(d.content)
	c := dictBClassOf(len(buf) - s0)
	dt := d.dictBContent(dictBLong)
	return dictBRun(dictBFastest, c, func(t []uint32) int {
		return encodeBlockDictB(dst, buf, t, dt, &dictBClasses[dictBFastest][c], s0, d.repeat)
	})
}

// encodeBlockDictB encodes the block after the content in src[:s0] at LevelFastest with setup B, starting with repeat
// offset r0, as encodeBlockAsm1K to encodeBlockAsm64K do with size class c, and exactly as encodeBlockDictBAsm1K to 64K.
// table holds the positions of the block, and dt those of the content.
// dt is probed where table has no match: at s and s+1 in the search, and after a match.
func encodeBlockDictB(dst, src []byte, table, dt []uint32, c *dictBClass, s0, r0 int) (d int) {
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
	for {
		candidate := 0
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
					return 0
				}
				d += emitLiteral(dst[d:], src[nextEmit:base])
				s += 5
				s += matchAt(src, s, s-repeat)
				d += emitRepeat(dst[d:], s-base)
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
			cv = load64(src, s+1)
			if candidate = int(dt[ch.hash(cv)]); uint32(cv) == load32(src, candidate) {
				s++
				break
			}
			s = nextS
		}

		for candidate > 0 && s > nextEmit && src[candidate-1] == src[s-1] {
			candidate--
			s--
		}
		if d >= dstLimit {
			return 0
		}
		base := s
		repeat = base - candidate
		s += 4 + matchAt(src, s+4, candidate+4)
		length := s - base
		switch litLen := base - nextEmit; {
		case litLen == 0:
			d += emitCopy(dst[d:], repeat, length)
		case litLen <= maxCopy3Lits && repeat >= minCopy2Offset:
			if repeat > maxCopy2Offset {
				d += emitCopyLits3(dst[d:], src[nextEmit:base], repeat, length)
			} else {
				d += emitCopyLits2(dst[d:], src[nextEmit:base], repeat, length)
			}
		default:
			if d+litLen+litMax >= dstLimit {
				return 0
			}
			d += emitLiteral(dst[d:], src[nextEmit:base])
			d += emitCopy(dst[d:], repeat, length)
		}
		nextEmit = s

		for {
			if s >= sLimit {
				goto emitRemainder
			}
			if d >= dstLimit {
				return 0
			}
			x := load64(src, s-2)
			cv := load64(src, s)
			h1 := th.hash(cv)
			candidate = int(table[h1])
			table[th.hash(x)] = uint32(s - 2)
			table[h1] = uint32(s)
			base = s
			s++
			if uint32(cv) != load32(src, candidate) {
				if candidate = int(dt[ch.hash(cv)]); uint32(cv) != load32(src, candidate) {
					break
				}
			}
			repeat = base - candidate
			s = base + 4 + matchAt(src, base+4, candidate+4)
			d += emitCopy(dst[d:], repeat, s-base)
			nextEmit = s
		}
	}

emitRemainder:
	if nextEmit < len(src) {
		if d+len(src)-nextEmit+litMax >= dstLimit {
			return 0
		}
		d += emitLiteral(dst[d:], src[nextEmit:])
	}
	return d
}

// encodeBlockGoB parses the block after the content in src at e.pos like encodeBlockGo, with setup B,
// and exactly as encodeBlockSIMDDictBAsm1K to 64K. table holds the positions of the block, as size class c says,
// and dt those of the content, probed as encodeBlockDictB does: at s and s+1 in the search, and after an operation.
func (e *simdEncoder) encodeBlockGoB(src []byte, table, dt []uint32, c *dictBClass) {
	th, ch := newDictHasher(c.hash, c.bits[0]), dictBHasher(dt, dictBLong)
	skipLog, inc := c.skipLog&63, int(c.inc)
	sLimit := len(src) - inputMargin
	nextEmit, s, repeat := e.pos, max(e.pos, 1), e.rep
	cv := load64(src, s)
	for {
		candidate := 0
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
			cv = load64(src, nextS)
			s = nextS
		}

		if s-candidate > e.backRef {
			// The search has put s up to 2 positions on in the table, which would match themselves.
			s += 3
			if s >= sLimit {
				goto emitRemainder
			}
			cv = load64(src, s)
			continue
		}
		for candidate > 0 && s > nextEmit && load8(src, candidate-1) == load8(src, s-1) {
			candidate--
			s--
		}
		base := s
		repeat = base - candidate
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
			if uint32(x) != load32(src, candidate) || s-candidate > e.backRef {
				if candidate = int(dt[ch.at(src, s)]); uint32(x) != load32(src, candidate) || s-candidate > e.backRef {
					cv = load64(src, s+1)
					s++
					break
				}
			}
			repeat = s - candidate
			base = s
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
