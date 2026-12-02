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
	if setup == dictSetupB && len(buf)-s0 <= 64<<10 {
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

// dictFastBBits are the bits of the table of the content for setup B of LevelFastest.
const dictFastBBits = 15

// encodeBlockGoB encodes the block after the content in buf with encodeBlockGoDictB.
func (d *Dict) encodeBlockGoB(dst, buf []byte) int {
	e := d.encoder()
	e.fastBOnce.Do(func() {
		t := new([1 << dictFastBBits]uint32)
		for p := 0; p+8 <= len(d.content); p++ {
			t[hash6(load64(d.content, p), dictFastBBits)] = uint32(p)
		}
		e.fastB = t
	})
	t, _ := e.fastBTabs.Get().(*[1 << 13]uint32)
	if t == nil {
		t = new([1 << 13]uint32)
	}
	// Sized like the tables of the asm encoders for blocks of the same size.
	n := len(buf) - len(d.content)
	tb := uint8(13)
	switch {
	case n <= 1<<10:
		tb = 9
	case n <= 4<<10:
		tb = 10
	case n <= 16<<10:
		tb = 12
	}
	tab := t[:1<<tb]
	clear(tab)
	r := encodeBlockGoDictB(dst, buf, tab, tb, e.fastB, len(d.content), d.repeat)
	e.fastBTabs.Put(t)
	return r
}

// encodeBlockGoDictB is encodeBlockGo for a block of at most 64 KiB after the content of a dictionary, src[:s0]:
// table, of 1<<tb entries, holds positions of the block only, and dt the positions of the content.
// dt is probed where table has no match.
func encodeBlockGoDictB(dst, src []byte, table []uint32, tb uint8, dt *[1 << dictFastBBits]uint32, s0, r0 int) (d int) {
	const skipLog = 6
	sLimit := len(src) - inputMargin
	n := len(src) - s0
	dstLimit := n - n>>5 - 6
	nextEmit := s0
	s := max(s0, 1)
	cv := load64(src, s)
	repeat := r0
	for {
		candidate := 0
		for {
			nextS := s + (s-nextEmit)>>skipLog + 4
			if nextS > sLimit {
				goto emitRemainder
			}
			hash0 := hash6(cv, tb)
			hash1 := hash6(cv>>8, tb)
			candidate = int(table[hash0])
			candidate2 := int(table[hash1])
			table[hash0] = uint32(s)
			table[hash1] = uint32(s + 1)
			hash2 := hash6(cv>>16, tb)

			const checkRep = 1
			if uint32(cv>>(checkRep*8)) == load32(src, s-repeat+checkRep) {
				base := s + checkRep
				for i := base - repeat; base > nextEmit && i > 0 && src[i-1] == src[base-1]; {
					i--
					base--
				}
				if d+(base-nextEmit) > dstLimit {
					return 0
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
				d += emitRepeat(dst[d:], s-base)
				nextEmit = s
				if s >= sLimit {
					goto emitRemainder
				}
				cv = load64(src, s)
				continue
			}

			// Entries below s0 are empty, or of earlier blocks.
			if candidate >= s0 && uint32(cv) == load32(src, candidate) {
				break
			}
			candidate = int(table[hash2])
			if candidate2 >= s0 && uint32(cv>>8) == load32(src, candidate2) {
				table[hash2] = uint32(s + 2)
				candidate = candidate2
				s++
				break
			}
			table[hash2] = uint32(s + 2)
			if candidate >= s0 && uint32(cv>>16) == load32(src, candidate) {
				s += 2
				break
			}
			if c := int(dt[hash6(cv, dictFastBBits)]); uint32(cv) == load32(src, c) {
				candidate = c
				break
			}
			if c := int(dt[hash6(cv>>8, dictFastBBits)]); uint32(cv>>8) == load32(src, c) {
				candidate = c
				s++
				break
			}
			cv = load64(src, nextS)
			s = nextS
		}

		for candidate > 0 && s > nextEmit && src[candidate-1] == src[s-1] {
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
		length := s - base
		if nextEmit != base {
			if base-nextEmit > maxCopy3Lits || repeat < minCopy2Offset {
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

		for {
			nextEmit = s
			if s >= sLimit {
				goto emitRemainder
			}
			x := load64(src, s-2)
			if d > dstLimit {
				return 0
			}
			m2Hash := hash6(x, tb)
			x = x >> 16
			currHash := hash6(x, tb)
			candidate = int(table[currHash])
			table[m2Hash] = uint32(s - 2)
			table[currHash] = uint32(s)
			if candidate < s0 || uint32(x) != load32(src, candidate) {
				if candidate = int(dt[hash6(x, dictFastBBits)]); uint32(x) != load32(src, candidate) {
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
			d += emitCopy(dst[d:], repeat, s-base)
		}
	}

emitRemainder:
	if nextEmit < len(src) {
		if d+len(src)-nextEmit > dstLimit {
			return 0
		}
		d += emitLiteral(dst[d:], src[nextEmit:])
	}
	return d
}
