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

package reference

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
)

// EncodeBlock is a reference implementation of the MinLZ block decoder.
// This implementation is not optimized for speed nor efficiency,
// but for readability with no dependencies.
// See 'encodeBlockGo' for a more optimal encoder.
func EncodeBlock(src []byte) ([]byte, error) {
	// Create a destination buffer
	n := MaxEncodedLen(len(src))
	dst := make([]byte, 0, n)

	// Return very small blocks uncompressed
	if len(src) <= 16 {
		return encodeUncompressed(dst, src), nil
	}

	// Add initial zero before size to indicate MinLZ block.
	dst = append(dst, 0)

	// Add varint-encoded length of the decompressed bytes.
	dst = binary.AppendUvarint(dst, uint64(len(src)))
	compressed := encodeBlock(dst, src)

	// If compressed, return.
	if compressed != nil {
		return compressed, nil
	}
	// Not compressible, discard and emit as uncompressed.
	return encodeUncompressed(dst[:0], src), nil
}

// encodeUncompressed will append src to dst as uncompressed data and return it.
func encodeUncompressed(dst, src []byte) []byte {
	// This is a valid method to represent a length 0 payload.
	if len(src) == 0 {
		return append(dst, 0)
	}
	// Append 0, 0 and the payload.
	return append(append(dst, 0, 0), src...)
}

// MaxEncodedLen returns the maximum length of a snappy block, given its
// uncompressed length.
//
// It will return a negative value if srcLen is too large to encode.
func MaxEncodedLen(srcLen int) int {
	if srcLen < 0 || srcLen > maxBlockSize {
		return -1
	}
	if srcLen == 0 {
		return 1
	}
	// Maximum overhead is 2 bytes.
	return srcLen + 2
}

// encodeBlockGo encodes a non-empty src to dst.
// It assumes that the varint-encoded length of the decompressed bytes has already
// been written.
//
// It also assumes that:
//
//	len(dst) >= MaxEncodedLen(len(src)) &&
//	minNonLiteralBlockSize <= len(src) && len(src) <= maxBlockSize
func encodeBlock(dst, src []byte) (res []byte) {
	// Initialize the hash table.
	const (
		tableBits    = 16
		maxTableSize = 1 << tableBits
		inputMargin  = 4

		// Print match debug information...
		debug = false
	)

	// Allocate a lookup table on the stack.
	// We use a simple hash function to reduce 4 bytes to 16 bits.
	var table [maxTableSize]uint32

	// sLimit is when to stop looking for offset/length copies. The inputMargin
	// lets us use a fast path for emitLiteral in the main loop, while we are
	// looking for copies.
	sLimit := len(src) - inputMargin

	// Bail if we can't compress to at least this.
	// This also guarantees we can always emit the longest codes.
	dstLimit := len(src) + len(dst) - 11

	// nextEmit is where in src the next emitLiteral should start from.
	// We don't emit literals until we have found a match.
	nextEmit := 0

	// The encoded form must start with a literal, as there are no previous
	// bytes to copy, so we start looking for hash matches at s == 1.
	s := 1

	repeat := 1
	if debug {
		fmt.Println("encodeBlockGo: Starting encode")
	}
	for {
		// Offset in src of a candidate, at least 4 bytes in length.
		candidate := 0

		// This is the maximum offset we can encode...
		minSrcPos := s - (2 << 20) - 65535

		// Search for matches
		for {
			if s > sLimit {
				goto emitRemainder
			}
			// Load 4 bytes.
			cv := binary.LittleEndian.Uint32(src[s:])

			hash := hash4(cv, tableBits)
			candidate = int(table[hash])
			table[hash] = uint32(s)

			if candidate >= minSrcPos && cv == binary.LittleEndian.Uint32(src[candidate:]) {
				break
			}

			// Move to next input byte
			s++
			minSrcPos++
		}

		// A 4-byte match has been found.
		// We'll later see if more than 4 bytes match.

		// Base is where our match starts.
		base := s

		// This is the offset of the match
		offset := s - candidate

		// Extend the 4-byte match as long as possible.
		candidate += 4
		s += 4
		for s < len(src) {
			if src[s] != src[candidate] {
				break
			}
			candidate++
			s++
		}
		length := s - base

		// We can now emit what we have found and any pending literals.
		// The decision tree for final encoding is close to optimal,
		// but there are corner cases where a slightly more optimal encodings,
		// or where encoding isn't better than emitting literals.

		// Check if we have any literals we must emit.
		if nextEmit != base {
			// Grab the literals we must emit before the match
			literals := src[nextEmit:base]

			// Check if we can fuse the literals with the copy
			// Second check can be omitted at a minor compression loss.
			canFuse := (len(literals) <= 3 || (offset <= 65535+64 && len(literals) <= 4)) && offset >= 64
			if canFuse {
				if offset <= 65535+64 {
					dst = emitCopyLits2(dst, literals, offset, length)
					// In cases where offset is <= 1024 and length is between 12 and 18 a literal+copy1 is 1 byte less.
					// The gain of adding this case it typically very small.
				} else {
					dst = emitCopy3(dst, offset, length, literals)
				}
				if debug {
					fmt.Println(base-len(literals), "Fused Copy - literals:", len(literals), "length:", length, "offset:", offset, "d-after:", len(dst))
				}
				// Set to 0, since we emitted the copy.
				length = 0
			} else {
				// Emit literals separately.
				// Bail if we will exceed the maximum size.
				// We will not exceed dstLimit with the other encodings.
				if len(dst)+len(literals) > dstLimit {
					return nil
				}
				dst = emitLiterals(dst, literals)
				if debug {
					fmt.Println(base-len(literals), "Literals:", len(literals), "d-after:", len(dst))
				}
			}
		}
		if length > 0 {
			if offset == repeat {
				dst = emitRepeat(dst, length)
			} else if offset <= 1024 {
				dst = emitCopy1(dst, offset, length)
			} else if offset <= 65535+64 {
				dst = emitCopy2(dst, offset, length)
			} else {
				dst = emitCopy3(dst, offset, length, nil)
			}
			if debug {
				fmt.Println(base, "Copy - length:", length, "offset:", offset, "d-after:", len(dst))
			}
		}
		// Update repeat value and next emit point
		repeat = offset
		nextEmit = s

		// Check our limits...
		if s > sLimit {
			goto emitRemainder
		}
		if len(dst) > dstLimit {
			// Do we have space for more, if not bail.
			return nil
		}

		// Index from base+1 to the end of match.
		// We don't need 'base' any more, so we can use that for indexing
		base++
		for base < s {
			h := hash4(binary.LittleEndian.Uint32(src[base:]), tableBits)
			table[h] = uint32(base)
			base++
		}
	}

emitRemainder:
	if nextEmit < len(src) {
		// Bail if we exceed the maximum size.
		if len(dst)+len(src)-nextEmit > dstLimit {
			return nil
		}
		dst = emitLiterals(dst, src[nextEmit:])
	}
	return dst
}

// hash4 returns the hash of the lowest 4 bytes of u to fit in a hash table with h bits.
// Preferably h should be a constant and should always be <32.
func hash4(u uint32, h uint8) uint32 {
	const prime4bytes = 2654435761
	return (u * prime4bytes) >> ((32 - h) & 31)
}

// emitLiterals will append a number of literals with encoding to dst.
func emitLiterals(dst, lits []byte) []byte {
	// 0-28: Length 1 -> 29
	// 29: Length (Read 1) + 1
	// 30: Length (Read 2) + 1
	// 31: Length (Read 3) + 1
	if len(lits) == 0 {
		return dst
	}

	const tagLiteral = 0

	// Emit length 1 -> 29
	if len(lits) < 30 {
		dst = append(dst, tagLiteral|uint8(len(lits)-1)<<3)
		return append(dst, lits...)
	}

	// For the remaining, we output length minus 30.
	n := uint32(len(lits)) - 30

	// Value 29 - One extra byte
	if n < 256 {
		dst = append(dst, tagLiteral|uint8(29)<<3)
		dst = append(dst, uint8(n))
		return append(dst, lits...)
	}

	// Value 30 - Two extra bytes
	if n < 65536 {
		var tmp [2]byte
		dst = append(dst, tagLiteral|uint8(30)<<3)
		binary.LittleEndian.PutUint16(tmp[:], uint16(n))
		dst = append(dst, tmp[:]...)
		return append(dst, lits...)
	}

	// Value 31, 3 extra bytes
	var tmp [4]byte
	dst = append(dst, tagLiteral|uint8(31)<<3)
	binary.LittleEndian.PutUint32(tmp[:], n)

	// Only add 3 lowest bytes.
	dst = append(dst, tmp[:3]...)
	return append(dst, lits...)
}

// emitRepeat writes a repeat chunk and returns the number of bytes written.
// Length must be at least 1.
func emitRepeat(dst []byte, length int) []byte {
	// Repeat offset, make length cheaper

	// The repeat tag is 0 (literals+repeat), plus bit 3 set.
	const tagRepeat = 0 | 4

	// Length is encoded as length - 1.
	length--
	if length < 29 {
		return append(dst, uint8(length)<<3|tagRepeat)
	}
	// The following subtracts 30 from length.
	length -= 29

	// Value 29 - One extra byte
	if length < 256 {
		dst = append(dst, (uint8(29)<<3)|tagRepeat)
		return append(dst, uint8(length))
	}

	// Value 30 - Two extra bytes
	if length < 65536 {
		var tmp [2]byte
		dst = append(dst, (uint8(30)<<3)|tagRepeat)
		binary.LittleEndian.PutUint16(tmp[:], uint16(length))
		return append(dst, tmp[:]...)
	}

	// Value 31, 3 extra bytes
	var tmp [4]byte
	dst = append(dst, (uint8(31)<<3)|tagRepeat)
	binary.LittleEndian.PutUint32(tmp[:], uint32(length))

	// Only add 3 lowest bytes.
	return append(dst, tmp[:3]...)
}

// emitCopy1 encodes a match with 10 bit offset. Length must be at least 4.
func emitCopy1(dst []byte, offset, length int) []byte {
	const tagCopy1 = 1

	// Minimum offset is 1
	offset--
	// See if we can store the length as-is.
	if length <= 18 {
		var tmp [2]byte
		x := uint16(offset<<6) | uint16(length-4)<<2 | tagCopy1
		binary.LittleEndian.PutUint16(tmp[:], x)
		return append(dst, tmp[:]...)
	}

	// Encode with 1 byte extended length...
	if length <= 273 {
		var tmp [3]byte
		x := uint16(offset<<6) | (uint16(15)<<2 | tagCopy1)
		binary.LittleEndian.PutUint16(tmp[:], x)
		tmp[2] = uint8(length - 18)
		return append(dst, tmp[:]...)
	}

	// Store as length 18 match + repeat the rest.
	var tmp [2]byte
	x := uint16(offset<<6) | uint16(14)<<2 | tagCopy1
	binary.LittleEndian.PutUint16(tmp[:], x)
	dst = append(dst, tmp[:]...)
	return emitRepeat(dst, length-18)
}

// emitCopy2 encodes a match with 16 bit offset. Length must be at least 4.
func emitCopy2(dst []byte, offset, length int) []byte {
	// Remove initial length of 4
	length -= 4
	if length < 0 {
		panic(fmt.Sprintf("invalid length %d", length))
	}

	const tagCopy2 = 2

	// Encode offset. Minimum offset is 64.
	offset -= 64
	var offsetEnc [2]byte
	offsetEnc[1] = uint8(offset >> 8)
	offsetEnc[0] = uint8(offset)

	if length <= 60 {
		dst = append(dst, uint8(length)<<2|tagCopy2)
		return append(dst, offsetEnc[:]...)
	}

	// The following subtracts further 60 from length.
	length -= 60

	// Value 61 - one byte length.
	if length < 256 {
		dst = append(dst, tagCopy2|uint8(61)<<2)
		dst = append(dst, offsetEnc[:]...)
		return append(dst, uint8(length))
	}

	// Value 62 - Two extra bytes length.
	if length < 65536 {
		var tmp [2]byte
		dst = append(dst, tagCopy2|uint8(62)<<2)
		dst = append(dst, offsetEnc[:]...)
		binary.LittleEndian.PutUint16(tmp[:], uint16(length))
		return append(dst, tmp[:]...)
	}

	// Value 63, 3 extra bytes length
	var tmp [4]byte
	dst = append(dst, tagCopy2|uint8(63)<<2)
	dst = append(dst, offsetEnc[:]...)
	binary.LittleEndian.PutUint32(tmp[:], uint32(length))

	// Only add 3 lowest bytes.
	return append(dst, tmp[:3]...)
}

// emitCopy3 encodes a match with 22 bit offset. Length must be at least 4.
func emitCopy3(dst []byte, offset, length int, lits []byte) []byte {
	length -= 4
	if length < 0 {
		panic(fmt.Sprintf("invalid length %d", length))
	}
	// Tag 3 with bit 3 set.
	const tagCopy3 = 3 | 4

	// Encode offset. Minimum offset is 65536.
	offset -= 65536

	// Add tag+copy3 bit at bottom.
	encoded := uint32(tagCopy3)
	// Add literal count
	encoded |= uint32(len(lits)) << 3
	// Add offset.
	encoded |= uint32(offset) << 11

	// Add 6 bit length and write encoded to output.
	var encodedBytes [4]byte
	if length <= 60 {
		encoded |= uint32(length) << 5
		binary.LittleEndian.PutUint32(encodedBytes[:], encoded)
		return append(append(dst, encodedBytes[:]...), lits...)
	}

	// The following subtracts further 60 from length (64 in total)
	length -= 60

	// Value 61 - one byte length.
	if length < 256 {
		encoded |= uint32(61) << 5
		binary.LittleEndian.PutUint32(encodedBytes[:], encoded)
		dst = append(dst, encodedBytes[:]...)
		return append(append(dst, uint8(length)), lits...)
	}

	// Value 62 - Two extra bytes length.
	if length < 65536 {
		encoded |= uint32(62) << 5
		binary.LittleEndian.PutUint32(encodedBytes[:], encoded)
		dst = append(dst, encodedBytes[:]...)
		var tmp [2]byte
		binary.LittleEndian.PutUint16(tmp[:], uint16(length))
		return append(append(dst, tmp[:]...), lits...)
	}

	// Value 63, 3 extra bytes length
	var tmp [4]byte
	encoded |= uint32(63) << 5
	binary.LittleEndian.PutUint32(encodedBytes[:], encoded)
	dst = append(dst, encodedBytes[:]...)
	binary.LittleEndian.PutUint32(tmp[:], uint32(length))

	// Only add 3 lowest bytes.
	return append(append(dst, tmp[:3]...), lits...)
}

// emitCopyLits2 encodes 1 to 4 literals and a match with 16 bit offset.
// Length must be at least 4.
func emitCopyLits2(dst, lits []byte, offset, length int) []byte {
	// Emit as literal + 2 byte offset code.
	// If longer than 11 use repeat for remaining.
	length -= 4

	// Encode offset. Minimum offset is 64.
	offset -= 64

	// Base tag is 3, with bit 3 un-set
	const tagCopyLits2 = 3

	// Longer than 11...
	// Append length 11 match, with the literal count.
	if length > 7 {
		dst = append(dst, tagCopyLits2|uint8(7<<5)|uint8(len(lits)-1)<<3)

		// Append offset
		var tmp [2]byte
		binary.LittleEndian.PutUint16(tmp[:], uint16(offset))
		dst = append(dst, tmp[:]...)

		// Append literals
		dst = append(dst, lits...)

		// Emit remaining as repeats
		return emitRepeat(dst, length-7)
	}

	// Add copy length and literal count.
	dst = append(dst, tagCopyLits2|uint8(length<<5)|uint8(len(lits)-1)<<3)

	// Append offset
	var tmp [2]byte
	binary.LittleEndian.PutUint16(tmp[:], uint16(offset))
	dst = append(dst, tmp[:]...)

	// Append literals
	return append(dst, lits...)
}

// EncodeBlockDict is a reference encoder of MinLZ blocks that use the dictionary d (SPEC_DICT.md 2):
// of type 5 if entries is set and it copies an entry of the phrase book, otherwise of type 3.
// It returns a type 0 block for an empty src, and one that stores src if a block of type 3 or 5 would be bigger than src
// after its header, which SPEC.md 1.1 forbids. So a block of type 3 or 5 can be up to 3 bytes larger than storing src.
// Like EncodeBlock, it is written for readability, not for speed nor size.
func EncodeBlockDict(d *Dict, src []byte, entries bool) ([]byte, error) {
	b, _, err := encodeBlockDict(d, src, entries)
	return b, err
}

// encodeBlockDict is EncodeBlockDict, and also returns how often it wrote each form, for tests.
func encodeBlockDict(d *Dict, src []byte, entries bool) ([]byte, map[string]int, error) {
	switch {
	case d == nil:
		return nil, nil, errors.New("no dictionary")
	case d.repeat == 0:
		return nil, nil, errNotParsed
	case entries && !d.phrases:
		return nil, nil, errors.New("the dictionary has no phrase book")
	case len(src) > maxBlockSize-len(d.content):
		return nil, nil, fmt.Errorf("content of %d bytes plus %d bytes above 8 MiB", len(d.content), len(src))
	case len(src) == 0:
		// Blocks of types 3 and 5 decode to at least 1 byte (SPEC_DICT.md 2.2).
		return []byte{0}, nil, nil
	}
	e := dictEncoder{d: d, phrases: entries, used: map[string]int{}}
	body := e.encode(src)
	if len(body) > len(src) {
		return encodeUncompressed(nil, src), nil, nil
	}
	typ := 3
	if e.entries > 0 {
		typ = 5
	}
	dst := binary.AppendUvarint([]byte{0}, uint64(typ<<24|len(src)))
	return append(dst, body...), e.used, nil
}

// dictEncoder encodes a block that follows the content of a dictionary.
type dictEncoder struct {
	d *Dict
	// phrases is set for type 5: the block may copy entries, and has no repeats of 26-29 bytes.
	phrases bool
	// byFirst holds the numbers of the entries that start with each byte, in order.
	byFirst [256][]int
	entries int
	// used counts the forms written, so tests can check that they write all of them.
	used map[string]int
}

// encode returns the block, after its header, that outputs src after the content.
func (e *dictEncoder) encode(src []byte) []byte {
	const (
		tableBits = 16
		maxOffset = 65536 + 1<<21 - 1 // of copy3
		// Entries shorter than this cost at least as much as their literals.
		minEntry = 3
	)
	if e.phrases {
		for i, ent := range e.d.entries {
			if len(ent) > 0 {
				e.byFirst[ent[0]] = append(e.byFirst[ent[0]], i)
			}
		}
	}
	// Positions count from the start of the content, which matches can reach into (SPEC_DICT.md 2.1).
	buf := append(slices.Clip(e.d.content), src...)
	start := len(e.d.content)
	table := slices.Repeat([]int{-1}, 1<<tableBits)
	hashAt := func(i int) uint32 { return hash4(binary.LittleEndian.Uint32(buf[i:]), tableBits) }
	s, nextEmit, repeat, indexed := start, start, e.d.repeat, 0
	var dst []byte
	for s < len(buf) {
		// Index every position before s, the content's first.
		for ; indexed < s && indexed+4 <= len(buf); indexed++ {
			table[hashAt(indexed)] = indexed
		}
		num, elen := e.entryAt(buf[s:])
		offset, length := 0, 0
		if s+4 <= len(buf) {
			if c := table[hashAt(s)]; c >= 0 && s-c <= maxOffset && bytes.Equal(buf[c:c+4], buf[s:s+4]) {
				offset, length = s-c, 4
				for s+length < len(buf) && buf[c+length] == buf[s+length] {
					length++
				}
			}
		}
		switch {
		case elen >= minEntry && elen >= length:
			dst = e.emitEntry(dst, buf[nextEmit:s], num)
			s += elen
		case length > 0:
			if s-offset < start {
				e.used["copy from the content"]++
				if s-offset+length > start {
					e.used["copy into the block"]++
				}
			}
			if s == start && offset == repeat {
				e.used["repeat at the block start"]++
			}
			dst = e.emitCopy(dst, buf[nextEmit:s], offset, length, repeat)
			repeat = offset
			s += length
		default:
			s++
			continue
		}
		nextEmit = s
	}
	return emitLiterals(dst, buf[nextEmit:])
}

// entryAt returns the number and length of the longest entry that b starts with, the lowest number if several are,
// or a length of 0.
func (e *dictEncoder) entryAt(b []byte) (num, n int) {
	if !e.phrases || len(b) == 0 {
		return 0, 0
	}
	for _, i := range e.byFirst[b[0]] {
		if ent := e.d.entries[i]; len(ent) > n && bytes.HasPrefix(b, ent) {
			num, n = i, len(ent)
		}
	}
	return num, n
}

// emitEntry emits the literals lits and entry num of type 5, with the literals fused when the forms allow (SPEC_DICT.md 2.5).
func (e *dictEncoder) emitEntry(dst, lits []byte, num int) []byte {
	if len(lits) > 4 || num >= 1<<14 {
		dst = emitLiterals(dst, lits)
		lits = nil
	}
	// The tag is a repeat with a length value of 25-28, which the entry number follows, then the literals.
	var value int
	var v []byte
	switch {
	case len(lits) > 0 && num < 64:
		value, v = 25, []byte{byte(num) | byte(len(lits)-1)<<6}
	case len(lits) > 0:
		value, v = 27, binary.LittleEndian.AppendUint16(nil, uint16(num|(len(lits)-1)<<14))
	case num < 256:
		value, v = 26, []byte{byte(num)}
	default:
		value, v = 28, binary.LittleEndian.AppendUint16(nil, uint16(num))
	}
	e.entries++
	e.used[fmt.Sprintf("entry value %d with %d literals", value, len(lits))]++
	dst = append(append(dst, byte(value<<3|4)), v...)
	return append(dst, lits...)
}

// emitCopy emits the literals lits and a copy of length bytes at offset, as EncodeBlock does.
func (e *dictEncoder) emitCopy(dst, lits []byte, offset, length, repeat int) []byte {
	if len(lits) > 0 && offset >= 64 && (len(lits) <= 3 || offset <= 65535+64 && len(lits) <= 4) {
		if offset > 65535+64 {
			return emitCopy3(dst, offset, length, lits)
		}
		// The repeat that continues a fused copy2 of more than 11 bytes may need two in type 5.
		dst = emitCopyLits2(dst, lits, offset, min(length, 11))
		if length > 11 {
			dst = e.emitRepeat(dst, length-11)
		}
		return dst
	}
	dst = emitLiterals(dst, lits)
	switch {
	case offset == repeat:
		return e.emitRepeat(dst, length)
	case offset <= 1024:
		// A copy1 of more than 273 bytes continues with a repeat of more than 255, which type 5 keeps.
		return emitCopy1(dst, offset, length)
	case offset <= 65535+64:
		return emitCopy2(dst, offset, length)
	}
	return emitCopy3(dst, offset, length, nil)
}

// emitRepeat emits a repeat. Type 5 has no length values for repeats of 26-29 bytes, so they are two repeats,
// the first of 22 bytes, which avoids repeats of 1 and 2 bytes (SPEC_DICT.md 2.5, Appendix B).
func (e *dictEncoder) emitRepeat(dst []byte, length int) []byte {
	if e.phrases && length >= 26 && length <= 29 {
		e.used["repeat of 26-29 bytes as two"]++
		dst = emitRepeat(dst, 22)
		length -= 22
	}
	return emitRepeat(dst, length)
}
