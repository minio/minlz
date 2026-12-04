package enc_clean

import (
	"encoding/binary"
	"math/bits"
)

const (
	ErrBlockTooLarge = -1
	ErrDstTooSmall   = -2
)

// EncodeMinLZBlock encodes a src to a guaranteed-large-enough dst.
//
// It also assumes that len(dst) >= MaxEncodedLen(len(src)).
// level is currently ignored.
func EncodeMinLZBlock(dst, src []byte, level int) (d int) {
	if n := MaxEncodedLen(len(src)); n < 0 {
		return ErrBlockTooLarge
	} else if len(dst) < n {
		return ErrDstTooSmall
	}

	const minNonLiteralBlockSize = 16
	if len(src) < minNonLiteralBlockSize {
		return encodeUncompressed(dst, src)
	}

	dst[0] = 0
	d = 1
	// The block starts with the varint-encoded length of the decompressed bytes.
	d += binary.PutUvarint(dst[d:], uint64(len(src)))
	n := encodeMinLZBlock(dst, src)

	if n > 0 {
		return d + n
	}
	// Not compressible, emit as uncompressed.
	return encodeUncompressed(dst, src)
}

const (
	tagLiteral    = 0x00
	tagRepeat     = 0x00 | (1 << 2)
	tagCopy1      = 0x01
	tagCopy2      = 0x02
	tagCopy3      = 0x03 | 4
	tagCopy2Fused = 0x03

	// Internal use only
	copyLitBits = 2

	maxCopy1Offset = 1024

	minCopy2Offset = 64
	maxCopy2Offset = minCopy2Offset + 65535 // 2MiB
	copy2LitMaxLen = 7 + 4                  // max length

	maxCopy3Lits = 1<<copyLitBits - 1

	MaxBlockSize = 8 << 20
)

func load8(b []byte, i int) byte {
	return b[i]
}

func load16(b []byte, i int) uint16 {
	return binary.LittleEndian.Uint16(b[i:])
}

func load32(b []byte, i int) uint32 {
	return binary.LittleEndian.Uint32(b[i:])
}

func load64(b []byte, i int) uint64 {
	return binary.LittleEndian.Uint64(b[i:])
}

func store8(b []byte, idx int, v uint8) {
	b[idx] = v
}

func store16(b []byte, idx int, v uint16) {
	binary.LittleEndian.PutUint16(b[idx:], v)
}

func store32(b []byte, idx int, v uint32) {
	binary.LittleEndian.PutUint32(b[idx:], v)
}

// emitLiteral writes a literal chunk and returns the number of bytes written.
//
// It assumes that:
//
//	dst is long enough to hold the encoded bytes
//	0 <= len(lit) && len(lit) <= math.MaxUint32
func emitLiteral(dst, lit []byte) int {
	// 0-28: Length 1 -> 29
	// 29: Length (Read 1) + 1
	// 30: Length (Read 2) + 1
	// 31: Length (Read 3) + 1
	if len(lit) == 0 {
		return 0
	}
	i, n := 0, uint(len(lit)-1)

	switch {
	case n < 29:
		store8(dst, 0, uint8(n)<<3|tagLiteral)
		i = 1
	case n < 1<<8+29:
		store8(dst, 1, uint8(n-29))
		store8(dst, 0, 29<<3|tagLiteral)
		i = 2
	case n < 1<<16+29:
		n -= 29
		dst[2] = uint8(n >> 8)
		dst[1] = uint8(n)
		dst[0] = 30<<3 | tagLiteral
		i = 3
	case n < 1<<24+29:
		n -= 29
		dst[3] = uint8(n >> 16)
		dst[2] = uint8(n >> 8)
		dst[1] = uint8(n)
		dst[0] = 31<<3 | tagLiteral
		i = 4
	default:
		panic("literal block too long")
	}
	return i + copy(dst[i:], lit)
}

// emitRepeat writes a repeat chunk and returns the number of bytes written.
func emitRepeat(dst []byte, length int) int {
	// Repeat offset, make length cheaper
	if length < 30 {
		store8(dst, 0, uint8(length-1)<<3|tagRepeat)
		return 1
	}
	length -= 30
	if length < 256 {
		store8(dst, 1, uint8(length>>0))
		store8(dst, 0, 29<<3|tagRepeat)
		return 2
	}

	if length < 65536 {
		dst[2] = uint8(length >> 8)
		dst[1] = uint8(length >> 0)
		dst[0] = 30<<3 | tagRepeat
		return 3
	}
	dst[3] = uint8(length >> 16)
	dst[2] = uint8(length >> 8)
	dst[1] = uint8(length >> 0)
	dst[0] = 31<<3 | tagRepeat
	return 4
}

// encodeCopy3 encodes a copy operation with 24 bit offset.
// length must be at least 1 and < 1<<24
func encodeCopy3(dst []byte, offset, length, lits int) int {
	// Repeat offset, make length cheaper
	length -= 4

	// Encode offset
	var encoded uint32
	encoded = uint32(offset-65536)<<11 | tagCopy3 | uint32(lits<<3)

	if length <= 60 {
		encoded |= uint32(length << 5)
		store32(dst, 0, encoded)
		return 4
	}
	length -= 60
	if length < 256 {
		store8(dst, 4, uint8(length>>0))
		encoded |= 61 << 5
		store32(dst, 0, encoded)
		return 5
	}

	if length < 65536 {
		encoded |= 62 << 5
		dst[5] = uint8(length >> 8)
		dst[4] = uint8(length >> 0)
		store32(dst, 0, encoded)
		return 6
	}
	encoded |= 63 << 5
	dst[6] = uint8(length >> 16)
	dst[5] = uint8(length >> 8)
	dst[4] = uint8(length >> 0)
	store32(dst, 0, encoded)
	return 7
}

// emitCopy writes a copy chunk and returns the number of bytes written.
//
// It assumes that:
//
//	dst is long enough to hold the encoded bytes
func emitCopy(dst []byte, offset, length int) int {
	if offset > maxCopy2Offset {
		// return encodeCopy3(dst, offset, length, 0) expanded...
		// Repeat offset, make length cheaper
		length -= 4

		// Encode offset
		var encoded uint32
		encoded = uint32(offset-65536)<<11 | tagCopy3

		if length <= 60 {
			encoded |= uint32(length << 5)
			store32(dst, 0, encoded)
			return 4
		}
		length -= 60
		if length < 256 {
			dst[4] = uint8(length >> 0)
			encoded |= 61 << 5
			store32(dst, 0, encoded)
			return 5
		}

		if length < 65536 {
			encoded |= 62 << 5
			store16(dst[:], 4, uint16(length))
			store32(dst, 0, encoded)
			return 6
		}
		encoded |= 63 << 5
		dst[6] = uint8(length >> 16)
		dst[5] = uint8(length >> 8)
		dst[4] = uint8(length >> 0)
		store32(dst, 0, encoded)
		return 7
	}

	// Small offset. Use copy1
	if offset <= maxCopy1Offset {
		offset--
		if length < 15+4 {
			x := uint16(offset<<6) | uint16(length-4)<<2 | tagCopy1
			store16(dst, 0, x)
			return 2
		}
		if length < 256+18 {
			x := uint16(offset<<6) | (uint16(15)<<2 | tagCopy1)
			store16(dst, 0, x)
			dst[2] = uint8(length - 18)
			return 3
		}
		// Encode as Copy1 and repeat
		x := uint16(offset<<6) | uint16(14)<<2 | tagCopy1
		store16(dst, 0, x)
		return 2 + emitRepeat(dst[2:], length-18)
	}

	return encodeCopy2(dst, offset, length)
}

// encodeCopy2 encodes a length and returns the number of bytes written.
func encodeCopy2(dst []byte, offset, length int) int {
	// Repeat offset, make length cheaper
	length -= 4
	offset -= minCopy2Offset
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

// emitCopyLits2 emit 2 byte offset copy with literals.
// len(lits) must be 1 - 4.
// The caller should only call when the offset can contain a literal encoding.
// Longer copies are emitted as copy+repeat.
func emitCopyLits2(dst, lits []byte, offset, length int) int {
	offset -= minCopy2Offset
	// Emit as literal + 2 byte offset code.
	// If longer than 11 use repeat for remaining.
	length -= 4
	const copy2LitMaxLenRaw = copy2LitMaxLen - 4
	if length > copy2LitMaxLenRaw {
		store16(dst, 1, uint16(offset))
		store8(dst, 0, tagCopy2Fused|uint8((copy2LitMaxLenRaw)<<5)|uint8(len(lits)-1)<<3)
		n := copy(dst[3:], lits) + 3
		return n + emitRepeat(dst[n:], length-copy2LitMaxLenRaw)
	}
	store16(dst, 1, uint16(offset))
	store8(dst, 0, tagCopy2Fused|uint8(length<<5)|uint8(len(lits)-1)<<3)
	return copy(dst[3:], lits) + 3
}

// emitRepeatLits writes a repeat-after-repeat with 1-2 embedded literals.
func emitRepeatLits(dst []byte, lits []byte, length int) int {
	litFlag := len(lits) - 1
	dst[0] = byte((length-4)<<4) | byte(litFlag<<3) | tagRepeat
	copy(dst[1:], lits)
	return 1 + len(lits)
}

// emitCopyLits3 emit a 3 byte offset copy with literals.
// len(lits) must be 1 - 3.
// The caller should only call when the offset can contain a literal encoding.
func emitCopyLits3(dst, lits []byte, offset, length int) int {
	n := encodeCopy3(dst, offset, length, len(lits))
	copy(dst[n:], lits)
	return n + len(lits)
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

// encodeUncompressed will add src to dst as uncompressed data and return it.
func encodeUncompressed(dst, src []byte) int {
	if len(src) == 0 {
		dst[0] = 0
		return 1
	}
	dst[0], dst[1] = 0, 0
	return 2 + copy(dst[2:], src)
}

func encodeMinLZBlock(dst, src []byte) (d int) {
	// Initialize the hash table.
	const (
		tableBits      = 15
		maxTableSize   = 1 << tableBits
		skipLog        = 6
		inputMargin    = 8
		maxCopy3Offset = 2<<20 + 65535 // 2MiB
	)

	hashValue := func(u uint64, h uint8) uint32 {
		const prime6bytes = 227718039650203
		return uint32(((u << (64 - 48)) * prime6bytes) >> ((64 - h) & 63))
	}
	// Having values inside the table is ~the same speed as looking up
	// - maybe slightly faster on bigger blocks.
	// We go for the smaller stack allocation for now.
	var table [maxTableSize]uint32

	// sLimit is when to stop looking for offset/length copies. The inputMargin
	// lets us use a fast path for emitLiteral in the main loop, while we are
	// looking for copies.
	sLimit := len(src) - inputMargin

	// Bail if we can't compress to at least this.
	dstLimit := len(src) - len(src)>>5 - 6

	// nextEmit is where in src the next emitLiteral should start from.
	nextEmit := 0

	// The encoded form must start with a literal, as there are no previous
	// bytes to copy, so we start looking for hash matches at s == 1.
	s := 1
	cv := load64(src, s)

	// We search for a repeat at -1, but don't output repeats when nextEmit == 0
	repeat := 1
	lastWasRepeat := false
	for {
		candidate := 0
		for {
			// Next src position to check
			nextS := s + (s-nextEmit)>>skipLog + 4
			if nextS > sLimit {
				goto emitRemainder
			}
			minSrcPos := s - maxCopy3Offset
			hash0 := hashValue(cv, tableBits)
			hash1 := hashValue(cv>>8, tableBits)
			candidate = int(table[hash0])
			candidate2 := int(table[hash1])
			table[hash0] = uint32(s)
			table[hash1] = uint32(s + 1)
			hash2 := hashValue(cv>>16, tableBits)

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

				nLits := base - nextEmit
				matchLen := s - base
				if lastWasRepeat && nLits >= 1 && nLits <= 2 && matchLen >= 4 && matchLen <= 11 {
					d += emitRepeatLits(dst[d:], src[nextEmit:base], matchLen)
				} else if lastWasRepeat && nLits == 0 {
					d += emitCopy(dst[d:], repeat, matchLen)
					lastWasRepeat = false
					nextEmit = s
					if s >= sLimit {
						goto emitRemainder
					}
					cv = load64(src, s)
					continue
				} else {
					d += emitLiteral(dst[d:], src[nextEmit:base])
					d += emitRepeat(dst[d:], matchLen)
				}
				lastWasRepeat = true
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
			if candidate2 >= minSrcPos && uint32(cv>>8) == load32(src, candidate2) {
				table[hash2] = uint32(s + 2)
				candidate = candidate2
				s++
				break
			}
			table[hash2] = uint32(s + 2)
			if candidate >= minSrcPos && uint32(cv>>16) == load32(src, candidate) {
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
				if d+(s-nextEmit) > dstLimit {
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
		lastWasRepeat = false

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
			m2Hash := hashValue(x, tableBits)
			x = x >> 16
			currHash := hashValue(x, tableBits)
			candidate = int(table[currHash])
			table[m2Hash] = uint32(s - 2)
			table[currHash] = uint32(s)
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
