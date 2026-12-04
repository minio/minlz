package dec_clean

import (
	"encoding/binary"
	"errors"
)

// ErrCorrupt reports that the input is invalid.
var ErrCorrupt = errors.New("minlz: corrupt input")

// MinLZDecodeBlock decodes src into dst.
// If dst is too small or nil, it will be extended.
func MinLZDecodeBlock(dst, src []byte) ([]byte, error) {
	if len(src) <= 1 {
		if len(src) == 0 {
			return nil, ErrCorrupt
		}
		if src[0] == 0 {
			// Size 0 block.
			return dst[:0], nil
		}
	}
	if src[0] == 0 {
		return dst[:0], ErrCorrupt
	}
	src = src[1:]
	dLen, n := binary.Uvarint(src)
	if n <= 0 || dLen > 8<<20 {
		return nil, ErrCorrupt
	}
	if dLen == 0 {
		// Uncompressed...
		return append(dst[:0], src[n:]...), nil
	}

	block := src[n:]
	if dLen <= uint64(cap(dst)) {
		dst = dst[:dLen]
	} else {
		dst = make([]byte, dLen)
	}
	n = minLZDecodeSimple(dst, block)
	if n != len(dst) {
		return dst, ErrCorrupt
	}
	return dst, nil
}

// decodedLen returns the length of the decoded block and the number of bytes
// that the length header occupied.
func decodedLen(src []byte) (blockLen, headerLen int, err error) {
	v, n := binary.Uvarint(src)
	if n <= 0 || v > 8<<20 {
		return 0, 0, ErrCorrupt
	}
	return int(v), n, nil
}

// minLZDecodeSimple writes the decoding of src to dst. It assumes that the varint-encoded
// length of the decompressed bytes has already been read, and that len(dst)
// equals that length.
//
// It returns 0 on success or a decodeErrCodeXxx error code on failure.
func minLZDecodeSimple(dst, src []byte) int {
	var d, s, length int
	offset := 1
	afterRepeat := false

	const (
		tagLiteral = 0x00
		tagCopy1   = 0x01
		tagCopy2   = 0x02

		minCopy2Offset       = 64
		minCopy3Offset       = 65536
		decodeErrCodeCorrupt = 1
	)

	load8 := func(b []byte, i int) byte {
		return b[i]
	}

	load16 := func(b []byte, i int) uint16 {
		return binary.LittleEndian.Uint16(b[i:])
	}

	load32 := func(b []byte, i int) uint32 {
		return binary.LittleEndian.Uint32(b[i:])
	}

	store32 := func(b []byte, idx int, v uint32) {
		binary.LittleEndian.PutUint32(b[idx:], v)
	}

	// As long as we can read at least 11 bytes... (longest code possible +4 lits)
	for s < len(src)-11 {
		// Maximum input needed.

		switch load8(src, s) & 0x03 {
		case tagLiteral:
			v := load8(src, s)
			if afterRepeat && v&4 != 0 {
				litCount := int((v>>3)&1) + 1
				length = int(v>>4) + 4
				s++
				if len(dst)-d < 4 {
					return decodeErrCodeCorrupt
				}
				store32(dst, d, load32(src, s))
				d += litCount
				s += litCount
				goto docopy
			}
			x := v >> 3
			switch {
			case x < 29:
				s++
				length = int(x) + 1
			case x == 29: // 1 byte length
				length = 30 + int(load8(src, s+1))
				s += 2
			case x == 30: // 2 byte length
				length = 30 + int(load16(src, s+1))
				s += 3
			default:
				// case x == 31: // 3 byte length
				// Load as 32 bit and shift down.
				length = 30 + int(load32(src, s)>>8)
				s += 4
			}
			if v&4 != 0 {
				afterRepeat = true
				goto docopy
			}
			afterRepeat = false
			if length > len(dst)-d || length > len(src)-s {
				return decodeErrCodeCorrupt
			}

			copy(dst[d:], src[s:s+length])
			d += length
			s += length
			continue

		case tagCopy1:
			afterRepeat = false
			length = int(load8(src, s)) >> 2 & 15
			offset = int(load16(src, s)>>6) + 1
			if length == 15 {
				// Extended length with 1 byte
				length = int(load8(src, s+2)) + 18
				s += 3
			} else {
				length += 4
				s += 2
			}
		case tagCopy2:
			afterRepeat = false
			length = int(load8(src, s)) >> 2
			offset = int(load16(src, s+1))
			if length <= 60 {
				length += 4
				s += 3
			} else {
				switch length {
				case 61: // 1 byte + 64
					length = int(load8(src, s+3)) + 64
					s += 4
				case 62: // 2 bytes + 64
					length = int(load16(src, s+3)) + 64
					s += 5
				case 63: // 3 bytes + 64
					// Load as 32 bit and shift down.
					length = int(load32(src, s+2)>>8) + 64
					s += 6
				}
			}
			offset += minCopy2Offset
		case 0x3:
			afterRepeat = false
			val := load32(src, s)
			isCopy3 := val&4 != 0
			litLen := int(val>>3) & 3
			if !isCopy3 {
				length = 4 + int(val>>5)&7
				offset = int(val>>8)&65535 + minCopy2Offset
				s += 3
				litLen++
			} else {
				lengthTmp := (val >> 5) & 63
				offset = int(val>>11) + minCopy3Offset
				switch {
				case lengthTmp < 61:
					length = int(lengthTmp) + 4
					s += 4
				case lengthTmp == 61:
					length = int(load8(src, s+4)) + 64
					s += 5
				case lengthTmp == 62:
					length = int(load16(src, s+4)) + 64
					s += 6
				case lengthTmp == 63:
					length = int(load32(src, s+3)>>8) + 64
					s += 7
				default:
					panic("unreachable")
				}
			}
			if litLen > 0 {
				if len(dst)-d < 4 {
					return decodeErrCodeCorrupt
				}
				// We will always have room to read
				store32(dst, d, load32(src, s))
				s += litLen
				d += litLen
			}
		}
	docopy:
		if d < offset || length > len(dst)-d {
			return decodeErrCodeCorrupt
		}

		// Copy from an earlier sub-slice of dst to a later sub-slice.
		// If no overlap, use the built-in copy:
		if offset > length {
			copy(dst[d:d+length], dst[d-offset:])
			d += length
			continue
		}

		// Unlike the built-in copy function, this byte-by-byte copy always runs
		// forwards, even if the slices overlap. Conceptually, this is:
		//
		// d += forwardCopy(dst[d:d+length], dst[d-offset:])
		//
		// We align the slices into a and b and show the compiler they are the same size.
		// This allows the loop to run without bounds checks.
		a := dst[d : d+length]
		b := dst[d-offset:]
		b = b[:len(a)]
		for i := range a {
			a[i] = b[i]
		}
		d += length
	}

	// Remaining with extra checks...
	for s < len(src) {
		switch load8(src, s) & 0x03 {
		case tagLiteral:
			v := load8(src, s)
			if afterRepeat && v&4 != 0 {
				litCount := int((v>>3)&1) + 1
				length = int(v>>4) + 4
				s++
				if litCount > len(dst)-d || s+litCount > len(src) {
					return decodeErrCodeCorrupt
				}
				copy(dst[d:], src[s:s+litCount])
				d += litCount
				s += litCount
				goto doCopy2
			}
			x := v >> 3
			switch {
			case x < 29:
				s++
				length = int(x + 1)
			case x == 29:
				s += 2
				if s > len(src) {
					return decodeErrCodeCorrupt
				}
				length = int(uint32(src[s-1]) + 30)
			case x == 30:
				s += 3
				if s > len(src) {
					return decodeErrCodeCorrupt
				}
				length = int(uint32(src[s-2]) | uint32(src[s-1])<<8 + 30)
			default:
				//			case x == 31:
				s += 4
				if s > len(src) {
					return decodeErrCodeCorrupt
				}
				length = int(uint32(src[s-3]) | uint32(src[s-2])<<8 | uint32(src[s-1])<<16 + 30)
			}

			if v&4 != 0 {
				afterRepeat = true
				goto doCopy2
			}
			afterRepeat = false

			if length > len(dst)-d || length > len(src)-s {
				return decodeErrCodeCorrupt
			}

			copy(dst[d:], src[s:s+length])
			d += length
			s += length

			continue

		case tagCopy1:
			afterRepeat = false
			s += 2
			if s > len(src) {
				return decodeErrCodeCorrupt
			}

			length = int(src[s-2]) >> 2 & 15
			offset = int(load16(src, s-2)>>6) + 1
			if length == 15 {
				s++
				if s > len(src) {
					return decodeErrCodeCorrupt
				}
				length = int(src[s-1]) + 18
			} else {
				length += 4
			}
		case tagCopy2:
			afterRepeat = false
			s += 3
			if uint(s) > uint(len(src)) {
				return decodeErrCodeCorrupt
			}
			length = int(src[s-3]) >> 2
			offset = int(uint32(src[s-2]) | uint32(src[s-1])<<8)
			if length <= 60 {
				length += 4
			} else {
				switch length {
				case 61:
					s++
					if uint(s) > uint(len(src)) {
						return decodeErrCodeCorrupt
					}
					length = int(src[s-1]) + 64
				case 62:
					s += 2
					if uint(s) > uint(len(src)) {
						return decodeErrCodeCorrupt
					}
					length = int(src[s-2]) | int(src[s-1])<<8 + 64
				case 63:
					s += 3
					if s > len(src) {
						return decodeErrCodeCorrupt
					}
					length = int(src[s-3]) | int(src[s-2])<<8 | int(src[s-1])<<16 + 64
				}
			}
			offset += minCopy2Offset
		case 0x3:
			afterRepeat = false
			s += 4
			if s > len(src) {
				return decodeErrCodeCorrupt
			}
			val := load32(src, s-4)
			isCopy3 := val&4 != 0
			litLen := int(val>>3) & 3
			if !isCopy3 {
				length = 4 + int(val>>5)&7
				offset = int(val>>8)&65535 + minCopy2Offset
				s--
				litLen++
			} else {
				lengthTmp := (val >> 5) & 63
				offset = int(val>>11) + minCopy3Offset
				if lengthTmp >= 61 {
					switch lengthTmp {
					case 61:
						s++
						if s > len(src) {
							return decodeErrCodeCorrupt
						}
						length = int(src[s-1]) + 64
					case 62:
						s += 2
						if s > len(src) {
							return decodeErrCodeCorrupt
						}
						length = (int(src[s-2]) | int(src[s-1])<<8) + 64
					default:
						s += 3
						if s > len(src) {
							return decodeErrCodeCorrupt
						}
						length = int(src[s-3]) | int(src[s-2])<<8 | int(src[s-1])<<16 + 64
					}
				} else {
					length = int(lengthTmp + 4)
				}
			}

			if litLen > 0 {
				if litLen > len(dst)-d || s+litLen > len(src) {
					return decodeErrCodeCorrupt
				}
				copy(dst[d:], src[s:s+litLen])
				d += litLen
				s += litLen
			}
		}

	doCopy2:
		if offset <= 0 || d < offset || length > len(dst)-d {
			return decodeErrCodeCorrupt
		}

		// Copy from an earlier sub-slice of dst to a later sub-slice.
		// If no overlap, use the built-in copy:
		if offset > length {
			copy(dst[d:d+length], dst[d-offset:])
			d += length
			continue
		}

		// Unlike the built-in copy function, this byte-by-byte copy always runs
		// forwards, even if the slices overlap. Conceptually, this is:
		//
		// d += forwardCopy(dst[d:d+length], dst[d-offset:])
		//
		// We align the slices into a and b and show the compiler they are the same size.
		// This allows the loop to run without bounds checks.
		a := dst[d : d+length]
		b := dst[d-offset:]
		b = b[:len(a)]
		for i := range a {
			a[i] = b[i]
		}
		d += length
	}
	if d != len(dst) {
		return decodeErrCodeCorrupt
	}
	return 0
}
