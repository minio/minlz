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

package reference

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/klauspost/compress/huff0"
)

// ParsedSearchTable is the result of decoding a 0x45 or 0x46 chunk.
//
// Table holds the reduced packed bitmap (length = 1 << (BaseTableSize -
// Reductions - 3)). Look up a candidate value with the Contains method.
type ParsedSearchTable struct {
	Cfg        SearchConfig
	Reductions uint8
	Table      []byte
}

// ParseSearchInfoChunk parses a 0x44 chunk payload (the bytes after the
// 4-byte chunk header).
func ParseSearchInfoChunk(payload []byte) (SearchConfig, error) {
	cfg, _, err := parseConfig(payload)
	return cfg, err
}

// ParseSearchTableChunk parses a 0x45 chunk payload (the bytes after the
// 4-byte chunk header). The bitmap CRC is verified.
func ParseSearchTableChunk(payload []byte) (ParsedSearchTable, error) {
	cfg, off, err := parseConfig(payload)
	if err != nil {
		return ParsedSearchTable{}, err
	}
	if off >= len(payload) {
		return ParsedSearchTable{}, fmt.Errorf("minlz: 0x45 chunk too short for reductions")
	}
	reductions := payload[off]
	off++
	if cfg.BaseTableSize <= reductions+3 {
		return ParsedSearchTable{}, fmt.Errorf("minlz: invalid reductions %d for baseTableSize %d", reductions, cfg.BaseTableSize)
	}
	expectedSize := 1 << (cfg.BaseTableSize - reductions - 3)
	if off+4+expectedSize > len(payload) {
		return ParsedSearchTable{}, fmt.Errorf("minlz: 0x45 chunk too short: have %d, need %d", len(payload), off+4+expectedSize)
	}
	storedCRC := binary.LittleEndian.Uint32(payload[off:])
	off += 4
	table := payload[off : off+expectedSize]
	if crc32c(table) != storedCRC {
		return ParsedSearchTable{}, fmt.Errorf("minlz: 0x45 CRC mismatch")
	}
	// Copy the table so callers can hold onto it independently of payload.
	out := make([]byte, len(table))
	copy(out, table)
	return ParsedSearchTable{Cfg: cfg, Reductions: reductions, Table: out}, nil
}

// ParseSearchTableCompressedChunk parses a 0x46 chunk payload. All four
// dispositions (huff0 table 0..15, raw 16, RLE 17, sparse 18) are accepted.
// The bitmap CRC is verified after reconstruction.
func ParseSearchTableCompressedChunk(payload []byte) (ParsedSearchTable, error) {
	cfg, off, err := parseConfig(payload)
	if err != nil {
		return ParsedSearchTable{}, err
	}
	if off+1+4+2 > len(payload) {
		return ParsedSearchTable{}, fmt.Errorf("minlz: 0x46 chunk too short for header")
	}
	reductions := payload[off]
	off++
	if cfg.BaseTableSize <= reductions+3 {
		return ParsedSearchTable{}, fmt.Errorf("minlz: invalid reductions %d for baseTableSize %d", reductions, cfg.BaseTableSize)
	}
	storedCRC := binary.LittleEndian.Uint32(payload[off:])
	off += 4
	log2bs := payload[off]
	off++
	tc := payload[off]
	off++

	if log2bs < huff0BlockSizeLog2Min || log2bs > huff0BlockSizeLog2Max {
		return ParsedSearchTable{}, fmt.Errorf("minlz: invalid huff0 block log2 %d", log2bs)
	}
	if tc > 16 {
		return ParsedSearchTable{}, fmt.Errorf("minlz: huff0 table count %d exceeds 16", tc)
	}
	expectedSize := 1 << (cfg.BaseTableSize - reductions - 3)
	blockSize := 1 << log2bs
	if expectedSize%blockSize != 0 {
		return ParsedSearchTable{}, fmt.Errorf("minlz: bitmap size %d not divisible by huff0 block size %d", expectedSize, blockSize)
	}
	nBlocks := expectedSize / blockSize
	if nBlocks > 16 {
		return ParsedSearchTable{}, fmt.Errorf("minlz: huff0 block count %d exceeds 16", nBlocks)
	}

	// Parse huff0 tables.
	scratches := make([]*huff0.Scratch, tc)
	rem := payload[off:]
	for i := range tc {
		sc, after, herr := huff0.ReadTable(rem, nil)
		if herr != nil {
			return ParsedSearchTable{}, fmt.Errorf("minlz: huff0 ReadTable[%d]: %w", i, herr)
		}
		scratches[i] = sc
		rem = after
	}

	// Decode each sub-block.
	bitmap := make([]byte, expectedSize)
	for i := range nBlocks {
		if len(rem) < 1 {
			return ParsedSearchTable{}, fmt.Errorf("minlz: 0x46 sub-block %d disposition truncated", i)
		}
		ti := rem[0]
		rem = rem[1:]
		dst := bitmap[i*blockSize : (i+1)*blockSize]
		switch {
		case ti <= 15:
			if int(ti) >= int(tc) {
				return ParsedSearchTable{}, fmt.Errorf("minlz: sub-block %d references missing table %d", i, ti)
			}
			n, src, nerr := readUvarintBlob(rem)
			if nerr != nil {
				return ParsedSearchTable{}, fmt.Errorf("minlz: sub-block %d: %w", i, nerr)
			}
			rem = rem[n:]
			out, derr := scratches[ti].Decompress4X(src, blockSize)
			if derr != nil {
				return ParsedSearchTable{}, fmt.Errorf("minlz: sub-block %d decompress: %w", i, derr)
			}
			if len(out) != blockSize {
				return ParsedSearchTable{}, fmt.Errorf("minlz: sub-block %d decompressed length %d != %d", i, len(out), blockSize)
			}
			copy(dst, out)
		case ti == dispRaw:
			if len(rem) < blockSize {
				return ParsedSearchTable{}, fmt.Errorf("minlz: sub-block %d raw payload truncated", i)
			}
			copy(dst, rem[:blockSize])
			rem = rem[blockSize:]
		case ti == dispRLE:
			if len(rem) < 1 {
				return ParsedSearchTable{}, fmt.Errorf("minlz: sub-block %d RLE payload truncated", i)
			}
			fill := rem[0]
			rem = rem[1:]
			for k := range dst {
				dst[k] = fill
			}
		case ti == dispSparse:
			n, src, nerr := readUvarintBlob(rem)
			if nerr != nil {
				return ParsedSearchTable{}, fmt.Errorf("minlz: sub-block %d: %w", i, nerr)
			}
			rem = rem[n:]
			// dst is already zero (bitmap was just allocated). Decoder OR-s in set bits.
			if derr := decodeSparseBitTable(dst, src); derr != nil {
				return ParsedSearchTable{}, fmt.Errorf("minlz: sub-block %d sparse: %w", i, derr)
			}
		default:
			return ParsedSearchTable{}, fmt.Errorf("minlz: sub-block %d invalid disposition %d", i, ti)
		}
	}
	if len(rem) != 0 {
		return ParsedSearchTable{}, fmt.Errorf("minlz: 0x46 chunk has %d trailing bytes", len(rem))
	}
	if crc32c(bitmap) != storedCRC {
		return ParsedSearchTable{}, fmt.Errorf("minlz: 0x46 CRC mismatch")
	}
	return ParsedSearchTable{Cfg: cfg, Reductions: reductions, Table: bitmap}, nil
}

// ParseRemoteBlockRefChunk parses a 0x47 chunk payload (the bytes after the
// 4-byte chunk header). The first wire offset is absolute, subsequent ones
// are positive deltas (SPEC_SEARCH.md section 2.3). Returned Offset values
// are absolute. maxBlockSize is the maximum block size of the sidecar stream.
// With dictRef the first reference is to the dictionary chunk of the stream, whose size field is maxBlockSize
// (SPEC_DICT.md 3.5). The others are to blocks of 1 to maxBlockSize bytes.
func ParseRemoteBlockRefChunk(payload []byte, maxBlockSize int, dictRef bool) ([]RemoteBlockRef, error) {
	if len(payload) == 0 {
		return nil, fmt.Errorf("minlz: 0x47 empty payload")
	}
	var refs []RemoteBlockRef
	var prev uint64
	first := true
	for len(payload) > 0 {
		wireOff, no := binary.Uvarint(payload)
		if no <= 0 {
			return nil, fmt.Errorf("minlz: 0x47 offset uvarint truncated")
		}
		payload = payload[no:]
		miss, nm := binary.Uvarint(payload)
		if nm <= 0 {
			return nil, fmt.Errorf("minlz: 0x47 max-actual uvarint truncated")
		}
		switch {
		case miss > uint64(maxBlockSize):
			return nil, fmt.Errorf("minlz: 0x47 size field %d above the maximum block size %d", miss, maxBlockSize)
		case first && dictRef:
			if miss != uint64(maxBlockSize) {
				return nil, fmt.Errorf("minlz: 0x47 chunk doesn't start with the reference to the dictionary chunk: size field %d, not %d", miss, maxBlockSize)
			}
		case miss == uint64(maxBlockSize):
			return nil, fmt.Errorf("minlz: 0x47 block size 0 is not 1 to %d", maxBlockSize)
		}
		payload = payload[nm:]
		var abs uint64
		if first {
			abs = wireOff
			first = false
		} else {
			// A delta that wraps around 64 bits also gives an offset at or below the one before.
			if abs = prev + wireOff; abs <= prev {
				return nil, fmt.Errorf("minlz: 0x47 delta %d breaks ascending order", wireOff)
			}
		}
		refs = append(refs, RemoteBlockRef{Offset: abs, MaxMinusActualLen: miss})
		prev = abs
	}
	return refs, nil
}

// SidecarStream is a stream of a sidecar (SPEC_SEARCH.md 1.1).
type SidecarStream struct {
	// Identifier is the data of its stream identifier, which is that of its main stream.
	// It is nil for an empty stream of only an EOF chunk.
	Identifier []byte
	// Dict is set if the identifier has the dictionary flag.
	// DictRef is then the offset of the dictionary chunk in the main stream (SPEC_DICT.md 3.5).
	Dict    bool
	DictRef uint64
	// Blocks are the references to the blocks of the main stream.
	Blocks []RemoteBlockRef
	// EOF is the data of its EOF chunk, or nil if it has none.
	EOF []byte
}

// ParseSidecar parses the sidecar b and returns its streams. It doesn't parse their search tables.
// Each stream of a concatenation, the last one too, ends with its EOF chunk, which is empty or holds one varint (SPEC.md 4.6).
// After an identifier with the dictionary flag, only 0x44 chunks may come before the first 0x47 chunk,
// which starts with the reference to the dictionary chunk. That chunk outputs nothing,
// so the size field of the reference is the maximum block size (SPEC_DICT.md 3.5, A.3).
func ParseSidecar(b []byte) ([]SidecarStream, error) {
	var streams []SidecarStream
	cur := -1            // the index of the stream after its identifier, up to its EOF chunk
	maxBlock := 0        // of the identifier of the current stream
	wantDictRef := false // the reference to the dictionary chunk is still to come
	for len(b) > 0 {
		if len(b) < 4 {
			return nil, errors.New("sidecar ends in a chunk header")
		}
		typ, n := b[0], int(b[1])|int(b[2])<<8|int(b[3])<<16
		if n > len(b)-4 {
			return nil, fmt.Errorf("chunk type %#x of %d bytes past the end of the sidecar", typ, n)
		}
		data := b[4 : 4+n]
		b = b[4+n:]
		if wantDictRef && typ != ChunkSearchInfo && typ != ChunkRemoteBlockRef {
			return nil, fmt.Errorf("chunk type %#x before the reference to the dictionary chunk", typ)
		}
		search := typ >= ChunkSearchInfo && typ <= ChunkRemoteBlockRef
		if cur < 0 && (search || typ <= maxNonSkippableChunk && typ != ChunkStreamID && typ != ChunkEOF) {
			return nil, fmt.Errorf("chunk type %#x outside a stream", typ)
		}
		switch {
		case typ == ChunkStreamID:
			// Each stream of a concatenation has its EOF chunk (SPEC.md 4.6).
			if cur >= 0 {
				return nil, errors.New("stream identifier before the EOF chunk of the stream before")
			}
			id, err := parseStreamID(data)
			if err != nil {
				return nil, err
			}
			streams = append(streams, SidecarStream{Identifier: bytes.Clone(data), Dict: id.dict})
			cur, maxBlock, wantDictRef = len(streams)-1, id.maxBlock, id.dict
		case typ == ChunkEOF:
			// The size it holds is checked against the output where that is known (DecodeSidecar).
			if _, k := binary.Uvarint(data); n > 0 && k != n {
				return nil, fmt.Errorf("EOF chunk of %d bytes is not one varint", n)
			}
			if cur < 0 {
				streams = append(streams, SidecarStream{})
				cur = len(streams) - 1
			}
			streams[cur].EOF = append([]byte{}, data...)
			cur = -1
		case typ == ChunkRemoteBlockRef:
			refs, err := ParseRemoteBlockRefChunk(data, maxBlock, wantDictRef)
			if err != nil {
				return nil, err
			}
			if wantDictRef {
				streams[cur].DictRef, refs, wantDictRef = refs[0].Offset, refs[1:], false
			}
			streams[cur].Blocks = append(streams[cur].Blocks, refs...)
		case search:
		case typ <= maxNonSkippableChunk || typ >= minUserNonSkippableChunk && typ <= maxUserNonSkippableChunk:
			return nil, fmt.Errorf("chunk type %#x in a sidecar", typ)
		}
	}
	if wantDictRef {
		return nil, errors.New("sidecar ends before the reference to the dictionary chunk")
	}
	if cur > 0 {
		return nil, errors.New("the last stream of a concatenation has no EOF chunk")
	}
	return streams, nil
}

// DecodeSidecar decodes the chunks of the main stream main that the sidecar side references, and returns their output.
// It reads each stream of the sidecar as ReadStreamDicts reads a stream, with the referenced chunks in place of the references:
// the reference to the dictionary chunk must be to a 0x21 or 0x22 chunk, and a 0x22 chunk resolves to the application's
// dictionaries dicts (SPEC_DICT.md 3.2, 3.5).
// The other references must be to blocks, whose output has the size that the reference gives.
// It parses all of side first, and returns no output if side doesn't parse (ParseSidecar).
// On an error in reading the streams, it returns the output of the chunks before the error.
func DecodeSidecar(side, main []byte, dicts []*Dict) ([]byte, error) {
	streams, err := ParseSidecar(side)
	if err != nil {
		return nil, err
	}
	s := streamReader{out: &bytes.Buffer{}, dicts: dicts}
	for _, st := range streams {
		if err := s.sidecarStream(st, main); err != nil {
			return s.out.Bytes(), err
		}
	}
	return s.out.Bytes(), nil
}

// sidecarStream reads the stream st of a sidecar, with the chunks of main that it references.
func (s *streamReader) sidecarStream(st SidecarStream, main []byte) error {
	if st.Identifier != nil {
		if err := s.chunk(ChunkStreamID, st.Identifier); err != nil {
			return err
		}
	}
	if st.Dict {
		typ, data, err := chunkAt(main, st.DictRef)
		if err != nil {
			return err
		}
		if typ != ChunkDict && typ != ChunkDictID {
			return fmt.Errorf("reference to the dictionary chunk at %d, which is of type %#x", st.DictRef, typ)
		}
		if err := s.chunk(typ, data); err != nil {
			return err
		}
	}
	for _, ref := range st.Blocks {
		typ, data, err := chunkAt(main, ref.Offset)
		if err != nil {
			return err
		}
		switch typ {
		case ChunkUncompressed, ChunkMinLZBlock, ChunkMinLZCompCRC, ChunkMinLZSIMD:
		default:
			return fmt.Errorf("reference to a block at %d, which is a chunk of type %#x", ref.Offset, typ)
		}
		size := s.size
		if err := s.chunk(typ, data); err != nil {
			return err
		}
		if got, want := s.size-size, uint64(s.maxBlock)-ref.MaxMinusActualLen; got != want {
			// The output of the block is not the output of a chunk before the error.
			s.out.Truncate(s.out.Len() - int(got))
			return fmt.Errorf("block at %d outputs %d bytes, its reference %d", ref.Offset, got, want)
		}
	}
	if st.EOF != nil {
		// The size is the size of the output of the blocks, as in the EOF chunk of the main stream, or 0,
		// the output of the sidecar itself, which only has skippable chunks after its identifiers. Writers give 0.
		if v, n := binary.Uvarint(st.EOF); v == 0 && n == len(st.EOF) {
			return s.chunk(ChunkEOF, nil)
		}
		return s.chunk(ChunkEOF, st.EOF)
	}
	return nil
}

// Contains reports whether the MatchLen-byte prefix of needle could be present
// in the indexed block. Returns false if needle is shorter than MatchLen, or
// when the bit is definitely absent. A true result allows for false positives
// (the table is a Bloom-style summary, not a membership proof).
func (p ParsedSearchTable) Contains(needle []byte) bool {
	if len(needle) < int(p.Cfg.MatchLen) {
		return false
	}
	val := readLE64Pad(needle[:p.Cfg.MatchLen])
	h := HashValue(val, p.Cfg.BaseTableSize, p.Cfg.MatchLen)
	mask := uint32(1)<<(p.Cfg.BaseTableSize-p.Reductions) - 1
	h &= mask
	return p.Table[h>>3]&(1<<(h&7)) != 0
}

// parseConfig parses the leading 3+prefixSize bytes of a 0x44/0x45/0x46 chunk
// payload and returns the parsed config plus the number of bytes consumed.
func parseConfig(payload []byte) (SearchConfig, int, error) {
	if len(payload) < 3 {
		return SearchConfig{}, 0, fmt.Errorf("minlz: search chunk payload too short for config")
	}
	cfg := SearchConfig{
		TableType:     payload[0],
		MatchLen:      payload[1],
		BaseTableSize: payload[2],
	}
	if cfg.MatchLen < 1 || cfg.MatchLen > 8 {
		return cfg, 0, fmt.Errorf("minlz: matchLen %d out of range 1..8", cfg.MatchLen)
	}
	if cfg.BaseTableSize < 8 || cfg.BaseTableSize > 23 {
		return cfg, 0, fmt.Errorf("minlz: baseTableSize %d out of range 8..23", cfg.BaseTableSize)
	}
	off := 3
	switch cfg.TableType {
	case TableTypeNoPrefix:
	case TableTypeBytePrefix:
		if off+8 > len(payload) {
			return cfg, 0, fmt.Errorf("minlz: byte-prefix data truncated")
		}
		cfg.PrefixBytes = append([]byte(nil), payload[off:off+8]...)
		off += 8
	case TableTypeMaskPrefix:
		if off+32 > len(payload) {
			return cfg, 0, fmt.Errorf("minlz: mask-prefix data truncated")
		}
		copy(cfg.PrefixMask[:], payload[off:off+32])
		off += 32
	case TableTypeLongPrefix:
		if off+2 > len(payload) {
			return cfg, 0, fmt.Errorf("minlz: long-prefix header truncated")
		}
		k := int(payload[off]) + 1
		off++
		cfg.Extras = payload[off]
		off++
		if int(cfg.MatchLen)+int(cfg.Extras) > 16 {
			return cfg, 0, fmt.Errorf("minlz: matchLen+extras must be <= 16, got matchLen=%d extras=%d", cfg.MatchLen, cfg.Extras)
		}
		if off+k > len(payload) {
			return cfg, 0, fmt.Errorf("minlz: long-prefix data truncated (need %d)", k)
		}
		cfg.LongPrefix = append([]byte(nil), payload[off:off+k]...)
		off += k
	default:
		return cfg, 0, fmt.Errorf("minlz: unknown table type %d", cfg.TableType)
	}
	return cfg, off, nil
}

// readUvarintBlob reads a uvarint length L from src, then a slice of L bytes.
// Returns the total bytes consumed (length-prefix + payload) and the payload.
func readUvarintBlob(src []byte) (int, []byte, error) {
	n, nl := binary.Uvarint(src)
	if nl <= 0 {
		return 0, nil, fmt.Errorf("uvarint length truncated")
	}
	if n > uint64(len(src)-nl) {
		return 0, nil, fmt.Errorf("uvarint length %d exceeds remaining %d", n, len(src)-nl)
	}
	return nl + int(n), src[nl : nl+int(n)], nil
}

// decodeSparseBitTable populates dst (assumed pre-zeroed) from src using the
// sparse-bit-table format of SPEC_SEARCH.md 2.2.1.
func decodeSparseBitTable(dst, src []byte) error {
	totalBits := len(dst) * 8
	pos := 0
	gap := 0
	for _, b := range src {
		gap += int(b)
		if b == 255 {
			continue
		}
		pos += gap
		if pos >= totalBits {
			return fmt.Errorf("sparse position %d out of range (max %d)", pos, totalBits-1)
		}
		dst[pos>>3] |= 1 << (pos & 7)
		pos++
		gap = 0
	}
	if gap != 0 {
		return fmt.Errorf("sparse trailing gap %d without terminator", gap)
	}
	return nil
}
