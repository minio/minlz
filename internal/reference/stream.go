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
	"io"
	"math"
	"sort"

	"github.com/zeebo/xxh3"
)

const (
	ChunkLegacyCompressed = 0x00
	ChunkUncompressed     = 0x01
	ChunkMinLZBlock       = 0x02
	ChunkMinLZCompCRC     = 0x03
	ChunkMinLZSIMD        = 0x10
	ChunkIndex            = 0x40
	ChunkIndexDict        = 0x41
	ChunkEOF              = 0x20
	ChunkDict             = 0x21
	ChunkDictID           = 0x22
	ChunkPadding          = 0xfe
	ChunkStreamID         = 0xff

	maxNonSkippableChunk     = 0x3f
	minUserSkippableChunk    = 0x80
	maxUserSkippableChunk    = 0xbf
	minUserNonSkippableChunk = 0xc0
	maxUserNonSkippableChunk = 0xfd
)

// DictMissingError reports a dictionary that a 0x22 chunk or an index entry names by its ID,
// but that the application doesn't have (SPEC_DICT.md 3.2, 3.4).
// It is not an error in the stream.
type DictMissingError struct {
	ID uint64
}

func (e DictMissingError) Error() string {
	return fmt.Sprintf("dictionary %016x is missing", e.ID)
}

// ReadStream is a reference reader of streams, as specified in SPEC.md, and of streams with dictionaries,
// as specified in SPEC_DICT.md. It checks the stream r, and prints debug information to debugOut if it is not nil.
// It has no application dictionaries, so it stops at a 0x22 chunk with a DictMissingError.
// This implementation is not optimized for speed, but for readability.
func ReadStream(r io.Reader, debugOut io.Writer) error {
	return ReadStreamDicts(r, debugOut, nil)
}

// ReadStreamDicts is ReadStream with the application's dictionaries dicts.
// A 0x22 chunk resolves to the dictionary with its ID in dicts, also when another stream embeds a dictionary
// with that ID. If dicts has none, ReadStreamDicts stops there with a DictMissingError (SPEC_DICT.md 3.2).
func ReadStreamDicts(r io.Reader, debugOut io.Writer, dicts []*Dict) error {
	s := streamReader{debugOut: debugOut, dicts: dicts}
	return s.read(r)
}

// DecodeStream reads the stream r as ReadStreamDicts does, and returns its output.
// On an error, it returns the output of the chunks before the error.
func DecodeStream(r io.Reader, dicts []*Dict) ([]byte, error) {
	s := streamReader{out: &bytes.Buffer{}, dicts: dicts}
	err := s.read(r)
	return s.out.Bytes(), err
}

// streamReader reads the chunks of streams. Its zero value reads from the start of a stream.
type streamReader struct {
	debugOut io.Writer
	out      *bytes.Buffer // receives the output, if not nil
	dicts    []*Dict       // the application's dictionaries

	inStream bool // a stream identifier was read, and no EOF since
	maxBlock int  // of the stream identifier
	simd     bool // bit 6 of the stream identifier
	wantDict bool // the identifier has the dictionary flag, and the dictionary chunk comes next
	dict     *Dict
	// size is the output since the stream identifier. After starting at an index entry,
	// it is unknown until the next identifier or EOF chunk (SPEC.md 4.12).
	size        uint64
	sizeUnknown bool

	// pos is the offset of the next chunk, and at that of the chunk being read.
	pos, at int64

	// After starting at an entry of the 0x41 index idx of src, the streams read must agree with idx.
	// listedAt is the listed stream whose identifier was read, until its dictionary chunk (SPEC_DICT.md 3.4, A.3).
	idx      *Index
	src      []byte
	listedAt *IndexStream
}

// println prints debug information to debugOut if it is not nil.
func (s *streamReader) println(args ...any) {
	if s.debugOut != nil {
		_, _ = fmt.Fprintln(s.debugOut, args...)
	}
}

// read reads the chunks of r up to its end.
func (s *streamReader) read(r io.Reader) error {
	var hdr [4]byte
	for {
		// The chunk type, then the chunk length as 3 bytes little endian.
		_, err := io.ReadFull(r, hdr[:1])
		if err == io.EOF {
			if s.wantDict {
				err := errors.New("stream ends after an identifier with the dictionary flag")
				s.println(err)
				return err
			}
			return nil
		}
		if err != nil {
			s.println("Error reading chunk type:", err)
			return err
		}
		if _, err := io.ReadFull(r, hdr[1:]); err != nil {
			s.println("Error reading chunk length:", err)
			return err
		}
		n := int(hdr[1]) | int(hdr[2])<<8 | int(hdr[3])<<16
		// ReadAll grows the data as it reads, so a chunk cut short doesn't allocate its whole length.
		data, err := io.ReadAll(io.LimitReader(r, int64(n)))
		if err == nil && len(data) != n {
			err = io.ErrUnexpectedEOF
		}
		if err != nil {
			s.println("Error reading chunk data", err)
			return err
		}
		s.at, s.pos = s.pos, s.pos+4+int64(n)
		if err := s.chunk(hdr[0], data); err != nil {
			s.println(err)
			return err
		}
	}
}

// chunk reads a chunk of type typ with the data.
func (s *streamReader) chunk(typ byte, data []byte) error {
	s.println("Chunk type:", typ, "Chunk length:", len(data))
	// After a start at an entry, a listed position that decoding reaches holds a stream identifier (SPEC_DICT.md A.3).
	if s.idx != nil {
		if k := s.idx.streamOf(s.pos - 1); k >= 0 && s.idx.Streams[k].Position >= s.at && (s.idx.Streams[k].Position != s.at || typ != ChunkStreamID) {
			return fmt.Errorf("listed stream %d: no stream identifier at position %d", k, s.idx.Streams[k].Position)
		}
	}
	// The stream identifier comes first; an EOF chunk alone is an empty stream.
	if !s.inStream && typ <= maxNonSkippableChunk && typ != ChunkEOF {
		return fmt.Errorf("chunk type %d outside a stream", typ)
	}
	// A sidecar has 0x44 chunks and a 0x47 chunk there instead, and no blocks (SPEC_DICT.md 3.5, A.3).
	if s.wantDict && (typ == ChunkSearchInfo || typ == ChunkRemoteBlockRef) {
		if s.listedAt != nil {
			return fmt.Errorf("chunk type %#x in place of the dictionary chunk of a listed stream", typ)
		}
		s.inStream = false
		if typ == ChunkSearchInfo {
			return nil
		}
		s.wantDict = false
		_, k := binary.Uvarint(data)
		if k <= 0 {
			return errors.New("0x47 chunk of a sidecar: no block offset")
		}
		if size, m := binary.Uvarint(data[k:]); m <= 0 || size != uint64(s.maxBlock) {
			return errors.New("0x47 chunk of a sidecar doesn't start with the reference to the dictionary chunk")
		}
		return nil
	}
	// A dictionary chunk directly follows an identifier with the dictionary flag, and appears nowhere else (SPEC_DICT.md 3.2).
	if isDict := typ == ChunkDict || typ == ChunkDictID; isDict != s.wantDict {
		if isDict {
			return fmt.Errorf("dictionary chunk %#x not directly after an identifier with the dictionary flag", typ)
		}
		return fmt.Errorf("chunk type %#x directly after an identifier with the dictionary flag", typ)
	}
	s.wantDict = false

	switch typ {
	case ChunkLegacyCompressed:
		return errors.New("legacy compressed data is not allowed")
	case ChunkUncompressed:
		if len(data) < 4 {
			return errors.New("uncompressed data too short")
		}
		s.println("Uncompressed data")
		// First 4 bytes are the CRC checksum.
		out := data[4:]
		if err := verifyChecksum(out, binary.LittleEndian.Uint32(data)); err != nil {
			return err
		}
		// The content of the dictionary doesn't count (SPEC_DICT.md 3.3).
		if len(out) > s.maxBlock {
			return fmt.Errorf("uncompressed data too large: %d > %d", len(out), s.maxBlock)
		}
		s.output(out)
	case ChunkMinLZBlock, ChunkMinLZCompCRC:
		if len(data) < 4 {
			return errors.New("compressed data too short")
		}
		s.println("MinLZ compressed data")
		// First 4 bytes are the CRC checksum: of the output in chunk 0x02, and of the block after its size in chunk 0x03.
		checksum, blk := binary.LittleEndian.Uint32(data), data[4:]
		if typ == ChunkMinLZCompCRC {
			_, n := binary.Uvarint(blk)
			if n <= 0 {
				return errors.New("invalid block size")
			}
			if err := verifyChecksum(blk[n:], checksum); err != nil {
				return err
			}
		}
		out, err := s.block(typ, blk)
		if err != nil {
			return err
		}
		if typ == ChunkMinLZBlock {
			if err := verifyChecksum(out, checksum); err != nil {
				return err
			}
		}
		s.output(out)
	case ChunkMinLZSIMD:
		if !s.simd {
			return errors.New("SIMD block in a stream without the SIMD flag")
		}
		if len(data) < 8 {
			return errors.New("SIMD data too short")
		}
		s.println("MinLZ SIMD block")
		// First 8 bytes are the XXH3 hash of the output.
		out, err := s.block(typ, data[8:])
		if err != nil {
			return err
		}
		if got, want := xxh3.Hash(out), binary.LittleEndian.Uint64(data); got != want {
			return fmt.Errorf("hash mismatch: got %016x, want %016x", got, want)
		}
		s.output(out)
	case ChunkEOF:
		s.println("EOF")
		if len(data) > binary.MaxVarintLen64 {
			return fmt.Errorf("EOF chunk length too large (%d)", len(data))
		}
		// Read the varint-encoded length of the decompressed data if set.
		if len(data) != 0 {
			want, n := binary.Uvarint(data)
			if n != len(data) {
				return fmt.Errorf("EOF chunk was not varint-encoded. got %d, want %d", n, len(data))
			}
			if !s.sizeUnknown && want != s.size {
				return fmt.Errorf("stream size mismatch: got %d bytes, want %d", s.size, want)
			}
			s.println("Stream size verified")
		}
		// The dictionary applies up to here (SPEC_DICT.md 3.2). An EOF chunk that follows is an empty stream.
		s.inStream, s.dict, s.size, s.sizeUnknown = false, nil, 0, false
	case ChunkDict:
		if err := s.checkListedDict(typ, data); err != nil {
			return err
		}
		d, err := ParseDict(data)
		if err != nil {
			return fmt.Errorf("dictionary chunk: %w", err)
		}
		s.println("Dictionary:", fmt.Sprintf("%016x", d.ID()), "content:", len(d.content))
		s.dict = d
	case ChunkDictID:
		if err := s.checkListedDict(typ, data); err != nil {
			return err
		}
		if len(data) != 8 {
			return fmt.Errorf("dictionary ID chunk of %d bytes, want 8", len(data))
		}
		d, err := appDict(s.dicts, binary.LittleEndian.Uint64(data))
		if err != nil {
			return err
		}
		s.println("Dictionary ID:", fmt.Sprintf("%016x", d.ID()), "content:", len(d.content))
		s.dict = d
	case ChunkStreamID:
		s.println("Stream identifier")
		if s.idx != nil {
			if err := s.checkIdentifier(data); err != nil {
				return err
			}
		}
		id, err := parseStreamID(data)
		if err != nil {
			return err
		}
		s.maxBlock, s.simd, s.wantDict = id.maxBlock, id.simd, id.dict
		s.inStream, s.dict, s.size, s.sizeUnknown = true, nil, 0, false
		s.println("Max Block Size:", s.maxBlock, "SIMD:", s.simd, "Dictionary:", id.dict)
	case ChunkIndex, ChunkIndexDict:
		// Optional index.
		idx, err := loadIndex(typ, data)
		if err != nil {
			return fmt.Errorf("unable to parse index: %w", err)
		}
		s.println("Loaded index:", idx)
	default:
		// Handle "unknown" chunks.
		// 0x00 -> 0x3f
		if typ <= maxNonSkippableChunk {
			return fmt.Errorf("unknown unskippable block found. id: %d", typ)
		}
		// 0x40 -> 0x7f
		if typ < minUserSkippableChunk {
			s.println("Found internal skippable chunk with id", typ, "length", len(data))
			return nil
		}
		// 0x80 -> 0xbf
		if typ <= maxUserSkippableChunk {
			s.println("Found user skippable chunk with id", typ, "length", len(data))
			return nil
		}
		// 0xc0 -> 0xfd
		if typ <= maxUserNonSkippableChunk {
			return fmt.Errorf("unknown user non-skippable chunk found. id: %d", typ)
		}
		s.println("Found padding, length", len(data))
	}
	return nil
}

// block decodes blk, a block that a chunk of type typ stores without its indicator byte, and returns its output.
// MinLZ chunks hold blocks of type 0, 3 and 5, and SIMD chunks blocks of type 1, 2 and 4.
// Blocks of types 2-5 use the dictionary of the stream, and their output doesn't include its content (SPEC_DICT.md 3.3).
func (s *streamReader) block(typ byte, blk []byte) ([]byte, error) {
	src := append([]byte{0}, blk...)
	btyp, size, rest, ok := blockHeader(src)
	switch {
	case !ok:
		return nil, errors.New("invalid block header")
	case btyp > 5 || (btyp == 1 || btyp == 2 || btyp == 4) != (typ == ChunkMinLZSIMD):
		return nil, fmt.Errorf("block of type %d in chunk type %#x", btyp, typ)
	case btyp >= 2 && s.dict == nil:
		return nil, fmt.Errorf("block of type %d in a stream without a dictionary", btyp)
	case btyp >= 2 && len(s.dict.content)+size > s.maxBlock:
		return nil, fmt.Errorf("dictionary content of %d bytes plus block of %d bytes above the maximum block size %d", len(s.dict.content), size, s.maxBlock)
	case btyp >= 2:
		out, err := DecodeBlockDict(s.dict, src)
		if err == nil {
			s.println("block of type", btyp, "decoded to", len(out), "bytes")
		}
		return out, err
	case size > s.maxBlock:
		return nil, fmt.Errorf("uncompressed data too large: %d > %d", size, s.maxBlock)
	case btyp == 1:
		out, err := DecodeSIMDBlock(src)
		if err == nil {
			s.println("block decoded to", len(out), "bytes")
		}
		return out, err
	case size == 0 || size < len(rest):
		// The compressed size excludes the size header. A size of 0 is not allowed, even with literals.
		return nil, fmt.Errorf("decompressed size %d is 0 or less than compressed size %d", size, len(rest))
	}
	out, err := DecodeBlock(src)
	if err == nil {
		s.println("block decoded to", len(out), "bytes")
	}
	return out, err
}

// output adds the output of a chunk.
func (s *streamReader) output(b []byte) {
	s.size += uint64(len(b))
	if s.out != nil {
		s.out.Write(b)
	}
}

// checkIdentifier checks the stream identifier with the data at s.at, after starting at an entry of the 0x41 index
// s.idx: a listed stream must have the listed identifier, and a stream that the index doesn't list must hold no
// stored entry, from its identifier up to the next listed position (SPEC_DICT.md A.3).
func (s *streamReader) checkIdentifier(data []byte) error {
	s.listedAt = nil
	// Positions and entries increase, so both are searched.
	k := s.idx.streamOf(s.at)
	if k >= 0 && s.idx.Streams[k].Position == s.at {
		st := &s.idx.Streams[k]
		if !bytes.Equal(data, append([]byte("MinLz"), st.Identifier...)) {
			return fmt.Errorf("stream identifier at %d is not the one the index lists", s.at)
		}
		if st.dict() {
			s.listedAt = st
		}
		return nil
	}
	next := int64(math.MaxInt64)
	if k+1 < len(s.idx.Streams) {
		next = s.idx.Streams[k+1].Position
	}
	j := sort.Search(len(s.idx.Blocks), func(j int) bool { return s.idx.Blocks[j].CompressedOffset >= s.at })
	if j < len(s.idx.Blocks) && s.idx.Blocks[j].CompressedOffset < next {
		return fmt.Errorf("entry %d at %d is in the stream at %d, which the index doesn't list", j, s.idx.Blocks[j].CompressedOffset, s.at)
	}
	return nil
}

// checkListedDict checks the dictionary chunk of type typ with the data after the identifier of a listed stream:
// it must be the one the index lists (SPEC_DICT.md A.3).
func (s *streamReader) checkListedDict(typ byte, data []byte) error {
	st := s.listedAt
	s.listedAt = nil
	if st == nil {
		return nil
	}
	var size int64
	if typ == ChunkDict {
		size = 4 + int64(len(data))
	}
	if size != st.Size || len(data) < 8 || binary.LittleEndian.Uint64(data) != st.ID {
		return fmt.Errorf("dictionary chunk at %d is not the one the index lists", s.at)
	}
	return nil
}

// appDict returns the dictionary with the ID id among the application's dictionaries dicts.
func appDict(dicts []*Dict, id uint64) (*Dict, error) {
	for _, d := range dicts {
		if d.ID() == id {
			return d, nil
		}
	}
	return nil, DictMissingError{ID: id}
}

// verifyChecksum checks that want is the masked CRC-32C of b (SPEC.md 3).
func verifyChecksum(b []byte, want uint32) error {
	if c := crc32c(b); c != want {
		return fmt.Errorf("CRC mismatch: got %08x, want %08x", c, want)
	}
	return nil
}

// streamID is what a stream identifier says about its stream.
type streamID struct {
	maxBlock   int
	simd, dict bool
}

// parseStreamID parses the data of a stream identifier chunk (SPEC.md 4.1, SPEC_DICT.md 3.1).
func parseStreamID(b []byte) (streamID, error) {
	const magicBody = "MinLz"
	if len(b) < len(magicBody)+1 {
		return streamID{}, fmt.Errorf("stream identifier of %d bytes", len(b))
	}
	if string(b[:len(magicBody)]) != magicBody {
		return streamID{}, fmt.Errorf("stream identifier mismatch: got %q, want %q", b[:len(magicBody)], magicBody)
	}
	// The stream info follows the magic. Bits 4-5 are ignored.
	info, ext := b[len(magicBody)], b[len(magicBody)+1:]
	// Bit 7 of the info byte announces the first extension byte, and bit 7 of an extension byte the next one (SPEC.md 4.1.2).
	more := info&0x80 != 0
	for i, e := range ext {
		if !more {
			return streamID{}, fmt.Errorf("stream identifier of %d bytes with %d extension bytes", len(b), i)
		}
		// The only flag is the dictionary flag, bit 0 of the first extension byte.
		var supported byte
		if i == 0 {
			supported = 1
		}
		if f := e & 0x7f &^ supported; f != 0 {
			return streamID{}, fmt.Errorf("reserved flags %#x in extension byte %d", f, i+1)
		}
		more = e&0x80 != 0
	}
	switch {
	case more:
		return streamID{}, fmt.Errorf("stream identifier ends before extension byte %d", len(ext)+1)
	case len(ext) > 0 && ext[len(ext)-1]&0x7f == 0:
		return streamID{}, errors.New("the last extension byte sets no flag")
	case info&15 > 13:
		return streamID{}, fmt.Errorf("invalid max block size indicator: %d", info&15)
	}
	return streamID{maxBlock: 1 << (info&15 + 10), simd: info&0x40 != 0, dict: len(ext) > 0 && ext[0]&1 != 0}, nil
}
