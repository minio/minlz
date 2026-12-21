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
	"sort"
)

const (
	IndexHeader     = "s2idx\x00"
	IndexTrailer    = "\x00xdi2s"
	MaxIndexEntries = 1 << 16

	// IndexDictHeader and IndexDictTrailer are those of 0x41 indexes (SPEC_DICT.md 3.4).
	IndexDictHeader  = "mZIDx\x00"
	IndexDictTrailer = "\x00xDIZm"
	MaxIndexStreams  = 131072
)

// Index represents a MinLZ index.
type Index struct {
	TotalUncompressed int64 // Total Uncompressed size.
	TotalCompressed   int64 // Total Compressed size if known. Will be -1 if unknown.

	// Compressed -> Uncompressed map of block start positions.
	// Not all blocks will be in here
	Blocks []struct {
		CompressedOffset   int64
		UncompressedOffset int64
	}
	// Streams are the streams that a 0x41 index lists, in the order of their positions. A 0x40 index has none.
	Streams        []IndexStream
	estBlockUncomp int64
}

// IndexStream is a stream that a 0x41 index lists (SPEC_DICT.md 3.4).
type IndexStream struct {
	// Position is the compressed offset of the stream identifier.
	Position int64
	// Identifier is the stream info byte and the extension bytes of the identifier.
	Identifier []byte
	// With the dictionary flag, ID is the ID of the dictionary of the stream, and Size the size of its dictionary chunk,
	// the 4-byte chunk header included, if that is a 0x21 chunk, or 0 if it is a 0x22 chunk.
	ID   uint64
	Size int64
}

// dict reports whether the identifier of s has the dictionary flag.
func (s IndexStream) dict() bool {
	id, err := parseStreamID(append([]byte("MinLz"), s.Identifier...))
	return err == nil && id.dict
}

// startLen returns the size of the identifier chunk and the dictionary chunk of s, chunk headers included.
func (s IndexStream) startLen() int64 {
	n := 4 + int64(len("MinLz")+len(s.Identifier))
	switch {
	case s.Size > 0:
		n += s.Size
	case s.dict():
		n += 4 + 8
	}
	return n
}

// LoadIndex will load and parse a complete index, of chunk type 0x40 or 0x41.
func LoadIndex(b []byte) (*Index, error) {
	if len(b) <= 4+len(IndexHeader)+len(IndexTrailer) {
		return nil, io.ErrUnexpectedEOF
	}
	if b[0] != ChunkIndex && b[0] != ChunkIndexDict {
		return nil, errors.New("unknown chunk type")
	}
	typ := b[0]
	chunkLen := int(b[1]) | int(b[2])<<8 | int(b[3])<<16
	b = b[4:]

	// Validate we have enough...
	if len(b) < chunkLen {
		return nil, io.ErrUnexpectedEOF
	}
	// The above is the standard chunk header.
	// Now parse the rest...
	return loadIndex(typ, b[:chunkLen])
}

// LoadIndexAfterHeader will load and parse a 0x40 index, after the stream header has been parsed.
func LoadIndexAfterHeader(b []byte) (*Index, error) {
	return loadIndex(ChunkIndex, b)
}

// loadIndex parses the data b of an index chunk of type typ, 0x40 or 0x41.
// A 0x41 index has its own header and trailer, and adds the streams (SPEC_DICT.md 3.4).
func loadIndex(typ byte, b []byte) (*Index, error) {
	var i Index
	chunkLen := len(b)
	header, trailer := IndexHeader, IndexTrailer
	if typ == ChunkIndexDict {
		header, trailer = IndexDictHeader, IndexDictTrailer
	}
	if !bytes.HasPrefix(b, []byte(header)) {
		return nil, errors.New("invalid index header")
	}
	b = b[len(header):]

	// Total Uncompressed Size
	if v, n := binary.Varint(b); n <= 0 || v < 0 {
		return nil, errors.New("unable to read uncompressed size")
	} else {
		i.TotalUncompressed = v
		b = b[n:]
	}

	// Total Compressed Size (or -1)
	if v, n := binary.Varint(b); n <= 0 {
		return nil, errors.New("unable to read compressed size")
	} else {
		i.TotalCompressed = v
		b = b[n:]
	}

	// Read Estimated Uncompressed Block Size.
	if v, n := binary.Varint(b); n <= 0 {
		return nil, errors.New("unable to read estimated compressed size")
	} else {
		if v < 0 {
			return nil, fmt.Errorf("invalid estimated uncompressed size: %d", v)
		}
		i.estBlockUncomp = v
		b = b[n:]
	}

	var entries int
	if v, n := binary.Varint(b); n <= 0 {
		return nil, errors.New("unable to read entry count")
	} else {
		b = b[n:]
		// Each entry takes a byte at least, so a short chunk doesn't make many entries.
		if v < 0 || v > MaxIndexEntries || v > int64(len(b)) {
			return nil, fmt.Errorf("invalid entry count: %d", v)
		}
		entries = int(v)
	}
	i.Blocks = make([]struct {
		CompressedOffset   int64
		UncompressedOffset int64
	}, entries)

	if len(b) < 1 {
		return nil, io.ErrUnexpectedEOF
	}
	hasUncompressed := b[0]
	b = b[1:]
	if hasUncompressed&1 != hasUncompressed {
		return nil, errors.New("invalid has uncompressed value")
	}

	// Add each uncompressed entry
	for idx := range i.Blocks {
		var uOff int64
		if hasUncompressed != 0 {
			// Load delta
			if v, n := binary.Varint(b); n <= 0 {
				return nil, errors.New("unable to load uncompressed delta")
			} else {
				uOff = v
				b = b[n:]
			}
		}

		if idx > 0 {
			prev := i.Blocks[idx-1].UncompressedOffset
			uOff += prev + (i.estBlockUncomp)
			if uOff <= prev {
				return nil, fmt.Errorf("new uncompressed offset %d less than previous %d", uOff, prev)
			}
		}
		if uOff < 0 {
			return nil, errors.New("negative uncompressed offset")
		}
		i.Blocks[idx].UncompressedOffset = uOff
	}

	// Initial compressed size estimate.
	cPredict := i.estBlockUncomp / 2

	// Add each compressed entry
	for idx := range i.Blocks {
		var cOff int64
		if v, n := binary.Varint(b); n <= 0 {
			return nil, errors.New("unable to load delta")
		} else {
			cOff = v
			b = b[n:]
		}

		if idx > 0 {
			// Update compressed size prediction, with half the error.
			cPredictNew := cPredict + cOff/2

			prev := i.Blocks[idx-1].CompressedOffset
			cOff += prev + cPredict
			if cOff <= prev {
				return nil, fmt.Errorf("new compressed offset %d less than previous %d", cOff, prev)
			}
			cPredict = cPredictNew
		}
		if cOff < 0 {
			return nil, errors.New("negative compressed offset")
		}
		i.Blocks[idx].CompressedOffset = cOff
	}
	if typ == ChunkIndexDict {
		var err error
		if b, err = i.loadStreams(b); err != nil {
			return nil, err
		}
	}
	if len(b) < 4+len(trailer) {
		return nil, io.ErrUnexpectedEOF
	}
	// The block size and the trailer end the chunk.
	if len(b) > 4+len(trailer) {
		return nil, fmt.Errorf("%d unexpected bytes in the index chunk", len(b)-4-len(trailer))
	}
	// The block size is the size of the whole chunk, with its header.
	if size := binary.LittleEndian.Uint32(b); size != uint32(4+chunkLen) {
		return nil, fmt.Errorf("invalid block size %d, want %d", size, 4+chunkLen)
	}
	if !bytes.Equal(b[4:], []byte(trailer)) {
		return nil, errors.New("invalid index trailer")
	}
	return &i, nil
}

// loadStreams reads the streams of a 0x41 index from b, checks them and the entries as SPEC_DICT.md A.3 says,
// and returns the rest of b.
func (i *Index) loadStreams(b []byte) ([]byte, error) {
	count, n := binary.Varint(b)
	switch {
	case n <= 0:
		return nil, errors.New("unable to read the number of streams")
	case count < 0 || count > MaxIndexStreams:
		return nil, fmt.Errorf("invalid number of streams: %d", count)
	}
	b = b[n:]
	for j := range count {
		var s IndexStream
		pos, n := binary.Varint(b)
		switch {
		case n <= 0:
			return nil, fmt.Errorf("unable to read the position of stream %d", j)
		case pos < 0:
			return nil, fmt.Errorf("negative position %d of stream %d", pos, j)
		}
		s.Position = pos
		b = b[n:]
		// The identifier is the info byte and the extension bytes that bit 7 announces (SPEC.md 4.1.2).
		l := 1
		for l <= len(b) && b[l-1]&0x80 != 0 {
			l++
		}
		if l > len(b) {
			return nil, fmt.Errorf("identifier of stream %d cut short", j)
		}
		s.Identifier = bytes.Clone(b[:l])
		b = b[l:]
		id, err := parseStreamID(append([]byte("MinLz"), s.Identifier...))
		if err != nil {
			return nil, fmt.Errorf("identifier of stream %d: %w", j, err)
		}
		if id.dict {
			if len(b) < 8 {
				return nil, io.ErrUnexpectedEOF
			}
			s.ID = binary.LittleEndian.Uint64(b)
			size, n := binary.Varint(b[8:])
			switch {
			case n <= 0:
				return nil, fmt.Errorf("unable to read the size of stream %d", j)
			// A 0x21 chunk has its 4-byte header and the 10 bytes of the smallest dictionary,
			// and at most 16777215 bytes after the header.
			case size < 0 || size > 0 && size < 4+10 || size > 4+16777215:
				return nil, fmt.Errorf("invalid size %d of stream %d", size, j)
			}
			s.Size = size
			b = b[8+n:]
		}
		i.Streams = append(i.Streams, s)
	}
	return b, i.checkStreams()
}

// checkStreams checks the listed streams and the entries of a 0x41 index (SPEC_DICT.md A.3).
func (i *Index) checkStreams() error {
	for j, s := range i.Streams {
		if j > 0 {
			prev := i.Streams[j-1]
			switch {
			case s.Position <= prev.Position:
				return fmt.Errorf("position %d of stream %d not above the one before", s.Position, j)
			case s.Position-prev.Position < prev.startLen():
				return fmt.Errorf("identifier and dictionary chunk of stream %d extend past the position of the next", j-1)
			}
		}
		if i.TotalCompressed >= 0 && s.Position >= i.TotalCompressed {
			return fmt.Errorf("position %d of stream %d at or above the compressed size %d", s.Position, j, i.TotalCompressed)
		}
	}
	for j, e := range i.Blocks {
		k := i.streamOf(e.CompressedOffset)
		if k < 0 {
			return fmt.Errorf("entry %d at %d has no listed stream at or below it", j, e.CompressedOffset)
		}
		if s := i.Streams[k]; e.CompressedOffset != s.Position && e.CompressedOffset-s.Position < s.startLen() {
			return fmt.Errorf("entry %d at %d inside the identifier or the dictionary chunk of its stream", j, e.CompressedOffset)
		}
	}
	return nil
}

// streamOf returns the number of the listed stream with the largest position at or below the compressed offset c,
// which is the stream of an entry at c, or -1 if there is none. Positions increase, so it searches them.
func (i *Index) streamOf(c int64) int {
	return sort.Search(len(i.Streams), func(k int) bool { return i.Streams[k].Position > c }) - 1
}

// DecodeEntry decodes src from entry n of the index i to the end of src, with the application's dictionaries dicts,
// and returns the output. The compressed offsets of i count from the start of src.
//
// From an entry of a 0x41 index, it first reads the identifier and the dictionary chunk of the entry's stream at its
// position, and checks that they are what the index lists. It then decodes from the entry as if it had read them,
// and reads on as from the start of the file: it checks no later stream against the index, and 0x22 chunks resolve
// to the application's dictionaries (SPEC_DICT.md 3.2, 3.4).
//
// From an entry of a 0x40 index, it has no dictionary until it reads a stream identifier, accepts blocks of up to
// 8 MiB and SIMD blocks until then, and doesn't check the size in EOF chunks (SPEC.md 4.12).
//
// On an error, it returns the output of the chunks before the error.
func (i *Index) DecodeEntry(src []byte, n int, dicts []*Dict) ([]byte, error) {
	e := i.Blocks[n]
	if e.CompressedOffset > int64(len(src)) {
		return nil, fmt.Errorf("entry %d at offset %d, past the end of %d bytes", n, e.CompressedOffset, len(src))
	}
	s := streamReader{out: &bytes.Buffer{}, dicts: dicts, inStream: true, started: true, pos: e.CompressedOffset}
	if len(i.Streams) == 0 {
		s.maxBlock, s.simd, s.sizeUnknown = maxBlockSize, true, true
	} else {
		k := i.streamOf(e.CompressedOffset)
		st := i.Streams[k]
		s.idx, s.src = i, src
		d, err := s.readListed(k)
		if err == nil && st.dict() && st.Size == 0 {
			d, err = appDict(s.dicts, st.ID)
		}
		if err != nil {
			return nil, err
		}
		id, _ := parseStreamID(append([]byte("MinLz"), st.Identifier...))
		s.maxBlock, s.simd, s.dict = id.maxBlock, id.simd, d
		// From an entry at the identifier, decoding goes on after the dictionary chunk, with the size of the stream known.
		if e.CompressedOffset == st.Position {
			s.pos += st.startLen()
		} else {
			s.sizeUnknown = true
		}
	}
	err := s.read(bytes.NewReader(src[s.pos:]))
	return s.out.Bytes(), err
}

// readListed reads the identifier and the dictionary chunk of listed stream k at its position in s.src, checks that
// they are what the index lists (SPEC_DICT.md A.3), and returns the dictionary of a 0x21 chunk, or else nil.
func (s *streamReader) readListed(k int) (*Dict, error) {
	st := s.idx.Streams[k]
	typ, data, err := chunkAt(s.src, uint64(st.Position))
	if err != nil {
		return nil, fmt.Errorf("listed stream %d: %w", k, err)
	}
	if typ != ChunkStreamID || !bytes.Equal(data, append([]byte("MinLz"), st.Identifier...)) {
		return nil, fmt.Errorf("listed stream %d: no stream identifier %x at position %d", k, st.Identifier, st.Position)
	}
	if !st.dict() {
		return nil, nil
	}
	typ, data, err = chunkAt(s.src, uint64(st.Position)+4+uint64(len(data)))
	if err != nil {
		return nil, fmt.Errorf("listed stream %d: %w", k, err)
	}
	switch {
	case st.Size == 0 && (typ != ChunkDictID || len(data) != 8):
		return nil, fmt.Errorf("listed stream %d: no 0x22 chunk after the identifier", k)
	case st.Size > 0 && (typ != ChunkDict || 4+int64(len(data)) != st.Size):
		return nil, fmt.Errorf("listed stream %d: no 0x21 chunk of %d bytes after the identifier", k, st.Size)
	case binary.LittleEndian.Uint64(data) != st.ID:
		return nil, fmt.Errorf("listed stream %d: dictionary chunk with the ID %016x, not %016x", k, binary.LittleEndian.Uint64(data), st.ID)
	case st.Size == 0:
		return nil, nil
	}
	d, err := ParseDict(data)
	if err != nil {
		return nil, fmt.Errorf("listed stream %d: %w", k, err)
	}
	return d, nil
}

// chunkAt returns the type and the data of the chunk at offset off of b.
func chunkAt(b []byte, off uint64) (byte, []byte, error) {
	if off > uint64(len(b)) || len(b)-int(off) < 4 {
		return 0, nil, fmt.Errorf("no chunk at offset %d of %d bytes", off, len(b))
	}
	b = b[off:]
	n := int(b[1]) | int(b[2])<<8 | int(b[3])<<16
	if n > len(b)-4 {
		return 0, nil, fmt.Errorf("chunk at offset %d ends past the end", off)
	}
	return b[0], b[4 : 4+n], nil
}
