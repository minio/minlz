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
)

const (
	IndexHeader     = "s2idx\x00"
	IndexTrailer    = "\x00xdi2s"
	MaxIndexEntries = 1 << 16

	// IndexDictHeader and IndexDictTrailer are those of 0x41 indexes (SPEC_DICT.md 3.4).
	IndexDictHeader  = "mZIDx\x00"
	IndexDictTrailer = "\x00xDIZm"
	MaxIndexDicts    = 65535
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
		// Dict is the dictionary of the stream of the first block at or after the entry:
		// 0 for none, or n for Dicts[n-1] (SPEC_DICT.md 3.4).
		Dict int
	}
	// Dicts are the dictionaries of a 0x41 index. A 0x40 index has none.
	Dicts          []IndexDict
	estBlockUncomp int64
}

// IndexDict is a dictionary of a 0x41 index (SPEC_DICT.md 3.4).
type IndexDict struct {
	ID uint64
	// Position is the compressed offset of a 0x21 chunk that holds the dictionary, or 0 if none does.
	Position int64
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
	return loadIndex(typ, b)
}

// LoadIndexAfterHeader will load and parse a 0x40 index, after the stream header has been parsed.
func LoadIndexAfterHeader(b []byte) (*Index, error) {
	return loadIndex(ChunkIndex, b)
}

// loadIndex parses the data b of an index chunk of type typ, 0x40 or 0x41.
// A 0x41 index has its own header and trailer, and adds the dictionaries (SPEC_DICT.md 3.4).
func loadIndex(typ byte, b []byte) (*Index, error) {
	var i Index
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
		if v < 0 || v > MaxIndexEntries {
			return nil, fmt.Errorf("invalid entry count: %d", v)
		}
		entries = int(v)
		b = b[n:]
	}
	i.Blocks = make([]struct {
		CompressedOffset   int64
		UncompressedOffset int64
		Dict               int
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
		if b, err = i.loadDicts(b); err != nil {
			return nil, err
		}
	}
	if len(b) < 4+len(trailer) {
		return nil, io.ErrUnexpectedEOF
	}

	// Skip size...
	b = b[4:]

	// Check trailer...
	if !bytes.Equal(b[:len(trailer)], []byte(trailer)) {
		return nil, errors.New("invalid index trailer")
	}
	return &i, nil
}

// loadDicts reads the dictionaries of a 0x41 index, and the dictionary number of each entry,
// from b, and returns the rest of b (SPEC_DICT.md 3.4).
func (i *Index) loadDicts(b []byte) ([]byte, error) {
	count, n := binary.Varint(b)
	switch {
	case n <= 0:
		return nil, errors.New("unable to read the number of dictionaries")
	case count < 0 || count > MaxIndexDicts:
		return nil, fmt.Errorf("invalid number of dictionaries: %d", count)
	}
	b = b[n:]
	for j := range count {
		if len(b) < 8 {
			return nil, io.ErrUnexpectedEOF
		}
		d := IndexDict{ID: binary.LittleEndian.Uint64(b)}
		pos, n := binary.Varint(b[8:])
		switch {
		case n <= 0:
			return nil, fmt.Errorf("unable to read the position of dictionary %d", j+1)
		case pos < 0:
			return nil, fmt.Errorf("negative position %d of dictionary %d", pos, j+1)
		}
		d.Position = pos
		i.Dicts = append(i.Dicts, d)
		b = b[8+n:]
	}
	for j := range i.Blocks {
		v, n := binary.Varint(b)
		switch {
		case n <= 0:
			return nil, fmt.Errorf("unable to read the dictionary number of entry %d", j)
		case v < 0:
			return nil, fmt.Errorf("negative dictionary number %d of entry %d", v, j)
		case v > int64(len(i.Dicts)):
			return nil, fmt.Errorf("dictionary number %d of entry %d above the %d dictionaries", v, j, len(i.Dicts))
		}
		i.Blocks[j].Dict = int(v)
		b = b[n:]
	}
	return b, nil
}

// DecodeEntry decodes src from entry n of the index i to the end of src, with the application's dictionaries dicts,
// and returns the output. The compressed offsets of i count from the start of src.
// The dictionary of the entry is that of the 0x21 chunk at its position, or else the application's;
// 0x22 chunks resolve to the 0x21 chunks read from the entry, then to those at the positions of the dictionaries of i,
// then to the application's (SPEC_DICT.md 3.4).
// Until it reads a stream identifier, it accepts blocks of up to 8 MiB and SIMD blocks,
// and doesn't check the size in EOF chunks (SPEC.md 4.12).
// On an error, it returns the output of the chunks before the error.
func (i *Index) DecodeEntry(src []byte, n int, dicts []*Dict) ([]byte, error) {
	e := i.Blocks[n]
	if e.CompressedOffset > int64(len(src)) {
		return nil, fmt.Errorf("entry %d at offset %d, past the end of %d bytes", n, e.CompressedOffset, len(src))
	}
	s := streamReader{out: &bytes.Buffer{}, dicts: dicts, idx: i, src: src,
		inStream: true, maxBlock: maxBlockSize, simd: true, sizeUnknown: true}
	if e.Dict > 0 {
		var err error
		if d := i.Dicts[e.Dict-1]; d.Position != 0 {
			s.dict, err = d.load(src)
		} else {
			s.dict, err = appDict(dicts, d.ID)
		}
		if err != nil {
			return nil, err
		}
	}
	err := s.read(bytes.NewReader(src[e.CompressedOffset:]))
	return s.out.Bytes(), err
}

// load returns the dictionary of the 0x21 chunk at the position of d in src, which must have the ID of d (SPEC_DICT.md 3.4).
func (d IndexDict) load(src []byte) (*Dict, error) {
	typ, data, err := chunkAt(src, uint64(d.Position))
	if err != nil {
		return nil, err
	}
	if typ != ChunkDict {
		return nil, fmt.Errorf("chunk type %#x at the position %d of dictionary %016x, not a dictionary chunk", typ, d.Position, d.ID)
	}
	dict, err := ParseDict(data)
	if err != nil {
		return nil, fmt.Errorf("dictionary chunk at position %d: %w", d.Position, err)
	}
	if dict.ID() != d.ID {
		return nil, fmt.Errorf("dictionary chunk at position %d holds dictionary %016x, not %016x", d.Position, dict.ID(), d.ID)
	}
	return dict, nil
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
