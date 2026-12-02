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
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"sort"

	"github.com/zeebo/xxh3"
)

const (
	IndexHeader     = "s2idx\x00"
	IndexTrailer    = "\x00xdi2s"
	maxIndexEntries = 1 << 16
	minIndexDist    = 1 << 20 // Minimum uncompressed distance between entries

	// IndexDictHeader and IndexDictTrailer are the header and trailer of indexes of streams with dictionaries.
	IndexDictHeader  = "mZIDx\x00"
	IndexDictTrailer = "\x00xDIZm"
	maxIndexDicts    = 65535
)

// Index represents an S2/Snappy/MinLZ index.
type Index struct {
	// Total Uncompressed size.
	TotalUncompressed int64

	// Total Compressed size if known. Will be -1 if unknown.
	TotalCompressed int64

	// Offset pairs are pairs of Compressed -> Uncompressed positions.
	// Offsets are stream offsets from first stream byte.
	// It will be safe to start decompressing from any of these offsets.
	// The slice is sorted by offset.
	Offsets []OffsetPair

	// Dicts are the dictionaries of the streams that the index covers, which OffsetPair.Dict numbers from 1.
	// Indexes of streams without dictionaries have none.
	Dicts []IndexDict

	estBlockUncomp int64
	// addDict is the dictionary of the entries that add adds.
	addDict int
}

type OffsetPair struct {
	CompressedOffset   int64
	UncompressedOffset int64
	// Dict is the dictionary that decoding from the offset starts with: Dicts[Dict-1], or none if 0.
	Dict int
}

// IndexDict is a dictionary of the streams that an index covers.
type IndexDict struct {
	// ID is the ID of the dictionary.
	ID uint64
	// Offset is the compressed offset of a dictionary chunk that holds the dictionary, or 0 if there is none.
	Offset int64
}

func (i *Index) reset(maxBlock int) {
	if i == nil {
		return
	}
	for maxBlock < minIndexDist {
		maxBlock *= 2
	}
	i.estBlockUncomp = int64(maxBlock)
	i.TotalCompressed = -1
	i.TotalUncompressed = -1
	if len(i.Offsets) > 0 {
		i.Offsets = i.Offsets[:0]
	}
	i.Dicts, i.addDict = i.Dicts[:0], 0
}

// allocInfos will allocate an empty slice of infos.
func (i *Index) allocInfos(n int) {
	if n > maxIndexEntries {
		panic("n > maxIndexEntries")
	}
	i.Offsets = make([]OffsetPair, 0, n)
}

// add an uncompressed and compressed pair.
// Entries must be sent in order.
func (i *Index) add(compressedOffset, uncompressedOffset int64) error {
	if i == nil {
		return nil
	}
	lastIdx := len(i.Offsets) - 1
	if lastIdx >= 0 {
		latest := i.Offsets[lastIdx]
		if latest.UncompressedOffset > uncompressedOffset {
			return fmt.Errorf("internal error: Earlier uncompressed received (%d > %d)", latest.UncompressedOffset, uncompressedOffset)
		}
		if latest.CompressedOffset > compressedOffset {
			return fmt.Errorf("internal error: Earlier compressed received (%d > %d)", latest.CompressedOffset, compressedOffset)
		}
		if uncompressedOffset == latest.UncompressedOffset {
			// The stream header, user chunks and search tables come before the block
			// at the same offset; point at the block, wherever the writer adds them.
			i.Offsets[lastIdx].CompressedOffset = compressedOffset
			i.Offsets[lastIdx].Dict = i.addDict
			return nil
		}
		if uncompressedOffset-latest.UncompressedOffset < i.estBlockUncomp {
			// Don't add until we have i.estBlockUncomp
			return nil
		}
	}
	i.Offsets = append(i.Offsets, OffsetPair{CompressedOffset: compressedOffset, UncompressedOffset: uncompressedOffset, Dict: i.addDict})
	if len(i.Offsets) > maxIndexEntries {
		// Keep memory from exploding.
		i.reduceLight()
	}
	return nil
}

// Find the offset at or before the wanted (uncompressed) offset.
// If offset is 0 or positive it is the offset from the beginning of the file.
// If the uncompressed size is known, the offset must be within the file.
// If an offset outside the file is requested io.ErrUnexpectedEOF is returned.
// If the offset is negative, it is interpreted as the distance from the end of the file,
// where -1 represents the last byte.
// If offset from the end of the file is requested, but size is unknown,
// ErrUnsupported will be returned.
func (i *Index) Find(offset int64) (compressedOff, uncompressedOff int64, err error) {
	e, err := i.findEntry(offset)
	return e.CompressedOffset, e.UncompressedOffset, err
}

// findEntry returns the entry that Find finds, with its dictionary.
func (i *Index) findEntry(offset int64) (e OffsetPair, err error) {
	if i.TotalUncompressed < 0 {
		return e, ErrCorrupt
	}
	if offset < 0 {
		offset = i.TotalUncompressed + offset
		if offset < 0 {
			return e, io.ErrUnexpectedEOF
		}
	}
	if offset > i.TotalUncompressed {
		return e, io.ErrUnexpectedEOF
	}
	if len(i.Offsets) > 200 {
		n := sort.Search(len(i.Offsets), func(n int) bool {
			return i.Offsets[n].UncompressedOffset > offset
		})
		if n == 0 {
			// The index may omit the (0, 0) entry, so it is implied.
			return e, nil
		}
		return i.Offsets[n-1], nil
	}
	for _, info := range i.Offsets {
		if info.UncompressedOffset > offset {
			break
		}
		e = info
	}
	return e, nil
}

// reduce to stay below maxIndexEntries
func (i *Index) reduce() {
	if len(i.Offsets) < maxIndexEntries {
		return
	}

	// Algorithm, keep 1, remove removeN entries...
	removeN := (len(i.Offsets) + 1) / maxIndexEntries
	src := i.Offsets
	j := 0

	// Each block should be at least 1MB, but don't reduce below 1000 entries.
	for i.estBlockUncomp*(int64(removeN)+1) < minIndexDist && len(i.Offsets)/(removeN+1) > 1000 {
		removeN++
	}
	for idx := 0; idx < len(src); idx++ {
		i.Offsets[j] = src[idx]
		j++
		idx += removeN
	}
	i.Offsets = i.Offsets[:j]
	// Update maxblock estimate.
	i.estBlockUncomp += i.estBlockUncomp * int64(removeN)
}

// reduce to stay below maxIndexEntries
func (i *Index) reduceLight() {
	i.estBlockUncomp *= 2
	src := i.Offsets
	var j int
	for idx := 0; idx < len(src); idx++ {
		base := src[idx]
		i.Offsets[j] = base
		j++
		for idx < len(src) && src[idx].UncompressedOffset-base.UncompressedOffset < i.estBlockUncomp {
			idx++
		}
	}
	i.Offsets = i.Offsets[:j]
}

func (i *Index) appendTo(b []byte, uncompTotal, compTotal int64) []byte {
	if i == nil {
		return nil
	}
	i.reduce()
	var tmp [binary.MaxVarintLen64]byte

	initSize := len(b)
	// We make the start a skippable header+size.
	chunkType, header, trailer := byte(chunkTypeIndex), IndexHeader, IndexTrailer
	if len(i.Dicts) > 0 {
		chunkType, header, trailer = chunkTypeIndexDict, IndexDictHeader, IndexDictTrailer
	}
	b = append(b, chunkType, 0, 0, 0)
	b = append(b, header...)
	// Total Uncompressed size
	n := binary.PutVarint(tmp[:], uncompTotal)
	b = append(b, tmp[:n]...)
	// Total Compressed size
	n = binary.PutVarint(tmp[:], compTotal)
	b = append(b, tmp[:n]...)
	// Put EstBlockUncomp size
	n = binary.PutVarint(tmp[:], i.estBlockUncomp)
	b = append(b, tmp[:n]...)
	// Put length
	n = binary.PutVarint(tmp[:], int64(len(i.Offsets)))
	b = append(b, tmp[:n]...)

	// Check if we should add uncompressed offsets
	var hasUncompressed byte
	for idx, info := range i.Offsets {
		if idx == 0 {
			if info.UncompressedOffset != 0 {
				hasUncompressed = 1
				break
			}
			continue
		}
		if info.UncompressedOffset != i.Offsets[idx-1].UncompressedOffset+i.estBlockUncomp {
			hasUncompressed = 1
			break
		}
	}
	b = append(b, hasUncompressed)

	// Add each entry
	if hasUncompressed == 1 {
		for idx, info := range i.Offsets {
			uOff := info.UncompressedOffset
			if idx > 0 {
				prev := i.Offsets[idx-1]
				uOff -= prev.UncompressedOffset + (i.estBlockUncomp)
			}
			n = binary.PutVarint(tmp[:], uOff)
			b = append(b, tmp[:n]...)
		}
	}

	// Initial compressed size estimate.
	cPredict := i.estBlockUncomp / 2

	for idx, info := range i.Offsets {
		cOff := info.CompressedOffset
		if idx > 0 {
			prev := i.Offsets[idx-1]
			cOff -= prev.CompressedOffset + cPredict
			// Update compressed size prediction, with half the error.
			cPredict += cOff / 2
		}
		b = binary.AppendVarint(b, cOff)
	}

	// The dictionaries, and the dictionary of each entry (SPEC_DICT.md 3.4).
	if len(i.Dicts) > 0 {
		b = binary.AppendVarint(b, int64(len(i.Dicts)))
		for _, d := range i.Dicts {
			b = binary.AppendVarint(binary.LittleEndian.AppendUint64(b, d.ID), d.Offset)
		}
		for _, info := range i.Offsets {
			b = binary.AppendVarint(b, int64(info.Dict))
		}
	}

	// Add Total Size.
	// Stored as fixed size for easier reading.
	binary.LittleEndian.PutUint32(tmp[:], uint32(len(b)-initSize+4+len(trailer)))
	b = append(b, tmp[:4]...)
	// Trailer
	b = append(b, trailer...)

	// Update size
	chunkLen := len(b) - initSize - skippableFrameHeader
	b[initSize+1] = uint8(chunkLen >> 0)
	b[initSize+2] = uint8(chunkLen >> 8)
	b[initSize+3] = uint8(chunkLen >> 16)
	// fmt.Printf("chunklen: 0x%x Uncomp:%d, Comp:%d\n", chunkLen, uncompTotal, compTotal)
	return b
}

// Load a binary index.
// A zero value Index can be used or a previous one can be reused.
func (i *Index) Load(b []byte) ([]byte, error) {
	if len(b) <= 4+len(IndexHeader)+len(IndexTrailer) {
		return b, io.ErrUnexpectedEOF
	}
	header, trailer := IndexHeader, IndexTrailer
	switch b[0] {
	case chunkTypeIndex, legacyIndexChunk:
	case chunkTypeIndexDict:
		header, trailer = IndexDictHeader, IndexDictTrailer
	default:
		return b, ErrCorrupt
	}
	chunkLen := int(b[1]) | int(b[2])<<8 | int(b[3])<<16
	b = b[4:]

	// Validate we have enough...
	if len(b) < chunkLen {
		return b, io.ErrUnexpectedEOF
	}
	if string(b[:len(header)]) != header {
		return b, ErrUnsupported
	}
	b = b[len(header):]

	// Total Uncompressed
	if v, n := binary.Varint(b); n <= 0 || v < 0 {
		return b, ErrCorrupt
	} else {
		i.TotalUncompressed = v
		b = b[n:]
	}

	// Total Compressed
	if v, n := binary.Varint(b); n <= 0 {
		return b, ErrCorrupt
	} else {
		i.TotalCompressed = v
		b = b[n:]
	}

	// Read EstBlockUncomp
	if v, n := binary.Varint(b); n <= 0 {
		return b, ErrCorrupt
	} else {
		if v < 0 {
			return b, ErrCorrupt
		}
		i.estBlockUncomp = v
		b = b[n:]
	}

	var entries int
	if v, n := binary.Varint(b); n <= 0 {
		return b, ErrCorrupt
	} else {
		if v < 0 || v > maxIndexEntries {
			return b, ErrCorrupt
		}
		entries = int(v)
		b = b[n:]
	}
	if cap(i.Offsets) < entries {
		i.allocInfos(entries)
	}
	i.Offsets = i.Offsets[:entries]

	if len(b) < 1 {
		return b, io.ErrUnexpectedEOF
	}
	hasUncompressed := b[0]
	b = b[1:]
	if hasUncompressed&1 != hasUncompressed {
		return b, ErrCorrupt
	}

	// Add each uncompressed entry
	for idx := range i.Offsets {
		var uOff int64
		if hasUncompressed != 0 {
			// Load delta
			if v, n := binary.Varint(b); n <= 0 {
				return b, ErrCorrupt
			} else {
				uOff = v
				b = b[n:]
			}
		}

		if idx > 0 {
			prev := i.Offsets[idx-1].UncompressedOffset
			uOff += prev + (i.estBlockUncomp)
			if uOff <= prev {
				return b, ErrCorrupt
			}
		}
		if uOff < 0 {
			return b, ErrCorrupt
		}
		i.Offsets[idx].UncompressedOffset = uOff
	}

	// Initial compressed size estimate.
	cPredict := i.estBlockUncomp / 2

	// Add each compressed entry
	for idx := range i.Offsets {
		var cOff int64
		if v, n := binary.Varint(b); n <= 0 {
			return b, ErrCorrupt
		} else {
			cOff = v
			b = b[n:]
		}

		if idx > 0 {
			// Update compressed size prediction, with half the error.
			cPredictNew := cPredict + cOff/2

			prev := i.Offsets[idx-1].CompressedOffset
			cOff += prev + cPredict
			if cOff <= prev {
				return b, ErrCorrupt
			}
			cPredict = cPredictNew
		}
		if cOff < 0 {
			return b, ErrCorrupt
		}
		i.Offsets[idx].CompressedOffset = cOff
		i.Offsets[idx].Dict = 0
	}
	i.Dicts = i.Dicts[:0]
	if header == IndexDictHeader {
		var err error
		if b, err = i.loadDicts(b); err != nil {
			return b, err
		}
	}
	if len(b) < 4+len(trailer) {
		return b, io.ErrUnexpectedEOF
	}
	// Skip size...
	b = b[4:]

	// Check trailer...
	if string(b[:len(trailer)]) != trailer {
		return b, ErrCorrupt
	}
	return b[len(trailer):], nil
}

// loadDicts loads the dictionaries of an index, and the dictionary of each entry, from b (SPEC_DICT.md 3.4).
func (i *Index) loadDicts(b []byte) ([]byte, error) {
	n, l := binary.Varint(b)
	// Each dictionary takes at least 9 bytes.
	if l <= 0 || n < 0 || n > maxIndexDicts || n*9 > int64(len(b)) {
		return b, ErrCorrupt
	}
	b = b[l:]
	i.Dicts = slices.Grow(i.Dicts, int(n))
	for range n {
		if len(b) < 8 {
			return b, ErrCorrupt
		}
		off, l := binary.Varint(b[8:])
		if l <= 0 || off < 0 {
			return b, ErrCorrupt
		}
		i.Dicts = append(i.Dicts, IndexDict{ID: binary.LittleEndian.Uint64(b), Offset: off})
		b = b[8+l:]
	}
	for idx := range i.Offsets {
		d, l := binary.Varint(b)
		if l <= 0 || d < 0 || d > n {
			return b, ErrCorrupt
		}
		i.Offsets[idx].Dict = int(d)
		b = b[l:]
	}
	return b, nil
}

// LoadStream will load an index from the end of the supplied stream.
// ErrUnsupported will be returned if the signature cannot be found.
// ErrCorrupt will be returned if unexpected values are found.
// io.ErrUnexpectedEOF is returned if there are too few bytes.
// IO errors are returned as-is.
func (i *Index) LoadStream(rs io.ReadSeeker) error {
	size, err := rs.Seek(0, io.SeekEnd)
	if err != nil {
		return err
	}
	if size < 10 {
		return ErrUnsupported
	}
	_, err = rs.Seek(-10, io.SeekEnd)
	if err != nil {
		return err
	}
	var tmp [10]byte
	_, err = io.ReadFull(rs, tmp[:])
	if err != nil {
		return err
	}
	// Check trailer...
	if t := string(tmp[4:]); t != IndexTrailer && t != IndexDictTrailer {
		return ErrUnsupported
	}
	sz := binary.LittleEndian.Uint32(tmp[:4])
	if sz > MaxUserChunkSize+skippableFrameHeader {
		return ErrCorrupt
	}
	if int64(sz) > size {
		return io.ErrUnexpectedEOF
	}
	_, err = rs.Seek(-int64(sz), io.SeekEnd)
	if err != nil {
		return err
	}

	// Read index.
	buf := make([]byte, sz)
	_, err = io.ReadFull(rs, buf)
	if err != nil {
		return err
	}
	_, err = i.Load(buf)
	return err
}

// IndexStream will return an index for a stream.
// The stream structure will be checked, but
// data within blocks is not verified.
// Streams with dictionaries get an index that also gives the dictionary of each entry.
// The returned index can either be appended to the end of the stream
// or stored separately.
func IndexStream(r io.Reader) ([]byte, error) {
	var i Index
	var buf [MaxUserChunkSize]byte
	var readHeader, simd, wantDict bool
	maxBlock := maxBlockSize
	// The dictionaries of dictionary chunks (0x21): their content size, and whether they have a phrase book.
	type dictInfo struct {
		content int
		phrases bool
	}
	embedded := make(map[uint64]dictInfo)
	// nums has the number in i.Dicts of each dictionary, and info is the dictionary of the stream, if it is known.
	nums := make(map[uint64]int)
	var info *dictInfo
	for {
		_, err := io.ReadFull(r, buf[:4])
		if err != nil {
			if err == io.EOF {
				return i.appendTo(nil, i.TotalUncompressed, i.TotalCompressed), nil
			}
			return nil, err
		}
		// Start of this chunk.
		startChunk := i.TotalCompressed
		i.TotalCompressed += 4

		chunkType := buf[0]
		if !readHeader {
			if chunkType != ChunkTypeStreamIdentifier && chunkType != chunkTypeEOF {
				return nil, ErrCorrupt
			}
			readHeader = true
		}
		// A dictionary chunk directly follows a stream identifier with the dictionary flag (SPEC_DICT.md 3.2).
		if (chunkType == chunkTypeDict || chunkType == chunkTypeDictID) != wantDict {
			return nil, ErrCorrupt
		}
		chunkLen := int(buf[1]) | int(buf[2])<<8 | int(buf[3])<<16

		i.TotalCompressed += int64(chunkLen)
		_, err = io.ReadFull(r, buf[:chunkLen])
		if err != nil {
			return nil, io.ErrUnexpectedEOF
		}

		switch chunkType {
		case chunkTypeLegacyCompressedData, chunkTypeMinLZCompressedData, chunkTypeMinLZCompressedDataCompCRC, chunkTypeMinLZSIMD:
			// Section 4.2. Compressed data (chunk type 0x00).
			if chunkLen < checksumSize {
				return nil, ErrCorrupt
			}
			var dLen, typ int
			if chunkType == chunkTypeMinLZSIMD {
				if !simd {
					return nil, ErrCorrupt
				}
				dLen, typ, _, err = simdChunkBlock(buf[:chunkLen], maxBlock)
			} else if chunkType == chunkTypeLegacyCompressedData {
				// Skip checksum.
				dLen, err = DecodedLen(buf[checksumSize:chunkLen])
			} else {
				dLen, _, typ, err = minLZChunkHeader(buf[checksumSize:chunkLen])
				if err == nil && dLen > maxBlock {
					err = ErrTooLarge
				}
			}
			if err != nil {
				return nil, err
			}
			if dLen > maxBlockSize {
				return nil, ErrCorrupt
			}
			// Blocks of types 2-5 need the dictionary of the stream, and fit it in the block size when it is known.
			if typ >= simdDictBlockType {
				switch {
				case i.addDict == 0 || info != nil && typ >= simdPhraseBlockType && !info.phrases:
					return nil, ErrCorrupt
				case info != nil && info.content+dLen > maxBlock:
					return nil, ErrTooLarge
				}
			}
			if dLen == 0 {
				// Empty chunks would give a 0 estimate and entries at duplicate offsets.
				continue
			}
			if i.estBlockUncomp == 0 {
				// Use first block for estimate...
				i.estBlockUncomp = int64(dLen)
			}
			err = i.add(startChunk, i.TotalUncompressed)
			if err != nil {
				return nil, err
			}
			i.TotalUncompressed += int64(dLen)
			continue
		case chunkTypeUncompressedData:
			n2 := chunkLen - checksumSize
			if n2 < 0 {
				return nil, ErrCorrupt
			}
			if n2 > maxBlock {
				return nil, ErrTooLarge
			}
			if n2 == 0 {
				continue
			}
			if i.estBlockUncomp == 0 {
				// Use first block for estimate...
				i.estBlockUncomp = int64(n2)
			}
			err = i.add(startChunk, i.TotalUncompressed)
			if err != nil {
				return nil, err
			}
			i.TotalUncompressed += int64(n2)
			continue
		case ChunkTypeStreamIdentifier:
			// Section 4.1. Stream identifier (chunk type 0xff).
			if chunkLen < magicBodyLen || chunkLen > maxStreamIDLen {
				return nil, errIdentifierLen(chunkLen)
			}
			maxBlock, simd, i.addDict, info = maxBlockSize, false, 0, nil
			if string(buf[:len(magicBody)]) != magicBody {
				if chunkLen != magicBodyLen {
					return nil, errIdentifierLen(chunkLen)
				}
				if string(buf[:len(magicBodyS2)]) != magicBodyS2 {
					if string(buf[:magicBodyLen]) != magicBodySnappy {
						return nil, ErrCorrupt
					}
				}
				continue
			}
			id, err := parseStreamID(buf[:chunkLen])
			if err != nil {
				return nil, err
			}
			maxBlock, simd, wantDict = id.maxBlock, id.simd, id.dict
			continue
		case chunkTypeDict, chunkTypeDictID:
			// The index lists the dictionaries in the order streams first use them,
			// with the position of the first dictionary chunk that holds each (SPEC_DICT.md 3.4).
			wantDict, info = false, nil
			if chunkLen < dictIDSize || chunkType == chunkTypeDictID && chunkLen != dictIDSize {
				return nil, ErrCorrupt
			}
			id := binary.LittleEndian.Uint64(buf[:])
			e, ok := embedded[id]
			// A dictionary that was embedded before only needs its ID checked.
			if chunkType == chunkTypeDict && (!ok || xxh3.Hash(buf[dictIDSize:chunkLen]) != id) {
				d, err := ParseDict(buf[:chunkLen])
				if err != nil {
					return nil, fmt.Errorf("%w: invalid dictionary", err)
				}
				e, ok = dictInfo{content: len(d.content), phrases: d.phrases != nil}, true
				embedded[id] = e
			}
			if ok {
				info = &e
			}
			n := nums[id]
			if n == 0 {
				if len(i.Dicts) == maxIndexDicts {
					return nil, fmt.Errorf("minlz: an index can't have more than %d dictionaries", maxIndexDicts)
				}
				i.Dicts = append(i.Dicts, IndexDict{ID: id})
				n = len(i.Dicts)
				nums[id] = n
			}
			if chunkType == chunkTypeDict && i.Dicts[n-1].Offset == 0 {
				i.Dicts[n-1].Offset = startChunk
			}
			i.addDict = n
			continue
		case chunkTypeEOF:
			i.addDict, info = 0, nil
			continue
		}

		if chunkType <= maxNonSkippableChunk {
			// Section 4.5. Reserved unskippable chunks (chunk types 0x03-0x3f).
			return nil, ErrUnsupported
		}
		// Skip user chunks and padding.
	}
}

// JSON returns the index as JSON text.
func (i *Index) JSON() []byte {
	type offset struct {
		CompressedOffset   int64 `json:"compressed"`
		UncompressedOffset int64 `json:"uncompressed"`
		Dict               int   `json:"dict,omitempty"`
	}
	type dict struct {
		ID     string `json:"id"`
		Offset int64  `json:"offset"`
	}
	x := struct {
		TotalUncompressed int64    `json:"total_uncompressed"` // Total Uncompressed size if known. Will be -1 if unknown.
		TotalCompressed   int64    `json:"total_compressed"`   // Total Compressed size if known. Will be -1 if unknown.
		Offsets           []offset `json:"offsets"`
		Dicts             []dict   `json:"dicts,omitempty"`
		EstBlockUncomp    int64    `json:"est_block_uncompressed"`
	}{
		TotalUncompressed: i.TotalUncompressed,
		TotalCompressed:   i.TotalCompressed,
		EstBlockUncomp:    i.estBlockUncomp,
	}
	for _, v := range i.Offsets {
		x.Offsets = append(x.Offsets, offset(v))
	}
	for _, d := range i.Dicts {
		x.Dicts = append(x.Dicts, dict{fmt.Sprintf("%016x", d.ID), d.Offset})
	}
	b, _ := json.MarshalIndent(x, "", "  ")
	return b
}

// RemoveIndexHeaders will trim all headers and trailers from a given index.
// This is expected to save 20 bytes.
// These can be restored using RestoreIndexHeaders.
// This removes a layer of security, but is the most compact representation.
// Returns nil if headers contains errors.
// The returned slice references the provided slice.
func RemoveIndexHeaders(b []byte) []byte {
	// Chunk content that is trimmed off below.
	const minChunkLen = len(IndexHeader) + len(IndexTrailer) + 4
	const save = skippableFrameHeader + minChunkLen
	if len(b) <= save {
		return nil
	}
	header, trailer := IndexHeader, IndexTrailer
	switch b[0] {
	case chunkTypeIndex:
	case chunkTypeIndexDict:
		header, trailer = IndexDictHeader, IndexDictTrailer
	default:
		return nil
	}
	chunkLen := int(b[1]) | int(b[2])<<8 | int(b[3])<<16
	b = b[4:]

	// Validate we have enough, and that the chunk itself is long enough
	// to hold what is trimmed off below.
	if len(b) < chunkLen || chunkLen < minChunkLen {
		return nil
	}
	b = b[:chunkLen]

	if string(b[:len(header)]) != header {
		return nil
	}
	b = b[len(header):]
	if !bytes.HasSuffix(b, []byte(trailer)) {
		return nil
	}
	b = bytes.TrimSuffix(b, []byte(trailer))

	if len(b) < 4 {
		return nil
	}
	return b[:len(b)-4]
}

// RestoreIndexHeaders will index restore headers removed by RemoveIndexHeaders.
// An index of streams with dictionaries is told from others by the fields that follow those of every index.
// No other error checking is performed on the input.
// If a 0 length slice is sent, it is returned without modification.
func RestoreIndexHeaders(in []byte) []byte {
	if len(in) == 0 {
		return in
	}
	typ, header, trailer := byte(chunkTypeIndex), IndexHeader, IndexTrailer
	if n, ok := indexFieldsLen(in); ok && n < len(in) {
		typ, header, trailer = chunkTypeIndexDict, IndexDictHeader, IndexDictTrailer
	}
	b := make([]byte, 0, 4+len(header)+len(in)+len(trailer)+4)
	b = append(b, typ, 0, 0, 0)
	b = append(b, header...)
	b = append(b, in...)

	// Size of block as uint32
	b = binary.LittleEndian.AppendUint32(b, uint32(len(b)+4+len(trailer)))

	// Trailer
	b = append(b, trailer...)

	chunkLen := len(b) - skippableFrameHeader
	b[1] = uint8(chunkLen >> 0)
	b[2] = uint8(chunkLen >> 8)
	b[3] = uint8(chunkLen >> 16)
	return b
}

// indexFieldsLen returns the length of the fields that every index has (SPEC.md 4.12), at the start of b,
// and whether they parse.
func indexFieldsLen(b []byte) (int, bool) {
	n := 0
	varint := func() (int64, bool) {
		v, l := binary.Varint(b[n:])
		n += max(l, 0)
		return v, l > 0
	}
	// The totals and the block size estimate, then the number of entries.
	for range 3 {
		if _, ok := varint(); !ok {
			return 0, false
		}
	}
	entries, ok := varint()
	if !ok || entries < 0 || entries > maxIndexEntries || n >= len(b) || b[n] > 1 {
		return 0, false
	}
	vals := entries * int64(1+b[n])
	n++
	for range vals {
		if _, ok := varint(); !ok {
			return 0, false
		}
	}
	return n, true
}
