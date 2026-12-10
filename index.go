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
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"sort"
)

const (
	IndexHeader     = "s2idx\x00"
	IndexTrailer    = "\x00xdi2s"
	maxIndexEntries = 1 << 16
	minIndexDist    = 1 << 20 // Minimum uncompressed distance between entries

	// IndexDictHeader and IndexDictTrailer are the header and trailer of indexes that list streams (chunk 0x41),
	// as indexes of streams with dictionaries do.
	IndexDictHeader  = "mZIDx\x00"
	IndexDictTrailer = "\x00xDIZm"
	// maxIndexStreams is the most streams an index lists.
	maxIndexStreams = 1 << 17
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

	// Streams are the streams that an index of streams with dictionaries lists, by offset:
	// the stream of each stored entry, and maybe others.
	// Other indexes (chunk 0x40) list none.
	Streams []StreamInfo

	estBlockUncomp int64
	// listStreams is set if the index lists streams, which chunk 0x41 stores.
	listStreams bool
	// links are the indexes that LoadStream joined, by compressed offset, if one of them lists streams.
	links []indexLink
}

// indexLink is the start of the data of an index that LoadStream joined, and whether that index lists no streams:
// entries there decode as those of such indexes do.
type indexLink struct {
	c       int64
	lenient bool
}

// lenient reports whether the compressed offset c is in the data of a joined index that lists no streams.
func (i *Index) lenient(c int64) bool {
	n := sort.Search(len(i.links), func(n int) bool { return i.links[n].c > c }) - 1
	return n >= 0 && i.links[n].lenient
}

// linkStart reports whether the data of a joined index starts at compressed offset c.
// An entry there is the implicit entry 0, 0 of that index, which needs no listed stream (SPEC_DICT.md 3.4).
func (i *Index) linkStart(c int64) bool {
	n := sort.Search(len(i.links), func(n int) bool { return i.links[n].c >= c })
	return n < len(i.links) && i.links[n].c == c
}

// nextLink returns the start of the data of the joined index after the one of compressed offset c, or math.MaxInt64.
func (i *Index) nextLink(c int64) int64 {
	if n := sort.Search(len(i.links), func(n int) bool { return i.links[n].c > c }); n < len(i.links) {
		return i.links[n].c
	}
	return math.MaxInt64
}

type OffsetPair struct {
	CompressedOffset   int64
	UncompressedOffset int64
}

// StreamInfo is a stream that an index lists (SPEC_DICT.md 3.4).
type StreamInfo struct {
	// Offset is the compressed offset of the stream identifier.
	Offset int64
	// MaxBlockSize is the maximum block size of the stream identifier.
	MaxBlockSize int
	// SIMD is set if the stream may hold SIMD blocks.
	SIMD bool
	// HasDict is set if the stream has a dictionary, whose chunk follows the stream identifier.
	HasDict bool
	// DictID is the ID of the dictionary, if HasDict is set.
	DictID uint64
	// DictSize is the size of the 0x21 chunk that embeds the dictionary, its 4-byte header included,
	// or 0 if the stream names its dictionary by its ID (chunk 0x22).
	DictSize int

	// id is the stream info byte and the extension bytes of the identifier, as stored.
	id string
}

// newStreamInfo returns the stream at compressed offset off whose identifier has the info and extension bytes id.
func newStreamInfo(off int64, id []byte) (StreamInfo, error) {
	var body [maxStreamIDLen]byte
	if len(magicBody)+len(id) > len(body) {
		return StreamInfo{}, ErrUnsupported
	}
	n := copy(body[copy(body[:], magicBody):], id)
	sid, err := parseStreamID(body[:len(magicBody)+n])
	return StreamInfo{Offset: off, MaxBlockSize: sid.maxBlock, SIMD: sid.simd, HasDict: sid.dict, id: string(id)}, err
}

// startLen returns the size of the identifier and the dictionary chunk of s, chunk headers included.
func (s *StreamInfo) startLen() int64 {
	n := chunkHeaderSize + len(magicBody) + len(s.id)
	switch {
	case s.DictSize > 0:
		n += s.DictSize
	case s.HasDict:
		n += chunkHeaderSize + dictIDSize
	}
	return int64(n)
}

// IndexEntry is an entry of an index, where decoding can start.
type IndexEntry struct {
	CompressedOffset, UncompressedOffset int64
	// Stream is the stream of the entry in Index.Streams, which decoding from the entry starts with.
	// It is nil for indexes that list no streams, and for the implicit entry at 0, 0,
	// as for those of the indexes that LoadStream joins, at the start of their data.
	Stream *StreamInfo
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
	i.Streams, i.listStreams, i.links = i.Streams[:0], false, nil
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
			return nil
		}
		if uncompressedOffset-latest.UncompressedOffset < i.estBlockUncomp {
			// Don't add until we have i.estBlockUncomp
			return nil
		}
	}
	i.Offsets = append(i.Offsets, OffsetPair{CompressedOffset: compressedOffset, UncompressedOffset: uncompressedOffset})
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
// A Reader with ReaderIgnoreStreamIdentifier doesn't get the dictionary of a stream from compressedOff: use NewReader.
func (i *Index) Find(offset int64) (compressedOff, uncompressedOff int64, err error) {
	n, err := i.find(offset)
	if err != nil || n < 0 {
		return 0, 0, err
	}
	return i.Offsets[n].CompressedOffset, i.Offsets[n].UncompressedOffset, nil
}

// find returns the number of the entry that Find finds, or -1 for the implicit entry at 0, 0.
func (i *Index) find(offset int64) (int, error) {
	if i.TotalUncompressed < 0 {
		return -1, ErrCorrupt
	}
	if offset < 0 {
		offset = i.TotalUncompressed + offset
		if offset < 0 {
			return -1, io.ErrUnexpectedEOF
		}
	}
	if offset > i.TotalUncompressed {
		return -1, io.ErrUnexpectedEOF
	}
	if len(i.Offsets) > 200 {
		// The index may omit the (0, 0) entry, so it is implied.
		return sort.Search(len(i.Offsets), func(n int) bool {
			return i.Offsets[n].UncompressedOffset > offset
		}) - 1, nil
	}
	n := -1
	for k, info := range i.Offsets {
		if info.UncompressedOffset > offset {
			break
		}
		n = k
	}
	return n, nil
}

// FindEntry returns the entry that Find finds for offset, with its stream if the index lists streams.
func (i *Index) FindEntry(offset int64) (IndexEntry, error) {
	n, err := i.find(offset)
	if err != nil || n < 0 {
		return IndexEntry{}, err
	}
	e := IndexEntry{CompressedOffset: i.Offsets[n].CompressedOffset, UncompressedOffset: i.Offsets[n].UncompressedOffset}
	if len(i.Streams) > 0 && !i.lenient(e.CompressedOffset) {
		k := i.streamAt(e.CompressedOffset)
		switch {
		case k >= 0 && (i.Streams[k].Offset == e.CompressedOffset || !i.linkStart(e.CompressedOffset)):
			e.Stream = &i.Streams[k]
		case !i.linkStart(e.CompressedOffset):
			return IndexEntry{}, ErrCorrupt
		}
	}
	return e, nil
}

// streamAt returns the number of the listed stream with the largest offset at or below the compressed offset c, or -1.
func (i *Index) streamAt(c int64) int {
	return sort.Search(len(i.Streams), func(k int) bool { return i.Streams[k].Offset > c }) - 1
}

// NewReader returns a Reader of the file in ra, whose compressed offset 0 is at offset 0 of ra.
// The Reader is at the uncompressed offset, which counts as in Find, and decodes from ra to its end.
//
// It decodes from the entry that FindEntry gives. If the index lists the stream of the entry,
// NewReader first reads the identifier and the dictionary chunk of the stream, and returns ErrCorrupt
// if they are not what the index lists. A stream that names its dictionary by ID needs it from ReaderDicts
// or ReaderDictResolver, and if neither has it, NewReader returns a DictMissingError.
// Pass the dictionaries with ReaderDicts to spare readers parsing them again.
// Entries of indexes that list no streams start as after a seek of a ReadSeeker.
func (i *Index) NewReader(ra io.ReaderAt, offset int64, opts ...ReaderOption) (*Reader, error) {
	e, err := i.FindEntry(offset)
	if err != nil {
		return nil, err
	}
	src := io.NewSectionReader(ra, 0, math.MaxInt64)
	r := NewReader(src, opts...)
	if r.err != nil {
		return nil, r.err
	}
	r.index, r.ix = i, &indexReads{src: src}
	if err := r.startEntry(e); err != nil {
		return nil, err
	}
	if offset < 0 {
		offset += i.TotalUncompressed
	}
	if err := r.Skip(offset - e.UncompressedOffset); err != nil {
		return nil, err
	}
	return r, nil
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
	if i.listStreams {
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

	// The streams (SPEC_DICT.md 3.4).
	if i.listStreams {
		b = binary.AppendVarint(b, int64(len(i.Streams)))
		for _, s := range i.Streams {
			b = append(binary.AppendVarint(b, s.Offset), s.id...)
			if s.HasDict {
				b = binary.AppendVarint(binary.LittleEndian.AppendUint64(b, s.DictID), int64(s.DictSize))
			}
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
	i.links = nil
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
	b, next := b[:chunkLen], b[chunkLen:]
	if !bytes.HasPrefix(b, []byte(header)) {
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
		// Each entry takes at least a byte.
		if v < 0 || v > maxIndexEntries || v > int64(len(b)) {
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
	}
	i.Streams, i.listStreams = i.Streams[:0], header == IndexDictHeader
	if i.listStreams {
		var err error
		if b, err = i.loadStreams(b); err != nil {
			return b, err
		}
	}
	if len(b) < 4+len(trailer) {
		return b, io.ErrUnexpectedEOF
	}
	// The block size, the size of the whole chunk, and the trailer end the chunk (SPEC.md 4.12).
	if len(b) != 4+len(trailer) || binary.LittleEndian.Uint32(b) != uint32(skippableFrameHeader+chunkLen) || string(b[4:]) != trailer {
		return b, ErrCorrupt
	}
	return next, nil
}

// loadStreams loads the streams that an index lists from b, and checks them and the entries as SPEC_DICT.md A.3 says.
func (i *Index) loadStreams(b []byte) ([]byte, error) {
	n, l := binary.Varint(b)
	// Each stream takes at least 2 bytes: its offset and its info byte.
	if l <= 0 || n < 0 || n > maxIndexStreams || n > int64(len(b)-l)/2 {
		return b, ErrCorrupt
	}
	b = b[l:]
	i.Streams = slices.Grow(i.Streams, int(n))
	for range n {
		off, l := binary.Varint(b)
		switch {
		case l <= 0 || off < 0:
			return b, ErrCorrupt
		case len(i.Streams) > 0 && off <= i.Streams[len(i.Streams)-1].Offset:
			return b, ErrCorrupt
		case i.TotalCompressed >= 0 && off >= i.TotalCompressed:
			return b, ErrCorrupt
		}
		b = b[l:]
		// The identifier is the info byte and the extension bytes it announces (SPEC.md 4.1.2).
		idLen := 1
		for idLen <= len(b) && b[idLen-1]&streamFlagExt != 0 {
			idLen++
		}
		if idLen > len(b) {
			return b, ErrCorrupt
		}
		s, err := newStreamInfo(off, b[:idLen])
		if err != nil {
			return b, err
		}
		b = b[idLen:]
		if s.HasDict {
			if len(b) < dictIDSize {
				return b, ErrCorrupt
			}
			size, l := binary.Varint(b[dictIDSize:])
			// A 0x21 chunk holds at least the 10 bytes of the smallest dictionary.
			if l <= 0 || size != 0 && (size < chunkHeaderSize+dictIDSize+2 || size > chunkHeaderSize+MaxUserChunkSize) {
				return b, ErrCorrupt
			}
			s.DictID, s.DictSize = binary.LittleEndian.Uint64(b), int(size)
			b = b[dictIDSize+l:]
		}
		i.Streams = append(i.Streams, s)
	}
	for k := 1; k < len(i.Streams); k++ {
		if prev := &i.Streams[k-1]; i.Streams[k].Offset-prev.Offset < prev.startLen() {
			return b, ErrCorrupt
		}
	}
	// Each entry is in a listed stream, after its dictionary chunk or at its identifier.
	k := -1
	for _, e := range i.Offsets {
		for k+1 < len(i.Streams) && i.Streams[k+1].Offset <= e.CompressedOffset {
			k++
		}
		if k < 0 {
			return b, ErrCorrupt
		}
		if s := &i.Streams[k]; e.CompressedOffset != s.Offset && e.CompressedOffset-s.Offset < s.startLen() {
			return b, ErrCorrupt
		}
	}
	return b, nil
}

// LoadStream will load an index from the end of the supplied stream.
// An index covers the data from its compressed offset 0 up to it (SPEC.md 4.12.1). Where that starts after the start
// of rs, as for the last of concatenated streams, LoadStream follows the indexes before it back to the start, and joins
// them into one, whose offsets count from the start of rs. If the data before such a start has no index of its own,
// or one without a compressed size, it returns an error: IndexStream indexes all of rs.
// ErrUnsupported will be returned if the signature cannot be found.
// ErrCorrupt will be returned if unexpected values are found.
// io.ErrUnexpectedEOF is returned if there are too few bytes.
// IO errors are returned as-is.
func (i *Index) LoadStream(rs io.ReadSeeker) error {
	size, err := rs.Seek(0, io.SeekEnd)
	if err != nil {
		return err
	}
	// i changes only when all loads succeed.
	var last Index
	end, err := last.loadEnd(rs, size)
	if err != nil {
		return err
	}
	base := end - last.TotalCompressed
	if last.TotalCompressed < 0 || base <= 0 {
		*i = last
		return nil
	}
	// Without a stream there, the offsets count from the start of rs, as those of an index stored elsewhere.
	if ok, err := streamStartAt(rs, base); !ok || err != nil {
		if err == nil {
			*i = last
		}
		return err
	}
	type link struct {
		ix *Index
		c  int64
	}
	links := []link{{&last, base}}
	entries, streams := len(last.Offsets), len(last.Streams)
	for base > 0 {
		var p Index
		at, err := p.loadEnd(rs, base)
		switch {
		case err == ErrUnsupported:
			return errors.New("minlz: the streams before an index have no index")
		case err == nil && p.TotalCompressed < 0:
			return errors.New("minlz: the index of the streams before an index has no compressed size")
		case err != nil:
			return err
		}
		// Memory: 16 bytes for each entry and 56 for each listed stream, and the file has 2 or more bytes for each.
		// Streams without entries can be listed, so they count apart.
		entries, streams = entries+len(p.Offsets), streams+len(p.Streams)
		if len(links) >= maxIndexStreams || entries > 16*maxIndexEntries || streams > 16*maxIndexEntries {
			return errors.New("minlz: too many indexes to join")
		}
		if base = at - p.TotalCompressed; base < 0 {
			return ErrCorrupt
		}
		if ok, err := streamStartAt(rs, base); !ok {
			if err == nil {
				err = ErrCorrupt
			}
			return err
		}
		links = append(links, link{&p, base})
	}

	slices.Reverse(links)
	listing := slices.ContainsFunc(links, func(l link) bool { return l.ix.listStreams })
	j := Index{TotalCompressed: end, estBlockUncomp: last.estBlockUncomp, listStreams: listing}
	j.Offsets = make([]OffsetPair, 0, entries+len(links))
	add := func(c, u int64) {
		// The entry of the next block at the same offset decodes less.
		if n := len(j.Offsets); n > 0 && j.Offsets[n-1].UncompressedOffset == u {
			j.Offsets = j.Offsets[:n-1]
		}
		j.Offsets = append(j.Offsets, OffsetPair{CompressedOffset: c, UncompressedOffset: u})
	}
	var u int64
	for k, l := range links {
		// The implicit entry 0, 0 of each index, at the start of its data.
		if k > 0 {
			add(l.c, u)
		}
		for _, o := range l.ix.Offsets {
			if o.CompressedOffset >= l.ix.TotalCompressed || o.UncompressedOffset > l.ix.TotalUncompressed {
				return ErrCorrupt
			}
			add(l.c+o.CompressedOffset, u+o.UncompressedOffset)
		}
		for _, s := range l.ix.Streams {
			s.Offset += l.c
			j.Streams = append(j.Streams, s)
		}
		if listing {
			j.links = append(j.links, indexLink{c: l.c, lenient: !l.ix.listStreams})
		}
		if u += l.ix.TotalUncompressed; u < 0 {
			return ErrCorrupt
		}
	}
	j.TotalUncompressed = u
	*i = j
	return nil
}

// loadEnd loads the index that ends at offset end of rs, and returns the offset of its chunk.
func (i *Index) loadEnd(rs io.ReadSeeker, end int64) (int64, error) {
	if end < 10 {
		return 0, ErrUnsupported
	}
	if _, err := rs.Seek(end-10, io.SeekStart); err != nil {
		return 0, err
	}
	var tmp [10]byte
	if _, err := io.ReadFull(rs, tmp[:]); err != nil {
		return 0, err
	}
	if t := string(tmp[4:]); t != IndexTrailer && t != IndexDictTrailer {
		return 0, ErrUnsupported
	}
	sz := int64(binary.LittleEndian.Uint32(tmp[:4]))
	if sz > MaxUserChunkSize+skippableFrameHeader {
		return 0, ErrCorrupt
	}
	if sz > end {
		return 0, io.ErrUnexpectedEOF
	}
	if _, err := rs.Seek(end-sz, io.SeekStart); err != nil {
		return 0, err
	}
	buf := make([]byte, sz)
	if _, err := io.ReadFull(rs, buf); err != nil {
		return 0, err
	}
	rest, err := i.Load(buf)
	if err == nil && len(rest) > 0 {
		err = ErrCorrupt
	}
	return end - sz, err
}

// streamStartAt reports whether a MinLZ, S2 or Snappy stream identifier, or the EOF chunk of an empty stream,
// starts at offset off of rs.
func streamStartAt(rs io.ReadSeeker, off int64) (bool, error) {
	if _, err := rs.Seek(off, io.SeekStart); err != nil {
		return false, err
	}
	var b [chunkHeaderSize + binary.MaxVarintLen64]byte
	if _, err := io.ReadFull(rs, b[:]); err != nil {
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			err = nil
		}
		return false, err
	}
	// A stream may be only its EOF chunk, whose size is then 0 if it has one (SPEC.md 4.6).
	if n := int(b[1]) | int(b[2])<<8 | int(b[3])<<16; b[0] == chunkTypeEOF && n <= binary.MaxVarintLen64 {
		size, k := binary.Uvarint(b[chunkHeaderSize : chunkHeaderSize+n])
		return size == 0 && k == n, nil
	}
	body := string(b[chunkHeaderSize : chunkHeaderSize+magicBodyLen])
	return b[0] == ChunkTypeStreamIdentifier && (body[:len(magicBody)] == magicBody || body == magicBodyS2 || body == magicBodySnappy), nil
}

// IndexStream will return an index for a stream.
// The stream structure will be checked, but
// data within blocks is not verified.
// If a stream has a dictionary, the index lists the stream of each entry. It then has no entries in S2 and Snappy streams.
// The returned index can either be appended to the end of the stream
// or stored separately.
func IndexStream(r io.Reader) ([]byte, error) {
	var i Index
	var buf [MaxUserChunkSize]byte
	// wantEOF is set from a MinLZ stream identifier to its EOF chunk.
	var readHeader, simd, wantDict, ended, wantEOF bool
	maxBlock := maxBlockSize
	// streamStart is the output up to the last stream identifier or EOF chunk, after which an EOF chunk counts its size.
	var streamStart int64
	// The dictionary of a 0x21 chunk: its content size, and whether it has a phrase book.
	type dictInfo struct {
		content int
		phrases bool
	}
	// cur is the stream being read, without an identifier for S2 and Snappy, and info the dictionary of its 0x21 chunk.
	// held has the streams that held an entry when it was added, and dicts is set once a stream has a dictionary.
	var cur StreamInfo
	var info *dictInfo
	var held []StreamInfo
	var dicts bool
	add := func(c, u int64) error {
		if err := i.add(c, u); err != nil {
			return err
		}
		if n := len(i.Offsets); n > 0 && i.Offsets[n-1].CompressedOffset == c && (len(held) == 0 || held[len(held)-1].Offset != cur.Offset) {
			held = append(held, cur)
			if len(held) > 2*maxIndexStreams {
				held = entryStreams(held, i.Offsets)
			}
		}
		return nil
	}
	for {
		_, err := io.ReadFull(r, buf[:4])
		if err != nil {
			if err == io.EOF {
				// A dictionary chunk must follow an identifier with the flag (SPEC_DICT.md A.3).
				if wantDict {
					return nil, ErrCorrupt
				}
				if dicts {
					i.listHeld(held)
				}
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
		// A sidecar has a 0x47 chunk there instead, which only 0x44 chunks may come before (SPEC_DICT.md 3.5, A.3).
		sidecar := wantDict && (chunkType == chunkTypeSearchInfo || chunkType == chunkTypeRemoteBlockRef)
		if !sidecar && ((chunkType == chunkTypeDict || chunkType == chunkTypeDictID) != wantDict || wantDict && ended) {
			return nil, ErrCorrupt
		}
		chunkLen := int(buf[1]) | int(buf[2])<<8 | int(buf[3])<<16

		i.TotalCompressed += int64(chunkLen)
		_, err = io.ReadFull(r, buf[:chunkLen])
		if err != nil {
			return nil, io.ErrUnexpectedEOF
		}
		if sidecar {
			// A sidecar holds no blocks: up to the next identifier, they are corrupt as after an EOF chunk.
			ended = true
			if chunkType == chunkTypeRemoteBlockRef {
				if !dictRefOK(buf[:chunkLen], maxBlock) {
					return nil, ErrCorrupt
				}
				wantDict = false
			}
			continue
		}

		switch chunkType {
		case chunkTypeLegacyCompressedData, chunkTypeMinLZCompressedData, chunkTypeMinLZCompressedDataCompCRC, chunkTypeMinLZSIMD:
			// Section 4.2. Compressed data (chunk type 0x00).
			// No block follows an EOF chunk before the next stream identifier (SPEC.md 4.6).
			if chunkLen < checksumSize || ended {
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
				var hdrLen int
				dLen, hdrLen, typ, err = minLZChunkHeader(buf[checksumSize:chunkLen])
				switch {
				case err == nil && (dLen == 0 || dLen < chunkLen-checksumSize-hdrLen):
					// Unlike legacy and uncompressed chunks, MinLZ chunks can't be empty,
					// nor hold blocks larger than their output (SPEC.md 4.4, 4.5).
					err = ErrCorrupt
				case err == nil && dLen > maxBlock:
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
				case !cur.HasDict || info != nil && typ >= simdPhraseBlockType && !info.phrases:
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
			err = add(startChunk, i.TotalUncompressed)
			if err != nil {
				return nil, err
			}
			i.TotalUncompressed += int64(dLen)
			continue
		case chunkTypeUncompressedData:
			n2 := chunkLen - checksumSize
			if n2 < 0 || ended {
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
			err = add(startChunk, i.TotalUncompressed)
			if err != nil {
				return nil, err
			}
			i.TotalUncompressed += int64(n2)
			continue
		case ChunkTypeStreamIdentifier:
			// Section 4.1. Stream identifier (chunk type 0xff).
			// A MinLZ stream ends with its EOF chunk before the next stream, as readers require (SPEC.md 4.6).
			if wantEOF {
				return nil, ErrCorrupt
			}
			if chunkLen < magicBodyLen || chunkLen > maxStreamIDLen {
				return nil, errIdentifierLen(chunkLen)
			}
			maxBlock, simd, info, ended = maxBlockSize, false, nil, false
			cur, streamStart = StreamInfo{Offset: startChunk}, i.TotalUncompressed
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
			if cur, err = newStreamInfo(startChunk, buf[len(magicBody):chunkLen]); err != nil {
				return nil, err
			}
			maxBlock, simd, wantDict, wantEOF = cur.MaxBlockSize, cur.SIMD, cur.HasDict, true
			continue
		case chunkTypeDict, chunkTypeDictID:
			wantDict, dicts = false, true
			if chunkLen < dictIDSize || chunkType == chunkTypeDictID && chunkLen != dictIDSize {
				return nil, ErrCorrupt
			}
			cur.DictID = binary.LittleEndian.Uint64(buf[:])
			// The dictionary of a 0x22 chunk comes from the application, so its blocks are only checked when decoded.
			if chunkType == chunkTypeDictID {
				continue
			}
			cur.DictSize = chunkHeaderSize + chunkLen
			d, err := ParseDict(buf[:chunkLen])
			if err != nil {
				return nil, fmt.Errorf("%w: invalid dictionary", err)
			}
			info = &dictInfo{content: len(d.content), phrases: d.phrases != nil}
			continue
		case chunkTypeEOF:
			// The size it may hold is that of the output since the identifier, or 0 after an EOF chunk (SPEC.md 4.6).
			if size, n := binary.Uvarint(buf[:chunkLen]); chunkLen > 0 && (n != chunkLen || size != uint64(i.TotalUncompressed-streamStart)) {
				return nil, ErrCorrupt
			}
			info, ended, wantEOF, streamStart = nil, true, false, i.TotalUncompressed
			continue
		}

		if chunkType <= maxNonSkippableChunk {
			// Section 4.5. Reserved unskippable chunks (chunk types 0x03-0x3f).
			return nil, ErrUnsupported
		}
		// Skip user chunks and padding.
	}
}

// entryStreams returns the streams of held that hold an entry of offs, reusing held.
// Both are in offset order, and held has the stream of each entry.
func entryStreams(held []StreamInfo, offs []OffsetPair) []StreamInfo {
	out, k := held[:0], 0
	if len(held) == 0 {
		return out
	}
	for _, e := range offs {
		for k+1 < len(held) && held[k+1].Offset <= e.CompressedOffset {
			k++
		}
		if len(out) == 0 || out[len(out)-1].Offset != held[k].Offset {
			out = append(out, held[k])
		}
	}
	return out
}

// listHeld makes i list the streams of its entries after reduction, which held has, in offset order.
// Entries in streams that have no identifier to list, S2 and Snappy streams, are dropped.
func (i *Index) listHeld(held []StreamInfo) {
	i.reduce()
	held = entryStreams(held, i.Offsets)
	n, k := 0, 0
	for _, e := range i.Offsets {
		for k+1 < len(held) && held[k+1].Offset <= e.CompressedOffset {
			k++
		}
		if held[k].id != "" {
			i.Offsets[n] = e
			n++
		}
	}
	i.Offsets = i.Offsets[:n]
	i.Streams = slices.DeleteFunc(held, func(s StreamInfo) bool { return s.id == "" })
	i.listStreams = true
}

// JSON returns the index as JSON text.
func (i *Index) JSON() []byte {
	type offset struct {
		CompressedOffset   int64 `json:"compressed"`
		UncompressedOffset int64 `json:"uncompressed"`
	}
	type stream struct {
		Offset       int64  `json:"offset"`
		MaxBlockSize int    `json:"max_block_size"`
		SIMD         bool   `json:"simd,omitempty"`
		DictID       string `json:"dict_id,omitempty"`
		DictSize     int    `json:"dict_size,omitempty"`
	}
	x := struct {
		TotalUncompressed int64    `json:"total_uncompressed"` // Total Uncompressed size if known. Will be -1 if unknown.
		TotalCompressed   int64    `json:"total_compressed"`   // Total Compressed size if known. Will be -1 if unknown.
		Offsets           []offset `json:"offsets"`
		Streams           []stream `json:"streams,omitempty"`
		EstBlockUncomp    int64    `json:"est_block_uncompressed"`
	}{
		TotalUncompressed: i.TotalUncompressed,
		TotalCompressed:   i.TotalCompressed,
		EstBlockUncomp:    i.estBlockUncomp,
	}
	for _, v := range i.Offsets {
		x.Offsets = append(x.Offsets, offset(v))
	}
	for _, s := range i.Streams {
		js := stream{Offset: s.Offset, MaxBlockSize: s.MaxBlockSize, SIMD: s.SIMD, DictSize: s.DictSize}
		if s.HasDict {
			js.DictID = dictIDString(s.DictID)
		}
		x.Streams = append(x.Streams, js)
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
