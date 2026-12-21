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
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"runtime"
	"slices"
	"sort"
	"sync"

	"github.com/klauspost/compress/s2"
)

// ErrCantSeek is returned if the stream cannot be seeked.
type ErrCantSeek struct {
	Reason string
}

// Error returns the error as string.
func (e ErrCantSeek) Error() string {
	return fmt.Sprintf("minlz: Can't seek because %s", e.Reason)
}

// NewReader returns a new Reader that decompresses from r, using the framing
// format described at
// https://github.com/google/snappy/blob/master/framing_format.txt with S2 changes.
func NewReader(r io.Reader, opts ...ReaderOption) *Reader {
	var nr Reader
	nr.setup(r, opts)
	return &nr
}

// setup makes nr a new Reader of r with opts.
func (nr *Reader) setup(r io.Reader, opts []ReaderOption) {
	*nr = Reader{
		r:             r,
		maxBlock:      maxBlockSize,
		maxDictSize:   dictMaxSize,
		allowFallback: false,
	}
	for _, opt := range opts {
		if err := opt(nr); err != nil {
			nr.err = err
			return
		}
	}
	nr.maxBufSize = MaxEncodedLen(nr.maxBlock) + checksumSize
	nr.maxBlockOrg = nr.maxBlock
	nr.readHeader = nr.ignoreStreamID
	nr.simd = nr.ignoreStreamID
	nr.paramsOK = true
}

// ReaderOption is an option for creating a decoder.
type ReaderOption func(*Reader) error

// ReaderMaxBlockSize allows controlling allocations if the stream
// has been compressed with a smaller WriterBlockSize, or with the default 1MB.
// Blocks must be this size or smaller to decompress,
// otherwise the decoder will return ErrUnsupported.
//
// For streams compressed with Snappy this can safely be set to 64KB (64 << 10).
//
// Default is the maximum limit of 8MB.
func ReaderMaxBlockSize(blockSize int) ReaderOption {
	return func(r *Reader) error {
		if blockSize > maxBlockSize || blockSize <= minBlockSize {
			return errors.New("minlz: invalid block size. Must be <= 8MB and >= 4KB")
		}
		r.maxBlock = blockSize
		return nil
	}
}

// ReaderIgnoreStreamIdentifier will make the reader skip the expected
// stream identifier at the beginning of the stream.
// This can be used when serving a stream that has been forwarded to a specific point.
// Validation of EOF length is also disabled.
// SIMD chunks are accepted until a stream identifier is read.
// Started inside a stream with a dictionary, the reader doesn't have the dictionary, and blocks that use it give
// ErrCorrupt: Index.NewReader starts at index entries of such streams.
func ReaderIgnoreStreamIdentifier() ReaderOption {
	return func(r *Reader) error {
		r.ignoreStreamID = true
		return nil
	}
}

// ReaderUserChunkCB will register a callback for chunks with the specified ID.
// ID must be a Reserved skippable chunks ID, 0x40-0xfd (inclusive).
// For each chunk with the ID, the callback is called with the content.
// Any returned non-nil error will abort decompression.
// Only one callback per ID is supported, latest sent will be used.
// Sending a nil function will disable previous callbacks.
// You can peek the stream, triggering the callback, by doing a Read with a 0
// byte buffer.
func ReaderUserChunkCB(id uint8, fn func(r io.Reader) error) ReaderOption {
	return func(r *Reader) error {
		if id < MinUserSkippableChunk || id > MaxUserNonSkippableChunk {
			return fmt.Errorf("ReaderUserChunkCB: Invalid id provided, must be 0x80-0xfd (inclusive)")
		}
		r.skippableCB[id-MinUserSkippableChunk] = fn
		return nil
	}
}

// ReaderIgnoreCRC will make the reader skip CRC and hash calculation and checks.
func ReaderIgnoreCRC() ReaderOption {
	return func(r *Reader) error {
		r.ignoreCRC = true
		return nil
	}
}

// ReaderFallback will enable/disable S2/Snappy fallback.
func ReaderFallback(b bool) ReaderOption {
	return func(r *Reader) error {
		r.allowFallback = b
		return nil
	}
}

// ReaderDicts gives the reader dictionaries that streams name by their ID (see WriterDictID).
// Streams that embed their dictionary don't need them.
func ReaderDicts(dicts ...*Dict) ReaderOption {
	return func(r *Reader) error {
		if slices.ContainsFunc(dicts, notDict) {
			return errors.New("minlz: ReaderDicts: nil or zero dictionary")
		}
		r.dicts = append(r.dicts, dicts...)
		return nil
	}
}

// ReaderDictResolver gives the reader fn, which returns the dictionary with an ID that a stream names,
// when ReaderDicts doesn't have it. fn returns nil if it has none, which the reader reports as a DictMissingError.
// An error from fn stops the reader.
func ReaderDictResolver(fn func(id uint64) (*Dict, error)) ReaderOption {
	return func(r *Reader) error {
		r.resolver = fn
		return nil
	}
}

// ReaderMaxDictSize sets the size of the largest dictionary that a stream can embed, as stored in the stream,
// with its comment if the stream stores one. Writer stores dictionaries without their comments: for its streams,
// that is the size of Dict.Bytes without a comment. Larger ones give ErrTooLarge.
// The default allows the largest dictionary, about 4.4 MB.
// The content and the phrase book of a dictionary can be stored compressed, so whatever its stored size,
// a dictionary that the reader keeps can take up to about 4.7 MB more memory. A ReadSeeker keeps up to 8 of them
// for later seeks.
func ReaderMaxDictSize(n int) ReaderOption {
	return func(r *Reader) error {
		if n <= 0 {
			return errors.New("minlz: ReaderMaxDictSize must be positive")
		}
		r.maxDictSize = min(n, dictMaxSize)
		return nil
	}
}

// Reader is an io.Reader that can read Snappy-compressed bytes.
type Reader struct {
	r   io.Reader
	err error
	// decoded is the output of the block in dbuf.
	decoded     []byte
	dbuf        decBuf
	buf         []byte
	tmp         [16]byte
	skippableCB [MaxUserNonSkippableChunk - MinUserSkippableChunk + 1]func(r io.Reader) error
	blockStart  int64 // Uncompressed offset at start of current, counted across streams as in an index.
	streamStart int64 // Uncompressed offset at start of the current stream; after an index jump, its upper bound.
	index       *Index

	// decoded[i:j] contains decoded bytes that have not yet been passed on.
	i, j int
	// maximum block size allowed.
	maxBlock    int
	maxBlockOrg int
	// After an index jump, the block size of the last stream identifier read, until the next one.
	jumpBlock int
	// maximum expected buffer size.
	maxBufSize     int
	readHeader     bool
	paramsOK       bool
	snappyFrame    bool
	simd           bool // the stream identifier allows SIMD chunks
	ignoreStreamID bool
	ignoreCRC      bool
	allowFallback  bool
	wantEOF        bool

	// dict is the dictionary of the stream, or nil. wantDict is set after a stream identifier with the dictionary flag,
	// until the dictionary chunk.
	dict     *Dict
	wantDict bool
	// lastDict is the dictionary the reader parsed last from a 0x21 chunk. Streams after one another that embed
	// the same one share it, so the blocks that AppendDecompressed reads before it decodes them hold one copy.
	lastDict *Dict
	// dicts and resolver have the caller's dictionaries.
	dicts       []*Dict
	resolver    func(id uint64) (*Dict, error)
	maxDictSize int

	// ix reads the file for starts at entries of index, after ReadSeeker and Index.NewReader, or is nil.
	ix *indexReads
	// listed is set after a start at an entry of an index that lists streams, until the next start:
	// the reader then checks the streams it reads against those that the index lists (SPEC_DICT.md 3.4).
	// listedAt is the listed stream whose identifier the reader read last, until its dictionary chunk.
	// listedFrom is the compressed offset of the start, or after that of the last identifier read since: a listed
	// stream from there to the next identifier, or the end of the input, has no identifier at its position.
	listed     bool
	listedAt   *StreamInfo
	listedFrom int64

	// Input and output buffers of DecodeConcurrent and AppendTo, kept for the next call.
	dcIn, dcOut [][]byte
}

// indexReads reads the parts of a file that starts at index entries need besides the stream, and keeps them.
type indexReads struct {
	// src reads the file at compressed offsets. The reader reads the stream from it.
	src io.ReadSeeker
	// checked has the listed streams whose identifier and dictionary chunk were read and checked.
	checked []bool
	// dicts has the dictionaries of the 0x21 chunks of up to maxSeekDicts checked streams, by stream,
	// for later starts in them.
	dicts map[int]*Dict
}

// maxSeekDicts is the most dictionaries that indexReads keeps.
const maxSeekDicts = 8

// readAt reads len(b) bytes of r.ix.src at compressed offset off, and leaves src where it was.
// If src can't go back, r stops, as it would read on from elsewhere.
func (r *Reader) readAt(b []byte, off int64) (err error) {
	src := r.ix.src
	pos, err := src.Seek(0, io.SeekCurrent)
	if err != nil {
		return err
	}
	defer func() {
		if _, err2 := src.Seek(pos, io.SeekStart); err2 != nil {
			r.err = err2
			if err == nil {
				err = err2
			}
		}
	}()
	if _, err := src.Seek(off, io.SeekStart); err != nil {
		return err
	}
	return readFullCorrupt(src, b)
}

// decBuf is a buffer that blocks decode to. It starts with the content of d, unless d is nil.
type decBuf struct {
	b []byte
	d *Dict
}

// room returns where a block of n bytes in a stream with dictionary sd decodes in b, and where its output starts.
// Blocks follow the content of sd, which b keeps for the blocks that use it, when they fit in limit or b.
// Others start at 0, which drops it. b grows to at least alloc bytes.
func (b *decBuf) room(n int, sd *Dict, limit, alloc int) ([]byte, int) {
	cl := 0
	if sd != nil && len(sd.content)+n <= max(limit, cap(b.b)) {
		cl = len(sd.content)
	}
	// A buffer gets memory also for an empty block: DecodeConcurrent only takes back buffers that have it.
	if b.b == nil || cap(b.b) < cl+n {
		b.b, b.d = make([]byte, max(cl+n, alloc)), nil
	}
	switch {
	case cl == 0:
		b.d = nil
	case b.d != sd:
		copy(b.b, sd.content)
		b.d = sd
	}
	return b.b[:cl+n], cl
}

// storedAs reports whether d is the dictionary stored as b, the data of a 0x21 chunk.
// The same bytes are the same dictionary, so d can stand in for b parsed.
func storedAs(d *Dict, b []byte) bool {
	return d != nil && d.ID() == binary.LittleEndian.Uint64(b) && bytes.Equal(d.bare, b)
}

// parseStored returns the dictionary stored as b, the data of a 0x21 chunk: one of dicts, or else b parsed, which it keeps.
func parseStored(b []byte, dicts []*Dict) (*Dict, error) {
	for _, d := range dicts {
		if storedAs(d, b) {
			return d, nil
		}
	}
	d, err := parseDict(b)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid dictionary", err)
	}
	return d, nil
}

// streamDicts resolves the dictionary chunks of streams for the searchers and BuildSidecar, as a Reader does:
// 0x22 chunks to the application's dictionaries (SPEC_DICT.md 3.2).
type streamDicts struct {
	// last is the dictionary of the last 0x21 chunk, which a 0x21 chunk with the same bytes reuses.
	last     *Dict
	dicts    []*Dict
	resolver func(id uint64) (*Dict, error)
}

// read reads the data of a dictionary chunk of type typ and n bytes from r, and returns its dictionary.
func (s *streamDicts) read(r io.Reader, typ byte, n int) (*Dict, error) {
	if typ == chunkTypeDictID {
		var id [dictIDSize]byte
		if n != dictIDSize {
			return nil, ErrCorrupt
		}
		if err := readFullCorrupt(r, id[:]); err != nil {
			return nil, err
		}
		return appDict(s.dicts, s.resolver, binary.LittleEndian.Uint64(id[:]))
	}
	if n < dictIDSize+2 || n > dictMaxSize {
		return nil, ErrCorrupt
	}
	b := make([]byte, n)
	if err := readFullCorrupt(r, b); err != nil {
		return nil, err
	}
	return s.embedded(b)
}

// embedded returns the dictionary stored as b, the data of a 0x21 chunk.
// The last one or one of the application's with the same bytes keeps decode buffers that hold its content.
func (s *streamDicts) embedded(b []byte) (*Dict, error) {
	if storedAs(s.last, b) {
		return s.last, nil
	}
	d, err := parseStored(b, s.dicts)
	if err == nil {
		s.last = d
	}
	return d, err
}

// GetBufferCapacity returns the capacity of the internal buffer.
// This might be useful to know when reusing the same reader in combination
// with the lazy buffer option.
func (r *Reader) GetBufferCapacity() int {
	return cap(r.buf)
}

// ensureBufferSize will ensure that the buffer can take at least n bytes.
// If false is returned the buffer exceeds maximum allowed size.
func (r *Reader) ensureBufferSize(n int) bool {
	if n > r.maxBufSize {
		r.err = ErrCorrupt
		return false
	}
	if cap(r.buf) >= n {
		return true
	}
	// Realloc buffer.
	r.buf = make([]byte, n)
	return true
}

// Reset discards any buffered data, resets all state, and switches the Snappy
// reader to read from r. This permits reusing a Reader rather than allocating
// a new one.
func (r *Reader) Reset(reader io.Reader) {
	if !r.paramsOK {
		return
	}
	r.index = nil
	r.r = reader
	r.err = nil
	r.i = 0
	r.j = 0
	r.blockStart = 0
	r.streamStart, r.jumpBlock = 0, 0
	r.readHeader = r.ignoreStreamID
	r.simd = r.ignoreStreamID
	r.wantEOF = false
	r.snappyFrame = false
	r.maxBlock = r.maxBlockOrg
	r.maxBufSize = MaxEncodedLen(r.maxBlock) + checksumSize
	r.dict, r.wantDict, r.dbuf.d, r.lastDict = nil, false, nil, nil
	r.ix, r.listed, r.listedAt = nil, false, nil
}

func (r *Reader) readFull(p []byte, allowEOF bool) (ok bool) {
	if _, r.err = io.ReadFull(r.r, p); r.err != nil {
		if r.err == io.ErrUnexpectedEOF || (r.err == io.EOF && !allowEOF) {
			r.err = ErrCorrupt
		} else if r.err == io.EOF && r.listed {
			r.err = r.listedEnd()
		}
		return false
	}
	return true
}

// listedEnd returns io.EOF at the end of the input, after a start at an entry of an index that lists streams,
// or ErrCorrupt if a listed stream after the last identifier read had none at its position (SPEC_DICT.md A.3).
func (r *Reader) listedEnd() error {
	end, err := r.ix.src.Seek(0, io.SeekCurrent)
	if err != nil {
		return err
	}
	if r.passedListed(end) {
		return ErrCorrupt
	}
	return io.EOF
}

// passedListed reports whether a listed stream starts from r.listedFrom up to compressed offset c,
// where the reader read no stream identifier.
func (r *Reader) passedListed(c int64) bool {
	k := r.index.streamAt(c - 1)
	return k >= 0 && r.index.Streams[k].Offset >= r.listedFrom
}

// readFullCRC reads len(p) bytes as readFull, and returns their checksum, unless CRCs are ignored.
// It reads in pieces and checksums each while it is in cache, which makes the checksum nearly free.
func (r *Reader) readFullCRC(p []byte) (c uint32, ok bool) {
	const piece = 32 << 10
	for len(p) > 0 {
		n := min(len(p), piece)
		if !r.readFull(p[:n], false) {
			return 0, false
		}
		if !r.ignoreCRC {
			c = crc32.Update(c, crcTable, p[:n])
		}
		p = p[n:]
	}
	return crcMask(c), true
}

// streamSize returns the range of the decoded size of the current stream, which an EOF chunk must match.
// An EOF chunk with no stream identifier since the last one is an empty stream.
// After an index jump, the stream started anywhere up to streamStart.
func (r *Reader) streamSize() (lo, hi uint64) {
	if !r.readHeader {
		return 0, 0
	}
	end := r.blockStart + int64(r.j)
	lo = uint64(end - r.streamStart)
	if r.jumpBlock != 0 {
		return lo, uint64(end)
	}
	return lo, lo
}

// skippable will skip n bytes.
// tmp is used as a temporary buffer for reading.
// The supplied slice does not need to be the size of the read.
// The 0x47 chunk where a dictionary chunk must be is read and checked by dictRef.
func (r *Reader) skippable(tmp []byte, n int, allowEOF bool, id uint8) (ok bool) {
	if id == chunkTypeRemoteBlockRef && r.wantDict {
		return r.dictRef(n)
	}
	if len(tmp) < 4096 {
		tmp = make([]byte, 4096)
	}
	if id <= maxNonSkippableChunk {
		r.err = fmt.Errorf("internal error: skippable id >= 0x40")
		return false
	}
	if id >= MinUserSkippableChunk && id <= MaxUserNonSkippableChunk {
		if fn := r.skippableCB[id-MinUserSkippableChunk]; fn != nil {
			rd := &io.LimitedReader{R: r.r, N: int64(n)}
			r.err = fn(rd)
			if r.err == io.EOF && rd.N > 0 {
				// The stream ended inside the chunk. Passed on, io.EOF would end the stream without an error.
				r.err = ErrCorrupt
			}
			if r.err != nil {
				return false
			}
			_, r.err = io.CopyBuffer(io.Discard, rd, tmp)
			if r.err == nil && rd.N > 0 {
				// The stream ended inside the chunk.
				r.err = ErrCorrupt
			}
			return r.err == nil
		} else if id >= MinUserNonSkippableChunk && id <= MaxUserNonSkippableChunk {
			r.err = errors.New("un-skippable user chunk found")
			return false
		}
	}
	// Read and discard.
	for n > 0 {
		if n < len(tmp) {
			tmp = tmp[:n]
		}
		if _, r.err = io.ReadFull(r.r, tmp); r.err != nil {
			if errors.Is(r.err, io.ErrUnexpectedEOF) || (r.err == io.EOF && !allowEOF) {
				r.err = ErrCorrupt
			}
			return false
		}
		n -= len(tmp)
	}
	return true
}

// blockDst returns where Read decodes a block of n bytes, and where the block starts in it: into p when allow
// and p holds all of it, which saves copying it from r.decoded, and otherwise into r.dbuf, after the content of
// the dictionary of the stream, which r.decoded then holds. direct reports whether dst is p.
// MinLZ blocks may use the dictionary in place: that costs a few instructions per copy, and saves the copy to p
// (on records and logs, Read was 0-11% faster). SIMD blocks may not: in place, every chunk takes the AVX2 loops
// for entries, which made Read 13-36% slower (_DICT_IMPL.md, 2026-12-04).
func (r *Reader) blockDst(p []byte, n int, allow bool) (dst []byte, cl int, direct bool) {
	if allow && n > 0 && len(p) >= n {
		return p[:n], 0, true
	}
	dst, cl = r.dbuf.room(n, r.dict, r.maxBlock, 0)
	r.decoded = dst[cl:]
	return dst, cl, false
}

// blockDone records a block of n bytes that Read decoded where blockDst said, and returns direct,
// so Read returns a block in the caller's buffer as it is. Such a block is passed on whole:
// r.decoded doesn't hold it, so it is counted in blockStart rather than in r.j, and a seek
// inside it goes through the index.
func (r *Reader) blockDone(n int, direct bool) bool {
	if direct {
		r.blockStart += int64(n)
		r.i, r.j = 0, 0
	} else {
		r.i, r.j = 0, n
	}
	return direct
}

// Read satisfies the io.Reader interface.
func (r *Reader) Read(p []byte) (int, error) {
	if r.err != nil {
		return 0, r.err
	}
	const debug = false
	for {
		if r.i < r.j {
			n := copy(p, r.decoded[r.i:r.j])
			r.i += n
			return n, nil
		}
		if !r.readFull(r.tmp[:4], !r.wantEOF) {
			if debug {
				if r.err != io.EOF {
					fmt.Println("Readfull failed", r.err)
				}
			}
			return 0, r.err
		}
		chunkType := r.tmp[0]
		chunkLen := int(r.tmp[1]) | int(r.tmp[2])<<8 | int(r.tmp[3])<<16
		if debug {
			fmt.Printf("chunkType: 0x%x, chunkLen: %d\n", chunkType, chunkLen)
		}

		if !r.readHeader {
			if chunkType == ChunkTypeStreamIdentifier {
				r.readHeader = true
			} else if chunkType <= maxNonSkippableChunk && chunkType != chunkTypeEOF {
				if debug {
					fmt.Println("ERR: Header not found, got chunk", chunkType)
				}
				r.err = ErrCorrupt
				return 0, r.err
			}
		}
		if !r.dictChunk(chunkType) {
			return 0, r.err
		}
		// The chunk types are specified at
		// https://github.com/google/snappy/blob/master/framing_format.txt
		switch chunkType {
		case chunkTypeMinLZCompressedData, chunkTypeMinLZCompressedDataCompCRC:
			r.blockStart += int64(r.j)
			// Section 4.2. Compressed data (chunk type 0x00).
			if chunkLen < checksumSize {
				if debug {
					fmt.Println("ERR: Read chunk too short, want checksum", chunkLen)
				}
				r.err = ErrCorrupt
				return 0, r.err
			}
			if !r.ensureBufferSize(chunkLen) {
				if r.err == nil {
					r.err = ErrTooLarge
				}
				return 0, r.err
			}
			buf := r.buf[:chunkLen]
			if !r.readFull(buf, false) {
				return 0, r.err
			}
			checksum := uint32(buf[0]) | uint32(buf[1])<<8 | uint32(buf[2])<<16 | uint32(buf[3])<<24
			buf = buf[checksumSize:]

			n, hdrLen, typ, err := minLZChunkHeader(buf)
			if err != nil {
				if debug {
					fmt.Println("ERR: decodedLen:", err)
				}
				r.err = err
				return 0, r.err
			}

			if n > r.maxBlock {
				r.err = ErrTooLarge
				return 0, r.err
			}
			d, ok := r.blockDict(typ, n)
			if !ok {
				return 0, r.err
			}
			buf = buf[hdrLen:]
			if n == 0 || n < len(buf) {
				if debug {
					fmt.Println("ERR: Invalid decompressed length:", n, "buf length:", len(buf))
				}
				r.err = ErrCorrupt
				return 0, r.err
			}
			dst, cl, direct := r.blockDst(p, n, true)
			if !decodeMinLZBlock(dst, cl, buf, typ, d) {
				if debug {
					fmt.Println("ERR: Decoder failed")
				}
				r.err = ErrCorrupt
				return 0, r.err
			}
			toCRC := dst[cl:]
			if chunkType == chunkTypeMinLZCompressedDataCompCRC {
				toCRC = buf
			}
			if !r.ignoreCRC && crc(toCRC) != checksum {
				if debug {
					fmt.Println("ERR: CRC mismatch")
				}
				r.err = ErrCRC
				return 0, r.err
			}
			if r.blockDone(n, direct) {
				return n, nil
			}
			continue

		case chunkTypeMinLZSIMD:
			r.blockStart += int64(r.j)
			if !r.simd {
				if debug {
					fmt.Println("ERR: SIMD chunk without stream identifier flag")
				}
				r.err = ErrCorrupt
				return 0, r.err
			}
			if !r.ensureBufferSize(chunkLen) {
				if r.err == nil {
					r.err = ErrTooLarge
				}
				return 0, r.err
			}
			buf := r.buf[:chunkLen]
			if !r.readFull(buf, false) {
				return 0, r.err
			}
			n, typ, block, err := simdChunkBlock(buf, r.maxBlock)
			if err != nil {
				r.err = err
				return 0, r.err
			}
			d, ok := r.blockDict(typ, n)
			if !ok {
				return 0, r.err
			}
			dst, cl, direct := r.blockDst(p, n, d == nil)
			if d == nil {
				dst = dst[cl:]
			}
			if err := decodeSIMDChunkDict(dst, buf, block, d, typ == simdPhraseBlockType, r.ignoreCRC); err != nil {
				r.err = err
				return 0, r.err
			}
			if r.blockDone(n, direct) {
				return n, nil
			}
			continue

		case chunkTypeLegacyCompressedData:
			if !r.allowFallback {
				if debug {
					fmt.Println("ERR: Legacy compressed data not allowed")
				}
				r.err = ErrUnsupported
				return 0, r.err
			}
			r.blockStart += int64(r.j)
			// Section 4.2. Compressed data (chunk type 0x00).
			if chunkLen < checksumSize {
				r.err = ErrCorrupt
				return 0, r.err
			}
			if !r.ensureBufferSize(chunkLen) {
				if r.err == nil {
					r.err = ErrTooLarge
				}
				return 0, r.err
			}
			buf := r.buf[:chunkLen]
			if !r.readFull(buf, false) {
				return 0, r.err
			}
			checksum := uint32(buf[0]) | uint32(buf[1])<<8 | uint32(buf[2])<<16 | uint32(buf[3])<<24
			buf = buf[checksumSize:]

			n, err := DecodedLen(buf)
			if err != nil {
				r.err = err
				return 0, r.err
			}
			if r.snappyFrame && n > maxSnappyBlockSize || n > maxS2BlockSize {
				r.err = ErrCorrupt
				return 0, r.err
			}

			if n > r.maxBlock {
				r.err = ErrTooLarge
				return 0, r.err
			}
			dst, cl := r.dbuf.room(n, r.dict, r.maxBlock, 0)
			r.decoded = dst[cl:]
			if _, err := s2.Decode(r.decoded, buf); err != nil {
				r.err = err
				return 0, r.err
			}
			if !r.ignoreCRC && crc(r.decoded[:n]) != checksum {
				r.err = ErrCRC
				return 0, r.err
			}
			r.i, r.j = 0, n
			continue

		case chunkTypeUncompressedData:
			r.blockStart += int64(r.j)
			// Section 4.3. Uncompressed data (chunk type 0x01).
			if chunkLen < checksumSize {
				if debug {
					fmt.Println("chunkLen < checksumSize", r.err)
				}
				r.err = ErrCorrupt
				return 0, r.err
			}
			if !r.ensureBufferSize(chunkLen) {
				if r.err == nil {
					r.err = ErrTooLarge
				}
				return 0, r.err
			}
			buf := r.buf[:checksumSize]
			if !r.readFull(buf, false) {
				if debug {
					fmt.Println("Readfull failed", r.err)
				}
				return 0, r.err
			}
			checksum := uint32(buf[0]) | uint32(buf[1])<<8 | uint32(buf[2])<<16 | uint32(buf[3])<<24
			// Read directly into r.decoded instead of via r.buf.
			n := chunkLen - checksumSize
			if r.snappyFrame && n > maxSnappyBlockSize {
				if debug {
					fmt.Println("ERR: Snappy block too big")
				}
				r.err = ErrCorrupt
				return 0, r.err
			}
			if n > r.maxBlock {
				r.err = ErrTooLarge
				return 0, r.err
			}
			dst, cl, direct := r.blockDst(p, n, true)
			c, ok := r.readFullCRC(dst[cl:])
			if !ok {
				if debug {
					fmt.Println("Readfull2 failed", r.err)
				}
				return 0, r.err
			}
			if !r.ignoreCRC && c != checksum {
				r.err = ErrCRC
				return 0, r.err
			}
			if r.blockDone(n, direct) {
				return n, nil
			}
			continue
		case chunkTypeEOF:
			if debug {
				fmt.Println("EOF chunk", chunkLen)
			}
			if chunkLen > binary.MaxVarintLen64 {
				r.err = ErrCorrupt
				return 0, r.err
			}
			if chunkLen != 0 {
				buf := r.tmp[:chunkLen]
				if !r.readFull(buf, false) {
					return 0, r.err
				}
				if !r.ignoreStreamID {
					wantSize, n := binary.Uvarint(buf[:chunkLen])
					if n != chunkLen {
						if debug {
							fmt.Println("ERR: EOF chunk length mismatch", n, chunkLen)
						}
						r.err = ErrCorrupt
						return 0, r.err
					}
					if lo, hi := r.streamSize(); wantSize < lo || wantSize > hi {
						if debug {
							fmt.Println("ERR: EOF data length mismatch", wantSize, lo, hi)
						}
						r.err = ErrCorrupt
						return 0, r.err
					}
					if debug {
						fmt.Println("EOF length verified", wantSize, r.blockStart, r.j, r.streamStart)
					}
				}
			}
			r.wantEOF = false
			r.readHeader = false
			continue
		case ChunkTypeStreamIdentifier:
			// Section 4.1. Stream identifier (chunk type 0xff).
			if !r.readStreamID(chunkLen, true) {
				return 0, r.err
			}
			continue
		case chunkTypeDict, chunkTypeDictID:
			if !r.readDict(chunkType, chunkLen) {
				return 0, r.err
			}
			continue
		}

		if chunkType <= maxNonSkippableChunk {
			// Section 4.5. Reserved unskippable chunks (chunk types 0x02-0x7f).
			// fmt.Printf("ERR chunktype: 0x%x\n", chunkType)
			r.err = ErrUnsupported
			return 0, r.err
		}

		// Handle skippable chunks
		if !r.skippable(r.buf, chunkLen, false, chunkType) {
			return 0, r.err
		}
	}
}

// WriteTo writes data to w until there's no more data to write or
// when an error occurs. The return value n is the number of bytes
// written. Any error encountered during the write is also returned.
func (r *Reader) WriteTo(w io.Writer) (n int64, err error) {
	if r.i > 0 || r.j > 0 {
		if r.i != r.j {
			missing := r.decoded[r.i:r.j]
			n2, err := w.Write(missing)
			if err == nil && n2 != len(missing) {
				err = io.ErrShortWrite
			}
			n += int64(n2)
			if err != nil {
				r.err = err
				return n, r.err
			}
		}
		r.blockStart += int64(r.j)
		r.i, r.j = 0, 0
	}
	n2, err := r.DecodeConcurrent(w, runtime.NumCPU())
	return n + n2, err
}

// DecodeConcurrent will decode the full stream to w.
// This function should not be combined with reading, seeking or other operations.
// Up to 'concurrent' goroutines will be used.
// If <= 0, min(runtime.NumCPU, runtime.GOMAXPROCS, 8) will be used.
// On success the number of bytes decompressed nil and is returned.
// This is mainly intended for bigger streams, since it will cause more allocations.
func (r *Reader) DecodeConcurrent(w io.Writer, concurrent int) (written int64, err error) {
	// The concurrent decode overwrites r.err, which can hold an option error.
	if r.err != nil && r.err != io.EOF {
		return 0, r.err
	}
	// A block that has been read to its end is counted in blockStart by the chunk loop.
	if r.i < r.j {
		return 0, errors.New("DecodeConcurrent called after Read")
	}
	if concurrent <= 0 {
		concurrent = min(runtime.NumCPU(), runtime.GOMAXPROCS(0), 8)
	}
	if concurrent == 1 {
		// Read with no buffer decodes the next block, which is written from r.decoded without a copy.
		// io.Copy would call WriteTo, which decodes concurrently.
		for {
			if _, err := r.Read(nil); err != nil {
				if err == io.EOF {
					err = nil
				}
				return written, err
			}
			n, err := w.Write(r.decoded[r.i:r.j])
			written += int64(n)
			if err == nil && n != r.j-r.i {
				err = io.ErrShortWrite
			}
			r.i = r.j
			if err != nil {
				r.err = err
				return written, err
			}
		}
	}
	// A block Read has passed on whole is counted in blockStart, as WriteTo does,
	// so data chunks don't leave r.i past r.j.
	r.blockStart += int64(r.j)
	r.i, r.j = 0, 0

	const debug = false
	// Write to output
	var errMu sync.Mutex
	var aErr error
	setErr := func(e error) (ok bool) {
		errMu.Lock()
		defer errMu.Unlock()
		if e == nil {
			return aErr == nil
		}
		if aErr == nil {
			aErr = e
		}
		return false
	}
	hasErr := func() (ok bool) {
		errMu.Lock()
		v := aErr != nil
		errMu.Unlock()
		return v
	}

	var aWritten int64
	toRead := make(chan []byte, concurrent+1)
	// The decode buffers keep the content of a dictionary for the blocks that use it.
	writtenBlocks := make(chan decBuf, concurrent+1)
	queue := make(chan chan io.Writer, concurrent)
	reUse := make(chan chan io.Writer, concurrent)
	for i := 0; i < concurrent; i++ {
		reUse <- make(chan io.Writer, 1)
	}
	// One more in+out block than goroutines, so we can read ahead by one.
	// Buffers are allocated when the block size is known, unless kept from an earlier call.
	for i := 0; i <= concurrent; i++ {
		var in, out []byte
		if i < len(r.dcIn) {
			in = r.dcIn[i]
		}
		if i < len(r.dcOut) {
			out = r.dcOut[i]
		}
		toRead <- in
		writtenBlocks <- decBuf{b: out}
	}
	// Runs after the cleanup below, when every buffer is back.
	defer func() {
		ins, outs := make([][]byte, 0, len(toRead)), make([][]byte, 0, len(writtenBlocks))
		for len(toRead) > 0 {
			if b := <-toRead; b != nil {
				ins = append(ins, b)
			}
		}
		for len(writtenBlocks) > 0 {
			if db := <-writtenBlocks; db.b != nil {
				outs = append(outs, db.b[:cap(db.b)])
			}
		}
		r.dcIn, r.dcOut = keepBufs(ins, outs)
	}()

	// Writer.
	// We let the goroutine that did the decompression do the writing.
	// We are more likely that decompressed data will be in local cache.
	var wg sync.WaitGroup
	wg.Add(1)
	// writeBuf writes buf, the output in db, and takes the error of its block, so errors are set in stream order,
	// and no block is written after one that failed.
	writeBuf := func(db decBuf, buf []byte, entry chan io.Writer, err error) {
		// Wait until our turn
		w := <-entry
		defer func() {
			if db.b != nil {
				writtenBlocks <- db
			}
			reUse <- entry

			// Take next top entry from queue.
			next, ok := <-queue
			if !ok {
				wg.Done()
				return
			}
			// Forward writer
			next <- w
		}()
		if !setErr(err) {
			return
		}
		n, err := w.Write(buf)
		// Bytes of a failed write that w accepted were written too.
		aWritten += int64(n)
		if err == nil && n != len(buf) {
			err = io.ErrShortWrite
		}
		setErr(err)
	}

	// Seed writer
	seed := <-reUse
	go writeBuf(decBuf{}, nil, seed, nil)
	seed <- w

	// Cleanup
	defer func() {
		close(queue)
		wg.Wait()
		// Queued blocks come before a read error in the stream, so they are written, and their errors come first.
		if r.err != nil {
			setErr(r.err)
		} else if err != nil {
			setErr(err)
		}
		err = aErr
		written = aWritten
		// The blocks after a failed one have been read, so a later call must not go on after them.
		if err != nil {
			r.err = err
		}
	}()

	// Reader
	for !hasErr() {
		if !r.readFull(r.tmp[:4], !r.wantEOF) {
			if r.err == io.EOF {
				r.err = nil
			}
			return 0, r.err
		}
		chunkType := r.tmp[0]
		chunkLen := int(r.tmp[1]) | int(r.tmp[2])<<8 | int(r.tmp[3])<<16
		// After an index jump the limits are the caller's maximum until the next identifier,
		// but the buffers keep the size for the last one read, so a seek doesn't raise them.
		bufSize, blockSize := r.maxBufSize, r.maxBlock
		if r.jumpBlock != 0 {
			bufSize, blockSize = MaxEncodedLen(r.jumpBlock)+checksumSize, r.jumpBlock
		}
		if !r.readHeader {
			if chunkType == ChunkTypeStreamIdentifier {
				r.readHeader = true
			} else if chunkType <= maxNonSkippableChunk && chunkType != chunkTypeEOF {
				r.err = ErrCorrupt
				return 0, r.err
			}
		}
		if !r.dictChunk(chunkType) {
			return 0, r.err
		}
		// The blocks decode after the content of the stream's dictionary, in the buffers of DecodeConcurrent.
		sd, limit := r.dict, r.maxBlock

		// The chunk types are specified at
		// https://github.com/google/snappy/blob/master/framing_format.txt
		switch chunkType {
		case chunkTypeLegacyCompressedData:
			if !r.allowFallback {
				if debug {
					fmt.Println("ERR: Legacy compressed data not allowed")
				}
				r.err = ErrUnsupported
				return 0, r.err
			}
			r.blockStart += int64(r.j)
			r.j = 0
			// Section 4.2. Compressed data (chunk type 0x00).
			if chunkLen < checksumSize {
				r.err = ErrCorrupt
				return 0, r.err
			}
			if chunkLen > r.maxBufSize {
				r.err = ErrCorrupt
				return 0, r.err
			}
			orgBuf := <-toRead
			if cap(orgBuf) < chunkLen {
				orgBuf = make([]byte, max(chunkLen, bufSize))
			}
			buf := orgBuf[:chunkLen]

			if !r.readFull(buf, false) {
				return 0, r.err
			}

			checksum := uint32(buf[0]) | uint32(buf[1])<<8 | uint32(buf[2])<<16 | uint32(buf[3])<<24
			buf = buf[checksumSize:]

			n, err := DecodedLen(buf)
			if err != nil {
				r.err = err
				return 0, r.err
			}
			if r.snappyFrame && n > maxSnappyBlockSize {
				r.err = ErrCorrupt
				return 0, r.err
			}

			if n > r.maxBlock {
				r.err = ErrTooLarge
				return 0, r.err
			}
			wg.Add(1)

			db := <-writtenBlocks
			entry := <-reUse
			queue <- entry
			r.blockStart += int64(n)
			go func() {
				defer wg.Done()
				dst, cl := db.room(n, sd, limit, blockSize)
				decoded := dst[cl:]
				_, err := s2.Decode(decoded, buf)
				toRead <- orgBuf
				if err != nil {
					writtenBlocks <- db
					writeBuf(decBuf{}, nil, entry, err)
					return
				}
				if !r.ignoreCRC && crc(decoded) != checksum {
					writtenBlocks <- db
					writeBuf(decBuf{}, nil, entry, ErrCRC)
					return
				}
				writeBuf(db, decoded, entry, nil)
			}()
			continue
		case chunkTypeMinLZCompressedData, chunkTypeMinLZCompressedDataCompCRC:
			r.blockStart += int64(r.j)
			r.j = 0

			// Section 4.2. Compressed data (chunk type 0x00).
			if chunkLen < checksumSize {
				r.err = ErrCorrupt
				return 0, r.err
			}
			if chunkLen > r.maxBufSize {
				r.err = ErrCorrupt
				return 0, r.err
			}
			orgBuf := <-toRead
			if cap(orgBuf) < chunkLen {
				orgBuf = make([]byte, max(chunkLen, bufSize))
			}
			buf := orgBuf[:chunkLen]

			if !r.readFull(buf, false) {
				return 0, r.err
			}

			checksum := uint32(buf[0]) | uint32(buf[1])<<8 | uint32(buf[2])<<16 | uint32(buf[3])<<24
			buf = buf[checksumSize:]

			n, hdrSize, typ, err := minLZChunkHeader(buf)
			if err != nil {
				r.err = err
				return 0, r.err
			}

			if n > r.maxBlock {
				r.err = ErrTooLarge
				return 0, r.err
			}
			d, ok := r.blockDict(typ, n)
			if !ok {
				return 0, r.err
			}
			r.blockStart += int64(n)
			buf = buf[hdrSize:]
			if n == 0 || n < len(buf) {
				r.err = ErrCorrupt
				return 0, r.err
			}

			wg.Add(1)

			db := <-writtenBlocks
			entry := <-reUse
			queue <- entry
			go func() {
				defer wg.Done()
				dst, cl := db.room(n, sd, limit, blockSize)
				decoded := dst[cl:]
				ok := decodeMinLZBlock(dst, cl, buf, typ, d)
				var actualChecksum uint32
				if ok && !r.ignoreCRC && chunkType == chunkTypeMinLZCompressedDataCompCRC {
					actualChecksum = crc(buf)
				}

				toRead <- orgBuf
				if !ok {
					if debug {
						fmt.Println("ERR: Decoder failed")
					}
					writtenBlocks <- db
					writeBuf(decBuf{}, nil, entry, ErrCorrupt)
					return
				}
				if !r.ignoreCRC && chunkType != chunkTypeMinLZCompressedDataCompCRC {
					actualChecksum = crc(decoded)
				}
				if !r.ignoreCRC && actualChecksum != checksum {
					if debug {
						fmt.Println("ERR: CRC mismatch", crc(decoded), checksum)
					}
					writtenBlocks <- db
					writeBuf(decBuf{}, nil, entry, ErrCRC)
					return
				}
				writeBuf(db, decoded, entry, nil)
			}()
			continue
		case chunkTypeMinLZSIMD:
			r.blockStart += int64(r.j)
			r.j = 0
			if !r.simd || chunkLen > r.maxBufSize {
				r.err = ErrCorrupt
				return 0, r.err
			}
			orgBuf := <-toRead
			if cap(orgBuf) < chunkLen {
				orgBuf = make([]byte, max(chunkLen, bufSize))
			}
			buf := orgBuf[:chunkLen]
			if !r.readFull(buf, false) {
				return 0, r.err
			}
			n, typ, block, err := simdChunkBlock(buf, r.maxBlock)
			if err != nil {
				r.err = err
				return 0, r.err
			}
			d, ok := r.blockDict(typ, n)
			if !ok {
				return 0, r.err
			}
			r.blockStart += int64(n)

			wg.Add(1)
			db := <-writtenBlocks
			entry := <-reUse
			queue <- entry
			go func() {
				defer wg.Done()
				dst, cl := db.room(n, sd, limit, blockSize)
				decoded := dst[cl:]
				if d == nil {
					dst = decoded
				}
				err := decodeSIMDChunkDict(dst, buf, block, d, typ == simdPhraseBlockType, r.ignoreCRC)
				toRead <- orgBuf
				if err != nil {
					writtenBlocks <- db
					writeBuf(decBuf{}, nil, entry, err)
					return
				}
				writeBuf(db, decoded, entry, nil)
			}()
			continue
		case chunkTypeUncompressedData:
			// Section 4.3. Uncompressed data (chunk type 0x01).
			if chunkLen < checksumSize {
				r.err = ErrCorrupt
				return 0, r.err
			}
			if chunkLen > r.maxBufSize {
				r.err = ErrCorrupt
				return 0, r.err
			}
			r.blockStart += int64(r.j)
			r.j = 0
			if !r.readFull(r.tmp[:checksumSize], false) {
				return 0, r.err
			}
			checksum := binary.LittleEndian.Uint32(r.tmp[:])
			// Read content.
			n := chunkLen - checksumSize
			r.blockStart += int64(n)

			if r.snappyFrame && n > maxSnappyBlockSize {
				r.err = ErrCorrupt
				return 0, r.err
			}
			if n > r.maxBlock {
				r.err = ErrTooLarge
				return 0, r.err
			}

			// Read uncompressed into a write buffer.
			db := <-writtenBlocks
			dst, cl := db.room(n, sd, limit, blockSize)
			buf := dst[cl:]
			if !r.readFull(buf, false) {
				return 0, r.err
			}
			wg.Add(1)
			entry := <-reUse
			queue <- entry
			// The checksum takes as long as reading the chunk, so it runs with the writer, not here.
			go func() {
				defer wg.Done()
				if !r.ignoreCRC && crc(buf) != checksum {
					writtenBlocks <- db
					writeBuf(decBuf{}, nil, entry, ErrCRC)
					return
				}
				writeBuf(db, buf, entry, nil)
			}()
			continue
		case chunkTypeEOF:
			if chunkLen != 0 {
				if chunkLen > binary.MaxVarintLen64 {
					r.err = ErrCorrupt
					return 0, r.err
				}

				buf := r.tmp[:chunkLen]
				if !r.readFull(buf, false) {
					return 0, r.err
				}
				if !r.ignoreStreamID {
					wantSize, n := binary.Uvarint(buf[:chunkLen])
					if n != chunkLen {
						if debug {
							fmt.Println("ERR: EOF chunk length mismatch", n, chunkLen)
						}
						r.err = ErrCorrupt
						return 0, r.err
					}
					if lo, hi := r.streamSize(); wantSize < lo || wantSize > hi {
						if debug {
							fmt.Println("ERR: EOF data length mismatch", wantSize, lo, hi)
						}
						r.err = ErrCorrupt
						return 0, r.err
					}
				}
			}
			r.wantEOF = false
			r.readHeader = false
			continue
		case ChunkTypeStreamIdentifier:
			// Section 4.1. Stream identifier (chunk type 0xff).
			if !r.readStreamID(chunkLen, true) {
				return 0, r.err
			}
			continue
		case chunkTypeDict, chunkTypeDictID:
			if !r.readDict(chunkType, chunkLen) {
				return 0, r.err
			}
			continue
		}

		if chunkType <= maxNonSkippableChunk {
			if debug {
				fmt.Printf("ERR chunktype: 0x%x\n", chunkType)
			}
			// Section 4.5. Reserved unskippable chunks (chunk types 0x04-0x3f).
			r.err = ErrUnsupported
			return 0, r.err
		}

		// Section 4.4 Padding (chunk type 0xfe).
		// Section 4.6. Reserved skippable chunks (chunk types 0x40-0xfd).
		if !r.skippable(r.buf, chunkLen, false, chunkType) {
			return 0, r.err
		}
	}
	return 0, r.err
}

// readStreamID reads the body of a stream identifier chunk of n bytes, which starts a stream.
// With alloc, it sizes the buffer Read decodes from.
func (r *Reader) readStreamID(n int, alloc bool) bool {
	// A MinLZ stream ends with its EOF chunk before the next stream, as before the end of the input (SPEC.md 4.6).
	// A start at an index entry without a listed stream may be at the identifier, before any output of a stream.
	if r.wantEOF && (r.jumpBlock == 0 || r.blockStart+int64(r.j) > r.streamStart) {
		r.err = ErrCorrupt
		return false
	}
	if n < magicBodyLen || n > len(r.tmp) {
		r.err = errIdentifierLen(n)
		return false
	}
	if !r.readFull(r.tmp[:n], false) {
		return false
	}
	r.blockStart += int64(r.j)
	r.i, r.j = 0, 0
	r.streamStart, r.jumpBlock = r.blockStart, 0
	r.dict = nil
	body := r.tmp[:n]
	if r.listed {
		if r.err = r.checkStreamID(body); r.err != nil {
			return false
		}
	}
	if string(body[:len(magicBody)]) == magicBody {
		return r.minLzHeader(body, alloc)
	}
	if n != magicBodyLen {
		r.err = errIdentifierLen(n)
		return false
	}
	if !r.allowFallback {
		r.err = ErrUnsupported
		return false
	}
	r.maxBlock = r.maxBlockOrg
	r.maxBufSize = MaxEncodedLen(r.maxBlock) + checksumSize
	r.simd = false
	if string(body) != magicBodyS2 && string(body) != magicBodySnappy {
		r.err = ErrUnsupported
		return false
	}
	r.snappyFrame = string(body) == magicBodySnappy
	return true
}

// minLzHeader reads the MinLZ stream identifier hdr. With alloc, it sizes the buffer Read decodes from.
func (r *Reader) minLzHeader(hdr []byte, alloc bool) (ok bool) {
	id, err := parseStreamID(hdr)
	if err != nil {
		r.err = err
		return false
	}
	r.simd, r.wantDict = id.simd, id.dict
	r.maxBlock = id.maxBlock
	r.maxBufSize = MaxEncodedLen(r.maxBlock) + checksumSize
	if r.maxBlock > r.maxBlockOrg {
		r.err = ErrTooLarge
		return false
	}
	if alloc && !r.ensureBufferSize(MaxEncodedLen(r.maxBlock)+checksumSize) {
		if r.err == nil {
			r.err = ErrTooLarge
		}
		return false
	}
	r.snappyFrame = false
	r.wantEOF = true
	return true
}

// dictChunk checks that chunks of type typ are dictionary chunks exactly where one must be:
// directly after a stream identifier with the dictionary flag (SPEC_DICT.md 3.2).
// A sidecar has a 0x47 chunk there instead, which references the dictionary chunk, and which only 0x44 chunks
// may come before (SPEC_DICT.md 3.5, A.3). A sidecar holds no blocks: from the first of these chunks to the EOF chunk,
// the stream is read as between streams, where blocks are corrupt. So no block decodes without its dictionary.
func (r *Reader) dictChunk(typ byte) bool {
	// A listed stream has its dictionary chunk (SPEC_DICT.md A.3).
	if r.wantDict && (typ == chunkTypeSearchInfo || typ == chunkTypeRemoteBlockRef) && r.listedAt == nil {
		r.readHeader = false
		return true
	}
	if (typ == chunkTypeDict || typ == chunkTypeDictID) != r.wantDict {
		r.err = ErrCorrupt
		return false
	}
	return true
}

// dictRef reads the 0x47 chunk of n bytes that a sidecar has where a dictionary chunk must be.
// It must start with the reference to the dictionary chunk, whose size field is the maximum block size (SPEC_DICT.md 3.5).
// Decoders check only that reference (SPEC_DICT.md A.3): the others are for searchers.
func (r *Reader) dictRef(n int) bool {
	r.wantDict = false
	// 0x47 chunks have no size limit. ReadAll grows the data as it reads, so a chunk cut short doesn't allocate its length.
	b, err := io.ReadAll(io.LimitReader(r.r, int64(n)))
	switch {
	case err != nil:
		r.err = err
	case len(b) < n, !dictRefOK(b, r.maxBlock):
		r.err = ErrCorrupt
	}
	return r.err == nil
}

// dictRefOK reports whether the 0x47 chunk data b starts with a reference to a dictionary chunk in a stream with
// the maximum block size maxBlock: two varints, the second of them maxBlock.
func dictRefOK(b []byte, maxBlock int) bool {
	_, k := binary.Uvarint(b)
	if k <= 0 {
		return false
	}
	size, m := binary.Uvarint(b[k:])
	return m > 0 && size == uint64(maxBlock)
}

// readDict reads a dictionary chunk of type typ and n bytes, whose dictionary is the one of the stream.
// The chunk of a listed stream must be the listed one (SPEC_DICT.md A.3).
func (r *Reader) readDict(typ byte, n int) bool {
	r.wantDict = false
	at := r.listedAt
	r.listedAt = nil
	size := 0
	if typ == chunkTypeDict {
		size = chunkHeaderSize + n
	}
	switch {
	case at != nil && at.DictSize != size:
		r.err = ErrCorrupt
	case typ == chunkTypeDict:
		r.dict, r.err = r.embeddedDict(n)
	case n != dictIDSize:
		r.err = ErrCorrupt
	case r.readFull(r.tmp[:dictIDSize], false):
		id := binary.LittleEndian.Uint64(r.tmp[:])
		if at != nil && id != at.DictID {
			r.err = ErrCorrupt
			break
		}
		r.dict, r.err = r.callerDict(id)
	}
	if r.err == nil && at != nil && r.dict.ID() != at.DictID {
		r.err = ErrCorrupt
	}
	return r.err == nil
}

// embeddedDict reads and returns the dictionary of a 0x21 chunk of n bytes.
func (r *Reader) embeddedDict(n int) (*Dict, error) {
	switch {
	case n < dictIDSize+2 || n > dictMaxSize:
		return nil, ErrCorrupt
	case n > r.maxDictSize:
		return nil, ErrTooLarge
	}
	b := make([]byte, n)
	if !r.readFull(b, false) {
		return nil, r.err
	}
	return r.dictOf(b)
}

// dictOf returns the dictionary stored as b, the data of a 0x21 chunk: one the reader has with the same bytes,
// which keeps decode buffers that hold its content, or else b parsed, which it keeps.
func (r *Reader) dictOf(b []byte) (*Dict, error) {
	if storedAs(r.dbuf.d, b) {
		return r.dbuf.d, nil
	}
	if storedAs(r.lastDict, b) {
		return r.lastDict, nil
	}
	if r.ix != nil {
		for _, d := range r.ix.dicts {
			if storedAs(d, b) {
				return d, nil
			}
		}
	}
	d, err := parseStored(b, r.dicts)
	if err == nil {
		r.lastDict = d
	}
	return d, err
}

// callerDict returns the dictionary with ID id that the caller gave, or DictMissingError.
// 0x22 chunks resolve to no other dictionary, as streams are independent (SPEC_DICT.md 3.2).
func (r *Reader) callerDict(id uint64) (*Dict, error) {
	return appDict(r.dicts, r.resolver, id)
}

// appDict returns the dictionary with ID id in dicts, else from resolver, if not nil, or DictMissingError.
func appDict(dicts []*Dict, resolver func(id uint64) (*Dict, error), id uint64) (*Dict, error) {
	for _, d := range dicts {
		if d.ID() == id {
			return d, nil
		}
	}
	if resolver != nil {
		d, err := resolver(id)
		switch {
		case err == io.EOF:
			// Passed on, io.EOF would end the stream without an error.
			return nil, io.ErrUnexpectedEOF
		case err != nil:
			return nil, err
		case d != nil && d.stored == nil:
			return nil, errDictZero
		case d != nil && d.ID() != id:
			return nil, fmt.Errorf("minlz: dictionary resolver gave dictionary %s for %s", dictIDString(d.ID()), dictIDString(id))
		case d != nil:
			return d, nil
		}
	}
	return nil, DictMissingError{ID: id}
}

// blockDict returns the dictionary of a block of type typ and n bytes, as blockDictOf does for the stream's.
func (r *Reader) blockDict(typ, n int) (*Dict, bool) {
	d, err := blockDictOf(r.dict, typ, n, r.maxBlock)
	if err != nil {
		r.err = err
		return nil, false
	}
	return d, true
}

// blockDictOf returns the dictionary of a block of type typ and n bytes in a stream with dictionary d, or none:
// for types 2-5 d, else nil. The stream must have one, with a phrase book for types 4 and 5,
// whose content and the block fit maxBlock, the maximum block size.
func blockDictOf(d *Dict, typ, n, maxBlock int) (*Dict, error) {
	switch {
	case typ < simdDictBlockType:
		return nil, nil
	case d == nil || typ >= simdPhraseBlockType && d.phrases == nil:
		return nil, ErrCorrupt
	case len(d.content)+n > maxBlock:
		return nil, ErrTooLarge
	}
	return d, nil
}

// decodeMinLZBlock decodes block, a MinLZ block of type typ, to dst[cl:].
// Blocks of type 3 and 5 use d, whose content dst starts with, or with cl 0 stays in place.
func decodeMinLZBlock(dst []byte, cl int, block []byte, typ int, d *Dict) bool {
	if d == nil {
		return minLZDecode(dst[cl:], block) == 0
	}
	var ph *dictPhrases
	if typ == minLZPhraseBlockType {
		ph = d.phrases
	}
	var cont []byte
	if cl == 0 {
		cont = d.content
	}
	return minLZDecodeDict(dst, block, cl, d.repeat, cont, ph) == 0
}

// minLZChunkHeader returns the decoded size, the header length and the type of the block of a MinLZ chunk (0x02, 0x03).
// The chunk type fixes the block type to 0, 3 or 5, so other types are corrupt, not unsupported as for the block API.
func minLZChunkHeader(block []byte) (blockLen, headerLen, typ int, err error) {
	v, n := binary.Uvarint(block)
	if t := v >> 24; n <= 0 || t != 0 && t != minLZDictBlockType && t != minLZPhraseBlockType {
		return 0, 0, 0, ErrCorrupt
	}
	return int(v & (1<<24 - 1)), n, int(v >> 24), nil
}

// simdChunkBlock returns the decoded size, the type and the SIMD block of the payload of a SIMD chunk.
// As for minLZChunkHeader, types other than 1, 2 and 4 are corrupt.
func simdChunkBlock(payload []byte, maxBlock int) (n, typ int, block []byte, err error) {
	if len(payload) < simdHashSize {
		return 0, 0, nil, ErrCorrupt
	}
	n, typ, block, err = simdHeaderOf(payload[simdHashSize:], true)
	switch {
	case err == ErrUnsupported:
		err = ErrCorrupt
	case err == nil && n > maxBlock:
		err = ErrTooLarge
	}
	return n, typ, block, err
}

// decodeSIMDChunkDict decodes block, the SIMD block of payload, to dst, which must have the decoded size.
// Unless ignoreHash is set, the decoded data must match the hash of payload.
// A block of type 2, or 4 with ent, uses dictionary d: then dst starts with the content of d, and the hash is of
// the output after it.
func decodeSIMDChunkDict(dst, payload, block []byte, d *Dict, ent, ignoreHash bool) error {
	h, err := decodeSIMDDict(dst, block, d, ent, false, !ignoreHash)
	if err == nil && !ignoreHash && h != binary.LittleEndian.Uint64(payload) {
		err = ErrCRC
	}
	return err
}

// Skip will skip n bytes forward in the decompressed output.
// For larger skips this consumes less CPU and is faster than reading output and discarding it.
// CRC is not checked on skipped blocks.
// io.ErrUnexpectedEOF is returned if the stream ends before all bytes have been skipped.
// If a decoding error is encountered subsequent calls to Read will also fail.
func (r *Reader) Skip(n int64) error {
	if n < 0 {
		return errors.New("attempted negative skip")
	}
	if r.err != nil {
		return r.err
	}

	for n > 0 {
		if r.i < r.j {
			// Skip in buffer.
			// decoded[i:j] contains decoded bytes that have not yet been passed on.
			left := int64(r.j - r.i)
			if left >= n {
				tmp := int64(r.i) + n
				if tmp > math.MaxInt32 {
					return errors.New("minlz: internal overflow in skip")
				}
				r.i = int(tmp)
				return nil
			}
			n -= int64(r.j - r.i)
			r.i = r.j
		}

		// Buffer empty; read blocks until we have content.
		if !r.readFull(r.tmp[:4], !r.wantEOF) {
			if r.err == io.EOF {
				r.err = io.ErrUnexpectedEOF
			}
			return r.err
		}
		chunkType := r.tmp[0]
		if !r.readHeader {
			if chunkType == ChunkTypeStreamIdentifier {
				r.readHeader = true
			} else if chunkType <= maxNonSkippableChunk && chunkType != chunkTypeEOF {
				r.err = ErrCorrupt
				return r.err
			}
		}

		chunkLen := int(r.tmp[1]) | int(r.tmp[2])<<8 | int(r.tmp[3])<<16
		if !r.dictChunk(chunkType) {
			return r.err
		}

		// The chunk types are specified at
		// https://github.com/google/snappy/blob/master/framing_format.txt
		switch chunkType {
		case chunkTypeMinLZCompressedData, chunkTypeMinLZCompressedDataCompCRC:
			r.blockStart += int64(r.j)
			// Section 4.2. Compressed data (chunk type 0x00).
			if chunkLen < checksumSize {
				r.err = ErrCorrupt
				return r.err
			}
			if !r.ensureBufferSize(chunkLen) {
				if r.err == nil {
					r.err = ErrTooLarge
				}
				return r.err
			}
			buf := r.buf[:chunkLen]
			if !r.readFull(buf, false) {
				return r.err
			}
			checksum := uint32(buf[0]) | uint32(buf[1])<<8 | uint32(buf[2])<<16 | uint32(buf[3])<<24
			buf = buf[checksumSize:]

			dLen, hdrSize, typ, err := minLZChunkHeader(buf)
			if err != nil {
				r.err = err
				return r.err
			}
			if dLen > r.maxBlock {
				r.err = ErrTooLarge
				return r.err
			}
			d, ok := r.blockDict(typ, dLen)
			if !ok {
				return r.err
			}
			if dLen == 0 || dLen < len(buf)-hdrSize {
				r.err = ErrCorrupt
				return r.err
			}
			// Check if destination is within this block
			if int64(dLen) > n {
				dst, cl := r.dbuf.room(dLen, r.dict, r.maxBlock, 0)
				r.decoded = dst[cl:]
				buf = buf[hdrSize:]
				if !decodeMinLZBlock(dst, cl, buf, typ, d) {
					r.err = ErrCorrupt
					return r.err
				}
				toCRC := r.decoded[:dLen]
				if chunkType == chunkTypeMinLZCompressedDataCompCRC {
					toCRC = buf
				}
				if !r.ignoreCRC && crc(toCRC) != checksum {
					r.err = ErrCRC
					return r.err
				}
			} else {
				// Skip block completely
				n -= int64(dLen)
				r.blockStart += int64(dLen)
				dLen = 0
			}
			r.i, r.j = 0, dLen
			continue
		case chunkTypeMinLZSIMD:
			r.blockStart += int64(r.j)
			if !r.simd {
				r.err = ErrCorrupt
				return r.err
			}
			if !r.ensureBufferSize(chunkLen) {
				if r.err == nil {
					r.err = ErrTooLarge
				}
				return r.err
			}
			buf := r.buf[:chunkLen]
			if !r.readFull(buf, false) {
				return r.err
			}
			dLen, typ, block, err := simdChunkBlock(buf, r.maxBlock)
			if err != nil {
				r.err = err
				return r.err
			}
			d, ok := r.blockDict(typ, dLen)
			if !ok {
				return r.err
			}
			// Check if destination is within this block
			if int64(dLen) > n {
				dst, cl := r.dbuf.room(dLen, r.dict, r.maxBlock, 0)
				r.decoded = dst[cl:]
				if d == nil {
					dst = r.decoded
				}
				if err := decodeSIMDChunkDict(dst, buf, block, d, typ == simdPhraseBlockType, r.ignoreCRC); err != nil {
					r.err = err
					return r.err
				}
			} else {
				// Skip block completely
				n -= int64(dLen)
				r.blockStart += int64(dLen)
				dLen = 0
			}
			r.i, r.j = 0, dLen
			continue
		case chunkTypeLegacyCompressedData:
			if !r.allowFallback {
				r.err = ErrUnsupported
				return r.err
			}

			r.blockStart += int64(r.j)
			// Section 4.2. Compressed data (chunk type 0x00).
			if chunkLen < checksumSize {
				r.err = ErrCorrupt
				return r.err
			}
			if !r.ensureBufferSize(chunkLen) {
				if r.err == nil {
					r.err = ErrTooLarge
				}
				return r.err
			}
			buf := r.buf[:chunkLen]
			if !r.readFull(buf, false) {
				return r.err
			}
			checksum := uint32(buf[0]) | uint32(buf[1])<<8 | uint32(buf[2])<<16 | uint32(buf[3])<<24
			buf = buf[checksumSize:]

			dLen, err := DecodedLen(buf)
			if err != nil {
				r.err = err
				return r.err
			}
			if dLen > r.maxBlock {
				r.err = ErrCorrupt
				return r.err
			}
			// Check if destination is within this block
			if int64(dLen) > n {
				dst, cl := r.dbuf.room(dLen, r.dict, r.maxBlock, 0)
				r.decoded = dst[cl:]
				if _, err := s2.Decode(r.decoded, buf); err != nil {
					r.err = err
					return r.err
				}
				if !r.ignoreCRC && crc(r.decoded[:dLen]) != checksum {
					r.err = ErrCRC
					return r.err
				}
			} else {
				// Skip block completely
				n -= int64(dLen)
				r.blockStart += int64(dLen)
				dLen = 0
			}
			r.i, r.j = 0, dLen
			continue
		case chunkTypeUncompressedData:
			r.blockStart += int64(r.j)
			// Section 4.3. Uncompressed data (chunk type 0x01).
			if chunkLen < checksumSize {
				r.err = ErrCorrupt
				return r.err
			}
			if !r.ensureBufferSize(chunkLen) {
				if r.err == nil {
					r.err = ErrTooLarge
				}
				return r.err
			}
			buf := r.buf[:checksumSize]
			if !r.readFull(buf, false) {
				return r.err
			}
			checksum := uint32(buf[0]) | uint32(buf[1])<<8 | uint32(buf[2])<<16 | uint32(buf[3])<<24
			// Read directly into r.decoded instead of via r.buf.
			n2 := chunkLen - checksumSize
			if n2 > r.maxBlock {
				r.err = ErrCorrupt
				return r.err
			}
			dst, cl := r.dbuf.room(n2, r.dict, r.maxBlock, 0)
			r.decoded = dst[cl:]
			if !r.readFull(r.decoded, false) {
				return r.err
			}
			if int64(n2) <= n {
				// Skip block completely
				n -= int64(n2)
				r.blockStart += int64(n2)
				n2 = 0
			} else if !r.ignoreCRC && crc(r.decoded[:n2]) != checksum {
				r.err = ErrCRC
				return r.err
			}
			r.i, r.j = 0, n2
			continue
		case chunkTypeEOF:
			if chunkLen != 0 {
				if chunkLen > binary.MaxVarintLen64 {
					r.err = ErrCorrupt
					return r.err
				}

				buf := r.tmp[:chunkLen]
				if !r.readFull(buf, false) {
					return r.err
				}
				if !r.ignoreStreamID {
					wantSize, n := binary.Uvarint(buf[:chunkLen])
					if n != chunkLen {
						r.err = ErrCorrupt
						return r.err
					}
					if lo, hi := r.streamSize(); wantSize < lo || wantSize > hi {
						r.err = ErrCorrupt
						return r.err
					}
				}
			}
			r.wantEOF = false
			r.readHeader = false
			continue
		case ChunkTypeStreamIdentifier:
			// Section 4.1. Stream identifier (chunk type 0xff).
			if !r.readStreamID(chunkLen, true) {
				return r.err
			}
			continue
		case chunkTypeDict, chunkTypeDictID:
			if !r.readDict(chunkType, chunkLen) {
				return r.err
			}
			continue
		}

		if chunkType <= maxNonSkippableChunk {
			// Section 4.5. Reserved unskippable chunks (chunk types 0x02-0x7f).
			r.err = ErrUnsupported
			return r.err
		}
		// Section 4.4 Padding (chunk type 0xfe).
		// Section 4.6. Reserved skippable chunks (chunk types 0x80-0xfd).
		if !r.skippable(r.buf, chunkLen, false, chunkType) {
			return r.err
		}
	}
	return nil
}

// ReadSeeker provides random or forward seeking in compressed content.
// See Reader.ReadSeeker
type ReadSeeker struct {
	*Reader
	readAtMu sync.Mutex
}

// ReadSeeker will return an io.ReadSeeker and io.ReaderAt
// compatible version of the reader.
// The original input must support the io.Seeker interface.
// A custom index can be specified which will be used if supplied.
// When using a custom index, it will not be read from the input stream.
// Without one, the index at the end of the input is used, joined with those of the streams before it (Index.LoadStream).
// Compressed offset 0 of the index is at offset 0 of the input.
// A seek through an index that lists streams, as indexes of streams with dictionaries do, reads and checks
// the identifier and the dictionary chunk of the stream it seeks into first, see Index.NewReader.
// The ReadSeeker keeps up to 8 dictionaries it read for later seeks into their streams.
// If the stream names its dictionary by ID, and neither ReaderDicts nor ReaderDictResolver has it,
// the seek returns a DictMissingError, and the reader stays where it was.
// After a seek through other indexes, SIMD chunks and blocks up to ReaderMaxBlockSize are accepted
// until a stream identifier is read, and the size in the next EOF chunk is only checked against a range.
// Read decodes a block straight into p when p holds all of it, and that block is not kept,
// so seeking back into it goes through the index: the block is read and decoded again.
// The ReadAt position will affect regular reads and the current position of Seek.
// So using Read after ReadAt will continue from where the ReadAt stopped.
// No functions should be used concurrently.
// The returned ReadSeeker contains a shallow reference to the existing Reader,
// meaning changes performed to one is reflected in the other.
func (r *Reader) ReadSeeker(index []byte) (rrs *ReadSeeker, err error) {
	// Read index if provided.
	if len(index) != 0 {
		// A new Index, as r.index may be the caller's (Index.NewReader).
		// It replaces r.index once loaded, as reads go on with r.index after an error.
		ix := &Index{}
		if _, err := ix.Load(index); err != nil {
			return nil, ErrCantSeek{Reason: "loading index returned: " + err.Error()}
		}
		// Reads go on from where r is, which no entry of ix started: until a seek, they check no streams against it.
		r.index, r.listed, r.listedAt = ix, false, nil
	}

	// Check if input is seekable
	rs, ok := r.r.(io.ReadSeeker)
	if !ok {
		return nil, ErrCantSeek{Reason: "input stream isn't seekable"}
	}
	r.ix = &indexReads{src: rs}

	if r.index != nil {
		// Seekable and index, ok...
		return &ReadSeeker{Reader: r}, nil
	}

	// Load from stream. r.index is set only once that succeeds: a retry would use what it holds.
	ix := &Index{}

	// Read current position.
	pos, err := rs.Seek(0, io.SeekCurrent)
	if err != nil {
		return nil, ErrCantSeek{Reason: "seeking input returned: " + err.Error()}
	}

	err = ix.LoadStream(rs)
	// Reads go on from pos: a source that can't go back there stops the reader.
	if _, err2 := rs.Seek(pos, io.SeekStart); err2 != nil {
		r.err = ErrCantSeek{Reason: "seeking input returned: " + err2.Error()}
		return nil, r.err
	}
	if err != nil {
		if err == ErrUnsupported {
			return nil, ErrCantSeek{Reason: "input stream does not contain an index"}
		}
		return nil, ErrCantSeek{Reason: "reading index returned: " + err.Error()}
	}
	r.index = ix
	return &ReadSeeker{Reader: r}, nil
}

// Seek allows seeking in compressed data.
func (r *ReadSeeker) Seek(offset int64, whence int) (int64, error) {
	inBlock, stopped := true, r.err
	if r.err != nil {
		// A missing dictionary only stops reads in its stream.
		// Only the end of the input is io.EOF itself: errors that wrap it, as from a resolver, stop the reader.
		if r.err != io.EOF && !errors.Is(r.err, ErrDictMissing) {
			return 0, r.err
		}
		// After a missing dictionary, the source is past the chunk that names it, so only the index goes on.
		inBlock = r.err == io.EOF
		// Reset on EOF
		r.err = nil
	}

	// Calculate absolute offset.
	absOffset := offset

	switch whence {
	case io.SeekStart:
	case io.SeekCurrent:
		absOffset = r.blockStart + int64(r.i) + offset
	case io.SeekEnd:
		if r.index == nil {
			return 0, ErrUnsupported
		}
		absOffset = r.index.TotalUncompressed + offset
	default:
		r.err = stopped
		return 0, ErrUnsupported
	}

	if absOffset < 0 {
		r.err = stopped
		return 0, errors.New("seek before start of file")
	}

	// If we are inside current block, or at its end where the source already is, no need to seek.
	// This includes no offset changes. Before the reader has read from the source, the source may be anywhere.
	// ReaderIgnoreStreamIdentifier sets readHeader before that, so the reader must also hold a block or be past offset 0:
	// a block decoded straight into p, or an index jump, leaves r.j at 0 with the source in place.
	if inBlock && r.readHeader && (r.j > 0 || r.blockStart > 0) && absOffset >= r.blockStart && absOffset <= r.blockStart+int64(r.j) {
		r.i = int(absOffset - r.blockStart)
		return r.blockStart + int64(r.i), nil
	}

	// We can seek and we have an index.
	pos := r.blockStart + int64(r.i)
	if moved, err := r.seekIndex(absOffset); err != nil {
		// The reader stays where it was, also stopped at a missing dictionary. A failed skip moved it,
		// so it goes back, where it read before. If that fails too, it stays stopped with the error of the skip.
		// Stopped at a missing dictionary, it was at the start of that stream, where only seeks go on: it stays there.
		if moved {
			r.err = nil
			if _, err2 := r.seekIndex(pos); err2 != nil {
				r.err = err
				if errors.Is(stopped, ErrDictMissing) {
					r.err, r.blockStart, r.i, r.j = stopped, pos, 0, 0
				}
			}
		}
		if r.err == nil {
			r.err = stopped
		}
		return r.blockStart + int64(r.i), err
	}
	return absOffset, nil
}

// seekIndex moves r to the entry of r.index at or before uncompressed offset off, and skips forward to off.
// moved reports whether r moved before an error.
func (r *ReadSeeker) seekIndex(off int64) (moved bool, err error) {
	e, err := r.index.FindEntry(off)
	if err == nil && e.UncompressedOffset > off {
		err = fmt.Errorf("minlz seek: (internal error) u (%d) > absOffset (%d)", e.UncompressedOffset, off)
	}
	if err == nil {
		err = r.startEntry(e)
	}
	if err != nil {
		return false, err
	}
	return true, r.Skip(off - e.UncompressedOffset)
}

// startEntry makes r decode from the entry e of r.index, which it reads through r.ix.src.
// If e has a stream, r reads and checks the identifier and the dictionary chunk of the stream first, gets the
// dictionary, and decodes from the entry as if it had read them (SPEC_DICT.md 3.4). Other entries start leniently.
// On an error, r stays where it was.
func (r *Reader) startEntry(e IndexEntry) error {
	if e.Stream == nil {
		return r.startLenient(e.CompressedOffset, e.UncompressedOffset)
	}
	k := r.index.streamAt(e.Stream.Offset)
	s := &r.index.Streams[k]
	if s.MaxBlockSize > r.maxBlockOrg {
		return ErrTooLarge
	}
	d, err := r.streamDict(k)
	if err != nil {
		return err
	}
	// An entry at the identifier decodes after the dictionary chunk, with the exact size of the stream.
	c, exact := e.CompressedOffset, e.CompressedOffset == s.Offset
	if exact {
		c += s.startLen()
	}
	if _, err := r.ix.src.Seek(c, io.SeekStart); err != nil {
		return err
	}
	r.dict, r.wantDict, r.listed, r.listedAt, r.listedFrom = d, false, true, nil, c
	r.maxBlock, r.simd, r.snappyFrame = s.MaxBlockSize, s.SIMD, false
	r.maxBufSize = MaxEncodedLen(r.maxBlock) + checksumSize
	r.readHeader, r.wantEOF = true, true
	r.streamStart, r.jumpBlock = e.UncompressedOffset, 0
	if !exact {
		r.jumpBlock = r.maxBlock
	}
	r.i, r.j, r.blockStart = 0, 0, e.UncompressedOffset
	return nil
}

// startLenient makes r decode from compressed offset c and uncompressed offset u, without reading the stream identifier
// before it: until it reads one, r accepts SIMD chunks and blocks up to ReaderMaxBlockSize (SPEC.md 4.12).
func (r *Reader) startLenient(c, u int64) error {
	src := r.ix.src
	if !r.readHeader {
		// Read the block size of the stream identifier at the start, for the buffers after a jump.
		// Seek to start, since we may be at EOF. The block size is only a hint: the stream there may be one
		// that the reader can't decode, which must not stop seeks into other streams.
		if _, r.err = src.Seek(0, io.SeekStart); r.err != nil {
			return r.err
		}
		r.blockStart, r.i, r.j = 0, 0, 0
		r.listed, r.listedAt, r.jumpBlock = false, nil, r.maxBlockOrg
		if !r.readFull(r.tmp[:4], true) {
			return r.err
		}
		if n := int(r.tmp[1]) | int(r.tmp[2])<<8 | int(r.tmp[3])<<16; r.tmp[0] == ChunkTypeStreamIdentifier && n >= magicBodyLen && n <= len(r.tmp) {
			if !r.readFull(r.tmp[:n], false) {
				return r.err
			}
			if id, err := parseMinLZStreamID(r.tmp[:n]); err == nil && id.maxBlock <= r.maxBlockOrg {
				r.jumpBlock = id.maxBlock
			}
		}
		// If the seek to c fails, r reads from the start.
		if _, r.err = src.Seek(0, io.SeekStart); r.err != nil {
			return r.err
		}
	}

	// Seek to next block
	if _, err := src.Seek(c, io.SeekStart); err != nil {
		return err
	}
	// The jump skips the identifier of the target stream, which may not be the last one read:
	// until the next one, accept what any identifier allows. The hash still verifies SIMD chunks.
	r.simd = true
	r.snappyFrame = false
	if r.jumpBlock == 0 {
		r.jumpBlock = r.maxBlock
	}
	r.maxBlock = r.maxBlockOrg
	r.maxBufSize = MaxEncodedLen(r.maxBlock) + checksumSize
	r.streamStart = u
	r.readHeader, r.wantDict = true, false
	// An S2 or Snappy stream has no EOF chunk.
	r.wantEOF = !r.allowFallback
	// Only the skipped identifier goes unchecked: checkStreamID exempts the data of joined indexes that list no streams.
	r.listed, r.listedAt, r.listedFrom = len(r.index.Streams) > 0, nil, c
	// Until the next stream identifier, there is no dictionary (SPEC_DICT.md 3.4).
	r.dict = nil

	// Drop the decoded block, or the in-block check of Seek would serve it for offsets before u.
	r.i, r.j = 0, 0
	r.blockStart = u
	return nil
}

// streamDict returns the dictionary of listed stream k, which a decoder that starts in the stream uses (SPEC_DICT.md 3.4):
// that of its 0x21 chunk, or for a 0x22 chunk the caller's. Streams without one have nil.
func (r *Reader) streamDict(k int) (*Dict, error) {
	d, err := r.checkListed(k)
	if s := &r.index.Streams[k]; err == nil && s.HasDict && s.DictSize == 0 {
		return r.callerDict(s.DictID)
	}
	return d, err
}

// checkListed reads the identifier and the dictionary chunk of listed stream k at its offset, and checks that they are
// those that the index lists (SPEC_DICT.md A.3), unless it did before and keeps the dictionary of its 0x21 chunk.
// It returns the dictionary of a 0x21 chunk, and else nil.
func (r *Reader) checkListed(k int) (*Dict, error) {
	s, x := &r.index.Streams[k], r.ix
	if x.checked == nil {
		x.checked, x.dicts = make([]bool, len(r.index.Streams)), make(map[int]*Dict)
	}
	if x.checked[k] {
		if s.DictSize == 0 {
			return nil, nil
		}
		if d := x.dicts[k]; d != nil {
			return d, nil
		}
	}
	switch n := s.DictSize - chunkHeaderSize; {
	case s.DictSize > 0 && n > dictMaxSize:
		return nil, ErrCorrupt
	case s.DictSize > 0 && n > r.maxDictSize:
		return nil, ErrTooLarge
	}
	b := make([]byte, s.startLen())
	if err := r.readAt(b, s.Offset); err != nil {
		return nil, err
	}
	idLen := chunkHeaderSize + len(magicBody) + len(s.id)
	id, dc := b[:idLen], b[idLen:]
	if id[0] != ChunkTypeStreamIdentifier || int(id[1])|int(id[2])<<8|int(id[3])<<16 != idLen-chunkHeaderSize ||
		string(id[chunkHeaderSize:chunkHeaderSize+len(magicBody)]) != magicBody || string(id[chunkHeaderSize+len(magicBody):]) != s.id {
		return nil, ErrCorrupt
	}
	var d *Dict
	if s.HasDict {
		typ := byte(chunkTypeDictID)
		if s.DictSize > 0 {
			typ = chunkTypeDict
		}
		if dc[0] != typ || int(dc[1])|int(dc[2])<<8|int(dc[3])<<16 != len(dc)-chunkHeaderSize ||
			binary.LittleEndian.Uint64(dc[chunkHeaderSize:]) != s.DictID {
			return nil, ErrCorrupt
		}
		if typ == chunkTypeDict {
			var err error
			if d, err = r.dictOf(dc[chunkHeaderSize:]); err != nil {
				return nil, err
			}
			if len(x.dicts) == maxSeekDicts {
				clear(x.dicts)
			}
			x.dicts[k] = d
		}
	}
	x.checked[k] = true
	return d, nil
}

// checkStreamID checks the stream identifier with the body b, which r has just read after a start at an entry
// of an index that lists streams: at a listed offset, it must be the listed one, and after one that isn't listed,
// no stored entry may come before the next listed offset. No listed offset may come before it since the last
// identifier read or the start (SPEC_DICT.md A.3).
func (r *Reader) checkStreamID(b []byte) error {
	r.listedAt = nil
	end, err := r.ix.src.Seek(0, io.SeekCurrent)
	if err != nil {
		return err
	}
	pos := end - chunkHeaderSize - int64(len(b))
	if r.passedListed(pos) {
		return ErrCorrupt
	}
	r.listedFrom = pos + 1
	if r.index.lenient(pos) {
		return nil
	}
	ss, offs := r.index.Streams, r.index.Offsets
	k := r.index.streamAt(pos)
	if k >= 0 && ss[k].Offset == pos {
		if string(b[:len(magicBody)]) != magicBody || string(b[len(magicBody):]) != ss[k].id {
			return ErrCorrupt
		}
		if ss[k].HasDict {
			r.listedAt = &ss[k]
		}
		return nil
	}
	// The entries of the next joined index are those of its own streams.
	next := r.index.nextLink(pos)
	if k+1 < len(ss) {
		next = min(next, ss[k+1].Offset)
	}
	n := sort.Search(len(offs), func(n int) bool { return offs[n].CompressedOffset >= pos })
	// At the start of a joined index, the entry is its implicit one, which is not stored.
	if n < len(offs) && offs[n].CompressedOffset == pos && r.index.linkStart(pos) {
		n++
	}
	if n < len(offs) && offs[n].CompressedOffset < next {
		return ErrCorrupt
	}
	return nil
}

// readFullCorrupt reads len(b) bytes from rd, as io.ReadFull, and reports a short read as ErrCorrupt.
func readFullCorrupt(rd io.Reader, b []byte) error {
	_, err := io.ReadFull(rd, b)
	if err == io.EOF || err == io.ErrUnexpectedEOF {
		return ErrCorrupt
	}
	return err
}

// ReadAt reads len(p) bytes into p starting at offset off in the
// underlying input source. It returns the number of bytes
// read (0 <= n <= len(p)) and any error encountered.
//
// When ReadAt returns n < len(p), it returns a non-nil error
// explaining why more bytes were not returned. In this respect,
// ReadAt is stricter than Read.
//
// Even if ReadAt returns n < len(p), it may use all of p as scratch
// space during the call. If some data is available but not len(p) bytes,
// ReadAt blocks until either all the data is available or an error occurs.
// In this respect ReadAt is different from Read.
//
// If the n = len(p) bytes returned by ReadAt are at the end of the
// input source, ReadAt may return either err == EOF or err == nil.
//
// If ReadAt is reading from an input source with a seek offset,
// ReadAt should not affect nor be affected by the underlying
// seek offset.
//
// Clients of ReadAt can execute parallel ReadAt calls on the
// same input source. This is however not recommended.
func (r *ReadSeeker) ReadAt(p []byte, offset int64) (int, error) {
	r.readAtMu.Lock()
	defer r.readAtMu.Unlock()
	_, err := r.Seek(offset, io.SeekStart)
	if err != nil {
		return 0, err
	}
	n := 0
	for n < len(p) {
		n2, err := r.Read(p[n:])
		if err != nil {
			// This will include io.EOF
			return n + n2, err
		}
		n += n2
	}
	return n, nil
}

// Index will return the index used.
func (r *ReadSeeker) Index() *Index {
	return r.index
}

// ReadByte satisfies the io.ByteReader interface.
func (r *Reader) ReadByte() (byte, error) {
	if r.err != nil {
		return 0, r.err
	}
	if r.i < r.j {
		c := r.decoded[r.i]
		r.i++
		return c, nil
	}
	var tmp [1]byte
	for range 10 {
		n, err := r.Read(tmp[:])
		if err != nil {
			return 0, err
		}
		if n == 1 {
			return tmp[0], nil
		}
	}
	return 0, io.ErrNoProgress
}

// UserChunkCB will register a callback for chunks with the specified ID.
// ID must be a reserved user chunks ID, 0x80-0xfd (inclusive).
// For each chunk with the ID, the callback is called with the content.
// Any returned non-nil error will abort decompression.
// Only one callback per ID is supported, latest sent will be used.
// Sending a nil function will disable previous callbacks.
// You can peek the stream, triggering the callback, by doing a Read with a 0
// byte buffer.
func (r *Reader) UserChunkCB(id uint8, fn func(r io.Reader) error) error {
	if id < MinUserSkippableChunk || id > MaxUserNonSkippableChunk {
		return fmt.Errorf("ReaderUserChunkCB: Invalid id provided, must be 0x80-0xfe (inclusive)")
	}
	r.skippableCB[id-MinUserSkippableChunk] = fn
	return nil
}
