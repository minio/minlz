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

package minlz

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"runtime"
	"slices"
	"sync/atomic"
)

// ErrSidecarInvalid is returned when a sidecar stream is malformed.
var ErrSidecarInvalid = errors.New("minlz: invalid sidecar stream")

// remoteRef is a single block reference inside a 0x47 chunk.
type remoteRef struct {
	offset     int64 // absolute byte offset in the main stream
	uncompSize int   // uncompressed size of the block
	dict       *Dict // the dictionary of the stream of the block, or nil
}

// appendRemoteBlockRef appends a 0x47 chunk containing a single absolute
// block reference. maxMinusActual = streamMaxBlockSize - blockUncompressedSize.
// Panics on negative inputs — these indicate a writer bug, and silently
// producing an empty chunk would corrupt the sidecar.
func appendRemoteBlockRef(dst []byte, blockOffset int64, maxMinusActual int) []byte {
	if blockOffset < 0 || maxMinusActual < 0 {
		panic(fmt.Sprintf("minlz: appendRemoteBlockRef: negative input (offset=%d, maxMinusActual=%d)", blockOffset, maxMinusActual))
	}
	var pl [binary.MaxVarintLen64 * 2]byte
	n := binary.PutUvarint(pl[:], uint64(blockOffset))
	n += binary.PutUvarint(pl[n:], uint64(maxMinusActual))
	dst = appendChunkHeader(dst, chunkTypeRemoteBlockRef, n)
	return append(dst, pl[:n]...)
}

// parseRemoteBlockRef parses the payload of a 0x47 chunk into one or more
// refs. The first offset is absolute; subsequent offsets within the same
// chunk are relative to the previous (per spec §2.3).
// maxBlockSize is the stream's maximum block size used to compute the actual
// uncompressed block size from the "max - actual" field.
// With dictRef the first ref is to the dictionary chunk of the stream, which
// outputs nothing: its size field is maxBlockSize (SPEC_DICT.md 3.5).
func parseRemoteBlockRef(payload []byte, maxBlockSize int, dictRef bool) ([]remoteRef, error) {
	if len(payload) == 0 {
		return nil, fmt.Errorf("%w: empty 0x47 chunk", ErrSidecarInvalid)
	}
	var refs []remoteRef
	var prev int64 = -1
	for len(payload) > 0 {
		off, n1 := binary.Uvarint(payload)
		if n1 <= 0 {
			return nil, fmt.Errorf("%w: bad offset varint in 0x47", ErrSidecarInvalid)
		}
		payload = payload[n1:]
		minusActual, n2 := binary.Uvarint(payload)
		if n2 <= 0 {
			return nil, fmt.Errorf("%w: bad size varint in 0x47", ErrSidecarInvalid)
		}
		payload = payload[n2:]
		var abs int64
		if prev < 0 {
			abs = int64(off)
		} else {
			abs = prev + int64(off)
			// A zero delta, or one that wraps, gives an offset at or before prev.
			if abs <= prev {
				return nil, fmt.Errorf("%w: non-ascending offset in 0x47", ErrSidecarInvalid)
			}
		}
		if abs < 0 {
			return nil, fmt.Errorf("%w: negative offset in 0x47", ErrSidecarInvalid)
		}
		if minusActual > uint64(maxBlockSize) {
			return nil, fmt.Errorf("%w: max-actual %d exceeds block size %d", ErrSidecarInvalid, minusActual, maxBlockSize)
		}
		uncomp := maxBlockSize - int(minusActual)
		switch {
		case dictRef && prev < 0:
			if uncomp != 0 {
				return nil, fmt.Errorf("%w: first 0x47 chunk doesn't start with the reference to the dictionary chunk", ErrSidecarInvalid)
			}
		case uncomp <= 0 || uncomp > maxBlockSize:
			return nil, fmt.Errorf("%w: bogus uncompressed size %d", ErrSidecarInvalid, uncomp)
		}
		refs = append(refs, remoteRef{offset: abs, uncompSize: uncomp})
		prev = abs
	}
	return refs, nil
}

// sidecarOpts holds configuration shared by BuildSidecar/ExtractSidecar.
type sidecarOpts struct {
	cfgs        []SearchTableConfig
	ignoreCRC   bool
	concurrency int
	dicts       streamDicts
}

// SidecarOption configures sidecar generation.
type SidecarOption func(*sidecarOpts) error

// SidecarSearchTable adds a search-table config. May be called multiple
// times to embed multiple configs in one sidecar. Each config produces its
// own 0x44 info chunk and per-block 0x45/0x46 chunks. The searcher tries
// every usable config and ANDs the skip decisions.
func SidecarSearchTable(cfg SearchTableConfig) SidecarOption {
	return func(o *sidecarOpts) error {
		if err := cfg.validate(); err != nil {
			return err
		}
		o.cfgs = append(o.cfgs, cfg)
		return nil
	}
}

// SidecarIgnoreCRC disables CRC validation when reading the source stream.
func SidecarIgnoreCRC() SidecarOption {
	return func(o *sidecarOpts) error {
		o.ignoreCRC = true
		return nil
	}
}

// SidecarConcurrency sets the number of blocks BuildSidecar decodes and
// indexes concurrently. Default is runtime.GOMAXPROCS(0).
func SidecarConcurrency(n int) SidecarOption {
	return func(o *sidecarOpts) error {
		if n <= 0 {
			return errors.New("concurrency must be at least 1")
		}
		o.concurrency = n
		return nil
	}
}

// SidecarDicts gives BuildSidecar dictionaries that streams name by their ID, as ReaderDicts does for a Reader.
// ExtractSidecar doesn't decode blocks, so it needs none.
func SidecarDicts(dicts ...*Dict) SidecarOption {
	return func(o *sidecarOpts) error {
		if slices.ContainsFunc(dicts, notDict) {
			return errors.New("minlz: SidecarDicts: nil or zero dictionary")
		}
		o.dicts.dicts = append(o.dicts.dicts, dicts...)
		return nil
	}
}

// SidecarDictResolver gives BuildSidecar fn, which returns the dictionary with an ID that a stream names,
// when SidecarDicts doesn't have it, as ReaderDictResolver does for a Reader.
func SidecarDictResolver(fn func(id uint64) (*Dict, error)) SidecarOption {
	return func(o *sidecarOpts) error {
		o.dicts.resolver = fn
		return nil
	}
}

// appendCfgSearchTableChunk encodes a 0x45 (or 0x46 if compression is
// configured and beneficial) search-table chunk into dst for cfg.
func appendCfgSearchTableChunk(dst []byte, cfg *SearchTableConfig, reductions uint8, table []byte) ([]byte, error) {
	if cfg.compression != nil && cfg.compression.enabled {
		e := cstEncoderPool.Get().(*cstEncoder)
		out, ok, err := appendSearchTableCompressedChunk(dst, cfg, reductions, table, e)
		cstEncoderPool.Put(e)
		if err != nil {
			return nil, err
		}
		if ok {
			return out, nil
		}
	}
	return appendSearchTableChunk(dst, cfg, reductions, table), nil
}

// chunkReader walks a MinLZ stream sequentially, exposing data blocks and
// other chunks. Used by BuildSidecar and ExtractSidecar.
type chunkReader struct {
	src           io.Reader
	bytesConsumed int64
	simd          bool   // the stream identifier allows SIMD chunks
	chunkBuf      []byte // scratch for reading chunk payloads
}

// sidecarOut is BuildSidecar output, written in stream order.
type sidecarOut struct {
	b   []byte
	err error
}

// sidecarQueue orders BuildSidecar output; each entry delivers one sidecarOut.
type sidecarQueue chan chan sidecarOut

// Write queues a copy of b behind the output queued before it.
func (q sidecarQueue) Write(b []byte) (int, error) {
	c := make(chan sidecarOut, 1)
	c <- sidecarOut{b: bytes.Clone(b)}
	q <- c
	return len(b), nil
}

// sidecarBufs recycles BuildSidecar payload and decoded buffers.
// Unlike a sync.Pool it holds at most its capacity and survives GC.
type sidecarBufs chan []byte

// get returns a buffer of length n.
func (p sidecarBufs) get(n int) []byte {
	var b []byte
	select {
	case b = <-p:
	default:
	}
	return slices.Grow(b[:0], n)[:n]
}

func (p sidecarBufs) put(b []byte) {
	select {
	case p <- b:
	default:
	}
}

// sidecarBlock is a data block that BuildSidecar decodes and indexes concurrently.
type sidecarBlock struct {
	ready       chan struct{} // closed when decoded, head and err are set
	decoded     []byte
	head        []byte // overlap for the blocks before
	n           int    // the decoded size that the chunk gives
	err         error
	chunkOffset int64 // absolute offset of the chunk header in src
	maxBlock    int
	dict        *Dict // the dictionary of the stream, or nil
	cfgs        []SearchTableConfig
	bufs        sidecarBufs
	// db is the buffer of decoded. decs recycles them, with the content of the dictionary they keep.
	db   decBuf
	decs chan decBuf
	// slots limits concurrent decoding and indexing. A slot is only held
	// while working, never while waiting for another block.
	slots chan struct{}
}

func (b *sidecarBlock) decode(chunkType byte, payload []byte, simd, ignoreCRC bool, overlapLen int) {
	b.slots <- struct{}{}
	select {
	case b.db = <-b.decs:
	default:
	}
	b.decoded, b.err = decodeDataChunk(&b.db, chunkType, payload, 0, b.maxBlock, simd, ignoreCRC, b.dict)
	<-b.slots
	b.bufs.put(payload)
	// A copy, since decoded is recycled when b is indexed.
	b.head = bytes.Clone(b.decoded[:min(overlapLen, len(b.decoded))])
	close(b.ready)
}

// index returns the search table chunks and 0x47 reference of b.
// next holds the blocks after b in its stream that give its overlap.
func (b *sidecarBlock) index(next []*sidecarBlock, concurrency int) sidecarOut {
	<-b.ready
	if b.err != nil {
		return sidecarOut{err: b.err}
	}
	defer func() {
		select {
		case b.decs <- b.db:
		default:
		}
	}()
	var overlap []byte
	for _, n := range next {
		<-n.ready
		overlap = append(overlap, n.head...)
	}
	b.slots <- struct{}{}
	defer func() { <-b.slots }()
	var out []byte
	for i := range b.cfgs {
		cfg := &b.cfgs[i]
		table, reductions := cfg.buildSearchTable(b.decoded, overlap, nil, cfg.shouldPack(concurrency))
		if table == nil {
			continue
		}
		var err error
		if out, err = appendCfgSearchTableChunk(out, cfg, reductions, table); err != nil {
			return sidecarOut{err: err}
		}
	}
	return sidecarOut{b: appendRemoteBlockRef(out, b.chunkOffset, b.maxBlock-len(b.decoded))}
}

// readStreamHeader reads the stream identifier, and returns it and its chunk.
func (cr *chunkReader) readStreamHeader() (streamID, []byte, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(cr.src, hdr[:]); err != nil {
		return streamID{}, nil, fmt.Errorf("minlz: reading stream header: %w", err)
	}
	if hdr[0] != ChunkTypeStreamIdentifier {
		return streamID{}, nil, ErrCorrupt
	}
	chunkLen := int(hdr[1]) | int(hdr[2])<<8 | int(hdr[3])<<16
	if chunkLen < magicBodyLen || chunkLen > maxStreamIDLen {
		return streamID{}, nil, errIdentifierLen(chunkLen)
	}
	var body [maxStreamIDLen]byte
	if _, err := io.ReadFull(cr.src, body[:chunkLen]); err != nil {
		return streamID{}, nil, err
	}
	id, err := parseMinLZStreamID(body[:chunkLen])
	if err != nil {
		return streamID{}, nil, err
	}
	cr.bytesConsumed = 4 + int64(chunkLen)
	cr.simd = id.simd
	return id, append(hdr[:], body[:chunkLen]...), nil
}

// nextChunk reads the next chunk's 4-byte header and returns metadata.
// The payload is NOT yet read; call readChunkPayload/discardChunkPayload next.
func (cr *chunkReader) nextChunk() (chunkType byte, chunkLen int, chunkOffset int64, err error) {
	var hdr [4]byte
	if _, err = io.ReadFull(cr.src, hdr[:]); err != nil {
		return 0, 0, 0, err
	}
	chunkType = hdr[0]
	chunkLen = int(hdr[1]) | int(hdr[2])<<8 | int(hdr[3])<<16
	chunkOffset = cr.bytesConsumed
	cr.bytesConsumed += 4 + int64(chunkLen)
	return chunkType, chunkLen, chunkOffset, nil
}

// readChunkPayload reads the payload into cr.chunkBuf and returns a slice.
func (cr *chunkReader) readChunkPayload(chunkLen int) ([]byte, error) {
	if cap(cr.chunkBuf) < chunkLen {
		cr.chunkBuf = make([]byte, chunkLen)
	}
	cr.chunkBuf = cr.chunkBuf[:chunkLen]
	if _, err := io.ReadFull(cr.src, cr.chunkBuf); err != nil {
		return nil, err
	}
	return cr.chunkBuf, nil
}

// discardChunkPayload reads and discards chunkLen bytes.
func (cr *chunkReader) discardChunkPayload(chunkLen int) error {
	if chunkLen == 0 {
		return nil
	}
	_, err := io.CopyN(io.Discard, cr.src, int64(chunkLen))
	return err
}

// isDataChunk reports whether chunkType is a data block.
func isDataChunk(chunkType byte) bool {
	return chunkType == chunkTypeUncompressedData ||
		chunkType == chunkTypeMinLZCompressedData ||
		chunkType == chunkTypeMinLZCompressedDataCompCRC ||
		chunkType == chunkTypeMinLZSIMD
}

// isDictChunk reports whether chunkType is a dictionary chunk, which directly follows
// a stream identifier with the dictionary flag, and nothing else (SPEC_DICT.md 3.2).
func isDictChunk(chunkType byte) bool {
	return chunkType == chunkTypeDict || chunkType == chunkTypeDictID
}

// emitEOFChunk writes a chunk-type-0x20 chunk with the encoded uncompressed
// size (typically 0 for sidecars). Returns the number of bytes written.
func emitEOFChunk(dst io.Writer, uncompSize uint64) (int, error) {
	var tmp [4 + binary.MaxVarintLen64]byte
	tmp[0] = chunkTypeEOF
	n := binary.PutUvarint(tmp[4:], uncompSize)
	tmp[1] = uint8(n)
	return dst.Write(tmp[:4+n])
}

// BuildSidecar reads a compressed MinLZ stream from src, generates fresh
// per-block search tables according to the provided SidecarSearchTable
// configs, and writes the sidecar to dst. src is read sequentially and is
// not modified. The 0x47 Remote Block References in the sidecar point at
// the absolute offsets of data blocks within src.
//
// At least one SidecarSearchTable option must be supplied. Multiple configs
// produce multiple 0x44 info chunks and per-block 0x45/0x46 chunks; the
// SidecarSearcher tries each config independently and ANDs the skip results.
//
// Compression-only blocks in src (chunk types 0x02 / 0x03 / 0x10) are decoded to
// build the tables; uncompressed blocks (0x01) are also indexed. Other
// chunks (existing 0x45/0x46 in src, padding, index, user) are skipped,
// except non-skippable user chunks, which return ErrUnsupported, or ErrCorrupt after an EOF chunk.
//
// The sidecar of a stream with a dictionary references its dictionary chunk.
// Streams that name their dictionary by its ID need it from SidecarDicts or SidecarDictResolver,
// and BuildSidecar returns a DictMissingError without it.
func BuildSidecar(dst io.Writer, src io.Reader, opts ...SidecarOption) (err error) {
	o := sidecarOpts{concurrency: runtime.GOMAXPROCS(0)}
	for _, opt := range opts {
		if err := opt(&o); err != nil {
			return err
		}
	}
	if len(o.cfgs) == 0 {
		return errors.New("minlz: BuildSidecar requires at least one SidecarSearchTable")
	}

	cr := &chunkReader{src: src}
	id, hdr, err := cr.readStreamHeader()
	if err != nil {
		return err
	}
	maxBlock := id.maxBlock
	// dict is the dictionary of the stream, from the dictionary chunk that follows an identifier that sets wantDict.
	var dict *Dict
	wantDict := id.dict

	// Blocks of the previous stream may still be indexing, so each stream
	// gets its own copy of the configs.
	streamCfgs := func(bs int) ([]SearchTableConfig, error) {
		cfgs := slices.Clone(o.cfgs)
		for i := range cfgs {
			cfgs[i].baseTableSize = autoTableSize(bs)
			if cfgs[i].baseTableSize < searchTableMinLog2 {
				return nil, fmt.Errorf("minlz: block size %d too small for search tables", bs)
			}
			cfgs[i].resolveDefaults()
		}
		return cfgs, nil
	}
	cfgs, err := streamCfgs(maxBlock)
	if err != nil {
		return err
	}
	writeInfos := func(w io.Writer) error {
		for i := range cfgs {
			if _, err := w.Write(cfgs[i].marshalSearchInfoChunk()); err != nil {
				return err
			}
		}
		return nil
	}

	// Compute the largest overlap needed across configs. Type 4 with
	// extras=E needs matchLen+E-1 bytes of overlap from the next block;
	// other types need matchLen-1.
	overlapLen := 0
	for _, c := range o.cfgs {
		if n := c.overlapBytes(); n > overlapLen {
			overlapLen = n
		}
	}

	// Write sidecar stream header + 0x44 info chunks (one per config).
	// The identifiers are those of the stream, with any hints (SPEC_SEARCH.md 1.1).
	// With a dictionary, the info chunks wait for its content, which sizes the tables.
	if _, err := dst.Write(hdr); err != nil {
		return err
	}
	if !wantDict {
		if err := writeInfos(dst); err != nil {
			return err
		}
	}

	// Blocks are decoded and indexed concurrently; q writes the output in stream order.
	q := make(sidecarQueue, o.concurrency)
	// Each block in flight holds up to a payload and a decoded buffer.
	bufs := make(sidecarBufs, o.concurrency+3)
	decs := make(chan decBuf, o.concurrency+3)
	slots := make(chan struct{}, o.concurrency)
	var failed atomic.Bool
	werr := make(chan error, 1)
	go func() {
		var err error
		for c := range q {
			r := <-c
			if err == nil {
				if err = r.err; err == nil {
					_, err = dst.Write(r.b)
				}
				failed.Store(err != nil)
			}
		}
		werr <- err
	}()
	defer func() {
		close(q)
		// Queued output comes before the point where the loop stopped, so its error wins.
		if e := <-werr; e != nil {
			err = e
		}
	}()

	// A block is indexed once the blocks after it supply its overlap, which short blocks may not do one by one.
	// pend holds the blocks that wait, and follow is the size of all but the first.
	var pend []*sidecarBlock
	follow := 0
	// emit indexes the waiting blocks that have their overlap, or all of them at the end of a stream.
	emit := func(end bool) {
		for len(pend) > 0 && (end || len(pend) > 1 && follow >= overlapLen) {
			blk, next := pend[0], slices.Clone(pend[1:])
			c := make(chan sidecarOut, 1)
			q <- c
			go func() { c <- blk.index(next, o.concurrency) }()
			if pend = pend[1:]; len(pend) > 0 {
				follow -= pend[0].n
			}
		}
	}

	// streamOpen tracks whether the current sidecar stream still needs an
	// EOF chunk. It flips false on chunkTypeEOF (we just wrote the sidecar
	// EOF) and true again when a new stream identifier opens the next.
	streamOpen := true

	for {
		if failed.Load() {
			// The deferred func returns the write error.
			return nil
		}
		chunkType, chunkLen, chunkOffset, err := cr.nextChunk()
		if err != nil {
			if err == io.EOF {
				if wantDict {
					return ErrCorrupt
				}
				if streamOpen {
					// Source ended without an EOF chunk for the current
					// stream. Flush any waiting blocks, then close the
					// sidecar's stream with our own EOF.
					emit(true)
					_, err := emitEOFChunk(q, 0)
					return err
				}
				return nil
			}
			return err
		}
		if isDictChunk(chunkType) != wantDict {
			return ErrCorrupt
		}
		// No block follows an EOF chunk before the next stream identifier (SPEC.md 4.6).
		if isDataChunk(chunkType) && !streamOpen {
			return ErrCorrupt
		}
		switch {
		case chunkType == chunkTypeUncompressedData && chunkLen == checksumSize:
			// A chunk without data gets no reference, and gives no overlap to the block before.
			payload, err := cr.readChunkPayload(chunkLen)
			if err != nil {
				return err
			}
			if !o.ignoreCRC && binary.LittleEndian.Uint32(payload) != crc(nil) {
				return ErrCRC
			}

		case isDataChunk(chunkType):
			payload := bufs.get(chunkLen)
			if _, err := io.ReadFull(cr.src, payload); err != nil {
				return err
			}
			curr := &sidecarBlock{ready: make(chan struct{}), chunkOffset: chunkOffset, maxBlock: maxBlock, dict: dict, cfgs: cfgs, bufs: bufs, decs: decs, slots: slots}
			if n, _, _, err := chunkBlock(chunkType, payload, maxBlock, cr.simd); err == nil {
				curr.n = n
			} else {
				// The decode reports the error. The blocks before don't wait for this one.
				curr.n = overlapLen
			}
			go curr.decode(chunkType, payload, cr.simd, o.ignoreCRC, overlapLen)
			if pend = append(pend, curr); len(pend) > 1 {
				follow += curr.n
			}
			emit(false)

		case isDictChunk(chunkType):
			// The sidecar references the dictionary chunk, which outputs nothing (SPEC_DICT.md 3.5).
			wantDict = false
			if dict, err = o.dicts.read(cr.src, chunkType, chunkLen); err != nil {
				return err
			}
			// Blocks with the dictionary output up to the block size less its content, which a Writer sizes its tables for.
			bs := maxBlock
			if cl := len(dict.content); cl < bs {
				bs -= cl
			}
			if cfgs, err = streamCfgs(bs); err != nil {
				return err
			}
			if err := writeInfos(q); err != nil {
				return err
			}
			if _, err := q.Write(appendRemoteBlockRef(nil, chunkOffset, maxBlock)); err != nil {
				return err
			}

		case chunkType == chunkTypeEOF:
			if chunkLen > binary.MaxVarintLen64 {
				return ErrCorrupt
			}
			if err := cr.discardChunkPayload(chunkLen); err != nil {
				return err
			}
			if !streamOpen {
				// An EOF chunk after an EOF chunk is an empty stream (SPEC 4.6), which has no sidecar stream.
				continue
			}
			emit(true)
			if _, err := emitEOFChunk(q, 0); err != nil {
				return err
			}
			streamOpen, dict = false, nil
			// Loop continues — another stream may follow (concatenation).

		case chunkType == ChunkTypeStreamIdentifier:
			// Concatenated stream starts here. Flush any waiting blocks
			// (no overlap across the stream boundary), then mirror the
			// stream identifier + 0x44 chunks into the sidecar.
			emit(true)
			if streamOpen {
				// Previous main stream lacked its EOF chunk. Be strict.
				return ErrCorrupt
			}
			if chunkLen < magicBodyLen || chunkLen > maxStreamIDLen {
				return errIdentifierLen(chunkLen)
			}
			payload, err := cr.readChunkPayload(chunkLen)
			if err != nil {
				return err
			}
			id, err := parseMinLZStreamID(payload)
			if err != nil {
				return err
			}
			newBs := id.maxBlock
			maxBlock = newBs
			cr.simd = id.simd
			wantDict = id.dict
			if cfgs, err = streamCfgs(newBs); err != nil {
				return err
			}
			if _, err := q.Write(append(appendChunkHeader(nil, ChunkTypeStreamIdentifier, chunkLen), payload...)); err != nil {
				return err
			}
			if !wantDict {
				if err := writeInfos(q); err != nil {
					return err
				}
			}
			streamOpen = true

		default:
			if nonSkippable(chunkType) {
				// After an EOF chunk, before the next stream identifier, they are corrupt (SPEC.md 4.6).
				if !streamOpen {
					return ErrCorrupt
				}
				return ErrUnsupported
			}
			if err := cr.discardChunkPayload(chunkLen); err != nil {
				return err
			}
		}
	}
}

// maxExtractTables bounds the tables ExtractSidecar holds for one block.
// Tables are optional, so it drops the ones past it.
const maxExtractTables = 16 << 20

// ExtractSidecar reads a MinLZ stream from src that already contains search
// tables (0x44/0x45/0x46) and writes a sidecar to sidecarDst. The tables are
// preserved verbatim (no rebuilding), up to 16 MiB of them per block.
//
// If newStreamDst is non-nil, src is also re-emitted to it WITHOUT the
// search-table chunks; sidecar offsets reference the new layout. The seek
// indexes in src are dropped, and each stream gets a fresh one at its end,
// after the chunks that follow its EOF chunk, as a Writer writes it.
// ReadSeeker seeks across all streams with them.
//
// If newStreamDst is nil, sidecar offsets reference src's original layout
// and src must be the stream used for subsequent searches.
func ExtractSidecar(sidecarDst, newStreamDst io.Writer, src io.Reader, opts ...SidecarOption) error {
	var o sidecarOpts
	for _, opt := range opts {
		if err := opt(&o); err != nil {
			return err
		}
	}
	if len(o.cfgs) != 0 {
		return errors.New("minlz: ExtractSidecar does not accept SidecarSearchTable; tables are taken from src")
	}

	cr := &chunkReader{src: src}
	id, hdr, err := cr.readStreamHeader()
	if err != nil {
		return err
	}
	maxBlock := id.maxBlock
	// hasDict is set if the stream has a dictionary, whose chunk follows its identifier while wantDict is set.
	hasDict, wantDict := id.dict, id.dict

	// Write sidecar header (no 0x44 yet — we copy 0x44 from src if present).
	// The identifiers are those of the stream, with any hints (SPEC_SEARCH.md 1.1).
	if _, err := sidecarDst.Write(hdr); err != nil {
		return err
	}
	// Write new-stream header.
	if newStreamDst != nil {
		if _, err := newStreamDst.Write(hdr); err != nil {
			return err
		}
	}

	// For the new (stripped) stream we may need to rebuild a seek index.
	var newIdx *Index
	if newStreamDst != nil {
		newIdx = &Index{}
		newIdx.reset(maxBlock)
	}

	// Track how many bytes we've written to newStreamDst, to use as
	// sidecar offsets when newStreamDst is non-nil.
	// streamAt is the offset of the stream identifier there.
	var streamAt int64
	newStreamWritten := int64(len(hdr))
	// uncompWritten across the CURRENT main stream's data blocks (resets at
	// each stream boundary).
	var newUncompWritten int64
	streamOpen := true
	// tables holds the block tables before the next data chunk. They describe
	// that chunk, so they are dropped with it when it is empty.
	var tables []byte
	// The index of a stream waits for the chunks after its EOF chunk, such as padding, so that it ends the file.
	// It covers the data from the stream identifier up to it (SPEC.md 4.12.1).
	indexPending := false
	writeIndex := func() error {
		if !indexPending {
			return nil
		}
		indexPending = false
		idx := newIdx.appendTo(nil, newUncompWritten, newStreamWritten-streamAt)
		if _, err := newStreamDst.Write(idx); err != nil {
			return err
		}
		newStreamWritten += int64(len(idx))
		newIdx.reset(maxBlock)
		newUncompWritten = 0
		return nil
	}

	for {
		chunkType, chunkLen, chunkOffset, err := cr.nextChunk()
		if err != nil {
			if err == io.EOF {
				if streamOpen {
					return errors.New("minlz: ExtractSidecar: stream ended without EOF chunk")
				}
				return writeIndex()
			}
			return err
		}
		if isDictChunk(chunkType) != wantDict {
			return ErrCorrupt
		}
		switch {
		case isDictChunk(chunkType):
			// The new stream keeps it, and the sidecar references it (SPEC_DICT.md 3.5).
			wantDict = false
			if chunkType == chunkTypeDictID && chunkLen != dictIDSize || chunkType == chunkTypeDict && (chunkLen < dictIDSize+2 || chunkLen > dictMaxSize) {
				return ErrCorrupt
			}
			payload, err := cr.readChunkPayload(chunkLen)
			if err != nil {
				return err
			}
			refOffset := chunkOffset
			if newStreamDst != nil {
				refOffset = newStreamWritten
				if _, err := newStreamDst.Write(append(appendChunkHeader(nil, chunkType, chunkLen), payload...)); err != nil {
					return err
				}
				newStreamWritten += 4 + int64(chunkLen)
				// The index lists the stream with its dictionary (SPEC_DICT.md 3.4).
				s, err := newStreamInfo(0, hdr[chunkHeaderSize+len(magicBody):])
				if err != nil {
					return err
				}
				s.DictID = binary.LittleEndian.Uint64(payload)
				if chunkType == chunkTypeDict {
					s.DictSize = chunkHeaderSize + chunkLen
				}
				newIdx.Streams, newIdx.listStreams = append(newIdx.Streams, s), true
			}
			if _, err := sidecarDst.Write(appendRemoteBlockRef(nil, refOffset, maxBlock)); err != nil {
				return err
			}

		case !streamOpen && (chunkType == chunkTypeSearchInfo || chunkType == chunkTypeSearchTable || chunkType == chunkTypeSearchTableCompressed):
			// No block of the stream follows them, and a sidecar has no search chunks after its EOF chunk.
			if err := cr.discardChunkPayload(chunkLen); err != nil {
				return err
			}

		case chunkType == chunkTypeSearchInfo, chunkType == chunkTypeSearchTable, chunkType == chunkTypeSearchTableCompressed:
			// Copy verbatim to sidecar.
			payload, err := cr.readChunkPayload(chunkLen)
			if err != nil {
				return err
			}
			hdr := []byte{chunkType, uint8(chunkLen), uint8(chunkLen >> 8), uint8(chunkLen >> 16)}
			if chunkType != chunkTypeSearchInfo {
				if len(tables)+len(hdr)+len(payload) <= maxExtractTables {
					tables = append(append(tables, hdr...), payload...)
				}
				break
			}
			if _, err := sidecarDst.Write(hdr); err != nil {
				return err
			}
			if _, err := sidecarDst.Write(payload); err != nil {
				return err
			}

		case isDataChunk(chunkType):
			// No block follows an EOF chunk before the next stream identifier (SPEC.md 4.6).
			if !streamOpen {
				return ErrCorrupt
			}
			payload, err := cr.readChunkPayload(chunkLen)
			if err != nil {
				return err
			}
			// Determine uncompressed size for 0x47 + index tracking.
			// Blocks don't need their dictionary for it, only a stream that has one.
			uncomp, typ, _, err := chunkBlock(chunkType, payload, maxBlock, cr.simd)
			if err != nil {
				return err
			}
			// Only uncompressed chunks may be empty (SPEC.md 4.4, 4.5), which chunkBlock checks.
			if typ >= simdDictBlockType && !hasDict {
				return ErrCorrupt
			}
			// Decide reference offset.
			refOffset := chunkOffset
			if newStreamDst != nil {
				refOffset = newStreamWritten
				// Write the data chunk (header + payload) to newStreamDst.
				hdr := [4]byte{chunkType, uint8(chunkLen), uint8(chunkLen >> 8), uint8(chunkLen >> 16)}
				if _, err := newStreamDst.Write(hdr[:]); err != nil {
					return err
				}
				if _, err := newStreamDst.Write(payload); err != nil {
					return err
				}
				if err := newIdx.add(newStreamWritten-streamAt, newUncompWritten); err != nil {
					return err
				}
				newStreamWritten += 4 + int64(chunkLen)
				newUncompWritten += int64(uncomp)
			}
			// An empty chunk gets no reference.
			if uncomp == 0 {
				tables = tables[:0]
				break
			}
			if len(tables) > 0 {
				if _, err := sidecarDst.Write(tables); err != nil {
					return err
				}
				tables = tables[:0]
			}
			// Emit 0x47 to sidecar.
			var rb [4 + binary.MaxVarintLen64*2]byte
			ref := appendRemoteBlockRef(rb[:0], refOffset, maxBlock-uncomp)
			if _, err := sidecarDst.Write(ref); err != nil {
				return err
			}

		case chunkType == chunkTypeEOF:
			if chunkLen > binary.MaxVarintLen64 {
				return ErrCorrupt
			}
			// Discard src's EOF payload (we'll write our own).
			if err := cr.discardChunkPayload(chunkLen); err != nil {
				return err
			}
			tables = tables[:0]
			if !streamOpen {
				// An EOF chunk after an EOF chunk is an empty stream (SPEC 4.6), which has no sidecar stream.
				continue
			}
			// Write sidecar EOF (0 uncompressed payload).
			if _, err := emitEOFChunk(sidecarDst, 0); err != nil {
				return err
			}
			if newStreamDst != nil {
				// EOF for newStream carries the cumulative uncompressed size
				// of the CURRENT stream (per-stream, mirroring main behavior).
				n, err := emitEOFChunk(newStreamDst, uint64(newUncompWritten))
				if err != nil {
					return err
				}
				newStreamWritten += int64(n)
				indexPending = true
			}
			streamOpen = false
			// Continue — a concatenated stream may follow.

		case chunkType == chunkTypeIndex, chunkType == chunkTypeIndexDict, chunkType == legacyIndexChunk:
			// Drop the existing index — we may rebuild a fresh one for newStreamDst.
			if err := cr.discardChunkPayload(chunkLen); err != nil {
				return err
			}

		case chunkType == ChunkTypeStreamIdentifier:
			// Concatenated stream begins. Validate the body and mirror
			// the identifier into the sidecar (and newStreamDst).
			if streamOpen {
				return ErrCorrupt
			}
			if chunkLen < magicBodyLen || chunkLen > maxStreamIDLen {
				return errIdentifierLen(chunkLen)
			}
			payload, err := cr.readChunkPayload(chunkLen)
			if err != nil {
				return err
			}
			id, err := parseMinLZStreamID(payload)
			if err != nil {
				return err
			}
			newBs := id.maxBlock
			maxBlock = newBs
			cr.simd = id.simd
			hasDict, wantDict = id.dict, id.dict
			hdr = append(appendChunkHeader(nil, ChunkTypeStreamIdentifier, chunkLen), payload...)
			if _, err := sidecarDst.Write(hdr); err != nil {
				return err
			}
			if newStreamDst != nil {
				if err := writeIndex(); err != nil {
					return err
				}
				if _, err := newStreamDst.Write(hdr); err != nil {
					return err
				}
				streamAt = newStreamWritten
				newStreamWritten += int64(len(hdr))
			}
			streamOpen = true

		default:
			if nonSkippable(chunkType) {
				// After an EOF chunk, before the next stream identifier, they are corrupt (SPEC.md 4.6).
				if !streamOpen {
					return ErrCorrupt
				}
				return ErrUnsupported
			}
			// Padding & skippable chunks: pass through to newStreamDst if present;
			// drop from sidecar (sidecar carries only search-related chunks).
			payload, err := cr.readChunkPayload(chunkLen)
			if err != nil {
				return err
			}
			if newStreamDst != nil {
				hdr := []byte{chunkType, uint8(chunkLen), uint8(chunkLen >> 8), uint8(chunkLen >> 16)}
				if _, err := newStreamDst.Write(hdr); err != nil {
					return err
				}
				if _, err := newStreamDst.Write(payload); err != nil {
					return err
				}
				newStreamWritten += 4 + int64(chunkLen)
			}
		}
	}
}

// magicChunk1Len returns the on-wire length of the stream identifier chunk.
func magicChunk1Len() int {
	return len(magicChunk) + 1
}
