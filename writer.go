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
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math/bits"
	"os"
	"runtime"
	"sync"

	"github.com/zeebo/xxh3"
)

// NewWriter returns a new Writer that compresses a MinLZ stream to w.
//
// Users must call Close to guarantee all data has been forwarded to
// the underlying io.Writer and that resources are released.
func NewWriter(w io.Writer, opts ...WriterOption) *Writer {
	w2 := Writer{
		blockSize:   defaultBlockSize,
		concurrency: runtime.GOMAXPROCS(0),
		randSrc:     rand.Reader,
		level:       LevelBalanced,
		genIndex:    true,
	}
	for _, opt := range opts {
		if err := opt(&w2); err != nil {
			w2.errState = err
			return &w2
		}
	}
	cl := 0
	if w2.dict != nil {
		// The block size includes the content, which blocks are encoded after (SPEC_DICT.md 3.3).
		cl = len(w2.dict.content)
		if w2.blockSize <= cl {
			w2.errState = fmt.Errorf("minlz: block size %d too small for a dictionary content of %d bytes", w2.blockSize, cl)
			return &w2
		}
		w2.blockSize -= cl
	}
	// The maximum block size of the stream identifier, which the sizes in the sidecar count from.
	w2.sidecarMaxBlock = 1 << bits.Len(uint(w2.blockSize+cl-1))
	if w2.searchCfg != nil {
		w2.searchCfg.baseTableSize = autoTableSize(w2.blockSize)
		if w2.searchCfg.baseTableSize < searchTableMinLog2 {
			w2.errState = fmt.Errorf("minlz: block size %d too small for search tables (min table size %d bits)",
				w2.blockSize, 1<<searchTableMinLog2)
			return &w2
		}
		w2.searchCfg.resolveDefaults()
	}
	if w2.sidecar != nil && w2.searchCfg == nil {
		w2.errState = errors.New("minlz: WriterSidecar requires WriterSearchTable")
		return &w2
	}
	w2.obufLen = obufHeaderLen + MaxEncodedLen(w2.blockSize)
	if w2.dict != nil {
		// The header of blocks with a dictionary is 4 bytes, and the encoders need room for the block after it.
		w2.obufLen += 4
	}
	if w2.searchCfg != nil {
		// 0x46 is only emitted when strictly smaller than the equivalent
		// 0x45, so a single reservation of cfg.maxChunkSize() covers both
		// chunk forms — no headroom needed.
		w2.searchMaxChunk = w2.searchCfg.maxChunkSize()
		w2.obufLen += w2.searchMaxChunk
	}
	w2.paramsOK = true
	// With search tables, hold one block plus its overlap so the search table
	// for a streaming block can be built once the next block's bytes arrive.
	ibufCap := w2.blockSize
	if w2.searchCfg != nil {
		ibufCap += w2.searchCfg.overlapBytes()
	}
	w2.buffers.New = func() any {
		return make([]byte, w2.obufLen)
	}
	if w2.dict == nil {
		w2.ibuf = make([]byte, 0, ibufCap)
	} else {
		// Input buffers hold the content, so blocks can be encoded after it where they are.
		// The encoders read 8 bytes past the block.
		w2.dictBufs.New = func() any {
			return append(make([]byte, 0, cl+ibufCap+8), w2.dict.content...)
		}
		w2.ibufDict = w2.dictBufs.Get().([]byte)
		w2.ibuf = w2.ibufDict[cl : cl : cl+ibufCap]
	}
	w2.Reset(w)
	return &w2
}

// Writer is an io.Writer that can write Snappy-compressed bytes.
type Writer struct {
	errMu    sync.Mutex
	errState error

	// ibuf is a buffer for the incoming (uncompressed) bytes.
	ibuf []byte

	// dict is the dictionary of the blocks, or nil. The stream names it by its ID with dictID, else it embeds it.
	dict   *Dict
	dictID bool
	// dictBufs holds the input buffers of blocks with dict: its content, then room for a block.
	// ibufDict is the one that ibuf follows the content in.
	dictBufs sync.Pool
	ibufDict []byte

	// blockSize is the size of blocks. With dict, it doesn't count the content.
	blockSize     int
	obufLen       int
	concurrency   int
	written       int64
	uncompWritten int64 // Bytes sent to compression
	output        chan chan result
	buffers       sync.Pool
	pad           int

	writer    io.Writer
	randSrc   io.Reader
	writerWg  sync.WaitGroup
	index     *Index
	customEnc func(dst, src []byte) int

	searchCfg      *SearchTableConfig
	searchHdrBuf   []byte // scratch 0x45 header (sync path)
	searchMaxChunk int    // max 0x45 chunk size, 0 if no search

	// sidecar holds the optional sidecar destination. When non-nil, the
	// 0x44/0x45/0x46 chunks and a 0x47 remote-block-reference per data
	// block are written to sidecar; the main writer receives only the
	// stream header, data chunks, EOF, and (optionally) the seek index.
	sidecar io.Writer
	// sidecarHeaderWritten tracks whether the sidecar stream header and
	// 0x44 info chunk have been emitted.
	sidecarHeaderWritten bool
	// sidecarMaxBlock is the max block size declared in the stream header
	// (blockSize rounded up to a power of two); used to compute the
	// (max - actual) field encoded in 0x47 chunks.
	sidecarMaxBlock int
	// sidecarBase is the main offset of the current stream. A sidecar kept
	// across Reset indexes the concatenated streams, as BuildSidecar does.
	sidecarBase int64

	// wroteStreamHeader is whether we have written the stream header.
	wroteStreamHeader bool
	paramsOK          bool
	flushOnWrite      bool
	appendIndex       bool
	genIndex          bool
	level             int
	encOpts           encodeOpts
}

type result struct {
	b []byte
	// pooled is the underlying w.buffers buffer that b is sliced from
	// (b's cap may be reduced by front-padding for search chunks). The
	// writer goroutine returns this to w.buffers after writing b. Nil for
	// results whose b is not pool-owned (stream headers, search-info
	// chunk, flush sentinels).
	pooled []byte
	// data follows b in the output: the block of a stored chunk in dictBuf, an input buffer
	// of blocks with a dictionary, which the writer goroutine returns to w.dictBufs.
	data, dictBuf []byte
	// Uncompressed start offset
	startOffset int64
	// indexAt is the offset of the data chunk in b, after its search table.
	indexAt int

	// Sidecar fields (only populated when Writer.sidecar != nil).
	// sidecarPre holds the 0x45/0x46 search-table chunk to write to the
	// sidecar immediately before the corresponding 0x47 reference. It may
	// be nil if no search table was produced for this block.
	sidecarPre []byte
	// uncompSize is the block's uncompressed size, used to encode the
	// 0x47 chunk's (maxUncompressed - actualUncompressed) field. A value
	// of 0 signals "no sidecar emission for this result" — for example
	// when the result represents the stream header or a flush sentinel.
	uncompSize int
}

var (
	errClosed    = errors.New("minlz: Writer is closed")
	errNilWriter = errors.New("minlz: Writer has not been set")
)

// err returns the previously set error.
// If no error has been set it is set to err if not nil.
func (w *Writer) err(err error) error {
	w.errMu.Lock()
	errSet := w.errState
	if errSet == nil && err != nil {
		w.errState = err
		errSet = err
	}
	w.errMu.Unlock()
	return errSet
}

// Reset discards the writer's state and switches the Snappy writer to write to w.
// This permits reusing a Writer rather than allocating a new one.
func (w *Writer) Reset(writer io.Writer) {
	if !w.paramsOK {
		return
	}
	// Close previous writer, if any.
	if w.output != nil {
		close(w.output)
		w.writerWg.Wait()
		w.output = nil
	}
	if w.genIndex && w.index == nil {
		w.index = &Index{}
	}
	w.errState = nil
	w.ibuf = w.ibuf[:0]
	w.wroteStreamHeader = false
	w.sidecarBase += w.written
	w.written = 0
	w.writer = writer
	w.uncompWritten = 0
	w.sidecarHeaderWritten = false
	w.index.reset(w.blockSize)
	if w.dict != nil && w.index != nil {
		// The entries are in a stream with a dictionary, so the index lists it (SPEC_DICT.md 3.4).
		s, _ := newStreamInfo(0, w.header()[chunkHeaderSize+len(magicBody):])
		s.DictID = w.dict.ID()
		if !w.dictID {
			s.DictSize = chunkHeaderSize + len(w.dict.bare)
		}
		w.index.Streams, w.index.listStreams = append(w.index.Streams, s), true
	}

	// If we didn't get a writer, stop here.
	if writer == nil {
		w.err(errNilWriter)
		return
	}
	// If no concurrency requested, don't spin up writer goroutine.
	if w.concurrency == 1 {
		return
	}

	toWrite := make(chan chan result, w.concurrency)
	w.output = toWrite

	// Start a writer goroutine that will write all output in order.
	w.writerWg.Go(func() {

		// Get a queued write.
		for write := range toWrite {
			// Wait for the data to be available.
			input := <-write
			in := input.b
			// Record the main offset where this block's data will land, BEFORE
			// the main Write advances w.written. The sidecar's 0x47 chunk
			// uses this offset.
			mainBlockOffset := w.written
			if len(in) > 0 {
				if w.err(nil) == nil {
					// Don't expose data from previous buffers.
					toWrite := in[:len(in):len(in)]
					// Write to output.
					n, err := writer.Write(toWrite)
					if err == nil && n != len(toWrite) {
						err = io.ErrShortBuffer
					}
					_ = w.err(err)
					w.err(w.index.add(w.written+int64(input.indexAt), input.startOffset))
					w.written += int64(n)
				}
			}
			if len(input.data) > 0 && w.err(nil) == nil {
				n, err := writer.Write(input.data)
				if err == nil && n != len(input.data) {
					err = io.ErrShortWrite
				}
				_ = w.err(err)
				w.written += int64(n)
			}
			// Sidecar emission for data blocks. uncompSize > 0 indicates the
			// result represents a data block (not the stream header or a
			// flush sentinel).
			if w.sidecar != nil && input.uncompSize > 0 && w.err(nil) == nil {
				if err := w.writeSidecarStartIfNeeded(); err == nil {
					if len(input.sidecarPre) > 0 {
						n, err := w.sidecar.Write(input.sidecarPre)
						if err != nil {
							_ = w.err(err)
						} else if n != len(input.sidecarPre) {
							_ = w.err(io.ErrShortWrite)
						}
					}
					if w.err(nil) == nil {
						_ = w.writeSidecarRemoteRef(mainBlockOffset, input.uncompSize)
					}
				}
			}
			// Only buffers of the pools return to them: others, like the dictionary, must not be written to.
			if input.pooled != nil {
				w.buffers.Put(input.pooled)
			}
			if input.dictBuf != nil {
				w.dictBufs.Put(input.dictBuf)
			}
			// close the incoming write request.
			// This can be used for synchronizing flushes.
			close(write)
		}
	})
}

// Write satisfies the io.Writer interface.
func (w *Writer) Write(p []byte) (nRet int, errRet error) {
	if err := w.err(nil); err != nil {
		return 0, err
	}
	if w.flushOnWrite {
		return w.write(p, nil, true, true)
	}
	// If we exceed the input buffer size, start writing
	for len(p) > (cap(w.ibuf)-len(w.ibuf)) && w.err(nil) == nil {
		var n int
		if len(w.ibuf) == 0 {
			// Large write, empty buffer. Write directly from p to avoid a copy.
			// write() retains a trailing block + overlap (deferred emission); the
			// retained tail stays in p and is buffered into w.ibuf below.
			n, _ = w.write(p, nil, false, false)
		} else {
			n = copy(w.ibuf[len(w.ibuf):cap(w.ibuf)], p)
			w.ibuf = w.ibuf[:len(w.ibuf)+n]
			consumed, _ := w.write(w.ibuf, nil, false, false)
			// Slide the retained tail (held block + overlap) to the front.
			w.keepIbuf(consumed)
		}
		nRet += n
		p = p[n:]
	}
	if err := w.err(nil); err != nil {
		return nRet, err
	}
	// p should always be able to fit into w.ibuf now.
	n := copy(w.ibuf[len(w.ibuf):cap(w.ibuf)], p)
	w.ibuf = w.ibuf[:len(w.ibuf)+n]
	nRet += n
	return nRet, nil
}

// ReadFrom implements the io.ReaderFrom interface.
// Using this is typically more efficient since it avoids a memory copy.
// ReadFrom reads data from r until EOF or error.
// The return value n is the number of bytes read.
// Any error except io.EOF encountered during the read is also returned.
//
// With search tables the last block is held back until the next write, Flush
// or Close, as with Write.
func (w *Writer) ReadFrom(r io.Reader) (n int64, err error) {
	if err := w.err(nil); err != nil {
		return 0, err
	}
	if bb, ok := r.(*bytes.Buffer); ok {
		buf := bb.Bytes()
		if err := w.EncodeBuffer(buf); err != nil {
			return 0, err
		}
		// EncodeBuffer borrows buf until its blocks are written, and ReadFrom must consume r.
		// A last block held back for search tables is a copy.
		err := w.wait()
		bb.Next(len(buf))
		return int64(len(buf)), err
	}
	if w.dict != nil {
		return w.readFromDict(r)
	}
	if len(w.ibuf) > 0 && w.searchCfg == nil {
		err := w.AsyncFlush()
		if err != nil {
			return 0, err
		}
	}
	smc := w.searchMaxChunk
	// With search tables a block is emitted once the next one is read, so its
	// table can index the windows crossing into it. The tail is held in w.ibuf,
	// as Write does.
	var cur []byte
	for {
		inbuf := w.buffers.Get().([]byte)[:smc+w.blockSize+obufHeaderLen]
		n2, err := readFill(r, inbuf[smc+obufHeaderLen:])
		if err != nil && err != io.EOF {
			return n + int64(n2), w.err(err)
		}
		if n2 == 0 {
			break
		}
		n += int64(n2)
		inbuf = inbuf[:smc+n2+obufHeaderLen]
		if w.searchCfg == nil {
			if w.err(w.writeFull(inbuf, nil)) != nil {
				break
			}
		} else {
			next := inbuf[smc+obufHeaderLen:]
			if len(w.ibuf) > 0 {
				if w.asyncFlush(next, true) != nil {
					break
				}
			}
			if cur != nil {
				if len(next) < w.searchCfg.overlapBytes() {
					w.ibuf = append(w.ibuf, cur[smc+obufHeaderLen:]...)
					w.buffers.Put(cur)
				} else if w.err(w.writeFull(cur, next)) != nil {
					break
				}
			}
			cur = inbuf
		}

		if err != nil {
			// We got EOF and wrote everything
			break
		}
	}
	if cur != nil && w.err(nil) == nil {
		w.ibuf = append(w.ibuf, cur[smc+obufHeaderLen:]...)
		w.buffers.Put(cur)
		if w.flushOnWrite {
			return n, w.AsyncFlush()
		}
	}

	return n, w.err(nil)
}

// readFromDict is ReadFrom with a dictionary. It reads into ibuf, after the content, and emits blocks from it as Write does.
// Without search tables it emits the last one too, as ReadFrom does without a dictionary.
func (w *Writer) readFromDict(r io.Reader) (n int64, err error) {
	for w.err(nil) == nil {
		n2, err := readFill(r, w.ibuf[len(w.ibuf):cap(w.ibuf)])
		w.ibuf = w.ibuf[:len(w.ibuf)+n2]
		n += int64(n2)
		if len(w.ibuf) == cap(w.ibuf) {
			consumed, _ := w.write(w.ibuf, nil, false, false)
			w.keepIbuf(consumed)
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return n, w.err(err)
		}
	}
	if w.flushOnWrite || w.searchCfg == nil {
		return n, w.AsyncFlush()
	}
	return n, w.err(nil)
}

// readFill reads into b as io.ReadFull, but returns the errors of r as they are, also with the read that fills b:
// io.ReadFull also returns io.ErrUnexpectedEOF for an io.EOF after a short read, so an io.ErrUnexpectedEOF of r
// would read as the end of r.
func readFill(r io.Reader, b []byte) (n int, err error) {
	for n < len(b) && err == nil {
		var k int
		k, err = r.Read(b[n:])
		n += k
	}
	return n, err
}

// keepIbuf keeps the bytes of ibuf from i on, at its start. With a dictionary, write may have given the buffer
// of ibuf to an encoder, and replaced it.
func (w *Writer) keepIbuf(i int) {
	buf := w.ibuf
	if w.dict != nil {
		cl, n := len(w.dict.content), cap(w.ibuf)
		buf = w.ibufDict[cl : cl+n : cl+n]
	}
	w.ibuf = buf[:copy(buf, w.ibuf[i:])]
}

// dictSrc returns the content of the dictionary followed by b, a block: in ibufDict if b starts ibuf,
// else in a copy, in a buffer from dictBufs that it also returns.
func (w *Writer) dictSrc(b []byte) (src, buf []byte) {
	cl := len(w.dict.content)
	if len(b) > 0 && cap(w.ibuf) > 0 && &b[0] == &w.ibuf[:1][0] {
		return w.ibufDict[:cl+len(b)], nil
	}
	buf = w.dictBufs.Get().([]byte)
	copy(buf[cl:cl+len(b)], b)
	return buf[:cl+len(b)], buf
}

// AddUserChunk will add a (non)skippable chunk to the stream.
// The ID must be in the range 0x80 -> 0xfe - inclusive.
// The length of the block must be <= MaxUserChunkSize bytes.
func (w *Writer) AddUserChunk(id uint8, data []byte) (err error) {
	if err := w.err(nil); err != nil {
		return err
	}
	if id < MinUserSkippableChunk || id > ChunkTypePadding {
		return fmt.Errorf("invalid skippable block id %x", id)
	}
	if len(data) > MaxUserChunkSize {
		return fmt.Errorf("user chunk exceeds maximum size")
	}
	var header [4]byte
	chunkLen := len(data)
	header[0] = id
	header[1] = uint8(chunkLen >> 0)
	header[2] = uint8(chunkLen >> 8)
	header[3] = uint8(chunkLen >> 16)
	if w.concurrency == 1 {
		write := func(b []byte) error {
			n, err := w.writer.Write(b)
			w.written += int64(n)
			if err = w.err(err); err != nil {
				return err
			}
			if n != len(b) {
				return w.err(io.ErrShortWrite)
			}
			return w.err(nil)
		}
		if err := w.startStream(true); err != nil {
			return err
		}
		if w.uncompWritten > 0 {
			if err = w.err(w.index.add(w.written, w.uncompWritten)); err != nil {
				return err
			}
		}
		if err := write(header[:]); err != nil {
			return err
		}
		return write(data)
	}

	// Create output...
	w.startStream(false)

	// Copy input.
	inbuf := w.buffers.Get().([]byte)[:4]
	copy(inbuf, header[:])
	inbuf = append(inbuf, data...)

	output := make(chan result, 1)
	// Queue output.
	w.output <- output
	output <- result{startOffset: w.uncompWritten, b: inbuf, pooled: inbuf}

	return nil
}

// EncodeBuffer will add a buffer to the stream.
// This is the fastest way to encode a stream,
// but the input buffer cannot be written to by the caller
// until Flush or Close has been called when concurrency != 1.
//
// If you cannot control that, use the regular Write function.
//
// Note that input is not buffered.
// This means that each write will result in discrete blocks being created.
// For buffered writes, use the regular Write function.
//
// With search tables the last block is copied and held back until the next
// write, Flush or Close, so its table can index the windows crossing into the
// following data.
func (w *Writer) EncodeBuffer(buf []byte) (err error) {
	if err := w.err(nil); err != nil {
		return err
	}

	if w.flushOnWrite {
		_, err := w.write(buf, nil, true, true)
		return err
	}
	// Flush queued data first.
	if len(w.ibuf) > 0 {
		if err := w.asyncFlush(buf, true); err != nil {
			return err
		}
	}
	var held []byte
	if w.searchCfg != nil && len(buf) > 0 {
		keep := (len(buf)-1)%w.blockSize + 1
		if ov := w.searchCfg.overlapBytes(); keep < ov {
			// Too short to be the overlap of the block before it; hold blocks before it until they cover it.
			// Blocks after a dictionary's content can be shorter than the overlap.
			keep = min(len(buf), keep+(ov-keep+w.blockSize-1)/w.blockSize*w.blockSize)
		}
		buf, held = buf[:len(buf)-keep], buf[len(buf)-keep:]
		defer func() {
			if err == nil {
				w.ibuf = append(w.ibuf, held...)
			}
		}()
	}
	if w.concurrency == 1 || w.dict != nil {
		// With a dictionary, write copies each block after the content.
		_, err := w.write(buf, held, true, false)
		return err
	}

	// Spawn goroutine and write block to output channel.
	w.startStream(false)

	for len(buf) > 0 {
		// Cut input.
		uncompressed := buf
		if len(uncompressed) > w.blockSize {
			uncompressed = uncompressed[:w.blockSize]
		}
		buf = buf[len(uncompressed):]

		// Overlap for search table boundary patterns.
		var overlap []byte
		if w.searchCfg != nil {
			overlap = w.overlapOf(buf, held)
		}

		// Get output buffer. Front is reserved for search chunk, data starts at searchMaxChunk.
		smc := w.searchMaxChunk
		// The encoders need MaxEncodedLen of the block, more than its raw chunk.
		obuf := w.buffers.Get().([]byte)[:w.obufLen]
		output := make(chan result)
		w.output <- output
		res := result{
			startOffset: w.uncompWritten,
		}
		w.uncompWritten += int64(len(uncompressed))
		go func(searchCfg *SearchTableConfig, overlap []byte) {
			dbuf := obuf[smc:]
			n2 := w.encodeBlock(dbuf, uncompressed)
			if n2 > 0 {
				dbuf = dbuf[:n2]
			} else {
				dbuf = dbuf[:obufHeaderLen+len(uncompressed)]
				putUncompressed(dbuf, uncompressed)
			}

			// Index compressible blocks; also incompressible blocks when a prefix
			// is set (prefix tables stay sparse; no-prefix ones would be dropped).
			searchLen := 0
			if searchCfg != nil && (n2 > 0 || searchCfg.hasPrefix()) {
				var stBuf []byte
				if v := searchTablePool.Get(); v != nil {
					stBuf = v.([]byte)
				}
				table, reductions := searchCfg.buildSearchTable(uncompressed, overlap, stBuf, searchCfg.shouldPack(w.concurrency))
				if table != nil {
					searchLen = len(w.appendSearchTableEitherChunk(obuf[:0], reductions, table))
				}
				searchTablePool.Put(table)
			}

			if w.sidecar != nil {
				// Sidecar mode: data chunk stays in main; the search chunk
				// (if any) plus a 0x47 ref go to the sidecar. We copy the
				// search chunk out of obuf so obuf can be safely recycled.
				if searchLen > 0 {
					res.sidecarPre = append([]byte(nil), obuf[:searchLen]...)
				}
				res.uncompSize = len(uncompressed)
				res.b = dbuf
			} else if searchLen > 0 {
				start := smc - searchLen
				copy(obuf[start:], obuf[:searchLen])
				res.b = obuf[start : smc+len(dbuf)]
				res.indexAt = searchLen
			} else {
				res.b = dbuf
			}
			res.pooled = obuf
			output <- res
		}(w.searchCfg, overlap)
	}
	return nil
}

// encodeBlock writes a block as a compressed chunk to dst and returns the chunk size.
// It returns 0 if the block doesn't compress. src is the block, or with a dictionary, its content followed by the block.
func (w *Writer) encodeBlock(dst, src []byte) int {
	uncompressed, d := src, w.dict
	if d != nil {
		uncompressed = src[len(d.content):]
	}
	h := binary.PutUvarint(dst[obufHeaderLen:], uint64(len(uncompressed)))
	obuf := dst[obufHeaderLen+h:]
	n := -1
	if w.customEnc != nil {
		n = w.customEnc(obuf, uncompressed)
	}
	if n < 0 && d != nil && w.level != LevelUncompressed && !isSIMDLevel(w.level) && (len(d.content) > 0 || d.usesPhrases(w.level)) {
		// The block type sets the header.
		h, n = 0, d.encodeMinLZBlock(dst[obufHeaderLen:], src, w.level, nil)
	}
	if n < 0 {
		switch w.level {
		case LevelUncompressed:
			return 0
		case LevelSuperFast:
			n = encodeBlockFast(obuf, uncompressed)
		case LevelFastest:
			n = encodeBlock(obuf, uncompressed)
		case LevelBalanced:
			n = encodeBlockBetter(obuf, uncompressed)
		case LevelSmallest:
			n, _ = encodeBlockBest(obuf, uncompressed, nil, nil, 0, 1, nil, nil)
		case LevelUltra:
			n = encodeBlockUltra(obuf, uncompressed)
		default:
			// No SIMD block is this small, and dst may have no room for the hash.
			if len(uncompressed) <= simdMinSaving {
				return 0
			}
			n = encodeBlockSIMDDict(dst[chunkHeaderSize+simdHashSize:], src, w.level, d, nil, w.encOpts)
			if n == 0 {
				return 0
			}
			binary.LittleEndian.PutUint64(dst[chunkHeaderSize:], xxh3.Hash(uncompressed))
			return putChunkHeader(dst, chunkTypeMinLZSIMD, simdHashSize+n)
		}
	}

	if debugValidateBlocks && n > 0 && h > 0 {
		fmt.Println("debugValidateBlocks:", len(uncompressed), "->", n)
		// debug.PrintStack()
		src := uncompressed
		block := obuf[:n]
		dst := make([]byte, len(src))
		ret := minLZDecode(dst, block)
		if ret != 0 || !bytes.Equal(dst, src) {
			n := matchLen(dst, src)
			x := crc32.ChecksumIEEE(src)
			name := fmt.Sprintf("errs/block-%08x-%d", x, ret)
			fmt.Println(name, "mismatch at pos", n)
			os.WriteFile(name+"input.bin", src, 0o644)
			os.WriteFile(name+"decoded.bin", dst, 0o644)
			os.WriteFile(name+"compressed.bin", block, 0o644)
		}
	}
	// A block that doesn't shrink must be stored (SPEC 4.4). Checking the size, not only
	// whether it fit dst, also keeps the output independent of the size of dst.
	if n == 0 || h+n >= len(uncompressed) {
		return 0
	}
	binary.LittleEndian.PutUint32(dst[chunkHeaderSize:], crc(uncompressed))
	return putChunkHeader(dst, chunkTypeMinLZCompressedData, checksumSize+h+n)
}

// putChunkHeader writes the header of a chunk with n bytes of content to dst, and returns the chunk size.
func putChunkHeader(dst []byte, chunkType uint8, n int) int {
	dst[0] = chunkType
	dst[1] = uint8(n >> 0)
	dst[2] = uint8(n >> 8)
	dst[3] = uint8(n >> 16)
	return chunkHeaderSize + n
}

// putUncompressed writes an uncompressed chunk with src to dst. It copies src in pieces and checksums each
// while it is in cache, which makes the checksum nearly free. The copy goes first: it fetches from memory
// faster than the checksum, which is 27% slower first on a 4 MiB block that isn't in cache, and 2.5% faster in L3.
func putUncompressed(dst, src []byte) {
	const piece = 32 << 10
	var c uint32
	for i := 0; i < len(src); i += piece {
		p := src[i:min(i+piece, len(src))]
		copy(dst[obufHeaderLen+i:], p)
		c = crc32.Update(c, crcTable, p)
	}
	binary.LittleEndian.PutUint32(dst[chunkHeaderSize:], crcMask(c))
	putChunkHeader(dst, chunkTypeUncompressedData, checksumSize+len(src))
}

// putUncompressedHeader writes the chunk header and checksum of an uncompressed chunk with src to dst.
func putUncompressedHeader(dst, src []byte) {
	binary.LittleEndian.PutUint32(dst[chunkHeaderSize:], crc(src))
	putChunkHeader(dst, chunkTypeUncompressedData, checksumSize+len(src))
}

// write emits p as blocks. next is the data following p, used for the overlap
// of the last block when p is exhausted.
func (w *Writer) write(p, next []byte, final, omitTrailing bool) (nRet int, errRet error) {
	if err := w.err(nil); err != nil {
		return 0, err
	}
	if w.concurrency == 1 {
		return w.writeSync(p, next, final, omitTrailing)
	}

	// Spawn goroutine and write block to output channel.
	for len(p) > 0 {
		if !final && w.searchCfg != nil && len(p) < w.blockSize+w.searchCfg.overlapBytes() {
			break // retain a block + its overlap for the next call (deferred emission)
		}
		w.startStream(false)

		var uncompressed []byte
		if len(p) > w.blockSize {
			uncompressed, p = p[:w.blockSize], p[w.blockSize:]
		} else {
			uncompressed, p = p, nil
		}

		// Overlap for search table from contiguous p (before copying to inbuf).
		var overlap []byte
		if w.searchCfg != nil {
			overlap = bytes.Clone(w.overlapOf(p, next))
		}

		smc := w.searchMaxChunk
		var inbuf, src []byte
		if w.dict != nil {
			if src, inbuf = w.dictSrc(uncompressed); inbuf == nil {
				// The block starts ibuf, whose buffer goes to the encoder.
				inbuf, w.ibufDict = w.ibufDict, w.dictBufs.Get().([]byte)
			}
			uncompressed = src[len(w.dict.content):]
		} else {
			// Copy the caller's input into a pool buffer (p must not be retained).
			// Reserve smc bytes in front: if the block turns out incompressible its
			// buffer becomes the output, and this headroom lets the search chunk be
			// prepended in place — matching compressed blocks — instead of copying
			// the whole block.
			inbuf = w.buffers.Get().([]byte)[:smc+len(uncompressed)+obufHeaderLen]
			copy(inbuf[smc+obufHeaderLen:], uncompressed)
			uncompressed = inbuf[smc+obufHeaderLen:]
			src = uncompressed
		}
		obuf := w.buffers.Get().([]byte)[:w.obufLen]

		// A flushed/final block without full overlap omits its table (pass a nil
		// config to the goroutine): a boundary-incomplete table could hide a
		// straddling match, so emit none and let the searcher always scan it.
		gcfg := w.searchCfg
		if omitTrailing && w.searchCfg != nil && len(overlap) < w.searchCfg.overlapBytes() {
			gcfg = nil
		}

		output := make(chan result)
		w.output <- output
		res := result{
			startOffset: w.uncompWritten,
		}
		w.uncompWritten += int64(len(uncompressed))

		go func(searchCfg *SearchTableConfig, overlap []byte) {
			dbuf := obuf[smc:]
			n2 := w.encodeBlock(dbuf, src)
			switch {
			case n2 > 0:
				dbuf = dbuf[:n2]
			case w.dict != nil:
				// The content is in front of the data, so the chunk is written in two parts,
				// and the writer goroutine returns inbuf.
				dbuf = dbuf[:obufHeaderLen]
				putUncompressedHeader(dbuf, uncompressed)
				res.data, res.dictBuf = uncompressed, inbuf
			default:
				// Incompressible: the raw data's buffer (inbuf, with smc headroom
				// in front) becomes the output; the scratch obuf is freed.
				obuf, inbuf = inbuf, obuf
				dbuf = obuf[smc:]
				putUncompressedHeader(dbuf, uncompressed)
			}

			// Index compressible blocks; also incompressible blocks when a prefix
			// is set (prefix tables stay sparse; no-prefix ones would be dropped).
			searchLen := 0
			if searchCfg != nil && (n2 > 0 || searchCfg.hasPrefix()) {
				var stBuf []byte
				if v := searchTablePool.Get(); v != nil {
					stBuf = v.([]byte)
				}
				table, reductions := searchCfg.buildSearchTable(uncompressed, overlap, stBuf, searchCfg.shouldPack(w.concurrency))
				if table != nil {
					// Data is at obuf[smc:]; the chunk prepends into the free front.
					searchLen = len(w.appendSearchTableEitherChunk(obuf[:0], reductions, table))
				}
				searchTablePool.Put(table)
			}

			if w.sidecar != nil {
				// Sidecar mode: data chunk to main; search chunk + 0x47 to sidecar.
				if searchLen > 0 {
					res.sidecarPre = append([]byte(nil), obuf[:searchLen]...)
				}
				res.uncompSize = len(uncompressed)
				res.b = dbuf
			} else if searchLen > 0 {
				// Prepend the search chunk in place: the data sits at obuf[smc:]
				// with smc bytes free in front, so only the small chunk moves.
				start := smc - searchLen
				copy(obuf[start:], obuf[:searchLen])
				res.b = obuf[start : smc+len(dbuf)]
				res.indexAt = searchLen
			} else {
				res.b = dbuf
			}
			res.pooled = obuf
			stored := res.dictBuf != nil
			output <- res

			switch {
			case w.dict == nil:
				w.buffers.Put(inbuf)
			case !stored:
				w.dictBufs.Put(inbuf)
			}
		}(gcfg, overlap)
		nRet += len(uncompressed)
	}
	return nRet, nil
}

// overlapOf returns the search table overlap of a block followed by p, then next.
func (w *Writer) overlapOf(p, next []byte) []byte {
	ov := w.searchCfg.overlapBytes()
	if len(p) >= ov {
		return p[:ov]
	}
	return append(p[:len(p):len(p)], next[:min(len(next), ov-len(p))]...)
}

// writeFull is a special version of write that will always write the full buffer.
// Data to be compressed should start at offset obufHeaderLen and fill the remainder of the buffer.
// The data will be written as a single block.
// The caller is not allowed to use inbuf after this function has been called.
// next is the data following the block, used for the search table overlap.
func (w *Writer) writeFull(inbuf, next []byte) (errRet error) {
	if err := w.err(nil); err != nil {
		return err
	}

	if w.concurrency == 1 {
		_, err := w.writeSync(inbuf[w.searchMaxChunk+obufHeaderLen:], next, true, false)
		return err
	}

	// Spawn goroutine and write block to output channel.
	w.startStream(false)

	// Get an output buffer.
	smc := w.searchMaxChunk
	obuf := w.buffers.Get().([]byte)[:w.obufLen]
	uncompressed := inbuf[smc+obufHeaderLen:]
	var overlap []byte
	if w.searchCfg != nil {
		overlap = bytes.Clone(w.overlapOf(nil, next))
	}

	output := make(chan result)
	w.output <- output
	res := result{
		startOffset: w.uncompWritten,
	}
	w.uncompWritten += int64(len(uncompressed))

	go func(searchCfg *SearchTableConfig) {
		dbuf := obuf[smc:]
		n2 := w.encodeBlock(dbuf, uncompressed)
		if n2 > 0 {
			dbuf = dbuf[:n2]
		} else {
			// Incompressible: the raw data's buffer (inbuf, with smc headroom
			// in front) becomes the output; the scratch obuf is freed.
			obuf, inbuf = inbuf, obuf
			dbuf = obuf[smc:]
			putUncompressedHeader(dbuf, uncompressed)
		}

		// Index compressible blocks; also incompressible blocks when a prefix is
		// set (prefix tables stay sparse; a no-prefix table on incompressible
		// data would exceed maxPopPct and be dropped). The data sits at
		// obuf[smc:] with smc bytes free in front, so the search chunk prepends
		// in place — no block copy.
		searchLen := 0
		if searchCfg != nil && (n2 > 0 || searchCfg.hasPrefix()) {
			var stBuf []byte
			if v := searchTablePool.Get(); v != nil {
				stBuf = v.([]byte)
			}
			table, reductions := searchCfg.buildSearchTable(uncompressed, overlap, stBuf, searchCfg.shouldPack(w.concurrency))
			if table != nil {
				searchLen = len(w.appendSearchTableEitherChunk(obuf[:0], reductions, table))
			}
			searchTablePool.Put(table)
		}

		if w.sidecar != nil {
			// Sidecar mode: data chunk to main; search chunk + 0x47 to sidecar.
			if searchLen > 0 {
				res.sidecarPre = append([]byte(nil), obuf[:searchLen]...)
			}
			res.uncompSize = len(uncompressed)
			res.b = dbuf
		} else if searchLen > 0 {
			// Prepend the search chunk in place: the data sits at obuf[smc:]
			// with smc bytes free in front, so only the small chunk moves.
			start := smc - searchLen
			copy(obuf[start:], obuf[:searchLen])
			res.b = obuf[start : smc+len(dbuf)]
			res.indexAt = searchLen
		} else {
			res.b = dbuf
		}
		res.pooled = obuf
		output <- res

		w.buffers.Put(inbuf)
	}(w.searchCfg)
	return nil
}

func (w *Writer) writeSync(p, next []byte, final, omitTrailing bool) (nRet int, errRet error) {
	if err := w.err(nil); err != nil {
		return 0, err
	}

	for len(p) > 0 {
		if !final && w.searchCfg != nil && len(p) < w.blockSize+w.searchCfg.overlapBytes() {
			break // retain a block + its overlap for the next call (deferred emission)
		}
		// Only a block starts the stream: an empty one is the EOF chunk alone, without the dictionary.
		if err := w.startStream(true); err != nil {
			return 0, err
		}
		var uncompressed []byte
		if len(p) > w.blockSize {
			uncompressed, p = p[:w.blockSize], p[w.blockSize:]
		} else {
			uncompressed, p = p, nil
		}

		src, dictBuf := uncompressed, []byte(nil)
		if w.dict != nil {
			src, dictBuf = w.dictSrc(uncompressed)
		}
		obuf := w.buffers.Get().([]byte)[:w.obufLen]
		n2 := w.encodeBlock(obuf, src)
		if dictBuf != nil {
			w.dictBufs.Put(dictBuf)
		}
		if n2 > 0 {
			obuf = obuf[:n2]
		} else {
			putUncompressedHeader(obuf, uncompressed)
			obuf = obuf[:obufHeaderLen]
		}

		var overlap []byte
		if w.searchCfg != nil {
			overlap = w.overlapOf(p, next)
		}

		// In sidecar mode, emit the sidecar header lazily before the first
		// block, then write the search table (if any) + 0x47 ref to sidecar.
		// Otherwise, the search table is written inline before the data chunk.
		// Omit the table for a flushed block without full overlap (a sidecar
		// 0x47 ref is still written); the searcher always scans tableless blocks.
		emitTable := w.searchCfg != nil && (n2 > 0 || w.searchCfg.hasPrefix()) &&
			(!omitTrailing || len(overlap) >= w.searchCfg.overlapBytes())
		mainBlockOffset := w.written
		if w.sidecar != nil {
			if err := w.writeSidecarStartIfNeeded(); err != nil {
				return 0, err
			}
			if emitTable {
				if err := w.writeSearchTableSync(uncompressed, overlap); err != nil {
					return 0, err
				}
			}
			if err := w.writeSidecarRemoteRef(mainBlockOffset, len(uncompressed)); err != nil {
				return 0, err
			}
		} else if emitTable {
			if err := w.writeSearchTableSync(uncompressed, overlap); err != nil {
				return 0, err
			}
		}

		w.err(w.index.add(w.written, w.uncompWritten))
		n, err := w.writer.Write(obuf)
		w.written += int64(n)
		if err != nil {
			return 0, w.err(err)
		}
		if n != len(obuf) {
			return 0, w.err(io.ErrShortWrite)
		}
		w.uncompWritten += int64(len(uncompressed))

		if n2 == 0 {
			// Write uncompressed data.
			n, err := w.writer.Write(uncompressed)
			w.written += int64(n)
			if err != nil {
				return 0, w.err(err)
			}
			if n != len(uncompressed) {
				return 0, w.err(io.ErrShortWrite)
			}
		}
		w.buffers.Put(obuf)
		// Queue final output.
		nRet += len(uncompressed)
	}
	return nRet, nil
}

// AsyncFlush writes any buffered bytes to a block and starts compressing it.
// It does not wait for the output has been written as Flush() does.
func (w *Writer) AsyncFlush() error {
	// A user-initiated flush emits the buffered block without forward overlap;
	// omitTrailing makes it skip the (boundary-incomplete) search table so the
	// block is always scanned. Close uses omitTrailing=false to keep the
	// stream-final block's table.
	return w.asyncFlush(nil, true)
}

// asyncFlush queues the buffered bytes. next is the data that will follow,
// used for the search table overlap of the last buffered block.
func (w *Writer) asyncFlush(next []byte, omitTrailing bool) error {
	if err := w.err(nil); err != nil {
		return err
	}

	// Queue any data still in input buffer.
	if len(w.ibuf) != 0 {
		if !w.wroteStreamHeader {
			_, err := w.writeSync(w.ibuf, next, true, omitTrailing)
			w.ibuf = w.ibuf[:0]
			return w.err(err)
		}
		_, err := w.write(w.ibuf, next, true, omitTrailing)
		w.keepIbuf(len(w.ibuf))
		err = w.err(err)
		if err != nil {
			return err
		}

	}
	return w.err(nil)
}

// Flush flushes the Writer to its underlying io.Writer.
// This does not apply padding.
//
// When search tables are enabled, the block flushed here is written without a
// search table (its following bytes aren't available yet to index boundary
// windows); it remains fully searchable but is always scanned, not skipped.
func (w *Writer) Flush() error {
	return w.flush(true)
}

func (w *Writer) flush(omitTrailing bool) error {
	err := w.asyncFlush(nil, omitTrailing)
	if w.output == nil {
		return err
	}
	return w.wait()
}

// wait blocks until the queued blocks are written.
func (w *Writer) wait() error {
	if w.output == nil {
		return w.err(nil)
	}
	// Wait even after an error: queued blocks may still read EncodeBuffer input.
	// Send empty buffer
	res := make(chan result)
	w.output <- res
	// Block until this has been picked up.
	res <- result{b: nil, startOffset: w.uncompWritten}
	// When it is closed, we have flushed.
	<-res
	return w.err(nil)
}

// Close calls Flush and then closes the Writer.
// This is required to mark the end of the stream.
// Calling Close multiple times is ok,
// but calling CloseIndex after this will make it not return the index.
func (w *Writer) Close() error {
	_, err := w.closeIndex(w.appendIndex)
	return err
}

// Written returns the number of uncompressed (input) and compressed bytes (output)
// that has been processed since start or last Reset call.
// This is only safe to call after Flush() or Close/CloseIndex has been called.
func (w *Writer) Written() (input, output int64) {
	return w.uncompWritten, w.written
}

// CloseIndex calls Close and returns an index on first call.
// An empty stream has no index, and nil is returned.
// This is not required if you are only adding index to a stream.
func (w *Writer) CloseIndex() ([]byte, error) {
	return w.closeIndex(true)
}

func (w *Writer) closeIndex(idx bool) ([]byte, error) {
	// omitTrailing=false: the stream-final block has no successor, so its
	// no-overlap table is sound and worth keeping (unlike a mid-stream flush).
	err := w.flush(false)
	if w.output != nil {
		close(w.output)
		w.writerWg.Wait()
		w.output = nil
	}
	if idx && w.index == nil {
		return nil, errors.New("index requested, but was asked to not generate one")
	}
	// Write EOF marker.
	if w.err(err) == nil && w.writer != nil {
		var tmp [4 + binary.MaxVarintLen64]byte
		tmp[0] = chunkTypeEOF
		// Write uncompressed size.
		n := binary.PutUvarint(tmp[4:], uint64(w.uncompWritten))
		tmp[1] = uint8(n)
		n += 4
		n2, err := w.writer.Write(tmp[:n])
		if err == nil && n2 != n {
			err = io.ErrShortWrite
		}
		_ = w.err(err)
		w.written += int64(n2)
	}
	// Write the sidecar EOF (also writes the sidecar stream header lazily
	// if no blocks were ever emitted, so the sidecar is a valid empty stream).
	if w.err(err) == nil && w.sidecar != nil {
		_ = w.writeSidecarEOF()
	}
	var index []byte
	if w.err(err) == nil && w.writer != nil {
		padding := 0
		if w.pad > 1 {
			padding = calcSkippableFrame(w.written, int64(w.pad))
		}
		// Create index. An empty stream has nothing to seek to.
		if idx && w.uncompWritten > 0 {
			// The index covers the padding before it (SPEC.md 4.12.1), whose size depends on that of the index.
			// Padding that makes the size, and so the index, longer is then for the longer index, with whole units
			// more where less would make the index short again.
			compSize := w.written
			// The index is returned, so it must not share a buffer with later writes.
			index = w.index.appendTo(nil, w.uncompWritten, compSize)
			for n := 0; w.pad > 1 && len(index) != n; {
				n = len(index)
				end := w.written
				if w.appendIndex {
					end += int64(n)
				}
				compSize = w.written + int64(calcSkippableFrame(end, int64(w.pad)))
				index = w.index.appendTo(nil, w.uncompWritten, compSize)
				for len(index) < n {
					// Whole units keep the alignment, and at least 4 bytes leave room for the header of a padding chunk.
					compSize += int64(w.pad * ((skippableFrameHeader + w.pad - 1) / w.pad))
					index = w.index.appendTo(nil, w.uncompWritten, compSize)
				}
			}
			padding = int(compSize - w.written)
		}
		// Add padding, in two chunks where one can't hold it.
		for padding > 0 {
			add := padding
			if add >= maxBlockSize+skippableFrameHeader {
				add /= 2
			}
			frame, err := skippableFrame(w.ibuf[:0], add, w.randSrc)
			if err = w.err(err); err != nil {
				return nil, err
			}
			n, err2 := w.writer.Write(frame)
			if err2 == nil && n != len(frame) {
				err2 = io.ErrShortWrite
			}
			w.written += int64(n)
			if w.err(err2) != nil {
				break
			}
			padding -= add
		}
		// Add index. Its compressed size counts the padding, so it can't follow padding that wasn't written.
		if len(index) > 0 && w.appendIndex && w.err(nil) == nil {
			n, err2 := w.writer.Write(index)
			if err2 == nil && n != len(index) {
				err2 = io.ErrShortWrite
			}
			w.written += int64(n)
			_ = w.err(err2)
		}
	}
	err = w.err(errClosed)
	if err == errClosed || err == errNilWriter {
		return index, nil
	}
	return nil, err
}

// calcSkippableFrame will return a total size to be added for written
// to be divisible by multiple.
// The value will always be > skippableFrameHeader.
// The function will panic if written < 0 or wantMultiple <= 0.
func calcSkippableFrame(written, wantMultiple int64) int {
	if wantMultiple <= 0 {
		panic("wantMultiple <= 0")
	}
	if written < 0 {
		panic("written < 0")
	}
	leftOver := written % wantMultiple
	if leftOver == 0 {
		return 0
	}
	toAdd := wantMultiple - leftOver
	for toAdd < skippableFrameHeader {
		toAdd += wantMultiple
	}
	return int(toAdd)
}

// skippableFrame will add a skippable frame with a total size of bytes.
// total should be >= skippableFrameHeader and < maxBlockSize + skippableFrameHeader
func skippableFrame(dst []byte, total int, r io.Reader) ([]byte, error) {
	if total == 0 {
		return dst, nil
	}
	if total < skippableFrameHeader {
		return dst, fmt.Errorf("minlz: requested skippable frame (%d) < %d", total, skippableFrameHeader)
	}
	if int64(total) >= maxBlockSize+skippableFrameHeader {
		return dst, fmt.Errorf("minlz: requested skippable frame (%d) >= max %d", total, maxBlockSize+skippableFrameHeader)
	}
	// Chunk type 0xfe "Section 4.4 Padding (chunk type 0xfe)"
	dst = append(dst, ChunkTypePadding)
	f := uint32(total - skippableFrameHeader)
	// Add chunk length.
	dst = append(dst, uint8(f), uint8(f>>8), uint8(f>>16))
	// Add data
	start := len(dst)
	dst = append(dst, make([]byte, f)...)
	_, err := io.ReadFull(r, dst[start:])
	return dst, err
}

// WriterOption is an option for creating a encoder.
type WriterOption func(*Writer) error

// WriterConcurrency will set the concurrency,
// meaning the maximum number of decoders to run concurrently.
// The value supplied must be at least 1.
// By default this will be set to GOMAXPROCS.
func WriterConcurrency(n int) WriterOption {
	return func(w *Writer) error {
		if n <= 0 {
			return errors.New("concurrency must be at least 1")
		}
		w.concurrency = n
		return nil
	}
}

// WriterAddIndex will append an index to the end of a stream
// when it is closed. An empty stream gets no index.
func WriterAddIndex(b bool) WriterOption {
	return func(w *Writer) error {
		if b && !w.genIndex {
			return errors.New("WriterAddIndex: WriterCreateIndex has been called with false parameter")
		}
		w.appendIndex = b
		return nil
	}
}

// WriterLevel will set the compression level.
// The SIMD levels write SIMD blocks, which need a decoder for MinLZ format specification v1.1 or later.
func WriterLevel(n int) WriterOption {
	return func(w *Writer) error {
		switch n {
		case LevelSuperFast, LevelUncompressed, LevelFastest, LevelBalanced, LevelSmallest, LevelUltra,
			LevelSuperFastSIMD, LevelFastestSIMD, LevelBalancedSIMD, LevelSmallestSIMD, LevelUltraSIMD,
			LevelSuperFastSIMD | LevelSIMDDelta, LevelFastestSIMD | LevelSIMDDelta, LevelBalancedSIMD | LevelSIMDDelta:
			w.level = n
			return nil
		}
		return ErrInvalidLevel
	}
}

// WriterEncodeOptions sets options of how blocks are encoded, as EncodeOpt takes them.
// They add to the options of earlier calls.
func WriterEncodeOptions(opts ...EncodeOption) WriterOption {
	return func(w *Writer) error {
		for _, opt := range opts {
			if err := opt(&w.encOpts); err != nil {
				return err
			}
		}
		return nil
	}
}

// WriterUncompressed will bypass compression.
// The stream will be written as uncompressed blocks only.
// If concurrency is > 1 CRC calculation and output will be done async.
func WriterUncompressed() WriterOption {
	return func(w *Writer) error {
		w.level = 0
		return nil
	}
}

// WriterBlockSize allows to override the default block size.
// Blocks will be this size or smaller.
// Minimum size is 4KB and the maximum size is 8MB.
// With a dictionary, blocks hold this size minus the size of its content (Dict.ContentSize),
// so decoders need the same memory as without one. The size must be larger than the content:
// for blocks of 64KB after 128KB of content, the size is 192KB.
//
// Bigger blocks may give bigger throughput on systems with many cores,
// and will increase compression slightly, but it will limit the possible
// concurrency for smaller payloads for both encoding and decoding.
// Default block size is 2MB.
func WriterBlockSize(n int) WriterOption {
	return func(w *Writer) error {
		if n > maxBlockSize || n < minBlockSize {
			return fmt.Errorf("minlz: block size out of bounds. Must be <= %d and >= %d", maxBlockSize, minBlockSize)
		}
		w.blockSize = n
		return nil
	}
}

// WriterDict makes the writer encode blocks with the dictionary d, at every level, and embed d in the stream,
// without its comment.
// Readers then need nothing else to decode the stream.
// Blocks get smaller, as described at WriterBlockSize.
func WriterDict(d *Dict) WriterOption {
	return func(w *Writer) error {
		if notDict(d) {
			return errors.New("minlz: WriterDict requires a dictionary")
		}
		w.dict, w.dictID = d, false
		return nil
	}
}

// WriterDictID is WriterDict, except that the stream only names the dictionary by its ID,
// so readers must be given it, see ReaderDicts, also when an earlier stream in the same file embeds it.
func WriterDictID(d *Dict) WriterOption {
	return func(w *Writer) error {
		if notDict(d) {
			return errors.New("minlz: WriterDictID requires a dictionary")
		}
		w.dict, w.dictID = d, true
		return nil
	}
}

// WriterPadding will add padding to all output, so the size will be a multiple of n.
// This can be used to obfuscate the exact output size or make blocks of a certain size.
// The contents will be a skippable frame, so it will be invisible by the decoder.
// n must be > 0 and <= 8MB.
// The padded area will be filled with data from crypto/rand.Reader.
// The padding will be applied whenever Close is called on the writer.
func WriterPadding(n int) WriterOption {
	return func(w *Writer) error {
		if n <= 0 {
			return fmt.Errorf("minlz: padding must be at least 1")
		}
		// No need to waste our time.
		if n == 1 {
			w.pad = 0
		}
		if n > maxBlockSize {
			return fmt.Errorf("minlz: padding must be <= %d", maxBlockSize)
		}
		w.pad = n
		return nil
	}
}

// WriterPaddingSrc will get random data for padding from the supplied source.
// By default, crypto/rand is used.
func WriterPaddingSrc(reader io.Reader) WriterOption {
	return func(w *Writer) error {
		w.randSrc = reader
		return nil
	}
}

// WriterFlushOnWrite will compress blocks on each call to the Write function.
//
// This is quite inefficient as blocks size will depend on the write size.
//
// Use WriterConcurrency(1) to also make sure that output is flushed.
// When Write calls return, otherwise they will be written when compression is done.
func WriterFlushOnWrite() WriterOption {
	return func(w *Writer) error {
		w.flushOnWrite = true
		return nil
	}
}

// WriterCustomEncoder allows to override the encoder for blocks on the stream.
// The function must compress 'src' into 'dst' and return the bytes used in dst as an integer.
// Block size (initial varint) should not be added by the encoder.
// Returning value 0 indicates the block could not be compressed.
// Returning a negative value indicates that compression should be attempted.
// The function should expect to be called concurrently.
func WriterCustomEncoder(fn func(dst, src []byte) int) WriterOption {
	return func(w *Writer) error {
		w.customEnc = fn
		return nil
	}
}

// WriterCreateIndex allows to disable the default index creation.
// This can be used when no index will be needed - for example on network streams.
func WriterCreateIndex(b bool) WriterOption {
	return func(w *Writer) error {
		w.genIndex = b
		if !w.genIndex && w.appendIndex {
			return errors.New("WriterCreateIndex: Cannot disable when WriterAddIndex has been requested")
		}
		return nil
	}
}

// dstWriter selects the destination for the search-table chunk in sync mode.
// In sidecar mode the chunk goes to the sidecar; otherwise it is inlined in
// the main stream and counts towards w.written.
func (w *Writer) writeSearchTableSync(uncompressed, overlap []byte) error {
	var stBuf []byte
	if v := searchTablePool.Get(); v != nil {
		stBuf = v.([]byte)
	}
	table, reductions := w.searchCfg.buildSearchTable(uncompressed, overlap, stBuf, w.searchCfg.shouldPack(1))
	defer searchTablePool.Put(table)
	if table == nil {
		return nil
	}
	// Pick destination. The sidecar's writes do NOT advance w.written.
	dst := w.writer
	countWritten := true
	if w.sidecar != nil {
		dst = w.sidecar
		countWritten = false
	}
	// Try compressed form first. When emitted, the chunk is fully serialized
	// (no large-bitmap separate write).
	if w.searchCfg.compression != nil && w.searchCfg.compression.enabled {
		e := cstEncoderPool.Get().(*cstEncoder)
		out, ok, err := appendSearchTableCompressedChunk(w.searchHdrBuf[:0], w.searchCfg, reductions, table, e)
		cstEncoderPool.Put(e)
		if err != nil {
			return w.err(err)
		}
		if ok {
			w.searchHdrBuf = out
			n, err := dst.Write(out)
			if countWritten {
				w.written += int64(n)
			}
			if err != nil {
				return w.err(err)
			}
			if n != len(out) {
				return w.err(io.ErrShortWrite)
			}
			return nil
		}
	}
	w.searchHdrBuf = appendSearchTableHeader(w.searchHdrBuf[:0], w.searchCfg, reductions, table)
	n, err := dst.Write(w.searchHdrBuf)
	if countWritten {
		w.written += int64(n)
	}
	if err != nil {
		return w.err(err)
	}
	if n != len(w.searchHdrBuf) {
		return w.err(io.ErrShortWrite)
	}
	n, err = dst.Write(table)
	if countWritten {
		w.written += int64(n)
	}
	if err != nil {
		return w.err(err)
	}
	if n != len(table) {
		return w.err(io.ErrShortWrite)
	}
	return nil
}

// writeSidecarStartIfNeeded writes the sidecar's stream header and 0x44 info
// chunk on first use, and with a dictionary the reference to the dictionary chunk,
// which follows the stream identifier (SPEC_DICT.md 3.5). Idempotent.
// Must only be called while w.sidecar != nil.
func (w *Writer) writeSidecarStartIfNeeded() error {
	if w.sidecarHeaderWritten {
		return nil
	}
	hdr := w.header()
	parts := [][]byte{hdr, w.searchCfg.marshalSearchInfoChunk()}
	switch {
	case w.dict != nil && w.wroteStreamHeader:
		parts = append(parts, appendRemoteBlockRef(nil, w.sidecarBase+int64(len(hdr)), w.sidecarMaxBlock))
	case w.dict != nil:
		// A stream without data doesn't start, so it has no dictionary chunk to reference.
		parts[0] = makeHeader(w.sidecarMaxBlock, isSIMDLevel(w.level), false)
	}
	for _, b := range parts {
		n, err := w.sidecar.Write(b)
		if err != nil {
			return w.err(err)
		}
		if n != len(b) {
			return w.err(io.ErrShortWrite)
		}
	}
	w.sidecarHeaderWritten = true
	return nil
}

// writeSidecarRemoteRef writes a single-block 0x47 Remote Block Reference
// pointing at mainOffset in the main stream with the given uncompressed
// block size. Must only be called while w.sidecar != nil.
func (w *Writer) writeSidecarRemoteRef(mainOffset int64, uncompSize int) error {
	var rb [4 + binary.MaxVarintLen64*2]byte
	chunk := appendRemoteBlockRef(rb[:0], w.sidecarBase+mainOffset, w.sidecarMaxBlock-uncompSize)
	n, err := w.sidecar.Write(chunk)
	if err != nil {
		return w.err(err)
	}
	if n != len(chunk) {
		return w.err(io.ErrShortWrite)
	}
	return nil
}

// writeSidecarEOF writes the sidecar's EOF chunk. Called once during Close.
// Safe to call when w.sidecar == nil (no-op).
func (w *Writer) writeSidecarEOF() error {
	if w.sidecar == nil {
		return nil
	}
	if err := w.writeSidecarStartIfNeeded(); err != nil {
		return err
	}
	var tmp [4 + binary.MaxVarintLen64]byte
	tmp[0] = chunkTypeEOF
	// Sidecar carries no uncompressed payload — encode 0.
	n := binary.PutUvarint(tmp[4:], 0)
	tmp[1] = uint8(n)
	buf := tmp[:4+n]
	wn, err := w.sidecar.Write(buf)
	if err != nil {
		return w.err(err)
	}
	if wn != len(buf) {
		return w.err(io.ErrShortWrite)
	}
	return nil
}

// appendSearchTableEitherChunk dispatches between the compressed (0x46) and
// uncompressed (0x45) search-table chunk encoders. When compression is
// disabled or not beneficial, falls back to 0x45. An internal encoder error
// is recorded on the Writer (visible to subsequent operations via w.err) so
// it isn't silently masked by the 0x45 fallback.
func (w *Writer) appendSearchTableEitherChunk(dst []byte, reductions uint8, table []byte) []byte {
	if w.searchCfg.compression != nil && w.searchCfg.compression.enabled {
		e := cstEncoderPool.Get().(*cstEncoder)
		out, ok, err := appendSearchTableCompressedChunk(dst, w.searchCfg, reductions, table, e)
		cstEncoderPool.Put(e)
		if err != nil {
			_ = w.err(err)
		}
		if ok {
			return out
		}
	}
	return appendSearchTableChunk(dst, w.searchCfg, reductions, table)
}

// WriterSearchTable enables per-block search table generation.
// The config controls match length, prefix filtering, and heuristics.
// Use NewSearchTableConfig to create the config.
func WriterSearchTable(cfg SearchTableConfig) WriterOption {
	return func(w *Writer) error {
		if err := cfg.validate(); err != nil {
			return err
		}
		c := cfg
		w.searchCfg = &c
		return nil
	}
}

// WriterSidecar redirects search-index chunks (0x44/0x45/0x46) to a separate
// sidecar writer rather than embedding them in the main stream. For each
// data block written to the main stream a 0x47 Remote Block Reference is
// appended to the sidecar that points at the block's offset in the main
// stream.
//
// WriterSearchTable must also be supplied. Both the main stream and the
// sidecar are valid MinLZ streams on their own; the sidecar can be searched
// using NewSidecarSearcher with the main stream as the data source.
//
// The sidecar is kept across Reset and indexes all streams written since,
// which must follow each other in one main output. Use SetSidecar after
// Reset to index a stream in a new sidecar.
func WriterSidecar(sidecar io.Writer) WriterOption {
	return func(w *Writer) error {
		if sidecar == nil {
			return errors.New("minlz: WriterSidecar requires a non-nil writer")
		}
		w.sidecar = sidecar
		return nil
	}
}

// SetSidecar configures or replaces the sidecar destination for subsequent
// blocks. Pass nil to disable sidecar mode. Must be called before any data
// is written for the current stream (i.e., immediately after NewWriter or
// after Reset, before the first Write/EncodeBuffer/ReadFrom). The Writer
// must have been constructed with WriterSearchTable.
//
// This is primarily intended for tools that reuse a single Writer across
// many files and want to direct each file's index to a separate sidecar.
func (w *Writer) SetSidecar(sidecar io.Writer) error {
	if !w.paramsOK {
		// The error of the option that failed tells more than errClosed.
		return w.err(errClosed)
	}
	if w.wroteStreamHeader {
		return errors.New("minlz: SetSidecar must be called before the first write")
	}
	if sidecar != nil && w.searchCfg == nil {
		return errors.New("minlz: SetSidecar requires WriterSearchTable")
	}
	w.sidecar = sidecar
	w.sidecarHeaderWritten = false
	w.sidecarBase = 0
	return nil
}

// makeHeader returns a stream identifier. simd sets the flag of streams with SIMD chunks,
// and dict the flag of streams with a dictionary, in an extension byte.
func makeHeader(blockSize int, simd, dict bool) []byte {
	b := byte(bits.Len(uint(blockSize-1))) - 10
	if simd {
		b |= streamFlagSIMD
	}
	if dict {
		return append([]byte("\xff\x07\x00\x00"+magicBody), b|streamFlagExt, streamFlagDict)
	}
	return append([]byte(magicChunk), b)
}

// header returns the stream identifier of w.
// A sidecar gets the SIMD flag of its stream, so decoders without SIMD support reject it up front.
func (w *Writer) header() []byte {
	if w.dict != nil {
		return makeHeader(w.blockSize+len(w.dict.content), isSIMDLevel(w.level), true)
	}
	return makeHeader(w.blockSize, isSIMDLevel(w.level), false)
}

// startStream writes the chunks that start the stream, if it hasn't started: the stream identifier, the dictionary chunk,
// then the search info chunk, unless that goes to the sidecar. With sync they are written now, else queued.
func (w *Writer) startStream(sync bool) error {
	if w.wroteStreamHeader {
		return nil
	}
	w.wroteStreamHeader = true
	parts := [][]byte{w.header()}
	if d := w.dict; d != nil && w.dictID {
		parts = append(parts, binary.LittleEndian.AppendUint64([]byte{chunkTypeDictID, dictIDSize, 0, 0}, d.ID()))
	} else if d != nil {
		n := len(d.bare)
		parts = append(parts, []byte{chunkTypeDict, byte(n), byte(n >> 8), byte(n >> 16)}, d.bare)
	}
	if w.sidecar == nil && w.searchCfg != nil {
		parts = append(parts, w.searchCfg.marshalSearchInfoChunk())
	}
	for _, b := range parts {
		if !sync {
			res := make(chan result, 1)
			w.output <- res
			res <- result{startOffset: w.uncompWritten, b: b}
			continue
		}
		n, err := w.writer.Write(b)
		w.written += int64(n)
		if err != nil {
			return w.err(err)
		}
		if n != len(b) {
			return w.err(io.ErrShortWrite)
		}
	}
	return nil
}
