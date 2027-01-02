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
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"math"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/klauspost/compress/s2"
)

// concBlock is a data chunk read by nextBlock, for any goroutine to decode.
type concBlock struct {
	typ      uint8 // the chunk type
	btyp     uint8 // the block type, for MinLZ and SIMD chunks
	checksum uint32
	n        int    // decoded size
	hint     int    // the block size the stream allows, to size output buffers
	src      []byte // the encoded block; for a SIMD chunk the payload; for an uncompressed chunk the data
	block    []byte // the SIMD block
	d        *Dict  // the dictionary the block uses, or nil
	off      int    // the offset of the output
	err      error  // the decoding error
}

// memSource is an in-memory stream; nextBlock slices payloads from it instead of copying them.
type memSource struct {
	b   []byte
	pos int
}

func (m *memSource) Read(p []byte) (int, error) {
	if m.pos >= len(m.b) {
		return 0, io.EOF
	}
	n := copy(p, m.b[m.pos:])
	m.pos += n
	return n, nil
}

// payload returns the next n bytes of the input: a slice of an in-memory source, otherwise read into get(n, hint),
// which returns a buffer of length n, allocating at least hint bytes when it allocates.
func (r *Reader) payload(get func(n, hint int) []byte, n, hint int) ([]byte, bool) {
	if m, ok := r.r.(*memSource); ok {
		if len(m.b)-m.pos < n {
			m.pos = len(m.b)
			r.err = ErrCorrupt
			return nil, false
		}
		b := m.b[m.pos : m.pos+n : m.pos+n]
		m.pos += n
		return b, true
	}
	b := get(n, hint)
	return b, r.readFull(b, false)
}

// nextBlock reads chunks up to the next data chunk and describes it in b, checking them as DecodeConcurrent does.
// Compressed payloads are read into a buffer from in, the data of uncompressed chunks into one from stored.
// It returns false at the end of the input, with r.err nil, or on an error in r.err.
func (r *Reader) nextBlock(b *concBlock, in, stored func(n, hint int) []byte) bool {
	for {
		if !r.readFull(r.tmp[:4], !r.wantEOF) {
			if r.err == io.EOF {
				r.err = nil
			}
			return false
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
			} else if chunkType != chunkTypeEOF && (!r.started || nonSkippable(chunkType)) {
				r.err = ErrCorrupt
				return false
			}
			r.started = true
		}
		if !r.dictChunk(chunkType) {
			return false
		}

		switch chunkType {
		case chunkTypeLegacyCompressedData:
			if !r.allowFallback {
				r.err = ErrUnsupported
				return false
			}
			r.blockStart += int64(r.j)
			r.j = 0
			if chunkLen < checksumSize || chunkLen > r.maxBufSize {
				r.err = ErrCorrupt
				return false
			}
			buf, ok := r.payload(in, chunkLen, bufSize)
			if !ok {
				return false
			}
			checksum := binary.LittleEndian.Uint32(buf)
			buf = buf[checksumSize:]
			n, err := DecodedLen(buf)
			if err != nil {
				r.err = err
				return false
			}
			if r.snappyFrame && n > maxSnappyBlockSize || n > maxS2BlockSize {
				r.err = ErrCorrupt
				return false
			}
			if n > r.maxBlock {
				r.err = ErrTooLarge
				return false
			}
			r.blockStart += int64(n)
			*b = concBlock{typ: chunkType, checksum: checksum, n: n, hint: blockSize, src: buf}
			return true

		case chunkTypeMinLZCompressedData, chunkTypeMinLZCompressedDataCompCRC:
			r.blockStart += int64(r.j)
			r.j = 0
			if chunkLen < checksumSize || chunkLen > r.maxBufSize {
				r.err = ErrCorrupt
				return false
			}
			buf, ok := r.payload(in, chunkLen, bufSize)
			if !ok {
				return false
			}
			checksum := binary.LittleEndian.Uint32(buf)
			buf = buf[checksumSize:]
			n, hdrSize, typ, err := minLZChunkHeader(buf)
			if err != nil {
				r.err = err
				return false
			}
			if n > r.maxBlock {
				r.err = ErrTooLarge
				return false
			}
			d, ok := r.blockDict(typ, n)
			if !ok {
				return false
			}
			r.blockStart += int64(n)
			buf = buf[hdrSize:]
			if n == 0 || n < len(buf) {
				r.err = ErrCorrupt
				return false
			}
			*b = concBlock{typ: chunkType, btyp: uint8(typ), checksum: checksum, n: n, hint: blockSize, src: buf, d: d}
			return true

		case chunkTypeMinLZSIMD:
			r.blockStart += int64(r.j)
			r.j = 0
			if !r.simd || chunkLen > r.maxBufSize {
				r.err = ErrCorrupt
				return false
			}
			buf, ok := r.payload(in, chunkLen, bufSize)
			if !ok {
				return false
			}
			n, typ, block, err := simdChunkBlock(buf, r.maxBlock)
			if err != nil {
				r.err = err
				return false
			}
			d, ok := r.blockDict(typ, n)
			if !ok {
				return false
			}
			r.blockStart += int64(n)
			*b = concBlock{typ: chunkType, btyp: uint8(typ), n: n, hint: blockSize, src: buf, block: block, d: d}
			return true

		case chunkTypeUncompressedData:
			if chunkLen < checksumSize || chunkLen > r.maxBufSize {
				r.err = ErrCorrupt
				return false
			}
			r.blockStart += int64(r.j)
			r.j = 0
			if !r.readFull(r.tmp[:checksumSize], false) {
				return false
			}
			checksum := binary.LittleEndian.Uint32(r.tmp[:])
			n := chunkLen - checksumSize
			r.blockStart += int64(n)
			if r.snappyFrame && n > maxSnappyBlockSize {
				r.err = ErrCorrupt
				return false
			}
			if n > r.maxBlock {
				r.err = ErrTooLarge
				return false
			}
			buf, ok := r.payload(stored, n, blockSize)
			if !ok {
				return false
			}
			*b = concBlock{typ: chunkType, checksum: checksum, n: n, hint: blockSize, src: buf}
			return true

		case chunkTypeEOF:
			if chunkLen != 0 {
				if chunkLen > binary.MaxVarintLen64 {
					r.err = ErrCorrupt
					return false
				}
				buf := r.tmp[:chunkLen]
				if !r.readFull(buf, false) {
					return false
				}
				if !r.ignoreStreamID {
					wantSize, n := binary.Uvarint(buf[:chunkLen])
					if n != chunkLen {
						r.err = ErrCorrupt
						return false
					}
					if lo, hi := r.streamSize(); wantSize < lo || wantSize > hi {
						r.err = ErrCorrupt
						return false
					}
				}
			}
			r.wantEOF = false
			r.readHeader = false
			continue

		case ChunkTypeStreamIdentifier:
			if !r.readStreamID(chunkLen, false) {
				return false
			}
			continue

		case chunkTypeDict, chunkTypeDictID:
			if !r.readDict(chunkType, chunkLen) {
				return false
			}
			continue
		}

		if chunkType <= maxNonSkippableChunk {
			r.err = ErrUnsupported
			return false
		}
		if !r.skippable(r.buf, chunkLen, false, chunkType) {
			return false
		}
	}
}

// decode decodes b into dst, which has length b.n, and checks the checksum unless ignoreCRC is set.
// A SIMD block with a dictionary decodes in db, after the content of the dictionary, and is copied to dst:
// with the content in place, SIMD blocks decode slower (see blockDst).
func (b *concBlock) decode(dst []byte, ignoreCRC bool, db *decBuf) error {
	switch b.typ {
	case chunkTypeLegacyCompressedData:
		if _, err := s2.Decode(dst, b.src); err != nil {
			return err
		}
		if !ignoreCRC && crc(dst) != b.checksum {
			return ErrCRC
		}
	case chunkTypeMinLZCompressedData, chunkTypeMinLZCompressedDataCompCRC:
		if !decodeMinLZBlock(dst, 0, b.src, int(b.btyp), b.d) {
			return ErrCorrupt
		}
		if !ignoreCRC {
			toCRC := dst
			if b.typ == chunkTypeMinLZCompressedDataCompCRC {
				toCRC = b.src
			}
			if crc(toCRC) != b.checksum {
				return ErrCRC
			}
		}
	case chunkTypeMinLZSIMD:
		if b.d == nil {
			return decodeSIMDChunkDict(dst, b.src, b.block, nil, false, ignoreCRC)
		}
		buf, cl := db.room(b.n, b.d, len(b.d.content)+b.n, b.hint)
		if err := decodeSIMDChunkDict(buf, b.src, b.block, b.d, b.btyp == simdPhraseBlockType, ignoreCRC); err != nil {
			return err
		}
		copy(dst, buf[cl:])
	case chunkTypeUncompressedData:
		if len(dst) > 0 && &dst[0] != &b.src[0] {
			// From memory: copy in pieces and checksum each while it is in cache.
			const piece = 32 << 10
			var c uint32
			for i := 0; i < len(dst); i += piece {
				p := b.src[i:min(i+piece, len(dst))]
				copy(dst[i:], p)
				if !ignoreCRC {
					c = crc32.Update(c, crcTable, p)
				}
			}
			if !ignoreCRC && crcMask(c) != b.checksum {
				return ErrCRC
			}
			return nil
		}
		if !ignoreCRC && crc(dst) != b.checksum {
			return ErrCRC
		}
	}
	return nil
}

func defaultConcurrency(concurrent int) int {
	if concurrent <= 0 {
		return min(runtime.NumCPU(), runtime.GOMAXPROCS(0), 8)
	}
	return concurrent
}

// keepBufMax is the most buffer memory a Reader keeps from DecodeConcurrent and AppendTo for its next call.
const keepBufMax = 64 << 20

// keepBufs keeps the buffers of a and b, alternately, up to keepBufMax bytes.
func keepBufs(a, b [][]byte) ([][]byte, [][]byte) {
	var ka, kb [][]byte
	total := 0
	for i := 0; i < max(len(a), len(b)); i++ {
		if i < len(a) && total+cap(a[i]) <= keepBufMax {
			total += cap(a[i])
			ka = append(ka, a[i])
		}
		if i < len(b) && total+cap(b[i]) <= keepBufMax {
			total += cap(b[i])
			kb = append(kb, b[i])
		}
	}
	return ka, kb
}

// appendState is an AppendDecompressed call: its Reader and the blocks it found. It holds no block buffers.
type appendState struct {
	r      Reader
	blocks []concBlock
}

var appendStates sync.Pool

// appendBatchHook, when tests set it, sees the estimated memory of the dictionaries of each batch of blocks
// that AppendDecompressed decodes.
var appendBatchHook func(held int)

// dictHeld estimates the memory of d as a reader parsed it: the Dict, the chunk it came in, its content and tables,
// its phrase book with the directory of all 65536 entry numbers, and with a comment, the comment and the copy without it.
func dictHeld(d *Dict) int {
	n := 512 + len(d.stored) + len(d.comment) + cap(d.content)
	if len(d.bare) != len(d.stored) {
		n += len(d.bare)
	}
	if d.tabs != nil {
		n += 40 << 10
	}
	if p := d.phrases; p != nil {
		n += cap(p.buf) + 4*len(p.dir)
	}
	return n
}

// AppendDecompressed decodes the stream in src and appends the output to dst.
// It reads the size of every block first and grows dst once to hold all of them,
// then decodes the blocks concurrently straight into dst, by up to concurrent goroutines.
// Blocks keep the dictionaries of their streams until they are decoded: where those of the blocks read would take
// more than 64 MiB, these blocks are decoded before it reads on, and dst grows again for the blocks after them.
// If concurrent <= 0, min(runtime.NumCPU, runtime.GOMAXPROCS, 8) is used.
// If the output would be larger than max bytes, ErrTooLarge is returned; a negative max means no limit.
// On error, dst holds every block before the one that failed.
// src must not overlap dst, including its spare capacity: no byte of src may be in dst[:cap(dst)].
func AppendDecompressed(dst, src []byte, max int64, concurrent int, opts ...ReaderOption) ([]byte, error) {
	st, _ := appendStates.Get().(*appendState)
	if st == nil {
		st = new(appendState)
	}
	defer func() {
		clear(st.blocks)
		st.r = Reader{}
		if cap(st.blocks) <= 4096 {
			st.blocks = st.blocks[:0]
			appendStates.Put(st)
		}
	}()
	src0 := memSource{b: src}
	r := &st.r
	r.setup(&src0, opts)
	if r.err != nil {
		return dst, r.err
	}
	// The most output dst can take: max, and what a slice can hold.
	limit := int64(math.MaxInt - len(dst))
	if max >= 0 && max < limit {
		limit = max
	}
	start, total := len(dst), 0
	// decode decodes the blocks read since the last call, whose dictionaries take held bytes,
	// after the output of the blocks before them. On an error, dst ends before the block that failed.
	decode := func(held int) error {
		if appendBatchHook != nil {
			appendBatchHook(held)
		}
		dst = slices.Grow(dst, start+total-len(dst))[:start+total]
		out := dst[start:]
		blocks := st.blocks

		var next atomic.Int64
		var failed atomic.Int64
		failed.Store(math.MaxInt64)
		work := func() {
			var db decBuf
			for {
				i := next.Add(1) - 1
				if i >= int64(len(blocks)) || i > failed.Load() {
					return
				}
				b := &blocks[i]
				if b.err = b.decode(out[b.off:b.off+b.n:b.off+b.n], r.ignoreCRC, &db); b.err != nil {
					for f := failed.Load(); i < f && !failed.CompareAndSwap(f, i); f = failed.Load() {
					}
				}
			}
		}
		if workers := min(defaultConcurrency(concurrent), len(blocks)); workers > 1 {
			var wg sync.WaitGroup
			for range workers - 1 {
				wg.Go(work)
			}
			work()
			wg.Wait()
		} else {
			work()
		}
		if f := failed.Load(); f != math.MaxInt64 {
			dst = dst[:start+blocks[f].off]
			return blocks[f].err
		}
		clear(blocks)
		st.blocks = blocks[:0]
		return nil
	}
	var walkErr error
	// dicts has the dictionaries of the blocks read since the last decode, which take held bytes.
	var dicts map[*Dict]bool
	held := 0
	for {
		var b concBlock
		if !r.nextBlock(&b, nil, nil) {
			walkErr = r.err
			break
		}
		if int64(total)+int64(b.n) > limit {
			walkErr = ErrTooLarge
			break
		}
		if d := b.d; d != nil && !dicts[d] {
			// Many streams with dictionaries of their own would hold all of them until the blocks decode.
			n := dictHeld(d)
			if held+n > keepBufMax && len(st.blocks) > 0 {
				if err := decode(held); err != nil {
					return dst, err
				}
				clear(dicts)
				held = 0
			}
			if dicts == nil {
				dicts = make(map[*Dict]bool)
			}
			dicts[d], held = true, held+n
		}
		b.off = total
		total += b.n
		st.blocks = append(st.blocks, b)
	}
	if err := decode(held); err != nil {
		return dst, err
	}
	return dst, walkErr
}

// AppendTo decodes the rest of the stream and appends it to dst.
// The blocks are decoded concurrently straight into dst, by up to concurrent goroutines,
// and uncompressed blocks are read into dst directly. dst grows as needed; when it has room for the whole
// output, no data is copied after decoding.
// If concurrent <= 0, min(runtime.NumCPU, runtime.GOMAXPROCS, 8) is used.
// If the output would be larger than max bytes, ErrTooLarge is returned; a negative max means no limit.
// On error, dst holds every block before the one that failed.
// AppendTo should not be combined with reading, seeking or other operations.
func (r *Reader) AppendTo(dst []byte, max int64, concurrent int) ([]byte, error) {
	if r.err != nil && r.err != io.EOF {
		return dst, r.err
	}
	if r.i < r.j {
		return dst, errors.New("AppendTo called after Read")
	}
	r.blockStart += int64(r.j)
	r.i, r.j = 0, 0
	concurrent = defaultConcurrency(concurrent)

	type job struct {
		b       concBlock
		out, in []byte
		seq     int
	}
	jobs := make(chan job, concurrent)
	free := make(chan []byte, concurrent+1)
	for i := range concurrent + 1 {
		var b []byte
		if i < len(r.dcIn) {
			b = r.dcIn[i]
		}
		free <- b
	}
	var (
		pending sync.WaitGroup
		wg      sync.WaitGroup
		mu      sync.Mutex
		failed  atomic.Bool
		failSeq = math.MaxInt
		failOff int
		failErr error
	)
	// The buffers of SIMD blocks with a dictionary, one per goroutine, are the output buffers of DecodeConcurrent.
	dbs := make([]decBuf, concurrent)
	for i := range min(concurrent, len(r.dcOut)) {
		dbs[i].b = r.dcOut[i]
	}
	for i := range concurrent {
		db := &dbs[i]
		wg.Go(func() {
			for j := range jobs {
				err := j.b.decode(j.out, r.ignoreCRC, db)
				if j.in != nil {
					free <- j.in
				}
				if err != nil {
					mu.Lock()
					if j.seq < failSeq {
						failSeq, failOff, failErr = j.seq, j.b.off, err
					}
					mu.Unlock()
					failed.Store(true)
				}
				pending.Done()
			}
		})
	}

	start, off := len(dst), 0
	limit := int64(math.MaxInt - start)
	if max >= 0 && max < limit {
		limit = max
	}
	tooLarge := func(n int) bool { return int64(off)+int64(n) > limit }
	var cur []byte
	room := func(n int) {
		if start+off+n > cap(dst) {
			// Blocks being decoded write to dst, so wait for them before moving it.
			pending.Wait()
			dst = slices.Grow(dst[:start+off], n)
		}
	}
	in := func(n, hint int) []byte {
		cur = <-free
		if cap(cur) < n {
			// After an index jump a chunk can exceed the hint.
			if hint < n {
				hint = n
			}
			cur = make([]byte, n, hint)
		}
		return cur[:n]
	}
	stored := func(n, _ int) []byte {
		if tooLarge(n) {
			// Nothing is read; the loop below stops at this block.
			return nil
		}
		room(n)
		return dst[start+off : start+off+n : start+off+n]
	}
	var readErr error
	for seq := 0; !failed.Load(); seq++ {
		var b concBlock
		cur = nil
		ok := r.nextBlock(&b, in, stored)
		if ok && tooLarge(b.n) {
			ok, r.err = false, ErrTooLarge
		}
		if !ok {
			if cur != nil {
				free <- cur
			}
			readErr = r.err
			break
		}
		room(b.n)
		b.off = off
		out := dst[start+off : start+off+b.n : start+off+b.n]
		off += b.n
		pending.Add(1)
		jobs <- job{b: b, out: out, in: cur, seq: seq}
	}
	close(jobs)
	wg.Wait()
	ins := make([][]byte, 0, len(free))
	for len(free) > 0 {
		if b := <-free; b != nil {
			ins = append(ins, b)
		}
	}
	outs := make([][]byte, 0, concurrent+len(r.dcOut))
	for _, db := range dbs {
		if db.b != nil {
			outs = append(outs, db.b)
		}
	}
	outs = append(outs, r.dcOut[min(concurrent, len(r.dcOut)):]...)
	r.dcIn, r.dcOut = keepBufs(ins, outs)
	if failSeq != math.MaxInt {
		// The blocks after the failed one have been read, so a later call must not go on after them.
		r.err = failErr
		return dst[:start+failOff], failErr
	}
	return dst[:start+off], readErr
}
