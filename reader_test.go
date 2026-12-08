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
	"math/rand"
	"runtime"
	"slices"
	"testing"
	"time"

	"github.com/klauspost/compress/s2"
)

// crcTestChunk constructs a compressed chunk with the checksum coverage selected by kind.
func crcTestChunk(t *testing.T, data []byte, kind byte) []byte {
	t.Helper()
	encoded, err := Encode(nil, data, LevelFastest)
	if err != nil || len(encoded) == 0 || encoded[0] != 0 {
		t.Fatalf("expected compressed MinLZ block: %v", err)
	}
	block := encoded[1:]
	_, hdrLen, err := decodedLen(block)
	if err != nil {
		t.Fatal(err)
	}
	checksum := crc(data)
	if kind == chunkTypeMinLZCompressedDataCompCRC {
		checksum = crc(block[hdrLen:])
	}
	payload := make([]byte, checksumSize+len(block))
	binary.LittleEndian.PutUint32(payload, checksum)
	copy(payload[checksumSize:], block)
	return payload
}

// TestDeferredBlockCRC checks CRC validation and ignore options in both deferred decoders.
func TestDeferredBlockCRC(t *testing.T) {
	for _, size := range []int{64, 16 << 10, 256 << 10} {
		data := bytes.Repeat([]byte("overlap and checksum\n"), size/21+1)[:size]
		for _, kind := range []byte{chunkTypeMinLZCompressedData, chunkTypeMinLZCompressedDataCompCRC} {
			for _, corrupt := range []bool{false, true} {
				for _, ignore := range []bool{false, true} {
					t.Run(fmt.Sprintf("size%d/chunk%02x/corrupt%v/ignore%v", size, kind, corrupt, ignore), func(t *testing.T) {
						payload := crcTestChunk(t, data, kind)
						if corrupt {
							payload[0] ^= 1
						}
						t.Run("lazy", func(t *testing.T) {
							lb := lazyBlock{chunkData: payload, chunkType: kind, decompLen: len(data), ignoreCRC: ignore}
							got := lb.decode()
							if corrupt && !ignore {
								if got != nil {
									t.Fatal("invalid CRC accepted")
								}
							} else if !bytes.Equal(got, data) {
								t.Fatalf("decoded %d bytes, want %d", len(got), len(data))
							}
						})
						t.Run("pending", func(t *testing.T) {
							s := BlockSearcher{maxBlock: MaxBlockSize, ignoreCRC: ignore}
							p := pendingBlock{lazy: lazyBlock{chunkData: payload, chunkType: kind, decompLen: len(data)}}
							got, err := s.decodePending(&p)
							if corrupt && !ignore {
								if !errors.Is(err, ErrCRC) {
									t.Fatalf("invalid CRC: got %v", err)
								}
							} else if err != nil || !bytes.Equal(got, data) {
								t.Fatalf("decode: %v; decoded %d bytes", err, len(got))
							}
						})
					})
				}
			}
		}
	}
}

// TestDeferredBlockCRCRejectsSizeHeaderChecksum rejects CRCs that include the size header.
func TestDeferredBlockCRCRejectsSizeHeaderChecksum(t *testing.T) {
	data := bytes.Repeat([]byte("compressed CRC excludes the size header\n"), 500)
	payload := crcTestChunk(t, data, chunkTypeMinLZCompressedDataCompCRC)
	binary.LittleEndian.PutUint32(payload, crc(payload[checksumSize:]))
	lb := lazyBlock{chunkData: payload, chunkType: chunkTypeMinLZCompressedDataCompCRC, decompLen: len(data)}
	if lb.decode() != nil {
		t.Fatal("CRC covering the size header accepted")
	}
	s := BlockSearcher{maxBlock: MaxBlockSize}
	p := pendingBlock{lazy: lb}
	if _, err := s.decodePending(&p); !errors.Is(err, ErrCRC) {
		t.Fatalf("CRC covering the size header: got %v", err)
	}
}

// TestDeferredBlockCRCIgnoreRejectsMalformed checks that ignoring CRCs still rejects invalid blocks.
func TestDeferredBlockCRCIgnoreRejectsMalformed(t *testing.T) {
	for _, payload := range [][]byte{nil, {0, 0, 0, 0, 0x80}} {
		lb := lazyBlock{chunkData: payload, chunkType: chunkTypeMinLZCompressedDataCompCRC, decompLen: 32, ignoreCRC: true}
		if lb.decode() != nil {
			t.Fatal("malformed block accepted with CRC disabled")
		}
		s := BlockSearcher{maxBlock: MaxBlockSize, ignoreCRC: true}
		p := pendingBlock{lazy: lb}
		if _, err := s.decodePending(&p); err == nil {
			t.Fatal("malformed pending block accepted with CRC disabled")
		}
	}
}

// The Writer emits 0x02. Rewrite only its checksum and chunk type to create
// equivalent 0x03 streams; chunk lengths and search tables stay unchanged.
// crcTestCompressedStream converts compressed chunks to compressed-data CRCs.
func crcTestCompressedStream(t *testing.T, stream []byte) ([]byte, []int) {
	t.Helper()
	converted := append([]byte(nil), stream...)
	var checksums []int
	for off := 0; off < len(converted); {
		if off+4 > len(converted) {
			t.Fatal("truncated stream header")
		}
		size := int(converted[off+1]) | int(converted[off+2])<<8 | int(converted[off+3])<<16
		end := off + 4 + size
		if end > len(converted) {
			t.Fatal("truncated chunk")
		}
		if converted[off] == chunkTypeMinLZCompressedData {
			payload := converted[off+4 : end]
			_, hdrLen, err := decodedLen(payload[checksumSize:])
			if err != nil {
				t.Fatal(err)
			}
			binary.LittleEndian.PutUint32(payload, crc(payload[checksumSize+hdrLen:]))
			converted[off] = chunkTypeMinLZCompressedDataCompCRC
			checksums = append(checksums, off+4)
		}
		off = end
	}
	if len(checksums) == 0 {
		t.Fatal("fixture has no compressed chunks")
	}
	return converted, checksums
}

// TestConcurrentChunkCRC checks ordered decoding, CRC rejection, and input-buffer reuse.
func TestConcurrentChunkCRC(t *testing.T) {
	const blockSize = 256 << 10
	blocks, attempts := 96, 3
	if testing.Short() {
		blocks, attempts = 12, 1
	}
	input := make([]byte, blocks*blockSize)
	rng := rand.New(rand.NewSource(82))
	for block := 0; block < blocks; block++ {
		b := input[block*blockSize : (block+1)*blockSize]
		for i := range b {
			b[i] = byte(block)
		}
		if block%2 != 0 {
			for i := range blockSize / 2 {
				b[i] = byte(i%64 + block)
			}
			if _, err := rng.Read(b[blockSize/2:]); err != nil {
				t.Fatal(err)
			}
		}
	}
	var stream bytes.Buffer
	w := NewWriter(&stream, WriterBlockSize(blockSize), WriterConcurrency(1), WriterLevel(LevelFastest))
	if _, err := w.Write(input); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	compStream, checksums := crcTestCompressedStream(t, stream.Bytes())
	if len(checksums) != blocks {
		t.Fatalf("compressed blocks: got %d, want %d", len(checksums), blocks)
	}
	for _, kind := range []byte{chunkTypeMinLZCompressedData, chunkTypeMinLZCompressedDataCompCRC} {
		valid := stream.Bytes()
		if kind == chunkTypeMinLZCompressedDataCompCRC {
			valid = compStream
		}
		got, err := io.ReadAll(NewReader(bytes.NewReader(valid)))
		if err != nil || !bytes.Equal(got, input) {
			t.Fatalf("chunk%02x sequential control: %v", kind, err)
		}
		for _, concurrent := range []int{1, 2, 4} {
			for _, mode := range []string{"valid", "corrupt-first", "corrupt-last", "ignore-corrupt"} {
				t.Run(fmt.Sprintf("chunk%02x/cpu%d/%s", kind, concurrent, mode), func(t *testing.T) {
					encoded := append([]byte(nil), valid...)
					var options []ReaderOption
					if mode != "valid" {
						idx := 0
						if mode == "corrupt-last" {
							idx = len(checksums) - 1
						}
						encoded[checksums[idx]] ^= 1
					}
					if mode == "ignore-corrupt" {
						options = append(options, ReaderIgnoreCRC())
					}
					for attempt := 0; attempt < attempts; attempt++ {
						var out bytes.Buffer
						n, err := NewReader(bytes.NewReader(encoded), options...).DecodeConcurrent(&out, concurrent)
						if mode == "corrupt-first" || mode == "corrupt-last" {
							if !errors.Is(err, ErrCRC) {
								t.Fatalf("invalid checksum: got %v", err)
							}
							continue
						}
						if err != nil || n != int64(len(input)) || !bytes.Equal(out.Bytes(), input) {
							t.Fatalf("attempt %d: %v, bytes %d/%d", attempt, err, n, len(input))
						}
					}
				})
			}
		}
	}
}

// TestSearchCompressedCRCStraddle forces a boundary match through decodePending.
// The common first prefix window is present in the first table, while later
// windows occur only in the next block and keep the first block deferred.
func TestSearchCompressedCRCStraddle(t *testing.T) {
	const bs = minBlockSize
	const split = len(" brown")
	pattern := []byte(" brown fox zqxjvkmarker9")
	filler := bytes.Repeat([]byte("the quick brown fox jumps over\n"), bs/31+2)
	first := bytes.Clone(filler[:bs])
	copy(first[bs-split:], pattern[:split])
	second := bytes.Clone(filler[:bs])
	copy(second, pattern[split:])
	var stream bytes.Buffer
	cfg := NewSearchTableConfig().WithMatchLen(6).WithBytePrefix(' ')
	w := NewWriter(&stream, WriterSearchTable(cfg), WriterBlockSize(bs), WriterConcurrency(1))
	for _, data := range [][]byte{first, second} {
		if _, err := w.Write(data); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	converted, _ := crcTestCompressedStream(t, stream.Bytes())
	for _, encoded := range [][]byte{stream.Bytes(), converted} {
		var offsets []int64
		searcher := NewBlockSearcher(bytes.NewReader(encoded), BlockSearchCollectStats())
		err := searcher.Search(pattern, func(r SearchResult) error {
			offsets = append(offsets, r.StreamOffset)
			joined := append(bytes.Clone(r.PrevBlock()), r.Blocks[1]...)
			if !bytes.Contains(joined, pattern) {
				t.Fatal("match context does not contain the pattern")
			}
			return nil
		})
		if err != nil || len(offsets) != 1 || offsets[0] != int64(bs-split) {
			t.Fatalf("search: %v; offsets %v, want [%d]", err, offsets, bs-split)
		}
		stats := searcher.Stats()
		if stats.BlocksDeferred == 0 || stats.BlocksDeferredSkipped != 0 {
			t.Fatalf("fixture must decode a deferred block: %+v", stats)
		}
	}
}

// TestSearchCompressedCRCLazyPrevious verifies CRCs when a skipped block is loaded on demand.
func TestSearchCompressedCRCLazyPrevious(t *testing.T) {
	bs := minBlockSize
	first := bytes.Repeat([]byte("x"), bs)
	second := bytes.Repeat([]byte("y"), bs)
	pattern := []byte(" zqxjvkmarker9")
	copy(second[bs/2:], pattern)
	var stream bytes.Buffer
	cfg := NewSearchTableConfig().WithMatchLen(6).WithBytePrefix(' ')
	w := NewWriter(&stream, WriterSearchTable(cfg), WriterBlockSize(bs), WriterConcurrency(1))
	for _, data := range [][]byte{first, second} {
		if _, err := w.Write(data); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	converted, _ := crcTestCompressedStream(t, stream.Bytes())
	for _, encoded := range [][]byte{stream.Bytes(), converted} {
		found := 0
		err := NewBlockSearcher(bytes.NewReader(encoded)).Search(pattern, func(r SearchResult) error {
			found++
			if r.prevLazy == nil {
				t.Fatal("fixture did not retain a lazy previous block")
			}
			if !bytes.Equal(r.PrevBlock(), first) {
				t.Fatal("previous block context was lost")
			}
			if r.StreamOffset != int64(bs+bs/2) {
				t.Fatalf("match offset: got %d", r.StreamOffset)
			}
			return nil
		})
		if err != nil || found != 1 {
			t.Fatalf("search: %v; matches %d", err, found)
		}
	}
}

// TestReaderSkipCRC checks that chunk data kept after Skip is CRC-checked like Read.
func TestReaderSkipCRC(t *testing.T) {
	random := make([]byte, 16<<10)
	rand.New(rand.NewSource(0)).Read(random)
	text := bytes.Repeat([]byte("compressible text "), 1<<10)
	for _, legacy := range []bool{false, true} {
		for _, data := range [][]byte{random, text} {
			var buf bytes.Buffer
			var w io.WriteCloser = NewWriter(&buf, WriterBlockSize(4<<10), WriterConcurrency(1), WriterAddIndex(true))
			if legacy {
				w = s2.NewWriter(&buf, s2.WriterBlockSize(4<<10), s2.WriterConcurrency(1))
			}
			if _, err := w.Write(data); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			b := buf.Bytes()
			// Find the second data chunk, which holds offset 4096.
			chunk, seen := 0, 0
			for ; ; chunk += chunkHeaderSize + (int(b[chunk+1]) | int(b[chunk+2])<<8 | int(b[chunk+3])<<16) {
				if b[chunk] <= chunkTypeMinLZCompressedDataCompCRC {
					if seen++; seen == 2 {
						break
					}
				}
			}
			typ := b[chunk]
			b[chunk+chunkHeaderSize] ^= 1

			r := NewReader(bytes.NewReader(b), ReaderFallback(true))
			if err := r.Skip(4096 + 100); err != ErrCRC {
				t.Errorf("chunk %#x: Skip: want %v, got %v", typ, ErrCRC, err)
			}

			r = NewReader(bytes.NewReader(b), ReaderFallback(true), ReaderIgnoreCRC())
			if err := r.Skip(4096 + 100); err != nil {
				t.Errorf("chunk %#x: Skip with ReaderIgnoreCRC: %v", typ, err)
			}
			got, err := io.ReadAll(r)
			if err != nil {
				t.Errorf("chunk %#x: Read with ReaderIgnoreCRC: %v", typ, err)
			}
			if !bytes.Equal(got, data[4096+100:]) {
				t.Errorf("chunk %#x: Read with ReaderIgnoreCRC: wrong data", typ)
			}

			if legacy {
				continue
			}
			// Skipping to the exact end of the corrupted chunk must not leave
			// it in the buffer for a later seek back into it.
			rs, err := NewReader(bytes.NewReader(b)).ReadSeeker(nil)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := rs.Seek(8192, io.SeekStart); err != nil {
				t.Fatal(err)
			}
			if _, err := rs.ReadAt(make([]byte, 100), 4096); err != ErrCRC {
				t.Errorf("chunk %#x: ReadAt after Seek: want %v, got %v", typ, ErrCRC, err)
			}
		}
	}
}

// TestDecodeConcurrentErrorPrefix checks that DecodeConcurrent and WriteTo write exactly the blocks before a failed one.
func TestDecodeConcurrentErrorPrefix(t *testing.T) {
	const blockSize, blocks, bad = 64 << 10, 16, 2
	text := seekTestData(blocks*blockSize, 1)
	random := make([]byte, blocks*blockSize)
	rand.New(rand.NewSource(1)).Read(random)
	for _, tc := range []struct {
		data  []byte
		level int
		typ   byte
	}{
		{random, LevelBalanced, chunkTypeUncompressedData},
		{text, LevelBalanced, chunkTypeMinLZCompressedData},
		{text, LevelBalancedSIMD, chunkTypeMinLZSIMD},
	} {
		var buf bytes.Buffer
		w := NewWriter(&buf, WriterLevel(tc.level), WriterBlockSize(blockSize), WriterConcurrency(1))
		if _, err := w.Write(tc.data); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		stream := buf.Bytes()
		var chunks []int
		for off := 0; off < len(stream); off += chunkHeaderSize + (int(stream[off+1]) | int(stream[off+2])<<8 | int(stream[off+3])<<16) {
			if stream[off] == tc.typ {
				chunks = append(chunks, off)
			}
		}
		if len(chunks) != blocks {
			t.Fatalf("chunk%02x: got %d chunks, want %d", tc.typ, len(chunks), blocks)
		}
		crcErr := bytes.Clone(stream)
		crcErr[chunks[bad]+chunkHeaderSize] ^= 1
		for name, c := range map[string]struct {
			stream []byte
			err    error
		}{
			"checksum":  {crcErr, ErrCRC},
			"truncated": {stream[:chunks[bad]+chunkHeaderSize+10], ErrCorrupt},
		} {
			// Concurrency 0 is WriteTo.
			for _, concurrent := range []int{0, 2, 4} {
				t.Run(fmt.Sprintf("chunk%02x/%s/cpu%d", tc.typ, name, concurrent), func(t *testing.T) {
					var out bytes.Buffer
					r := NewReader(bytes.NewReader(c.stream))
					var n int64
					var err error
					if concurrent == 0 {
						n, err = io.Copy(&out, r)
					} else {
						n, err = r.DecodeConcurrent(&out, concurrent)
					}
					if !errors.Is(err, c.err) {
						t.Fatalf("got error %v, want %v", err, c.err)
					}
					if n != int64(out.Len()) || !bytes.Equal(out.Bytes(), tc.data[:bad*blockSize]) {
						t.Fatalf("wrote %d (%d) bytes, want the %d bytes before the failed block", out.Len(), n, bad*blockSize)
					}
				})
			}
		}
	}
}

// TestReaderOversizedUncompressedChunk checks that Read and Skip report an uncompressed chunk
// larger than the block size allows as corrupt, including after reusing a Reader whose decoded
// buffer was sized for a larger-block stream.
func TestReaderOversizedUncompressedChunk(t *testing.T) {
	n := MaxEncodedLen(64<<10) + checksumSize + 1
	stream := append([]byte(magicChunk), 16-10, chunkTypeUncompressedData, byte(n), byte(n>>8), byte(n>>16))
	stream = append(stream, make([]byte, n)...)
	if _, err := io.ReadAll(NewReader(bytes.NewReader(stream))); !errors.Is(err, ErrCorrupt) {
		t.Errorf("Read: got %v, want %v", err, ErrCorrupt)
	}
	if err := NewReader(bytes.NewReader(stream)).Skip(1); !errors.Is(err, ErrCorrupt) {
		t.Errorf("Skip: got %v, want %v", err, ErrCorrupt)
	}

	// Prime r.decoded on a 64 KiB-block stream (> 4 KiB decoded block), then reset to a
	// 4 KiB-block stream with a (4 KiB + 1)-byte uncompressed chunk.
	var large bytes.Buffer
	w := NewWriter(&large, WriterBlockSize(64<<10), WriterConcurrency(1))
	if _, err := w.Write(bytes.Repeat([]byte("a"), 8<<10)); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	r := NewReader(bytes.NewReader(large.Bytes()))
	if _, err := io.ReadAll(r); err != nil {
		t.Fatal(err)
	}
	n2 := 4<<10 + 1
	chunkLen := n2 + checksumSize
	oversized := append([]byte(magicChunk), 12-10, chunkTypeUncompressedData, byte(chunkLen), byte(chunkLen>>8), byte(chunkLen>>16))
	oversized = append(oversized, make([]byte, chunkLen)...)
	r.Reset(bytes.NewReader(oversized))
	if err := r.Skip(int64(n2)); !errors.Is(err, ErrCorrupt) {
		t.Errorf("Skip after larger stream: got %v, want %v", err, ErrCorrupt)
	}
}

// TestReaderDecodedBufferReuse checks that Reader reuses its decoded buffer across Reset and
// concatenated streams.
func TestReaderDecodedBufferReuse(t *testing.T) {
	small := bytes.Repeat([]byte("reused decoded buffer "), 400)
	var buf bytes.Buffer
	w := NewWriter(&buf, WriterBlockSize(64<<10), WriterConcurrency(1))
	if _, err := w.Write(small); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	stream := buf.Bytes()
	concat, want := slices.Concat(stream, stream), slices.Concat(small, small)
	dst := make([]byte, len(want))

	r := NewReader(nil)
	br := bytes.NewReader(nil)
	readStream := func(in, expected []byte) {
		br.Reset(in)
		r.Reset(br)
		if _, err := io.ReadFull(r, dst[:len(expected)]); err != nil {
			t.Fatal(err)
		}
		if n, err := r.Read(dst[:1]); n != 0 || err != io.EOF {
			t.Fatalf("trailing Read: %d, %v", n, err)
		}
		if !bytes.Equal(dst[:len(expected)], expected) {
			t.Fatal("decoded mismatch")
		}
	}
	readStream(stream, small)
	if allocs := testing.AllocsPerRun(5, func() { readStream(concat, want) }); allocs != 0 {
		t.Fatalf("Reset + Read allocated %.1f times/run, want 0", allocs)
	}
}

// TestReaderReadWholeBlocks checks that Read decodes a block straight into p when p holds
// all of it, for compressed, SIMD and uncompressed chunks, mixed with reads that don't
// hold a block, and that seeks back into such a block still find its bytes.
func TestReaderReadWholeBlocks(t *testing.T) {
	const bs = 16 << 10
	const blocks = 12
	rng := rand.New(rand.NewSource(1))
	input := make([]byte, blocks*bs+1000)
	for i := range input {
		input[i] = byte(i / 97 % 13)
	}
	// Every third block is random, so it is stored as an uncompressed chunk.
	for b := 0; b < blocks; b += 3 {
		rng.Read(input[b*bs : (b+1)*bs])
	}
	for _, level := range []int{LevelFastest, LevelBalanced, LevelSuperFastSIMD, LevelBalancedSIMD} {
		var stream bytes.Buffer
		w := NewWriter(&stream, WriterBlockSize(bs), WriterConcurrency(1), WriterLevel(level), WriterAddIndex(true))
		if _, err := w.Write(input); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		tests := []struct {
			name   string
			sizes  []int
			direct int // reads decoded straight into p
		}{
			{"block", []int{bs}, blocks},
			{"larger", []int{3 * bs}, blocks},
			{"smaller", []int{bs - 1}, 0},
			{"mixed", []int{bs, 100, 3 * bs, bs - 1, 7, bs + 1}, 4},
		}
		for _, tc := range tests {
			t.Run(fmt.Sprintf("level-%d/%s", level, tc.name), func(t *testing.T) {
				r := NewReader(bytes.NewReader(stream.Bytes()))
				var got []byte
				direct := 0
				for i := 0; ; i++ {
					p := make([]byte, tc.sizes[i%len(tc.sizes)])
					pending := r.i < r.j
					n, err := r.Read(p)
					got = append(got, p[:n]...)
					if n == bs && !pending && r.j == 0 {
						direct++
					}
					if err == io.EOF {
						break
					}
					if err != nil {
						t.Fatal(err)
					}
				}
				if !bytes.Equal(got, input) {
					t.Fatalf("got %d bytes, want %d, or different", len(got), len(input))
				}
				if direct < tc.direct {
					t.Errorf("%d reads decoded into p, want at least %d", direct, tc.direct)
				}
			})
		}
		t.Run(fmt.Sprintf("level-%d/seek", level), func(t *testing.T) {
			rs, err := NewReader(bytes.NewReader(stream.Bytes())).ReadSeeker(nil)
			if err != nil {
				t.Fatal(err)
			}
			p := make([]byte, 2*bs)
			tmp := make([]byte, 20)
			for b := range blocks {
				n, err := rs.Read(p)
				if err != nil || n != bs || !bytes.Equal(p[:n], input[b*bs:(b+1)*bs]) {
					t.Fatalf("block %d: read %d, %v", b, n, err)
				}
				if rs.j != 0 {
					t.Fatalf("block %d: decoded into r.decoded, want into p", b)
				}
				// Seek back into the block that went into p and read up to its end.
				pos, err := rs.Seek(-20, io.SeekCurrent)
				if want := int64((b+1)*bs - 20); err != nil || pos != want {
					t.Fatalf("block %d: seek to %d, %v; want %d", b, pos, err, want)
				}
				if _, err := io.ReadFull(rs, tmp); err != nil || !bytes.Equal(tmp, input[pos:pos+20]) {
					t.Fatalf("block %d: read after seek: %v", b, err)
				}
			}
		})
	}
}

// TestReaderDecodeConcurrentAfterRead checks that DecodeConcurrent carries on after Read has
// returned every byte of the blocks it decoded, whether they went into p or into r.decoded,
// and fails while r.decoded holds unread bytes.
func TestReaderDecodeConcurrentAfterRead(t *testing.T) {
	const bs = 16 << 10
	input := make([]byte, 5*bs)
	for i := range input {
		input[i] = byte(i / 97 % 13)
	}
	var stream bytes.Buffer
	w := NewWriter(&stream, WriterBlockSize(bs), WriterConcurrency(1))
	if _, err := w.Write(input); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name    string
		sizes   []int
		wantErr bool
	}{
		{"none", nil, false},
		{"into p", []int{bs}, false},
		{"r.decoded to block end", []int{bs / 2, bs / 2}, false},
		{"into p then r.decoded to block end", []int{2 * bs, bs - 1, 1}, false},
		{"unread bytes in r.decoded", []int{bs - 1}, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := NewReader(bytes.NewReader(stream.Bytes()))
			var got bytes.Buffer
			for _, size := range tc.sizes {
				p := make([]byte, size)
				n, err := r.Read(p)
				if err != nil || n != min(size, bs) {
					t.Fatalf("read %d into %d: %v", n, size, err)
				}
				got.Write(p[:n])
			}
			_, err := r.DecodeConcurrent(&got, 2)
			if tc.wantErr {
				if err == nil {
					t.Fatal("DecodeConcurrent succeeded, want an error")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got.Bytes(), input) {
				t.Fatalf("got %d bytes, want %d, or different", got.Len(), len(input))
			}
		})
	}
}

// TestAppendDecompressed checks AppendDecompressed and AppendTo against Read on valid, concatenated, legacy and
// damaged streams: they must fail or succeed together, and on error dst must hold what Read returned before its error.
func TestAppendDecompressed(t *testing.T) {
	text := seekTestData(300<<10, 1)
	random := make([]byte, 200<<10)
	rand.New(rand.NewSource(1)).Read(random)
	mixed := append(bytes.Clone(text[:100<<10]), random[:100<<10]...)
	encode := func(data []byte, opts ...WriterOption) []byte {
		var buf bytes.Buffer
		w := NewWriter(&buf, append([]WriterOption{WriterConcurrency(1)}, opts...)...)
		if _, err := w.Write(data); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		return buf.Bytes()
	}
	var s2buf bytes.Buffer
	s2w := s2.NewWriter(&s2buf, s2.WriterBlockSize(64<<10), s2.WriterConcurrency(1))
	s2w.Write(mixed)
	s2w.Close()
	streams := map[string][]byte{
		"empty":    encode(nil),
		"stored":   encode(random, WriterUncompressed(), WriterBlockSize(64<<10)),
		"balanced": encode(mixed, WriterLevel(LevelBalanced), WriterBlockSize(64<<10)),
		"simd":     encode(text, WriterLevel(LevelBalancedSIMD), WriterBlockSize(64<<10)),
		"fast4k":   encode(text[:50<<10], WriterLevel(LevelSuperFast), WriterBlockSize(4<<10)),
		"padded":   encode(text[:100<<10], WriterLevel(LevelFastest), WriterBlockSize(32<<10), WriterPadding(1<<10), WriterAddIndex(true)),
		"s2":       s2buf.Bytes(),
	}
	streams["concat"] = append(append(bytes.Clone(streams["simd"]), streams["empty"]...), streams["stored"]...)
	streams["s2+minlz"] = append(bytes.Clone(streams["s2"]), streams["balanced"]...)

	opts := []ReaderOption{ReaderFallback(true), ReaderMaxBlockSize(1 << 20)}
	prefix := []byte("prefix")
	// CI runs -short with -race on one CPU, where the full damage loop takes minutes.
	positions, cpus := 150, []int{0, 1, 3, 8}
	if testing.Short() {
		positions, cpus = 20, []int{1, 3}
	}
	check := func(t *testing.T, stream []byte) {
		want, wantErr := io.ReadAll(NewReader(bytes.NewReader(stream), opts...))
		want = append(bytes.Clone(prefix), want...)
		for _, c := range cpus {
			got, err := AppendDecompressed(bytes.Clone(prefix), stream, -1, c, opts...)
			if (err != nil) != (wantErr != nil) || !bytes.Equal(got, want) {
				t.Fatalf("AppendDecompressed cpu%d: %d bytes, err %v; Read %d bytes, err %v", c, len(got), err, len(want), wantErr)
			}
			// A small dst makes AppendTo grow it.
			got, err = NewReader(bytes.NewReader(stream), opts...).AppendTo(bytes.Clone(prefix), -1, c)
			if (err != nil) != (wantErr != nil) || !bytes.Equal(got, want) {
				t.Fatalf("AppendTo cpu%d: %d bytes, err %v; Read %d bytes, err %v", c, len(got), err, len(want), wantErr)
			}
		}
	}
	for name, stream := range streams {
		t.Run(name, func(t *testing.T) { check(t, stream) })
		t.Run(name+"/damaged", func(t *testing.T) {
			step := max(1, len(stream)/positions)
			for i := 0; i < len(stream); i += step {
				check(t, stream[:i])
				bad := bytes.Clone(stream)
				bad[i] ^= 0x41
				check(t, bad)
			}
		})
	}

	// max limits the output to the whole blocks that fit.
	stream, want := streams["balanced"], mixed
	for _, limit := range []int64{-1, 0, 1, 64<<10 - 1, 64 << 10, 64<<10 + 1, int64(len(want)) - 1, int64(len(want))} {
		wantN, wantErr := len(want), error(nil)
		if limit >= 0 && limit < int64(len(want)) {
			wantN, wantErr = int(limit)/(64<<10)*(64<<10), ErrTooLarge
		}
		got, err := AppendDecompressed(nil, stream, limit, 4)
		if err != wantErr || !bytes.Equal(got, want[:wantN]) {
			t.Errorf("AppendDecompressed max %d: %d bytes, err %v; want %d, %v", limit, len(got), err, wantN, wantErr)
		}
		r := NewReader(bytes.NewReader(stream))
		got, err = r.AppendTo(nil, limit, 4)
		if err != wantErr || !bytes.Equal(got, want[:wantN]) {
			t.Errorf("AppendTo max %d: %d bytes, err %v; want %d, %v", limit, len(got), err, wantN, wantErr)
		}
		// AppendTo reuses its buffers after Reset.
		r.Reset(bytes.NewReader(streams["simd"]))
		if got, err := r.AppendTo(nil, -1, 4); err != nil || !bytes.Equal(got, text) {
			t.Errorf("AppendTo after Reset: %d bytes, err %v", len(got), err)
		}
	}

	// Pooled state must not carry options to the next call.
	bad := bytes.Clone(streams["balanced"])
	bad[len(bad)/2] ^= 1
	if _, err := AppendDecompressed(nil, bad, -1, 2, ReaderIgnoreCRC()); err != nil && err != ErrCorrupt {
		t.Fatal(err)
	}
	if _, err := AppendDecompressed(nil, bad, -1, 2); err == nil {
		t.Error("damaged stream decoded without an error after a call with ReaderIgnoreCRC")
	}
}

// failWriter fails at its failAt-th non-empty write: with an error and nothing written, short (half written and no
// error), or partly (half written and an error). It records any write after that.
type failWriter struct {
	buf    bytes.Buffer
	calls  int
	failAt int
	mode   string
	after  bool
}

var errFailWriter = errors.New("failWriter")

func (w *failWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	w.calls++
	switch {
	case w.calls-1 > w.failAt:
		w.after = true
	case w.calls-1 == w.failAt && w.mode == "short":
		return w.buf.Write(p[:len(p)/2])
	case w.calls-1 == w.failAt && w.mode == "partial":
		n, _ := w.buf.Write(p[:len(p)/2])
		return n, errFailWriter
	case w.calls-1 == w.failAt:
		return 0, errFailWriter
	}
	return w.buf.Write(p)
}

// waitGoroutines waits up to a second for the goroutine count to drop to n.
func waitGoroutines(t *testing.T, n int) {
	t.Helper()
	for i := 0; runtime.NumGoroutine() > n; i++ {
		if i == 100 {
			t.Fatalf("%d goroutines left running, want %d", runtime.NumGoroutine(), n)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestDecodeConcurrentWriteError checks that a failed or short write ends DecodeConcurrent with its error, counting
// every byte written and with no write after it, at every block and with no goroutine left running.
func TestDecodeConcurrentWriteError(t *testing.T) {
	const blockSize, blocks = 64 << 10, 12
	data := seekTestData(blocks*blockSize, 1)
	var buf bytes.Buffer
	w := NewWriter(&buf, WriterBlockSize(blockSize), WriterConcurrency(1))
	w.Write(data)
	w.Close()
	stream := buf.Bytes()
	before := runtime.NumGoroutine()
	for _, concurrent := range []int{2, 16} {
		for fail := range blocks {
			for _, mode := range []string{"error", "short", "partial"} {
				fw := &failWriter{failAt: fail, mode: mode}
				n, err := NewReader(bytes.NewReader(stream)).DecodeConcurrent(fw, concurrent)
				want, wantErr := fail*blockSize, errFailWriter
				switch mode {
				case "short":
					want, wantErr = want+blockSize/2, io.ErrShortWrite
				case "partial":
					want += blockSize / 2
				}
				if err != wantErr || n != int64(want) || fw.after || !bytes.Equal(fw.buf.Bytes(), data[:want]) {
					t.Fatalf("cpu%d, fail at %d, %s: err %v, n %d, wrote %d, written after %v", concurrent, fail, mode, err, n, fw.buf.Len(), fw.after)
				}
			}
		}
	}
	waitGoroutines(t, before)
}

// TestDecodeConcurrentCallbackError checks that a callback error after some blocks ends DecodeConcurrent, AppendTo and
// AppendDecompressed with that error, after exactly the blocks before the chunk.
func TestDecodeConcurrentCallbackError(t *testing.T) {
	const blockSize, blocks, at = 64 << 10, 8, 3
	data := seekTestData(blocks*blockSize, 1)
	var buf bytes.Buffer
	w := NewWriter(&buf, WriterBlockSize(blockSize), WriterConcurrency(1))
	w.Write(data[:at*blockSize])
	w.Flush()
	w.AddUserChunk(MinUserSkippableChunk, []byte("chunk"))
	w.Write(data[at*blockSize:])
	w.Close()
	errCB := errors.New("callback")
	cb := ReaderUserChunkCB(MinUserSkippableChunk, func(io.Reader) error { return errCB })
	want := data[:at*blockSize]
	for _, concurrent := range []int{2, 16} {
		var out bytes.Buffer
		n, err := NewReader(bytes.NewReader(buf.Bytes()), cb).DecodeConcurrent(&out, concurrent)
		if err != errCB || n != int64(len(want)) || !bytes.Equal(out.Bytes(), want) {
			t.Errorf("DecodeConcurrent cpu%d: err %v, n %d, wrote %d", concurrent, err, n, out.Len())
		}
		got, err := NewReader(bytes.NewReader(buf.Bytes()), cb).AppendTo(nil, -1, concurrent)
		if err != errCB || !bytes.Equal(got, want) {
			t.Errorf("AppendTo cpu%d: err %v, %d bytes", concurrent, err, len(got))
		}
		got, err = AppendDecompressed(nil, buf.Bytes(), -1, concurrent, cb)
		if err != errCB || !bytes.Equal(got, want) {
			t.Errorf("AppendDecompressed cpu%d: err %v, %d bytes", concurrent, err, len(got))
		}
	}
}

// TestDecodeConcurrentAfterWholeBlock checks the position after Read has returned all of a block from its buffer and
// DecodeConcurrent or AppendTo the rest.
func TestDecodeConcurrentAfterWholeBlock(t *testing.T) {
	const blockSize, blocks = 64 << 10, 4
	data := seekTestData(blocks*blockSize, 1)
	var buf bytes.Buffer
	w := NewWriter(&buf, WriterBlockSize(blockSize), WriterConcurrency(1), WriterAddIndex(true))
	w.Write(data)
	w.Close()
	for _, op := range []struct {
		name string
		rest func(*Reader) (int64, error)
	}{
		{"DecodeConcurrent", func(r *Reader) (int64, error) { return r.DecodeConcurrent(io.Discard, 2) }},
		{"AppendTo", func(r *Reader) (int64, error) { b, err := r.AppendTo(nil, -1, 2); return int64(len(b)), err }},
	} {
		rs, err := NewReader(bytes.NewReader(buf.Bytes())).ReadSeeker(nil)
		if err != nil {
			t.Fatal(err)
		}
		// One byte first, so the block goes through the Reader's buffer.
		p := make([]byte, blockSize)
		if _, err := io.ReadFull(rs, p[:1]); err != nil {
			t.Fatal(err)
		}
		if _, err := io.ReadFull(rs, p[1:]); err != nil {
			t.Fatal(err)
		}
		if n, err := op.rest(rs.Reader); err != nil || n != int64(len(data)-blockSize) {
			t.Fatalf("%s: %d bytes, err %v", op.name, n, err)
		}
		if pos, err := rs.Seek(0, io.SeekCurrent); err != nil || pos != int64(len(data)) {
			t.Errorf("%s: position %d, err %v; want %d", op.name, pos, err, len(data))
		}
	}
}

// TestAppendToEarlyErrors checks errors AppendTo and AppendDecompressed must report without decoding: a bad option,
// a stored block over the limit (before its body is read), and an S2 block over the S2 framing limit.
func TestAppendToEarlyErrors(t *testing.T) {
	if _, err := NewReader(bytes.NewReader(nil), ReaderMaxBlockSize(-1)).AppendTo(nil, -1, 2); err == nil {
		t.Error("AppendTo: no error for an invalid option")
	}
	if _, err := AppendDecompressed(nil, nil, -1, 2, ReaderMaxBlockSize(-1)); err == nil {
		t.Error("AppendDecompressed: no error for an invalid option")
	}

	// A stored block cut after its checksum: the limit must stop it before the missing body is read.
	var buf bytes.Buffer
	w := NewWriter(&buf, WriterUncompressed(), WriterBlockSize(64<<10), WriterConcurrency(1))
	w.Write(make([]byte, 64<<10))
	w.Close()
	stored := buf.Bytes()
	cut := len(magicChunk) + 1 + chunkHeaderSize + checksumSize
	if stored[len(magicChunk)+1] != chunkTypeUncompressedData {
		t.Fatalf("chunk %#x, want an uncompressed chunk", stored[len(magicChunk)+1])
	}
	if _, err := NewReader(bytes.NewReader(stored[:cut])).AppendTo(nil, 0, 2); err != ErrTooLarge {
		t.Errorf("AppendTo of a stored block over the limit: %v, want ErrTooLarge", err)
	}

	// S2 frames hold blocks of at most 4 MiB, as Read enforces.
	data := make([]byte, maxS2BlockSize+1)
	block := s2.Encode(nil, data)
	chunk := []byte{chunkTypeLegacyCompressedData, 0, 0, 0}
	n := checksumSize + len(block)
	chunk[1], chunk[2], chunk[3] = byte(n), byte(n>>8), byte(n>>16)
	chunk = binary.LittleEndian.AppendUint32(chunk, crc(data))
	stream := append(append([]byte(magicChunkS2), chunk...), block...)
	if _, err := io.ReadAll(NewReader(bytes.NewReader(stream), ReaderFallback(true))); err != ErrCorrupt {
		t.Fatalf("Read: %v, want ErrCorrupt", err)
	}
	if _, err := NewReader(bytes.NewReader(stream), ReaderFallback(true)).AppendTo(nil, -1, 2); err != ErrCorrupt {
		t.Errorf("AppendTo: %v, want ErrCorrupt", err)
	}
	if _, err := AppendDecompressed(nil, stream, -1, 2, ReaderFallback(true)); err != ErrCorrupt {
		t.Errorf("AppendDecompressed: %v, want ErrCorrupt", err)
	}
}

// TestAppendToKeptBuffers checks that AppendTo keeps at most keepBufMax bytes of buffers, counting the output
// buffers DecodeConcurrent left on the Reader.
func TestAppendToKeptBuffers(t *testing.T) {
	var buf bytes.Buffer
	w := NewWriter(&buf, WriterBlockSize(1<<20), WriterConcurrency(1))
	w.Write(seekTestData(8<<20, 1))
	w.Close()
	r := NewReader(bytes.NewReader(buf.Bytes()))
	for range keepBufMax / (8 << 20) {
		r.dcOut = append(r.dcOut, make([]byte, 8<<20))
	}
	if _, err := r.AppendTo(nil, -1, 4); err != nil {
		t.Fatal(err)
	}
	kept := 0
	for _, b := range append(r.dcIn, r.dcOut...) {
		kept += cap(b)
	}
	if kept > keepBufMax || len(r.dcIn) == 0 && len(r.dcOut) == 0 {
		t.Errorf("kept %d bytes in %d+%d buffers, want at most %d", kept, len(r.dcIn), len(r.dcOut), keepBufMax)
	}
}
