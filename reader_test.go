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
	"github.com/minio/minlz/internal/reference"
	"github.com/zeebo/xxh3"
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

// TestDecodeConcurrentErrorPrefix checks that DecodeConcurrent, WriteTo and AppendTo return exactly the blocks before
// a failed one, and that the Reader keeps the error, so later calls don't skip the failed block.
func TestDecodeConcurrentErrorPrefix(t *testing.T) {
	const blockSize, blocks, bad = 64 << 10, 16, 2
	sticky := func(t *testing.T, r *Reader, want error) {
		if _, err := r.AppendTo(nil, -1, 4); !errors.Is(err, want) {
			t.Errorf("then AppendTo: got error %v, want %v", err, want)
		}
		if _, err := r.DecodeConcurrent(io.Discard, 4); !errors.Is(err, want) {
			t.Errorf("then DecodeConcurrent: got error %v, want %v", err, want)
		}
		if _, err := r.Read(make([]byte, 1)); !errors.Is(err, want) {
			t.Errorf("then Read: got error %v, want %v", err, want)
		}
	}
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
					sticky(t, r, c.err)
				})
			}
			t.Run(fmt.Sprintf("chunk%02x/%s/AppendTo", tc.typ, name), func(t *testing.T) {
				r := NewReader(bytes.NewReader(c.stream))
				got, err := r.AppendTo(nil, -1, 4)
				if !errors.Is(err, c.err) {
					t.Fatalf("got error %v, want %v", err, c.err)
				}
				if !bytes.Equal(got, tc.data[:bad*blockSize]) {
					t.Fatalf("got %d bytes, want the %d bytes before the failed block", len(got), bad*blockSize)
				}
				sticky(t, r, c.err)
			})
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

// TestReaderReadWholeBlocksDict checks that Read decodes MinLZ blocks that use the dictionary straight into p when
// p holds them, with the content in place, and SIMD blocks that use it after the content (see blockDst),
// and that seeks back into a block that went into p find its bytes.
func TestReaderReadWholeBlocksDict(t *testing.T) {
	const bs = 16 << 10
	input := make([]byte, 12*bs)
	for i := range input {
		input[i] = byte(i / 97 % 13)
	}
	d, err := NewDict(input[:4<<10], -1)
	if err != nil {
		t.Fatal(err)
	}
	n := bs - d.ContentSize()
	for _, level := range []int{LevelFastest, LevelBalanced, LevelSuperFastSIMD, LevelBalancedSIMD} {
		var stream bytes.Buffer
		w := NewWriter(&stream, WriterBlockSize(bs), WriterConcurrency(1), WriterLevel(level), WriterDict(d), WriterAddIndex(true))
		if _, err := w.Write(input); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		rs, err := NewReader(bytes.NewReader(stream.Bytes())).ReadSeeker(nil)
		if err != nil {
			t.Fatal(err)
		}
		p, tmp := make([]byte, bs), make([]byte, 20)
		var got []byte
		blocks, direct := 0, 0
		for {
			k, err := rs.Read(p)
			got = append(got, p[:k]...)
			if k == n {
				blocks++
				if rs.j == 0 {
					direct++
					pos, err := rs.Seek(-20, io.SeekCurrent)
					if err != nil || pos != int64(len(got)-20) {
						t.Fatalf("level %d: seek to %d, %v; want %d", level, pos, err, len(got)-20)
					}
					if _, err := io.ReadFull(rs, tmp); err != nil || !bytes.Equal(tmp, input[pos:pos+20]) {
						t.Fatalf("level %d: read after seek: %v", level, err)
					}
				}
			}
			if err == io.EOF {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
		}
		if !bytes.Equal(got, input) {
			t.Fatalf("level %d: got %d bytes, want %d, or different", level, len(got), len(input))
		}
		want := blocks
		if isSIMDLevel(level) {
			want = 0
		}
		if blocks < len(input)/n || direct != want {
			t.Errorf("level %d: %d of %d blocks decoded into p, want %d", level, direct, blocks, want)
		}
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

// testDictErr checks that Read, DecodeConcurrent, AppendTo, AppendDecompressed and Skip of stream fail with want, given opts,
// and IndexStream with wantIndex unless it is nil.
func testDictErr(t *testing.T, name string, stream []byte, want, wantIndex error, opts ...ReaderOption) {
	t.Helper()
	type readerOnly struct{ io.Reader }
	errs := map[string]error{}
	_, errs["Read"] = io.ReadAll(readerOnly{NewReader(bytes.NewReader(stream), opts...)})
	_, errs["DecodeConcurrent"] = NewReader(bytes.NewReader(stream), opts...).DecodeConcurrent(io.Discard, 2)
	_, errs["AppendTo"] = NewReader(bytes.NewReader(stream), opts...).AppendTo(nil, -1, 2)
	_, errs["AppendDecompressed"] = AppendDecompressed(nil, stream, -1, 2, opts...)
	// Skips don't decode the blocks they skip, but check the chunks.
	errs["Skip"] = NewReader(bytes.NewReader(stream), opts...).Skip(1 << 40)
	if wantIndex != nil {
		_, errs["IndexStream"] = IndexStream(bytes.NewReader(stream))
	}
	for r, err := range errs {
		w := want
		if r == "IndexStream" {
			w = wantIndex
		}
		if !errors.Is(err, w) {
			t.Errorf("%s, %s: got %v, want %v", name, r, err, w)
		}
	}
}

// testDictChunk returns a chunk of type typ with the payload check, then block without its indicator byte.
func testDictChunk(typ byte, check, block []byte) []byte {
	n := len(check) + len(block) - 1
	return slices.Concat([]byte{typ, byte(n), byte(n >> 8), byte(n >> 16)}, check, block[1:])
}

// testDictBlockChunk returns the chunk of block, the encoded form of src: 0x10 for SIMD blocks, else 0x02.
func testDictBlockChunk(src, block []byte) []byte {
	if v, _ := binary.Uvarint(block[1:]); v>>24 == simdBlockType || v>>24 == simdDictBlockType || v>>24 == simdPhraseBlockType {
		return testDictChunk(chunkTypeMinLZSIMD, binary.LittleEndian.AppendUint64(nil, xxh3.Hash(src)), block)
	}
	return testDictChunk(chunkTypeMinLZCompressedData, binary.LittleEndian.AppendUint32(nil, crc(src)), block)
}

// testEOF returns an EOF chunk with the size n.
func testEOF(n int) []byte {
	size := binary.AppendUvarint(nil, uint64(n))
	return append([]byte{chunkTypeEOF, byte(len(size)), 0, 0}, size...)
}

// TestReaderDicts checks how readers find the dictionaries of streams: embedded, or by ID from the application only,
// also when an earlier stream embeds the dictionary (SPEC_DICT.md 3.2).
func TestReaderDicts(t *testing.T) {
	var dicts []*Dict
	for i := range 7 {
		d, err := NewDict(testDictRecords(int64(10+i), 4<<10), -1)
		if err != nil {
			t.Fatal(err)
		}
		dicts = append(dicts, d)
	}
	// stream returns a stream with data seeded by seed, and the dictionary d embedded or by ID, or none if d is nil.
	stream := func(seed int64, d *Dict, byID bool) ([]byte, []byte) {
		data := testDictRecords(seed, 20<<10)
		opts := []WriterOption{WriterBlockSize(8 << 10), WriterConcurrency(1)}
		switch {
		case d != nil && byID:
			opts = append(opts, WriterDictID(d))
		case d != nil:
			opts = append(opts, WriterDict(d))
		}
		return testDictStream(t, data, 0, opts...), data
	}
	// concat returns the concatenation of streams of dicts, in order, by ID where byID is set.
	concat := func(byID []bool, ds ...*Dict) (b, want []byte) {
		for i, d := range ds {
			s, data := stream(int64(i), d, byID[i])
			b, want = append(b, s...), append(want, data...)
		}
		return b, want
	}

	// Streams with other dictionaries and none, and one that names a dictionary that a stream before embeds,
	// which needs the application's.
	s, want := concat([]bool{false, false, false, true}, dicts[0], nil, dicts[1], dicts[0])
	testDictErr(t, "embedded before", s, DictMissingError{dicts[0].ID()}, nil)
	testDictRead(t, s, want, dicts[0])

	// The application's dictionaries: ReaderDicts, then the resolver.
	s, want = stream(5, dicts[3], true)
	testDictErr(t, "missing", s, ErrDictMissing, nil)
	var missing DictMissingError
	if _, err := io.ReadAll(NewReader(bytes.NewReader(s))); !errors.As(err, &missing) || missing.ID != dicts[3].ID() {
		t.Errorf("missing: got %v", err)
	}
	resolver := func(id uint64) (*Dict, error) {
		for _, d := range dicts {
			if d.ID() == id {
				return d, nil
			}
		}
		return nil, nil
	}
	got, err := io.ReadAll(NewReader(bytes.NewReader(s), ReaderDictResolver(resolver)))
	if err != nil || !bytes.Equal(got, want) {
		t.Errorf("resolver: %v", err)
	}
	errFail := errors.New("resolver failed")
	for name, c := range map[string]struct {
		fn   func(id uint64) (*Dict, error)
		want error
	}{
		"none":     {func(uint64) (*Dict, error) { return nil, nil }, DictMissingError{dicts[3].ID()}},
		"error":    {func(uint64) (*Dict, error) { return nil, errFail }, errFail},
		"wrong ID": {func(uint64) (*Dict, error) { return dicts[4], nil }, nil},
		"EOF":      {func(uint64) (*Dict, error) { return nil, io.EOF }, io.ErrUnexpectedEOF},
	} {
		_, err := io.ReadAll(NewReader(bytes.NewReader(s), ReaderDictResolver(c.fn)))
		if err == nil || c.want != nil && !errors.Is(err, c.want) || c.want == nil && errors.Is(err, ErrDictMissing) {
			t.Errorf("resolver %s: got %v", name, err)
		}
	}
	// A zero Dict has ID 0, so it would pass the ID check for a stream that names ID 0.
	s0 := bytes.Clone(s)
	at := bytes.Index(s0, binary.LittleEndian.AppendUint64([]byte{chunkTypeDictID, 8, 0, 0}, dicts[3].ID()))
	clear(s0[at+4 : at+12])
	zero := func(uint64) (*Dict, error) { return new(Dict), nil }
	if _, err := io.ReadAll(NewReader(bytes.NewReader(s0), ReaderDictResolver(zero))); !errors.Is(err, errDictZero) {
		t.Errorf("resolver zero Dict: got %v", err)
	}
	// ReaderDicts goes before the resolver.
	failing := func(uint64) (*Dict, error) { return nil, errFail }
	if got, err := io.ReadAll(NewReader(bytes.NewReader(s), ReaderDicts(dicts[3]), ReaderDictResolver(failing))); err != nil || !bytes.Equal(got, want) {
		t.Errorf("ReaderDicts before the resolver: %v", err)
	}

	// The same dictionary embedded again, or one the application has, is the same *Dict, so buffers keep its content.
	s1, _ := stream(6, dicts[5], false)
	s2, _ := stream(7, dicts[6], false)
	r := NewReader(bytes.NewReader(slices.Concat(s1, s1, s2)), ReaderDicts(dicts[6]))
	// Reads smaller than a block, which decode in the buffers, after the content.
	var used []*Dict
	for p := make([]byte, 100); ; {
		_, err := r.Read(p)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if len(used) == 0 || used[len(used)-1] != r.dict {
			used = append(used, r.dict)
		}
	}
	if len(used) != 2 || used[0].ID() != dicts[5].ID() || used[1] != dicts[6] || r.dbuf.d != dicts[6] {
		t.Errorf("dictionaries %v, buffer of %v", used, r.dbuf.d)
	}
	// A reader reset to another file decodes it as a new one: its stream that names the dictionary of the file before
	// needs the application's.
	s2, _ = stream(8, dicts[5], true)
	r.Reset(bytes.NewReader(s2))
	// Reset drops the dictionary of the decode buffer, and keeps the buffer.
	if r.dbuf.d != nil || r.dbuf.b == nil {
		t.Errorf("after Reset: buffer keeps a dictionary %v, %d bytes", r.dbuf.d != nil, len(r.dbuf.b))
	}
	if _, err := io.ReadAll(struct{ io.Reader }{r}); !errors.Is(err, ErrDictMissing) {
		t.Errorf("after Reset: got %v", err)
	}
	// An invalid option stops the reader, also for concurrent decodes, of an empty input too.
	plain, _ := stream(9, nil, false)
	for _, in := range [][]byte{nil, plain} {
		for _, conc := range []int{1, 2} {
			if _, err := NewReader(bytes.NewReader(in), ReaderDicts(nil)).DecodeConcurrent(io.Discard, conc); err == nil {
				t.Errorf("DecodeConcurrent(%d) of %d bytes with an invalid option: no error", conc, len(in))
			}
		}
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
// error), partly (half written and an error), or with io.EOF and nothing written. It records any write after that.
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
	case w.calls-1 == w.failAt && w.mode == "eof":
		return 0, io.EOF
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
// The Reader must keep the error, and io.EOF as io.ErrUnexpectedEOF, since later calls take io.EOF as the end of the
// stream. A WriteTo after a failed one must write nothing.
func TestDecodeConcurrentWriteError(t *testing.T) {
	const blockSize, blocks = 64 << 10, 12
	data := seekTestData(blocks*blockSize, 1)
	var buf bytes.Buffer
	w := NewWriter(&buf, WriterBlockSize(blockSize), WriterConcurrency(1))
	w.Write(data)
	w.Close()
	stream := buf.Bytes()
	before := runtime.NumGoroutine()
	for _, concurrent := range []int{1, 2, 16} {
		for fail := range blocks {
			for _, mode := range []string{"error", "short", "partial", "eof"} {
				fw := &failWriter{failAt: fail, mode: mode}
				r := NewReader(bytes.NewReader(stream))
				n, err := r.DecodeConcurrent(fw, concurrent)
				want, wantErr := fail*blockSize, errFailWriter
				switch mode {
				case "short":
					want, wantErr = want+blockSize/2, io.ErrShortWrite
				case "partial":
					want += blockSize / 2
				case "eof":
					wantErr = io.EOF
				}
				if err != wantErr || n != int64(want) || fw.after || !bytes.Equal(fw.buf.Bytes(), data[:want]) {
					t.Fatalf("cpu%d, fail at %d, %s: err %v, n %d, wrote %d, written after %v", concurrent, fail, mode, err, n, fw.buf.Len(), fw.after)
				}
				if _, err := r.Read(make([]byte, 1)); err != keptErr(wantErr) {
					t.Fatalf("cpu%d, fail at %d, %s: then Read: got %v, want %v", concurrent, fail, mode, err, keptErr(wantErr))
				}
			}
		}
	}
	waitGoroutines(t, before)

	// WriteTo first writes what Read left of a block. A second WriteTo must not write it again.
	for _, mode := range []string{"partial", "eof"} {
		r := NewReader(bytes.NewReader(stream))
		if _, err := r.Read(make([]byte, 1)); err != nil {
			t.Fatal(err)
		}
		wantErr := errFailWriter
		if mode == "eof" {
			wantErr = io.EOF
		}
		if _, err := r.WriteTo(&failWriter{mode: mode}); err != wantErr {
			t.Fatalf("%s: WriteTo: got error %v, want %v", mode, err, wantErr)
		}
		var again bytes.Buffer
		if n, err := r.WriteTo(&again); err != keptErr(wantErr) || n != 0 || again.Len() != 0 {
			t.Fatalf("%s: WriteTo again: n %d, wrote %d, got error %v, want %v", mode, n, again.Len(), err, keptErr(wantErr))
		}
		if _, err := r.Read(make([]byte, 1)); err != keptErr(wantErr) {
			t.Fatalf("%s: WriteTo, then Read: got %v, want %v", mode, err, keptErr(wantErr))
		}
	}
}

// keptErr is the error the Reader keeps after a write fails with err.
func keptErr(err error) error {
	if err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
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

// TestNonSkippableUserChunk checks that the readers stop at a non-skippable user chunk outside a stream, also with a
// callback, while they read a skippable chunk after an EOF chunk, and a non-skippable user chunk with a callback inside
// a stream. IndexStream, the searchers and the sidecar builders have no callbacks, so they stop at a non-skippable user
// chunk anywhere. Before the first stream identifier, every decoder stops at any chunk but an EOF chunk.
func TestNonSkippableUserChunk(t *testing.T) {
	data := seekTestData(64<<10, 1)
	var a, in bytes.Buffer
	w := NewWriter(&a, WriterConcurrency(1))
	w.Write(data)
	w.Close()
	w = NewWriter(&in, WriterConcurrency(1))
	w.Write(data)
	w.AddUserChunk(MinUserNonSkippableChunk, []byte("chunk"))
	w.Close()
	chunk := func(id byte) []byte { return []byte{id, 1, 0, 0, 0} }
	nop := func(io.Reader) error { return nil }
	opts := []ReaderOption{ReaderUserChunkCB(MinUserSkippableChunk, nop), ReaderUserChunkCB(MinUserNonSkippableChunk, nop)}
	type readerOnly struct{ io.Reader }
	want := slices.Concat(data, data)
	search := func(SearchResult) error { return nil }
	for _, tt := range []struct {
		name         string
		stream       []byte
		read, others bool // whether the readers with callbacks, and the others, read the stream
	}{
		{"non-skippable in a stream", slices.Concat(in.Bytes(), a.Bytes()), true, false},
		{"skippable after EOF", slices.Concat(a.Bytes(), chunk(MinUserSkippableChunk), a.Bytes()), true, true},
		{"non-skippable after EOF", slices.Concat(a.Bytes(), chunk(MinUserNonSkippableChunk), a.Bytes()), false, false},
		{"non-skippable first", slices.Concat(chunk(MinUserNonSkippableChunk), a.Bytes()), false, false},
		{"skippable first", slices.Concat(chunk(MinUserSkippableChunk), a.Bytes()), false, false},
		{"padding first", slices.Concat(chunk(ChunkTypePadding), a.Bytes()), false, false},
	} {
		check := func(op string, got []byte, err error) {
			t.Helper()
			if !tt.read && !errors.Is(err, ErrCorrupt) || tt.read && (err != nil || op != "Skip" && !bytes.Equal(got, want)) {
				t.Errorf("%s/%s: err %v, %d bytes", tt.name, op, err, len(got))
			}
		}
		_, err := IndexStream(bytes.NewReader(tt.stream))
		bs := NewBlockSearcher(bytes.NewReader(tt.stream))
		bsErr := bs.Search([]byte("x"), search)
		// A later search must not read on from inside the chunk.
		if again := bs.Search([]byte("x"), search); !tt.others && again != bsErr {
			t.Errorf("%s/BlockSearcher: %v, then %v", tt.name, bsErr, again)
		}
		// The chunk is unsupported in a stream, where the readers read it, and corrupt outside one.
		wantErr := ErrCorrupt
		if tt.read {
			wantErr = ErrUnsupported
		}
		for op, err := range map[string]error{
			"IndexStream":    err,
			"BlockSearcher":  bsErr,
			"BuildSidecar":   BuildSidecar(io.Discard, bytes.NewReader(tt.stream), SidecarSearchTable(NewSearchTableConfig())),
			"ExtractSidecar": ExtractSidecar(io.Discard, io.Discard, bytes.NewReader(tt.stream)),
		} {
			if tt.others != (err == nil) || err != nil && !errors.Is(err, wantErr) {
				t.Errorf("%s/%s: %v", tt.name, op, err)
			}
		}
		if _, err := reference.DecodeStream(bytes.NewReader(tt.stream), nil); tt.others != (err == nil) {
			t.Errorf("%s/reference: %v", tt.name, err)
		}
		got, err := io.ReadAll(readerOnly{NewReader(bytes.NewReader(tt.stream), opts...)})
		check("Read", got, err)
		var out bytes.Buffer
		_, err = NewReader(bytes.NewReader(tt.stream), opts...).DecodeConcurrent(&out, 2)
		check("DecodeConcurrent", out.Bytes(), err)
		got, err = NewReader(bytes.NewReader(tt.stream), opts...).AppendTo(nil, -1, 2)
		check("AppendTo", got, err)
		if err = NewReader(bytes.NewReader(tt.stream), opts...).Skip(1 << 62); err == io.ErrUnexpectedEOF {
			err = nil
		}
		check("Skip", nil, err)
	}
	var side bytes.Buffer
	if err := BuildSidecar(&side, bytes.NewReader(a.Bytes()), SidecarSearchTable(NewSearchTableConfig())); err != nil {
		t.Fatal(err)
	}
	sc := side.Bytes()
	eof := len(sc) - 5 // 0x20 chunk carrying a 1-byte varint 0.
	if sc[eof] != chunkTypeEOF {
		t.Fatal("no EOF chunk at the end of the sidecar")
	}
	for name, s := range map[string][]byte{
		"none":        sc,
		"in a stream": slices.Concat(sc[:eof], chunk(MinUserNonSkippableChunk), sc[eof:]),
		"after EOF":   slices.Concat(sc, chunk(MinUserNonSkippableChunk)),
	} {
		ss := NewSidecarSearcher(bytes.NewReader(a.Bytes()), bytes.NewReader(s))
		err := ss.Search([]byte("x"), search)
		if name == "none" && err != nil || name != "none" && !errors.Is(err, ErrUnsupported) && !errors.Is(err, ErrSidecarInvalid) {
			t.Errorf("SidecarSearcher, non-skippable user chunk %s: %v", name, err)
		}
		// A later search must not read on from inside the chunk.
		if again := ss.Search([]byte("x"), search); name != "none" && again != err {
			t.Errorf("SidecarSearcher, non-skippable user chunk %s: %v, then %v", name, err, again)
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

// TestReaderIndependentStreams checks that a stream decodes the same whatever streams come before it (SPEC_DICT.md 3.2).
// File A embeds Z. File B has streams that embed D0-D6, name Z by ID, embed D7, and name D0 by ID.
// A+B decodes as A, then B: read every way, from the entries of its index, and by the reference.
func TestReaderIndependentStreams(t *testing.T) {
	var ds []*Dict
	for i := range 9 {
		d, err := NewDict(testDictRecords(int64(40+i), 4<<10), -1)
		if err != nil {
			t.Fatal(err)
		}
		ds = append(ds, d)
	}
	z, d0 := ds[8], ds[0]
	// file returns streams with the dictionaries dicts, by ID at the indexes byID, and their output.
	file := func(seed int64, dicts []*Dict, byID ...int) (b, want []byte) {
		for i, d := range dicts {
			opt := WriterDict(d)
			if slices.Contains(byID, i) {
				opt = WriterDictID(d)
			}
			data := testDictRecords(seed+int64(i), 20<<10)
			b, want = append(b, testDictStream(t, data, i%4, opt, WriterBlockSize(8<<10), WriterConcurrency(1))...), append(want, data...)
		}
		return b, want
	}
	a, aWant := file(60, []*Dict{z})
	b, bWant := file(70, slices.Concat(ds[:7], []*Dict{z, ds[7], d0}), 7, 9)
	ab, abWant := slices.Concat(a, b), slices.Concat(aWant, bWant)

	// With Z and D0 from the application, B and A+B decode. Without D0, decoders from the entries of their indexes
	// stop at the stream that names it as the reference does.
	var abIdx []byte
	for _, f := range []struct {
		name       string
		file, want []byte
	}{{"B", b, bWant}, {"A+B", ab, abWant}} {
		testDictRead(t, f.file, f.want, z, d0)
		idx, err := IndexStream(bytes.NewReader(f.file))
		if err != nil {
			t.Fatal(err)
		}
		var ix Index
		if _, err := ix.Load(idx); err != nil || len(ix.Offsets) < 20 {
			t.Fatalf("%s: %d entries, %v", f.name, len(ix.Offsets), err)
		}
		var offs []int64
		for _, e := range ix.Offsets {
			offs = append(offs, e.UncompressedOffset+777)
		}
		testIndexDecode(t, f.name, f.file, idx, f.want, offs, z, d0)
		testIndexDecode(t, f.name+" without D0", f.file, idx, f.want, nil, z)
		abIdx = idx
	}
	// Without Z or D0, A+B stops where B alone does, after the output of A, though A embeds Z and B embeds D0.
	for _, missing := range []*Dict{z, d0} {
		app := slices.DeleteFunc([]*Dict{z, d0}, func(d *Dict) bool { return d == missing })
		want := DictMissingError{missing.ID()}
		testDictErr(t, "A+B", ab, want, nil, ReaderDicts(app...))
		gotB, errB := io.ReadAll(NewReader(bytes.NewReader(b), ReaderDicts(app...)))
		gotAB, errAB := io.ReadAll(NewReader(bytes.NewReader(ab), ReaderDicts(app...)))
		ref, refErr := reference.DecodeStream(bytes.NewReader(ab), testRefDicts(t, app))
		if !errors.Is(errB, want) || !errors.Is(errAB, want) || !bytes.Equal(gotAB, slices.Concat(aWant, gotB)) || len(gotB) == 0 ||
			!bytes.Equal(ref, gotAB) || !errors.Is(refErr, reference.DictMissingError{ID: missing.ID()}) {
			t.Errorf("%x missing: B %d bytes, %v; A+B %d bytes, %v; reference %d bytes, %v", missing.ID(), len(gotB), errB, len(gotAB), errAB, len(ref), refErr)
		}
	}
	// A ReadSeeker that read the stream that embeds D0 still needs D0 for the stream that names it.
	rs, err := NewReader(bytes.NewReader(ab), ReaderDicts(z)).ReadSeeker(abIdx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rs.ReadAt(make([]byte, 100), int64(len(aWant))+1000); err != nil {
		t.Fatal(err)
	}
	if _, err := rs.ReadAt(make([]byte, 100), int64(len(abWant))-1000); !errors.Is(err, DictMissingError{d0.ID()}) {
		t.Errorf("seek into the stream that names D0: %v", err)
	}
}

// TestReaderDictReuse checks that streams after one another that embed the same dictionary share one copy of it,
// which the blocks that AppendDecompressed reads hold until it decodes them.
func TestReaderDictReuse(t *testing.T) {
	var stream []byte
	for i := range 4 {
		d, err := NewDict(testDictRecords(int64(1+i/2), 4<<10), -1)
		if err != nil {
			t.Fatal(err)
		}
		stream = append(stream, testDictStream(t, testDictRecords(5, 40<<10), 1, WriterDict(d), WriterBlockSize(16<<10))...)
	}
	r := NewReader(&memSource{b: stream})
	seen := map[uint64]*Dict{}
	blocks := 0
	for {
		var b concBlock
		if !r.nextBlock(&b, nil, nil) {
			break
		}
		if b.d == nil {
			continue
		}
		if d := seen[b.d.ID()]; d != nil && d != b.d {
			t.Fatalf("block %d: another copy of dictionary %s", blocks, dictIDString(b.d.ID()))
		}
		seen[b.d.ID()] = b.d
		blocks++
	}
	if r.err != nil || len(seen) != 2 || blocks < 4 {
		t.Fatalf("%d blocks with %d dictionaries, %v", blocks, len(seen), r.err)
	}
}

// TestAppendDecompressedDictBatches checks that AppendDecompressed decodes the blocks it has read before their
// dictionaries take more than keepBufMax, and reads on: many streams with phrase books of their own decode in batches,
// where max and errors stop it as in one, with the output before them.
func TestAppendDecompressedDictBatches(t *testing.T) {
	const n = 300
	src := []byte("abcdefgh abcdefgh abcdefgh")
	var stream, want []byte
	var starts []int
	for i := range n {
		d := testPhraseDict(t, fmt.Appendf(nil, "c%04d", i), -1, []string{"abcdefgh "})
		starts = append(starts, len(stream))
		stream = append(stream, testDictStream(t, src, 1, WriterDict(d), WriterLevel(LevelSmallest), WriterBlockSize(4<<10))...)
		want = append(want, src...)
	}
	var held []int
	appendBatchHook = func(n int) { held = append(held, n) }
	defer func() { appendBatchHook = nil }()
	for _, c := range []int{1, 4} {
		held = held[:0]
		if got, err := AppendDecompressed(nil, stream, -1, c); err != nil || !bytes.Equal(got, want) {
			t.Fatalf("cpu%d: %d bytes, %v; want %d", c, len(got), err, len(want))
		}
		if len(held) < 2 || slices.Max(held) > keepBufMax {
			t.Fatalf("cpu%d: batches holding %v bytes of dictionaries, want 2 or more of at most %d", c, held, keepBufMax)
		}
		for _, k := range []int{100, n - 1} {
			got, err := AppendDecompressed(nil, stream, int64(k*len(src)), c)
			if err != ErrTooLarge || !bytes.Equal(got, want[:k*len(src)]) {
				t.Fatalf("cpu%d, max %d: %d bytes, %v", c, k*len(src), len(got), err)
			}
		}
		// A damaged block in the first batch, and in the last.
		for _, k := range []int{10, n - 10} {
			bad := bytes.Clone(stream)
			chunks := testSplitChunks(bad[starts[k]:])
			if chunks[2][0] != chunkTypeMinLZCompressedData {
				t.Fatalf("stream %d: chunk %#x after the dictionary", k, chunks[2][0])
			}
			bad[starts[k]+len(chunks[0])+len(chunks[1])+len(chunks[2])-1] ^= 1
			wantBad, wantErr := io.ReadAll(NewReader(bytes.NewReader(bad)))
			got, err := AppendDecompressed(nil, bad, -1, c)
			if err == nil || wantErr == nil || !bytes.Equal(got, wantBad) || len(got) != k*len(src) {
				t.Fatalf("cpu%d, stream %d damaged: %d bytes, %v; Read %d bytes, %v", c, k, len(got), err, len(wantBad), wantErr)
			}
		}
	}
}

// TestDictHeldComment checks that the memory AppendDecompressed counts for a dictionary with a comment includes
// the comment and the copy of the dictionary without it.
func TestDictHeldComment(t *testing.T) {
	d, err := NewDict(testDictRecords(1, 16<<10), -1)
	if err != nil {
		t.Fatal(err)
	}
	plain, err := ParseDict(d.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	comment := string(bytes.Repeat([]byte("a comment "), 1000))
	dc, err := d.WithComment(comment)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := dictHeld(dc)-dictHeld(plain), len(dc.Bytes())+len(comment); got < want {
		t.Fatalf("the comment adds %d bytes, want at least %d", got, want)
	}
}

// TestReaderDictChunks checks that readers take dictionary chunks only right after an identifier with the dictionary flag,
// and blocks of types 2-5 only in streams with a dictionary that they fit after, in chunks of their kind.
func TestReaderDictChunks(t *testing.T) {
	d, err := NewDict(testDictRecords(1, 8<<10), -1)
	if err != nil {
		t.Fatal(err)
	}
	pb := testPhraseDict(t, d.content, -1, testDictRecordEntries())
	hdr := makeHeader(64<<10, true, true)
	plain := makeHeader(64<<10, true, false)
	dictChunk := testDictChunk(chunkTypeDict, nil, append([]byte{0}, d.Bytes()...))
	idChunk := testDictChunk(chunkTypeDictID, nil, binary.LittleEndian.AppendUint64([]byte{0}, d.ID()))
	src := testDictRecords(2, 20<<10)
	t3, err := d.Encode(nil, src, LevelFastest)
	if err != nil {
		t.Fatal(err)
	}
	t2, err := d.Encode(nil, src, LevelFastestSIMD)
	if err != nil {
		t.Fatal(err)
	}
	t5, err := pb.Encode(nil, src, LevelSmallest)
	if err != nil {
		t.Fatal(err)
	}
	for b, want := range map[*[]byte]int{&t3: minLZDictBlockType, &t2: simdDictBlockType, &t5: minLZPhraseBlockType} {
		if typ, _, _, _ := pb.blockHeader(*b); typ != want {
			t.Fatalf("block of type %d, want %d", typ, want)
		}
	}
	c3, c2 := testDictBlockChunk(src, t3), testDictBlockChunk(src, t2)
	eof := testEOF(len(src))

	// Valid with each dictionary chunk.
	for _, dc := range [][]byte{dictChunk, idChunk} {
		for _, c := range [][]byte{c3, c2} {
			testDictRead(t, slices.Concat(hdr, dc, c, eof), src, d)
		}
	}
	bad := func(b []byte, i int, v byte) []byte {
		b = bytes.Clone(b)
		b[i] = v
		return b
	}
	tooLong := testDictChunk(chunkTypeDict, nil, append([]byte{0}, testDictBytes(0, encodeUncompressed(nil, make([]byte, 40<<10)))...))
	// What a sidecar has in place of the dictionary chunk, and a block that needs no dictionary.
	cfg := NewSearchTableConfig()
	info, ref := cfg.marshalSearchInfoChunk(), appendRemoteBlockRef(nil, int64(len(hdr)), 64<<10)
	unc := slices.Concat([]byte{chunkTypeUncompressedData}, le24(checksumSize+len(src)), binary.LittleEndian.AppendUint32(nil, crc(src)), src)
	refs := testRefDicts(t, []*Dict{d})
	cases := map[string]struct {
		stream     []byte
		want, idx  error
		readerOpts []ReaderOption
	}{
		"flag without chunk":     {slices.Concat(hdr, c3, eof), ErrCorrupt, ErrCorrupt, nil},
		"chunk without flag":     {slices.Concat(plain, dictChunk, c3, eof), ErrCorrupt, ErrCorrupt, nil},
		"padding first":          {slices.Concat(hdr, []byte{ChunkTypePadding, 0, 0, 0}, dictChunk, c3, eof), ErrCorrupt, ErrCorrupt, nil},
		"two chunks":             {slices.Concat(hdr, dictChunk, idChunk, c3, eof), ErrCorrupt, ErrCorrupt, nil},
		"chunk after a block":    {slices.Concat(hdr, dictChunk, c3, dictChunk, eof), ErrCorrupt, ErrCorrupt, nil},
		"chunk before the id":    {slices.Concat(dictChunk, hdr, dictChunk, c3, eof), ErrCorrupt, ErrCorrupt, nil},
		"flag then EOF":          {slices.Concat(hdr, testEOF(0)), ErrCorrupt, ErrCorrupt, nil},
		"flag then end":          {hdr, ErrCorrupt, ErrCorrupt, nil},
		"sidecar reference":      {slices.Concat(hdr, ref, unc, eof), ErrCorrupt, ErrCorrupt, nil},
		"search info, a block":   {slices.Concat(hdr, info, unc, eof), ErrCorrupt, ErrCorrupt, nil},
		"chunk after reference":  {slices.Concat(hdr, ref, dictChunk, c3, eof), ErrCorrupt, ErrCorrupt, nil},
		"search info first":      {slices.Concat(hdr, info, dictChunk, c3, eof), ErrCorrupt, ErrCorrupt, nil},
		"search info, chunk":     {slices.Concat(hdr, info, dictChunk, testEOF(0)), ErrCorrupt, ErrCorrupt, nil},
		"reference to a block":   {slices.Concat(hdr, appendRemoteBlockRef(nil, int64(len(hdr)), 64<<10-1), testEOF(0)), ErrCorrupt, ErrCorrupt, nil},
		"reference cut":          {slices.Concat(hdr, []byte{chunkTypeRemoteBlockRef, 2, 0, 0, 5, 0x80}, testEOF(0)), ErrCorrupt, ErrCorrupt, nil},
		"search info, EOF":       {slices.Concat(hdr, info, testEOF(0)), ErrCorrupt, ErrCorrupt, nil},
		"short ID":               {slices.Concat(hdr, testDictChunk(chunkTypeDictID, nil, make([]byte, 8)), c3, eof), ErrCorrupt, ErrCorrupt, nil},
		"bad ID":                 {slices.Concat(hdr, bad(dictChunk, 4, dictChunk[4]^1), c3, eof), ErrCorrupt, ErrCorrupt, nil},
		"too large":              {slices.Concat(hdr, tooLong, c3, eof), ErrTooLarge, nil, []ReaderOption{ReaderMaxDictSize(32 << 10)}},
		"type 3 without dict":    {slices.Concat(plain, c3, eof), ErrCorrupt, ErrCorrupt, nil},
		"type 2 without dict":    {slices.Concat(plain, c2, eof), ErrCorrupt, ErrCorrupt, nil},
		"type 3 in 0x10":         {slices.Concat(hdr, dictChunk, testDictChunk(chunkTypeMinLZSIMD, make([]byte, 8), t3), eof), ErrCorrupt, ErrCorrupt, nil},
		"type 2 in 0x02":         {slices.Concat(hdr, dictChunk, testDictChunk(chunkTypeMinLZCompressedData, make([]byte, 4), t2), eof), ErrCorrupt, ErrCorrupt, nil},
		"type 5 without phrases": {slices.Concat(hdr, dictChunk, testDictBlockChunk(src, t5), eof), ErrCorrupt, ErrCorrupt, nil},
		"type 3 of 0 bytes":      {slices.Concat(hdr, dictChunk, testDictChunk(chunkTypeMinLZCompressedData, make([]byte, 4), binary.AppendUvarint([]byte{0}, minLZDictBlockType<<24)), c3, eof), ErrCorrupt, ErrCorrupt, nil},
		"type 0 of 0 bytes":      {slices.Concat(hdr, dictChunk, testDictChunk(chunkTypeMinLZCompressedData, make([]byte, 4), []byte{0, 0}), c3, eof), ErrCorrupt, ErrCorrupt, nil},
		// A non-skippable user chunk after the reference, also with a callback for it (SPEC_DICT.md A.3).
		"user chunk after reference": {slices.Concat(hdr, ref, []byte{MinUserNonSkippableChunk, 0, 0, 0}, testEOF(0)), ErrCorrupt, ErrCorrupt,
			[]ReaderOption{ReaderUserChunkCB(MinUserNonSkippableChunk, func(io.Reader) error { return nil })}},
	}
	for name, c := range cases {
		testDictErr(t, name, c.stream, c.want, c.idx, append(c.readerOpts, ReaderDicts(d))...)
		if c.readerOpts != nil {
			continue
		}
		if _, err := reference.DecodeStream(bytes.NewReader(c.stream), refs); err == nil {
			t.Errorf("%s, reference: no error", name)
		}
		// The searchers check the chunks as readers do. ExtractSidecar neither reads dictionaries nor decodes blocks.
		for s, err := range testSearchDictErrs(c.stream, d) {
			if s == "ExtractSidecar" && (err == nil) != (name == "bad ID" || name == "type 5 without phrases") ||
				s != "ExtractSidecar" && !errors.Is(err, c.want) {
				t.Errorf("%s, %s: got %v, want %v", name, s, err, c.want)
			}
		}
	}

	// The start of the entry's stream has its dictionary chunk, not the reference of a sidecar (SPEC_DICT.md A.3).
	// Reading on into a later stream reads it as from the start of the file, whatever the index lists for it (3.4).
	s1 := slices.Concat(hdr, dictChunk, c3, eof)
	idx, err := IndexStream(bytes.NewReader(slices.Concat(s1, hdr, idChunk, c3, eof)))
	if err != nil {
		t.Fatal(err)
	}
	var ix Index
	if _, err := ix.Load(idx); err != nil || len(ix.Streams) != 2 {
		t.Fatalf("index of %d streams: %v", len(ix.Streams), err)
	}
	refIdx, err := reference.LoadIndex(idx)
	if err != nil {
		t.Fatal(err)
	}
	last, n := ix.Offsets[len(ix.Offsets)-1], len(refIdx.Blocks)-1
	if last.CompressedOffset < int64(len(s1)) || refIdx.Blocks[n].CompressedOffset != last.CompressedOffset {
		t.Fatalf("last entry %+v, reference %+v", last, refIdx.Blocks[n])
	}
	sideRef := slices.Concat([]byte{chunkTypeRemoteBlockRef}, le24(dictIDSize), []byte{0, 0x80, 0x80, 0x04, 0, 0, 0, 0})
	for _, c := range [][]byte{idChunk, sideRef} {
		// Without blocks, which would fail after a reference anyway.
		file := slices.Concat(s1, hdr, c, testEOF(0))
		_, err := testEntryRead(t, &ix, file, 0, d)
		_, rerr := refIdx.DecodeEntry(file, 0, refs)
		if err != nil || rerr != nil {
			t.Errorf("read on into a listed stream with chunk %#x: %v, reference: %v", c[0], err, rerr)
		}
		file = slices.Concat(s1, hdr, c, c3, eof)
		_, err = testEntryRead(t, &ix, file, last.UncompressedOffset, d)
		_, rerr = refIdx.DecodeEntry(file, n, refs)
		if wantErr := c[0] != chunkTypeDictID; !errors.Is(err, ErrCorrupt) && wantErr || err != nil && !wantErr || (rerr != nil) != wantErr {
			t.Errorf("start in a listed stream with chunk %#x: %v, reference: %v", c[0], err, rerr)
		}
	}
	// What is at a later listed position doesn't matter to a read from an entry before it, which reads on as from
	// the start of the file: an empty stream, padding in place of its identifier, or the end of the input.
	var ixEmpty Index
	if _, err := ixEmpty.Load(idx); err != nil {
		t.Fatal(err)
	}
	ixEmpty.Offsets = slices.DeleteFunc(ixEmpty.Offsets, func(o OffsetPair) bool { return o.CompressedOffset >= int64(len(s1)) })
	empty, padded := slices.Concat(plain, testEOF(0)), bytes.Clone(plain)
	padded[0] = ChunkTypePadding
	if ixEmpty.Streams[1], err = newStreamInfo(int64(len(s1)), plain[chunkHeaderSize+len(magicBody):]); err != nil {
		t.Fatal(err)
	}
	idxEmpty := ixEmpty.appendTo(nil, int64(len(src)), int64(len(s1)+len(empty)))
	if _, err := ixEmpty.Load(idxEmpty); err != nil {
		t.Fatal(err)
	}
	refEmpty, err := reference.LoadIndex(idxEmpty)
	if err != nil {
		t.Fatal(err)
	}
	for name, file := range map[string][]byte{
		"identifier":                 slices.Concat(s1, empty),
		"padding":                    slices.Concat(s1, padded, testEOF(0)),
		"padding, then a stream":     slices.Concat(s1, padded, testEOF(0), empty),
		"padding, then an EOF chunk": slices.Concat(s1, padded, testEOF(0), testEOF(0)),
		"the end of the input":       s1,
	} {
		newReader := func() *Reader {
			r, err := ixEmpty.NewReader(bytes.NewReader(file), 0, ReaderDicts(d))
			if err != nil {
				t.Fatal(err)
			}
			return r
		}
		errs := map[string]error{}
		_, errs["from the start"] = io.ReadAll(NewReader(bytes.NewReader(file), ReaderDicts(d)))
		_, errs["Read"] = io.ReadAll(struct{ io.Reader }{newReader()})
		_, errs["DecodeConcurrent"] = newReader().DecodeConcurrent(io.Discard, 2)
		_, errs["AppendTo"] = newReader().AppendTo(nil, -1, 2)
		// A skip past the end fails at the end of the input.
		if errs["Skip"] = newReader().Skip(1 << 40); errs["Skip"] == io.ErrUnexpectedEOF {
			errs["Skip"] = nil
		}
		_, errs["reference"] = refEmpty.DecodeEntry(file, 0, refs)
		for p, err := range errs {
			if err != nil {
				t.Errorf("listed empty stream, %s: %s: %v", name, p, err)
			}
		}
	}

	// Decoders check only the first reference of the 0x47 chunk: a zero delta after it is for searchers to reject.
	refMore := append(slices.Clone(ref), 0, 0)
	refMore[1] += 2
	// Sidecars read on their own, with more 0x44 chunks, and 0x44 and 0x47 chunks after the reference.
	for _, s := range [][]byte{slices.Concat(hdr, ref, testEOF(0)), slices.Concat(hdr, refMore, testEOF(0)), slices.Concat(hdr, info, info, ref, info, ref, testEOF(0))} {
		if err := testSidecarAlone(s); err != nil {
			t.Error(err)
		}
	}

	// Searchers and sidecars take valid streams with dictionaries.
	for _, dc := range [][]byte{dictChunk, idChunk} {
		for s, err := range testSearchDictErrs(slices.Concat(hdr, dc, c3, c2, testEOF(2*len(src))), d) {
			if err != nil {
				t.Errorf("%s: %v", s, err)
			}
		}
	}

	// IndexStream checks the sizes of chunks as readers do (SPEC.md 4.4-4.6); searchers don't check EOF chunks.
	s3 := slices.Concat(hdr, dictChunk, c3)
	long := testDictChunk(chunkTypeMinLZCompressedData, make([]byte, 4), append(binary.AppendUvarint([]byte{0}, minLZDictBlockType<<24|1), 0, 0))
	for name, s := range map[string][]byte{
		"block larger than its output": slices.Concat(s3, long, testEOF(len(src)+1)),
		"EOF size":                     slices.Concat(s3, testEOF(len(src)+1)),
		"EOF size after EOF":           slices.Concat(s3, testEOF(len(src)), testEOF(len(src))),
		"EOF size before a stream":     slices.Concat(testEOF(1), s3, testEOF(len(src))),
		"EOF size of 11 bytes":         slices.Concat(s3, []byte{chunkTypeEOF, 11, 0, 0}, bytes.Repeat([]byte{0x80}, 10), []byte{0}),
	} {
		testDictErr(t, name, s, ErrCorrupt, ErrCorrupt, ReaderDicts(d))
	}
	for _, s := range [][]byte{slices.Concat(s3, testEOF(len(src)), testEOF(0)), slices.Concat(testEOF(0), s3, []byte{chunkTypeEOF, 0, 0, 0})} {
		if _, err := IndexStream(bytes.NewReader(s)); err != nil {
			t.Errorf("IndexStream of %d bytes: %v", len(s), err)
		}
	}
}

// TestReaderDictBlockSize checks that a dictionary block whose content and output exceed the maximum block size is
// rejected, and that blocks of types 0 and 1 and uncompressed chunks in a stream with a dictionary may have the size,
// with the blocks that use the dictionary after them.
func TestReaderDictBlockSize(t *testing.T) {
	const maxBlock = 64 << 10
	d, err := NewDict(testDictRecords(1, 8<<10), -1)
	if err != nil {
		t.Fatal(err)
	}
	hdr := makeHeader(maxBlock, true, true)
	dictChunk := testDictChunk(chunkTypeDict, nil, append([]byte{0}, d.Bytes()...))
	data := testDictRecords(2, 3*maxBlock)
	var chunks, want []byte
	add := func(src, block []byte) {
		chunks, want = append(chunks, testDictBlockChunk(src, block)...), append(want, src...)
	}
	encode := func(src []byte, level int, dict bool) []byte {
		b, err := Encode(nil, src, level)
		if dict {
			b, err = d.Encode(nil, src, level)
		}
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	// The largest block with the dictionary.
	n := maxBlock - len(d.content)
	full := data[:n]
	add(full, encode(full, LevelFastest, true))
	for _, level := range []int{LevelFastest, LevelFastestSIMD} {
		// Blocks of the maximum block size can't follow the content, so the content must be copied back for the next.
		add(data[n:n+maxBlock], encode(data[n:n+maxBlock], level, false))
		add(data[:8000], encode(data[:8000], level, true))
	}
	stored := data[2*maxBlock : 3*maxBlock]
	chunks = append(chunks, testDictChunk(chunkTypeUncompressedData, binary.LittleEndian.AppendUint32(nil, crc(stored)), append([]byte{0}, stored...))...)
	want = append(want, stored...)
	add(data[:3000], encode(data[:3000], LevelSmallestSIMD, true))
	stream := slices.Concat(hdr, dictChunk, chunks, testEOF(len(want)))
	if bt := testBlockTypes(stream); bt[0] != 1 || bt[1] != 1 || bt[2] != 2 || bt[3] != 2 {
		t.Fatalf("block types %v", bt)
	}
	testDictRead(t, stream, want)
	if _, err := IndexStream(bytes.NewReader(stream)); err != nil {
		t.Fatal(err)
	}

	// One byte more for the block with the dictionary is too large.
	over := data[:n+1]
	stream = slices.Concat(hdr, dictChunk, testDictBlockChunk(over, encode(over, LevelFastest, true)), testEOF(len(over)))
	testDictErr(t, "type 3", stream, ErrTooLarge, ErrTooLarge)
	stream = slices.Concat(hdr, dictChunk, testDictBlockChunk(over, encode(over, LevelFastestSIMD, true)), testEOF(len(over)))
	testDictErr(t, "type 2", stream, ErrTooLarge, ErrTooLarge)
}

// TestReaderEOFBeforeIdentifier checks that readers and IndexStream reject a stream identifier where a MinLZ stream
// lacks its EOF chunk, as readers do at the end of the input (SPEC.md 4.6). S2 and Snappy streams have none.
func TestReaderEOFBeforeIdentifier(t *testing.T) {
	d, err := NewDict(testDictRecords(1, 8<<10), -1)
	if err != nil {
		t.Fatal(err)
	}
	a, b := testDictRecords(2, 50<<10), testDictRecords(3, 50<<10)
	opts := []WriterOption{WriterBlockSize(16 << 10), WriterSearchTable(NewSearchTableConfig())}
	var side bytes.Buffer
	plain := testDictStream(t, a, 1, opts...)
	withDict := testDictStream(t, a, 1, append(opts, WriterDict(d), WriterSidecar(&side))...)
	next := testDictStream(t, b, 1, WriterDict(d))
	var s2buf bytes.Buffer
	w := s2.NewWriter(&s2buf, s2.WriterConcurrency(1))
	if _, err := w.Write(b); err != nil || w.Close() != nil {
		t.Fatal(err)
	}
	noEOF := func(s []byte) []byte {
		chunks := testSplitChunks(s)
		if last := chunks[len(chunks)-1]; last[0] == chunkTypeEOF {
			return s[:len(s)-len(last)]
		}
		t.Fatal("no EOF chunk at the end")
		return nil
	}
	for name, s := range map[string][]byte{
		"MinLZ":          slices.Concat(noEOF(plain), next),
		"dictionary":     slices.Concat(noEOF(withDict), next),
		"S2 after MinLZ": slices.Concat(noEOF(plain), s2buf.Bytes()),
		"sidecar":        slices.Concat(noEOF(side.Bytes()), next),
	} {
		testDictErr(t, name, s, ErrCorrupt, ErrCorrupt, ReaderFallback(true))
	}
	stream, want := slices.Concat(s2buf.Bytes(), plain, side.Bytes(), next), slices.Concat(b, a, b)
	if got, err := AppendDecompressed(nil, stream, -1, 2, ReaderFallback(true)); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("S2, MinLZ, sidecar, MinLZ: %d bytes, %v", len(got), err)
	}
	if _, err := IndexStream(bytes.NewReader(stream)); err != nil {
		t.Fatalf("S2, MinLZ, sidecar, MinLZ: IndexStream: %v", err)
	}
	// Started at an index entry in a block of the stream, which skipped its identifier, and at the identifier.
	big := testDictStream(t, testDictRecords(4, 1500<<10), 1, WriterBlockSize(64<<10))
	idx, err := IndexStream(bytes.NewReader(big))
	if err != nil {
		t.Fatal(err)
	}
	var ix Index
	if _, err := ix.Load(idx); err != nil || len(ix.Offsets) < 2 {
		t.Fatalf("%d entries, %v", len(ix.Offsets), err)
	}
	file := slices.Concat(noEOF(big), next)
	for _, off := range []int64{ix.Offsets[1].UncompressedOffset, 0} {
		r, err := ix.NewReader(bytes.NewReader(file), off)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := io.ReadAll(struct{ io.Reader }{r}); err != ErrCorrupt {
			t.Errorf("from %d: %v, want %v", off, err, ErrCorrupt)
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
