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
	"strings"
	"testing"

	"github.com/klauspost/compress/s2"
	"github.com/minio/minlz/internal/reference"
)

func seekTestData(n int, seed int64) []byte {
	rng := rand.New(rand.NewSource(seed))
	b := make([]byte, 0, n+32)
	for len(b) < n {
		b = fmt.Appendf(b, "line %d: %x\n", len(b), rng.Intn(1<<12))
	}
	return b[:n]
}

func seekTestStream(t *testing.T, level int, b []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := NewWriter(&buf, WriterLevel(level), WriterBlockSize(64<<10), WriterConcurrency(1))
	if _, err := w.Write(b); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// failReadOnce fails the first read before offset below.
type failReadOnce struct {
	io.ReadSeeker
	below  int64
	failed bool
}

func (f *failReadOnce) Read(p []byte) (int, error) {
	if pos, _ := f.Seek(0, io.SeekCurrent); !f.failed && pos < f.below {
		f.failed = true
		return 0, errors.New("transient")
	}
	return f.ReadSeeker.Read(p)
}

// TestReadSeekerJoinIndexes seeks in concatenated streams through the indexes at their ends, which LoadStream joins.
func TestReadSeekerJoinIndexes(t *testing.T) {
	d, err := NewDict(testDictRecords(1, 16<<10), -1)
	if err != nil {
		t.Fatal(err)
	}
	type part struct {
		n    int
		opts []WriterOption
	}
	pad, simd := WriterPadding(4096), WriterLevel(LevelBalancedSIMD)
	// Each part has other data, so that a read in the wrong stream finds other bytes.
	seed := int64(1)
	build := func(t *testing.T, parts []part) (stream, want []byte) {
		for _, p := range parts {
			seed++
			data := testDictRecords(seed, p.n)
			opts := append([]WriterOption{WriterAddIndex(true), WriterBlockSize(64 << 10), WriterConcurrency(1)}, p.opts...)
			stream = append(stream, testDictStream(t, data, 1, opts...)...)
			want = append(want, data...)
		}
		return stream, want
	}
	check := func(t *testing.T, stream, want []byte) {
		rs, err := NewReader(bytes.NewReader(stream), ReaderDicts(d), ReaderFallback(true)).ReadSeeker(nil)
		if err != nil {
			t.Fatal(err)
		}
		if n := rs.Index().TotalUncompressed; n != int64(len(want)) {
			t.Fatalf("index size %d, want %d", n, len(want))
		}
		offs := []int{0, 1, len(want) - 1}
		for _, e := range rs.Index().Offsets {
			u := int(e.UncompressedOffset)
			offs = append(offs, u-1, u, u+1, u+70000)
		}
		got := make([]byte, 1000)
		for _, off := range offs {
			if off < 0 || off >= len(want) {
				continue
			}
			n, err := rs.ReadAt(got, int64(off))
			if n != min(len(got), len(want)-off) || err != nil && err != io.EOF || !bytes.Equal(got[:n], want[off:off+n]) {
				t.Fatalf("ReadAt(%d): %d, %v", off, n, err)
			}
		}
		if pos, err := rs.Seek(-10, io.SeekEnd); err != nil || pos != int64(len(want)-10) {
			t.Fatalf("Seek from the end: %d, %v", pos, err)
		}
	}
	for name, parts := range map[string][]part{
		"plain":  {{2500 << 10, nil}, {300 << 10, nil}, {1500 << 10, []WriterOption{simd}}},
		"padded": {{2500 << 10, []WriterOption{pad}}, {300 << 10, []WriterOption{pad, simd}}, {1500 << 10, []WriterOption{pad}}},
		"dicts": {{1500 << 10, nil}, {2500 << 10, []WriterOption{WriterDict(d)}}, {200 << 10, []WriterOption{WriterDictID(d), simd}},
			{1200 << 10, []WriterOption{WriterDictID(d), pad}}, {300 << 10, nil}},
	} {
		t.Run(name, func(t *testing.T) {
			stream, want := build(t, parts)
			check(t, stream, want)
		})
	}
	t.Run("indexed", func(t *testing.T) {
		parts := []part{{1500 << 10, nil}, {300 << 10, []WriterOption{WriterAddIndex(false)}}}
		stream, want := build(t, parts)
		idx, err := IndexStream(bytes.NewReader(stream))
		if err != nil {
			t.Fatal(err)
		}
		last, data := build(t, []part{{1200 << 10, []WriterOption{WriterDict(d)}}})
		check(t, slices.Concat(stream, idx, last), slices.Concat(want, data))
	})
	// The data of an index may start with an empty stream, which is only its EOF chunk, with or without size 0.
	t.Run("empty stream first", func(t *testing.T) {
		first, want := build(t, []part{{1500 << 10, nil}})
		mid, data := build(t, []part{{300 << 10, []WriterOption{WriterAddIndex(false)}}})
		last, data2 := build(t, []part{{1200 << 10, []WriterOption{WriterDict(d)}}})
		for _, eof := range []string{"\x20\x00\x00\x00", "\x20\x01\x00\x00\x00", "\x20\x01\x00\x00\x05"} {
			mid := append([]byte(eof), mid...)
			// IndexStream rejects the size 5: the index of the chunk with size 0 has the same offsets.
			idx, err := IndexStream(bytes.NewReader(slices.Concat([]byte(eof[:4]), make([]byte, len(eof)-4), mid[len(eof):])))
			if err != nil {
				t.Fatal(err)
			}
			if eof[4:] == "\x05" {
				// An EOF chunk with another size starts no stream, so the index is one of all data before it.
				var ix Index
				if err := ix.LoadStream(bytes.NewReader(slices.Concat(first, mid, idx))); err != nil || ix.TotalUncompressed != int64(len(data)) {
					t.Fatalf("EOF chunk with a size: %d bytes, %v", ix.TotalUncompressed, err)
				}
				continue
			}
			check(t, slices.Concat(first, mid, idx), slices.Concat(want, data))
			check(t, slices.Concat(first, mid, idx, last), slices.Concat(want, data, data2))
		}
	})
	// A listed stream whose identifier differs in a reserved bit is corrupt to a start in it (SPEC_DICT.md A.3).
	// A read on into it from a start in the data of an index that lists no streams reads it as from the start of the file.
	t.Run("listed after a lenient start", func(t *testing.T) {
		first, want := build(t, []part{{1500 << 10, nil}})
		last, _ := build(t, []part{{300 << 10, []WriterOption{WriterDict(d)}}})
		stream := slices.Concat(first, last)
		stream[len(first)+chunkHeaderSize+len(magicBody)] ^= 0x10
		for _, off := range []int64{int64(len(want)) - 1000, int64(len(want)) + 1000} {
			rs, err := NewReader(bytes.NewReader(stream), ReaderDicts(d)).ReadSeeker(nil)
			if err != nil {
				t.Fatal(err)
			}
			_, err = rs.ReadAt(make([]byte, 2000), off)
			if readOn := off < int64(len(want)); readOn && err != nil || !readOn && !errors.Is(err, ErrCorrupt) {
				t.Errorf("ReadAt(%d): got %v", off, err)
			}
		}
	})
	// The data of an index that lists streams may start with a stream that it doesn't list. Reads there start at the
	// implicit entry 0, 0 of that index, not at an entry before it, whose dictionary the reader doesn't have.
	t.Run("unlisted first stream", func(t *testing.T) {
		missing, err := NewDict(testDictRecords(9, 16<<10), -1)
		if err != nil {
			t.Fatal(err)
		}
		first, _ := build(t, []part{{1500 << 10, []WriterOption{WriterDictID(missing)}}})
		mid, want := build(t, []part{{300 << 10, []WriterOption{WriterAddIndex(false)}}, {1200 << 10, []WriterOption{WriterDict(d), WriterAddIndex(false)}}})
		b, err := IndexStream(bytes.NewReader(mid))
		if err != nil {
			t.Fatal(err)
		}
		var ix Index
		if _, err := ix.Load(b); err != nil || len(ix.Streams) != 2 {
			t.Fatalf("%d streams listed, %v", len(ix.Streams), err)
		}
		ix.Streams = ix.Streams[1:]
		ix.Offsets = slices.DeleteFunc(ix.Offsets, func(e OffsetPair) bool { return e.CompressedOffset < ix.Streams[0].Offset })
		stream := slices.Concat(first, mid, ix.appendTo(nil, ix.TotalUncompressed, ix.TotalCompressed))
		rs, err := NewReader(bytes.NewReader(stream), ReaderDicts(d)).ReadSeeker(nil)
		if err != nil {
			t.Fatal(err)
		}
		base := rs.Index().TotalUncompressed - int64(len(want))
		got := make([]byte, 1000)
		for _, off := range []int64{0, 1000, 300<<10 - 500} {
			if _, err := rs.ReadAt(got, base+off); err != nil || !bytes.Equal(got, want[off:off+1000]) {
				t.Fatalf("ReadAt(%d): %v", base+off, err)
			}
		}
	})
	// Indexes may list streams without entries, which count to the limit of a join too.
	t.Run("too many streams", func(t *testing.T) {
		ss := make([]StreamInfo, maxIndexStreams)
		for k := range ss {
			ss[k] = testStreamInfo(int64(10*k), "\x00", 0, 0)
		}
		data := make([]byte, 10*len(ss))
		copy(data, makeHeader(1<<10, false, false))
		link := slices.Concat(data, testIndexBytes(int64(len(data)), ss))
		var file []byte
		for range 16*maxIndexEntries/len(ss) + 1 {
			file = append(file, link...)
		}
		var ix Index
		if err := ix.LoadStream(bytes.NewReader(file)); err == nil || !strings.Contains(err.Error(), "too many") {
			t.Fatalf("LoadStream of %d streams: %v", len(ix.Streams), err)
		}
	})
	// The first stream may have larger blocks than the reader takes: a start in another stream doesn't read them.
	t.Run("larger blocks first", func(t *testing.T) {
		first, _ := build(t, []part{{1500 << 10, []WriterOption{WriterBlockSize(1 << 20)}}})
		last, want := build(t, []part{{300 << 10, nil}})
		rs, err := NewReader(bytes.NewReader(slices.Concat(first, last)), ReaderMaxBlockSize(64<<10)).ReadSeeker(nil)
		if err != nil {
			t.Fatal(err)
		}
		base := rs.Index().TotalUncompressed - int64(len(want))
		got := make([]byte, 1000)
		if _, err := rs.ReadAt(got, base+1000); err != nil || !bytes.Equal(got, want[1000:2000]) {
			t.Fatalf("ReadAt(%d): %v", base+1000, err)
		}
		if _, err := rs.ReadAt(got, 1000); err == nil {
			t.Fatal("ReadAt(1000): no error for blocks larger than the reader takes")
		}
	})
	// S2 and Snappy streams with indexes join too.
	for name, opts := range map[string][]s2.WriterOption{"s2": nil, "snappy": {s2.WriterSnappyCompat()}} {
		t.Run(name, func(t *testing.T) {
			first := testDictRecords(20, 1500<<10)
			var buf bytes.Buffer
			w := s2.NewWriter(&buf, append(opts, s2.WriterConcurrency(1))...)
			if _, err := w.Write(first); err != nil || w.Close() != nil {
				t.Fatal(err)
			}
			idx, err := IndexStream(bytes.NewReader(buf.Bytes()))
			if err != nil {
				t.Fatal(err)
			}
			last, data := build(t, []part{{1200 << 10, []WriterOption{WriterDict(d)}}})
			check(t, slices.Concat(buf.Bytes(), idx, last), slices.Concat(first, data))
			// After a MinLZ stream, the S2 or Snappy stream ends without an EOF chunk, also where a seek starts in it.
			file, want := slices.Concat(last, buf.Bytes(), idx), slices.Concat(data, first)
			check(t, file, want)
			rs, err := NewReader(bytes.NewReader(file), ReaderFallback(true)).ReadSeeker(nil)
			if err != nil {
				t.Fatal(err)
			}
			if n, err := rs.ReadAt(make([]byte, 100), int64(len(want)-10)); n != 10 || err != io.EOF {
				t.Fatalf("ReadAt at the end, first: %d, %v", n, err)
			}
		})
	}
	// A load that fails on the index of the first stream leaves no part of the index: a retry loads all of it.
	t.Run("retry", func(t *testing.T) {
		first, _ := build(t, []part{{1500 << 10, nil}})
		second, want := build(t, []part{{1500 << 10, nil}})
		r := NewReader(&failReadOnce{ReadSeeker: bytes.NewReader(slices.Concat(first, second)), below: int64(len(first))})
		if _, err := r.ReadSeeker(nil); err == nil {
			t.Fatal("no error from the failed read")
		}
		rs, err := r.ReadSeeker(nil)
		if err != nil {
			t.Fatal(err)
		}
		if n, err := rs.Seek(0, io.SeekEnd); err != nil || n != int64(2*len(want)) {
			t.Fatalf("size %d, %v; want %d", n, err, 2*len(want))
		}
	})
	// Without the index of the streams before, the reader can't place the last one.
	for name, parts := range map[string][]part{
		"no index": {{1500 << 10, []WriterOption{WriterAddIndex(false)}}, {1500 << 10, nil}},
		"empty":    {{1500 << 10, nil}, {0, nil}, {1500 << 10, nil}},
	} {
		t.Run(name, func(t *testing.T) {
			stream, _ := build(t, parts)
			if _, err := NewReader(bytes.NewReader(stream)).ReadSeeker(nil); err == nil {
				t.Fatal("no error")
			}
		})
	}
	// The index before a stream must end where it starts: a trailer after a shorter index doesn't make it end there.
	t.Run("short index", func(t *testing.T) {
		first, _ := build(t, []part{{1500 << 10, []WriterOption{WriterAddIndex(false)}}})
		idx, err := IndexStream(bytes.NewReader(first))
		if err != nil {
			t.Fatal(err)
		}
		trailer := append(binary.LittleEndian.AppendUint32(nil, uint32(len(idx)+10)), IndexTrailer...)
		last, _ := build(t, []part{{1500 << 10, nil}})
		var ix Index
		if err := ix.LoadStream(bytes.NewReader(slices.Concat(first, idx, trailer, last))); err != ErrCorrupt {
			t.Fatalf("got %v, want %v", err, ErrCorrupt)
		}
	})
	// Without a compressed size, the index before a stream doesn't say where its streams start, which the error says.
	t.Run("unknown size", func(t *testing.T) {
		first, _ := build(t, []part{{1500 << 10, []WriterOption{WriterAddIndex(false)}}})
		idx, err := IndexStream(bytes.NewReader(first))
		if err != nil {
			t.Fatal(err)
		}
		var ix Index
		if _, err := ix.Load(idx); err != nil {
			t.Fatal(err)
		}
		last, _ := build(t, []part{{1500 << 10, nil}})
		err = ix.LoadStream(bytes.NewReader(slices.Concat(first, ix.appendTo(nil, ix.TotalUncompressed, -1), last)))
		if err == nil || !strings.Contains(err.Error(), "compressed size") {
			t.Fatalf("got %v, want an error about the compressed size", err)
		}
	})
}

// TestReadSeekerSIMDConcat seeks into concatenated streams with and without the SIMD flag.
// Index jumps skip the identifier of the target stream.
func TestReadSeekerSIMDConcat(t *testing.T) {
	a, b := seekTestData(400<<10, 1), seekTestData(300<<10, 2)
	want := slices.Concat(a, b)
	const n = 1000
	var offs []int
	for off := 0; off < len(want); off += 16 << 10 {
		offs = append(offs, off)
	}
	offs = append(offs, len(a)-n/2)
	slices.Sort(offs)
	for name, lv := range map[string][2]int{
		"minlz+simd": {LevelBalanced, LevelBalancedSIMD},
		"simd+minlz": {LevelBalancedSIMD, LevelBalanced},
	} {
		t.Run(name, func(t *testing.T) {
			stream := slices.Concat(seekTestStream(t, lv[0], a), seekTestStream(t, lv[1], b))
			idx, err := IndexStream(bytes.NewReader(stream))
			if err != nil {
				t.Fatal(err)
			}
			newRS := func() *ReadSeeker {
				rs, err := NewReader(bytes.NewReader(stream)).ReadSeeker(idx)
				if err != nil {
					t.Fatal(err)
				}
				return rs
			}
			got := make([]byte, n)
			// Each direction on a new reader: seeks go to either stream before and after
			// the read across the boundary has read the second identifier.
			rs := newRS()
			for _, off := range offs {
				m := min(n, len(want)-off)
				if _, err := rs.ReadAt(got[:m], int64(off)); err != nil {
					t.Fatalf("ReadAt(%d): %v", off, err)
				}
				if !bytes.Equal(got[:m], want[off:off+m]) {
					t.Fatalf("ReadAt(%d): wrong data", off)
				}
			}
			rs = newRS()
			for _, off := range slices.Backward(offs) {
				m := min(n, len(want)-off)
				if _, err := rs.Seek(int64(off), io.SeekStart); err != nil {
					t.Fatalf("Seek(%d): %v", off, err)
				}
				if _, err := io.ReadFull(rs, got[:m]); err != nil {
					t.Fatalf("Seek(%d): read: %v", off, err)
				}
				if !bytes.Equal(got[:m], want[off:off+m]) {
					t.Fatalf("Seek(%d): wrong data", off)
				}
			}
		})
	}
}

// TestReaderSIMDFlagStrict checks that reads still require the flag of the last identifier they read.
func TestReaderSIMDFlagStrict(t *testing.T) {
	a := seekTestData(200<<10, 1)
	simd := seekTestStream(t, LevelBalancedSIMD, a)
	noFlag := bytes.Clone(simd)
	noFlag[len(magicChunk)] &^= streamFlagSIMD
	if _, err := io.ReadAll(NewReader(bytes.NewReader(noFlag))); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("sequential read: got %v, want %v", err, ErrCorrupt)
	}

	// IndexStream rejects noFlag, so index the stream with the flag; the offsets are the same.
	idx, err := IndexStream(bytes.NewReader(slices.Concat(simd, simd)))
	if err != nil {
		t.Fatal(err)
	}
	rs, err := NewReader(bytes.NewReader(slices.Concat(simd, noFlag))).ReadSeeker(idx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rs.ReadAt(make([]byte, 1000), int64(len(a)-500)); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("read on into a stream without the flag: got %v, want %v", err, ErrCorrupt)
	}
}

// TestReadSeekerConcatOffsets checks that offsets count from the first stream, and that an index jump
// into a later stream accepts its larger blocks and checks its EOF chunk.
func TestReadSeekerConcatOffsets(t *testing.T) {
	a, b := seekTestData(300<<10, 1), seekTestData(1000<<10, 2)
	// An uncompressed chunk larger than a Snappy stream allows.
	rand.New(rand.NewSource(3)).Read(b[768<<10:])
	want := slices.Concat(a, b)
	var large, snappy bytes.Buffer
	for w, data := range map[io.WriteCloser][]byte{
		NewWriter(&large, WriterBlockSize(256<<10), WriterConcurrency(1)):       b,
		s2.NewWriter(&snappy, s2.WriterSnappyCompat(), s2.WriterConcurrency(1)): a,
	} {
		if _, err := w.Write(data); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
	}
	for name, tc := range map[string]struct {
		a, b     []byte
		fallback bool
	}{
		"equal":  {seekTestStream(t, LevelBalanced, a), seekTestStream(t, LevelBalancedSIMD, b), false},
		"larger": {seekTestStream(t, LevelBalanced, a), large.Bytes(), false},
		"snappy": {snappy.Bytes(), large.Bytes(), true},
	} {
		t.Run(name, func(t *testing.T) {
			stream := slices.Concat(tc.a, tc.b)
			idx, err := IndexStream(bytes.NewReader(stream))
			if err != nil {
				t.Fatal(err)
			}
			newRS := func() *ReadSeeker {
				rs, err := NewReader(bytes.NewReader(stream), ReaderFallback(tc.fallback)).ReadSeeker(idx)
				if err != nil {
					t.Fatal(err)
				}
				return rs
			}
			rs := newRS()
			got := make([]byte, 1000)
			off := len(a) - len(got)/2
			if _, err := rs.ReadAt(got, int64(off)); err != nil || !bytes.Equal(got, want[off:off+len(got)]) {
				t.Fatalf("ReadAt(%d): %v", off, err)
			}
			if pos, err := rs.Seek(0, io.SeekCurrent); err != nil || pos != int64(off+len(got)) {
				t.Fatalf("position after ReadAt(%d): got %d, %v; want %d", off, pos, err, off+len(got))
			}
			if _, err := rs.ReadAt(got, 10); err != nil || !bytes.Equal(got, want[10:10+len(got)]) {
				t.Fatalf("ReadAt(10) after the second stream: %v", err)
			}
			// Read and WriteTo from an index jump into the second block of the second stream
			// to its EOF chunk, on readers that have only read the first identifier. Then seek to the end.
			off = len(a) + 256<<10 + 1000
			for _, writeTo := range []bool{false, true} {
				rs := newRS()
				if _, err := rs.Seek(int64(off), io.SeekStart); err != nil {
					t.Fatalf("Seek(%d): %v", off, err)
				}
				var src io.Reader = struct{ io.Reader }{rs}
				if writeTo {
					src = rs
				}
				var out bytes.Buffer
				if _, err := io.Copy(&out, src); err != nil || !bytes.Equal(out.Bytes(), want[off:]) {
					t.Fatalf("from %d, WriteTo %v: %v", off, writeTo, err)
				}
				if pos, err := rs.Seek(0, io.SeekEnd); err != nil || pos != int64(len(want)) {
					t.Fatalf("Seek to end: got %d, %v; want %d", pos, err, len(want))
				}
				if n, err := rs.Read(got); n != 0 || err != io.EOF {
					t.Fatalf("Read at end: got %d, %v", n, err)
				}
			}
		})
	}
}

// TestReadSeekerJumpSingleStream checks that a seek into a single stream still detects a missing block
// at its EOF chunk, and doesn't size the WriteTo buffers for larger blocks than the stream has.
func TestReadSeekerJumpSingleStream(t *testing.T) {
	data := seekTestData(1<<20, 1)
	stream := seekTestStream(t, LevelBalanced, data)
	idx, err := IndexStream(bytes.NewReader(stream))
	if err != nil {
		t.Fatal(err)
	}
	const off = 300 << 10
	rs, err := NewReader(bytes.NewReader(stream)).ReadSeeker(idx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rs.Seek(off, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	var out bytes.Buffer
	out.Grow(len(data) - off)
	if _, err := io.Copy(&out, rs); err != nil || !bytes.Equal(out.Bytes(), data[off:]) {
		t.Fatalf("WriteTo: %v", err)
	}
	runtime.ReadMemStats(&after)
	// About 2 MiB for 64 KiB blocks; buffers for the largest blocks allowed would take over 100 MiB.
	if alloc := after.TotalAlloc - before.TotalAlloc; alloc > 16<<20 {
		t.Errorf("WriteTo after Seek allocated %d bytes", alloc)
	}

	// Drop the last data chunk; the index of the result stays valid up to it.
	last, end := 0, 0
	for pos := 0; stream[pos] != chunkTypeEOF; pos = end {
		last, end = pos, pos+chunkHeaderSize+(int(stream[pos+1])|int(stream[pos+2])<<8|int(stream[pos+3])<<16)
	}
	short := slices.Delete(bytes.Clone(stream), last, end)
	rs, err = NewReader(bytes.NewReader(short)).ReadSeeker(idx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rs.Seek(off, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadAll(rs); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("missing block: got %v, want %v", err, ErrCorrupt)
	}
}

// TestReadSeekerJumpDropsBlock checks that an index jump drops the decoded block,
// so a read just before the jump target isn't served from it.
func TestReadSeekerJumpDropsBlock(t *testing.T) {
	data := seekTestData(3<<20, 1)
	stream := seekTestStream(t, LevelBalanced, data)
	idx, err := IndexStream(bytes.NewReader(stream))
	if err != nil {
		t.Fatal(err)
	}
	got := make([]byte, 100)
	// Decode a block before the jump target, or after it. Seeking exactly to an entry doesn't decode.
	for _, first := range []int64{0, int64(len(data) - 1000)} {
		rs, err := NewReader(bytes.NewReader(stream)).ReadSeeker(idx)
		if err != nil {
			t.Fatal(err)
		}
		_, u, err := rs.index.Find(int64(len(data) / 2))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := rs.ReadAt(got, first); err != nil {
			t.Fatal(err)
		}
		if _, err := rs.Seek(u, io.SeekStart); err != nil {
			t.Fatal(err)
		}
		off := u - int64(len(got))
		if _, err := rs.ReadAt(got, off); err != nil || !bytes.Equal(got, data[off:off+int64(len(got))]) {
			t.Errorf("ReadAt(%d) after reading at %d and Seek(%d): %v", off, first, u, err)
		}
	}
}

type countSeeks struct {
	*bytes.Reader
	n int
}

func (c *countSeeks) Seek(offset int64, whence int) (int64, error) {
	c.n++
	return c.Reader.Seek(offset, whence)
}

// TestReadSeekerSeekBlockEnd checks that a seek to the end of the decoded block, or to the
// position after an index jump, doesn't seek the source, which is already there.
// Back-to-back ReadAt calls would otherwise read again from the index entry before each.
func TestReadSeekerSeekBlockEnd(t *testing.T) {
	const bs = 64 << 10
	data := seekTestData(1<<20, 2)
	stream := seekTestStream(t, LevelBalanced, data)
	idx, err := IndexStream(bytes.NewReader(stream))
	if err != nil {
		t.Fatal(err)
	}
	src := &countSeeks{Reader: bytes.NewReader(stream)}
	rs, err := NewReader(src).ReadSeeker(idx)
	if err != nil {
		t.Fatal(err)
	}
	got := make([]byte, bs)
	for off := 0; off < len(data); off += bs {
		if off == bs {
			// The first ReadAt seeks to the start to read the stream identifier.
			src.n = 0
		}
		if _, err := rs.ReadAt(got, int64(off)); err != nil || !bytes.Equal(got, data[off:off+bs]) {
			t.Fatalf("ReadAt(%d): %v", off, err)
		}
	}
	if src.n != 0 {
		t.Errorf("ReadAt at block ends sought the source %d times", src.n)
	}

	_, u, err := rs.index.Find(int64(len(data) / 2))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rs.Seek(u, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	src.n = 0
	if _, err := rs.ReadAt(got, u); err != nil || !bytes.Equal(got, data[u:u+bs]) {
		t.Fatalf("ReadAt(%d) after Seek(%d): %v", u, u, err)
	}
	if src.n != 0 {
		t.Errorf("ReadAt(%d) after Seek(%d) sought the source %d times", u, u, src.n)
	}
}

// TestReadSeekerSourceAtEnd checks that the first ReadAt reads from the start of the file,
// also when the source is at its end, as after writing the file, or at a block in the middle,
// and with ReaderIgnoreStreamIdentifier.
func TestReadSeekerSourceAtEnd(t *testing.T) {
	data := testDictRecords(1, 200<<10)
	d, err := NewDict(testDictRecords(2, 16<<10), -1)
	if err != nil {
		t.Fatal(err)
	}
	for _, dict := range []bool{false, true} {
		opts := []WriterOption{WriterAddIndex(true), WriterBlockSize(64 << 10)}
		if dict {
			opts = append(opts, WriterDict(d))
		}
		stream := testDictStream(t, data, 1, opts...)
		next := func(at int) int {
			return at + 4 + int(stream[at+1]) + int(stream[at+2])<<8 + int(stream[at+3])<<16
		}
		// Without a dictionary, the second chunk is a block that decodes without error at the wrong offset.
		for _, at := range []int64{int64(len(stream)), int64(next(next(0)))} {
			for _, ignore := range []bool{false, true} {
				src := bytes.NewReader(stream)
				if _, err := src.Seek(at, io.SeekStart); err != nil {
					t.Fatal(err)
				}
				var ropts []ReaderOption
				if ignore {
					ropts = append(ropts, ReaderIgnoreStreamIdentifier())
				}
				rs, err := NewReader(src, ropts...).ReadSeeker(nil)
				if err != nil {
					t.Fatal(err)
				}
				got := make([]byte, 5)
				if _, err := rs.ReadAt(got, 0); err != nil || !bytes.Equal(got, data[:5]) {
					t.Errorf("dict %v, source at %d, ignore stream identifier %v: ReadAt(0) = %q, %v; want %q",
						dict, at, ignore, got, err, data[:5])
				}
			}
		}
	}
}

// TestReadSeekerSkipDictMissing checks that a seek that skips from an entry into a later stream whose dictionary
// is missing leaves the reader where it was.
func TestReadSeekerSkipDictMissing(t *testing.T) {
	d, err := NewDict(testDictRecords(1, 16<<10), -1)
	if err != nil {
		t.Fatal(err)
	}
	a, b := testDictRecords(2, 100<<10), testDictRecords(3, 100<<10)
	stream := slices.Concat(testDictStream(t, a, 1, WriterBlockSize(32<<10)), testDictStream(t, b, 1, WriterBlockSize(32<<10), WriterDictID(d)))
	want := slices.Concat(a, b)
	idx, err := IndexStream(bytes.NewReader(stream))
	if err != nil {
		t.Fatal(err)
	}
	off := int64(len(a) + 1000)
	for _, dicts := range [][]*Dict{nil, {d}} {
		rs, err := NewReader(bytes.NewReader(stream), ReaderDicts(dicts...)).ReadSeeker(idx)
		if err != nil {
			t.Fatal(err)
		}
		if e, err := rs.index.FindEntry(off); err != nil || e.UncompressedOffset >= int64(len(a)) {
			t.Fatalf("entry %+v, %v: want one in the first stream", e, err)
		}
		if _, err := rs.Seek(7, io.SeekStart); err != nil {
			t.Fatal(err)
		}
		_, err = rs.Seek(off, io.SeekStart)
		at := int64(7)
		if dicts != nil {
			at = off
		}
		if dicts == nil && !errors.Is(err, ErrDictMissing) || dicts != nil && err != nil {
			t.Fatalf("dicts %d: Seek(%d): %v", len(dicts), off, err)
		}
		if c, err := rs.ReadByte(); err != nil || c != want[at] {
			t.Fatalf("dicts %d: ReadByte after the seek: %q, %v; want %q", len(dicts), c, err, want[at])
		}
		if pos, err := rs.Seek(0, io.SeekCurrent); err != nil || pos != at+1 {
			t.Fatalf("dicts %d: position %d, %v; want %d", len(dicts), pos, err, at+1)
		}
	}
}

var errSeekBack = errors.New("seek failed")

// failSeekBack fails the first seek to offset at, which is -1 until set.
type failSeekBack struct {
	*bytes.Reader
	at int64
}

func (f *failSeekBack) Seek(offset int64, whence int) (int64, error) {
	if whence == io.SeekStart && offset == f.at {
		f.at = -1
		return 0, errSeekBack
	}
	return f.Reader.Seek(offset, whence)
}

// TestReadSeekerSeekBackFails checks that a reader whose source can't go back after a seek read the start of a listed
// stream stays stopped, as it would read on from there.
func TestReadSeekerSeekBackFails(t *testing.T) {
	d, err := NewDict(testDictRecords(1, 16<<10), -1)
	if err != nil {
		t.Fatal(err)
	}
	a, b := testDictRecords(2, 100<<10), testDictRecords(3, 100<<10)
	opts := []WriterOption{WriterBlockSize(32 << 10), WriterDict(d)}
	stream := slices.Concat(testDictStream(t, a, 1, opts...), testDictStream(t, b, 1, opts...))
	idx, err := IndexStream(bytes.NewReader(stream))
	if err != nil {
		t.Fatal(err)
	}
	src := &failSeekBack{Reader: bytes.NewReader(stream), at: -1}
	rs, err := NewReader(src).ReadSeeker(idx)
	if err != nil {
		t.Fatal(err)
	}
	got := make([]byte, 1000)
	if _, err := io.ReadFull(rs, got); err != nil {
		t.Fatal(err)
	}
	src.at, _ = src.Reader.Seek(0, io.SeekCurrent)
	if _, err := rs.Seek(int64(len(a)+1000), io.SeekStart); err == nil {
		t.Fatal("Seek: no error")
	}
	if n, err := io.ReadFull(rs, make([]byte, len(a))); n != 0 || !errors.Is(err, errSeekBack) {
		t.Fatalf("read %d bytes after the failed seek: %v", n, err)
	}
}

// TestReadSeekerLoadSeekBackFails checks that a reader whose source can't go back after ReadSeeker read the index at its
// end stays stopped, also after a ReadSeeker that succeeds: it would read on from the end, and return no data.
func TestReadSeekerLoadSeekBackFails(t *testing.T) {
	var buf bytes.Buffer
	w := NewWriter(&buf, WriterAddIndex(true), WriterBlockSize(32<<10))
	if _, err := w.Write(testDictRecords(2, 100<<10)); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	r := NewReader(&failSeekBack{Reader: bytes.NewReader(buf.Bytes()), at: 0})
	if _, err := r.ReadSeeker(nil); err == nil {
		t.Fatal("ReadSeeker: no error")
	}
	rs, err := r.ReadSeeker(nil)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := io.ReadAll(struct{ io.Reader }{rs}); err == nil {
		t.Fatalf("read %d bytes without an error", len(got))
	}
}

// TestReadSeekerLenientSeekFails checks that a reader that started at a listed entry reads on from there after a seek
// to an entry in the data of a joined index that lists none, which fails without moving the source.
func TestReadSeekerLenientSeekFails(t *testing.T) {
	d, err := NewDict(testDictRecords(1, 16<<10), -1)
	if err != nil {
		t.Fatal(err)
	}
	a, b, c := testDictRecords(2, 1500<<10), testDictRecords(3, 1500<<10), testDictRecords(4, 1500<<10)
	opts := []WriterOption{WriterBlockSize(64 << 10), WriterDict(d)}
	sa := testDictStream(t, a, 1, opts...)
	listed := slices.Concat(sa, testDictStream(t, b, 1, opts...))
	idx, err := IndexStream(bytes.NewReader(listed))
	if err != nil {
		t.Fatal(err)
	}
	file := slices.Concat(listed, idx, testDictStream(t, c, 1, WriterBlockSize(64<<10), WriterAddIndex(true)))
	src := &failSeekBack{Reader: bytes.NewReader(file), at: -1}
	rs, err := NewReader(src).ReadSeeker(nil)
	if err != nil {
		t.Fatal(err)
	}
	if n := len(rs.Index().Streams); n != 2 {
		t.Fatalf("%d streams listed, want 2", n)
	}
	if _, err := rs.Seek(1000, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	off := int64(len(a) + len(b) + 1000)
	e, err := rs.Index().FindEntry(off)
	if err != nil || e.Stream != nil {
		t.Fatalf("entry %+v, %v: want one without a listed stream", e, err)
	}
	src.at = e.CompressedOffset
	if pos, err := rs.Seek(off, io.SeekStart); !errors.Is(err, errSeekBack) || pos != 1000 {
		t.Fatalf("Seek(%d): %d, %v", off, pos, err)
	}
	if got, err := io.ReadAll(rs); err != nil || !bytes.Equal(got, slices.Concat(a, b, c)[1000:]) {
		t.Fatalf("read on after the failed seek: %d bytes, %v", len(got), err)
	}
}

// TestReadSeekerStoppedDictMissing checks that a reader stopped at a missing dictionary stays stopped there after a seek
// that skips from an entry into a stream whose dictionary is missing too.
func TestReadSeekerStoppedDictMissing(t *testing.T) {
	var dicts []*Dict
	for i := range 2 {
		d, err := NewDict(testDictRecords(int64(1+i), 16<<10), -1)
		if err != nil {
			t.Fatal(err)
		}
		dicts = append(dicts, d)
	}
	var stream []byte
	var sizes []int
	for i, p := range []struct {
		n   int
		opt WriterOption
	}{{96 << 10, nil}, {100 << 10, WriterDictID(dicts[0])}, {300 << 10, nil}, {1000, WriterDictID(dicts[1])}, {100 << 10, nil}} {
		opts := []WriterOption{WriterBlockSize(32 << 10)}
		if p.opt != nil {
			opts = append(opts, p.opt)
		}
		stream, sizes = append(stream, testDictStream(t, testDictRecords(int64(10+i), p.n), 1, opts...)...), append(sizes, p.n)
	}
	idx, err := IndexStream(bytes.NewReader(stream))
	if err != nil {
		t.Fatal(err)
	}
	rs, err := NewReader(bytes.NewReader(stream)).ReadSeeker(idx)
	if err != nil {
		t.Fatal(err)
	}
	var missing DictMissingError
	if _, err := io.ReadAll(rs); !errors.As(err, &missing) || missing.ID != dicts[0].ID() {
		t.Fatalf("read: %v", err)
	}
	// The first stream is whole blocks, so an entry starts the second, where the seek back fails.
	if e, err := rs.index.FindEntry(int64(sizes[0])); err != nil || e.UncompressedOffset != int64(sizes[0]) {
		t.Fatalf("entry %+v, %v: want one at the second stream", e, err)
	}
	// In the short stream, which the seek reaches from an entry before it.
	off := int64(sizes[0] + sizes[1] + sizes[2] + 500)
	if e, err := rs.index.FindEntry(off); err != nil || e.UncompressedOffset < int64(sizes[0]+sizes[1]) || e.UncompressedOffset >= int64(sizes[0]+sizes[1]+sizes[2]) {
		t.Fatalf("entry %+v, %v: want one in the stream before", e, err)
	}
	if pos, err := rs.Seek(off, io.SeekStart); !errors.As(err, &missing) || missing.ID != dicts[1].ID() || pos != int64(sizes[0]) {
		t.Fatalf("Seek(%d): %d, %v; want %d", off, pos, err, sizes[0])
	}
	if n, err := rs.Read(make([]byte, 10)); n != 0 || !errors.As(err, &missing) || missing.ID != dicts[0].ID() {
		t.Fatalf("read %d bytes after the seek: %v", n, err)
	}
}

// TestReadSeekerResolverEOF checks that an error of the dictionary resolver that wraps io.EOF stops a ReadSeeker
// as other errors of the resolver do: a seek, also in the block read before it, returns it and reads nothing.
func TestReadSeekerResolverEOF(t *testing.T) {
	d, err := NewDict(testDictRecords(1, 16<<10), -1)
	if err != nil {
		t.Fatal(err)
	}
	a := testDictRecords(2, 100<<10)
	stream := slices.Concat(testDictStream(t, a, 1, WriterBlockSize(32<<10)),
		testDictStream(t, testDictRecords(3, 100<<10), 1, WriterBlockSize(32<<10), WriterDictID(d)))
	idx, err := IndexStream(bytes.NewReader(stream))
	if err != nil {
		t.Fatal(err)
	}
	errFetch := fmt.Errorf("fetching the dictionary: %w", io.EOF)
	rs, err := NewReader(bytes.NewReader(stream), ReaderDictResolver(func(uint64) (*Dict, error) { return nil, errFetch })).ReadSeeker(idx)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := io.ReadAll(rs); err != errFetch || !bytes.Equal(got, a) {
		t.Fatalf("read %d bytes: %v; want %d, %v", len(got), err, len(a), errFetch)
	}
	for _, off := range []int64{-10, 0} {
		if _, err := rs.Seek(off, io.SeekCurrent); err != errFetch {
			t.Fatalf("Seek(%d): %v", off, err)
		}
		if n, err := rs.Read(make([]byte, 10)); n != 0 || err != errFetch {
			t.Fatalf("read %d bytes after Seek(%d): %v", n, off, err)
		}
	}
}

// TestReaderS2AfterMinLZ checks that an S2 stream with larger blocks than the MinLZ stream
// before it is accepted, and that S2 blocks advance the offset when decoded concurrently.
func TestReaderS2AfterMinLZ(t *testing.T) {
	a, b := seekTestData(200<<10, 4), seekTestData(600<<10, 5)
	var sa, sb bytes.Buffer
	for w, data := range map[io.WriteCloser][]byte{
		NewWriter(&sa, WriterBlockSize(64<<10), WriterConcurrency(1)):                                a,
		s2.NewWriter(&sb, s2.WriterBlockSize(256<<10), s2.WriterConcurrency(1), s2.WriterAddIndex()): b,
	} {
		if _, err := w.Write(data); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
	}
	stream, want := slices.Concat(sa.Bytes(), sb.Bytes()), slices.Concat(a, b)
	got, err := io.ReadAll(NewReader(bytes.NewReader(stream), ReaderFallback(true)))
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("Read: %v", err)
	}
	var out bytes.Buffer
	if _, err := NewReader(bytes.NewReader(stream), ReaderFallback(true)).DecodeConcurrent(&out, 4); err != nil || !bytes.Equal(out.Bytes(), want) {
		t.Fatalf("DecodeConcurrent: %v", err)
	}
	r := NewReader(bytes.NewReader(stream), ReaderFallback(true))
	if err := r.Skip(int64(len(a) + 300<<10)); err != nil {
		t.Fatalf("Skip: %v", err)
	}
	if got, err := io.ReadAll(r); err != nil || !bytes.Equal(got, want[len(a)+300<<10:]) {
		t.Fatalf("Read after Skip: %v", err)
	}

	rs, err := NewReader(bytes.NewReader(sb.Bytes()), ReaderFallback(true)).ReadSeeker(nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rs.WriteTo(io.Discard); err != nil {
		t.Fatal(err)
	}
	if pos, err := rs.Seek(0, io.SeekCurrent); err != nil || pos != int64(len(b)) {
		t.Fatalf("Seek(0, SeekCurrent) after WriteTo = %d, %v; want %d", pos, err, len(b))
	}
}

// testSeekRead checks ReadAt at offs of rs against want.
func testSeekRead(t *testing.T, name string, rs *ReadSeeker, want []byte, offs ...int64) {
	t.Helper()
	got := make([]byte, 1000)
	for _, off := range offs {
		if off >= int64(len(want)) {
			continue
		}
		m := min(int64(len(got)), int64(len(want))-off)
		if n, err := rs.ReadAt(got[:m], off); err != nil && err != io.EOF || !bytes.Equal(got[:n], want[off:off+m]) {
			t.Fatalf("%s: ReadAt(%d): %v", name, off, err)
		}
	}
}

// testIndexDecode checks that Index.NewReader and the reference decode file from each entry of index, a whole index
// chunk, with the application's dictionaries app: to the end of want, the output of file, unless a stream from the
// entry's on that the index lists names a dictionary by ID that app lacks, where both stop at the start of the first
// such stream, or output nothing in it, and report its dictionary missing. It also checks that seeks to offs in both
// directions with ReadSeeker and Index.NewReader read want.
func testIndexDecode(t *testing.T, name string, file, index, want []byte, offs []int64, app ...*Dict) {
	t.Helper()
	var ix Index
	if _, err := ix.Load(index); err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	ref, err := reference.LoadIndex(index)
	if err != nil {
		t.Fatalf("%s: reference: %v", name, err)
	}
	have := map[uint64]bool{}
	for _, d := range app {
		have[d.ID()] = true
	}
	rds := testRefDicts(t, app)
	for n, e := range ix.Offsets {
		got, err := testEntryRead(t, &ix, file, e.UncompressedOffset, app...)
		rgot, rerr := ref.DecodeEntry(file, n, rds)
		// The entry is in the last stream listed at or before it.
		k := 0
		for k+1 < len(ix.Streams) && ix.Streams[k+1].Offset <= e.CompressedOffset {
			k++
		}
		var stop *StreamInfo
		for i := k; i < len(ix.Streams) && stop == nil; i++ {
			if s := &ix.Streams[i]; s.HasDict && s.DictSize == 0 && !have[s.DictID] {
				stop = s
			}
		}
		end := int64(len(want))
		if stop != nil {
			end = e.UncompressedOffset
			if stop.Offset > e.CompressedOffset {
				// IndexStream sums the sizes of the blocks before the stream without decoding them, so without dictionaries.
				var before Index
				idx, err := IndexStream(bytes.NewReader(file[:stop.Offset]))
				if _, lerr := before.Load(idx); err != nil || lerr != nil {
					t.Fatalf("%s: index before offset %d: %v, %v", name, stop.Offset, err, lerr)
				}
				end = before.TotalUncompressed
			}
		}
		var missing DictMissingError
		var rmissing reference.DictMissingError
		switch {
		case stop == nil && (err != nil || rerr != nil):
			t.Fatalf("%s, entry %d: %v, reference: %v", name, n, err, rerr)
		case stop != nil && (!errors.As(err, &missing) || !errors.As(rerr, &rmissing) || missing.ID != stop.DictID || rmissing.ID != stop.DictID):
			t.Fatalf("%s, entry %d: %v, reference: %v, want dictionary %s missing", name, n, err, rerr, dictIDString(stop.DictID))
		case !bytes.Equal(got, rgot):
			t.Fatalf("%s, entry %d: %d bytes, reference %d bytes", name, n, len(got), len(rgot))
		case !bytes.Equal(got, want[e.UncompressedOffset:end]):
			t.Fatalf("%s, entry %d: wrong output", name, n)
		}
	}
	offs = slices.Clone(offs)
	for range 2 {
		rs, err := NewReader(bytes.NewReader(file), ReaderDicts(app...)).ReadSeeker(index)
		if err != nil {
			t.Fatal(err)
		}
		testSeekRead(t, name, rs, want, offs...)
		for _, off := range offs {
			m := min(1000, int64(len(want))-off)
			r, err := ix.NewReader(bytes.NewReader(file), off, ReaderDicts(app...))
			if err != nil {
				t.Fatalf("%s: NewReader(%d): %v", name, off, err)
			}
			got := make([]byte, m)
			if _, err := io.ReadFull(r, got); err != nil || !bytes.Equal(got, want[off:off+m]) {
				t.Fatalf("%s: NewReader(%d): %v", name, off, err)
			}
		}
		slices.Reverse(offs)
	}
}

// testEntryRead returns the output of file read to its end with Index.NewReader from the offset.
// AppendTo from there must give the same, and fail or succeed alike, with the same missing dictionary if one is,
// unless the offset is inside a block, where it can't start.
func testEntryRead(t testing.TB, ix *Index, file []byte, off int64, dicts ...*Dict) ([]byte, error) {
	t.Helper()
	newReader := func() (*Reader, error) { return ix.NewReader(bytes.NewReader(file), off, ReaderDicts(dicts...)) }
	r, err := newReader()
	if err != nil {
		return nil, err
	}
	whole := r.i == r.j
	got, err := io.ReadAll(struct{ io.Reader }{r})
	if whole {
		r, _ := newReader()
		app, aerr := r.AppendTo(nil, -1, 2)
		var missing, amissing DictMissingError
		if (aerr == nil) != (err == nil) || !bytes.Equal(app, got) ||
			errors.As(err, &missing) && (!errors.As(aerr, &amissing) || amissing.ID != missing.ID) {
			t.Errorf("AppendTo from %d: %d bytes, %v; Read: %d bytes, %v", off, len(app), aerr, len(got), err)
		}
	}
	return got, err
}

// TestReadSeekerDict seeks with ReadSeeker and Index.NewReader into concatenated streams with dictionaries,
// embedded and named by ID, and without one, through indexes that list the streams (SPEC_DICT.md 3.4),
// and decodes from each entry as the reference does.
func TestReadSeekerDict(t *testing.T) {
	newDict := func(seed int64) *Dict {
		d, err := NewDict(testDictRecords(seed, 16<<10), -1)
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	dA, dC := newDict(1), newDict(3)
	dB := testPhraseDict(t, testDictRecords(2, 16<<10), 100, testDictRecordEntries())
	type part struct {
		d     *Dict
		byID  bool
		level int
		size  int // of the input, 200 KiB if 0
	}
	// build returns the streams of parts, their output, and the uncompressed and compressed offsets where each starts.
	build := func(parts ...part) (stream, want []byte, starts, cstarts []int64) {
		for i, p := range parts {
			if p.size == 0 {
				p.size = 200 << 10
			}
			data := testDictRecords(int64(20+i), p.size)
			opts := []WriterOption{WriterLevel(p.level), WriterBlockSize(32 << 10), WriterConcurrency(2)}
			switch {
			case p.d != nil && p.byID:
				opts = append(opts, WriterDictID(p.d))
			case p.d != nil:
				opts = append(opts, WriterDict(p.d))
			}
			starts, cstarts = append(starts, int64(len(want))), append(cstarts, int64(len(stream)))
			stream, want = append(stream, testDictStream(t, data, i%4, opts...)...), append(want, data...)
		}
		return stream, want, starts, cstarts
	}
	newRS := func(stream, index []byte, opts ...ReaderOption) *ReadSeeker {
		rs, err := NewReader(bytes.NewReader(stream), opts...).ReadSeeker(index)
		if err != nil {
			t.Fatal(err)
		}
		return rs
	}
	// index returns the index that IndexStream makes of stream, which must list the streams at cstarts[k] for k in listed,
	// the index loaded, and the offsets of its entries and of 777 bytes after them.
	index := func(stream []byte, cstarts []int64, listed ...int) ([]byte, Index, []int64) {
		t.Helper()
		b, err := IndexStream(bytes.NewReader(stream))
		if err != nil {
			t.Fatal(err)
		}
		var ix Index
		if _, err := ix.Load(b); err != nil || b[0] != chunkTypeIndexDict {
			t.Fatalf("index chunk 0x%x: %v", b[0], err)
		}
		var offs []int64
		for k, s := range ix.Streams {
			if k >= len(listed) || s.Offset != cstarts[listed[k]] {
				t.Fatalf("stream %d at %d, want stream %d", k, s.Offset, listed[min(k, len(listed)-1)])
			}
		}
		if len(ix.Streams) != len(listed) {
			t.Fatalf("%d streams listed, want %d", len(ix.Streams), len(listed))
		}
		for _, e := range ix.Offsets {
			offs = append(offs, e.UncompressedOffset, e.UncompressedOffset+777)
		}
		return b, ix, offs
	}

	// Mixed streams, which name A and B by ID after and before others embed them, and need them from the application.
	stream, want, starts, cstarts := build(part{dA, false, LevelFastest, 0}, part{nil, false, LevelBalanced, 0},
		part{dB, true, LevelFastestSIMD, 0}, part{dA, true, LevelSmallest, 0}, part{dB, false, LevelBalancedSIMD, 0})
	idx, ix, offs := index(stream, cstarts, 0, 1, 2, 3, 4)
	for k, s := range ix.Streams {
		d, size := []*Dict{dA, nil, dB, dA, dB}[k], 0
		if k == 0 || k == 4 {
			// Without the comment of dB.
			size = chunkHeaderSize + len(d.bare)
		}
		if s.HasDict != (d != nil) || d != nil && (s.DictID != d.ID() || s.DictSize != size) || s.SIMD != (k == 2 || k == 4) {
			t.Fatalf("stream %d: %+v", k, s)
		}
	}
	if len(offs) < 40 {
		t.Fatalf("%d entries", len(ix.Offsets))
	}
	for i := range ix.Offsets {
		if ref := testRefEntry(t, stream, idx, i, dA, dB); ref != nil && !bytes.Equal(ref, want[ix.Offsets[i].UncompressedOffset:]) {
			t.Fatalf("reference from entry %d: mismatch", i)
		}
	}
	testIndexDecode(t, "mixed", stream, idx, want, offs, dA, dB)

	// After a seek into the stream without a dictionary, reads go on into the streams after it.
	off := starts[1] + 1000
	for _, writeTo := range []bool{false, true} {
		rs := newRS(stream, idx, ReaderDicts(dA, dB))
		if _, err := rs.Seek(off, io.SeekStart); err != nil {
			t.Fatal(err)
		}
		var src io.Reader = struct{ io.Reader }{rs}
		if writeTo {
			src = rs
		}
		var out bytes.Buffer
		if _, err := io.Copy(&out, src); err != nil || !bytes.Equal(out.Bytes(), want[off:]) {
			t.Fatalf("read on from %d, WriteTo %v: %v", off, writeTo, err)
		}
	}
	// A ReadSeeker that fails to load an index leaves the index of Index.NewReader, which reads go on with.
	r, err := ix.NewReader(bytes.NewReader(stream), off, ReaderDicts(dA, dB))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.ReadSeeker([]byte{chunkTypeIndexDict, 0, 0, 0}); err == nil {
		t.Fatal("ReadSeeker loaded a bad index")
	}
	if got, err := io.ReadAll(struct{ io.Reader }{r}); err != nil || !bytes.Equal(got, want[off:]) {
		t.Fatalf("read on after a failed ReadSeeker: %v", err)
	}
	// A ReadSeeker that loads another index reads on as before: after a start in stream 0, a 0x40 index with entries
	// in stream 1 plays no part in the read into stream 1.
	var plain Index
	if _, err := plain.Load(idx); err != nil {
		t.Fatal(err)
	}
	plain.Streams, plain.listStreams = nil, false
	plain.Offsets = slices.DeleteFunc(plain.Offsets, func(e OffsetPair) bool {
		return e.CompressedOffset < cstarts[1] || e.CompressedOffset >= cstarts[2]
	})
	other := newRS(stream, idx, ReaderDicts(dA, dB))
	if _, err := other.Seek(starts[0]+5000, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	if _, err := other.ReadSeeker(plain.appendTo(nil, plain.TotalUncompressed, plain.TotalCompressed)); err != nil {
		t.Fatal(err)
	}
	if got, err := io.ReadAll(struct{ io.Reader }{other}); err != nil || !bytes.Equal(got, want[starts[0]+5000:]) {
		t.Fatalf("read on after another index: %v", err)
	}
	// An index is read within its chunk.
	short := slices.Concat(idx[:1], le24(len(idx)-chunkHeaderSize-1), idx[chunkHeaderSize:])
	if _, err := new(Index).Load(short); err == nil {
		t.Error("index read past its chunk")
	}

	// A second seek into a stream reads nothing of its start.
	counted := &countReader{r: bytes.NewReader(stream)}
	rs, err := NewReader(counted).ReadSeeker(idx)
	if err != nil {
		t.Fatal(err)
	}
	e0, e1 := ix.Offsets[1].UncompressedOffset, ix.Offsets[len(ix.Offsets)-1].UncompressedOffset
	for i, c := range []struct{ off, min int64 }{{e0, int64(len(dA.bare))}, {e1, int64(len(dB.bare))}, {e0, 0}} {
		n := counted.n
		if _, err := rs.Seek(c.off, io.SeekStart); err != nil {
			t.Fatal(err)
		}
		if read := counted.n - n; read < c.min || c.min == 0 && read != 0 {
			t.Fatalf("seek %d read %d bytes", i, read)
		}
	}

	// Tampered indexes: a listed stream whose start differs, or a stream with entries left out, is corrupt to a seek
	// into it. A read from an entry before it reads on as from the start of the file, whatever the index lists.
	tamper := func(name string, f func(*Index), off int64, readOn bool) {
		t.Helper()
		var bad Index
		if _, err := bad.Load(idx); err != nil {
			t.Fatal(err)
		}
		f(&bad)
		b := bad.appendTo(nil, bad.TotalUncompressed, bad.TotalCompressed)
		if _, err := bad.Load(b); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		got, err := testEntryRead(t, &bad, stream, off, dA, dB)
		if readOn {
			if err != nil || !bytes.Equal(got, want[off:]) {
				t.Errorf("%s: read from %d: %v", name, off, err)
			}
			rs := newRS(stream, b, ReaderDicts(dA, dB))
			if _, err := rs.Seek(off, io.SeekStart); err != nil {
				t.Fatalf("%s: seek to %d: %v", name, off, err)
			}
			if got, err := io.ReadAll(struct{ io.Reader }{rs}); err != nil || !bytes.Equal(got, want[off:]) {
				t.Errorf("%s: seek to %d and read on: %v", name, off, err)
			}
			return
		}
		if !errors.Is(err, ErrCorrupt) {
			t.Errorf("%s: read from %d: %v", name, off, err)
		}
		if _, err := newRS(stream, b, ReaderDicts(dA, dB)).ReadAt(make([]byte, 10), off); !errors.Is(err, ErrCorrupt) {
			t.Errorf("%s: seek to %d: %v", name, off, err)
		}
	}
	in := func(k int) int64 { return starts[k] + 50000 }
	tamper("ID", func(i *Index) { i.Streams[0].DictID ^= 1 }, in(0), false)
	tamper("size", func(i *Index) { i.Streams[4].DictSize-- }, in(4), false)
	// One ID has one size, so the 0x22 chunk is listed as a 0x21 chunk with another ID.
	tamper("0x22 as 0x21", func(i *Index) { i.Streams[2].DictID, i.Streams[2].DictSize = 7, 14 }, in(2), false)
	tamper("identifier", func(i *Index) { i.Streams[1].id = string(i.Streams[1].id[0] ^ 0x10) }, in(1), false)
	tamper("position", func(i *Index) { i.Streams[4].Offset-- }, in(4), false)
	tamper("ID, read on", func(i *Index) { i.Streams[4].DictID ^= 1 }, in(3), true)
	tamper("size, read on", func(i *Index) { i.Streams[4].DictSize-- }, in(3), true)
	tamper("0x22 as 0x21, read on", func(i *Index) { i.Streams[2].DictID, i.Streams[2].DictSize = 7, 14 }, in(1), true)
	tamper("stream left out", func(i *Index) { i.Streams = slices.Delete(i.Streams, 2, 3) }, in(1), true)
	// A start in a left out stream starts with the stream before, which has no dictionary for its blocks.
	tamper("stream left out, entry in it", func(i *Index) { i.Streams = slices.Delete(i.Streams, 2, 3) }, in(2), false)
	tamper("listed identifier of another stream", func(i *Index) { i.Streams[2].id = i.Streams[1].id; i.Streams[2].HasDict = false }, in(1), true)
	// A 0x40 index has no streams, so its entries can't start in blocks that use a dictionary.
	tamper("0x40", func(i *Index) { i.Streams, i.listStreams = nil, false }, starts[0]+40<<10, false)
	// A listed stream whose identifier or 0x22 chunk in the file is another chunk with the same data,
	// or whose 0x22 chunk has another size.
	ref, err := reference.LoadIndex(idx)
	if err != nil {
		t.Fatal(err)
	}
	n, _ := ix.find(in(2))
	dc := cstarts[2] + chunkHeaderSize + int64(len(magicBody)+len(ix.Streams[2].id))
	for _, c := range []struct {
		at int64
		b  byte
	}{{cstarts[2], ChunkTypePadding}, {dc, ChunkTypePadding}, {dc + 1, dictIDSize + 1}} {
		bad := bytes.Clone(stream)
		bad[c.at] = c.b
		if _, err := testEntryRead(t, &ix, bad, in(2)); !errors.Is(err, ErrCorrupt) {
			t.Errorf("byte %d set to %#x: %v", c.at, c.b, err)
		}
		if _, err := ref.DecodeEntry(bad, n, nil); err == nil {
			t.Errorf("byte %d set to %#x: reference: no error", c.at, c.b)
		}
	}

	// A dictionary only named by ID: seeks and reads into its streams need the application's, and others don't.
	stream, want, starts, cstarts = build(part{dC, true, LevelFastest, 0}, part{dA, false, LevelBalanced, 0},
		part{dC, true, LevelFastest, 0}, part{dA, true, LevelBalanced, 0})
	idx, ix, offs = index(stream, cstarts, 0, 1, 2, 3)
	testIndexDecode(t, "C from the application", stream, idx, want, offs, dC, dA)
	// Offsets past the first entry of a stream: before it, decoding starts at an entry of the stream before.
	rs = newRS(stream, idx, ReaderDicts(dA))
	var missing DictMissingError
	in1, in3 := starts[1]+50000, starts[3]+50000
	for range 2 {
		if _, err := rs.ReadAt(make([]byte, 10), starts[0]+5000); !errors.As(err, &missing) || missing.ID != dC.ID() {
			t.Fatalf("missing dictionary: got %v", err)
		}
		testSeekRead(t, "after a missing dictionary", rs, want, in1, in3, starts[1]+100<<10)
	}
	// Index.NewReader reports the missing dictionary of the entry's stream before it decodes.
	if r, err := ix.NewReader(bytes.NewReader(stream), starts[2]+50000); r != nil || !errors.As(err, &missing) || missing.ID != dC.ID() {
		t.Fatalf("NewReader into a stream with a missing dictionary: %v", err)
	}
	// A read into the next stream stops at its dictionary, and seeks go on.
	if _, err := rs.Seek(in1, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	if got, err := io.ReadAll(struct{ io.Reader }{rs}); !errors.Is(err, ErrDictMissing) || !bytes.Equal(got, want[in1:starts[2]]) {
		t.Fatalf("read into a stream with a missing dictionary: %v", err)
	}
	// Asking for the position at the end of the block before doesn't skip the dictionary: the next read reports it again.
	if pos, err := rs.Seek(0, io.SeekCurrent); err != nil || pos != starts[2] {
		t.Fatalf("position after a missing dictionary: %d, %v", pos, err)
	}
	if _, err := rs.Read(make([]byte, 10)); !errors.Is(err, ErrDictMissing) {
		t.Fatalf("read after asking for the position: %v", err)
	}
	// A seek that fails leaves the reader stopped at the missing dictionary.
	if _, err := rs.Seek(int64(len(want))+1, io.SeekStart); err == nil {
		t.Fatal("seek past the end")
	}
	if _, err := rs.Read(make([]byte, 10)); !errors.Is(err, ErrDictMissing) {
		t.Fatalf("read after a failed seek: %v", err)
	}
	// So does a seek with an invalid whence.
	if _, err := rs.Seek(0, 3); err != ErrUnsupported {
		t.Fatalf("seek with whence 3: %v", err)
	}
	if _, err := rs.Read(make([]byte, 10)); !errors.Is(err, ErrDictMissing) {
		t.Fatalf("read after a seek with an invalid whence: %v", err)
	}
	testSeekRead(t, "after reading to a missing dictionary", rs, want, in3, in1)
	// Without the application's dictionary, the reference agrees on the missing dictionary.
	testIndexDecode(t, "C missing", stream, idx, want, []int64{in1, in3}, dA)

	// A stream embeds C without an entry, and a later one names it by ID: the index lists only the streams of entries.
	// The first stream fills the block estimate, so the short stream gets no entry.
	stream, want, starts, cstarts = build(part{nil, false, LevelBalanced, 0}, part{dC, false, LevelFastest, 10 << 10},
		part{dC, true, LevelSmallest, 0})
	idx, _, offs = index(stream, cstarts, 0, 2)
	testIndexDecode(t, "C embedded without an entry", stream, idx, want, offs, dC)
	// Starts in the stream that names C need the application's, also after the ReadSeeker read the stream that embeds C.
	rs = newRS(stream, idx)
	if _, err := rs.ReadAt(make([]byte, 5<<10), starts[1]-1000); err != nil {
		t.Fatalf("read across the stream that embeds C: %v", err)
	}
	if _, err := rs.ReadAt(make([]byte, 10), starts[2]+50000); !errors.As(err, &missing) || missing.ID != dC.ID() {
		t.Fatalf("C read before: %v", err)
	}

	// Alternating dictionaries, with empty streams and a stream without blocks, which the index doesn't list.
	noBlocks := slices.Concat(makeHeader(32<<10+len(dB.content), false, true), []byte{chunkTypeDict}, le24(len(dB.Bytes())), dB.Bytes(),
		[]byte{chunkTypeEOF, 1, 0, 0, 0})
	a, aWant, _, ac := build(part{dA, false, LevelSmallest, 0}, part{dB, true, LevelFastestSIMD, 0})
	b, bWant, _, bc := build(part{dB, true, LevelBalanced, 0}, part{dA, true, LevelBalancedSIMD, 0}, part{nil, false, LevelFastest, 0})
	empty := []byte{chunkTypeEOF, 0, 0, 0}
	stream = slices.Concat(a, empty, noBlocks, b, empty)
	want = slices.Concat(aWant, bWant)
	bStart := int64(len(a) + len(empty) + len(noBlocks))
	idx, _, offs = index(stream, []int64{ac[0], ac[1], bStart + bc[0], bStart + bc[1], bStart + bc[2]}, 0, 1, 2, 3, 4)
	testIndexDecode(t, "alternating", stream, idx, want, offs, dA, dB)

	// Entries at the stream identifiers, the first at 0, 0.
	var at Index
	if _, err := at.Load(idx); err != nil {
		t.Fatal(err)
	}
	at.Offsets = []OffsetPair{{0, 0}, {ac[1], int64(len(aWant) - 200<<10)}, {bStart + bc[1], int64(len(aWant) + 200<<10)}, {bStart + bc[2], int64(len(aWant) + 400<<10)}}
	testIndexDecode(t, "entries at identifiers", stream, at.appendTo(nil, at.TotalUncompressed, at.TotalCompressed), want,
		[]int64{0, 5, int64(len(aWant)) - 100<<10, int64(len(want)) - 10}, dA, dB)

	// The index of the writer lists its stream, with the size of the dictionary chunk it wrote, without the comment.
	data := testDictRecords(30, 3<<20)
	dAc, err := dA.WithComment(testComment)
	if err != nil {
		t.Fatal(err)
	}
	for _, byID := range []bool{false, true} {
		opt, size, dicts := WriterDict(dAc), chunkHeaderSize+len(dA.Bytes()), []*Dict(nil)
		if byID {
			opt, size, dicts = WriterDictID(dAc), 0, []*Dict{dAc}
		}
		stream := testDictStream(t, data, 2, opt, WriterAddIndex(true), WriterBlockSize(32<<10), WriterConcurrency(4))
		rs := newRS(stream, nil, ReaderDicts(dicts...))
		ix := rs.Index()
		ws, err := newStreamInfo(0, makeHeader(32<<10, false, true)[chunkHeaderSize+len(magicBody):])
		ws.DictID, ws.DictSize = dA.ID(), size
		if err != nil || len(ix.Streams) != 1 || ix.Streams[0] != ws || len(ix.Offsets) < 3 {
			t.Fatalf("by ID %v: streams %+v, %d entries", byID, ix.Streams, len(ix.Offsets))
		}
		offs = offs[:0]
		for _, e := range ix.Offsets {
			offs = append(offs, e.UncompressedOffset+100)
		}
		testSeekRead(t, "writer index", rs, data, offs...)
		if byID {
			if _, err := newRS(stream, nil).ReadAt(make([]byte, 10), offs[1]); !errors.Is(err, ErrDictMissing) {
				t.Fatalf("writer index without the dictionary: got %v", err)
			}
		}
	}
}

// TestIndexStreamUnlisted checks that an index that lists streams leaves out the entries of S2 streams, whose
// identifiers it can't list, and that IndexStream rejects blocks after an EOF chunk, as they belong to no stream.
func TestIndexStreamUnlisted(t *testing.T) {
	a, b := seekTestData(300<<10, 1), testDictRecords(2, 300<<10)
	var sa bytes.Buffer
	w := s2.NewWriter(&sa, s2.WriterBlockSize(64<<10), s2.WriterConcurrency(1))
	if _, err := w.Write(a); err != nil || w.Close() != nil {
		t.Fatal(err)
	}
	d, err := NewDict(testDictRecords(3, 16<<10), -1)
	if err != nil {
		t.Fatal(err)
	}
	sb := testDictStream(t, b, 1, WriterDict(d), WriterBlockSize(64<<10))
	stream, want := slices.Concat(sa.Bytes(), sb), slices.Concat(a, b)
	idx, err := IndexStream(bytes.NewReader(stream))
	if err != nil {
		t.Fatal(err)
	}
	var ix Index
	if _, err := ix.Load(idx); err != nil {
		t.Fatal(err)
	}
	if len(ix.Streams) != 1 || ix.Streams[0].Offset != int64(sa.Len()) || len(ix.Offsets) == 0 || ix.Offsets[0].UncompressedOffset < int64(len(a)) {
		t.Fatalf("streams %+v, first entry %+v", ix.Streams, ix.Offsets[:min(1, len(ix.Offsets))])
	}
	for _, off := range []int64{0, 100 << 10, int64(len(a)) - 10, int64(len(a)) + 100<<10, int64(len(want)) - 10} {
		r, err := ix.NewReader(bytes.NewReader(stream), off, ReaderFallback(true))
		if err != nil {
			t.Fatalf("NewReader(%d): %v", off, err)
		}
		got, err := io.ReadAll(r)
		if err != nil || !bytes.Equal(got, want[off:]) {
			t.Fatalf("NewReader(%d): %v", off, err)
		}
	}

	// A block after the EOF chunk of a stream.
	var chunks [][]byte
	for p := sb; len(p) >= chunkHeaderSize; {
		n := chunkHeaderSize + (int(p[1]) | int(p[2])<<8 | int(p[3])<<16)
		chunks, p = append(chunks, p[:n]), p[n:]
	}
	last := chunks[len(chunks)-2]
	if chunks[len(chunks)-1][0] != chunkTypeEOF {
		t.Fatalf("chunk type %#x", last[0])
	}
	for _, s := range [][]byte{slices.Concat(sb, last), slices.Concat(sb, []byte{chunkTypeEOF, 0, 0, 0}, last)} {
		if _, err := IndexStream(bytes.NewReader(s)); !errors.Is(err, ErrCorrupt) {
			t.Errorf("block after EOF: %v", err)
		}
	}
}

// countReader counts the bytes read from r.
type countReader struct {
	r *bytes.Reader
	n int64
}

func (c *countReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

func (c *countReader) Seek(offset int64, whence int) (int64, error) { return c.r.Seek(offset, whence) }

// le24 returns n as 3 bytes little endian.
func le24(n int) []byte { return []byte{byte(n), byte(n >> 8), byte(n >> 16)} }
