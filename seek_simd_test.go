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
	"errors"
	"fmt"
	"io"
	"math/rand"
	"runtime"
	"slices"
	"testing"

	"github.com/klauspost/compress/s2"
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

// TestReadSeekerDict seeks into concatenated streams with dictionaries, embedded and named by ID, and without one.
// A seek starts with the dictionary of its index entry, from a dictionary chunk the index has the position of,
// or from the application. After a seek, dictionaries named by ID come from there too.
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
	}
	// build returns the streams of parts, and the uncompressed and compressed offsets where each starts.
	build := func(parts ...part) (stream, want []byte, starts, cstarts []int64) {
		for i, p := range parts {
			data := testDictRecords(int64(20+i), 200<<10)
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
	stream, want, starts, cstarts := build(part{dA, false, LevelFastest}, part{nil, false, LevelBalanced},
		part{dB, true, LevelFastestSIMD}, part{dA, true, LevelSmallest}, part{dB, false, LevelBalancedSIMD})
	index, err := IndexStream(bytes.NewReader(stream))
	if err != nil {
		t.Fatal(err)
	}
	var ix Index
	if _, err := ix.Load(index); err != nil || index[0] != chunkTypeIndexDict {
		t.Fatalf("index chunk 0x%x: %v", index[0], err)
	}
	// The dictionaries in the order streams use them, with the first chunk that embeds each, after a stream identifier.
	idLen := int64(len(makeHeader(32<<10, false, true)))
	if want := []IndexDict{{dA.ID(), cstarts[0] + idLen}, {dB.ID(), cstarts[4] + idLen}}; !slices.Equal(ix.Dicts, want) {
		t.Fatalf("dictionaries %v, want %v", ix.Dicts, want)
	}
	nums := []int{1, 0, 2, 1, 2}
	var offs []int64
	for i, e := range ix.Offsets {
		k := len(starts) - 1
		for starts[k] > e.UncompressedOffset {
			k--
		}
		if e.Dict != nums[k] {
			t.Fatalf("entry %d in stream %d: dictionary %d, want %d", i, k, e.Dict, nums[k])
		}
		offs = append(offs, e.UncompressedOffset, e.UncompressedOffset+777)
		if ref := testRefEntry(t, stream, index, i); ref != nil && !bytes.Equal(ref, want[e.UncompressedOffset:]) {
			t.Fatalf("reference from entry %d: mismatch", i)
		}
	}
	if len(offs) < 40 {
		t.Fatalf("%d entries", len(ix.Offsets))
	}
	// Every dictionary is embedded somewhere, so no seek needs the application's, in either direction.
	testSeekRead(t, "forward", newRS(stream, index), want, offs...)
	slices.Reverse(offs)
	testSeekRead(t, "backward", newRS(stream, index), want, offs...)

	// After a seek into the stream without a dictionary, the streams after it name theirs by ID, which none read embedded.
	off := starts[1] + 1000
	for _, writeTo := range []bool{false, true} {
		rs := newRS(stream, index)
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

	// The dictionary at a position must have the ID of the index.
	var bad Index
	if _, err := bad.Load(index); err != nil {
		t.Fatal(err)
	}
	bad.Dicts[0].Offset, bad.Dicts[1].Offset = bad.Dicts[1].Offset, bad.Dicts[0].Offset
	if _, err := newRS(stream, bad.appendTo(nil, bad.TotalUncompressed, bad.TotalCompressed)).ReadAt(make([]byte, 10), starts[0]+5000); !errors.Is(err, ErrCorrupt) {
		t.Errorf("dictionary chunk with another ID: got %v", err)
	}
	// A 0x40 index has no dictionaries, so its entries can't start in blocks that use one.
	bad.Dicts = nil
	if _, err := newRS(stream, bad.appendTo(nil, bad.TotalUncompressed, bad.TotalCompressed)).ReadAt(make([]byte, 10), starts[0]+40<<10); !errors.Is(err, ErrCorrupt) {
		t.Errorf("0x40 index: got %v", err)
	}

	// A dictionary only named by ID: seeks and reads into its streams need the application's, and others don't,
	// also the stream that names the dictionary of an earlier stream.
	stream, want, starts, _ = build(part{dC, true, LevelFastest}, part{dA, false, LevelBalanced},
		part{dC, true, LevelFastest}, part{dA, true, LevelBalanced})
	if index, err = IndexStream(bytes.NewReader(stream)); err != nil {
		t.Fatal(err)
	}
	// Offsets past the first entry of a stream: before it, decoding starts at an entry of the stream before.
	rs := newRS(stream, index)
	var missing DictMissingError
	in1, in3 := starts[1]+50000, starts[3]+50000
	for range 2 {
		if _, err := rs.ReadAt(make([]byte, 10), starts[0]+5000); !errors.As(err, &missing) || missing.ID != dC.ID() {
			t.Fatalf("missing dictionary: got %v", err)
		}
		testSeekRead(t, "after a missing dictionary", rs, want, in1, in3, starts[1]+100<<10)
	}
	// A read into the next stream stops at its dictionary, and seeks go on.
	if _, err := rs.Seek(in1, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	if got, err := io.ReadAll(struct{ io.Reader }{rs}); !errors.Is(err, ErrDictMissing) || !bytes.Equal(got, want[in1:starts[2]]) {
		t.Fatalf("read into a stream with a missing dictionary: %v", err)
	}
	testSeekRead(t, "after reading to a missing dictionary", rs, want, in3, in1)
	testSeekRead(t, "with the application's", newRS(stream, index, ReaderDicts(dC)), want, starts[0]+5000, starts[1]+5000, starts[2]+5000, starts[3]+5000)

	// The index of the writer.
	data := testDictRecords(30, 3<<20)
	for _, byID := range []bool{false, true} {
		opt, offset, dicts := WriterDict(dA), idLen, []*Dict(nil)
		if byID {
			opt, offset, dicts = WriterDictID(dA), 0, []*Dict{dA}
		}
		stream := testDictStream(t, data, 2, opt, WriterAddIndex(true), WriterBlockSize(32<<10), WriterConcurrency(4))
		rs := newRS(stream, nil, ReaderDicts(dicts...))
		ix := rs.Index()
		if !slices.Equal(ix.Dicts, []IndexDict{{dA.ID(), offset}}) || len(ix.Offsets) < 3 {
			t.Fatalf("by ID %v: dictionaries %v, %d entries", byID, ix.Dicts, len(ix.Offsets))
		}
		offs = offs[:0]
		for _, e := range ix.Offsets {
			if e.Dict != 1 {
				t.Fatalf("by ID %v: entry dictionary %d", byID, e.Dict)
			}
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
