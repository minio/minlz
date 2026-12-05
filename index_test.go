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

package minlz_test

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"math/rand"
	"os"
	"sync"
	"testing"

	"github.com/minio/minlz"
	"github.com/minio/minlz/internal/reference"
)

func ExampleIndex_Load() {
	fatalErr := func(err error) {
		if err != nil {
			panic(err)
		}
	}

	// Create a test corpus
	tmp := make([]byte, 5<<20)
	rng := rand.New(rand.NewSource(0xbeefcafe))
	rng.Read(tmp)
	// Make it compressible...
	for i, v := range tmp {
		tmp[i] = '0' + v&3
	}
	// Compress it...
	var buf bytes.Buffer
	// We use smaller blocks just for the example...
	enc := minlz.NewWriter(&buf, minlz.WriterBlockSize(100<<10))
	err := enc.EncodeBuffer(tmp)
	fatalErr(err)

	// Close and get index...
	idxBytes, err := enc.CloseIndex()
	fatalErr(err)

	// This is our compressed stream...
	compressed := buf.Bytes()

	var once sync.Once
	for wantOffset := int64(0); wantOffset < int64(len(tmp)); wantOffset += 555555 {
		// Let's assume we want to read from uncompressed offset 'i'
		// and we cannot seek in input, but we have the index.
		want := tmp[wantOffset:]

		// Load the index.
		var index minlz.Index
		_, err = index.Load(idxBytes)
		fatalErr(err)

		// Find offset in file:
		compressedOffset, uncompressedOffset, err := index.Find(wantOffset)
		fatalErr(err)

		// Offset the input to the compressed offset.
		// Notice how we do not provide any bytes before the offset.
		input := io.Reader(bytes.NewBuffer(compressed[compressedOffset:]))
		if _, ok := input.(io.Seeker); !ok {
			// Notice how the input cannot be seeked...
			once.Do(func() {
				fmt.Println("Input does not support seeking...")
			})
		} else {
			panic("did you implement seeking on bytes.Buffer?")
		}

		// When creating the decoder we must specify that it should not
		// expect a stream identifier at the beginning og the frame.
		// Streams with a dictionary need Index.NewReader instead.
		dec := minlz.NewReader(input, minlz.ReaderIgnoreStreamIdentifier())

		// We now have a reader, but it will start outputting at uncompressedOffset,
		// and not the actual offset we want, so skip forward to that.
		toSkip := wantOffset - uncompressedOffset
		err = dec.Skip(toSkip)
		fatalErr(err)

		// Read the rest of the stream...
		got, err := io.ReadAll(dec)
		fatalErr(err)
		if bytes.Equal(got, want) {
			fmt.Println("Successfully skipped forward to", wantOffset)
		} else {
			fmt.Println("Failed to skip forward to", wantOffset)
		}
	}
	// OUTPUT:
	// Input does not support seeking...
	// Successfully skipped forward to 0
	// Successfully skipped forward to 555555
	// Successfully skipped forward to 1111110
	// Successfully skipped forward to 1666665
	// Successfully skipped forward to 2222220
	// Successfully skipped forward to 2777775
	// Successfully skipped forward to 3333330
	// Successfully skipped forward to 3888885
	// Successfully skipped forward to 4444440
	// Successfully skipped forward to 4999995
}

func TestSeeking(t *testing.T) {
	compressed := bytes.Buffer{}

	// Use small blocks so there are plenty of them.
	enc := minlz.NewWriter(&compressed, minlz.WriterBlockSize(16<<10), minlz.WriterAddIndex(false))
	nElems := 1_000_000
	testSizes := []int{100, 1_000, 10_000, 20_000, 100_000, 200_000, 400_000}
	if testing.Short() {
		nElems = 100_000
		testSizes = []int{100, 1_000, 10_000, 20_000}
	}
	testSizes = append(testSizes, nElems-1)
	// 24 bytes per item plus \n = 25 bytes per record
	for i := 0; i < nElems; i++ {
		fmt.Fprintf(enc, "Item %019d\n", i)
	}

	index, err := enc.CloseIndex()
	if err != nil {
		t.Fatal(err)
	}

	// Test trimming
	slim := minlz.RemoveIndexHeaders(index)
	if slim == nil {
		t.Error("Removing headers failed")
	}
	restored := minlz.RestoreIndexHeaders(slim)
	if !bytes.Equal(restored, index) {
		t.Errorf("want %s, got %s", hex.EncodeToString(index), hex.EncodeToString(restored))
	}
	t.Logf("Saved %d bytes", len(index)-len(slim))

	for _, skip := range testSizes {
		t.Run(fmt.Sprintf("noSeekSkip=%d", skip), func(t *testing.T) {
			dec := minlz.NewReader(io.NopCloser(bytes.NewReader(compressed.Bytes())))
			_, err := dec.ReadSeeker(restored)
			if err == nil {
				t.Fatal("expected seeker to fail")
			}
		})
		t.Run(fmt.Sprintf("seekSkip=%d", skip), func(t *testing.T) {
			dec := minlz.NewReader(io.ReadSeeker(bytes.NewReader(compressed.Bytes())))
			seeker, err := dec.ReadSeeker(restored)
			if err != nil {
				t.Fatal(err)
			}
			buf := make([]byte, 25)
			for rec := 0; rec < nElems; rec += skip {
				offset := int64(rec * 25)
				// t.Logf("Reading record %d", rec)
				_, err := seeker.Seek(offset, io.SeekStart)
				if err != nil {
					t.Fatalf("Failed to seek: %v", err)
				}
				_, err = io.ReadFull(dec, buf)
				if err != nil {
					t.Fatalf("Failed to seek: %v", err)
				}
				expected := fmt.Sprintf("Item %019d\n", rec)
				if string(buf) != expected {
					t.Fatalf("Expected %q, got %q", expected, buf)
				}
			}
		})

		t.Run(fmt.Sprintf("seekIndexSkip=%d", skip), func(t *testing.T) {
			dec := minlz.NewReader(io.ReadSeeker(bytes.NewReader(compressed.Bytes())))

			seeker, err := dec.ReadSeeker(index)
			if err != nil {
				t.Fatal(err)
			}
			buf := make([]byte, 25)
			for rec := 0; rec < nElems; rec += skip {
				offset := int64(rec * 25)
				// t.Logf("Reading record %d", rec)
				_, err := seeker.Seek(offset, io.SeekStart)
				if err != nil {
					t.Fatalf("Failed to seek: %v", err)
				}
				_, err = io.ReadFull(dec, buf)
				if err != nil {
					t.Fatalf("Failed to seek: %v", err)
				}
				expected := fmt.Sprintf("Item %019d\n", rec)
				if string(buf) != expected {
					t.Fatalf("Expected %q, got %q", expected, buf)
				}
			}
		})
	}
	// Test seek current
	t.Run("seekCurrent", func(t *testing.T) {
		dec := minlz.NewReader(io.ReadSeeker(bytes.NewReader(compressed.Bytes())))

		seeker, err := dec.ReadSeeker(index)
		if err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, 25)
		rng := rand.New(rand.NewSource(0))
		var currentOff int64
		for i := 0; i < nElems/10; i++ {
			rec := rng.Intn(nElems)
			offset := int64(rec * 25)
			// t.Logf("Reading record %d", rec)
			absOff, err := seeker.Seek(offset-currentOff, io.SeekCurrent)
			if err != nil {
				t.Fatalf("Failed to seek: %v", err)
			}
			if absOff != offset {
				t.Fatalf("Unexpected seek offset: want %v, got %v", offset, absOff)
			}
			_, err = io.ReadFull(dec, buf)
			if err != nil {
				t.Fatalf("Failed to seek: %v", err)
			}
			expected := fmt.Sprintf("Item %019d\n", rec)
			if string(buf) != expected {
				t.Fatalf("Expected %q, got %q", expected, buf)
			}
			// Adjust offset
			currentOff = offset + int64(len(buf))
		}
	})
	// Test ReadAt
	t.Run("ReadAt", func(t *testing.T) {
		dec := minlz.NewReader(io.ReadSeeker(bytes.NewReader(compressed.Bytes())))

		seeker, err := dec.ReadSeeker(index)
		if err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, 25)
		rng := rand.New(rand.NewSource(0))
		for i := 0; i < nElems/10; i++ {
			rec := rng.Intn(nElems)
			offset := int64(rec * 25)
			n, err := seeker.ReadAt(buf, offset)
			if err != nil {
				t.Fatalf("Failed to seek: %v", err)
			}
			if n != len(buf) {
				t.Fatalf("Unexpected read length: want %v, got %v", len(buf), n)
			}
			expected := fmt.Sprintf("Item %019d\n", rec)
			if string(buf) != expected {
				t.Fatalf("Expected %q, got %q", expected, buf)
			}
		}
	})
}

// TestIndexMaxEntries checks that an index with 65536 entries, the maximum, loads, and one with more doesn't.
func TestIndexMaxEntries(t *testing.T) {
	const est = 1 << 20
	index := func(n int) []byte {
		b := binary.AppendVarint(nil, int64(n)*est)
		b = binary.AppendVarint(b, -1)
		b = binary.AppendVarint(b, est)
		b = binary.AppendVarint(b, int64(n))
		// No uncompressed offsets, and compressed offsets as zero deltas from the estimate.
		return minlz.RestoreIndexHeaders(append(b, make([]byte, 1+n)...))
	}
	for _, n := range []int{1 << 16, 1<<16 + 1} {
		ok := n <= 1<<16
		var i minlz.Index
		if _, err := i.Load(index(n)); (err == nil) != ok || ok && len(i.Offsets) != n {
			t.Errorf("%d entries: got %d offsets, error %v", n, len(i.Offsets), err)
		}
		ref, err := reference.LoadIndex(index(n))
		if (err == nil) != ok || ok && len(ref.Blocks) != n {
			t.Errorf("reference, %d entries: error %v", n, err)
		}
	}
}

// TestIndexFindNoZeroEntry checks that offsets before the first entry of an index that
// doesn't start at 0 map to the implied (0, 0) entry, on both the linear and the binary search path.
func TestIndexFindNoZeroEntry(t *testing.T) {
	for _, n := range []int64{200, 201} {
		idx := minlz.Index{TotalUncompressed: (n + 1) << 20, TotalCompressed: (n + 1) * 1000}
		for i := int64(1); i <= n; i++ {
			idx.Offsets = append(idx.Offsets, minlz.OffsetPair{CompressedOffset: i * 1000, UncompressedOffset: i << 20})
		}
		for _, off := range []int64{0, 100, 1<<20 - 1, 1 << 20, 5<<20 + 7, n << 20} {
			blk := off >> 20
			c, u, err := idx.Find(off)
			if err != nil || c != blk*1000 || u != blk<<20 {
				t.Errorf("%d entries: Find(%d) = (%d, %d, %v), want (%d, %d, nil)", n, off, c, u, err, blk*1000, blk<<20)
			}
		}
	}
}

// TestIndexStreamEmptyChunks checks that empty data chunks at the start of a stream
// don't add index entries (issue #92).
func TestIndexStreamEmptyChunks(t *testing.T) {
	var buf bytes.Buffer
	w := minlz.NewWriter(&buf, minlz.WriterBlockSize(64<<10))
	data := bytes.Repeat([]byte("abcdefgh"), 1<<14)
	w.Write(data)
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	s := buf.Bytes()
	b, err := minlz.IndexStream(bytes.NewReader(s))
	if err != nil {
		t.Fatal(err)
	}
	var want minlz.Index
	if _, err := want.Load(b); err != nil {
		t.Fatal(err)
	}
	// Uncompressed chunk with only the CRC, and legacy compressed chunk with a size 0 block.
	for _, empty := range [][]byte{{1, 4, 0, 0, 0, 0, 0, 0}, {0, 5, 0, 0, 0, 0, 0, 0, 0}} {
		for _, n := range []int{3, 70000} {
			in := append(append(append([]byte{}, s[:10]...), bytes.Repeat(empty, n)...), s[10:]...)
			b, err := minlz.IndexStream(bytes.NewReader(in))
			if err != nil {
				t.Fatalf("type %d, %d empty: IndexStream: %v", empty[0], n, err)
			}
			var got minlz.Index
			if _, err := got.Load(b); err != nil {
				t.Fatalf("type %d, %d empty: Load: %v", empty[0], n, err)
			}
			shift := int64(n * len(empty))
			if got.TotalUncompressed != want.TotalUncompressed || got.TotalCompressed != want.TotalCompressed+shift || len(got.Offsets) != len(want.Offsets) {
				t.Fatalf("type %d, %d empty: got %d/%d with %d entries, want %d/%d with %d entries", empty[0], n,
					got.TotalUncompressed, got.TotalCompressed, len(got.Offsets), want.TotalUncompressed, want.TotalCompressed+shift, len(want.Offsets))
			}
			for k, o := range want.Offsets {
				o.CompressedOffset += shift
				if got.Offsets[k] != o {
					t.Errorf("type %d, %d empty: entry %d = %+v, want %+v", empty[0], n, k, got.Offsets[k], o)
				}
			}
		}
	}
	// Empty blocks before any that needs a buffer decode concurrently. The uncompressed chunk has the CRC of no bytes.
	empty := []byte{1, 4, 0, 0, 0xd8, 0xea, 0x82, 0xa2}
	for _, n := range []int{3, 70000} {
		in := append(append(append([]byte{}, s[:10]...), bytes.Repeat(empty, n)...), s[10:]...)
		var out bytes.Buffer
		if _, err := minlz.NewReader(bytes.NewReader(in)).DecodeConcurrent(&out, 2); err != nil || !bytes.Equal(out.Bytes(), data) {
			t.Fatalf("%d empty: DecodeConcurrent: %v", n, err)
		}
	}
}

// TestIndexEmptyStream checks that an empty stream gets no index, and that a ReadSeeker reports that.
func TestIndexEmptyStream(t *testing.T) {
	for _, pad := range []int{1, 64} {
		var buf, ref bytes.Buffer
		w := minlz.NewWriter(&buf, minlz.WriterAddIndex(true), minlz.WriterPadding(pad))
		if idx, err := w.CloseIndex(); idx != nil || err != nil {
			t.Fatalf("padding %d: index of %d bytes, %v", pad, len(idx), err)
		}
		minlz.NewWriter(&ref).Close()
		if pad == 1 && !bytes.Equal(buf.Bytes(), ref.Bytes()) {
			t.Fatalf("stream %x, want %x", buf.Bytes(), ref.Bytes())
		}
		r := minlz.NewReader(bytes.NewReader(buf.Bytes()))
		if b, err := io.ReadAll(r); len(b) != 0 || err != nil {
			t.Fatalf("padding %d: decoded %d bytes, %v", pad, len(b), err)
		}
		r.Reset(bytes.NewReader(buf.Bytes()))
		if _, err := r.ReadSeeker(nil); err != (minlz.ErrCantSeek{Reason: "input stream does not contain an index"}) {
			t.Fatalf("padding %d: %v", pad, err)
		}
	}
}

// TestIndexLoadStreamShort checks LoadStream on streams too short for the index their trailer gives.
func TestIndexLoadStreamShort(t *testing.T) {
	trailer := append(binary.LittleEndian.AppendUint32(nil, 100), minlz.IndexTrailer...)
	for _, tc := range []struct {
		in   []byte
		want error
	}{
		{nil, minlz.ErrUnsupported},
		{[]byte{1, 2, 3, 4, 5}, minlz.ErrUnsupported},
		{trailer, io.ErrUnexpectedEOF},
	} {
		var i minlz.Index
		if err := i.LoadStream(bytes.NewReader(tc.in)); err != tc.want {
			t.Errorf("%x: %v, want %v", tc.in, err, tc.want)
		}
	}
}

// TestIndexLoadChunkEnd checks that an index chunk ends with its block size and trailer (SPEC.md 4.12),
// so that a chunk that holds more bytes, such as the next chunk, is corrupt, also to the reference.
func TestIndexLoadChunkEnd(t *testing.T) {
	d, err := minlz.NewDict(bytes.Repeat([]byte("dictionary content "), 20), -1)
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	w := minlz.NewWriter(&buf, minlz.WriterDict(d))
	if _, err := w.Write(bytes.Repeat([]byte("some data "), 1000)); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	withDict, err := minlz.IndexStream(bytes.NewReader(buf.Bytes()))
	if err != nil || withDict[0] != 0x41 {
		t.Fatalf("index chunk: %v", err)
	}
	fields := binary.AppendVarint(nil, 1<<20)
	fields = binary.AppendVarint(fields, -1)
	fields = binary.AppendVarint(fields, 1<<20)
	fields = binary.AppendVarint(fields, 1)
	// No uncompressed offsets, and one compressed offset.
	plain := minlz.RestoreIndexHeaders(append(fields, 0, 0))

	// grow returns chunk with extra after it in the chunk, and the block size moved by more.
	grow := func(chunk, extra []byte, more int) []byte {
		b := append(bytes.Clone(chunk), extra...)
		n := len(b) - 4
		b[1], b[2], b[3] = byte(n), byte(n>>8), byte(n>>16)
		at := len(chunk) - 10
		binary.LittleEndian.PutUint32(b[at:], binary.LittleEndian.Uint32(b[at:])+uint32(more))
		return b
	}
	for _, chunk := range [][]byte{plain, withDict} {
		for _, tc := range []struct {
			name string
			b    []byte
			ok   bool
		}{
			{"valid", chunk, true},
			{"the next chunk", grow(chunk, []byte{0xfe, 0, 0, 0}, 0), false},
			{"a byte", grow(chunk, []byte{0}, 0), false},
			{"a byte in the block size", grow(chunk, []byte{0}, 1), false},
			{"block size too large", grow(chunk, nil, 1), false},
			{"block size too small", grow(chunk, nil, -1), false},
		} {
			var i minlz.Index
			if _, err := i.Load(tc.b); tc.ok && err != nil || !tc.ok && err != minlz.ErrCorrupt {
				t.Errorf("0x%x, %s: %v", chunk[0], tc.name, err)
			}
			if _, err := reference.LoadIndex(tc.b); (err == nil) != tc.ok {
				t.Errorf("0x%x, %s: reference: %v", chunk[0], tc.name, err)
			}
		}
	}
}

func TestSeekingStreamIndex(t *testing.T) {
	compressed := bytes.Buffer{}

	// Use small blocks so there are plenty of them.
	enc := minlz.NewWriter(&compressed, minlz.WriterBlockSize(16<<10), minlz.WriterAddIndex(true))
	nElems := 1_000_000
	testSizes := []int{100, 1_000, 10_000, 20_000, 100_000, 200_000, 400_000}
	if testing.Short() {
		nElems = 100_000
		testSizes = []int{100, 1_000, 10_000, 20_000}
	}
	testSizes = append(testSizes, nElems-1)
	// 24 bytes per item plus \n = 25 bytes per record
	for i := 0; i < nElems; i++ {
		fmt.Fprintf(enc, "Item %019d\n", i)
	}

	err := enc.Close()
	if err != nil {
		t.Fatal(err)
	}

	for _, skip := range testSizes {
		t.Run(fmt.Sprintf("noSeekSkip=%d", skip), func(t *testing.T) {
			dec := minlz.NewReader(io.NopCloser(bytes.NewReader(compressed.Bytes())))
			_, err := dec.ReadSeeker(nil)
			if err == nil {
				t.Fatal("expected seeker to fail")
			}
		})
		t.Run(fmt.Sprintf("seekSkip=%d", skip), func(t *testing.T) {
			dec := minlz.NewReader(io.ReadSeeker(bytes.NewReader(compressed.Bytes())))
			seeker, err := dec.ReadSeeker(nil)
			if err != nil {
				t.Fatal(err)
			}
			buf := make([]byte, 25)
			for rec := 0; rec < nElems; rec += skip {
				offset := int64(rec * 25)
				// t.Logf("Reading record %d", rec)
				_, err := seeker.Seek(offset, io.SeekStart)
				if err != nil {
					t.Fatalf("Failed to seek: %v", err)
				}
				_, err = io.ReadFull(dec, buf)
				if err != nil {
					t.Fatalf("Failed to seek: %v", err)
				}
				expected := fmt.Sprintf("Item %019d\n", rec)
				if string(buf) != expected {
					t.Fatalf("Expected %q, got %q", expected, buf)
				}
			}
		})

		t.Run(fmt.Sprintf("seekIndexSkip=%d", skip), func(t *testing.T) {
			dec := minlz.NewReader(io.ReadSeeker(bytes.NewReader(compressed.Bytes())))

			seeker, err := dec.ReadSeeker(nil)
			if err != nil {
				t.Fatal(err)
			}
			buf := make([]byte, 25)
			for rec := 0; rec < nElems; rec += skip {
				offset := int64(rec * 25)
				// t.Logf("Reading record %d", rec)
				_, err := seeker.Seek(offset, io.SeekStart)
				if err != nil {
					t.Fatalf("Failed to seek: %v", err)
				}
				_, err = io.ReadFull(dec, buf)
				if err != nil {
					t.Fatalf("Failed to seek: %v", err)
				}
				expected := fmt.Sprintf("Item %019d\n", rec)
				if string(buf) != expected {
					t.Fatalf("Expected %q, got %q", expected, buf)
				}
			}
		})
	}
	// Test seek current
	t.Run("seekCurrent", func(t *testing.T) {
		dec := minlz.NewReader(io.ReadSeeker(bytes.NewReader(compressed.Bytes())))

		seeker, err := dec.ReadSeeker(nil)
		if err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, 25)
		rng := rand.New(rand.NewSource(0))
		var currentOff int64
		for i := 0; i < nElems/10; i++ {
			rec := rng.Intn(nElems)
			offset := int64(rec * 25)
			// t.Logf("Reading record %d", rec)
			absOff, err := seeker.Seek(offset-currentOff, io.SeekCurrent)
			if err != nil {
				t.Fatalf("Failed to seek: %v", err)
			}
			if absOff != offset {
				t.Fatalf("Unexpected seek offset: want %v, got %v", offset, absOff)
			}
			_, err = io.ReadFull(dec, buf)
			if err != nil {
				t.Fatalf("Failed to seek: %v", err)
			}
			expected := fmt.Sprintf("Item %019d\n", rec)
			if string(buf) != expected {
				t.Fatalf("Expected %q, got %q", expected, buf)
			}
			// Adjust offset
			currentOff = offset + int64(len(buf))
		}
	})
	// Test ReadAt
	t.Run("ReadAt", func(t *testing.T) {
		dec := minlz.NewReader(io.ReadSeeker(bytes.NewReader(compressed.Bytes())))

		seeker, err := dec.ReadSeeker(nil)
		if err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, 25)
		rng := rand.New(rand.NewSource(0))
		for i := 0; i < nElems/10; i++ {
			rec := rng.Intn(nElems)
			offset := int64(rec * 25)
			n, err := seeker.ReadAt(buf, offset)
			if err != nil {
				t.Fatalf("Failed to seek: %v", err)
			}
			if n != len(buf) {
				t.Fatalf("Unexpected read length: want %v, got %v", len(buf), n)
			}
			expected := fmt.Sprintf("Item %019d\n", rec)
			if string(buf) != expected {
				t.Fatalf("Expected %q, got %q", expected, buf)
			}
		}
	})
}

// ExampleIndexStream shows an example of indexing a stream
// and indexing it after it has been written.
// The index can either be appended.
func ExampleIndexStream() {
	fatalErr := func(err error) {
		if err != nil {
			fmt.Println("ERR:", err)
		}
	}

	// Create a test stream without index
	streamName := ""
	tmp := make([]byte, 5<<20)
	{
		rng := rand.New(rand.NewSource(0xbeefcafe))
		rng.Read(tmp)
		// Make it compressible...
		for i, v := range tmp {
			tmp[i] = '0' + v&3
		}
		// Compress it...
		output, err := os.CreateTemp("", "IndexStream")
		streamName = output.Name()
		fatalErr(err)

		// We use smaller blocks just for the example...
		enc := minlz.NewWriter(output, minlz.WriterBlockSize(64<<10))
		err = enc.EncodeBuffer(tmp)
		fatalErr(err)

		// Close and get index...
		err = enc.Close()
		fatalErr(err)
		err = output.Close()
		fatalErr(err)
	}

	// Open our compressed stream without an index...
	stream, err := os.Open(streamName)
	fatalErr(err)
	defer stream.Close()

	indexInput := io.Reader(stream)
	var indexOutput io.Writer
	var indexedName string

	// Should index be combined with stream by appending?
	// This could also be done by appending to an os.File
	// If not it will be written to a separate file.
	const combineOutput = false

	// Function to easier use defer.
	func() {
		if combineOutput {
			output, err := os.CreateTemp("", "IndexStream-Combined")
			fatalErr(err)
			defer func() {
				fatalErr(output.Close())
				if false {
					fi, err := os.Stat(output.Name())
					fatalErr(err)
					fmt.Println("Combined:", fi.Size(), "bytes")
				} else {
					fmt.Println("Index saved")
				}
			}()

			// Everything read from stream will also be written to output.
			indexedName = output.Name()
			indexInput = io.TeeReader(stream, output)
			indexOutput = output
		} else {
			output, err := os.CreateTemp("", "IndexStream-Index")
			fatalErr(err)
			defer func() {
				fatalErr(output.Close())
				fi, err := os.Stat(output.Name())
				fatalErr(err)
				if false {
					fmt.Println("Index:", fi.Size(), "bytes")
				} else {
					fmt.Println("Index saved")
				}
			}()
			indexedName = output.Name()
			indexOutput = output
		}

		// Index the input
		idx, err := minlz.IndexStream(indexInput)
		fatalErr(err)

		// Write the index
		_, err = indexOutput.Write(idx)
		fatalErr(err)
	}()

	if combineOutput {
		// Read from combined stream only.
		stream, err := os.Open(indexedName)
		fatalErr(err)
		defer stream.Close()
		// Create a reader with the input.
		// We assert that the stream is an io.ReadSeeker.
		r := minlz.NewReader(io.ReadSeeker(stream))

		// Request a ReadSeeker with random access.
		// This will load the index from the stream.
		rs, err := r.ReadSeeker(nil)
		fatalErr(err)

		_, err = rs.Seek(-10, io.SeekEnd)
		fatalErr(err)

		b, err := io.ReadAll(rs)
		fatalErr(err)
		if want := tmp[len(tmp)-10:]; !bytes.Equal(b, want) {
			fatalErr(fmt.Errorf("wanted %v, got %v", want, b))
		}
		fmt.Println("last 10 bytes read")

		_, err = rs.Seek(10, io.SeekStart)
		fatalErr(err)
		_, err = io.ReadFull(rs, b)
		fatalErr(err)
		if want := tmp[10:20]; !bytes.Equal(b, want) {
			fatalErr(fmt.Errorf("wanted %v, got %v", want, b))
		}
		fmt.Println("10 bytes at offset 10 read")
	} else {
		// Read from separate stream and index.
		stream, err := os.Open(streamName)
		fatalErr(err)
		defer stream.Close()
		// Create a reader with the input.
		// We assert that the stream is an io.ReadSeeker.
		r := minlz.NewReader(io.ReadSeeker(stream))

		// Read the separate index.
		index, err := os.ReadFile(indexedName)
		fatalErr(err)

		// Request a ReadSeeker with random access.
		// The provided index will be used.
		rs, err := r.ReadSeeker(index)
		fatalErr(err)

		_, err = rs.Seek(-10, io.SeekEnd)
		fatalErr(err)

		b, err := io.ReadAll(rs)
		fatalErr(err)
		if want := tmp[len(tmp)-10:]; !bytes.Equal(b, want) {
			fatalErr(fmt.Errorf("wanted %v, got %v", want, b))
		}
		fmt.Println("last 10 bytes read")

		_, err = rs.Seek(10, io.SeekStart)
		fatalErr(err)
		_, err = io.ReadFull(rs, b)
		fatalErr(err)
		if want := tmp[10:20]; !bytes.Equal(b, want) {
			fatalErr(fmt.Errorf("wanted %v, got %v", want, b))
		}
		fmt.Println("10 bytes at offset 10 read")
	}

	// OUTPUT:
	// Index saved
	// last 10 bytes read
	// 10 bytes at offset 10 read
}

// TestRemoveIndexHeadersShortChunk feeds RemoveIndexHeaders chunk lengths that
// are too short to hold the header, size field and trailer it trims off. The
// chunk length is attacker controlled, so a nil return is required rather than
// a slice bounds panic.
func TestRemoveIndexHeadersShortChunk(t *testing.T) {
	// Valid index to splice a bad chunk length into.
	var compressed bytes.Buffer
	enc := minlz.NewWriter(&compressed, minlz.WriterBlockSize(4<<10))
	for i := range 1000 {
		fmt.Fprintf(enc, "Item %019d\n", i)
	}
	index, err := enc.CloseIndex()
	if err != nil {
		t.Fatal(err)
	}
	if minlz.RemoveIndexHeaders(index) == nil {
		t.Fatal("removing headers from a valid index failed")
	}

	minChunkLen := len(minlz.IndexHeader) + len(minlz.IndexTrailer) + 4
	for _, chunkLen := range []int{0, 1, len(minlz.IndexHeader) - 1, len(minlz.IndexHeader), minChunkLen - 1} {
		t.Run(fmt.Sprintf("chunkLen=%d", chunkLen), func(t *testing.T) {
			b := append([]byte(nil), index...)
			b[1], b[2], b[3] = uint8(chunkLen), uint8(chunkLen>>8), uint8(chunkLen>>16)
			if got := minlz.RemoveIndexHeaders(b); got != nil {
				t.Errorf("want nil, got %d bytes", len(got))
			}
		})
	}
}
