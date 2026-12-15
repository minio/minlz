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
	"io"
	"maps"
	"math/rand"
	"os"
	"runtime"
	"slices"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/klauspost/compress/zip"
	"github.com/minio/minlz/internal/race"
	"github.com/minio/minlz/internal/reference"
	"github.com/zeebo/xxh3"
)

func testOptions(_ testing.TB) map[string][]WriterOption {
	testOptions := map[string][]WriterOption{
		"default": {WriterAddIndex(true)},
		"fast":    {WriterLevel(LevelFastest)},
		"best":    {WriterLevel(LevelSmallest)},
		"none":    {WriterUncompressed()},
		"simd":    {WriterLevel(LevelBalancedSIMD)},
		"simd-d":  {WriterLevel(LevelFastestSIMD | LevelSIMDDelta)},
	}

	x := make(map[string][]WriterOption)
	cloneAdd := func(org []WriterOption, add ...WriterOption) []WriterOption {
		y := make([]WriterOption, len(org)+len(add))
		copy(y, org)
		copy(y[len(org):], add)
		return y
	}
	for name, opt := range testOptions {
		x[name] = opt
		x[name+"-c1"] = cloneAdd(opt, WriterConcurrency(1))
	}
	testOptions = x
	x = make(map[string][]WriterOption)
	for name, opt := range testOptions {
		x[name] = opt
		if !testing.Short() {
			x[name+"-4k-win"] = cloneAdd(opt, WriterBlockSize(4<<10))
			x[name+"-4M-win"] = cloneAdd(opt, WriterBlockSize(4<<20))
		}
	}
	testOptions = x
	x = make(map[string][]WriterOption)
	for name, opt := range testOptions {
		x[name] = opt
		x[name+"-pad-min"] = cloneAdd(opt, WriterPadding(2), WriterPaddingSrc(zeroReader{}))
		if !testing.Short() {
			x[name+"-pad-8000"] = cloneAdd(opt, WriterPadding(8000), WriterPaddingSrc(zeroReader{}))
			x[name+"-pad-max"] = cloneAdd(opt, WriterPadding(4<<20), WriterPaddingSrc(zeroReader{}))
		}
	}
	maps.Copy(x, testOptions)
	testOptions = x
	return testOptions
}

type zeroReader struct{}

func (zeroReader) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = 0
	}
	return len(p), nil
}

func TestEncoderRegression(t *testing.T) {
	data, err := os.ReadFile("testdata/enc_regressions.zip")
	if err != nil {
		t.Fatal(err)
	}
	zr, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	// Same as fuzz test...
	test := func(t *testing.T, data []byte) {
		if testing.Short() && len(data) > 10000 {
			t.SkipNow()
		}
		var blocksTested bool
		for name, opts := range testOptions(t) {
			t.Run(name, func(t *testing.T) {
				var buf bytes.Buffer
				dec := NewReader(nil)
				enc := NewWriter(&buf, opts...)

				if !blocksTested {
					comp, err := Encode(make([]byte, MaxEncodedLen(len(data))), data, LevelFastest)
					if err != nil {
						t.Error(err)
						return
					}
					decoded, err := Decode(nil, comp)
					if err != nil {
						t.Error(err)
						return
					}
					if !bytes.Equal(data, decoded) {
						t.Error("block decoder mismatch")
						return
					}
					if mel := MaxEncodedLen(len(data)); len(comp) > mel {
						t.Error(fmt.Errorf("MaxEncodedLen Exceed: input: %d, mel: %d, got %d", len(data), mel, len(comp)))
						return
					}
					comp, err = Encode(make([]byte, MaxEncodedLen(len(data))), data, LevelBalanced)
					if err != nil {
						t.Error(err)
						return
					}

					decoded, err = Decode(nil, comp)
					if err != nil {
						t.Error(err)
						return
					}
					if !bytes.Equal(data, decoded) {
						t.Error("block decoder mismatch")
						return
					}
					if mel := MaxEncodedLen(len(data)); len(comp) > mel {
						t.Error(fmt.Errorf("MaxEncodedLen Exceed: input: %d, mel: %d, got %d", len(data), mel, len(comp)))
						return
					}

					comp, err = Encode(make([]byte, MaxEncodedLen(len(data))), data, LevelSmallest)
					if err != nil {
						t.Error(err)
						return
					}
					decoded, err = Decode(nil, comp)
					if err != nil {
						t.Error(err)
						return
					}
					if !bytes.Equal(data, decoded) {
						t.Error("block decoder mismatch")
						return
					}
					if mel := MaxEncodedLen(len(data)); len(comp) > mel {
						t.Error(fmt.Errorf("MaxEncodedLen Exceed: input: %d, mel: %d, got %d", len(data), mel, len(comp)))
						return
					}
					blocksTested = true
				}

				// Test writer.
				n, err := enc.Write(data)
				if err != nil {
					t.Error(err)
					return
				}
				if n != len(data) {
					t.Error(fmt.Errorf("Write: Short write, want %d, got %d", len(data), n))
					return
				}
				err = enc.Close()
				if err != nil {
					t.Error(err)
					return
				}
				// Calling close twice should not affect anything.
				err = enc.Close()
				if err != nil {
					t.Error(err)
					return
				}
				comp := buf.Bytes()
				if enc.pad > 0 && len(comp)%enc.pad != 0 {
					t.Error(fmt.Errorf("wanted size to be mutiple of %d, got size %d with remainder %d", enc.pad, len(comp), len(comp)%enc.pad))
					return
				}
				var got []byte
				dec.Reset(&buf)
				got, err = io.ReadAll(dec)
				if err != nil {
					t.Error(err)
					return
				}
				if !bytes.Equal(data, got) {
					t.Error("block (reset) decoder mismatch")
					return
				}

				// Test Reset on both and use ReadFrom instead.
				buf.Reset()
				enc.Reset(&buf)
				n2, err := enc.ReadFrom(bytes.NewBuffer(data))
				if err != nil {
					t.Error(err)
					return
				}
				if n2 != int64(len(data)) {
					t.Error(fmt.Errorf("ReadFrom: Short read, want %d, got %d", len(data), n2))
					return
				}
				err = enc.Close()
				if err != nil {
					t.Error(err)
					return
				}
				if enc.pad > 0 && buf.Len()%enc.pad != 0 {
					t.Error(fmt.Errorf("wanted size to be mutiple of %d, got size %d with remainder %d", enc.pad, buf.Len(), buf.Len()%enc.pad))
					return
				}
				dec.Reset(&buf)
				got, err = io.ReadAll(dec)
				if err != nil {
					t.Error(err)
					return
				}
				if !bytes.Equal(data, got) {
					t.Error("frame (reset) decoder mismatch")
					return
				}
			})
		}
	}
	for _, tt := range zr.File {
		if !strings.HasSuffix(t.Name(), "") {
			continue
		}
		t.Run(tt.Name, func(t *testing.T) {
			r, err := tt.Open()
			if err != nil {
				t.Error(err)
				return
			}
			b, err := io.ReadAll(r)
			if err != nil {
				t.Error(err)
				return
			}
			test(t, b[:len(b):len(b)])
		})
	}
}

func TestIndex(t *testing.T) {
	fatalErr := func(t testing.TB, err error) {
		if err != nil {
			t.Fatal(err)
		}
	}

	// Create a test corpus
	var input []byte
	if !testing.Short() {
		input = make([]byte, 10<<20)
	} else {
		input = make([]byte, 500<<10)
	}
	rng := rand.New(rand.NewSource(0xabeefcafe))
	rng.Read(input)
	// Make it compressible...
	for i, v := range input {
		input[i] = '0' + v&3
	}
	// Compress it...
	var buf bytes.Buffer
	// We use smaller blocks just for the example...
	enc := NewWriter(&buf, WriterBlockSize(100<<10), WriterAddIndex(true), WriterLevel(LevelBalanced), WriterConcurrency(runtime.GOMAXPROCS(0)))
	todo := input
	for len(todo) > 0 {
		// Write random sized inputs..
		x := todo[:rng.Intn(1+len(todo)&65535)]
		if len(x) == 0 {
			x = todo[:1]
		}
		_, err := enc.Write(x)
		fatalErr(t, err)
		// Flush once in a while
		if rng.Intn(8) == 0 {
			err = enc.Flush()
			fatalErr(t, err)
		}
		todo = todo[len(x):]
	}

	// Close and also get index...
	idxBytes, err := enc.CloseIndex()
	fatalErr(t, err)
	if false {
		// Load the index.
		var index Index
		_, err = index.Load(idxBytes)
		fatalErr(t, err)
		t.Log(string(index.JSON()))
	}
	// This is our compressed stream...
	compressed := buf.Bytes()
	for wantOffset := int64(0); wantOffset < int64(len(input)); wantOffset += 65531 {
		t.Run(fmt.Sprintf("offset-%d", wantOffset), func(t *testing.T) {
			// Let's assume we want to read from uncompressed offset 'i'
			// and we cannot seek in input, but we have the index.
			want := input[wantOffset:]

			// Load the index.
			var index Index
			_, err = index.Load(idxBytes)
			fatalErr(t, err)

			// Find offset in file:
			compressedOffset, uncompressedOffset, err := index.Find(wantOffset)
			fatalErr(t, err)

			// Offset the input to the compressed offset.
			// Notice how we do not provide any bytes before the offset.
			in := io.Reader(bytes.NewBuffer(compressed[compressedOffset:]))

			// When creating the decoder we must specify that it should not
			// expect a stream identifier at the beginning og the frame.
			dec := NewReader(in, ReaderIgnoreStreamIdentifier())

			// We now have a reader, but it will start outputting at uncompressedOffset,
			// and not the actual offset we want, so skip forward to that.
			toSkip := wantOffset - uncompressedOffset
			err = dec.Skip(toSkip)
			fatalErr(t, err)

			// Read the rest of the stream...
			got, err := io.ReadAll(dec)
			fatalErr(t, err)
			if !bytes.Equal(got, want) {
				t.Error("Result mismatch", wantOffset)
			}

			// Test with stream index...
			for i := io.SeekStart; i <= io.SeekEnd; i++ {
				t.Run(fmt.Sprintf("seek-%d", i), func(t *testing.T) {
					// Read it from a seekable stream
					dec = NewReader(bytes.NewReader(compressed))

					rs, err := dec.ReadSeeker(nil)
					fatalErr(t, err)

					// Read a little...
					tmp := make([]byte, len(input)/2)
					_, err = io.ReadFull(rs, tmp[:])
					fatalErr(t, err)

					toSkip := wantOffset
					switch i {
					case io.SeekStart:
					case io.SeekCurrent:
						toSkip = wantOffset - int64(len(input)/2)
					case io.SeekEnd:
						toSkip = -(int64(len(input)) - wantOffset)
					}
					gotOffset, err := rs.Seek(toSkip, i)
					if gotOffset != wantOffset {
						t.Errorf("got offset %d, want %d", gotOffset, wantOffset)
					}
					// Read the rest of the stream...
					got, err := io.ReadAll(dec)
					fatalErr(t, err)
					if !bytes.Equal(got, want) {
						t.Error("Result mismatch", wantOffset)
					}
				})
			}
			t.Run("ReadAt", func(t *testing.T) {
				// Read it from a seekable stream
				dec = NewReader(bytes.NewReader(compressed))

				rs, err := dec.ReadSeeker(nil)
				fatalErr(t, err)

				// Read a little...
				tmp := make([]byte, len(input)/2)
				_, err = io.ReadFull(rs, tmp[:])
				fatalErr(t, err)
				wantLen := len(tmp)
				if wantLen+int(wantOffset) > len(input) {
					wantLen = len(input) - int(wantOffset)
				}
				// Read from wantOffset
				n, err := rs.ReadAt(tmp, wantOffset)
				if n != wantLen {
					t.Errorf("got length %d, want %d", n, wantLen)
				}
				if err != io.EOF {
					fatalErr(t, err)
				}
				want := want[:n]
				got := tmp[:n]

				// Read the rest of the stream...
				if !bytes.Equal(got, want) {
					t.Error("Result mismatch", wantOffset)
				}
			})
		})
	}
}

// TestIndexAddOrder checks that add rejects offsets that go backwards,
// also at the same uncompressed offset, where a valid add replaces the entry.
func TestIndexAddOrder(t *testing.T) {
	var i Index
	i.reset(1 << 20)
	for _, s := range []struct {
		c, u int64
		err  string
	}{
		{100, 0, ""},
		{200, 0, ""},
		{150, 0, "Earlier compressed received (200 > 150)"},
		{1000, 2 << 20, ""},
		{2000, 1 << 20, "Earlier uncompressed received (2097152 > 1048576)"},
		{500, 3 << 20, "Earlier compressed received (1000 > 500)"},
	} {
		err := i.add(s.c, s.u)
		if s.err == "" && err != nil || s.err != "" && (err == nil || !strings.Contains(err.Error(), s.err)) {
			t.Errorf("add(%d, %d): got error %v, want %q", s.c, s.u, err, s.err)
		}
	}
	if want := []OffsetPair{{200, 0}, {1000, 2 << 20}}; !slices.Equal(i.Offsets, want) {
		t.Errorf("got offsets %v, want %v", i.Offsets, want)
	}
}

// testStreamInfo returns a listed stream at off with the info and extension bytes id, which it doesn't check,
// and if the second byte of id has the dictionary flag, the dictionary ID and size.
func testStreamInfo(off int64, id string, dictID uint64, size int) StreamInfo {
	s, _ := newStreamInfo(off, []byte(id))
	s.id, s.HasDict = id, len(id) > 1 && id[1]&streamFlagDict != 0
	if s.HasDict {
		s.DictID, s.DictSize = dictID, size
	}
	return s
}

// testIndexBytes returns the 0x41 index of the streams ss with entries at the compressed offsets cs,
// and the compressed size csize.
func testIndexBytes(csize int64, ss []StreamInfo, cs ...int64) []byte {
	i := Index{Streams: ss, listStreams: true, estBlockUncomp: 1 << 20}
	for k, c := range cs {
		i.Offsets = append(i.Offsets, OffsetPair{c, int64(k) << 20})
	}
	return i.appendTo(nil, int64(len(cs))<<20, csize)
}

// TestIndexStreams checks that indexes that list streams are stored in chunk 0x41 and load as they were,
// and that Load rejects each case of SPEC_DICT.md A.3 for indexes, as the reference does.
func TestIndexStreams(t *testing.T) {
	// Streams at 0, 200 and 900: with a 0x21 chunk of 50 bytes, without a dictionary, and with a 0x22 chunk,
	// SIMD blocks and bits 4-5 set. Their identifiers and dictionary chunks end at 61, 210 and 923.
	ss := []StreamInfo{
		testStreamInfo(0, "\x86\x01", 0x0123456789abcdef, 50),
		testStreamInfo(200, "\x46", 0, 0),
		testStreamInfo(900, "\xf6\x01", 1<<64-1, 0),
	}
	b := testIndexBytes(-1, ss, 0, 61, 210, 500, 923)
	if b[0] != chunkTypeIndexDict || string(b[4:4+len(IndexDictHeader)]) != IndexDictHeader || !bytes.HasSuffix(b, []byte(IndexDictTrailer)) {
		t.Fatalf("chunk %x", b[:10])
	}
	// A reused index gets the streams of the index it loads, also none.
	got := Index{Streams: []StreamInfo{{Offset: 9}}}
	if rest, err := got.Load(b); err != nil || len(rest) != 0 {
		t.Fatal(err, len(rest))
	}
	if !slices.Equal(got.Streams, ss) || len(got.Offsets) != 5 {
		t.Fatalf("streams %+v, want %+v", got.Streams, ss)
	}
	if s := got.Streams[2]; s.MaxBlockSize != 64<<10 || !s.SIMD || !s.HasDict || s.DictID != 1<<64-1 || s.DictSize != 0 {
		t.Fatalf("stream %+v", s)
	}
	if again := got.appendTo(nil, got.TotalUncompressed, got.TotalCompressed); !bytes.Equal(again, b) {
		t.Fatal("index changed in a round trip")
	}
	for off, k := range map[int64]int{0: 0, 1<<20 - 1: 0, 1 << 20: 0, 2 << 20: 1, 3<<20 + 5: 1, 4<<20 + 7: 2} {
		if e, err := got.FindEntry(off); err != nil || e.Stream != &got.Streams[k] || e.UncompressedOffset != off>>20<<20 {
			t.Errorf("FindEntry(%d): %+v, %v; want stream %d", off, e, err, k)
		}
	}
	var loaded Index
	if err := loaded.LoadStream(bytes.NewReader(append([]byte("a stream"), b...))); err != nil || !slices.Equal(loaded.Streams, ss) {
		t.Fatal("LoadStream:", err)
	}
	if j := got.JSON(); !bytes.Contains(j, []byte(`"dict_id": "0123-4567-89ab-cdef"`)) || !bytes.Contains(j, []byte(`"dict_size": 50`)) {
		t.Errorf("JSON: %s", j)
	}
	for _, x := range [][]byte{b, testIndexBytes(-1, nil)} {
		if slim := RemoveIndexHeaders(x); slim == nil || !bytes.Equal(RestoreIndexHeaders(slim), x) {
			t.Errorf("RemoveIndexHeaders and RestoreIndexHeaders of a 0x41 index with %d bytes", len(x))
		}
	}
	plain := Index{Offsets: got.Offsets, estBlockUncomp: 1 << 20}
	pb := plain.appendTo(nil, 5<<20, -1)
	if _, err := got.Load(pb); err != nil || pb[0] != chunkTypeIndex || len(got.Streams) != 0 || got.listStreams {
		t.Fatal("0x40 after 0x41:", err, got.Streams)
	}
	if e, err := got.FindEntry(3 << 20); err != nil || e.Stream != nil || e.CompressedOffset != 500 {
		t.Fatalf("FindEntry in a 0x40 index: %+v, %v", e, err)
	}

	with := func(k int, f func(*StreamInfo)) []StreamInfo {
		s := slices.Clone(ss)
		f(&s[k])
		return s
	}
	many := func(n int) []StreamInfo {
		s := make([]StreamInfo, n)
		for k := range s {
			s[k] = testStreamInfo(int64(k)*20, "\x06", 0, 0)
		}
		return s
	}
	// raw returns a 0x41 index without entries whose streams are ext, which ends there.
	raw := func(ext ...byte) []byte {
		b := testIndexBytes(-1, nil)
		start := len(b) - 4 - len(IndexDictTrailer) - 1
		x := append(b[:start:start], ext...)
		n := len(x) - 4
		x[1], x[2], x[3] = byte(n), byte(n>>8), byte(n>>16)
		return x
	}
	v := func(vals ...int64) (x []byte) {
		for _, val := range vals {
			x = binary.AppendVarint(x, val)
		}
		return x
	}
	oneDict := []StreamInfo{testStreamInfo(0, "\x86\x01", 7, 4+MaxUserChunkSize)}
	for _, tc := range []struct {
		name string
		b    []byte
		err  error
	}{
		{"compressed size above the last offset", testIndexBytes(901, ss, 0, 61, 210, 500, 923), nil},
		{"no streams and no entries", testIndexBytes(-1, nil), nil},
		{"one ID in a 0x21 and a 0x22 chunk", testIndexBytes(-1, with(2, func(s *StreamInfo) { s.DictID = ss[0].DictID }), 61, 923), nil},
		{"one ID in two 0x21 chunks", testIndexBytes(-1, with(2, func(s *StreamInfo) { s.DictID, s.DictSize = ss[0].DictID, 50 }), 61, 961), nil},
		// A dictionary with a comment has the ID of the one without.
		{"one ID with two sizes", testIndexBytes(-1, with(2, func(s *StreamInfo) { s.DictID, s.DictSize = ss[0].DictID, 51 }), 61, 962), nil},
		{"size 14", testIndexBytes(-1, with(0, func(s *StreamInfo) { s.DictSize = 14 }), 25), nil},
		{"the largest size", testIndexBytes(-1, oneDict), nil},
		{"a start that ends at the next stream", testIndexBytes(-1, with(0, func(s *StreamInfo) { s.DictSize = 189 }), 0, 200), nil},
		{"131072 streams", testIndexBytes(-1, many(131072)), nil},
		{"0x41 with the header of 0x40", append([]byte{chunkTypeIndexDict}, pb[1:]...), ErrUnsupported},
		{"0x41 with the trailer of 0x40", append(slices.Clone(b[:len(b)-6]), IndexTrailer...), ErrCorrupt},
		{"131073 streams", testIndexBytes(-1, many(131073)), ErrCorrupt},
		{"-1 streams", raw(v(-1)...), ErrCorrupt},
		{"number of streams above 64 bits", raw(append(bytes.Repeat([]byte{0xff}, 9), 2)...), ErrCorrupt},
		{"no number of streams", raw(), ErrCorrupt},
		{"more streams than bytes", raw(v(3, 0, 6, 20)...), ErrCorrupt},
		{"position missing", raw(v(1)...), ErrCorrupt},
		{"identifier missing", raw(v(1, 0)...), ErrCorrupt},
		{"extension byte missing", raw(append(v(1, 0), 0x86)...), ErrCorrupt},
		{"ID cut short", raw(append(v(1, 0), 0x86, 1, 2, 3)...), ErrCorrupt},
		{"size missing", raw(slices.Concat(v(1, 0), []byte{0x86, 1}, make([]byte, 8))...), ErrCorrupt},
		{"trailer missing", raw(appendStreams(ss)...), io.ErrUnexpectedEOF},
		{"negative position", testIndexBytes(-1, with(0, func(s *StreamInfo) { s.Offset = -1 })), ErrCorrupt},
		{"equal positions", testIndexBytes(-1, with(1, func(s *StreamInfo) { s.Offset = 900 })), ErrCorrupt},
		{"positions down", testIndexBytes(-1, with(2, func(s *StreamInfo) { s.Offset = 100 })), ErrCorrupt},
		{"position at the compressed size", testIndexBytes(900, ss), ErrCorrupt},
		{"0x21 chunk past the next stream", testIndexBytes(-1, with(0, func(s *StreamInfo) { s.DictSize = 190 })), ErrCorrupt},
		{"identifier past the next stream", testIndexBytes(-1, with(2, func(s *StreamInfo) { s.Offset = 205 })), ErrCorrupt},
		{"block size 14", testIndexBytes(-1, with(1, func(s *StreamInfo) { s.id = "\x0e" })), ErrCorrupt},
		{"extension byte without flags", testIndexBytes(-1, with(1, func(s *StreamInfo) { s.id = "\x86\x00" })), ErrCorrupt},
		{"reserved flag", testIndexBytes(-1, with(0, func(s *StreamInfo) { s.id = "\x86\x03" })), ErrUnsupported},
		{"flag in extension byte 2", testIndexBytes(-1, with(0, func(s *StreamInfo) { s.id = "\x86\x81\x01" })), ErrUnsupported},
		{"identifier above 16 bytes", testIndexBytes(-1, with(0, func(s *StreamInfo) { s.id = "\x86\x81" + strings.Repeat("\x80", 9) + "\x01" })), ErrUnsupported},
		{"size 13", testIndexBytes(-1, with(0, func(s *StreamInfo) { s.DictSize = 13 })), ErrCorrupt},
		{"size 1", testIndexBytes(-1, with(0, func(s *StreamInfo) { s.DictSize = 1 })), ErrCorrupt},
		{"negative size", testIndexBytes(-1, with(0, func(s *StreamInfo) { s.DictSize = -1 })), ErrCorrupt},
		{"size above the chunk limit", testIndexBytes(-1, []StreamInfo{testStreamInfo(0, "\x86\x01", 7, 4+MaxUserChunkSize+1)}), ErrCorrupt},
		{"entry before the first stream", testIndexBytes(-1, with(0, func(s *StreamInfo) { s.Offset = 10 }), 5), ErrCorrupt},
		{"stored entry at 0 without a stream there", testIndexBytes(-1, ss[1:], 0), ErrCorrupt},
		{"entry in an identifier", testIndexBytes(-1, ss, 1), ErrCorrupt},
		{"entry at a 0x21 chunk", testIndexBytes(-1, ss, 11), ErrCorrupt},
		{"entry at the end of a 0x21 chunk", testIndexBytes(-1, ss, 60), ErrCorrupt},
		{"entry at the end of an identifier", testIndexBytes(-1, ss, 209), ErrCorrupt},
		{"entry at a 0x22 chunk", testIndexBytes(-1, ss, 911), ErrCorrupt},
		{"entry at the end of a 0x22 chunk", testIndexBytes(-1, ss, 922), ErrCorrupt},
	} {
		var i Index
		if _, err := i.Load(tc.b); err != tc.err {
			t.Errorf("%s: %v, want %v", tc.name, err, tc.err)
		}
		if _, err := reference.LoadIndex(tc.b); (err == nil) != (tc.err == nil) {
			t.Errorf("%s: reference: %v", tc.name, err)
		}
	}
}

// appendStreams returns the streams ss as a 0x41 index stores them.
func appendStreams(ss []StreamInfo) []byte {
	b := testIndexBytes(-1, ss)
	n := len(testIndexBytes(-1, nil)) - 4 - len(IndexDictTrailer) - 1
	return b[n : len(b)-4-len(IndexDictTrailer)]
}

// TestCloseIndexReuse checks that the index CloseIndex returns stays intact when the writer writes the next stream.
func TestCloseIndexReuse(t *testing.T) {
	for _, c := range []int{1, 4} {
		w := NewWriter(io.Discard, WriterBlockSize(64<<10), WriterConcurrency(c), WriterPadding(1000))
		if _, err := w.Write(simdTestData(300 << 10)); err != nil {
			t.Fatal(err)
		}
		index, err := w.CloseIndex()
		if err != nil {
			t.Fatal(err)
		}
		var ix Index
		if _, err := ix.Load(index); err != nil || ix.TotalUncompressed != 300<<10 {
			t.Fatalf("concurrency %d: index of %d bytes, %v", c, ix.TotalUncompressed, err)
		}
		want := bytes.Clone(index)
		w.Reset(io.Discard)
		if _, err := w.Write(bytes.Repeat([]byte{0xff}, 10<<10)); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(index, want) {
			t.Errorf("concurrency %d: index changed by the next stream", c)
		}
	}
}

func TestWriterPadding(t *testing.T) {
	n := 100
	if testing.Short() {
		n = 5
	}
	rng := rand.New(rand.NewSource(0x1337))
	d := NewReader(nil)

	for i := 0; i < n; i++ {
		padding := (rng.Int() & 0xffff) + 1
		src := make([]byte, (rng.Int()&0xfffff)+1)
		for i := range src {
			src[i] = uint8(rng.Uint32()) & 3
		}
		var dst bytes.Buffer
		e := NewWriter(&dst, WriterPadding(padding))
		// Test the added padding is invisible.
		_, err := io.Copy(e, bytes.NewBuffer(src))
		if err != nil {
			t.Fatal(err)
		}
		err = e.Close()
		if err != nil {
			t.Fatal(err)
		}
		err = e.Close()
		if err != nil {
			t.Fatal(err)
		}

		if dst.Len()%padding != 0 {
			t.Fatalf("wanted size to be mutiple of %d, got size %d with remainder %d", padding, dst.Len(), dst.Len()%padding)
		}
		var got bytes.Buffer
		d.Reset(&dst)
		_, err = io.Copy(&got, d)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(src, got.Bytes()) {
			t.Fatal("output mismatch")
		}

		// Try after reset
		dst.Reset()
		e.Reset(&dst)
		_, err = io.Copy(e, bytes.NewBuffer(src))
		if err != nil {
			t.Fatal(err)
		}
		err = e.Close()
		if err != nil {
			t.Fatal(err)
		}
		if dst.Len()%padding != 0 {
			t.Fatalf("wanted size to be mutiple of %d, got size %d with remainder %d", padding, dst.Len(), dst.Len()%padding)
		}

		got.Reset()
		d.Reset(&dst)
		_, err = io.Copy(&got, d)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(src, got.Bytes()) {
			t.Fatal("output mismatch after reset")
		}
	}
}

// TestWriterPaddingIndexSize checks that an index after padding has the compressed size, also where the padding for it
// makes the size, and so the index, longer: the padding is then for the longer index, and can need more than a chunk.
func TestWriterPaddingIndexSize(t *testing.T) {
	opts := []WriterOption{WriterBlockSize(8 << 10), WriterConcurrency(1), WriterAddIndex(true), WriterPaddingSrc(zeroReader{})}
	// check writes n random bytes padded to pad, taking the stream before the padding as ending at offset at,
	// if set. It checks that the stream is padded and that its index has the size, and returns the index and
	// the number of padding chunks.
	check := func(n, pad int, at int64) (ix Index, chunks int) {
		data := make([]byte, n)
		rand.New(rand.NewSource(int64(n))).Read(data)
		end := len(testDictStream(t, data, 1, opts[:2]...))
		var buf bytes.Buffer
		w := NewWriter(&buf, append(opts, WriterPadding(pad))...)
		if _, err := w.Write(data); err != nil || w.Flush() != nil {
			t.Fatal(err)
		}
		skip := int64(0)
		if at > 0 {
			skip = at - int64(end)
		}
		w.written += skip
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		b := buf.Bytes()
		m := int(binary.LittleEndian.Uint32(b[len(b)-10:]))
		if _, err := ix.Load(b[len(b)-m:]); err != nil || ix.TotalCompressed != skip+int64(len(b)-m) || (skip+int64(len(b)))%int64(pad) != 0 {
			t.Fatalf("padding %d: index of compressed size %d, %v; want %d, in %d bytes", pad, ix.TotalCompressed, err, skip+int64(len(b)-m), skip+int64(len(b)))
		}
		for _, c := range testSplitChunks(b[end : len(b)-m]) {
			if c[0] != ChunkTypePadding {
				t.Fatalf("padding %d: chunk %x before the index", pad, c[0])
			}
			chunks++
		}
		return ix, chunks
	}
	// The stream ends at 8191 bytes, where an index of 31 bytes ends at 8222, and a size of 8192 or more takes 32.
	check(8167, 8223, 0)
	// Units of less than 4 bytes, before a size of 1 MiB, which takes one more varint byte: padding for the longer
	// index then takes as many units as a padding chunk needs.
	for pad := 2; pad <= 3; pad++ {
		for at := int64(1<<20 - 5); at < 1<<20; at++ {
			check(8167, pad, at)
		}
	}
	// Padding of more than a chunk holds, where it makes the size reach 128 MiB, which takes one more varint byte.
	// The stream is taken as that large. The padding must divide 128 MiB plus the shorter index, so the data size
	// is one whose index allows a padding of more than 4 MiB.
	const at = 1 << 27
	for n := 1000; n < 100<<10; n += 1000 {
		ix, _ := check(n, 2, 0)
		ls := int64(len(ix.appendTo(nil, ix.TotalUncompressed, at-1)))
		for k := (at+ls)/maxBlockSize + 1; (at+ls)/k > 4<<20+5; k++ {
			if (at+ls)%k == 0 {
				// The padding for the shorter index ends the size at 128 MiB, and that for the longer one before it.
				pad := int((at + ls) / k)
				if _, chunks := check(n, pad, at-int64(pad)+5); chunks != 2 {
					t.Fatalf("padding %d in %d chunks", pad, chunks)
				}
				return
			}
		}
	}
	t.Fatal("no data size for padding of more than 4 MiB")
}

// shortPadWriter takes half of the first write that is a padding chunk, and all other writes.
type shortPadWriter struct {
	bytes.Buffer
	cut bool
}

func (s *shortPadWriter) Write(p []byte) (int, error) {
	if !s.cut && len(p) > 0 && p[0] == ChunkTypePadding {
		s.cut = true
		return s.Buffer.Write(p[:len(p)/2])
	}
	return s.Buffer.Write(p)
}

// TestWriterPaddingShortWrite checks that no index follows padding that the destination took only part of,
// whose size the index would count, and that Written counts only what the destination took.
func TestWriterPaddingShortWrite(t *testing.T) {
	var dst shortPadWriter
	w := NewWriter(&dst, WriterConcurrency(1), WriterAddIndex(true), WriterPadding(1000))
	if _, err := w.Write(testDictRecords(1, 10<<10)); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != io.ErrShortWrite || !dst.cut {
		t.Fatalf("Close: %v, want %v", err, io.ErrShortWrite)
	}
	if bytes.HasSuffix(dst.Bytes(), []byte(IndexTrailer)) {
		t.Fatal("index after the cut padding")
	}
	if _, out := w.Written(); out != int64(dst.Len()) {
		t.Fatalf("Written: %d bytes, the destination took %d", out, dst.Len())
	}
}

// TestWriterWrittenWriteError checks that Written counts the bytes the destination took when a write to it fails,
// with none or part of it written, at every write of a stream with a dictionary, a user chunk and search tables.
func TestWriterWrittenWriteError(t *testing.T) {
	d, err := NewDict(testDictRecords(1, 16<<10), -1)
	if err != nil {
		t.Fatal(err)
	}
	data := testDictRecords(2, 100<<10)
	for _, c := range []int{1, 2} {
		opts := []WriterOption{WriterDict(d), WriterBlockSize(32 << 10), WriterConcurrency(c), WriterSearchTable(NewSearchTableConfig())}
		write := func(dst io.Writer) (*Writer, error) {
			w := NewWriter(dst, opts...)
			w.Write(data[:50<<10])
			w.AddUserChunk(MinUserSkippableChunk, []byte("chunk"))
			w.Write(data[50<<10:])
			return w, w.Close()
		}
		all := &failWriter{failAt: -1}
		if _, err := write(all); err != nil {
			t.Fatal(err)
		}
		for fail := range all.calls {
			for _, mode := range []string{"error", "short", "partial"} {
				fw := &failWriter{failAt: fail, mode: mode}
				w, err := write(fw)
				if _, out := w.Written(); err == nil || out != int64(fw.buf.Len()) {
					t.Errorf("cpu%d, fail at write %d of %d, %s: %v, Written %d bytes, the destination took %d", c, fail, all.calls, mode, err, out, fw.buf.Len())
				}
			}
		}
	}
}

func TestBigRegularWrites(t *testing.T) {
	var buf [maxBlockSize * 2]byte
	dst := bytes.NewBuffer(nil)
	enc := NewWriter(dst, WriterLevel(LevelSmallest))
	max := uint8(10)
	if testing.Short() {
		max = 4
	}
	for n := uint8(0); n < max; n++ {
		for i := range buf[:] {
			buf[i] = n
		}
		// Writes may not keep a reference to the data beyond the Write call.
		_, err := enc.Write(buf[:])
		if err != nil {
			t.Fatal(err)
		}
	}
	err := enc.Close()
	if err != nil {
		t.Fatal(err)
	}

	dec := NewReader(dst)
	_, err = io.Copy(io.Discard, dec)
	if err != nil {
		t.Fatal(err)
	}
}

func TestBigEncodeBuffer(t *testing.T) {
	const blockSize = 1 << 20
	var buf [blockSize * 2]byte
	dst := bytes.NewBuffer(nil)
	enc := NewWriter(dst, WriterBlockSize(blockSize), WriterLevel(LevelSmallest))
	max := uint8(10)
	if testing.Short() {
		max = 4
	}
	for n := uint8(0); n < max; n++ {
		// Change the buffer to a new value.
		for i := range buf[:] {
			buf[i] = n
		}
		err := enc.EncodeBuffer(buf[:])
		if err != nil {
			t.Fatal(err)
		}
		// We can write it again since we aren't changing it.
		err = enc.EncodeBuffer(buf[:])
		if err != nil {
			t.Fatal(err)
		}
		err = enc.Flush()
		if err != nil {
			t.Fatal(err)
		}
	}
	err := enc.Close()
	if err != nil {
		t.Fatal(err)
	}

	dec := NewReader(dst)
	n, err := io.Copy(io.Discard, dec)
	if err != nil {
		t.Fatal(err)
	}
	t.Log(n)
}

func TestBigEncodeBufferSync(t *testing.T) {
	const blockSize = 1 << 20
	var buf [blockSize * 2]byte
	dst := bytes.NewBuffer(nil)
	enc := NewWriter(dst, WriterBlockSize(blockSize), WriterConcurrency(1), WriterLevel(LevelSmallest))
	max := uint8(10)
	if testing.Short() {
		max = 2
	}
	for n := uint8(0); n < max; n++ {
		// Change the buffer to a new value.
		for i := range buf[:] {
			buf[i] = n
		}
		// When WriterConcurrency == 1 we can encode and reuse the buffer.
		err := enc.EncodeBuffer(buf[:])
		if err != nil {
			t.Fatal(err)
		}
	}
	err := enc.Close()
	if err != nil {
		t.Fatal(err)
	}

	dec := NewReader(dst)
	n, err := io.Copy(io.Discard, dec)
	if err != nil {
		t.Fatal(err)
	}
	t.Log(n)
}

func TestIndexStreamSmall(t *testing.T) {
	var buf bytes.Buffer
	w := NewWriter(&buf)
	w.Write(bytes.Repeat([]byte("abcdefgh"), 100))
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := IndexStream(bytes.NewReader(buf.Bytes())); err != nil {
		t.Fatal(err)
	}
}

// TestWriterConcurrencyIndex checks that the index, like the rest of the stream,
// doesn't depend on the concurrency: entries point at the blocks, not at the stream
// header, user chunks or search tables before them.
func TestWriterConcurrencyIndex(t *testing.T) {
	const bs = 256 << 10
	data := makeTestData(5 << 20)
	search := WriterSearchTable(NewSearchTableConfig().WithMatchLen(6).WithBytePrefix(' '))
	for _, api := range []string{"write", "buffer", "readfrom", "user", "search"} {
		t.Run(api, func(t *testing.T) {
			var want []byte
			for _, conc := range []int{1, 4} {
				var buf bytes.Buffer
				opts := []WriterOption{WriterConcurrency(conc), WriterBlockSize(bs), WriterAddIndex(true)}
				if api == "search" {
					opts = append(opts, search)
				}
				w := NewWriter(&buf, opts...)
				var err error
				switch api {
				case "write", "search":
					_, err = w.Write(data)
				case "buffer":
					err = w.EncodeBuffer(bytes.Clone(data))
				case "readfrom":
					_, err = w.ReadFrom(bytes.NewReader(data))
				case "user":
					for i, part := range [][]byte{data[:4*bs], data[4*bs:]} {
						if err = w.AddUserChunk(MinUserSkippableChunk+byte(i), []byte("user")); err == nil {
							_, err = w.Write(part)
						}
					}
				}
				if err == nil {
					err = w.Close()
				}
				if err != nil {
					t.Fatal(err)
				}
				var idx Index
				if err := idx.LoadStream(bytes.NewReader(buf.Bytes())); err != nil {
					t.Fatal(err)
				}
				if len(idx.Offsets) < 3 || idx.Offsets[0].CompressedOffset == 0 {
					t.Fatalf("concurrency %d: index %+v", conc, idx.Offsets)
				}
				if want == nil {
					want = buf.Bytes()
				} else if !bytes.Equal(buf.Bytes(), want) {
					t.Fatalf("concurrency %d: %d bytes differ from concurrency 1 (%d bytes)", conc, buf.Len(), len(want))
				}
			}
		})
	}
}

// TestWriterReadFromBuffer checks that ReadFrom consumes a *bytes.Buffer and
// doesn't read it after returning, so the caller may reuse it at once.
// Other types with a Bytes method must be read like any io.Reader.
func TestWriterReadFromBuffer(t *testing.T) {
	data := makeTestData(256 << 10)
	type withBytes struct{ *bytes.Buffer }
	for _, conc := range []int{1, 4} {
		for _, custom := range []bool{false, true} {
			t.Run(fmt.Sprintf("c-%d/custom-%v", conc, custom), func(t *testing.T) {
				encode := func(reuse bool) []byte {
					src := bytes.NewBuffer(bytes.Clone(data))
					var r io.Reader = src
					if custom {
						r = withBytes{src}
					}
					var buf bytes.Buffer
					// Slow 64 KiB blocks are still being encoded when a borrowing ReadFrom returns.
					w := NewWriter(&buf, WriterConcurrency(conc), WriterBlockSize(64<<10), WriterLevel(LevelSmallest))
					if n, err := w.ReadFrom(r); err != nil || n != int64(len(data)) {
						t.Fatalf("ReadFrom = %d, %v; want %d", n, err, len(data))
					}
					if src.Len() != 0 {
						t.Fatalf("source has %d unread bytes", src.Len())
					}
					if reuse {
						src.Reset()
						src.Write(bytes.Repeat([]byte{'X'}, len(data)))
					}
					if err := w.Close(); err != nil {
						t.Fatal(err)
					}
					return buf.Bytes()
				}
				if !bytes.Equal(encode(true), encode(false)) {
					t.Fatal("reusing the source after ReadFrom changed the stream")
				}
			})
		}
	}
}

// TestWriterReadFromDictTail checks that ReadFrom with a dictionary and without search tables passes on its last
// block before it returns, from a *bytes.Buffer or another reader alike: a user chunk added next follows it.
func TestWriterReadFromDictTail(t *testing.T) {
	d, err := NewDict(testDictRecords(1, 8<<10), -1)
	if err != nil {
		t.Fatal(err)
	}
	data := testDictRecords(2, 100<<10)
	for _, conc := range []int{1, 4} {
		var want []byte
		for _, r := range []io.Reader{bytes.NewBuffer(data), bytes.NewReader(data)} {
			var buf bytes.Buffer
			w := NewWriter(&buf, WriterDict(d), WriterConcurrency(conc), WriterBlockSize(64<<10))
			if _, err := w.ReadFrom(r); err != nil {
				t.Fatal(err)
			}
			if err := w.AddUserChunk(MinUserSkippableChunk, []byte("user")); err != nil || w.Close() != nil {
				t.Fatal(err)
			}
			user := false
			for b := buf.Bytes(); len(b) >= chunkHeaderSize; b = b[chunkHeaderSize+(int(b[1])|int(b[2])<<8|int(b[3])<<16):] {
				if user = user || b[0] == MinUserSkippableChunk; user && isDataChunk(b[0]) {
					t.Fatalf("concurrency %d, %T: a data chunk after the user chunk", conc, r)
				}
			}
			if !user {
				t.Fatalf("concurrency %d, %T: no user chunk", conc, r)
			}
			if want == nil {
				want = buf.Bytes()
			} else if !bytes.Equal(buf.Bytes(), want) {
				t.Fatalf("concurrency %d: ReadFrom of a %T differs from that of a *bytes.Buffer", conc, r)
			}
		}
	}
}

// TestWriterReadFromUnexpectedEOF checks that ReadFrom returns an io.ErrUnexpectedEOF of its source after a short
// read, which io.ReadFull can't tell from the end of the source, and keeps it, so Close doesn't end the stream.
func TestWriterReadFromUnexpectedEOF(t *testing.T) {
	d, err := NewDict(testDictRecords(1, 8<<10), -1)
	if err != nil {
		t.Fatal(err)
	}
	data := testDictRecords(2, 100<<10)
	for name, opts := range map[string][]WriterOption{
		"plain":  nil,
		"search": {WriterSearchTable(NewSearchTableConfig())},
		"dict":   {WriterDict(d)},
	} {
		// The error after the data, and with the read that fills the buffer, followed by io.EOF.
		for i := range 2 {
			br := bytes.NewReader(data)
			src := io.Reader(&fullErrReader{r: br, err: io.ErrUnexpectedEOF})
			if i == 0 {
				src = io.MultiReader(br, iotest.ErrReader(io.ErrUnexpectedEOF))
			}
			var buf bytes.Buffer
			w := NewWriter(&buf, append(opts, WriterBlockSize(64<<10))...)
			n, err := w.ReadFrom(src)
			if want := int64(len(data) - br.Len()); n != want || err != io.ErrUnexpectedEOF {
				t.Errorf("%s/%d: ReadFrom: %d, %v; want %d", name, i, n, err, want)
			}
			if err := w.Close(); err != io.ErrUnexpectedEOF {
				t.Errorf("%s/%d: Close: %v", name, i, err)
			}
		}
	}
}

// fullErrReader returns err with the first read that fills its buffer, and io.EOF after it.
type fullErrReader struct {
	r   io.Reader
	err error
}

func (f *fullErrReader) Read(p []byte) (int, error) {
	if f.err == nil {
		return 0, io.EOF
	}
	n, err := f.r.Read(p)
	if n == len(p) {
		err, f.err = f.err, nil
	}
	return n, err
}

// simdTestData returns n bytes of text, with a random part that doesn't compress
// and a table of numbers for delta literals.
func simdTestData(n int) []byte {
	b := makeTestData(n)
	rng := rand.New(rand.NewSource(0x51))
	rng.Read(b[n/3 : n/3+min(n/8, 48<<10)])
	for i := 2 * n / 3; i+4 <= min(n, 2*n/3+64<<10); i += 4 {
		binary.LittleEndian.PutUint32(b[i:], uint32(i*i>>10))
	}
	return b
}

// streamChunks returns the number of chunks of each type in the MinLZ stream b.
func streamChunks(t testing.TB, b []byte) (n [256]int) {
	t.Helper()
	for len(b) > 0 {
		if len(b) < 4 {
			t.Fatal("truncated chunk header")
		}
		l := 4 + (int(b[1]) | int(b[2])<<8 | int(b[3])<<16)
		if l > len(b) {
			t.Fatal("truncated chunk")
		}
		n[b[0]]++
		b = b[l:]
	}
	return n
}

// testSIMDStreamRead checks that comp decodes to want with every reader API.
// comp must have an index.
func testSIMDStreamRead(t *testing.T, comp, want []byte) {
	t.Helper()
	type readerOnly struct{ io.Reader }
	got, err := io.ReadAll(readerOnly{NewReader(bytes.NewReader(comp))})
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("Read: err %v, equal %v", err, bytes.Equal(got, want))
	}
	var buf bytes.Buffer
	if _, err := NewReader(bytes.NewReader(comp)).DecodeConcurrent(&buf, 4); err != nil || !bytes.Equal(buf.Bytes(), want) {
		t.Fatalf("DecodeConcurrent: err %v, equal %v", err, bytes.Equal(buf.Bytes(), want))
	}
	idx, err := IndexStream(bytes.NewReader(comp))
	if err != nil {
		t.Fatal("IndexStream:", err)
	}
	var index Index
	if _, err := index.Load(idx); err != nil {
		t.Fatal(err)
	}
	rs, err := NewReader(bytes.NewReader(comp)).ReadSeeker(nil)
	if err != nil {
		t.Fatal("ReadSeeker:", err)
	}
	tmp := make([]byte, 1000)
	for _, off := range []int64{0, int64(len(want)/3 + 7), int64(len(want) / 2), int64(len(want) - 100)} {
		wantAt := want[off:min(int(off)+len(tmp), len(want))]
		if _, err := rs.Seek(off, io.SeekStart); err != nil {
			t.Fatal("Seek:", err)
		}
		if n, err := io.ReadFull(rs, tmp[:len(wantAt)]); err != nil || !bytes.Equal(tmp[:n], wantAt) {
			t.Fatalf("Seek %d: err %v", off, err)
		}
		if n, err := rs.ReadAt(tmp[:len(wantAt)], off); (err != nil && err != io.EOF) || !bytes.Equal(tmp[:n], wantAt) {
			t.Fatalf("ReadAt %d: err %v", off, err)
		}
		dec := NewReader(bytes.NewReader(comp))
		if err := dec.Skip(off); err != nil {
			t.Fatal("Skip:", err)
		}
		if got, err := io.ReadAll(dec); err != nil || !bytes.Equal(got, want[off:]) {
			t.Fatalf("Skip %d: err %v", off, err)
		}
		c, u, err := index.Find(off)
		if err != nil {
			t.Fatal(err)
		}
		dec = NewReader(bytes.NewReader(comp[c:]), ReaderIgnoreStreamIdentifier())
		if err := dec.Skip(off - u); err != nil {
			t.Fatal("Skip from index:", err)
		}
		if n, err := io.ReadFull(dec, tmp[:len(wantAt)]); err != nil || !bytes.Equal(tmp[:n], wantAt) {
			t.Fatalf("read from index %d: err %v", off, err)
		}
	}
}

func TestWriterSIMD(t *testing.T) {
	n := 3 << 20
	if testing.Short() {
		n = 600 << 10
	}
	data := simdTestData(n)
	type readerOnly struct{ io.Reader }
	writes := []struct {
		name string
		opts []WriterOption
		fn   func(w *Writer) error
	}{
		{"write", []WriterOption{WriterPadding(1000)}, func(w *Writer) error {
			rng := rand.New(rand.NewSource(1))
			for p := data; len(p) > 0; {
				k := min(len(p), rng.Intn(200<<10)+1)
				if _, err := w.Write(p[:k]); err != nil {
					return err
				}
				p = p[k:]
			}
			return nil
		}},
		{"readfrom-buffer", nil, func(w *Writer) error {
			_, err := w.ReadFrom(bytes.NewBuffer(data))
			return err
		}},
		{"readfrom-reader", nil, func(w *Writer) error {
			_, err := w.ReadFrom(readerOnly{bytes.NewReader(data)})
			return err
		}},
		{"encodebuffer-flush", nil, func(w *Writer) error {
			if err := w.EncodeBuffer(data[:n/2]); err != nil {
				return err
			}
			if err := w.Flush(); err != nil {
				return err
			}
			return w.EncodeBuffer(data[n/2:])
		}},
	}
	var k int
	for _, level := range simdLevels {
		// The write paths are the same for every level. TestWriterSIMDChunks has LevelUltraSIMD.
		if level == LevelUltraSIMD && testing.Short() {
			continue
		}
		for _, bs := range []int{4 << 10, 64 << 10, 1 << 20, 8 << 20} {
			for _, conc := range []int{1, 4} {
				for _, wr := range writes {
					// -short runs every fifth case. 5 shares no factor with the loop sizes, so every pair of settings still runs.
					if k++; testing.Short() && k%5 != 0 {
						continue
					}
					t.Run(fmt.Sprintf("level-%d/bs-%d/c-%d/%s", level, bs, conc, wr.name), func(t *testing.T) {
						var buf bytes.Buffer
						w := NewWriter(&buf, append(wr.opts, WriterLevel(level), WriterBlockSize(bs), WriterConcurrency(conc), WriterAddIndex(true))...)
						if err := wr.fn(w); err != nil {
							t.Fatal(err)
						}
						if err := w.Close(); err != nil {
							t.Fatal(err)
						}
						comp := buf.Bytes()
						if in, out := w.Written(); in != int64(n) || out != int64(len(comp)) {
							t.Fatalf("Written: %d, %d", in, out)
						}
						if comp[len(magicChunk)]&streamFlagSIMD == 0 {
							t.Fatal("stream identifier has no SIMD flag")
						}
						if c := streamChunks(t, comp); c[chunkTypeMinLZSIMD] == 0 || c[chunkTypeMinLZCompressedData] != 0 {
							t.Fatalf("got %d SIMD and %d MinLZ chunks", c[chunkTypeMinLZSIMD], c[chunkTypeMinLZCompressedData])
						}
						testSIMDStreamRead(t, comp, data)
					})
				}
			}
		}
	}
}

// TestWriterSIMDChunks checks the layout of SIMD chunks against the block encoder.
func TestWriterSIMDChunks(t *testing.T) {
	data := simdTestData(300 << 10)
	for _, level := range simdLevels {
		// Concurrent EncodeBuffer gives the encoder the smallest output buffer.
		for _, conc := range []int{1, 2} {
			// Under race, one level encoded concurrently covers the goroutines, and the rest run without it.
			if race.Enabled && (conc == 1 || level != LevelBalancedSIMD) {
				continue
			}
			var buf bytes.Buffer
			w := NewWriter(&buf, WriterLevel(level), WriterBlockSize(16<<10), WriterConcurrency(conc))
			if err := w.EncodeBuffer(data); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			comp := buf.Bytes()[len(magicChunk)+1:]
			var types [256]int
			for off := 0; len(comp) > 0; {
				l := int(comp[1]) | int(comp[2])<<8 | int(comp[3])<<16
				payload := comp[4 : 4+l]
				types[comp[0]]++
				src := data[off:min(off+16<<10, len(data))]
				switch comp[0] {
				case chunkTypeMinLZSIMD:
					block := TryEncode(nil, src, level)
					if binary.LittleEndian.Uint64(payload) != xxh3.Hash(src) || !bytes.Equal(payload[simdHashSize:], block[1:]) {
						t.Fatalf("level %d: SIMD chunk at %d differs from TryEncode", level, off)
					}
					off += len(src)
				case chunkTypeUncompressedData:
					if TryEncode(nil, src, level) != nil {
						t.Fatalf("level %d: uncompressed chunk at %d compresses with TryEncode", level, off)
					}
					off += l - checksumSize
				}
				comp = comp[4+l:]
			}
			if types[chunkTypeMinLZSIMD] == 0 || types[chunkTypeUncompressedData] == 0 {
				t.Fatalf("level %d: got %d SIMD and %d uncompressed chunks", level, types[chunkTypeMinLZSIMD], types[chunkTypeUncompressedData])
			}
		}
	}
}

// TestWriterEncodeOptions checks that the SIMD chunks of a Writer with WriterEncodeOptions are the blocks of EncodeOpt
// with the options of every call, and that an option out of range fails the Writer.
func TestWriterEncodeOptions(t *testing.T) {
	data := simdTestData(300 << 10)
	var buf bytes.Buffer
	w := NewWriter(&buf, WriterLevel(LevelBalancedSIMD), WriterBlockSize(64<<10),
		WriterEncodeOptions(EncoderSplitLong(2)), WriterEncodeOptions(EncoderNoOverlap(true)))
	if err := w.EncodeBuffer(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	comp, simd := buf.Bytes()[len(magicChunk)+1:], 0
	for off := 0; len(comp) > 0; {
		l := int(comp[1]) | int(comp[2])<<8 | int(comp[3])<<16
		src := data[off:min(off+64<<10, len(data))]
		switch comp[0] {
		case chunkTypeMinLZSIMD:
			block, err := EncodeOpt(nil, src, LevelBalancedSIMD, EncoderSplitLong(2), EncoderNoOverlap(true))
			if err != nil || !bytes.Equal(comp[4+simdHashSize:4+l], block[1:]) {
				t.Fatalf("SIMD chunk at %d differs from EncodeOpt: %v", off, err)
			}
			simd++
			off += len(src)
		case chunkTypeUncompressedData:
			off += l - checksumSize
		}
		comp = comp[4+l:]
	}
	if simd == 0 {
		t.Fatal("no SIMD chunks")
	}
	w = NewWriter(io.Discard, WriterEncodeOptions(EncoderEntropyLimit(uint8(len(simdEntropyLimit)))))
	if _, err := w.Write(data); err == nil {
		t.Fatal("no error for an option out of range")
	}
}

// TestWriterSIMDIdentifier checks that the stream identifier and the sidecar identifier
// have the SIMD flag exactly for SIMD levels, and that WriterLevel takes the levels Encode takes.
func TestWriterSIMDIdentifier(t *testing.T) {
	data := makeTestData(10 << 10)
	for level := -2; level <= LevelSIMDDelta|LevelUltraSIMD+1; level++ {
		_, encErr := Encode(nil, data, level)
		// A user chunk first makes AddUserChunk write the identifier.
		for i := range 4 {
			userFirst, conc := i&1 != 0, 1+i>>1
			var main, side bytes.Buffer
			w := NewWriter(&main, WriterLevel(level), WriterConcurrency(conc), WriterSearchTable(NewSearchTableConfig()), WriterSidecar(&side))
			var err error
			if userFirst {
				err = w.AddUserChunk(MinUserSkippableChunk, []byte("user"))
			}
			if err == nil {
				_, err = w.Write(data)
			}
			if err == nil {
				err = w.Close()
			}
			if (err == nil) != (encErr == nil) {
				t.Fatalf("level %d: writer error %v, Encode error %v", level, err, encErr)
			}
			if err != nil {
				if err != ErrInvalidLevel {
					t.Fatalf("level %d: %v", level, err)
				}
				continue
			}
			simd := isSIMDLevel(level)
			for _, b := range [][]byte{main.Bytes(), side.Bytes()} {
				if got := b[len(magicChunk)]&streamFlagSIMD != 0; got != simd {
					t.Fatalf("level %d, user chunk %v, concurrency %d: SIMD flag %v", level, userFirst, conc, got)
				}
			}
			if got, err := io.ReadAll(NewReader(&main)); err != nil || !bytes.Equal(got, data) {
				t.Fatalf("level %d: %v", level, err)
			}
		}
	}
}

// TestWriterUserChunkFirst checks that a stream that starts with a user chunk gets its search info chunk,
// right after the stream identifier.
func TestWriterUserChunkFirst(t *testing.T) {
	data := makeTestData(100 << 10)
	for _, c := range []int{1, 4} {
		var buf bytes.Buffer
		w := NewWriter(&buf, WriterConcurrency(c), WriterSearchTable(NewSearchTableConfig()))
		if err := w.AddUserChunk(MinUserSkippableChunk, []byte("user")); err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write(data); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		b := buf.Bytes()
		if n := streamChunks(t, b)[chunkTypeSearchInfo]; n != 1 || b[len(magicChunk)+1] != chunkTypeSearchInfo {
			t.Fatalf("concurrency %d: %d search info chunks, chunk 0x%x after the identifier", c, n, b[len(magicChunk)+1])
		}
	}
}

// TestWriterSIMDHash checks the hash of SIMD chunks against XXH3 64 bit, seed 0, values of the C implementation.
func TestWriterSIMDHash(t *testing.T) {
	for n, want := range map[int]uint64{1000: 0x30e4c5246f300d11, 4095: 0x268198759d7bdf74} {
		data := make([]byte, n)
		for i := range data {
			data[i] = byte((i + 1) % 251)
		}
		var buf bytes.Buffer
		w := NewWriter(&buf, WriterLevel(LevelFastestSIMD))
		if _, err := w.Write(data); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		chunk := buf.Bytes()[len(magicChunk)+1:]
		if chunk[0] != chunkTypeMinLZSIMD || binary.LittleEndian.Uint64(chunk[4:]) != want {
			t.Fatalf("%d bytes: chunk type %#x, hash %#x, want %#x", n, chunk[0], binary.LittleEndian.Uint64(chunk[4:]), want)
		}
	}
}

// testDictStream returns data written with opts: by method 0 in small writes, 1 in one write, 2 with ReadFrom, 3 with EncodeBuffer.
func testDictStream(t testing.TB, data []byte, method int, opts ...WriterOption) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := NewWriter(&buf, opts...)
	var err error
	switch method {
	case 0:
		// Odd sizes fill the input buffer across writes.
		for p := data; len(p) > 0 && err == nil; p = p[min(len(p), 10007):] {
			_, err = w.Write(p[:min(len(p), 10007)])
		}
	case 1:
		_, err = w.Write(data)
	case 2:
		_, err = w.ReadFrom(bytes.NewReader(data))
	case 3:
		err = w.EncodeBuffer(data)
	}
	if err == nil {
		err = w.Close()
	}
	if err != nil {
		t.Fatal(err)
	}
	if in, out := w.Written(); in != int64(len(data)) || out != int64(buf.Len()) {
		t.Fatalf("Written: %d, %d; want %d, %d", in, out, len(data), buf.Len())
	}
	return buf.Bytes()
}

// testDictRead checks that stream decodes to want with Read, WriteTo, DecodeConcurrent, AppendTo, AppendDecompressed,
// Skip and the reference decoder, with the application dictionaries dicts.
func testDictRead(t testing.TB, stream, want []byte, dicts ...*Dict) {
	t.Helper()
	type readerOnly struct{ io.Reader }
	newReader := func() *Reader { return NewReader(bytes.NewReader(stream), ReaderDicts(dicts...)) }
	check := func(name string, got []byte, err error) {
		t.Helper()
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("%s: %v, mismatch at %d of %d", name, err, matchLen(got, want), len(want))
		}
	}
	got, err := io.ReadAll(readerOnly{newReader()})
	check("Read", got, err)
	var out bytes.Buffer
	_, err = newReader().WriteTo(&out)
	check("WriteTo", out.Bytes(), err)
	out.Reset()
	_, err = newReader().DecodeConcurrent(&out, 4)
	check("DecodeConcurrent", out.Bytes(), err)
	got, err = AppendDecompressed(nil, stream, -1, 4, ReaderDicts(dicts...))
	check("AppendDecompressed", got, err)
	// After Reset, AppendTo decodes SIMD blocks with a dictionary in the buffers it kept.
	r := newReader()
	got, err = r.AppendTo(nil, -1, 4)
	check("AppendTo", got, err)
	r.Reset(bytes.NewReader(stream))
	got, err = r.AppendTo(nil, -1, 4)
	check("AppendTo after Reset", got, err)
	// Skips go past blocks without decoding them, then decode the block they end in.
	for _, off := range []int{len(want) / 3, max(len(want)-1, 0)} {
		r := newReader()
		if err := r.Skip(int64(off)); err != nil {
			t.Fatalf("Skip(%d): %v", off, err)
		}
		got, err := io.ReadAll(readerOnly{r})
		check(fmt.Sprintf("Skip(%d)", off), append(want[:off:off], got...), err)
	}
	// The reference runs on the goroutine of the test, so the tests without the race detector check against it.
	if race.Enabled {
		return
	}
	check("reference", testRefStream(t, stream, dicts...), nil)
}

// testBlockTypes returns the number of compressed blocks of each block type in the stream b.
func testBlockTypes(b []byte) (n [minLZPhraseBlockType + 1]int) {
	for len(b) >= 4 {
		l := 4 + (int(b[1]) | int(b[2])<<8 | int(b[3])<<16)
		at := -1
		switch b[0] {
		case chunkTypeMinLZCompressedData, chunkTypeMinLZCompressedDataCompCRC:
			at = 4 + checksumSize
		case chunkTypeMinLZSIMD:
			at = 4 + simdHashSize
		}
		if at >= 0 && at < len(b) {
			if v, _ := binary.Uvarint(b[at:]); v>>24 < uint64(len(n)) {
				n[v>>24]++
			}
		}
		b = b[min(l, len(b)):]
	}
	return n
}

// TestWriterDict checks streams with dictionaries at every level, embedded and named by ID, written and read
// every way, with block sizes of 4 KiB, 64 KiB and the default.
func TestWriterDict(t *testing.T) {
	content := testDictRecords(1, MaxDictContentSize)
	entries := testDictRecordEntries()
	small, err := NewDict(content[:2000], 1000)
	if err != nil {
		t.Fatal(err)
	}
	phrases := testPhraseDict(t, content[:30<<10], -1, entries)
	tables, _ := testSIMDDict(t, content, 100, testFullTables(), entries)
	// Random data gives stored blocks.
	data := testDictRecords(2, 2300<<10)
	rand.New(rand.NewSource(3)).Read(data[10<<10 : 90<<10])
	cases := []struct {
		name      string
		d         *Dict
		blockSize int
		data      []byte
	}{
		{"4K", small, 4 << 10, data[:60<<10]},
		{"64K-phrases", phrases, 64 << 10, data[:400<<10]},
		{"default-tables", tables, defaultBlockSize, data},
	}
	for ci, c := range cases {
		// The blocks that use the dictionary, at MinLZ levels and at SIMD levels.
		var dictBlocks [2]int
		for li, level := range testDictAllLevels {
			// The default block size takes the longest.
			if c.blockSize == defaultBlockSize && (testing.Short() || race.Enabled) && level != LevelFastest && level != LevelBalancedSIMD {
				continue
			}
			k := ci + li
			method, conc := k%4, 1+3*(k/4%2)
			for _, byID := range []bool{false, true} {
				name := fmt.Sprintf("%s, level %d, method %d, concurrency %d, by ID %v", c.name, level, method, conc, byID)
				opt, typ := WriterDict(c.d), byte(chunkTypeDict)
				if byID {
					opt, typ = WriterDictID(c.d), chunkTypeDictID
				}
				stream := testDictStream(t, c.data, method, opt, WriterLevel(level), WriterConcurrency(conc), WriterBlockSize(c.blockSize))
				hdr := makeHeader(c.blockSize, isSIMDLevel(level), true)
				if !bytes.HasPrefix(stream, hdr) || stream[len(hdr)] != typ {
					t.Fatalf("%s: stream starts with %x", name, stream[:len(hdr)+1])
				}
				bt := testBlockTypes(stream)
				simd := 0
				if isSIMDLevel(level) {
					simd = 1
				}
				dictBlocks[simd] += bt[simdDictBlockType] + bt[minLZDictBlockType] + bt[simdPhraseBlockType] + bt[minLZPhraseBlockType]
				if !byID {
					testDictRead(t, stream, c.data)
					continue
				}
				testDictRead(t, stream, c.data, c.d)
				var missing DictMissingError
				if _, err := io.ReadAll(NewReader(bytes.NewReader(stream))); !errors.As(err, &missing) || missing.ID != c.d.ID() || !errors.Is(err, ErrDictMissing) {
					t.Fatalf("%s: without the dictionary: %v", name, err)
				}
			}
		}
		if dictBlocks[0] == 0 || dictBlocks[1] == 0 {
			t.Errorf("%s: blocks with the dictionary at MinLZ levels %d, SIMD levels %d", c.name, dictBlocks[0], dictBlocks[1])
		}
	}
}

// TestWriterDictBuffers checks that the dictionary and its content stay intact over streams that write it,
// with blocks of 4 KiB after a content of 128 KiB, and stored blocks.
func TestWriterDictBuffers(t *testing.T) {
	d, err := NewDict(testDictRecords(1, MaxDictContentSize), -1)
	if err != nil {
		t.Fatal(err)
	}
	stored, content := bytes.Clone(d.Bytes()), bytes.Clone(d.content)
	data := testDictRecords(2, 200<<10)
	rand.New(rand.NewSource(4)).Read(data[50<<10 : 100<<10])
	for i := range 6 {
		stream := testDictStream(t, data, i%4, WriterDict(d), WriterBlockSize(MaxDictContentSize+4<<10), WriterConcurrency(1+i%2*3))
		if !bytes.Equal(d.Bytes(), stored) || !bytes.Equal(d.content, content) {
			t.Fatalf("stream %d changed the dictionary", i)
		}
		if bt := testBlockTypes(stream); bt[minLZDictBlockType] == 0 {
			t.Fatalf("stream %d: no blocks with the dictionary", i)
		}
		testDictRead(t, stream, data)
	}
}

// TestWriterDictOptions checks the options that take dictionaries, and the order of the chunks that start a stream.
func TestWriterDictOptions(t *testing.T) {
	d, err := NewDict(testDictRecords(1, 8<<10), -1)
	if err != nil {
		t.Fatal(err)
	}
	for name, opts := range map[string][]WriterOption{
		"nil":        {WriterDict(nil)},
		"nil-id":     {WriterDictID(nil)},
		"block-size": {WriterDict(d), WriterBlockSize(8 << 10)},
		"sidecar":    {WriterDict(d), WriterSidecar(io.Discard)},
	} {
		_, err := NewWriter(io.Discard, opts...).Write([]byte("data"))
		if err == nil {
			t.Errorf("%s: no error", name)
		}
		// SetSidecar reports the option's error, not errClosed (mz calls it first).
		if err2 := NewWriter(io.Discard, opts...).SetSidecar(nil); err2 == nil || err2.Error() != err.Error() {
			t.Errorf("%s: SetSidecar gave %v, want %v", name, err2, err)
		}
	}
	w := NewWriter(io.Discard, WriterDict(d), WriterSearchTable(NewSearchTableConfig()))
	if err := w.SetSidecar(io.Discard); err != nil {
		t.Error("SetSidecar with a dictionary:", err)
	}

	// The search info chunk follows the dictionary chunk, also when a user chunk starts the stream.
	data := testDictRecords(2, 100<<10)
	for _, c := range []int{1, 4} {
		for _, byID := range []bool{false, true} {
			opt := WriterDict(d)
			if byID {
				opt = WriterDictID(d)
			}
			var buf bytes.Buffer
			w := NewWriter(&buf, opt, WriterConcurrency(c), WriterSearchTable(NewSearchTableConfig()), WriterBlockSize(32<<10))
			if err := w.AddUserChunk(MinUserSkippableChunk, []byte("user")); err != nil {
				t.Fatal(err)
			}
			if _, err := w.Write(data); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			b := buf.Bytes()
			var types []byte
			for i := 0; len(types) < 4; i += 4 + (int(b[i+1]) | int(b[i+2])<<8 | int(b[i+3])<<16) {
				types = append(types, b[i])
			}
			want := []byte{ChunkTypeStreamIdentifier, chunkTypeDict, chunkTypeSearchInfo, MinUserSkippableChunk}
			if byID {
				want[1] = chunkTypeDictID
			}
			if !bytes.Equal(types, want) {
				t.Errorf("concurrency %d, by ID %v: chunks %x, want %x", c, byID, types, want)
			}
			if byID {
				testDictRead(t, b, data, d)
			} else {
				testDictRead(t, b, data)
			}
		}
	}
	// An empty stream doesn't start, however it is written.
	for method := range 4 {
		for _, opts := range [][]WriterOption{{WriterConcurrency(1)}, {WriterConcurrency(4)}, {WriterConcurrency(1), WriterFlushOnWrite()}} {
			if s := testDictStream(t, nil, method, append(opts, WriterDictID(d))...); len(s) > 6 || s[0] != chunkTypeEOF {
				t.Errorf("empty stream, method %d, %d options: %x", method, len(opts), s)
			}
		}
	}
	// Search tables hold blocks back for the overlap of the next, and flushes on writes cut short blocks.
	for method := range 4 {
		for _, c := range []int{1, 4} {
			for _, opt := range []WriterOption{WriterSearchTable(NewSearchTableConfig()), WriterFlushOnWrite()} {
				testDictRead(t, testDictStream(t, data, method, WriterDict(d), opt, WriterConcurrency(c), WriterBlockSize(32<<10)), data)
			}
		}
	}
}

// TestWriterDictComment checks that streams embed dictionaries without their comments, and that their indexes list
// the size of the chunk written. Readers take embedded dictionaries with a comment too, with the same ID (SPEC_DICT.md 1.1).
func TestWriterDictComment(t *testing.T) {
	d := testPhraseDict(t, testDictRecords(1, 16<<10), 100, testDictRecordEntries())
	bare, err := d.WithComment("")
	if err != nil {
		t.Fatal(err)
	}
	data := testDictRecords(2, 300<<10)
	stream := testDictStream(t, data, 1, WriterDict(d), WriterBlockSize(32<<10), WriterAddIndex(true))
	at, n := chunkHeaderSize+int(stream[1]), len(bare.Bytes())
	if !bytes.Equal(stream[at:at+chunkHeaderSize+n], slices.Concat([]byte{chunkTypeDict}, le24(n), bare.Bytes())) {
		t.Fatal("the stream doesn't embed the dictionary without its comment")
	}
	var wi Index
	if err := wi.LoadStream(bytes.NewReader(stream)); err != nil || len(wi.Streams) != 1 || wi.Streams[0].DictSize != chunkHeaderSize+n {
		t.Fatalf("index of the writer: %v, %+v", err, wi.Streams)
	}
	testDictRead(t, stream, data)
	testDictRead(t, stream, data, d)
	byID := testDictStream(t, data, 1, WriterDictID(d), WriterBlockSize(32<<10))
	testDictRead(t, byID, data, d)
	testDictRead(t, byID, data, bare)

	// A stream that embeds the dictionary with its comment.
	plain := testDictStream(t, data, 1, WriterDict(d), WriterBlockSize(32<<10))
	commented := slices.Concat(plain[:at], []byte{chunkTypeDict}, le24(len(d.Bytes())), d.Bytes(), plain[at+chunkHeaderSize+n:])
	testDictRead(t, commented, data)
	testDictRead(t, commented, data, bare)
	// An index of both lists the dictionary with two sizes.
	file, want := slices.Concat(plain, commented), slices.Concat(data, data)
	idx, err := IndexStream(bytes.NewReader(file))
	if err != nil {
		t.Fatal(err)
	}
	var ix Index
	if _, err := ix.Load(idx); err != nil {
		t.Fatal(err)
	}
	if s := ix.Streams; len(s) != 2 || s[0].DictID != d.ID() || s[1].DictID != d.ID() || s[0].DictSize != chunkHeaderSize+n || s[1].DictSize != chunkHeaderSize+len(d.Bytes()) {
		t.Fatalf("streams %+v", s)
	}
	var offs []int64
	for _, e := range ix.Offsets {
		offs = append(offs, e.UncompressedOffset+100)
	}
	testIndexDecode(t, "comment", file, idx, want, offs)
}
