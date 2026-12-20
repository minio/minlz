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
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/minio/minlz/internal/reference"
)

// makeTestData builds a chunk of mixed text data that compresses well.
func makeTestData(n int) []byte {
	rng := rand.New(rand.NewSource(0xdead))
	lines := []string{
		`{"timestamp":"2024-01-15T10:11:12Z","level":"INFO","msg":"hello world"}` + "\n",
		`{"timestamp":"2024-01-15T10:11:13Z","level":"WARN","msg":"needle in the haystack"}` + "\n",
		`{"timestamp":"2024-01-15T10:11:14Z","level":"ERROR","msg":"something failed"}` + "\n",
		`{"timestamp":"2024-01-15T10:11:15Z","level":"DEBUG","msg":"verbose log entry"}` + "\n",
		`{"timestamp":"2024-01-15T10:11:16Z","level":"INFO","msg":"shutting down"}` + "\n",
	}
	var buf bytes.Buffer
	for buf.Len() < n {
		buf.WriteString(lines[rng.Intn(len(lines))])
	}
	return buf.Bytes()[:n]
}

// countOccurrences counts overlapping occurrences of pattern in data
// (advances by 1 each match, matching the searcher's semantics).
func countOccurrences(data, pattern []byte) int {
	n := 0
	off := 0
	for {
		i := bytes.Index(data[off:], pattern)
		if i < 0 {
			break
		}
		n++
		off += i + 1
	}
	return n
}

// countingReaderAt wraps an io.ReaderAt and counts calls + bytes.
type countingReaderAt struct {
	r     io.ReaderAt
	calls atomic.Int64
	bytes atomic.Int64
}

func (c *countingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	c.calls.Add(1)
	n, err := c.r.ReadAt(p, off)
	c.bytes.Add(int64(n))
	return n, err
}

func TestWriterSidecar_RoundTrip(t *testing.T) {
	data := makeTestData(200 << 10) // 200 KB to span several blocks
	for _, cc := range []int{1, 4} {
		t.Run(fmt.Sprintf("concurrency=%d", cc), func(t *testing.T) {
			var main, side bytes.Buffer
			w := NewWriter(&main,
				WriterBlockSize(64<<10),
				WriterConcurrency(cc),
				WriterSearchTable(NewSearchTableConfig().WithMatchLen(6)),
				WriterSidecar(&side),
			)
			if _, err := w.Write(data); err != nil {
				t.Fatalf("Write: %v", err)
			}
			if err := w.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			// Main stream must decompress to the original data.
			r := NewReader(bytes.NewReader(main.Bytes()))
			var got bytes.Buffer
			if _, err := r.WriteTo(&got); err != nil {
				t.Fatalf("decompress main: %v", err)
			}
			if !bytes.Equal(got.Bytes(), data) {
				t.Fatalf("round-trip mismatch: got %d bytes, want %d", got.Len(), len(data))
			}

			// Sidecar must be a valid MinLZ stream — its 0x45/0x46/0x47 chunks
			// are skippable so NewReader can read it without producing data.
			rSide := NewReader(bytes.NewReader(side.Bytes()))
			n, err := io.Copy(io.Discard, rSide)
			if err != nil {
				t.Fatalf("read sidecar as stream: %v (read %d)", err, n)
			}
			if n != 0 {
				t.Fatalf("sidecar produced %d bytes of decoded output; expected 0", n)
			}
		})
	}
}

func TestSidecarSearcher_MatchesBlockSearcher(t *testing.T) {
	data := makeTestData(300 << 10)
	patterns := [][]byte{
		[]byte("needle in the haystack"),
		[]byte(`"level":"ERROR"`),
		[]byte(`shutting down`),
		[]byte(`":"2024-01-15T10:11:1`),
		[]byte(`absolutely-not-present`),
	}

	cfg := NewSearchTableConfig().WithMatchLen(6)
	t.Run("inline-vs-sidecar", func(t *testing.T) {
		// Inline-tabled stream.
		var inline bytes.Buffer
		w := NewWriter(&inline,
			WriterBlockSize(64<<10),
			WriterConcurrency(1),
			WriterSearchTable(cfg),
		)
		if _, err := w.Write(data); err != nil {
			t.Fatalf("write inline: %v", err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("close inline: %v", err)
		}

		// Sidecar-mode stream.
		var main, side bytes.Buffer
		w2 := NewWriter(&main,
			WriterBlockSize(64<<10),
			WriterConcurrency(1),
			WriterSearchTable(cfg),
			WriterSidecar(&side),
		)
		if _, err := w2.Write(data); err != nil {
			t.Fatalf("write sidecar: %v", err)
		}
		if err := w2.Close(); err != nil {
			t.Fatalf("close sidecar: %v", err)
		}

		for _, pat := range patterns {
			t.Run(string(pat), func(t *testing.T) {
				expected := countOccurrences(data, pat)

				inlineMatches := 0
				bs := NewBlockSearcher(bytes.NewReader(inline.Bytes()))
				if err := bs.Search(pat, func(SearchResult) error {
					inlineMatches++
					return nil
				}); err != nil {
					t.Fatalf("inline search: %v", err)
				}
				if inlineMatches != expected {
					t.Fatalf("inline: got %d matches, want %d", inlineMatches, expected)
				}

				sidecarMatches := 0
				ss := NewSidecarSearcher(bytes.NewReader(main.Bytes()), bytes.NewReader(side.Bytes()))
				if err := ss.Search(pat, func(SearchResult) error {
					sidecarMatches++
					return nil
				}); err != nil {
					t.Fatalf("sidecar search: %v", err)
				}
				if sidecarMatches != expected {
					t.Fatalf("sidecar: got %d matches, want %d", sidecarMatches, expected)
				}
			})
		}
	})
}

// Concurrent decoding must not change what callbacks see, including blocks
// held by ErrSearchForward and an early stop.
func TestSidecarSearcher_ConcurrencyParity(t *testing.T) {
	const bs = 8 << 10
	data := makeTestData(4 << 20)
	for _, off := range []int{100, 50*bs - 4, 51*bs - 9, 300 * bs, len(data) - 30} {
		copy(data[off:], "RARE-NEEDLE")
	}
	cfg := NewSearchTableConfig().WithMatchLen(6)
	var main, side bytes.Buffer
	w := NewWriter(&main, WriterBlockSize(bs), WriterConcurrency(1), WriterSearchTable(cfg), WriterSidecar(&side))
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	errStop := errors.New("stop")
	search := func(pat []byte, policy, conc, stopAfter int) ([][4]int64, error) {
		ft := newForwardTester(t, data, pat, policy)
		ss := NewSidecarSearcher(bytes.NewReader(main.Bytes()), bytes.NewReader(side.Bytes()), BlockSearchConcurrency(conc))
		err := ss.Search(pat, func(r SearchResult) error {
			err := ft.callback(r)
			if len(ft.calls) == stopAfter {
				return errStop
			}
			return err
		})
		if err == nil {
			ft.done()
		}
		return ft.calls, err
	}
	for _, pat := range [][]byte{[]byte("RARE-NEEDLE"), []byte(`"level":"WARN"`), []byte("}\n{\"timestamp\""), []byte("absent-pattern")} {
		// Forward context for every 3rd match, every match, or twice for every match.
		for policy := 1; policy <= 3; policy++ {
			want, err := search(pat, policy, 1, 0)
			if err != nil {
				t.Fatal(err)
			}
			if len(want) < countOccurrences(data, pat) {
				t.Fatalf("%q: got %d callbacks, want at least %d", pat, len(want), countOccurrences(data, pat))
			}
			concs := []int{3, 16}
			if testing.Short() {
				concs = concs[:1]
			}
			for _, conc := range concs {
				if got, err := search(pat, policy, conc, 0); err != nil || !slices.Equal(got, want) {
					t.Fatalf("%q policy %d conc %d: %v, %d callbacks differ from concurrency 1 (%d)", pat, policy, conc, err, len(got), len(want))
				}
				if stop := len(want) / 2; stop > 0 {
					if got, err := search(pat, policy, conc, stop); err != errStop || !slices.Equal(got, want[:stop]) {
						t.Fatalf("%q policy %d conc %d: early stop got %v after %d callbacks", pat, policy, conc, err, len(got))
					}
				}
			}
		}
	}
}

// More matches in a block than a concurrent scan stores (maxScanMatches).
func TestSidecarSearcher_DenseMatches(t *testing.T) {
	const bs = 8 << 10
	data := bytes.Repeat([]byte("A"), 8*bs)
	var main, side bytes.Buffer
	w := NewWriter(&main, WriterBlockSize(bs), WriterConcurrency(1), WriterSearchTable(NewSearchTableConfig().WithMatchLen(6)), WriterSidecar(&side))
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	pat := []byte("AAA")
	for _, conc := range []int{1, 3} {
		var got []int64
		check := resultChecker(t, data, pat)
		ss := NewSidecarSearcher(bytes.NewReader(main.Bytes()), bytes.NewReader(side.Bytes()), BlockSearchConcurrency(conc))
		if err := ss.Search(pat, func(r SearchResult) error {
			check(r, true)
			if len(got) > 0 && r.StreamOffset <= got[len(got)-1] {
				t.Fatalf("conc %d: match at %d after %d", conc, r.StreamOffset, got[len(got)-1])
			}
			got = append(got, r.StreamOffset)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if want := countOccurrences(data, pat); len(got) != want {
			t.Fatalf("conc %d: got %d matches, want %d", conc, len(got), want)
		}
	}
}

// A batch spanning several read pieces: concurrent ReadAt calls, identical
// callbacks, and an early stop while pieces are in flight.
func TestSidecarSearcher_ReadPieces(t *testing.T) {
	const bs = 8 << 10
	data := make([]byte, 12<<20)
	rand.New(rand.NewSource(1)).Read(data)
	pat := []byte("NEEDLE-IN-EVERY-BLOCK")
	for i := 0; i < len(data); i += bs {
		copy(data[i+100:], pat)
	}
	// Incompressible blocks get no no-prefix table, so none is skipped and
	// one batch spans the stream.
	var main, side bytes.Buffer
	w := NewWriter(&main, WriterBlockSize(bs), WriterConcurrency(1), WriterSearchTable(NewSearchTableConfig().WithMatchLen(6)), WriterSidecar(&side))
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	errStop := errors.New("stop")
	search := func(t *testing.T, ra io.ReaderAt, conc, stopAfter int, onStop func()) (got []int64, err error) {
		check := resultChecker(t, data, pat)
		ss := NewSidecarSearcher(ra, bytes.NewReader(side.Bytes()), BlockSearchConcurrency(conc))
		err = ss.Search(pat, func(r SearchResult) error {
			check(r, true)
			got = append(got, r.StreamOffset)
			if len(got) == stopAfter {
				onStop()
				return errStop
			}
			return nil
		})
		return got, err
	}
	want, err := search(t, bytes.NewReader(main.Bytes()), 1, 0, nil)
	if err != nil || len(want) != countOccurrences(data, pat) {
		t.Fatalf("conc 1: %v, %d matches, want %d", err, len(want), countOccurrences(data, pat))
	}
	g := newGatedReaderAt(main.Bytes())
	close(g.release)
	if got, err := search(t, g, 4, 0, nil); err != nil || !slices.Equal(got, want) {
		t.Fatalf("conc 4: %v, %d matches differ from concurrency 1", err, len(got))
	}
	// Stop while a later piece is still being read. Once every other goroutine
	// is blocked (synctest.Wait), Search must still be waiting for that read.
	synctest.Test(t, func(t *testing.T) {
		g := newGatedReaderAt(main.Bytes())
		var returned atomic.Bool
		var early chan bool
		got, err := search(t, g, 4, 10, func() {
			<-g.held
			early = make(chan bool, 1)
			go func() {
				synctest.Wait()
				early <- returned.Load()
				close(g.release)
			}()
		})
		returned.Store(true)
		if early != nil && <-early {
			t.Error("early stop: Search returned with a read in flight")
		}
		if err != errStop || !slices.Equal(got, want[:10]) {
			t.Errorf("early stop: got %v after %d matches", err, len(got))
		}
	})
}

// gatedReaderAt fails a ReadAt unless a second one starts while it waits, so
// sequential reads fail, and holds reads in the second half of b until release
// is closed.
type gatedReaderAt struct {
	b                     []byte
	calls                 atomic.Int32
	second, held, release chan struct{}
	heldOnce              sync.Once
}

func newGatedReaderAt(b []byte) *gatedReaderAt {
	return &gatedReaderAt{b: b, second: make(chan struct{}), held: make(chan struct{}), release: make(chan struct{})}
}

func (g *gatedReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if g.calls.Add(1) == 2 {
		close(g.second)
	}
	select {
	case <-g.second:
	case <-time.After(10 * time.Second):
		return 0, errors.New("no second ReadAt started: pieces are not read concurrently")
	}
	if off >= int64(len(g.b)/2) {
		g.heldOnce.Do(func() { close(g.held) })
		select {
		case <-g.release:
		case <-time.After(10 * time.Second):
			return 0, errors.New("held read was not released")
		}
	}
	return bytes.NewReader(g.b).ReadAt(p, off)
}

func TestBuildSidecar_RoundTrip(t *testing.T) {
	data := makeTestData(150 << 10)
	// 1) Compress with NO search tables.
	var main bytes.Buffer
	w := NewWriter(&main, WriterBlockSize(32<<10), WriterConcurrency(1))
	if _, err := w.Write(data); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	// 2) Build a sidecar against the existing main stream.
	var side bytes.Buffer
	cfg := NewSearchTableConfig().WithMatchLen(6)
	if err := BuildSidecar(&side, bytes.NewReader(main.Bytes()), SidecarSearchTable(cfg)); err != nil {
		t.Fatalf("BuildSidecar: %v", err)
	}

	// 3) Search the sidecar against the original main.
	for _, pat := range [][]byte{
		[]byte("needle in the haystack"),
		[]byte(`"level":"WARN"`),
		[]byte("not-in-stream-anywhere"),
	} {
		t.Run(string(pat), func(t *testing.T) {
			expected := countOccurrences(data, pat)
			matches := 0
			ss := NewSidecarSearcher(bytes.NewReader(main.Bytes()), bytes.NewReader(side.Bytes()))
			if err := ss.Search(pat, func(SearchResult) error {
				matches++
				return nil
			}); err != nil {
				t.Fatalf("search: %v", err)
			}
			if matches != expected {
				t.Fatalf("got %d matches, want %d", matches, expected)
			}
		})
	}
}

func TestExtractSidecar_NoStrip(t *testing.T) {
	data := makeTestData(150 << 10)
	cfg := NewSearchTableConfig().WithMatchLen(6)

	var main bytes.Buffer
	w := NewWriter(&main,
		WriterBlockSize(32<<10),
		WriterConcurrency(1),
		WriterSearchTable(cfg),
	)
	if _, err := w.Write(data); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	// Extract sidecar (no stripped stream): sidecar offsets reference src as-is.
	var side bytes.Buffer
	if err := ExtractSidecar(&side, nil, bytes.NewReader(main.Bytes())); err != nil {
		t.Fatalf("ExtractSidecar: %v", err)
	}

	for _, pat := range [][]byte{
		[]byte("needle in the haystack"),
		[]byte(`"level":"INFO"`),
	} {
		expected := countOccurrences(data, pat)
		matches := 0
		ss := NewSidecarSearcher(bytes.NewReader(main.Bytes()), bytes.NewReader(side.Bytes()))
		if err := ss.Search(pat, func(SearchResult) error {
			matches++
			return nil
		}); err != nil {
			t.Fatalf("search %q: %v", pat, err)
		}
		if matches != expected {
			t.Fatalf("pattern %q: got %d matches, want %d", pat, matches, expected)
		}
	}
}

func TestExtractSidecar_StripMain(t *testing.T) {
	data := makeTestData(150 << 10)
	cfg := NewSearchTableConfig().WithMatchLen(6)

	// Original indexed stream.
	var orig bytes.Buffer
	w := NewWriter(&orig,
		WriterBlockSize(32<<10),
		WriterConcurrency(1),
		WriterSearchTable(cfg),
	)
	if _, err := w.Write(data); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	// Extract sidecar + write a stripped main stream.
	var side, stripped bytes.Buffer
	if err := ExtractSidecar(&side, &stripped, bytes.NewReader(orig.Bytes())); err != nil {
		t.Fatalf("ExtractSidecar: %v", err)
	}

	// Stripped stream must be smaller (we removed all the search chunks).
	if stripped.Len() >= orig.Len() {
		t.Fatalf("stripped (%d) is not smaller than orig (%d)", stripped.Len(), orig.Len())
	}

	// Stripped stream must decompress to the original data.
	r := NewReader(bytes.NewReader(stripped.Bytes()))
	var got bytes.Buffer
	if _, err := r.WriteTo(&got); err != nil {
		t.Fatalf("decompress stripped: %v", err)
	}
	if !bytes.Equal(got.Bytes(), data) {
		t.Fatalf("stripped decompress mismatch")
	}

	// Searching sidecar against stripped must return the same matches as
	// brute force on the original data.
	for _, pat := range [][]byte{
		[]byte("needle in the haystack"),
		[]byte(`"level":"DEBUG"`),
	} {
		expected := countOccurrences(data, pat)
		matches := 0
		ss := NewSidecarSearcher(bytes.NewReader(stripped.Bytes()), bytes.NewReader(side.Bytes()))
		if err := ss.Search(pat, func(SearchResult) error {
			matches++
			return nil
		}); err != nil {
			t.Fatalf("search %q: %v", pat, err)
		}
		if matches != expected {
			t.Fatalf("pattern %q: got %d matches, want %d", pat, matches, expected)
		}
	}
}

func TestSidecarSearcher_AllTableTypes(t *testing.T) {
	data := makeTestData(120 << 10)
	cases := []struct {
		name string
		cfg  SearchTableConfig
	}{
		{"no-prefix", NewSearchTableConfig().WithMatchLen(6)},
		{"byte-prefix", NewSearchTableConfig().WithMatchLen(6).WithBytePrefix('"', ':')},
		{"long-prefix", NewSearchTableConfig().WithMatchLen(4).WithLongPrefix([]byte(`":"`))},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var main, side bytes.Buffer
			w := NewWriter(&main,
				WriterBlockSize(32<<10),
				WriterConcurrency(1),
				WriterSearchTable(tc.cfg),
				WriterSidecar(&side),
			)
			if _, err := w.Write(data); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			pat := []byte(`":"2024-01-15T10:11:14Z"`)
			expected := countOccurrences(data, pat)
			matches := 0
			ss := NewSidecarSearcher(bytes.NewReader(main.Bytes()), bytes.NewReader(side.Bytes()))
			if err := ss.Search(pat, func(SearchResult) error {
				matches++
				return nil
			}); err != nil {
				t.Fatalf("search: %v", err)
			}
			if matches != expected {
				t.Fatalf("%s: got %d, want %d", tc.name, matches, expected)
			}
		})
	}
}

func TestSidecarSearcher_MultiConfigAND(t *testing.T) {
	data := makeTestData(120 << 10)
	cfgs := []SearchTableConfig{
		NewSearchTableConfig().WithMatchLen(6),
		NewSearchTableConfig().WithMatchLen(4).WithBytePrefix('"', ':'),
	}
	// Build a sidecar carrying both configs.
	var main bytes.Buffer
	w := NewWriter(&main, WriterBlockSize(32<<10), WriterConcurrency(1))
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	var side bytes.Buffer
	if err := BuildSidecar(&side, bytes.NewReader(main.Bytes()),
		SidecarSearchTable(cfgs[0]),
		SidecarSearchTable(cfgs[1]),
	); err != nil {
		t.Fatalf("BuildSidecar: %v", err)
	}

	for _, pat := range [][]byte{
		[]byte("needle in the haystack"),
		[]byte(`"level":"INFO"`),
		[]byte(`":"2024-01-15`),
	} {
		t.Run(string(pat), func(t *testing.T) {
			expected := countOccurrences(data, pat)
			matches := 0
			ss := NewSidecarSearcher(bytes.NewReader(main.Bytes()), bytes.NewReader(side.Bytes()))
			if err := ss.Search(pat, func(SearchResult) error {
				matches++
				return nil
			}); err != nil {
				t.Fatalf("search: %v", err)
			}
			if matches != expected {
				t.Fatalf("got %d matches, want %d", matches, expected)
			}
		})
	}
}

func TestSidecarSearcher_ConcurrentSearch(t *testing.T) {
	data := makeTestData(200 << 10)
	cfg := NewSearchTableConfig().WithMatchLen(6)
	var main, side bytes.Buffer
	w := NewWriter(&main,
		WriterBlockSize(32<<10),
		WriterConcurrency(1),
		WriterSearchTable(cfg),
		WriterSidecar(&side),
	)
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	mainBytes := main.Bytes()
	sideBytes := side.Bytes()
	pat := []byte("needle in the haystack")
	expected := countOccurrences(data, pat)

	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for range 8 {
		wg.Go(func() {
			ss := NewSidecarSearcher(bytes.NewReader(mainBytes), bytes.NewReader(sideBytes))
			count := 0
			err := ss.Search(pat, func(SearchResult) error {
				count++
				return nil
			})
			if err != nil {
				errs <- err
				return
			}
			if count != expected {
				errs <- fmt.Errorf("got %d, want %d", count, expected)
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}

func TestSidecarSearcher_ReadAtCoalescing(t *testing.T) {
	// Make a small stream of 5 short blocks. With a pattern that matches in
	// all blocks, all should be decoded; verify ReadAt was called once
	// (coalesced).
	data := bytes.Repeat([]byte("needle "), 64<<10/7) // ~64KB of "needle "
	data = append(data, makeTestData(200<<10)...)

	var main, side bytes.Buffer
	w := NewWriter(&main,
		WriterBlockSize(32<<10),
		WriterConcurrency(1),
		WriterSearchTable(NewSearchTableConfig().WithMatchLen(6)),
		WriterSidecar(&side),
	)
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	cr := &countingReaderAt{r: bytes.NewReader(main.Bytes())}
	pat := []byte("needle ")
	matches := 0
	ss := NewSidecarSearcher(cr, bytes.NewReader(side.Bytes()))
	if err := ss.Search(pat, func(SearchResult) error {
		matches++
		return nil
	}); err != nil {
		t.Fatalf("search: %v", err)
	}
	expected := countOccurrences(data, pat)
	if matches != expected {
		t.Fatalf("matches=%d want=%d", matches, expected)
	}
	// With every block matching, we expect one (or a few) coalesced ReadAts,
	// not one per block. There should be far fewer ReadAt calls than blocks.
	calls := cr.calls.Load()
	expectedBlocks := int64((len(data) + (32 << 10) - 1) / (32 << 10))
	if calls > expectedBlocks {
		t.Fatalf("expected coalesced ReadAt (<= %d calls), got %d", expectedBlocks, calls)
	}
	if calls == 0 {
		t.Fatalf("no ReadAt calls made")
	}
}

// TestSidecarSearcher_BatchSpanBounded: when no block can be skipped, the
// coalesced ReadAt must stay bounded instead of buffering the whole stream.
func TestSidecarSearcher_BatchSpanBounded(t *testing.T) {
	const blockSize = 1 << 20
	data := make([]byte, maxSidecarBatchSpan+8<<20)
	rand.New(rand.NewSource(1)).Read(data)
	pat := []byte("needle-in-every-block")
	for i := 0; i < len(data); i += blockSize {
		copy(data[i+1000:], pat)
	}
	var main, side bytes.Buffer
	w := NewWriter(&main,
		WriterBlockSize(blockSize),
		WriterConcurrency(1),
		WriterSearchTable(NewSearchTableConfig().WithMatchLen(6)),
		WriterSidecar(&side),
	)
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	rr := &rangeRecorderReaderAt{r: bytes.NewReader(main.Bytes())}
	matches := 0
	ss := NewSidecarSearcher(rr, bytes.NewReader(side.Bytes()))
	if err := ss.Search(pat, func(SearchResult) error {
		matches++
		return nil
	}); err != nil {
		t.Fatalf("search: %v", err)
	}
	if want := countOccurrences(data, pat); matches != want {
		t.Fatalf("matches=%d want=%d", matches, want)
	}
	maxRead := int64(maxSidecarBatchSpan + MaxEncodedLen(blockSize) + obufHeaderLen + binary.MaxVarintLen64)
	blocks := len(data) / blockSize
	if len(rr.ranges) >= blocks {
		t.Errorf("ReadAt not coalesced: %d calls for %d blocks", len(rr.ranges), blocks)
	}
	for _, r := range rr.ranges {
		if n := r[1] - r[0]; n > maxRead {
			t.Errorf("ReadAt of %d bytes at %d exceeds bound %d (stream %d)", n, r[0], maxRead, main.Len())
		}
	}
}

// rangeRecorderReaderAt records every ReadAt(off, len) range. Used to verify
// that the searcher never reads the same main-stream region twice.
type rangeRecorderReaderAt struct {
	r      io.ReaderAt
	mu     sync.Mutex
	ranges [][2]int64
}

func (r *rangeRecorderReaderAt) ReadAt(p []byte, off int64) (int, error) {
	n, err := r.r.ReadAt(p, off)
	r.mu.Lock()
	r.ranges = append(r.ranges, [2]int64{off, off + int64(n)})
	r.mu.Unlock()
	return n, err
}

// TestSidecarSearcher_NoBlockReadTwice verifies that across a full search,
// no byte of the main stream is fetched by more than one ReadAt. Mixes
// matching and non-matching patterns so the searcher's skip + must-decode +
// batched-decode paths all participate.
func TestSidecarSearcher_NoBlockReadTwice(t *testing.T) {
	data := makeTestData(600 << 10) // ~10 blocks @ 64KB
	var main, side bytes.Buffer
	w := NewWriter(&main,
		WriterBlockSize(64<<10),
		WriterConcurrency(1),
		WriterSearchTable(NewSearchTableConfig().WithMatchLen(6)),
		WriterSidecar(&side),
	)
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	for _, pat := range [][]byte{
		[]byte("needle in the haystack"), // matches some blocks
		[]byte(`"level":"WARN"`),         // matches some blocks
		[]byte("absolutely-not-present"), // matches nothing → all-skip
		[]byte(`shutting down`),          // matches some blocks
	} {
		t.Run(string(pat), func(t *testing.T) {
			rr := &rangeRecorderReaderAt{r: bytes.NewReader(main.Bytes())}
			ss := NewSidecarSearcher(rr, bytes.NewReader(side.Bytes()))
			if err := ss.Search(pat, func(SearchResult) error { return nil }); err != nil {
				t.Fatalf("search: %v", err)
			}
			rr.mu.Lock()
			ranges := rr.ranges
			rr.mu.Unlock()
			sort.Slice(ranges, func(i, j int) bool { return ranges[i][0] < ranges[j][0] })
			for i := 1; i < len(ranges); i++ {
				// decodeBatch reads a conservative [start, last+MaxEncodedLen)
				// range for the final ref, so adjacent batches may legitimately
				// overlap at that tail. Only a range fully contained in the
				// previous one means a region (and its block) was fetched twice.
				if ranges[i][0] < ranges[i-1][0] || ranges[i][1] <= ranges[i-1][1] {
					t.Errorf("main region read twice: [%d,%d) contains [%d,%d)",
						ranges[i-1][0], ranges[i-1][1],
						ranges[i][0], ranges[i][1])
				}
			}
		})
	}
}

func TestSidecarSearcher_MalformedSidecar(t *testing.T) {
	tests := []struct {
		name string
		body []byte
	}{
		{"empty", nil},
		{"short-header", []byte{0xff}},
		{"wrong-magic", append([]byte("\xff\x06\x00\x00garbage"), 0)},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ss := NewSidecarSearcher(bytes.NewReader([]byte{}), bytes.NewReader(tc.body))
			err := ss.Search([]byte("anything"), func(SearchResult) error { return nil })
			if err == nil {
				t.Fatalf("expected error, got nil")
			}
		})
	}
}

func TestRemoteBlockRef_RoundTrip(t *testing.T) {
	// Encode several refs, parse them back, assert equality.
	const maxBlock = 1 << 20
	cases := []struct {
		offset int64
		uncomp int
	}{
		{42, 1024},
		{maxBlock, 1},
		{1 << 30, maxBlock - 1},
		{0, maxBlock},
	}
	for _, tc := range cases {
		name := fmt.Sprintf("off=%d_uncomp=%d", tc.offset, tc.uncomp)
		t.Run(name, func(t *testing.T) {
			b := appendRemoteBlockRef(nil, tc.offset, maxBlock-tc.uncomp)
			// Skip 4-byte chunk header.
			refs, err := parseRemoteBlockRef(b[4:], maxBlock, false)
			if err != nil {
				t.Fatalf("parse: %v", err)
			}
			if len(refs) != 1 {
				t.Fatalf("got %d refs, want 1", len(refs))
			}
			if refs[0].offset != tc.offset || refs[0].uncompSize != tc.uncomp {
				t.Fatalf("got %+v, want {off=%d uncomp=%d}", refs[0], tc.offset, tc.uncomp)
			}
		})
	}
}

// makeConcatStream produces a buffer holding two complete MinLZ streams
// (data1 then data2) concatenated, plus the combined plaintext for the
// brute-force search comparison. opts apply to both streams.
func makeConcatStream(t *testing.T, data1, data2 []byte, opts ...WriterOption) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := NewWriter(&buf, opts...)
	if _, err := w.Write(data1); err != nil {
		t.Fatalf("write stream 1: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close stream 1: %v", err)
	}
	w.Reset(&buf)
	if _, err := w.Write(data2); err != nil {
		t.Fatalf("write stream 2: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close stream 2: %v", err)
	}
	return buf.Bytes()
}

func TestWriterSidecar_ConcatenatedStreams(t *testing.T) {
	d1 := makeTestData(80 << 10)
	// d2 differs from d1, so references into the wrong stream find other bytes.
	d2 := bytes.ReplaceAll(makeTestData(80<<10), []byte("INFO"), []byte("NOTE"))
	cfg := NewSearchTableConfig().WithMatchLen(6)

	for _, conc := range []int{1, 4} {
		t.Run(fmt.Sprint("conc-", conc), func(t *testing.T) {
			var main, side bytes.Buffer
			w := NewWriter(&main,
				WriterBlockSize(32<<10),
				WriterConcurrency(conc),
				WriterSearchTable(cfg),
				WriterSidecar(&side),
			)
			if _, err := w.Write(d1); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			// Reset and write the second stream into the same main + sidecar.
			w.Reset(&main)
			if _, err := w.Write(d2); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}

			// Sidecar must contain two valid streams — NewReader walks it without
			// producing any user bytes.
			rSide := NewReader(bytes.NewReader(side.Bytes()))
			n, err := io.Copy(io.Discard, rSide)
			if err != nil {
				t.Fatalf("read concat sidecar: %v", err)
			}
			if n != 0 {
				t.Fatalf("sidecar produced %d data bytes, want 0", n)
			}

			// Main must decompress to d1 || d2.
			r := NewReader(bytes.NewReader(main.Bytes()))
			var got bytes.Buffer
			if _, err := r.WriteTo(&got); err != nil {
				t.Fatalf("decompress concat main: %v", err)
			}
			want := append(append([]byte{}, d1...), d2...)
			if !bytes.Equal(got.Bytes(), want) {
				t.Fatalf("decompressed concat main != d1||d2 (got %d bytes, want %d)", got.Len(), len(want))
			}

			// Sidecar searcher against concat main must return the right number of
			// matches across both streams.
			for _, pat := range [][]byte{[]byte("needle in the haystack"), []byte(`"NOTE"`)} {
				want := countOccurrences(d1, pat) + countOccurrences(d2, pat)
				if got := sidecarMatches(t, main.Bytes(), side.Bytes(), pat); got != want {
					t.Fatalf("search %q: got %d matches, want %d", pat, got, want)
				}
			}

			// The references count from the start of main, as BuildSidecar's do.
			var built bytes.Buffer
			if err := BuildSidecar(&built, bytes.NewReader(main.Bytes()), SidecarSearchTable(cfg)); err != nil {
				t.Fatal("BuildSidecar:", err)
			}
			if !bytes.Equal(built.Bytes(), side.Bytes()) {
				t.Errorf("BuildSidecar output (%d bytes) differs from WriterSidecar (%d bytes)", built.Len(), side.Len())
			}
		})
	}
}

func TestBuildSidecar_ConcatenatedStreams(t *testing.T) {
	d1 := makeTestData(80 << 10)
	d2 := makeTestData(80 << 10)

	// Produce a concatenated main stream with no inline search.
	mainBytes := makeConcatStream(t, d1, d2,
		WriterBlockSize(32<<10),
		WriterConcurrency(1),
	)

	var side bytes.Buffer
	cfg := NewSearchTableConfig().WithMatchLen(6)
	if err := BuildSidecar(&side, bytes.NewReader(mainBytes),
		SidecarSearchTable(cfg),
	); err != nil {
		t.Fatalf("BuildSidecar: %v", err)
	}

	// The sidecar should be a valid (concatenated) MinLZ stream.
	if _, err := io.Copy(io.Discard, NewReader(bytes.NewReader(side.Bytes()))); err != nil {
		t.Fatalf("read sidecar: %v", err)
	}

	pat := []byte(`"level":"WARN"`)
	expected := countOccurrences(d1, pat) + countOccurrences(d2, pat)
	matches := 0
	ss := NewSidecarSearcher(bytes.NewReader(mainBytes), bytes.NewReader(side.Bytes()))
	if err := ss.Search(pat, func(SearchResult) error {
		matches++
		return nil
	}); err != nil {
		t.Fatalf("search: %v", err)
	}
	if matches != expected {
		t.Fatalf("got %d, want %d", matches, expected)
	}
}

// Blocks of the first stream are still indexing when the second stream's
// identifier changes the table size.
func TestBuildSidecar_ConcatenatedBlockSizes(t *testing.T) {
	pat := []byte("UNIQUE-NEEDLE")
	var main bytes.Buffer
	var all []byte
	for _, bs := range []int{32 << 10, 256 << 10} {
		d := makeTestData(600 << 10)
		copy(d[bs-5:], pat) // straddles the first block boundary
		all = append(all, d...)
		w := NewWriter(&main, WriterBlockSize(bs), WriterConcurrency(1))
		if _, err := w.Write(d); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
	}
	var side bytes.Buffer
	if err := BuildSidecar(&side, bytes.NewReader(main.Bytes()), SidecarSearchTable(NewSearchTableConfig().WithMatchLen(6)), SidecarConcurrency(4)); err != nil {
		t.Fatal("BuildSidecar:", err)
	}
	matches := 0
	ss := NewSidecarSearcher(bytes.NewReader(main.Bytes()), bytes.NewReader(side.Bytes()))
	if err := ss.Search(pat, func(SearchResult) error {
		matches++
		return nil
	}); err != nil {
		t.Fatal("search:", err)
	}
	if want := countOccurrences(all, pat); matches != want {
		t.Fatalf("got %d matches, want %d", matches, want)
	}
}

// The Writer takes block overlap from its input, BuildSidecar from the next decoded block.
// A dictionary whose content takes most of the block size makes smaller blocks, with smaller tables.
func TestBuildSidecar_MatchesWriterSidecar(t *testing.T) {
	const bs = 32 << 10
	data := makeTestData(40 * bs)
	for i := bs; i < len(data); i += bs {
		copy(data[i-(i/bs)%12:], `"msg":"UNIQUE-NEEDLE"`)
	}
	d, err := NewDict(testDictRecords(1, 24<<10), -1)
	if err != nil {
		t.Fatal(err)
	}
	for _, opt := range []WriterOption{WriterLevel(LevelBalanced), WriterDict(d)} {
		for _, cfg := range []SearchTableConfig{
			NewSearchTableConfig().WithMatchLen(6),
			NewSearchTableConfig().WithMatchLen(4).WithBytePrefix('"'),
			NewSearchTableConfig().WithMatchLen(4).WithLongPrefix([]byte(`"msg":"`)).WithExtras(8),
		} {
			var main, want, got bytes.Buffer
			w := NewWriter(&main, WriterBlockSize(bs), WriterConcurrency(1), WriterSearchTable(cfg), WriterSidecar(&want), opt)
			if _, err := w.Write(data); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			if err := BuildSidecar(&got, bytes.NewReader(main.Bytes()), SidecarSearchTable(cfg), SidecarConcurrency(8)); err != nil {
				t.Fatal("BuildSidecar:", err)
			}
			if !bytes.Equal(got.Bytes(), want.Bytes()) {
				t.Errorf("%v: BuildSidecar output (%d bytes) differs from WriterSidecar (%d bytes)", cfg, got.Len(), want.Len())
			}
		}
	}
}

type failAfterWriter struct{ n int }

func (w *failAfterWriter) Write(b []byte) (int, error) {
	if len(b) > w.n {
		return 0, errors.New("write failed")
	}
	w.n -= len(b)
	return len(b), nil
}

func TestBuildSidecar_WriteError(t *testing.T) {
	var main bytes.Buffer
	w := NewWriter(&main, WriterBlockSize(32<<10), WriterConcurrency(1))
	if _, err := w.Write(makeTestData(1 << 20)); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	for _, n := range []int{0, 100, 1000} {
		err := BuildSidecar(&failAfterWriter{n: n}, bytes.NewReader(main.Bytes()), SidecarSearchTable(NewSearchTableConfig()))
		if err == nil || err.Error() != "write failed" {
			t.Errorf("n=%d: got %v, want write failed", n, err)
		}
	}

	// A failed header write returns while the source is still open.
	pr, pw := io.Pipe()
	defer pw.Close()
	go pw.Write(main.Bytes()[:magicChunk1Len()])
	done := make(chan error, 1)
	go func() { done <- BuildSidecar(&failAfterWriter{}, pr, SidecarSearchTable(NewSearchTableConfig())) }()
	select {
	case err := <-done:
		if err == nil || err.Error() != "write failed" {
			t.Errorf("stalled source: got %v, want write failed", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("stalled source: BuildSidecar did not return the header write error")
	}
}

// An uncompressed block larger than the stream's block size must not panic.
func TestBuildSidecar_OversizedUncompressed(t *testing.T) {
	body := make([]byte, 64<<10+1)
	n := checksumSize + len(body)
	stream := append(makeHeader(64<<10, false, false), chunkTypeUncompressedData, byte(n), byte(n>>8), byte(n>>16))
	stream = binary.LittleEndian.AppendUint32(stream, crc(body))
	stream = append(stream, body...)
	if err := BuildSidecar(io.Discard, bytes.NewReader(stream), SidecarSearchTable(NewSearchTableConfig())); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("got %v, want ErrTooLarge", err)
	}
}

// emptyChunk is an uncompressed chunk without data.
var emptyChunk = binary.LittleEndian.AppendUint32([]byte{chunkTypeUncompressedData, checksumSize, 0, 0}, crc(nil))

// emptyCompressedChunk is a compressed chunk without data, which SPEC.md 4.4 forbids.
var emptyCompressedChunk = append(binary.LittleEndian.AppendUint32([]byte{chunkTypeMinLZCompressedData, checksumSize + 1, 0, 0}, crc(nil)), 0)

// needleStream returns data with a needle across each block boundary, and
// its stream written with opts.
func needleStream(t *testing.T, bs int, opts ...WriterOption) (data, stream []byte) {
	t.Helper()
	data = makeTestData(8 * bs)
	for i := bs; i < len(data); i += bs {
		copy(data[i-(i/bs)%12:], `"msg":"UNIQUE-NEEDLE"`)
	}
	var main bytes.Buffer
	w := NewWriter(&main, append([]WriterOption{WriterBlockSize(bs), WriterConcurrency(1)}, opts...)...)
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return data, main.Bytes()
}

// withChunks returns stream with ins after its stream identifier and after each data chunk.
func withChunks(stream, ins []byte) []byte {
	out := append(slices.Clone(stream[:magicChunk1Len()]), ins...)
	for b := stream[magicChunk1Len():]; len(b) > 0; {
		n := 4 + (int(b[1]) | int(b[2])<<8 | int(b[3])<<16)
		out = append(out, b[:n]...)
		if isDataChunk(b[0]) {
			out = append(out, ins...)
		}
		b = b[n:]
	}
	return out
}

// sidecarMatches returns the number of matches of pat found by searching main with side.
func sidecarMatches(t *testing.T, main, side, pat []byte) int {
	t.Helper()
	n := 0
	ss := NewSidecarSearcher(bytes.NewReader(main), bytes.NewReader(side))
	if err := ss.Search(pat, func(SearchResult) error {
		n++
		return nil
	}); err != nil {
		t.Fatalf("search %q: %v", pat, err)
	}
	return n
}

// Uncompressed chunks without data get no reference, and the block before
// them takes its overlap from the next block with data.
func TestBuildSidecar_EmptyChunks(t *testing.T) {
	data, src := needleStream(t, 32<<10)
	stream := withChunks(src, append(slices.Clone(emptyChunk), emptyChunk...))
	got, err := io.ReadAll(NewReader(bytes.NewReader(stream)))
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("stream with empty chunks does not decode: %v", err)
	}

	cfg := SidecarSearchTable(NewSearchTableConfig().WithMatchLen(6))
	var side bytes.Buffer
	if err := BuildSidecar(&side, bytes.NewReader(stream), cfg); err != nil {
		t.Fatal("BuildSidecar:", err)
	}
	pat := []byte("UNIQUE-NEEDLE")
	if got, want := sidecarMatches(t, stream, side.Bytes(), pat), countOccurrences(data, pat); got != want {
		t.Fatalf("got %d matches, want %d", got, want)
	}

	bad := withChunks(src, emptyCompressedChunk)
	if err := BuildSidecar(io.Discard, bytes.NewReader(bad), cfg); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("empty compressed chunk: got %v, want ErrCorrupt", err)
	}
	// Chunks with and without data after the EOF chunk belong to no stream.
	stored := append(binary.LittleEndian.AppendUint32([]byte{chunkTypeUncompressedData, checksumSize + 1, 0, 0}, crc([]byte("x"))), 'x')
	for name, after := range map[string][]byte{"block": stored, "empty chunk": emptyChunk} {
		if err := BuildSidecar(io.Discard, bytes.NewReader(slices.Concat(src, after)), cfg); !errors.Is(err, ErrCorrupt) {
			t.Errorf("%s after EOF: got %v, want ErrCorrupt", name, err)
		}
	}
}

// The table of a block takes its overlap from as many blocks after it as it needs: a mid-stream Flush can write
// a block of one byte, and a dictionary whose content nearly fills the block size makes blocks of two bytes.
func TestBuildSidecar_ShortBlocks(t *testing.T) {
	text := bytes.Repeat([]byte("the quick brown fox jumps over the lazy dog "), 200)
	d, err := NewDict(bytes.Repeat([]byte{'x'}, 4094), -1)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		writes [][]byte // flushed between
		opt    WriterOption
		cfg    SearchTableConfig
		pat    string
		window string // after the prefix that starts in the first block
	}{
		{"flush", [][]byte{append(bytes.Clone(text[:4093]), ",ab"...), []byte("c"), append([]byte("defg"), text...)}, WriterConcurrency(1),
			NewSearchTableConfig().WithMatchLen(4).WithBytePrefix(','), ",abcd", "abcd"},
		{"dictionary", [][]byte{append([]byte("ABCDEF"), text[:100]...)}, WriterDict(d),
			NewSearchTableConfig().WithMatchLen(3).WithLongPrefix([]byte("ABC")), "ABCDEF", "DEF"},
	} {
		var main bytes.Buffer
		w := NewWriter(&main, WriterBlockSize(4096), tc.opt)
		for i, p := range tc.writes {
			if _, err := w.Write(p); err != nil {
				t.Fatal(err)
			}
			if i < len(tc.writes)-1 {
				if err := w.Flush(); err != nil {
					t.Fatal(err)
				}
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		var side bytes.Buffer
		if err := BuildSidecar(&side, bytes.NewReader(main.Bytes()), SidecarSearchTable(tc.cfg)); err != nil {
			t.Fatal(tc.name, err)
		}
		var first *reference.ParsedSearchTable
		for _, c := range testSplitChunks(side.Bytes()) {
			if first != nil || c[0] != chunkTypeSearchTable && c[0] != chunkTypeSearchTableCompressed {
				continue
			}
			parse := reference.ParseSearchTableChunk
			if c[0] == chunkTypeSearchTableCompressed {
				parse = reference.ParseSearchTableCompressedChunk
			}
			p, err := parse(c[4:])
			if err != nil {
				t.Fatal(tc.name, err)
			}
			first = &p
		}
		// The searcher finds the match without tables too, by decoding the blocks.
		if first == nil || !first.Contains([]byte(tc.window)) {
			t.Errorf("%s: the first table lacks %q", tc.name, tc.window)
		}
		data := slices.Concat(tc.writes...)
		if got, want := sidecarMatches(t, main.Bytes(), side.Bytes(), []byte(tc.pat)), countOccurrences(data, []byte(tc.pat)); got != want {
			t.Errorf("%s: got %d matches, want %d", tc.name, got, want)
		}
	}
}

// TestDecodeDataChunkStored checks that a stored block in a stream with a dictionary gets no copy of its content,
// which BuildSidecar would hold for each block that waits for its overlap. A buffer that holds the content keeps it.
func TestDecodeDataChunkStored(t *testing.T) {
	d, err := NewDict(testDictRecords(1, 64<<10), -1)
	if err != nil {
		t.Fatal(err)
	}
	payload := append(binary.LittleEndian.AppendUint32(nil, crc([]byte("x"))), 'x')
	var b decBuf
	if out, err := decodeDataChunk(&b, chunkTypeUncompressedData, payload, 0, 128<<10, false, false, d); err != nil || string(out) != "x" {
		t.Fatalf("%q, %v", out, err)
	}
	if cap(b.b) >= len(d.content) {
		t.Errorf("buffer of %d bytes for a block of 1", cap(b.b))
	}
	b = decBuf{}
	b.room(1, d, 128<<10, 0)
	if out, err := decodeDataChunk(&b, chunkTypeUncompressedData, payload, 0, 128<<10, false, false, d); err != nil || string(out) != "x" {
		t.Fatalf("%q, %v", out, err)
	}
	if b.d != d || !bytes.Equal(b.b[:len(d.content)], d.content) {
		t.Error("the content in the buffer is gone")
	}
}

// Uncompressed chunks without data get no reference, and the tables before
// them are dropped, since they describe the empty chunk.
func TestExtractSidecar_EmptyChunks(t *testing.T) {
	const bs = 32 << 10
	cfg := NewSearchTableConfig().WithMatchLen(6)
	data, src := needleStream(t, bs, WriterSearchTable(cfg))
	// A table of the empty chunk that rules out everything.
	cfg.baseTableSize = autoTableSize(bs)
	cfg.resolveDefaults()
	none := appendSearchTableChunk(nil, &cfg, 0, make([]byte, 1<<(cfg.baseTableSize-3)))
	stream := withChunks(src, append(none, emptyChunk...))
	pat := []byte("UNIQUE-NEEDLE")
	want := countOccurrences(data, pat)

	var side bytes.Buffer
	if err := ExtractSidecar(&side, nil, bytes.NewReader(stream)); err != nil {
		t.Fatal("ExtractSidecar:", err)
	}
	if got := sidecarMatches(t, stream, side.Bytes(), pat); got != want {
		t.Fatalf("got %d matches, want %d", got, want)
	}

	var stripped bytes.Buffer
	side.Reset()
	if err := ExtractSidecar(&side, &stripped, bytes.NewReader(stream)); err != nil {
		t.Fatal("ExtractSidecar with new stream:", err)
	}
	got, err := io.ReadAll(NewReader(bytes.NewReader(stripped.Bytes())))
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("new stream does not decode: %v", err)
	}
	if got := sidecarMatches(t, stripped.Bytes(), side.Bytes(), pat); got != want {
		t.Fatalf("new stream: got %d matches, want %d", got, want)
	}
	var idx Index
	if err := idx.LoadStream(bytes.NewReader(stripped.Bytes())); err != nil {
		t.Fatal("new stream index:", err)
	}
	if idx.TotalUncompressed != int64(len(data)) {
		t.Fatalf("new stream index: %d uncompressed bytes, want %d", idx.TotalUncompressed, len(data))
	}

	if err := ExtractSidecar(io.Discard, nil, bytes.NewReader(withChunks(src, emptyCompressedChunk))); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("empty compressed chunk: got %v, want ErrCorrupt", err)
	}
}

// The tables kept for one block are bounded. Tables are optional, so the
// search finds the same matches.
func TestExtractSidecar_ManyTables(t *testing.T) {
	const bs = 32 << 10
	cfg := NewSearchTableConfig().WithMatchLen(6)
	data, src := needleStream(t, bs, WriterSearchTable(cfg))
	// Tables that rule out nothing, past the limit, before the first block.
	cfg.baseTableSize = autoTableSize(bs)
	cfg.resolveDefaults()
	all := appendSearchTableChunk(nil, &cfg, 0, bytes.Repeat([]byte{0xff}, 1<<(cfg.baseTableSize-3)))
	stream := slices.Clone(src[:magicChunk1Len()])
	for len(stream) <= magicChunk1Len()+maxExtractTables {
		stream = append(stream, all...)
	}
	stream = append(stream, src[magicChunk1Len():]...)

	var base, side bytes.Buffer
	if err := ExtractSidecar(&base, nil, bytes.NewReader(src)); err != nil {
		t.Fatal("ExtractSidecar:", err)
	}
	if err := ExtractSidecar(&side, nil, bytes.NewReader(stream)); err != nil {
		t.Fatal("ExtractSidecar:", err)
	}
	if side.Len() > maxExtractTables+base.Len() {
		t.Fatalf("sidecar is %d bytes, want at most %d", side.Len(), maxExtractTables+base.Len())
	}
	pat := []byte("UNIQUE-NEEDLE")
	if got, want := sidecarMatches(t, stream, side.Bytes(), pat), countOccurrences(data, pat); got != want {
		t.Fatalf("got %d matches, want %d", got, want)
	}
}

func TestExtractSidecar_ConcatenatedStreams(t *testing.T) {
	d1 := makeTestData(80 << 10)
	d2 := makeTestData(80 << 10)

	// Concatenated source has inline search tables in each stream.
	cfg := NewSearchTableConfig().WithMatchLen(6)
	mainBytes := makeConcatStream(t, d1, d2,
		WriterBlockSize(32<<10),
		WriterConcurrency(1),
		WriterSearchTable(cfg),
	)

	t.Run("no-strip", func(t *testing.T) {
		var side bytes.Buffer
		if err := ExtractSidecar(&side, nil, bytes.NewReader(mainBytes)); err != nil {
			t.Fatalf("ExtractSidecar: %v", err)
		}
		pat := []byte("needle in the haystack")
		expected := countOccurrences(d1, pat) + countOccurrences(d2, pat)
		matches := 0
		ss := NewSidecarSearcher(bytes.NewReader(mainBytes), bytes.NewReader(side.Bytes()))
		if err := ss.Search(pat, func(SearchResult) error {
			matches++
			return nil
		}); err != nil {
			t.Fatalf("search: %v", err)
		}
		if matches != expected {
			t.Fatalf("got %d, want %d", matches, expected)
		}
	})

	t.Run("strip", func(t *testing.T) {
		var side, stripped bytes.Buffer
		if err := ExtractSidecar(&side, &stripped, bytes.NewReader(mainBytes)); err != nil {
			t.Fatalf("ExtractSidecar: %v", err)
		}
		// Stripped concat must decompress to d1||d2.
		var got bytes.Buffer
		if _, err := NewReader(bytes.NewReader(stripped.Bytes())).WriteTo(&got); err != nil {
			t.Fatalf("decompress stripped: %v", err)
		}
		want := append(append([]byte{}, d1...), d2...)
		if !bytes.Equal(got.Bytes(), want) {
			t.Fatalf("stripped concat decompress mismatch (got %d bytes, want %d)", got.Len(), len(want))
		}
		// Search via sidecar against stripped.
		pat := []byte("needle in the haystack")
		expected := countOccurrences(d1, pat) + countOccurrences(d2, pat)
		matches := 0
		ss := NewSidecarSearcher(bytes.NewReader(stripped.Bytes()), bytes.NewReader(side.Bytes()))
		if err := ss.Search(pat, func(SearchResult) error {
			matches++
			return nil
		}); err != nil {
			t.Fatalf("search: %v", err)
		}
		if matches != expected {
			t.Fatalf("got %d, want %d", matches, expected)
		}
	})

	// The stripped streams have indexes that ReadSeeker joins, also after padding that the input had (issue #133).
	for _, pad := range []int{1, 4096} {
		t.Run(fmt.Sprint("seek-pad-", pad), func(t *testing.T) {
			d2 := bytes.ReplaceAll(d2, []byte("INFO"), []byte("NOTE"))
			src := makeConcatStream(t, d1, d2, WriterBlockSize(32<<10), WriterConcurrency(1), WriterSearchTable(cfg),
				WriterAddIndex(true), WriterPadding(pad))
			var side, stripped bytes.Buffer
			if err := ExtractSidecar(&side, &stripped, bytes.NewReader(src)); err != nil {
				t.Fatal(err)
			}
			rs, err := NewReader(bytes.NewReader(stripped.Bytes())).ReadSeeker(nil)
			if err != nil {
				t.Fatal(err)
			}
			want := slices.Concat(d1, d2)
			got := make([]byte, 100)
			for _, off := range []int{1, len(d1) - 50, len(d1) + 1, len(want) - len(got)} {
				if _, err := rs.ReadAt(got, int64(off)); err != nil || !bytes.Equal(got, want[off:off+len(got)]) {
					t.Fatalf("ReadAt(%d): %v", off, err)
				}
			}
		})
	}
}

// Search chunks between the EOF chunk of a stream and the next stream describe no block. The sidecar leaves them out:
// SidecarSearcher rejects a 0x44 chunk after an EOF chunk, and a table there must not join those of the next block.
func TestExtractSidecar_SearchChunksAfterEOF(t *testing.T) {
	const bs = 32 << 10
	cfg := NewSearchTableConfig().WithMatchLen(6)
	data, src := needleStream(t, bs, WriterSearchTable(cfg))
	var info []byte
	for b := src; len(b) > 0 && info == nil; {
		n := 4 + (int(b[1]) | int(b[2])<<8 | int(b[3])<<16)
		if b[0] == chunkTypeSearchInfo {
			info = b[:n]
		}
		b = b[n:]
	}
	cfg.baseTableSize = autoTableSize(bs)
	cfg.resolveDefaults()
	none := appendSearchTableChunk(nil, &cfg, 0, make([]byte, 1<<(cfg.baseTableSize-3)))
	// The first block of the second stream has matches.
	pat := data[100:120]
	want := 2 * countOccurrences(data, pat)
	for name, after := range map[string][]byte{"0x44": info, "0x45": none} {
		stream := slices.Concat(src, after, src)
		for _, strip := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/strip=%v", name, strip), func(t *testing.T) {
				var side, stripped bytes.Buffer
				var dst io.Writer
				main := stream
				if strip {
					dst = &stripped
				}
				if err := ExtractSidecar(&side, dst, bytes.NewReader(stream)); err != nil {
					t.Fatal(err)
				}
				if strip {
					main = stripped.Bytes()
				}
				if got := sidecarMatches(t, main, side.Bytes(), pat); got != want {
					t.Errorf("got %d matches, want %d", got, want)
				}
			})
		}
	}
}

// TestSidecarSearcher_StatsFullyPopulated guards against two regressions:
//
//	(1) SearchStats.UncompressedSize was zero because s.blockStart was reset
//	    on chunkTypeEOF; it should equal the sum of decoded block sizes.
//	(2) compressed sub-block stats (CompressedBlocksTotal, raw/RLE/sparse
//	    breakdown, table headers, payload bytes) were not accumulated from
//	    cstDecoder after parsing each 0x46 chunk — they all came out as zero.
func TestSidecarSearcher_StatsFullyPopulated(t *testing.T) {
	// Compressed search tables (0x46) are only emitted when -search.compress
	// is set AND the table actually compresses; build data that produces them.
	data := makeTestData(400 << 10)

	cfg := NewSearchTableConfig().WithMatchLen(6).WithCompression()
	var main, side bytes.Buffer
	w := NewWriter(&main,
		WriterBlockSize(64<<10),
		WriterConcurrency(1),
		WriterSearchTable(cfg),
		WriterSidecar(&side),
	)
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	ss := NewSidecarSearcher(
		bytes.NewReader(main.Bytes()),
		bytes.NewReader(side.Bytes()),
		BlockSearchCollectStats(),
	)
	if err := ss.Search([]byte("absolutely-not-in-stream"), func(SearchResult) error { return nil }); err != nil {
		t.Fatalf("search: %v", err)
	}
	st := ss.Stats()

	// (1) UncompressedSize must equal the data we wrote.
	if st.UncompressedSize != int64(len(data)) {
		t.Errorf("UncompressedSize: got %d, want %d", st.UncompressedSize, len(data))
	}

	// Sanity: we should see at least one compressed table emitted; if not,
	// the rest of the assertions don't apply.
	if st.TablesCompressed == 0 {
		t.Skip("no 0x46 chunks emitted with this data; skipping compressed-stat check")
	}
	// (2) compressed sub-block stats: CompressedBlocksTotal should be > 0 and
	// equal the sum of the per-disposition counts.
	if st.CompressedBlocksTotal == 0 {
		t.Errorf("CompressedBlocksTotal is 0; per-block sub-block stats not accumulated")
	}
	sum := st.CompressedBlocksRaw + st.CompressedBlocksRLE + st.CompressedBlocksSparse
	if sum > st.CompressedBlocksTotal {
		t.Errorf("CompressedBlocks{Raw,RLE,Sparse} sum=%d exceeds Total=%d", sum, st.CompressedBlocksTotal)
	}
	// At least one payload-byte counter should be non-zero (some sub-blocks
	// must carry actual bytes).
	if st.CompressedBytesTabled+st.CompressedBytesRaw+st.CompressedBytesRLE+st.CompressedBytesSparse == 0 {
		t.Errorf("all CompressedBytes* counters are zero; payload bytes not accumulated")
	}
}

// TestSearchers_SkipUnusableTableDecode asserts that when the search pattern
// makes every per-block table config unusable, the 0x46 bitmap decode is
// short-circuited: TablesUnusable bumps for every data block, but the
// CompressedBlocks*/CompressedTablesSum counters stay at zero — proof that
// the huff0/sparse decode was actually skipped.
func TestSearchers_SkipUnusableTableDecode(t *testing.T) {
	data := makeTestData(400 << 10)
	// Long prefix that appears in every line of makeTestData → table fills
	// and compresses, producing 0x46 chunks. The search pattern below does
	// NOT contain "timestamp", so patternCanUseConfig returns false for every
	// table.
	cfg := NewSearchTableConfig().WithMatchLen(4).WithLongPrefix([]byte("timestamp"))
	cfg = cfg.WithCompression()

	pattern := []byte("ZZZ-no-such-substring")

	check := func(t *testing.T, st SearchStats) {
		t.Helper()
		if st.TablesCompressed == 0 {
			t.Skip("no 0x46 chunks emitted with this data; nothing to verify")
		}
		if st.TablesUnusable != st.TablesPresent {
			t.Errorf("TablesUnusable=%d want %d (all tables should be unusable for this pattern)",
				st.TablesUnusable, st.TablesPresent)
		}
		// Proof the bitmap decode was skipped: none of the sub-block counters
		// can be non-zero — they're populated only by the huff0/sparse decoder.
		if st.CompressedBlocksTotal != 0 || st.CompressedTablesSum != 0 {
			t.Errorf("bitmap decode was not skipped: CompressedBlocksTotal=%d CompressedTablesSum=%d",
				st.CompressedBlocksTotal, st.CompressedTablesSum)
		}
		if st.CompressedBytesTabled+st.CompressedBytesRaw+st.CompressedBytesRLE+st.CompressedBytesSparse != 0 {
			t.Errorf("payload-byte counters non-zero (%d/%d/%d/%d) — bitmap decode happened",
				st.CompressedBytesTabled, st.CompressedBytesRaw, st.CompressedBytesRLE, st.CompressedBytesSparse)
		}
		// Sanity: TableBitmapBytes is still derived from cfg for skipped decodes,
		// so the ratio in Fprint output remains meaningful.
		if st.TableBitmapBytes == 0 {
			t.Errorf("TableBitmapBytes is zero; expected the cfg-derived size to be accumulated")
		}
	}

	t.Run("BlockSearcher", func(t *testing.T) {
		// Inline tables — no sidecar.
		var main bytes.Buffer
		w := NewWriter(&main,
			WriterBlockSize(64<<10),
			WriterConcurrency(1),
			WriterSearchTable(cfg),
		)
		if _, err := w.Write(data); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		bs := NewBlockSearcher(bytes.NewReader(main.Bytes()), BlockSearchCollectStats())
		if err := bs.Search(pattern, func(SearchResult) error { return nil }); err != nil {
			t.Fatal(err)
		}
		check(t, bs.Stats())
	})

	t.Run("SidecarSearcher", func(t *testing.T) {
		// Tables emitted to the sidecar stream.
		var main, side bytes.Buffer
		w := NewWriter(&main,
			WriterBlockSize(64<<10),
			WriterConcurrency(1),
			WriterSearchTable(cfg),
			WriterSidecar(&side),
		)
		if _, err := w.Write(data); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		ss := NewSidecarSearcher(
			bytes.NewReader(main.Bytes()),
			bytes.NewReader(side.Bytes()),
			BlockSearchCollectStats(),
		)
		if err := ss.Search(pattern, func(SearchResult) error { return nil }); err != nil {
			t.Fatal(err)
		}
		check(t, ss.Stats())
	})
}

// TestSidecarSearcher_InlineParity runs the same queries through both
// BlockSearcher (inline tables) and SidecarSearcher (sidecar tables) and
// asserts they produce identical match sets and equivalent skip/search
// statistics. This is the master cross-check: any divergence in the
// table-driven skip/decode/defer decisions between the two searchers
// will trip one of these assertions.
func TestSidecarSearcher_InlineParity(t *testing.T) {
	data := makeTestData(512 << 10)
	// Plant a unique value that we can search for.
	copy(data[200<<10:], []byte("UNIQUE-PARITY-NEEDLE"))

	type cfgCase struct {
		name  string
		cfg   SearchTableConfig
		level int
	}
	cases := []cfgCase{
		{"no-prefix-ml6", NewSearchTableConfig().WithMatchLen(6), LevelBalanced},
		{"no-prefix-ml4", NewSearchTableConfig().WithMatchLen(4), LevelBalanced},
		{"byte-prefix", NewSearchTableConfig().WithMatchLen(6).WithBytePrefix('"', ':'), LevelBalanced},
		{"long-prefix", NewSearchTableConfig().WithMatchLen(4).WithLongPrefix([]byte(`":"`)), LevelBalanced},
		{"byte-prefix-simd", NewSearchTableConfig().WithMatchLen(6).WithBytePrefix('"', ':'), LevelBalancedSIMD},
	}
	patterns := [][]byte{
		[]byte("UNIQUE-PARITY-NEEDLE"),                             // exists
		[]byte(`"level":"WARN"`),                                   // common, exists many times
		[]byte("absolutely-not-anywhere-in-the-stream-payload"),    // never present
		[]byte(`"timestamp":"2024-01-15T10:11:14Z"`),               // boundary-prone
		[]byte("o8ijhdf98u89ehjfg890fdjhgt3454dfgdfgsfghfg6fghfg"), // random pattern that triggers deferred path
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// Build inline-tabled stream.
			var inline bytes.Buffer
			w := NewWriter(&inline,
				WriterBlockSize(32<<10),
				WriterConcurrency(1),
				WriterLevel(tc.level),
				WriterSearchTable(tc.cfg),
			)
			if _, err := w.Write(data); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			// Build sidecar-mode stream.
			var main, side bytes.Buffer
			w2 := NewWriter(&main,
				WriterBlockSize(32<<10),
				WriterConcurrency(1),
				WriterLevel(tc.level),
				WriterSearchTable(tc.cfg),
				WriterSidecar(&side),
			)
			if _, err := w2.Write(data); err != nil {
				t.Fatal(err)
			}
			if err := w2.Close(); err != nil {
				t.Fatal(err)
			}

			for _, pat := range patterns {
				t.Run(fmt.Sprintf("%q", pat[:min(len(pat), 20)]), func(t *testing.T) {
					// Inline search.
					var inlineMatches []int64
					bs := NewBlockSearcher(bytes.NewReader(inline.Bytes()), BlockSearchCollectStats())
					if err := bs.Search(pat, func(r SearchResult) error {
						inlineMatches = append(inlineMatches, r.StreamOffset)
						return nil
					}); err != nil {
						t.Fatalf("inline search: %v", err)
					}
					bsStats := bs.Stats()

					// Sidecar search.
					var sideMatches []int64
					ss := NewSidecarSearcher(
						bytes.NewReader(main.Bytes()),
						bytes.NewReader(side.Bytes()),
						BlockSearchCollectStats(),
					)
					if err := ss.Search(pat, func(r SearchResult) error {
						sideMatches = append(sideMatches, r.StreamOffset)
						return nil
					}); err != nil {
						t.Fatalf("sidecar search: %v", err)
					}
					ssStats := ss.Stats()

					// Match sets must be identical.
					if len(inlineMatches) != len(sideMatches) {
						t.Fatalf("match count: inline=%d sidecar=%d (inline=%v sidecar=%v)",
							len(inlineMatches), len(sideMatches), inlineMatches, sideMatches)
					}
					for i := range inlineMatches {
						if inlineMatches[i] != sideMatches[i] {
							t.Errorf("match[%d] StreamOffset mismatch: inline=%d sidecar=%d",
								i, inlineMatches[i], sideMatches[i])
						}
					}
					// Block decisions must agree at the headline level.
					if bsStats.BlocksTotal != ssStats.BlocksTotal {
						t.Errorf("BlocksTotal: inline=%d sidecar=%d", bsStats.BlocksTotal, ssStats.BlocksTotal)
					}
					if bsStats.BlocksSkipped != ssStats.BlocksSkipped {
						t.Errorf("BlocksSkipped: inline=%d sidecar=%d", bsStats.BlocksSkipped, ssStats.BlocksSkipped)
					}
					if bsStats.BlocksSearched != ssStats.BlocksSearched {
						t.Errorf("BlocksSearched: inline=%d sidecar=%d", bsStats.BlocksSearched, ssStats.BlocksSearched)
					}
					if bsStats.BlocksDeferred != ssStats.BlocksDeferred {
						t.Errorf("BlocksDeferred: inline=%d sidecar=%d", bsStats.BlocksDeferred, ssStats.BlocksDeferred)
					}
					if bsStats.BlocksDeferredSkipped != ssStats.BlocksDeferredSkipped {
						t.Errorf("BlocksDeferredSkipped: inline=%d sidecar=%d",
							bsStats.BlocksDeferredSkipped, ssStats.BlocksDeferredSkipped)
					}
					if bsStats.UncompressedSize != ssStats.UncompressedSize {
						t.Errorf("UncompressedSize: inline=%d sidecar=%d",
							bsStats.UncompressedSize, ssStats.UncompressedSize)
					}
					if bsStats.UncompBytesSearched != ssStats.UncompBytesSearched {
						t.Errorf("UncompBytesSearched: inline=%d sidecar=%d",
							bsStats.UncompBytesSearched, ssStats.UncompBytesSearched)
					}
					if bsStats.CompBytesSkipped != ssStats.CompBytesSkipped {
						t.Errorf("CompBytesSkipped: inline=%d sidecar=%d", bsStats.CompBytesSkipped, ssStats.CompBytesSkipped)
					}
				})
			}
		})
	}
}

// TestSidecarSearcher_DeferredDecode guards against the SidecarSearcher
// missing SPEC §B.4's deferred-decode optimisation. A pattern is chosen
// whose first 6 bytes are planted in many blocks (so the first-window
// table check trips a "might-match"), while the rest of the pattern is
// random and never appears anywhere. With deferred decode in place,
// nearly every "might-match" turns into a deferred-then-skipped block;
// without it, every one becomes a wasted decode.
func TestSidecarSearcher_DeferredDecode(t *testing.T) {
	// 64-byte pattern. The first 6 bytes are planted into the data; the
	// remaining 58 bytes are random — they should never appear.
	pattern := []byte("PLANT-" + strings.Repeat("x", 58))
	if len(pattern) != 64 {
		t.Fatalf("test setup: pattern length %d, want 64", len(pattern))
	}
	// 4 MiB of base data, then plant "PLANT-" at scattered positions so
	// roughly every block contains it.
	data := makeTestData(4 << 20)
	for off := 1000; off < len(data); off += 8000 {
		copy(data[off:], pattern[:6])
	}
	cfg := NewSearchTableConfig().WithMatchLen(6)

	var main, side bytes.Buffer
	w := NewWriter(&main,
		WriterBlockSize(64<<10),
		WriterConcurrency(1),
		WriterSearchTable(cfg),
		WriterSidecar(&side),
	)
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	ss := NewSidecarSearcher(
		bytes.NewReader(main.Bytes()),
		bytes.NewReader(side.Bytes()),
		BlockSearchCollectStats(),
	)
	if err := ss.Search(pattern, func(SearchResult) error { return nil }); err != nil {
		t.Fatal(err)
	}
	st := ss.Stats()

	if st.BlocksDeferred == 0 {
		t.Fatalf("BlocksDeferred=0 — deferred-decode path never fired (BlocksTotal=%d)", st.BlocksTotal)
	}
	// Almost all deferred blocks should ultimately skip: the absent later
	// windows of the (random) pattern tail have ~0 chance of all being set
	// in the next block's table. The last deferred at EOF resolves to
	// "decode" conservatively (no next table), so we allow a slack of 1.
	if st.BlocksDeferred-st.BlocksDeferredSkipped > 1 {
		t.Errorf("BlocksDeferredSkipped=%d, BlocksDeferred=%d — expected all-but-one to skip",
			st.BlocksDeferredSkipped, st.BlocksDeferred)
	}
	// BlocksSearched should be a small fraction of total — without deferred
	// decode it would be roughly equal to BlocksDeferred (every defer would
	// otherwise have been a wasted decode).
	if st.BlocksSearched > st.BlocksDeferred {
		t.Errorf("BlocksSearched=%d > BlocksDeferred=%d — deferred decode not effective",
			st.BlocksSearched, st.BlocksDeferred)
	}
}

// TestSidecarSearcher_NoBoundaryCascade guards against a SidecarSearcher
// regression where a block that was decoded *only* to satisfy a boundary
// check from the previous block was retained as prevBlock, causing a chain
// of unnecessary decodes for random-looking patterns. BlockSearcher clears
// prevBlock in this case (search_reader.go's tableNoMatch flag).
//
// We assert by comparing the BlocksSearched count between SidecarSearcher
// and inline BlockSearcher for the same pattern + same data — they should
// match within a small tolerance.
func TestSidecarSearcher_NoBoundaryCascade(t *testing.T) {
	// 64-byte pseudo-random pattern that doesn't appear in the data.
	pattern := []byte("o8ijhdf98u89ehjfg890fdjhgt3454dfgdfg3fghfghfghfjtijhfgoijh05984se")
	// Larger data with many small blocks so the cascade has room to amplify.
	data := makeTestData(2 << 20)
	cfg := NewSearchTableConfig().WithMatchLen(6)

	// Inline tables.
	var inline bytes.Buffer
	w := NewWriter(&inline,
		WriterBlockSize(16<<10),
		WriterConcurrency(1),
		WriterSearchTable(cfg),
	)
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	// Sidecar version (same data, same cfg).
	var main, side bytes.Buffer
	w2 := NewWriter(&main,
		WriterBlockSize(16<<10),
		WriterConcurrency(1),
		WriterSearchTable(cfg),
		WriterSidecar(&side),
	)
	if _, err := w2.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w2.Close(); err != nil {
		t.Fatal(err)
	}

	bs := NewBlockSearcher(bytes.NewReader(inline.Bytes()), BlockSearchCollectStats())
	if err := bs.Search(pattern, func(SearchResult) error { return nil }); err != nil {
		t.Fatal(err)
	}
	bsStats := bs.Stats()

	ss := NewSidecarSearcher(bytes.NewReader(main.Bytes()), bytes.NewReader(side.Bytes()), BlockSearchCollectStats())
	if err := ss.Search(pattern, func(SearchResult) error { return nil }); err != nil {
		t.Fatal(err)
	}
	ssStats := ss.Stats()

	if bsStats.BlocksTotal != ssStats.BlocksTotal {
		t.Fatalf("block count mismatch: inline=%d sidecar=%d", bsStats.BlocksTotal, ssStats.BlocksTotal)
	}
	// Allow a tiny absolute slop (boundary timing differences) but assert
	// the sidecar does not decode more than the inline searcher does.
	if ssStats.BlocksSearched > bsStats.BlocksSearched+2 {
		t.Fatalf("sidecar decoded %d blocks, inline decoded %d — cascade not bounded",
			ssStats.BlocksSearched, bsStats.BlocksSearched)
	}
}

func TestSidecarSearcher_BailOnMissing(t *testing.T) {
	// Build a sidecar with a pattern too short for the configured matchLen.
	// Should return ErrSearchTablesUnusable when BailOnMissing is set.
	data := makeTestData(60 << 10)
	cfg := NewSearchTableConfig().WithMatchLen(8) // pattern shorter than this is unusable
	var main, side bytes.Buffer
	w := NewWriter(&main,
		WriterBlockSize(32<<10),
		WriterConcurrency(1),
		WriterSearchTable(cfg),
		WriterSidecar(&side),
	)
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	ss := NewSidecarSearcher(bytes.NewReader(main.Bytes()), bytes.NewReader(side.Bytes()),
		BlockSearchBailOnMissing(),
	)
	err := ss.Search([]byte("abc"), func(SearchResult) error { return nil })
	if err == nil || !strings.Contains(err.Error(), "search tables cannot be used") {
		// ErrSearchTablesUnusable expected.
		t.Fatalf("got err=%v, want ErrSearchTablesUnusable", err)
	}
}

// Sidecar counterpart to BenchmarkSearchCompressedVsUncompressed in
// search_compressed_test.go. Walks a sidecar (with search tables) and a main
// stream (data only) via io.ReaderAt. Pattern is absent from the random data
// and outside its byte range, so every block is skipped via the sidecar's
// table — the main stream should not be touched.
func BenchmarkSidecarSearchCompressedVsUncompressed(b *testing.B) {
	rng := rand.New(rand.NewSource(7))
	data := make([]byte, 256<<20)
	for i := range data {
		data[i] = byte(rng.Intn(8))
	}
	pattern := []byte("needle-not-present")
	build := func(useCompression bool) (main, side []byte) {
		cfg := NewSearchTableConfig().WithMatchLen(4)
		if !useCompression {
			cfg = cfg.WithoutCompression()
		} else {
			cfg = cfg.WithCompression(CompressedSearchForce())
		}
		var mainBuf, sideBuf bytes.Buffer
		mainBuf.Grow(len(data))
		w := NewWriter(&mainBuf,
			WriterLevel(LevelSmallest),
			WriterSearchTable(cfg),
			WriterSidecar(&sideBuf),
			WriterBlockSize(1<<20),
			WriterConcurrency(runtime.GOMAXPROCS(0)),
		)
		_, _ = w.Write(data)
		_ = w.Close()
		return mainBuf.Bytes(), sideBuf.Bytes()
	}
	run := func(b *testing.B, main, side []byte) {
		b.SetBytes(int64(len(data)))
		b.ReportAllocs()
		ra := &countingReaderAt{r: bytes.NewReader(main)}
		for b.Loop() {
			ss := NewSidecarSearcher(ra, bytes.NewReader(side))
			_ = ss.Search(pattern, func(SearchResult) error { return nil })
		}
		if n := ra.calls.Load(); n != 0 {
			b.Fatalf("main stream was read %d times for an all-skip search", n)
		}
	}
	mainU, sideU := build(false)
	mainC, sideC := build(true)
	b.Run("uncompressed", func(b *testing.B) { run(b, mainU, sideU) })
	b.Run("compressed", func(b *testing.B) { run(b, mainC, sideC) })
}

// TestSearchConcatenatedNoCrossStreamStraddle verifies a pattern straddling the
// boundary between two concatenated streams is NOT reported: concatenated
// streams are independent and offsets restart at 0. d1 ends with the full
// pattern (one real match) followed by the pattern's head; d2 begins with the
// pattern's tail. A searcher that leaked boundary state (prevBlock/tailBuf)
// across the stream identifier would report a spurious second, straddling
// match. Covers both the inline and sidecar searchers.
func TestSearchConcatenatedNoCrossStreamStraddle(t *testing.T) {
	pattern := []byte("QWERTYUIOPASDFGH")
	filler := bytes.Repeat([]byte("the quick brown fox 0123456789\n"), 500)
	d1 := append(append(append([]byte{}, filler...), pattern...), pattern[:10]...)
	d2 := append(append([]byte{}, pattern[10:]...), filler...)
	if countOccurrences(d1, pattern) != 1 || countOccurrences(d2, pattern) != 0 {
		t.Fatalf("setup: d1=%d d2=%d, want 1,0", countOccurrences(d1, pattern), countOccurrences(d2, pattern))
	}
	cfg := NewSearchTableConfig().WithMatchLen(6)

	type searcher interface {
		Search([]byte, func(SearchResult) error) error
	}
	count := func(s searcher) int {
		n := 0
		if err := s.Search(pattern, func(SearchResult) error { n++; return nil }); err != nil {
			t.Fatalf("search: %v", err)
		}
		return n
	}

	// Inline: two concatenated tabled streams in one buffer.
	var inline bytes.Buffer
	w := NewWriter(&inline, WriterBlockSize(minBlockSize), WriterConcurrency(1), WriterSearchTable(cfg))
	if _, err := w.Write(d1); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	w.Reset(&inline)
	if _, err := w.Write(d2); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	// Decoded output is d1||d2 and contains the pattern twice (real + straddle).
	dec, err := io.ReadAll(NewReader(bytes.NewReader(inline.Bytes())))
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if got := countOccurrences(dec, pattern); got != 2 {
		t.Fatalf("decoded output has %d occurrences, want 2 (real + straddle)", got)
	}
	if got := count(NewBlockSearcher(bytes.NewReader(inline.Bytes()))); got != 1 {
		t.Fatalf("inline concatenated search: got %d matches, want 1 (no cross-stream straddle)", got)
	}

	// Sidecar: the same two streams with tables in the sidecar.
	var main, side bytes.Buffer
	w2 := NewWriter(&main, WriterBlockSize(minBlockSize), WriterConcurrency(1), WriterSearchTable(cfg), WriterSidecar(&side))
	if _, err := w2.Write(d1); err != nil {
		t.Fatal(err)
	}
	if err := w2.Close(); err != nil {
		t.Fatal(err)
	}
	w2.Reset(&main)
	if _, err := w2.Write(d2); err != nil {
		t.Fatal(err)
	}
	if err := w2.Close(); err != nil {
		t.Fatal(err)
	}
	if got := count(NewSidecarSearcher(bytes.NewReader(main.Bytes()), bytes.NewReader(side.Bytes()))); got != 1 {
		t.Fatalf("sidecar concatenated search: got %d matches, want 1 (no cross-stream straddle)", got)
	}
}

// TestSidecarSearchWindowStatsConfigDrift verifies per-window stats collection
// stops on config drift (a multi-config sidecar presents tables with different
// window layouts) rather than mixing incompatible tables into one set of
// counts. Without the guard, every table of every config is tallied, pushing
// the per-window denominator above the block count.
func TestSidecarSearchWindowStatsConfigDrift(t *testing.T) {
	data := makeTestData(120 << 10)
	var main bytes.Buffer
	w := NewWriter(&main, WriterBlockSize(32<<10), WriterConcurrency(1))
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	var side bytes.Buffer
	if err := BuildSidecar(&side, bytes.NewReader(main.Bytes()),
		SidecarSearchTable(NewSearchTableConfig().WithMatchLen(6)),
		SidecarSearchTable(NewSearchTableConfig().WithMatchLen(4).WithBytePrefix('"', ':')),
	); err != nil {
		t.Fatalf("BuildSidecar: %v", err)
	}

	ss := NewSidecarSearcher(bytes.NewReader(main.Bytes()), bytes.NewReader(side.Bytes()), BlockSearchCollectStats())
	if err := ss.Search([]byte(`"level":"INFO"`), func(SearchResult) error { return nil }); err != nil {
		t.Fatalf("search: %v", err)
	}
	st := ss.Stats()
	if len(st.Windows) == 0 {
		t.Fatal("no pattern windows enumerated")
	}
	denom := st.Windows[0].Present + st.Windows[0].Absent
	for i, ws := range st.Windows {
		if ws.Present+ws.Absent != denom {
			t.Fatalf("window %d tallied %d times, want %d (inconsistent)", i, ws.Present+ws.Absent, denom)
		}
	}
	if denom > st.BlocksTotal {
		t.Fatalf("window denominator %d exceeds %d blocks — incompatible configs were mixed into the counts", denom, st.BlocksTotal)
	}
}

// TestSidecarSIMD builds and extracts sidecars of streams with SIMD chunks.
func TestSidecarSIMD(t *testing.T) {
	data := makeTestData(300 << 10)
	pat := []byte("needle in the haystack")
	want := countOccurrences(data, pat)
	cfg := NewSearchTableConfig().WithMatchLen(6)
	// search checks the sidecar of main, which has streams copies of data.
	search := func(t *testing.T, main, side []byte, streams int) {
		t.Helper()
		if side[len(magicChunk)]&streamFlagSIMD == 0 {
			t.Fatal("sidecar identifier has no SIMD flag")
		}
		got := 0
		if err := NewSidecarSearcher(bytes.NewReader(main), bytes.NewReader(side)).Search(pat, func(SearchResult) error {
			got++
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if got != streams*want {
			t.Fatalf("got %d matches, want %d", got, streams*want)
		}
		// A block size in the sidecar that differs from the SIMD chunk's is invalid.
		// The first block is full, so the last byte of its 0x47 chunk, the size below the block size, is 0.
		bad := bytes.Clone(side)
		i := 0
		for bad[i] != chunkTypeRemoteBlockRef {
			i += 4 + (int(bad[i+1]) | int(bad[i+2])<<8 | int(bad[i+3])<<16)
		}
		bad[i+4+int(bad[i+1])-1] = 1
		if err := NewSidecarSearcher(bytes.NewReader(main), bytes.NewReader(bad)).Search(pat, func(SearchResult) error { return nil }); !errors.Is(err, ErrSidecarInvalid) {
			t.Fatal("sidecar with wrong block size: got", err)
		}
		// Bit 7 set for the last stream announces an extension byte: without one the identifier is corrupt,
		// and with a flag of a later version unsupported.
		i = bytes.LastIndex(side, []byte(magicChunk))
		flag := string([]byte{side[i+len(magicChunk)] | 1<<7})
		for id, want := range map[string]error{magicChunk + flag: ErrCorrupt, "\xff\x07\x00\x00" + magicBody + flag + "\x02": ErrUnsupported} {
			ext := slices.Concat(side[:i], []byte(id), side[i+len(magicChunk)+1:])
			if err := NewSidecarSearcher(bytes.NewReader(main), bytes.NewReader(ext)).Search(pat, func(SearchResult) error { return nil }); !errors.Is(err, want) {
				t.Fatalf("sidecar with identifier %q: got %v, want %v", id, err, want)
			}
		}
		// Without the flag in the last stream, its SIMD chunks in main must be rejected.
		side = bytes.Clone(side)
		side[bytes.LastIndex(side, []byte(magicChunk))+len(magicChunk)] &^= streamFlagSIMD
		if err := NewSidecarSearcher(bytes.NewReader(main), bytes.NewReader(side)).Search(pat, func(SearchResult) error { return nil }); !errors.Is(err, ErrCorrupt) {
			t.Fatal("sidecar without SIMD flag: got", err)
		}
	}
	for _, level := range []int{LevelFastestSIMD, LevelSmallestSIMD, LevelBalancedSIMD | LevelSIMDDelta} {
		t.Run(fmt.Sprint("level-", level), func(t *testing.T) {
			var plain, tabled bytes.Buffer
			for _, x := range []struct {
				dst  *bytes.Buffer
				opts []WriterOption
			}{{&plain, nil}, {&tabled, []WriterOption{WriterSearchTable(cfg)}}} {
				w := NewWriter(x.dst, append(x.opts, WriterLevel(level), WriterBlockSize(32<<10), WriterConcurrency(1))...)
				if _, err := w.Write(data); err != nil {
					t.Fatal(err)
				}
				if err := w.Close(); err != nil {
					t.Fatal(err)
				}
			}
			var side bytes.Buffer
			if err := BuildSidecar(&side, bytes.NewReader(plain.Bytes()), SidecarSearchTable(cfg)); err != nil {
				t.Fatal("BuildSidecar:", err)
			}
			search(t, plain.Bytes(), side.Bytes(), 1)

			concat := append(bytes.Clone(plain.Bytes()), plain.Bytes()...)
			side.Reset()
			if err := BuildSidecar(&side, bytes.NewReader(concat), SidecarSearchTable(cfg)); err != nil {
				t.Fatal("BuildSidecar:", err)
			}
			search(t, concat, side.Bytes(), 2)

			var stripped bytes.Buffer
			side.Reset()
			if err := ExtractSidecar(&side, &stripped, bytes.NewReader(tabled.Bytes())); err != nil {
				t.Fatal("ExtractSidecar:", err)
			}
			if stripped.Bytes()[len(magicChunk)]&streamFlagSIMD == 0 {
				t.Fatal("stripped stream identifier has no SIMD flag")
			}
			search(t, stripped.Bytes(), side.Bytes(), 1)
			testSIMDStreamRead(t, stripped.Bytes(), data)
		})
	}
}

// Non-power-of-two block sizes: 0x47 sizes are relative to the header's
// rounded-up max block size.
func TestSidecarOddBlockSize(t *testing.T) {
	data := bytes.Repeat([]byte("abcdefgh"), 2000)
	copy(data[9000:], "NEEDLE")
	var mainStream, side bytes.Buffer
	w := NewWriter(&mainStream,
		WriterBlockSize(5000),
		WriterSearchTable(NewSearchTableConfig()),
		WriterSidecar(&side),
	)
	w.Write(data)
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	n := 0
	err := NewSidecarSearcher(bytes.NewReader(mainStream.Bytes()), &side).Search([]byte("NEEDLE"), func(SearchResult) error {
		n++
		return nil
	})
	if n != 1 || err != nil {
		t.Errorf("got %d matches, err %v; want 1, nil", n, err)
	}
}

func TestSidecarSearcherMissingEOF(t *testing.T) {
	var mainStream, side bytes.Buffer
	w := NewWriter(&mainStream, WriterSearchTable(NewSearchTableConfig()), WriterSidecar(&side))
	w.Write([]byte("hello world\n"))
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	sc := side.Bytes()
	const eofLen = 5 // 0x20 chunk carrying a 1-byte varint 0.
	if sc[len(sc)-eofLen] != chunkTypeEOF {
		t.Fatalf("sidecar does not end with an EOF chunk")
	}
	noEOF := sc[:len(sc)-eofLen]
	ref := 0
	for sc[ref] != chunkTypeRemoteBlockRef {
		ref += 4 + (int(sc[ref+1]) | int(sc[ref+2])<<8 | int(sc[ref+3])<<16)
	}
	cat := func(b ...[]byte) []byte { return bytes.Join(b, nil) }
	for _, tc := range []struct {
		name    string
		side    []byte
		matches int
		err     error
	}{
		{"complete", sc, 1, nil},
		{"concatenated", cat(sc, sc), 2, nil},
		{"no EOF", noEOF, 0, ErrSidecarInvalid},
		{"no EOF before next stream", cat(noEOF, sc), 0, ErrSidecarInvalid},
		{"partial header after EOF", cat(sc, []byte{chunkTypeEOF}), 1, io.ErrUnexpectedEOF},
		{"EOF after EOF", cat(sc, sc[len(sc)-eofLen:]), 1, ErrSidecarInvalid},
		{"block ref after EOF", cat(sc, sc[ref:]), 1, ErrSidecarInvalid},
		{"padding after EOF", cat(sc, []byte{0xfe, 1, 0, 0, 0}), 1, nil},
	} {
		n := 0
		err := NewSidecarSearcher(bytes.NewReader(mainStream.Bytes()), bytes.NewReader(tc.side)).Search([]byte("world"), func(SearchResult) error {
			n++
			return nil
		})
		if n != tc.matches || !errors.Is(err, tc.err) {
			t.Errorf("%s: got %d matches, err %v; want %d, %v", tc.name, n, err, tc.matches, tc.err)
		}
	}
}

// testSearchDictErrs returns the errors of the searchers and sidecar builders on stream, given the dictionaries dicts:
// BlockSearcher, BuildSidecar, SidecarSearcher with the sidecar of BuildSidecar if it built one, and ExtractSidecar.
func testSearchDictErrs(stream []byte, dicts ...*Dict) map[string]error {
	fn := func(SearchResult) error { return nil }
	var side bytes.Buffer
	errs := map[string]error{
		"BlockSearcher":  NewBlockSearcher(bytes.NewReader(stream), BlockSearchDicts(dicts...)).Search([]byte("id"), fn),
		"BuildSidecar":   BuildSidecar(&side, bytes.NewReader(stream), SidecarSearchTable(NewSearchTableConfig()), SidecarDicts(dicts...)),
		"ExtractSidecar": ExtractSidecar(io.Discard, io.Discard, bytes.NewReader(stream)),
	}
	if errs["BuildSidecar"] == nil {
		errs["SidecarSearcher"] = NewSidecarSearcher(bytes.NewReader(stream), &side, BlockSearchDicts(dicts...)).Search([]byte("id"), fn)
	}
	return errs
}

// testSidecarAlone returns an error unless the sidecar side reads on its own as a stream without output,
// with Read, DecodeConcurrent, AppendTo, AppendDecompressed, Skip and the reference, and indexes as one with IndexStream.
func testSidecarAlone(side []byte) error {
	var ix Index
	if b, err := IndexStream(bytes.NewReader(side)); err != nil {
		return fmt.Errorf("IndexStream on its own: %v", err)
	} else if _, err := ix.Load(b); err != nil || ix.TotalUncompressed != 0 || len(ix.Offsets) != 0 {
		return fmt.Errorf("IndexStream on its own: %d bytes, %d entries, %v", ix.TotalUncompressed, len(ix.Offsets), err)
	}
	if got, err := io.ReadAll(struct{ io.Reader }{NewReader(bytes.NewReader(side))}); err != nil || len(got) != 0 {
		return fmt.Errorf("Read on its own: %d bytes, %v", len(got), err)
	}
	if n, err := NewReader(bytes.NewReader(side)).DecodeConcurrent(io.Discard, 2); err != nil || n != 0 {
		return fmt.Errorf("DecodeConcurrent on its own: %d bytes, %v", n, err)
	}
	if got, err := NewReader(bytes.NewReader(side)).AppendTo(nil, -1, 2); err != nil || len(got) != 0 {
		return fmt.Errorf("AppendTo on its own: %d bytes, %v", len(got), err)
	}
	if got, err := AppendDecompressed(nil, side, -1, 2); err != nil || len(got) != 0 {
		return fmt.Errorf("AppendDecompressed on its own: %d bytes, %v", len(got), err)
	}
	if err := NewReader(bytes.NewReader(side)).Skip(1); err != io.ErrUnexpectedEOF {
		return fmt.Errorf("Skip on its own: %v", err)
	}
	if got, err := reference.DecodeStream(bytes.NewReader(side), nil); err != nil || len(got) != 0 {
		return fmt.Errorf("reference on its own: %d bytes, %v", len(got), err)
	}
	return nil
}

// testDictSearch checks the searches of pattern in main, a stream of data: with the sidecar side at concurrency 1 and 4,
// which must call alike, or with the tables of main if side is nil. They must find every match, with the data around it.
func testDictSearch(t *testing.T, main, side, data, pattern []byte, opts ...BlockSearchOption) {
	t.Helper()
	want := bruteOffsets(data, pattern)
	var calls [][4]int64
	for _, conc := range []int{1, 4} {
		ft := newForwardTester(t, data, pattern, 1)
		var err error
		if side == nil {
			err = NewBlockSearcher(bytes.NewReader(main), opts...).Search(pattern, ft.callback)
		} else {
			err = NewSidecarSearcher(bytes.NewReader(main), bytes.NewReader(side), append([]BlockSearchOption{BlockSearchConcurrency(conc)}, opts...)...).Search(pattern, ft.callback)
		}
		if err != nil {
			t.Fatalf("%q, concurrency %d: %v", pattern, conc, err)
		}
		ft.done()
		if !slices.Equal(ft.found, want) {
			t.Fatalf("%q, concurrency %d: found %d matches, want %d", pattern, conc, len(ft.found), len(want))
		}
		switch {
		case side == nil:
			return
		case conc == 1:
			calls = ft.calls
		case !slices.Equal(ft.calls, calls):
			t.Fatalf("%q: concurrency %d calls differ from concurrency 1", pattern, conc)
		}
	}
}

// testRefTables checks each search table of stream, a single stream of data with its own tables or a sidecar, against
// the reference: it is the table of the output of its block, without the content of a dictionary, and the start of the next.
// Tables without a prefix have every window of them. It returns the number of tables.
func testRefTables(t *testing.T, stream, data []byte) (checked int) {
	t.Helper()
	var tables []reference.ParsedSearchTable
	pos, maxBlock, dictRef := 0, 0, false
	block := func(size int) {
		end := pos + size
		if end > len(data) {
			t.Fatalf("block at %d of %d bytes past the end of the data", pos, size)
		}
		next := data[end:min(end+16, len(data))]
		for _, p := range tables {
			if want, red := reference.BuildSearchTable(p.Cfg, data[pos:end], next); red != p.Reductions || !bytes.Equal(want, p.Table) {
				t.Fatalf("table of the block at %d differs from the reference", pos)
			}
			for i := pos; p.Cfg.TableType == reference.TableTypeNoPrefix && i < end && i+int(p.Cfg.MatchLen) <= end+len(next); i++ {
				if !p.Contains(data[i:]) {
					t.Fatalf("table of the block at %d misses the window at %d", pos, i)
				}
			}
			checked++
		}
		tables, pos = nil, end
	}
	for b := stream; len(b) > 0; {
		n := 4 + (int(b[1]) | int(b[2])<<8 | int(b[3])<<16)
		payload := b[4:n]
		switch typ := b[0]; {
		case typ == ChunkTypeStreamIdentifier:
			maxBlock = 1 << (payload[len(magicBody)]&15 + 10)
			dictRef = payload[len(magicBody)]&streamFlagExt != 0 && payload[len(magicBody)+1]&streamFlagDict != 0
		case typ == chunkTypeSearchTable || typ == chunkTypeSearchTableCompressed:
			parse := reference.ParseSearchTableChunk
			if typ == chunkTypeSearchTableCompressed {
				parse = reference.ParseSearchTableCompressedChunk
			}
			p, err := parse(payload)
			if err != nil {
				t.Fatal(err)
			}
			tables = append(tables, p)
		case typ == chunkTypeRemoteBlockRef:
			refs, err := reference.ParseRemoteBlockRefChunk(payload, maxBlock, dictRef)
			if err != nil {
				t.Fatal(err)
			}
			dictRef = false
			for _, r := range refs {
				// The reference to the dictionary chunk has no output.
				if size := maxBlock - int(r.MaxMinusActualLen); size > 0 {
					block(size)
				}
			}
		case isDataChunk(typ):
			size, _, _, err := chunkBlock(typ, payload, maxBlockSize, true)
			if err != nil {
				t.Fatal(err)
			}
			block(size)
		}
		b = b[n:]
	}
	if pos != len(data) {
		t.Fatalf("blocks of %d bytes, want %d", pos, len(data))
	}
	return checked
}

// TestSidecarDict checks searches of streams with dictionaries, embedded and named by their ID, at MinLZ and SIMD levels,
// also with phrase books for blocks of types 4 and 5: with their own search tables, and with the sidecars that WriterSidecar,
// BuildSidecar and ExtractSidecar write. Matches cross blocks. The reference reads the sidecars, and builds their tables
// from the output of the blocks alone.
func TestSidecarDict(t *testing.T) {
	content := testDictRecords(1, 16<<10)
	const onlyContent = "ONLY-IN-THE-CONTENT"
	copy(content[1000:], onlyContent)
	plain, err := NewDict(content, 100)
	if err != nil {
		t.Fatal(err)
	}
	phrases := testPhraseDict(t, content[:8<<10], -1, testDictRecordEntries())
	const bs, needle, marker = 64 << 10, "STRADDLE-NEEDLE", "UNIQUE-MARKER"
	cfg := NewSearchTableConfig().WithMatchLen(6)
	size := 400 << 10
	if testing.Short() {
		size = 200 << 10
	}
	for _, c := range []struct {
		name   string
		d      *Dict
		levels []int
	}{
		{"content", plain, []int{LevelFastest, LevelBalancedSIMD}},
		{"phrases", phrases, []int{LevelBalanced, LevelBalancedSIMD}},
	} {
		// Blocks hold the block size less the content, so the needle crosses each block boundary.
		data := testDictRecords(2, size)
		for i := bs - len(c.d.content); i < len(data); i += bs - len(c.d.content) {
			copy(data[i-len(needle)/2:], needle)
		}
		copy(data[len(data)/2:], marker)
		patterns := [][]byte{[]byte(needle), []byte(marker), []byte(`"tags":["psi","omega"]`), []byte(onlyContent)}
		var blockTypes [minLZPhraseBlockType + 1]int
		for li, level := range c.levels {
			for ni, named := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/level-%d/named-%v", c.name, level, named), func(t *testing.T) {
					opt, searchOpts, sideOpts := WriterDict(c.d), []BlockSearchOption(nil), []SidecarOption{SidecarSearchTable(cfg)}
					var dicts []*Dict
					if named {
						opt, dicts = WriterDictID(c.d), []*Dict{c.d}
						searchOpts, sideOpts = append(searchOpts, BlockSearchDicts(dicts...)), append(sideOpts, SidecarDicts(dicts...))
					}
					opts := []WriterOption{opt, WriterLevel(level), WriterBlockSize(bs), WriterConcurrency(1 + 3*(li^ni)), WriterSearchTable(cfg)}
					inline := testDictStream(t, data, 1, opts...)
					var side bytes.Buffer
					main := testDictStream(t, data, 1, append(opts, WriterSidecar(&side))...)
					testDictRead(t, main, data, dicts...)
					for typ, n := range testBlockTypes(main) {
						blockTypes[typ] += n
					}

					// BuildSidecar writes the same sidecar from the stream, and ExtractSidecar takes the tables of the
					// stream with them, also for a copy without them.
					var built, ext, ext2, stripped bytes.Buffer
					if err := BuildSidecar(&built, bytes.NewReader(main), sideOpts...); err != nil {
						t.Fatal("BuildSidecar:", err)
					}
					if !bytes.Equal(built.Bytes(), side.Bytes()) {
						t.Fatal("BuildSidecar differs from WriterSidecar")
					}
					// Kept across Reset, the sidecar references the dictionary chunk of the second stream.
					var two, side2, built2 bytes.Buffer
					w := NewWriter(&two, append(opts, WriterSidecar(&side2))...)
					for i := range 2 {
						if i > 0 {
							w.Reset(&two)
						}
						if _, err := w.Write(data[:bs]); err != nil || w.Close() != nil {
							t.Fatal("write:", err)
						}
					}
					if err := BuildSidecar(&built2, bytes.NewReader(two.Bytes()), sideOpts...); err != nil || !bytes.Equal(built2.Bytes(), side2.Bytes()) {
						t.Fatal("after Reset, BuildSidecar differs from WriterSidecar:", err)
					}
					if err := ExtractSidecar(&ext, nil, bytes.NewReader(inline)); err != nil {
						t.Fatal("ExtractSidecar:", err)
					}
					if err := ExtractSidecar(&ext2, &stripped, bytes.NewReader(inline)); err != nil {
						t.Fatal("ExtractSidecar:", err)
					}
					testDictRead(t, stripped.Bytes(), data, dicts...)
					// The index that ExtractSidecar adds lists the stream, with its dictionary.
					rs, err := NewReader(bytes.NewReader(stripped.Bytes()), ReaderDicts(dicts...)).ReadSeeker(nil)
					if err != nil {
						t.Fatal(err)
					}
					if len(rs.Index().Streams) != 1 || rs.Index().Streams[0].DictID != c.d.ID() {
						t.Fatalf("index streams %+v", rs.Index().Streams)
					}
					testSeekRead(t, "stripped", rs, data, int64(len(data)/3))

					dictAt := uint64(len(makeHeader(bs, isSIMDLevel(level), true)))
					refDicts := testRefDicts(t, dicts)
					for _, s := range []struct {
						name       string
						main, side []byte
					}{{"WriterSidecar", main, side.Bytes()}, {"ExtractSidecar", inline, ext.Bytes()}, {"ExtractSidecar stripped", stripped.Bytes(), ext2.Bytes()}} {
						if st, err := reference.ParseSidecar(s.side); err != nil || len(st) != 1 || !st[0].Dict || st[0].DictRef != dictAt {
							t.Fatalf("%s: reference: %v, streams %+v", s.name, err, st)
						}
						if got, err := reference.DecodeSidecar(s.side, s.main, refDicts); err != nil || !bytes.Equal(got, data) {
							t.Fatalf("%s: reference: %v, mismatch at %d of %d", s.name, err, matchLen(got, data), len(data))
						}
						if err := testSidecarAlone(s.side); err != nil {
							t.Fatalf("%s: %v", s.name, err)
						}
						if testRefTables(t, s.side, data) == 0 {
							t.Fatalf("%s: no tables", s.name)
						}
						for _, p := range patterns {
							testDictSearch(t, s.main, s.side, data, p, searchOpts...)
						}
					}
					if testRefTables(t, inline, data) == 0 {
						t.Fatal("inline: no tables")
					}
					for _, p := range patterns {
						testDictSearch(t, inline, nil, data, p, searchOpts...)
					}

					// The rare marker skips blocks, and the dictionary reference is no block.
					ss := NewSidecarSearcher(bytes.NewReader(main), bytes.NewReader(side.Bytes()), append(searchOpts, BlockSearchCollectStats())...)
					if err := ss.Search([]byte(marker), func(SearchResult) error { return nil }); err != nil {
						t.Fatal(err)
					}
					chunks := streamChunks(t, main)
					blocks := chunks[chunkTypeUncompressedData] + chunks[chunkTypeMinLZCompressedData] + chunks[chunkTypeMinLZSIMD]
					if st := ss.Stats(); st.BlocksTotal != blocks || st.BlocksSkipped == 0 {
						t.Fatalf("%d blocks, %d skipped, want %d blocks", st.BlocksTotal, st.BlocksSkipped, blocks)
					}
					if !named {
						return
					}

					// Named dictionaries come from the application, else they are missing.
					fn := func(SearchResult) error { return nil }
					var missing DictMissingError
					for name, err := range map[string]error{
						"SidecarSearcher": NewSidecarSearcher(bytes.NewReader(main), bytes.NewReader(side.Bytes())).Search([]byte(needle), fn),
						"BlockSearcher":   NewBlockSearcher(bytes.NewReader(inline)).Search([]byte(needle), fn),
						"BuildSidecar":    BuildSidecar(io.Discard, bytes.NewReader(main), SidecarSearchTable(cfg)),
					} {
						if !errors.As(err, &missing) || missing.ID != c.d.ID() || !errors.Is(err, ErrDictMissing) {
							t.Errorf("%s without the dictionary: %v", name, err)
						}
					}
					resolver := func(id uint64) (*Dict, error) {
						if id == c.d.ID() {
							return c.d, nil
						}
						return nil, nil
					}
					testDictSearch(t, main, side.Bytes(), data, []byte(needle), BlockSearchDictResolver(resolver))
					testDictSearch(t, inline, nil, data, []byte(needle), BlockSearchDictResolver(resolver))
					built.Reset()
					if err := BuildSidecar(&built, bytes.NewReader(main), SidecarSearchTable(cfg), SidecarDictResolver(resolver)); err != nil || !bytes.Equal(built.Bytes(), side.Bytes()) {
						t.Fatal("BuildSidecar with a resolver:", err)
					}
				})
			}
		}
		if blockTypes[simdDictBlockType]+blockTypes[simdPhraseBlockType] == 0 || blockTypes[minLZDictBlockType]+blockTypes[minLZPhraseBlockType] == 0 ||
			c.d.phrases != nil && (blockTypes[simdPhraseBlockType] == 0 || blockTypes[minLZPhraseBlockType] == 0) {
			t.Errorf("%s: blocks of each type %v", c.name, blockTypes)
		}
	}
}

// testConcatSearch checks that search finds the matches of pattern in concatenated streams of datas, at offsets
// that each stream counts from its start, with the matched bytes in the blocks of the result.
func testConcatSearch(t *testing.T, name string, search func([]byte, func(SearchResult) error) error, datas [][]byte, pattern []byte) {
	t.Helper()
	var want, got []int64
	for _, d := range datas {
		want = append(want, bruteOffsets(d, pattern)...)
	}
	err := search(pattern, func(r SearchResult) error {
		got = append(got, r.StreamOffset)
		prev, cur := r.PrevBlock(), r.Blocks[1]
		for i := range pattern {
			o := r.Offset + i
			if o < len(prev) && prev[o] != pattern[i] || o >= len(prev) && cur[o-len(prev)] != pattern[i] {
				return fmt.Errorf("no match in the blocks at %d", r.StreamOffset)
			}
		}
		return nil
	})
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("%s: %v, %d matches, want %d", name, err, len(got), len(want))
	}
}

// TestSidecarDictConcat checks searches of concatenated streams with dictionaries: nine streams embed nine dictionaries.
// Then streams name the second and the first, which they need from the application, as streams are independent
// (SPEC_DICT.md 3.2), and others have a phrase book, a dictionary that only the application has, or none.
func TestSidecarDictConcat(t *testing.T) {
	const bs, needle = 32 << 10, "CONCAT-NEEDLE"
	cfg := NewSearchTableConfig().WithMatchLen(6)
	var dicts []*Dict
	for i := range 9 {
		d, err := NewDict(testDictRecords(int64(100+i), 4<<10), -1)
		if err != nil {
			t.Fatal(err)
		}
		dicts = append(dicts, d)
	}
	app, err := NewDict(testDictRecords(300, 4<<10), 50)
	if err != nil {
		t.Fatal(err)
	}
	type part struct {
		opt   WriterOption
		level int
	}
	var parts []part
	for i, d := range dicts {
		parts = append(parts, part{WriterDict(d), []int{LevelFastest, LevelFastestSIMD}[i%2]})
	}
	parts = append(parts, part{WriterDictID(dicts[1]), LevelBalancedSIMD}, part{WriterDictID(dicts[0]), LevelBalanced},
		part{WriterDict(testPhraseDict(t, testDictRecords(200, 4<<10), 10, testDictRecordEntries())), LevelBalanced},
		part{WriterConcurrency(1), LevelBalancedSIMD}, part{WriterDictID(app), LevelFastest})
	var plain, tabled, all []byte
	var datas [][]byte
	for i, p := range parts {
		data := testDictRecords(int64(i), 30<<10+i*3000)
		copy(data[bs-len(needle)/2-4<<10:], needle) // across the first block boundary
		datas, all = append(datas, data), append(all, data...)
		opts := []WriterOption{p.opt, WriterLevel(p.level), WriterBlockSize(bs), WriterConcurrency(1)}
		plain = append(plain, testDictStream(t, data, i%4, opts...)...)
		tabled = append(tabled, testDictStream(t, data, i%4, append(opts, WriterSearchTable(cfg))...)...)
	}
	appDicts := []*Dict{dicts[1], dicts[0], app}
	testDictRead(t, plain, all, appDicts...)

	var side, ext, ext2, stripped bytes.Buffer
	if err := BuildSidecar(&side, bytes.NewReader(plain), SidecarSearchTable(cfg), SidecarDicts(appDicts...), SidecarConcurrency(4)); err != nil {
		t.Fatal("BuildSidecar:", err)
	}
	if err := ExtractSidecar(&ext, nil, bytes.NewReader(tabled)); err != nil {
		t.Fatal("ExtractSidecar:", err)
	}
	if err := ExtractSidecar(&ext2, &stripped, bytes.NewReader(tabled)); err != nil {
		t.Fatal("ExtractSidecar:", err)
	}
	testDictRead(t, stripped.Bytes(), all, appDicts...)
	refDicts := testRefDicts(t, appDicts)
	for _, s := range []struct {
		name       string
		main, side []byte
	}{{"BuildSidecar", plain, side.Bytes()}, {"ExtractSidecar", tabled, ext.Bytes()}, {"ExtractSidecar stripped", stripped.Bytes(), ext2.Bytes()}} {
		if got, err := reference.DecodeSidecar(s.side, s.main, refDicts); err != nil || !bytes.Equal(got, all) {
			t.Fatalf("%s: reference: %v, mismatch at %d of %d", s.name, err, matchLen(got, all), len(all))
		}
		for _, conc := range []int{1, 4} {
			for _, p := range []string{needle, `"user":"rho_`} {
				ss := NewSidecarSearcher(bytes.NewReader(s.main), bytes.NewReader(s.side), BlockSearchDicts(appDicts...), BlockSearchConcurrency(conc))
				testConcatSearch(t, s.name, ss.Search, datas, []byte(p))
			}
		}
	}
	testConcatSearch(t, "BlockSearcher", NewBlockSearcher(bytes.NewReader(tabled), BlockSearchDicts(appDicts...)).Search, datas, []byte(needle))

	// Without one of the application's dictionaries, it is missing, also one that an earlier stream embeds.
	fn := func(SearchResult) error { return nil }
	for i, d := range appDicts {
		given := slices.Delete(slices.Clone(appDicts), i, i+1)
		var missing DictMissingError
		var rmissing reference.DictMissingError
		for name, err := range map[string]error{
			"BuildSidecar":    BuildSidecar(io.Discard, bytes.NewReader(plain), SidecarSearchTable(cfg), SidecarDicts(given...)),
			"SidecarSearcher": NewSidecarSearcher(bytes.NewReader(plain), bytes.NewReader(side.Bytes()), BlockSearchDicts(given...)).Search([]byte(needle), fn),
			"BlockSearcher":   NewBlockSearcher(bytes.NewReader(tabled), BlockSearchDicts(given...)).Search([]byte(needle), fn),
		} {
			if !errors.As(err, &missing) || missing.ID != d.ID() {
				t.Errorf("%s without dictionary %s: %v", name, dictIDString(d.ID()), err)
			}
		}
		if _, err := reference.DecodeSidecar(side.Bytes(), plain, testRefDicts(t, given)); !errors.As(err, &rmissing) || rmissing.ID != d.ID() {
			t.Errorf("reference without dictionary %s: %v", dictIDString(d.ID()), err)
		}
	}
}

// TestSidecarStreamIDHint checks that sidecars, and streams that ExtractSidecar strips, have the stream identifiers
// of their streams as they are, also with a hint in the reserved bits of the stream info byte (SPEC.md 4.1).
func TestSidecarStreamIDHint(t *testing.T) {
	d, err := NewDict(testDictRecords(1, 8<<10), -1)
	if err != nil {
		t.Fatal(err)
	}
	cfg := NewSearchTableConfig().WithMatchLen(6)
	var main, data []byte
	for i, opt := range []WriterOption{WriterDict(d), WriterLevel(LevelBalancedSIMD)} {
		b := testDictRecords(int64(2+i), 100<<10)
		s := testDictStream(t, b, 1, opt, WriterBlockSize(32<<10), WriterSearchTable(cfg))
		s[chunkHeaderSize+len(magicBody)] |= 1 << (4 + i)
		main, data = append(main, s...), append(data, b...)
	}
	ids := func(b []byte) (out [][]byte) {
		for _, c := range testSplitChunks(b) {
			if c[0] == ChunkTypeStreamIdentifier {
				out = append(out, c)
			}
		}
		return out
	}
	var side, ext, stripped bytes.Buffer
	if err := BuildSidecar(&side, bytes.NewReader(main), SidecarSearchTable(cfg)); err != nil {
		t.Fatal("BuildSidecar:", err)
	}
	if err := ExtractSidecar(&ext, &stripped, bytes.NewReader(main)); err != nil {
		t.Fatal("ExtractSidecar:", err)
	}
	want := ids(main)
	for name, b := range map[string][]byte{"BuildSidecar": side.Bytes(), "ExtractSidecar": ext.Bytes(), "stripped": stripped.Bytes()} {
		if got := ids(b); !slices.EqualFunc(got, want, bytes.Equal) {
			t.Errorf("%s: identifiers %x, want %x", name, got, want)
		}
	}
	// The index of the stripped stream lists the identifiers as they are: a seek into the first stream starts at its
	// listed entry, and checks the identifier there. The second stream is in a joined index.
	rs, err := NewReader(bytes.NewReader(stripped.Bytes())).ReadSeeker(nil)
	if err != nil {
		t.Fatal(err)
	}
	if e, err := rs.index.FindEntry(int64(len(data) / 4)); err != nil || e.Stream == nil {
		t.Fatalf("entry %+v, %v: want a listed one", e, err)
	}
	testSeekRead(t, "stripped", rs, data, int64(len(data)*3/4), int64(len(data)/4))
}

// testSplitChunks returns the chunks of the stream b.
func testSplitChunks(b []byte) (chunks [][]byte) {
	for len(b) > 0 {
		n := min(4+(int(b[1])|int(b[2])<<8|int(b[3])<<16), len(b))
		chunks, b = append(chunks, b[:n]), b[n:]
	}
	return chunks
}

// TestSidecarDictInvalid checks that sidecars of streams with dictionaries must start with the reference to the
// dictionary chunk, which only search info may come before (SPEC_DICT.md A.3), as the reference checks,
// and that sidecars of streams without data name no dictionary.
func TestSidecarDictInvalid(t *testing.T) {
	d, err := NewDict(testDictRecords(1, 4<<10), -1)
	if err != nil {
		t.Fatal(err)
	}
	data := testDictRecords(2, 100<<10)
	const bs = 32 << 10
	cfg := NewSearchTableConfig().WithMatchLen(6)
	var side, idSide bytes.Buffer
	main := testDictStream(t, data, 1, WriterDict(d), WriterBlockSize(bs), WriterSearchTable(cfg), WriterSidecar(&side))
	idMain := testDictStream(t, data, 1, WriterDictID(d), WriterBlockSize(bs), WriterSearchTable(cfg), WriterSidecar(&idSide))
	// The sidecar is the identifier, the search info, the reference to the dictionary chunk, a table and a reference
	// for each block, and the EOF chunk.
	c := testSplitChunks(side.Bytes())
	hdr, info, ref, table, blockRef, rest, eof := c[0], c[1], c[2], c[3], c[4], slices.Concat(c[3:]...), c[len(c)-1]
	if c[2][0] != chunkTypeRemoteBlockRef || c[3][0] != chunkTypeSearchTable && c[3][0] != chunkTypeSearchTableCompressed || c[4][0] != chunkTypeRemoteBlockRef {
		t.Fatalf("sidecar chunks %x %x %x", c[2][0], c[3][0], c[4][0])
	}
	refs, err := parseRemoteBlockRef(blockRef[4:], bs, false)
	if err != nil {
		t.Fatal(err)
	}
	dictAt := int64(len(hdr))
	// Padding that holds the sidecar, so that a search that read on from inside it would find a valid sidecar.
	padding := append(appendChunkHeader(nil, ChunkTypePadding, side.Len()), side.Bytes()...)
	noFlag := makeHeader(bs, false, false)
	corrupt := map[string]bool{"no reference": true, "table before it": true, "padding before it": true, "EOF before it": true, "reference with a size": true}
	for name, tc := range map[string]struct {
		side []byte
		err  error
	}{
		"valid":                    {side.Bytes(), nil},
		"with the first block":     {slices.Concat(hdr, info, reference.AppendRemoteBlockRefChunk(nil, []reference.RemoteBlockRef{{Offset: uint64(dictAt), MaxMinusActualLen: bs}, {Offset: uint64(refs[0].offset), MaxMinusActualLen: uint64(bs - refs[0].uncompSize)}}), slices.Concat(c[5:]...)), nil},
		"info after the reference": {slices.Concat(hdr, ref, info, rest), nil},
		"no reference":             {slices.Concat(hdr, info, rest), ErrSidecarInvalid},
		"table before it":          {slices.Concat(hdr, info, table, ref, blockRef, slices.Concat(c[5:]...)), ErrSidecarInvalid},
		"padding before it":        {slices.Concat(hdr, info, padding, ref, rest), ErrSidecarInvalid},
		"EOF before it":            {slices.Concat(hdr, info, eof), ErrSidecarInvalid},
		"reference to a block":     {slices.Concat(hdr, info, appendRemoteBlockRef(nil, refs[0].offset, bs), rest), ErrSidecarInvalid},
		"reference with a size":    {slices.Concat(hdr, info, appendRemoteBlockRef(nil, dictAt, bs-1), rest), ErrSidecarInvalid},
		"reference past the end":   {slices.Concat(hdr, info, appendRemoteBlockRef(nil, int64(len(main)), bs), rest), io.ErrUnexpectedEOF},
		"reference twice":          {slices.Concat(hdr, info, ref, ref, rest), ErrSidecarInvalid},
		"no flag":                  {slices.Concat(noFlag, info, ref, rest), ErrSidecarInvalid},
		"no flag and no reference": {slices.Concat(noFlag, info, rest), ErrCorrupt},
	} {
		ss := NewSidecarSearcher(bytes.NewReader(main), bytes.NewReader(tc.side))
		err := ss.Search([]byte(`"score":`), func(SearchResult) error { return nil })
		if !errors.Is(err, tc.err) {
			t.Errorf("%s: got %v, want %v", name, err, tc.err)
		}
		// A later search must not read on from where this one stopped.
		if again := ss.Search([]byte(`"score":`), func(SearchResult) error { return nil }); tc.err != nil && again != err {
			t.Errorf("%s: %v, then %v", name, err, again)
		}
		if _, rerr := reference.DecodeSidecar(tc.side, main, nil); (rerr == nil) != (tc.err == nil) {
			t.Errorf("%s: reference: %v", name, rerr)
		}
		// Readers check the sidecar up to the reference to the dictionary chunk, but not what references point to.
		if corrupt[name] {
			testDictErr(t, name, tc.side, ErrCorrupt, ErrCorrupt)
		} else if err := testSidecarAlone(tc.side); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}

	// A stream that names its dictionary needs it.
	var missing DictMissingError
	if err := NewSidecarSearcher(bytes.NewReader(idMain), &idSide).Search([]byte("id"), func(SearchResult) error { return nil }); !errors.As(err, &missing) || missing.ID != d.ID() {
		t.Errorf("named dictionary: got %v", err)
	}

	// A stream without data has no dictionary chunk, and its sidecar no dictionary.
	for _, opt := range []WriterOption{WriterDict(d), WriterDictID(d)} {
		side.Reset()
		main := testDictStream(t, nil, 1, opt, WriterSearchTable(cfg), WriterSidecar(&side))
		if st, err := reference.ParseSidecar(side.Bytes()); err != nil || len(st) != 1 || st[0].Dict || len(st[0].Blocks) != 0 {
			t.Fatalf("empty stream: reference: %v, streams %+v", err, st)
		}
		if err := NewSidecarSearcher(bytes.NewReader(main), &side).Search([]byte("id"), func(SearchResult) error {
			return errors.New("match")
		}); err != nil {
			t.Fatal("empty stream:", err)
		}
	}
}
