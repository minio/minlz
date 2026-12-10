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

package cover

import (
	"archive/tar"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"math/bits"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/klauspost/compress/zstd"
)

// records returns n JSON-like records of a few hundred bytes from a fixed generator.
func records(n int) [][]byte {
	words := strings.Fields("alpha beta gamma delta epsilon zeta eta theta iota kappa lambda mu nu xi omicron pi rho sigma tau upsilon phi chi psi omega")
	x := uint64(1)
	rnd := func(n int) int {
		x ^= x << 13
		x ^= x >> 7
		x ^= x << 17
		return int(x % uint64(n))
	}
	word := func() string { return words[rnd(len(words))] }
	out := make([][]byte, n)
	for i := range out {
		var b bytes.Buffer
		fmt.Fprintf(&b, `{"id":%d,"login":"%s%d","type":"%s","admin":%t,"followers":%d,"bio":"`, 1000+7*i, word(), rnd(1000), word(), rnd(2) == 0, rnd(100000))
		for range rnd(60) {
			b.WriteString(word() + " ")
		}
		b.WriteString(`"}`)
		out[i] = b.Bytes()
	}
	return out
}

// recordCases have the CRC-32 of their content from records(800), which TestZstd checks against zstd.
var recordCases = []struct {
	p    Params
	size int
	crc  uint32
}{
	{Params{K: 200, D: 8}, 16 << 10, 0xd1770bdf},
	{Params{K: 64, D: 6, F: 12, Accel: 3}, 4 << 10, 0x3d5b2741},
}

func TestFastCover(t *testing.T) {
	samples := records(800)
	for _, tc := range recordCases {
		got, err := FastCover(samples, tc.size, tc.p)
		if err != nil {
			t.Fatal(err)
		}
		if c := crc32.ChecksumIEEE(got); len(got) != tc.size || c != tc.crc {
			t.Errorf("%+v: got %d bytes, crc %#x; want %d, %#x", tc.p, len(got), c, tc.size, tc.crc)
		}
	}
	for _, p := range []Params{{K: 100, D: 7}, {K: 5, D: 6}, {K: 1 << 20, D: 8}, {K: 100, D: 8, F: 32}, {K: 100, D: 8, Accel: 11}} {
		if _, err := FastCover(samples, 1<<10, p); err == nil {
			t.Errorf("%+v: no error", p)
		}
	}
	if _, err := FastCover([][]byte{[]byte("1234567")}, 1<<10, Params{K: 100, D: 8}); err == nil {
		t.Error("7 bytes of samples: no error")
	}
}

// uncovered scores content by the test bytes that 8-byte matches into it can't cover.
// Level 1 scores the opposite, so it chooses the worst candidate.
func uncovered(content []byte, test [][]byte, level int) int64 {
	in := make(map[uint64]bool)
	for i := 0; i+8 <= len(content); i++ {
		in[binary.LittleEndian.Uint64(content[i:])] = true
	}
	var n int64
	for _, s := range test {
		for i := 0; i < len(s); i++ {
			if i+8 <= len(s) && in[binary.LittleEndian.Uint64(s[i:])] {
				i += 7
			} else {
				n++
			}
		}
	}
	if level == 1 {
		return -n
	}
	return n
}

func TestOptimize(t *testing.T) {
	samples := records(800)
	const size = 8 << 10
	train, test := samples[:600], samples[600:]
	var mu sync.Mutex
	scored := make(map[uint32]int64)
	score := func(content []byte, test [][]byte, level int) int64 {
		s := uncovered(content, test, level)
		if level == 0 {
			mu.Lock()
			scored[crc32.ChecksumIEEE(content)] = s
			mu.Unlock()
		}
		return s
	}
	got, p, err := Optimize(samples, size, OptimizeParams{Steps: 4, Levels: 2, Workers: 3}, score)
	if err != nil {
		t.Fatal(err)
	}
	// zstd's candidates for steps=4, in its order. Level 1 chooses the worst.
	var want [2]Params
	var bestScore, worstScore int64 = -1, -1
	for _, d := range []int{6, 8} {
		for _, k := range []int{50, 537, 1024, 1511, 1998} {
			c, err := FastCover(train, size, Params{K: k, D: d})
			if err != nil {
				t.Fatal(err)
			}
			s, ok := scored[crc32.ChecksumIEEE(c)]
			if !ok {
				t.Fatalf("k=%d d=%d not scored", k, d)
			}
			if s != uncovered(c, test, 0) {
				t.Fatalf("k=%d d=%d scored on other samples", k, d)
			}
			if bestScore < 0 || s < bestScore {
				want[0], bestScore = Params{K: k, D: d, F: 20, Accel: 1}, s
			}
			if s > worstScore {
				want[1], worstScore = Params{K: k, D: d, F: 20, Accel: 1}, s
			}
		}
	}
	if len(scored) != 10 {
		t.Errorf("%d candidates scored, want 10", len(scored))
	}
	if len(p) != 2 || p[0] != want[0] || p[1] != want[1] || want[0] == want[1] {
		t.Fatalf("chose %+v, want %+v", p, want)
	}
	for l := range p {
		if c, _ := FastCover(train, size, p[l]); !bytes.Equal(got[l], c) {
			t.Errorf("level %d: content differs from FastCover with the chosen parameters", l)
		}
	}
	got1, p1, err := Optimize(samples, size, OptimizeParams{Steps: 4}, uncovered)
	if err != nil || len(p1) != 1 || p1[0] != p[0] || !bytes.Equal(got1[0], got[0]) {
		t.Errorf("one worker and level: %+v, %v; want %+v and the same content", p1, err, p[0])
	}
	if _, _, err := Optimize(samples, 40, OptimizeParams{}, uncovered); err == nil {
		t.Error("no candidate fits size 40: no error")
	}
}

func TestJoined(t *testing.T) {
	buf := []byte("abcdefghij")
	for _, tc := range []struct {
		name    string
		samples [][]byte
		inPlace bool
	}{
		{"following", [][]byte{buf[0:3], buf[3:7], buf[7:10]}, true},
		{"one", [][]byte{buf[2:6]}, true},
		{"gap", [][]byte{buf[0:3], buf[4:7]}, false},
		{"order", [][]byte{buf[3:7], buf[0:3]}, false},
		{"capped", [][]byte{buf[0:3:3], buf[3:7]}, false},
		{"empty", [][]byte{buf[0:3], buf[3:3], buf[3:7]}, false},
		{"separate", [][]byte{[]byte("abc"), []byte("def")}, false},
	} {
		got := joined(tc.samples)
		if !bytes.Equal(got, bytes.Join(tc.samples, nil)) || (len(got) > 0 && &got[0] == &tc.samples[0][0]) != tc.inPlace {
			t.Errorf("%s: got %q, in place %v", tc.name, got, !tc.inPlace)
		}
	}
}

func TestPerSample(t *testing.T) {
	samples := [][]byte{bytes.Repeat([]byte("abcdefgh"), 10), []byte("12345678abcdefgh"), []byte("xx12345678yy")}
	for _, tc := range []struct {
		perSample bool
		ab, nums  uint32
	}{{false, 11, 2}, {true, 2, 2}} {
		tr := newTrainer(samples, bytes.Join(samples, nil), Params{D: 8, F: 20, Accel: 1, PerSample: tc.perSample})
		if ab, nums := tr.freqs[tr.hash([]byte("abcdefgh"))], tr.freqs[tr.hash([]byte("12345678"))]; ab != tc.ab || nums != tc.nums {
			t.Errorf("PerSample %v: counts %d and %d, want %d and %d", tc.perSample, ab, nums, tc.ab, tc.nums)
		}
	}
	samples = records(800)
	const size = 8 << 10
	got, p, err := Optimize(samples, size, OptimizeParams{Steps: 4, PerSample: true}, uncovered)
	if err != nil {
		t.Fatal(err)
	}
	c, err := FastCover(samples[:600], size, p[0])
	if err != nil || !p[0].PerSample || !bytes.Equal(c, got[0]) {
		t.Errorf("%+v: content differs from FastCover with the chosen parameters (%v)", p[0], err)
	}
	q := p[0]
	q.PerSample = false
	if c, _ := FastCover(samples[:600], size, q); bytes.Equal(c, got[0]) {
		t.Error("counting per sample selects the same content")
	}
}

// TestSegmentLargeCounts checks that segment picks the window whose counts add up to the most, also where the sum
// takes more than 32 bits, as in samples of 4 GiB or more.
func TestSegmentLargeCounts(t *testing.T) {
	data := []byte("abcdefghijklmnopqrstuvwxyz")
	tr := &trainer{data: data, dmers: len(data) - 7, d: 8, f: 20, freqs: make([]uint32, 1<<20)}
	// Windows of 2 d-mers: those at 0 and 1 count 2^32 together, more than the one at 10.
	tr.freqs[tr.hash(data[0:])], tr.freqs[tr.hash(data[1:])], tr.freqs[tr.hash(data[10:])] = 1<<31, 1<<31, 1<<31+5
	b, e, best := tr.segment(tr.freqs, make([]uint16, len(tr.freqs)), 0, tr.dmers, 9)
	if b != 0 || e != 2 || best != 1<<32 {
		t.Errorf("window [%d, %d) of count %d, want [0, 2) of %d", b, e, best, uint64(1)<<32)
	}
}

// TestRefill checks that Refill selects fewer strings of the content it is given to keep than FastCover does,
// for both sizes of d-mers at once, and with nothing to keep selects as FastCover.
func TestRefill(t *testing.T) {
	samples := records(800)
	const size = 8 << 10
	for _, perSample := range []bool{false, true} {
		want, wp, err := Optimize(samples, size, OptimizeParams{Steps: 4, PerSample: perSample}, uncovered)
		if err != nil {
			t.Fatal(err)
		}
		other := wp[0]
		other.D = 14 - other.D
		ps := []Params{wp[0], other, wp[0]}
		keep := want[0][len(want[0])/2:]
		rs, err := Refill(samples[:600], [][]byte{keep, keep, nil}, []int{size / 2, size / 2, size}, ps)
		if err != nil {
			t.Fatal(err)
		}
		kept := make(map[uint64]bool)
		for i := 0; i+8 <= len(keep); i++ {
			kept[binary.LittleEndian.Uint64(keep[i:])] = true
		}
		// Segments can hold d-mers without counts, and these records share most strings, so compare with FastCover.
		inKeep := func(c []byte) (n int) {
			for i := 0; i+8 <= len(c); i++ {
				if kept[binary.LittleEndian.Uint64(c[i:])] {
					n++
				}
			}
			return n
		}
		for i, p := range ps[:2] {
			c, _ := FastCover(samples[:600], size/2, p)
			if r := rs[i]; len(r) == 0 || len(r) > size/2 || inKeep(r) >= inKeep(c) {
				t.Errorf("PerSample %v, %+v: refill of %d bytes has %d strings of the content kept, FastCover %d", perSample, p, len(r), inKeep(r), inKeep(c))
			}
		}
		if !bytes.Equal(rs[2], want[0]) {
			t.Errorf("PerSample %v: refill of no content differs from FastCover", perSample)
		}
	}
}

// zstdShuffle is DiB_shuffle of zstd v1.5.7 programs/dibio.c, which orders the sample files.
func zstdShuffle(s []int) {
	seed := uint32(0xFD2FB528)
	for i := len(s) - 1; i > 0; i-- {
		seed = bits.RotateLeft32(seed*2654435761^2246822519, 13)
		j := (seed >> 5) % uint32(i+1)
		s[i], s[j] = s[j], s[i]
	}
}

// zstdList writes each sample to a file and returns a --filelist for them,
// ordered so that zstd's shuffle loads them in the order of samples.
func zstdList(t *testing.T, samples [][]byte) string {
	dir := t.TempDir()
	perm := make([]int, len(samples))
	for i := range perm {
		perm[i] = i
	}
	zstdShuffle(perm)
	names := make([]string, len(samples))
	for i, s := range samples {
		if len(s) == 0 || len(s) > 128<<10 {
			t.Fatalf("sample %d has %d bytes; zstd skips empty ones and cuts at 128 KiB", i, len(s))
		}
		names[perm[i]] = filepath.Join(dir, strconv.Itoa(i))
		if err := os.WriteFile(names[perm[i]], s, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	list := filepath.Join(dir, "list")
	if err := os.WriteFile(list, []byte(strings.Join(names, "\n")), 0o644); err != nil {
		t.Fatal(err)
	}
	return list
}

// zstdTrain runs zstd --train-fastcover=args and returns the dictionary and zstd's output.
func zstdTrain(t *testing.T, bin, list string, size int, args string) (dict []byte, stderr string) {
	out := filepath.Join(t.TempDir(), "dict")
	cmd := exec.Command(bin, "--train-fastcover="+args, "--maxdict="+strconv.Itoa(size), "-T1", "--filelist="+list, "-o", out)
	var e bytes.Buffer
	cmd.Stderr = &e
	if err := cmd.Run(); err != nil {
		t.Fatalf("%v: %v\n%s", cmd.Args, err, e.Bytes())
	}
	dict, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	return dict, e.String()
}

// sameContent checks that zstd's dictionary holds our content, less the end
// that ZDICT_finalizeDictionary drops to fit its header into a full dictionary.
func sameContent(t *testing.T, name string, mine, dict []byte, size int) {
	t.Helper()
	d, err := zstd.InspectDictionary(dict)
	if err != nil {
		t.Fatal(err)
	}
	zc := d.Content()
	i := 0
	for i < len(zc) && i < len(mine) && zc[i] == mine[i] {
		i++
	}
	switch {
	case i < len(zc):
		t.Errorf("%s: zstd's %d bytes differ from our %d at %d", name, len(zc), len(mine), i)
	case len(zc) < len(mine) && len(dict) < size:
		t.Errorf("%s: zstd has our first %d of %d bytes in a dictionary of %d < %d", name, len(zc), len(mine), len(dict), size)
	default:
		t.Logf("%s: zstd has our %d bytes less the last %d", name, len(mine), len(mine)-len(zc))
	}
}

// loadSamples returns the files in a tar, cut to their first 128 KiB as zstd cuts them, or the first 4 MiB
// of any other file in 4 KiB pieces.
func loadSamples(fn string) ([][]byte, error) {
	f, err := os.Open(fn)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out [][]byte
	if strings.HasSuffix(fn, ".tar") {
		tr := tar.NewReader(f)
		for {
			h, err := tr.Next()
			if err == io.EOF {
				return out, nil
			}
			if err != nil {
				return nil, err
			}
			if h.Typeflag == tar.TypeReg && h.Size > 0 {
				b, err := io.ReadAll(io.LimitReader(tr, 128<<10))
				if err != nil {
					return nil, err
				}
				out = append(out, b)
			}
		}
	}
	b, err := io.ReadAll(io.LimitReader(f, 4<<20))
	for ; len(b) > 0; b = b[min(len(b), 4<<10):] {
		out = append(out, b[:min(len(b), 4<<10)])
	}
	return out, err
}

// TestZstd compares the content with zstd v1.5.x's --train-fastcover on records(800) and,
// without -short, the files listed in COVERDATA (separated as in PATH).
// COVERZSTD names the zstd binary; the test is skipped without it, so CI doesn't depend on the installed zstd.
func TestZstd(t *testing.T) {
	bin := os.Getenv("COVERZSTD")
	if bin == "" {
		t.Skip("COVERZSTD not set")
	}
	v, err := exec.Command(bin, "-V").Output()
	if err != nil {
		t.Fatalf("COVERZSTD=%s: %v", bin, err)
	}
	if !bytes.Contains(v, []byte(" v1.5.")) {
		t.Skipf("want zstd v1.5.x, have %q", v)
	}
	type tcase struct {
		p    Params
		size int
	}
	type set struct {
		name    string
		samples [][]byte
		cases   []tcase
		optSize int
	}
	sets := []set{{name: "records", samples: records(800), optSize: 8 << 10}}
	for _, tc := range recordCases {
		sets[0].cases = append(sets[0].cases, tcase{tc.p, tc.size})
	}
	if !testing.Short() {
		for _, fn := range filepath.SplitList(os.Getenv("COVERDATA")) {
			samples, err := loadSamples(fn)
			if errors.Is(err, fs.ErrNotExist) {
				t.Log("skipped:", err)
				continue
			}
			if err != nil {
				t.Fatal(err)
			}
			sets = append(sets, set{filepath.Base(fn), samples, []tcase{
				{Params{K: 1024, D: 8}, 110 << 10},
				{Params{K: 200, D: 6, F: 16}, 128 << 10},
				{Params{K: 50, D: 8, Accel: 4}, 64 << 10},
				{Params{K: 1998, D: 6, F: 22, Accel: 2}, 16 << 10},
			}, 110 << 10})
		}
	}
	for _, s := range sets {
		t.Run(s.name, func(t *testing.T) {
			list := zstdList(t, s.samples)
			for _, tc := range s.cases {
				p := tc.p.withDefaults()
				dict, _ := zstdTrain(t, bin, list, tc.size, fmt.Sprintf("k=%d,d=%d,f=%d,accel=%d", p.K, p.D, p.F, p.Accel))
				mine, err := FastCover(s.samples, tc.size, p)
				if err != nil {
					t.Fatal(err)
				}
				sameContent(t, fmt.Sprintf("%+v size %d", p, tc.size), mine, dict, tc.size)
			}
			// zstd's optimizer reports its choice, which must give its content from the first 75%.
			dict, out := zstdTrain(t, bin, list, s.optSize, "steps=4")
			p := Params{F: 20, Accel: 1}
			for _, l := range strings.FieldsFunc(out, func(r rune) bool { return r == '\n' || r == '\r' }) {
				if v, ok := strings.CutPrefix(l, "k="); ok {
					p.K, _ = strconv.Atoi(v)
				}
				if v, ok := strings.CutPrefix(l, "d="); ok {
					p.D, _ = strconv.Atoi(v)
				}
			}
			if !slices.Contains([]int{50, 537, 1024, 1511, 1998}, p.K) || (p.D != 6 && p.D != 8) {
				t.Fatalf("zstd chose %+v:\n%s", p, out)
			}
			mine, err := FastCover(s.samples[:len(s.samples)*3/4], s.optSize, p)
			if err != nil {
				t.Fatal(err)
			}
			sameContent(t, fmt.Sprintf("optimizer's %+v size %d", p, s.optSize), mine, dict, s.optSize)
		})
	}
}
