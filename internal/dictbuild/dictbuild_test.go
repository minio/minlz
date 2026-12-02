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

package dictbuild

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/minio/minlz"
	"github.com/minio/minlz/internal/reference"
)

// testRecords returns n JSON records of seed, with words of a small vocabulary between their fields.
func testRecords(seed uint64, n int) [][]byte {
	rng := rand.New(rand.NewPCG(seed, 1))
	words := strings.Fields("alpha bravo charlie delta echo foxtrot golf hotel india juliet kilo lima mike november oscar papa")
	w := func() string { return words[rng.IntN(len(words))] }
	recs := make([][]byte, n)
	for i := range recs {
		recs[i] = fmt.Appendf(nil, `{"id":%d,"user":"%s_%s","kind":"%s","tags":["%s","%s"],"score":%d,"active":%t,"key":"%x"}`,
			rng.IntN(1e6), w(), w(), w(), w(), w(), rng.IntN(1000), rng.IntN(2) == 0, rng.Uint32())
	}
	return recs
}

// testPlanted returns n blocks with phrase i of phrases in reps[i] of them, spread evenly.
// Each copy follows 1-8 random bytes, and the block ends with copies of byte(i) up to 300 bytes.
// The copies of block i have byte(i) before and after them, so no match of a copy extends past it,
// and nothing else of a block matches another.
func testPlanted(seed uint64, n int, phrases [][]byte, reps []int) [][]byte {
	rng := rand.New(rand.NewPCG(seed, 2))
	blocks := make([][]byte, n)
	for i := range blocks {
		var b []byte
		for p, ph := range phrases {
			b = binary.LittleEndian.AppendUint64(b, rng.Uint64())[:len(b)+1+rng.IntN(8)]
			if (i+1)*reps[p]/n > i*reps[p]/n {
				b = append(append(append(b, byte(i)), ph...), byte(i))
			}
		}
		for len(b) < 300 {
			b = append(b, byte(i))
		}
		blocks[i] = b
	}
	return blocks
}

// testEntries returns the entries of the phrase book of the dictionary d, or nil without one.
func testEntries(t *testing.T, d *minlz.Dict) [][]byte {
	ents, _ := testParts(t, d)
	return ents
}

// testParts returns the entries of the phrase book of the dictionary d, or nil without one, and its content.
func testParts(t *testing.T, d *minlz.Dict) (ents [][]byte, content []byte) {
	t.Helper()
	b := d.Bytes()
	if b[8] != 0 && b[8] != 4 {
		t.Fatalf("flags %#x", b[8])
	}
	b = b[9:]
	if d.Bytes()[8] == 4 {
		n, k := binary.Uvarint(b)
		book, err := minlz.Decode(nil, b[k:k+int(n)])
		if err != nil {
			t.Fatal(err)
		}
		b = b[k+int(n):]
		count := int(binary.LittleEndian.Uint16(book))
		ents = make([][]byte, count)
		data := book[2+count:]
		for i, l := range book[2 : 2+count] {
			ents[i], data = data[:l], data[l:]
		}
	}
	content, err := minlz.Decode(nil, b)
	if err != nil {
		t.Fatal(err)
	}
	return ents, content
}

// testBlockTypes returns the number of blocks of each type of blocks encoded at level with d.
func testBlockTypes(t *testing.T, d *minlz.Dict, blocks [][]byte, level int) (types [6]int) {
	t.Helper()
	for _, src := range blocks {
		blk, err := d.Encode(nil, src, level)
		if err != nil {
			t.Fatal(err)
		}
		v, _ := binary.Uvarint(blk[1:])
		types[v>>24]++
	}
	return types
}

func TestCandidates(t *testing.T) {
	phrases := [][]byte{
		[]byte("a phrase in many blocks"),
		[]byte("The quick brown fox jumps over a lazy dog, then packs my box with five dozen liquor jugs and quietly"),
		[]byte("a phrase in some blocks"),
		[]byte("a phrase in one block"),
	}
	if len(phrases[1]) != 100 {
		t.Fatal(len(phrases[1]))
	}
	train := testPlanted(1, 100, phrases, []int{100, 50, 10, 1})
	b, err := New(train, nil, Options{Entries: maxEntries, Workers: 4})
	if err != nil {
		t.Fatal(err)
	}
	cands, err := b.collect(minlz.LevelSmallest)
	if err != nil {
		t.Fatal(err)
	}
	// The phrase of 100 bytes is cut in pieces from its start and from its end, which are seen as often.
	// The phrase in some blocks is seen less often, also as the joints of matches of its start and end.
	long := phrases[1]
	pieces := [][]byte{long[:36], long[:64], long[36:], long[64:]}
	slices.SortFunc(pieces, bytes.Compare)
	want := append([][]byte{phrases[0]}, pieces...)
	if len(cands) < len(want) || !slices.EqualFunc(cands[:len(want)], want, bytes.Equal) || !slices.ContainsFunc(cands, func(c []byte) bool {
		return bytes.Equal(c, phrases[2])
	}) {
		t.Fatalf("candidates start %q, want %q, and then %q", cands[:min(len(cands), len(want)+4)], want, phrases[2])
	}
	for _, c := range cands {
		if len(c) < minEntry || len(c) > maxEntry || bytes.Contains(c, phrases[3]) {
			t.Errorf("candidate %q", c)
		}
	}
	// Records: each candidate occurs at least twice in the training data, and the joints of the fields are in candidates.
	recs := testRecords(1, 400)
	b, err = New(recs, nil, Options{Entries: maxEntries, Workers: 4})
	if err != nil {
		t.Fatal(err)
	}
	if cands, err = b.collect(minlz.LevelSmallest); err != nil {
		t.Fatal(err)
	}
	all := bytes.Join(recs, nil)
	for _, c := range cands {
		if bytes.Count(all, c) < 2 {
			t.Errorf("candidate %q occurs %d times", c, bytes.Count(all, c))
		}
	}
	for _, j := range []string{`","kind":"`, `"],"score":`, `,"active":true,"key":"`} {
		if !slices.ContainsFunc(cands, func(c []byte) bool { return bytes.Contains(c, []byte(j)) }) {
			t.Errorf("no candidate contains %q", j)
		}
	}
	// The candidates of each effort, for all levels: Balanced, and with effort 2 and 3 also Smallest.
	for effort, levels := range map[int][]int{1: {minlz.LevelBalanced}, 2: {minlz.LevelBalanced, minlz.LevelSmallest}, 3: {minlz.LevelBalanced, minlz.LevelSmallest}} {
		b, err := New(recs, nil, Options{Entries: maxEntries, Effort: effort, Workers: 4})
		if err != nil {
			t.Fatal(err)
		}
		got, err := b.candidates()
		if err != nil {
			t.Fatal(err)
		}
		want, err := b.collect(levels...)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) == 0 || !slices.EqualFunc(got, want, bytes.Equal) {
			t.Errorf("effort %d: %d candidates, want %d of levels %v", effort, len(got), len(want), levels)
		}
	}
}

func TestRefine(t *testing.T) {
	used := [][]byte{[]byte("an entry the blocks use"), []byte("another entry that they use")}
	junk := [][]byte{[]byte("an entry the blocks don't use"), []byte("nor this one")}
	train := testPlanted(2, 60, used, []int{60, 20})
	for _, level := range []int{minlz.LevelFastest, minlz.LevelBalanced, minlz.LevelSmallest, minlz.LevelUltra} {
		b, err := New(train, nil, Options{Entries: maxEntries, Effort: 3, Workers: 2})
		if err != nil {
			t.Fatal(err)
		}
		ents, uses, err := b.refine(nil, [][]byte{junk[0], used[1], junk[1], used[0]}, level)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.EqualFunc(ents, used, bytes.Equal) || uses[1] == 0 || uses[0] <= uses[1] {
			t.Errorf("level %d: entries %q, uses %v", level, ents, uses)
		}
	}
}

func TestByShare(t *testing.T) {
	for _, tc := range []struct {
		uses  []int64
		share int
		want  []int
	}{
		{[]int64{100, 50, 9, 1, 0}, 100000, []int{0, 1}},       // 10% of 160 is 16.
		{[]int64{100, 50, 9, 1, 0}, 56250, []int{0, 1, 2}},     // 9 is exactly 5.625% of 160.
		{[]int64{100, 50, 9, 1, 0}, 56251, []int{0, 1}},        // and 9 is less than 5.6251%.
		{[]int64{100, 50, 9, 1, 0}, 1, []int{0, 1, 2, 3}},      // Unused entries have less than any share.
		{[]int64{0, 5, 0, 5}, 500000, []int{1, 3}},             // Order is kept.
		{[]int64{0, 0}, 1000, nil},                             // No uses at all.
		{[]int64{3, 2, 1}, 1000000, nil},                       // Each has less than all uses.
		{[]int64{0, 7, 0}, 1000000, []int{1}},                  // One has all.
		{[]int64{1 << 40, 1}, 1, []int{0}},                     // No overflow: 1 is less than a millionth.
		{[]int64{1 << 40, 1 << 21}, 1, []int{0, 1}},            // and 1<<21 more.
		{[]int64{999999, 1}, 1, []int{0, 1}},                   // 1 is exactly a millionth.
		{[]int64{999999, 1}, 2, []int{0}},                      // and less than two.
		{[]int64{1000, 1000, 1000, 1}, 333000, []int{0, 1, 2}}, // 1000 of 3001 is more than 33.3%.
	} {
		if got := byShare(tc.uses, tc.share); !slices.Equal(got, tc.want) {
			t.Errorf("byShare(%v, %d) = %v, want %v", tc.uses, tc.share, got, tc.want)
		}
	}
}

func TestBySize(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 3))
	ents, uses := make([][]byte, 200), make([]int64, 200)
	for i := range ents {
		ents[i] = make([]byte, minEntry+rng.IntN(maxEntry-minEntry+1))
		for j := range ents[i] {
			ents[i][j] = byte(rng.Uint32())
		}
		uses[i] = int64(1 + rng.IntN(50))
	}
	// The order of value: uses per byte, with a length byte for each entry, then uses, then bytes.
	order := make([]int, len(ents))
	for i := range order {
		order[i] = i
	}
	slices.SortFunc(order, func(x, y int) int {
		vx, vy := float64(uses[x])/float64(len(ents[x])+1), float64(uses[y])/float64(len(ents[y])+1)
		return cmp.Or(cmp.Compare(vy, vx), cmp.Compare(uses[y], uses[x]), bytes.Compare(ents[x], ents[y]))
	})
	first := func(n int) []int { return slices.Sorted(slices.Values(order[:n])) }
	// raw is the size of the uncompressed phrase book, which grows with each entry.
	raw := func(ents [][]byte) int { return len(phraseBook(ents)) }
	for _, limit := range []int{0, 2, 70, 1000, 5000, 1 << 20} {
		keep := bySize(ents, uses, limit, raw)
		n := len(keep)
		// The most valuable entries, the most that fit.
		if !slices.Equal(keep, first(n)) || n > 0 && raw(pick(ents, keep)) > limit || n < len(ents) && raw(pick(ents, first(n+1))) <= limit {
			t.Fatalf("limit %d: kept %d entries, %v", limit, n, keep)
		}
		if limit == 1<<20 && n != len(ents) || limit == 1000 && n == 0 {
			t.Fatalf("limit %d: kept %d of %d", limit, n, len(ents))
		}
	}
}

func TestLayout(t *testing.T) {
	for i, want := range map[int]int{0: 1, 1: 3, 2: 3, 3: 7, 6: 7, 7: 15, 32766: 32767, 32767: 65535, 65534: 65535} {
		if got := classEnd(i, true); got != want {
			t.Errorf("SIMD class of %d ends at %d, want %d", i, got, want)
		}
	}
	for i, want := range map[int]int{0: 64, 63: 64, 64: 256, 255: 256, 256: 1 << 14, 16383: 1 << 14, 16384: maxEntries, 65534: maxEntries} {
		if got := classEnd(i, false); got != want {
			t.Errorf("MinLZ class of %d ends at %d, want %d", i, got, want)
		}
	}
	rng := rand.New(rand.NewPCG(4, 4))
	ents := make([][]byte, 300)
	for i := range ents {
		ents[i] = fmt.Appendf(nil, "%x", rng.Uint32())
	}
	for _, level := range []int{minlz.LevelSmallest, minlz.LevelSmallestSIMD} {
		out := layout(ents, level)
		for lo := 0; lo < len(out); {
			hi := min(classEnd(lo, level == minlz.LevelSmallestSIMD), len(out))
			want := slices.Clone(ents[lo:hi])
			slices.SortFunc(want, bytes.Compare)
			if !slices.EqualFunc(out[lo:hi], want, bytes.Equal) {
				t.Fatalf("level %d: entries %d-%d", level, lo, hi)
			}
			lo = hi
		}
	}
}

func TestUsesEntries(t *testing.T) {
	for _, level := range []int{minlz.LevelUncompressed, minlz.LevelSuperFast, minlz.LevelFastest, minlz.LevelBalanced, minlz.LevelSmallest, minlz.LevelUltra,
		minlz.LevelSuperFastSIMD, minlz.LevelFastestSIMD, minlz.LevelBalancedSIMD, minlz.LevelSmallestSIMD, minlz.LevelUltraSIMD} {
		got, err := usesEntries(level)
		if err != nil {
			t.Fatal(err)
		}
		// The MinLZ levels from Fastest up write blocks of type 5. No level writes type 4 yet.
		want := level >= minlz.LevelFastest && level <= minlz.LevelSmallest || level == minlz.LevelUltra
		if got != want {
			t.Errorf("level %d: uses entries %v, want %v", level, got, want)
		}
	}
}

// testBuild returns a Builder of the first 3/4 of samples, which holds out the rest, and contents for its levels.
func testBuild(t *testing.T, samples [][]byte, o Options) (*Builder, [][]byte) {
	t.Helper()
	n := len(samples) * 3 / 4
	b, err := New(samples[:n], samples[n:], o)
	if err != nil {
		t.Fatal(err)
	}
	return b, samples[n:]
}

// TestBuild builds dictionaries of records at every level, and checks that they round-trip with both decoders,
// that the levels that take entries get a phrase book and write blocks of type 5, and that the phrase book gains.
// Dictionaries of content alone are stored smaller than minlz.NewDict stores them.
func TestBuild(t *testing.T) {
	recs := testRecords(5, 1200)
	content := bytes.Join(recs[:40], nil)
	canonical, err := minlz.NewDict(content, -1)
	if err != nil {
		t.Fatal(err)
	}
	b, test := testBuild(t, recs, Options{Entries: maxEntries, Workers: 4})
	levels := []int{minlz.LevelSuperFast, minlz.LevelFastest, minlz.LevelBalanced, minlz.LevelSmallest, minlz.LevelUltra,
		minlz.LevelSuperFastSIMD, minlz.LevelFastestSIMD, minlz.LevelBalancedSIMD, minlz.LevelSmallestSIMD, minlz.LevelUltraSIMD}
	for _, level := range levels {
		r, err := b.Build(content, level)
		if err != nil {
			t.Fatal(err)
		}
		uses, _ := usesEntries(level)
		ents, stored := testParts(t, r.Dict)
		rd, err := reference.ParseDict(r.Dict.Bytes())
		if err != nil {
			t.Fatal(err)
		}
		var size int64
		for _, src := range test {
			blk, err := r.Dict.Encode(nil, src, level)
			if err != nil {
				t.Fatal(err)
			}
			size += int64(len(blk))
			for _, dec := range []func([]byte) ([]byte, error){
				func(b []byte) ([]byte, error) { return r.Dict.Decode(nil, b) },
				func(b []byte) ([]byte, error) { return reference.DecodeBlockDict(rd, b) },
			} {
				if got, err := dec(blk); err != nil || !bytes.Equal(got, src) {
					t.Fatalf("level %d: %v", level, err)
				}
			}
		}
		types := testBlockTypes(t, r.Dict, test, level)
		t.Logf("level %d: %d candidates, %d entries in %d bytes, content in %d; held out %d, content %d, dictionary %d bytes; block types %v",
			level, r.Candidates, r.Entries, r.BookSize, r.ContentSize, r.Without, r.Content, r.Size, types)
		switch {
		case size != r.Size || r.Content >= r.Without:
			t.Errorf("level %d: sizes %d, %d, %d, encoded %d", level, r.Without, r.Content, r.Size, size)
		case !bytes.Equal(stored, content) || len(r.Dict.Bytes()) != 9+r.ContentSize+r.BookSize || r.ContentSize >= len(content):
			t.Errorf("level %d: content of %d bytes in %d, book in %d, dictionary of %d", level, len(content), r.ContentSize, r.BookSize, len(r.Dict.Bytes()))
		case !uses && (ents != nil || r.Entries != 0 || r.BookSize != 0):
			t.Errorf("level %d: %d entries", level, len(ents))
		case !uses && (len(r.Dict.Bytes()) >= len(canonical.Bytes()) || r.Dict.ID() == canonical.ID()):
			t.Errorf("level %d: %d bytes, as minlz.NewDict %d", level, len(r.Dict.Bytes()), len(canonical.Bytes()))
		case uses && (len(ents) != r.Entries || r.Entries == 0 || types[5] == 0 || r.Size >= r.Content):
			t.Errorf("level %d: %d entries, %d in the phrase book, types %v, size %d with content %d", level, r.Entries, len(ents), types, r.Size, r.Content)
		}
	}
}

// TestBuildTrim checks the options that trim the phrase book: the entries that MinShare and MaxSize keep,
// and the most entries.
func TestBuildTrim(t *testing.T) {
	recs := testRecords(6, 1200)
	content := bytes.Join(recs[:20], nil)
	const level = minlz.LevelSmallest
	b, test := testBuild(t, recs, Options{Entries: maxEntries, Workers: 4})
	cands, err := b.candidates()
	if err != nil {
		t.Fatal(err)
	}
	refined, uses, err := b.refine(content, cands, level)
	if err != nil {
		t.Fatal(err)
	}
	if len(refined) < 100 {
		t.Fatalf("%d entries refined", len(refined))
	}
	def, err := b.Build(content, level)
	if err != nil {
		t.Fatal(err)
	}
	// The default keeps the entries used at least 1, 2 or 4 times.
	if n := testEntries(t, def.Dict); !slices.ContainsFunc([]int64{1, 2, 4}, func(u int64) bool {
		k := 0
		for k < len(uses) && uses[k] >= u {
			k++
		}
		return k == len(n)
	}) {
		t.Errorf("default kept %d of %d entries", len(n), len(refined))
	}

	share := 2000
	held, _, err := b.uses(test, level, content, refined)
	if err != nil {
		t.Fatal(err)
	}
	want := pick(refined, byShare(held, share))
	b, _ = testBuild(t, recs, Options{Entries: maxEntries, MinShare: share, Workers: 2})
	r, err := b.Build(content, level)
	if err != nil {
		t.Fatal(err)
	}
	if got := testEntries(t, r.Dict); len(want) == len(refined) || !slices.EqualFunc(got, layout(want, level), bytes.Equal) {
		t.Errorf("share %d: kept %d of %d entries, want %d", share, len(got), len(refined), len(want))
	}

	for _, limit := range []int{100, 1000, r.BookSize - 1} {
		b, _ = testBuild(t, recs, Options{Entries: maxEntries, MaxSize: limit, Workers: 2})
		r, err := b.Build(content, level)
		if err != nil {
			t.Fatal(err)
		}
		got := testEntries(t, r.Dict)
		if r.BookSize > limit || len(got) == 0 || len(section(got, smallest)) != r.BookSize {
			t.Errorf("size %d: %d entries in %d bytes", limit, len(got), r.BookSize)
		}
	}

	b, _ = testBuild(t, recs, Options{Entries: 50, MinShare: 1, Workers: 2})
	if r, err = b.Build(content, level); err != nil {
		t.Fatal(err)
	}
	if got := testEntries(t, r.Dict); len(got) == 0 || len(got) > 50 {
		t.Errorf("50 entries: %d", len(got))
	}
	b, _ = testBuild(t, recs, Options{Workers: 2})
	if r, err = b.Build(content, level); err != nil || r.Entries != 0 || testEntries(t, r.Dict) != nil || r.Candidates != 0 {
		t.Errorf("no entries: %+v, %v", r, err)
	}
}

// TestBuildDeterministic checks that any number of workers builds the same dictionary.
func TestBuildDeterministic(t *testing.T) {
	recs := testRecords(7, 800)
	content := bytes.Join(recs[:20], nil)
	var first []byte
	for _, workers := range []int{1, 4} {
		b, _ := testBuild(t, recs, Options{Entries: maxEntries, Workers: workers})
		r, err := b.Build(content, minlz.LevelBalanced)
		if err != nil {
			t.Fatal(err)
		}
		if r.Entries == 0 {
			t.Fatal("no entries")
		}
		if first == nil {
			first = r.Dict.Bytes()
		} else if !bytes.Equal(r.Dict.Bytes(), first) {
			t.Errorf("%d workers build another dictionary", workers)
		}
	}
}

func TestNewErrors(t *testing.T) {
	train := [][]byte{[]byte("a training block")}
	for _, o := range []Options{{Entries: -1}, {Entries: maxEntries + 1}, {MinShare: -1}, {MinShare: 1e6 + 1}, {MaxSize: -1}, {Effort: -1}, {Effort: 4}} {
		if _, err := New(train, nil, o); err == nil {
			t.Errorf("%+v: no error", o)
		}
	}
	if _, err := New(nil, train, Options{}); err == nil {
		t.Error("no training blocks: no error")
	}
}

// TestBuildDefaultTrim checks the default trimming at a fast level and at Smallest: the fewest entries, of none and
// those used at least 4, 2 and 1 times in training, whose held-out size is within the tolerance of the level of the least.
func TestBuildDefaultTrim(t *testing.T) {
	recs := testRecords(8, 1200)
	content := bytes.Join(recs[:20], nil)
	for _, level := range []int{minlz.LevelBalanced, minlz.LevelSmallest} {
		b, test := testBuild(t, recs, Options{Entries: maxEntries, Workers: 4})
		cands, err := b.candidates()
		if err != nil {
			t.Fatal(err)
		}
		refined, uses, err := b.refine(content, cands, level)
		if err != nil {
			t.Fatal(err)
		}
		var ks []int
		var sizes []int64
		for _, u := range []int64{1 << 62, 4, 2, 1} {
			k := 0
			for k < len(uses) && uses[k] >= u {
				k++
			}
			// None is the content alone, without a phrase book.
			d, err := minlz.NewDict(content, -1)
			if k > 0 {
				d, err = temp(content, layout(refined[:k], level))
			}
			if err != nil {
				t.Fatal(err)
			}
			size, err := b.encode(test, level, d, nil)
			if err != nil {
				t.Fatal(err)
			}
			ks, sizes = append(ks, k), append(sizes, size)
		}
		want, least := -1, slices.Min(sizes)
		for i, s := range sizes {
			if want < 0 && float64(s) <= float64(least)*(1+float64(tolerance(level))/1000) {
				want = ks[i]
			}
		}
		r, err := b.Build(content, level)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("level %d: prefixes %v, sizes %v: %d entries", level, ks, sizes, r.Entries)
		if r.Entries != want || want == 0 {
			t.Errorf("level %d: %d entries, want %d of prefixes %v with sizes %v", level, r.Entries, want, ks, sizes)
		}
	}
	if tolerance(minlz.LevelFastest) == 0 || tolerance(minlz.LevelBalancedSIMD|minlz.LevelSIMDDelta) == 0 || tolerance(minlz.LevelUltra) != 0 {
		t.Error("tolerances")
	}
}
