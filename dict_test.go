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
	"math/rand"
	"os"
	"runtime/debug"
	"slices"
	"sync"
	"testing"

	"github.com/minio/minlz/internal/pivco"
	"github.com/minio/minlz/internal/race"
	"github.com/zeebo/xxh3"
)

// testDictBytes returns a serialized dictionary with flags and the parts after them, with its ID.
func testDictBytes(flags byte, parts ...[]byte) []byte {
	b := append(make([]byte, dictIDSize), flags)
	for _, p := range parts {
		b = append(b, p...)
	}
	binary.LittleEndian.PutUint64(b, xxh3.Hash(b[dictIDSize:]))
	return b
}

// testSection returns b as a dictionary section: its size, then b.
func testSection(b []byte) []byte {
	return append(binary.AppendUvarint(nil, uint64(len(b))), b...)
}

// testPhraseBook returns the decoded form of a phrase book with entries.
func testPhraseBook(entries ...string) []byte {
	b := binary.LittleEndian.AppendUint16(nil, uint16(len(entries)))
	for _, e := range entries {
		b = append(b, byte(len(e)))
	}
	for _, e := range entries {
		b = append(b, e...)
	}
	return b
}

func TestNewDict(t *testing.T) {
	content := []byte("a dictionary of content alone")
	d, err := NewDict(content, -1)
	if err != nil {
		t.Fatal(err)
	}
	want := testDictBytes(0, []byte{0, 0}, content)
	if !bytes.Equal(d.Bytes(), want) {
		t.Fatalf("got %x, want %x", d.Bytes(), want)
	}
	// The ID of content alone must never change: other implementations make the same dictionary.
	if got, want := d.ID(), uint64(0x36807aae2472a609); got != want {
		t.Errorf("ID %016x, want %016x", got, want)
	}
	if !bytes.Equal(d.content, content) || d.repeat != 1 || d.phrases != nil || d.tables != nil {
		t.Errorf("content %q, repeat %d", d.content, d.repeat)
	}
	content[0] = 'b'
	if d.content[0] != 'a' {
		t.Error("content not copied")
	}

	d, err = NewDict(content, 2)
	if err != nil {
		t.Fatal(err)
	}
	if want := testDictBytes(dictFlagRepeat, []byte{2, 0, 0}, content); !bytes.Equal(d.Bytes(), want) {
		t.Fatalf("got %x, want %x", d.Bytes(), want)
	}
	if d.repeat != len(content)-2 {
		t.Errorf("repeat offset %d, want %d", d.repeat, len(content)-2)
	}

	d, err = NewDict(nil, -1)
	if err != nil {
		t.Fatal(err)
	}
	if want := testDictBytes(0, []byte{0}); !bytes.Equal(d.Bytes(), want) || len(d.Bytes()) != 10 {
		t.Fatalf("got %x, want %x", d.Bytes(), want)
	}

	for _, tc := range []struct {
		content []byte
		repeat  int
		err     error
	}{
		{nil, 0, errDictRepeat},
		{content, len(content), errDictRepeat},
		{make([]byte, MaxDictContentSize+1), -1, ErrTooLarge},
	} {
		if _, err := NewDict(tc.content, tc.repeat); err != tc.err {
			t.Errorf("content %d, repeat %d: got %v, want %v", len(tc.content), tc.repeat, err, tc.err)
		}
	}
	if _, err := NewDict(make([]byte, MaxDictContentSize), MaxDictContentSize-1); err != nil {
		t.Error(err)
	}
}

func TestParseDict(t *testing.T) {
	content := bytes.Repeat([]byte("dictionary content "), 100)
	compressed, err := Encode(nil, content, LevelBalanced)
	if err != nil {
		t.Fatal(err)
	}
	simd, err := Encode(nil, content, LevelBalancedSIMD)
	if err != nil {
		t.Fatal(err)
	}
	book := testPhraseBook("first", "", "second entry", string(bytes.Repeat([]byte{'x'}, dictMaxEntry)))
	stored := encodeUncompressed(nil, content)

	for _, c := range [][]byte{compressed, simd, stored} {
		b := testDictBytes(dictFlagRepeat|dictFlagPhrases, []byte{5}, testSection(encodeUncompressed(nil, book)), c)
		d, err := ParseDict(b)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(d.content, content) || cap(d.content) < len(content)+dictPad {
			t.Fatal("content mismatch")
		}
		if d.repeat != len(content)-5 || d.ID() != binary.LittleEndian.Uint64(b) || !bytes.Equal(d.Bytes(), b) {
			t.Fatalf("repeat %d, ID %x", d.repeat, d.ID())
		}
		p := d.phrases
		if p == nil || p.count != 4 || cap(p.buf) < len(p.buf)+dictPad {
			t.Fatal("phrase book missing")
		}
		for i, want := range []string{"first", "", "second entry", string(bytes.Repeat([]byte{'x'}, dictMaxEntry)), "", ""} {
			e := p.dir[i]
			if got := string(p.buf[e&(1<<24-1) : e&(1<<24-1)+e>>24]); got != want {
				t.Errorf("entry %d: got %q, want %q", i, got, want)
			}
		}
		if p.dir[65535] != 0 {
			t.Error("entry 65535 has bytes")
		}
	}

	d, err := ParseDict(testDictBytes(dictFlagPhrases, testSection(encodeUncompressed(nil, testPhraseBook())), []byte{0}))
	if err != nil || d.phrases == nil || d.phrases.count != 0 || len(d.content) != 0 || d.repeat != 1 {
		t.Fatalf("empty phrase book and content: %v", err)
	}
}

func TestParseDictInvalid(t *testing.T) {
	content := encodeUncompressed(nil, []byte("content"))
	book := func(entries ...string) []byte {
		return testSection(encodeUncompressed(nil, testPhraseBook(entries...)))
	}
	valid := testDictBytes(0, content)
	if _, err := ParseDict(valid); err != nil {
		t.Fatal(err)
	}
	compressed, err := Encode(nil, bytes.Repeat([]byte("content "), 64), LevelFastest)
	if err != nil {
		t.Fatal(err)
	}
	dictBlock := append([]byte{0}, binary.AppendUvarint(nil, minLZDictBlockType<<24|7)...)
	dictBlock = append(dictBlock, content[2:]...)
	badID := bytes.Clone(valid)
	badID[0]++

	for _, tc := range []struct {
		name string
		b    []byte
		err  error
	}{
		{"short", valid[:9], ErrCorrupt},
		{"no-content", testDictBytes(0), ErrCorrupt},
		{"id", badID, ErrCorrupt},
		{"reserved-flag", testDictBytes(1<<3, content), ErrUnsupported},
		{"repeat-at-end", testDictBytes(dictFlagRepeat, []byte{7}, content), ErrCorrupt},
		{"repeat-empty-content", testDictBytes(dictFlagRepeat, []byte{0, 0}), ErrCorrupt},
		{"repeat-11-bytes", testDictBytes(dictFlagRepeat, bytes.Repeat([]byte{0x80}, 10), []byte{0}, content), ErrCorrupt},
		{"repeat-no-content", testDictBytes(dictFlagRepeat, []byte{0}), ErrCorrupt},
		{"tables-past-end", testDictBytes(dictFlagTables, []byte{100}, content), ErrCorrupt},
		{"phrases-past-end", testDictBytes(dictFlagPhrases, []byte{100}, content), ErrCorrupt},
		{"phrases-no-content", testDictBytes(dictFlagPhrases, book("a")), ErrCorrupt},
		{"snappy-content", testDictBytes(0, []byte{1, 'a'}), ErrCorrupt},
		{"dict-block-content", testDictBytes(0, dictBlock), ErrCorrupt},
		{"content-trailing", testDictBytes(0, append(bytes.Clone(compressed), 0)), ErrCorrupt},
		{"content-too-large", testDictBytes(0, encodeUncompressed(nil, make([]byte, MaxDictContentSize+1))), ErrCorrupt},
		{"entry-too-long", testDictBytes(dictFlagPhrases, book(string(make([]byte, dictMaxEntry+1))), content), ErrCorrupt},
		{"phrases-short", testDictBytes(dictFlagPhrases, testSection([]byte{0, 0, 1}), content), ErrCorrupt},
		{"phrases-count", testDictBytes(dictFlagPhrases, testSection(encodeUncompressed(nil, []byte{3, 0, 1, 1})), content), ErrCorrupt},
		{"phrases-extra", testDictBytes(dictFlagPhrases, testSection(encodeUncompressed(nil, append(testPhraseBook("ab"), 'c'))), content), ErrCorrupt},
		{"phrases-missing", testDictBytes(dictFlagPhrases, testSection(encodeUncompressed(nil, testPhraseBook("ab")[:4])), content), ErrCorrupt},
	} {
		if _, err := ParseDict(tc.b); !errors.Is(err, tc.err) {
			t.Errorf("%s: got %v, want %v", tc.name, err, tc.err)
		}
	}
}

func TestDecodeDictMissing(t *testing.T) {
	for typ := uint64(simdDictBlockType); typ <= minLZPhraseBlockType; typ++ {
		b := append([]byte{0}, binary.AppendUvarint(nil, typ<<24|100)...)
		b = append(b, make([]byte, 10)...)
		if _, err := Decode(nil, b); err != ErrDictMissing {
			t.Errorf("type %d: got %v", typ, err)
		}
		if _, err := DecodedLen(b); err != ErrDictMissing {
			t.Errorf("type %d: DecodedLen got %v", typ, err)
		}
	}
}

// testDictTab is a dictionary table (SPEC_DICT.md 1.3): its mode, and its code or class lengths.
type testDictTab struct {
	mode int
	l    []uint8
}

// lens returns the code lengths of t, a table of stream k. Token tables have the layout of type 4 blocks (2.4).
func (t testDictTab) lens(k int) (lens [256]uint8) {
	switch {
	case t.mode == simdCodeLens:
		copy(lens[:], t.l)
	case k == simdTok:
		for v := range 200 {
			ml, f := v>>2, t.l[18+v&3]
			switch {
			case ml > 33:
				f = t.l[26+v&3]
			case ml > 31:
				f = t.l[22+v&3]
			}
			if g := t.l[simdTok4.class[ml]]; g != 0 && f != 0 {
				lens[v] = g + simdTok4.in[ml] + f
			}
		}
	default:
		lay := &simdLayouts[k]
		if t.mode == simdDeltaLens {
			lay = &simdLayouts[simdDelta]
		}
		for v, c := range lay.class {
			if c != 0xff && t.l[c] != 0 {
				lens[v] = t.l[c] + lay.in[v]
			}
		}
	}
	return lens
}

// testTables returns the tables section after its size, with the tables tabs[k] of stream k.
func testTables(tabs *[simdLits + 1][]testDictTab) []byte {
	var b []byte
	for _, ts := range tabs {
		b = append(b, byte(len(ts)))
	}
	for _, ts := range tabs {
		for _, t := range ts {
			b = append(append(b, byte(t.mode)), simdTestNibbles(t.l)...)
		}
	}
	return b
}

// testFullTables returns as many tables as a dictionary can have, which give every value of their stream a code:
// in turn code and class lengths, for the literals the delta layout first, and other codes for the last two.
func testFullTables() *[simdLits + 1][]testDictTab {
	var tabs [simdLits + 1][]testDictTab
	for k := range tabs {
		for i := range 4 - k/simdLits {
			mode := simdClassLens
			if k == simdLits && i == 0 {
				mode = simdDeltaLens
			}
			cl, _ := simdTestClassLens(k, mode)
			groups := len(cl)
			if k == simdTok {
				cl, _ = simdTestTok4ClassLens()
				groups = 18
			}
			if i >= 2 {
				// Every class or group length plus its longest in-class length stays within 11 bits.
				slices.Reverse(cl[:groups])
			}
			t := testDictTab{mode, cl}
			if (i+k)&1 == 0 && mode != simdDeltaLens {
				lens := t.lens(k)
				vals := 2 * simdCodeBytes[k]
				if k == simdTok {
					vals = 200
				}
				t = testDictTab{simdCodeLens, lens[:vals]}
			}
			tabs[k] = append(tabs[k], t)
		}
	}
	return &tabs
}

// testSIMDDict returns a dictionary of content, with the repeat position rep unless it is negative,
// the tables tabs and a phrase book of entries unless they are nil, and the same for simdTestBuilder.
func testSIMDDict(t testing.TB, content []byte, rep int, tabs *[simdLits + 1][]testDictTab, entries []string) (*Dict, *simdTestDict) {
	var flags byte
	var parts [][]byte
	td := &simdTestDict{content: content, rep: 1, entries: entries}
	if rep >= 0 {
		flags |= dictFlagRepeat
		parts = append(parts, binary.AppendUvarint(nil, uint64(rep)))
		td.rep = len(content) - rep
	}
	if tabs != nil {
		flags |= dictFlagTables
		parts = append(parts, testSection(testTables(tabs)))
		for k, ts := range tabs {
			for _, tab := range ts {
				lens := tab.lens(k)
				pt := new(pivco.Table)
				if err := pt.SetLengths(&lens); err != nil {
					t.Fatal(err)
				}
				td.tabs[k] = append(td.tabs[k], pt)
			}
		}
	}
	if entries != nil {
		flags |= dictFlagPhrases
		parts = append(parts, testSection(encodeUncompressed(nil, testPhraseBook(entries...))))
	}
	d, err := ParseDict(testDictBytes(flags, append(parts, encodeUncompressed(nil, content))...))
	if err != nil {
		t.Fatal(err)
	}
	return d, td
}

// testDictContent returns n bytes from the alphabet of simdTestOps.
func testDictContent(rng *rand.Rand, n int) []byte {
	const alphabet = "aaabbcdef\x00\xff"
	b := make([]byte, n)
	for i := range b {
		b[i] = alphabet[rng.Intn(len(alphabet))]
	}
	return b
}

// testDictDecode decodes block with d into a dst of exactly the content and want, and checks the output and the hash.
func testDictDecode(t testing.TB, d *Dict, block, want []byte) {
	t.Helper()
	cl := len(d.content)
	buf := bytes.Repeat([]byte{0xfe}, cl+len(want)+64)
	orig := bytes.Clone(block)
	got, err := d.Decode(buf[:0:cl+len(want)], block)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(block, orig) {
		t.Fatal("decoding changed the block")
	}
	if !bytes.Equal(got, want) {
		for i := range min(len(got), len(want)) {
			if got[i] != want[i] {
				t.Fatalf("mismatch at %d of %d: got %d, want %d", i, len(want), got[i], want[i])
			}
		}
		t.Fatalf("got %d bytes, want %d", len(got), len(want))
	}
	if &got[0] != &buf[cl] || !bytes.Equal(buf[:cl], d.content) {
		t.Fatal("output does not follow the content in dst")
	}
	for _, v := range buf[cl+len(want):] {
		if v != 0xfe {
			t.Fatal("wrote past dst")
		}
	}
	v, n := binary.Uvarint(block[1:])
	dst := append(bytes.Clone(d.content), make([]byte, len(want))...)
	if h, err := decodeSIMDDict(dst, block[1+n:], d, v>>24 == simdPhraseBlockType, true); err != nil || h != xxh3.Hash(want) {
		t.Fatalf("hash %x, want %x (%v)", h, xxh3.Hash(want), err)
	}
	testDictReference(t, d, block, want)
}

// testDictReference is the hook for the reference decoder of blocks with a dictionary, which this branch doesn't have yet.
// It should check that the reference decodes block with d to want, or rejects it if want is nil.
//
// ORACLE: once internal/reference has ParseDict and DecodeBlockDict, replace the body with:
//
//	rd, err := reference.ParseDict(d.Bytes())
//	if err != nil {
//		t.Fatal("reference dictionary:", err)
//	}
//	got, err := reference.DecodeBlockDict(rd, block)
//	if want == nil {
//		if err == nil {
//			t.Fatal("reference: no error")
//		}
//		return
//	}
//	if err != nil || !bytes.Equal(got, want) {
//		t.Fatal("reference:", err)
//	}
func testDictReference(t testing.TB, d *Dict, block, want []byte) {
	t.Helper()
}

func TestDictTables(t *testing.T) {
	content := []byte("content")
	tabs := testFullTables()
	d, _ := testSIMDDict(t, content, -1, tabs, nil)
	for k, ts := range tabs {
		if d.tabs.n[k] != len(ts) {
			t.Fatalf("stream %d: %d tables, want %d", k, d.tabs.n[k], len(ts))
		}
		for i, tab := range ts {
			if got, want := d.tabs.tab[k][i].lens, tab.lens(k); got != want {
				t.Errorf("stream %d table %d (mode %d): got %v, want %v", k, i, tab.mode, got, want)
			}
		}
	}
	if d, _ := testSIMDDict(t, content, -1, nil, nil); d.tabs != nil {
		t.Error("tables without the flag")
	}
	if d, _ := testSIMDDict(t, content, -1, &[simdLits + 1][]testDictTab{}, nil); d.tabs == nil || d.tabs.n != [simdLits + 1]int{} {
		t.Error("no tables")
	}

	// one returns tables of only table i of testFullTables for stream k, changed by f.
	one := func(k, i int, f func(t *testDictTab)) func() []byte {
		return func() []byte {
			var tabs [simdLits + 1][]testDictTab
			tab := testFullTables()[k][i]
			tab.l = slices.Clone(tab.l)
			f(&tab)
			tabs[k] = []testDictTab{tab}
			return testTables(&tabs)
		}
	}
	// split gives value v of a code lengths table a code, by halving the code of value from.
	split := func(from, v int) func(t *testDictTab) {
		return func(t *testDictTab) {
			t.l[from]++
			t.l[v] = t.l[from]
		}
	}
	lone := func(n uint8) func(t *testDictTab) {
		return func(t *testDictTab) {
			clear(t.l)
			t.l[5] = n
		}
	}
	none := func(t *testDictTab) {}
	for _, tc := range []struct {
		name string
		b    func() []byte
		ok   bool
	}{
		{"empty", func() []byte { return nil }, false},
		{"counts-short", func() []byte { return []byte{0, 0, 0, 0} }, false},
		{"counts", func() []byte { return []byte{0, 0, 0, 0, 0} }, true},
		{"tokens-5", func() []byte {
			tabs := testFullTables()
			tabs[simdTok] = append(tabs[simdTok], tabs[simdTok][0])
			return testTables(tabs)
		}, false},
		{"literals-4", func() []byte {
			tabs := testFullTables()
			tabs[simdLits] = append(tabs[simdLits], tabs[simdLits][0])
			return testTables(tabs)
		}, false},
		{"full", func() []byte { return testTables(testFullTables()) }, true},
		{"trailing", func() []byte { return append(testTables(testFullTables()), 0) }, false},
		{"truncated", func() []byte { b := testTables(testFullTables()); return b[:len(b)-1] }, false},
		{"mode-0", one(simdLL, 0, func(t *testDictTab) { t.mode = simdStored }), false},
		{"mode-1", one(simdLL, 0, func(t *testDictTab) { t.mode = simdCurrent }), false},
		{"mode-4-tokens", one(simdTok, 1, func(t *testDictTab) { t.mode = simdDeltaLens }), false},
		{"mode-4-escapes", one(simdEsc, 1, func(t *testDictTab) { t.mode = simdDeltaLens; t.l = t.l[:9] }), false},
		{"mode-5-literals", one(simdLits, 1, func(t *testDictTab) { t.mode = 5 }), false},
		{"tok-class", one(simdTok, 1, none), true},
		{"tok-class-group", one(simdTok, 1, func(t *testDictTab) { t.l[0]++ }), false},
		{"tok-class-flags", one(simdTok, 1, func(t *testDictTab) { t.l[20]++ }), false},
		{"tok-class-flags-32", one(simdTok, 1, func(t *testDictTab) { t.l[25] = 0 }), false},
		{"tok-class-entry-flag-1", one(simdTok, 1, func(t *testDictTab) { copy(t.l[26:], []uint8{1, 1, 0, 0}) }), false},
		{"tok-class-entry-flag-3", one(simdTok, 1, func(t *testDictTab) { copy(t.l[26:], []uint8{1, 0, 0, 1}) }), false},
		{"tok-class-entry-flags-2", one(simdTok, 1, func(t *testDictTab) { copy(t.l[26:], []uint8{2, 0, 2, 0}) }), false},
		{"tok-class-long", one(simdTok, 1, func(t *testDictTab) {
			// A complete code of 18 groups, where group 10 (in-group lengths 3) has 11 bits, and its flags 2.
			copy(t.l, []uint8{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 14, 14, 15, 15, 15, 15})
		}), false},
		{"tok-code", one(simdTok, 0, none), true},
		{"tok-code-entry-bit-0", one(simdTok, 0, split(136, 137)), false},
		{"tok-code-entry-bit-0-199", one(simdTok, 0, split(198, 199)), false},
		{"tok-code-short", one(simdTok, 0, func(t *testDictTab) { t.l = t.l[:136] }), false},
		{"ll-code-0", one(simdLL, 1, split(1, 0)), false},
		{"offc-code-0", one(simdOffc, 0, split(1, 0)), false},
		{"esc-code", one(simdEsc, 1, none), true},
		{"esc-code-incomplete", one(simdEsc, 1, func(t *testDictTab) { t.l[7] = 0 }), false},
		{"esc-code-12", one(simdEsc, 1, func(t *testDictTab) { t.l[7] = 12 }), false},
		{"esc-code-lone-1", one(simdEsc, 1, lone(1)), true},
		{"esc-code-lone-2", one(simdEsc, 1, lone(2)), false},
		{"esc-class", one(simdEsc, 0, none), true},
		{"ll-class-padding", one(simdLL, 0, func(t *testDictTab) { t.l = append(t.l, 1) }), false},
		{"ll-class-incomplete", one(simdLL, 0, func(t *testDictTab) { t.l[0]++ }), false},
		{"lits-delta", one(simdLits, 0, none), true},
		{"lits-delta-12-bits", one(simdLits, 0, func(t *testDictTab) {
			// Class 7 has in-class length 7.
			copy(t.l, []uint8{1, 2, 3, 4, 5, 6, 7, 8, 8})
		}), false},
	} {
		b := testDictBytes(dictFlagTables, testSection(tc.b()), encodeUncompressed(nil, content))
		if _, err := ParseDict(b); (err == nil) != tc.ok {
			t.Errorf("%s: %v", tc.name, err)
		}
	}
}

func TestDictDecodeSIMD(t *testing.T) { simdTiers(t, testDictDecodeSIMD) }

// testDictDecodeSIMD decodes blocks of type 2 with contents around the limits of the decoder:
// none, below and at 32 bytes, and past the 64 KB of 16 bit offsets.
func testDictDecodeSIMD(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	b := newSIMDTestBuilder(t)
	// Modes 4-7 select dictionary tables, which don't become current: mode 1 takes the table of an earlier chunk.
	modes := []int{simdCodeLens, 4, simdCurrent, 5, simdClassLens, 6, simdCurrent, 7, simdStored}
	litModes := []int{5, simdCodeLens, 6, simdCurrent, 7, simdDeltaLens, simdCurrent, simdClassLens, simdStored}
	n := 0
	for _, size := range []int{0, 1, 31, 32, 1000, 70000} {
		content := testDictContent(rng, size)
		for _, rep := range []int{-1, size / 3} {
			if rep >= size {
				continue
			}
			for _, tabs := range []*[simdLits + 1][]testDictTab{nil, testFullTables()} {
				d, td := testSIMDDict(t, content, rep, tabs, nil)
				for i := range 4 {
					n++
					ops, lits := simdTestOps(rng, 1+rng.Intn(2000), "aaabbcdef\x00\xff", 288, 1<<rng.Intn(18))
					tb := simdTestBlock{ops: ops, lits: lits, limit: rng.Intn(7), chunk: 1 + rng.Intn(700), litBlock: 1 + rng.Intn(9000),
						modes: []int{simdStored, simdCodeLens, simdCurrent, simdClassLens}, litModes: []int{simdStored, simdCodeLens, simdDeltaLens}, dict: td}
					// Every operation outputs a byte, so every chunk outputs at least as many bytes as it has operations.
					for j := range ops {
						if ops[j].ll == 0 {
							ops[j].ml = max(ops[j].ml, 1)
						}
					}
					if i&1 == 1 {
						// The first operation has no literals. Without content, it outputs nothing.
						o := simdTestOp{ml: 1 + rng.Intn(simdMaxLen), off: 1 + rng.Intn(100)}
						if size == 0 {
							o.ml, ops[0].ml, tb.chunk = 0, max(ops[0].ml, 1), max(tb.chunk, 2)
						}
						tb.ops = append([]simdTestOp{o}, ops...)
					}
					// At most 128 chunks, with room for the operations simdTestPad adds.
					tb.chunk = min(max(tb.chunk, len(tb.ops)/100+1), 1024<<tb.limit)
					if tabs != nil {
						tb.modes, tb.litModes = modes[n%len(modes):], litModes[n%len(litModes):]
					}
					if n%3 == 1 {
						tb.delta = rng.Uint64()
					}
					if n%4 >= 2 {
						tb.flat = uint64(n) * 0x9e3779b97f4a7c15
					}
					e, want := simdTestPad(b, &tb)
					t.Run(fmt.Sprint(size, "-", rep, "-", tabs != nil, "-", i), func(t *testing.T) {
						testDictDecode(t, d, e.bytes(), want)
					})
				}
			}
		}
	}
}

func TestDictDecodeSIMDCases(t *testing.T) { simdTiers(t, testDictDecodeSIMDCases) }

func testDictDecodeSIMDCases(t *testing.T) {
	b := newSIMDTestBuilder(t)
	rng := rand.New(rand.NewSource(2))
	content := testDictContent(rng, 300)
	full, ftd := testSIMDDict(t, content, 100, testFullTables(), nil)
	plain, ptd := testSIMDDict(t, content, 100, nil, nil)
	empty, etd := testSIMDDict(t, nil, -1, testFullTables(), nil)
	some, std := testSIMDDict(t, content, 100, &[simdLits + 1][]testDictTab{simdTok: {testFullTables()[simdTok][0]}}, nil)
	lits := testDictContent(rng, 1000)
	long := []simdTestOp{{ll: 40, ml: 288, off: 32}, {ml: 288}, {ml: 288}}
	type tcase struct {
		name string
		d    *Dict
		tb   simdTestBlock
		ok   bool
		// change changes the block parts.
		change func(e *simdTestEnc)
	}
	cases := []tcase{
		// The output is all copies from the content, so the literal section is only R = 0 (SPEC_DICT.md 2.1).
		{name: "no-literals", d: plain, tb: simdTestBlock{ops: []simdTestOp{{ml: 288, off: 300}, {ml: 32, off: 200}}, dict: ptd}, ok: true},
		{name: "repeat-position", d: plain, tb: simdTestBlock{ops: []simdTestOp{{ml: 200}}, dict: ptd}, ok: true},
		{name: "repeat-position-delta", d: plain, tb: simdTestBlock{ops: []simdTestOp{{ll: 50, ml: 20}}, lits: lits, delta: 1, dict: ptd}, ok: true},
		{name: "first-delta", d: plain, tb: simdTestBlock{ops: []simdTestOp{{ll: 100, ml: 20, off: 5}}, lits: lits, delta: 1, dict: ptd}, ok: true},
		{name: "first-delta-flat", d: plain, tb: simdTestBlock{ops: []simdTestOp{{ll: 100, ml: 20, off: 5}}, lits: lits, delta: 1, flat: 1, dict: ptd}, ok: true},
		// Without content, positions start at 0 as in type 1 blocks.
		{name: "empty", d: empty, tb: simdTestBlock{ops: long, lits: lits, delta: 1, dict: etd}, ok: true},
		{name: "empty-flat", d: empty, tb: simdTestBlock{ops: long, lits: lits, delta: 1, flat: 1, dict: etd}, ok: true},
		// An operation that outputs nothing at position 0 stores past it in the kernels, so position 0 no longer holds the 0
		// that the delta references of the next operation read there (SPEC_DICT.md Appendix B).
		{name: "empty-trap", d: empty, tb: simdTestBlock{ops: append([]simdTestOp{{off: 3}}, long...), lits: lits, delta: 1, dict: etd}, ok: true},
		{name: "empty-trap-repeat", d: empty, tb: simdTestBlock{ops: append([]simdTestOp{{}, {off: 40}}, long...), lits: lits, delta: 1, dict: etd}, ok: true},
		{name: "empty-trap-chunks", d: empty, tb: simdTestBlock{ops: append([]simdTestOp{{}, {off: 9}}, long...), lits: lits, delta: 3, chunk: 3, dict: etd}, ok: true},
		{name: "empty-trap-flat", d: empty, tb: simdTestBlock{ops: append([]simdTestOp{{off: 3}}, long...), lits: lits, delta: 1, flat: 1, dict: etd}, ok: true},
		{name: "empty-match-0", d: empty, tb: simdTestBlock{ops: append([]simdTestOp{{ml: 4, off: 3}}, long...), lits: lits, dict: etd}},
		{name: "empty-match-0-later", d: empty, tb: simdTestBlock{ops: append([]simdTestOp{{off: 3}, {ml: 1}}, long...), lits: lits, dict: etd}},
		{name: "empty-match-0-long", d: empty, tb: simdTestBlock{ops: append([]simdTestOp{{ml: 40, off: 3}}, long...), lits: lits, dict: etd}},
		{name: "empty-match-0-flat", d: empty, tb: simdTestBlock{ops: append([]simdTestOp{{ml: 4, off: 3}}, long...), lits: lits, flat: 1, dict: etd}},
		{name: "dict-modes", d: full, tb: simdTestBlock{ops: long, lits: lits, modes: []int{4, 5, 6, 7}, litModes: []int{5, 6, 7}, chunk: 1, dict: ftd}, ok: true},
		// Dictionary tables don't become current: mode 1 then uses the table that chunk 0 set.
		{name: "dict-not-current", d: full, tb: simdTestBlock{ops: long, lits: lits, modes: []int{simdCodeLens, 4, simdCurrent}, chunk: 1, dict: ftd}, ok: true},
		{name: "dict-no-current", d: full, tb: simdTestBlock{ops: long, lits: lits, modes: []int{4}, chunk: 1, dict: ftd},
			change: func(e *simdTestEnc) { e.chunks[1].s[simdTok].mode = simdCurrent }},
		{name: "dict-no-current-lits", d: full, tb: simdTestBlock{ops: long, lits: lits, litModes: []int{5}, litBlock: 10, dict: ftd},
			change: func(e *simdTestEnc) { e.lits[1].mode = simdCurrent }},
		{name: "dict-one-table", d: some, tb: simdTestBlock{ops: long, lits: lits, modes: []int{4}, dict: std}, ok: true},
		{name: "dict-missing-table", d: some, tb: simdTestBlock{ops: long, lits: lits, modes: []int{4}, dict: std},
			change: func(e *simdTestEnc) { e.chunks[0].s[simdTok].mode = 5 }},
		{name: "dict-missing-table-ll", d: some, tb: simdTestBlock{ops: long, lits: lits, modes: []int{4}, dict: std},
			change: func(e *simdTestEnc) { e.chunks[0].s[simdLL].mode = 4 }},
		{name: "dict-no-tables", d: plain, tb: simdTestBlock{ops: long, lits: lits, modes: []int{7}, dict: ftd}},
		{name: "dict-no-tables-lits", d: plain, tb: simdTestBlock{ops: long, lits: lits, litModes: []int{5}, dict: ftd}},
		{name: "offset-bits-mode", d: full, tb: simdTestBlock{ops: long, lits: lits, dict: ftd},
			change: func(e *simdTestEnc) { e.chunks[0].s[4].mode = 4 }},
		// Type 2 blocks keep tokens up to 135, also with a token table that has codes up to 199.
		{name: "token-136", d: full, tb: simdTestBlock{ops: append(long, simdTestOp{ent: 1}), lits: lits, modes: []int{4}, dict: ftd}},
		{name: "token-136-stored", d: full, tb: simdTestBlock{ops: append(long, simdTestOp{ent: 1}), lits: lits, dict: ftd}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e, want := simdTestPad(b, &tc.tb)
			if tc.change != nil {
				tc.change(e)
			}
			block := e.bytes()
			if tc.ok {
				testDictDecode(t, tc.d, block, want)
				return
			}
			testDictReference(t, tc.d, block, nil)
			testDictCorrupt(t, tc.d, block, len(want))
		})
	}
}

// testDictCorrupt checks that decoding block with d into a dst of the content and size bytes fails,
// keeps the content and clears the rest, and writes nothing past dst.
func testDictCorrupt(t testing.TB, d *Dict, block []byte, size int) {
	t.Helper()
	cl := len(d.content)
	buf := bytes.Repeat([]byte{0xfe}, cl+size+64)
	copy(buf, d.content)
	if _, err := d.Decode(buf[:0:cl+size], block); !errors.Is(err, ErrCorrupt) {
		t.Fatal("got", err)
	}
	if !bytes.Equal(buf[:cl], d.content) {
		t.Fatal("content changed")
	}
	for i, v := range buf[cl:] {
		if want := byte(0xfe); i < size && v != 0 && v != want || i >= size && v != want {
			t.Fatalf("byte %d of the output is %d", i, v)
		}
	}
}

// testDictEntries returns n entries of 0 to 64 bytes, with all lengths at the limits of the copies.
func testDictEntries(rng *rand.Rand, n int) []string {
	e := make([]string, n)
	for i := range e {
		l := rng.Intn(dictMaxEntry + 1)
		if i < 10 {
			l = []int{0, 1, 2, 31, 32, 33, 63, 64, 0, 7}[i]
		}
		e[i] = string(testDictContent(rng, l))
	}
	return e
}

// testDictFixOps makes ops valid in a block after content of base bytes, with the first repeat offset rep and entries:
// matches of more than 32 bytes have an offset of 32 or more after clamping, and none starts at position 0.
// Every operation outputs a byte, so every chunk outputs as many bytes as it has operations.
func testDictFixOps(ops []simdTestOp, base, rep int, entries []string) {
	p, last := base, rep
	for i := range ops {
		o := &ops[i]
		p += o.ll
		if o.ent > 0 {
			if o.ent <= len(entries) {
				p += len(entries[o.ent-1])
			}
			if o.ll == 0 && (o.ent > len(entries) || entries[o.ent-1] == "") {
				// Entry 1 has a byte.
				o.ent = 2
				p++
			}
			continue
		}
		if o.off != 0 {
			last = o.off
		}
		if r := min(last, p); r < simdMaxLen {
			o.ml = min(o.ml, simdMaxLen, r*simdMaxLen)
		}
		if o.ll == 0 && p > 0 {
			o.ml = max(o.ml, 1)
		}
		p += o.ml
	}
}

func TestDictDecodeEntries(t *testing.T) { simdTiers(t, testDictDecodeEntries) }

// testDictDecodeEntries decodes blocks of type 4 (SPEC_DICT.md 2.4) with entries of the phrase book,
// numbers past its count, and up to 65534.
func testDictDecodeEntries(t *testing.T) {
	rng := rand.New(rand.NewSource(3))
	b := newSIMDTestBuilder(t)
	entries := testDictEntries(rng, 40)
	modes := []int{simdCodeLens, 4, simdCurrent, 5, simdClassLens, 6, simdCurrent, 7, simdStored}
	litModes := []int{5, simdCodeLens, 6, simdCurrent, 7, simdDeltaLens, simdCurrent, simdClassLens, simdStored}
	n := 0
	for _, size := range []int{0, 1, 40, 5000} {
		content := testDictContent(rng, size)
		for _, tabs := range []*[simdLits + 1][]testDictTab{nil, testFullTables()} {
			d, td := testSIMDDict(t, content, size/2-1, tabs, entries)
			for i := range 6 {
				n++
				ops, lits := simdTestOps(rng, 1+rng.Intn(1500), "aaabbcdef\x00\xff", 288, 1<<rng.Intn(16))
				for j := range ops {
					switch rng.Intn(8) {
					case 0, 1, 2:
						ops[j].ent = 1 + rng.Intn(len(entries))
					case 3:
						ops[j].ent = 1 + rng.Intn(1<<16-1)
					}
				}
				if i&1 == 1 {
					// Without literals first: an entry may start at position 0.
					ops = append([]simdTestOp{{ent: 3}}, ops...)
				}
				testDictFixOps(ops, size, td.rep, entries)
				tb := simdTestBlock{ops: ops, lits: lits, limit: rng.Intn(7), chunk: 1 + rng.Intn(500), litBlock: 1 + rng.Intn(9000),
					modes: []int{simdStored, simdCodeLens, simdCurrent, simdClassLens}, litModes: []int{simdStored, simdCodeLens}, dict: td, typ: simdPhraseBlockType}
				tb.chunk = min(max(tb.chunk, len(tb.ops)/100+1), 1024<<tb.limit)
				if tabs != nil {
					tb.modes, tb.litModes = modes[n%len(modes):], litModes[n%len(litModes):]
				}
				if n%3 == 1 {
					tb.delta = rng.Uint64()
				}
				if n%4 >= 2 {
					tb.flat = uint64(n) * 0x9e3779b97f4a7c15
				}
				e, want := simdTestPad(b, &tb)
				t.Run(fmt.Sprint(size, "-", tabs != nil, "-", i), func(t *testing.T) {
					testDictDecode(t, d, e.bytes(), want)
				})
			}
		}
	}
}

func TestDictDecodeEntriesCases(t *testing.T) { simdTiers(t, testDictDecodeEntriesCases) }

func testDictDecodeEntriesCases(t *testing.T) {
	b := newSIMDTestBuilder(t)
	rng := rand.New(rand.NewSource(4))
	entries := testDictEntries(rng, 300)
	content := testDictContent(rng, 300)
	d, td := testSIMDDict(t, content, 100, testFullTables(), entries)
	empty, etd := testSIMDDict(t, nil, -1, nil, entries)
	none, ntd := testSIMDDict(t, nil, -1, nil, []string{})
	lits := testDictContent(rng, 2000)
	long := []simdTestOp{{ll: 40, ml: 288, off: 32}, {ml: 288}, {ml: 288}}
	// bits has entries of 0-15 raw bits, between offsets of 1-16.
	var bits []simdTestOp
	for n := range 16 {
		bits = append(bits, simdTestOp{ll: 1, ent: 1<<n + n}, simdTestOp{ll: 1, ml: 4, off: 1<<(n+4) + 1<<n - 1})
	}
	type tcase struct {
		name string
		d    *Dict
		tb   simdTestBlock
		ok   bool
		// change changes the block parts, and returns the output if it changes.
		change func(e *simdTestEnc, want []byte) []byte
	}
	recode := func(e *simdTestEnc, k, mode int, table []byte, lens *[256]uint8) {
		var tab pivco.Table
		if err := tab.SetLengths(lens); err != nil {
			t.Fatal(err)
		}
		data, err := b.code(k, e.chunks[0].vals[k], &tab)
		if err != nil {
			t.Fatal(err)
		}
		e.chunks[0].s[k] = simdTestStream{mode: mode, table: table, data: data}
	}
	// tokenCode codes the tokens of chunk 0 with code lengths that also give token v a code.
	tokenCode := func(v int) func(e *simdTestEnc, want []byte) []byte {
		return func(e *simdTestEnc, want []byte) []byte {
			var h [256]uint64
			for _, t := range e.chunks[0].vals[simdTok] {
				h[t]++
			}
			h[v] = 1
			var lens [256]uint8
			pivco.BuildLengths(h[:200], &lens)
			recode(e, simdTok, simdCodeLens, simdTestNibbles(lens[:200]), &lens)
			return want
		}
	}
	setTok := func(i int, v byte) func(e *simdTestEnc, want []byte) []byte {
		return func(e *simdTestEnc, want []byte) []byte { e.chunks[0].s[simdTok].data[i] = v; return want }
	}
	ent := func(e string) int { return slices.Index(entries, e) + 1 }
	full64 := ent(entries[7])
	tail := append(slices.Clone(long), simdTestOp{ll: 5, ent: full64}, simdTestOp{ent: full64}, simdTestOp{ent: full64})
	cases := []tcase{
		{name: "entry-first", d: empty, tb: simdTestBlock{ops: append([]simdTestOp{{ent: 4}}, long...), lits: lits, dict: etd}, ok: true},
		{name: "entry-first-delta", d: empty, tb: simdTestBlock{ops: append([]simdTestOp{{ent: 4}}, long...), lits: lits, delta: 1, dict: etd}, ok: true},
		// An entry of no bytes at position 0 stores 64 bytes past it, so position 0 doesn't hold 0 for the delta references
		// of the next operation (SPEC_DICT.md Appendix B).
		{name: "entry-empty-first-delta", d: empty, tb: simdTestBlock{ops: append([]simdTestOp{{ent: 1}, {ent: 1}}, long...), lits: lits, delta: 1, dict: etd}, ok: true},
		{name: "entry-empty-first-delta-flat", d: empty, tb: simdTestBlock{ops: append([]simdTestOp{{ent: 1}}, long...), lits: lits, delta: 1, flat: 1, dict: etd}, ok: true},
		{name: "entry-empty-first-match", d: empty, tb: simdTestBlock{ops: append([]simdTestOp{{ent: 1}, {ml: 4, off: 2}}, long...), lits: lits, dict: etd}},
		{name: "entry-past-count", d: d, tb: simdTestBlock{ops: append(slices.Clone(long), simdTestOp{ll: 10, ent: 1000}), lits: lits, dict: td}, ok: true},
		{name: "entry-65534", d: d, tb: simdTestBlock{ops: append(slices.Clone(long), simdTestOp{ll: 10, ent: 1<<16 - 1}), lits: lits, dict: td}, ok: true},
		{name: "entry-no-entries", d: none, tb: simdTestBlock{ops: append(slices.Clone(long), simdTestOp{ll: 10, ent: 1}, simdTestOp{ll: 1, ent: 300}), lits: lits, dict: ntd}, ok: true},
		{name: "entry-bits", d: d, tb: simdTestBlock{ops: bits, lits: lits, dict: td}, ok: true},
		{name: "entry-bits-delta-flat", d: d, tb: simdTestBlock{ops: bits, lits: lits, delta: 1, flat: 1, dict: td}, ok: true},
		{name: "entry-bits-short", d: d, tb: simdTestBlock{ops: bits, lits: lits, dict: td},
			change: func(e *simdTestEnc, want []byte) []byte {
				s := &e.chunks[0].s[4]
				s.data = s.data[:len(s.data)-1]
				return want
			}},
		{name: "entry-bits-long", d: d, tb: simdTestBlock{ops: bits, lits: lits, dict: td},
			change: func(e *simdTestEnc, want []byte) []byte {
				s := &e.chunks[0].s[4]
				s.data = append(s.data, 0)
				return want
			}},
		// The repeat offset stays: the repeat after the entry copies from offset 32.
		{name: "entry-keeps-repeat", d: d, tb: simdTestBlock{ops: append(slices.Clone(long), simdTestOp{ent: full64}, simdTestOp{ml: 100}), lits: lits, delta: 1, dict: td}, ok: true},
		{name: "entry-escapes", d: d, tb: simdTestBlock{ops: append(slices.Clone(long), simdTestOp{ll: 200, ent: full64}, simdTestOp{ll: 40, ml: 100}, simdTestOp{ll: 288, ent: 2}), lits: lits, dict: td}, ok: true},
		// The last operations, near the end of the output, copy exactly.
		{name: "entry-tail", d: d, tb: simdTestBlock{ops: tail, dict: td, lits: lits[:45]}, ok: true},
		{name: "entry-tail-past", d: d, tb: simdTestBlock{ops: tail, dict: td, lits: lits[:45]},
			change: func(e *simdTestEnc, want []byte) []byte { e.size -= 10; return want[:len(want)-10] }},
		{name: "entry-tail-short", d: d, tb: simdTestBlock{ops: tail, dict: td, lits: lits[:45]},
			change: func(e *simdTestEnc, want []byte) []byte { e.size += 10; return append(want, make([]byte, 10)...) }},
		{name: "entry-tail-literals-past", d: d, tb: simdTestBlock{ops: append(slices.Clone(tail), simdTestOp{ll: 20}), dict: td, lits: lits[:65]},
			change: func(e *simdTestEnc, want []byte) []byte { e.size -= 10; return want[:len(want)-10] }},
		{name: "entry-tail-match-past", d: d, tb: simdTestBlock{ops: append(slices.Clone(tail), simdTestOp{ml: 20}), dict: td, lits: lits[:45]},
			change: func(e *simdTestEnc, want []byte) []byte { e.size -= 10; return want[:len(want)-10] }},
		{name: "entry-long-match-offset", d: d, tb: simdTestBlock{ops: append(slices.Clone(long), simdTestOp{ll: 1, ent: 4}, simdTestOp{ll: 1, ml: 40, off: 20}), lits: lits, dict: td}},
		{name: "entry-chunk-output", d: d, tb: simdTestBlock{ops: append(slices.Clone(long), simdTestOp{ent: 1}, simdTestOp{ent: 1}, simdTestOp{ent: 1000}), lits: lits, chunk: 3, dict: td}},
		{name: "entry-chunk-output-1", d: d, tb: simdTestBlock{ops: append(slices.Clone(long), simdTestOp{ent: 1}, simdTestOp{ent: 2}, simdTestOp{ent: 1000}), lits: lits, chunk: 3, dict: td}},
		{name: "entry-chunk-output-3", d: d, tb: simdTestBlock{ops: append(slices.Clone(long), simdTestOp{ent: 1}, simdTestOp{ent: 4}, simdTestOp{ent: 1000}), lits: lits, chunk: 3, dict: td}, ok: true},
		{name: "token-198", d: d, tb: simdTestBlock{ops: append(slices.Clone(long), simdTestOp{ll: 1, ent: 1 << 15}), lits: lits, dict: td}, ok: true},
		{name: "token-200", d: d, tb: simdTestBlock{ops: append(slices.Clone(long), simdTestOp{ll: 1, ent: 1 << 15}), lits: lits, dict: td},
			change: setTok(3, 200)},
		{name: "token-entry-bit-0", d: d, tb: simdTestBlock{ops: append(slices.Clone(long), simdTestOp{ent: 1}), lits: lits, dict: td},
			change: setTok(3, 34<<2|1)},
		{name: "own-tokens-code", d: d, tb: simdTestBlock{ops: append(slices.Clone(long), simdTestOp{ent: 1 << 15}), lits: lits, modes: []int{simdCodeLens}, dict: td}, ok: true},
		{name: "own-tokens-class", d: d, tb: simdTestBlock{ops: append(slices.Clone(long), simdTestOp{ent: 1 << 15}), lits: lits, modes: []int{simdClassLens}, dict: td}, ok: true},
		{name: "own-tokens-code-136", d: d, tb: simdTestBlock{ops: long, lits: lits, dict: td}, change: tokenCode(136), ok: true},
		{name: "own-tokens-code-137", d: d, tb: simdTestBlock{ops: long, lits: lits, dict: td}, change: tokenCode(137)},
		{name: "own-tokens-code-199", d: d, tb: simdTestBlock{ops: long, lits: lits, dict: td}, change: tokenCode(199)},
		// Type 1 and 2 token tables are smaller.
		{name: "own-tokens-type-2", d: d, tb: simdTestBlock{ops: long, lits: lits, modes: []int{simdCodeLens}, dict: td},
			change: func(e *simdTestEnc, want []byte) []byte {
				var lens [256]uint8
				for v := range 136 {
					lens[v] = 7 + uint8(v/120)
				}
				recode(e, simdTok, simdCodeLens, simdTestNibbles(lens[:136]), &lens)
				return want
			}},
		{name: "no-entries", d: d, tb: simdTestBlock{ops: long, lits: lits, modes: []int{4, simdClassLens, simdCurrent}, chunk: 1, dict: td}, ok: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tc.tb.typ = simdPhraseBlockType
			e, want := simdTestPad(b, &tc.tb)
			if tc.change != nil {
				want = tc.change(e, want)
			}
			block := e.bytes()
			if tc.ok {
				testDictDecode(t, tc.d, block, want)
				return
			}
			testDictReference(t, tc.d, block, nil)
			testDictCorrupt(t, tc.d, block, len(want))
		})
	}
	// A dictionary without a phrase book has no type 4 blocks.
	plain, _ := testSIMDDict(t, nil, -1, nil, nil)
	e, want := simdTestPad(b, &simdTestBlock{ops: long, lits: lits, typ: simdPhraseBlockType})
	testDictCorrupt(t, plain, e.bytes(), len(want))
}

// TestDictDecodeSIMDHeader checks the header of blocks of type 2: the 64 bytes the block must save,
// with its header varint (SPEC_DICT.md 2.2), and the flags.
func TestDictDecodeSIMDHeader(t *testing.T) {
	b := newSIMDTestBuilder(t)
	content := bytes.Repeat([]byte("0123456789"), 10)
	d, td := testSIMDDict(t, content, -1, nil, nil)
	// Repeats of stored tokens output 31 bytes more than they take, so one of them sets how many the block saves.
	tb := simdTestBlock{ops: []simdTestOp{{ml: 32, off: 100}}, dict: td}
	e, want := b.build(tb)
	for saves := len(want) - len(e.bytes()) + 1; saves != simdMinSaving; saves = len(want) - len(e.bytes()) + 1 {
		if saves < simdMinSaving {
			tb.ops = append(tb.ops, simdTestOp{ml: 32})
		} else {
			tb.ops[len(tb.ops)-1].ml -= min(saves-simdMinSaving, 31)
		}
		e, want = b.build(tb)
	}
	block := e.bytes()
	testDictDecode(t, d, block, want)
	if got, err := d.Decode(nil, block); err != nil || !bytes.Equal(got, want) {
		t.Fatal("nil dst:", err)
	}
	// With a header varint of 5 bytes, the block saves 1 byte less.
	v, n := binary.Uvarint(block[1:])
	hdr := binary.AppendUvarint([]byte{0}, v)
	hdr[len(hdr)-1] |= 0x80
	testDictCorrupt(t, d, append(append(hdr, 0), block[1+n:]...), len(want))
	for _, f := range []byte{1 << 5, 1 << 6, 1 << 7, 7} {
		b := append(bytes.Clone(block[:1+n]), block[1+n]|f)
		testDictCorrupt(t, d, append(b, block[2+n:]...), len(want))
	}
	// Hints are ignored.
	hint := bytes.Clone(block)
	hint[1+n] |= 3 << 3
	testDictDecode(t, d, hint, want)
	testDictCorrupt(t, d, block[:1+n], len(want))
}

// TestDictEncodeSIMD encodes blocks of type 2 at each SIMD level, and decodes them with each decoder.
// The contents are none, short, and larger than the 64 KB that 16 bit table entries hold.
func TestDictEncodeSIMD(t *testing.T) {
	text, err := os.ReadFile("testdata/Mark.Twain-Tom.Sawyer.txt")
	if err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewSource(5))
	// The text in pieces, so matches end.
	var big []byte
	for len(big) < 300<<10 {
		p := rng.Intn(len(text) - 100)
		big = append(big, text[p:p+100+rng.Intn(len(text)-p-100)]...)
		big = append(big, byte(rng.Intn(256)))
	}
	random := make([]byte, 5000)
	rng.Read(random)
	inputs := [][]byte{text[7000:7090], text[7000:9000], text[9000:], random, big[:20<<10], big[:300<<10]}
	contents := [][]byte{nil, text[:100], text[:9000], big[100<<10 : 100<<10+MaxDictContentSize]}
	if testing.Short() {
		inputs = inputs[:5]
	}
	type enc struct {
		d          *Dict
		src, block []byte
		name       string
	}
	var encs []enc
	for _, content := range contents {
		for _, rep := range []int{-1, len(content) / 2} {
			if rep >= len(content) {
				continue
			}
			d, err := NewDict(content, rep)
			if err != nil {
				t.Fatal(err)
			}
			for _, level := range simdLevels {
				for _, src := range inputs {
					name := fmt.Sprintf("content %d, repeat %d, level %d, %d bytes", len(content), rep, level, len(src))
					block, err := d.encodeSIMD(nil, src, level)
					if err != nil {
						t.Fatal(name, err)
					}
					// Only random data, and short inputs that the content doesn't hold, are stored.
					stored := bytes.Equal(src, random) || len(src) < 100 && len(content) < 9000
					if v, n := binary.Uvarint(block[1:]); n <= 0 || stored && v != 0 || !stored && v != simdDictBlockType<<24|uint64(len(src)) {
						t.Fatalf("%s: header %x", name, v)
					}
					// The block copies from the content where it holds the input.
					if plain, _ := Encode(nil, src, level); len(content) > 9000 && len(src) <= 2000 && len(block) >= len(plain)/2 {
						t.Errorf("%s: %d bytes, %d without dictionary", name, len(block), len(plain))
					}
					// Not the buffer of the largest encoding.
					encs = append(encs, enc{d, src, bytes.Clone(block), name})
				}
			}
		}
	}
	simdTiers(t, func(t *testing.T) {
		for _, e := range encs {
			got, err := e.d.Decode(nil, e.block)
			if err != nil || !bytes.Equal(got, e.src) {
				t.Fatalf("%s: %v", e.name, err)
			}
		}
	})
	for _, e := range encs {
		testDictReference(t, e.d, e.block, e.src)
	}
	d, _ := testSIMDDict(t, text, -1, nil, nil)
	if _, err := d.encodeSIMD(nil, make([]byte, MaxBlockSize-len(text)+1), LevelFastestSIMD); err != ErrTooLarge {
		t.Error("content and block above MaxBlockSize:", err)
	}
}

// TestDictEncodeSIMDTables encodes blocks of text with dictionary tables, which cost them no table bytes,
// and a literal table made for the text.
func TestDictEncodeSIMDTables(t *testing.T) {
	text, err := os.ReadFile("testdata/Mark.Twain-Tom.Sawyer.txt")
	if err != nil {
		t.Fatal(err)
	}
	tabs := testFullTables()
	h := make([]uint64, 256)
	for _, c := range text {
		h[c]++
	}
	for i := range h {
		h[i]++
	}
	var lens [256]uint8
	pivco.BuildLengths(h, &lens)
	tabs[simdLits][2] = testDictTab{simdCodeLens, lens[:]}
	withTabs, _ := testSIMDDict(t, text[:1000], 10, tabs, nil)
	without, _ := testSIMDDict(t, text[:1000], 10, nil, nil)
	for _, level := range simdLevels {
		var modes [simdLits + 1][8]int
		var flags [2]int
		var size, plain int
		for i := 2000; i+1500 <= len(text); i += 1500 {
			src := text[i : i+1500]
			block, err := withTabs.encodeSIMD(nil, src, level)
			if err != nil {
				t.Fatal(err)
			}
			simdTestStats(t, block, &modes, &flags)
			b, err := without.encodeSIMD(nil, src, level)
			if err != nil {
				t.Fatal(err)
			}
			size, plain = size+len(block), plain+len(b)
			simdTiers(t, func(t *testing.T) {
				if got, err := withTabs.Decode(nil, block); err != nil || !bytes.Equal(got, src) {
					t.Fatalf("level %d at %d: %v", level, i, err)
				}
			})
			testDictReference(t, withTabs, block, src)
		}
		// The literal table of the dictionary codes the plain literals. Delta literals of text don't fit it.
		if modes[simdLits][7] == 0 && level&LevelSIMDDelta == 0 {
			t.Errorf("level %d: literal modes %v", level, modes[simdLits])
		}
		// A dictionary table may be a little larger than a table of the block's own, which costs decode time.
		if size > plain+plain/100 {
			t.Errorf("level %d: %d bytes, %d without tables", level, size, plain)
		}
	}
}

func TestDictDecodeAllocs(t *testing.T) { simdTiers(t, testDictDecodeAllocs) }

func testDictDecodeAllocs(t *testing.T) {
	if race.Enabled {
		t.Skip("sync.Pool drops items with -race")
	}
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	rng := rand.New(rand.NewSource(6))
	b := newSIMDTestBuilder(t)
	content := testDictContent(rng, 5000)
	entries := testDictEntries(rng, 100)
	d, td := testSIMDDict(t, content, 100, testFullTables(), entries)
	for _, typ := range []int{simdDictBlockType, simdPhraseBlockType} {
		ops, lits := simdTestOps(rng, 5000, "abcdef", 288, 30000)
		for i := range ops {
			if typ == simdPhraseBlockType && i%3 == 1 {
				ops[i].ent = 1 + i%len(entries)
			}
		}
		testDictFixOps(ops, len(content), td.rep, entries)
		tb := simdTestBlock{ops: ops, lits: lits, modes: []int{4, simdCodeLens, simdCurrent, 6}, litModes: []int{5, simdDeltaLens}, chunk: 2000, limit: 1,
			delta: 2, litBlock: 3000, dict: td, typ: typ}
		e, want := simdTestPad(b, &tb)
		block := e.bytes()
		dst := make([]byte, len(content)+len(want))
		if _, err := d.Decode(dst, block); err != nil {
			t.Fatal(err)
		}
		if n := testing.AllocsPerRun(20, func() { d.Decode(dst, block) }); n != 0 {
			t.Errorf("type %d: %v allocations", typ, n)
		}
	}
}

// TestDictConcurrent encodes and decodes with one dictionary on several goroutines: the race detector
// finds any write to the tables they share.
func TestDictConcurrent(t *testing.T) {
	text, err := os.ReadFile("testdata/Mark.Twain-Tom.Sawyer.txt")
	if err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewSource(7))
	d, td := testSIMDDict(t, text[:3000], 5, testFullTables(), testDictEntries(rng, 20))
	ops, lits := simdTestOps(rng, 500, "abcdef", 288, 3000)
	for i := range ops {
		ops[i].ent = i % 3 * (1 + i%20)
	}
	testDictFixOps(ops, len(td.content), td.rep, td.entries)
	e, want := simdTestPad(newSIMDTestBuilder(t), &simdTestBlock{ops: ops, lits: lits, modes: []int{4, 5, 6, 7}, litModes: []int{5, 6, 7}, dict: td, typ: simdPhraseBlockType})
	entries := e.bytes()
	var wg sync.WaitGroup
	for g := range 4 {
		wg.Go(func() {
			for i, level := range []int{LevelSuperFastSIMD, LevelFastestSIMD, LevelBalancedSIMD, LevelSmallestSIMD} {
				src := text[3000+g*2000+i*100:][:1500]
				block, err := d.encodeSIMD(nil, src, level)
				if err != nil {
					t.Error(err)
					return
				}
				if got, err := d.Decode(nil, block); err != nil || !bytes.Equal(got, src) {
					t.Error("level", level, err)
				}
				if got, err := d.Decode(nil, entries); err != nil || !bytes.Equal(got, want) {
					t.Error("entries:", err)
				}
			}
		})
	}
	wg.Wait()
}
