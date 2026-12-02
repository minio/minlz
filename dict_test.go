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
	"runtime"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/minio/minlz/internal/race"
	"github.com/minio/minlz/internal/reference"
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

// testDictBlock builds a MinLZ block of type 3 or 5 op by op, and the output it decodes to.
type testDictBlock struct {
	d   *Dict
	b   []byte
	out []byte // content + output
	rep int
}

func newTestDictBlock(d *Dict) *testDictBlock {
	return &testDictBlock{d: d, out: bytes.Clone(d.content), rep: d.repeat}
}

func (t *testDictBlock) emit(f func(dst []byte) int) {
	var tmp [1 << 10]byte
	t.b = append(t.b, tmp[:f(tmp[:])]...)
}

func (t *testDictBlock) lits(s string) {
	t.emit(func(dst []byte) int { return emitLiteral(dst, []byte(s)) })
	t.out = append(t.out, s...)
}

func (t *testDictBlock) copyAt(offset, length int) {
	// Invalid blocks reach before the content; their output doesn't matter.
	if offset > len(t.out) {
		t.out = append(t.out, make([]byte, length)...)
		t.rep = offset
		return
	}
	for range length {
		t.out = append(t.out, t.out[len(t.out)-offset])
	}
	t.rep = offset
}

func (t *testDictBlock) copy(offset, length int) {
	t.emit(func(dst []byte) int { return emitCopy(dst, offset, length) })
	t.copyAt(offset, length)
}

func (t *testDictBlock) repeat(length int) {
	t.emit(func(dst []byte) int { return emitRepeat(dst, length) })
	t.copyAt(t.rep, length)
}

// entry adds an entry operation with length value v (25-28) and the literals before it, for v 25 and 27.
func (t *testDictBlock) entry(v, e int, lits string) {
	t.b = append(t.b, byte(v<<3|4))
	switch v {
	case 25:
		t.b = append(t.b, byte(e|(len(lits)-1)<<6))
	case 26:
		t.b = append(t.b, byte(e))
	case 27:
		t.b = binary.LittleEndian.AppendUint16(t.b, uint16(e|(len(lits)-1)<<14))
	default:
		t.b = binary.LittleEndian.AppendUint16(t.b, uint16(e))
	}
	t.b = append(t.b, lits...)
	t.out = append(t.out, lits...)
	if p := t.d.phrases; e < p.count {
		en := p.dir[e]
		t.out = append(t.out, p.buf[en&(1<<24-1):][:en>>24]...)
	}
}

// block returns the block with its indicator byte and a header of type typ.
func (t *testDictBlock) block(typ int) []byte {
	b := append([]byte{0}, binary.AppendUvarint(nil, uint64(typ<<24|len(t.out)-len(t.d.content)))...)
	return append(b, t.b...)
}

// testEncodeDict encodes src as a type 3 block with a greedy LZ over the content and src, for tests.
// It uses no repeats of 26-29 bytes, so the block is also a valid type 5 block. Incompressible src is stored as type 0.
func testEncodeDict(d *Dict, src []byte) []byte {
	buf := append(bytes.Clone(d.content), src...)
	t := newTestDictBlock(d)
	last := map[uint32]int{}
	for i := 0; i+4 <= len(d.content); i++ {
		last[load32(buf, i)] = i
	}
	nextEmit := len(d.content)
	for s := nextEmit; s+4 <= len(buf); {
		c, ok := last[load32(buf, s)]
		last[load32(buf, s)] = s
		if !ok || s-c > maxCopy3Offset {
			s++
			continue
		}
		if s > nextEmit {
			t.lits(string(buf[nextEmit:s]))
		}
		n := 4 + matchLen(buf[c+4:], buf[s+4:])
		t.copy(s-c, n)
		s += n
		nextEmit = s
	}
	if nextEmit < len(buf) {
		t.lits(string(buf[nextEmit:]))
	}
	if len(t.b) > len(src) {
		return encodeUncompressed(nil, src)
	}
	return t.block(minLZDictBlockType)
}

func TestDictDecodeMinLZ(t *testing.T) {
	content := bytes.Repeat([]byte("Dictionary content with some words: alpha beta gamma delta. "), 40)
	book := testPhraseBook("alpha", "", "gamma delta", "words", string(bytes.Repeat([]byte{'z'}, dictMaxEntry)))
	srcs := [][]byte{
		[]byte("alpha beta gamma delta epsilon, and more words beyond the dictionary"),
		bytes.Repeat([]byte("Dictionary content with some words: alpha beta zeta. "), 300),
		append(bytes.Clone(content[:100]), []byte("new things")...),
	}
	for _, flags := range []byte{0, dictFlagRepeat, dictFlagPhrases, dictFlagRepeat | dictFlagPhrases} {
		var parts [][]byte
		if flags&dictFlagRepeat != 0 {
			parts = append(parts, []byte{11})
		}
		if flags&dictFlagPhrases != 0 {
			parts = append(parts, testSection(encodeUncompressed(nil, book)))
		}
		d, err := ParseDict(testDictBytes(flags, append(parts, encodeUncompressed(nil, content))...))
		if err != nil {
			t.Fatal(err)
		}
		for _, src := range srcs {
			b := testEncodeDict(d, src)
			typs := []int{minLZDictBlockType}
			if d.phrases != nil {
				typs = append(typs, minLZPhraseBlockType)
			}
			for _, typ := range typs {
				blk := testSetBlockType(b, typ)
				got, err := d.Decode(make([]byte, 0, len(content)+len(src)), blk)
				if err != nil || !bytes.Equal(got, src) {
					t.Fatalf("flags %d type %d: %v", flags, typ, err)
				}
				if got, err := d.Decode(nil, blk); err != nil || !bytes.Equal(got, src) {
					t.Fatalf("flags %d type %d, nil dst: %v", flags, typ, err)
				}
			}
			// Without the dictionary the block must not decode.
			if _, err := Decode(nil, b); err != ErrDictMissing {
				t.Fatal("decoded without dictionary:", err)
			}
		}
	}
}

func TestDictDecodeMinLZOps(t *testing.T) {
	content := []byte("0123456789abcdefghijklmnopqrstuvwxyz, the content of the dictionary")
	cl := len(content)
	book := testSection(encodeUncompressed(nil, testPhraseBook("first", "", "third entry", string(bytes.Repeat([]byte{'z'}, dictMaxEntry)))))
	d, err := ParseDict(testDictBytes(dictFlagRepeat|dictFlagPhrases, []byte{byte(cl - 3)}, book, encodeUncompressed(nil, content)))
	if err != nil {
		t.Fatal(err)
	}
	noBook, err := NewDict(content, -1)
	if err != nil {
		t.Fatal(err)
	}
	check := func(name string, d *Dict, b *testDictBlock, typ int) {
		t.Helper()
		want := b.out[len(b.d.content):]
		got, err := d.Decode(nil, b.block(typ))
		if err != nil || !bytes.Equal(got, want) {
			t.Errorf("%s: got %q, %v, want %q", name, got, err, want)
		}
	}
	corrupt := func(name string, d *Dict, b []byte) {
		t.Helper()
		if _, err := d.Decode(nil, b); err != ErrCorrupt {
			t.Errorf("%s: got %v, want ErrCorrupt", name, err)
		}
	}

	b := newTestDictBlock(d)
	b.repeat(8) // From the repeat position, 3 bytes before the end of the content, into its own output.
	b.lits("abc")
	b.copy(5, 10) // Crosses from the content into the block.
	b.copy(len(b.out), 4)
	check("repeat, crossing copies", d, b, minLZDictBlockType)
	check("type 5 without entries", d, b, minLZPhraseBlockType)

	b = newTestDictBlock(noBook)
	b.lits("x")
	b.copy(cl+1, 6) // Reaches the first byte of the content.
	check("offset at the content start", noBook, b, minLZDictBlockType)
	bad := newTestDictBlock(noBook)
	bad.lits("x")
	bad.copy(cl+2, 6)
	corrupt("offset before the content", noBook, bad.block(minLZDictBlockType))
	corrupt("type 5 without phrase book", noBook, b.block(minLZPhraseBlockType))

	b = newTestDictBlock(d)
	b.lits("start ")
	for v := 25; v <= 28; v++ {
		for n := 1; n <= 4; n++ {
			if v == 25 || v == 27 {
				b.entry(v, 0, "abcd"[:n])
				b.entry(v, 2, "efgh"[:n])
			}
		}
		b.entry(v, 3, "ij"[:map[bool]int{true: 2, false: 0}[v == 25 || v == 27]])
		b.entry(v, 1, "k"[:map[bool]int{true: 1, false: 0}[v == 25 || v == 27]])
	}
	b.entry(26, 200, "")   // Past the count: copies nothing.
	b.entry(28, 65535, "") // Likewise.
	b.copy(7, 9)
	b.repeat(30) // Values 29-31 stay repeats in type 5.
	check("entries", d, b, minLZPhraseBlockType)

	// Fused literals before an empty entry, at the end of the output with ops left in the fast loop.
	b = newTestDictBlock(d)
	b.lits("0123456789")
	b.copy(10, 200) // A block may not be larger than its output.
	b.entry(25, 1, "xy")
	for range 6 {
		b.entry(28, 60000, "")
	}
	check("fused literals at the end", d, b, minLZPhraseBlockType)
	b = newTestDictBlock(d)
	b.lits("0123456789")
	b.copy(10, 100)
	b.entry(27, 1, "xyz")
	check("fused literals at the end, remain loop", d, b, minLZPhraseBlockType)

	// In type 3, values 25-28 are repeats of 26-29 bytes.
	b = newTestDictBlock(noBook)
	b.lits("abcdefgh")
	b.copy(8, 8)
	b.b = append(b.b, 27<<3|4)
	b.copyAt(8, 28)
	check("type 3 value 27", noBook, b, minLZDictBlockType)

	// Truncated and oversized entries.
	b = newTestDictBlock(d)
	b.lits("abc")
	b.entry(27, 2, "de")
	blk := b.block(minLZPhraseBlockType)
	corrupt("missing entry", d, blk[:len(blk)-1])
	corrupt("missing literal", d, append(blk[:len(blk)-2:len(blk)-2], blk[len(blk)-1]))
	short := append([]byte{0}, binary.AppendUvarint(nil, uint64(minLZPhraseBlockType<<24|len(b.out)-cl-1))...)
	_, n := binary.Uvarint(blk[1:])
	corrupt("entry past the end", d, append(short, blk[1+n:]...))
}

// testSetBlockType returns block b, with its indicator byte, as a block of type typ.
func testSetBlockType(b []byte, typ int) []byte {
	v, n := binary.Uvarint(b[1:])
	return append(binary.AppendUvarint([]byte{0}, uint64(typ)<<24|v&(1<<24-1)), b[1+n:]...)
}

// testDictRecords returns n bytes of text records made from seed. Records of any seed share their
// structure and words, like the data that dictionaries are made for.
func testDictRecords(seed int64, n int) []byte {
	rng := rand.New(rand.NewSource(seed))
	words := strings.Fields("alpha beta gamma delta epsilon zeta eta theta iota kappa lambda mu nu xi omicron pi rho sigma tau upsilon phi chi psi omega")
	w := func() string { return words[rng.Intn(len(words))] }
	b := make([]byte, 0, n+256)
	for len(b) < n {
		b = fmt.Appendf(b, "{\"id\":%d,\"user\":\"%s_%s\",\"tags\":[\"%s\",\"%s\"],\"score\":%d,\"key\":\"%x\"}\n",
			rng.Intn(1e6), w(), w(), w(), w(), rng.Intn(1000), rng.Uint32())
	}
	return b[:n]
}

// testDictLevels are the levels that Dict.Encode writes MinLZ blocks with.
var testDictLevels = []int{LevelSuperFast, LevelFastest, LevelBalanced, LevelSmallest, LevelUltra}

// testDictCheck checks that block, which d encoded from src, is of type 3 or stored, and decodes to src.
func testDictCheck(t testing.TB, d *Dict, src, block []byte) {
	t.Helper()
	if len(block) > MaxEncodedLen(len(src)) {
		t.Fatalf("%d bytes encoded to %d", len(src), len(block))
	}
	if typ, _, _, err := d.blockHeader(block); err != nil || typ != 0 && typ != minLZDictBlockType {
		t.Fatalf("block type %d: %v", typ, err)
	}
	got, err := d.Decode(nil, block)
	if err != nil || !bytes.Equal(got, src) {
		t.Fatalf("round trip of %d bytes: %v, mismatch at %d", len(src), err, matchLen(got, src))
	}
	if got, err := reference.DecodeBlockDict(testRefDict(t, d), block); err != nil || !bytes.Equal(got, src) {
		t.Fatalf("reference: %v", err)
	}
}

// testRefDict returns the reference form of d. It isn't cached: fuzzers make a dictionary per input.
func testRefDict(t testing.TB, d *Dict) *reference.Dict {
	rd, err := reference.ParseDict(d.Bytes())
	if err != nil {
		t.Fatal("reference:", err)
	}
	return rd
}

// testDictEncodeGo encodes src as a block of type 3 with the Go encoders of levels -1 to 2,
// which builds with assembly only use here.
func testDictEncodeGo(d *Dict, src []byte, level int) []byte {
	s0 := len(d.content)
	buf := append(append(make([]byte, 0, s0+len(src)+dictPad), d.content...), src...)
	dst := make([]byte, len(src)+dictSmallBlock)
	var m int
	switch level {
	case LevelSuperFast:
		m = d.encodeFastGo(dst[5:], buf)
	case LevelFastest:
		m = d.encodeBlockGo(dst[5:], buf)
	case LevelBalanced:
		m = d.encodeBetterGo(dst[5:], buf)
	}
	if m == 0 {
		return encodeUncompressed(nil, src)
	}
	dst[0] = 0
	binary.PutUvarint(dst[1:], minLZDictBlockType<<24|uint64(len(src)))
	return dst[:5+m]
}

// TestDictEncode checks that blocks encoded with dictionaries decode, and that the table setups
// encode them alike, as each starts the block from the same tables.
func TestDictEncode(t *testing.T) {
	defer func(s int) { dictSetup = s }(dictSetup)
	content := testDictRecords(1, MaxDictContentSize)
	newDict := func(content []byte, repeat int) *Dict {
		d, err := NewDict(content, repeat)
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	dicts := []struct {
		name string
		d    *Dict
	}{
		{"empty", newDict(nil, -1)},
		{"small", newDict(content[:300], 280)},
		{"128K", newDict(content, -1)},
		{"128K-repeat", newDict(content, MaxDictContentSize-100)},
	}
	recs := testDictRecords(2, MaxBlockSize)
	maxSize := func(level int) int {
		switch {
		case level == LevelUltra && (testing.Short() || race.Enabled):
			return 64 << 10
		case level == LevelUltra:
			return 1 << 20
		case race.Enabled || testing.Short() && level == LevelSmallest:
			return 1 << 20
		}
		return MaxBlockSize
	}
	for _, dc := range dicts {
		d, cl := dc.d, len(dc.d.content)
		sizes := []int{1, 15, 16, 17, 100, 1 << 10, 4 << 10, 16 << 10, 64 << 10}
		if cl < 64<<10 {
			// The largest block of the classes with 16 bit entries.
			sizes = append(sizes, 64<<10-cl)
		}
		// One dictionary takes the large blocks, which reach the largest size classes.
		if dc.name == "128K-repeat" {
			sizes = append(sizes, 1<<20, MaxBlockSize-cl)
		}
		for _, n := range sizes {
			// Blocks start at the repeat position, or with the last byte of the content.
			src := append(bytes.Clone(d.content[cl-min(cl, d.repeat):]), recs[:n]...)[:n]
			for _, level := range testDictLevels {
				if n > maxSize(level) {
					continue
				}
				setups := []int{dictSetupDefault, dictSetupC, dictSetupA, dictSetupF}
				if level == LevelUltra {
					// The snapshot of the tree must give what inserting the content gives.
					setups = []int{dictSetupC, dictSetupA}
				}
				var first, firstGo []byte
				for _, setup := range setups {
					dictSetup = setup
					name := fmt.Sprintf("%s, %d bytes, level %d, setup %d:", dc.name, n, level, setup)
					b, err := d.Encode(nil, src, level)
					if err != nil {
						t.Fatal(name, err)
					}
					testDictCheck(t, d, src, b)
					if first == nil {
						first = b
					} else if !bytes.Equal(b, first) {
						t.Error(name, "differs from the first setup")
					}
					if level > LevelBalanced || cl == 0 || n < minNonLiteralBlockSize {
						continue
					}
					b = testDictEncodeGo(d, src, level)
					testDictCheck(t, d, src, b)
					if firstGo == nil {
						firstGo = b
					} else if !bytes.Equal(b, firstGo) {
						t.Error(name, "differs from the first setup in Go")
					}
				}
				if cl == MaxDictContentSize && n == 1<<10 {
					plain, _ := Encode(nil, src, level)
					if len(first) >= len(plain) {
						t.Errorf("%s, level %d: %d bytes with the dictionary, %d without", dc.name, level, len(first), len(plain))
					}
				}
			}
		}
	}
}

// TestDictEncodeRepeat checks that blocks that start at the repeat position start with a repeat,
// at the levels that look for repeats first and extend them back.
func TestDictEncodeRepeat(t *testing.T) {
	content := testDictRecords(1, 100<<10)
	d, err := NewDict(content, 50<<10)
	if err != nil {
		t.Fatal(err)
	}
	// After the bytes at the repeat position, nothing matches.
	src := append(bytes.Clone(content[50<<10:][:400]), make([]byte, 600)...)
	rand.New(rand.NewSource(1)).Read(src[400:])
	for _, level := range []int{LevelFastest, LevelSmallest, LevelUltra} {
		b, err := d.Encode(nil, src, level)
		if err != nil {
			t.Fatal(err)
		}
		testDictCheck(t, d, src, b)
		if len(b) < 6 || b[5]&7 != tagRepeat {
			t.Errorf("level %d: no repeat first", level)
		}
	}
}

// TestDictEncodeConcurrent checks that goroutines that share a dictionary encode as one does.
func TestDictEncodeConcurrent(t *testing.T) {
	content := testDictRecords(1, 32<<10)
	d, err := NewDict(content, 1000)
	if err != nil {
		t.Fatal(err)
	}
	recs := testDictRecords(2, 64<<10)
	srcs := [][]byte{recs[:100], recs[100:5000], recs[5000:]}
	levels := []int{LevelSuperFast, LevelFastest, LevelBalanced, LevelSmallest}
	want := make([][]byte, len(levels)*len(srcs))
	for i := range want {
		want[i], _ = d.Encode(nil, srcs[i%len(srcs)], levels[i/len(srcs)])
	}
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for i := range want {
				if got, _ := d.Encode(nil, srcs[i%len(srcs)], levels[i/len(srcs)]); !bytes.Equal(got, want[i]) {
					t.Errorf("level %d, block %d differs", levels[i/len(srcs)], i%len(srcs))
				}
			}
		})
	}
	wg.Wait()
}

// TestDictClassTables checks dictClasses against the encoders: after a block with setup C, every position
// in the tables of a size class hashes to its slot as dictClasses says. Masters and the restore of setup F
// hash the same way. On one P with the GC off, the pool returns the tables of the last block.
func TestDictClassTables(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	defer func(s int) { dictSetup = s }(dictSetup)
	dictSetup = dictSetupC
	recs := testDictRecords(2, 3<<20)
	sizes := []int{100, 1000, 5000, 20000, 70000, 600000, 2500000}
	if race.Enabled {
		sizes = sizes[:5]
	}
	seen := map[int]bool{}
	for _, cl := range []int{100, 2 << 10, 100 << 10} {
		content := testDictRecords(1, cl)
		d, err := NewDict(content, -1)
		if err != nil {
			t.Fatal(err)
		}
		for _, n := range sizes {
			src := recs[:n]
			// With room for the loads of the hashes of the last positions.
			buf := append(append(make([]byte, 0, cl+n+8), content...), src...)
			for _, level := range []int{LevelSuperFast, LevelFastest, LevelBalanced} {
				runtime.GC()
				if _, err := d.Encode(nil, src, level); err != nil {
					t.Fatal(err)
				}
				testDictEncodeGo(d, src, level)
				for c := range dictClasses {
					if w, _ := d.encoder().tabs[c].work.Get().(*dictWork); w != nil {
						seen[c] = true
						testDictClassCheck(t, c, w, buf)
					}
				}
			}
		}
	}
	// The tables of Smallest with setup C aren't the dictionary's.
	want := dictBest
	if hasAsm {
		want += 3 * 7
	}
	if !race.Enabled && len(seen) != want {
		t.Errorf("tables of %d classes came back, want %d", len(seen), want)
	}
}

// testDictClassCheck checks that the positions in the tables w of class c hash to their slots in buf.
func testDictClassCheck(t *testing.T, c int, w *dictWork, buf []byte) {
	t.Helper()
	cl := &dictClasses[c]
	b := w.b
	for i, tab := range cl.tabs {
		if tab.bits == 0 {
			break
		}
		h := newDictHasher(tab.hash, tab.bits)
		for x := range 1 << tab.bits {
			var p int
			switch cl.kind {
			case dictU16:
				p = int(w.u16[i][x])
			case dictU32:
				p = int(w.u32[i][x])
			case dictB16:
				p = int(binary.LittleEndian.Uint16(b[2*x:]))
			case dictB32:
				p = int(binary.LittleEndian.Uint32(b[4*x:]))
			}
			// Slots that hold 0 may be empty.
			if p != 0 && (p >= len(buf) || h.at(buf[:len(buf)+8], p) != x) {
				t.Fatalf("class %d, table %d: slot %d holds position %d", c, i, x, p)
			}
		}
		if cl.kind == dictB16 {
			b = b[2<<tab.bits:]
		} else if cl.kind == dictB32 {
			b = b[4<<tab.bits:]
		}
	}
}

// TestDictEncodeAllocs checks that encoding with a dictionary takes its buffers and tables from pools,
// also for small blocks into a dst of MaxEncodedLen bytes.
func TestDictEncodeAllocs(t *testing.T) {
	if race.Enabled {
		t.Skip("sync.Pool drops items with -race")
	}
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	d, err := NewDict(testDictRecords(1, 64<<10), 1000)
	if err != nil {
		t.Fatal(err)
	}
	recs := testDictRecords(2, 64<<10)
	for _, n := range []int{100, 64 << 10} {
		dst := make([]byte, MaxEncodedLen(n))
		for _, level := range testDictLevels {
			if _, err := d.Encode(dst, recs[:n], level); err != nil {
				t.Fatal(err)
			}
			if a := testing.AllocsPerRun(5, func() { d.Encode(dst, recs[:n], level) }); a != 0 {
				t.Errorf("size %d level %d: %v allocations", n, level, a)
			}
		}
	}
}

// testDictTablesEqual reports whether the tables a and b hold the same entries.
func testDictTablesEqual(a, b *dictWork) bool {
	for i := range 2 {
		if !slices.Equal(a.u16[i], b.u16[i]) || !slices.Equal(a.u32[i], b.u32[i]) || !slices.Equal(a.u64[i], b.u64[i]) {
			return false
		}
	}
	return bytes.Equal(a.b, b.b)
}

// TestDictEncodeHistory checks that a block encodes the same after other blocks as first, with every setup.
// With setup F, a slot that the restore misses keeps a position of an earlier block, which can point past
// the end of the next one. On one P with the GC off, the pools return the tables they were given,
// which F leaves in the state of the masters.
func TestDictEncodeHistory(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	defer func(s int) { dictSetup = s }(dictSetup)
	recs := testDictRecords(2, 6<<20)
	sizes := []int{100, 5000, 70 << 10, 600 << 10}
	if testing.Short() || race.Enabled {
		sizes = sizes[:3]
	}
	checked := 0
	for _, setup := range []int{dictSetupC, dictSetupA, dictSetupF} {
		dictSetup = setup
		for _, level := range testDictLevels {
			if level == LevelUltra && setup == dictSetupF {
				continue
			}
			// Small content keeps small blocks in the small size classes.
			for _, content := range [][]byte{testDictRecords(1, 2<<10), testDictRecords(1, 100<<10)} {
				for _, n := range sizes {
					if level == LevelUltra && n > 64<<10 {
						continue
					}
					// The GC is off: free the dictionaries and their tables of the last size.
					runtime.GC()
					testDictHistory(t, content, recs, n, level, &checked)
				}
			}
		}
	}
	// The race detector drops some Puts.
	if checked == 0 && !race.Enabled {
		t.Error("no tables of setup F came back")
	}
}

// TestDictReferenceMinLZ decodes the reference encoder's type 3 and 5 blocks, which use every entry form,
// and checks the test encoder's blocks with the reference decoder.
func TestDictReferenceMinLZ(t *testing.T) {
	content := bytes.Repeat([]byte(`{"login":"user","id":12345,"type":"User","site_admin":false,"name":"Some Name"} `), 30)
	book := testPhraseBook(`{"login":"`, `","id":`, `,"type":"User","site_admin":false,`, `"name":"`, `"}`, "", "a", "bc")
	d, err := ParseDict(testDictBytes(dictFlagRepeat|dictFlagPhrases, []byte{40}, testSection(encodeUncompressed(nil, book)), encodeUncompressed(nil, content)))
	if err != nil {
		t.Fatal(err)
	}
	rd, err := reference.ParseDict(d.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	var srcs [][]byte
	for i := range 20 {
		srcs = append(srcs, fmt.Appendf(nil, `{"login":"u%d","id":%d,"type":"User","site_admin":false,"name":"N%d"}`, i, i*7919, i%3))
	}
	srcs = append(srcs, bytes.Join(srcs, []byte("\n")), content[:1000], []byte("abc"))
	for i, src := range srcs {
		for _, entries := range []bool{false, true} {
			b, err := reference.EncodeBlockDict(rd, src, entries)
			if err != nil {
				t.Fatal(err)
			}
			if got, err := d.Decode(nil, b); err != nil || !bytes.Equal(got, src) {
				t.Fatalf("src %d, entries %v: %v", i, entries, err)
			}
		}
		b := testEncodeDict(d, src)
		if b[1] == 0 {
			continue // Stored.
		}
		for _, typ := range []int{minLZDictBlockType, minLZPhraseBlockType} {
			if got, err := reference.DecodeBlockDict(rd, testSetBlockType(b, typ)); err != nil || !bytes.Equal(got, src) {
				t.Fatalf("src %d, type %d: reference %v", i, typ, err)
			}
		}
	}
}

// testDictHistory checks that a block of n bytes encodes the same after other blocks as first.
// With setup F, it also checks the tables in the pools, and counts them in checked.
func testDictHistory(t *testing.T, content, recs []byte, n, level int, checked *int) {
	t.Helper()
	b := recs[:n]
	fresh, _ := NewDict(content, 1000)
	want, _ := fresh.Encode(nil, b, level)
	d, _ := NewDict(content, 1000)
	// Blocks of other sizes write other slots.
	for i, m := range []int{n, 3 * n, n / 3, n} {
		if _, err := d.Encode(nil, recs[(i+1)<<20:][:m], level); err != nil {
			t.Fatal(err)
		}
	}
	got, _ := d.Encode(nil, b, level)
	name := fmt.Sprintf("setup %d, level %d, content %d, %d bytes:", dictSetup, level, len(content), n)
	if !bytes.Equal(got, want) {
		t.Error(name, "the block differs after others")
	}
	if dictSetup != dictSetupF {
		return
	}
	for c := range dictClasses {
		tabs := &d.encoder().tabs[c]
		if w, _ := tabs.clean.Get().(*dictWork); w != nil {
			if !testDictTablesEqual(w, d.dictMaster(c)) {
				t.Errorf("%s class %d: tables differ from the masters", name, c)
			}
			tabs.clean.Put(w)
			*checked++
		}
	}
}
