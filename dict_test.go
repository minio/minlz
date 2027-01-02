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
	"archive/tar"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/minio/minlz/internal/cover"
	"github.com/minio/minlz/internal/guard"
	"github.com/minio/minlz/internal/pivco"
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

// testDictID returns the ID that the dictionary b should have: the hash of its bytes after the ID,
// without the comment section if it has one (SPEC_DICT.md 1.1).
func testDictID(b []byte) uint64 {
	body := b[dictIDSize:]
	if len(body) > 0 && body[0]&dictFlagComment != 0 {
		if v, n := binary.Uvarint(body[1:]); n > 0 && v <= uint64(len(body)-1-n) {
			body = slices.Concat([]byte{body[0] &^ dictFlagComment}, body[1+n+int(v):])
		}
	}
	return xxh3.Hash(body)
}

// testWithComment returns the dictionary b with the comment section of the block blk after its flags, and the ID of b.
func testWithComment(b, blk []byte) []byte {
	return slices.Concat(b[:dictIDSize], []byte{b[dictIDSize] | dictFlagComment}, testSection(blk), b[dictIDSize+1:])
}

// testComment is the comment of the dictionaries of testPhraseDict and testSIMDDict, which streams don't embed.
const testComment = "a test dictionary, é\nline 2"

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

func TestDictInfo(t *testing.T) {
	content := []byte("a dictionary of content alone")
	none := DictInfo{ContentSize: len(content), RepeatPosition: -1, PhraseEntries: -1, PhraseBytes: -1}
	last := none
	last.RepeatPosition = len(content) - 1
	full := DictInfo{ContentSize: len(content), RepeatPosition: 5, PhraseEntries: 3, PhraseBytes: 5, Tables: [5]int{4, 4, 4, 4, 3}, CommentSize: 20 * len(testComment)}
	empty := DictInfo{RepeatPosition: -1}
	d0, err := NewDict(content, -1)
	if err != nil {
		t.Fatal(err)
	}
	// The repeat offset of a position at the last byte is that of none, but the dictionary has one.
	d1, err := NewDict(content, len(content)-1)
	if err != nil {
		t.Fatal(err)
	}
	d2, _ := testSIMDDict(t, content, 5, testFullTables(), []string{"ab", "", "cde"})
	d3, err := ParseDict(testDictBytes(dictFlagPhrases, testSection(encodeUncompressed(nil, testPhraseBook())), []byte{0}))
	if err != nil {
		t.Fatal(err)
	}
	for i, tc := range []struct {
		d    *Dict
		want DictInfo
	}{{d0, none}, {d1, last}, {d2, full}, {d3, empty}} {
		if got := tc.d.Info(); got != tc.want {
			t.Errorf("%d: got %+v, want %+v", i, got, tc.want)
		}
	}
	if got, want := (DictMissingError{d0.ID()}).Error(), "minlz: dictionary 3680-7aae-2472-a609 missing"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

// TestDictZero checks that a zero Dict is rejected. Before, Decode returned the bytes in dst for a block that starts
// with a repeat (asm), Info and WithComment panicked, and Encode at SIMD levels didn't return.
func TestDictZero(t *testing.T) {
	var d Dict
	// A type 3 block of 28 bytes: a repeat of 20, then the literals "abcdefgh".
	block := append([]byte{0}, binary.AppendUvarint(nil, minLZDictBlockType<<24|28)...)
	block = append(block, 19<<3|4, 7<<3, 'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h')
	if out, err := d.Decode(bytes.Repeat([]byte("SECRET!!"), 8), block); err != errDictZero || out != nil {
		t.Errorf("Decode: %q, %v", out, err)
	}
	for _, level := range []int{LevelUncompressed, LevelBalanced, LevelSuperFastSIMD} {
		if _, err := d.Encode(nil, testDictRecords(1, 1000), level); err != errDictZero {
			t.Errorf("Encode at level %d: %v", level, err)
		}
	}
	for _, text := range []string{"", "comment"} {
		if _, err := d.WithComment(text); err != errDictZero {
			t.Errorf("WithComment(%q): %v", text, err)
		}
	}
	if got, want := d.Info(), (DictInfo{RepeatPosition: -1, PhraseEntries: -1, PhraseBytes: -1}); got != want {
		t.Errorf("Info: got %+v, want %+v", got, want)
	}
	for name, err := range map[string]error{
		"WriterDict":       WriterDict(&d)(&Writer{}),
		"WriterDictID":     WriterDictID(&d)(&Writer{}),
		"ReaderDicts":      ReaderDicts(&d)(&Reader{}),
		"BlockSearchDicts": BlockSearchDicts(&d)(&BlockSearcher{}),
		"SidecarDicts":     SidecarDicts(&d)(&sidecarOpts{}),
	} {
		if err == nil {
			t.Errorf("%s: no error", name)
		}
	}
}

// TestDictComment checks that the ID doesn't hash the comment (SPEC_DICT.md 1.1): a dictionary without one keeps its ID,
// and adding, changing or removing it keeps the ID too. The reference parses the comments alike.
func TestDictComment(t *testing.T) {
	content := []byte("a dictionary of content alone")
	d, err := NewDict(content, -1)
	if err != nil {
		t.Fatal(err)
	}
	phrases := testPhraseDict(t, content, 3, []string{"ab", "cde"})
	simd, _ := testSIMDDict(t, content, 5, testFullTables(), []string{"ab", "", "cde"})
	v, n := binary.Uvarint(simd.stored[dictIDSize+1:])
	if _, _, isSIMD, _, _, _ := isMinLZ(simd.stored[dictIDSize+1+n:][:v]); !isSIMD {
		t.Fatal("the comment is not in a SIMD block")
	}
	// 16384 bytes.
	long := strings.Repeat("ü", dictMaxComment/2)
	for i, base := range []*Dict{d, phrases, simd} {
		bare, err := base.WithComment("")
		if err != nil {
			t.Fatal(err)
		}
		if bare.ID() != base.ID() || bare.Comment() != "" || !bytes.Equal(bare.Bytes(), base.bare) || bare.Bytes()[dictIDSize]&dictFlagComment != 0 {
			t.Fatalf("dictionary %d: without its comment: ID %x, %x", i, bare.ID(), bare.Bytes()[:dictIDSize+1])
		}
		for _, text := range []string{"", "x", testComment + "\n", long} {
			c, err := base.WithComment(text)
			if err != nil {
				t.Fatal(err)
			}
			want := bare.Bytes()
			if text != "" {
				want = testWithComment(want, encodeUncompressed(nil, []byte(text)))
			}
			info, binfo := c.Info(), base.Info()
			info.CommentSize, binfo.CommentSize = 0, 0
			switch {
			case c.ID() != base.ID() || c.Comment() != text || c.Info().CommentSize != len(text) || info != binfo:
				t.Fatalf("dictionary %d, comment %.20q: ID %x, comment %.20q, %+v", i, text, c.ID(), c.Comment(), c.Info())
			case !bytes.Equal(c.Bytes(), want) || !bytes.Equal(c.bare, bare.Bytes()):
				t.Fatalf("dictionary %d, comment %.20q: %x", i, text, c.Bytes()[:min(len(c.Bytes()), 40)])
			}
			p, err := ParseDict(c.Bytes())
			if err != nil || p.ID() != base.ID() || p.Comment() != text {
				t.Fatalf("dictionary %d, comment %.20q: parsed: %v", i, text, err)
			}
			if rd := testRefDict(t, c); rd.ID() != base.ID() || rd.Comment() != text {
				t.Fatalf("dictionary %d, comment %.20q: reference ID %x, comment %.20q", i, text, rd.ID(), rd.Comment())
			}
		}
	}
	// The ID of content alone stays the same with a comment.
	if c, err := d.WithComment("comment"); err != nil || c.ID() != 0x36807aae2472a609 {
		t.Errorf("with a comment: %v", err)
	}
	for _, text := range []string{long + "a", "\xff", "a\xc3", "\xed\xa0\x80"} {
		if _, err := d.WithComment(text); err != errDictComment {
			t.Errorf("comment %.20q: %v", text, err)
		}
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
		if p == nil || p.count != 4 || len(p.buf) < dictPad {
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
	comment := func(blk []byte) []byte { return testWithComment(valid, blk) }
	if _, err := ParseDict(comment(encodeUncompressed(nil, []byte("text")))); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name string
		b    []byte
		err  error
	}{
		{"comment-past-end", testDictBytes(dictFlagComment, []byte{100}, content), ErrCorrupt},
		{"comment-empty-section", comment(nil), ErrCorrupt},
		// The ID must not hash the comment.
		{"comment-id", testDictBytes(dictFlagComment, testSection(encodeUncompressed(nil, []byte("text"))), content), ErrCorrupt},
		{"comment-not-utf8", comment(encodeUncompressed(nil, []byte("text\xff"))), ErrCorrupt},
		{"comment-surrogate", comment(encodeUncompressed(nil, []byte("\xed\xa0\x80"))), ErrCorrupt},
		{"comment-too-large", comment(encodeUncompressed(nil, make([]byte, dictMaxComment+1))), ErrCorrupt},
		{"comment-header-too-large", comment(slices.Concat([]byte{0}, binary.AppendUvarint(nil, dictMaxComment+1), []byte{0, 'a'})), ErrCorrupt},
		{"comment-corrupt", comment([]byte{0, 5, 0, 'a'}), ErrCorrupt},
		{"comment-snappy", comment([]byte{1, 'a'}), ErrCorrupt},
		{"comment-dict-block", comment(dictBlock), ErrCorrupt},
		{"comment-reserved-flag", testWithComment(testDictBytes(1<<4, content), []byte{0}), ErrUnsupported},
		{"short", valid[:9], ErrCorrupt},
		{"no-content", testDictBytes(0), ErrCorrupt},
		{"id", badID, ErrCorrupt},
		{"reserved-flag", testDictBytes(1<<4, content), ErrUnsupported},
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
		if _, err := reference.ParseDict(tc.b); err == nil {
			t.Errorf("%s: the reference parses it", tc.name)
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
		if ok, n, err := IsMinLZ(b); !ok || n != 100 || err != ErrDictMissing {
			t.Errorf("type %d: IsMinLZ got %v, %d, %v", typ, ok, n, err)
		}
		big := append([]byte{0}, binary.AppendUvarint(nil, typ<<24|MaxBlockSize+1)...)
		if ok, _, err := IsMinLZ(append(big, 0)); ok || err != ErrTooLarge {
			t.Errorf("type %d above MaxBlockSize: IsMinLZ got %v, %v", typ, ok, err)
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

// repeat adds a repeat, which is valid in blocks of type 3 and 5.
func (t *testDictBlock) repeat(length int) {
	t.emit(func(dst []byte) int { return emitRepeatT5(dst, length) })
	t.copyAt(t.rep, length)
}

// copyLits adds a copy with the literals lits fused to it: 1-4 for offsets up to maxCopy2Offset, else 1-3.
func (t *testDictBlock) copyLits(lits string, offset, length int) {
	t.emit(func(dst []byte) int {
		if offset > maxCopy2Offset {
			return emitCopyLits3(dst, []byte(lits), offset, length)
		}
		return emitCopyLits2T5(dst, []byte(lits), offset, length)
	})
	t.out = append(t.out, lits...)
	t.copyAt(offset, length)
}

// randOps adds n operations chosen by rng, of every kind the decoders tell apart: literals, copies in the block,
// into the content, from its first byte and from the content into the block, plain and with fused literals,
// overlapping or not, repeats and, with a phrase book, entries of every form, also of numbers from the count up.
func (t *testDictBlock) randOps(rng *rand.Rand, n int) {
	cl := len(t.d.content)
	lits := func(n int) string { return string(testDictContent(rng, n)) }
	for range n {
		pos := len(t.out)
		l := 4 + rng.Intn([]int{13, 61, 300}[rng.Intn(3)])
		switch k := rng.Intn(10); {
		case k < 2 || pos == 0:
			t.lits(lits(1 + rng.Intn([]int{4, 40, 100}[rng.Intn(3)])))
		case k < 6:
			// The first byte of the content, anywhere, close, or up to 81 bytes before the block.
			off := []int{pos, 1 + rng.Intn(pos), 1 + rng.Intn(min(pos, 64)), min(pos-cl+1+rng.Intn(min(cl, 80)+1), pos)}[rng.Intn(4)]
			if lits := lits(1 + rng.Intn(3)); off >= minCopy2Offset && rng.Intn(2) == 0 {
				t.copyLits(lits, off, l)
			} else {
				t.copy(off, l)
			}
		case k < 8:
			t.repeat(1 + rng.Intn([]int{25, 300}[rng.Intn(2)]))
		case t.d.phrases == nil:
			t.lits(lits(1))
		default:
			v := 25 + rng.Intn(4)
			e := []int{rng.Intn(t.d.phrases.count + 1), rng.Int(), 63, 255, 1<<14 - 1, 65535}[rng.Intn(6)]
			e %= []int{64, 256, 1 << 14, 1 << 16}[v-25]
			var l string
			if v&1 == 1 {
				l = lits(1 + rng.Intn(4))
			}
			t.entry(v, e, l)
		}
	}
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
				testDictMinLZ(t, d, blk, src, nil)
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
		testDictMinLZ(t, d, b.block(typ), want, nil)
	}
	corrupt := func(name string, d *Dict, b []byte) {
		t.Helper()
		if _, err := d.Decode(nil, b); err != ErrCorrupt {
			t.Errorf("%s: got %v, want ErrCorrupt", name, err)
		}
		testDictMinLZ(t, d, b, nil, nil)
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
	corrupt("truncated entry number", d, blk[:len(blk)-3])
	corrupt("missing literal", d, append(blk[:len(blk)-2:len(blk)-2], blk[len(blk)-1]))
	short := append([]byte{0}, binary.AppendUvarint(nil, uint64(minLZPhraseBlockType<<24|len(b.out)-cl-1))...)
	_, n := binary.Uvarint(blk[1:])
	corrupt("entry past the end", d, append(short, blk[1+n:]...))
}

// TestDictDecodeMinLZCross decodes copies of 1-70 and 300 bytes that start k bytes before the block, so most continue
// into it (SPEC_DICT.md 2.1), as types 3 and 5: after 0 or 5 literals, and before nothing or 10 copies, which keep
// them in the loops with margins. k 1 and 3 repeat short runs, k the content size copies from its first byte,
// and k one more is before it.
func TestDictDecodeMinLZCross(t *testing.T) {
	content := testDictContent(rand.New(rand.NewSource(1)), 100)
	cl := len(content)
	lengths := []int{300}
	for l := 1; l <= 70; l++ {
		lengths = append(lengths, l)
	}
	for _, k := range []int{1, 2, 3, 4, 15, 16, 17, 63, 64, 65, cl, cl + 1} {
		// Repeats of 1-3 bytes start at the repeat offset, k unless it is past the content.
		d := testPhraseDict(t, content, cl-k, []string{"entry"})
		for _, pre := range []int{0, 5} {
			for _, post := range []int{0, 10} {
				for _, l := range lengths {
					b := newTestDictBlock(d)
					if pre > 0 {
						b.lits(string(content[:pre]))
					}
					valid := true
					if l < 4 {
						b.repeat(l)
					} else {
						b.copy(pre+k, l)
						valid = k <= cl
					}
					for range post {
						b.copy(50, 8)
					}
					if len(b.b) > len(b.out)-cl {
						continue // Larger than its output.
					}
					for _, typ := range []int{minLZDictBlockType, minLZPhraseBlockType} {
						blk, want := b.block(typ), b.out[cl:]
						if !valid {
							want = nil
						}
						// testDictMinLZ skips blocks of other types.
						if got, _, _, err := d.blockHeader(blk); got != typ || err != nil {
							t.Fatalf("block of type %d: type %d, %v", typ, got, err)
						}
						testDictMinLZ(t, d, blk, want, nil)
						testDictReference(t, d, blk, want)
					}
				}
			}
		}
	}
}

// TestDictDecodeMinLZEntryEnd decodes entries of every value, of 0-64 bytes and past the count, after 0-4 fused
// literals and before 0-70 literals, so they end in the last 70 bytes of the output, where the assembly decoders
// copy them exactly. Empty entries after them end some blocks, with input left in the loops with margins.
// A copy from the content comes first, so the blocks are not larger than their output.
func TestDictDecodeMinLZEntryEnd(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	var entries []string
	for _, n := range []int{0, 1, 2, 3, 4, 5, 15, 16, 17, 63, 64} {
		entries = append(entries, string(testDictContent(rng, n)))
	}
	content := testDictContent(rng, 300)
	d := testPhraseDict(t, content, 10, entries)
	lits := string(testDictContent(rng, 70))
	for e := range len(entries) + 1 {
		for v := 25; v <= 28; v++ {
			for ll := range 5 {
				if (v&1 == 1) != (ll > 0) {
					continue
				}
				for _, post := range []int{0, 1, 3, 4, 5, 16, 19, 20, 21, 40, 63, 64, 70} {
					for _, empty := range []int{0, 1, 7} {
						b := newTestDictBlock(d)
						b.copy(len(content), 100)
						b.entry(v, e, lits[:ll])
						if post > 0 {
							b.lits(lits[:post])
						}
						for range empty {
							b.entry(28, 65535, "")
						}
						blk, want := b.block(minLZPhraseBlockType), b.out[len(content):]
						testDictMinLZ(t, d, blk, want, nil)
						testDictReference(t, d, blk, want)
					}
				}
			}
		}
	}
}

// TestDictDecodeMinLZRandom decodes blocks of random operations of every kind (testDictBlock.randOps), with content
// of several sizes, as type 5 and as type 3, where entries are repeats: the reference decoder gives that output.
func TestDictDecodeMinLZRandom(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	n := 300
	if testing.Short() {
		n = 50
	}
	for _, cl := range []int{0, 1, 3, 16, 100, 1000, 70000} {
		d := testPhraseDict(t, testDictContent(rng, cl), cl/2-1, testDictEntries(rng, 300))
		rd := testRefDict(t, d)
		for range n {
			b := newTestDictBlock(d)
			b.randOps(rng, 1+rng.Intn(40))
			// The reference tells the invalid blocks, such as those of type 5 that output nothing.
			for _, typ := range []int{minLZPhraseBlockType, minLZDictBlockType} {
				blk := b.block(typ)
				want, err := reference.DecodeBlockDict(rd, blk)
				switch {
				case err != nil:
					want = nil
				case typ == minLZPhraseBlockType && !bytes.Equal(want, b.out[cl:]):
					t.Fatalf("content %d: reference %d bytes, want %d", cl, len(want), len(b.out)-cl)
				}
				testDictMinLZ(t, d, blk, want, nil)
			}
		}
	}
}

// testSetBlockType returns block b, with its indicator byte, as a block of type typ.
func testSetBlockType(b []byte, typ int) []byte {
	v, n := binary.Uvarint(b[1:])
	return append(binary.AppendUvarint([]byte{0}, uint64(typ)<<24|v&(1<<24-1)), b[1+n:]...)
}

// testDictWords are the words of testDictRecords.
var testDictWords = strings.Fields("alpha beta gamma delta epsilon zeta eta theta iota kappa lambda mu nu xi omicron pi rho sigma tau upsilon phi chi psi omega")

// testDictRecords returns n bytes of text records made from seed. Records of any seed share their
// structure and words, like the data that dictionaries are made for.
func testDictRecords(seed int64, n int) []byte {
	rng := rand.New(rand.NewSource(seed))
	words := testDictWords
	w := func() string { return words[rng.Intn(len(words))] }
	b := make([]byte, 0, n+256)
	for len(b) < n {
		b = fmt.Appendf(b, "{\"id\":%d,\"user\":\"%s_%s\",\"tags\":[\"%s\",\"%s\"],\"score\":%d,\"key\":\"%x\"}\n",
			rng.Intn(1e6), w(), w(), w(), w(), rng.Intn(1000), rng.Uint32())
	}
	return b[:n]
}

// testDictLevels are the levels that Dict.Encode writes MinLZ blocks with. testDictAllLevels adds the SIMD levels.
var (
	testDictLevels    = []int{LevelSuperFast, LevelFastest, LevelBalanced, LevelSmallest, LevelUltra}
	testDictAllLevels = append(testDictLevels, simdLevels...)
)

// testDictAsmLevel reports whether level parses with the assembly SIMD parsers, where there are any.
func testDictAsmLevel(level int) bool {
	return level >= LevelSuperFastSIMD && level <= LevelBalancedSIMD
}

// testDictAsmSame checks that block, which d encoded from src at level, is what the Go SIMD parsers encode,
// if the level has assembly parsers.
func testDictAsmSame(t testing.TB, d *Dict, src, block []byte, level int) {
	t.Helper()
	// The parsers run on the goroutine of the test, so the tests without the race detector compare them.
	if !hasAsm || !testDictAsmLevel(level) || race.Enabled {
		return
	}
	defer func(asm bool) { simdEncAsm = asm }(simdEncAsm)
	simdEncAsm = false
	if g, err := d.Encode(nil, src, level); err != nil || !bytes.Equal(g, block) {
		t.Fatalf("level %d: %d bytes with the Go parsers, %d with the assembly parsers, first difference at %d: %v",
			level, len(g), len(block), matchLen(g[:min(len(g), len(block))], block), err)
	}
}

// testDictCheck checks that block, which d encoded from src at level, is of type 2 or 4 (with a phrase book)
// at SIMD levels, of type 3 or 5 (with a phrase book) at the others, or doesn't use d, and decodes to src.
func testDictCheck(t testing.TB, d *Dict, src, block []byte, level int) {
	t.Helper()
	if len(block) > MaxEncodedLen(len(src)) {
		t.Fatalf("%d bytes encoded to %d", len(src), len(block))
	}
	typ, _, _, err := d.blockHeader(block)
	ok := typ == 0 || typ == simdDictBlockType || typ == simdPhraseBlockType && d.phrases != nil
	if !isSIMDLevel(level) {
		ok = typ == 0 || typ == minLZDictBlockType || typ == minLZPhraseBlockType && d.phrases != nil
	}
	if err != nil || !ok {
		t.Fatalf("block type %d: %v", typ, err)
	}
	got, err := d.Decode(nil, block)
	if err != nil || !bytes.Equal(got, src) {
		t.Fatalf("round trip of %d bytes: %v, mismatch at %d", len(src), err, matchLen(got, src))
	}
	// The other decoders run on the goroutine of the test, so the tests without the race detector check them.
	if race.Enabled {
		return
	}
	if got, err := reference.DecodeBlockDict(testRefDict(t, d), block); err != nil || !bytes.Equal(got, src) {
		t.Fatalf("reference: %v", err)
	}
	testDictMinLZ(t, d, block, src, nil)
}

// testPhraseCheck checks block, which d encoded from src at level, as testDictCheck does. If the level takes entries
// of the phrase book of d, a block of type 5 must have entries, and one of type 3 none, and decode as type 5 too.
// At SIMD levels, a block of type 4 must have entries, and one of type 2 none.
func testPhraseCheck(t testing.TB, d *Dict, src, block []byte, level int) {
	t.Helper()
	testDictCheck(t, d, src, block, level)
	typ, _, body, _ := d.blockHeader(block)
	// Like the other decoders, the entries are checked without the race detector.
	if typ == 0 || !d.usesPhrases(level) || race.Enabled {
		return
	}
	if isSIMDLevel(level) {
		if n := testSIMDEntryOps(t, d, block); (n > 0) != (typ == simdPhraseBlockType) {
			t.Fatalf("block of type %d with %d entries", typ, n)
		}
		return
	}
	if st := testT5Ops(body); (st.entries() > 0) != (typ == minLZPhraseBlockType) {
		t.Fatalf("block of type %d with %d entries", typ, st.entries())
	}
	if typ == minLZDictBlockType {
		if got, err := reference.DecodeBlockDict(testRefDict(t, d), testSetBlockType(block, minLZPhraseBlockType)); err != nil || !bytes.Equal(got, src) {
			t.Fatalf("type 3 as type 5: %v", err)
		}
	}
}

// testOp is an operation of a MinLZ block: ll literals, then a copy of n bytes at offset off, a repeat of n bytes
// if off is 0, or in a block of type 5 entry e, coded with length value v (25-28). A run of literals alone has n 0.
type testOp struct{ ll, off, n, v, e int }

func (o testOp) repeat() bool { return o.v == 0 && o.off == 0 && o.n > 0 }

// testMinLZOps returns the operations of b, the body of a valid MinLZ block, of type 5 if t5.
func testMinLZOps(b []byte, t5 bool) (ops []testOp) {
	le := func(s, n int) (v int) {
		for i := n - 1; i >= 0; i-- {
			v = v<<8 | int(b[s+i])
		}
		return v
	}
	for s := 0; s < len(b); {
		tag := int(b[s])
		var o testOp
		switch tag & 3 {
		case 0:
			v := tag >> 3
			switch {
			case t5 && tag&4 != 0 && v >= 25 && v <= 28:
				n := 1 + (v-23)/2
				o.v, o.e = v, le(s+1, n-1)
				if v&1 != 0 {
					o.ll, o.e = o.e>>(8*n-10)+1, o.e&(1<<(8*n-10)-1)
				}
				s += n + o.ll
			case v < 29:
				o.n, s = v+1, s+1
			default:
				o.n, s = 30+le(s+1, v-28), s+v-27
			}
			if tag&4 == 0 {
				o.ll, o.n = o.n, 0
				s += o.ll
			}
		case 1:
			o.n, o.off = tag>>2&15+4, le(s, 2)>>6+1
			if s += 2; o.n == 19 {
				o.n, s = int(b[s])+18, s+1
			}
		case 2:
			l := tag >> 2
			o.n, o.off, s = l+4, le(s+1, 2)+minCopy2Offset, s+3
			if l > 60 {
				o.n, s = le(s, l-60)+64, s+l-60
			}
		default:
			if tag&4 == 0 {
				o.ll, o.n, o.off = tag>>3&3+1, tag>>5+4, le(s+1, 2)+minCopy2Offset
				s += 3 + o.ll
				break
			}
			val := le(s, 4)
			l := val >> 5 & 63
			o.ll, o.n, o.off, s = val>>3&3, l+4, val>>11+minCopy3Offset, s+4
			if l > 60 {
				o.n, s = le(s, l-60)+64, s+l-60
			}
			s += o.ll
		}
		ops = append(ops, o)
	}
	return ops
}

// testT5Stats counts operations of a MinLZ block of type 5.
type testT5Stats struct {
	// vals has the entry operations by length value 25-28, and lits those by their fused literals.
	vals [4]int
	lits [5]int
	// split has the repeats right after a repeat.
	split int
}

func (s testT5Stats) entries() int { return s.vals[0] + s.vals[1] + s.vals[2] + s.vals[3] }

// testT5Ops counts the operations of b, the body of a valid MinLZ block of type 5.
func testT5Ops(b []byte) (st testT5Stats) {
	var prev testOp
	for _, o := range testMinLZOps(b, true) {
		if o.v != 0 {
			st.vals[o.v-25]++
			st.lits[o.ll]++
		}
		if o.repeat() && prev.repeat() {
			st.split++
		}
		prev = o
	}
	return st
}

// testSIMDEntryOps returns the number of entry operations of block, a block of d, which the reference decoder walks.
func testSIMDEntryOps(t testing.TB, d *Dict, block []byte) (n int) {
	t.Helper()
	if _, err := reference.WalkBlockDict(testRefDict(t, d), block, &reference.DictWalker{Entry: func(_, _ int) { n++ }}); err != nil {
		t.Fatal("reference:", err)
	}
	return n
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
// encode them alike, as each starts the block from the same tables. So do the Go and the assembly SIMD parsers.
func TestDictEncode(t *testing.T) {
	defer func(s int) { dictSetup = s }(dictSetup)
	defer func(asm bool) { simdEncAsm = asm }(simdEncAsm)
	content := testDictRecords(1, MaxDictContentSize)
	newDict := func(content []byte, repeat int) *Dict {
		d, err := NewDict(content, repeat)
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	withTables := func(content []byte, repeat int) *Dict {
		d, _ := testSIMDDict(t, content, repeat, testFullTables(), nil)
		return d
	}
	dicts := []struct {
		name string
		d    *Dict
	}{
		{"empty", newDict(nil, -1)},
		{"empty-tables", withTables(nil, -1)},
		{"small", newDict(content[:300], 280)},
		{"small-tables", withTables(content[:300], -1)},
		{"128K", newDict(content, -1)},
		{"128K-repeat", newDict(content, MaxDictContentSize-100)},
		{"128K-repeat-tables", withTables(content, 1000)},
	}
	if race.Enabled {
		// The encoders run on the goroutine of the test, so the tests without the race detector take the other dictionaries.
		dicts = dicts[len(dicts)-1:]
	}
	recs := testDictRecords(2, MaxBlockSize)
	maxSize := func(level int) int {
		switch ultra := level == LevelUltra || level == LevelUltraSIMD; {
		case ultra && race.Enabled:
			return 16 << 10
		// The SIMD parsers have one size class over 64 KB, which the content of 128 KB reaches.
		case ultra && testing.Short(), race.Enabled && isSIMDLevel(level):
			return 64 << 10
		case ultra:
			return 1 << 20
		case race.Enabled || testing.Short() && (level == LevelSmallest || level == LevelSmallestSIMD):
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
			for _, level := range testDictAllLevels {
				if n > maxSize(level) {
					continue
				}
				setups := []int{dictSetupDefault, dictSetupC, dictSetupA, dictSetupF, dictSetupB}
				if level == LevelUltra || level == LevelUltraSIMD {
					// The snapshot of the tree, copied or restored, must give what inserting the content gives.
					setups = []int{dictSetupC, dictSetupA, dictSetupF}
				}
				if race.Enabled {
					// That the setups encode alike needs no race detector, and the tests without it check it.
					setups = setups[:1]
				}
				// Setup B encodes unlike the others, so blocks compare with the first of the setups that take it or not.
				var first, firstGo [2][]byte
				var def []byte
				for _, setup := range setups {
					dictSetup = setup
					g := 0
					if dictSetupFor(level, n) == dictSetupB {
						g = 1
					}
					name := fmt.Sprintf("%s, %d bytes, level %d, setup %d:", dc.name, n, level, setup)
					b, err := d.Encode(nil, src, level)
					if err != nil {
						t.Fatal(name, err)
					}
					testDictCheck(t, d, src, b, level)
					if def == nil {
						def = b
					}
					if first[g] == nil {
						first[g] = b
					} else if !bytes.Equal(b, first[g]) {
						t.Error(name, "differs from the first setup")
					}
					if hasAsm && testDictAsmLevel(level) {
						simdEncAsm = false
						g, _ := d.Encode(nil, src, level)
						simdEncAsm = true
						if !bytes.Equal(g, b) {
							t.Error(name, "differs with the Go parsers")
						}
					}
					if level > LevelBalanced || cl == 0 || n < minNonLiteralBlockSize {
						continue
					}
					b = testDictEncodeGo(d, src, level)
					testDictCheck(t, d, src, b, level)
					if firstGo[g] == nil {
						firstGo[g] = b
					} else if !bytes.Equal(b, firstGo[g]) {
						t.Error(name, "differs from the first setup in Go")
					}
				}
				if cl == MaxDictContentSize && n == 1<<10 {
					plain, _ := Encode(nil, src, level)
					if len(def) >= len(plain) {
						t.Errorf("%s, level %d: %d bytes with the dictionary, %d without", dc.name, level, len(def), len(plain))
					}
				}
			}
		}
	}
}

// TestDictEncodeTooLarge checks that blocks that don't fit after the content give ErrTooLarge at every kind of level,
// also where the sizes add up to more than an int holds.
func TestDictEncodeTooLarge(t *testing.T) {
	d, err := NewDict(testDictRecords(1, 64<<10), -1)
	if err != nil {
		t.Fatal(err)
	}
	src := make([]byte, MaxBlockSize-len(d.content)+1)
	for _, level := range []int{LevelSuperFast, LevelBalanced, LevelFastestSIMD} {
		if _, err := d.Encode(nil, src, level); err != ErrTooLarge {
			t.Errorf("level %d, %d bytes: %v", level, len(src), err)
		}
	}
	// A slice that long, on a smaller allocation, fails pointer-checked builds (-d=checkptr).
	c := len(d.content)
	if dictBlockFits(c, math.MaxInt-c/2) || dictBlockFits(c, MaxBlockSize-c+1) || !dictBlockFits(c, MaxBlockSize-c) {
		t.Error("dictBlockFits is wrong at the limits")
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
		testDictCheck(t, d, src, b, level)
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
	levels := []int{LevelSuperFast, LevelFastest, LevelBalanced, LevelSmallest, LevelUltra, LevelSuperFastSIMD, LevelFastestSIMD,
		LevelBalancedSIMD, LevelSmallestSIMD, LevelUltraSIMD, LevelFastestSIMD | LevelSIMDDelta}
	want := make([][]byte, len(levels)*len(srcs))
	for i := range want {
		if want[i], err = d.Encode(nil, srcs[i%len(srcs)], levels[i/len(srcs)]); err != nil {
			t.Fatal(err)
		}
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

// TestDictParserClasses checks what the proofs take for granted of the tables of the SIMD parsers in assembly with a dictionary: classOf and classB in contract_lean.go.
func TestDictParserClasses(t *testing.T) {
	if want := [6]int{8, 14, 21, 31, 32, 33}; dictSIMDClasses[1] != want {
		t.Errorf("classes %v, want %v", dictSIMDClasses[1], want)
	}
	for k, want := range [6]int{32768, 131072, 589824, 16384, 32768, 147456} {
		cl, kind, size := &dictClasses[dictSIMDClasses[1][k]], uint8(dictB32), 4
		if k >= 3 {
			kind, size = dictB16, 2
		}
		n := size << cl.tabs[0].bits
		if cl.tabs[1].bits != 0 {
			n += size << cl.tabs[1].bits
		}
		if cl.kind != kind || n != want {
			t.Errorf("parser %d: kind %d and %d bytes, want %d and %d", k, cl.kind, n, kind, want)
		}
	}
	for i, sizes := range [2][4]int{{512, 1024, 4096, 8192}, {4608, 10240, 36864, 73728}} {
		for c, want := range sizes {
			b := dictBClasses[dictBFastestSIMD+i][c].bits
			n := 1 << b[0]
			if b[1] != 0 {
				n += 1 << b[1]
			}
			if b[0] >= 32 || b[1] >= 32 || n != want {
				t.Errorf("level %d, class %d: bits %v, want %d entries", dictBFastestSIMD+i, c, b, want)
			}
			// The tables of phrases take the same bits.
			keys := [2][4][2]uint8{{{9}, {10}, {12}, {13}}, {{12, 9}, {13, 11}, {15, 12}, {16, 13}}}[i][c]
			if h := dictBClasses[dictBFastestSIMD+i][c].hash; b != keys || h < 4 || h > 8 {
				t.Errorf("level %d, class %d: bits %v and a hash of %d bytes, want bits %v", dictBFastestSIMD+i, c, b, h, keys)
			}
		}
	}
}

// TestDictClassTables checks dictClasses against the encoders: after a block with setup C, every position
// in the tables of a size class hashes to its slot as dictClasses says. Masters and the restore of setup F
// hash the same way. On one P with the GC off, the pool returns the tables of the last block.
func TestDictClassTables(t *testing.T) {
	// The proofs take this for granted of the classes with byte arrays: shaped in contract_lean.go.
	for c, cl := range dictClasses {
		for i, tab := range cl.tabs {
			if cl.kind >= dictB16 && (i == 0 || tab.bits != 0) && (tab.bits < 8 || tab.bits > 17 || tab.hash < 4 || tab.hash > 8) {
				t.Errorf("class %d, table %d: %d bits, hash of %d bytes", c, i, tab.bits, tab.hash)
			}
		}
	}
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
			// SIMD levels with delta literals parse in Go, the others in assembly where there is any.
			for _, level := range []int{LevelSuperFast, LevelFastest, LevelBalanced, LevelSuperFastSIMD, LevelFastestSIMD, LevelBalancedSIMD,
				LevelSuperFastSIMD | LevelSIMDDelta, LevelFastestSIMD | LevelSIMDDelta, LevelBalancedSIMD | LevelSIMDDelta} {
				runtime.GC()
				if _, err := d.Encode(nil, src, level); err != nil {
					t.Fatal(err)
				}
				if !isSIMDLevel(level) {
					testDictEncodeGo(d, src, level)
				}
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
	want := dictBest + 3
	if hasAsm {
		want += 3*7 + 3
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
// also for small blocks into a dst of MaxEncodedLen bytes, and that a stored block takes only its output.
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
		for _, level := range testDictAllLevels {
			if _, err := d.Encode(dst, recs[:n], level); err != nil {
				t.Fatal(err)
			}
			if a := testing.AllocsPerRun(5, func() { d.Encode(dst, recs[:n], level) }); a != 0 {
				t.Errorf("size %d level %d: %v allocations", n, level, a)
			}
		}
	}
	// The stored block goes where the encoder tried, which a nil dst makes one allocation.
	src := testRandBytes(rand.New(rand.NewSource(1)), 64<<10)
	for _, level := range testDictAllLevels {
		if b, err := d.Encode(nil, src, level); err != nil || !bytes.Equal(b, encodeUncompressed(nil, src)) {
			t.Fatalf("level %d: not stored (%v)", level, err)
		}
		if a := testing.AllocsPerRun(5, func() { d.Encode(nil, src, level) }); a != 1 {
			t.Errorf("stored, level %d: %v allocations", level, a)
		}
	}
}

// TestDictEncodeSmallFirst checks that a first block of up to simdMinSaving bytes, which no SIMD block saves
// enough of, is stored without building the tables of a fresh dictionary.
func TestDictEncodeSmallFirst(t *testing.T) {
	content, src := testDictRecords(1, 64<<10), testDictRecords(2, simdMinSaving)
	dst := make([]byte, MaxEncodedLen(simdMinSaving))
	for _, level := range simdLevels {
		for _, n := range []int{minNonLiteralBlockSize, 32, simdMinSaving} {
			// AllocsPerRun warms up with the first dictionary, and counts the first use of the second.
			ds := []*Dict{testPhraseDict(t, content, 0, testDictRecordEntries()), testPhraseDict(t, content, 0, testDictRecordEntries())}
			var got []byte
			var err error
			a := testing.AllocsPerRun(1, func() {
				got, err = ds[0].Encode(dst, src[:n], level)
				ds = ds[1:]
			})
			if err != nil || !bytes.Equal(got, encodeUncompressed(nil, src[:n])) {
				t.Fatalf("level %d, %d bytes: not stored (%v)", level, n, err)
			}
			if a != 0 {
				t.Errorf("level %d, %d bytes: %v allocations", level, n, a)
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
// which F leaves in the state of the masters, and setup B must clear.
func TestDictEncodeHistory(t *testing.T) {
	if race.Enabled {
		t.Skip("one goroutine checks what the pools return, and sync.Pool drops items with -race")
	}
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	defer func(s int) { dictSetup = s }(dictSetup)
	recs := testDictRecords(2, 6<<20)
	sizes := []int{100, 5000, 70 << 10, 600 << 10}
	if testing.Short() {
		sizes = sizes[:3]
	}
	checked := 0
	setups := []int{dictSetupC, dictSetupA, dictSetupF, dictSetupB}
	for _, setup := range setups {
		dictSetup = setup
		for _, level := range testDictAllLevels {
			ultra := level == LevelUltra || level == LevelUltraSIMD
			// Small content keeps small blocks in the small size classes.
			for _, content := range [][]byte{testDictRecords(1, 2<<10), testDictRecords(1, 100<<10)} {
				for _, n := range sizes {
					if ultra && n > 64<<10 {
						continue
					}
					// The GC is off: free the dictionaries and their tables of the last size.
					runtime.GC()
					testDictHistory(t, content, recs, n, level, &checked)
				}
			}
		}
	}
	if checked == 0 {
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
			testDictMinLZ(t, d, b, src, nil)
		}
		b := testEncodeDict(d, src)
		if b[1] == 0 {
			continue // Stored.
		}
		for _, typ := range []int{minLZDictBlockType, minLZPhraseBlockType} {
			if got, err := reference.DecodeBlockDict(rd, testSetBlockType(b, typ)); err != nil || !bytes.Equal(got, src) {
				t.Fatalf("src %d, type %d: reference %v", i, typ, err)
			}
			testDictMinLZ(t, d, testSetBlockType(b, typ), src, nil)
		}
	}
}

// testPhraseDict returns a dictionary of content with a phrase book of entries, and the repeat position rep unless it is negative.
func testPhraseDict(t testing.TB, content []byte, rep int, entries []string) *Dict {
	t.Helper()
	flags, parts := byte(dictFlagPhrases), [][]byte(nil)
	if rep >= 0 {
		flags |= dictFlagRepeat
		parts = append(parts, binary.AppendUvarint(nil, uint64(rep)))
	}
	parts = append(parts, testSection(encodeUncompressed(nil, testPhraseBook(entries...))), encodeUncompressed(nil, content))
	d, err := ParseDict(testWithComment(testDictBytes(flags, parts...), encodeUncompressed(nil, []byte(testComment))))
	if err != nil {
		t.Fatal(err)
	}
	return d
}

// testDictRecordEntries returns a phrase book for testDictRecords: the parts of the records between their values,
// and words with what follows them.
func testDictRecordEntries() []string {
	ents := []string{`,"user":"`, `","tags":["`, `"],"score":`, `,"key":"`, "\"}\n{\"id\":"}
	for _, w := range testDictWords {
		ents = append(ents, w+`","`, `_`+w+`","tags":["`)
	}
	for _, a := range testDictWords {
		for _, b := range testDictWords {
			ents = append(ents, `"`+a+`_`+b+`","tags":["`)
		}
	}
	return ents
}

// testRandBytes returns n random bytes.
func testRandBytes(rng *rand.Rand, n int) []byte {
	b := make([]byte, n)
	rng.Read(b)
	return b
}

// testDictPhraseLevels are the levels that take entries of phrase books by default.
var testDictPhraseLevels = []int{LevelFastest, LevelBalanced, LevelSmallest, LevelUltra, LevelSuperFastSIMD, LevelFastestSIMD, LevelBalancedSIMD, LevelSmallestSIMD, LevelUltraSIMD}

// testPhraseKeys are the sets of phraseKeys that the tests take at the fast levels.
var testPhraseKeys = []uint8{keyS0, keyS0 | keyS1 | keyS2, keyS0 | keyStart, keyLong, keyS0 | keyLong | keyStart}

// TestDictEncodePhrases checks blocks of dictionaries with a phrase book at every level, with sets of phraseKeys
// at the fast levels and every table setup: they decode as testDictCheck checks, the setups encode alike,
// and the assembly encoders and parsers as the Go ones.
func TestDictEncodePhrases(t *testing.T) {
	defer func(s int, k [LevelBalancedSIMD + 2]uint8) { dictSetup, phraseKeys = s, k }(dictSetup, phraseKeys)
	defaults := phraseKeys
	content := testDictRecords(1, 32<<10)
	dicts := []struct {
		name string
		d    *Dict
	}{
		{"records", testPhraseDict(t, content, 30<<10, testDictRecordEntries())},
		{"no content", testPhraseDict(t, nil, -1, testDictRecordEntries())},
		{"all lengths", testPhraseDict(t, content[:3000], 2000, testDictEntries(rand.New(rand.NewSource(1)), 300))},
		{"no entries", testPhraseDict(t, content, -1, nil)},
	}
	recs := testDictRecords(2, 1<<20)
	sizes := []int{16, 17, 100, 1 << 10, 4 << 10, 64 << 10}
	if !testing.Short() && !race.Enabled {
		sizes = append(sizes, 1<<20)
	}
	ents := map[int]int{}
	for _, dc := range dicts {
		d := dc.d
		for _, n := range sizes {
			src := recs[:n]
			for _, level := range testDictAllLevels {
				keys, l := []uint8{0}, level
				if l > 0 {
					l &^= LevelSIMDDelta
				}
				fastSIMD := l == LevelSuperFastSIMD || l == LevelFastestSIMD || l == LevelBalancedSIMD
				if level <= LevelBalanced || fastSIMD {
					// The defaults first, which the assembly takes.
					keys = append([]uint8{defaults[l+1]}, testPhraseKeys...)
					if race.Enabled {
						keys = keys[:1]
					}
				}
				for _, p := range keys {
					t.Run(fmt.Sprintf("%s/%d/level%d/keys%d", dc.name, n, level, p), func(t *testing.T) {
						if level <= LevelBalanced || fastSIMD {
							phraseKeys[l+1] = p
						}
						setups := []int{dictSetupC, dictSetupA, dictSetupF}
						if race.Enabled {
							setups = setups[:1]
						}
						var first []byte
						for _, setup := range setups {
							dictSetup = setup
							b, err := d.Encode(nil, src, level)
							if err != nil {
								t.Fatal(err)
							}
							testPhraseCheck(t, d, src, b, level)
							testDictAsmSame(t, d, src, b, level)
							// As testDictAsmSame, the comparisons of Go and assembly need no race detector.
							if level <= LevelBalanced && !race.Enabled {
								if g, a, ge, ae := testDict5Blocks(d, src, level); ge != ae || !bytes.Equal(g, a) {
									t.Errorf("setup %d: %d bytes in Go, %d in assembly, entries %v %v", setup, len(g), len(a), ge, ae)
								}
							}
							if first == nil {
								first = b
								if typ, _, _, _ := d.blockHeader(b); typ >= simdPhraseBlockType {
									ents[level]++
								}
							} else if !bytes.Equal(b, first) {
								t.Errorf("setup %d differs from the first", setup)
							}
						}
						// Setup B, which encodes unlike the others, in Go and assembly alike.
						if dictBMaxFor(level) >= 0 && n <= dictBLimit {
							dictSetup = dictSetupB
							b, err := d.Encode(nil, src, level)
							if err != nil {
								t.Fatal(err)
							}
							testPhraseCheck(t, d, src, b, level)
							testDictAsmSame(t, d, src, b, level)
							if level > LevelBalanced || race.Enabled {
								return
							}
							if g, a, ge, ae := testDict5Blocks(d, src, level); ge != ae || !bytes.Equal(g, a) {
								t.Errorf("setup B: %d bytes in Go, %d in assembly, entries %v %v", len(g), len(a), ge, ae)
							}
						}
					})
				}
			}
		}
	}
	for _, level := range testDictPhraseLevels {
		if ents[level] == 0 {
			t.Errorf("level %d wrote no blocks with entries", level)
		}
	}
}

// TestDictEncodePhrasesLarge checks blocks of type 5 at the MinLZ levels in the classes of setup A for up to 512K, 2M and 8M:
// they decode, and the assembly encoders write the blocks of the Go ones.
// After more than 64 KiB of literals, whose header takes 4 bytes, entries of 7 bytes save nothing and those of 8 bytes
// save a byte. The largest block repeats its start further back than a copy reaches.
func TestDictEncodePhrasesLarge(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	// Entries 0-255 don't occur, so the others take 3 bytes after the literals.
	entries := make([]string, 256)
	for i := range entries {
		entries[i] = string(testRandBytes(rng, 8))
	}
	entries = append(entries, testDictRecordEntries()...)
	src := testDictRecords(3, 64<<10)
	var ends []int
	for i := range 30 {
		// The search steps less than 1200 bytes at a time here, so it probes the entries of w.
		r, w, n := testRandBytes(rng, 70000), testRandBytes(rng, 1200), 7+i%2
		for j := 0; j+n <= len(w); j++ {
			entries = append(entries, string(w[j:j+n]))
		}
		src = append(append(append(src, r...), w...), r[:8<<10]...)
		ends = append(ends, len(src))
	}
	src = append(src, src[:64<<10]...)
	blocks := [][]byte{src[:ends[3]], src[:ends[7]]}
	if !testing.Short() && !race.Enabled {
		blocks = append(blocks, src)
	}
	d := testPhraseDict(t, testDictRecords(1, 32<<10), -1, entries)
	for _, src := range blocks {
		for _, level := range []int{LevelSuperFast, LevelFastest, LevelBalanced} {
			b, err := d.Encode(nil, src, level)
			if err != nil {
				t.Fatal(err)
			}
			testPhraseCheck(t, d, src, b, level)
			if g, a, ge, ae := testDict5Blocks(d, src, level); ge != ae || !bytes.Equal(g, a) {
				t.Errorf("level %d, %d bytes: %d bytes in Go, %d in assembly, first difference at %d, entries %v %v",
					level, len(src), len(g), len(a), matchLen(g[:min(len(g), len(a))], a), ge, ae)
			}
		}
	}
}

// TestDictPhraseChains checks the index of Smallest and Ultra against the entries: a walk looks at the first phraseChainMax
// entries of the hash of 4 bytes, longest first, then lowest number first, and longest returns the first that is there.
// The book has a chain longer than phraseChainMax, entries of every length, and first bytes that share hashes.
// TestDictEncodeEntryFirst checks that LevelSmallest and LevelUltra take an entry at the start of a block
// of a dictionary without content, where no copy can start.
func TestDictEncodeEntryFirst(t *testing.T) {
	ent := make([]byte, dictMaxEntry)
	for i := range ent {
		ent[i] = byte(i + 1)
	}
	d := testPhraseDict(t, nil, -1, []string{string(ent)})
	recs := testDictRecords(1, 4<<10)
	for _, level := range []int{LevelSmallest, LevelUltra} {
		rest, err := d.Encode(nil, recs, level)
		if err != nil {
			t.Fatal(err)
		}
		for _, src := range [][]byte{ent, slices.Concat(ent, recs)} {
			b, err := d.Encode(nil, src, level)
			if err != nil {
				t.Fatal(err)
			}
			testPhraseCheck(t, d, src, b, level)
			if want := 8 + len(rest)*(len(src)-len(ent))/len(recs); len(b) > want {
				t.Errorf("level %d, %d bytes: %d bytes, want at most %d", level, len(src), len(b), want)
			}
		}
	}
}

func TestDictPhraseChains(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	ents := testDictEntries(rng, 2000)
	for i := range 100 {
		ents = append(ents, "abcd"+string(testDictContent(rng, i%61)))
	}
	d := testPhraseDict(t, nil, -1, ents)
	c, p := d.phrases.chainIndex(), d.phrases
	// chains has the entries of each hash, longest first, then by number.
	chains := map[uint32][]int{}
	for i := range p.count {
		if p.dir[i]>>24 >= phraseMinEntry {
			h := hash4(load64(p.buf, int(p.dir[i]&(1<<24-1))), c.bits)
			chains[h] = append(chains[h], i)
		}
	}
	for _, w := range chains {
		slices.SortStableFunc(w, func(x, y int) int { return int(p.dir[y]>>24) - int(p.dir[x]>>24) })
	}
	want := func(cv uint64) []int {
		w := chains[hash4(cv, c.bits)]
		return w[:min(len(w), phraseChainMax)]
	}
	var src []byte
	for range 3000 {
		if e := ents[rng.Intn(len(ents))]; rng.Intn(4) > 0 {
			src = append(src, e[:rng.Intn(len(e)+1)]...)
		} else {
			src = append(src, testDictContent(rng, rng.Intn(10))...)
		}
	}
	for at := 0; at+8 <= len(src); at++ {
		cv := load64(src, at)
		w, ch := want(cv), c.chain(cv)
		if len(w) != len(ch) {
			t.Fatalf("position %d: walk of %d entries, want %d", at, len(ch), len(w))
		}
		idx, n := 0, 0
		for k, i := range w {
			if e := &ch[k]; int(e.idx) != i || int(e.n) != int(p.dir[i]>>24) || e.off != p.dir[i]&(1<<24-1) {
				t.Fatalf("position %d: entry %d of the walk is %d, want %d", at, k, e.idx, i)
			}
			if l := int(p.dir[i] >> 24); n == 0 && at+l <= len(src) && bytes.HasPrefix(src[at:], p.buf[p.dir[i]&(1<<24-1):][:l]) {
				idx, n = i, l
			}
		}
		if gi, gn := c.longest(src, at); gi != idx || gn != n {
			t.Fatalf("position %d: longest is entry %d of %d bytes, want %d of %d", at, gi, gn, idx, n)
		}
	}
}

// TestDictEncodePhrasesConcurrent checks that goroutines that share a dictionary with a phrase book encode as one does,
// also while they build its indexes.
func TestDictEncodePhrasesConcurrent(t *testing.T) {
	content := testDictRecords(1, 32<<10)
	recs := testDictRecords(2, 64<<10)
	srcs := [][]byte{recs[:100], recs[100:5000], recs[5000:]}
	d := testPhraseDict(t, content, 1000, testDictRecordEntries())
	want := make([][]byte, len(testDictLevels)*len(srcs))
	for i := range want {
		var err error
		if want[i], err = d.Encode(nil, srcs[i%len(srcs)], testDictLevels[i/len(srcs)]); err != nil {
			t.Fatal(err)
		}
	}
	d = testPhraseDict(t, content, 1000, testDictRecordEntries())
	var wg sync.WaitGroup
	for g := range 4 {
		wg.Go(func() {
			for j := range want {
				i := (j + g*5) % len(want)
				if got, _ := d.Encode(nil, srcs[i%len(srcs)], testDictLevels[i/len(srcs)]); !bytes.Equal(got, want[i]) {
					t.Errorf("level %d, block %d differs", testDictLevels[i/len(srcs)], i%len(srcs))
				}
			}
		})
	}
	wg.Wait()
}

// TestDictEncodeEntryForms checks that Smallest and Ultra write every form of entry operation (SPEC_DICT.md 2.5):
// entries numbered below 64, 256 and 16384 and above, after 0 to 6 literals. No match covers them.
func TestDictEncodeEntryForms(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	entries := make([]string, 1<<14+64)
	for i := range entries {
		entries[i] = string(testRandBytes(rng, 12))
	}
	d := testPhraseDict(t, testDictRecords(1, 4<<10), -1, entries)
	var src []byte
	firsts := []int{0, 64, 256, 1 << 14}
	for i := range 240 {
		src = append(src, testRandBytes(rng, i%7)...)
		src = append(src, entries[firsts[i%4]+i/4]...)
	}
	for _, level := range testDictLevels {
		b, err := d.Encode(nil, src, level)
		if err != nil {
			t.Fatal(err)
		}
		testPhraseCheck(t, d, src, b, level)
		_, _, body, _ := d.blockHeader(b)
		st := testT5Ops(body)
		if level == LevelSuperFast {
			continue
		}
		// The fast levels take setup B, in Go and assembly alike.
		if level <= LevelBalanced {
			if g, a, ge, ae := testDict5Blocks(d, src, level); ge != ae || !bytes.Equal(g, a) {
				t.Errorf("level %d: %d bytes in Go, %d in assembly, entries %v %v", level, len(g), len(a), ge, ae)
			}
		}
		// Fastest searches every 3 bytes, so its entries don't follow every number of literals.
		if level == LevelFastest {
			continue
		}
		for v, n := range st.vals {
			if n == 0 {
				t.Errorf("level %d: no entries of value %d", level, v+25)
			}
		}
		for ll := 1; ll <= 4; ll++ {
			if st.lits[ll] == 0 {
				t.Errorf("level %d: no entries with %d fused literals", level, ll)
			}
		}
	}
}

// TestDictEncodeRepeatT5 checks that blocks of type 5 have no repeats of 26-29 bytes, which take two operations,
// and that blocks of type 3 of a dictionary with a phrase book have none either (testDictCheck).
func TestDictEncodeRepeatT5(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	entry := string(testRandBytes(rng, 16))
	// After an entry and 100 random bytes, each byte is the byte 100 before it, but for one every 27-30:
	// a literal, then a repeat of 26-29 bytes.
	src := append([]byte(entry), testRandBytes(rng, 100)...)
	for i := range 300 {
		src = append(src, ^src[len(src)-100])
		for range 26 + i%4 {
			src = append(src, src[len(src)-100])
		}
	}
	for _, book := range []string{entry, "not in the block"} {
		d := testPhraseDict(t, testDictRecords(1, 4<<10), -1, []string{book})
		for _, level := range testDictLevels {
			b, err := d.Encode(nil, src, level)
			if err != nil {
				t.Fatal(err)
			}
			testPhraseCheck(t, d, src, b, level)
			typ, _, body, _ := d.blockHeader(b)
			if level >= LevelSmallest && book == entry && typ != minLZPhraseBlockType {
				t.Errorf("level %d: block type %d", level, typ)
			}
			if st := testT5Ops(body); typ == minLZPhraseBlockType && st.split == 0 {
				t.Errorf("level %d: no repeats of 26-29 bytes", level)
			}
		}
	}
}

// TestDictEmitT5 checks the emitters of blocks of type 5 with both decoders, and their sizes with the costs the encoders use.
func TestDictEmitT5(t *testing.T) {
	d := testPhraseDict(t, testDictRecords(1, 70000), -1, testDictEntries(rand.New(rand.NewSource(1)), 300))
	b := newTestDictBlock(d)
	lits := "0123456"
	for _, e := range []int{0, 63, 64, 255, 256, 299, 300, 1<<14 - 1, 1 << 14, 65534} {
		for ll := range len(lits) {
			b.emit(func(dst []byte) int {
				n := emitEntry(dst, []byte(lits[:ll]), e)
				if n != entryCost(ll, e)+ll {
					t.Errorf("entry %d after %d literals: %d bytes, costs %d", e, ll, n, entryCost(ll, e)+ll)
				}
				return n
			})
			b.out = append(b.out, lits[:ll]...)
			if en := d.phrases.dir[e]; e < d.phrases.count {
				b.out = append(b.out, d.phrases.buf[en&(1<<24-1):][:en>>24]...)
			}
		}
	}
	b.copy(1000, 4)
	for l := range 300 {
		b.emit(func(dst []byte) int {
			n := emitRepeatT5(dst, l+1)
			if n != emitRepeatSizeT5(l+1) {
				t.Errorf("repeat of %d bytes: %d bytes, costs %d", l+1, n, emitRepeatSizeT5(l+1))
			}
			return n
		})
		b.copyAt(b.rep, l+1)
	}
	for _, off := range []int{minCopy2Offset, 1000, maxCopy2Offset} {
		for l := 4; l < 300; l += 1 + l/40 {
			for ll := 1; ll <= maxCopy2Lits; ll++ {
				b.emit(func(dst []byte) int {
					n := emitCopyLits2T5(dst, []byte(lits[:ll]), off, l)
					if n != phraseCopyCost(ll, off, l)+ll {
						t.Errorf("copy of %d bytes at %d after %d literals: %d bytes, costs %d", l, off, ll, n, phraseCopyCost(ll, off, l)+ll)
					}
					return n
				})
				b.out = append(b.out, lits[:ll]...)
				b.copyAt(off, l)
			}
		}
	}
	blk := b.block(minLZPhraseBlockType)
	want := b.out[len(d.content):]
	if got, err := d.Decode(nil, blk); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("decode: %v, mismatch at %d", err, matchLen(got, want))
	}
	testDictReference(t, d, blk, want)
	testDictMinLZ(t, d, blk, want, nil)
}

// testDictHistory checks that a block of n bytes encodes the same after other blocks as first.
// With setup F, it also checks the tables and the heads of the trees in the pools, and counts them in checked.
func testDictHistory(t *testing.T, content, recs []byte, n, level int, checked *int) {
	t.Helper()
	b := recs[:n]
	fresh, _ := NewDict(content, 1000)
	want, err := fresh.Encode(nil, b, level)
	if err != nil {
		t.Fatal(err)
	}
	d, _ := NewDict(content, 1000)
	// Blocks of other sizes write other slots.
	for i, m := range []int{n, 3 * n, n / 3, n} {
		if _, err := d.Encode(nil, recs[(i+1)<<20:][:m], level); err != nil {
			t.Fatal(err)
		}
	}
	got, err := d.Encode(nil, b, level)
	if err != nil {
		t.Fatal(err)
	}
	name := fmt.Sprintf("setup %d, level %d, content %d, %d bytes:", dictSetup, level, len(content), n)
	if !bytes.Equal(got, want) {
		t.Error(name, "the block differs after others")
	}
	if dictSetup == dictSetupF {
		*checked += testDictMasters(t, d, name)
	}
}

// testDictMasters checks that the tables of setup F in the pools of d are as the masters, and the heads of the
// trees of the Ultra levels as the snapshots, and returns how many it checked. On one P with the GC off,
// the pools return the tables of the last block.
func testDictMasters(t *testing.T, d *Dict, name string) (checked int) {
	t.Helper()
	for c := range dictClasses {
		tabs := &d.encoder().tabs[c]
		if w, _ := tabs.clean.Get().(*dictWork); w != nil {
			if !testDictTablesEqual(w, d.dictMaster(c)) {
				t.Errorf("%s class %d: tables differ from the masters", name, c)
			}
			tabs.clean.Put(w)
			checked++
		}
	}
	for i := range d.encoder().ultra {
		s := &d.encoder().ultra[i]
		if h, _ := s.heads.Get().(*[]uint32); h != nil {
			if !slices.Equal(*h, s.hash) {
				t.Errorf("%s heads of %d bits: differ from the snapshot", name, i)
			}
			s.heads.Put(h)
			checked++
		}
	}
	return checked
}

// TestDictRestoreMasters checks that setup F leaves the tables as the masters after every block, at every level,
// which covers every size class: blocks of up to replayMax bytes restore the slots of their positions,
// and larger ones copy the masters. A slot that the restore misses keeps a position of the block, which only shows
// as worse compression, or as a match past the end of a later block. The blocks have sizes just below, at and above
// the replayMax of each class, up to 64 KiB with -short, and small ones, after content of sizes that take each class.
// On one P with the GC off, the pools return the tables of the last block, so dictRun needs no hook for the test.
func TestDictRestoreMasters(t *testing.T) {
	if race.Enabled {
		t.Skip("one goroutine checks what the pools return, and sync.Pool drops items with -race")
	}
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	defer func(s int) { dictSetup = s }(dictSetup)
	dictSetup = dictSetupF
	sizes := []int{1, 9, 100}
	for _, c := range dictClasses {
		if c.replayMax <= 64<<10 || !testing.Short() {
			sizes = append(sizes, c.replayMax-1, c.replayMax, c.replayMax+1)
		}
	}
	slices.Sort(sizes)
	sizes = slices.Compact(sizes)
	recs := testDictRecords(2, 2<<20)
	checked := 0
	// The assembly encoders have classes for content and block of up to 1K, 4K, 16K, 64K and 512K,
	// the Go encoders for up to 64K and more.
	contents := []int{300, 2 << 10, 8 << 10, 32 << 10, 100 << 10}
	for _, cl := range contents {
		content := testDictRecords(1, cl)
		plain, err := NewDict(content, cl/2)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range []*Dict{plain, testPhraseDict(t, content, cl/2, testDictRecordEntries())} {
			for _, level := range testDictAllLevels {
				ultra := level == LevelUltra || level == LevelUltraSIMD
				for i, n := range sizes {
					// Ultra is slow on large blocks, for which it copies the heads instead of restoring them.
					if ultra && n > 64<<10 {
						continue
					}
					if _, err := d.Encode(nil, recs[i<<10:][:n], level); err != nil {
						t.Fatal(err)
					}
					checked += testDictMasters(t, d, fmt.Sprintf("level %d, content %d, phrases %t, %d bytes:", level, cl, d.phrases != nil, n))
				}
				// The GC is off: free the outputs.
				runtime.GC()
			}
		}
	}
	if checked == 0 {
		t.Error("no tables of setup F came back")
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
	// A SIMD block stores the comment.
	comment, err := Encode(nil, []byte(strings.Repeat(testComment, 20)), LevelBalancedSIMD)
	if err != nil {
		t.Fatal(err)
	}
	d, err := ParseDict(testWithComment(testDictBytes(flags, append(parts, encodeUncompressed(nil, content))...), comment))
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

// testDictDecode decodes block with d, with the content in place and copied in front of the output, into a dst of
// exactly the output and the content in front, and checks the output and the hash.
func testDictDecode(t testing.TB, d *Dict, block, want []byte) {
	t.Helper()
	defer func(p int) { dictDecodePlace = p }(dictDecodePlace)
	cl := len(d.content)
	orig := bytes.Clone(block)
	v, n := binary.Uvarint(block[1:])
	for _, inPlace := range []bool{false, true} {
		dictDecodePlace = 2
		at := cl
		if inPlace {
			dictDecodePlace, at = 1, 0
		}
		buf := bytes.Repeat([]byte{0xfe}, at+len(want)+64)
		got, err := d.Decode(buf[:0:at+len(want)], block)
		if err != nil {
			t.Fatalf("in place %t: %v", inPlace, err)
		}
		if !bytes.Equal(block, orig) {
			t.Fatal("decoding changed the block")
		}
		if !bytes.Equal(got, want) {
			for i := range min(len(got), len(want)) {
				if got[i] != want[i] {
					t.Fatalf("in place %t: mismatch at %d of %d: got %d, want %d", inPlace, i, len(want), got[i], want[i])
				}
			}
			t.Fatalf("in place %t: got %d bytes, want %d", inPlace, len(got), len(want))
		}
		if &got[0] != &buf[at] || !bytes.Equal(buf[:at], d.content[:at]) {
			t.Fatalf("in place %t: output not where it belongs in dst", inPlace)
		}
		for _, v := range buf[at+len(want):] {
			if v != 0xfe {
				t.Fatalf("in place %t: wrote past dst", inPlace)
			}
		}
		dst := append(bytes.Clone(d.content[:at]), make([]byte, len(want))...)
		if h, err := decodeSIMDDict(dst, block[1+n:], d, v>>24 == simdPhraseBlockType, inPlace, true); err != nil || h != xxh3.Hash(want) {
			t.Fatalf("in place %t: hash %x, want %x (%v)", inPlace, h, xxh3.Hash(want), err)
		}
	}
	testDictReference(t, d, block, want)
}

// testDictAt returns d with its content in cont and its phrase book in book. They must hold what d holds, and
// cont needs dictPad bytes of capacity after it.
func testDictAt(d *Dict, cont, book []byte) *Dict {
	c := &Dict{stored: d.stored, bare: d.bare, id: d.id, comment: d.comment, content: cont, repeat: d.repeat, tables: d.tables, tabs: d.tabs}
	if p := d.phrases; p != nil {
		c.phrases = &dictPhrases{buf: book, dir: p.dir, count: p.count}
	}
	return c
}

// testDictGuards are guard buffers for testDictMinLZ. Reads past the input, the phrase book and the 64 bytes after
// the content fault, and writes past the output, or with before, reads before the content and accesses before the output.
type testDictGuards struct {
	src, dst, cont, book *guard.Buffer
	before               bool
}

// testDictMinLZ decodes block, a block of d of type 3 or 5, with minLZDecodeDict, in assembly where there is any, and
// minLZDecodeDictGo, after a copy of the content and with the content in its own buffer. All four must output want,
// or fail if want is nil. A block larger than its decoded size, which Dict.Decode rejects first, must only decode alike.
// Blocks of other types, and invalid headers if want is nil, are skipped. With g, the buffers are against guard pages.
func testDictMinLZ(t testing.TB, d *Dict, block, want []byte, g *testDictGuards) {
	t.Helper()
	typ, size, body, err := d.blockHeader(block)
	if err != nil && want != nil {
		t.Fatal("block header:", err)
	}
	if err != nil || typ != minLZDictBlockType && typ != minLZPhraseBlockType {
		return
	}
	var ph *dictPhrases
	if typ == minLZPhraseBlockType {
		ph = d.phrases
	}
	cl := len(d.content)
	src, cont := body, d.content
	if g != nil {
		src = g.src.Slice(len(body), true)
		copy(src, body)
		cont = g.cont.Slice(cl+dictPad, !g.before)[:cl]
		copy(cont, d.content)
		if ph != nil {
			b := g.book.Slice(len(ph.buf), true)
			copy(b, ph.buf)
			ph = &dictPhrases{buf: b, dir: ph.dir, count: ph.count}
		}
	}
	var first []byte
	var firstErr int
	for i, dec := range []func(dst, src []byte, d0, offset int, cont []byte, ph *dictPhrases) int{
		minLZDecodeDict, minLZDecodeDictGo, minLZDecodeDict, minLZDecodeDictGo,
	} {
		d0, c := cl, []byte(nil)
		if i >= 2 {
			d0, c = 0, cont
		}
		// Without guard pages, dst has room after it, which must stay as it is.
		var dst []byte
		if g != nil {
			dst = g.dst.Slice(d0+size, !g.before)
		} else {
			dst = make([]byte, d0+size, d0+size+64)
		}
		full := dst[:cap(dst)]
		copy(full, d.content[:d0])
		for j := d0; j < len(full); j++ {
			full[j] = 0xfe
		}
		res := dec(dst, src, d0, d.repeat, c, ph)
		name := []string{"minLZDecodeDict", "minLZDecodeDictGo"}[i&1] + []string{" after the content", " in place"}[i/2]
		if !bytes.Equal(dst[:d0], d.content[:d0]) || !bytes.Equal(src, body) {
			t.Fatal(name, "changed the content or the block")
		}
		if !bytes.Equal(full[len(dst):], bytes.Repeat([]byte{0xfe}, len(full)-len(dst))) {
			t.Fatal(name, "wrote past the output")
		}
		got := dst[d0:]
		if res != 0 {
			got = nil
		}
		switch {
		case i == 0:
			first, firstErr = bytes.Clone(got), res
		case res != firstErr:
			t.Fatalf("%s: error %d, the first %d", name, res, firstErr)
		case !bytes.Equal(got, first):
			t.Fatalf("%s: mismatch at %d of %d", name, matchLen(got, first), size)
		}
	}
	if len(body) > size {
		return
	}
	if (firstErr == 0) != (want != nil) {
		t.Fatalf("error %d, want an error: %t", firstErr, want == nil)
	}
	if !bytes.Equal(first, want) {
		t.Fatalf("mismatch at %d of %d", matchLen(first, want), size)
	}
}

// testDictReference checks block with the reference decoder: it decodes to want, or fails if want is nil.
func testDictReference(t testing.TB, d *Dict, block, want []byte) {
	t.Helper()
	// The reference runs on the goroutine of the test, so the tests without the race detector check against it.
	if race.Enabled {
		return
	}
	got, err := reference.DecodeBlockDict(testRefDict(t, d), block)
	if want == nil {
		if err == nil {
			t.Fatal("reference: no error")
		}
		return
	}
	if err != nil || !bytes.Equal(got, want) {
		t.Fatal("reference:", err)
	}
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

// testDictCorrupt checks that decoding block with d, with the content in place and copied in front of the output,
// into a dst of the output of size bytes and the content in front fails, keeps the content and clears the output,
// and writes nothing past dst.
func testDictCorrupt(t testing.TB, d *Dict, block []byte, size int) {
	t.Helper()
	defer func(p int) { dictDecodePlace = p }(dictDecodePlace)
	cl := len(d.content)
	for _, inPlace := range []bool{false, true} {
		dictDecodePlace = 2
		at := cl
		if inPlace {
			dictDecodePlace, at = 1, 0
		}
		buf := bytes.Repeat([]byte{0xfe}, at+size+64)
		copy(buf, d.content[:at])
		if _, err := d.Decode(buf[:0:at+size], block); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("in place %t: got %v", inPlace, err)
		}
		if !bytes.Equal(buf[:at], d.content[:at]) {
			t.Fatal("content changed")
		}
		for i, v := range buf[at:] {
			if want := byte(0xfe); i < size && v != 0 && v != want || i >= size && v != want {
				t.Fatalf("in place %t: byte %d of the output is %d", inPlace, i, v)
			}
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

// TestDictEncodeSIMDPhrases encodes blocks at the SIMD levels with phrase books, in dictionaries of content of 0,
// 20 KiB, 64 KiB and 128 KiB, with and without a repeat position and dictionary tables. A block without entries is
// of type 2 (SPEC_DICT.md Appendix B), and a phrase book whose entries the blocks don't hold changes no block:
// the levels take entries with the tables they have without them. A block whose first chunk has no entries
// has the token tables of type 4 in it too. The assembly parsers encode as the Go ones.
func TestDictEncodeSIMDPhrases(t *testing.T) {
	recs := testDictRecords(2, MaxBlockSize)
	content := testDictRecords(1, MaxDictContentSize)
	entries := testDictRecordEntries()
	// Entries that the records don't hold.
	foreign := make([]string, len(entries))
	for i, e := range entries {
		foreign[i] = strings.ToUpper(e) + "\x01"
	}
	// Setup B, the classes of up to 64 KiB of content and block (with content of 20 KiB, from 32 KiB without),
	// and those of larger blocks.
	sizes := []int{100, 4 << 10, 32 << 10, 64 << 10}
	if !testing.Short() && !race.Enabled {
		sizes = append(sizes, 1<<20)
	}
	cls := []int{0, 20 << 10, 64 << 10, MaxDictContentSize}
	if race.Enabled {
		// The encoders run on the goroutine of the test, so the tests without the race detector take the other contents.
		cls = cls[3:]
	}
	for _, cl := range cls {
		for _, rep := range []int{-1, cl / 2} {
			for _, tabs := range []*[simdLits + 1][]testDictTab{nil, testFullTables()} {
				if rep >= cl {
					continue
				}
				d, _ := testSIMDDict(t, content[:cl], rep, tabs, entries)
				other, _ := testSIMDDict(t, content[:cl], rep, tabs, foreign)
				plain, _ := testSIMDDict(t, content[:cl], rep, tabs, nil)
				sizes := sizes
				if cl == MaxDictContentSize && rep >= 0 && tabs != nil && !testing.Short() && !race.Enabled {
					// The largest block, of many chunks.
					sizes = append(slices.Clone(sizes), MaxBlockSize-cl)
				}
				for _, level := range simdLevels {
					for _, n := range sizes {
						if level == LevelUltraSIMD && n > 64<<10 || race.Enabled && n > 4<<10 {
							continue
						}
						name := fmt.Sprintf("content %d, repeat %d, tables %t, level %d, %d bytes:", cl, rep, tabs != nil, level, n)
						src := recs[:n]
						b, err := d.Encode(nil, src, level)
						if err != nil {
							t.Fatal(name, err)
						}
						testPhraseCheck(t, d, src, b, level)
						testDictAsmSame(t, d, src, b, level)
						if typ, _, _, _ := d.blockHeader(b); (level == LevelSmallestSIMD || level == LevelUltraSIMD) && n == 64<<10 && typ != simdPhraseBlockType {
							t.Error(name, "block type", typ)
						}
						got, err := other.Encode(nil, src, level)
						if err != nil {
							t.Fatal(name, err)
						}
						if want, _ := plain.Encode(nil, src, level); !bytes.Equal(got, want) {
							t.Errorf("%s %d bytes with a phrase book of no use, %d without", name, len(got), len(want))
						}
					}
				}
			}
		}
	}
	// So does the block of two chunks.
	if race.Enabled {
		return
	}
	// The first chunk of operations holds no entries, the second does.
	src := append(testDictContent(rand.New(rand.NewSource(9)), 512<<10), recs[:64<<10]...)
	d, _ := testSIMDDict(t, content[:1000], -1, nil, entries)
	levels := []int{LevelSmallestSIMD}
	if !testing.Short() {
		levels = append(levels, LevelUltraSIMD)
	}
	for _, level := range levels {
		b, err := d.Encode(nil, src, level)
		if err != nil {
			t.Fatal(err)
		}
		testPhraseCheck(t, d, src, b, level)
		ops, first := 0, -1
		w := &reference.DictWalker{
			Copy: func(_, _, _ int, _ bool) { ops++ },
			Entry: func(_, _ int) {
				if first < 0 {
					first = ops
				}
				ops++
			},
		}
		if _, err := reference.WalkBlockDict(testRefDict(t, d), b, w); err != nil || first < simdChunkOps {
			t.Errorf("level %d: %v, first entry after %d operations", level, err, first)
		}
		var modes [simdLits + 1][8]int
		simdTestStats(t, b, &modes, new([2]int))
		if modes[simdTok][simdCodeLens]+modes[simdTok][simdClassLens] < 2 {
			t.Errorf("level %d: token tables %v", level, modes[simdTok])
		}
	}
}

// TestSIMDEntryMatchMax checks that no entry can replace a match longer than simdEntryMatchMax at any offset of a block,
// which the parsers don't probe, and that one can replace a match of that length.
func TestSIMDEntryMatchMax(t *testing.T) {
	for _, rep := range []bool{false, true} {
		for off := 1; off < MaxBlockSize; off = 2*off + 1 {
			if simdEntryWins(0, dictMaxEntry, off, simdEntryMatchMax+1, rep) {
				t.Errorf("offset %d, repeat %t: an entry replaces a match of %d bytes", off, rep, simdEntryMatchMax+1)
			}
		}
	}
	if !simdEntryWins(0, dictMaxEntry, MaxBlockSize-1, simdEntryMatchMax, false) {
		t.Errorf("no entry replaces a match of %d bytes", simdEntryMatchMax)
	}
}

// TestDictPhraseTab checks the slots of phraseTab against the entries: the slot of a hash holds the entry of
// phraseKeyMin bytes or more, and as many as the hash reads, with the lowest number among those whose first bytes
// have the hash, and at finds it where it is. The books have entries of every length that share their first bytes,
// and tables of few bits, so slots collide.
func TestDictPhraseTab(t *testing.T) {
	rng := rand.New(rand.NewSource(3))
	alpha := "ab-\"0"
	word := func(n int) string {
		b := make([]byte, n)
		for i := range b {
			b[i] = alpha[rng.Intn(len(alpha))]
		}
		return string(b)
	}
	for _, count := range []int{40, 3000, 30000} {
		var entries []string
		for range count {
			entries = append(entries, word(4)+word(rng.Intn(4))+word(rng.Intn(3)*rng.Intn(28)))
		}
		d, _ := testSIMDDict(t, nil, -1, nil, entries)
		p := d.phrases
		var src []byte
		for len(src) < 1<<15 {
			switch e := []byte(entries[rng.Intn(len(entries))]); rng.Intn(3) {
			case 0:
				src = append(src, word(rng.Intn(10))...)
			case 1:
				// All but one byte of an entry.
				e[rng.Intn(len(e))] ^= 1
				src = append(src, e...)
			default:
				src = append(src, e...)
			}
		}
		for hash := uint8(4); hash <= 8; hash++ {
			for _, b := range []uint8{8, 13} {
				x, h := p.keyTab(hash, b), newDictHasher(hash, b)
				// The entry of each slot, as a number + 1.
				slot := make([]int, 1<<b)
				for i := range p.count {
					e := p.dir[i]
					if n := int(e >> 24); n >= max(phraseKeyMin, int(hash)) {
						if k := h.at(p.buf, int(e&(1<<24-1))); slot[k] == 0 {
							slot[k] = i + 1
						}
					}
				}
				for pos := 0; pos+8 <= len(src); pos++ {
					k := h.at(src, pos)
					wi, wn := 0, 0
					if i := slot[k] - 1; i >= 0 {
						e := p.dir[i]
						if n := int(e >> 24); bytes.HasPrefix(src[pos:], p.buf[e&(1<<24-1):][:n]) {
							wi, wn = i, n
						}
					}
					if i, n := x.at(src, pos, load64(src, pos), x.t[k]); i != wi || n != wn {
						t.Fatalf("%d entries, hash %d, %d bits, position %d: %d of %d bytes, want %d of %d", count, hash, b, pos, i, n, wi, wn)
					}
				}
			}
		}
	}
}

// TestDictEncodeSIMDPhrasesLongLits checks that the parsers price an entry after more than 29+65536 literals,
// whose header takes 4 bytes (entryCost), alike in Go and assembly: an entry of 6 bytes then gains nothing.
func TestDictEncodeSIMDPhrasesLongLits(t *testing.T) {
	// Every position of a run of a period starts an entry. The entries of the first period are apart, over the random bytes.
	// The run of the second follows them, where neither a match nor the repeat offset is.
	periods := []string{"QZXJVK", "WMPRTY"}
	var entries []string
	for _, p := range periods {
		for i := range p {
			entries = append(entries, p[i:]+p[:i])
		}
	}
	d, _ := testSIMDDict(t, nil, -1, nil, entries)
	rng := rand.New(rand.NewSource(1))
	for _, lits := range []int{29 + 1<<16 - 100, 29 + 1<<16 + 1000} {
		var src []byte
		for range 2000 {
			src = append(src, periods[0]...)
			src = append(src, byte(rng.Intn(256)), byte(rng.Intn(256)))
		}
		src = append(src, make([]byte, lits)...)
		rng.Read(src[len(src)-lits:])
		src = append(src, strings.Repeat(periods[1], 500)...)
		for _, level := range []int{LevelFastestSIMD, LevelBalancedSIMD} {
			b, err := d.Encode(nil, src, level)
			if err != nil {
				t.Fatal(err)
			}
			testPhraseCheck(t, d, src, b, level)
			testDictAsmSame(t, d, src, b, level)
		}
	}
}

// TestDictTokenTables checks the token tables that the encoder builds for blocks with entries (SPEC_DICT.md 2.4):
// code and class lengths of 200 tokens never give the entry flags 1 and 3 a code, also when the entries have one flag
// or there are none, and decoders read them as built. The tables that blocks have while they have no entries,
// of 136 tokens, expand to the tables of 200 tokens that the same tokens get.
func TestDictTokenTables(t *testing.T) {
	rng := rand.New(rand.NewSource(8))
	var e simdEncoder
	for i := range 2000 {
		var h [256]uint64
		switch i % 3 {
		case 0:
			// A single token, where codes need a second length.
			h[rng.Intn(136)] = 1 + uint64(rng.Intn(100))
		case 1:
			for range 1 + rng.Intn(10) {
				h[rng.Intn(136)] += 1 + uint64(rng.Intn(1000))
			}
		default:
			for v := range 136 {
				if rng.Intn(3) == 0 {
					h[v] = uint64(rng.ExpFloat64() * 300)
				}
			}
		}
		// Entries with literals, without, both, or none.
		flags := [][]int{{0}, {2}, {0, 2}, nil}[i/3%4]
		for range len(flags) * (1 + rng.Intn(5)) {
			h[(simdEntCode+rng.Intn(16))<<2|flags[rng.Intn(len(flags))]] += 1 + uint64(rng.Intn(200))
		}
		ents := flags != nil
		if slices.Max(h[:]) == 0 {
			h[0] = 1
		}
		var tabs [2][2]simdTable
		for j, syms := range []int{136, simdEntToks} {
			if ents && syms == 136 {
				continue
			}
			tabs[j][0].setCode(&h, syms)
			tabs[j][1].setClass(simdTok, &h, syms)
			for k, tab := range tabs[j] {
				name := fmt.Sprintf("histogram %d, %d tokens, %v", i, syms, []string{"code lengths", "class lengths"}[k])
				var lens [256]uint8
				n, ok := simdTableLens(simdTok, tab.mode, tab.b[:tab.n], syms > 136, &lens)
				if !ok || n != tab.n || lens != tab.lens {
					t.Fatalf("%s: decoded table %v (%d bytes), built %v", name, ok, n, tab.n)
				}
				var pt pivco.Table
				if err := pt.SetLengths(&lens); err != nil {
					t.Fatal(name, err)
				}
				for v, f := range h {
					if f > 0 && lens[v] == 0 || v >= 136 && v&1 == 1 && lens[v] != 0 {
						t.Fatalf("%s: token %d (count %d) has length %d", name, v, f, lens[v])
					}
				}
			}
			if syms > 136 && (tabs[j][1].b[13]&15 != 1 || tabs[j][1].b[14] != 1) {
				t.Fatalf("histogram %d: entry flag code %x %x", i, tabs[j][1].b[13]>>4, tabs[j][1].b[14])
			}
		}
		if ents {
			continue
		}
		// Records around the two tables, as endChunk writes them, with a junk byte between.
		e.chunkRecs = append(append(append(append(e.chunkRecs[:0], 1, 2), tabs[0][1].b[:tabs[0][1].n]...), 3), tabs[0][0].b[:tabs[0][0].n]...)
		e.chunkRecs = append(e.chunkRecs, 4, 5)
		e.tokTabs = append(e.tokTabs[:0], 2<<1|1, (3+tabs[0][1].n)<<1)
		e.expandTokTabs()
		want := slices.Concat([]byte{1, 2}, tabs[1][1].b[:tabs[1][1].n], []byte{3}, tabs[1][0].b[:tabs[1][0].n], []byte{4, 5})
		if !bytes.Equal(e.chunkRecs, want) || len(e.tokTabs) != 0 {
			t.Fatalf("histogram %d: expanded %x, want %x", i, e.chunkRecs, want)
		}
	}
}

func TestDictDecodeAllocs(t *testing.T) { simdTiers(t, testDictDecodeAllocs) }

func testDictDecodeAllocs(t *testing.T) {
	if race.Enabled {
		t.Skip("sync.Pool drops items with -race")
	}
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	defer func(p int) { dictDecodePlace = p }(dictDecodePlace)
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
		// With the content in place and copied in front.
		for place := 1; place <= 2; place++ {
			dictDecodePlace = place
			if _, err := d.Decode(dst, block); err != nil {
				t.Fatal(err)
			}
			if n := testing.AllocsPerRun(20, func() { d.Decode(dst, block) }); n != 0 {
				t.Errorf("type %d, place %d: %v allocations", typ, place, n)
			}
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

// testDictParallel calls f for 0 to n-1 on 4 goroutines.
func testDictParallel(n int, f func(i int)) {
	var next atomic.Int64
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for i := int(next.Add(1) - 1); i < n; i = int(next.Add(1) - 1) {
				f(i)
			}
		})
	}
	wg.Wait()
}

// testPhraseCands counts the strings of the matches of Smallest into the 128 KiB of samples before each sample,
// cut in pieces of up to 64 bytes: the candidate entries of a phrase book, as the research collected them.
func testPhraseCands(t testing.TB, samples [][]byte) map[string]int {
	defer func(s int) { dictSetup = s }(dictSetup)
	// Each sample has a dictionary of its own, whose tables setup C doesn't keep.
	dictSetup = dictSetupC
	all := bytes.Join(samples, nil)
	starts := make([]int, len(samples))
	for i := 1; i < len(samples); i++ {
		starts[i] = starts[i-1] + len(samples[i-1])
	}
	maps := make([]map[string]int, len(samples))
	testDictParallel(len(samples), func(i int) {
		src := samples[i]
		d, err := NewDict(all[max(0, starts[i]-MaxDictContentSize):starts[i]], -1)
		if err != nil {
			t.Error(err)
			return
		}
		b, err := d.Encode(nil, src, LevelSmallest)
		if err != nil {
			t.Error(err)
			return
		}
		typ, _, body, _ := d.blockHeader(b)
		if typ != minLZDictBlockType {
			return
		}
		m, pos := map[string]int{}, 0
		for _, o := range testMinLZOps(body, false) {
			pos += o.ll
			// A copy from the content.
			if o.off > pos {
				for b := src[pos : pos+o.n]; len(b) >= phraseMinEntry; b = b[min(len(b), dictMaxEntry):] {
					m[string(b[:min(len(b), dictMaxEntry)])]++
				}
			}
			pos += o.n
		}
		if pos != len(src) {
			t.Errorf("sample %d: operations of %d bytes, want %d", i, pos, len(src))
		}
		maps[i] = m
	})
	cands := map[string]int{}
	for _, m := range maps {
		for s, n := range m {
			cands[s] += n
		}
	}
	return cands
}

// testPhraseBookFor returns a phrase book for blocks like train after content, as the research made them:
// the candidates seen twice or more, up to 65535, most seen first. Then twice: the entries that Smallest uses
// on train, most used first.
func testPhraseBookFor(t testing.TB, train [][]byte, content []byte, cands map[string]int) []string {
	type cand struct {
		s string
		n int
	}
	var cs []cand
	for s, n := range cands {
		if n > 1 {
			cs = append(cs, cand{s, n})
		}
	}
	slices.SortFunc(cs, func(a, b cand) int {
		if a.n != b.n {
			return b.n - a.n
		}
		return strings.Compare(a.s, b.s)
	})
	book := make([]string, min(len(cs), 65535))
	for i := range book {
		book[i] = cs[i].s
	}
	for range 2 {
		d := testPhraseDict(t, content, -1, book)
		uses := make([]atomic.Int64, len(book))
		testDictParallel(len(train), func(i int) {
			b, err := d.Encode(nil, train[i], LevelSmallest)
			if err != nil {
				t.Error(err)
				return
			}
			if typ, _, body, _ := d.blockHeader(b); typ == minLZPhraseBlockType {
				for _, o := range testMinLZOps(body, true) {
					if o.v != 0 && o.e < len(book) {
						uses[o.e].Add(1)
					}
				}
			}
		})
		var used []int
		for i := range book {
			if uses[i].Load() > 0 {
				used = append(used, i)
			}
		}
		slices.SortStableFunc(used, func(a, b int) int { return int(uses[b].Load() - uses[a].Load()) })
		next := make([]string, len(used))
		for i, j := range used {
			next[i] = book[j]
		}
		book = next
	}
	return book
}

// testDictSizes is the output of blocks: their bytes, the blocks of type 5, and their entry operations by length value 25-28.
type testDictSizes struct {
	bytes, type5 int64
	vals         [4]int64
}

func (s *testDictSizes) entries() int64 { return s.vals[0] + s.vals[1] + s.vals[2] + s.vals[3] }

// testDictEncodeAll encodes blocks at level with d, or without a dictionary if d is nil.
func testDictEncodeAll(t testing.TB, d *Dict, blocks [][]byte, level int) (sz testDictSizes) {
	var mu sync.Mutex
	testDictParallel(len(blocks), func(i int) {
		var b []byte
		var err error
		if d == nil {
			b, err = Encode(nil, blocks[i], level)
		} else {
			b, err = d.Encode(nil, blocks[i], level)
		}
		if err != nil {
			t.Error(err)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		sz.bytes += int64(len(b))
		if d == nil {
			return
		}
		if typ, _, body, _ := d.blockHeader(b); typ == minLZPhraseBlockType {
			sz.type5++
			for v, n := range testT5Ops(body).vals {
				sz.vals[v] += int64(n)
			}
		}
	})
	return sz
}

// TestDictPhraseSizes reports the size of blocks with a phrase book (type 5) and of blocks with the same content alone
// (type 3) at each level and set of phraseKeys, for the sets in DICTPHRASE, separated as in PATH.
// A .tar file holds records, a block per file: even files train and odd files test, with 16 KiB of content.
// Other files train on their first 4 MiB, with 128 KiB of content, and test blocks of 4 and 64 KiB of the next 2 MiB.
// The content comes from cover.Optimize, and the phrase book from testPhraseCands and testPhraseBookFor.
func TestDictPhraseSizes(t *testing.T) {
	sets := os.Getenv("DICTPHRASE")
	if sets == "" {
		t.Skip("DICTPHRASE not set")
	}
	defer func(k [LevelBalancedSIMD + 2]uint8) { phraseKeys = k }(phraseKeys)
	split := func(b []byte, n int) (bs [][]byte) {
		for ; len(b) > 0; b = b[min(n, len(b)):] {
			bs = append(bs, b[:min(n, len(b))])
		}
		return bs
	}
	for _, fn := range filepath.SplitList(sets) {
		type tcase struct {
			bs          int
			train, test [][]byte
		}
		var cases []tcase
		f, err := os.Open(fn)
		if err != nil {
			t.Fatal(err)
		}
		size := 128 << 10
		if strings.HasSuffix(fn, ".tar") {
			var recs [2][][]byte
			tr := tar.NewReader(f)
			for i := 0; ; {
				h, err := tr.Next()
				if err == io.EOF {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
				if h.Typeflag == tar.TypeReg && h.Size > 0 && h.Size <= 1<<20 {
					b, err := io.ReadAll(tr)
					if err != nil {
						t.Fatal(err)
					}
					recs[i&1] = append(recs[i&1], b)
					i++
				}
			}
			cases, size = []tcase{{0, recs[0], recs[1]}}, 16<<10
		} else {
			b, err := io.ReadAll(io.LimitReader(f, 6<<20))
			if err != nil || len(b) < 6<<20 {
				t.Fatal(fn, len(b), err)
			}
			for _, bs := range []int{4 << 10, 64 << 10} {
				cases = append(cases, tcase{bs, split(b[:4<<20], bs), split(b[4<<20:], bs)})
			}
		}
		f.Close()
		// Records sample themselves, and files their pieces of 4 KiB.
		samples := cases[0].train
		contents, ps, err := cover.Optimize(samples, size, cover.OptimizeParams{Steps: 8, Workers: 2}, func(c []byte, test [][]byte, _ int) int64 {
			d, _ := NewDict(c, -1)
			return testDictEncodeAll(t, d, test, LevelSmallest).bytes
		})
		if err != nil {
			t.Fatal(err)
		}
		content, p := contents[0], ps[0]
		cands := testPhraseCands(t, samples)
		name := filepath.Base(fn)
		t.Logf("%s: content %d bytes, %+v; %d candidates", name, len(content), p, len(cands))
		for _, c := range cases {
			book := testPhraseBookFor(t, c.train, content, cands)
			d3, err := NewDict(content, -1)
			if err != nil {
				t.Fatal(err)
			}
			d5 := testPhraseDict(t, content, -1, book)
			raw, bookBytes := 0, 2+len(book)
			for _, b := range c.test {
				raw += len(b)
			}
			for _, e := range book {
				bookBytes += len(e)
			}
			t.Logf("%s, blocks of %d: %d blocks, %d bytes; %d entries, %d bytes", name, c.bs, len(c.test), raw, len(book), bookBytes)
			for _, level := range testDictLevels {
				none := testDictEncodeAll(t, nil, c.test, level).bytes
				t3 := testDictEncodeAll(t, d3, c.test, level).bytes
				keys := []uint8{0}
				if level <= LevelBalanced {
					// The Go encoders of type 5 that look for no entries write blocks of type 3. They are the base of the keys:
					// type 3 comes from other encoders in builds with assembly.
					phraseKeys[level+1] = keyBare
					go3 := testDictEncodeAll(t, d5, c.test, level).bytes
					t.Logf("level %2d: type 3 of the Go encoders of type 5 %d (%+.2f%%)", level, go3, 100*(float64(go3)/float64(t3)-1))
					keys = testPhraseKeys
				}
				for _, pr := range keys {
					if level <= LevelBalanced {
						phraseKeys[level+1] = pr
					}
					s5 := testDictEncodeAll(t, d5, c.test, level)
					t.Logf("level %2d keys %d: none %d, type 3 %d, type 5 %d (%+.2f%%); %d blocks of type 5, %d entries (values 25-28: %v)",
						level, pr, none, t3, s5.bytes, 100*(float64(s5.bytes)/float64(t3)-1), s5.type5, s5.entries(), s5.vals)
				}
			}
		}
	}
}

// testDictBLevels are the levels with setup B.
var testDictBLevels = []int{LevelSuperFast, LevelFastest, LevelBalanced, LevelFastestSIMD, LevelBalancedSIMD}

// testDictBBlocks returns what the Go encoder of setup B, and the encoder that Dict.Encode takes, in assembly where
// there is any, write after the block header for src after the content of d at a MinLZ level.
func testDictBBlocks(d *Dict, src []byte, level int) (g, a []byte) {
	defer func(s int) { dictSetup = s }(dictSetup)
	dictSetup = dictSetupB
	buf := append(append(make([]byte, 0, len(d.content)+len(src)+dictPad), d.content...), src...)
	g, a = make([]byte, len(src)+dictSmallBlock), make([]byte, len(src)+dictSmallBlock)
	var gn, an int
	switch level {
	case LevelSuperFast:
		gn, an = d.encodeFastGo(g, buf), d.encodeBlockFast(a, buf)
	case LevelFastest:
		gn, an = d.encodeBlockGo(g, buf), d.encodeBlock(a, buf)
	case LevelBalanced:
		gn, an = d.encodeBetterGo(g, buf), d.encodeBlockBetter(a, buf)
	}
	return g[:gn], a[:an]
}

// testDict5Blocks returns what the Go encoder of blocks of type 5, and the encoder that Dict.Encode takes, in assembly
// where there is any, write after the block header for src after the content of d at a MinLZ level, with the setup
// of dictSetupFor. d has a phrase book. It also returns whether the blocks have entries.
func testDict5Blocks(d *Dict, src []byte, level int) (g, a []byte, ge, ae bool) {
	buf := append(append(make([]byte, 0, len(d.content)+len(src)+dictPad), d.content...), src...)
	g, a = make([]byte, len(src)+dictSmallBlock), make([]byte, len(src)+dictSmallBlock)
	var gn, an int
	switch level {
	case LevelSuperFast:
		gn, ge = d.encodeFastGo5(g, buf, nil)
		an, ae = d.encodeFast5(a, buf, nil)
	case LevelFastest:
		gn, ge = d.encodeBlockGo5(g, buf, nil)
		an, ae = d.encodeBlock5(a, buf, nil)
	default:
		gn, ge = d.encodeBetterGo5(g, buf, nil)
		an, ae = d.encodeBetter5(a, buf, nil)
	}
	return g[:gn], a[:an], ge, ae
}

// TestDictEncodeSetupB checks the blocks of setup B, which encodes unlike the other setups, with contents of up to
// 128 KiB, with and without a repeat position and a phrase book, in blocks of up to 64 KiB, of new records and from
// the repeat position on. The blocks must decode, encode the same again, and the assembly encoders and parsers
// must write the blocks of the Go ones.
func TestDictEncodeSetupB(t *testing.T) {
	defer func(s int) { dictSetup = s }(dictSetup)
	defer func(asm bool) { simdEncAsm = asm }(simdEncAsm)
	dictSetup = dictSetupB
	recs := testDictRecords(2, 64<<10)
	sizes := []int{1, 16, 17, 18, 19, 20, 32, 33, 100, 1 << 10, 1<<10 + 1, 4 << 10, 4<<10 + 1, 16 << 10, 16<<10 + 1, 64 << 10}
	cls := []int{0, 1, 300, 4 << 10, 64 << 10, MaxDictContentSize}
	if race.Enabled {
		cls = []int{1, 4 << 10, MaxDictContentSize}
	}
	for _, cl := range cls {
		content := testDictRecords(1, cl)
		for _, rep := range []int{-1, cl / 2} {
			if rep >= cl {
				continue
			}
			d, err := NewDict(content, rep)
			if err != nil {
				t.Fatal(err)
			}
			for _, d := range []*Dict{d, testPhraseDict(t, content, rep, testDictRecordEntries())} {
				for _, n := range sizes {
					at := append(bytes.Clone(content[cl-min(cl, d.repeat):]), recs[:n]...)[:n]
					for _, src := range [][]byte{recs[:n], at} {
						for _, level := range testDictBLevels {
							name := fmt.Sprintf("content %d, repeat %d, phrases %v, %d bytes, level %d:", cl, rep, d.phrases != nil, n, level)
							b, err := d.Encode(nil, src, level)
							if err != nil {
								t.Fatal(name, err)
							}
							if isSIMDLevel(level) {
								testDictCheck(t, d, src, b, level)
							} else {
								testPhraseCheck(t, d, src, b, level)
							}
							// Again, after a block of another size and data, with tables from the pools.
							if _, err := d.Encode(nil, recs[n/3:], level); err != nil {
								t.Fatal(name, err)
							}
							if b2, _ := d.Encode(nil, src, level); !bytes.Equal(b, b2) {
								t.Fatal(name, "the block changed")
							}
							// The encoders run on the goroutine of the test, so the tests without the race detector compare them.
							if race.Enabled {
								continue
							}
							if isSIMDLevel(level) {
								simdEncAsm = false
								g, _ := d.Encode(nil, src, level)
								simdEncAsm = hasAsm
								if !bytes.Equal(g, b) {
									t.Error(name, "differs with the Go parser")
								}
								continue
							}
							if g, a := testDictBBlocks(d, src, level); !bytes.Equal(g, a) {
								t.Errorf("%s %d bytes in Go, %d in assembly, first difference at %d", name, len(g), len(a), matchLen(g[:min(len(g), len(a))], a))
							}
							if d.phrases != nil {
								if g, a, ge, ae := testDict5Blocks(d, src, level); ge != ae || !bytes.Equal(g, a) {
									t.Errorf("%s type 5: %d bytes in Go, %d in assembly, entries %v %v", name, len(g), len(a), ge, ae)
								}
							}
						}
					}
				}
			}
		}
	}
}

// testRefDicts returns the reference form of dicts.
func testRefDicts(t testing.TB, dicts []*Dict) []*reference.Dict {
	rds := make([]*reference.Dict, len(dicts))
	for i, d := range dicts {
		rds[i] = testRefDict(t, d)
	}
	return rds
}

// testRefStream returns the output of stream decoded by the reference decoder with the application dictionaries dicts.
func testRefStream(t testing.TB, stream []byte, dicts ...*Dict) []byte {
	t.Helper()
	out, err := reference.DecodeStream(bytes.NewReader(stream), testRefDicts(t, dicts))
	if err != nil {
		t.Fatal("reference:", err)
	}
	return out
}

// testRefEntry returns the output of stream decoded by the reference decoder from entry i of index, a whole index chunk,
// with the application dictionaries dicts.
func testRefEntry(t testing.TB, stream, index []byte, i int, dicts ...*Dict) []byte {
	t.Helper()
	idx, err := reference.LoadIndex(index)
	if err != nil {
		t.Fatal("reference:", err)
	}
	out, err := idx.DecodeEntry(stream, i, testRefDicts(t, dicts))
	if err != nil {
		t.Fatal("reference:", err)
	}
	return out
}

// testSIMDEntry is a stream entry of a SIMD block: its stream, simdLits for literal blocks, its mode, its data,
// and the size of the table after its varint.
type testSIMDEntry struct {
	k, mode, table int
	data           []byte
}

// testSIMDEntries returns the entries of the SIMD block b, from its indicator byte, in the order the encoder codes them:
// the streams of each chunk but the offset bits, then the literal blocks. Blocks of type 4 have larger token tables.
func testSIMDEntries(b []byte) []testSIMDEntry {
	v, n := binary.Uvarint(b[1:])
	tok4 := v>>24 == simdPhraseBlockType
	body := b[1+n+1:]
	var ents []testSIMDEntry
	// section returns the data and the records of a section.
	section := func(sec []byte) ([]byte, []byte) {
		r, n := rvarint(sec)
		end := len(sec) - n
		return sec[:end-int(r)], sec[end-int(r) : end]
	}
	entry := func(k int, data, recs []byte) ([]byte, []byte) {
		e, n := binary.Uvarint(recs)
		size, mode, tab := int(e>>3), int(e&7), 0
		switch {
		case mode == simdCodeLens && k == simdTok && tok4:
			tab = simdEntToks / 2
		case mode == simdClassLens && k == simdTok && tok4:
			tab = simdEntClassBytes
		case mode == simdCodeLens:
			tab = simdCodeBytes[k]
		case mode == simdClassLens:
			tab = simdClassBytes[k]
		case mode == simdDeltaLens && k == simdLits:
			tab = simdClassBytes[simdDelta]
		}
		ents = append(ents, testSIMDEntry{k, mode, tab, data[:size]})
		return data[size:], recs[n+tab:]
	}
	lz, nl := rvarint(body)
	if lz > 0 {
		data, recs := section(body[:lz])
		for len(recs) > 0 {
			recs = recs[1:]
			for k := range simdLits {
				data, recs = entry(k, data, recs)
			}
			e, n := binary.Uvarint(recs)
			data, recs = data[e>>3:], recs[n:]
		}
	}
	data, recs := section(body[lz : len(body)-nl])
	for len(recs) > 0 {
		data, recs = entry(simdLits, data, recs)
	}
	return ents
}

// TestDictTableSink checks that the sink of the table builder gets each stream that the SIMD encoder can code, in order,
// with the mode and size it has in the block, and the counts of its values. Blocks with entries have 200 token values.
func TestDictTableSink(t *testing.T) {
	text, err := os.ReadFile("testdata/Mark.Twain-Tom.Sawyer.txt")
	if err != nil {
		t.Fatal(err)
	}
	content := testDictRecords(1, 16<<10)
	plain, _ := testSIMDDict(t, content, -1, nil, nil)
	tabs, _ := testSIMDDict(t, content, -1, testFullTables(), nil)
	phrases, _ := testSIMDDict(t, content, -1, testFullTables(), testDictRecordEntries())
	// The last needs two chunks.
	srcs := [][]byte{text, testDictRecords(2, 64<<10), testDictRecords(3, 400<<10)}
	if race.Enabled {
		// The encoders run on the goroutine of the test, so the tests without the race detector take the last.
		srcs = srcs[:2]
	}
	for _, d := range []*Dict{plain, tabs, phrases} {
		for _, level := range simdLevels {
			// The fewest values that put codes, as blockBits in put.
			least := simdBlockBits/7 + 1
			if level&^LevelSIMDDelta <= LevelFastestSIMD {
				least = simdFastBlockBits/7 + 1
			}
			var dicts, ents int
			for _, src := range srcs {
				s := dictSink{tables: true}
				b, err := d.encodeSIMDSink(nil, src, level, &s, encodeOpts{})
				if err != nil {
					t.Fatal(err)
				}
				typ, _ := binary.Uvarint(b[1:])
				if typ >>= 24; typ != simdDictBlockType && (typ != simdPhraseBlockType || d != phrases) {
					t.Fatalf("level %d: block of type %d", level, typ)
				}
				if typ == simdPhraseBlockType {
					ents++
				}
				var want []testSIMDEntry
				for _, e := range testSIMDEntries(b) {
					if e.mode != simdStored || len(e.data) >= least && len(e.data) <= pivco.MaxBlockSize {
						want = append(want, e)
					}
				}
				if len(s.streams) != len(want) {
					t.Fatalf("level %d: %d entries, the block has %d", level, len(s.streams), len(want))
				}
				for i, e := range s.streams {
					w := want[i]
					n := 0
					for _, c := range e.h {
						n += int(c)
					}
					if min(e.layout, simdLits) != w.k || e.mode != w.mode || e.size != len(w.data)+w.table {
						t.Fatalf("level %d entry %d: stream %d mode %d size %d, the block has %d %d %d+%d",
							level, i, e.layout, e.mode, e.size, w.k, w.mode, len(w.data), w.table)
					}
					// Delta literals take literal blocks of their own, which are all there are at the delta levels.
					if e.layout == simdDelta && level&LevelSIMDDelta == 0 && level != LevelSmallestSIMD && level != LevelUltraSIMD ||
						e.layout == simdLits && level&LevelSIMDDelta != 0 {
						t.Fatalf("level %d entry %d: layout %d", level, i, e.layout)
					}
					switch {
					case w.mode == simdStored:
						var h [256]uint64
						for _, v := range w.data {
							h[v]++
						}
						if !slices.Equal(e.h, h[:len(e.h)]) || n != len(w.data) {
							t.Fatalf("level %d entry %d: counts are not the stored values", level, i)
						}
					case w.k == simdTok || w.k == simdLits:
						if n != int(binary.LittleEndian.Uint16(w.data)) {
							t.Fatalf("level %d entry %d: %d values, the block has %d", level, i, n, binary.LittleEndian.Uint16(w.data))
						}
					}
					if dtPicked(w.k, w.mode) >= 0 {
						dicts++
					}
				}
			}
			// LevelUltraSIMD counts new tables at their size alone, so these tables, which give every value a code, can't win.
			if d == tabs && dicts == 0 && level != LevelUltraSIMD {
				t.Errorf("level %d: no dictionary table taken", level)
			}
			if d == phrases && level&^LevelSIMDDelta != LevelSuperFastSIMD && ents == 0 {
				t.Errorf("level %d: no block of type 4", level)
			}
		}
	}
}

// testJoinCopy appends a copy or repeat of the block to copies, or joins a repeat that continues the last at its offset,
// as dictSink joins the parts of a copy.
func testJoinCopy(copies [][4]int, pos, n, off int, repeat bool) [][4]int {
	if l := len(copies); repeat && l > 0 && copies[l-1][0]+copies[l-1][1] == pos && copies[l-1][2] == off {
		copies[l-1][1] += n
		return copies
	}
	r := 0
	if repeat {
		r = 1
	}
	return append(copies, [4]int{pos, n, off, r})
}

// testWalkOps returns the copies and repeats of block, a block of d, as the reference decoder walks them and testJoinCopy
// joins them, and the numbers of its entries.
func testWalkOps(t testing.TB, d *Dict, block []byte) (copies [][4]int, ents []uint16) {
	t.Helper()
	_, err := reference.WalkBlockDict(testRefDict(t, d), block, &reference.DictWalker{
		Copy:  func(pos, n, off int, repeat bool) { copies = testJoinCopy(copies, pos, n, off, repeat) },
		Entry: func(_, num int) { ents = append(ents, uint16(num)) },
	})
	if err != nil {
		t.Fatal("reference:", err)
	}
	return copies, ents
}

// TestDictSink checks what the encoders give a sink against the operations that the reference decoder walks in
// the blocks they write: the entries at every level, in blocks of every setup, and the copies at the levels that give
// them, LevelBalanced with a phrase book and LevelSmallest, with and without content, and the bytes of the content that
// the levels of dictCopiesKnown read. With a sink, the encoders take Go,
// so blocks with and without a dictionary decode, and are those of Dict.Encode and Encode in builds without assembly.
func TestDictSink(t *testing.T) {
	content := testDictRecords(1, 16<<10)
	dicts := []*Dict{
		testPhraseDict(t, content, -1, testDictRecordEntries()),
		testPhraseDict(t, content, 100, nil),
		testPhraseDict(t, nil, -1, nil),
	}
	plain, err := NewDict(content, -1)
	if err != nil {
		t.Fatal(err)
	}
	dicts = append(dicts, plain, nil)
	recs := testDictRecords(2, 600<<10)
	sizes := []int{100, 4 << 10, 16 << 10, 64 << 10, 600 << 10}
	if testing.Short() {
		sizes = sizes[:4]
	}
	if race.Enabled {
		sizes = sizes[:3]
	}
	levels := append(slices.Clone(testDictLevels), simdLevels...)
	var ents, copies, spans int
	for i, d := range dicts {
		for _, n := range sizes {
			for _, level := range levels {
				if n > 64<<10 && (level == LevelUltra || level == LevelUltraSIMD) && testing.Short() {
					continue
				}
				name := fmt.Sprintf("dictionary %d, %d bytes, level %d:", i, n, level)
				src := recs[len(recs)-n:]
				var got [][4]int
				s := dictSink{copies: func(pos, n, off int, repeat bool) { got = testJoinCopy(got, pos, n, off, repeat) }}
				if d != nil {
					s.content = len(d.content)
				}
				b, err := dictEncodeGo(d, nil, src, level, &s)
				if err != nil {
					t.Fatal(name, err)
				}
				enc, dec := Encode, Decode
				if d != nil {
					enc = func(dst, src []byte, level int) ([]byte, error) { return d.Encode(dst, src, level) }
					dec = d.Decode
				}
				if want, _ := enc(nil, src, level); !hasAsm && !bytes.Equal(b, want) {
					t.Fatal(name, "the block differs from Encode's")
				}
				if out, err := dec(nil, b); err != nil || !bytes.Equal(out, src) {
					t.Fatal(name, "round trip:", err)
				}
				if d == nil || dictStored(b) {
					continue
				}
				walked, walkedEnts := testWalkOps(t, d, b)
				if !slices.Equal(s.ents, walkedEnts) {
					t.Fatalf("%s %d entries, the block has %d", name, len(s.ents), len(walkedEnts))
				}
				ents += len(s.ents)
				if level == LevelSmallest || level == LevelBalanced && d.phrases != nil {
					if !slices.Equal(got, walked) {
						t.Fatalf("%s %d copies, the block has %d", name, len(got), len(walked))
					}
					copies += len(got)
				}
				if dictCopiesKnown(level, d.phrases != nil) {
					want, read := make([]bool, len(d.content)), make([]bool, len(d.content))
					for _, c := range walked {
						for p := len(d.content) + c[0] - c[2]; p < min(len(d.content), len(d.content)+c[0]-c[2]+c[1]); p++ {
							want[p] = true
						}
					}
					for _, sp := range s.spans {
						for p := sp.pos; p < sp.pos+sp.n; p++ {
							read[p] = true
						}
					}
					if !slices.Equal(read, want) {
						t.Fatalf("%s %d spans of the content read, not as the block", name, len(s.spans))
					}
					spans += len(s.spans)
				}
			}
		}
	}
	if ents == 0 || copies == 0 || spans == 0 {
		t.Fatalf("%d entries, %d copies, %d spans", ents, copies, spans)
	}
}

// TestDictSinkUltraFallback checks that the sink of a block of LevelUltraSIMD holds the entries of the parse that the block
// takes: the fallback's, or the first.
func TestDictSinkUltraFallback(t *testing.T) {
	d := testPhraseDict(t, testDictRecords(1, 16<<10), -1, testDictRecordEntries())
	src := testDictRecords(2, 8<<10)
	buf := append(append(make([]byte, 0, len(d.content)+len(src)+dictPad), d.content...), src...)
	// The fallback takes the block if the first gave none, and never if the first was 1 byte.
	for _, n := range []int{0, 1} {
		var s dictSink
		e := &simdEncoder{freeTables: true, ultraLong: true, dict: d, sink: &s}
		dst := make([]byte, MaxEncodedLen(len(src)))
		e.out = dst[1:1:len(dst)]
		e.parse(buf, LevelUltraSIMD)
		if m := e.finish(); m == 0 || len(s.ents) == 0 {
			t.Fatalf("first parse: %d bytes, %d entries", m, len(s.ents))
		}
		first := slices.Clone(s.ents)
		m := e.ultraFallback(dst[1:], buf, n)
		switch {
		case n == 1 && (m != 1 || !slices.Equal(s.ents, first)):
			t.Fatalf("fallback not taken: %d bytes, %d entries, want %d", m, len(s.ents), len(first))
		case n == 0:
			if m == 0 {
				t.Fatal("the fallback failed")
			}
			if _, want := testWalkOps(t, d, dst[:1+m]); !slices.Equal(s.ents, want) || slices.Equal(want, first) {
				t.Fatalf("fallback taken: %d entries, the block has %d, the first parse %d", len(s.ents), len(want), len(first))
			}
		}
	}
}

// TestDictTablesBound checks that a pivco block takes at least the bits of its codes, which dtUnit.cost relies on.
func TestDictTablesBound(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	n := 3000
	if testing.Short() {
		n = 300
	}
	for i := range n {
		var h, w [256]uint64
		vals := 1 + rng.Intn(256)
		if i%10 == 0 {
			vals = 1 + i%3
		}
		for range 1 + rng.Intn(pivco.MaxBlockSize) {
			h[min(rng.Intn(vals), rng.Intn(vals))]++
		}
		// The table codes the values of h, and more.
		for v := range vals {
			w[v] = h[v] + uint64(rng.Intn(4))
		}
		tab := dtCode(&w)
		bits := 0
		for v, c := range h {
			bits += int(c) * int(tab.lens[v])
		}
		if s := tab.t.BlockSize(h[:]); s < 0 || 8*s < bits {
			t.Fatalf("case %d: block of %d bytes, codes of %d bits", i, s, bits)
		}
	}
}

// TestDictTablesCluster clusters literal blocks of three distributions: with three tables, each distribution gets one,
// which all its blocks take. A fourth table may split a distribution, but no table mixes them.
func TestDictTablesCluster(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	dists := []func() byte{
		func() byte { return 'a' + byte(min(rng.ExpFloat64()*4, 25)) },
		func() byte { return 0x80 + byte(rng.Intn(64)) },
		func() byte { return "0123456789,."[min(int(rng.ExpFloat64()*3), 11)] },
	}
	var us []*dtUnit
	var dist []int
	for i := range 150 {
		var h [256]uint64
		for range 1000 + rng.Intn(3000) {
			h[dists[i%3]()]++
		}
		us = append(us, newDTUnit(simdLits, &dictTableEnt{layout: simdLits, h: h[:]}))
		dist = append(dist, i%3)
	}
	sc := new([256]uint64)
	for _, n := range []int{3, 4} {
		tabs := dtCluster(simdLits, us, n, dtUsed(us), false, sc)
		if len(tabs) != n {
			t.Fatalf("%d tables, want %d", len(tabs), n)
		}
		// The distribution of the blocks that take each table, and the table of each distribution.
		of, tab := make([]int, n), []int{-1, -1, -1}
		for i := range of {
			of[i] = -1
		}
		for i, u := range us {
			best, j := u.start(false), -1
			for k, tab := range tabs {
				if s := u.cost(simdLits, tab, best, sc); s >= 0 {
					best, j = s, k
				}
			}
			switch {
			case j < 0:
				t.Fatalf("%d tables: unit %d takes none", n, i)
			case of[j] >= 0 && of[j] != dist[i]:
				t.Fatalf("%d tables: table %d is taken by distributions %d and %d", n, j, of[j], dist[i])
			case n == 3 && tab[dist[i]] >= 0 && tab[dist[i]] != j:
				t.Fatalf("unit %d takes table %d, others of its distribution %d", i, j, tab[dist[i]])
			}
			of[j], tab[dist[i]] = dist[i], j
		}
	}
}

// TestDictTablesSample checks that dtSample keeps at most its maximum of units, spread evenly, in order.
func TestDictTablesSample(t *testing.T) {
	s := dtSample{max: 8}
	for i := 0; i < 100; i += 4 {
		var ents []dictTableEnt
		for j := i; j < i+4; j++ {
			h := make([]uint64, 2*simdCodeBytes[simdTok])
			h[j] = 40
			ents = append(ents, dictTableEnt{layout: simdTok, h: h})
		}
		s.add(ents)
	}
	ss := &s.stream[simdTok]
	if len(ss.units) < 4 || len(ss.units) > 8 {
		t.Fatalf("%d units", len(ss.units))
	}
	for j, u := range ss.units {
		if int(u.vals[0]) != j*ss.stride {
			t.Fatalf("unit %d is entry %d, stride %d", j, u.vals[0], ss.stride)
		}
	}
}

// TestDictWithTables puts a tables section into a dictionary with the other sections, and takes it out. The comment goes.
func TestDictWithTables(t *testing.T) {
	content, entries := testDictRecords(1, 4<<10), []string{"alpha", "beta"}
	d, _ := testSIMDDict(t, content, 10, nil, entries)
	want, _ := testSIMDDict(t, content, 10, testFullTables(), entries)
	dt, err := d.withTables(testTables(testFullTables()))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(dt.Bytes(), want.bare) {
		t.Fatal("dictionary with tables differs")
	}
	if back, err := dt.withTables(nil); err != nil || !bytes.Equal(back.Bytes(), d.bare) {
		t.Fatal("dictionary without tables differs:", err)
	}
	testRefDict(t, dt)
}

// TestDictTablesBuild builds tables for blocks of records at the SIMD levels. They are within the limits of the format,
// parse with the package and the reference, are the same for any number of workers, make the test blocks smaller,
// and blocks take them and decode with the package and the reference at every SIMD level.
func TestDictTablesBuild(t *testing.T) {
	d, err := NewDict(testDictRecords(1, 32<<10), -1)
	if err != nil {
		t.Fatal(err)
	}
	blocks := func(seed int64, n int) (bs [][]byte) {
		for i := range n {
			bs = append(bs, testDictRecords(seed+int64(i), 16<<10))
		}
		return bs
	}
	train, test, more := blocks(100, 48), blocks(200, 12), blocks(300, 4)
	levels := []int{LevelSuperFastSIMD, LevelFastestSIMD, LevelBalancedSIMD, LevelSmallestSIMD, LevelUltraSIMD, LevelBalancedSIMD | LevelSIMDDelta}
	if testing.Short() {
		levels = []int{LevelFastestSIMD, LevelSmallestSIMD}
	}
	if race.Enabled {
		// Under race, the level with the Go parser covers the workers; the others run without it.
		levels = []int{LevelSmallestSIMD}
	}
	if _, _, err := buildDictTables(d, dtMem(train), dtMem(test), dictTablesOpts{level: LevelSmallest}); err != ErrInvalidLevel {
		t.Error("LevelSmallest:", err)
	}
	for _, level := range levels {
		section, st, err := buildDictTables(d, dtMem(train), dtMem(test), dictTablesOpts{level: level, max: 8, workers: 3})
		if err != nil {
			t.Fatal(err)
		}
		var builds [2]int
		for k := range st.builds[0] {
			builds[0], builds[1] = builds[0]+st.builds[0][k], builds[1]+st.builds[1][k]
		}
		if section == nil || st.test[1] > st.test[0] || builds[1] >= builds[0] {
			t.Fatalf("level %d: tables %d, test sizes %v, builds %v", level, len(section), st.test, st.builds)
		}
		if !race.Enabled {
			if again, _, _ := buildDictTables(d, dtMem(train), dtMem(test), dictTablesOpts{level: level, max: 8}); !bytes.Equal(again, section) {
				t.Fatalf("level %d: tables differ with 1 worker", level)
			}
		}
		// The counts, and the modes of the tables.
		counts := slices.Clone(section[:simdLits+1])
		for k, n := range counts {
			if int(n) > dictTablesMax[k] || int(n) != st.tables[k] {
				t.Fatalf("level %d: %d tables of stream %d, %d kept", level, n, k, st.tables[k])
			}
		}
		for b, k := section[simdLits+1:], 0; len(b) > 0; {
			for counts[k] == 0 {
				k++
			}
			// The sizes of code and class lengths (SPEC_DICT.md 1.3).
			n := map[int]int{simdCodeLens: simdCodeBytes[k], simdClassLens: simdClassBytes[k]}[int(b[0])]
			switch {
			case k == simdTok:
				n = map[int]int{simdCodeLens: 100, simdClassLens: 15}[int(b[0])]
			case k == simdLits && b[0] == simdDeltaLens:
				n = simdClassBytes[simdDelta]
			}
			if n == 0 {
				t.Fatalf("level %d stream %d: mode %d", level, k, b[0])
			}
			b = b[1+n:]
			counts[k]--
		}
		dt, err := d.withTables(section)
		if err != nil {
			t.Fatal(err)
		}
		testRefDict(t, dt)
		var modes [simdLits + 1][8]int
		var flags [2]int
		for _, l := range simdLevels {
			// The blocks encode on the goroutine of the test, so the tests without the race detector take the other levels.
			if race.Enabled && l != level {
				continue
			}
			for _, src := range more {
				b, err := dt.Encode(nil, src, l)
				if err != nil {
					t.Fatal(err)
				}
				testDictDecode(t, dt, b, src)
				testDictReference(t, dt, b, src)
				if l == level {
					simdTestStats(t, b, &modes, &flags)
				}
			}
		}
		picked := 0
		for k := range modes {
			for m := 4 + k/simdLits; m < 8; m++ {
				picked += modes[k][m]
			}
		}
		if picked == 0 {
			t.Errorf("level %d: no block takes a dictionary table: %v", level, modes)
		}
	}
}

// TestDictTablesModel checks that the builder's model of put gives the sizes that put gives the streams of blocks
// with dictionary tables, for streams that no current table can code.
func TestDictTablesModel(t *testing.T) {
	d, err := NewDict(testDictRecords(1, 32<<10), -1)
	if err != nil {
		t.Fatal(err)
	}
	var train, test [][]byte
	for i := range 40 {
		train = append(train, testDictRecords(int64(100+i), 16<<10))
	}
	for i := range 4 {
		test = append(test, testDictRecords(int64(200+i), 16<<10<<(2*i)))
	}
	sc := new([256]uint64)
	levels := []int{LevelSuperFastSIMD, LevelFastestSIMD, LevelBalancedSIMD, LevelSmallestSIMD, LevelUltraSIMD, LevelFastestSIMD | LevelSIMDDelta}
	if race.Enabled {
		levels = []int{LevelFastestSIMD, LevelSmallestSIMD}
	}
	for _, level := range levels {
		section, _, err := buildDictTables(d, dtMem(train[:32]), dtMem(train[32:]), dictTablesOpts{level: level, workers: 2})
		if err != nil {
			t.Fatal(err)
		}
		dt, err := d.withTables(section)
		if err != nil {
			t.Fatal(err)
		}
		// The tables of the dictionary, as the builder holds them.
		var tabs [simdLits + 1][]*dtTable
		for k := range tabs {
			for i := range dt.tabs.n[k] {
				tab := &dt.tabs.tab[k][i]
				tabs[k] = append(tabs[k], &dtTable{lens: tab.lens, t: tab.t})
			}
		}
		checked, dicts := 0, 0
		for _, src := range test {
			s := dictSink{tables: true}
			if _, err := dt.encodeSIMDSink(nil, src, level, &s, encodeOpts{}); err != nil {
				t.Fatal(err)
			}
			var have [simdLits + 1]bool
			for _, e := range s.streams {
				k := min(e.layout, simdLits)
				if !have[k] {
					// put takes the first dictionary table with the least estimate, or another choice.
					u, est, best := newDTUnit(k, &e), -1, (*dtTable)(nil)
					for _, tab := range tabs[k] {
						if x := u.est(tab); x >= 0 && (est < 0 || x < est) {
							est, best = x, tab
						}
					}
					p, dict := u.pick(est), 0
					if p == dtDict {
						dict = u.coded(k, best, sc)
					}
					if size := u.size(p, dict); size != e.size {
						t.Fatalf("level %d stream %d: put gave %d bytes in mode %d, the model %d", level, e.layout, e.size, e.mode, size)
					}
					checked++
				}
				// A new table becomes the current one.
				have[k] = have[k] || e.mode >= simdCodeLens && dtPicked(k, e.mode) < 0
				if dtPicked(k, e.mode) >= 0 {
					dicts++
				}
			}
		}
		if checked == 0 || dicts == 0 {
			t.Fatalf("level %d: %d streams checked, %d took dictionary tables", level, checked, dicts)
		}
	}
}

// testBuildRecords returns n JSON records of seed, with words of a small vocabulary between their fields.
func testBuildRecords(seed int64, n int) [][]byte {
	rng := rand.New(rand.NewSource(seed))
	words := strings.Fields("alpha bravo charlie delta echo foxtrot golf hotel india juliet kilo lima mike november oscar papa")
	w := func() string { return words[rng.Intn(len(words))] }
	recs := make([][]byte, n)
	for i := range recs {
		recs[i] = fmt.Appendf(nil, `{"id":%d,"user":"%s_%s","kind":"%s","tags":["%s","%s"],"score":%d,"active":%t,"key":"%x"}`,
			rng.Intn(1e6), w(), w(), w(), w(), w(), rng.Intn(1000), rng.Intn(2) == 0, rng.Uint32())
	}
	return recs
}

// testBuildPlanted returns n blocks with phrase i of phrases in reps[i] of them, spread evenly.
// Each copy follows 1-8 random bytes, and the block ends with copies of byte(i) up to 300 bytes.
// The copies of block i have byte(i) before and after them, so no match of a copy extends past it,
// and nothing else of a block matches another.
func testBuildPlanted(seed int64, n int, phrases [][]byte, reps []int) [][]byte {
	rng := rand.New(rand.NewSource(seed))
	blocks := make([][]byte, n)
	for i := range blocks {
		var b []byte
		for p, ph := range phrases {
			b = binary.LittleEndian.AppendUint64(b, rng.Uint64())[:len(b)+1+rng.Intn(8)]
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

// testBuildParts returns the entries of the phrase book of the dictionary d, or nil without one, and its content.
func testBuildParts(t *testing.T, d *Dict) (ents [][]byte, content []byte) {
	t.Helper()
	b := d.Bytes()
	if b[dictIDSize] != 0 && b[dictIDSize] != dictFlagPhrases {
		t.Fatalf("flags %#x", b[dictIDSize])
	}
	b = b[dictIDSize+1:]
	if d.Bytes()[dictIDSize] == dictFlagPhrases {
		n, k := binary.Uvarint(b)
		book, err := Decode(nil, b[k:k+int(n)])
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
	content, err := Decode(nil, b)
	if err != nil {
		t.Fatal(err)
	}
	return ents, content
}

// testBuildBlockTypes returns the number of blocks of each type of blocks encoded at level with d.
func testBuildBlockTypes(t *testing.T, d *Dict, blocks [][]byte, level int) (types [6]int) {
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

// testPhraseBuilder returns a phraseBuilder of the first 3/4 of samples with the options opts, which tests on the rest,
// and the test samples.
func testPhraseBuilder(t *testing.T, samples [][]byte, opts ...DictBuildOption) (*phraseBuilder, [][]byte) {
	t.Helper()
	o, err := newDictBuildOpts([]int{LevelBalanced}, opts)
	if err != nil {
		t.Fatal(err)
	}
	n := len(samples) * 3 / 4
	return newPhraseBuilder(samples[:n], dtMem(samples[n:]), o), samples[n:]
}

// testPhraseBuild returns the dictionary that b builds for content at level, checked as builds check them.
func testPhraseBuild(t *testing.T, b *phraseBuilder, content []byte, level int) DictBuild {
	t.Helper()
	var r DictBuild
	ents, uses, others, err := b.start(content, level, &r)
	if err != nil {
		t.Fatal(err)
	}
	d, err := b.finish(content, ents, uses, others, level, 1, &r)
	if err != nil {
		t.Fatal(err)
	}
	if r.Size, err = b.check(d, level); err != nil {
		t.Fatal(err)
	}
	r.Dict = d
	return r
}

// testBuildEntries returns the number of entries of the phrase book of d, 0 without one.
func testBuildEntries(d *Dict) int {
	return max(d.Info().PhraseEntries, 0)
}

func TestDictBuildCandidates(t *testing.T) {
	phrases := [][]byte{
		[]byte("a phrase in many blocks"),
		[]byte("The quick brown fox jumps over a lazy dog, then packs my box with five dozen liquor jugs and quietly"),
		[]byte("a phrase in some blocks"),
		[]byte("a phrase in one block"),
	}
	if len(phrases[1]) != 100 {
		t.Fatal(len(phrases[1]))
	}
	train := testBuildPlanted(1, 100, phrases, []int{100, 50, 10, 1})
	b := newPhraseBuilder(train, dtMem(nil), &dictBuildOpts{phrases: dictMaxEntries, effort: 2, workers: 4})
	cands, err := b.collect(LevelSmallest)
	if err != nil {
		t.Fatal(err)
	}
	// The phrase of 100 bytes is cut in pieces of 64 and 36 bytes from its start, which are seen as often.
	// Then the phrase in some blocks, which is seen less often.
	long := phrases[1]
	want := [][]byte{phrases[0], long[:64], long[64:], phrases[2]}
	slices.SortFunc(want[1:3], bytes.Compare)
	if len(cands) < len(want) || !slices.EqualFunc(cands[:len(want)], want, bytes.Equal) {
		t.Fatalf("candidates start %q, want %q", cands[:min(len(cands), len(want)+2)], want)
	}
	for _, c := range cands {
		if len(c) < phraseMinEntry || len(c) > dictMaxEntry || bytes.Contains(c, phrases[3]) {
			t.Errorf("candidate %q", c)
		}
	}
	// Records: each candidate occurs at least twice in the training data, and the joints of the fields are in candidates.
	recs := testBuildRecords(1, 400)
	b = newPhraseBuilder(recs, dtMem(nil), &dictBuildOpts{phrases: dictMaxEntries, effort: 2, workers: 4})
	if cands, err = b.collect(LevelSmallest); err != nil {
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
	// The candidates of each effort, for all levels: those of Balanced and Smallest.
	for effort, levels := range map[int][]int{1: {LevelBalanced, LevelSmallest}, 2: {LevelBalanced, LevelSmallest}, 3: {LevelBalanced, LevelSmallest}} {
		b := newPhraseBuilder(recs, dtMem(nil), &dictBuildOpts{phrases: dictMaxEntries, effort: effort, workers: 4})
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

func TestDictBuildRefine(t *testing.T) {
	used := [][]byte{[]byte("an entry the blocks use"), []byte("another entry that they use")}
	// The fast levels find one entry for the first 6 bytes they hash, so the junk doesn't share them with the entries used.
	junk := [][]byte{[]byte("an unused entry of the blocks"), []byte("nor this one")}
	train := testBuildPlanted(2, 60, used, []int{60, 20})
	for _, level := range []int{LevelFastest, LevelBalanced, LevelSmallest, LevelUltra, LevelFastestSIMD, LevelSmallestSIMD} {
		b := newPhraseBuilder(train, dtMem(nil), &dictBuildOpts{phrases: dictMaxEntries, effort: 3, workers: 2})
		ents, uses, err := b.refine(nil, [][]byte{junk[0], used[1], junk[1], used[0]}, level)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.EqualFunc(ents, used, bytes.Equal) || uses[1] == 0 || uses[0] <= uses[1] {
			t.Errorf("level %d: entries %q, uses %v", level, ents, uses)
		}
	}
}

// testPhraseCollision returns two entries of 16 random bytes whose first k.hash bytes differ, and share a slot of a table
// of their hash of bits bits, but not of bits+1. With a short table, they share their first 4 bytes, and so its slot.
func testPhraseCollision(rng *rand.Rand, k phraseKey, bits uint8) (a, b []byte) {
	h, h1, prefix := newDictHasher(k.hash, bits), newDictHasher(k.hash, bits+1), testRandBytes(rng, 4)
	seen := map[int][][]byte{}
	for {
		e := testRandBytes(rng, 16)
		if k.short > 0 {
			copy(e, prefix)
		}
		v := binary.LittleEndian.Uint64(e)
		s := h.hash(v)
		for _, o := range seen[s] {
			if u := binary.LittleEndian.Uint64(o); !bytes.Equal(o[:k.hash], e[:k.hash]) && h1.hash(u) != h1.hash(v) {
				return o, e
			}
		}
		seen[s] = append(seen[s], e)
	}
}

// testPhraseUses returns the uses of the entries ents in src at level, with content.
func testPhraseUses(t *testing.T, content, src []byte, level int, ents ...[]byte) []int {
	t.Helper()
	strs := make([]string, len(ents))
	for i, e := range ents {
		strs[i] = string(e)
	}
	var s dictSink
	if _, err := dictEncodeGo(testPhraseDict(t, content, -1, strs), nil, src, level, &s); err != nil {
		t.Fatal(err)
	}
	uses := make([]int, len(ents))
	for _, e := range s.ents {
		uses[e]++
	}
	return uses
}

// TestDictBuildPhraseKey checks phraseKeyOf against the encoders of the levels with phrase tables, in each setup and
// class: of two entries that share the slot it gives, but not that of one more bit, they never take the second, and take it
// alone; of two that share a slot of one bit less only, they take the second.
func TestDictBuildPhraseKey(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	content, filler := testDictRecords(1, 4<<10), testDictRecords(2, 1<<20)
	for _, level := range []int{LevelFastest, LevelBalanced, LevelSuperFastSIMD, LevelFastestSIMD, LevelBalancedSIMD} {
		for _, n := range []int{1 << 10, 4 << 10, 16 << 10, 30 << 10, 50 << 10, 100 << 10, 1 << 20} {
			k := phraseKeyOf(level, n, len(content))
			a, b := testPhraseCollision(rng, k, k.bits)
			c, d := testPhraseCollision(rng, k, k.bits-1)
			src := make([]byte, 0, n+len(b))
			for p := 0; len(src) < n; p += 150 {
				src = append(append(src, filler[p:p+150]...), b...)
			}
			src = src[:n]
			if u := testPhraseUses(t, content, src, level, b); u[0] == 0 {
				t.Errorf("level %d, %d bytes: the entry alone not taken", level, n)
			}
			if u := testPhraseUses(t, content, src, level, a, b); u[1] != 0 {
				t.Errorf("level %d, %d bytes, %+v: the entry that shares the slot of another taken %d times", level, n, k, u[1])
			}
			if u := testPhraseUses(t, content, bytes.ReplaceAll(src, b, d), level, c, d); u[1] == 0 {
				t.Errorf("level %d, %d bytes, %+v: the entry that shares the slot of one bit less with another not taken", level, n, k)
			}
		}
	}
	for _, level := range []int{LevelSuperFast, LevelSmallest, LevelUltra, LevelSmallestSIMD, LevelUltraSIMD} {
		if k := phraseKeyOf(level, 1<<20, len(content)); k != (phraseKey{}) {
			t.Errorf("level %d: tables %+v", level, k)
		}
	}
}

// TestDictBuildRefineKeyed checks that refineKeyed keeps an entry that the training blocks use behind one that shares
// its slot and that they don't use, which refine drops, and leaves out entries the tables can't hold.
func TestDictBuildRefineKeyed(t *testing.T) {
	rng := rand.New(rand.NewSource(2))
	content, filler := testDictRecords(1, 4<<10), testDictRecords(3, 1<<20)
	for _, level := range []int{LevelFastest, LevelBalanced, LevelSuperFastSIMD, LevelFastestSIMD, LevelBalancedSIMD, LevelBalancedSIMD | LevelSIMDDelta} {
		var train [][]byte
		b := newPhraseBuilder(nil, dtMem(nil), &dictBuildOpts{phrases: dictMaxEntries, effort: 1, workers: 2})
		b.block = 64 << 10
		k := phraseKeyOf(level, b.block, len(content))
		junk, used := testPhraseCollision(rng, k, k.bits)
		for i := range 8 {
			var blk []byte
			for p := i << 16; len(blk) < b.block; p += 200 {
				blk = append(append(blk, filler[p:p+200]...), used...)
			}
			train = append(train, blk[:b.block])
		}
		b.train = train
		cands := [][]byte{junk, used, []byte("short")}
		if ents, _, err := b.refine(content, cands, level); err != nil || len(ents) != 0 {
			t.Fatalf("level %d: refine kept %q (%v)", level, ents, err)
		}
		ents, uses, err := b.refineLevel(content, cands, level)
		if err != nil || len(ents) != 1 || !bytes.Equal(ents[0], used) || uses[0] == 0 {
			t.Errorf("level %d: refineKeyed kept %q, uses %v (%v)", level, ents, uses, err)
		}
	}
}

// TestDictBuildPhrasesAnyLevel checks that DictBuildPhrasesAnyLevel adds the entries that LevelSmallest uses, short ones
// too, to the phrase book of a level with phrase tables, after the entries that the level keeps without it,
// with a share and a size limit too, and that builds with it work.
func TestDictBuildPhrasesAnyLevel(t *testing.T) {
	recs := testBuildRecords(10, 1200)
	content := bytes.Join(recs[:20], nil)
	short := func(ents [][]byte) bool {
		return slices.ContainsFunc(ents, func(e []byte) bool { return len(e) < phraseKeyMin })
	}
	levels := []int{LevelBalanced, LevelFastestSIMD}
	if race.Enabled {
		// BuildDicts below covers the builder with the entries of any level; the comparisons run without the race detector.
		levels = nil
	}
	for _, level := range levels {
		build := func(opts ...DictBuildOption) (*phraseBuilder, DictBuild) {
			b, _ := testPhraseBuilder(t, recs, append(opts, DictBuildConcurrency(4))...)
			return b, testPhraseBuild(t, b, content, level)
		}
		// The size limit leaves room for some of the others.
		_, r := build(DictBuildPhraseMaxSize(1 << 20))
		limit := r.StoredPhrases + 300
		for name, opts := range map[string][]DictBuildOption{
			"default": nil,
			"share":   {DictBuildPhraseMinShare(0.002)},
			"size":    {DictBuildPhraseMaxSize(limit)},
		} {
			_, r := build(opts...)
			own, _ := testBuildParts(t, r.Dict)
			b, r := build(append(opts, DictBuildPhrasesAnyLevel(true))...)
			all, _ := testBuildParts(t, r.Dict)
			if len(own) == 0 || len(all) <= len(own) || short(own) || name != "size" && !short(all) {
				t.Errorf("%s, level %d: %d entries, short %v; with the others %d, short %v", name, level, len(own), short(own), len(all), short(all))
			}
			// The entries of the level keep their numbers, which give them the slots of the phrase tables that trim measured.
			if len(all) < len(own) || !slices.EqualFunc(all[:len(own)], own, bytes.Equal) {
				t.Errorf("%s, level %d: the first %d entries are not those of the level alone", name, level, len(own))
			}
			if name == "size" {
				if r.StoredPhrases > limit {
					t.Errorf("size, level %d: phrase book of %d bytes, limit %d", level, r.StoredPhrases, limit)
				}
				continue
			}
			// The book holds every entry that LevelSmallest uses, also those that the level uses but doesn't keep.
			cands, err := b.candidates()
			if err != nil {
				t.Fatal(err)
			}
			used, err := b.uses(dtMem(b.train), LevelSmallest, content, cands)
			if err != nil {
				t.Fatal(err)
			}
			smallest, _ := entriesByUses(cands, used)
			in := map[string]bool{}
			for _, e := range all {
				in[string(e)] = true
			}
			if missing := slices.DeleteFunc(smallest, func(e []byte) bool { return in[string(e)] }); len(missing) > 0 {
				t.Errorf("%s, level %d: %d entries that LevelSmallest uses left out", name, level, len(missing))
			}
		}
	}
	var samples [][]byte
	for i := range 32 {
		samples = append(samples, testDictRecords(int64(200+i), 8<<10))
	}
	levels = []int{LevelBalanced, LevelBalancedSIMD}
	builds, err := BuildDicts(samples, levels, DictBuildContentSize(2<<10), DictBuildPhrasesAnyLevel(true), DictBuildConcurrency(4))
	if err != nil {
		t.Fatal(err)
	}
	testDictBuilds(t, builds, levels, dictTestLast(samples)[len(samples)*3/4:])
}

func TestDictBuildByShare(t *testing.T) {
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
		if got := entriesByShare(tc.uses, tc.share); !slices.Equal(got, tc.want) {
			t.Errorf("entriesByShare(%v, %d) = %v, want %v", tc.uses, tc.share, got, tc.want)
		}
	}
}

func TestDictBuildBySize(t *testing.T) {
	rng := rand.New(rand.NewSource(3))
	ents, uses := make([][]byte, 200), make([]int64, 200)
	for i := range ents {
		ents[i] = testRandBytes(rng, phraseMinEntry+rng.Intn(dictMaxEntry-phraseMinEntry+1))
		uses[i] = int64(1 + rng.Intn(50))
	}
	// The order of value: uses per byte, with a length byte for each entry, then uses, then bytes.
	order := make([]int, len(ents))
	for i := range order {
		order[i] = i
	}
	slices.SortFunc(order, func(x, y int) int {
		vx, vy := float64(uses[x])/float64(len(ents[x])+1), float64(uses[y])/float64(len(ents[y])+1)
		switch {
		case vx > vy:
			return -1
		case vx < vy:
			return 1
		case uses[x] != uses[y]:
			return int(uses[y] - uses[x])
		}
		return bytes.Compare(ents[x], ents[y])
	})
	first := func(n int) []int { return slices.Sorted(slices.Values(order[:n])) }
	// raw is the size of the uncompressed phrase book, which grows with each entry.
	raw := func(ents [][]byte) int { return len(phraseBookBytes(ents)) }
	for _, limit := range []int{0, 2, 70, 1000, 5000, 1 << 20} {
		keep := entriesBySize(ents, uses, limit, raw)
		n := len(keep)
		// The most valuable entries, the most that fit.
		if !slices.Equal(keep, first(n)) || n > 0 && raw(pickAt(ents, keep)) > limit || n < len(ents) && raw(pickAt(ents, first(n+1))) <= limit {
			t.Fatalf("limit %d: kept %d entries, %v", limit, n, keep)
		}
		if limit == 1<<20 && n != len(ents) || limit == 1000 && n == 0 {
			t.Fatalf("limit %d: kept %d of %d", limit, n, len(ents))
		}
	}
}

func TestDictBuildLayout(t *testing.T) {
	for i, want := range map[int]int{0: 1, 1: 3, 2: 3, 3: 7, 6: 7, 7: 15, 32766: 32767, 32767: 65535, 65534: 65535} {
		if got := phraseClassEnd(i, true); got != want {
			t.Errorf("SIMD class of %d ends at %d, want %d", i, got, want)
		}
	}
	for i, want := range map[int]int{0: 64, 63: 64, 64: 256, 255: 256, 256: 1 << 14, 16383: 1 << 14, 16384: dictMaxEntries, 65534: dictMaxEntries} {
		if got := phraseClassEnd(i, false); got != want {
			t.Errorf("MinLZ class of %d ends at %d, want %d", i, got, want)
		}
	}
	rng := rand.New(rand.NewSource(4))
	ents := make([][]byte, 300)
	for i := range ents {
		ents[i] = fmt.Appendf(nil, "%x", rng.Uint32())
	}
	for _, level := range []int{LevelSmallest, LevelSmallestSIMD} {
		out := phraseLayout(ents, level, len(ents))
		for lo := 0; lo < len(out); {
			hi := min(phraseClassEnd(lo, level == LevelSmallestSIMD), len(out))
			want := slices.Clone(ents[lo:hi])
			slices.SortFunc(want, bytes.Compare)
			if !slices.EqualFunc(out[lo:hi], want, bytes.Equal) {
				t.Fatalf("level %d: entries %d-%d", level, lo, hi)
			}
			lo = hi
		}
	}
}

func TestDictBuildUsesEntries(t *testing.T) {
	for _, level := range []int{LevelUncompressed, LevelSuperFast, LevelFastest, LevelBalanced, LevelSmallest, LevelUltra,
		LevelSuperFastSIMD, LevelFastestSIMD, LevelBalancedSIMD, LevelSmallestSIMD, LevelUltraSIMD} {
		got, err := levelUsesEntries(level)
		if err != nil {
			t.Fatal(err)
		}
		// The levels from Fastest up write blocks of type 5, or of type 4 at the SIMD levels.
		want := level >= LevelFastest
		if got != want {
			t.Errorf("level %d: uses entries %v, want %v", level, got, want)
		}
	}
}

// TestDictBuildPhrases builds phrase books for records at every level, and checks that the dictionaries round-trip
// with both decoders, that the levels that take entries get a phrase book and write blocks of type 4 or 5,
// and that the phrase book gains. Dictionaries of content alone are stored smaller than NewDict stores them.
func TestDictBuildPhrases(t *testing.T) {
	recs := testBuildRecords(5, 1200)
	content := bytes.Join(recs[:40], nil)
	canonical, err := NewDict(content, -1)
	if err != nil {
		t.Fatal(err)
	}
	b, test := testPhraseBuilder(t, recs, DictBuildConcurrency(4))
	levels := []int{LevelSuperFast, LevelFastest, LevelBalanced, LevelSmallest, LevelUltra,
		LevelSuperFastSIMD, LevelFastestSIMD, LevelBalancedSIMD, LevelSmallestSIMD, LevelUltraSIMD}
	if testing.Short() {
		levels = []int{LevelSuperFast, LevelFastest, LevelBalancedSIMD}
	}
	for _, level := range levels {
		r := testPhraseBuild(t, b, content, level)
		uses, _ := levelUsesEntries(level)
		ents, stored := testBuildParts(t, r.Dict)
		rd := testRefDict(t, r.Dict)
		var size int64
		for _, src := range test {
			blk, err := r.Dict.Encode(nil, src, level)
			if err != nil {
				t.Fatal(err)
			}
			size += int64(len(blk))
			if got, err := reference.DecodeBlockDict(rd, blk); err != nil || !bytes.Equal(got, src) {
				t.Fatalf("level %d: reference: %v", level, err)
			}
		}
		types := testBuildBlockTypes(t, r.Dict, test, level)
		n := testBuildEntries(r.Dict)
		t.Logf("level %d: %d entries in %d bytes, content in %d; test samples without a dictionary %d, content %d, dictionary %d bytes; block types %v",
			level, n, r.StoredPhrases, r.StoredContent, r.Without, r.Content, r.Size, types)
		switch {
		case size != r.Size || r.Content >= r.Without:
			t.Errorf("level %d: sizes %d, %d, %d, encoded %d", level, r.Without, r.Content, r.Size, size)
		case !bytes.Equal(stored, content) || len(r.Dict.Bytes()) != dictIDSize+1+r.StoredContent+r.StoredPhrases || r.StoredContent >= len(content):
			t.Errorf("level %d: content of %d bytes in %d, book in %d, dictionary of %d", level, len(content), r.StoredContent, r.StoredPhrases, len(r.Dict.Bytes()))
		case !uses && (ents != nil || n != 0 || r.StoredPhrases != 0):
			t.Errorf("level %d: %d entries", level, len(ents))
		case !uses && (len(r.Dict.Bytes()) >= len(canonical.Bytes()) || r.Dict.ID() == canonical.ID()):
			t.Errorf("level %d: %d bytes, as NewDict %d", level, len(r.Dict.Bytes()), len(canonical.Bytes()))
		case uses && (len(ents) != n || n == 0 || types[4]+types[5] == 0 || r.Size >= r.Content):
			t.Errorf("level %d: %d entries, %d in the phrase book, types %v, size %d with content %d", level, n, len(ents), types, r.Size, r.Content)
		}
	}
}

// TestDictBuildTrim checks the options that trim the phrase book: the entries that a share and a size keep,
// and the most entries.
func TestDictBuildTrim(t *testing.T) {
	recs := testBuildRecords(6, 1200)
	content := bytes.Join(recs[:20], nil)
	const level = LevelSmallest
	b, test := testPhraseBuilder(t, recs, DictBuildConcurrency(4))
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
	def := testPhraseBuild(t, b, content, level)
	// The default keeps the entries used at least 1, 2 or 4 times.
	if n, _ := testBuildParts(t, def.Dict); !slices.ContainsFunc([]int64{1, 2, 4}, func(u int64) bool {
		k := 0
		for k < len(uses) && uses[k] >= u {
			k++
		}
		return k == len(n)
	}) {
		t.Errorf("default kept %d of %d entries", len(n), len(refined))
	}
	if race.Enabled {
		// The trims change what the builder keeps, not how its goroutines run: the tests without the race detector check them.
		return
	}

	const share = 2000
	testUses, err := b.uses(dtMem(test), level, content, refined)
	if err != nil {
		t.Fatal(err)
	}
	want := pickAt(refined, entriesByShare(testUses, share))
	b, _ = testPhraseBuilder(t, recs, DictBuildPhraseMinShare(0.002), DictBuildConcurrency(2))
	r := testPhraseBuild(t, b, content, level)
	if got, _ := testBuildParts(t, r.Dict); len(want) == len(refined) || !slices.EqualFunc(got, phraseLayout(want, level, len(want)), bytes.Equal) {
		t.Errorf("share %d: kept %d of %d entries, want %d", share, len(got), len(refined), len(want))
	}

	limits := []int{100, 1000, r.StoredPhrases - 1}
	if testing.Short() {
		limits = limits[1:2]
	}
	for _, limit := range limits {
		b, _ = testPhraseBuilder(t, recs, DictBuildPhraseMaxSize(limit), DictBuildConcurrency(2))
		r := testPhraseBuild(t, b, content, level)
		got, _ := testBuildParts(t, r.Dict)
		if r.StoredPhrases > limit || len(got) == 0 || len(phraseSection(got, storeSmallest)) != r.StoredPhrases {
			t.Errorf("size %d: %d entries in %d bytes", limit, len(got), r.StoredPhrases)
		}
	}

	if !testing.Short() {
		b, _ = testPhraseBuilder(t, recs, DictBuildPhrases(50), DictBuildPhraseMinShare(1e-6), DictBuildConcurrency(2))
		r = testPhraseBuild(t, b, content, level)
		if got, _ := testBuildParts(t, r.Dict); len(got) == 0 || len(got) > 50 {
			t.Errorf("50 entries: %d", len(got))
		}
	}
	b, _ = testPhraseBuilder(t, recs, DictBuildPhrases(0), DictBuildConcurrency(2))
	r = testPhraseBuild(t, b, content, level)
	if got, _ := testBuildParts(t, r.Dict); got != nil || r.StoredPhrases != 0 || b.collated {
		t.Errorf("no entries: %d entries, collated %v", len(got), b.collated)
	}
}

// TestDictBuildTrimNone checks that a share and a size limit keep no phrase book where the default keeps none:
// samples of lines that the content holds, at LevelFastest. Before, both kept one, and the test samples got 4-5% larger.
func TestDictBuildTrimNone(t *testing.T) {
	const chars = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789 ,.:"
	rng := rand.New(rand.NewSource(1))
	lines := make([][]byte, 1200)
	for i := range lines {
		l := make([]byte, 60+rng.Intn(40))
		for j := range l {
			l[j] = chars[rng.Intn(len(chars))]
		}
		lines[i] = append(l, '\n')
	}
	samples := make([][]byte, 800)
	for i := range samples {
		for range 10 {
			samples[i] = append(samples[i], lines[rng.Intn(len(lines))]...)
		}
	}
	content := bytes.Join(lines, nil)
	for name, opts := range map[string][]DictBuildOption{
		"default": nil,
		"size":    {DictBuildPhraseMaxSize(1 << 20)},
		"share":   {DictBuildPhraseMinShare(1e-6)},
	} {
		b, _ := testPhraseBuilder(t, samples, append(opts, DictBuildConcurrency(4))...)
		if r := testPhraseBuild(t, b, content, LevelFastest); r.StoredPhrases != 0 || r.Size != r.Content {
			t.Errorf("%s: %d entries in %d bytes; test samples %d bytes, with the content alone %d",
				name, testBuildEntries(r.Dict), r.StoredPhrases, r.Size, r.Content)
		}
	}
}

// TestDictBuildDefaultTrim checks the default trimming at a fast level and at Smallest: the fewest entries, of none and
// those used at least 4, 2 and 1 times in training, whose size on the test samples is within the tolerance of the level of the least,
// and none unless they save the minimum gain of the level.
func TestDictBuildDefaultTrim(t *testing.T) {
	recs := testBuildRecords(8, 1200)
	content := bytes.Join(recs[:20], nil)
	levels := []int{LevelBalanced, LevelSmallest}
	if testing.Short() {
		levels = levels[:1]
	}
	for _, level := range levels {
		b, test := testPhraseBuilder(t, recs, DictBuildConcurrency(4))
		cands, err := b.candidates()
		if err != nil {
			t.Fatal(err)
		}
		refined, uses, err := b.refineLevel(content, cands, level)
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
			d, err := NewDict(content, -1)
			if k > 0 {
				d, err = phraseTemp(content, phraseLayout(refined[:k], level, k))
			}
			if err != nil {
				t.Fatal(err)
			}
			size, err := b.encode(dtMem(test), level, d, nil)
			if err != nil {
				t.Fatal(err)
			}
			ks, sizes = append(ks, k), append(sizes, size)
		}
		want := ks[phraseChoice(sizes, level)]
		r := testPhraseBuild(t, b, content, level)
		n := testBuildEntries(r.Dict)
		t.Logf("level %d: prefixes %v, sizes %v: %d entries", level, ks, sizes, n)
		if n != want || want == 0 {
			t.Errorf("level %d: %d entries, want %d of prefixes %v with sizes %v", level, n, want, ks, sizes)
		}
	}
	// The sizes of the test blocks with the content alone, then with more entries each.
	for _, c := range []struct {
		level int
		sizes []int64
		want  int
	}{
		{LevelSuperFastSIMD, []int64{1000, 971}, 0},
		{LevelSuperFastSIMD, []int64{1000, 970}, 1},
		{LevelFastest, []int64{1000, 986}, 0},
		{LevelFastest, []int64{1000, 985}, 1},
		{LevelFastestSIMD | LevelSIMDDelta, []int64{1000, 993}, 0},
		{LevelFastestSIMD | LevelSIMDDelta, []int64{1000, 992}, 1},
		{LevelBalanced, []int64{1000, 998}, 0},
		{LevelBalancedSIMD, []int64{1000, 997}, 1},
		{LevelBalanced, []int64{1000, 905, 901, 900}, 2},
		// Fewer entries within the tolerance must also save the minimum gain.
		{LevelBalanced, []int64{1000, 1001, 997}, 2},
		{LevelBalanced, []int64{1000, 999, 998, 996}, 3},
		{LevelSmallest, []int64{1000, 1000}, 0},
		{LevelSmallest, []int64{1000, 999, 998}, 2},
		{LevelUltraSIMD, []int64{1000, 1001}, 0},
	} {
		if got := phraseChoice(c.sizes, c.level); got != c.want {
			t.Errorf("level %d, sizes %v: %d, want %d", c.level, c.sizes, got, c.want)
		}
	}

	if race.Enabled {
		return
	}
	// With uses counted on more bytes than the training blocks, the thresholds are times as many, and 1.
	b, test := testPhraseBuilder(t, recs, DictBuildConcurrency(4))
	cands, err := b.candidates()
	if err != nil {
		t.Fatal(err)
	}
	refined, uses, err := b.refine(content, cands, LevelSmallest)
	if err != nil {
		t.Fatal(err)
	}
	const scale = 3
	ks, sizes := []int{0}, []int64{-1}
	for _, u := range []int64{4 * scale, 2 * scale, scale, 1} {
		k := 0
		for k < len(uses) && uses[k] >= u {
			k++
		}
		d, err := phraseTemp(content, phraseLayout(refined[:k], LevelSmallest, k))
		if err != nil {
			t.Fatal(err)
		}
		size, err := b.encode(dtMem(test), LevelSmallest, d, nil)
		if err != nil {
			t.Fatal(err)
		}
		ks, sizes = append(ks, k), append(sizes, size)
	}
	if sizes[0], err = b.encode(dtMem(test), LevelSmallest, testNewDict(t, content), nil); err != nil {
		t.Fatal(err)
	}
	want := ks[slices.Index(sizes, slices.Min(sizes))]
	got, err := b.trim(content, refined, uses, nil, LevelSmallest, sizes[0], scale)
	if err != nil || len(got) != want {
		t.Errorf("scale %d: %d entries, want %d of prefixes %v with sizes %v (%v)", scale, len(got), want, ks, sizes, err)
	}
}

// testNewDict returns NewDict of content.
func testNewDict(t *testing.T, content []byte) *Dict {
	t.Helper()
	d, err := NewDict(content, -1)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

// TestDictBuildCount checks pass 2: the uses of the entries and the reads of the content that it counts at each level,
// at any concurrency, against those of the phrase builder and the copies that the reference decoder walks.
// Levels without a phrase book or copies to count get none. Content that no copy reads is refilled where that measures smaller.
func TestDictBuildCount(t *testing.T) {
	nrecs := 1600
	if testing.Short() {
		nrecs = 800
	}
	recs := testBuildRecords(9, nrecs)
	// The content starts with random bytes, which no block copies.
	rng := rand.New(rand.NewSource(1))
	content := append(testRandBytes(rng, 2000), bytes.Join(recs[:30], nil)...)
	levels := []int{LevelFastest, LevelBalanced, LevelSmallest, LevelBalancedSIMD}
	if !testing.Short() {
		levels = append(levels, LevelUltra, LevelSmallestSIMD, LevelUltraSIMD)
	}
	if race.Enabled {
		// Under race, a level of each kind covers the workers; the others run without it.
		levels = []int{LevelFastest, LevelBalanced, LevelBalancedSIMD}
	}
	b, test := testPhraseBuilder(t, recs, DictBuildConcurrency(4))
	train := recs[:len(recs)-len(test)]
	cands, err := b.candidates()
	if err != nil {
		t.Fatal(err)
	}
	o := &dictBuildOpts{levels: levels, workers: 4}
	contents, books := make([][]byte, len(levels)), make([][][]byte, len(levels))
	for l, level := range levels {
		contents[l] = content
		// Fastest gets no phrase book, and its encoders report no copies, so pass 2 leaves it out.
		if level != LevelFastest {
			books[l] = cands[:200]
		}
	}
	counts, n, err := o.count(b, dtMem(train), contents, books)
	if err != nil || n != dictBytes(train) {
		t.Fatalf("%d bytes counted of %d: %v", n, dictBytes(train), err)
	}
	again := counts
	if !race.Enabled {
		// One worker counts as several, which needs no race detector.
		b1 := *b
		b1.workers = 1
		o1 := *o
		o1.workers = 1
		if again, _, err = o1.count(&b1, dtMem(train), contents, books); err != nil {
			t.Fatal(err)
		}
	}
	for l, level := range levels {
		c := counts[l]
		if !slices.Equal(c.uses, again[l].uses) || !slices.Equal(c.reads, again[l].reads) {
			t.Errorf("level %d: other counts with one worker", level)
		}
		if level == LevelFastest {
			if c.uses != nil || c.reads != nil {
				t.Errorf("level %d: counted", level)
			}
			continue
		}
		uses, err := b.uses(dtMem(train), level, content, books[l])
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(c.uses, uses) || slices.Max(uses) == 0 {
			t.Errorf("level %d: uses differ from the phrase builder's", level)
		}
		if race.Enabled {
			// The walks of the reference run on the goroutine of the test: the tests without the race detector check the reads.
			continue
		}
		d, err := phraseTemp(content, books[l])
		if err != nil {
			t.Fatal(err)
		}
		read := make([]bool, len(content))
		var s dictSink
		for _, src := range train {
			blk, err := dictEncodeGo(d, nil, src, level, &s)
			if err != nil {
				t.Fatal(err)
			}
			if dictStored(blk) {
				continue
			}
			copies, _ := testWalkOps(t, d, blk)
			for _, cp := range copies {
				for p := len(content) + cp[0] - cp[2]; p < min(len(content), len(content)+cp[0]-cp[2]+cp[1]); p++ {
					read[p] = true
				}
			}
		}
		for i, r := range c.reads {
			if (r > 0) != read[i] || r < 0 {
				t.Fatalf("level %d: byte %d of the content read %d times, by the blocks %v", level, i, r, read[i])
			}
		}
		if slices.Max(c.reads[:2000]) != 0 || slices.Max(c.reads) == 0 {
			t.Errorf("level %d: the random bytes are read", level)
		}
	}

	// Refill replaces the random bytes, and the test samples get smaller.
	_, params, err := cover.Optimize(append(slices.Clone(train), test...), len(content), cover.OptimizeParams{Steps: 4}, func([]byte, [][]byte, int) int64 { return 0 })
	if err != nil {
		t.Fatal(err)
	}
	ps := slices.Repeat(params, len(levels))
	builds := make([]DictBuild, len(levels))
	refilled := slices.Clone(contents)
	if err := o.refill(b, train, refilled, ps, counts, n, books, builds); err != nil {
		t.Fatal(err)
	}
	for l, level := range levels {
		c := refilled[l]
		if level == LevelFastest {
			if !bytes.Equal(c, content) {
				t.Errorf("level %d: refilled", level)
			}
			continue
		}
		if len(c) > len(content) || bytes.Contains(c, content[500:600]) || !bytes.HasSuffix(c, content[len(content)-100:]) {
			t.Errorf("level %d: content of %d bytes, not refilled in front", level, len(c))
			continue
		}
		var size [2]int64
		for i, c := range [][]byte{content, c} {
			d, err := phraseTemp(c, books[l])
			if err != nil {
				t.Fatal(err)
			}
			size[i], _ = b.encode(dtMem(test), level, d, nil)
		}
		alone, _ := b.encode(dtMem(test), level, testNewDict(t, c), nil)
		if builds[l].Content != alone || size[1] >= size[0] {
			t.Errorf("level %d: %d bytes, refilled %d; content alone %d, reported %d", level, size[0], size[1], alone, builds[l].Content)
		}
	}
}

// TestDictBuildOptions checks that BuildDicts and BuildStreamDicts reject options, levels, samples and streams
// out of range, and take those at the ends of the ranges.
func TestDictBuildOptions(t *testing.T) {
	recs := testBuildRecords(9, 60)
	stream := bytes.NewReader(bytes.Join(recs, nil))
	levels := []int{LevelFastest}
	for i, tc := range []struct {
		opt DictBuildOption
		ok  bool
	}{
		{DictBuildContentSize(0), false}, {DictBuildContentSize(MaxDictContentSize + 1), false},
		{DictBuildContentSize(63), false}, {DictBuildContentSize(64), true}, {DictBuildContentSize(MaxDictContentSize), true},
		{DictBuildPhrases(-1), false}, {DictBuildPhrases(65536), false}, {DictBuildPhrases(0), true}, {DictBuildPhrases(65535), true},
		{DictBuildPhraseMinShare(-0.1), false}, {DictBuildPhraseMinShare(1.01), false}, {DictBuildPhraseMinShare(4e-7), false},
		{DictBuildPhraseMinShare(7.5e-7), false}, {DictBuildPhraseMinShare(math.Nextafter(1e-6, 0)), false},
		{DictBuildPhraseMinShare(math.NaN()), false}, {DictBuildPhraseMinShare(0), true}, {DictBuildPhraseMinShare(1e-6), true},
		{DictBuildPhraseMinShare(1), true},
		{DictBuildPhraseMaxSize(-1), false}, {DictBuildPhraseMaxSize(0), true},
		{DictBuildTables(-1), false}, {DictBuildTables(5), false}, {DictBuildTables(0), true}, {DictBuildTables(4), true},
		{DictBuildEffort(0), false}, {DictBuildEffort(4), false}, {DictBuildEffort(1), true}, {DictBuildEffort(3), true},
		{DictBuildMemory(0), false}, {DictBuildMemory(1 << 40), true},
		{DictBuildConcurrency(0), false}, {DictBuildConcurrency(1), true},
	} {
		if err := tc.opt(&dictBuildOpts{}); (err == nil) != tc.ok {
			t.Errorf("option %d: %v, want ok %v", i, err, tc.ok)
		}
	}
	small := DictBuildContentSize(256)
	for _, tc := range []struct {
		name   string
		levels []int
		opt    DictBuildOption
	}{
		{"no levels", nil, small},
		{"uncompressed", []int{LevelUncompressed}, small},
		{"invalid level", []int{10}, small},
		{"Smallest SIMD with delta", []int{LevelSmallestSIMD | LevelSIMDDelta}, small},
		{"level twice", []int{LevelFastest, LevelBalanced, LevelFastest}, small},
		{"bad option", levels, DictBuildEffort(5)},
	} {
		if _, err := BuildDicts(recs, tc.levels, small, tc.opt); err == nil {
			t.Errorf("BuildDicts, %s: no error", tc.name)
		}
		if _, err := BuildStreamDicts(stream, stream.Size(), 1024, tc.levels, small, tc.opt); err == nil {
			t.Errorf("BuildStreamDicts, %s: no error", tc.name)
		}
	}
	for _, tc := range []struct {
		name    string
		samples [][]byte
		opt     DictBuildOption
	}{
		{"no samples", nil, small},
		{"1 sample", recs[:1], small},
		{"too large", [][]byte{recs[0], make([]byte, MaxBlockSize-255)}, small},
		{"memory for one", recs, DictBuildMemory(int64(len(recs[0])))},
	} {
		if _, err := BuildDicts(tc.samples, levels, small, tc.opt); err == nil {
			t.Errorf("BuildDicts, %s: no error", tc.name)
		}
	}
	if math.MaxInt == math.MaxInt32 {
		// The same 5 MiB 600 times: more bytes than a slice holds.
		if _, err := BuildDicts(slices.Repeat([][]byte{make([]byte, 5<<20)}, 600), levels, small, DictBuildMemory(3<<30)); err == nil {
			t.Error("BuildDicts of 3000 MiB on a 32-bit platform: no error")
		}
	}
	// Of samples of uneven sizes that the even spread takes fewer than 2 of, those that fit are taken in their order.
	uneven := [][]byte{testDictRecords(1, 1<<10), testDictRecords(2, 1<<10), testDictRecords(3, 8<<10)}
	if got := dictSpread(uneven, 2<<10); len(got) != 2 || &got[0][0] != &uneven[0][0] || &got[1][0] != &uneven[1][0] {
		t.Errorf("spread of 1, 1 and 8 KiB in 2 KiB: %d samples", len(got))
	}
	if builds, err := BuildDicts(uneven, levels, small, DictBuildMemory(2<<10)); err != nil || builds[0].TrainSamples+builds[0].TestSamples != 2 {
		t.Errorf("BuildDicts of 1, 1 and 8 KiB in 2 KiB: %v", err)
	}
	size := stream.Size()
	for _, tc := range []struct {
		size      int64
		blockSize int
	}{{size, 256}, {size, MaxBlockSize + 1}, {size, int(size) + 256}, {-1, 1024}} {
		if _, err := BuildStreamDicts(stream, tc.size, tc.blockSize, levels, small); err == nil {
			t.Errorf("BuildStreamDicts of %d bytes, block size %d: no error", tc.size, tc.blockSize)
		}
	}
	// The ends of the ranges: 2 samples, one of the most bytes, and a stream of 2 blocks.
	if _, err := BuildDicts([][]byte{recs[0], make([]byte, MaxBlockSize-256)}, levels, small, DictBuildPhrases(0)); err != nil {
		t.Error("BuildDicts of 2 samples:", err)
	}
	if _, err := BuildStreamDicts(stream, size, int(size)+255, levels, small, DictBuildPhrases(0)); err != nil {
		t.Error("BuildStreamDicts of 2 blocks:", err)
	}
	// 2 samples or blocks of n bytes train on n bytes, and need 8.
	for _, n := range []int{7, 8} {
		s := []byte("abcdefghabcdefgh")[:2*n]
		_, err := BuildDicts([][]byte{s[:n], s[n:]}, levels, DictBuildContentSize(64))
		_, errStream := BuildStreamDicts(bytes.NewReader(s), int64(len(s)), 64+n, levels, DictBuildContentSize(64))
		for _, err := range []error{err, errStream} {
			if (err == nil) != (n == 8) || err != nil && !strings.HasPrefix(err.Error(), "minlz: ") {
				t.Errorf("build of 2 samples of %d bytes: %v", n, err)
			}
		}
	}
	// The smallest content size builds dictionaries that blocks round-trip with. Content this small can cost more
	// than it saves, so unlike testDictBuilds, this doesn't require it to gain.
	var samples [][]byte
	for i := range 16 {
		samples = append(samples, testDictRecords(int64(100+i), 4<<10))
	}
	both := []int{LevelFastest, LevelFastestSIMD}
	check := func(name string, builds []DictBuild, err error) {
		t.Helper()
		if err != nil || len(builds) != len(both) {
			t.Fatalf("%s with content size 64: %d builds, %v", name, len(builds), err)
		}
		for _, r := range builds {
			if c := r.Dict.ContentSize(); c == 0 || c > 64 {
				t.Errorf("%s, level %d: content of %d bytes", name, r.Level, c)
			}
			testRefDict(t, r.Dict)
			for _, src := range samples[:4] {
				b, err := r.Dict.Encode(nil, src, r.Level)
				if err != nil {
					t.Fatal(err)
				}
				testDictCheck(t, r.Dict, src, b, r.Level)
			}
		}
	}
	builds, err := BuildDicts(samples, both, DictBuildContentSize(64))
	check("BuildDicts", builds, err)
	builds, err = BuildStreamDicts(stream, size, 1024, both, DictBuildContentSize(64))
	check("BuildStreamDicts", builds, err)
}

// testDictBuilds checks builds, which BuildDicts or BuildStreamDicts built for levels, with test the test samples:
// the dictionaries parse with the package and the reference, have the parts that the builds report, and phrase books
// and tables only at the levels that take them. The test samples encode to Size with them and the Go encoders,
// and their blocks, and those of Dict.Encode, round-trip with both decoders.
func testDictBuilds(t *testing.T, builds []DictBuild, levels []int, test [][]byte) {
	t.Helper()
	if len(builds) != len(levels) {
		t.Fatalf("%d builds of %d levels", len(builds), len(levels))
	}
	var tables int
	for i, r := range builds {
		d, err := ParseDict(r.Dict.Bytes())
		if err != nil || d.ID() != r.Dict.ID() {
			t.Fatalf("level %d: %v", r.Level, err)
		}
		testRefDict(t, r.Dict)
		info := r.Dict.Info()
		n := 0
		for _, k := range info.Tables {
			n += k
		}
		tables += n
		entries, _ := levelUsesEntries(r.Level)
		t.Logf("level %d: without %d, content %d, phrases %d, size %d; stored content %d, %d entries in %d, %d tables in %d",
			r.Level, r.Without, r.Content, r.Phrases, r.Size, r.StoredContent, info.PhraseEntries, r.StoredPhrases, n, r.StoredTables)
		switch {
		case r.Level != levels[i] || r.TestSamples != len(test) || r.TestBytes != dictBytes(test) || r.TrainSamples < r.TestSamples:
			t.Errorf("level %d of %d: %d test samples of %d bytes, %d training samples", r.Level, levels[i], r.TestSamples, r.TestBytes, r.TrainSamples)
		case len(r.Dict.Bytes()) != dictIDSize+1+r.StoredTables+r.StoredPhrases+r.StoredContent || info.RepeatPosition >= 0:
			t.Errorf("level %d: dictionary of %d bytes", r.Level, len(r.Dict.Bytes()))
		case (r.StoredPhrases > 0) != (info.PhraseEntries > 0) || (r.StoredTables > 0) != (n > 0):
			t.Errorf("level %d: %d entries in %d bytes, %d tables in %d", r.Level, info.PhraseEntries, r.StoredPhrases, n, r.StoredTables)
		case n > 0 && !isSIMDLevel(r.Level) || info.PhraseEntries > 0 && !entries:
			t.Errorf("level %d: %d entries, %d tables", r.Level, info.PhraseEntries, n)
		case r.Size > r.Phrases || r.Phrases > r.Content || r.Content >= r.Without || n == 0 && r.Size != r.Phrases:
			t.Errorf("level %d: test samples without %d, content %d, phrases %d, size %d", r.Level, r.Without, r.Content, r.Phrases, r.Size)
		}
		var size int64
		var s dictSink
		for _, src := range test {
			b, err := dictEncodeGo(r.Dict, nil, src, r.Level, &s)
			if err != nil {
				t.Fatal(err)
			}
			size += int64(len(b))
			testDictCheck(t, r.Dict, src, b, r.Level)
			if b, err = r.Dict.Encode(nil, src, r.Level); err != nil {
				t.Fatal(err)
			}
			testDictCheck(t, r.Dict, src, b, r.Level)
		}
		if size != r.Size {
			t.Errorf("level %d: the test samples encode to %d bytes, the build reports %d", r.Level, size, r.Size)
		}
	}
	if tables == 0 && slices.ContainsFunc(levels, isSIMDLevel) {
		t.Error("no tables")
	}
}

// testDictBuildsSame checks that a and b have the same dictionaries.
func testDictBuildsSame(t *testing.T, a, b []DictBuild) {
	t.Helper()
	for i := range a {
		if !bytes.Equal(a[i].Dict.Bytes(), b[i].Dict.Bytes()) {
			t.Errorf("level %d: another dictionary", a[i].Level)
		}
	}
}

// TestDictBuildDicts builds dictionaries of blocks of records with BuildDicts at efforts 3, the default, and 1, checks
// them with testDictBuilds, and that any concurrency builds the same, and that the memory spreads the samples.
func TestDictBuildDicts(t *testing.T) {
	n, levels := 64, []int{LevelFastest, LevelSmallest, LevelSuperFastSIMD, LevelFastestSIMD, LevelBalancedSIMD, LevelSmallestSIMD, LevelUltraSIMD}
	if testing.Short() {
		n, levels = 32, []int{LevelFastest, LevelFastestSIMD}
	}
	var samples [][]byte
	for i := range n {
		samples = append(samples, testDictRecords(int64(100+i), 16<<10))
	}
	efforts := []int{3, 1}
	if race.Enabled {
		// The race detector needs the concurrent build of one effort: the tests without it compare efforts and concurrency.
		efforts = efforts[:1]
	}
	for _, effort := range efforts {
		opts := []DictBuildOption{DictBuildContentSize(4 << 10), DictBuildEffort(effort)}
		builds, err := BuildDicts(samples, levels, append(opts, DictBuildConcurrency(4))...)
		if err != nil {
			t.Fatal(err)
		}
		testDictBuilds(t, builds, levels, dictTestLast(samples)[len(samples)*3/4:])
		if !race.Enabled {
			again, err := BuildDicts(samples, levels, append(opts, DictBuildConcurrency(1))...)
			if err != nil {
				t.Fatal(err)
			}
			testDictBuildsSame(t, builds, again)
		}
		if effort == 3 && !race.Enabled {
			// More workers than any step has jobs for.
			again, err := BuildDicts(samples, levels, append(opts, DictBuildConcurrency(math.MaxInt))...)
			if err != nil {
				t.Fatal(err)
			}
			testDictBuildsSame(t, builds, again)
		}
	}
	if race.Enabled {
		// The memory changes the samples, not how the build runs: the tests without the race detector check it.
		return
	}
	opts := []DictBuildOption{DictBuildContentSize(4 << 10), DictBuildEffort(1)}

	// Samples above the memory are spread evenly.
	memory := dictBytes(samples) / 3
	spread := dictSpread(samples, memory)
	if len(spread) == len(samples) || dictBytes(spread) > memory {
		t.Fatalf("%d samples of %d bytes", len(spread), dictBytes(spread))
	}
	builds, err := BuildDicts(samples, levels[:1], append(opts, DictBuildMemory(memory), DictBuildConcurrency(4))...)
	if err != nil {
		t.Fatal(err)
	}
	if r := builds[0]; r.TrainSamples+r.TestSamples != len(spread) || r.TrainBytes+r.TestBytes != dictBytes(spread) {
		t.Errorf("%d samples of %d bytes, want %d of %d", r.TrainSamples+r.TestSamples, r.TrainBytes+r.TestBytes, len(spread), dictBytes(spread))
	}
	testDictBuilds(t, builds, levels[:1], dictTestLast(spread)[len(spread)*3/4:])
}

// testReaderAt is an io.ReaderAt of b that counts the bytes read, and fails reads that start past b.
// Reads that reach the end of b return io.EOF, also when they fill p.
type testReaderAt struct {
	b    []byte
	read int64
}

func (r *testReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 || off > int64(len(r.b)) {
		return 0, errors.New("read past the stream")
	}
	n := copy(p, r.b[off:])
	r.read += int64(n)
	if off+int64(len(p)) >= int64(len(r.b)) {
		return n, io.EOF
	}
	return n, nil
}

// TestDictBuildStream builds dictionaries for a stream with BuildStreamDicts at efforts 3, the default, and 1, which reads
// the samples once, at effort 3 every block but those of the test samples for pass 2, and the whole blocks of the training
// samples again for the tables of each SIMD level, and checks them with testDictBuilds, and that any concurrency builds
// the same.
// Within less memory, it reads fewer samples, and pass 2 still every block.
func TestDictBuildStream(t *testing.T) {
	// 32 blocks after 4 KiB of content, sampled whole.
	const content = 4 << 10
	size, block, levels := 2<<20, 64<<10, []int{LevelFastest, LevelBalanced, LevelBalancedSIMD, LevelSmallestSIMD}
	if testing.Short() {
		size, block, levels = 512<<10, 16<<10, []int{LevelBalanced, LevelBalancedSIMD}
	}
	data := testDictRecords(7, size)
	testOf := func(memory int64) (test [][]byte) {
		pieces := dictTestLast(dictPieces(int64(size), int64(block), int64(block), memory))
		for _, p := range pieces[len(pieces)*3/4:] {
			test = append(test, data[p.off:p.off+p.n])
		}
		return test
	}
	simd := 0
	for _, l := range levels {
		if isSIMDLevel(l) {
			simd++
		}
	}
	// pass2 returns the bytes that pass 2 reads at effort, with test bytes of test samples.
	pass2 := func(effort int, test int64) int64 {
		if effort < 2 {
			return 0
		}
		return int64(size) - test
	}
	efforts := []int{3, 1}
	if race.Enabled {
		// The race detector needs the concurrent build of one effort: the tests without it compare efforts and concurrency.
		efforts = efforts[:1]
	}
	var superFast []DictBuild
	for _, effort := range efforts {
		opts := []DictBuildOption{DictBuildContentSize(content), DictBuildEffort(effort)}
		r := &testReaderAt{b: data}
		builds, err := BuildStreamDicts(r, int64(size), block+content, levels, append(opts, DictBuildConcurrency(4))...)
		if err != nil {
			t.Fatal(err)
		}
		if b := builds[0]; r.read != int64(size)+pass2(effort, b.TestBytes)+int64(simd)*b.TrainBytes || b.TrainSamples+b.TestSamples != 32 || b.TrainBytes+b.TestBytes != int64(size) {
			t.Errorf("effort %d: read %d bytes, %d samples of %d bytes", effort, r.read, b.TrainSamples+b.TestSamples, b.TrainBytes+b.TestBytes)
		}
		testDictBuilds(t, builds, levels, testOf(dictBuildMemory))
		if race.Enabled {
			// Less memory and LevelSuperFast change what the build reads, which the tests without the race detector check.
			continue
		}
		again, err := BuildStreamDicts(&testReaderAt{b: data}, int64(size), block+content, levels, append(opts, DictBuildConcurrency(1))...)
		if err != nil {
			t.Fatal(err)
		}
		testDictBuildsSame(t, builds, again)

		r = &testReaderAt{b: data}
		builds, err = BuildStreamDicts(r, int64(size), block+content, levels[:1], append(opts, DictBuildMemory(int64(size/2)))...)
		if err != nil {
			t.Fatal(err)
		}
		if b := builds[0]; r.read != int64(size/2)+pass2(effort, b.TestBytes) || b.TrainSamples+b.TestSamples != 16 || b.TrainBytes+b.TestBytes != int64(size/2) {
			t.Errorf("effort %d, half the memory: read %d bytes, %d samples of %d bytes", effort, r.read, b.TrainSamples+b.TestSamples, b.TrainBytes+b.TestBytes)
		}
		testDictBuilds(t, builds, levels[:1], testOf(int64(size/2)))

		// LevelSuperFast has no phrase book or copies to count, so pass 2 reads nothing, and builds as effort 1.
		r = &testReaderAt{b: data}
		builds, err = BuildStreamDicts(r, int64(size), block+content, []int{LevelSuperFast}, opts...)
		if err != nil {
			t.Fatal(err)
		}
		if r.read != int64(size) {
			t.Errorf("effort %d, LevelSuperFast: read %d bytes", effort, r.read)
		}
		if superFast != nil {
			testDictBuildsSame(t, superFast, builds)
		}
		superFast = builds
	}

	// Streams shorter than their size fail the build, with io.ErrUnexpectedEOF where a read comes short.
	opts := []DictBuildOption{DictBuildContentSize(content), DictBuildEffort(1)}
	if _, err := BuildStreamDicts(&testReaderAt{b: data[:size/2]}, int64(size), block+content, levels[:1], opts...); err == nil {
		t.Error("stream of half its size: no error")
	}
	if _, err := BuildStreamDicts(&testReaderAt{b: data[:size-10]}, int64(size), block+content, levels[:1], opts...); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Error("stream 10 bytes short:", err)
	}
	// Reads that fill their buffer but fail fail the build, when reading the samples and in pass 2, which reads them again.
	errRead := errors.New("read failed")
	seen := map[int64]bool{}
	for name, fail := range map[string]func(off int64) bool{
		"samples": func(int64) bool { return true },
		"pass 2":  func(off int64) bool { again := seen[off]; seen[off] = true; return again },
	} {
		r := &testFailReaderAt{&testReaderAt{b: data}, fail, errRead}
		if _, err := BuildStreamDicts(r, int64(size), block+content, levels[:1], DictBuildContentSize(content)); !errors.Is(err, errRead) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// TestDictBuildWholeInput builds dictionaries with DictBuildWholeInput for a stream and for samples, and checks them
// with testDictBuilds on the whole input, that any concurrency builds the same, and at effort 1, which keeps the content
// it chose, that no candidate of cover compresses the whole input to fewer bytes with the content it stores.
func TestDictBuildWholeInput(t *testing.T) {
	const content = 4 << 10
	size, block, levels := 512<<10, 32<<10, []int{LevelFastest, LevelBalancedSIMD}
	if testing.Short() {
		size, block, levels = 256<<10, 16<<10, []int{LevelBalancedSIMD}
	}
	data := testDictRecords(7, size)
	var blocks [][]byte
	for b := data; len(b) > 0; b = b[min(block, len(b)):] {
		blocks = append(blocks, b[:min(block, len(b))])
	}
	for _, effort := range []int{3, 1} {
		opts := []DictBuildOption{DictBuildContentSize(content), DictBuildEffort(effort), DictBuildWholeInput(true)}
		builds, err := BuildStreamDicts(&testReaderAt{b: data}, int64(size), block+content, levels, append(opts, DictBuildConcurrency(4))...)
		if err != nil {
			t.Fatal(err)
		}
		// Blocks of block bytes are sampled whole, and all build.
		if b := builds[0]; b.TrainSamples != len(blocks) || b.TrainBytes != int64(size) {
			t.Errorf("effort %d: %d training samples of %d bytes", effort, b.TrainSamples, b.TrainBytes)
		}
		testDictBuilds(t, builds, levels, blocks)
		if race.Enabled {
			continue
		}
		again, err := BuildStreamDicts(&testReaderAt{b: data}, int64(size), block+content, levels, append(opts, DictBuildConcurrency(1))...)
		if err != nil {
			t.Fatal(err)
		}
		testDictBuildsSame(t, builds, again)
		if effort > 1 {
			continue
		}
		cands, _, err := cover.Candidates(blocks, content, cover.OptimizeParams{PerSample: true, Workers: 4})
		if err != nil {
			t.Fatal(err)
		}
		// The first level only, as this compresses the input once for each candidate.
		for l, r := range builds[:1] {
			// whole returns the bytes of the whole input with c, and of c as a dictionary stores it.
			whole := func(c []byte) (n int64) {
				d := testNewDict(t, c)
				var s dictSink
				for _, b := range blocks {
					blk, err := dictEncodeGo(d, nil, b, levels[l], &s)
					if err != nil {
						t.Fatal(err)
					}
					n += int64(len(blk))
				}
				return n + int64(len(storeSmallest(c)))
			}
			chosen := whole(r.Dict.content)
			for i, c := range cands {
				if n := whole(c); n < chosen {
					t.Errorf("level %d: candidate %d gives %d bytes, the chosen content %d", r.Level, i, n, chosen)
				}
			}
		}
	}

	// Samples test on all samples, also those that the memory leaves out of the build.
	var samples [][]byte
	for i := range 24 {
		samples = append(samples, testDictRecords(int64(100+i), 8<<10))
	}
	opts := []DictBuildOption{DictBuildContentSize(content), DictBuildWholeInput(true), DictBuildConcurrency(4)}
	builds, err := BuildDicts(samples, levels, opts...)
	if err != nil {
		t.Fatal(err)
	}
	if b := builds[0]; b.TrainSamples != len(samples) || b.TrainBytes != dictBytes(samples) {
		t.Errorf("%d training samples of %d bytes", b.TrainSamples, b.TrainBytes)
	}
	testDictBuilds(t, builds, levels, samples)
	// The entries for the other levels follow every choice of the phrase books.
	builds, err = BuildDicts(samples, levels, append(opts, DictBuildPhrasesAnyLevel(true))...)
	if err != nil {
		t.Fatal(err)
	}
	testDictBuilds(t, builds, levels, samples)
	memory := dictBytes(samples) / 3
	builds, err = BuildDicts(samples, levels[:1], append(opts, DictBuildMemory(memory))...)
	if err != nil {
		t.Fatal(err)
	}
	spread := dictSpread(samples, memory)
	if b := builds[0]; b.TrainSamples != len(spread) || b.TrainBytes != dictBytes(spread) || b.TestSamples != len(samples) || b.TestBytes != dictBytes(samples) {
		t.Errorf("half the memory: %d training samples of %d bytes, %d test samples of %d", b.TrainSamples, b.TrainBytes, b.TestSamples, b.TestBytes)
	}
}

// testFailReaderAt reads as r, but returns err after the reads at offsets that fail returns true for.
type testFailReaderAt struct {
	r    io.ReaderAt
	fail func(off int64) bool
	err  error
}

func (f *testFailReaderAt) ReadAt(p []byte, off int64) (int, error) {
	n, err := f.r.ReadAt(p, off)
	if f.fail(off) {
		return n, f.err
	}
	return n, err
}

// TestDictTableBlocks checks the blocks of the tables step of a stream: for training, whole blocks spread evenly over it,
// in order, within dictTableBytes, but not those of the test samples, and for testing those whole. dictRead reads at most
// dictReadBatch bytes of them at a time, or one block.
func TestDictTableBlocks(t *testing.T) {
	defer func(n int64) { dictTableBytes = n }(dictTableBytes)
	// 3 MiB blocks: the samples are their first MiB, and the last block is short.
	const block = 3 << 20
	size := int64(9*block + 1000)
	// Each 4-byte word holds its offset, so a block shows where it starts.
	data := make([]byte, size)
	for i := 0; i+4 <= len(data); i += 4 {
		binary.LittleEndian.PutUint32(data[i:], uint32(i))
	}
	_, pieces, err := dictStreamSamples(&testReaderAt{b: data}, size, block, 1<<30, true)
	if err != nil {
		t.Fatal(err)
	}
	o := &dictBuildOpts{stream: &dictStream{r: &testReaderAt{b: data}, size: size, block: block, test: pieces[len(pieces)*3/4:]}}
	isTest := map[int64]bool{}
	for _, p := range o.stream.test {
		isTest[p.off] = true
	}
	// collect returns the blocks of b, and checks each is a whole block and each batch within dictReadBatch, or one block.
	collect := func(b dtBlocks) (offs []int64) {
		err := b(func(blocks [][]byte) error {
			n := 0
			for _, blk := range blocks {
				n += len(blk)
				off := int64(binary.LittleEndian.Uint32(blk))
				if off%block != 0 || len(blk) != int(min(block, size-off)) || !bytes.Equal(blk, data[off:off+int64(len(blk))]) {
					t.Fatalf("block of %d bytes at %d", len(blk), off)
				}
				offs = append(offs, off)
			}
			if n > dictReadBatch && len(blocks) > 1 {
				t.Fatalf("%d blocks of %d bytes at once", len(blocks), n)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return offs
	}
	for _, budget := range []int64{1 << 30, 4 * block} {
		dictTableBytes = budget
		offs := collect(o.tableTrain(nil))
		var n int64
		for _, off := range offs {
			n += min(block, size-off)
			if isTest[off] {
				t.Errorf("budget %d: test block at %d", budget, off)
			}
		}
		if !slices.IsSorted(offs) || n > budget || len(offs)+len(o.stream.test) < int(min(10, budget/block)) {
			t.Errorf("budget %d: blocks at %v", budget, offs)
		}
	}
	if offs := collect(o.tableTest(nil)); len(offs) != len(o.stream.test) {
		t.Errorf("test blocks at %v", offs)
	}
	// Without a stream, the steps take the samples.
	samples := [][]byte{data[:100], data[100:300]}
	var got [][]byte
	(&dictBuildOpts{}).tableTrain(samples)(func(b [][]byte) error { got = append(got, b...); return nil })
	if len(got) != 2 || &got[1][0] != &samples[1][0] {
		t.Error("samples not given as they are")
	}
	// Pass 2 lists the blocks of a stream only when it reads them, which a build that counts no level doesn't.
	if offs := collect(o.trainBlocks(nil)); len(offs)+len(o.stream.test) != 10 {
		t.Errorf("pass 2 blocks at %v", offs)
	}
	large := &dictBuildOpts{stream: &dictStream{size: 1 << 30, block: 1 << 10}}
	if n := testing.AllocsPerRun(1, func() { large.trainBlocks(nil) }); n > 2 {
		t.Errorf("pass 2 of a stream of 1M blocks: %v allocations before reading them", n)
	}
	// Blocks of a few bytes count as the samples do.
	dictTableBytes = 1 << 16
	tiny := &dictBuildOpts{stream: &dictStream{r: &testReaderAt{b: make([]byte, 1<<20)}, size: 1 << 20, block: 1}}
	n := 0
	tiny.tableTrain(nil)(func(b [][]byte) error { n += len(b); return nil })
	if n != 1<<16/dictPieceMin {
		t.Errorf("1-byte blocks: %d for the tables", n)
	}
}

// TestDictPieces checks that dictPieces takes the same samples as a walk over every block, which the dictionaries
// and their IDs depend on, on streams of many sizes, blocks, sample sizes and budgets, and that it skips the blocks
// of a 1 TiB stream that a small budget leaves.
func TestDictPieces(t *testing.T) {
	walk := func(size, step, n, budget int64) []dictPiece {
		total := size/step*n + min(n, size%step)
		var pieces []dictPiece
		var seen, taken int64
		for off := int64(0); off < size; off += step {
			l := min(n, size-off)
			seen += l
			if dictTake(seen, taken+l, budget, total) {
				pieces = append(pieces, dictPiece{off, l})
				taken += l
			}
		}
		return pieces
	}
	rng := rand.New(rand.NewSource(1))
	for i := range 20000 {
		step := 1 + rng.Int63n(1000)
		n := 1 + rng.Int63n(step)
		if i%3 == 0 {
			n = step
		}
		blocks := 1 + rng.Int63n(500)
		if i%1000 == 0 {
			step, n, blocks = 1<<20, 1<<20, 1+rng.Int63n(1<<20)
		}
		size := 1 + rng.Int63n(step*blocks)
		total := size/step*n + min(n, size%step)
		budget := 1 + rng.Int63n(2*total)
		if i%4 == 0 {
			budget = 1 + rng.Int63n(max(total/100, 1))
		}
		if got, want := dictPieces(size, step, n, budget), walk(size, step, n, budget); !slices.Equal(got, want) {
			t.Fatalf("size %d, step %d, n %d, budget %d: %d pieces %v, want %d %v", size, step, n, budget, len(got), got, len(want), want)
		}
	}
	p := dictPieces(1<<40, 256, 256, 1<<20)
	if len(p) != 4096 || p[0].off != (1<<20-1)*256 || p[len(p)-1].off != 1<<40-256 {
		t.Fatalf("1 TiB: %d pieces, first at %d, last at %d", len(p), p[0].off, p[len(p)-1].off)
	}
	// The steps of the search must not wrap past the last block of the largest stream.
	p = dictPieces(math.MaxInt64, 1, 1, 3)
	if len(p) != 3 || p[0].off != math.MaxInt64/3 || p[1].off != math.MaxInt64/3*2 || p[2].off != math.MaxInt64-1 {
		t.Fatalf("%d bytes: pieces %v", int64(math.MaxInt64), p)
	}
}

// TestDictStreamSamples checks the samples of streams: the first bytes of blocks, spread evenly within the memory,
// a quarter of them the test samples, picked with a fixed seed, and not the last of 3 or more, read after one another
// into one buffer.
func TestDictStreamSamples(t *testing.T) {
	// Each 4-byte word holds its offset, so a sample shows where it starts.
	file := make([]byte, 10300)
	for i := 0; i+4 <= len(file); i += 4 {
		binary.LittleEndian.PutUint32(file[i:], uint32(i))
	}
	// The first 400 bytes of blocks of 1000, the last of 300, spread evenly within a budget of 2000 bytes.
	pieces := dictTestLast(dictPieces(int64(len(file)), 1000, 400, 2000))
	want := []int64{4000, 8000, 10000, 2000, 6000}
	if len(pieces) != len(want) {
		t.Fatalf("%d pieces, want %d", len(pieces), len(want))
	}
	for i, p := range pieces {
		if p.off != want[i] || p.n != min(400, int64(len(file))-p.off) {
			t.Errorf("piece %d: %d bytes at %d, want %d", i, p.n, p.off, want[i])
		}
	}
	// Blocks shorter than dictBlockStart are samples as a whole: here the 6th and the last, which of 2 is the test sample.
	samples, _, err := dictStreamSamples(&testReaderAt{b: file}, int64(len(file)), 1000, 2000, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(samples) != 2 || !bytes.Equal(samples[0], file[5000:6000]) || !bytes.Equal(samples[1], file[10000:]) ||
		&samples[0][:len(samples[0])+1][len(samples[0])] != &samples[1][0] {
		t.Fatalf("%d samples", len(samples))
	}
	// Samples of a few bytes count dictPieceMin bytes each against the budget, for what each takes besides its bytes.
	tiny := make([]byte, 1<<20)
	if samples, _, err := dictStreamSamples(&testReaderAt{b: tiny}, int64(len(tiny)), 1, 1<<16, true); err != nil || len(samples) != 1<<16/dictPieceMin {
		t.Fatalf("1-byte blocks: %d samples, %v", len(samples), err)
	}

	// A quarter of the samples, rounded up, are the test samples, not the last of 3 or more, each part in its order.
	// The same samples always pick the same: these are pinned.
	pinned := map[int][]int{2: {1}, 5: {0, 2}, 12: {0, 3, 8}}
	for n := 2; n <= 40; n++ {
		in := make([]int, n)
		for i := range in {
			in[i] = i
		}
		got := dictTestLast(in)
		train, test := got[:n*3/4], got[n*3/4:]
		if !slices.IsSorted(train) || !slices.IsSorted(test) || n > 2 && slices.Contains(test, n-1) ||
			!slices.Equal(slices.Sorted(slices.Values(got)), in) || pinned[n] != nil && !slices.Equal(test, pinned[n]) {
			t.Errorf("%d samples: order %v", n, got)
		}
	}
}
