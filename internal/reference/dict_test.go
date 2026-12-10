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

package reference

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/bits"
	"math/rand"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/minio/minlz"
	"github.com/minio/minlz/internal/pivco"
	"github.com/zeebo/xxh3"
)

// withID returns the dictionary whose bytes after the ID are parts, with the ID of SPEC_DICT.md 1.1:
// the hash of the flags without bit 3, and of the bytes after the comment section if bit 3 is set.
func withID(parts ...[]byte) []byte {
	b := slices.Concat(parts...)
	h := b
	if len(b) > 0 && b[0]&8 != 0 {
		if size, n := binary.Uvarint(b[1:]); n > 0 && size <= uint64(len(b)-1-n) {
			h = append([]byte{b[0] &^ 8}, b[1+n+int(size):]...)
		}
	}
	return append(binary.LittleEndian.AppendUint64(nil, xxh3.Hash(h)), b...)
}

func uv(v uint64) []byte {
	return binary.AppendUvarint(nil, v)
}

// sized returns b after its size, as a section of a dictionary.
func sized(b []byte) []byte {
	return append(uv(uint64(len(b))), b...)
}

// stored returns a MinLZ block that holds b as it is (SPEC.md 1.1).
func stored(b []byte) []byte {
	if len(b) == 0 {
		return []byte{0}
	}
	return append([]byte{0, 0}, b...)
}

// phraseBook returns the decoded phrase book of entries (SPEC_DICT.md 1.4).
func phraseBook(entries ...[]byte) []byte {
	b := binary.LittleEndian.AppendUint16(nil, uint16(len(entries)))
	for _, e := range entries {
		b = append(b, byte(len(e)))
	}
	for _, e := range entries {
		b = append(b, e...)
	}
	return b
}

// testDict holds the parts of a dictionary.
type testDict struct {
	comment []byte   // the text of the comment, or nil for none
	repeat  []byte   // the repeat position varint, or nil for none
	tables  []byte   // the tables section after its size, or nil for none
	entries [][]byte // the entries of the phrase book, or nil for none
	content []byte
}

func (p testDict) bytes() []byte {
	flags := []byte{0}
	var b []byte
	if p.comment != nil {
		flags[0] |= 8
		b = append(b, sized(stored(p.comment))...)
	}
	if p.repeat != nil {
		flags[0] |= 1
		b = append(b, p.repeat...)
	}
	if p.tables != nil {
		flags[0] |= 2
		b = append(b, sized(p.tables)...)
	}
	if p.entries != nil {
		flags[0] |= 4
		b = append(b, sized(stored(phraseBook(p.entries...)))...)
	}
	return withID(flags, b, stored(p.content))
}

func (p testDict) parse(t testing.TB) *Dict {
	t.Helper()
	d, err := ParseDict(p.bytes())
	if err != nil {
		t.Fatal(err)
	}
	return d
}

// testEntries returns n entries: entry i is "<i>", but entry 0 is empty and entry 3 is 64 bytes.
func testEntries(n int) [][]byte {
	e := make([][]byte, n)
	for i := range e {
		e[i] = fmt.Appendf(nil, "<%d>", i)
	}
	e[0] = []byte{}
	e[3] = bytes.Repeat([]byte("@"), 64)
	return e
}

// The group and in-group length of each match length code of type 4 token tables, copied from SPEC_DICT.md 2.4.
var (
	specTokenClass = [50]int{
		0, 1, 1, 1, 2, 3, 4, 5, 6, 7, 7, 8, 8, 9, 9, 9,
		9, 10, 10, 10, 10, 10, 10, 10, 10, 11, 11, 11, 11, 11, 11, 11,
		12, 13, 14, 14, 14, 14, 15, 15, 15, 15, 16, 16, 16, 16, 17, 17,
		17, 17,
	}
	specTokenInClass = [50]int{
		0, 1, 2, 2, 0, 0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2,
		2, 3, 3, 3, 3, 3, 3, 3, 3, 2, 3, 3, 3, 3, 3, 3,
		0, 0, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2,
		2, 2,
	}
)

// TestDictTokenLayoutSpec compares the token layout of type 4 tables with the arrays in SPEC_DICT.md 2.4.
func TestDictTokenLayoutSpec(t *testing.T) {
	var class, in [50]int
	for c, vals := range entryTokenGroups {
		for i, n := range inClassLengths(len(vals)) {
			class[vals[i]], in[vals[i]] = c, n
		}
	}
	if class != specTokenClass || in != specTokenInClass {
		t.Fatalf("layout %v %v, spec %v %v", class, in, specTokenClass, specTokenInClass)
	}
	spec, err := os.ReadFile("../../SPEC_DICT.md")
	if err != nil {
		t.Skip(err)
	}
	array := regexp.MustCompile(`(Class|In-class length), match length codes 0-49:\n([\d, \n]+)`)
	found := array.FindAllStringSubmatch(strings.ReplaceAll(string(spec), "\r", ""), -1)
	if len(found) != 2 || found[0][1] == found[1][1] {
		t.Fatalf("found %d arrays, want a Class and an In-class length array", len(found))
	}
	for _, m := range found {
		want := specTokenClass
		if m[1] != "Class" {
			want = specTokenInClass
		}
		var got []int
		for _, f := range strings.FieldsFunc(m[2], func(r rune) bool { return r == ',' || r == ' ' || r == '\n' }) {
			n, _ := strconv.Atoi(f)
			got = append(got, n)
		}
		if !slices.Equal(got, want[:]) {
			t.Errorf("%s: spec %v, test %v", m[1], got, want)
		}
	}
}

// tokenLens returns the code lengths that the 30 class lengths l of a type 4 token table give (SPEC_DICT.md 2.4).
func tokenLens(l []int) *[256]uint8 {
	var lens [256]uint8
	for t := range maxEntryToken + 1 {
		c := t >> 2
		f := l[18+t&3]
		switch {
		case c >= 34:
			f = l[26+t&3]
		case c >= 32:
			f = l[22+t&3]
		}
		if g := l[specTokenClass[c]]; g != 0 && f != 0 {
			lens[t] = uint8(g + specTokenInClass[c] + f)
		}
	}
	return &lens
}

// nibblesOf stores lengths as tables do: two per byte, the first in the low nibble (SPEC_SIMD.md 2.3).
func nibblesOf[T int | uint8](l []T) []byte {
	b := make([]byte, (len(l)+1)/2)
	for i, v := range l {
		b[i/2] |= byte(v) << (4 * (i % 2))
	}
	return b
}

// streamValues returns the valid values of stream k, in type 4 blocks if entries is set.
func streamValues(k int, entries bool) []int {
	s := simdStreams[k]
	hi := s.hi
	if k == streamTokens && entries {
		hi = maxEntryToken
	}
	var v []int
	for x := s.lo; x <= hi; x++ {
		if k != streamTokens || x>>2 < 34 || x&1 == 0 {
			v = append(v, x)
		}
	}
	return v
}

// uniformLens returns a complete code of vals, with lengths k or k+1, the first values shorter.
func uniformLens(vals []int) *[256]uint8 {
	var lens [256]uint8
	for i, n := range inClassLengths(len(vals)) {
		lens[vals[i]] = uint8(n)
	}
	return &lens
}

// skewedLens returns Huffman code lengths of vals, the last values shorter.
func skewedLens(vals []int) *[256]uint8 {
	var h [256]uint64
	for i, v := range vals {
		h[v] = uint64(i + 1)
	}
	var lens [256]uint8
	pivco.BuildLengths(h[:], &lens)
	return &lens
}

func toLens(l [256]int) *[256]uint8 {
	var lens [256]uint8
	for v, n := range l {
		lens[v] = uint8(n)
	}
	return &lens
}

// coding is how a stream of a hand-made SIMD block is stored: its mode, the table tab after its entry,
// and the code lengths lens of its pivco block. Without lens the values are stored as they are, whatever the mode.
// Dictionary tables are codings too, with their table mode.
type coding struct {
	mode int
	tab  []byte
	lens *[256]uint8
}

// data returns the stored data of the values vals; tokens and literal blocks store their number first (SPEC_SIMD.md 2.2).
func (c coding) data(vals []byte, number bool) []byte {
	if c.lens == nil {
		return vals
	}
	var b []byte
	if number {
		b = binary.LittleEndian.AppendUint16(nil, uint16(len(vals)))
	}
	var t pivco.Table
	if err := t.SetLengths(c.lens); err != nil {
		panic(err)
	}
	var h [256]uint64
	for _, v := range vals {
		h[v]++
	}
	blk := make([]byte, t.BlockSize(h[:]))
	var e pivco.Encoder
	if err := e.Encode(blk, vals, &t); err != nil {
		panic(err)
	}
	return append(b, blk...)
}

// codeTable returns a table of code lengths of stream k, in type 4 blocks if entries is set.
func codeTable(k int, entries bool, lens *[256]uint8) coding {
	hi := simdStreams[k].hi
	if k == streamTokens && entries {
		hi = maxEntryToken
	}
	return coding{mode: modeCodeLengths, tab: nibblesOf(lens[:hi+1]), lens: lens}
}

// classTable returns a table of the class lengths l of stream k in mode, with the token layout of type 4.
func classTable(k, mode int, l []int) coding {
	c := coding{mode: mode, tab: nibblesOf(l)}
	switch {
	case k == streamTokens:
		c.lens = tokenLens(l)
	case mode == modeDeltaLengths:
		c.lens = toLens(deltaClasses.lengths(l))
	default:
		c.lens = toLens(simdStreams[k].classes.lengths(l))
	}
	return c
}

// fullTables returns 4 dictionary tables for each chunk stream, and 3 for the literals, in every mode:
// two of code lengths and two of class lengths, and code, class and delta class lengths for the literals.
// Each codes all the values of its stream.
func fullTables() [streamLiterals + 1][]coding {
	var tabs [streamLiterals + 1][]coding
	for _, k := range tableStreams {
		vals := streamValues(k, true)
		var cl []int
		if k == streamTokens {
			cl = append(inClassLengths(len(entryTokenGroups)), 2, 2, 2, 2, 2, 2, 2, 2, 1, 0, 1, 0)
		} else {
			cl = inClassLengths(len(simdStreams[k].classes))
		}
		if k == streamLiterals {
			tabs[k] = []coding{
				codeTable(k, true, uniformLens(vals)),
				classTable(k, modeClassLengths, cl),
				classTable(k, modeDeltaLengths, inClassLengths(len(deltaClasses))),
			}
			continue
		}
		var cl2 []int
		switch k {
		case streamTokens:
			cl2 = inClassLengths(len(entryTokenGroups))
			slices.Reverse(cl2)
			cl2 = append(cl2, 1, 2, 3, 3, 3, 3, 2, 1, 1, 0, 1, 0)
		case streamEscapes:
			cl2 = []int{8, 8, 8, 8, 7, 7, 6, 6, 5, 5, 4, 4, 3, 3, 2, 2}
		default:
			cl2 = slices.Clone(cl)
			slices.Reverse(cl2)
		}
		tabs[k] = []coding{
			codeTable(k, true, uniformLens(vals)),
			classTable(k, modeClassLengths, cl),
			codeTable(k, true, skewedLens(vals)),
			classTable(k, modeClassLengths, cl2),
		}
	}
	return tabs
}

// tablesSection returns the dictionary tables section of tabs, after its size (SPEC_DICT.md 1.3).
func tablesSection(tabs [streamLiterals + 1][]coding) []byte {
	var b []byte
	for _, k := range tableStreams {
		b = append(b, byte(len(tabs[k])))
	}
	for _, k := range tableStreams {
		for _, t := range tabs[k] {
			b = append(append(b, byte(t.mode)), t.tab...)
		}
	}
	return b
}

// sop is an operation of a hand-made SIMD block: its literals as they decode, then ml bytes from offset off,
// or with entry set the entry num. An off of 0 repeats the last offset.
type sop struct {
	lits  string
	ml    int
	off   int
	entry bool
	num   int
}

// simdChunk is a chunk of a hand-made SIMD block: its flags, the values of its streams and how they are stored.
type simdChunk struct {
	flags byte
	vals  [streamOffsetBits + 1][]byte
	code  [streamOffsetBits + 1]coding
}

// litBlock is a literal block of n literals of a hand-made SIMD block.
type litBlock struct {
	n    int
	code coding
}

// simdBuilder makes SIMD blocks that use a dictionary. It runs their operations after the content
// as SPEC_SIMD.md and SPEC_DICT.md say, and records the values of their streams and their output.
type simdBuilder struct {
	d      *Dict
	out    []byte // the content, then the output
	repeat int
	lits   []byte // the literals as stored: differences in delta chunks
	chunks []*simdChunk
}

func newSIMDBuilder(d *Dict) *simdBuilder {
	return &simdBuilder{d: d, out: bytes.Clone(d.content), repeat: d.repeat}
}

// chunk runs ops as a chunk with flags, and returns it, so its coding can be set.
func (b *simdBuilder) chunk(flags byte, ops ...sop) *simdChunk {
	c := &simdChunk{flags: flags}
	nbits := 0
	putBits := func(v, n int) {
		for i := range n {
			if nbits%8 == 0 {
				c.vals[streamOffsetBits] = append(c.vals[streamOffsetBits], 0)
			}
			c.vals[streamOffsetBits][nbits/8] |= byte(v>>i&1) << (nbits % 8)
			nbits++
		}
	}
	// length returns the code of a length, and stores its escape.
	length := func(n int) byte {
		if n < 33 {
			return byte(n)
		}
		c.vals[streamEscapes] = append(c.vals[streamEscapes], byte(n-33))
		return 33
	}
	for _, op := range ops {
		var tok byte
		if op.lits != "" {
			tok |= 2
			c.vals[streamLitLens] = append(c.vals[streamLitLens], length(len(op.lits)))
			p := len(b.out)
			r := min(b.repeat, p)
			if flags&2 != 0 {
				r = min(max(b.repeat, 32), p)
			}
			for j := range len(op.lits) {
				v := op.lits[j]
				if flags&1 != 0 && j < 32 && r > 0 {
					v -= b.out[p-r+j%r]
				}
				b.lits = append(b.lits, v)
				b.out = append(b.out, op.lits[j])
			}
		}
		if op.entry {
			n := bits.Len(uint(op.num+1)) - 1
			tok |= byte(34+n) << 2
			putBits(op.num+1-1<<n, n)
			if op.num < len(b.d.entries) {
				b.out = append(b.out, b.d.entries[op.num]...)
			}
			c.vals[streamTokens] = append(c.vals[streamTokens], tok)
			continue
		}
		if op.off == 0 {
			tok |= 1
		} else {
			sym, raw, nb := offsetSymbol(op.off)
			c.vals[streamOffsets] = append(c.vals[streamOffsets], sym)
			putBits(raw, nb)
			b.repeat = op.off
		}
		tok |= length(op.ml) << 2
		r := min(b.repeat, len(b.out))
		if flags&2 != 0 {
			r = min(max(b.repeat, min(op.ml, 32)), len(b.out))
		}
		for range op.ml {
			if r == 0 {
				// A match at position 0, which decoders reject.
				b.out = append(b.out, 0)
				continue
			}
			b.out = append(b.out, b.out[len(b.out)-r])
		}
		c.vals[streamTokens] = append(c.vals[streamTokens], tok)
	}
	b.chunks = append(b.chunks, c)
	return c
}

// pad adds a chunk of n matches of 32 bytes at offset 1, so the block passes the 64-byte rule of SPEC_SIMD.md 1.1.
func (b *simdBuilder) pad(n int) {
	ops := []sop{{off: 1, ml: 32}}
	for range n - 1 {
		ops = append(ops, sop{ml: 32})
	}
	b.chunk(0, ops...)
}

// offsetSymbol returns the offset symbol of off, and its raw bits and their number (SPEC_SIMD.md 4.4).
func offsetSymbol(off int) (sym byte, raw, nb int) {
	if off < 16 {
		return byte(off), 0, 0
	}
	hb := bits.Len(uint(off)) - 1
	nb = hb - 3
	return byte(8*hb + off>>nb - 8 - 16), off & (1<<nb - 1), nb
}

// appendRvarint appends v as a reverse varint (SPEC_SIMD.md 2.1).
func appendRvarint(b []byte, v int) []byte {
	r := binary.AppendUvarint(nil, uint64(v))
	slices.Reverse(r)
	return append(b, r...)
}

// block returns the block of type typ that runs the chunks and then outputs tail, and its output.
// The literals are in literal blocks of the sizes and codings lbs, or else in one stored literal block.
func (b *simdBuilder) block(typ int, tail string, lbs ...litBlock) (blk, want []byte) {
	lits := append(slices.Clip(b.lits), tail...)
	want = append(bytes.Clone(b.out[len(b.d.content):]), tail...)
	var lz, recs []byte
	for _, c := range b.chunks {
		recs = append(recs, c.flags)
		for k, vals := range c.vals {
			data := c.code[k].data(vals, k == streamTokens)
			lz = append(lz, data...)
			recs = binary.AppendUvarint(recs, uint64(len(data)*8+c.code[k].mode))
			recs = append(recs, c.code[k].tab...)
		}
	}
	if len(b.chunks) > 0 {
		lz = appendRvarint(append(lz, recs...), len(recs))
	}
	if lbs == nil && len(lits) > 0 {
		lbs = []litBlock{{n: len(lits)}}
	}
	var ls []byte
	recs = nil
	for _, l := range lbs {
		data := l.code.data(lits[:l.n], true)
		lits = lits[l.n:]
		ls = append(ls, data...)
		recs = binary.AppendUvarint(recs, uint64(len(data)*8+l.code.mode))
		recs = append(recs, l.code.tab...)
	}
	ls = appendRvarint(append(ls, recs...), len(recs))
	blk = binary.AppendUvarint([]byte{0}, uint64(typ<<24|len(want)))
	blk = append(append(append(blk, 0), lz...), ls...)
	return appendRvarint(blk, len(lz)), want
}

// withHeader returns the block b with the type typ and decoded size size.
func withHeader(b []byte, typ, size int) []byte {
	_, _, rest, _ := blockHeader(b)
	return append(binary.AppendUvarint([]byte{0}, uint64(typ<<24|size)), rest...)
}

// minLZBlock returns a MinLZ block of type typ with the decoded size size and the operations ops.
func minLZBlock(typ, size int, ops ...[]byte) []byte {
	return append(binary.AppendUvarint([]byte{0}, uint64(typ<<24|size)), slices.Concat(ops...)...)
}

// entryOp returns a type 5 entry operation with repeat length value 25-28, entry num and the literals lits (SPEC_DICT.md 2.5).
func entryOp(value, num int, lits string) []byte {
	b := []byte{byte(value<<3 | 4)}
	switch value {
	case 25:
		b = append(b, byte(num)|byte(len(lits)-1)<<6)
	case 26:
		b = append(b, byte(num))
	case 27:
		b = binary.LittleEndian.AppendUint16(b, uint16(num|(len(lits)-1)<<14))
	case 28:
		b = binary.LittleEndian.AppendUint16(b, uint16(num))
	}
	return append(b, lits...)
}

func TestParseDict(t *testing.T) {
	content := []byte(strings.Repeat("dictionary content ", 20))
	simdBlock, err := minlz.Encode(nil, content, minlz.LevelSmallestSIMD)
	if err != nil {
		t.Fatal(err)
	}
	if typ, _, _, _ := blockHeader(simdBlock); typ != 1 {
		t.Fatalf("content block of type %d", typ)
	}
	entries := testEntries(300)
	book := phraseBook(entries...)
	simdBook, err := minlz.Encode(nil, book, minlz.LevelSmallestSIMD)
	if err != nil {
		t.Fatal(err)
	}
	if typ, _, _, _ := blockHeader(simdBook); typ != 1 {
		t.Fatalf("phrase book block of type %d", typ)
	}
	minlzBook, err := EncodeBlock(book)
	if err != nil {
		t.Fatal(err)
	}
	full := fullTables()
	minlzComment, err := EncodeBlock([]byte(strings.Repeat("a comment, é\n", 20)))
	if err != nil {
		t.Fatal(err)
	}
	simdComment, err := minlz.Encode(nil, []byte(strings.Repeat("a comment, é\n", 20)), minlz.LevelSmallestSIMD)
	if err != nil {
		t.Fatal(err)
	}
	if typ, _, _, _ := blockHeader(simdComment); typ != 1 {
		t.Fatalf("comment block of type %d", typ)
	}
	tests := []struct {
		name    string
		dict    []byte
		content []byte
		repeat  int
		entries [][]byte
		tables  [5]int
		comment string
	}{
		{name: "empty comment", dict: withID([]byte{8}, sized([]byte{0}), []byte{0}), repeat: 1},
		{name: "stored comment", dict: withID([]byte{9}, sized(stored([]byte("comment"))), uv(2), stored(content)), content: content, repeat: len(content) - 2, comment: "comment"},
		{name: "MinLZ comment", dict: withID([]byte{8}, sized(minlzComment), []byte{0}), repeat: 1, comment: strings.Repeat("a comment, é\n", 20)},
		{name: "SIMD comment", dict: withID([]byte{8}, sized(simdComment), []byte{0}), repeat: 1, comment: strings.Repeat("a comment, é\n", 20)},
		{name: "comment of 16384 bytes", dict: testDict{comment: bytes.Repeat([]byte("ü"), 8192)}.bytes(), repeat: 1, comment: strings.Repeat("ü", 8192)},
		{name: "comment and all sections", dict: testDict{comment: []byte("c"), tables: tablesSection(full), entries: entries, content: content, repeat: uv(7)}.bytes(), content: content, repeat: len(content) - 7, entries: entries, tables: [5]int{4, 4, 4, 4, 3}, comment: "c"},
		{name: "smallest", dict: withID([]byte{0, 0}), repeat: 1},
		{name: "stored content", dict: withID([]byte{0}, stored(content)), content: content, repeat: 1},
		{name: "repeat position 0", dict: withID([]byte{1, 0}, stored(content)), content: content, repeat: len(content)},
		{name: "last repeat position", dict: withID([]byte{1}, uv(uint64(len(content)-1)), stored(content)), content: content, repeat: 1},
		{name: "long varints", dict: withID([]byte{3, 0x85, 0x80, 0x80, 0x00, 0x85, 0x80, 0x00, 0, 0, 0, 0, 0}, stored(content)), content: content, repeat: len(content) - 5},
		{name: "SIMD content", dict: withID([]byte{0}, simdBlock), content: content, repeat: 1},
		{name: "empty phrase book", dict: withID([]byte{4}, sized(stored(phraseBook())), []byte{0}), repeat: 1, entries: [][]byte{}},
		{name: "stored phrase book", dict: withID([]byte{4}, sized(stored(book)), stored(content)), content: content, repeat: 1, entries: entries},
		{name: "MinLZ phrase book", dict: withID([]byte{4}, sized(minlzBook), []byte{0}), repeat: 1, entries: entries},
		{name: "SIMD phrase book", dict: withID([]byte{4}, sized(simdBook), []byte{0}), repeat: 1, entries: entries},
		{name: "no tables", dict: withID([]byte{2}, sized(make([]byte, 5)), []byte{0}), repeat: 1},
		{name: "one-value table", dict: withID([]byte{2}, sized(slices.Concat([]byte{0, 0, 0, 0, 1, 2}, nibblesOf(append(make([]int, 255), 1)))), []byte{0}), repeat: 1, tables: [5]int{4: 1}},
		{name: "all tables", dict: testDict{tables: tablesSection(full), entries: entries, content: content, repeat: uv(7)}.bytes(), content: content, repeat: len(content) - 7, entries: entries, tables: [5]int{4, 4, 4, 4, 3}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			d, err := ParseDict(tc.dict)
			if err != nil {
				t.Fatal(err)
			}
			if d.ID() != binary.LittleEndian.Uint64(tc.dict) || d.Comment() != tc.comment {
				t.Errorf("ID %x, comment %.20q", d.ID(), d.Comment())
			}
			if !bytes.Equal(d.content, tc.content) || d.repeat != tc.repeat {
				t.Errorf("content %q, repeat %d", d.content, d.repeat)
			}
			if d.phrases != (tc.entries != nil) || !slices.EqualFunc(d.entries, tc.entries, bytes.Equal) {
				t.Errorf("phrase book %v, %d entries", d.phrases, len(d.entries))
			}
			for i, k := range tableStreams {
				if len(d.tables[k]) != tc.tables[i] {
					t.Errorf("%d tables of the %s", len(d.tables[k]), simdStreams[k].name)
				}
			}
		})
	}
}

// TestParseDictCanonical parses the dictionaries of content alone that minlz.NewDict makes (SPEC_DICT.md Appendix B).
func TestParseDictCanonical(t *testing.T) {
	content := []byte("some content of a dictionary")
	for _, pos := range []int{-1, 0, 5, len(content) - 1} {
		md, err := minlz.NewDict(content, pos)
		if err != nil {
			t.Fatal(err)
		}
		p := testDict{content: content}
		if pos >= 0 {
			p.repeat = uv(uint64(pos))
		}
		if !bytes.Equal(md.Bytes(), p.bytes()) {
			t.Fatalf("position %d: minlz.NewDict %x, want %x", pos, md.Bytes(), p.bytes())
		}
		d, err := ParseDict(md.Bytes())
		if err != nil {
			t.Fatal(err)
		}
		if d.ID() != md.ID() || !bytes.Equal(d.content, content) || pos >= 0 && d.repeat != len(content)-pos {
			t.Errorf("position %d: ID %x, content %q, repeat %d", pos, d.ID(), d.content, d.repeat)
		}
	}
	md, err := minlz.NewDict(nil, -1)
	if err != nil {
		t.Fatal(err)
	}
	if want := withID([]byte{0, 0}); !bytes.Equal(md.Bytes(), want) {
		t.Fatalf("empty content: %x, want %x", md.Bytes(), want)
	}
}

// TestParseDictErrors checks that ParseDict rejects each case of SPEC_DICT.md A.1.
func TestParseDictErrors(t *testing.T) {
	content := stored([]byte("content"))
	tables := func(counts [5]byte, tabs ...[]byte) []byte {
		return withID([]byte{2}, sized(slices.Concat(counts[:], slices.Concat(tabs...))), content)
	}
	book := func(b []byte) []byte {
		return withID([]byte{4}, sized(b), content)
	}
	litLens := func(l ...int) []byte {
		return append([]byte{modeCodeLengths}, nibblesOf(append(l, make([]int, 34-len(l))...))...)
	}
	okLitLens := litLens(0, 1, 1)
	valid := withID([]byte{0}, content)
	// The ID of a dictionary with a comment doesn't hash the comment (1.1).
	hashedComment := slices.Concat([]byte{8}, sized(stored([]byte("c"))), content)
	hashedComment = append(binary.LittleEndian.AppendUint64(nil, xxh3.Hash(hashedComment)), hashedComment...)
	badID := bytes.Clone(valid)
	badID[3] ^= 4
	tokCodes := func(lens *[256]uint8) []byte {
		return append([]byte{modeCodeLengths}, codeTable(streamTokens, true, lens).tab...)
	}
	allTokens := make([]int, maxEntryToken+1)
	for i := range allTokens {
		allTokens[i] = i
	}
	tokClasses := func(l ...int) []byte { return append([]byte{modeClassLengths}, nibblesOf(l)...) }
	groups := inClassLengths(len(entryTokenGroups))
	// Group 10, codes 17-24 with 3 in-group bits, gets 7 bits, and flags of up to 3: 13 bits.
	long := []int{1, 2, 3, 4, 5, 6, 7, 0, 0, 0, 7, 0, 0, 0, 0, 0, 0, 0}
	tests := []struct {
		name string
		dict []byte
		err  string
	}{
		{"shorter than an ID", []byte{1, 2, 3}, "ends before its content block"},
		{"only an ID", withID(), "ends before its content block"},
		{"no content block", withID([]byte{0}), "ends before its content block"},
		{"wrong ID", badID, "is not the hash"},
		{"reserved flag 4", withID([]byte{0x10}, content), "reserved flags"},
		{"reserved flag 4 with a comment", withID([]byte{0x18}, sized([]byte{0}), content), "reserved flags"},
		{"comment size of 11 bytes", withID([]byte{8}, bytes.Repeat([]byte{0x80}, 10), []byte{0}, content), "invalid comment size"},
		{"comment size past the end", withID([]byte{8, 100}, content), "comment size 100 past the end"},
		{"ID that hashes the comment", hashedComment, "is not the hash"},
		{"empty comment section", withID([]byte{8, 0}, content), "src length is zero"},
		{"comment not UTF-8", withID([]byte{8}, sized(stored([]byte("a\xff"))), content), "not valid UTF-8"},
		{"comment with a surrogate", withID([]byte{8}, sized(stored([]byte("\xed\xa0\x80"))), content), "not valid UTF-8"},
		{"comment of 16385 bytes", withID([]byte{8}, sized(stored(make([]byte, maxComment+1))), content), "above 16384"},
		{"comment header above 16384", withID([]byte{8}, sized(slices.Concat([]byte{0}, uv(maxComment+1), []byte{0, 'a'})), content), "above 16384"},
		{"corrupt comment", withID([]byte{8}, sized([]byte{0, 5, 0x00, 'a'}), content), "mismatching output size"},
		{"comment of type 3", withID([]byte{8}, sized([]byte{0, 0x84, 0x80, 0x80, 0x18, 0x0c, 0, 0, 1, 1}), content), "block of type 3"},
		{"reserved flag 7", withID([]byte{0x80}, content), "reserved flags"},
		{"repeat position of 11 bytes", withID([]byte{1}, bytes.Repeat([]byte{0x80}, 10), []byte{0}, content), "invalid repeat position"},
		{"repeat position above 64 bits", withID([]byte{1}, bytes.Repeat([]byte{0xff}, 9), []byte{2}, content), "invalid repeat position"},
		{"repeat position past the end", withID([]byte{1, 0x80}), "invalid repeat position"},
		{"repeat position at the content size", withID([]byte{1, 7}, content), "not in the content"},
		{"repeat position with an empty content", withID([]byte{1, 0, 0}), "not in the content"},
		{"no content block after a repeat position", withID([]byte{1, 0}), "ends before its content block"},
		{"section size of 11 bytes", withID([]byte{2}, bytes.Repeat([]byte{0x80}, 10), []byte{0}, content), "invalid tables size"},
		{"section size above 64 bits", withID([]byte{4}, bytes.Repeat([]byte{0xff}, 9), []byte{2}, content), "invalid phrase book size"},
		{"section size past the end", withID([]byte{2, 100}, make([]byte, 5), content), "past the end"},
		{"no content block after a section", withID([]byte{2, 5}, make([]byte, 5)), "ends before its content block"},
		{"tables section without counts", withID([]byte{2}, sized(make([]byte, 4)), content), "end before their counts"},
		{"tables section with a byte after the tables", withID([]byte{2}, sized(make([]byte, 6)), content), "after the dictionary tables"},
		{"tables section ends in a table", tables([5]byte{1: 1}, okLitLens[:10]), "runs past"},
		{"tables section ends before a table", tables([5]byte{1: 2}, okLitLens), "end before table 1"},
		{"5 token tables", tables([5]byte{0: 5}), "above 4"},
		{"5 literal length tables", tables([5]byte{1: 5}), "above 4"},
		{"5 offset symbol tables", tables([5]byte{2: 5}), "above 4"},
		{"5 escape tables", tables([5]byte{3: 5}), "above 4"},
		{"4 literal tables", tables([5]byte{4: 4}), "above 3"},
		{"table mode 0", tables([5]byte{1: 1}, append([]byte{0}, okLitLens[1:]...)), "in mode 0"},
		{"table mode 1", tables([5]byte{1: 1}, append([]byte{1}, okLitLens[1:]...)), "in mode 1"},
		{"table mode 4 outside the literals", tables([5]byte{1: 1}, []byte{4, 0x21, 0x43, 0x55, 0x55, 0x55}), "in mode 4"},
		{"literal table mode 5", tables([5]byte{4: 1}, append([]byte{5}, nibblesOf(slices.Repeat([]int{8}, 256))...)), "in mode 5"},
		{"code length above 11", tables([5]byte{1: 1}, litLens(0, 1, 12)), "above 11"},
		{"incomplete code", tables([5]byte{1: 1}, litLens(0, 2, 2)), "not a complete code"},
		{"over-subscribed code", tables([5]byte{1: 1}, litLens(0, 1, 1, 1)), "not a complete code"},
		{"code outside the range", tables([5]byte{1: 1}, litLens(1, 1)), "outside the stream's range"},
		{"no codes", tables([5]byte{1: 1}, litLens()), "not a complete code"},
		{"class padding nibble", tables([5]byte{1: 1}, []byte{3, 0x33, 0x33, 0x43, 0x44, 0x44, 0x14}), "pad nibble"},
		{"token groups not complete", tables([5]byte{0: 1}, tokClasses(append(append(slices.Clone(groups[:17]), 0), 2, 2, 2, 2, 2, 2, 2, 2, 1, 0, 1, 0)...)), "not complete codes"},
		{"token flags not complete", tables([5]byte{0: 1}, tokClasses(append(slices.Clone(groups), 2, 2, 2, 2, 2, 2, 2, 3, 1, 0, 1, 0)...)), "not complete codes"},
		{"token entry flags not complete", tables([5]byte{0: 1}, tokClasses(append(slices.Clone(groups), 2, 2, 2, 2, 2, 2, 2, 2, 1, 0, 2, 0)...)), "not complete codes"},
		{"token entry flag 1", tables([5]byte{0: 1}, tokClasses(append(slices.Clone(groups), 2, 2, 2, 2, 2, 2, 2, 2, 1, 1, 0, 0)...)), "27 or 29"},
		{"token entry flag 3 without entry groups", tables([5]byte{0: 1}, tokClasses(append(append(inClassLengths(14), 0, 0, 0, 0), 2, 2, 2, 2, 2, 2, 2, 2, 1, 0, 0, 1)...)), "27 or 29"},
		{"token code above 11", tables([5]byte{0: 1}, tokClasses(append(long, 1, 2, 3, 3, 2, 2, 2, 2, 1, 0, 1, 0)...)), "above 11"},
		{"token code for an entry code with bit 0", tables([5]byte{0: 1}, tokCodes(uniformLens(allTokens))), "code for token 137"},
		{"type 1 token table", tables([5]byte{0: 1}, append([]byte{modeCodeLengths}, nibblesOf(uniformLens(streamValues(streamTokens, false))[:136])...)), "runs past"},
		{"phrase book SIMD block of size 0", book([]byte{0, 0x80, 0x80, 0x80, 0x08}), "64 bytes smaller"},
		{"phrase book without indicator", book([]byte{1, 2, 0, 0}), "first byte is not 0"},
		{"phrase book of type 3", book([]byte{0, 0x84, 0x80, 0x80, 0x18, 0x0c, 0, 0, 1, 1}), "block of type 3"},
		{"phrase book of type 6", book([]byte{0, 0x84, 0x80, 0x80, 0x30, 0x0c, 0, 0, 1, 1}), "block of type 6"},
		{"corrupt phrase book", book([]byte{0, 3, 0x08, 0, 0}), "mismatching output size"},
		{"empty phrase book section", withID([]byte{4, 0}, content), "src length is zero"},
		{"phrase book without count", book(stored([]byte{1})), "before its count"},
		{"phrase book without lengths", book(stored([]byte{3, 0, 1, 1})), "before their lengths"},
		{"phrase book without entry bytes", book(stored([]byte{1, 0, 5, 'a', 'b'})), "ends in entry 0"},
		{"phrase book with bytes after the entries", book(stored([]byte{1, 0, 1, 'a', 'b'})), "after the entries"},
		{"entry of 65 bytes", book(stored(phraseBook(make([]byte, 65)))), "above 64"},
		{"content without indicator", withID([]byte{0, 1}), "first byte is not 0"},
		{"content of type 3", withID([]byte{0}, []byte{0, 0x84, 0x80, 0x80, 0x18, 0x0c, 0, 0, 1, 1}), "block of type 3"},
		{"corrupt content", withID([]byte{0}, []byte{0, 5, 0x00, 'a'}), "mismatching output size"},
		{"content of 128 KiB + 1", withID([]byte{0}, stored(make([]byte, maxDictContent+1))), "above 131072"},
		{"content header above 128 KiB", withID([]byte{0}, []byte{0}, uv(maxDictContent+1), []byte{0, 'a'}), "above 131072"},
		{"SIMD content header above 128 KiB", withID([]byte{0}, []byte{0}, uv(1<<24|maxDictContent+1), []byte{0, 'a'}), "above 131072"},
		{"content header above 32 bits", withID([]byte{0}, []byte{0}, uv(1<<32), []byte{'a'}), "invalid destination size"},
		{"phrase book header above its limit", book(slices.Concat([]byte{0}, uv(maxPhraseBook+1), []byte{0, 'a'})), "above 4259777"},
	}
	for _, tc := range tests {
		if _, err := ParseDict(tc.dict); err == nil || !strings.Contains(err.Error(), tc.err) {
			t.Errorf("%s: %v, want %q", tc.name, err, tc.err)
		}
	}
	// The valid counterparts of some cases.
	for _, dict := range [][]byte{
		valid,
		withID([]byte{1, 6}, content),
		tables([5]byte{1: 1}, okLitLens),
		tables([5]byte{1: 1}, []byte{3, 0x33, 0x33, 0x43, 0x44, 0x44, 0x04}),
		tables([5]byte{0: 1}, tokClasses(append(slices.Clone(groups), 2, 2, 2, 2, 2, 2, 2, 2, 1, 0, 1, 0)...)),
		tables([5]byte{0: 1}, tokCodes(uniformLens(streamValues(streamTokens, true)))),
		book(stored(phraseBook(make([]byte, 64)))),
		withID([]byte{0}, stored(make([]byte, maxDictContent))),
		withID([]byte{8}, sized(stored(make([]byte, maxComment))), content),
	} {
		if _, err := ParseDict(dict); err != nil {
			t.Errorf("valid %x: %v", dict[8:min(len(dict), 40)], err)
		}
	}
}

// checkDecode decodes blk with d, and checks that it decodes to want, or fails if want is nil.
func checkDecode(t *testing.T, name string, d *Dict, blk, want []byte) {
	t.Helper()
	got, err := DecodeBlockDict(d, blk)
	switch {
	case want == nil && err == nil:
		t.Errorf("%s: no error", name)
	case want != nil && err != nil:
		t.Errorf("%s: %v", name, err)
	case want != nil && !bytes.Equal(got, want):
		t.Errorf("%s: got %q, want %q", name, got, want)
	}
}

// checkDecodeErr decodes blk with d, and checks that it fails with an error that contains wantErr.
func checkDecodeErr(t *testing.T, name string, d *Dict, blk []byte, wantErr string) {
	t.Helper()
	if _, err := DecodeBlockDict(d, blk); err == nil || !strings.Contains(err.Error(), wantErr) {
		t.Errorf("%s: %v, want %q", name, err, wantErr)
	}
}

// TestDecodeBlockDictMinLZ decodes hand-made blocks of types 3 and 5.
func TestDecodeBlockDictMinLZ(t *testing.T) {
	content := []byte("0123456789abcdefghij")
	// The repeat offset starts at 15, at "5".
	d := testDict{content: content, repeat: uv(5), entries: testEntries(300)}.parse(t)
	noPhrases := testDict{content: content, repeat: uv(5)}.parse(t)
	noRepeat := testDict{content: []byte("abc")}.parse(t)
	empty := testDict{entries: testEntries(300)}.parse(t)
	d200 := testDict{content: bytes.Repeat([]byte("0123456789"), 20)}.parse(t)
	content128K := make([]byte, maxDictContent)
	rand.New(rand.NewSource(1)).Read(content128K)
	d128K := testDict{content: content128K}.parse(t)
	lit := func(s string) []byte { return emitLiterals(nil, []byte(s)) }
	rep := func(n int) []byte { return emitRepeat(nil, n) }
	cycle := func(s string, n int) string { return strings.Repeat(s, n/len(s)+1)[:n] }

	tests := []struct {
		name string
		d    *Dict
		blk  []byte
		want string
	}{
		{"repeat at the block start", d, minLZBlock(3, 4, rep(4)), "5678"},
		{"repeat at the block start, type 5", d, minLZBlock(5, 4, rep(4)), "5678"},
		{"repeat at the block start without a repeat position", noRepeat, minLZBlock(3, 4, rep(4)), "cccc"},
		{"copy from the content start", d, minLZBlock(3, 4, emitCopy1(nil, 20, 4)), "0123"},
		{"copy from the content into the block", d, minLZBlock(3, 10, emitCopy1(nil, 4, 10)), "ghijghijgh"},
		{"copy2 from the content start", d200, minLZBlock(3, 10, emitCopy2(nil, 200, 10)), "0123456789"},
		{"copy3 from the content start", d128K, minLZBlock(3, 10, emitCopy3(nil, maxDictContent, 10, nil)), string(content128K[:10])},
		{"copy3 into the content", d128K, minLZBlock(3, 70, emitCopy3(nil, 1<<16, 70, nil)), string(content128K[1<<16 : 1<<16+70])},
		{"fused copy2 from the content start", d200, minLZBlock(3, 12, emitCopyLits2(nil, []byte("ab"), 202, 10)), "ab0123456789"},
		{"type 3 repeats of 26 and 29 bytes", d, minLZBlock(3, 55, rep(26), rep(29)), cycle("56789abcdefghij", 55)},
		{"type 5 repeat in two parts", d, minLZBlock(5, 31, emitCopy1(nil, 10, 4), rep(22), rep(5)), cycle("abcdefghij", 31)},
		{"type 5 entries", d, minLZBlock(5, 99,
			entryOp(26, 1, ""), entryOp(25, 2, "a"), entryOp(25, 1, "abcd"), entryOp(27, 100, "xy"), entryOp(27, 3, "xyz"),
			entryOp(28, 299, ""), entryOp(26, 0, ""), entryOp(26, 255, ""), entryOp(28, 300, ""), entryOp(28, 65535, ""), entryOp(27, 16383, "q")),
			"<1>a<2>abcd<1>xy<100>xyz" + strings.Repeat("@", 64) + "<299><255>q"},
		{"type 5 entries keep the repeat offset", d, minLZBlock(5, 14, emitCopy1(nil, 10, 4), entryOp(26, 1, ""), entryOp(28, 2, ""), rep(4)), "abcd<1><2>abcd"},
		{"type 5 fused literals before an empty entry at the block end", d, minLZBlock(5, 42, rep(40), entryOp(25, 0, "yz")), cycle("56789abcdefghij", 40) + "yz"},
		{"type 5 fused literals before a missing entry at the block end", d, minLZBlock(5, 41, rep(40), entryOp(27, 5000, "z")), cycle("56789abcdefghij", 40) + "z"},
		{"type 5 entries with an empty content", empty, minLZBlock(5, 8, entryOp(25, 1, "ab"), entryOp(26, 2, "")), "ab<1><2>"},
		{"type 3 with an empty content", empty, minLZBlock(3, 8, lit("ab"), emitCopy1(nil, 2, 6)), "abababab"},
	}
	for _, tc := range tests {
		checkDecode(t, tc.name, tc.d, tc.blk, []byte(tc.want))
	}

	// A type 3 block without length values 25-28 decodes the same as type 5 (SPEC_DICT.md Appendix B).
	blk := minLZBlock(3, 12, emitCopy1(nil, 10, 4), rep(8))
	checkDecode(t, "type 3", d, blk, []byte("abcdefghijab"))
	checkDecode(t, "type 3 as type 5", d, withHeader(blk, 5, 12), []byte("abcdefghijab"))

	errs := []struct {
		name string
		d    *Dict
		blk  []byte
		err  string
	}{
		{"type 3 without a dictionary", nil, minLZBlock(3, 4, rep(4)), "without a dictionary"},
		{"type 5 without a dictionary", nil, minLZBlock(5, 4, rep(4)), "without a dictionary"},
		{"type 3 with a zero Dict", &Dict{}, minLZBlock(3, 4, rep(4)), "not made by ParseDict"},
		{"type 5 without a phrase book", noPhrases, minLZBlock(5, 4, rep(4)), "no phrase book"},
		{"decoded size 0", d, minLZBlock(3, 0, lit("a")), "decoded size 0"},
		{"content plus decoded size above 8 MiB", d128K, minLZBlock(3, maxBlockSize-maxDictContent+1, lit("a")), "above 8 MiB"},
		{"reserved type 6", d, minLZBlock(6, 4, rep(4)), "reserved block type 6"},
		{"block larger than its decoded size", d, minLZBlock(3, 1, lit("a")), "larger than its decoded size"},
		{"output shorter than the decoded size", d, minLZBlock(3, 5, rep(4)), "mismatching output size"},
		{"copy before the content start", d, minLZBlock(3, 4, emitCopy1(nil, 21, 4)), "copy offset 21 "},
		{"copy2 before the content start", d200, minLZBlock(3, 10, emitCopy2(nil, 201, 10)), "copy offset 201 "},
		{"copy3 before the content start", d128K, minLZBlock(3, 10, emitCopy3(nil, maxDictContent+1, 10, nil)), "copy offset 131073 "},
		{"repeat at the block start of an empty content", empty, minLZBlock(3, 4, rep(4)), "copy offset 1 "},
		{"type 5 entry without its number", d, minLZBlock(5, 4, entryOp(25, 1, "a")[:1]), "unable to read its number"},
		{"type 5 entry without the second byte of its number", d, minLZBlock(5, 4, entryOp(28, 1, "")[:2]), "unable to read its number"},
		{"type 5 entry without its literals", d, minLZBlock(5, 8, entryOp(27, 1, "abc")[:4]), "unable to read its literals"},
		{"type 5 entry past the decoded size", d, minLZBlock(5, 63, entryOp(26, 3, "")), "exceeds dst size"},
		{"type 5 literals past the decoded size", d, minLZBlock(5, 42, rep(40), entryOp(25, 1, "abc")), "literal output size exceeded"},
	}
	for _, tc := range errs {
		checkDecodeErr(t, tc.name, tc.d, tc.blk, tc.err)
	}
}

// simdTestDicts returns the dictionaries of the SIMD block tests: a content with a repeat position
// and 40000 entries, the same without entries, and entries alone.
func simdTestDicts(t testing.TB) (d, noPhrases, empty *Dict) {
	content := []byte(strings.Repeat("The content that blocks copy from. ", 3))
	d = testDict{content: content, repeat: uv(95), entries: testEntries(40000)}.parse(t)
	noPhrases = testDict{content: content, repeat: uv(95)}.parse(t)
	empty = testDict{entries: testEntries(10)}.parse(t)
	return d, noPhrases, empty
}

// buildSIMD returns a block of type typ that runs the chunks that ops adds, then padding, and its output.
func buildSIMD(d *Dict, typ int, ops func(b *simdBuilder)) (blk, want []byte) {
	b := newSIMDBuilder(d)
	ops(b)
	b.pad(10)
	return b.block(typ, "end")
}

// TestDecodeBlockDictSIMD decodes hand-made blocks of types 2 and 4.
func TestDecodeBlockDictSIMD(t *testing.T) {
	d, noPhrases, empty := simdTestDicts(t)
	content := d.content
	tests := []struct {
		name   string
		d      *Dict
		typ    int
		ops    func(b *simdBuilder)
		prefix string // the start of the output
	}{
		{"first operation copies the content start, no literal blocks", d, 2,
			func(b *simdBuilder) { b.chunk(0, sop{off: len(content), ml: 32}, sop{ml: 32}, sop{ml: 32}) },
			string(content[:32])},
		{"offset past the position clamps to the content start", d, 2,
			func(b *simdBuilder) { b.chunk(0, sop{off: 5000, ml: 16}) },
			string(content[:16])},
		{"repeat at the block start", d, 2,
			func(b *simdBuilder) { b.chunk(0, sop{ml: 8}) },
			string(content[95:103])},
		{"repeat at the block start, type 4", d, 4,
			func(b *simdBuilder) { b.chunk(0, sop{ml: 8}) },
			string(content[95:103])},
		{"no-overlap flag raises the first repeat", d, 2,
			func(b *simdBuilder) { b.chunk(2, sop{ml: 16}) },
			string(content[89:105])},
		{"delta literals of the first operation from the content", d, 2,
			func(b *simdBuilder) { b.chunk(1, sop{lits: "abcdef"}) },
			"abcdef"},
		{"copy from the content into the block", d, 2,
			func(b *simdBuilder) { b.chunk(0, sop{off: 4, ml: 12}) },
			strings.Repeat(string(content[101:105]), 3)},
		{"entries", d, 4,
			func(b *simdBuilder) {
				b.chunk(0, sop{lits: "x", entry: true, num: 1}, sop{entry: true, num: 3}, sop{entry: true, num: 0},
					sop{entry: true, num: 40000}, sop{entry: true, num: 65534}, sop{entry: true, num: 32767},
					sop{entry: true, num: 32766}, sop{entry: true, num: 2})
				b.chunk(1, sop{lits: "abc", off: 50, ml: 4}, sop{lits: "def", entry: true, num: 7}, sop{lits: "g", ml: 4})
			},
			"x<1>" + strings.Repeat("@", 64) + "<32767><32766><2>abc"},
		{"empty-content trap", empty, 4,
			func(b *simdBuilder) { b.chunk(1, sop{entry: true, num: 0}, sop{lits: "xyz"}) },
			"xyz"},
		{"entry at position 0", empty, 4,
			func(b *simdBuilder) { b.chunk(0, sop{entry: true, num: 1}) },
			"<1>"},
		{"match of 0 bytes at position 0", empty, 2,
			func(b *simdBuilder) { b.chunk(0, sop{off: 7}, sop{lits: "ab"}) },
			"ab"},
		{"empty content", empty, 2,
			func(b *simdBuilder) { b.chunk(1, sop{lits: "abc", off: 2, ml: 4}) },
			"abcbcbc"},
	}
	for _, tc := range tests {
		blk, want := buildSIMD(tc.d, tc.typ, tc.ops)
		if !strings.HasPrefix(string(want), tc.prefix) {
			t.Fatalf("%s: test block outputs %q", tc.name, want)
		}
		checkDecode(t, tc.name, tc.d, blk, want)
	}
	// The first case has no literals, so without the tail of buildSIMD its block has no literal blocks.
	b := newSIMDBuilder(d)
	tests[0].ops(b)
	b.pad(10)
	if len(b.lits) != 0 {
		t.Fatal("test block has literals")
	}
	blk, want := b.block(2, "")
	checkDecode(t, tests[0].name, d, blk, want)

	block := func(d *Dict, typ int, ops func(b *simdBuilder)) []byte {
		blk, _ := buildSIMD(d, typ, ops)
		return blk
	}
	// op returns ops of one operation with literals and a new offset, in a chunk that set changes.
	op := func(set func(c *simdChunk)) func(b *simdBuilder) {
		return func(b *simdBuilder) { set(b.chunk(0, sop{lits: "a", off: 100, ml: 4})) }
	}
	tok := func(v byte) func(b *simdBuilder) {
		return op(func(c *simdChunk) { c.vals[streamTokens][0] = v })
	}
	blk2 := block(d, 2, op(func(*simdChunk) {}))
	blk4 := block(d, 4, func(b *simdBuilder) { b.chunk(0, sop{lits: "a", entry: true, num: 3}) })
	// A block that ends with an entry.
	eb := newSIMDBuilder(d)
	eb.chunk(0, sop{lits: "ab"})
	eb.pad(4)
	eb.chunk(0, sop{entry: true, num: 3})
	blkEnd, wantEnd := eb.block(4, "")
	checkDecode(t, "type 4 that ends with an entry", d, blkEnd, wantEnd)
	big := testDict{content: make([]byte, maxDictContent)}.parse(t)
	sb := newSIMDBuilder(big)
	sb.chunk(0, sop{off: 1000, ml: 32}, sop{ml: 32})
	small, _ := sb.block(2, "")
	nb := newSIMDBuilder(empty)
	nb.chunk(0, sop{lits: "a"})
	nb.lits = nil
	nb.pad(4)
	noLits, _ := nb.block(1, "")
	var all []int
	for v := range maxEntryToken + 1 {
		all = append(all, v)
	}
	allTokens := uniformLens(all)
	errs := []struct {
		name string
		d    *Dict
		blk  []byte
		err  string
	}{
		{"type 2 without a dictionary", nil, blk2, "without a dictionary"},
		{"type 4 without a dictionary", nil, blk4, "without a dictionary"},
		{"type 2 with a zero Dict", &Dict{}, blk2, "not made by ParseDict"},
		{"type 4 without a phrase book", noPhrases, blk4, "no phrase book"},
		{"decoded size 0", d, withHeader(blk2, 2, 0), "decoded size 0"},
		{"content plus decoded size above 8 MiB", big, withHeader(small, 2, maxBlockSize-maxDictContent+1), "above 8 MiB"},
		{"64-byte rule, which counts the block alone", big, small, "64 bytes smaller"},
		{"type 1 first operation without literals", d, block(empty, 1, func(b *simdBuilder) { b.chunk(0, sop{off: 7}, sop{lits: "ab"}) }), "first operation without literals"},
		{"type 1 without literal blocks", d, noLits, "no literal blocks"},
		{"match at position 0", empty, block(empty, 2, func(b *simdBuilder) { b.chunk(0, sop{off: 1, ml: 4}) }), "at position 0"},
		{"match at position 0 after an empty entry", empty, block(empty, 4, func(b *simdBuilder) {
			b.chunk(0, sop{entry: true, num: 0}, sop{off: 1, ml: 4})
		}), "at position 0"},
		{"chunk outputs fewer bytes than operations", d, block(d, 4, func(b *simdBuilder) {
			b.chunk(0, sop{entry: true, num: 0}, sop{entry: true, num: 40000}, sop{lits: "a"})
		}), "chunk outputs 1 bytes with 3 operations"},
		{"entry past the decoded size", d, withHeader(blkEnd, 4, len(wantEnd)-1), "operation 5: output past the decoded size"},
		{"entry number bits missing", d, block(d, 4, func(b *simdBuilder) {
			b.chunk(0, sop{lits: "a", entry: true, num: 5}).vals[streamOffsetBits] = nil
		}), "offset bits missing"},
		{"offset bits past the entry number", d, block(d, 4, func(b *simdBuilder) {
			c := b.chunk(0, sop{lits: "a", entry: true, num: 5})
			c.vals[streamOffsetBits] = append(c.vals[streamOffsetBits], 0)
		}), "2 bytes of offset bits"},
		{"token 136 in type 2", d, block(d, 2, tok(136)), "value 136 outside"},
		{"token 200 in type 4", d, block(d, 4, tok(200)), "value 200 outside"},
		{"token 137 in type 4", d, block(d, 4, tok(137)), "token 137 with an entry code and bit 0 set"},
		{"token 199 in type 4", d, block(d, 4, tok(199)), "token 199 with an entry code and bit 0 set"},
		{"dictionary table of a dictionary without tables", d, block(d, 2, op(func(c *simdChunk) { c.code[streamTokens].mode = 4 })), "selects dictionary table 0"},
		{"literal dictionary table of a dictionary without tables", d, func() []byte {
			b := newSIMDBuilder(d)
			b.chunk(0, sop{lits: "a", off: 100, ml: 4})
			b.pad(4)
			blk, _ := b.block(2, "end", litBlock{n: 4, code: coding{mode: 5}})
			return blk
		}(), "selects dictionary table 0"},
		{"offset bits in mode 4", d, block(d, 2, op(func(c *simdChunk) { c.code[streamOffsetBits].mode = 4 })), "offset bits in mode 4"},
		{"offset bits in mode 5", d, block(d, 4, op(func(c *simdChunk) { c.code[streamOffsetBits].mode = 5 })), "reserved mode 5"},
		{"own type 4 token table with codes for entry codes with bit 0", d, block(d, 4, op(func(c *simdChunk) {
			c.code[streamTokens] = coding{mode: modeCodeLengths, tab: nibblesOf(allTokens[:maxEntryToken+1]), lens: allTokens}
		})), "code for token 137"},
		{"own type 4 token class table with entry flag 1", d, block(d, 4, op(func(c *simdChunk) {
			c.code[streamTokens] = classTable(streamTokens, modeClassLengths, append(inClassLengths(len(entryTokenGroups)), 2, 2, 2, 2, 2, 2, 2, 2, 1, 1, 0, 0))
		})), "27 or 29"},
		{"own type 2 token table of type 4", d, block(d, 2, op(func(c *simdChunk) {
			c.code[streamTokens] = codeTable(streamTokens, true, uniformLens(streamValues(streamTokens, true)))
		})), "not a complete code"},
	}
	for _, tc := range errs {
		checkDecodeErr(t, tc.name, tc.d, tc.blk, tc.err)
	}
	// The valid counterparts of some cases.
	for _, tc := range []struct {
		name string
		typ  int
		ops  func(b *simdBuilder)
	}{
		{"token 135 in type 2", 2, func(b *simdBuilder) {
			if b.chunk(0, sop{lits: "a", off: 100, ml: 4}, sop{lits: "b", ml: 40}).vals[streamTokens][1] != 135 {
				t.Fatal("token is not 135")
			}
		}},
		{"token 198 in type 4", 4, func(b *simdBuilder) {
			if b.chunk(0, sop{lits: "a", entry: true, num: 32767}).vals[streamTokens][0] != 198 {
				t.Fatal("token is not 198")
			}
		}},
		{"own type 4 token table", 4, op(func(c *simdChunk) {
			c.code[streamTokens] = classTable(streamTokens, modeClassLengths, append(inClassLengths(len(entryTokenGroups)), 2, 2, 2, 2, 2, 2, 2, 2, 1, 0, 1, 0))
		})},
		{"own type 2 token table", 2, op(func(c *simdChunk) {
			c.code[streamTokens] = codeTable(streamTokens, false, uniformLens(streamValues(streamTokens, false)))
		})},
	} {
		blk, want := buildSIMD(d, tc.typ, tc.ops)
		checkDecode(t, tc.name, d, blk, want)
	}
}

// randomOps returns n operations of a chunk, with entries if entries is set. Each outputs at least a byte,
// and the first gives every stream a value.
func randomOps(rng *rand.Rand, n int, entries bool) []sop {
	str := func(n int) string {
		b := make([]byte, n)
		for i := range b {
			b[i] = "abcdefgh\x00\xff"[rng.Intn(10)]
		}
		return string(b)
	}
	ops := []sop{{lits: str(40), off: 100, ml: 40}}
	for len(ops) < n {
		var op sop
		if rng.Intn(2) == 0 {
			op.lits = str(1 + rng.Intn(40))
		}
		switch r := rng.Intn(4); {
		case entries && r == 0:
			// Entry numbers of type 4 go up to 65534 (SPEC_DICT.md 2.4).
			op.entry, op.num = true, rng.Intn(min(1<<rng.Intn(17), 65535))
		case r == 1:
			op.ml = rng.Intn(33)
		default:
			op.off, op.ml = 1+rng.Intn(3000), rng.Intn(60)
			if op.ml > 32 {
				op.off = max(op.off, 32)
			}
		}
		if op.lits == "" && (op.entry || op.ml == 0) {
			op.lits = "x"
		}
		ops = append(ops, op)
	}
	return ops
}

// TestDecodeBlockDictTables decodes blocks that select every dictionary table of every mode, and tables of their own.
func TestDecodeBlockDictTables(t *testing.T) {
	d, _, _ := simdTestDicts(t)
	full := fullTables()
	dt := testDict{content: d.content, repeat: uv(95), entries: testEntries(40000), tables: tablesSection(full)}.parse(t)
	rng := rand.New(rand.NewSource(1))
	chunkStreams := []int{streamTokens, streamLitLens, streamOffsets, streamEscapes}

	// Type 4: chunks that select tables 0-3 of each stream, then a chunk with tables of its own,
	// one with dictionary tables 1, and one with the current tables, which are the block's own.
	b := newSIMDBuilder(dt)
	for i := range 4 {
		c := b.chunk(byte(i&1), randomOps(rng, 40, true)...)
		for _, k := range chunkStreams {
			c.code[k] = coding{mode: 4 + i, lens: full[k][i].lens}
		}
	}
	own := [...]coding{
		classTable(streamTokens, modeClassLengths, append(inClassLengths(len(entryTokenGroups)), 1, 2, 3, 3, 2, 2, 2, 2, 1, 0, 1, 0)),
		codeTable(streamLitLens, true, skewedLens(streamValues(streamLitLens, true))),
		classTable(streamOffsets, modeClassLengths, inClassLengths(len(simdStreams[streamOffsets].classes))),
		codeTable(streamEscapes, true, skewedLens(streamValues(streamEscapes, true))),
	}
	for _, mode := range []int{-1, 5, modeCurrent} {
		c := b.chunk(0, randomOps(rng, 40, true)...)
		for _, k := range chunkStreams {
			switch mode {
			case -1:
				c.code[k] = own[k]
			case 5:
				c.code[k] = coding{mode: 5, lens: full[k][1].lens}
			default:
				c.code[k] = coding{mode: modeCurrent, lens: own[k].lens}
			}
		}
	}
	b.pad(4)
	ownLits := codeTable(streamLiterals, true, skewedLens(streamValues(streamLiterals, true)))
	ownDelta := classTable(streamLiterals, modeDeltaLengths, []int{4, 4, 3, 3, 3, 3, 3, 3, 3})
	n := len(b.lits) / 8
	lbs := []litBlock{
		{n, coding{mode: 5, lens: full[streamLiterals][0].lens}},
		{n, coding{mode: 6, lens: full[streamLiterals][1].lens}},
		{n, coding{mode: 7, lens: full[streamLiterals][2].lens}},
		{n, ownLits},
		{n, coding{mode: 6, lens: full[streamLiterals][1].lens}},
		{n, coding{mode: modeCurrent, lens: ownLits.lens}},
		{n, ownDelta},
		{len(b.lits) - 7*n, coding{mode: modeCurrent, lens: ownDelta.lens}},
	}
	blk, want := b.block(4, "", lbs...)
	checkDecode(t, "type 4", dt, blk, want)

	// Type 2: tokens of dictionary tables, which have codes for tokens 136-199, then of the block's own table,
	// of dictionary table 2, and of the current table, the block's own.
	b = newSIMDBuilder(dt)
	for i := range 4 {
		b.chunk(0, randomOps(rng, 30, false)...).code[streamTokens] = coding{mode: 4 + i, lens: full[streamTokens][i].lens}
	}
	ownTok := codeTable(streamTokens, false, uniformLens(streamValues(streamTokens, false)))
	b.chunk(0, randomOps(rng, 30, false)...).code[streamTokens] = ownTok
	b.chunk(0, randomOps(rng, 30, false)...).code[streamTokens] = coding{mode: 6, lens: full[streamTokens][2].lens}
	b.chunk(0, randomOps(rng, 30, false)...).code[streamTokens] = coding{mode: modeCurrent, lens: ownTok.lens}
	b.pad(4)
	blk, want = b.block(2, "end")
	checkDecode(t, "type 2", dt, blk, want)

	// A dictionary table does not become the current table.
	b = newSIMDBuilder(dt)
	b.chunk(0, randomOps(rng, 10, false)...).code[streamTokens] = coding{mode: 4, lens: full[streamTokens][0].lens}
	b.chunk(0, randomOps(rng, 10, false)...).code[streamTokens] = coding{mode: modeCurrent, lens: full[streamTokens][0].lens}
	b.pad(4)
	blk, _ = b.block(2, "end")
	checkDecode(t, "mode 1 after only a dictionary table", dt, blk, nil)

	// A type 2 block may select a token table with codes for tokens 136-199, but must not have them.
	b = newSIMDBuilder(dt)
	c := b.chunk(0, sop{lits: "a", off: 100, ml: 4})
	c.code[streamTokens] = coding{mode: 4, lens: full[streamTokens][0].lens}
	c.vals[streamTokens][0] = 34<<2 | 2
	c.vals[streamOffsets] = nil
	b.pad(4)
	blk, _ = b.block(2, "end")
	checkDecodeErr(t, "type 2 entry token of a dictionary table", dt, blk, "value 138 outside")

	// Tables the dictionary doesn't have.
	small := testDict{content: d.content, entries: testEntries(10),
		tables: tablesSection([streamLiterals + 1][]coding{streamTokens: full[streamTokens][:1], streamLiterals: full[streamLiterals][:1]})}.parse(t)
	for _, tc := range []struct {
		name string
		k    int
		mode int
	}{
		{"token table 1", streamTokens, 5},
		{"literal length table 0", streamLitLens, 4},
		{"escape table 3", streamEscapes, 7},
		{"literal table 1", streamLiterals, 6},
	} {
		b = newSIMDBuilder(small)
		c := b.chunk(0, randomOps(rng, 10, true)...)
		lb := litBlock{n: len(b.lits)}
		if tc.k == streamLiterals {
			lb.code.mode = tc.mode
		} else {
			c.code[tc.k].mode = tc.mode
		}
		b.pad(4)
		blk, _ = b.block(4, "", lb)
		checkDecodeErr(t, "missing "+tc.name, small, blk, "which the dictionary doesn't have")
		// With the table the dictionary has, the block decodes.
		switch tc.k {
		case streamLiterals:
			lb.code = coding{mode: 5, lens: full[streamLiterals][0].lens}
		case streamTokens:
			c.code[tc.k] = coding{mode: 4, lens: full[streamTokens][0].lens}
		default:
			c.code[tc.k] = coding{}
		}
		blk, want = b.block(4, "", lb)
		checkDecode(t, "present "+tc.name, small, blk, want)
	}
}

// dictInput returns n bytes of random literals, pieces of the content, entries and copies,
// so that the encoder writes every form.
func dictInput(rng *rand.Rand, d *Dict, n int) []byte {
	var b []byte
	lits := func(n int) {
		for range n {
			b = append(b, byte(rng.Intn(256)))
		}
	}
	off := 1
	match := func(length int) {
		for range length {
			b = append(b, b[len(b)-off])
		}
	}
	for len(b) < n {
		switch rng.Intn(8) {
		case 0:
			lits(1 + rng.Intn(8))
		case 1:
			if len(d.content) > 4 {
				p := rng.Intn(len(d.content) - 4)
				b = append(b, d.content[p:min(len(d.content), p+4+rng.Intn(100))]...)
			}
		case 2:
			// The end of the content, then the start of the block: a copy from the content can continue into the block.
			if len(d.content) > 8 && len(b) > 8 {
				b = append(b, d.content[len(d.content)-4-rng.Intn(4):]...)
				b = append(b, b[:4+rng.Intn(min(len(b)-4, 60))]...)
			}
		case 3, 4:
			if len(d.entries) > 0 {
				lits(rng.Intn(5))
				limit := []int{64, 256, 1 << 14, len(d.entries)}[rng.Intn(4)]
				b = append(b, d.entries[rng.Intn(min(limit, len(d.entries)))]...)
			}
		case 5, 6:
			if len(b) > 0 {
				off = 1 + rng.Intn(len(b))
				lits(rng.Intn(5))
				match(4 + rng.Intn(60))
			}
		case 7:
			// Repeats of 26-29 bytes, alone or after a fused copy2 of 11.
			if len(b) >= off {
				lits(rng.Intn(4))
				match(26 + rng.Intn(15))
			}
		}
	}
	return b[:n]
}

// TestEncodeBlockDict encodes blocks with EncodeBlockDict and decodes them, and checks that the encoder wrote every form.
func TestEncodeBlockDict(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	content := make([]byte, maxDictContent)
	rng.Read(content)
	entries := make([][]byte, 20000)
	for i := range entries {
		entries[i] = make([]byte, 3+rng.Intn(62))
		rng.Read(entries[i])
	}
	dicts := []testDict{
		{},
		{content: content[:1000], repeat: uv(500)},
		{content: content, repeat: uv(100), entries: entries},
		{entries: entries[:300]},
		{content: content[:5000], entries: [][]byte{}},
	}
	used := map[string]int{}
	for _, p := range dicts {
		d := p.parse(t)
		inputs := [][]byte{{'a'}, content[:1000]}
		if len(d.content) > 0 {
			// It starts with a repeat.
			inputs = append(inputs, append(slices.Clone(d.content[len(d.content)-d.repeat:]), "abcdefgh"...))
		}
		for _, n := range []int{10, 100, 1000, 10000, 100000} {
			inputs = append(inputs, dictInput(rng, d, n))
		}
		for _, src := range inputs {
			for _, ent := range []bool{false, true} {
				if ent && !d.phrases {
					if _, err := EncodeBlockDict(d, src, ent); err == nil {
						t.Fatal("entries without a phrase book: no error")
					}
					continue
				}
				blk, u, err := encodeBlockDict(d, src, ent)
				if err != nil {
					t.Fatal(err)
				}
				typ, size, rest, _ := blockHeader(blk)
				nEnt := 0
				for k, v := range u {
					// Only type 5 needs repeats of 26-29 bytes split, though type 3 blocks of a phrase book have them too.
					if k == "repeat of 26-29 bytes as two" && typ != 5 {
						continue
					}
					used[k] += v
					if strings.HasPrefix(k, "entry") {
						nEnt += v
					}
				}
				want := 3
				if nEnt > 0 {
					want = 5
				}
				switch {
				case typ == 0 && !bytes.Equal(blk, stored(src)):
					t.Errorf("type 0 block %x for %d bytes", blk[:min(len(blk), 10)], len(src))
				case typ != 0 && (typ != want || size != len(src) || len(rest) > len(src)):
					t.Errorf("type %d block of %d bytes for %d, %d entries", typ, len(rest), size, nEnt)
				}
				got, err := DecodeBlockDict(d, blk)
				if err != nil || !bytes.Equal(got, src) {
					t.Fatalf("%d bytes, entries %v: %v", len(src), ent, err)
				}
			}
		}
	}
	forms := []string{"copy from the content", "copy into the block", "repeat at the block start", "repeat of 26-29 bytes as two",
		"entry value 26 with 0 literals", "entry value 28 with 0 literals"}
	for n := 1; n <= 4; n++ {
		forms = append(forms, fmt.Sprintf("entry value 25 with %d literals", n), fmt.Sprintf("entry value 27 with %d literals", n))
	}
	for _, f := range forms {
		if used[f] == 0 {
			t.Errorf("never wrote %s", f)
		}
	}

	d := dicts[1].parse(t)
	if b, err := EncodeBlockDict(d, nil, false); err != nil || !bytes.Equal(b, []byte{0}) {
		t.Errorf("empty block %x, %v", b, err)
	}
	if b, err := EncodeBlockDict(d, content[5000:6000], false); err != nil || !bytes.Equal(b, stored(content[5000:6000])) {
		t.Errorf("incompressible block %x, %v", b[:min(len(b), 10)], err)
	}
	if _, err := EncodeBlockDict(nil, []byte("abc"), false); err == nil {
		t.Error("no dictionary: no error")
	}
	if _, err := EncodeBlockDict(&Dict{}, []byte("abcdefgh"), false); err != errNotParsed {
		t.Errorf("zero Dict: %v", err)
	}
	if _, err := EncodeBlockDict(d, make([]byte, maxBlockSize-len(d.content)+1), false); err == nil {
		t.Error("too large: no error")
	}
	if _, err := EncodeBlockDict(d, make([]byte, maxBlockSize-len(d.content)), false); err != nil {
		t.Error("8 MiB with the content:", err)
	}
}

// TestDecodeBlockDictRelabel decodes blocks of type 1 as type 2, and of type 3 as type 0, with an empty content
// and no repeat position, which makes them decode the same.
func TestDecodeBlockDictRelabel(t *testing.T) {
	d := testDict{entries: testEntries(10)}.parse(t)
	data := streamTestData()
	for _, level := range []int{minlz.LevelSuperFastSIMD, minlz.LevelBalancedSIMD, minlz.LevelBalancedSIMD | minlz.LevelSIMDDelta} {
		simd := 0
		for _, n := range []int{4 << 10, 64 << 10, 250 << 10} {
			blk, err := minlz.Encode(nil, data[:n], level)
			if err != nil {
				t.Fatal(err)
			}
			if typ, _, _, _ := blockHeader(blk); typ != 1 {
				continue
			}
			simd++
			got, err := DecodeBlockDict(d, withHeader(blk, 2, n))
			if err != nil || !bytes.Equal(got, data[:n]) {
				t.Errorf("level %d, %d bytes: %v", level, n, err)
			}
		}
		if simd == 0 {
			t.Errorf("level %d: no SIMD block to relabel", level)
		}
	}
	rng := rand.New(rand.NewSource(1))
	for _, n := range []int{100, 10000, 100000} {
		src := dictInput(rng, d, n)
		blk, err := EncodeBlockDict(d, src, false)
		if err != nil {
			t.Fatal(err)
		}
		typ, size, _, _ := blockHeader(blk)
		if typ != 3 {
			t.Fatalf("%d bytes: block of type %d", n, typ)
		}
		got, err := minlz.Decode(nil, withHeader(blk, 0, size))
		if err != nil || !bytes.Equal(got, src) {
			t.Errorf("%d bytes: %v", n, err)
		}
	}
}

// TestDecodeBlockDictTypes01 decodes blocks of types 0 and 1 with and without a dictionary, as without one.
func TestDecodeBlockDictTypes01(t *testing.T) {
	d, _, _ := simdTestDicts(t)
	data := streamTestData()[:64<<10]
	for _, level := range []int{minlz.LevelUncompressed, minlz.LevelFastest, minlz.LevelBalancedSIMD} {
		blk, err := minlz.Encode(nil, data, level)
		if err != nil {
			t.Fatal(err)
		}
		for _, dict := range []*Dict{nil, d} {
			got, err := DecodeBlockDict(dict, blk)
			if err != nil || !bytes.Equal(got, data) {
				t.Errorf("level %d: %v", level, err)
			}
		}
	}
	for _, blk := range [][]byte{{0}, {0, 0, 'a'}} {
		got, err := DecodeBlockDict(d, blk)
		if want, werr := DecodeBlock(blk); err != nil || werr != nil || !bytes.Equal(got, want) {
			t.Errorf("%x: %q, %v", blk, got, err)
		}
	}
	// The empty block is only 00: decoded size 0 needs bytes after it (SPEC.md 1.1).
	if _, err := DecodeBlockDict(d, []byte{0, 0}); err == nil {
		t.Error("00 00 decodes")
	}
	if _, err := DecodeBlock([]byte{0, 0}); err == nil {
		t.Error("00 00 decodes without a dictionary")
	}
	// Stored blocks hold at most 8 MiB, like others (SPEC.md 1.1).
	for _, n := range []int{maxBlockSize, maxBlockSize + 1} {
		blk := stored(make([]byte, n))
		_, err := DecodeBlock(blk)
		_, errDict := DecodeBlockDict(d, blk)
		_, errWalk := WalkBlockDict(d, blk, &DictWalker{})
		for _, err := range []error{err, errDict, errWalk} {
			if (err == nil) != (n == maxBlockSize) {
				t.Errorf("stored block of %d bytes: %v", n, err)
			}
		}
	}
}

// walkOp is an operation that WalkBlockDict reports: literals, a copy (off > 0) or an entry (num >= 0).
type walkOp struct {
	pos, n, off, num int
	repeat           bool
}

// walkCheck walks blk, a block that may use d, and checks that its operations tile its output want in order,
// that each copy copies from its offset, and each entry its entry. It returns the operations.
func walkCheck(t *testing.T, name string, d *Dict, blk, want []byte) []walkOp {
	t.Helper()
	var ops []walkOp
	out, err := WalkBlockDict(d, blk, &DictWalker{
		Literals: func(pos, n int) { ops = append(ops, walkOp{pos: pos, n: n, num: -1}) },
		Copy: func(pos, n, off int, rep bool) {
			ops = append(ops, walkOp{pos: pos, n: n, off: off, num: -1, repeat: rep})
		},
		Entry: func(pos, num int) {
			op := walkOp{pos: pos, num: num}
			if num < len(d.entries) {
				op.n = len(d.entries[num])
			}
			ops = append(ops, op)
		},
	})
	if err != nil || !bytes.Equal(out, want) {
		t.Fatalf("%s: %v", name, err)
	}
	var content []byte
	if typ, _, _, _ := blockHeader(blk); typ >= 2 {
		content = d.content
	}
	all := append(slices.Clone(content), out...)
	pos := 0
	for i, op := range ops {
		p := len(content) + op.pos
		switch {
		case op.pos != pos:
			t.Fatalf("%s: operation %d at %d, want %d", name, i, op.pos, pos)
		case op.off > p:
			t.Fatalf("%s: copy %d at %d with offset %d starts before the content", name, i, op.pos, op.off)
		case op.n > 0 && op.num >= 0 && !bytes.Equal(out[op.pos:op.pos+op.n], d.entries[op.num]):
			t.Fatalf("%s: entry %d at %d", name, op.num, op.pos)
		}
		for j := range op.n {
			if op.off > 0 && all[p+j] != all[p+j-op.off] {
				t.Fatalf("%s: copy %d at %d of %d bytes from offset %d differs at byte %d", name, i, op.pos, op.n, op.off, j)
			}
		}
		pos += op.n
	}
	if pos != len(out) {
		t.Fatalf("%s: operations end at %d of %d", name, pos, len(out))
	}
	return ops
}

// TestWalkBlockDict checks the operations that WalkBlockDict reports of the blocks of the encoders of minlz,
// with and without a dictionary, and of hand-made blocks of types 4 and 5.
func TestWalkBlockDict(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	content := streamTestData()[:16<<10]
	entries := make([][]byte, 300)
	for i := range entries {
		entries[i] = fmt.Appendf(nil, "<entry %d: %x>", i, rng.Intn(1<<20))
	}
	d := testDict{content: content, entries: entries}.parse(t)
	md, err := minlz.ParseDict(testDict{content: content, entries: entries}.bytes())
	if err != nil {
		t.Fatal(err)
	}
	src := dictInput(rng, d, 64<<10)
	var sawEntries, sawContent bool
	for _, level := range []int{
		minlz.LevelUncompressed, minlz.LevelSuperFast, minlz.LevelFastest, minlz.LevelBalanced, minlz.LevelSmallest, minlz.LevelUltra,
		minlz.LevelSuperFastSIMD, minlz.LevelFastestSIMD, minlz.LevelBalancedSIMD, minlz.LevelSmallestSIMD, minlz.LevelUltraSIMD,
	} {
		plain, err := minlz.Encode(nil, src, level)
		if err != nil {
			t.Fatal(err)
		}
		walkCheck(t, fmt.Sprintf("level %d without a dictionary", level), d, plain, src)
		blk, err := md.Encode(nil, src, level)
		if err != nil {
			t.Fatal(err)
		}
		name := fmt.Sprintf("level %d", level)
		typ, _, _, _ := blockHeader(blk)
		for _, op := range walkCheck(t, name, d, blk, src) {
			switch {
			case op.num >= 0 && typ < 4:
				t.Fatalf("%s: entry in a block of type %d", name, typ)
			case op.off > op.pos && typ < 2:
				t.Fatalf("%s: copy from the content in a block of type %d", name, typ)
			}
			sawEntries = sawEntries || op.num >= 0
			sawContent = sawContent || op.off > op.pos
		}
	}
	if !sawEntries || !sawContent {
		t.Errorf("entries %v, copies from the content %v", sawEntries, sawContent)
	}

	// Type 4, which the encoders don't write: the entries of random operations, in order.
	sd, _, _ := simdTestDicts(t)
	for i := range 20 {
		b := newSIMDBuilder(sd)
		ops := randomOps(rng, 1+rng.Intn(300), true)
		b.chunk(byte(i&1), ops...)
		b.pad(4)
		blk, want := b.block(4, "end")
		var nums, got []int
		for _, op := range ops {
			if op.entry {
				nums = append(nums, op.num)
			}
		}
		for _, op := range walkCheck(t, fmt.Sprintf("type 4, %d", i), sd, blk, want) {
			if op.num >= 0 {
				got = append(got, op.num)
			}
		}
		if !slices.Equal(got, nums) {
			t.Fatalf("type 4, %d: entries %v, want %v", i, got, nums)
		}
	}

	// Type 5 with every form of entry operation.
	d5 := testDict{content: []byte("0123456789abcdefghij"), repeat: uv(5), entries: testEntries(300)}.parse(t)
	blk := minLZBlock(5, 108, emitCopy1(nil, 10, 4), entryOp(26, 1, ""), entryOp(25, 2, "a"), entryOp(25, 1, "abcd"),
		entryOp(27, 100, "xy"), entryOp(27, 3, "xyz"), emitRepeat(nil, 10), entryOp(28, 299, ""), entryOp(26, 0, ""),
		entryOp(28, 65535, ""), entryOp(27, 16383, "q"))
	ops := walkCheck(t, "type 5", d5, blk, []byte("abcd<1>a<2>abcd<1>xy<100>xyz"+strings.Repeat("@", 74)+"<299>q"))
	want := []walkOp{
		{pos: 0, n: 4, off: 10, num: -1}, {pos: 4, n: 3, num: 1}, {pos: 7, n: 1, num: -1}, {pos: 8, n: 3, num: 2},
		{pos: 11, n: 4, num: -1}, {pos: 15, n: 3, num: 1}, {pos: 18, n: 2, num: -1}, {pos: 20, n: 5, num: 100},
		{pos: 25, n: 3, num: -1}, {pos: 28, n: 64, num: 3}, {pos: 92, n: 10, off: 10, num: -1, repeat: true},
		{pos: 102, n: 5, num: 299}, {pos: 107, num: 0}, {pos: 107, num: 65535}, {pos: 107, n: 1, num: -1}, {pos: 108, num: 16383},
	}
	if !slices.Equal(ops, want) {
		t.Errorf("type 5:\n%v, want\n%v", ops, want)
	}
}

// TestWalkBlockDictSIMD checks that DictWalker.SIMD gets the records of SIMD blocks with their modes,
// also those that select dictionary tables, and that Entries returns the entries of the phrase book.
func TestWalkBlockDictSIMD(t *testing.T) {
	d, noPhrases, _ := simdTestDicts(t)
	full := fullTables()
	entries := testEntries(300)
	dt := testDict{content: d.content, entries: entries, tables: tablesSection(full)}.parse(t)
	if !slices.EqualFunc(dt.Entries(), entries, bytes.Equal) || noPhrases.Entries() != nil {
		t.Fatal("Entries: not the phrase book")
	}
	rng := rand.New(rand.NewSource(1))
	b := newSIMDBuilder(dt)
	for i := range 4 {
		c := b.chunk(0, randomOps(rng, 20, true)...)
		for _, k := range []int{streamTokens, streamLitLens, streamOffsets, streamEscapes} {
			c.code[k] = coding{mode: 4 + i, lens: full[k][i].lens}
		}
	}
	b.pad(4)
	n := len(b.lits) / 3
	blk, want := b.block(4, "", litBlock{n, coding{mode: 5, lens: full[streamLiterals][0].lens}},
		litBlock{n, coding{mode: 6, lens: full[streamLiterals][1].lens}}, litBlock{len(b.lits) - 2*n, coding{mode: 7, lens: full[streamLiterals][2].lens}})
	// The literal section comes first, then the streams of each chunk in order.
	wantModes := [][2]int{{streamLiterals, 5}, {streamLiterals, 6}, {streamLiterals, 7}}
	for _, c := range b.chunks {
		for k := range c.code {
			wantModes = append(wantModes, [2]int{k, c.code[k].mode})
		}
	}
	var modes [][2]int
	out, err := WalkBlockDict(dt, blk, &DictWalker{SIMD: &SIMDWalker{Entry: func(stream, mode, _, _, _ int) {
		modes = append(modes, [2]int{stream, mode})
	}}})
	if err != nil || !bytes.Equal(out, want) || !slices.Equal(modes, wantModes) {
		t.Fatalf("%v: modes %v, want %v", err, modes, wantModes)
	}
	// Type 1 blocks report their records too.
	plain, err := minlz.Encode(nil, bytes.Repeat(d.content, 30), minlz.LevelBalancedSIMD)
	if err != nil {
		t.Fatal(err)
	}
	var records int
	if _, err := WalkBlockDict(nil, plain, &DictWalker{SIMD: &SIMDWalker{Entry: func(int, int, int, int, int) { records++ }}}); err != nil || records == 0 {
		t.Fatalf("type 1: %v, %d records", err, records)
	}
	// Trailing literals past the decoded size are not reported.
	tail, tailOut := buildSIMD(d, 2, func(b *simdBuilder) { b.chunk(0, sop{lits: "a", off: 100, ml: 4}) })
	size := len(tailOut) - 1
	if _, err := WalkBlockDict(d, withHeader(tail, 2, size), &DictWalker{Literals: func(pos, n int) {
		if pos+n > size {
			t.Errorf("%d literals at %d, past the decoded size %d", n, pos, size)
		}
	}}); err == nil {
		t.Error("trailing literals past the decoded size: no error")
	}
}

// TestDictParts checks the content, repeat position and tables that Dict returns.
func TestDictParts(t *testing.T) {
	content := []byte("the parts of a dictionary")
	full := fullTables()
	d := testDict{content: content, repeat: uv(5), tables: tablesSection(full)}.parse(t)
	if !bytes.Equal(d.Content(), content) || d.RepeatPosition() != 5 {
		t.Fatalf("content %q, repeat position %d", d.Content(), d.RepeatPosition())
	}
	tables := d.Tables()
	for i, k := range tableStreams {
		if len(tables[i]) != len(full[k]) {
			t.Fatalf("%s: %d tables, want %d", simdStreams[k].name, len(tables[i]), len(full[k]))
		}
		for j, c := range full[k] {
			if tables[i][j].Mode != c.mode || tables[i][j].Lens != *c.lens {
				t.Errorf("%s table %d: mode %d, lengths %v; want mode %d, lengths %v", simdStreams[k].name, j, tables[i][j].Mode, tables[i][j].Lens, c.mode, *c.lens)
			}
		}
	}
	// A repeat position at the last byte gives blocks the repeat offset 1, as none does.
	for _, tc := range []struct {
		repeat []byte
		want   int
	}{{nil, -1}, {uv(uint64(len(content) - 1)), len(content) - 1}} {
		d := testDict{content: content, repeat: tc.repeat}.parse(t)
		tables := d.Tables()
		if d.RepeatPosition() != tc.want || d.repeat != 1 || slices.ContainsFunc(tables[:], func(t []DictTable) bool { return t != nil }) {
			t.Errorf("repeat position %d, want %d; repeat offset %d; tables %v", d.RepeatPosition(), tc.want, d.repeat, tables)
		}
	}
}

// fuzzDicts returns the dictionaries of the fuzz tests, and blocks that use them.
func fuzzDicts(t testing.TB) (dicts []*Dict, blocks [][]byte) {
	d, _, empty := simdTestDicts(t)
	dt := testDict{content: d.content, repeat: uv(95), entries: testEntries(300), tables: tablesSection(fullTables())}.parse(t)
	dicts = []*Dict{nil, d, empty, dt}
	rng := rand.New(rand.NewSource(1))
	for _, d := range dicts[1:] {
		for _, ent := range []bool{false, true} {
			blk, err := EncodeBlockDict(d, dictInput(rng, d, 300), ent)
			if err != nil {
				t.Fatal(err)
			}
			blocks = append(blocks, blk)
		}
		for _, typ := range []int{2, 4} {
			blk, _ := buildSIMD(d, typ, func(b *simdBuilder) { b.chunk(1, randomOps(rng, 20, typ == 4)...) })
			blocks = append(blocks, blk)
		}
	}
	return dicts, blocks
}

// FuzzDecodeBlockDict decodes blocks with the fuzz dictionaries. It must not panic, and its output must have the decoded size.
func FuzzDecodeBlockDict(f *testing.F) {
	dicts, blocks := fuzzDicts(f)
	for i, blk := range blocks {
		f.Add(byte(1+i/4), blk)
	}
	f.Fuzz(func(t *testing.T, which byte, blk []byte) {
		d := dicts[int(which)%len(dicts)]
		got, err := DecodeBlockDict(d, blk)
		if err != nil {
			return
		}
		if typ, size, _, ok := blockHeader(blk); ok && typ > 0 && len(got) != size {
			t.Fatalf("type %d: %d bytes, want %d", typ, len(got), size)
		}
	})
}

// FuzzParseDict parses dictionaries, after their ID. It must not panic, and a dictionary it parses must hold to the limits.
func FuzzParseDict(f *testing.F) {
	// A fourth literal table is one above the limit.
	lits4 := fullTables()
	lits4[streamLiterals] = append(lits4[streamLiterals], lits4[streamLiterals][0])
	for _, p := range []testDict{
		{},
		{content: []byte("content"), repeat: uv(3)},
		{content: []byte("content"), entries: testEntries(20), tables: tablesSection(fullTables())},
		{content: []byte("content"), tables: tablesSection(lits4)},
		{entries: [][]byte{}, tables: make([]byte, 5)},
		{comment: []byte{}},
		{comment: []byte("a comment"), content: []byte("content"), repeat: uv(3), entries: testEntries(5)},
	} {
		f.Add(p.bytes()[8:])
	}
	f.Fuzz(func(t *testing.T, body []byte) {
		d, err := ParseDict(withID(body))
		if err != nil {
			return
		}
		switch {
		case len(d.content) > maxDictContent:
			t.Fatalf("content of %d bytes", len(d.content))
		case d.repeat < 1 || d.repeat > max(len(d.content), 1):
			t.Fatalf("repeat %d with a content of %d bytes", d.repeat, len(d.content))
		case len(d.entries) > 65535:
			t.Fatalf("%d entries", len(d.entries))
		case len(d.comment) > maxComment || !utf8.ValidString(d.comment):
			t.Fatalf("comment %q", d.comment)
		}
		for _, e := range d.entries {
			if len(e) > maxEntry {
				t.Fatalf("entry of %d bytes", len(e))
			}
		}
		for _, k := range tableStreams {
			if len(d.tables[k]) > 4 || k == streamLiterals && len(d.tables[k]) > 3 {
				t.Fatalf("%d tables of stream %d", len(d.tables[k]), k)
			}
		}
	})
}
