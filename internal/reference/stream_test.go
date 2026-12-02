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
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math/rand"
	"slices"
	"strings"
	"testing"

	"github.com/minio/minlz"
	"github.com/zeebo/xxh3"
)

// streamTestData returns text followed by random bytes, which are stored uncompressed.
func streamTestData() []byte {
	rng := rand.New(rand.NewSource(1))
	b := make([]byte, 0, 300<<10)
	for len(b) < 200<<10 {
		b = fmt.Appendf(b, "line %d: %x\n", len(b), rng.Intn(1<<12))
	}
	b = b[:200<<10]
	tail := make([]byte, 100<<10)
	rng.Read(tail)
	return append(b, tail...)
}

func TestReadStream(t *testing.T) {
	data := streamTestData()
	var all []byte
	for _, level := range []int{
		minlz.LevelUncompressed, minlz.LevelSuperFast, minlz.LevelFastest, minlz.LevelBalanced, minlz.LevelSmallest, minlz.LevelUltra,
		minlz.LevelSuperFastSIMD, minlz.LevelFastestSIMD, minlz.LevelBalancedSIMD, minlz.LevelSmallestSIMD, minlz.LevelUltraSIMD,
		minlz.LevelSuperFastSIMD | minlz.LevelSIMDDelta, minlz.LevelFastestSIMD | minlz.LevelSIMDDelta,
		minlz.LevelBalancedSIMD | minlz.LevelSIMDDelta,
	} {
		var buf bytes.Buffer
		w := minlz.NewWriter(&buf, minlz.WriterLevel(level), minlz.WriterBlockSize(64<<10),
			minlz.WriterAddIndex(true), minlz.WriterPadding(4096))
		if _, err := w.Write(data); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		if err := ReadStream(bytes.NewReader(buf.Bytes()), nil); err != nil {
			t.Errorf("level %d: %v", level, err)
		}
		all = append(all, buf.Bytes()...)
	}
	if err := ReadStream(bytes.NewReader(all), nil); err != nil {
		t.Errorf("concatenated: %v", err)
	}
}

func TestReadStreamReject(t *testing.T) {
	data := streamTestData()[:64<<10]
	chunk := func(typ byte, payload ...[]byte) []byte {
		p := slices.Concat(payload...)
		return append([]byte{typ, byte(len(p)), byte(len(p) >> 8), byte(len(p) >> 16)}, p...)
	}
	const info, flag = 6, 1 << 6 // 64 KiB blocks
	id := func(info byte) []byte { return chunk(ChunkStreamID, []byte("MinLz"), []byte{info}) }
	eof := chunk(ChunkEOF, binary.AppendUvarint(nil, uint64(len(data))))
	block := func(level int) []byte {
		b, err := minlz.Encode(nil, data, level)
		if err != nil {
			t.Fatal(err)
		}
		return b[1:]
	}
	lz, simd := block(minlz.LevelBalanced), block(minlz.LevelBalancedSIMD)
	maskedCRC := func(b []byte) []byte {
		c := crc32.Checksum(b, crc32.MakeTable(crc32.Castagnoli))
		return binary.LittleEndian.AppendUint32(nil, c>>15|c<<17+0xa282ead8)
	}
	crc := maskedCRC(data)
	emptyCRC := binary.LittleEndian.AppendUint32(nil, 0xa282ead8) // masked CRC of no data
	hash := binary.LittleEndian.AppendUint64(nil, xxh3.Hash(data))
	badHash := slices.Clone(hash)
	badHash[0] ^= 1
	lzStream := slices.Concat(id(info), chunk(ChunkMinLZBlock, crc, lz), eof)
	simdStream := slices.Concat(id(info|flag), chunk(ChunkMinLZSIMD, hash, simd), eof)
	// A stream of a literal "x" and a repeat of n bytes, which take 3 bytes after the size header.
	repeat := func(n byte) []byte {
		out := bytes.Repeat([]byte("x"), 1+int(n))
		block := []byte{byte(len(out)), 0, 'x', (n-1)<<3 | 4}
		return slices.Concat(id(info), chunk(ChunkMinLZBlock, maskedCRC(out), block), chunk(ChunkEOF, []byte{byte(len(out))}))
	}

	for _, tc := range []struct {
		name   string
		stream []byte
		ok     bool
	}{
		{"minlz", lzStream, true},
		{"simd", simdStream, true},
		{"concatenated", slices.Concat(lzStream, simdStream, lzStream), true},
		{"empty stream after a stream", slices.Concat(lzStream, chunk(ChunkEOF, []byte{0})), true},
		{"stream after an empty stream", slices.Concat(chunk(ChunkEOF, []byte{0}), lzStream), true},
		{"two empty streams", slices.Concat(chunk(ChunkEOF, []byte{0}), chunk(ChunkEOF, []byte{0})), true},
		{"decoded size equals compressed size", repeat(2), true},
		{"identifier resets the size", slices.Concat(id(info), chunk(ChunkMinLZBlock, crc, lz), lzStream), true},
		{"bits 4-5 ignored", slices.Concat(id(info|flag|0x30), chunk(ChunkMinLZSIMD, hash, simd), eof), true},
		{"skippable chunks", slices.Concat(id(info), chunk(0x42, []byte{1}), chunk(0x80, []byte{2}),
			chunk(ChunkPadding, []byte{3}), chunk(ChunkMinLZBlock, crc, lz), eof), true},
		{"simd without flag", slices.Concat(id(info), chunk(ChunkMinLZSIMD, hash, simd), eof), false},
		{"flag of previous stream", slices.Concat(simdStream, id(info), chunk(ChunkMinLZSIMD, hash, simd), eof), false},
		{"bad hash", slices.Concat(id(info|flag), chunk(ChunkMinLZSIMD, badHash, simd), eof), false},
		{"simd block in 0x02", slices.Concat(id(info|flag), chunk(ChunkMinLZBlock, crc, simd), eof), false},
		{"minlz block in 0x10", slices.Concat(id(info|flag), chunk(ChunkMinLZSIMD, hash, lz), eof), false},
		{"empty 0x02", slices.Concat(id(info), chunk(ChunkMinLZBlock, emptyCRC), chunk(ChunkEOF)), false},
		{"decoded size below compressed size", repeat(1), false},
		{"size 0 with literals", slices.Concat(id(info), chunk(ChunkMinLZBlock, maskedCRC([]byte("xxx")), []byte{0, 'x', 'x', 'x'}), chunk(ChunkEOF, []byte{3})), false},
		{"bit 7", slices.Concat(id(info|0x80), chunk(ChunkMinLZBlock, crc, lz), eof), false},
		{"block size 14", slices.Concat(id(14), chunk(ChunkMinLZBlock, crc, lz), eof), false},
		{"block above max", slices.Concat(id(5|flag), chunk(ChunkMinLZSIMD, hash, simd), eof), false},
		{"bad EOF size", slices.Concat(id(info), chunk(ChunkMinLZBlock, crc, lz), chunk(ChunkEOF, []byte{1})), false},
		{"size of an empty stream", slices.Concat(lzStream, chunk(ChunkEOF, []byte{1})), false},
		{"data after EOF", slices.Concat(id(info), chunk(ChunkEOF), chunk(ChunkMinLZBlock, crc, lz)), false},
		{"legacy chunk", slices.Concat(id(info), chunk(ChunkLegacyCompressed, crc, lz), chunk(ChunkEOF)), false},
		{"user non-skippable", slices.Concat(id(info), chunk(0xc0), chunk(ChunkMinLZBlock, crc, lz), eof), false},
		{"short index", slices.Concat(lzStream, chunk(ChunkIndex, []byte("s2"))), false},
	} {
		if err := ReadStream(bytes.NewReader(tc.stream), nil); (err == nil) != tc.ok {
			t.Errorf("%s: got error %v, want ok %v", tc.name, err, tc.ok)
		}
	}
}

// mkChunk returns a chunk of type typ with the payload parts.
func mkChunk(typ byte, payload ...[]byte) []byte {
	p := slices.Concat(payload...)
	return append([]byte{typ, byte(len(p)), byte(len(p) >> 8), byte(len(p) >> 16)}, p...)
}

// mkID returns a stream identifier with the stream info byte info and the extension bytes ext (SPEC.md 4.1).
func mkID(info byte, ext ...byte) []byte {
	return mkChunk(ChunkStreamID, []byte("MinLz"), []byte{info}, ext)
}

var (
	// dictID starts a stream with a dictionary, SIMD blocks and blocks of up to 64 KiB.
	dictID = mkID(6|0x40|0x80, 1)
	// plainID starts a stream without a dictionary, with SIMD blocks and blocks of up to 64 KiB.
	plainID = mkID(6 | 0x40)
)

func le32(v uint32) []byte { return binary.LittleEndian.AppendUint32(nil, v) }
func le64(v uint64) []byte { return binary.LittleEndian.AppendUint64(nil, v) }

// embed returns a 0x21 chunk that holds the dictionary d, as stored.
func embed(d []byte) []byte { return mkChunk(ChunkDict, d) }

// byID returns a 0x22 chunk with the ID of d.
func byID(d *Dict) []byte { return mkChunk(ChunkDictID, le64(d.ID())) }

// testBlock is a block of a test stream: the type of the chunk that stores it, the block with its indicator byte,
// and its output. A 0x01 chunk has no block.
type testBlock struct {
	typ      byte
	blk, out []byte
}

// chunk returns the chunk of b: chunk 0x02 has the CRC of the output, 0x03 the CRC of the block after its size,
// and 0x10 the hash of the output (SPEC.md 4.2-4.5B).
func (b testBlock) chunk() []byte {
	switch b.typ {
	case ChunkUncompressed:
		return mkChunk(b.typ, le32(crc32c(b.out)), b.out)
	case ChunkMinLZBlock:
		return mkChunk(b.typ, le32(crc32c(b.out)), b.blk[1:])
	case ChunkMinLZCompCRC:
		_, n := binary.Uvarint(b.blk[1:])
		return mkChunk(b.typ, le32(crc32c(b.blk[1+n:])), b.blk[1:])
	}
	return mkChunk(b.typ, le64(xxh3.Hash(b.out)), b.blk[1:])
}

// in returns b in a chunk of type typ.
func (b testBlock) in(typ byte) testBlock {
	b.typ = typ
	return b
}

// eofOf returns an EOF chunk with the size of the output of the blocks.
func eofOf(bs ...testBlock) []byte {
	n := 0
	for _, b := range bs {
		n += len(b.out)
	}
	return mkChunk(ChunkEOF, uv(uint64(n)))
}

// dictBlock returns a block of type typ, 2-5, that uses d, in a chunk of type ct.
func dictBlock(t testing.TB, rng *rand.Rand, d *Dict, typ int, ct byte) testBlock {
	t.Helper()
	if typ == 2 || typ == 4 {
		blk, out := buildSIMD(d, typ, func(b *simdBuilder) { b.chunk(1, randomOps(rng, 10, typ == 4)...) })
		return testBlock{ct, blk, out}
	}
	src := dictInput(rng, d, 300)
	if typ == 5 {
		// Type 5 needs an entry that the encoder takes.
		i := slices.IndexFunc(d.entries, func(e []byte) bool { return len(e) >= 3 })
		src = append(slices.Clone(d.entries[i]), src...)
	}
	blk, err := EncodeBlockDict(d, src, typ == 5)
	if err != nil {
		t.Fatal(err)
	}
	if got, _, _, _ := blockHeader(blk); got != typ {
		t.Fatalf("block of type %d, want %d", got, typ)
	}
	return testBlock{ct, blk, src}
}

// plainBlocks returns blocks of types 0 and 1, which use no dictionary, in every chunk type that holds them, and a 0x01 chunk.
func plainBlocks(t testing.TB) []testBlock {
	t.Helper()
	src := bytes.Repeat([]byte("A block without a dictionary. "), 10)
	blk, err := EncodeBlock(src)
	if err != nil {
		t.Fatal(err)
	}
	if typ, size, _, _ := blockHeader(blk); typ != 0 || size != len(src) {
		t.Fatalf("block of type %d and size %d", typ, size)
	}
	b := newSIMDBuilder(testDict{}.parse(t))
	b.chunk(0, sop{lits: "SIMD block", off: 4, ml: 30})
	b.pad(4)
	simd, out := b.block(1, "end")
	return []testBlock{
		{ChunkMinLZBlock, blk, src}, {ChunkMinLZCompCRC, blk, src}, {ChunkMinLZSIMD, simd, out},
		{typ: ChunkUncompressed, out: []byte("Stored in chunk 0x01.")},
	}
}

// dictBlocks returns blocks of every type that d allows, in every chunk type that holds them, then the plain blocks.
func dictBlocks(t testing.TB, rng *rand.Rand, d *Dict) []testBlock {
	t.Helper()
	bs := []testBlock{dictBlock(t, rng, d, 3, ChunkMinLZBlock), dictBlock(t, rng, d, 3, ChunkMinLZCompCRC), dictBlock(t, rng, d, 2, ChunkMinLZSIMD)}
	if d.phrases {
		bs = append(bs, dictBlock(t, rng, d, 5, ChunkMinLZBlock), dictBlock(t, rng, d, 5, ChunkMinLZCompCRC), dictBlock(t, rng, d, 4, ChunkMinLZSIMD))
	}
	return append(bs, plainBlocks(t)...)
}

// testStream returns a stream with the identifier id, the dictionary chunk dc if it is not nil, the chunks of the blocks
// and an EOF chunk, and its output.
func testStream(id, dc []byte, bs ...testBlock) (stream, out []byte) {
	stream = slices.Concat(id, dc)
	for _, b := range bs {
		stream = append(stream, b.chunk()...)
		out = append(out, b.out...)
	}
	return append(stream, eofOf(bs...)...), out
}

// testDicts returns the dictionaries A, with a repeat position and a phrase book, B, without a phrase book,
// and C, with a phrase book and an empty content.
func testDicts() [3]testDict {
	return [3]testDict{
		{content: []byte(strings.Repeat("The content of dictionary A. ", 4)), repeat: uv(10), entries: testEntries(300)},
		{content: []byte(strings.Repeat("Dictionary B has other content. ", 4))},
		{entries: testEntries(20)},
	}
}

// TestReadStreamDict reads streams with dictionaries, and every block type they hold, concatenated.
func TestReadStreamDict(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	p := testDicts()
	a, b, c := p[0].parse(t), p[1].parse(t), p[2].parse(t)
	app := []*Dict{b}
	var all, allOut, firstOut []byte
	for _, tc := range []struct {
		name   string
		id, dc []byte
		d      *Dict
	}{
		{"A embedded", dictID, embed(p[0].bytes()), a},
		{"B from the application", dictID, byID(b), b},
		{"B embedded", dictID, embed(p[1].bytes()), b},
		{"A from the list", dictID, byID(a), a},
		{"C embedded, with an empty content", dictID, embed(p[2].bytes()), c},
		{"no dictionary", plainID, nil, nil},
		{"C from the list, bits 4-5 set", mkID(6|0x40|0x30|0x80, 1), byID(c), c},
	} {
		bs := plainBlocks(t)
		if tc.d != nil {
			bs = dictBlocks(t, rng, tc.d)
		}
		s, out := testStream(tc.id, tc.dc, bs...)
		if firstOut == nil {
			firstOut = out
		}
		all, allOut = append(all, s...), append(allOut, out...)
		got, err := DecodeStream(bytes.NewReader(all), app)
		if err != nil || !bytes.Equal(got, allOut) {
			t.Fatalf("up to %s: %v", tc.name, err)
		}
	}
	if err := ReadStreamDicts(bytes.NewReader(all), nil, app); err != nil {
		t.Error(err)
	}
	// Empty streams between them.
	empty := slices.Concat(mkChunk(ChunkEOF), mkChunk(ChunkEOF, []byte{0}))
	if got, err := DecodeStream(bytes.NewReader(slices.Concat(empty, all, empty)), app); err != nil || !bytes.Equal(got, allOut) {
		t.Errorf("with empty streams: %v", err)
	}
	// A repeated identifier without the flag starts a stream without a dictionary.
	b3, p0 := dictBlock(t, rng, a, 3, ChunkMinLZBlock), plainBlocks(t)[0]
	s := slices.Concat(dictID, embed(p[0].bytes()), b3.chunk(), plainID, p0.chunk(), eofOf(p0))
	if got, err := DecodeStream(bytes.NewReader(s), nil); err != nil || !bytes.Equal(got, slices.Concat(b3.out, p0.out)) {
		t.Errorf("repeated identifier: %v", err)
	}
	// Without the application's dictionary, the second stream stops at its 0x22 chunk, after the output of the first.
	got, err := DecodeStream(bytes.NewReader(all), nil)
	var missing DictMissingError
	if !errors.As(err, &missing) || missing.ID != b.ID() || !bytes.Equal(got, firstOut) {
		t.Errorf("without the application's dictionary: %d bytes, %v", len(got), err)
	}
}

// testSearchInfo is a 0x44 chunk.
var testSearchInfo = AppendSearchInfoChunk(nil, SearchConfig{MatchLen: 4, BaseTableSize: 10, TableType: TableTypeNoPrefix})

// TestReadStreamDictErrors checks that ReadStreamDicts rejects each case of SPEC_DICT.md A.3, and the rules of
// SPEC_DICT.md 3 it checks, as errors in the stream, and reads the valid counterparts.
func TestReadStreamDictErrors(t *testing.T) {
	rng := rand.New(rand.NewSource(2))
	p := testDicts()
	a, b := p[0].parse(t), p[1].parse(t)
	ea, app := embed(p[0].bytes()), []*Dict{b}
	b3, b5 := dictBlock(t, rng, a, 3, ChunkMinLZBlock), dictBlock(t, rng, a, 5, ChunkMinLZCompCRC)
	b2, b4 := dictBlock(t, rng, a, 2, ChunkMinLZSIMD), dictBlock(t, rng, a, 4, ChunkMinLZSIMD)
	bb := dictBlock(t, rng, b, 3, ChunkMinLZBlock)
	plain := plainBlocks(t)
	p0, p1 := plain[0], plain[2]
	// withA returns a stream that starts with the identifier and the dictionary chunk of A, then has the chunks.
	withA := func(chunks ...[]byte) []byte { return slices.Concat(dictID, ea, slices.Concat(chunks...)) }
	badID := p[0].bytes()
	badID[len(badID)-1] ^= 1
	tests := []struct {
		name   string
		stream []byte
		err    string
	}{
		// The dictionary chunk directly follows an identifier with the dictionary flag, and appears nowhere else (3.2).
		{"block after the flag", slices.Concat(dictID, b3.chunk()), "directly after an identifier with the dictionary flag"},
		{"padding after the flag", slices.Concat(dictID, mkChunk(ChunkPadding, []byte{0}), ea), "directly after an identifier"},
		{"0x44 after the flag", slices.Concat(dictID, testSearchInfo, ea), "directly after an identifier"},
		{"user chunk after the flag", slices.Concat(dictID, mkChunk(0x80), ea), "directly after an identifier"},
		{"EOF after the flag", slices.Concat(dictID, mkChunk(ChunkEOF)), "directly after an identifier"},
		{"identifier after the flag", slices.Concat(dictID, dictID, ea), "directly after an identifier"},
		{"end after the flag", dictID, "stream ends after an identifier with the dictionary flag"},
		{"0x21 without the flag", slices.Concat(plainID, ea), "not directly after"},
		{"0x22 without the flag", slices.Concat(plainID, byID(b)), "not directly after"},
		{"two dictionary chunks", withA(ea), "not directly after"},
		{"0x22 after 0x21", withA(byID(b)), "not directly after"},
		{"dictionary chunk after a block", withA(b3.chunk(), ea), "not directly after"},
		{"dictionary chunk after 0x44", withA(testSearchInfo, byID(b)), "not directly after"},
		{"dictionary chunk after EOF", withA(eofOf(), ea), "outside a stream"},
		{"dictionary chunk first", slices.Concat(ea, dictID), "outside a stream"},
		// Dictionary chunks (A.1, A.3).
		{"0x21 with a wrong ID", slices.Concat(dictID, embed(badID)), "is not the hash"},
		{"0x21 with a reserved flag", slices.Concat(dictID, embed(withID([]byte{8, 0}))), "reserved flags"},
		{"0x21 of only an ID", slices.Concat(dictID, embed(le64(xxh3.Hash(nil)))), "ends before its content block"},
		{"empty 0x21", slices.Concat(dictID, embed(nil)), "ends before its content block"},
		{"0x22 of 7 bytes", slices.Concat(dictID, mkChunk(ChunkDictID, make([]byte, 7))), "of 7 bytes, want 8"},
		{"0x22 of 9 bytes", slices.Concat(dictID, mkChunk(ChunkDictID, make([]byte, 9))), "of 9 bytes, want 8"},
		{"empty 0x22", slices.Concat(dictID, mkChunk(ChunkDictID)), "of 0 bytes, want 8"},
		// Block types (3.3).
		{"type 3 without a dictionary", slices.Concat(plainID, b3.chunk()), "type 3 in a stream without a dictionary"},
		{"type 5 without a dictionary", slices.Concat(plainID, b5.chunk()), "type 5 in a stream without a dictionary"},
		{"type 2 without a dictionary", slices.Concat(plainID, b2.chunk()), "type 2 in a stream without a dictionary"},
		{"type 4 without a dictionary", slices.Concat(plainID, b4.chunk()), "type 4 in a stream without a dictionary"},
		{"type 2 in 0x02", withA(b2.in(ChunkMinLZBlock).chunk()), "block of type 2 in chunk type 0x2"},
		{"type 4 in 0x03", withA(b4.in(ChunkMinLZCompCRC).chunk()), "block of type 4 in chunk type 0x3"},
		{"type 3 in 0x10", withA(b3.in(ChunkMinLZSIMD).chunk()), "block of type 3 in chunk type 0x10"},
		{"type 5 in 0x10", withA(b5.in(ChunkMinLZSIMD).chunk()), "block of type 5 in chunk type 0x10"},
		{"type 1 in 0x02", withA(p1.in(ChunkMinLZBlock).chunk()), "block of type 1 in chunk type 0x2"},
		{"type 0 in 0x10", withA(p0.in(ChunkMinLZSIMD).chunk()), "block of type 0 in chunk type 0x10"},
		{"type 6 in 0x02", withA(testBlock{ChunkMinLZBlock, withHeader(b3.blk, 6, len(b3.out)), b3.out}.chunk()), "block of type 6"},
		{"type 2 without the SIMD flag", slices.Concat(mkID(6|0x80, 1), ea, b2.chunk()), "without the SIMD flag"},
		{"type 5 with a dictionary without a phrase book", slices.Concat(dictID, embed(p[1].bytes()), b5.chunk()), "no phrase book"},
		{"type 4 with a dictionary without a phrase book", slices.Concat(dictID, byID(b), b4.chunk()), "no phrase book"},
		{"block of another dictionary", withA(bb.chunk()), "CRC mismatch"},
		// The dictionary applies up to the EOF chunk (3.2).
		{"block after EOF", withA(eofOf(), b3.chunk()), "outside a stream"},
		{"dictionary of the stream before", withA(eofOf(), plainID, b3.chunk()), "type 3 in a stream without a dictionary"},
		{"dictionary before a repeated identifier", withA(plainID, b3.chunk()), "type 3 in a stream without a dictionary"},
		// Checksums and the EOF size don't count the content (3.2, 3.3).
		{"0x02 CRC with the content", withA(mkChunk(ChunkMinLZBlock, le32(crc32c(slices.Concat(a.content, b3.out))), b3.blk[1:])), "CRC mismatch"},
		{"0x03 CRC of the output", withA(mkChunk(ChunkMinLZCompCRC, le32(crc32c(b5.out)), b5.blk[1:])), "CRC mismatch"},
		{"0x10 hash with the content", withA(mkChunk(ChunkMinLZSIMD, le64(xxh3.Hash(slices.Concat(a.content, b2.out))), b2.blk[1:])), "hash mismatch"},
		{"EOF size with the content", withA(b3.chunk(), mkChunk(ChunkEOF, uv(uint64(len(a.content)+len(b3.out))))), "stream size mismatch"},
	}
	for _, tc := range tests {
		err := ReadStreamDicts(bytes.NewReader(tc.stream), nil, app)
		if err == nil || !strings.Contains(err.Error(), tc.err) {
			t.Errorf("%s: %v, want %q", tc.name, err, tc.err)
		}
		if errors.As(err, new(DictMissingError)) {
			t.Errorf("%s: reported as a missing dictionary", tc.name)
		}
	}
	// The valid counterparts of some cases.
	for i, s := range [][]byte{
		withA(b3.chunk(), b5.chunk(), b2.chunk(), b4.chunk(), p0.chunk(), p1.chunk(), eofOf(b3, b5, b2, b4, p0, p1)),
		withA(testSearchInfo, mkChunk(ChunkPadding, []byte{0}), mkChunk(0x80), b3.chunk(), eofOf(b3)),
		withA(eofOf(), dictID, byID(a), b3.chunk(), eofOf(b3)),
		withA(eofOf(), plainID, p0.chunk(), eofOf(p0)),
		withA(b3.chunk(), plainID, p0.chunk(), eofOf(p0)),
		slices.Concat(mkID(6|0x80, 1), ea, b3.chunk(), b5.chunk(), eofOf(b3, b5)),
		slices.Concat(dictID, byID(b), bb.chunk(), eofOf(bb)),
		slices.Concat(dictID, embed(p[1].bytes()), bb.chunk(), p0.chunk(), eofOf(bb, p0)),
	} {
		if err := ReadStreamDicts(bytes.NewReader(s), nil, app); err != nil {
			t.Errorf("valid stream %d: %v", i, err)
		}
	}
}

// TestReadStreamIdentifier checks the extension bytes of stream identifiers (SPEC.md 4.1.2, SPEC_DICT.md 3.1).
func TestReadStreamIdentifier(t *testing.T) {
	p := testDicts()
	rest := slices.Concat(embed(p[1].bytes()), mkChunk(ChunkEOF, []byte{0}))
	for _, tc := range []struct {
		name string
		id   []byte
		err  string
	}{
		{"dictionary flag", mkID(6|0x80, 1), ""},
		{"dictionary flag and bits 4-5", mkID(6|0x30|0x80, 1), ""},
		{"dictionary flag and block size indicator 13", mkID(13|0x40|0x80, 1), ""},
		{"bit 7 without an extension byte", mkID(6 | 0x80), "ends before extension byte 1"},
		{"extension byte without bit 7", mkID(6, 1), "with 0 extension bytes"},
		{"extension byte 2 without bit 7", mkID(6|0x80, 1, 1), "with 1 extension bytes"},
		{"bit 7 of extension byte 1 without extension byte 2", mkID(6|0x80, 0x81), "ends before extension byte 2"},
		{"extension byte without flags", mkID(6|0x80, 0), "sets no flag"},
		{"last extension byte without flags", mkID(6|0x80, 0x81, 0x80, 0), "sets no flag"},
		{"reserved flag 1", mkID(6|0x80, 2|1), "reserved flags 0x2 in extension byte 1"},
		{"reserved flag 6", mkID(6|0x80, 0x40|1), "reserved flags 0x40 in extension byte 1"},
		{"flag in extension byte 2", mkID(6|0x80, 0x81, 1), "reserved flags 0x1 in extension byte 2"},
		{"block size indicator 14", mkID(14|0x80, 1), "invalid max block size indicator"},
	} {
		err := ReadStream(bytes.NewReader(slices.Concat(tc.id, rest)), nil)
		if tc.err == "" && err != nil || tc.err != "" && (err == nil || !strings.Contains(err.Error(), tc.err)) {
			t.Errorf("%s: %v, want %q", tc.name, err, tc.err)
		}
	}
}

// TestReadStreamDictList checks the list of 8 dictionaries that 0x21 chunks embed, carried across streams (SPEC_DICT.md 3.2).
func TestReadStreamDictList(t *testing.T) {
	rng := rand.New(rand.NewSource(3))
	var ds []*Dict
	var raw [][]byte
	for i := range 10 {
		p := testDict{content: fmt.Appendf(nil, "The content of dictionary %d: %s", i, strings.Repeat(string(rune('a'+i)), 40))}
		ds, raw = append(ds, p.parse(t)), append(raw, p.bytes())
	}
	// stream returns a stream with the dictionary chunk dc and a block that uses dictionary i.
	stream := func(dc []byte, i int) []byte {
		s, _ := testStream(dictID, dc, dictBlock(t, rng, ds[i], 3, ChunkMinLZBlock))
		return s
	}
	emb := func(i int) []byte { return stream(embed(raw[i]), i) }
	ref := func(i int) []byte { return stream(byID(ds[i]), i) }
	embedAll := func(n int) []byte {
		var b []byte
		for i := range n {
			b = append(b, emb(i)...)
		}
		return b
	}
	for _, tc := range []struct {
		name    string
		stream  []byte
		app     []*Dict
		missing int // the dictionary reported missing, or -1
	}{
		{"8 dictionaries", slices.Concat(embedAll(8), ref(0), ref(7), ref(3)), nil, -1},
		{"the ninth drops the last", slices.Concat(embedAll(9), ref(1), ref(0)), nil, 0},
		{"the application has the dropped one", slices.Concat(embedAll(9), ref(0)), ds[:1], -1},
		{"0x22 moves first", slices.Concat(embedAll(8), ref(0), emb(8), ref(0), ref(1)), nil, 1},
		{"0x21 moves first", slices.Concat(embedAll(8), emb(0), emb(8), ref(0), ref(1)), nil, 1},
		{"0x21 of the first", slices.Concat(embedAll(8), emb(7), emb(8), ref(7), ref(0)), nil, 0},
		{"application dictionaries stay out of the list", slices.Concat(embedAll(8), ref(9), ref(0)), ds[9:], -1},
		{"the list starts empty", ref(0), nil, 0},
		{"the list starts empty, the application has it", ref(0), ds[:1], -1},
	} {
		err := ReadStreamDicts(bytes.NewReader(tc.stream), nil, tc.app)
		var missing DictMissingError
		switch {
		case tc.missing < 0 && err != nil:
			t.Errorf("%s: %v", tc.name, err)
		case tc.missing >= 0 && (!errors.As(err, &missing) || missing.ID != ds[tc.missing].ID()):
			t.Errorf("%s: %v, want dictionary %d missing", tc.name, err, tc.missing)
		}
	}
}

// TestReadStreamDictSizes checks that the content plus the decoded size of a block of type 2-5 must not exceed
// the maximum block size, which alone bounds blocks of types 0 and 1 and 0x01 chunks (SPEC_DICT.md 3.3).
func TestReadStreamDictSizes(t *testing.T) {
	const m, n = 1 << 10, 321
	id := mkID(0x40|0x80, 1) // 1 KiB blocks
	content := func(size int) testDict {
		return testDict{content: bytes.Repeat([]byte("0123456789"), 103)[:size], entries: testEntries(10)}
	}
	// blocks returns blocks of types 2-5 of n bytes that use d, in every chunk type that holds them.
	blocks := func(d *Dict) []testBlock {
		out := bytes.Repeat(d.content[len(d.content)-1:], n)
		var bs []testBlock
		for _, typ := range []int{3, 5} {
			blk := minLZBlock(typ, n, emitRepeat(nil, n))
			bs = append(bs, testBlock{ChunkMinLZBlock, blk, out}, testBlock{ChunkMinLZCompCRC, blk, out})
		}
		for _, typ := range []int{2, 4} {
			b := newSIMDBuilder(d)
			b.pad(n / 32)
			blk, want := b.block(typ, "x")
			bs = append(bs, testBlock{ChunkMinLZSIMD, blk, want})
		}
		return bs
	}
	for _, size := range []int{m - n, m - n + 1} {
		p := content(size)
		for _, blk := range blocks(p.parse(t)) {
			s, out := testStream(id, embed(p.bytes()), blk)
			got, err := DecodeStream(bytes.NewReader(s), nil)
			switch {
			case len(out) != n:
				t.Fatalf("test block of %d bytes", len(out))
			case size+n <= m && (err != nil || !bytes.Equal(got, out)):
				t.Errorf("content of %d bytes, chunk type %#x: %v", size, blk.typ, err)
			case size+n > m && (err == nil || !strings.Contains(err.Error(), "above the maximum block size")):
				t.Errorf("content of %d bytes, chunk type %#x: %v", size, blk.typ, err)
			}
		}
	}
	// A content as large as the maximum block size leaves no room for blocks of types 2-5,
	// but blocks of types 0 and 1 and 0x01 chunks of up to the maximum block size can follow it.
	full := content(m)
	d := full.parse(t)
	fill := bytes.Repeat([]byte("z"), m)
	blk0, err := EncodeBlock(fill)
	if err != nil {
		t.Fatal(err)
	}
	plain := plainBlocks(t)
	for i, bs := range [][]testBlock{
		{{ChunkMinLZBlock, blk0, fill}, {ChunkMinLZCompCRC, blk0, fill}, plain[2], {typ: ChunkUncompressed, out: fill}},
		{{ChunkMinLZBlock, minLZBlock(3, 1, emitRepeat(nil, 1)), d.content[m-1:]}},
		{{typ: ChunkUncompressed, out: append(fill, 'z')}},
		{{ChunkMinLZBlock, slices.Concat([]byte{0}, uv(m+1), blk0[3:]), append(fill, 'z')}},
	} {
		s, out := testStream(id, embed(full.bytes()), bs...)
		got, err := DecodeStream(bytes.NewReader(s), nil)
		if i == 0 && (err != nil || !bytes.Equal(got, out)) || i > 0 && err == nil {
			t.Errorf("content of %d bytes, case %d: %v", m, i, err)
		}
	}
}

// indexEntry is an entry of a test index: its compressed and uncompressed offsets, and its dictionary number.
type indexEntry struct {
	c, u, dict int64
}

// indexChunk returns an index chunk of type typ with the entries and, for chunk type 0x41, the data dicts
// that follows the compressed offsets (SPEC.md 4.12, SPEC_DICT.md 3.4).
func indexChunk(typ byte, entries []indexEntry, dicts []byte) []byte {
	trailer := IndexTrailer
	if typ == ChunkIndexDict {
		trailer = IndexDictTrailer
	}
	b := indexData(typ, entries, dicts)
	b = binary.LittleEndian.AppendUint32(b, uint32(4+len(b)+4+len(trailer)))
	return mkChunk(typ, b, []byte(trailer))
}

// indexData returns the data of indexChunk up to the block size.
func indexData(typ byte, entries []indexEntry, dicts []byte) []byte {
	header := IndexHeader
	if typ == ChunkIndexDict {
		header = IndexDictHeader
	}
	b := []byte(header)
	b = binary.AppendVarint(b, 1<<30) // the uncompressed size
	b = binary.AppendVarint(b, -1)    // the compressed size is unknown
	b = binary.AppendVarint(b, 0)     // the estimated block size
	b = binary.AppendVarint(b, int64(len(entries)))
	b = append(b, 1) // uncompressed offsets follow, each the difference to the one before
	var prev indexEntry
	for _, e := range entries {
		b = binary.AppendVarint(b, e.u-prev.u)
		prev = e
	}
	// Compressed offsets are differences to a prediction of the next, which starts at half the estimated block size
	// and moves by half of each difference.
	var predict int64
	for i, e := range entries {
		v := e.c
		if i > 0 {
			v = e.c - entries[i-1].c - predict
			predict += v / 2
		}
		b = binary.AppendVarint(b, v)
	}
	if typ == ChunkIndexDict {
		b = append(b, dicts...)
	}
	return b
}

// indexDicts returns the data that a 0x41 index adds: the dictionaries dicts, then the dictionary numbers of the entries.
func indexDicts(dicts []IndexDict, entries []indexEntry) []byte {
	b := binary.AppendVarint(nil, int64(len(dicts)))
	for _, d := range dicts {
		b = binary.AppendVarint(binary.LittleEndian.AppendUint64(b, d.ID), d.Position)
	}
	for _, e := range entries {
		b = binary.AppendVarint(b, e.dict)
	}
	return b
}

// TestLoadIndexDict parses 0x41 indexes, and checks that it rejects each case of SPEC_DICT.md A.3.
func TestLoadIndexDict(t *testing.T) {
	entries := []indexEntry{{c: 11, u: 0, dict: 1}, {c: 500, u: 1000, dict: 0}, {c: 900, u: 3000, dict: 2}, {c: 1500, u: 4000, dict: 2}}
	dicts := []IndexDict{{ID: 0x0123456789abcdef, Position: 11}, {ID: 1<<64 - 1, Position: 0}}
	idx, err := LoadIndex(indexChunk(ChunkIndexDict, entries, indexDicts(dicts, entries)))
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(idx.Dicts, dicts) || len(idx.Blocks) != len(entries) {
		t.Fatalf("dictionaries %v, %d entries", idx.Dicts, len(idx.Blocks))
	}
	for i, e := range entries {
		if b := idx.Blocks[i]; b.CompressedOffset != e.c || b.UncompressedOffset != e.u || b.Dict != int(e.dict) {
			t.Errorf("entry %d: %+v, want %+v", i, b, e)
		}
	}
	// Indexes in streams are parsed.
	s := slices.Concat(plainID, mkChunk(ChunkEOF), indexChunk(ChunkIndexDict, entries, indexDicts(dicts, entries)))
	if err := ReadStream(bytes.NewReader(s), nil); err != nil {
		t.Error(err)
	}

	// valid returns the 0x41 index of the entries with the data dicts after the compressed offsets.
	valid := func(entries []indexEntry, dicts []byte) []byte { return indexChunk(ChunkIndexDict, entries, dicts) }
	// one returns the dictionary data of one entry with dictionary number num, and one dictionary at position pos.
	one := func(num, pos int64) []byte {
		return indexDicts([]IndexDict{{ID: 7, Position: pos}}, []indexEntry{{dict: num}})
	}
	e1 := []indexEntry{{c: 11}}
	// cut returns the 0x41 index of e1 with the data dicts, which ends there.
	cut := func(dicts []byte) []byte { return mkChunk(ChunkIndexDict, indexData(ChunkIndexDict, e1, dicts)) }
	manyDicts := func(n int64) []byte {
		b := binary.AppendVarint(nil, n)
		for range n {
			b = append(binary.LittleEndian.AppendUint64(b, 9), 0)
		}
		return binary.AppendVarint(b, n)
	}
	for _, tc := range []struct {
		name  string
		chunk []byte
		err   string
	}{
		{"no dictionaries", valid(e1, indexDicts(nil, e1)), ""},
		{"no entries", valid(nil, indexDicts(dicts, nil)), ""},
		{"65535 dictionaries", valid(e1, manyDicts(65535)), ""},
		{"0x40", indexChunk(ChunkIndex, entries, nil), ""},
		{"0x41 with the header of 0x40", append([]byte{ChunkIndexDict}, indexChunk(ChunkIndex, entries, nil)[1:]...), "invalid index header"},
		{"0x40 with the header of 0x41", append([]byte{ChunkIndex}, valid(e1, one(1, 0))[1:]...), "invalid index header"},
		{"0x41 with the trailer of 0x40", append(valid(e1, one(1, 0))[:len(valid(e1, one(1, 0)))-6], IndexTrailer...), "invalid index trailer"},
		{"65536 dictionaries", valid(e1, manyDicts(65536)), "invalid number of dictionaries: 65536"},
		{"-1 dictionaries", valid(e1, binary.AppendVarint(nil, -1)), "invalid number of dictionaries: -1"},
		{"no number of dictionaries", cut(nil), "unable to read the number of dictionaries"},
		{"number of dictionaries above 64 bits", valid(e1, append(bytes.Repeat([]byte{0xff}, 9), 2)), "unable to read the number of dictionaries"},
		{"negative position", valid(e1, one(1, -1)), "negative position -1"},
		{"negative dictionary number", valid(e1, one(-1, 0)), "negative dictionary number -1"},
		{"dictionary number above the dictionaries", valid(e1, one(2, 0)), "dictionary number 2 of entry 0 above the 1 dictionaries"},
		{"dictionary number without dictionaries", valid(e1, indexDicts(nil, []indexEntry{{dict: 1}})), "above the 0 dictionaries"},
		{"ID cut short", cut(slices.Concat(binary.AppendVarint(nil, 1), []byte{1, 2, 3})), "unexpected EOF"},
		{"position missing", cut(slices.Concat(binary.AppendVarint(nil, 1), le64(7))), "unable to read the position"},
		{"dictionary number missing", cut(indexDicts([]IndexDict{{ID: 7}}, nil)), "unable to read the dictionary number"},
		{"trailer missing", cut(one(1, 0)), "unexpected EOF"},
	} {
		_, err := LoadIndex(tc.chunk)
		if tc.err == "" && err != nil || tc.err != "" && (err == nil || !strings.Contains(err.Error(), tc.err)) {
			t.Errorf("%s: %v, want %q", tc.name, err, tc.err)
		}
	}
	// ReadStream rejects an invalid 0x41 index.
	s = slices.Concat(plainID, mkChunk(ChunkEOF), valid(e1, one(2, 0)))
	if err := ReadStream(bytes.NewReader(s), nil); err == nil || !strings.Contains(err.Error(), "unable to parse index") {
		t.Errorf("stream with an invalid 0x41 index: %v", err)
	}
}

// fileBuilder builds a file of streams, and its output.
type fileBuilder struct {
	b, out []byte
	size   int // of the output of the stream
}

// add adds the chunks, and returns the offset of the first.
func (f *fileBuilder) add(chunks ...[]byte) int64 {
	off := int64(len(f.b))
	f.b = append(f.b, slices.Concat(chunks...)...)
	return off
}

// stream starts a stream with the identifier id and the dictionary chunk dc, if not nil,
// and returns the offset of the dictionary chunk.
func (f *fileBuilder) stream(id, dc []byte) int64 {
	f.add(id)
	f.size = 0
	return f.add(dc)
}

// block adds the chunk of b, and returns the offsets of the chunk and of its output.
func (f *fileBuilder) block(b testBlock) (c, u int64) {
	c, u = f.add(b.chunk()), int64(len(f.out))
	f.out = append(f.out, b.out...)
	f.size += len(b.out)
	return c, u
}

// eof ends the stream with an EOF chunk.
func (f *fileBuilder) eof() {
	f.add(mkChunk(ChunkEOF, uv(uint64(f.size))))
}

// entryTestFile returns a file of six streams with the dictionaries d, A, B and C of testDicts, which the entries
// of an index number 1, 2 and 3, the offsets of the 0x21 chunks of A and C and of the 0x22 chunk of stream 2,
// and the entries:
//
//	stream 1: 0x21 A, entries 0 and 1 at its first block and at its first block of type 0
//	stream 2: 0x22 B, entry 2
//	stream 3: 0x22 A, entry 3
//	stream 4: 0x21 C, entry 4
//	stream 5: 0x22 C, entry 5
//	stream 6: no dictionary, entry 6
func entryTestFile(t testing.TB) (f *fileBuilder, d [3]*Dict, posA, posC, posRefB int64, entries []indexEntry) {
	rng := rand.New(rand.NewSource(4))
	p := testDicts()
	for i := range p {
		d[i] = p[i].parse(t)
	}
	f = &fileBuilder{}
	// blocks adds the blocks of dictionary n, 0 for none, with entries at the blocks with the indexes at, and an EOF chunk.
	blocks := func(n int, at ...int) {
		bs := plainBlocks(t)
		if n > 0 {
			bs = dictBlocks(t, rng, d[n-1])
		}
		for i, b := range bs {
			c, u := f.block(b)
			if slices.Contains(at, i) {
				entries = append(entries, indexEntry{c, u, int64(n)})
			}
		}
		f.eof()
	}
	posA = f.stream(dictID, embed(p[0].bytes()))
	blocks(1, 0, 6)
	posRefB = f.stream(dictID, byID(d[1]))
	blocks(2, 1)
	f.stream(dictID, byID(d[0]))
	blocks(1, 2)
	posC = f.stream(dictID, embed(p[2].bytes()))
	blocks(3, 0)
	f.stream(dictID, byID(d[2]))
	blocks(3, 3)
	f.stream(plainID, nil)
	blocks(0, 1)
	return f, d, posA, posC, posRefB, entries
}

// TestDecodeEntry decodes a file from the entries of its index, with the dictionary resolution of SPEC_DICT.md 3.4.
func TestDecodeEntry(t *testing.T) {
	f, d, posA, posC, posRefB, entries := entryTestFile(t)
	if typ, _, _, _ := blockHeader(plainBlocks(t)[0].blk); typ != 0 || f.b[entries[1].c] != ChunkMinLZBlock {
		t.Fatal("entry 1 is not at a block of type 0")
	}
	a, b, c := d[0], d[1], d[2]
	names := map[string]*Dict{"A": a, "B": b, "C": c}
	// check decodes the file from each entry of an index of type typ with the dictionaries dicts, with the application's
	// dictionaries app. want holds the result of each entry: "" for the output from the entry to the end of the file,
	// "missing X" for dictionary X missing, or else an error. A decoder that stops has the output up to there.
	check := func(name string, typ byte, dicts []IndexDict, app []*Dict, want ...string) {
		t.Helper()
		file := slices.Concat(f.b, indexChunk(typ, entries, indexDicts(dicts, entries)))
		idx, err := LoadIndex(file[len(f.b):])
		if err != nil {
			t.Fatal(err)
		}
		if typ == ChunkIndexDict {
			if err := ReadStreamDicts(bytes.NewReader(file), nil, []*Dict{b}); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
		}
		for n, e := range entries {
			got, err := idx.DecodeEntry(file, n, app)
			var missing DictMissingError
			w, rest := want[n], f.out[e.u:]
			switch {
			case w == "":
				if err != nil || !bytes.Equal(got, rest) {
					t.Errorf("%s, entry %d: %d bytes, %v", name, n, len(got), err)
				}
			case strings.HasPrefix(w, "missing "):
				if !errors.As(err, &missing) || missing.ID != names[w[8:]].ID() || !bytes.HasPrefix(rest, got) {
					t.Errorf("%s, entry %d: %v, want %s", name, n, err, w)
				}
			case err == nil || !strings.Contains(err.Error(), w) || errors.As(err, &missing) || !bytes.HasPrefix(rest, got):
				t.Errorf("%s, entry %d: %v, want %q", name, n, err, w)
			}
		}
	}
	all := []IndexDict{{a.ID(), posA}, {b.ID(), 0}, {c.ID(), posC}}
	check("A and C at their positions", ChunkIndexDict, all, []*Dict{b}, "", "", "", "", "", "", "")
	// After the entry, 0x22 chunks resolve to the 0x21 chunks read since, then to positions, then to the application.
	noC := []IndexDict{{a.ID(), posA}, {b.ID(), 0}, {c.ID(), 0}}
	check("C without a position", ChunkIndexDict, noC, []*Dict{b}, "", "", "", "", "missing C", "missing C", "")
	check("C from the application", ChunkIndexDict, noC, []*Dict{b, c}, "", "", "", "", "", "", "")
	noA := []IndexDict{{a.ID(), 0}, {b.ID(), 0}, {c.ID(), posC}}
	check("A without a position", ChunkIndexDict, noA, []*Dict{b}, "missing A", "missing A", "missing A", "missing A", "", "", "")
	check("B missing", ChunkIndexDict, all, nil, "missing B", "missing B", "missing B", "", "", "", "")
	// A position must hold a 0x21 chunk of the dictionary (A.3).
	check("position of a block", ChunkIndexDict, []IndexDict{{a.ID(), entries[0].c}, {b.ID(), 0}, {c.ID(), posC}}, []*Dict{a, b},
		"not a dictionary chunk", "not a dictionary chunk", "not a dictionary chunk", "not a dictionary chunk", "", "", "")
	check("position of another dictionary", ChunkIndexDict, []IndexDict{{a.ID(), posC}, {b.ID(), 0}, {c.ID(), posC}}, []*Dict{a, b},
		"holds dictionary", "holds dictionary", "holds dictionary", "holds dictionary", "", "", "")
	check("position past the end", ChunkIndexDict, []IndexDict{{a.ID(), 1 << 40}, {b.ID(), 0}, {c.ID(), posC}}, []*Dict{a, b},
		"no chunk at offset", "no chunk at offset", "no chunk at offset", "no chunk at offset", "", "", "")
	// From an entry of a 0x40 index, there is no dictionary until the next identifier.
	const noDict = "in a stream without a dictionary"
	check("0x40", ChunkIndex, nil, []*Dict{a, b, c}, noDict, "", noDict, noDict, noDict, noDict, "")

	// An entry at a dictionary chunk.
	at := []indexEntry{{posRefB, 0, 2}}
	file := slices.Concat(f.b, indexChunk(ChunkIndexDict, at, indexDicts(all, at)))
	idx, err := LoadIndex(file[len(f.b):])
	if err != nil {
		t.Fatal(err)
	}
	if _, err := idx.DecodeEntry(file, 0, []*Dict{b}); err == nil || !strings.Contains(err.Error(), "not directly after an identifier") {
		t.Errorf("entry at a dictionary chunk: %v", err)
	}
}

// FuzzDecodeStream reads streams from their start, from the entries of their indexes, and through sidecars.
// It must not panic.
func FuzzDecodeStream(f *testing.F) {
	file, d, posA, posC, _, entries := entryTestFile(f)
	dicts := []IndexDict{{d[0].ID(), posA}, {d[1].ID(), 0}, {d[2].ID(), posC}}
	f.Add(slices.Concat(file.b, indexChunk(ChunkIndexDict, entries, indexDicts(dicts, entries))), []byte{})
	main, side, _, app := sidecarTestFiles(f)
	f.Add(main, side)
	p := testDicts()
	s, _ := testStream(dictID, embed(p[2].bytes()), dictBlocks(f, rand.New(rand.NewSource(1)), d[2])[:3]...)
	f.Add(slices.Concat(s, mkChunk(ChunkEOF)), []byte{})
	f.Fuzz(func(t *testing.T, main, side []byte) {
		_, _ = DecodeStream(bytes.NewReader(main), app)
		// Decode from up to 2 entries of each of the first 2 indexes of main.
		indexes := 0
		for b := main; len(b) >= 4 && indexes < 2; {
			n := 4 + (int(b[1]) | int(b[2])<<8 | int(b[3])<<16)
			if n > len(b) {
				break
			}
			if idx, err := LoadIndex(b[:n]); err == nil {
				indexes++
				for e := range min(2, len(idx.Blocks)) {
					_, _ = idx.DecodeEntry(main, e, app)
				}
			}
			b = b[n:]
		}
		_, _ = DecodeSidecar(side, main, app)
	})
}

// TestCompCRCProduction checks that the reference and the production reader agree on the CRC of chunk 0x03:
// it covers the block after its size header (SPEC.md 4.5), as with the other chunks.
func TestCompCRCProduction(t *testing.T) {
	src := bytes.Repeat([]byte("chunk 0x03 checks the compressed block. "), 100)
	blk, err := minlz.Encode(nil, src, minlz.LevelBalanced)
	if err != nil {
		t.Fatal(err)
	}
	_, n := binary.Uvarint(blk[1:])
	stream := slices.Concat(plainID, mkChunk(ChunkMinLZCompCRC, le32(crc32c(blk[1+n:])), blk[1:]), mkChunk(ChunkEOF, binary.AppendUvarint(nil, uint64(len(src)))))
	if out, err := DecodeStream(bytes.NewReader(stream), nil); err != nil || !bytes.Equal(out, src) {
		t.Fatal("reference:", err)
	}
	if out, err := io.ReadAll(minlz.NewReader(bytes.NewReader(stream))); err != nil || !bytes.Equal(out, src) {
		t.Fatal("production:", err)
	}
	stream[len(plainID)+4]++
	if _, err := DecodeStream(bytes.NewReader(stream), nil); err == nil {
		t.Fatal("reference: no CRC error")
	}
	if _, err := io.ReadAll(minlz.NewReader(bytes.NewReader(stream))); err == nil {
		t.Fatal("production: no CRC error")
	}
}
