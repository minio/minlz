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
	"hash/crc32"
	"io"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/klauspost/compress/s2"
	"github.com/minio/minlz/internal/fuzz"
	"github.com/minio/minlz/internal/guard"
	"github.com/minio/minlz/internal/race"
	"github.com/minio/minlz/internal/reference"
	"github.com/zeebo/xxh3"
)

// fuzzEncodeOpts returns an option of every kind, at the steps that h picks, so a fuzz input picks its options.
func fuzzEncodeOpts(h uint32) []EncodeOption {
	opts := []EncodeOption{EncoderSplitLong(uint8(h >> 1 % 3)), EncoderEntropyLimit(uint8(h >> 3 % 7)), EncoderOpCost(uint8(h >> 6 % 5)),
		EncoderLimitBackRef(uint8(h >> 9 & 3)), EncoderMinMatch(uint8(h >> 11 % 6)), EncoderDelta(h>>14&1 == 0), EncoderBigChunks(h>>15&1 != 0), EncoderMaxLength(uint8(h >> 18 & 3)),
		EncoderNoOverlap(uint8(h&1 | h>>22&2)), EncoderSmallChunks(h>>24&1 != 0)}
	if h>>16&1 != 0 {
		opts = append(opts, EncoderNearAlign(true))
	}
	if h>>17&1 != 0 {
		opts = append(opts, EncoderShapeTables(true))
	}
	// Rarely, as it leaves the other options with nothing to do.
	if h>>20&7 == 0 {
		opts = append(opts, EncoderLiteralsOnly(true))
	}
	return opts
}

func FuzzEncodingBlocks(f *testing.F) {
	fuzz.AddFromZip(f, "testdata/enc_regressions.zip", fuzz.TypeRaw, false)
	fuzz.AddFromZip(f, "testdata/fuzz/block-corpus-raw.zip", fuzz.TypeRaw, testing.Short())
	fuzz.AddFromZip(f, "testdata/fuzz/block-corpus-enc.zip", fuzz.TypeGoFuzz, testing.Short())
	for delta := 1; delta <= 2; delta++ {
		if b := buildMaxOffsetBoundary(0, delta); b != nil {
			f.Add(b)
		}
	}

	for i := range testFiles {
		if err := downloadBenchmarkFiles(f, testFiles[i].filename); err != nil {
			f.Fatalf("failed to download testdata: %s", err)
		}
		bDir := filepath.FromSlash(*benchdataDir)
		f.Add(readFile(f, filepath.Join(bDir, testFiles[i].filename)))
	}
	// Fuzzing tweaks:
	const (
		// Max input size:
		maxSize = MaxBlockSize
	)

	srcG, compG, decG := fuzzGuard(f, maxSize), fuzzGuard(f, MaxEncodedLen(maxSize)), fuzzGuard(f, maxSize)
	eg, ea := new(simdEncoder), new(simdEncoder)
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > maxSize {
			return
		}
		// Encoders read ahead and extend matches backwards, so put the input against either guard page.
		src := srcG.Slice(len(data), len(data)&1 == 0)
		copy(src, data)
		if hasAsm && len(data) >= minNonLiteralBlockSize {
			for _, p := range simdAsmParsers {
				if len(data) > p.max {
					continue
				}
				if d := simdParseDiff(simdParseRun(eg, src, p, false), simdParseRun(ea, src, p, true)); d != "" {
					t.Errorf("%s: %s", p.name, d)
				}
			}
		}
		compDst := compG.Slice(MaxEncodedLen(len(data)), true)
		decDst := decG.Slice(len(data), true)
		const levelReference = -100
		// The ultra levels are slow, and fuzz workers have 10 seconds an input.
		// With -race, pools drop their tables, so every block also allocates them.
		ultraMax := 256 << 10
		if testing.Short() {
			ultraMax = 64 << 10
		}
		if race.Enabled {
			ultraMax = 0
		}
		levels := append(append([]int{LevelSuperFast, LevelUncompressed, LevelFastest, LevelBalanced, LevelSmallest, LevelUltra}, simdLevels...), levelReference)
		// Then the SIMD levels again, with the options the input picks.
		opts := fuzzEncodeOpts(crc32.ChecksumIEEE(data))
		o, _ := encodeOptions(opts)
		for i, l := range append(levels, simdLevels...) {
			if (l == LevelUltra || l == LevelUltraSIMD) && len(data) > ultraMax {
				continue
			}
			name, eo := fmt.Sprint("level ", l), []EncodeOption(nil)
			if i >= len(levels) {
				name, eo = fmt.Sprintf("level %d %+v", l, o), opts
			}
			for i := range decDst {
				decDst[i] = 0xfe
			}
			for i := range compDst {
				compDst[i] = 0xff
			}
			var comp []byte
			if l != levelReference {
				comp, _ = EncodeOpt(compDst, src, l, eo...)
			} else {
				comp, _ = reference.EncodeBlock(src)
			}
			decoded, err := decodeGo(decDst, comp)
			if err != nil {
				t.Errorf("%s: Decode error: %v", name, err)
			}
			if !bytes.Equal(data, decoded) {
				t.Errorf("%s: block decoder mismatch", name)
				got := decoded
				want := data
				var n int
				if got != nil {
					n = matchLen(want, got)
				}
				x := crc32.ChecksumIEEE(want)
				name := fmt.Sprintf("errs/block-%08x", x)
				fmt.Println(name, "mismatch at pos", n)
				os.WriteFile(name+"input.bin", data, 0o644)
				os.WriteFile(name+"encoded.bin", comp, 0o644)
				os.WriteFile(name+"decoded.bin", got, 0o644)
				t.Errorf("roundtrip Go mismatch at byte %d, output written to %q", n, name)
				return
			}
			if _, _, simd, _, _, err := isMinLZ(comp); simd && err == nil {
				if ref, err := reference.DecodeSIMDBlockStrict(comp); err != nil || !bytes.Equal(ref, data) {
					t.Errorf("%s: reference: %v", name, err)
				}
			}
			if mel := MaxEncodedLen(len(data)); len(comp) > mel {
				t.Error(fmt.Errorf("MaxEncodedLen Exceed: input: %d, mel: %d, got %d", len(data), mel, len(comp)))
				return
			}
		}
	})
}

func FuzzDecodeBlock(f *testing.F) {
	for _, offset := range []int{1, 3, 16, 17, 63, 64, 65, 4096, 65536} {
		for _, length := range []int{127, 128, 4096} {
			encoded, _ := overlapTailBlock(offset, length, 0)
			f.Add(encoded)
		}
	}
	// Streams are fuzzed by FuzzStreamDecode.
	addCompressed := func(b []byte) {
		for _, l := range []int{LevelBalanced, LevelBalancedSIMD, LevelSmallestSIMD} {
			if b2, err := Encode(nil, b, l); err == nil {
				f.Add(b2)
			}
		}
		f.Add(s2.EncodeBetter(nil, b))
	}
	fuzz.ReturnFromZip(f, "testdata/enc_regressions.zip", fuzz.TypeRaw, false, addCompressed)
	fuzz.ReturnFromZip(f, "testdata/fuzz/block-corpus-raw.zip", fuzz.TypeRaw, testing.Short(), addCompressed)
	fuzz.ReturnFromZip(f, "testdata/fuzz/block-corpus-enc.zip", fuzz.TypeGoFuzz, testing.Short(), addCompressed)
	fuzz.AddFromZip(f, "testdata/dec-block-regressions.zip", fuzz.TypeRaw, false)
	fuzz.AddFromZip(f, "testdata/fuzz/block-corpus-dec.zip", fuzz.TypeGoFuzz, false)

	// MinLZ blocks are never larger than their output, which is at most MaxBlockSize.
	maxIn := MaxEncodedLen(MaxBlockSize)
	srcG, dstG := fuzzGuard(f, maxIn), fuzzGuard(f, MaxBlockSize)
	f.Fuzz(func(t *testing.T, data []byte) {
		if t.Failed() {
			return
		}
		if len(data) > maxIn {
			return
		}
		dCopy := append([]byte{}, data...)
		isMz, dlen, err := IsMinLZ(data)
		if !isMz && dlen > MaxBlockSize {
			// Don't do s2/snappy fallback if big.
			return
		}
		base, baseErr := Decode(nil, data)
		if !bytes.Equal(data, dCopy) {
			t.Fatal("data was changed")
		}
		hasErr := baseErr != nil
		// Reads past the input fault, and writes past the output when it is against the guard page
		// after it. Otherwise it is against the page before it, where offsets reaching back too far fault.
		src := srcG.Slice(len(data), true)
		copy(src, data)
		dst := dstG.Slice(dlen, len(data)&1 == 0)
		for i := range dst {
			dst[i] = 0xfe
		}
		got, err := Decode(dst, src)
		if !bytes.Equal(src, dCopy) {
			t.Fatal("data was changed")
		}
		if err != nil && !hasErr {
			t.Fatalf("base err: %v, capped: %v", baseErr, err)
		}
		if _, _, simd, _, _, _ := isMinLZ(data); simd {
			ref, refErr := reference.DecodeSIMDBlock(data)
			if hasErr != (refErr != nil) {
				t.Fatalf("base err: %v, reference: %v", baseErr, refErr)
			}
			if !hasErr && (!bytes.Equal(base, ref) || !bytes.Equal(base, got)) {
				t.Fatal("SIMD block mismatch")
			}
			if n, err := DecodedLen(data); !hasErr && (err != nil || n != len(base)) {
				t.Errorf("DecodedLen: %d, %v, want %d", n, err, len(base))
			}
			return
		}
		if hasErr {
			if hasAsm {
				isLz, sz, mzErr := IsMinLZ(data)
				// Check against pure Go decoder.
				_, err := decodeGo(nil, data)
				if err == nil {
					t.Errorf("base err: %v, Go: %v, IsMinLZ: %v, sz: %v, IsMinLZ:%v", baseErr, err, isLz, sz, mzErr)
				}
			}
			return
		}
		if !bytes.Equal(base, got) {
			t.Error("base mismatch")
		}
		isLz, sz, mzErr := IsMinLZ(data)
		if isLz {
			gotLen, err := DecodedLen(data)
			if err != nil {
				t.Errorf("DecodedLen returned error: %v", err)
			} else if gotLen != len(got) {
				t.Errorf("DecodedLen mismatch: got %d, want %d", gotLen, len(got))
			}

			if hasAsm {
				// Check against pure Go decoder.
				got, err := decodeGo(nil, data)
				if err != nil {
					t.Errorf("base err: %v, Go: %v, IsMinLZ: %v, sz: %v, IsMinLZ:%v", baseErr, err, isLz, sz, mzErr)
				}
				if !bytes.Equal(base, got) {
					var n int
					if got != nil {
						n = matchLen(base, got)
					}
					x := crc32.ChecksumIEEE(base)
					name := fmt.Sprintf("errs/block-%08x", x)
					fmt.Println(name, "mismatch at pos", n)
					os.WriteFile(name+"input.bin", data, 0o644)
					os.WriteFile(name+"decoded-asm.bin", base, 0o644)
					os.WriteFile(name+"decoded-go.bin", got, 0o644)
					t.Errorf("pure Go mismatch at byte %d, output written to %q", n, name)
				}
				return
			}
			// Check against reference decoder.
			got, err := reference.DecodeBlock(data)
			if err != nil {
				t.Fatalf("base err: %v, Reference: %v, IsMinLZ: %v,%v,%v len(%v)", baseErr, err, isLz, sz, mzErr, len(data))
			}
			if !bytes.Equal(base, got) {
				t.Error("Reference mismatch")
			}
		}
	})
}

// FuzzDecodeSIMD decodes SIMD blocks with a valid header and compares with the reference decoder.
// body is the block from its flags byte. The decoded size is len(body) plus the 64 bytes
// the format requires, plus extra.
func FuzzDecodeSIMD(f *testing.F) {
	seed := func(enc []byte) {
		if _, _, simd, body, size, err := isMinLZ(enc); simd && err == nil {
			f.Add(uint32(size-len(body)-4-simdMinSaving), body)
		}
	}
	add := func(b []byte) {
		for _, l := range []int{LevelSuperFastSIMD, LevelBalancedSIMD, LevelSmallestSIMD, LevelUltraSIMD, LevelFastestSIMD | LevelSIMDDelta} {
			if l == LevelUltraSIMD && len(b) > 64<<10 {
				continue
			}
			enc, _ := Encode(nil, b, l)
			seed(enc)
		}
		// Literals only: blocks without operations, whose literals decode to the output.
		enc, _ := EncodeOpt(nil, b, LevelBalancedSIMD, EncoderLiteralsOnly(true))
		seed(enc)
	}
	fuzz.ReturnFromZip(f, "testdata/enc_regressions.zip", fuzz.TypeRaw, false, add)
	fuzz.ReturnFromZip(f, "testdata/fuzz/block-corpus-raw.zip", fuzz.TypeRaw, testing.Short(), add)
	// A chunk of the most operations, which the encoders don't write.
	ops := make([]simdTestOp, simdMaxChunk)
	for i := range ops {
		ops[i] = simdTestOp{ll: 1, ml: 4}
	}
	ops[0].off = 4
	e, _ := newSIMDTestBuilder(f).build(simdTestBlock{ops: ops, lits: bytes.Repeat([]byte("abc"), len(ops)/3+1), limit: 6})
	if _, _, simd, body, size, err := isMinLZ(e.bytes()); simd && err == nil {
		f.Add(uint32(size-len(body)-4-simdMinSaving), body)
	} else {
		f.Fatal("chunk limit 6 seed:", err)
	}
	// Larger blocks only cost memory: every check is per chunk or per literal block.
	const maxN = 1 << 20
	srcG, dstG := fuzzGuard(f, maxN+binary.MaxVarintLen64+1), fuzzGuard(f, maxN)
	f.Fuzz(func(t *testing.T, extra uint32, body []byte) {
		n := len(body) + 4 + simdMinSaving + int(extra)
		if len(body) == 0 || n > maxN {
			return
		}
		hdr := binary.AppendUvarint([]byte{0}, simdBlockType<<24|uint64(n))
		src := srcG.Slice(len(hdr)+len(body), true)
		copy(src[copy(src, hdr):], body)
		want, wantErr := reference.DecodeSIMDBlock(src)
		// Output must not depend on what dst held before. A nonzero fill catches reads of
		// unwritten output unless it equals the wanted byte, so vary it between inputs.
		fill := 0xfe ^ byte(extra)
		// Against the guard page after dst, writes past it fault. Against the one before, offsets reaching back too far fault.
		dst := dstG.Slice(n, len(body)&1 == 0)
		simdTiers(t, func(t *testing.T) {
			for i := range dst {
				dst[i] = fill
			}
			got, err := Decode(dst[:0], src)
			if (err == nil) != (wantErr == nil) {
				t.Fatalf("err: %v, reference: %v", err, wantErr)
			}
			if err == nil && !bytes.Equal(got, want) {
				t.Fatal("reference mismatch")
			}
		})
	})
}

// FuzzDictDecodeSIMD decodes SIMD blocks of type 2, or of type 4 if typ is odd, with the dictionary dict, whose ID it sets.
// body is the block from its flags byte. The decoded size is len(body) plus the 64 bytes the format requires, plus extra.
// Every decoder must give the same result with the content in place and copied in front, whatever dst held before:
// each decoder gets another fill. The content in place, and the phrase book, are against guard pages, and the bytes
// after them that the decoders may read hold junk.
func FuzzDictDecodeSIMD(f *testing.F) {
	rng := rand.New(rand.NewSource(1))
	b := newSIMDTestBuilder(f)
	entries := testDictEntries(rng, 50)
	add := func(d *Dict, block []byte) {
		v, n := binary.Uvarint(block[1:])
		body := block[1+n:]
		f.Add(d.Bytes(), uint8(v>>26), uint32(int(v&(1<<24-1))-len(body)-4-simdMinSaving), body)
	}
	for _, size := range []int{0, 1, 32, 300, 4000} {
		d, td := testSIMDDict(f, testDictContent(rng, size), size/2-1, testFullTables(), entries)
		for _, typ := range []int{simdDictBlockType, simdPhraseBlockType} {
			ops, lits := simdTestOps(rng, 1+rng.Intn(300), "aaabbcdef\x00\xff", 288, 1<<rng.Intn(14))
			for j := range ops {
				if typ == simdPhraseBlockType && rng.Intn(3) == 0 {
					ops[j].ent = 1 + rng.Intn(len(entries)+5)
				}
			}
			testDictFixOps(ops, size, td.rep, entries)
			tb := simdTestBlock{ops: ops, lits: lits, chunk: 1 + rng.Intn(100), litBlock: 1 + rng.Intn(500), dict: td, typ: typ,
				modes: []int{4, simdCodeLens, 5, simdCurrent, simdClassLens, 7}, litModes: []int{5, simdCodeLens, simdDeltaLens, 7, simdCurrent},
				delta: rng.Uint64(), flat: rng.Uint64()}
			tb.chunk = max(tb.chunk, len(ops)/100+1)
			e, _ := simdTestPad(b, &tb)
			add(d, e.bytes())
		}
		for _, level := range []int{LevelFastestSIMD, LevelSmallestSIMD} {
			if block, _ := d.encodeSIMD(nil, testDictContent(rng, 3000), level); block[1] != 0 {
				add(d, block)
			}
		}
		if block, _ := d.encodeSIMDSink(nil, testDictContent(rng, 3000), LevelBalancedSIMD, nil, encodeOpts{litOnly: true}); block[1] != 0 {
			add(d, block)
		}
	}
	// Blocks for the loops of chunks with entries and of blocks with the content in place, after 300 bytes of content:
	// a match that repeats the last 5 bytes of the content, an escaped match with 7 bytes of it left, delta references
	// with 10 bytes left, an escaped match at offset 32 after its first 32 bytes copy as a pattern, and entries
	// with escaped literals at the end. Chunks of 3 operations run in the tail of the NEON loops.
	cd, ctd := testSIMDDict(f, testDictContent(rng, 300), 250, nil, entries)
	cross := []simdTestOp{{ml: 20, off: 5}, {ll: 10, ml: 8, off: 25}, {ll: 3, ml: 50, off: 48}, {off: 101}, {ll: 20, ml: 4},
		{ll: 40, off: 32}, {ml: 60}, {ll: 5, ent: 8}, {ll: 3, ml: 10, off: 77}, {ll: 2, ml: 5, off: 13}, {ll: 40, ent: 3}, {ll: 60, ent: 8}}
	for i := range 16 {
		typ, ops := simdPhraseBlockType, slices.Clone(cross)
		if i&1 != 0 {
			typ = simdDictBlockType
			ops = slices.DeleteFunc(ops, func(o simdTestOp) bool { return o.ent > 0 })
		}
		tb := simdTestBlock{ops: ops, lits: testDictContent(rng, 300), chunk: []int{3, 100}[i>>1&1], dict: ctd, typ: typ,
			delta: uint64(i>>2&1) * math.MaxUint64, flat: uint64(i>>3) * math.MaxUint64}
		e, _ := simdTestPad(b, &tb)
		add(cd, e.bytes())
	}
	// Larger blocks only cost memory: every check is per chunk or per literal block.
	const maxN = 1 << 20
	srcG, dstG := fuzzGuard(f, maxN+binary.MaxVarintLen64+1), fuzzGuard(f, MaxDictContentSize+maxN)
	contG, bookG := fuzzGuard(f, MaxDictContentSize+dictPad), fuzzGuard(f, dictMaxPhraseBook+dictPad)
	f.Fuzz(func(t *testing.T, dict []byte, typ uint8, extra uint32, body []byte) {
		// Mutations would almost never pass the ID check, which TestParseDictInvalid covers.
		// In a copy, as the engine mutates its input on, and replays the mutations without this change.
		if len(dict) >= dictIDSize {
			dict = bytes.Clone(dict)
			binary.LittleEndian.PutUint64(dict, testDictID(dict))
		}
		// In uint64, as int(extra) can be negative on 32-bit platforms.
		if len(body) == 0 || uint64(len(body))+4+simdMinSaving+uint64(extra) > maxN {
			return
		}
		n := len(body) + 4 + simdMinSaving + int(extra)
		d, err := ParseDict(dict)
		if err != nil {
			return
		}
		hdr := binary.AppendUvarint([]byte{0}, uint64(simdDictBlockType+2*int(typ&1))<<24|uint64(n))
		src := srcG.Slice(len(hdr)+len(body), true)
		copy(src[copy(src, hdr):], body)
		// Against the guard page after the content, reads past its padding fault, and against the one before,
		// reads before it.
		cl := len(d.content)
		cont := contG.Slice(cl+dictPad, len(body)&2 == 0)
		copy(cont, d.content)
		testJunk(cont[cl:], extra)
		var book []byte
		if p := d.phrases; p != nil {
			book = bookG.Slice(len(p.buf)+dictPad, true)
			copy(book, p.buf)
			testJunk(book[len(p.buf):], extra)
			book = book[:len(p.buf)]
		}
		gd := testDictAt(d, cont[:cl], book)
		defer func(p int) { dictDecodePlace = p }(dictDecodePlace)
		var want []byte
		var wantErr error
		tier := 0
		for _, inPlace := range []bool{false, true} {
			at := cl
			dictDecodePlace = 2
			if inPlace {
				dictDecodePlace, at = 1, 0
			}
			// Against the guard page after dst, writes past it fault. Against the one before, offsets reaching before the
			// content fault when it is copied in front.
			dst := dstG.Slice(at+n, len(body)&1 == 0)
			simdTiers(t, func(t *testing.T) {
				tier++
				fill := 0xfe ^ byte(extra) ^ byte(tier*0x35)
				for i := range dst {
					dst[i] = fill
				}
				got, err := gd.Decode(dst[:0], src)
				// Blocks with bad headers fail before the content is copied.
				if !bytes.Equal(dst[:at], d.content[:at]) && (err == nil || bytes.Count(dst[:at], []byte{fill}) != at) {
					t.Fatal("content changed")
				}
				if err == nil && len(got) != n {
					t.Fatal("output size", len(got))
				}
				if tier == 1 {
					want, wantErr = bytes.Clone(got), err
					return
				}
				if (err == nil) != (wantErr == nil) || !bytes.Equal(got, want) {
					t.Fatalf("in place %t: err: %v, first decoder: %v, outputs equal: %v", inPlace, err, wantErr, bytes.Equal(got, want))
				}
			})
		}
		if wantErr != nil {
			want = nil
		}
		testDictReference(t, d, src, want)
	})
}

// testJunk fills b with bytes that decoders must not depend on.
func testJunk(b []byte, seed uint32) {
	for i := range b {
		b[i] = byte(seed) ^ byte(i*0x9b) ^ 0x5a
	}
}

func FuzzStreamEncode(f *testing.F) {
	fuzz.AddFromZip(f, "testdata/enc_regressions.zip", fuzz.TypeRaw, false)
	fuzz.AddFromZip(f, "testdata/fuzz/block-corpus-raw.zip", fuzz.TypeRaw, testing.Short())
	fuzz.AddFromZip(f, "testdata/fuzz/block-corpus-enc.zip", fuzz.TypeGoFuzz, testing.Short())
	for delta := 1; delta <= 2; delta++ {
		if b := buildMaxOffsetBoundary(0, delta); b != nil {
			f.Add(b)
		}
	}

	// FuzzEncodingBlocks covers every level, so vary the stream options instead.
	// The small block sizes give several chunks, including uncompressed ones, for typical fuzz inputs.
	// With a dictionary, blocks get the block size minus the content.
	dict, err := NewDict(testDictRecords(1, 8<<10), 100)
	if err != nil {
		f.Fatal(err)
	}
	phrases := testPhraseDict(f, testDictRecords(1, 8<<10), -1, testDictRecordEntries())
	encoders := []*Writer{
		NewWriter(nil, WriterLevel(LevelSuperFast), WriterConcurrency(1), WriterBlockSize(128<<10)),
		NewWriter(nil, WriterLevel(LevelFastestSIMD), WriterConcurrency(1), WriterBlockSize(4<<10)),
		NewWriter(nil, WriterLevel(LevelBalancedSIMD|LevelSIMDDelta), WriterConcurrency(2), WriterBlockSize(16<<10), WriterPadding(1<<10), WriterAddIndex(true)),
		NewWriter(nil, WriterLevel(LevelSuperFastSIMD), WriterConcurrency(2), WriterBlockSize(64<<10), WriterAddIndex(true)),
		NewWriter(nil, WriterLevel(LevelFastest), WriterConcurrency(1), WriterBlockSize(16<<10), WriterDict(dict)),
		NewWriter(nil, WriterLevel(LevelSmallest), WriterConcurrency(2), WriterBlockSize(12<<10), WriterDictID(phrases), WriterAddIndex(true)),
		NewWriter(nil, WriterLevel(LevelBalancedSIMD), WriterConcurrency(2), WriterBlockSize(12<<10), WriterDict(phrases)),
		// FuzzEncodingBlocks varies the encode options by input; these check that streams take them.
		NewWriter(nil, WriterLevel(LevelBalancedSIMD), WriterConcurrency(2), WriterBlockSize(64<<10), WriterEncodeOptions(EncoderSplitLong(2),
			EncoderEntropyLimit(4), EncoderNearAlign(true), EncoderShapeTables(true), EncoderMinMatch(3), EncoderBigChunks(true))),
		NewWriter(nil, WriterLevel(LevelSmallestSIMD), WriterConcurrency(1), WriterBlockSize(32<<10), WriterDict(dict),
			WriterEncodeOptions(EncoderOpCost(2), EncoderDelta(false), EncoderLimitBackRef(3), EncoderNoOverlap(2))),
	}
	dec := NewReader(nil, ReaderFallback(false), ReaderDicts(phrases))
	f.Fuzz(func(t *testing.T, data []byte) {
		var comp bytes.Buffer
		var decomp bytes.Buffer
		for i, enc := range encoders {
			// Under race, each input takes one encoder, so each encoder some inputs; the tests without it take all.
			if race.Enabled && (len(data)+i)%len(encoders) != 0 {
				continue
			}
			comp.Reset()
			enc.Reset(&comp)
			var err error
			writeMethod := (len(data) + i) % 4
			switch writeMethod {
			// Pure Write
			case 0:
				_, err = io.Copy(struct{ io.Writer }{Writer: enc}, io.NopCloser(bytes.NewReader(data)))
				// WriteTo
			case 1:
				_, err = io.Copy(struct{ io.Writer }{Writer: enc}, bytes.NewReader(data))
				// ReadFrom
			case 2:
				_, err = enc.ReadFrom(bytes.NewReader(data))
				// EncodeBuffer after buffered data, and a Flush: short blocks.
			case 3:
				k := len(data) / 3
				_, err = enc.Write(data[:k])
				if err == nil {
					err = enc.EncodeBuffer(data[k : 2*k])
				}
				if err == nil {
					err = enc.Flush()
				}
				if err == nil {
					_, err = enc.Write(data[2*k:])
				}
			}
			if err != nil {
				t.Fatalf("encoder %d, write: %d, encode err %v", i, writeMethod, err)
			}
			err = enc.Close()
			if err != nil {
				t.Fatal(err)
			}
			gotUncomp, gotComp := enc.Written()
			if gotUncomp != int64(len(data)) {
				t.Errorf("enc %d, want %d uncomp, got %d", i, len(data), gotUncomp)
			}
			if gotComp != int64(comp.Len()) {
				t.Errorf("enc %d, want %d comp, got %d", i, comp.Len(), gotComp)
			}
			dec.Reset(&comp)
			decomp.Reset()
			readMethod := (i + comp.Len()) % 2
			switch readMethod {
			case 0:
				_, err = io.Copy(&decomp, dec)
			case 1:
				_, err = dec.DecodeConcurrent(&decomp, 2)
			}
			if err != nil {
				t.Errorf("encoder %d, write: %d, read: %d, decode err %v", i, writeMethod, readMethod, err)
				continue
			}
			got := decomp.Bytes()
			if !bytes.Equal(got, data) {
				n := matchLen(got, data)
				t.Errorf("encoder %d, write: %d, read: %d, mismatch at pos %d", i, writeMethod, readMethod, n)
			}
		}
	})
}

func FuzzStreamDecode(f *testing.F) {
	enc := NewWriter(nil, WriterBlockSize(8<<10))
	encu := NewWriter(nil, WriterBlockSize(8<<10), WriterUncompressed(), WriterAddIndex(true))
	encSIMD := NewWriter(nil, WriterBlockSize(8<<10), WriterLevel(LevelBalancedSIMD), WriterAddIndex(true))
	addCompressed := func(b []byte) {
		var buf bytes.Buffer
		enc.Reset(&buf)
		enc.EncodeBuffer(b)
		enc.Close()
		f.Add(buf.Bytes())
		buf = bytes.Buffer{}
		encSIMD.Reset(&buf)
		encSIMD.EncodeBuffer(b)
		encSIMD.Close()
		f.Add(buf.Bytes())
		buf = bytes.Buffer{}
		encu.Reset(&buf)
		encu.EncodeBuffer(b)
		encu.Close()
		f.Add(buf.Bytes())
	}
	type readerOnly struct {
		io.Reader
	}
	fuzz.ReturnFromZip(f, "testdata/enc_regressions.zip", fuzz.TypeRaw, false, addCompressed)
	fuzz.ReturnFromZip(f, "testdata/fuzz/block-corpus-raw.zip", fuzz.TypeRaw, testing.Short(), addCompressed)
	fuzz.ReturnFromZip(f, "testdata/fuzz/block-corpus-enc.zip", fuzz.TypeGoFuzz, testing.Short(), addCompressed)
	// Streams with dictionaries, embedded and named by ID, which the decoder has, and concatenated with others.
	dict := testPhraseDict(f, testDictRecords(1, 8<<10), 100, testDictRecordEntries())
	rdict := testRefDict(f, dict)
	var dictStreams []byte
	for i, opt := range []WriterOption{WriterDict(dict), WriterDictID(dict), WriterLevel(LevelFastestSIMD), WriterLevel(LevelSmallest)} {
		var buf bytes.Buffer
		w := NewWriter(&buf, WriterBlockSize(12<<10), WriterDict(dict), opt, WriterAddIndex(i&1 == 0))
		w.EncodeBuffer(testDictRecords(int64(i), 40<<10))
		w.Close()
		f.Add(buf.Bytes())
		dictStreams = append(dictStreams, buf.Bytes()...)
	}
	f.Add(dictStreams)
	// Concatenated streams with the index of all, which lists them (SPEC_DICT.md 3.4).
	if idx, err := IndexStream(bytes.NewReader(dictStreams)); err == nil {
		f.Add(append(slices.Clone(dictStreams), idx...))
	}
	dec := NewReader(nil, ReaderIgnoreCRC(), ReaderMaxBlockSize(1<<20), ReaderDicts(dict))
	f.Fuzz(func(t *testing.T, data []byte) {
		testFuzzIndex(t, data, dict, rdict)
		// Skip offset, sometimes past the end.
		skip := int64(len(data) / 2)
		// Using Read
		read := splitHash{at: skip, all: xxh3.New(), tail: xxh3.New()}
		dec.Reset(bytes.NewReader(data))
		rN, rErr := io.Copy(&read, readerOnly{dec})
		// Using DecodeConcurrent
		conc := xxh3.New()
		dec.Reset(bytes.NewReader(data))
		cN, cErr := dec.DecodeConcurrent(conc, 2)
		if (rErr == nil) != (cErr == nil) {
			t.Error("error mismatch", rErr, cErr)
		}
		if rErr == nil && (rN != cN || read.all.Sum64() != conc.Sum64()) {
			t.Error("output mismatch", rN, cN)
		}
		// AppendDecompressed and AppendTo hold their output, which a few bytes of blocks can make huge.
		if _, _, _, ok := testRefPrep(slices.Clone(data), nil, false); ok {
			// They return the blocks before an error, as Read does.
			app, aErr := AppendDecompressed(nil, data, -1, 2, ReaderIgnoreCRC(), ReaderMaxBlockSize(1<<20), ReaderDicts(dict))
			dec.Reset(bytes.NewReader(data))
			appTo, tErr := dec.AppendTo(nil, -1, 2)
			for _, c := range []struct {
				name string
				b    []byte
				err  error
			}{{"AppendDecompressed", app, aErr}, {"AppendTo", appTo, tErr}} {
				if (rErr == nil) != (c.err == nil) {
					t.Error(c.name, "error mismatch", rErr, c.err)
				}
				if int64(len(c.b)) != rN || xxh3.Hash(c.b) != read.all.Sum64() {
					t.Error(c.name, "output mismatch", rN, len(c.b))
				}
			}
			// A limit one byte below the output keeps every block but the last.
			if rErr == nil && rN > 0 {
				// Read returns one whole block per call into a buffer that holds any block.
				dec.Reset(bytes.NewReader(data))
				p := make([]byte, 1<<20)
				last := 0
				for {
					n, err := dec.Read(p)
					if n > 0 {
						last = n
					}
					if err != nil {
						break
					}
				}
				got, err := AppendDecompressed(nil, data, rN-1, 2, ReaderIgnoreCRC(), ReaderMaxBlockSize(1<<20), ReaderDicts(dict))
				if err != ErrTooLarge || !bytes.Equal(got, app[:rN-int64(last)]) {
					t.Error("AppendDecompressed max", rN-1, err, len(got), "want", rN-int64(last))
				}
			}
		}

		// Skip doesn't decode skipped blocks, so it only must match Read on valid streams.
		if testing.Short() || rErr != nil {
			return
		}
		dec.Reset(bytes.NewReader(data))
		err := dec.Skip(skip)
		if skip > rN {
			if err == nil {
				t.Error("skip past end", skip, rN)
			}
			return
		}
		if err != nil {
			t.Fatal("skip", skip, rN, err)
		}
		b, err := dec.ReadByte()
		if skip == rN {
			if err != io.EOF {
				t.Error("ReadByte at end", err)
			}
			return
		}
		if err != nil {
			t.Fatal("ReadByte", err)
		}
		tail := xxh3.New()
		tail.Write([]byte{b})
		n, err := io.Copy(tail, readerOnly{dec})
		if err != nil || skip+1+n != rN || tail.Sum64() != read.tail.Sum64() {
			t.Error("skip mismatch", skip, n, rN, err)
		}
	})
}

// testFuzzIndex loads the index chunks of data, which load as in the reference, and decodes data from up to two
// entries of each of the first two that load with Index.NewReader and the dictionary d, and the reference with rd.
// When both succeed, the output must be the same, and production must not stop before the reference
// with wrong output or a missing dictionary.
func testFuzzIndex(t *testing.T, data []byte, d *Dict, rd *reference.Dict) {
	indexes := 0
	for b := data; len(b) >= chunkHeaderSize && indexes < 3; {
		n := chunkHeaderSize + (int(b[1]) | int(b[2])<<8 | int(b[3])<<16)
		if n > len(b) {
			return
		}
		chunk := b[:n]
		b = b[n:]
		if chunk[0] != chunkTypeIndex && chunk[0] != chunkTypeIndexDict {
			continue
		}
		var ix Index
		_, err := ix.Load(chunk)
		ref, rerr := reference.LoadIndex(chunk)
		if (err == nil) != (rerr == nil) {
			t.Fatalf("Load: %v, reference: %v", err, rerr)
		}
		if err != nil {
			continue
		}
		indexes++
		// The index that a Writer appends to a later stream counts from the start of that stream,
		// TotalCompressed bytes before the index.
		origin := data
		if at := int64(len(data) - len(b) - n); ix.TotalCompressed >= 0 && ix.TotalCompressed <= at {
			origin = data[at-ix.TotalCompressed:]
		}
		for e := range min(2, len(ix.Offsets)) {
			// Both decoders hold their output, which a few bytes of blocks after the entry can make huge.
			if _, _, _, ok := testRefPrep(slices.Clone(origin[min(ix.Offsets[e].CompressedOffset, int64(len(origin))):]), nil, false); !ok {
				continue
			}
			got, err := testEntryRead(t, &ix, origin, ix.Offsets[e].UncompressedOffset, d)
			want, werr := ref.DecodeEntry(origin, e, []*reference.Dict{rd})
			switch {
			case err == nil && werr == nil && !bytes.Equal(got, want):
				t.Fatalf("entry %d: output differs from the reference", e)
			case werr == nil && (!bytes.HasPrefix(want, got) || errors.Is(err, ErrDictMissing)):
				t.Fatalf("entry %d: %v, reference: no error", e, err)
			}
		}
	}
}

// splitHash hashes everything written to all and everything after the first at bytes to tail.
type splitHash struct {
	at        int64
	all, tail *xxh3.Hasher
}

func (s *splitHash) Write(p []byte) (int, error) {
	s.all.Write(p)
	if s.at < int64(len(p)) {
		s.tail.Write(p[max(s.at, 0):])
	}
	s.at -= int64(len(p))
	return len(p), nil
}

// FuzzDictStreamRef decodes streams with dictionaries, embedded and named by ID, with Read, DecodeConcurrent and Skip,
// and with the reference stream decoder, each with the application dictionaries that have selects.
// They must decode alike: the same output, also up to an error, an error for the same inputs,
// and a missing dictionary, with its ID, for the same ones. With fix, testRefPrep fixes the checksums
// and the IDs of embedded dictionaries, so mutations get past them. edits move whole chunks (testEditChunks),
// which mutations of bytes hardly do.
func FuzzDictStreamRef(f *testing.F) {
	plain, err := NewDict(testDictRecords(2, 4<<10), 100)
	if err != nil {
		f.Fatal(err)
	}
	// Streams only embed other.
	other, err := NewDict(testDictRecords(3, 2<<10), -1)
	if err != nil {
		f.Fatal(err)
	}
	app := []*Dict{testPhraseDict(f, testDictRecords(1, 8<<10), 100, testDictRecordEntries()), plain}
	var all []byte
	for i, opts := range [][]WriterOption{
		{WriterDict(app[0])},
		{WriterDictID(app[0]), WriterLevel(LevelBalancedSIMD)},
		{WriterDictID(plain), WriterAddIndex(true)},
		{WriterDict(plain), WriterLevel(LevelFastestSIMD), WriterAddIndex(true)},
		{WriterDict(other), WriterLevel(LevelSmallest)},
		{WriterLevel(LevelSuperFastSIMD)},
	} {
		// The random bytes give stored blocks.
		data := slices.Concat(testDictRecords(int64(10+i), 20<<10), testRandBytes(rand.New(rand.NewSource(int64(i))), 9000))
		s := testDictStream(f, data, i%4, append([]WriterOption{WriterBlockSize(16 << 10), WriterConcurrency(1)}, opts...)...)
		f.Add(s, uint8(i), i&1 == 0, []byte{})
		all = append(all, s...)
	}
	// The first stream embeds the dictionary that the second names: without it from the application, that one stops.
	f.Add(all, uint8(3), false, []byte{})
	f.Add(all, uint8(2), true, []byte{})
	f.Add(all, uint8(5), false, []byte{})
	// A dictionary chunk copied in front of a block, and a block copied to a stream with another dictionary.
	f.Add(all, uint8(3), true, []byte{1, 5})
	f.Add(all, uint8(7), true, []byte{14, 3})
	// The first stream without its EOF chunk: Reader stops at the identifier after it, the reference reads on.
	eof := slices.IndexFunc(testSplitChunks(all), func(c []byte) bool { return c[0] == chunkTypeEOF })
	f.Add(all, uint8(3), false, []byte{byte(eof), 255})
	// With the index of all, which lists the streams (SPEC_DICT.md 3.4).
	if idx, err := IndexStream(bytes.NewReader(all)); err == nil {
		f.Add(append(slices.Clone(all), idx...), uint8(7), true, []byte{})
	}
	// The sidecar of all, whose streams with dictionaries reference the dictionary chunk (SPEC_DICT.md 3.5).
	var side bytes.Buffer
	if err := BuildSidecar(&side, bytes.NewReader(all), SidecarSearchTable(NewSearchTableConfig()), SidecarDicts(app...)); err != nil {
		f.Fatal(err)
	}
	f.Add(side.Bytes(), uint8(0), false, []byte{})
	f.Add(slices.Concat(side.Bytes(), all), uint8(0), false, []byte{})

	// readers[i] and refs[i] have the dictionaries of app that the bits of i select.
	var readers [4]*Reader
	var refs [4][]*reference.Dict
	for i := range readers {
		var ds []*Dict
		for j, d := range app {
			if i>>j&1 != 0 {
				ds = append(ds, d)
			}
		}
		readers[i], refs[i] = NewReader(nil, ReaderDicts(ds...)), testRefDicts(f, ds)
	}
	f.Fuzz(func(t *testing.T, data []byte, have uint8, fix bool, edits []byte) {
		data, open, cut, ok := testRefPrep(testEditChunks(data, edits), refs[3], fix)
		if !ok {
			return
		}
		dec := readers[have&3]
		// The reference takes a stream without the EOF chunk before the next identifier or at its end,
		// which Reader rejects, as SPEC.md 4.6 allows: there the reference decodes up to the identifier.
		ref := data
		if cut >= 0 {
			ref, open = data[:cut], true
		}
		want, wantErr := reference.DecodeStream(bytes.NewReader(ref), refs[have&3])
		if wantErr == nil && open {
			wantErr = errors.New("no EOF chunk")
		}
		check := func(name string, got []byte, err error) {
			t.Helper()
			var missing DictMissingError
			var rmissing reference.DictMissingError
			switch {
			case (err == nil) != (wantErr == nil) || errors.As(err, &missing) != errors.As(wantErr, &rmissing) || missing.ID != rmissing.ID:
				t.Fatalf("%s: %v, reference: %v", name, err, wantErr)
			case !bytes.Equal(got, want):
				t.Fatalf("%s: %d bytes, reference %d, first difference at %d", name, len(got), len(want), matchLen(got[:min(len(got), len(want))], want))
			}
		}
		// Reads of less than a block decode it in the buffer of the reader, after the content.
		var out bytes.Buffer
		dec.Reset(bytes.NewReader(data))
		_, err := io.CopyBuffer(struct{ io.Writer }{&out}, struct{ io.Reader }{dec}, make([]byte, []int{32 << 10, 1000}[have>>2&1]))
		check("Read", out.Bytes(), err)
		out.Reset()
		dec.Reset(bytes.NewReader(data))
		_, err = dec.DecodeConcurrent(&out, 2)
		check("DecodeConcurrent", out.Bytes(), err)
		if wantErr != nil {
			return
		}

		// Skip doesn't decode the blocks it skips, so only valid streams must skip as they read. Sometimes past the end.
		skip := len(data) % (len(want) + 2)
		dec.Reset(bytes.NewReader(data))
		err = dec.Skip(int64(skip))
		if skip > len(want) {
			if err == nil {
				t.Fatal("Skip past the end:", skip, len(want))
			}
			return
		}
		out.Reset()
		if err == nil {
			_, err = io.Copy(struct{ io.Writer }{&out}, struct{ io.Reader }{dec})
		}
		if err != nil || !bytes.Equal(out.Bytes(), want[skip:]) {
			t.Fatalf("Skip(%d): %v, then %d bytes of %d", skip, err, out.Len(), len(want)-skip)
		}
	})
}

// testEditChunks returns the stream b with its chunks edited by the pairs of bytes of edits:
// chunk e[0] copied in front of chunk e[1], or removed if e[1] is 255, with indexes modulo the number of chunks.
// Copies past the first MiB of copies are left out: a few copies of a large chunk would take the memory of a worker.
// Edits stop once they have moved 16 Mi chunks: each moves the chunks after it, so many edits of many small chunks
// would take the time of a worker.
func testEditChunks(b, edits []byte) []byte {
	var chunks [][]byte
	for len(b) >= chunkHeaderSize {
		n := min(chunkHeaderSize+(int(b[1])|int(b[2])<<8|int(b[3])<<16), len(b))
		chunks, b = append(chunks, b[:n]), b[n:]
	}
	copied, moved := 0, 0
	for ; len(edits) >= 2 && len(chunks) > 0 && moved <= 1<<24; edits = edits[2:] {
		moved += len(chunks)
		i := int(edits[0]) % len(chunks)
		if edits[1] == 255 {
			chunks = slices.Delete(chunks, i, i+1)
		} else if copied <= 1<<20 {
			// copied stops growing past the limit, so it can't wrap where int has 32 bits.
			if copied += len(chunks[i]); copied <= 1<<20 {
				chunks = slices.Insert(chunks, int(edits[1])%(len(chunks)+1), chunks[i])
			}
		}
	}
	return append(slices.Concat(chunks...), b...)
}

// testRefPrep changes the stream b in place for comparing Reader with the reference stream decoder, and returns it,
// whether it ends inside a stream, the offset of the first stream identifier inside a stream or -1,
// and false if its blocks decode to more than 16 MiB, which the reference would hold, or with fix if it has more than
// 16 dictionary chunks: a few bytes can hold a phrase book that the parse decodes to 4 MiB in 65535 entries.
// It changes the chunks that Reader takes and the reference rejects, as SPEC.md and SPEC_DICT.md allow:
//   - Reader skips index chunks without loading them (SPEC.md 4.12). Those that don't load become padding.
//     FuzzStreamDecode checks that they load as in the reference.
//
// With fix, it fixes the IDs of embedded dictionaries and the checksums of the chunks. Those of chunks 0x02 and 0x10
// are of the output of the reference block decoder with the dictionary of the stream: embedded, or from dicts.
// A decoder that outputs otherwise then fails the checksum.
func testRefPrep(b []byte, dicts []*reference.Dict, fix bool) (out []byte, open bool, cut int, ok bool) {
	var d *reference.Dict
	size, cut, parses := 0, -1, 0
	for p := 0; p+chunkHeaderSize <= len(b); {
		typ, n := b[p], int(b[p+1])|int(b[p+2])<<8|int(b[p+3])<<16
		if p+chunkHeaderSize+n > len(b) {
			break
		}
		chunk := b[p : p+chunkHeaderSize+n]
		data := chunk[chunkHeaderSize:]
		sum := checksumSize
		switch typ {
		case ChunkTypeStreamIdentifier:
			if open && cut < 0 {
				cut = p
			}
			open, d = true, nil
		case chunkTypeEOF:
			open, d = false, nil
		case chunkTypeIndex, chunkTypeIndexDict:
			if _, err := reference.LoadIndex(chunk); err != nil {
				chunk[0] = ChunkTypePadding
			}
		case chunkTypeDict:
			d = nil
			if fix && n >= dictIDSize {
				if parses++; parses > 16 {
					return nil, false, -1, false
				}
				binary.LittleEndian.PutUint64(data, testDictID(data))
				d, _ = reference.ParseDict(data)
			}
		case chunkTypeDictID:
			d = nil
			for _, rd := range dicts {
				if n == dictIDSize && rd.ID() == binary.LittleEndian.Uint64(data) {
					d = rd
				}
			}
		case chunkTypeUncompressedData:
			if n < checksumSize {
				break
			}
			size += n - checksumSize
			if fix {
				binary.LittleEndian.PutUint32(data, crc(data[checksumSize:]))
			}
		case chunkTypeMinLZSIMD:
			sum = simdHashSize
			fallthrough
		case chunkTypeMinLZCompressedData, chunkTypeMinLZCompressedDataCompCRC:
			if n <= sum {
				break
			}
			blk := data[sum:]
			v, k := binary.Uvarint(blk)
			if size += int(v & (1<<24 - 1)); !fix || size > 16<<20 {
				break
			}
			if typ == chunkTypeMinLZCompressedDataCompCRC {
				if k > 0 {
					binary.LittleEndian.PutUint32(data, crc(blk[k:]))
				}
				break
			}
			out, err := reference.DecodeBlockDict(d, append([]byte{0}, blk...))
			switch {
			case err != nil:
			case typ == chunkTypeMinLZSIMD:
				binary.LittleEndian.PutUint64(data, xxh3.Hash(out))
			default:
				binary.LittleEndian.PutUint32(data, crc(out))
			}
		}
		if size > 16<<20 {
			return nil, false, -1, false
		}
		p += len(chunk)
	}
	return b, open, cut, true
}

// TestRefPrepDictParses checks that testRefPrep with fix parses at most 16 dictionary chunks.
func TestRefPrepDictParses(t *testing.T) {
	d, err := NewDict(testDictRecords(1, 1<<10), -1)
	if err != nil {
		t.Fatal(err)
	}
	chunk := testDictChunk(chunkTypeDict, nil, append([]byte{0}, d.Bytes()...))
	for _, n := range []int{16, 17} {
		if _, _, _, ok := testRefPrep(bytes.Repeat(chunk, n), nil, true); ok != (n == 16) {
			t.Errorf("%d dictionary chunks: ok %t", n, ok)
		}
	}
}

// fuzzGuard returns a guard.Buffer with room for size bytes, mapped once for all inputs of f.
func fuzzGuard(f *testing.F, size int) *guard.Buffer {
	g, err := guard.New(size)
	if err != nil {
		f.Fatal(err)
	}
	f.Cleanup(g.Free)
	return g
}

func FuzzParseDict(f *testing.F) {
	content := bytes.Repeat([]byte("dictionary content "), 50)
	compressed, err := Encode(nil, content, LevelBalanced)
	if err != nil {
		f.Fatal(err)
	}
	book := testSection(encodeUncompressed(nil, testPhraseBook("one", "", "three")))
	comment, err := Encode(nil, bytes.Repeat([]byte("a comment, é\n"), 20), LevelBalanced)
	if err != nil {
		f.Fatal(err)
	}
	f.Add(testDictBytes(0, []byte{0}))
	f.Add(testDictBytes(dictFlagRepeat, []byte{3}, encodeUncompressed(nil, content)))
	f.Add(testDictBytes(dictFlagRepeat|dictFlagPhrases, []byte{9}, book, compressed))
	f.Add(testDictBytes(dictFlagPhrases, book, []byte{0}))
	f.Add(testWithComment(testDictBytes(0, []byte{0}), []byte{0}))
	f.Add(testWithComment(testDictBytes(0, []byte{0}), []byte{0, 0}))
	// A content block whose size varint overflows 64 bits in its 10th byte.
	f.Add(testDictBytes(0, []byte{0, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x30, 0x30}))
	f.Add(testWithComment(testDictBytes(dictFlagRepeat, []byte{3}, encodeUncompressed(nil, content)), encodeUncompressed(nil, []byte("comment"))))
	f.Add(testWithComment(testDictBytes(dictFlagRepeat|dictFlagPhrases, []byte{9}, book, compressed), comment))
	f.Fuzz(func(t *testing.T, b []byte) {
		// Mutations would almost never pass the ID check, which TestParseDictInvalid covers.
		// In a copy, as the engine mutates its input on, and replays the mutations without this change.
		if len(b) >= dictIDSize {
			b = bytes.Clone(b)
			binary.LittleEndian.PutUint64(b, testDictID(b))
		}
		d, err := ParseDict(b)
		rd, rerr := reference.ParseDict(b)
		if (err == nil) != (rerr == nil) {
			t.Fatalf("%v, reference: %v", err, rerr)
		}
		if err != nil {
			return
		}
		if d.ID() != binary.LittleEndian.Uint64(b) || !bytes.Equal(d.Bytes(), b) || rd.ID() != d.ID() {
			t.Fatal("ID or bytes mismatch")
		}
		if c := d.Comment(); c != rd.Comment() || len(c) > dictMaxComment || !utf8.ValidString(c) {
			t.Fatalf("comment %q, reference %q", c, rd.Comment())
		}
		if bare, err := d.WithComment(""); err != nil || bare.ID() != d.ID() || !bytes.Equal(bare.Bytes(), d.bare) {
			t.Fatal("without the comment:", err)
		}
		if len(d.content) > MaxDictContentSize || cap(d.content) < len(d.content)+dictPad {
			t.Fatal("content size", len(d.content), cap(d.content))
		}
		if d.repeat < 1 || d.repeat > max(len(d.content), 1) {
			t.Fatal("repeat offset", d.repeat, len(d.content))
		}
		if p := d.phrases; p != nil {
			if cap(p.buf) < len(p.buf)+dictPad {
				t.Fatal("phrase book padding")
			}
			for i, e := range p.dir {
				off, n := int(e&(1<<24-1)), int(e>>24)
				if i >= p.count && e != 0 || n > dictMaxEntry || off+n > len(p.buf) {
					t.Fatal("entry", i, off, n)
				}
			}
		}
	})
}

// FuzzDictDecodeMinLZ decodes blocks with the dictionary dicts[which], whose contents differ in size. The assembly and
// the Go decoders must decode alike with the content in front of the output and in place, with their buffers against
// guard pages, and as the reference decoder.
func FuzzDictDecodeMinLZ(f *testing.F) {
	content := bytes.Repeat([]byte("Dictionary content with some words: alpha beta gamma delta. "), 20)
	entries := []string{"alpha", "", "gamma delta", string(bytes.Repeat([]byte{'z'}, dictMaxEntry))}
	var dicts []*Dict
	var rds []*reference.Dict
	for _, c := range [][]byte{content, nil, content[:1], content[:16], testDictRecords(1, 70000)} {
		dicts = append(dicts, testPhraseDict(f, c, min(len(c)-1, 7), entries))
		rds = append(rds, testRefDict(f, dicts[len(dicts)-1]))
	}
	d := dicts[0]
	for _, src := range [][]byte{[]byte("alpha beta zeta and words"), bytes.Repeat([]byte("with some words: gamma alpha. "), 100)} {
		b := testEncodeDict(d, src)
		f.Add(b, uint8(0))
		f.Add(testSetBlockType(b, minLZPhraseBlockType), uint8(0))
	}
	b := newTestDictBlock(d)
	b.lits("abc")
	for v := 25; v <= 28; v++ {
		b.entry(v, v-25, "xy"[:map[bool]int{true: 2}[v&1 == 1]])
	}
	b.copy(70, 200)
	b.repeat(3)
	f.Add(b.block(minLZPhraseBlockType), uint8(0))
	// Operations of every kind, with each content.
	rng := rand.New(rand.NewSource(1))
	for i, d := range dicts {
		for range 4 {
			b := newTestDictBlock(d)
			b.randOps(rng, 20)
			f.Add(b.block(minLZPhraseBlockType), uint8(i))
		}
	}

	srcG, dstG := fuzzGuard(f, MaxEncodedLen(MaxBlockSize)), fuzzGuard(f, MaxBlockSize)
	g := testDictGuards{src: srcG, dst: dstG, cont: fuzzGuard(f, MaxDictContentSize+dictPad), book: fuzzGuard(f, len(d.phrases.buf)+dictPad)}
	f.Fuzz(func(t *testing.T, data []byte, which uint8) {
		d, rd := dicts[int(which)%len(dicts)], rds[int(which)%len(dicts)]
		cl := len(d.content)
		typ, size, _, err := d.blockHeader(data)
		if err != nil || typ == 0 || len(data) > MaxEncodedLen(MaxBlockSize) {
			return
		}
		want, wantErr := d.Decode(nil, data)
		if wantErr == nil && len(want) != size {
			t.Fatal("size mismatch", len(want), size)
		}
		// Reads past the input and writes past the output fault, as do reads before the content when it is
		// against the page before it.
		src := srcG.Slice(len(data), true)
		copy(src, data)
		dst := dstG.Slice(cl+size, len(data)&1 == 0)
		got, err := d.Decode(dst, src)
		if (err == nil) != (wantErr == nil) || !bytes.Equal(got, want) {
			t.Fatalf("got %v, want %v", err, wantErr)
		}
		ref, refErr := reference.DecodeBlockDict(rd, data)
		if (refErr == nil) != (wantErr == nil) || !bytes.Equal(ref, want) {
			t.Fatalf("got %v, reference %v", wantErr, refErr)
		}
		g := g
		g.before = len(data)&1 == 1
		testDictMinLZ(t, d, data, ref, &g)
	})
}

// FuzzDictEncodePhrases encodes blocks with dictionaries that have a phrase book, at every level with any table setup
// and phraseKeys, 0 for the defaults, which the assembly takes, and decodes them. The entries are book cut at its zero bytes. The assembly encoders of setup B,
// and the assembly SIMD parsers, must encode as the Go ones.
func FuzzDictEncodePhrases(f *testing.F) {
	content := testDictRecords(1, 4<<10)
	book := []byte(strings.Join(testDictRecordEntries(), "\x00"))
	f.Add(content, book, testDictRecords(2, 2<<10), 3000, uint8(0), uint8(keyS0|keyLong))
	f.Add([]byte{}, book, testDictRecords(3, 1<<10), 0, uint8(1), uint8(keyS0|keyS1|keyS2))
	f.Add(content[:20], []byte("abab\x00ab\x00ba\x00\x00b"), bytes.Repeat([]byte("ab"), 100), 19, uint8(3), uint8(7))
	f.Add(content, []byte{}, content[1000:3000], -1, uint8(2), uint8(keyStart))
	// The parsers that take entries, looking for none.
	f.Add(content, book, testDictRecords(9, 2<<10), 100, uint8(0), uint8(keyBare))
	// Setup B with the keys of the assembly encoders.
	f.Add(content, book, testDictRecords(5, 6<<10), 1000, uint8(dictSetupB), uint8(0))
	// Setup F without content: the SIMD parsers that take entries read no padding past the block.
	f.Add([]byte{}, book, bytes.Clone(testDictRecords(8, 1<<10)), 0, uint8(dictSetupF), uint8(0))
	// SIMD blocks of entries without literals, whose token class lengths have the flag code of entries
	// of flag 0 alone (SPEC_DICT.md 2.4), and of entries that all have literals.
	rng := rand.New(rand.NewSource(10))
	ents := make([][]byte, 200)
	var noLits, lits []byte
	for i := range ents {
		ents[i] = make([]byte, 8+rng.Intn(30))
		for j := range ents[i] {
			ents[i][j] = 'a' + byte(rng.Intn(26))
		}
		noLits = append(noLits, ents[i]...)
		lits = append(append(lits, 'A'+byte(i%26), 'A'+byte(i/26)), ents[i]...)
	}
	f.Add(content[:100], bytes.Join(ents, []byte{0}), noLits, 0, uint8(0), uint8(0))
	f.Add([]byte{}, bytes.Join(ents, []byte{0}), lits, 0, uint8(0), uint8(0))
	// The assembly parsers of Fastest and Balanced, which take entries with the default keys: entries after more
	// literals than simdMaxLong, and the last within simdMaxLen bytes of the end, which they leave to Go,
	// after content that holds them too, or without content, and blocks of records with setups C and F.
	far, end := slices.Clone(noLits[:100]), []byte("the end of it")
	for i := range 40 {
		for range 280 + i%20 {
			far = append(far, 'A'+byte(rng.Intn(26)))
		}
		far = append(far, ents[i]...)
	}
	far = append(far, end...)
	farBook := bytes.Join(append(ents[:50:50], end), []byte{0})
	f.Add(bytes.Join(ents[:50], []byte(" ")), farBook, far, 100, uint8(0), uint8(0))
	f.Add([]byte{}, farBook, far, 0, uint8(dictSetupA), uint8(0))
	f.Add(content, book, testDictRecords(6, 20<<10), 2000, uint8(dictSetupC), uint8(0))
	f.Add(content, book, testDictRecords(7, 30<<10), 100, uint8(dictSetupF), uint8(0))

	const maxSize = 64 << 10
	dstG := fuzzGuard(f, MaxEncodedLen(maxSize))
	f.Fuzz(func(t *testing.T, content, book, src []byte, repeat int, setup, keys uint8) {
		if len(content) > MaxDictContentSize || len(src) > maxSize || len(book) > 1<<20 {
			return
		}
		var entries []string
		for e := range bytes.SplitSeq(book, []byte{0}) {
			if len(entries) == 65535 {
				break
			}
			entries = append(entries, string(e[:min(len(e), dictMaxEntry)]))
		}
		// Negative positions are none.
		d := testPhraseDict(t, content, repeat%(len(content)+1)-1, entries)
		defer func(s int, k [LevelBalancedSIMD + 2]uint8) { dictSetup, phraseKeys = s, k }(dictSetup, phraseKeys)
		dictSetup = int(setup % 5)
		if keys != 0 {
			for i := range phraseKeys {
				phraseKeys[i] = keys & (keyS0 | keyS1 | keyS2 | keyLong | keyStart | keyMiss | keyPostMiss | keyBare)
			}
		}
		for _, level := range testDictAllLevels {
			// With -race, Ultra pools drop their tables.
			if (level == LevelUltra || level == LevelUltraSIMD) && race.Enabled {
				continue
			}
			// Writes past MaxEncodedLen fault.
			b, err := d.Encode(dstG.Slice(MaxEncodedLen(len(src)), true), src, level)
			if err != nil {
				t.Fatal(err)
			}
			testPhraseCheck(t, d, src, b, level)
			testDictAsmSame(t, d, src, b, level)
			if isSIMDLevel(level) {
				// Again with the options the input picks.
				if b, err = d.Encode(dstG.Slice(MaxEncodedLen(len(src)), true), src, level, fuzzEncodeOpts(crc32.ChecksumIEEE(src))...); err != nil {
					t.Fatal(err)
				}
				testPhraseCheck(t, d, src, b, level)
			}
			if level <= LevelBalanced && level != LevelUncompressed {
				if g, a, ge, ae := testDict5Blocks(d, src, level); ge != ae || !bytes.Equal(g, a) {
					t.Fatalf("level %d: %d bytes with the Go encoder, %d with the assembly encoder", level, len(g), len(a))
				}
			}
		}
	})
}

// FuzzDictEncodeContent encodes blocks after the content of dictionaries, at every level with any table setup,
// and decodes them. The assembly SIMD parsers must encode as the Go parsers, and so must the assembly encoders
// of setup B.
func FuzzDictEncodeContent(f *testing.F) {
	content := testDictRecords(1, 4<<10)
	f.Add(content, testDictRecords(2, 2<<10), 100, uint8(0))
	f.Add(content, content[1000:3000], -1, uint8(2))
	f.Add(content[:20], bytes.Repeat([]byte("ab"), 100), 19, uint8(3))
	f.Add([]byte{}, []byte("no content, so type 0"), 0, uint8(1))
	// From the repeat position on.
	f.Add(content, content[3000:], 3001, uint8(1))
	// Setup B, also above its default size.
	f.Add(content, testDictRecords(4, 20<<10), 1000, uint8(dictSetupB))

	// TestDictEncode has the larger blocks.
	const maxSize = 64 << 10
	dstG := fuzzGuard(f, MaxEncodedLen(maxSize))
	f.Fuzz(func(t *testing.T, content, src []byte, repeat int, setup uint8) {
		if len(content) > MaxDictContentSize || len(src) > maxSize {
			return
		}
		// Negative positions are none.
		d, err := NewDict(content, repeat%(len(content)+1)-1)
		if err != nil {
			t.Fatal(err)
		}
		defer func(s int) { dictSetup = s }(dictSetup)
		defer func(asm bool) { simdEncAsm = asm }(simdEncAsm)
		dictSetup = int(setup % 5)
		for _, level := range testDictAllLevels {
			// With -race, Ultra pools drop their tables.
			if (level == LevelUltra || level == LevelUltraSIMD) && race.Enabled {
				continue
			}
			// Writes past MaxEncodedLen fault.
			b, err := d.Encode(dstG.Slice(MaxEncodedLen(len(src)), true), src, level)
			if err != nil {
				t.Fatal(err)
			}
			testDictCheck(t, d, src, b, level)
			if hasAsm && testDictAsmLevel(level) {
				simdEncAsm = false
				g, _ := d.Encode(nil, src, level)
				simdEncAsm = true
				if !bytes.Equal(g, b) {
					t.Fatalf("level %d: %d bytes with the Go parsers, %d with the assembly parsers", level, len(g), len(b))
				}
			}
			if level >= LevelSuperFast && level <= LevelBalanced && (setup%5 == dictSetupB || setup%5 == dictSetupDefault) {
				if g, a := testDictBBlocks(d, src, level); !bytes.Equal(g, a) {
					t.Fatalf("level %d: %d bytes with the Go encoder of setup B, %d with the assembly encoder", level, len(g), len(a))
				}
			}
			// Again with the options the input picks, after the checks that use b, as this encodes into the same memory.
			if isSIMDLevel(level) {
				bo, err := d.Encode(dstG.Slice(MaxEncodedLen(len(src)), true), src, level, fuzzEncodeOpts(crc32.ChecksumIEEE(src))...)
				if err != nil {
					t.Fatal(err)
				}
				testDictCheck(t, d, src, bo, level)
			}
		}
	})
}
