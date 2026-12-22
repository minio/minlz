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
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"flag"
	"fmt"
	"io"
	"math"
	"math/big"
	"math/rand"
	"path/filepath"
	"reflect"
	"runtime"
	"runtime/debug"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/klauspost/compress/s2"
	"github.com/minio/minlz/internal/pivco"
	"github.com/minio/minlz/internal/race"
	"github.com/minio/minlz/internal/reference"
)

func TestEncodeHuge(t *testing.T) {
	data := make([]byte, MaxBlockSize)
	for level := LevelFastest; level <= LevelUltraSIMD; level++ {
		t.Run(fmt.Sprintf("level%d", level), func(t *testing.T) {
			comp, err := Encode(make([]byte, MaxEncodedLen(len(data))), data, level)
			if err != nil {
				t.Fatal(err)
			}
			decoded, err := Decode(nil, comp)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(data, decoded) {
				t.Fatal("block decoder mismatch")
			}
			if mel := MaxEncodedLen(len(data)); len(comp) > mel {
				t.Fatalf("MaxEncodedLen Exceed: input: %d, mel: %d, got %d", len(data), mel, len(comp))
			}
		})
	}
}

func TestEncodeHugeS2(t *testing.T) {
	// Test we fall back correctly.
	data := bytes.Repeat([]byte("a"), MaxBlockSize*2)
	comp := s2.Encode(make([]byte, s2.MaxEncodedLen(len(data))), data)
	decoded, err := Decode(nil, comp)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(data, decoded) {
		t.Fatal("block decoder mismatch")
	}
	if mel := s2.MaxEncodedLen(len(data)); len(comp) > mel {
		t.Fatalf("MaxEncodedLen Exceed: input: %d, mel: %d, got %d", len(data), mel, len(comp))
	}
}

// TestEncodeLongMatch checks that a block consisting of a single long match is
// not rejected as incompressible. Sizes cover the 64K and the general encoders.
func TestEncodeLongMatch(t *testing.T) {
	for _, size := range []int{60000, 1 << 20} {
		data := bytes.Repeat([]byte("abcdefghij"), size/10)
		for _, level := range []int{LevelSuperFast, LevelFastest, LevelBalanced, LevelSmallest} {
			asm, err := Encode(nil, data, level)
			if err != nil {
				t.Fatal(err)
			}
			for name, comp := range map[string][]byte{"go": encodeGo(nil, data, level), "asm": asm} {
				if len(comp) > 1024 {
					t.Errorf("%s, level %d, size %d: not compressed, got %d bytes", name, level, len(data), len(comp))
					continue
				}
				decoded, err := Decode(nil, comp)
				if err != nil {
					t.Errorf("%s, level %d, size %d: %v", name, level, len(data), err)
					continue
				}
				if !bytes.Equal(data, decoded) {
					t.Errorf("%s, level %d, size %d: decode mismatch", name, level, len(data))
				}
			}
		}
	}
}

func TestSizes(t *testing.T) {
	// Test emitting all lengths and their corresponding size functions.
	for i := 4; i < MaxBlockSize; i++ {
		var tmp [16]byte
		gotShort := emitCopySize(10, i)
		wantShort := emitCopy(tmp[:], 10, i)
		if gotShort != wantShort {
			t.Errorf("emitCopySize(10, %d): got %d, want %d", i, gotShort, wantShort)
		}
		gotMed := emitCopySize(4000, i)
		wantMed := emitCopy(tmp[:], 4000, i)
		if gotMed != wantMed {
			t.Errorf("emitCopySize(4000, %d): got %d, want %d", i, gotMed, wantMed)
		}
		gotLong := emitCopySize(70000, i)
		wantLong := emitCopy(tmp[:], 70000, i)
		if gotLong != wantLong {
			t.Errorf("emitCopySize(70000, %d): got %d, want %d", i, gotLong, wantLong)
		}
		gotRepeat := emitRepeatSize(i)
		wantRepeat := emitRepeat(tmp[:], i)
		if gotRepeat != wantRepeat {
			t.Errorf("emitCopySize(%d): got %d, want %d", i, gotRepeat, wantRepeat)
		}
	}
}

func TestEmitters(t *testing.T) {
	// The longest operations are 11 bytes, and the assembly emitters store a byte past them (see emitCopy).
	// tmp is on the heap, so a store past it changes another object.
	var tmp [12]byte
	lFactor := 1.01
	if testing.Short() {
		lFactor = 1.5
	}
	t.Run("copy1", func(t *testing.T) {
		for off := 1; off <= 1024; off++ {
			if t.Failed() {
				t.Log("off:", off-1)
				return
			}
			for l := 4; l <= 273; l++ {
				n := emitCopy(tmp[:], off, l)
				in := tmp[:n]
				s := 0
				gotTag, wantTag := in[0]&3, byte(tagCopy1)
				if gotTag != wantTag {
					t.Errorf("tag mismatch: want %d, got %d (off: %d, ml: %d)", wantTag, gotTag, off, l)
					break
				}
				length := int(in[0]) >> 2 & 15
				offset := int(binary.LittleEndian.Uint16(in[:])>>6) + 1
				if length == 15 {
					length = int(in[2]) + 18
					s += 3
				} else {
					length += 4
					s += 2
				}
				if length != l {
					t.Errorf("length mismatch: want %d, got %d", l, length)
				}
				if offset != off {
					t.Errorf("offset mismatch: want %d, got %d", off, offset)
				}
				if s != n {
					t.Errorf("output length mismatch: want %d, got %d", s, n)
				}
			}
		}
	})

	t.Run("copy2", func(t *testing.T) {
		for off := 1025; off <= maxCopy2Offset; off += 100 {
			if t.Failed() {
				t.Log("off:", off-1)
				return
			}
			for ml := 4; ml <= 1<<24; ml = int(float64(ml)*lFactor + 1) {
				// t.Run(fmt.Sprintf("len%d-o%d-lits%d", l, off, len(lits)), func(t *testing.T) {
				n := emitCopy(tmp[:], off, ml)
				in := tmp[:n]
				s := 0

				gotTag, wantTag := in[0]&3, byte(tagCopy2)
				if gotTag != wantTag {
					t.Errorf("tag mismatch: want %d, got %d", wantTag, gotTag)
					return
				}
				length := int(in[0]) >> 2
				offset := int(uint32(in[1]) | uint32(in[2])<<8)
				if length <= 60 {
					length += 4
					s += 3
				} else {
					switch length {
					case 61:
						length = int(in[3]) + 64
						s += 4
					case 62:
						length = int(in[3]) | int(in[4])<<8 + 64
						s += 5
					case 63:
						length = int(in[3]) | int(in[4])<<8 | int(in[5])<<16 + 64
						s += 6
					}
				}
				offset += minCopy2Offset

				if length != ml {
					t.Errorf("length mismatch: want %d, got %d", ml, length)
				}
				if offset != off {
					t.Errorf("offset mismatch: want %d, got %d", off, offset)
				}
				if s != n {
					t.Errorf("length mismatch: want %d, got %d", n, s)
				}
			}
		}
	})

	t.Run("copy2-lits", func(t *testing.T) {
		lits := []byte{1}
		for ; len(lits) <= maxCopy2Lits; lits = append(lits, byte(len(lits)+1)) {
			for off := minCopy2Offset; off <= maxCopy2Offset; off += 100 {
				if t.Failed() {
					t.Log("off:", off-1)
					return
				}
				for l := 4; l <= 11; l++ {
					// t.Run(fmt.Sprintf("len%d-o%d-lits%d", l, off, len(lits)), func(t *testing.T) {
					n := emitCopyLits2(tmp[:], lits, off, l)
					in := tmp[:n]

					gotTag, wantTag := in[0]&3, byte(tagCopy2Fused)
					if gotTag != wantTag {
						t.Errorf("tag mismatch: want %d, got %d", wantTag, gotTag)
						return
					}
					if in[0]&4 != 0 {
						t.Errorf("copy3 bit was set: 0x%x", in)
						return
					}

					value := in[0] >> 3
					// Read 2 byte offset of copy.
					offset := int(uint32(in[1]) | uint32(in[2])<<8)
					// Add 1 to offset.
					offset += 64

					// Literal length is lowest 2 bits
					litLength := int(value&3) + 1

					// Copy Length is above that + 4
					copyLength := int(value>>2) + 4

					if copyLength != l {
						t.Errorf("copy length mismatch: want %d, got %d", l, copyLength)
					}
					if offset != off {
						t.Errorf("offset mismatch: want %d, got %d", off, offset)
					}
					if litLength != len(lits) {
						t.Errorf("literal length mismatch: want %d, got %d", len(lits), litLength)
					}
					wantN := 3 + len(lits)
					if n != wantN {
						t.Errorf("n mismatch: want %d, got %d", wantN, n)
						return
					}
					for i := range lits {
						if in[3+i] != lits[i] {
							t.Errorf("lit (pos %d) mismatch: want %d, got %d", i, lits[i], in[3+i])
						}
					}
					//})
				}
			}
		}
	})
	t.Run("copy2-lits+repeat", func(t *testing.T) {
		lits := []byte{1}
		for ; len(lits) <= maxCopy2Lits; lits = append(lits, byte(len(lits)+1)) {
			for off := minCopy2Offset; off <= maxCopy2Offset; off += 100 {
				if t.Failed() {
					t.Log("off:", off-1)
					return
				}
				for l := 12; l <= 1<<24; l = int(float64(l)*lFactor + 1) {
					// t.Run(fmt.Sprintf("len%d-o%d-lits%d", l, off, len(lits)), func(t *testing.T) {
					var n int
					n = emitCopyLits2(tmp[:], lits, off, l)
					in := tmp[:n]

					gotTag, wantTag := in[0]&3, byte(tagCopy2Fused)
					if gotTag != wantTag {
						t.Errorf("tag mismatch: want %d, got %d", wantTag, gotTag)
						return
					}
					if in[0]&4 != 0 {
						t.Errorf("copy3 bit was set: 0x%x", in)
						return
					}

					value := in[0] >> 3

					// Read 2 byte offset of copy.
					offset := int(uint32(in[1]) | uint32(in[2])<<8)
					// Add 1 to offset.
					offset += 64

					// Literal length is lowest 2 bits
					litLength := int(value&3) + 1

					// Copy Length is above that + 4
					copyLength := int(value>>2) + 4

					if copyLength != 11 {
						t.Errorf("copy length mismatch: want %d, got %d", 11, copyLength)
					}
					if offset != off {
						t.Errorf("offset mismatch: want %d, got %d", off, offset)
					}
					if litLength != len(lits) {
						t.Errorf("literal length mismatch: want %d, got %d", len(lits), litLength)
					}
					wantN := 3 + len(lits) + emitRepeatSize(l-11)
					if n != wantN {
						t.Errorf("n mismatch: want %d, got %d", wantN, n)
						return
					}
					for i := range lits {
						if in[3+i] != lits[i] {
							t.Errorf("lit (pos %d) mismatch: want %d, got %d", i, lits[i], in[3+i])
						}
					}
					// Check the emitted repeat
					{
						l := l - 11 // 11 already emitted
						in := in[3+len(lits):]
						n -= 3 + len(lits)
						s := 0
						gotTag, wantTag := in[0]&7, byte(tagRepeat)
						if gotTag != wantTag {
							t.Errorf("tag mismatch: want %d, got %d", wantTag, gotTag)
							return
						}
						lengthTmp := int(in[0]) >> 3
						var length int
						switch lengthTmp {
						case 29:
							if n < 2 {
								t.Fatal("len", l, "size", n)
							}
							length = int(in[1]) + 30
							s += 2
						case 30:
							if n < 3 {
								t.Fatal("len", l, "size", n)
							}
							length = int(in[1]) + int(in[2])<<8 + 30
							s += 3
						case 31:
							if n < 4 {
								t.Fatal("len", l, "size", n)
							}
							length = int(in[1]) + int(in[2])<<8 + int(in[3])<<16 + 30
							s += 4
						default:
							length = lengthTmp + 1
							s++
						}
						if length != l {
							t.Errorf("length mismatch: want %d, got %d", l, length)
						}
						if s != n {
							t.Errorf("output length mismatch: want %d, got %d", s, n)
						}
					}
					//})
				}
			}
		}
	})
	t.Run("copy3", func(t *testing.T) {
		var lits []byte
		for ; len(lits) <= maxCopy3Lits; lits = append(lits, byte(len(lits)+1)) {
			for off := maxCopy2Offset + 1; off <= maxCopy3Offset; off *= 2 {
				if t.Failed() {
					t.Log("off:", off-1, "lits:", len(lits))
					return
				}

				for l := 4; l <= 1<<24; l = int(float64(l)*lFactor + 1) {
					var n int
					if len(lits) > 0 {
						n = emitCopyLits3(tmp[:], lits, off, l)
					} else {
						n = emitCopy(tmp[:], off, l)
					}
					in := tmp[:n]
					s := 0
					gotTag, wantTag := in[0]&7, byte(tagCopy3)
					if gotTag != wantTag {
						t.Errorf("tag mismatch: want %d, got %d (off: %d, ml: %d, ll: %d)", wantTag, gotTag, off, l, len(lits))
						break
					}

					length := int(binary.LittleEndian.Uint16(in)>>5) & 63
					offset := int(binary.LittleEndian.Uint32(in)>>11) + minCopy3Offset

					if length <= 60 {
						length += 4
						s += 4
					} else {
						switch length {
						case 61:
							length = int(in[4]) + minCopy3Length
							s += 5
						case 62:
							length = int(in[4]) | int(in[5])<<8 + minCopy3Length
							s += 6
						case 63:
							length = int(in[4]) | int(in[5])<<8 | int(in[6])<<16 + minCopy3Length
							s += 7
						}
					}

					nlits := int(in[0] >> 3 & 3)
					if nlits != len(lits) {
						t.Error("corrupt: lits size want", lits, "got", nlits)
						return
					}
					if nlits > 0 {
						if !bytes.Equal(lits, in[s:s+nlits]) {
							t.Error("corrupt: lits", lits[:nlits], in[s:s+nlits])
						}
						s += nlits
					}

					if length != l {
						t.Errorf("length mismatch: want %d, got %d", l, length)
					}
					if offset != off {
						t.Errorf("offset mismatch: want %d, got %d", off, offset)
					}
					if s != n {
						t.Errorf("length mismatch: want %d, got %d", n, s)
					}
				}
			}
		}
	})
	t.Run("repeat", func(t *testing.T) {
		for l := 1; l <= MaxBlockSize; l++ {
			if t.Failed() {
				return
			}

			n := emitRepeat(tmp[:], l)
			in := tmp[:n]
			s := 0
			gotTag, wantTag := in[0]&7, byte(tagRepeat)
			if gotTag != wantTag {
				t.Errorf("tag mismatch: want %d, got %d", wantTag, gotTag)
				break
			}
			lengthTmp := int(in[0]) >> 3
			var length int
			switch lengthTmp {
			case 29:
				if n < 2 {
					t.Fatal("len", l, "size", n)
				}
				length = int(in[1]) + 30
				s += 2
			case 30:
				if n < 3 {
					t.Fatal("len", l, "size", n)
				}
				length = int(in[1]) + int(in[2])<<8 + 30
				s += 3
			case 31:
				if n < 4 {
					t.Fatal("len", l, "size", n)
				}
				length = int(in[1]) + int(in[2])<<8 + int(in[3])<<16 + 30
				s += 4
			default:
				length = lengthTmp + 1
				s++
			}
			if length != l {
				t.Errorf("length mismatch: want %d, got %d", l, length)
			}
			if s != n {
				t.Errorf("output length mismatch: want %d, got %d", s, n)
			}
		}
	})
	t.Run("literals", func(t *testing.T) {
		in := make([]byte, MaxBlockSize)
		for i := range in {
			in[i] = byte(i)
		}
		dst := make([]byte, MaxEncodedLen(MaxBlockSize))
		for l := 1; l <= MaxBlockSize; l++ {
			for i := range dst {
				dst[i] = 0
			}
			n := emitLiteral(dst, in[:l])
			gotData := dst[n-l : n] // Data
			if !bytes.Equal(gotData, in[:l]) {
				t.Fatalf("data not copied %v != %v", len(gotData), len(in[:l]))
			}
			gotTag := dst[:n-l] // Remove data.
			t.Log(l, "->", gotTag)
			v := uint32(gotTag[0])
			tag := v & 3
			if v&4 == 1 {
				t.Fatal("Got repeat flag set")
			}
			value := v >> 3
			var length uint32
			switch tag {
			case 0:
				// Literal tag
				switch {
				case value < 29:
					// Length is in value
					length = value + 1
				case value == 29:
					// 1 byte length
					length = uint32(gotTag[1])
					// Add base offset
					length += 30
				case value == 30:
					// 2 byte length
					length = uint32(binary.LittleEndian.Uint16(gotTag[1:]))
					// Add base offset
					length += 30
				case value == 31:
					// 3 byte length
					length = uint32(gotTag[1]) + uint32(gotTag[2])<<8 + uint32(gotTag[3])<<16
					// Add base offset
					length += 30
				default:
					t.Errorf("got fused tag %d", value)
				}
			default:
				t.Errorf("got tag %d", tag)
			}
			if uint32(l) != length {
				t.Errorf("length mismatch: want %d, got %d", l, length)
			}
			if l > 50 {
				l *= 2
			}
		}
	})
}

// TestEncodeRandomStored checks that every level stores random input as an
// uncompressed block. An encoder that starts emitting compressed blocks for
// it has regressed, and would also slow decoding of incompressible data.
func TestEncodeRandomStored(t *testing.T) {
	rng := rand.New(rand.NewSource(0))
	for _, size := range []int{100, 1000, 10000, 100000, 1000000} {
		src := make([]byte, size)
		rng.Read(src)
		want := encodeUncompressed(nil, src)
		for _, level := range append([]int{LevelSuperFast, LevelFastest, LevelBalanced, LevelSmallest, LevelUltra}, simdLevels...) {
			t.Run(fmt.Sprintf("%d/level%d", size, level), func(t *testing.T) {
				got, err := Encode(nil, src, level)
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(got, want) {
					t.Errorf("encoded to %d bytes, want a %d byte stored block", len(got), len(want))
				}
			})
		}
	}
}

// updateEncodeGolden regenerates the digests in encodeAsmGolden. Run it on
// amd64 -- that is the architecture the digests are defined to describe -- and
// paste the printed map back into this file:
//
//	GOARCH=amd64 go test -v -run TestEncodeAsmGolden -minlz.update-encode-golden ./
var updateEncodeGolden = flag.Bool("minlz.update-encode-golden", false,
	"print regenerated encodeAsmGolden digests instead of checking them")

// encodeAsmInput is one deterministic input shape. The assembly dispatch in
// encode_asm.go picks a differently-sized encoder at each of 1K, 4K, 16K, 64K,
// 512K and 2M, so the sizes below sit on both sides of every one of those
// boundaries: each of the seven lowered variants per family gets at least one
// digest, and off-by-one in the dispatch itself would move an input to a
// different variant and change its digest.
type encodeAsmInput struct {
	name string
	size int
	gen  func(rng *rand.Rand, size int) []byte
}

func genEncRepeats(_ *rand.Rand, size int) []byte {
	pattern := []byte("the quick brown fox jumps over the lazy dog. ")
	out := make([]byte, 0, size+len(pattern))
	for len(out) < size {
		out = append(out, pattern...)
	}
	return out[:size]
}

func genEncText(rng *rand.Rand, size int) []byte {
	words := []string{
		"lorem", "ipsum", "dolor", "sit", "amet", "consectetur", "adipiscing",
		"elit", "sed", "do", "eiusmod", "tempor", "incididunt", "ut", "labore",
	}
	out := make([]byte, 0, size+16)
	for len(out) < size {
		out = append(out, words[rng.Intn(len(words))]...)
		out = append(out, ' ')
	}
	return out[:size]
}

func genEncRandom(rng *rand.Rand, size int) []byte {
	out := make([]byte, size)
	rng.Read(out)
	return out
}

// genEncMixed alternates incompressible and compressible runs, which is what
// exercises the encoders' skip heuristics; neither uniform extreme does.
func genEncMixed(rng *rand.Rand, size int) []byte {
	const run = 4 << 10
	out := make([]byte, 0, size+2*run)
	for len(out) < size {
		noise := make([]byte, run)
		rng.Read(noise)
		out = append(out, noise...)
		out = append(out, genEncRepeats(rng, run)...)
	}
	return out[:size]
}

var encodeAsmInputs = []encodeAsmInput{
	// 1K class.
	{"repeats-1k", 1 << 10, genEncRepeats},
	// 4K class.
	{"text-1k-plus-1", 1<<10 + 1, genEncText},
	{"text-4k", 4 << 10, genEncText},
	// 16K class.
	{"mixed-4k-plus-1", 4<<10 + 1, genEncMixed},
	{"text-16k", 16 << 10, genEncText},
	// 64K class. random-64k encodes to a stored block at every level, which
	// pins the "nothing to gain" exit rather than an encoder.
	{"text-16k-plus-1", 16<<10 + 1, genEncText},
	{"text-32k", 32 << 10, genEncText},
	{"text-64k-minus-1", 64<<10 - 1, genEncText},
	{"random-64k", 64 << 10, genEncRandom},
	// 512K class.
	{"text-64k-plus-1", 64<<10 + 1, genEncText},
	{"repeats-256k", 256 << 10, genEncRepeats},
	{"mixed-256k", 256 << 10, genEncMixed},
	{"mixed-512k", 512 << 10, genEncMixed},
	// 2M class.
	{"text-512k-plus-1", 512<<10 + 1, genEncText},
	{"text-1m", 1 << 20, genEncText},
	{"mixed-2m", 2 << 20, genEncMixed},
	// Largest class, up to the 8M block limit.
	{"mixed-2m-plus-1", 2<<20 + 1, genEncMixed},
}

var encodeAsmLevels = []struct {
	name  string
	level int
}{
	{"SuperFast", LevelSuperFast},
	{"Fastest", LevelFastest},
	{"Balanced", LevelBalanced},
	{"Smallest", LevelSmallest},
	{"Ultra", LevelUltra},
}

// TestEncodeAsmGolden pins the assembly encoders' output to digests recorded on
// amd64, so that any architecture producing different bytes fails here.
//
// This is what makes "arm64 encodes identically to amd64" a checked property
// rather than a claim. It matters because arm64's encoders are not written for
// the architecture: they are lowered from the same avo program that produces
// the amd64 ones, and a lowering bug can perfectly well yield output that is
// valid, decodes correctly, and is simply different. Round-trip tests pass in
// that case; this one does not.
//
// Note that comparing the assembly against the pure-Go encoders would not work:
// they are independent implementations and legitimately disagree on amd64
// today. The reference here is amd64's assembly, not Go's.
//
// If a legitimate encoder change makes this fail, regenerate with
// -minlz.update-encode-golden on amd64 rather than weakening the test.
func TestEncodeAsmGolden(t *testing.T) {
	if !hasAsm {
		t.Skip("no assembly encoders in this build; digests describe the assembly")
	}

	got := make(map[string]string, len(encodeAsmInputs)*len(encodeAsmLevels))
	for _, in := range encodeAsmInputs {
		for _, lv := range encodeAsmLevels {
			// LevelUltra takes seconds a MB with -race.
			if lv.level == LevelUltra && race.Enabled && in.size > 64<<10 {
				continue
			}
			key := in.name + "/" + lv.name
			t.Run(key, func(t *testing.T) {
				src := in.gen(rand.New(rand.NewSource(1)), in.size)
				enc, err := Encode(nil, src, lv.level)
				if err != nil {
					t.Fatalf("Encode: %v", err)
				}
				sum := sha256.Sum256(enc)
				got[key] = hex.EncodeToString(sum[:])

				// Catches the case where every architecture is wrong the same
				// way, which a digest comparison alone would not. Runs before
				// the regeneration return so a broken encoder cannot mint new
				// digests.
				dec, err := Decode(nil, enc)
				if err != nil {
					t.Fatalf("Decode: %v", err)
				}
				if !bytes.Equal(dec, src) {
					t.Fatalf("round trip differs from input at offset %d", matchLen(dec, src))
				}

				if *updateEncodeGolden {
					return
				}
				want, ok := encodeAsmGolden[key]
				if !ok {
					t.Fatalf("no golden digest for %q; regenerate on amd64", key)
				}
				if got[key] != want {
					t.Errorf("encoded output differs from the amd64 reference\n got %s (%d bytes)\nwant %s",
						got[key], len(enc), want)
				}
			})
		}
	}

	if *updateEncodeGolden {
		keys := make([]string, 0, len(got))
		for k := range got {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		out := &bytes.Buffer{}
		fmt.Fprintf(out, "var encodeAsmGolden = map[string]string{\n")
		for _, k := range keys {
			fmt.Fprintf(out, "\t%q: %q,\n", k, got[k])
		}
		fmt.Fprintf(out, "}\n")
		t.Log("regenerated digests:\n" + out.String())
	}
}

// encodeAsmGolden holds SHA-256 digests of the assembly encoders' output,
// recorded on amd64. Regenerate with -minlz.update-encode-golden; see
// TestEncodeAsmGolden.
var encodeAsmGolden = map[string]string{
	"mixed-256k/Balanced":        "88eb1b8821ea17746df83c4a477807a9d7b7080bc502466d2d6bd942a340b553",
	"mixed-256k/Fastest":         "2088948cf5d7865d07c32a0c0ac506789b7d08f85af427371749460fe63d260c",
	"mixed-256k/Smallest":        "e9a5609bf0982c7b843b255ed5b34d6516002f8b4291f3a861c5512529281b0b",
	"mixed-256k/SuperFast":       "c791b630dacc6738a8305bf5f5f3464d9b87c273d1720482d226b72c1cbe7044",
	"mixed-256k/Ultra":           "905a14391145890aedf372a78f47651c534f2f47ee6dd212bebc414452360c6e",
	"mixed-2m-plus-1/Balanced":   "ff0bc3d149572df2288370f113449f2a72f732c75e83fb3d7b1d98df8bc9744f",
	"mixed-2m-plus-1/Fastest":    "9faef2f77223b35d770f4eb8c58bac081af3cecb9cd22f399d8c1e6354d15676",
	"mixed-2m-plus-1/Smallest":   "40be3fcec7096111a53027124e6dd5da7085f389cc86d5c56f3292ec1d5db461",
	"mixed-2m-plus-1/SuperFast":  "6e7206fea57164befa6298c17d5211dc0735c32a89e8d460166833a41ba3c8ae",
	"mixed-2m-plus-1/Ultra":      "a58846c5c3295662dcf3721c29651874d571266666964f5de0a3350c3d3acebf",
	"mixed-2m/Balanced":          "3bb0957e9fb47a8d003f2a09038feab8bf91993692063cec9fc00c6d3b87a11e",
	"mixed-2m/Fastest":           "089783e04b4175e26b5caf86664699cb59fd2b4e67cd8e150d46a7a342d70c27",
	"mixed-2m/Smallest":          "12383e2d0e98ebcbd02daa488b06b11cf8c6e6939664dad0bafabbaf81c7c5d3",
	"mixed-2m/SuperFast":         "7211bdd7b5318b5d630435190225495916c83814ef7d67df240c90706770b4a0",
	"mixed-2m/Ultra":             "957bbc27591fbf6d47885492d60dc21b68572b3c0f32ce90e81400e5c6b5388e",
	"mixed-4k-plus-1/Balanced":   "d92e19219bf5eb51eed40815fc9acb3de11b3e0a02dae641afd8d10e2819315f",
	"mixed-4k-plus-1/Fastest":    "d92e19219bf5eb51eed40815fc9acb3de11b3e0a02dae641afd8d10e2819315f",
	"mixed-4k-plus-1/Smallest":   "d92e19219bf5eb51eed40815fc9acb3de11b3e0a02dae641afd8d10e2819315f",
	"mixed-4k-plus-1/SuperFast":  "d92e19219bf5eb51eed40815fc9acb3de11b3e0a02dae641afd8d10e2819315f",
	"mixed-4k-plus-1/Ultra":      "d92e19219bf5eb51eed40815fc9acb3de11b3e0a02dae641afd8d10e2819315f",
	"mixed-512k/Balanced":        "8896ff57577dea25d32d65b4a7045536b79df45c0b0ef2b12279b499df289610",
	"mixed-512k/Fastest":         "d31b18b26622609d0d44208f9c689f8f8bf48bee24a18ed1086a5d7ce3b4b774",
	"mixed-512k/Smallest":        "f46e44a05b1f56988f06a33220a76977a451e658e625e7612fd91c5c8618d92c",
	"mixed-512k/SuperFast":       "305fb72ce261ae717844f3ffaa5e423dbdfe084e771944c76de354342be7a950",
	"mixed-512k/Ultra":           "b6e16b1a155ed93ffb494e18ed137b539c3162c0a2e2da7694821b8305d9df81",
	"random-64k/Balanced":        "07a6b7ac3df0b1f79dec447dddcb369b04d3a060fd56e221456793aee2bfbd93",
	"random-64k/Fastest":         "07a6b7ac3df0b1f79dec447dddcb369b04d3a060fd56e221456793aee2bfbd93",
	"random-64k/Smallest":        "07a6b7ac3df0b1f79dec447dddcb369b04d3a060fd56e221456793aee2bfbd93",
	"random-64k/SuperFast":       "07a6b7ac3df0b1f79dec447dddcb369b04d3a060fd56e221456793aee2bfbd93",
	"random-64k/Ultra":           "07a6b7ac3df0b1f79dec447dddcb369b04d3a060fd56e221456793aee2bfbd93",
	"repeats-1k/Balanced":        "0482adbd31ccf6e8f254881c382d962ead21337a09ef23c18125ea655f2528bd",
	"repeats-1k/Fastest":         "964eb2bd11e018d68395a283a07d65e130b177956710cb408aaa92b6d5af9455",
	"repeats-1k/Smallest":        "0482adbd31ccf6e8f254881c382d962ead21337a09ef23c18125ea655f2528bd",
	"repeats-1k/SuperFast":       "997c39d7860da6da0bcb8d831699dff7fa71d1e5f0986e8c3519c98a587caa3c",
	"repeats-1k/Ultra":           "cf37a07096a941581655473dd1dd0a5117ceb464a36ad6ee89fad1d2cdcd29bf",
	"repeats-256k/Balanced":      "c3d0852c7f7c6d62e008af056ae1c4366d5b8a860a96ffed41a6c47d8be84424",
	"repeats-256k/Fastest":       "c3d0852c7f7c6d62e008af056ae1c4366d5b8a860a96ffed41a6c47d8be84424",
	"repeats-256k/Smallest":      "57cc0ed085f598119fb2bd335c1607da3b85fd1d5595bde16edc42913e67193d",
	"repeats-256k/SuperFast":     "57cc0ed085f598119fb2bd335c1607da3b85fd1d5595bde16edc42913e67193d",
	"repeats-256k/Ultra":         "c3d0852c7f7c6d62e008af056ae1c4366d5b8a860a96ffed41a6c47d8be84424",
	"text-16k-plus-1/Balanced":   "1248ee486bdaa1ebc8aa154a7e8b8217adac1332a1de26423c894e8febac7dd2",
	"text-16k-plus-1/Fastest":    "d7ff7038b200007baf6a21e8316663eb8121a23a0eea87b9f417aeacb09dd1ec",
	"text-16k-plus-1/Smallest":   "d2f63012bf40743eb513c1009a3fb598cf4fd06fca7488014cdbd5b87169eb25",
	"text-16k-plus-1/SuperFast":  "e1efcd5a906f983afafa8f14774a225d64fa4019277d9d3a2f5e258e1b1692cc",
	"text-16k-plus-1/Ultra":      "4ddf976a96662cfce7a0de3571d956de20944934ff678397ddc16cabdc16731d",
	"text-16k/Balanced":          "927c03f7a52ab2fa0497e2729a75710fdcbabf91fec8391e250f12271af37ba4",
	"text-16k/Fastest":           "5229cfe90ce627ac3431e6a63d9253432f0ffc217319aa8d263825cbcfa41afd",
	"text-16k/Smallest":          "01f2178a6a736fe1587bf4a49114fda87164812848c5b635c112e39530a0e216",
	"text-16k/SuperFast":         "bc49a0717e5aba747d9e6acd437f5041b3e99bb6d56d46493a894f8916654cd9",
	"text-16k/Ultra":             "5796dc169fc30280677d4d2cdb8ddab5bea52b407cfb07f631ad0a6e7add5472",
	"text-1k-plus-1/Balanced":    "788291af88972f6cfd390f0def8d2ccb28781ba2466ccd44f4de97934a26c8bf",
	"text-1k-plus-1/Fastest":     "3fd425693515c343ba50b50c55b6c94266909abfda96bad24bbc5bee3f1bd41d",
	"text-1k-plus-1/Smallest":    "0eb95f5f8c422759d384cd1bed9b38399945c3c552ac30a7de08cdd0f664996d",
	"text-1k-plus-1/SuperFast":   "107763edcd24c08c5b5cdea4da352f0b96f8c228564edf97adc206f715241e5d",
	"text-1k-plus-1/Ultra":       "5c122d52539dc6afcf8bd591f8a18a3b7b1c8cf16449553fc28cff542984e059",
	"text-1m/Balanced":           "52d3ff88576103c4b479d8b984f8d6388ef7328a2edc68bd70c23c65337acefb",
	"text-1m/Fastest":            "db0e947b1af146ebd54b1201cb61d440fadacd5b2492f84f7c3be061aefa663f",
	"text-1m/Smallest":           "6096d1b5acdc117201fa5be502a5b61f7e53d476eb16287c3ad890e0c3d2c298",
	"text-1m/SuperFast":          "00d894b3599a7447cae2cc2a643cf241707aa75bc23ea5e35ce11f9a150300a2",
	"text-1m/Ultra":              "271cc5f8f68b9d4ce0997a1b0406d5dc98b89b72b8cb569fc00c1a1ad1e75f21",
	"text-32k/Balanced":          "9f17bfdc675ade76a1865c64e2ccadadcf04514e810038520eb1f56c1ae18882",
	"text-32k/Fastest":           "5c95a5cbabccb2ae2034d865b044c7a749ef439016912597315ff9c241eb0101",
	"text-32k/Smallest":          "490cc695c4ae91643196549586dade8b565934ad77f73a9f2f6baefcd716a6bc",
	"text-32k/SuperFast":         "d308d5b7b84180e1a0781f08bef2eab61da262656a6c1f7cb972d6dd3506a40a",
	"text-32k/Ultra":             "813353f438a45d3b44aeeb148f03799b406ca22c7730e3902a26645a0a7c5a71",
	"text-4k/Balanced":           "29c090bda31bccf2fb787f37c1d86f7a51f13dad2b48a5bbc2d9a7804178f1d9",
	"text-4k/Fastest":            "c1d052ce98af5ab30512a33e8e8f4f1678c9fecc8055f1e15e7b203aef1d39ec",
	"text-4k/Smallest":           "ac63af233502931a3778a80746b6b4e273b44762dbcb201c5e0a49ecd1e45a62",
	"text-4k/SuperFast":          "51d0f51e7875c2e024248401392b8ab13e3fb552509314bc4086495156698e42",
	"text-4k/Ultra":              "79c72d2b0bd04de7dfe7c4f2e2ad87967a9f8b59305c22ea36c87d60681ffb30",
	"text-512k-plus-1/Balanced":  "b33b5689af334ba1322f7bb2dbd92681df1d39c6c7ea270fd9286b0ca5ed8fc3",
	"text-512k-plus-1/Fastest":   "90b7423aa6d7e167ba74d981a843dbfbca5bfc78b4ffff8516e7cc4973aa342c",
	"text-512k-plus-1/Smallest":  "fd86cf4e79c6430615d4e5c6be27e075f3a98a009837166099ef6bef3746d058",
	"text-512k-plus-1/SuperFast": "a7eec24ebab564f8ce24607d7b49a430f4f9e6b3e5fe55089cebe276d1bcbc81",
	"text-512k-plus-1/Ultra":     "62fcdf5d43d075294811b9d50aa5e45966130c58c72ca4255282c79f10eef8ec",
	"text-64k-minus-1/Balanced":  "cdfec76bf9cd97695555fbc22e7937492b1ae6f765cd50d69220ba263059ddcf",
	"text-64k-minus-1/Fastest":   "7c0faaa524b4a0c62a14be36210aec3460b60a30497859687afbbcd80f5904b0",
	"text-64k-minus-1/Smallest":  "c22078911e504bd3ccfcaa274a298a8c0fff529326e117fac13b7550babe7135",
	"text-64k-minus-1/SuperFast": "c2667cf412b18157a9d0e500d4bab685e19eb2b0f9608d8140757af5a4f70224",
	"text-64k-minus-1/Ultra":     "cfdb5dc568024e8785277830ab192778cb4e8dd9dc15d9e26bd2168c4ae42a3e",
	"text-64k-plus-1/Balanced":   "4c99619b199a3bdbafd28685b715d4c4da240a7b4eab54aa55b8a0a6fb3a6b60",
	"text-64k-plus-1/Fastest":    "ec9e4627c2cb5a69731cf088b3b10e248b94bdac2da8f27585829cf754ed001c",
	"text-64k-plus-1/Smallest":   "3d4fec4dfdf4a1a5352b98a810b25454212b38a3190f683be6ed5e8c0cfe8d49",
	"text-64k-plus-1/SuperFast":  "efbf13d66ad6482bf8a3e7d75f8dfce0016ffcf55f669b0087158c84f063fbde",
	"text-64k-plus-1/Ultra":      "f8b7c588c19a4363ed6aad93d426cc951dcc1c2dce007943089dc97739627a7d",
}

// TestEncodePoolsRoundTrip checks that every assembly encoder returns its
// scratch table to the pool it took it from, typed as that pool's Get expects,
// and to no other pool. A table handed to another family's pool makes that
// family's next Get fail its type assertion and allocate, while the family
// that lost it allocates on every call. Both happened on amd64 before
// encodeBlockFast's Put was pointed at encFastPools.
//
// sync.Pool does not promise that Get returns what Put stored, so this test
// uses the same guards as the standard library's own TestPool in
// $GOROOT/src/sync/pool_test.go, which asserts exactly that: GC is disabled,
// so nothing is evicted, and the test is skipped under the race detector,
// where Put randomly drops its argument. TestPool pins the P with an
// unexported runtime hook; GOMAXPROCS(1) does the same job here, since Put
// fills a per-P private slot that Get on another P cannot reach.
//
// Every pool is drained before each encode, so a correctly typed table left
// behind by an earlier test cannot stand in for one that went astray, and
// drained again after it to check where the table actually went.
func TestEncodePoolsRoundTrip(t *testing.T) {
	if !hasAsm {
		t.Skip("no assembly encoders in this build; the pure-Go encoders use no pools")
	}
	if race.Enabled {
		t.Skip("sync.Pool.Put randomly drops its argument under the race detector; this test's pool round-trip check cannot pass reliably there")
	}
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	defer debug.SetGCPercent(debug.SetGCPercent(-1))

	type family struct {
		name   string
		encode func(dst, src []byte) int
		pools  []sync.Pool
	}
	families := []family{
		{"fast", encodeBlockFast, encFastPools[:]},
		{"default", encodeBlock, encPools[:]},
		{"better", encodeBlockBetter, encBetterPools[:]},
	}
	type slot struct{ family, pool int }
	// drainAll empties every pool of every family and returns what each held.
	drainAll := func() map[slot][]any {
		held := make(map[slot][]any)
		for fi, f := range families {
			for i := range f.pools {
				for v := f.pools[i].Get(); v != nil; v = f.pools[i].Get() {
					held[slot{fi, i}] = append(held[slot{fi, i}], v)
				}
			}
		}
		return held
	}
	// One input size per dispatch class, with the pool index and table size
	// encode_asm.go uses for it, per family.
	classes := []struct {
		name  string
		size  int
		pool  [3]int // fast, default, better
		table [3]int
	}{
		{"1k", 1 << 10, [3]int{4, 6, 5}, [3]int{1024, 1024, 4608}},
		{"4k", 4 << 10, [3]int{3, 5, 4}, [3]int{2048, 2048, 10240}},
		{"16k", 16 << 10, [3]int{2, 4, 3}, [3]int{4096, 8192, 36864}},
		{"64k", 64 << 10, [3]int{1, 3, 2}, [3]int{8192, 16384, 73728}},
		{"512k", 512 << 10, [3]int{0, 2, 1}, [3]int{32768, 65536, 294912}},
		{"2m", 2 << 20, [3]int{0, 0, 0}, [3]int{32768, 131072, 589824}},
		{"8m", 2<<20 + 1, [3]int{5, 0, 0}, [3]int{65536, 131072, 589824}},
	}
	rng := rand.New(rand.NewSource(1))
	for fi, f := range families {
		for _, c := range classes {
			t.Run(f.name+"/"+c.name, func(t *testing.T) {
				src := genEncText(rng, c.size)
				dst := make([]byte, MaxEncodedLen(len(src)))
				drainAll()
				f.encode(dst, src)
				held := drainAll()

				target := slot{fi, c.pool[fi]}
				if len(held[target]) == 0 {
					t.Errorf("%s pool %d is empty after encoding: the table was returned somewhere else", f.name, target.pool)
				}
				want := reflect.PointerTo(reflect.ArrayOf(c.table[fi], reflect.TypeFor[byte]()))
				for s, vs := range held {
					for _, v := range vs {
						switch {
						case s != target:
							t.Errorf("%s pool %d received a %v; only %s pool %d should have",
								families[s.family].name, s.pool, reflect.TypeOf(v), f.name, target.pool)
						case reflect.TypeOf(v) != want:
							t.Errorf("%s pool %d holds %v, want %v", f.name, target.pool, reflect.TypeOf(v), want)
						}
					}
				}
			})
		}
	}
}

// mixedRuns builds total bytes of alternating incompressible and compressible
// runs of runLen each. Long runs are the point: the adaptive skip only grows
// past the clamp after a long stretch with no matches, so shapes with short
// noise runs cannot distinguish a clamped encoder from an unclamped one.
func mixedRuns(rng *rand.Rand, total, runLen int) []byte {
	words := []string{"lorem", "ipsum", "dolor", "sit", "amet", "consectetur"}
	out := make([]byte, 0, total+2*runLen)
	for len(out) < total {
		noise := make([]byte, runLen)
		rng.Read(noise)
		out = append(out, noise...)
		txt := make([]byte, 0, runLen+16)
		for len(txt) < runLen {
			txt = append(txt, words[rng.Intn(len(words))]...)
			txt = append(txt, ' ')
		}
		out = append(out, txt[:runLen]...)
	}
	return out[:total]
}

// TestBetterSkipClampMatchesAsm checks that the Go LevelBalanced encoder
// compresses mixed content as well as the assembly one does.
//
// The two use the same adaptive skip, and above 64KB both clamp it at 100.
// Before the Go side clamped, it lost 0.11%-0.27% of ratio on these shapes,
// because after a long matchless stretch the unclamped skip strides past the
// start of the next compressible region. The bound here is far tighter than
// that gap and far looser than the few bytes the two still differ by, so it
// fails if the clamp is removed and does not fail on incidental drift.
//
// Note the two encoders are not byte-identical and this does not require them
// to be -- they are independent implementations. Only the ratio is compared.
func TestBetterSkipClampMatchesAsm(t *testing.T) {
	if !hasAsm {
		t.Skip("no assembly encoder to compare against")
	}
	// 16KB runs are deliberately excluded: the skip only reaches ~128 there, so
	// the clamp barely binds and unrelated differences between the two
	// implementations dominate the comparison. 64KB and up is where the clamp
	// does real work, and is where the ratio gap closes to a few bytes.
	const tolerance = 0.0005 // 0.05%
	for _, runLen := range []int{64 << 10, 256 << 10} {
		src := mixedRuns(rand.New(rand.NewSource(1)), 4<<20, runLen)
		asm, err := Encode(nil, src, LevelBalanced)
		if err != nil {
			t.Fatalf("Encode: %v", err)
		}
		go_ := encodeGo(nil, src, LevelBalanced)
		excess := float64(len(go_)-len(asm)) / float64(len(asm))
		if excess > tolerance {
			t.Errorf("noise runs of %d bytes: Go output %d bytes vs assembly %d, %+.3f%% worse (tolerance %+.3f%%) -- is the skip clamp still in encodeBlockBetterGo?",
				runLen, len(go_), len(asm), 100*excess, 100*tolerance)
		}
	}
}

// buildMaxOffsetBoundary places a hash1/hash2 match at offset maxCopy3Offset+delta.
// See https://github.com/minio/minlz/issues/75
func buildMaxOffsetBoundary(seed int64, delta int) []byte {
	const M = maxCopy3Offset
	p := 9
	q := p + M + delta
	n := q + 4096
	rng := rand.New(rand.NewSource(seed))
	src := make([]byte, n)
	rng.Read(src)
	// Regular short matches keep nextEmit close, so the skip step stays small.
	for i := 2000; i+128 < n; i += 128 {
		copy(src[i+64:i+128], src[i+64-1000:i+128-1000])
	}
	copy(src[q-202:q-2], src[q-1202:q-1002])
	marker := []byte("\xfeSeNtInL")
	copy(src[p:], marker)
	copy(src[q:], marker)
	src[q-2] = src[q-1002] ^ 0xff
	src[q-1] = src[p-1] ^ 0xff
	// Keep the marker's hash bucket holding p: scrub colliding filler windows.
	hm := hash6(load64(src, p), 15)
	for changed := true; changed; {
		changed = false
		for i := 0; i+8 <= n; i++ {
			if i == p || i == q || hash6(load64(src, i), 15) != hm {
				continue
			}
			j := i + 5
			if (j >= p && j < p+8) || (j >= q-1210 && j < q+8) {
				j = i
			}
			if (j >= p && j < p+8) || (j >= q-1210 && j < q+8) {
				return nil
			}
			src[j] ^= 0x5a
			changed = true
		}
	}
	return src
}

func TestMaxOffsetBoundary(t *testing.T) {
	seeds := int64(10)
	if testing.Short() {
		seeds = 3
	}
	// One goroutine: under race, one seed runs the code, and the others run without it.
	if race.Enabled {
		seeds = 1
	}
	for _, level := range []int{LevelFastest, LevelBalanced, LevelSmallest} {
		for delta := range 4 {
			for seed := range seeds {
				src := buildMaxOffsetBoundary(seed, delta)
				if src == nil {
					continue
				}
				enc, err := Encode(nil, src, level)
				if err != nil {
					t.Fatal(err)
				}
				dec, err := Decode(nil, enc)
				if err != nil || !bytes.Equal(dec, src) {
					t.Errorf("level=%d delta=%d seed=%d: roundtrip mismatch (err=%v)", level, delta, seed, err)
				}
			}
		}
	}
}

// simdTestCut returns src, or its start for LevelUltraSIMD with -short, which is too slow for large inputs there.
func simdTestCut(src []byte, level int) []byte {
	if level == LevelUltraSIMD && testing.Short() {
		return src[:min(len(src), 64<<10)]
	}
	return src
}

var simdLevels = []int{LevelSuperFastSIMD, LevelFastestSIMD, LevelBalancedSIMD, LevelSmallestSIMD, LevelUltraSIMD,
	LevelSuperFastSIMD | LevelSIMDDelta, LevelFastestSIMD | LevelSIMDDelta, LevelBalancedSIMD | LevelSIMDDelta}

// simdTestStats adds the entry modes of the streams of SIMD block b to modes, with the literals as simdLits,
// and how many chunks have each chunk flag to flags. b may be of type 2 or 4, whose other modes select dictionary tables.
func simdTestStats(t testing.TB, b []byte, modes *[simdLits + 1][8]int, flags *[2]int) {
	t.Helper()
	_, typ, body, err := simdHeaderOf(b[1:], true)
	if err != nil {
		t.Fatal(err)
	}
	tok4 := typ == simdPhraseBlockType
	body = body[1:]
	entry := func(tab []byte, k int) []byte {
		e, n := binary.Uvarint(tab)
		mode := int(e & 7)
		modes[k][mode]++
		switch {
		case mode == simdCodeLens && k == simdTok && tok4:
			n += simdEntToks / 2
		case mode == simdCodeLens:
			n += simdCodeBytes[k]
		case mode == simdDeltaLens && k == simdLits:
			n += (simdLayouts[simdDelta].n + 1) / 2
		case mode == simdClassLens && k == simdTok && tok4:
			n += simdEntClassBytes
		case mode == simdClassLens && k == simdTok:
			n += 11
		case mode == simdClassLens:
			n += (simdLayouts[k].n + 1) / 2
		}
		return tab[n:]
	}
	table := func(sec []byte) []byte {
		size, n := rvarint(sec)
		return sec[len(sec)-n-int(size) : len(sec)-n]
	}
	lz, n := rvarint(body)
	for tab := table(body[lz : len(body)-n]); len(tab) > 0; {
		tab = entry(tab, simdLits)
	}
	if lz == 0 {
		return
	}
	for tab := table(body[:lz]); len(tab) > 0; {
		for i := range flags {
			flags[i] += int(tab[0]>>i) & 1
		}
		tab = tab[1:]
		for k := range simdLits {
			tab = entry(tab, k)
		}
		_, n := binary.Uvarint(tab)
		tab = tab[n:]
	}
}

func TestSIMDEncode(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	n := 3 << 20
	if testing.Short() {
		// Inputs need more than one chunk to use the current table.
		n = 1 << 20
	}
	period := func(p int) []byte {
		return bytes.Repeat(genEncRandom(rng, p), n/p+1)[:n]
	}
	// records changes a few bytes of each record a little, which delta literals code well.
	records := func(n int) []byte {
		rec := genEncRandom(rng, 64)
		var b []byte
		for len(b) < n {
			for range 4 {
				rec[rng.Intn(len(rec))] += byte(rng.Intn(5) - 2)
			}
			b = append(b, rec...)
		}
		return b
	}
	text := readFile(t, "testdata/Mark.Twain-Tom.Sawyer.txt")
	tom := bytes.Repeat(text, n/len(text)+1)[:n]
	inputs := map[string][]byte{
		"zeros-1k":    make([]byte, 1024),
		"zeros":       make([]byte, n),
		"text-2k":     text[:2048],
		"tom-64k":     tom[:64<<10],
		"tom-64k+1":   tom[:64<<10+1],
		"tom-sawyer":  tom,
		"words":       genEncText(rng, n),
		"mixed":       genEncMixed(rng, n),
		"period-3":    period(3),
		"period-100":  period(100),
		"records":     records(n),
		"records-16k": records(16 << 10),
	}
	files, _ := filepath.Glob("testdata/bench/*")
	for _, f := range files {
		if !strings.HasSuffix(f, ".jpeg") {
			inputs[filepath.Base(f)] = readFile(t, f)
		}
	}
	var modes [simdLits + 1][8]int
	var flags [2]int
	for name, src := range inputs {
		for _, level := range simdLevels {
			src := simdTestCut(src, level)
			enc, err := Encode(nil, src, level)
			if err != nil {
				t.Fatal(err)
			}
			dec, err := Decode(nil, enc)
			if err != nil || !bytes.Equal(dec, src) {
				t.Fatalf("%s level %d: roundtrip mismatch (err=%v)", name, level, err)
			}
			if v, _ := binary.Uvarint(enc[1:]); enc[0] != 0 || v>>24 != simdBlockType {
				// Delta literals can make small inputs incompressible.
				if level&LevelSIMDDelta == 0 {
					t.Errorf("%s level %d: not a SIMD block", name, level)
				}
				continue
			}
			if !bytes.Equal(TryEncode(nil, src, level), enc) {
				t.Errorf("%s level %d: TryEncode mismatch", name, level)
			}
			if app, _ := AppendEncoded([]byte{1}, src, level); !bytes.Equal(app, append([]byte{1}, enc...)) {
				t.Errorf("%s level %d: AppendEncoded mismatch", name, level)
			}
			simdTestStats(t, enc, &modes, &flags)
		}
	}
	for m := range simdDeltaLens + 1 {
		if modes[simdTok][m]+modes[simdLL][m]+modes[simdOffc][m]+modes[simdEsc][m]+modes[simdLits][m] == 0 {
			t.Errorf("mode %d not used", m)
		}
	}
	if flags[0] == 0 || flags[1] == 0 {
		t.Errorf("chunk flags not used: %v", flags)
	}
	t.Logf("modes %v, chunk flags %v", modes, flags)
}

// TestSIMDEncodeRoom checks that blocks don't depend on spare room in dst, and save the level's minimum.
// Skewed random bytes code close to the size limits of the levels.
func TestSIMDEncodeRoom(t *testing.T) { simdEncTiers(t, testSIMDEncodeRoom) }

func testSIMDEncodeRoom(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	big := make([]byte, MaxEncodedLen(16<<10)+64<<10)
	for _, size := range []int{1 << 10, 4 << 10, 16 << 10} {
		tight := make([]byte, MaxEncodedLen(size)-1)
		for p := 0.01; p < 0.08; p += 0.002 {
			src := make([]byte, size)
			for i := range src {
				src[i] = byte(min(255, rng.ExpFloat64()/p))
			}
			for _, level := range simdLevels {
				n := encodeBlockSIMD(tight, src, level, encodeOpts{})
				if m := encodeBlockSIMD(big, src, level, encodeOpts{}); m != n || !bytes.Equal(big[:m], tight[:n]) {
					t.Errorf("size %d p %.3f level %d: %d bytes with spare room, %d without", size, p, level, m, n)
				}
				save := simdMinSaving
				switch level &^ LevelSIMDDelta {
				case LevelSuperFastSIMD:
					save = max(save, size/8)
				case LevelFastestSIMD, LevelBalancedSIMD:
					save = max(save, size/32)
				}
				if n > 0 && size-n < save {
					t.Errorf("size %d p %.3f level %d: block of %d bytes saves less than %d", size, p, level, n, save)
				}
			}
		}
	}
}

// TestSIMDEncodeMaxChunks checks that a block fails when it would have more than simdMaxChunks chunks.
// The parsers can't reach that, so this ends chunks early.
func TestSIMDEncodeMaxChunks(t *testing.T) {
	src := make([]byte, 8<<10)
	for _, n := range []int{simdMaxChunks, simdMaxChunks + 1} {
		dst := make([]byte, MaxEncodedLen(len(src)))
		e := &simdEncoder{out: dst[1:1:len(dst)]}
		e.reset(src, 0, 0)
		e.emitCopyLits(src[:1], 1, simdMaxLen)
		e.endChunk()
		for range n - 1 {
			e.emitRepeatLits(nil, simdMaxLen)
			e.endChunk()
		}
		e.emitLiterals(src[e.pos:])
		size := e.finish()
		if (size > 0) != (n <= simdMaxChunks) {
			t.Fatalf("%d chunks: block of %d bytes", n, size)
		}
		if size > 0 {
			if got, err := Decode(nil, dst[:1+size]); err != nil || !bytes.Equal(got, src) {
				t.Fatalf("%d chunks: %v", n, err)
			}
		}
	}
}

// TestSIMDEncodeMaxLitBlocks checks that literals split by size fall back to equal blocks over simdMaxLitBlocks.
// That takes many plain and delta runs, which the parsers make only on contrived input, so this sets them.
func TestSIMDEncodeMaxLitBlocks(t *testing.T) {
	// Segments alternate between two sets of 4 values, so a split by size cuts where they change.
	rng := rand.New(rand.NewSource(1))
	src := make([]byte, MaxBlockSize)
	for i := range src {
		src[i] = byte(i/simdLitSeg%2*4 + rng.Intn(4))
	}
	dst := make([]byte, MaxEncodedLen(len(src)))
	e := &simdEncoder{out: dst[1:1:len(dst)], splitLits: true}
	e.reset(src, 0, 0)
	e.emitLiterals(src)
	// Runs of 1.5 segments take 2 blocks each. They stay plain: delta runs get the same values.
	e.dlits = e.buf[:len(src)]
	for p := simdLitSeg * 3 / 2; p < len(src); p += simdLitSeg * 3 / 2 {
		e.switches = append(e.switches, p)
	}
	size := e.finish()
	if size == 0 {
		t.Fatal("block failed")
	}
	start := 0
	e.cuts = e.cuts[:0]
	for _, end := range e.switches {
		e.split(e.lits[start:end], start)
		start = end
	}
	if len(e.cuts) <= simdMaxLitBlocks {
		t.Fatalf("split by size takes %d literal blocks", len(e.cuts))
	}
	if got, err := Decode(nil, dst[:1+size]); err != nil || !bytes.Equal(got, src) {
		t.Fatal(err)
	}
	if _, err := reference.DecodeSIMDBlock(dst[:1+size]); err != nil {
		t.Fatal("reference:", err)
	}
}

// TestSIMDEncodeOps decodes encoded blocks with the strict reference decoder, which also checks the no-overlap flags.
func TestSIMDEncodeOps(t *testing.T) { simdEncTiers(t, testSIMDEncodeOps) }

func testSIMDEncodeOps(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	inputs := [][]byte{
		make([]byte, 100000),
		readFile(t, "testdata/Mark.Twain-Tom.Sawyer.txt"),
		genEncText(rng, 300000),
		genEncMixed(rng, 300000),
		bytes.Repeat(genEncRandom(rng, 5), 50000),
	}
	for i, src := range inputs {
		for _, level := range simdLevels {
			src := simdTestCut(src, level)
			enc, err := Encode(nil, src, level)
			if err != nil {
				t.Fatal(err)
			}
			got, err := reference.DecodeSIMDBlockStrict(enc)
			if err != nil || !bytes.Equal(got, src) {
				t.Fatalf("input %d level %d: %v", i, level, err)
			}
		}
	}
}

// TestSIMDEncodeNoOverlap checks that with noOverlap, every chunk has the no-overlap flag,
// and no match relies on it to raise its offset. It also checks simdLongRuns.
func TestSIMDEncodeNoOverlap(t *testing.T) { simdEncTiers(t, testSIMDEncodeNoOverlapModes) }

func testSIMDEncodeNoOverlapModes(t *testing.T) {
	defer func(a, b bool) { simdNoOverlap, simdLongRuns = a, b }(simdNoOverlap, simdLongRuns)
	for _, mode := range [][2]bool{{false, false}, {true, false}, {false, true}, {true, true}} {
		// One goroutine: under race, one mode runs the code, and the others run without it.
		if race.Enabled && mode != [2]bool{true, true} {
			continue
		}
		simdNoOverlap, simdLongRuns = mode[0], mode[1]
		testSIMDEncodeNoOverlap(t)
	}
}

func testSIMDEncodeNoOverlap(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	inputs := [][]byte{
		make([]byte, 100000),
		readFile(t, "testdata/Mark.Twain-Tom.Sawyer.txt"),
		genEncText(rng, 300000),
		genEncMixed(rng, 300000),
	}
	// Runs of every period up to 40, and of several lengths, between random bytes.
	for p := 1; p <= 40; p++ {
		var b []byte
		for _, n := range []int{p, p + 1, 2 * p, 3*p + 1, 33, 64, 100, 289, 1000} {
			b = append(b, genEncRandom(rng, p)...)
			for range n {
				b = append(b, b[len(b)-p])
			}
			b = append(b, genEncRandom(rng, 3)...)
		}
		inputs = append(inputs, bytes.Repeat(b, 4))
	}
	for i, src := range inputs {
		for _, level := range simdLevels {
			src := simdTestCut(src, level)
			enc, err := Encode(nil, src, level)
			if err != nil {
				t.Fatal(err)
			}
			if v, _ := binary.Uvarint(enc[1:]); v>>24 != simdBlockType {
				continue
			}
			got, err := reference.DecodeSIMDBlockStrict(enc)
			if err != nil || !bytes.Equal(got, src) {
				t.Fatalf("input %d level %d: %v", i, level, err)
			}
			if got, err := Decode(nil, enc); err != nil || !bytes.Equal(got, src) {
				t.Fatalf("input %d level %d: %v", i, level, err)
			}
			reference.WalkSIMDBlock(enc, &reference.SIMDWalker{Chunk: func(flags byte, _ int) {
				if flags&2 == 0 && simdNoOverlap {
					t.Fatalf("input %d level %d: chunk without the no-overlap flag", i, level)
				}
			}})
		}
	}
}

// TestEncodeBackRefBoundary checks that EncoderLimitBackRef allows a match at the limit, and none one byte past it.
// SuperFast and Fastest search few positions of such data, so they may miss the match.
func TestEncodeBackRefBoundary(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	const n = 3
	limit := backRefLimits[n]
	phrase := genEncRandom(rng, 200)
	for _, level := range simdLevels {
		for _, tt := range []struct {
			name string
			off  int
			want bool
		}{
			{"at the limit", limit, true},
			{"past the limit", limit + 1, false},
		} {
			t.Run(fmt.Sprintf("level %d %s", level, tt.name), func(t *testing.T) {
				// 16 values between the copies of the phrase, so the block compresses without them. The bytes after
				// the copies are equal too.
				src := slices.Clone(phrase)
				for len(src) < tt.off {
					src = append(src, 'a'+byte(rng.Intn(16)))
				}
				src = append(src, phrase...)
				src = append(src, src[len(phrase):][:100]...)
				b, err := EncodeOpt(nil, src, level, EncoderLimitBackRef(n))
				if err != nil {
					t.Fatal(err)
				}
				found, maxOff := 0, 0
				w := &reference.SIMDWalker{Op: func(_, ml, off int, _ bool) {
					if ml > 0 {
						maxOff = max(maxOff, off)
					}
					if ml > 0 && off == tt.off {
						found += ml
					}
				}}
				if got, err := reference.WalkSIMDBlock(b, w); err != nil || !bytes.Equal(got, src) {
					t.Fatalf("walk: %v", err)
				}
				if maxOff > limit {
					t.Errorf("offset %d is past the limit of %d", maxOff, limit)
				}
				searches := level&^LevelSIMDDelta >= LevelBalancedSIMD
				if got := found >= len(phrase)/2; got != tt.want && (got || searches) {
					t.Errorf("%d bytes matched at offset %d, want a match: %v", found, tt.off, tt.want)
				}
			})
		}
	}
}

// TestEncodeOpt checks the options of EncodeOpt and Dict.Encode: errors for values out of range, that levels they
// don't apply to ignore them, and that SIMD blocks with them decode and have what they ask for.
func TestEncodeOpt(t *testing.T) {
	for _, opt := range []EncodeOption{EncoderSplitLong(uint8(len(simdSplit))), EncoderEntropyLimit(uint8(len(simdEntropyLimit)))} {
		if _, err := EncodeOpt(nil, []byte("an option out of range"), LevelBalancedSIMD, opt); err == nil {
			t.Error("no error for an option out of range")
		}
	}
	rng := rand.New(rand.NewSource(1))
	// Over 64 KiB, so the back-reference limit of 64 KiB has offsets to cut.
	size, recSize := 200000, 256<<10
	if testing.Short() {
		size, recSize = 96<<10, 64<<10
	}
	inputs := [][]byte{
		readFile(t, "testdata/Mark.Twain-Tom.Sawyer.txt"),
		genEncText(rng, size),
		genEncMixed(rng, size),
		simdTestData(size),
	}
	// Runs of short periods and of lengths around 32 and 64, between random bytes.
	var runs []byte
	for p := 1; p <= 40; p += 3 {
		for _, n := range []int{p, 33, 64, 65, 100, 300} {
			runs = append(runs, genEncRandom(rng, p)...)
			for range n {
				runs = append(runs, runs[len(runs)-p])
			}
			runs = append(runs, genEncRandom(rng, 3)...)
		}
	}
	inputs = append(inputs, bytes.Repeat(runs, 3))
	// The last chunk size that is on applies, and off turns off only its own.
	for _, c := range []struct {
		opts       []EncodeOption
		big, small bool
	}{
		{[]EncodeOption{EncoderSmallChunks(true), EncoderBigChunks(true)}, true, false},
		{[]EncodeOption{EncoderBigChunks(true), EncoderSmallChunks(true)}, false, true},
		{[]EncodeOption{EncoderBigChunks(true), EncoderSmallChunks(false)}, true, false},
		{[]EncodeOption{EncoderSmallChunks(true), EncoderBigChunks(false)}, false, true},
	} {
		if o, _ := encodeOptions(c.opts); o.bigChunks != c.big || o.smallChunks != c.small {
			t.Errorf("chunk options give big %v, small %v, want %v, %v", o.bigChunks, o.smallChunks, c.big, c.small)
		}
	}
	sets := [][]EncodeOption{
		{EncoderNoOverlap(1)},
		{EncoderNoOverlap(2)},
		{EncoderNoOverlap(3)},
		{EncoderSplitLong(1)},
		{EncoderSplitLong(2)},
		{EncoderMaxLength(1)},
		{EncoderMaxLength(3)},
		{EncoderSplitLong(1), EncoderMaxLength(3)},
		{EncoderEntropyLimit(1)},
		{EncoderEntropyLimit(3)},
		{EncoderEntropyLimit(6)},
		{EncoderOpCost(4)},
		{EncoderNearAlign(true)},
		{EncoderShapeTables(true)},
		{EncoderLimitBackRef(3)},
		{EncoderMinMatch(1)},
		{EncoderMinMatch(4)},
		{EncoderDelta(false)},
		{EncoderBigChunks(true)},
		{EncoderSmallChunks(true)},
		{EncoderLiteralsOnly(true)},
		{EncoderNoOverlap(2), EncoderSplitLong(2), EncoderEntropyLimit(2)},
		{EncoderNoOverlap(3), EncoderSplitLong(1), EncoderMaxLength(3)},
		{EncoderNearAlign(true), EncoderLimitBackRef(3), EncoderMinMatch(3)},
		{EncoderNearAlign(true), EncoderMinMatch(1)},
	}
	// A dictionary without and one with a phrase book, of pieces of the text input, for the parsers that take entries.
	plainDict, err := NewDict(inputs[0][:8<<10], 1)
	if err != nil {
		t.Fatal(err)
	}
	var entries []string
	for j := range 64 {
		entries = append(entries, string(inputs[1][10000+997*j:][:16]))
	}
	phraseDict, _ := testSIMDDict(t, inputs[0][:8<<10], -1, nil, entries)
	dicts := []*Dict{plainDict, phraseDict}
	refDicts := make([]*reference.Dict, len(dicts))
	for j, d := range dicts {
		if refDicts[j], err = reference.ParseDict(d.Bytes()); err != nil {
			t.Fatal(err)
		}
	}
	for _, opts := range sets {
		o, err := encodeOptions(opts)
		if err != nil {
			t.Fatal(err)
		}
		shaped := false
		for i, src := range inputs {
			// No option reaches the levels without SIMD, so -short checks them with the last set, which has several.
			for _, level := range []int{LevelSuperFast, LevelFastest, LevelBalanced, LevelSmallest, LevelUltra} {
				if testing.Short() && len(opts) < 2 {
					break
				}
				want, _ := Encode(nil, src, level)
				if got, err := EncodeOpt(nil, src, level, opts...); err != nil || !bytes.Equal(got, want) {
					t.Fatalf("%+v input %d level %d: options changed a block without SIMD: %v", o, i, level, err)
				}
			}
			for _, level := range simdLevels {
				src := simdTestCut(src, level)
				// Ultra is slow, the more under the race detector.
				if testing.Short() && level == LevelUltraSIMD {
					src = src[:min(len(src), 16<<10)]
				}
				// EncoderNoOverlap from 2 splits every match below 32 that overlaps, so every chunk has the flag.
				allFlagged, splitBelow := o.noOverlap >= 2, simdSplitBelow[o.noOverlap]
				ops := 0
				// No-overlap splits matches of short offsets into shorter operations.
				splits := o.noOverlap > 0 || level == LevelSuperFastSIMD
				w := &reference.SIMDWalker{
					Op: func(lits, ml, off int, rep bool) {
						ops++
						// Matches at the repeat offset may be simdMinRepLess shorter.
						mm := simdMinMatch[o.minMatch]
						if rep {
							mm -= simdMinRepLess
						}
						if !splits && ml > 0 && (lits > 0 || !rep) && ml < min(mm, simdMaxLen) {
							t.Fatalf("%+v input %d level %d: match of %d bytes", o, i, level, ml)
						}
						// Fastest ignores EncoderMinMatch(1).
						if !splits && o.minMatch == 1 && level&^LevelSIMDDelta != LevelFastestSIMD && ml > 0 && !rep && simdTooShort(ml, off) {
							t.Fatalf("%+v input %d level %d: match of %d bytes at offset %d", o, i, level, ml, off)
						}
						if ml > 0 && off < ml && off < splitBelow {
							t.Fatalf("%+v input %d level %d: match of %d bytes at offset %d", o, i, level, ml, off)
						}
						if off > backRefLimits[o.backRef] {
							t.Fatalf("%+v input %d level %d: offset %d", o, i, level, off)
						}
						for _, n := range []int{lits, ml} {
							if uint(n-simdMaxLen-1) < simdSplit[o.splitLong] || n > simdMaxOps[o.maxLen] {
								t.Fatalf("%+v input %d level %d: operation of %d bytes", o, i, level, n)
							}
						}
					},
					Entry: func(stream, mode, values, data, table int) {
						if l := simdEntropyLimit[o.entropy]; o.entropy > 0 && mode != simdStored && (values-data-table <= l.save || 64*(data+table) >= values*l.bits) {
							t.Fatalf("%+v input %d level %d: stream %d codes %d values to %d bytes", o, i, level, stream, values, data+table)
						}
					},
					Chunk: func(flags byte, _ int) {
						if allFlagged && flags&2 == 0 {
							t.Fatalf("%+v input %d level %d: chunk without the no-overlap flag", o, i, level)
						}
						if o.noDelta && level&LevelSIMDDelta == 0 && flags&1 != 0 {
							t.Fatalf("%+v input %d level %d: chunk with delta literals", o, i, level)
						}
					},
				}
				enc, err := EncodeOpt(nil, src, level, opts...)
				if err != nil {
					t.Fatal(err)
				}
				// Huffman codes alone compress text.
				if o.litOnly && i == 1 && len(enc) >= len(src)*3/4 {
					t.Fatalf("%+v level %d: %d bytes of %d", o, level, len(enc), len(src))
				}
				if got, err := Decode(nil, enc); err != nil || !bytes.Equal(got, src) {
					t.Fatalf("%+v input %d level %d: %v", o, i, level, err)
				}
				if v, _ := binary.Uvarint(enc[1:]); v>>24 == simdBlockType {
					if _, err := reference.DecodeSIMDBlockStrict(enc); err != nil {
						t.Fatalf("%+v input %d level %d: %v", o, i, level, err)
					}
					if _, err := reference.WalkSIMDBlock(enc, w); err != nil {
						t.Fatal(err)
					}
					if o.litOnly && ops != 0 {
						t.Fatalf("%+v input %d level %d: %d operations", o, i, level, ops)
					}
					if (o.shape || o.backRef > 0) && !shaped {
						plain, _ := Encode(nil, src, level)
						shaped = !bytes.Equal(plain, enc)
					}
					// On text, near matches move at the levels that move them, for little size. Sets of more options
					// only check the limits.
					if len(opts) == 1 && o.nearAlign && i == 1 && (level == LevelBalancedSIMD || level == LevelSmallestSIMD || level == LevelUltraSIMD) {
						plain, _ := Encode(nil, src, level)
						if bytes.Equal(plain, enc) || len(enc) > len(plain)+len(plain)/50 {
							t.Fatalf("%+v level %d: %d bytes, %d without the option", o, level, len(enc), len(plain))
						}
					}
					// On text, Smallest and Ultra must take fewer operations for their cost. SuperFast and Fastest ignore EncoderMinMatch(1).
					fast := level&^LevelSIMDDelta == LevelSuperFastSIMD || level&^LevelSIMDDelta == LevelFastestSIMD
					if len(opts) == 1 && (o.opCost > 0 || o.minMatch > 0) && i == 1 && (level == LevelSmallestSIMD || level == LevelUltraSIMD || o.minMatch > 1 || o.minMatch == 1 && !fast) {
						// ops counts those of enc, less those without the option.
						plain, _ := Encode(nil, src, level)
						reference.WalkSIMDBlock(plain, &reference.SIMDWalker{Op: func(int, int, int, bool) { ops-- }})
						if ops >= 0 {
							t.Fatalf("%+v level %d: no fewer operations than without the option", o, level)
						}
					}
				}
				if testing.Short() && level == LevelUltraSIMD {
					continue
				}
				for j, d := range dicts {
					if enc, err = d.Encode(nil, src, level, opts...); err != nil {
						t.Fatal(err)
					}
					if got, err := d.Decode(nil, enc); err != nil || !bytes.Equal(got, src) {
						t.Fatalf("%+v input %d level %d with dictionary %d: %v", o, i, level, j, err)
					}
					ops = 0
					if _, err := reference.WalkBlockDict(refDicts[j], enc, &reference.DictWalker{SIMD: w}); err != nil {
						t.Fatal(err)
					}
					if o.litOnly && ops != 0 {
						t.Fatalf("%+v input %d level %d with dictionary %d: %d operations", o, i, level, j, ops)
					}
				}
			}
		}
		if (o.shape || o.backRef > 0) && !shaped {
			t.Errorf("%+v changed no block", o)
		}
		if o.bigChunks || o.smallChunks {
			// Text of 1 MiB has more operations than a chunk of 32768 holds at every level.
			// Without the options the largest chunk is full.
			src := genEncText(rng, 1<<20)
			want := [2][3]int{{simdChunkLimit, simdChunkOps, simdChunkOps}, {simdSmallChunkLimit, simdSmallChunkOps, simdSmallChunkOps}}
			if o.bigChunks {
				want[1] = [3]int{simdBigChunkLimit, simdChunkOps + 1, 2*simdChunkOps - 1}
			}
			for _, level := range simdLevels {
				if testing.Short() && level&^LevelSIMDDelta > LevelBalancedSIMD {
					continue
				}
				for k, with := range [][]EncodeOption{nil, opts} {
					enc, err := EncodeOpt(nil, src, level, with...)
					if err != nil {
						t.Fatal(err)
					}
					most := 0
					_, h := binary.Uvarint(enc[1:])
					reference.WalkSIMDBlock(enc, &reference.SIMDWalker{Chunk: func(_ byte, ops int) { most = max(most, ops) }})
					if got := enc[1+h] & 7; int(got) != want[k][0] || most < want[k][1] || most > want[k][2] {
						t.Errorf("%+v level %d, options %v: chunk limit %d, chunks of up to %d operations", o, level, k == 1, got, most)
					}
					if got, err := Decode(nil, enc); err != nil || !bytes.Equal(got, src) {
						t.Fatalf("%+v level %d, options %v: %v", o, level, k == 1, err)
					}
				}
			}
		}
		if o.noDelta {
			// Records that change a little take delta literals at Smallest and Ultra, unless the option says no.
			rec, recs := genEncRandom(rng, 64), []byte(nil)
			for len(recs) < recSize {
				for range 4 {
					rec[rng.Intn(len(rec))] += byte(rng.Intn(5) - 2)
				}
				recs = append(recs, rec...)
			}
			for _, level := range []int{LevelSmallestSIMD, LevelUltraSIMD} {
				for _, on := range []bool{true, false} {
					enc, err := EncodeOpt(nil, recs, level, EncoderDelta(on))
					if err != nil {
						t.Fatal(err)
					}
					delta := 0
					reference.WalkSIMDBlock(enc, &reference.SIMDWalker{Chunk: func(flags byte, _ int) { delta += int(flags & 1) }})
					if (delta > 0) != on {
						t.Errorf("level %d, delta %v: %d chunks with delta literals", level, on, delta)
					}
				}
			}
		}
	}
}

// simdRuns returns n bytes of runs of length bytes of one value, which differs from the run before.
func simdRuns(rng *rand.Rand, length, n int) []byte {
	b := make([]byte, 0, n+length)
	for len(b) < n {
		c := byte(rng.Intn(255))
		if len(b) > 0 && c >= b[len(b)-1] {
			c++
		}
		for range length {
			b = append(b, c)
		}
	}
	return b[:n]
}

// TestSIMDEncodeSplitBudget checks that the split of LevelSuperFastSIMD keeps the parse of its Go parsers, and that
// its budget keeps short runs within 5% of the size without the split, and lets sparse runs split.
func TestSIMDEncodeSplitBudget(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	// Gaps of zeros after a random byte.
	sparse := func(gap, n int) []byte {
		b := make([]byte, 0, n+gap+1)
		for len(b) < n {
			b = append(append(b, byte(1+rng.Intn(255))), make([]byte, gap)...)
		}
		return b[:n]
	}
	e := new(simdEncoder)
	for _, p := range simdAsmParsers {
		if !p.noOverlap {
			continue
		}
		plain, always := p, p
		plain.noOverlap, plain.budget, always.budget = false, false, false
		for _, in := range []struct {
			name      string
			src       []byte
			short     bool // the budget stops the split
			allSplit  bool // every chunk is split
			sameParse bool // fewer operations than a chunk holds, so no split ends one
			lastSplit bool // the last chunk is split
		}{
			{"runs-6", simdRuns(rng, 6, 1<<20), true, false, false, false},
			{"runs-9", simdRuns(rng, 9, 1<<20), true, false, false, false},
			{"runs-9-small", simdRuns(rng, 9, 16<<10), true, false, true, false},
			{"sparse-24", sparse(24, 1<<20), false, true, false, true},
			{"text", readFile(t, "testdata/Mark.Twain-Tom.Sawyer.txt"), false, false, true, false},
			// Chunks that the short runs stop splitting, then one of long runs, whose split saves operations.
			{"runs-long", append(simdRuns(rng, 9, 256<<10), simdRuns(rng, 2000, 2<<20)...), false, false, false, true},
		} {
			src := in.src[:min(len(in.src), p.max)]
			b, g, a := simdParseRun(e, src, p, false), simdParseRun(e, src, plain, false), simdParseRun(e, src, always, false)
			if in.sameParse && (!bytes.Equal(b.lits, g.lits) || !bytes.Equal(a.lits, g.lits)) {
				t.Errorf("%s %s: the split changes the parse", p.name, in.name)
			}
			flagged, last := 0, byte(0)
			reference.WalkSIMDBlock(append([]byte{0}, b.block...), &reference.SIMDWalker{Chunk: func(flags byte, _ int) {
				flagged += int(flags>>1) & 1
				last = flags
			}})
			if in.short && (b.size > g.size+g.size/20 || 3*b.size > 2*a.size) {
				t.Errorf("%s %s: %d bytes, %d without the split, %d without the budget", p.name, in.name, b.size, g.size, a.size)
			}
			if in.allSplit && flagged != b.chunks || in.lastSplit && b.chunks > 1 && last&2 == 0 {
				t.Errorf("%s %s: %d of %d chunks split, the last %v", p.name, in.name, flagged, b.chunks, last&2 != 0)
			}
		}
	}
}

// TestSIMDEncodeSplitChunkEnd checks that a split that ends a chunk before its last operation sets no repeat offset
// after it: the next chunk would output fewer bytes than it has operations.
func TestSIMDEncodeSplitChunkEnd(t *testing.T) {
	src := bytes.Repeat([]byte{'a'}, simdChunkOps+20)
	e := new(simdEncoder)
	e.out = make([]byte, 0, 2*len(src)+1<<16)
	e.reset(src, 0, 0)
	e.limit, e.noOverlap, e.splitBelow = math.MaxInt/2, true, simdMaxLen
	e.emitCopyLits(src[:1], 1, 1)
	for range simdChunkOps - 3 {
		e.emitRepeatLits(nil, 1)
	}
	// Operations of 1, 2 and 1 bytes, the chunk ending after the second.
	e.emitRepeatLits(nil, 4)
	if e.chunks != 1 || e.nTok != 1 {
		t.Fatalf("%d chunks, %d operations", e.chunks, e.nTok)
	}
	e.emitLiterals(src[e.pos:])
	e.endChunk()
	n := e.finish()
	if got, err := reference.DecodeSIMDBlockStrict(append([]byte{0}, e.out[:n]...)); err != nil || !bytes.Equal(got, src) {
		t.Fatal(err)
	}
}

// TestSIMDEncodeSplitLongRun checks that a long run at a short offset takes no more operations with
// EncoderNoOverlap(1) than with 2: past 16, its rest goes on to an offset from 32, as with 2.
func TestSIMDEncodeSplitLongRun(t *testing.T) {
	src := bytes.Repeat([]byte{'a'}, 1001)
	ops := func(n uint8) int {
		e := simdEncoder{out: make([]byte, 0, 2*len(src)+1<<16), opts: encodeOpts{noOverlap: n}}
		e.reset(src, 0, 0)
		e.limit = math.MaxInt / 2
		e.emitCopyLits(src[:1], 1, len(src)-1)
		ops := e.nTok
		e.endChunk()
		size := e.finish()
		if got, err := reference.DecodeSIMDBlockStrict(append([]byte{0}, e.out[:size]...)); err != nil || !bytes.Equal(got, src) {
			t.Fatalf("EncoderNoOverlap(%d): %v", n, err)
		}
		return ops
	}
	if one, two := ops(1), ops(2); one > two {
		t.Errorf("%d operations with EncoderNoOverlap(1), %d with 2", one, two)
	}
}

// TestSIMDEncodeSplitBudgetChunk checks that the budget holds per chunk: a chunk that runs stop splitting
// doesn't stop the next.
func TestSIMDEncodeSplitBudgetChunk(t *testing.T) {
	src := simdRuns(rand.New(rand.NewSource(1)), 9, 1<<20)
	e := new(simdEncoder)
	e.out = make([]byte, 0, 2*len(src)+1<<16)
	e.reset(src, 0, 0)
	e.limit, e.noOverlap, e.budget, e.splitBelow = math.MaxInt/2, true, true, simdMaxLen
	stopped := false
	for e.pos+9 <= len(src) && e.chunks == 0 {
		e.emitCopyLits(src[e.pos:e.pos+1], 1, 8)
		stopped = stopped || !e.noOverlap
	}
	if !stopped || e.chunks != 1 {
		t.Fatalf("stopped %v, %d chunks", stopped, e.chunks)
	}
	e.emitCopyLits(src[e.pos:e.pos+1], 1, 8)
	if e.overlap {
		t.Error("the next chunk doesn't split")
	}
	// With delta literals, LevelSuperFastSIMD doesn't split: the budget would leave raised references in chunks without the flag.
	enc, err := Encode(nil, src, LevelSuperFastSIMD|LevelSIMDDelta)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := reference.DecodeSIMDBlockStrict(enc); err != nil || !bytes.Equal(got, src) {
		t.Fatal("delta:", err)
	}
}

// TestSIMDEncodeShortPeriod checks that LevelSmallestSIMD continues long matches with an offset below 32
// at a multiple of the offset, in operations of up to 288 bytes instead of 32.
func TestSIMDEncodeShortPeriod(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for _, r := range []int{1, 2, 7, 21, 31} {
		// A short run, a byte that breaks the period, then a long run whose match is a repeat.
		src := genEncRandom(rng, 64)
		for len(src) < 64+50 {
			src = append(src, src[len(src)-r])
		}
		src = append(src, ^src[len(src)-r])
		for len(src) < 64+50+1+2000 {
			src = append(src, src[len(src)-r])
		}
		src = append(src, genEncRandom(rng, 64)...)
		enc, err := Encode(nil, src, LevelSmallestSIMD)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := reference.DecodeSIMDBlockStrict(enc); err != nil || !bytes.Equal(got, src) {
			t.Fatalf("period %d: %v", r, err)
		}
		ops := 0
		reference.WalkSIMDBlock(enc, &reference.SIMDWalker{Op: func(_, _, _ int, _ bool) { ops++ }})
		if ops > 20 {
			t.Errorf("period %d: %d operations, want at most 20", r, ops)
		}
	}
}

func TestSIMDEncodeChunkEdge(t *testing.T) {
	type op struct{ lits, off, ml int }
	for _, delta := range []int{0, -1, 256} {
		for before := simdChunkOps - 3; before <= simdChunkOps; before++ {
			rng := rand.New(rand.NewSource(int64(before)))
			ops := make([]op, before, before+4)
			for i := range ops {
				ops[i] = op{1, 1 + rng.Intn(8), 4}
			}
			ops = append(ops, op{300, 100, 40}, op{600, 40, 600}, op{0, 3, 70}, op{2, 3, 33})
			var src []byte
			for _, o := range ops {
				for range o.lits {
					src = append(src, byte(rng.Intn(256)))
				}
				for range o.ml {
					src = append(src, src[len(src)-min(o.off, len(src))])
				}
			}
			block := make([]byte, MaxEncodedLen(len(src)))
			e := simdEncoder{out: block[1:1:len(block)]}
			e.reset(src, delta, 0)
			p := 0
			for _, o := range ops {
				lits := src[p : p+o.lits]
				p += o.lits + o.ml
				switch {
				case o.lits == 0:
					e.emitCopy(o.off, o.ml)
				case o.off == e.rep:
					e.emitRepeatLits(lits, o.ml)
				default:
					e.emitCopyLits(lits, o.off, o.ml)
				}
			}
			if e.nTok > 0 {
				e.endChunk()
			}
			n := e.finish()
			if n == 0 {
				t.Fatal("block not encoded")
			}
			got, err := Decode(nil, block[:n+1])
			if err != nil || !bytes.Equal(got, src) {
				t.Fatalf("delta %d, %d operations before: roundtrip mismatch (err=%v)", delta, before, err)
			}
		}
	}
}

// simdTestParseInput returns 1 MiB of literal runs and matches around the lengths where the parsers leave operations to the emitters.
func simdTestParseInput(rng *rand.Rand) []byte {
	lens := []int{0, 1, 4, 8, 31, 32, 33, 287, 288, 289, 290, 600}
	offs := []int{1, 3, 8, 15, 16, 31, 32, 33, 1000, 100000}
	src := []byte{0}
	for len(src) < 1<<20 {
		for range lens[rng.Intn(len(lens))] {
			src = append(src, byte(rng.Intn(256)))
		}
		off := min(offs[rng.Intn(len(offs))], len(src))
		for range max(4, lens[rng.Intn(len(lens))]) {
			src = append(src, src[len(src)-off])
		}
	}
	return src[:1<<20]
}

// TestSIMDEncodeParse checks that the parsers' operations cover the input, which blocks without delta literals don't show,
// with literal runs and matches around the lengths where the parsers leave operations to the emitters.
func TestSIMDEncodeParse(t *testing.T) { simdEncTiers(t, testSIMDEncodeParse) }

func testSIMDEncodeParse(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	src := simdTestParseInput(rng)
	for _, in := range [][]byte{src[:64<<10], src, genEncText(rng, 1<<20)} {
		for _, level := range simdLevels {
			in := simdTestCut(in, level)
			block := make([]byte, MaxEncodedLen(len(in)))
			e := simdEncoder{out: block[1:1:len(block)]}
			e.parse(in, level)
			if e.pos != len(in) {
				t.Fatalf("size %d level %d: operations cover %d bytes", len(in), level, e.pos)
			}
			n := e.finish()
			got, err := reference.DecodeSIMDBlockStrict(block[:n+1])
			if n == 0 || err != nil || !bytes.Equal(got, in) {
				t.Fatalf("size %d level %d: block of %d bytes, roundtrip mismatch (err=%v)", len(in), level, n, err)
			}
		}
	}
}

func TestSIMDEncodeDelta(t *testing.T) {
	src := genEncText(rand.New(rand.NewSource(1)), 100000)
	for _, level := range []int{LevelSmallestSIMD | LevelSIMDDelta, LevelBalanced | LevelSIMDDelta, LevelSIMDDelta} {
		if _, err := Encode(nil, src, level); err != ErrInvalidLevel {
			t.Errorf("level %d: got %v, want ErrInvalidLevel", level, err)
		}
		if TryEncode(nil, src, level) != nil {
			t.Errorf("level %d: TryEncode encoded", level)
		}
	}
	for _, level := range []int{LevelFastestSIMD, LevelBalancedSIMD, LevelFastestSIMD | LevelSIMDDelta, LevelBalancedSIMD | LevelSIMDDelta} {
		enc, err := Encode(nil, src, level)
		if err != nil {
			t.Fatal(err)
		}
		var modes [simdLits + 1][8]int
		var flags [2]int
		simdTestStats(t, enc, &modes, &flags)
		chunks := 0
		for _, n := range modes[simdTok] {
			chunks += n
		}
		if want := chunks * (level / LevelSIMDDelta); chunks == 0 || flags[0] != want {
			t.Errorf("level %d: %d of %d chunks with delta literals, want %d", level, flags[0], chunks, want)
		}
	}

	// Chunks of literals that are their references plus 0 or 1, then random literals, then again,
	// should take delta, plain and delta literals, in separate literal blocks.
	rng := rand.New(rand.NewSource(1))
	var src2 []byte
	for _, delta := range []bool{true, false, true} {
		for range simdChunkOps {
			p := len(src2)
			for j := range 6 {
				v := byte(rng.Intn(256))
				if delta && p >= 8 {
					v = src2[p-8+j] + byte(rng.Intn(2))
				}
				src2 = append(src2, v)
			}
			r := min(8, len(src2))
			for range 4 {
				src2 = append(src2, src2[len(src2)-r])
			}
		}
	}
	block := make([]byte, MaxEncodedLen(len(src2)))
	e := simdEncoder{out: block[1:1:len(block)]}
	e.reset(src2, 256, 0)
	for p := 0; p < len(src2); p += 10 {
		if e.rep == 8 {
			e.emitRepeatLits(src2[p:p+6], 4)
		} else {
			e.emitCopyLits(src2[p:p+6], 8, 4)
		}
	}
	n := e.finish()
	if n == 0 {
		t.Fatal("block not encoded")
	}
	enc := block[:n+1]
	if got, err := reference.DecodeSIMDBlockStrict(enc); err != nil || !bytes.Equal(got, src2) {
		t.Fatalf("roundtrip mismatch: %v", err)
	}
	var modes [simdLits + 1][8]int
	var flags [2]int
	simdTestStats(t, enc, &modes, &flags)
	litBlocks := 0
	for _, n := range modes[simdLits] {
		litBlocks += n
	}
	// Each run of simdChunkOps*6 literals needs its own literal blocks.
	perRun := (simdChunkOps*6 + pivco.MaxBlockSize - 1) / pivco.MaxBlockSize
	if want := []int{0, 2}; e.switches[0] != want[0] || flags[0] != want[1] || litBlocks != 3*perRun {
		t.Errorf("switches %v, %d delta chunks, %d literal blocks; want delta, plain, delta in %d literal blocks", e.switches, flags[0], litBlocks, 3*perRun)
	}
}

// TestSIMDLog2Tables checks the literal log2 tables exactly, with powers in integers instead of float logarithms.
func TestSIMDLog2Tables(t *testing.T) {
	pow := func(x, e int) *big.Int { return new(big.Int).Exp(big.NewInt(int64(x)), big.NewInt(int64(e)), nil) }
	for k, n := range simdCodeBytes {
		// ceil(256*log2(2n)) is the bit length of (2n)^256 - 1.
		if want := new(big.Int).Sub(pow(2*n, 256), big.NewInt(1)).BitLen(); simdMaxEntropy[k] != want {
			t.Errorf("simdMaxEntropy[%d] = %d, want %d", k, simdMaxEntropy[k], want)
		}
	}
	if want := new(big.Int).Sub(pow(simdEntToks, 256), big.NewInt(1)).BitLen(); simdEntMaxEntropy != want {
		t.Errorf("simdEntMaxEntropy = %d, want %d", simdEntMaxEntropy, want)
	}
	for i, got := range simdLog2Frac {
		// round(256*log2(1+i/256)) = floor((512*log2(256+i) - 4095) / 2), which only depends on
		// floor(512*log2(256+i)): the bit length of (256+i)^512, minus 1.
		if want := (pow(256+i, 512).BitLen() - 4096) >> 1; int(got) != want {
			t.Errorf("simdLog2Frac[%d] = %d, want %d", i, got, want)
		}
	}
}

// TestSIMDEntropyBits checks the bound that put skips new tables with: simdEntropyBits is at most the entropy,
// which no table codes below, and the table sizes it adds are those of the tables.
// It also checks that the values of each stream are below syms and that e.hist[:syms] holds their counts.
func TestSIMDEntropyBits(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	var e simdEncoder
	checks := 0
	check := func(name string, layout int, v []byte) {
		k := min(layout, simdLits)
		syms := 2 * simdCodeBytes[k]
		if len(v) <= simdMinCoded {
			return
		}
		checks++
		e.histogram(v, syms)
		var cnt [256]uint64
		for _, b := range v {
			cnt[b]++
		}
		n := float64(len(v))
		h := 0.0
		for s, f := range cnt {
			if s < syms && e.hist[s] != f || s >= syms && f > 0 {
				t.Fatalf("%s layout %d: value %d: count %d, histogram %d", name, layout, s, f, e.hist[s])
			}
			if f > 0 {
				h -= float64(f) * math.Log2(float64(f)/n)
			}
		}
		low := simdEntropyBits(e.hist[:syms], len(v))
		if float64(low) > h {
			t.Fatalf("%s layout %d: bound %d above entropy %.3f", name, layout, low, h)
		}
		e.tmp[0].setCode(&e.hist, syms)
		e.tmp[1].setClass(layout, &e.hist, syms)
		for i, size := range []int{simdCodeBytes[k], simdClassBytes[layout]} {
			c, ok := e.tmp[i].cost(&e.hist, syms)
			if !ok || float64(c) < h-1e-6 || e.tmp[i].n != size {
				t.Fatalf("%s layout %d table %d: cost %d (ok %v) below entropy %.3f, or %d table bytes, want %d", name, layout, i, c, ok, h, e.tmp[i].n, size)
			}
		}
	}
	lo := [...]int{simdTok: 0, simdLL: 1, simdOffc: 1, simdEsc: 0, simdLits: 0, simdDelta: 0}
	sizes := []int{37, 64, 100, 300, 1000, 4096, 16384, 65535}
	for layout := range simdDelta + 1 {
		syms := 2 * simdCodeBytes[min(layout, simdLits)]
		for _, size := range sizes {
			for range 20 {
				v := make([]byte, 0, size)
				switch rng.Intn(3) {
				case 0:
					// Few values, uniform.
					r := 1 + rng.Intn(min(8, syms-lo[layout]))
					for len(v) < size {
						v = append(v, byte(lo[layout]+rng.Intn(r)))
					}
				case 1:
					// Skewed.
					s := 0.5 + 8*rng.Float64()
					for len(v) < size {
						v = append(v, byte(min(lo[layout]+int(rng.ExpFloat64()*s), syms-1)))
					}
				default:
					// Counts just below where simdLog2 truncates most, 2^b + 2^(b-8) - 1.
					for len(v) < size {
						b := 9 + rng.Intn(8)
						f := min(1<<b+1<<(b-8)-1, size-len(v))
						sym := byte(lo[layout] + rng.Intn(syms-lo[layout]))
						for range f {
							v = append(v, sym)
						}
					}
				}
				check(fmt.Sprintf("random size %d", size), layout, v)
			}
		}
	}
	// The streams of real data.
	inputs := [][]byte{readFile(t, "testdata/Mark.Twain-Tom.Sawyer.txt"), genEncText(rng, 1<<20), genEncMixed(rng, 1<<20)}
	files, _ := filepath.Glob("testdata/bench/*")
	for _, f := range files {
		inputs = append(inputs, readFile(t, f))
	}
	for i, in := range inputs {
		for len(in) > 0 {
			src := in[:min(len(in), 64<<10)]
			in = in[len(src):]
			for level := range 3 {
				e.out = make([]byte, 0, MaxEncodedLen(len(src)))
				e.reset(src, 0, 0)
				switch level {
				case 0:
					e.encodeFastBlockGo64K(src, nil)
				case 1:
					e.encodeBlockGo64K(src, nil)
				default:
					e.encodeBlockBetterGo64K(src, nil, nil)
				}
				name := fmt.Sprintf("input %d level %d", i, level)
				check(name, simdTok, e.tok[:e.nTok])
				check(name, simdLL, e.ll[:e.nLL])
				check(name, simdOffc, e.offc[:e.nOffc])
				check(name, simdEsc, e.esc[:e.nEsc])
				check(name, simdLits, e.lits[:e.nLits])
				check(name, simdDelta, e.lits[:e.nLits])
			}
		}
	}
	t.Logf("%d histograms", checks)
}

func TestSIMDEncodeAllocs(t *testing.T) { simdEncTiers(t, testSIMDEncodeAllocs) }

func testSIMDEncodeAllocs(t *testing.T) {
	if race.Enabled {
		t.Skip("sync.Pool drops items with -race")
	}
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	src := genEncText(rand.New(rand.NewSource(1)), 1<<20)
	dst := make([]byte, MaxEncodedLen(len(src)))
	for _, level := range simdLevels {
		src := src
		if level == LevelUltraSIMD {
			src = src[:64<<10]
		}
		if _, err := Encode(dst, src, level); err != nil {
			t.Fatal(err)
		}
		if n := testing.AllocsPerRun(5, func() { Encode(dst, src, level) }); n != 0 {
			t.Errorf("level %d: %v allocations", level, n)
		}
	}
}

// TestEncodeAllocs checks that the classic levels take their hash tables from pools.
func TestEncodeAllocs(t *testing.T) {
	if race.Enabled {
		t.Skip("sync.Pool drops items with -race")
	}
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	src := genEncText(rand.New(rand.NewSource(1)), 1<<20)
	dst := make([]byte, MaxEncodedLen(len(src)))
	for _, n := range []int{1 << 10, 64 << 10, len(src)} {
		for _, level := range []int{LevelFastest, LevelBalanced, LevelSmallest} {
			if _, err := Encode(dst, src[:n], level); err != nil {
				t.Fatal(err)
			}
			if a := testing.AllocsPerRun(5, func() { Encode(dst, src[:n], level) }); a != 0 {
				t.Errorf("size %d level %d: %v allocations", n, level, a)
			}
		}
	}
}

// simdAsmReturns, with assembly parsers, runs f and returns how often they returned to Go.
var simdAsmReturns func(f func()) int

// simdEncTiers runs f as a subtest with the Go parsers, and with the assembly parsers if there are any, which f must use.
func simdEncTiers(t *testing.T, f func(t *testing.T)) {
	defer func(asm bool) { simdEncAsm = asm }(simdEncAsm)
	simdEncAsm = false
	t.Run("go", f)
	if hasAsm {
		simdEncAsm = true
		t.Run("asm", func(t *testing.T) {
			if simdAsmReturns(func() { f(t) }) == 0 {
				t.Error("the assembly parsers were not used")
			}
		})
	}
}

// simdAsmParser is a Go parser with an assembly version, for blocks of at most max bytes.
type simdAsmParser struct {
	name              string
	k, fastCode, max  int
	noOverlap, budget bool
	parse             func(e *simdEncoder, src []byte)
}

var simdAsmParsers = []simdAsmParser{
	{"SuperFast", simdAsmFast, 1, MaxBlockSize, true, true, func(e *simdEncoder, src []byte) { e.encodeFastBlockGo(src, nil) }},
	{"Fastest", simdAsmBlock, 4096, MaxBlockSize, false, false, func(e *simdEncoder, src []byte) { e.encodeBlockGo(src, nil) }},
	{"Balanced", simdAsmBetter, 0, MaxBlockSize, false, false, func(e *simdEncoder, src []byte) { e.encodeBlockBetterGo(src, nil, nil) }},
	{"SuperFast64K", simdAsmFast64K, 1, 64 << 10, true, true, func(e *simdEncoder, src []byte) { e.encodeFastBlockGo64K(src, nil) }},
	{"Fastest64K", simdAsmBlock64K, 4096, 64 << 10, false, false, func(e *simdEncoder, src []byte) { e.encodeBlockGo64K(src, nil) }},
	{"Balanced64K", simdAsmBetter64K, 0, 64 << 10, false, false, func(e *simdEncoder, src []byte) { e.encodeBlockBetterGo64K(src, nil, nil) }},
}

// simdParseResult is the state of a simdEncoder after a block is parsed, and the block.
type simdParseResult struct {
	pos, rep, chunks, ents, size int
	lits, out, recs, block       []byte
}

// simdParseLevel is the level whose setup simdParseRun parses blocks after the content of a dictionary with.
var simdParseLevel = LevelFastestSIMD

// simdParseRun parses src with the Go parser of p, or its assembly version, as parse does but without the size limit.
// With e.dict, src starts with its content, and its size must be in the size class of p. With a phrase book,
// the parsers take entries, with the tables of blocks over 64 KiB at every size, as parse does.
func simdParseRun(e *simdEncoder, src []byte, p simdAsmParser, asm bool) (r simdParseResult) {
	if n := 2*len(src) + 1<<16; cap(e.out) < n {
		e.out = make([]byte, 0, n)
	}
	e.splitLits, e.fastCode, e.noOverlap, e.budget = false, p.fastCode, p.noOverlap, p.budget
	e.reset(src, 0, 0)
	e.limit = math.MaxInt / 2
	e.keys = 0
	switch {
	case e.dict != nil && e.dict.phrases != nil:
		// The keys of the level of the parser. SuperFast has no setup B.
		level := []int{simdAsmFast: LevelSuperFastSIMD, simdAsmBlock: LevelFastestSIMD, simdAsmBetter: LevelBalancedSIMD}[p.k%simdAsmFast64K]
		e.keys = phraseKeys[level+1]
		if level != LevelSuperFastSIMD {
			level = simdParseLevel
		}
		e.parsePhrases(src, level, p.k%simdAsmFast64K, asm)
	case e.dict != nil:
		// The fast levels share their setup, but SuperFast has no setup B.
		level := simdParseLevel
		if p.k%simdAsmFast64K == simdAsmFast {
			level = LevelSuperFastSIMD
		}
		e.parseDict(src, level, p.k%simdAsmFast64K, asm)
	case asm:
		e.parseAsm(src, p.k)
	default:
		p.parse(e, src)
	}
	if e.nTok > e.tok0 {
		e.endChunk()
	}
	r = simdParseResult{pos: e.pos, rep: e.rep, chunks: e.chunks, ents: e.ents, lits: append(bytes.Clone(e.lits[:e.nLits]), e.tail...),
		out: bytes.Clone(e.out), recs: bytes.Clone(e.chunkRecs)}
	r.size = e.finish()
	r.block = bytes.Clone(e.out)
	return r
}

// simdParseDiff returns how the results of the Go and the assembly parser differ, or "".
func simdParseDiff(g, a simdParseResult) string {
	first := func(x, y []byte) int {
		n := min(len(x), len(y))
		return matchLen(x[:n], y[:n])
	}
	switch {
	case g.pos != a.pos || g.rep != a.rep || g.chunks != a.chunks || g.ents != a.ents:
		return fmt.Sprintf("pos, rep, chunks, entries %d %d %d %d, assembly %d %d %d %d", g.pos, g.rep, g.chunks, g.ents, a.pos, a.rep, a.chunks, a.ents)
	case !bytes.Equal(g.lits, a.lits):
		return fmt.Sprintf("%d literals, assembly %d, first difference at %d", len(g.lits), len(a.lits), first(g.lits, a.lits))
	case !bytes.Equal(g.out, a.out) || !bytes.Equal(g.recs, a.recs):
		return fmt.Sprintf("chunks of %d+%d bytes, assembly %d+%d, first difference at %d", len(g.out), len(g.recs), len(a.out), len(a.recs), first(g.out, a.out))
	case g.size != a.size || !bytes.Equal(g.block, a.block):
		return fmt.Sprintf("block of %d bytes, assembly %d", g.size, a.size)
	}
	return ""
}

// literalHeaderLen returns the size of the shortest header that can encode a
// literal (or repeat) of n bytes.
func literalHeaderLen(n int) int {
	switch {
	case n <= 29:
		return 1
	case n <= 30+0xff:
		return 2
	case n <= 30+0xffff:
		return 3
	}
	return 4
}

// walkLiteralHeaders calls fn for every literal and repeat tag in a block
// body, with the header size used and the length it encodes.
func walkLiteralHeaders(t *testing.T, b []byte, fn func(hdr, length int, repeat bool)) {
	t.Helper()
	s := 0
	for s < len(b) {
		tag := b[s]
		switch tag & 3 {
		case tagLiteral:
			var hdr, length int
			switch x := tag >> 3; {
			case x < 29:
				hdr, length = 1, int(x)+1
			case x == 29:
				hdr, length = 2, 30+int(b[s+1])
			case x == 30:
				hdr, length = 3, 30+(int(b[s+1])|int(b[s+2])<<8)
			default:
				hdr, length = 4, 30+(int(b[s+1])|int(b[s+2])<<8|int(b[s+3])<<16)
			}
			repeat := tag&4 != 0
			fn(hdr, length, repeat)
			s += hdr
			if !repeat {
				s += length
			}
		case tagCopy1:
			s += 2
			if (tag>>2)&15 == 15 {
				s++
			}
		case tagCopy2:
			switch tag >> 2 {
			case 61:
				s += 4
			case 62:
				s += 5
			case 63:
				s += 6
			default:
				s += 3
			}
		case tagCopy2Fused: // or tagCopy3
			lits := int(tag>>3) & 3
			if tag&4 == 0 {
				// Copy2 with 1-4 fused literals.
				s += 3 + lits + 1
				break
			}
			s += 4 + lits
			switch int(tag>>5) | int(b[s-lits-3]&7)<<3 {
			case 61:
				s++
			case 62:
				s += 2
			case 63:
				s += 3
			}
		}
	}
	if s != len(b) {
		t.Fatalf("token walk ended at %d, block is %d bytes", s, len(b))
	}
}

// TestEncodeLiteralHeaderMinimal checks that every encoder writes literals
// with the shortest header that fits their length, in every size class. See
// https://github.com/minio/minlz/issues/79.
func TestEncodeLiteralHeaderMinimal(t *testing.T) {
	sizes := []int{1000, 4000, 16000, 60000, 500000, 2000000}
	if !testing.Short() {
		sizes = append(sizes, MaxBlockSize)
	}
	rng := rand.New(rand.NewSource(1))
	for _, n := range sizes {
		// Keep the incompressible run small enough that every level still
		// compresses the block.
		var litLens []int
		for _, l := range []int{29, 30, 285, 286, 287, n / 4, 30 + 0xffff, 31 + 0xffff, 70000} {
			if l <= n/4 {
				litLens = append(litLens, l)
			}
		}
		for _, litLen := range litLens {
			// Compressible filler around one run of random bytes.
			src := make([]byte, n)
			for i := range src {
				src[i] = "minlz literal headers "[i%22]
			}
			start := (n - litLen) / 2
			rng.Read(src[start : start+litLen])
			for level := LevelSuperFast; level <= LevelSmallest; level++ {
				if level == LevelUncompressed {
					continue
				}
				enc, err := Encode(nil, src, level)
				if err != nil {
					t.Fatal(err)
				}
				isMLZ, lits, _, block, _, err := isMinLZ(enc)
				if err != nil || !isMLZ || lits {
					t.Fatalf("n=%d litLen=%d level=%d: block was not compressed", n, litLen, level)
				}
				longest := 0
				walkLiteralHeaders(t, block, func(hdr, length int, repeat bool) {
					if !repeat {
						longest = max(longest, length)
					}
					if want := literalHeaderLen(length); hdr != want {
						t.Errorf("n=%d litLen=%d level=%d: repeat=%v length %d uses a %d-byte header, want %d",
							n, litLen, level, repeat, length, hdr, want)
					}
				})
				if longest < litLen-16 {
					t.Errorf("n=%d litLen=%d level=%d: longest literal is %d bytes; test input is not doing its job",
						n, litLen, level, longest)
				}
			}
		}
	}
}

// bestEndInput returns k segments of random bytes and 4 equal bytes, then random bytes and t equal bytes.
// The first random run has first bytes, the others 400. LevelSmallest emits each segment as a literal
// header, its literals and a repeat, which is one byte more than the segment.
func bestEndInput(k, t, first int) []byte {
	x := uint64(0x9E3779B97F4A7C15)
	rnd := func(avoid byte) byte {
		for {
			x ^= x << 13
			x ^= x >> 7
			x ^= x << 17
			if b := byte(x >> 24); b != avoid && b != avoid+1 {
				return b
			}
		}
	}
	var v []byte
	for a := 1; a <= k+1; a++ {
		n := 400
		if a == 1 {
			n = first
		}
		for range n {
			v = append(v, rnd(byte(a)))
		}
		v = append(v, bytes.Repeat([]byte{byte(a)}, 4)...)
	}
	return append(v[:len(v)-4], bytes.Repeat([]byte{byte(k + 1)}, t)...)
}

// TestEncodeBestEnd checks that the last emission of LevelSmallest stays inside dst.
// encodeBlockBest checks its size limit before the literal header and the operation.
func TestEncodeBestEnd(t *testing.T) {
	step := 1
	if testing.Short() {
		step = 3
	}
	for k := 30; k <= 60; k += step {
		for tt := 30; tt <= 70; tt++ {
			src := bestEndInput(k, tt, 400)
			n := MaxEncodedLen(len(src))
			buf := bytes.Repeat([]byte{0xa5}, n+16)
			enc, err := Encode(buf[:0:n], src, LevelSmallest)
			if err != nil {
				t.Fatal(err)
			}
			if len(enc) > n || !bytes.Equal(buf[n:], bytes.Repeat([]byte{0xa5}, 16)) {
				t.Fatalf("k=%d t=%d: %d bytes, dst is %d", k, tt, len(enc), n)
			}
			if dec, err := Decode(nil, enc); err != nil || !bytes.Equal(dec, src) {
				t.Fatalf("k=%d t=%d: round trip: %v", k, tt, err)
			}
		}
	}
	// Blocks of the stream block size, whose output ends past and just inside dst.
	for _, x := range [][3]int{{161, 166, 326}, {161, 167, 325}} {
		src := bestEndInput(x[0], x[1], x[2])
		var want []byte
		for _, c := range []int{1, 2} {
			var buf bytes.Buffer
			w := NewWriter(&buf, WriterBlockSize(len(src)), WriterLevel(LevelSmallest), WriterConcurrency(c))
			if err := w.EncodeBuffer(src); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			if c == 1 {
				want = append(want, buf.Bytes()...)
			} else if !bytes.Equal(buf.Bytes(), want) {
				t.Errorf("%v: concurrent EncodeBuffer differs from serial", x)
			}
			dec, err := io.ReadAll(NewReader(&buf))
			if err != nil || !bytes.Equal(dec, src) {
				t.Fatalf("%v: round trip: %v", x, err)
			}
		}
	}
}

// TestEncodeBestTablesClean checks that the Smallest encoders return their tables clean.
// putBestTables zeroes only the slots of the block, and a slot left behind would change the next block.
// The pools keep a table per P: on one P the encoder gets the tables put in the pool.
// The race detector drops some Puts, so an encode counts only when those tables come back.
func TestEncodeBestTablesClean(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	// A GC empties the pools.
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	text := expand(readFile(t, "testdata/Mark.Twain-Tom.Sawyer.txt"), bestRehashMax+1)
	sizes := []int{100, 4096, 65536}
	if !testing.Short() {
		sizes = append(sizes, bestRehashMax, bestRehashMax+1)
	}
	dirty := func(tab []uint64) bool { return slices.ContainsFunc(tab, func(v uint64) bool { return v != 0 }) }
	for _, n := range sizes {
		for _, level := range []int{LevelSmallest, LevelSmallestSIMD} {
			checked := false
			for try := 0; try < 50 && !checked; try++ {
				l, s := getBestTables()
				putBestTables(l, s, nil)
				if _, err := Encode(nil, text[len(text)-n:], level); err != nil {
					t.Fatal(err)
				}
				l2, s2 := getBestTables()
				if checked = l2 == l && s2 == s; checked && (dirty(l[:]) || dirty(s[:])) {
					t.Errorf("size %d level %d: tables not clean", n, level)
				}
				putBestTables(l2, s2, nil)
			}
			if !checked {
				t.Errorf("size %d level %d: the pools never returned the tables", n, level)
			}
		}
	}
}

// TestEncodeBetterLTableClean checks that encodeBlockBetterGo64K returns its long table clean,
// as TestEncodeBestTablesClean. A slot left behind could point past the end of the next block.
func TestEncodeBetterLTableClean(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	text := expand(readFile(t, "testdata/Mark.Twain-Tom.Sawyer.txt"), 65536)
	dst := make([]byte, MaxEncodedLen(len(text)))
	for _, n := range []int{100, betterRehashMax, betterRehashMax + 1, 65536} {
		checked := false
		for try := 0; try < 50 && !checked; try++ {
			tab, _ := encLPool64K.Get().(*[1 << 15]uint16)
			if tab == nil {
				tab = new([1 << 15]uint16)
			}
			encLPool64K.Put(tab)
			encodeBlockBetterGo64K(dst, text[len(text)-n:], nil, nil, 0, 1)
			got, _ := encLPool64K.Get().(*[1 << 15]uint16)
			if checked = got == tab; checked && slices.ContainsFunc(tab[:], func(v uint16) bool { return v != 0 }) {
				t.Errorf("size %d: long table not clean", n)
			}
			if got != nil {
				encLPool64K.Put(got)
			}
		}
		if !checked {
			t.Errorf("size %d: the pool never returned the table", n)
		}
	}
}

// TestEmitLiteralSizeN checks the LevelSmallest literal header estimate against emitLiteral.
func TestEmitLiteralSizeN(t *testing.T) {
	lit := make([]byte, 65600)
	dst := make([]byte, len(lit)+16)
	for n := 1; n <= len(lit); n++ {
		// The header size only steps after 29, 285 and 65565; copying every length between is slow under -race.
		if n > 320 && n < 65530 && n%97 != 0 {
			continue
		}
		if got, want := emitLiteralSizeN(n), emitLiteral(dst, lit[:n])-n; got != want {
			t.Fatalf("n=%d: emitLiteralSizeN is %d, emitLiteral wrote a %d-byte header", n, got, want)
		}
	}
}

// TestSuperFastMaxOffset places an 8-byte match at offset maxCopy3Offset+delta
// that only one encodeFastBlockGo probe can find: the one at s+k (k 0..2), or
// the one right after a copy that ends there (k 3). The sizes check that the
// match is taken at delta 0 and rejected at delta 1; an offset of
// maxCopy3Offset+1 wraps to minCopy3Offset and decodes to wrong bytes.
// The data and sizes match minlz-rs l0_max_offset_probes.
func TestSuperFastMaxOffset(t *testing.T) {
	const X = 1000
	rng := uint64(7) + 0x9E3779B97F4A7C15
	rnd := func(b []byte) {
		for i := range b {
			rng ^= rng << 13
			rng ^= rng >> 7
			rng ^= rng << 17
			b[i] = byte(rng) | 1
		}
	}
	marker, tail := make([]byte, 24), make([]byte, 16)
	rnd(marker)
	rnd(tail)
	for k, sizes := range [][2]int{{68, 72}, {67, 72}, {66, 72}, {101, 98}} {
		for delta, want := range sizes {
			y := X + maxCopy3Offset + delta
			src := make([]byte, y+4096)
			copy(src[X:], marker)
			at := k
			if k == 3 {
				copy(src[X+100:], tail)
				copy(src[y-16:], tail)
				at = 0
			}
			for i, b := range marker {
				if i < at || i >= at+8 {
					b ^= 0x80
				}
				src[y+i] = b
			}
			enc, err := Encode(nil, src, LevelSuperFast)
			if err != nil {
				t.Fatal(err)
			}
			goEnc := encodeGo(nil, src, LevelSuperFast)
			for name, enc := range map[string][]byte{"go": goEnc, "default": enc} {
				dec, err := Decode(nil, enc)
				if err != nil || !bytes.Equal(dec, src) {
					t.Errorf("%s k %d delta %d: roundtrip mismatch (err=%v)", name, k, delta, err)
				}
			}
			if len(goEnc) != want {
				t.Errorf("k %d delta %d: encodeFastBlockGo size %d, want %d (sizes shared with minlz-rs l0_max_offset_probes: regenerate both if the encodeFastBlockGo parse changes on purpose)",
					k, delta, len(goEnc), want)
			}
		}
	}
}

// TestSIMDEncodeEscapesStored checks that a chunk with more escapes than a pivco block holds stores them.
// Each operation has long literals and a long match, so two escapes.
func TestSIMDEncodeEscapesStored(t *testing.T) {
	const lits, ml, off = simdMaxLen + 8, simdMaxLen + 8, 2 * simdMaxLen
	for _, tc := range []struct {
		ops    int
		stored int // chunks that store their escapes
	}{{pivco.MaxBlockSize / 2, 0}, {pivco.MaxBlockSize/2 + 1, 1}} {
		rng := rand.New(rand.NewSource(1))
		src := genEncRandom(rng, off)
		for range tc.ops {
			src = append(src, genEncRandom(rng, lits)...)
			for range ml {
				src = append(src, src[len(src)-off])
			}
		}
		block := make([]byte, MaxEncodedLen(len(src)))
		e := simdEncoder{out: block[1:1:len(block)]}
		e.reset(src, 0, 0)
		// The first operation also has the literals before its copy.
		e.emitCopyLits(src[:off+lits], off, ml)
		for p := off + lits + ml; p < len(src); p += lits + ml {
			e.emitRepeatLits(src[p:p+lits], ml)
		}
		// A chunk of simdChunkOps operations has already ended.
		if e.nTok > 0 {
			e.endChunk()
		}
		n := e.finish()
		if n == 0 {
			t.Fatal("block not encoded")
		}
		enc := block[:n+1]
		if got, err := reference.DecodeSIMDBlockStrict(enc); err != nil || !bytes.Equal(got, src) {
			t.Fatalf("%d operations: reference: %v", tc.ops, err)
		}
		if got, err := Decode(nil, enc); err != nil || !bytes.Equal(got, src) {
			t.Fatalf("%d operations: decode: %v", tc.ops, err)
		}
		var modes [simdLits + 1][8]int
		var flags [2]int
		simdTestStats(t, enc, &modes, &flags)
		if modes[simdEsc][simdStored] != tc.stored {
			t.Errorf("%d operations: escape modes %v, want %d stored", tc.ops, modes[simdEsc], tc.stored)
		}
	}
}

// TestSIMDEncodeLiteralsStored checks that LevelSuperFastSIMD only codes literal blocks that save more than 1/16
// and LevelFastestSIMD more than 1/32, and that the other levels code any saving.
// The first quarter of each input is random bytes below the alphabet size, which only literals can code,
// and the rest repeats 64 bytes, so the block is small enough either way.
func TestSIMDEncodeLiteralsStored(t *testing.T) {
	const n = 1 << 20
	levels := [...]int{LevelSuperFastSIMD, LevelFastestSIMD, LevelBalancedSIMD, LevelSmallestSIMD}
	for _, tc := range []struct {
		alphabet int
		stored   [len(levels)]bool
	}{
		{256, [...]bool{true, true, true, true}},
		{240, [...]bool{true, true, false, false}},   // 16 codes of 7 bits and 224 of 8 save 0.8%
		{224, [...]bool{true, true, false, false}},   // 1.8%
		{192, [...]bool{true, false, false, false}},  // 4.2%
		{128, [...]bool{false, false, false, false}}, // 12.5%
		{64, [...]bool{false, false, false, false}},  // 25%
	} {
		rng := rand.New(rand.NewSource(1))
		src := make([]byte, n/4, n)
		for i := range src {
			src[i] = byte(rng.Intn(tc.alphabet))
		}
		src = append(src, bytes.Repeat(genEncRandom(rng, 64), n/64)...)[:n]
		for i, level := range levels {
			enc, err := Encode(nil, src, level)
			if err != nil {
				t.Fatal(err)
			}
			if got, err := reference.DecodeSIMDBlockStrict(enc); err != nil || !bytes.Equal(got, src) {
				t.Fatalf("alphabet %d, level %d: reference: %v", tc.alphabet, level, err)
			}
			if got, err := Decode(nil, enc); err != nil || !bytes.Equal(got, src) {
				t.Fatalf("alphabet %d, level %d: decode: %v", tc.alphabet, level, err)
			}
			var modes [simdLits + 1][8]int
			var flags [2]int
			simdTestStats(t, enc, &modes, &flags)
			blocks := 0
			for _, m := range modes[simdLits] {
				blocks += m
			}
			stored := modes[simdLits][simdStored]
			// The last literal block also has literals of the part that repeats, as many as the parser skips,
			// so it can differ from the others.
			if blocks < 4 || !tc.stored[i] && stored > 1 || tc.stored[i] && stored < blocks-1 {
				t.Errorf("alphabet %d, level %d: %d of %d literal blocks stored, want stored %v", tc.alphabet, level, stored, blocks, tc.stored[i])
			}
		}
	}
}

// TestUltraClassicPrices checks that every operation LevelUltra emits takes the bytes its parser priced.
func TestUltraClassicPrices(t *testing.T) {
	lits, dst := make([]byte, maxCopy2Lits+1), make([]byte, 32)
	var lens []int
	for ml := 1; ml <= 400; ml++ {
		lens = append(lens, ml)
	}
	lens = append(lens, 65565, 65566, 65599, 65600, 65601, 1<<20)
	for _, off := range []int{1, 63, 64, 1024, 1025, 65535, 65536, 65599, 65600, maxCopy3Offset} {
		for _, ml := range lens {
			for nl := range len(lits) + 1 {
				for _, rep := range []int{off, off + 1} {
					want := ultraHdr(nl) + nl + ultraHdr(ml)
					if rep != off {
						if ml < 4 {
							continue
						}
						want = ultraHdr(nl) + nl + ultraClassicCopy(off, ml, nl)
					}
					if got := ultraEmitOp(dst, lits[:nl], off, ml, rep, false); got != want {
						t.Errorf("%d literals, %d bytes at offset %d, repeat %d: %d bytes, priced %d", nl, ml, off, rep, got, want)
					}
				}
			}
		}
	}
}

// TestUltraClassicSteps checks that the size of a classic match only changes after the lengths of ultraClassicSteps.
func TestUltraClassicSteps(t *testing.T) {
	step := make(map[int]bool)
	for _, s := range ultraClassicSteps[:len(ultraClassicSteps)-1] {
		step[s] = true
	}
	for _, off := range []int{1, 63, 64, 1024, 1025, 65535, 65536, 65599, 65600, maxCopy3Offset} {
		for nl := range maxCopy2Lits + 3 {
			for _, rep := range []int{off, off + 1} {
				for _, t5 := range []bool{false, true} {
					for ml := 2; ml <= 1<<17; ml++ {
						a, b := ultraClassicSize(off, ml-1, nl, rep, t5), ultraClassicSize(off, ml, nl, rep, t5)
						if a != b && !step[ml-1] {
							t.Fatalf("offset %d, %d literals, repeat %d, t5 %v: %d bytes take %d, %d take %d", off, nl, rep, t5, ml-1, a, ml, b)
						}
					}
				}
			}
		}
	}
}

// TestUltraOffsets checks the ultra levels on matches at the offsets where classic copies change, and past the largest.
func TestUltraOffsets(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for _, off := range []int{63, 64, 1024, 1025, 65599, 65600, maxCopy3Offset, maxCopy3Offset + 1} {
		if testing.Short() && off > 65600 {
			continue
		}
		src := make([]byte, off+64<<10)
		rng.Read(src[:off])
		for i := off; i < len(src); i++ {
			src[i] = src[i-off]
		}
		for _, level := range []int{LevelUltra, LevelUltraSIMD} {
			enc, err := Encode(nil, src, level)
			if err != nil {
				t.Fatal(err)
			}
			if dec, err := Decode(nil, enc); err != nil || !bytes.Equal(dec, src) {
				t.Fatalf("level %d offset %d: roundtrip mismatch (err=%v)", level, off, err)
			}
			if (level == LevelUltraSIMD || off <= maxCopy3Offset) && len(enc) > len(src)-32<<10 {
				t.Errorf("level %d offset %d: %d bytes, the match was not taken", level, off, len(enc))
			}
		}
	}
}

// TestUltraMatchToEnd parses blocks that end in a run which also occurs shortly before, so the 3-byte hash
// and the tree both find a match to the end of the block.
func TestUltraMatchToEnd(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for _, run := range []int{9, 16, 100, 300} {
		src := make([]byte, 3000+2*run)
		rng.Read(src)
		clear(src[1000 : 1000+run])
		clear(src[len(src)-run:])
		for _, short := range []bool{false, true} {
			n := 0
			for _, q := range (&ultraParser{r0: 1}).parseSIMD(src, short, encodeOpts{}) {
				n += int(q.ll + q.ml)
			}
			if n > len(src) {
				t.Fatalf("run %d short %v: sequences cover %d of %d bytes", run, short, n, len(src))
			}
		}
	}
}

// TestUltraShortRepeats checks that the short parse doesn't price a match at the repeat offset of less than
// 4 bytes without literals: the 3-byte hash can find one right after a match.
func TestUltraShortRepeats(t *testing.T) {
	src := make([]byte, 4096)
	rand.New(rand.NewSource(1)).Read(src)
	u := &ultraParser{r0: 1}
	u.parseSIMD(src, true, encodeOpts{})
	const rep = 100
	u.opt[0] = ultraOpt{rep: rep}
	for pos := 1; pos <= 3; pos++ {
		u.opt[pos] = ultraOpt{price: ultraMaxPrice, litlen: int32(pos)}
	}
	u.relaxSIMD(0, 3, []ultraMatch{{rep, 3}}, u.repFor(rep, 0))
	if u.opt[3].mlen != 0 {
		t.Fatalf("priced a repeat of %d bytes without literals", u.opt[3].mlen)
	}
}

// TestUltraShortRepeatCommit checks that a match the parse commits at the end of its window is not a repeat of
// less than 4 bytes without literals either. Overlapping entries, which keep the repeat offset 1, carry the window
// from position 1 to an entry that ends in 'z' 3 bytes before its end, and "zzz" follows.
func TestUltraShortRepeatCommit(t *testing.T) {
	src := make([]byte, ultraOptNum+64)
	rand.New(rand.NewSource(1)).Read(src)
	end := 1 + ultraOptNum - 3
	copy(src[end-1:], "zzzz")
	src[end+3] = 'y'
	var ents [][]byte
	for p := 1; p+13 <= end; p += 8 {
		ents = append(ents, src[p:p+13])
	}
	// The window goes on past end.
	ents = append(ents, src[end-3:end+2])
	d, err := phraseTemp(nil, ents)
	if err != nil {
		t.Fatal(err)
	}
	u := new(ultraParser)
	u.ph, u.r0 = d.phrases.chainIndex(), 1
	rep := 1
	for _, q := range u.parseSIMD(src, true, encodeOpts{}) {
		off, ml := int(q.off), int(q.ml)
		if q.ll == 0 && off == rep && ml < 4 {
			t.Fatalf("repeat of %d bytes without literals", ml)
		}
		if off > 0 {
			rep = ultraRepAfter(off, ml)
		}
	}
}

// TestUltraShortMatches checks that LevelUltraSIMD takes short matches on a block of 16-bit samples, which
// gain from them, and that it decodes.
func TestUltraShortMatches(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	src := make([]byte, ultraSampled+64<<10)
	v := 30000
	for i := 0; i < len(src); i += 2 {
		v += rng.Intn(33) - 16
		src[i], src[i+1] = byte(v), byte(v>>8)
	}
	e := new(simdEncoder)
	e.freeTables = true
	if !e.ultraSampleShort(src) {
		t.Fatal("the samples did not take short matches")
	}
	enc, err := Encode(nil, src, LevelUltraSIMD)
	if err != nil {
		t.Fatal(err)
	}
	if dec, err := Decode(nil, enc); err != nil || !bytes.Equal(dec, src) {
		t.Fatalf("roundtrip mismatch (err=%v)", err)
	}
}

// TestUltraFallbackGate checks when blocks of more than ultraFallbackAll try ultraFallback, and that LevelUltraSIMD
// still takes it on hex of random bytes, where Smallest's parse is about 7% smaller.
func TestUltraFallbackGate(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	hex := make([]byte, 2<<20)
	for i := range hex {
		hex[i] = "0123456789abcdef"[rng.Intn(16)]
	}
	// The order-0 entropy of hex is 4 bits a byte.
	h0 := len(hex) / 2
	e := new(simdEncoder)
	for _, c := range []struct {
		src  []byte
		n    int
		want bool
	}{
		{hex[:ultraFallbackAll], h0 / 4, true},
		{hex[:ultraFallbackAll+1], h0 / 4, false},
		{hex, 0, true},
		{hex, h0, true},
		{hex, h0 * 8 / 10, false},
		{hex, len(hex)/32 - 1, true},
	} {
		if got := e.ultraTryFallback(c.src, c.n); got != c.want {
			t.Errorf("%d bytes encoded to %d: try fallback %v, want %v", len(c.src), c.n, got, c.want)
		}
	}
	ultra, err := Encode(nil, hex, LevelUltraSIMD)
	if err != nil {
		t.Fatal(err)
	}
	smallest, err := Encode(nil, hex, LevelSmallestSIMD)
	if err != nil {
		t.Fatal(err)
	}
	// The fallback keeps Ultra's free tables, which can pick other tables than Smallest: practically never larger.
	if len(ultra) > len(smallest)+len(smallest)/1000 {
		t.Errorf("LevelUltraSIMD %d bytes, LevelSmallestSIMD %d", len(ultra), len(smallest))
	}
	if dec, err := Decode(nil, ultra); err != nil || !bytes.Equal(dec, hex) {
		t.Fatalf("roundtrip mismatch (err=%v)", err)
	}
}

// TestUltraSIMDOps checks that LevelUltraSIMD fits an 8 MB block of an operation every 3 bytes in the chunks
// of a block, without the fallback to LevelSmallestSIMD, and that it never parses a repeat of less than 4 bytes
// without literals: a block has room for operations of 3 bytes on average.
func TestUltraSIMDOps(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	// Matches of 35 bytes, which run on for 8 bytes into a longer match. The parser can take 32 bytes,
	// then the next 3 at the same offset to reach the longer match, but not as a repeat without literals.
	var split []byte
	for len(split) < 512<<10 {
		far := make([]byte, 64)
		rng.Read(far)
		pad := make([]byte, 40+rng.Intn(40))
		rng.Read(pad)
		split = append(append(split, far...), pad...)
		split = append(append(split, split[len(split)-35:]...), far[:8]...)
		r := make([]byte, 1+rng.Intn(8))
		rng.Read(r)
		split = append(append(split, far...), r...)
	}
	for b := split; len(b) > 0; b = b[min(len(b), 64<<10):] {
		for _, short := range []bool{false, true} {
			rep := 1
			for _, q := range (&ultraParser{r0: 1}).parseSIMD(b[:min(len(b), 64<<10)], short, encodeOpts{}) {
				off, ml := int(q.off), int(q.ml)
				if q.ll == 0 && off == rep && ml < 4 {
					t.Fatalf("short %v: repeat of %d bytes without literals", short, ml)
				}
				rep = ultraRepAfter(off, ml)
			}
		}
	}
	n := MaxBlockSize
	if testing.Short() {
		n = 256 << 10
	}
	// A literal, then 2 bytes at the repeat offset 3.
	src := make([]byte, n)
	for i := range src {
		src[i] = byte(i % 3)
		if i%3 == 0 {
			src[i] = byte(rng.Intn(256))
		}
	}
	block := make([]byte, MaxEncodedLen(n))
	e := simdEncoder{out: block[1:1:len(block)]}
	e.parse(src, LevelUltraSIMD)
	size := e.finish()
	got, err := reference.DecodeSIMDBlockStrict(block[:size+1])
	if size == 0 || err != nil || !bytes.Equal(got, src) {
		t.Fatalf("block of %d bytes in %d chunks, roundtrip mismatch (err=%v)", size, e.chunks, err)
	}
}

// TestUltraStreamCounts checks that the statistics of a LevelUltraSIMD parse count the values that the emitters write
// to the operation streams, which its prices and its choice of stored streams assume.
func TestUltraStreamCounts(t *testing.T) {
	src := simdTestParseInput(rand.New(rand.NewSource(1)))[:64<<10]
	for _, maxLen := range []uint8{0, 3} {
		u := new(ultraParser)
		u.simd, u.minRep, u.maxOff, u.limit = true, 2, len(src)-1, math.MaxInt
		u.st.init(src)
		if maxLen != 0 {
			u.maxOp = simdMaxOps[maxLen]
			u.st.maxOp = u.maxOp
		}
		first := u.st
		seqs := u.parse(src, 0, 1)
		block := make([]byte, MaxEncodedLen(len(src)))
		e := simdEncoder{out: block[1:1:len(block)], opts: encodeOpts{maxLen: maxLen}}
		e.reset(src, 0, 0)
		ultraEmitSIMD(&e, src, seqs)
		if e.chunks != 0 {
			t.Fatal("more than one chunk")
		}
		for k, x := range [...]struct {
			vals      []byte
			cur, prev []uint32
		}{
			{e.tok[:e.nTok], u.st.tok[:], first.tok[:]},
			{e.ll[:e.nLL], u.st.ll[:], first.ll[:]},
			{e.offc[:e.nOffc], u.st.off[:], first.off[:]},
			{e.esc[:e.nEsc], u.st.esc[:], first.esc[:]},
		} {
			var h [256]uint32
			for _, v := range x.vals {
				h[v]++
			}
			for v := range x.cur {
				if got := x.cur[v] - x.prev[v]; got != h[v] {
					t.Errorf("maxLen %d, stream %d value %d: counted %d, emitted %d", maxLen, k, v, got, h[v])
				}
			}
		}
		if e.nEsc == 0 || e.nOffc < 100 {
			t.Errorf("maxLen %d: few escapes (%d) or offsets (%d) to compare", maxLen, e.nEsc, e.nOffc)
		}
	}
}

// TestUltraEmitMinMatch checks that ultraEmitSIMD leaves as literals a match shorter than EncoderMinMatch, which the
// parse takes whole at the end of its window and a near-align move can make of a later repeat, and a repeat without
// literals of under 4 bytes, which a move can make of a new offset.
func TestUltraEmitMinMatch(t *testing.T) {
	src := genEncRandom(rand.New(rand.NewSource(1)), 4096)
	copy(src[100:108], src[50:58])
	copy(src[208:218], src[158:168])
	for _, c := range []struct {
		minMatch uint8
		seqs     []ultraSeq
	}{
		{2, []ultraSeq{{ll: 100, off: 50, ml: 5}, {ll: 103, off: 50, ml: 10}}},
		{0, []ultraSeq{{ll: 100, off: 50, ml: 5}, {ll: 0, off: 50, ml: 3}}},
	} {
		block := make([]byte, MaxEncodedLen(len(src)))
		e := simdEncoder{out: block[1:1:len(block)], opts: encodeOpts{minMatch: c.minMatch}}
		e.reset(src, 0, 0)
		ultraEmitSIMD(&e, src, c.seqs)
		if ops := e.nTok; ops != 1 {
			t.Errorf("%+v: %d operations, want 1", c, ops)
		}
	}
}

// TestSIMDEncodeMinSaving checks that blocks up to simdMinSaving bytes skip SIMD encoding
// and return incompressible across all SIMD levels without touching encoder state.
func TestSIMDEncodeMinSaving(t *testing.T) {
	src := bytes.Repeat([]byte("a"), simdMinSaving)
	dst := make([]byte, MaxEncodedLen(simdMinSaving))
	for _, level := range simdLevels {
		for _, size := range []int{minNonLiteralBlockSize, 32, simdMinSaving} {
			in := src[:size]
			if n := encodeBlockSIMD(nil, in, level, encodeOpts{}); n != 0 {
				t.Fatalf("level %d, %d bytes: got %d, want 0", level, size, n)
			}
			if allocs := testing.AllocsPerRun(5, func() { encodeBlockSIMD(nil, in, level, encodeOpts{}) }); allocs != 0 {
				t.Fatalf("level %d, %d bytes: allocated %.1f times/run, want 0", level, size, allocs)
			}
			if got := TryEncode(dst, in, level); got != nil {
				t.Fatalf("TryEncode level %d, %d bytes: got %d bytes, want nil", level, size, len(got))
			}
			enc, err := Encode(dst, in, level)
			if err != nil {
				t.Fatalf("Encode level %d, %d bytes: %v", level, size, err)
			}
			if dec, err := Decode(nil, enc); err != nil || !bytes.Equal(dec, in) {
				t.Fatalf("Decode level %d, %d bytes: %v", level, size, err)
			}
		}
	}
}

// TestAlignBlocked checks alignBlocked against the byte by byte model: each byte of the 32 byte load
// comes from its youngest store, and the load waits if that store doesn't start a multiple of 8 before it.
func TestAlignBlocked(t *testing.T) {
	model := func(src, s1, s0 int) bool {
		for p := src; p < src+32; p++ {
			switch {
			case s1 >= 0 && p >= s1 && p < s1+32:
				if (src-s1)&7 != 0 {
					return true
				}
			case s0 >= 0 && p >= s0 && p < s0+32:
				if (src-s0)&7 != 0 {
					return true
				}
			}
		}
		return false
	}
	const base = 200
	for s1 := base - 100; s1 <= base; s1++ {
		for _, s0 := range []int{-1, s1 - 1, s1 - 7, s1 - 8, s1 - 31, s1 - 32, s1 - 33, s1 - 64} {
			for src := base - 80; src < base; src++ {
				if got, want := alignBlocked(src, s1, s0), model(src, s1, s0); got != want {
					t.Fatalf("alignBlocked(%d, %d, %d) = %v, want %v", src, s1, s0, got, want)
				}
			}
		}
	}
}

// TestNearAlignLimits checks that near-align moves keep EncoderLimitBackRef, and leave repeats shorter than
// EncoderMinMatch, which a move would make new offsets, and with EncoderMinMatch(1) matches of 4 bytes.
func TestNearAlignLimits(t *testing.T) {
	src := genEncRandom(rand.New(rand.NewSource(1)), 400)
	// A match of 20 bytes at offset 90 ends at 300, where one of 8 bytes at offset 10 starts. Its load from 290 waits
	// for the store at 300; the same bytes are at 200.
	copy(src[280:300], src[190:210])
	copy(src[300:308], src[290:298])
	for _, c := range []struct {
		limit, minMatch, n int
		minNear, rep       bool
		want               int
	}{
		{math.MaxInt, 0, 8, false, false, 100},
		{math.MaxInt, 0, 8, false, true, 100},
		{99, 0, 8, false, false, 10},
		{math.MaxInt, 10, 8, false, true, 10},
		{math.MaxInt, 0, 4, false, false, 100},
		{math.MaxInt, 0, 4, true, true, 10},
		{math.MaxInt, 0, 8, true, true, 100},
	} {
		var a nearAligner
		a.reset(c.limit, c.minMatch, c.minNear)
		a.add(280, 20, 90)
		if off, _ := a.choose(src, 300, 300, 10, c.n, c.rep); off != c.want {
			t.Errorf("%+v: offset %d", c, off)
		}
	}
}
