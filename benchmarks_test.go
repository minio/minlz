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
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/minio/minlz/internal/reference"
	"github.com/zeebo/xxh3"
)

// testFiles' values are copied directly from
// https://raw.githubusercontent.com/google/snappy/master/snappy_unittest.cc
// The label field is unused in snappy-go.
var testFiles = []struct {
	label     string
	filename  string
	sizeLimit int
}{
	{"html", "html", 0},
	{"urls", "urls.10K", 0},
	{"jpg", "fireworks.jpeg", 0},
	{"jpg_200b", "fireworks.jpeg", 200},
	{"pdf", "paper-100k.pdf", 0},
	{"html4", "html_x_4", 0},
	{"txt1", "alice29.txt", 0},
	{"txt2", "asyoulik.txt", 0},
	{"txt3", "lcet10.txt", 0},
	{"txt4", "plrabn12.txt", 0},
	{"pb", "geo.protodata", 0},
	{"gaviota", "kppkn.gtb", 0},
	{"txt1_128b", "alice29.txt", 128},
	{"txt1_1000b", "alice29.txt", 1000},
	{"txt1_10000b", "alice29.txt", 10000},
	{"txt1_20000b", "alice29.txt", 20000},
}

const (
	// The benchmark data files are at this canonical URL.
	benchURL = "https://raw.githubusercontent.com/google/snappy/master/testdata/"
)

func BenchmarkDecodeBlockSingle(b *testing.B) {
	for i := range testFiles {
		b.Run(fmt.Sprint(i, "-", testFiles[i].label), func(b *testing.B) {
			if err := downloadBenchmarkFiles(b, testFiles[i].filename); err != nil {
				b.Fatalf("failed to download testdata: %s", err)
			}
			bDir := filepath.FromSlash(*benchdataDir)
			data := readFile(b, filepath.Join(bDir, testFiles[i].filename))
			if testFiles[i].sizeLimit > 0 && len(data) > testFiles[i].sizeLimit {
				data = data[:testFiles[i].sizeLimit]
			}
			benchDecode(b, data)
		})
	}
}

func BenchmarkDecodeBlockParallel(b *testing.B) {
	for i := range testFiles {
		b.Run(fmt.Sprint(i, "-", testFiles[i].label), func(b *testing.B) {
			benchFile(b, i, true)
		})
	}
}

func BenchmarkEncodeBlockSingle(b *testing.B) {
	for i := range testFiles {
		b.Run(fmt.Sprint(i, "-", testFiles[i].label), func(b *testing.B) {
			if err := downloadBenchmarkFiles(b, testFiles[i].filename); err != nil {
				b.Fatalf("failed to download testdata: %s", err)
			}
			bDir := filepath.FromSlash(*benchdataDir)
			data := readFile(b, filepath.Join(bDir, testFiles[i].filename))
			if testFiles[i].sizeLimit > 0 && len(data) > testFiles[i].sizeLimit {
				data = data[:testFiles[i].sizeLimit]
			}
			benchEncode(b, data)
		})
	}
}

func BenchmarkEncodeBlockParallel(b *testing.B) {
	for i := range testFiles {
		b.Run(fmt.Sprint(i, "-", testFiles[i].label), func(b *testing.B) {
			benchFile(b, i, false)
		})
	}
}

func BenchmarkTwainEncode1e1(b *testing.B) { benchTwain(b, 1e1, false) }
func BenchmarkTwainEncode1e2(b *testing.B) { benchTwain(b, 1e2, false) }
func BenchmarkTwainEncode1e3(b *testing.B) { benchTwain(b, 1e3, false) }
func BenchmarkTwainEncode1e4(b *testing.B) { benchTwain(b, 1e4, false) }
func BenchmarkTwainEncode1e5(b *testing.B) { benchTwain(b, 1e5, false) }
func BenchmarkTwainEncode1e6(b *testing.B) { benchTwain(b, 1e6, false) }

func BenchmarkTwainDecode1e1(b *testing.B) { benchTwain(b, 1e1, true) }
func BenchmarkTwainDecode1e2(b *testing.B) { benchTwain(b, 1e2, true) }
func BenchmarkTwainDecode1e3(b *testing.B) { benchTwain(b, 1e3, true) }
func BenchmarkTwainDecode1e4(b *testing.B) { benchTwain(b, 1e4, true) }
func BenchmarkTwainDecode1e5(b *testing.B) { benchTwain(b, 1e5, true) }
func BenchmarkTwainDecode1e6(b *testing.B) { benchTwain(b, 1e6, true) }

func benchTwain(b *testing.B, n int, decode bool) {
	data := expand(readFile(b, "testdata/Mark.Twain-Tom.Sawyer.txt"), n)
	if decode {
		benchDecode(b, data)
	} else {
		benchEncode(b, data)
	}
}

func benchDecode(b *testing.B, src []byte) {
	b.Run("ref", func(b *testing.B) {
		encoded, _ := reference.EncodeBlock(src)
		b.SetBytes(int64(len(src)))
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, err := reference.DecodeBlock(encoded)
			if err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(100*float64(len(encoded))/float64(len(src)), "pct")
	})
	b.Run("level-1", func(b *testing.B) {
		encoded := encodeGo(nil, src, LevelFastest)
		b.SetBytes(int64(len(src)))
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, err := Decode(src[:0], encoded)
			if err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(100*float64(len(encoded))/float64(len(src)), "pct")
	})
	b.Run("level-2", func(b *testing.B) {
		encoded := encodeGo(nil, src, LevelBalanced)
		b.SetBytes(int64(len(src)))
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, err := Decode(src[:0], encoded)
			if err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(100*float64(len(encoded))/float64(len(src)), "pct")
	})
	b.Run("level-3", func(b *testing.B) {
		encoded := encodeGo(nil, src, LevelSmallest)
		b.SetBytes(int64(len(src)))
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, err := Decode(src[:0], encoded)
			if err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(100*float64(len(encoded))/float64(len(src)), "pct")
	})
	for level := LevelSuperFastSIMD; level <= LevelSmallestSIMD; level++ {
		b.Run(fmt.Sprintf("level-%d", level), func(b *testing.B) {
			encoded, _ := Encode(nil, src, level)
			b.SetBytes(int64(len(src)))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_, err := Decode(src[:0], encoded)
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(100*float64(len(encoded))/float64(len(src)), "pct")
		})
	}
}

func benchEncode(b *testing.B, src []byte) {
	// Bandwidth is in amount of uncompressed data.
	dst := make([]byte, MaxEncodedLen(len(src)))
	b.ResetTimer()
	b.Run("ref", func(b *testing.B) {
		b.SetBytes(int64(len(src)))
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			reference.EncodeBlock(src)
		}
		enc, _ := reference.EncodeBlock(src)
		b.ReportMetric(100*float64(len(enc))/float64(len(src)), "pct")
	})
	b.Run("level-1", func(b *testing.B) {
		b.SetBytes(int64(len(src)))
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			Encode(dst, src, LevelFastest)
		}
		enc, _ := Encode(dst, src, LevelFastest)
		b.ReportMetric(100*float64(len(enc))/float64(len(src)), "pct")
	})
	b.Run("level-2", func(b *testing.B) {
		b.SetBytes(int64(len(src)))
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			Encode(dst, src, LevelBalanced)
		}
		enc, _ := Encode(dst, src, LevelBalanced)
		b.ReportMetric(100*float64(len(enc))/float64(len(src)), "pct")
	})
	b.Run("level-3", func(b *testing.B) {
		b.SetBytes(int64(len(src)))
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			Encode(dst, src, LevelSmallest)
		}
		enc, _ := Encode(dst, src, LevelSmallest)
		b.ReportMetric(100*float64(len(enc))/float64(len(src)), "pct")
	})
	for level := LevelSuperFastSIMD; level <= LevelSmallestSIMD; level++ {
		b.Run(fmt.Sprintf("level-%d", level), func(b *testing.B) {
			b.SetBytes(int64(len(src)))
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				Encode(dst, src, level)
			}
			enc, _ := Encode(dst, src, level)
			b.ReportMetric(100*float64(len(enc))/float64(len(src)), "pct")
		})
	}
	/*
		b.Run("snappy", func(b *testing.B) {
			dst := snappy.Encode(dst, src)
			b.SetBytes(int64(len(src)))
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				snappy.Encode(dst, src)
			}
			b.ReportMetric(100*float64(len(dst))/float64(len(src)), "pct")
		})
		b.Run("lz4-0", func(b *testing.B) {
			var c lz4.Compressor
			dst := make([]byte, lz4.CompressBlockBound(len(src)))
			b.SetBytes(int64(len(src)))
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				c.CompressBlock(src, dst)
			}
			enc, _ := c.CompressBlock(src, dst)
			b.ReportMetric(100*float64(enc)/float64(len(src)), "pct")
		})
		b.Run("lz4-9", func(b *testing.B) {
			var c lz4.CompressorHC
			c.Level = lz4.Level9
			dst := make([]byte, lz4.CompressBlockBound(len(src)))
			b.SetBytes(int64(len(src)))
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				c.CompressBlock(src, dst)
			}
			enc, _ := c.CompressBlock(src, dst)
			b.ReportMetric(100*float64(enc)/float64(len(src)), "pct")
		})
	*/
}

func BenchmarkRandomEncodeBlock1MB(b *testing.B) {
	rng := rand.New(rand.NewSource(1))
	data := make([]byte, 1<<20)
	_, err := io.ReadFull(rng, data)
	if err != nil {
		b.Fatal(err)
	}
	benchEncode(b, data)
}

func BenchmarkRandomEncodeBlock8MB(b *testing.B) {
	rng := rand.New(rand.NewSource(1))
	data := make([]byte, MaxBlockSize)
	_, err := io.ReadFull(rng, data)
	if err != nil {
		b.Fatal(err)
	}
	benchEncode(b, data)
}

// BenchmarkRandomDecodeBlock1MB fills a gap the encode benchmarks above do not
// have: incompressible input encodes to one long literal run, so decoding it is
// a memmove and nothing else. That is a different bottleneck from the tag
// dispatch loop the Twain decode benchmarks measure, and on a platform with
// more than one decoder implementation it is the case that decides which one
// is actually faster.
func BenchmarkRandomDecodeBlock1MB(b *testing.B) {
	rng := rand.New(rand.NewSource(1))
	data := make([]byte, 1<<20)
	_, err := io.ReadFull(rng, data)
	if err != nil {
		b.Fatal(err)
	}
	benchDecode(b, data)
}

// BenchmarkDictDecodeSIMD decodes SIMD blocks of type 2 and 4 (with entries of a phrase book), of records of about 1 KB
// and of 4 KB to 1 MB, with 64 KB of content in place (inplace), copied in front of the output (copy),
// or as Dict.Decode chooses (auto). A run cycles through up to 64 distinct blocks, as one block in cache hides costs.
// The sizes from 4 KB to 32 KB bracket where in place stops being faster (see Dict.decodeSIMD).
func BenchmarkDictDecodeSIMD(b *testing.B) {
	defer func(p int) { dictDecodePlace = p }(dictDecodePlace)
	content := testDictRecords(1, 64<<10)
	type2, err := NewDict(content, -1)
	if err != nil {
		b.Fatal(err)
	}
	type4 := testPhraseDict(b, content, -1, testDictRecordEntries())
	for _, size := range []int{1000, 4 << 10, 8 << 10, 16 << 10, 32 << 10, 64 << 10, 1 << 20} {
		srcs := make([][]byte, max(1, min(64, (4<<20)/size)))
		for i := range srcs {
			srcs[i] = testDictRecords(int64(2+i), size)
		}
		for _, dc := range []struct {
			typ int
			d   *Dict
		}{{simdDictBlockType, type2}, {simdPhraseBlockType, type4}} {
			blocks := make([][]byte, len(srcs))
			for i, src := range srcs {
				if blocks[i], err = dc.d.Encode(nil, src, LevelBalancedSIMD); err != nil {
					b.Fatal(err)
				}
				if typ, _, _, err := dc.d.blockHeader(blocks[i]); err != nil || typ != dc.typ {
					b.Fatalf("%d bytes: block type %d, want %d (%v)", size, typ, dc.typ, err)
				}
			}
			for _, place := range []struct {
				name string
				p    int
			}{{"auto", 0}, {"inplace", 1}, {"copy", 2}} {
				b.Run(fmt.Sprintf("%d/type%d/%s", size, dc.typ, place.name), func(b *testing.B) {
					dictDecodePlace = place.p
					dst := make([]byte, len(content)+size)
					b.SetBytes(int64(size))
					b.ReportAllocs()
					b.ResetTimer()
					for i := range b.N {
						if _, err := dc.d.Decode(dst, blocks[i%len(blocks)]); err != nil {
							b.Fatal(err)
						}
					}
				})
			}
		}
	}
}

func downloadBenchmarkFiles(b testing.TB, basename string) (errRet error) {
	bDir := filepath.FromSlash(*benchdataDir)
	filename := filepath.Join(bDir, basename)
	if stat, err := os.Stat(filename); err == nil && stat.Size() != 0 {
		return nil
	}

	if !*download {
		b.Skipf("test data not found; skipping %s without the -download flag", testOrBenchmark(b))
	}
	// Download the official snappy C++ implementation reference test data
	// files for benchmarking.
	if err := os.MkdirAll(bDir, 0o777); err != nil && !os.IsExist(err) {
		return fmt.Errorf("failed to create %s: %s", bDir, err)
	}

	f, err := os.Create(filename)
	if err != nil {
		return fmt.Errorf("failed to create %s: %s", filename, err)
	}
	defer f.Close()
	defer func() {
		if errRet != nil {
			os.Remove(filename)
		}
	}()
	url := benchURL + basename
	resp, err := http.Get(url)
	if err != nil {
		return fmt.Errorf("failed to download %s: %s", url, err)
	}
	defer resp.Body.Close()
	if s := resp.StatusCode; s != http.StatusOK {
		return fmt.Errorf("downloading %s: HTTP status code %d (%s)", url, s, http.StatusText(s))
	}
	_, err = io.Copy(f, resp.Body)
	if err != nil {
		return fmt.Errorf("failed to download %s to %s: %s", url, filename, err)
	}
	return nil
}

func benchFile(b *testing.B, i int, decode bool) {
	if err := downloadBenchmarkFiles(b, testFiles[i].filename); err != nil {
		b.Fatalf("failed to download testdata: %s", err)
	}
	bDir := filepath.FromSlash(*benchdataDir)
	data := readFile(b, filepath.Join(bDir, testFiles[i].filename))
	if n := testFiles[i].sizeLimit; 0 < n && n < len(data) {
		data = data[:n]
	}
	b.Run("ref", func(b *testing.B) {
		if decode {
			b.SetBytes(int64(len(data)))
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				encoded, _ := reference.EncodeBlock(data)
				for pb.Next() {
					var err error
					_, err = reference.DecodeBlock(encoded)
					if err != nil {
						b.Fatal(err)
					}
				}
			})
		} else {
			b.SetBytes(int64(len(data)))
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				tmp := make([]byte, len(data))
				for pb.Next() {
					res, _ := reference.EncodeBlock(data)
					if len(res) == 0 {
						panic(0)
					}
					if debugValidateBlocks {
						tmp, _ = Decode(tmp, res)
						if !bytes.Equal(tmp, data) {
							panic("wrong")
						}
					}
				}
			})
		}
		enc, _ := reference.EncodeBlock(data)
		b.ReportMetric(100*float64(len(enc))/float64(len(data)), "pct")
		b.ReportMetric(float64(len(enc)), "B")
	})

	b.Run("level-1", func(b *testing.B) {
		if decode {
			b.SetBytes(int64(len(data)))
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				encoded := encodeGo(nil, data, LevelFastest)
				tmp := make([]byte, len(data), len(data)+16)
				for pb.Next() {
					var err error
					tmp, err = Decode(tmp, encoded)
					if err != nil {
						b.Fatal(err)
					}
				}
			})
		} else {
			b.SetBytes(int64(len(data)))
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				dst := make([]byte, MaxEncodedLen(len(data)))
				tmp := make([]byte, len(data))
				for pb.Next() {
					res, _ := Encode(dst, data, LevelFastest)
					if len(res) == 0 {
						panic(0)
					}
					if debugValidateBlocks {
						tmp, _ = Decode(tmp, res)
						if !bytes.Equal(tmp, data) {
							panic("wrong")
						}
					}
				}
			})
		}
		enc, _ := Encode(nil, data, LevelFastest)
		b.ReportMetric(100*float64(len(enc))/float64(len(data)), "pct")
		b.ReportMetric(float64(len(enc)), "B")
	})
	if hasAsm {
		b.Run("level-1-noasm", func(b *testing.B) {
			if decode {
				b.SetBytes(int64(len(data)))
				b.ReportAllocs()
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					encoded := encodeGo(nil, data, LevelFastest)
					tmp := make([]byte, len(data), len(data)+16)
					for pb.Next() {
						var err error
						tmp, err = decodeGo(tmp, encoded)
						if err != nil {
							b.Fatal(err)
						}
					}
				})
			} else {
				b.SetBytes(int64(len(data)))
				b.ReportAllocs()
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					dst := make([]byte, MaxEncodedLen(len(data)))
					tmp := make([]byte, len(data))
					for pb.Next() {
						res := encodeGo(dst, data, LevelFastest)
						if len(res) == 0 {
							panic(0)
						}
						if debugValidateBlocks {
							tmp, _ = decodeGo(tmp, res)
							if !bytes.Equal(tmp, data) {
								panic("wrong")
							}
						}
					}
				})
			}
			enc := encodeGo(nil, data, LevelFastest)
			b.ReportMetric(100*float64(len(enc))/float64(len(data)), "pct")
			b.ReportMetric(float64(len(enc)), "B")
		})
	}
	b.Run("level-2", func(b *testing.B) {
		if decode {
			b.SetBytes(int64(len(data)))
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				encoded := encodeGo(nil, data, LevelBalanced)
				tmp := make([]byte, len(data), len(data)+16)
				for pb.Next() {
					var err error
					tmp, err = Decode(tmp, encoded)
					if err != nil {
						b.Fatal(err)
					}
				}
			})
		} else {
			b.SetBytes(int64(len(data)))
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				dst := make([]byte, MaxEncodedLen(len(data)))
				tmp := make([]byte, len(data))
				for pb.Next() {
					res, _ := Encode(dst, data, LevelBalanced)
					if len(res) == 0 {
						panic(0)
					}
					if debugValidateBlocks {
						tmp, _ = Decode(tmp, res)
						if !bytes.Equal(tmp, data) {
							panic("wrong")
						}
					}
				}
			})
		}
		enc, _ := Encode(nil, data, LevelBalanced)
		b.ReportMetric(100*float64(len(enc))/float64(len(data)), "pct")
		b.ReportMetric(float64(len(enc)), "B")
	})
	if hasAsm {
		b.Run("level-2-noasm", func(b *testing.B) {
			if decode {
				b.SetBytes(int64(len(data)))
				b.ReportAllocs()
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					encoded := encodeGo(nil, data, LevelBalanced)
					tmp := make([]byte, len(data), len(data)+16)
					for pb.Next() {
						var err error
						tmp, err = decodeGo(tmp, encoded)
						if err != nil {
							b.Fatal(err)
						}
					}
				})
			} else {
				b.SetBytes(int64(len(data)))
				b.ReportAllocs()
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					dst := make([]byte, MaxEncodedLen(len(data)))
					tmp := make([]byte, len(data))
					for pb.Next() {
						res := encodeGo(dst, data, LevelBalanced)
						if len(res) == 0 {
							panic(0)
						}
						if debugValidateBlocks {
							tmp, _ = decodeGo(tmp, res)
							if !bytes.Equal(tmp, data) {
								panic("wrong")
							}
						}
					}
				})
			}
			enc := encodeGo(nil, data, LevelBalanced)
			b.ReportMetric(100*float64(len(enc))/float64(len(data)), "pct")
			b.ReportMetric(float64(len(enc)), "B")
		})
	}

	b.Run("level-3", func(b *testing.B) {
		if decode {
			b.SetBytes(int64(len(data)))
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				encoded := encodeGo(nil, data, LevelSmallest)
				tmp := make([]byte, len(data), len(data)+16)
				for pb.Next() {
					var err error
					tmp, err = Decode(tmp[:0], encoded)
					if err != nil {
						b.Fatal(err)
					}
				}
			})
		} else {
			b.SetBytes(int64(len(data)))
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				dst := make([]byte, MaxEncodedLen(len(data)))
				tmp := make([]byte, len(data))
				for pb.Next() {
					res, _ := Encode(dst, data, LevelSmallest)
					if len(res) == 0 {
						panic(0)
					}
					if debugValidateBlocks {
						tmp, _ = Decode(tmp, res)
						if !bytes.Equal(tmp, data) {
							panic("wrong")
						}
					}
				}
			})
		}
		enc, _ := Encode(nil, data, LevelSmallest)
		b.ReportMetric(100*float64(len(enc))/float64(len(data)), "pct")
		b.ReportMetric(float64(len(enc)), "B")
	})
	if decode && hasAsm {
		b.Run("level-3-noasm", func(b *testing.B) {
			b.SetBytes(int64(len(data)))
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				encoded := encodeGo(nil, data, LevelSmallest)
				tmp := make([]byte, len(data), len(data)+16)
				for pb.Next() {
					var err error
					tmp, err = decodeGo(tmp[:0], encoded)
					if err != nil {
						b.Fatal(err)
					}
				}
			})
			enc := encodeGo(nil, data, LevelSmallest)
			b.ReportMetric(100*float64(len(enc))/float64(len(data)), "pct")
			b.ReportMetric(float64(len(enc)), "B")
		})
	}
	/*
		b.Run("snappy", func(b *testing.B) {
			if decode {
				b.SetBytes(int64(len(data)))
				b.ReportAllocs()
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					encoded := snappy.Encode(nil, data)
					tmp := make([]byte, len(data), len(data)+16)
					for pb.Next() {
						var err error
						tmp, err = snappy.Decode(tmp, encoded)
						if err != nil {
							b.Fatal(err)
						}
					}
				})
			} else {
				b.SetBytes(int64(len(data)))
				b.ReportAllocs()
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					dst := make([]byte, snappy.MaxEncodedLen(len(data)))
					tmp := make([]byte, len(data))
					for pb.Next() {
						res := snappy.Encode(dst, data)
						if len(res) == 0 {
							panic(0)
						}
						if debugValidateBlocks {
							tmp, _ = Decode(tmp, res)
							if !bytes.Equal(tmp, data) {
								panic("wrong")
							}
						}
					}
				})
			}
			enc := snappy.Encode(nil, data)
			b.ReportMetric(100*float64(len(enc))/float64(len(data)), "pct")
			b.ReportMetric(float64(len(enc)), "B")
		})

		b.Run("lz4-0", func(b *testing.B) {
			if decode {
				b.SetBytes(int64(len(data)))
				b.ReportAllocs()
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					var c lz4.Compressor
					encoded := make([]byte, lz4.CompressBlockBound(len(data)))
					encSize, err := c.CompressBlock(data, encoded)
					if err != nil {
						b.Fatal(err)
					}
					encoded = encoded[:encSize]
					tmp := make([]byte, len(data), len(data)+16)
					for pb.Next() {
						var err error
						_, err = lz4.UncompressBlock(encoded, tmp)
						if err != nil {
							b.Fatal(err)
						}
					}
				})
			} else {
				b.SetBytes(int64(len(data)))
				b.ReportAllocs()
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					dst := make([]byte, lz4.CompressBlockBound(len(data)))
					var c lz4.Compressor
					for pb.Next() {
						_, err := c.CompressBlock(data, dst)
						if err != nil {
							b.Fatal(err)
						}
					}
				})
			}
			var c lz4.Compressor
			encSize, _ := c.CompressBlock(data, make([]byte, lz4.CompressBlockBound(len(data))))
			b.ReportMetric(100*float64(encSize)/float64(len(data)), "pct")
			b.ReportMetric(float64(encSize), "B")
		})
		b.Run("lz4-9", func(b *testing.B) {
			if decode {
				b.SetBytes(int64(len(data)))
				b.ReportAllocs()
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					c := lz4.CompressorHC{Level: lz4.Level9}
					encoded := make([]byte, lz4.CompressBlockBound(len(data)))
					encSize, err := c.CompressBlock(data, encoded)
					if err != nil {
						b.Fatal(err)
					}
					encoded = encoded[:encSize]
					tmp := make([]byte, len(data), len(data)+16)
					for pb.Next() {
						var err error
						_, err = lz4.UncompressBlock(encoded, tmp)
						if err != nil {
							b.Fatal(err)
						}
					}
				})
			} else {
				b.SetBytes(int64(len(data)))
				b.ReportAllocs()
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					dst := make([]byte, lz4.CompressBlockBound(len(data)))
					c := lz4.CompressorHC{Level: lz4.Level9}
					for pb.Next() {
						_, err := c.CompressBlock(data, dst)
						if err != nil {
							b.Fatal(err)
						}
					}
				})
			}
			c := lz4.CompressorHC{Level: lz4.Level9}
			encSize, _ := c.CompressBlock(data, make([]byte, lz4.CompressBlockBound(len(data))))
			b.ReportMetric(100*float64(encSize)/float64(len(data)), "pct")
			b.ReportMetric(float64(encSize), "B")
		})
	*/
}

func BenchmarkWriterRandom(b *testing.B) {
	rng := rand.New(rand.NewSource(1))
	// Make max window so we never get matches.
	data := make([]byte, 4<<20)
	for i := range data {
		data[i] = uint8(rng.Intn(256))
	}

	for name, opts := range testOptions(b) {
		w := NewWriter(io.Discard, opts...)
		b.Run(name, func(b *testing.B) {
			b.ResetTimer()
			b.ReportAllocs()
			b.SetBytes(int64(len(data)))
			for i := 0; i < b.N; i++ {
				err := w.EncodeBuffer(data)
				if err != nil {
					b.Fatal(err)
				}
			}
			// Flush output
			w.Flush()
		})
		w.Close()
	}
}

func BenchmarkIndexFind(b *testing.B) {
	fatalErr := func(t testing.TB, err error) {
		if err != nil {
			t.Fatal(err)
		}
	}
	for blocks := 1; blocks <= 65536; blocks *= 2 {
		if blocks == 65536 {
			blocks = 65535
		}

		var index Index
		index.reset(100)
		index.TotalUncompressed = int64(blocks) * 100
		index.TotalCompressed = int64(blocks) * 100
		for i := 0; i < blocks; i++ {
			err := index.add(int64(i*100), int64(i*100))
			fatalErr(b, err)
		}

		rng := rand.New(rand.NewSource(0xabeefcafe))
		b.Run(fmt.Sprintf("blocks-%d", len(index.Offsets)), func(b *testing.B) {
			b.ResetTimer()
			b.ReportAllocs()
			const prime4bytes = 2654435761
			rng2 := rng.Int63()
			for i := 0; i < b.N; i++ {
				rng2 = ((rng2 + prime4bytes) * prime4bytes) >> 32
				// Find offset:
				_, _, err := index.Find(rng2 % (int64(blocks) * 100))
				fatalErr(b, err)
			}
		})
	}
}

// BenchmarkDecodeOverlapTail covers copy-width, prefix-growth, and long-match boundaries.
func BenchmarkDecodeOverlapTail(b *testing.B) {
	for _, match := range []struct{ offset, length int }{
		{1, 127}, {1, 128}, {3, 129}, {15, 127},
		{16, 31}, {16, 32}, {16, 129}, {17, 257},
		{63, 127}, {64, 128}, {4096, 1 << 20}, {65536, 1 << 20},
	} {
		encoded, want := overlapTailBlock(match.offset, match.length, 0)
		b.Run(fmt.Sprintf("offset%d/length%d", match.offset, match.length), func(b *testing.B) {
			dst := make([]byte, len(want))
			got, err := Decode(dst, encoded)
			if err != nil || !bytes.Equal(got, want) {
				b.Fatal("invalid decode", err)
			}
			b.ReportAllocs()
			b.SetBytes(int64(len(want)))
			b.ResetTimer()
			for b.Loop() {
				got, err = Decode(dst, encoded)
				if err != nil {
					b.Fatal(err)
				}
			}
			if !bytes.Equal(got, want) {
				b.Fatal("decoded bytes changed")
			}
		})
	}
}

// benchConcVariants are the decoders BenchmarkDecodeConcurrent compares, by name:
// dc is DecodeConcurrent, f1 AppendDecompressed and f2 AppendTo.
// Each decodes stream, also available through br and r, to w, or into dst when w is nil.
var benchConcVariants = map[string]func(r *Reader, br *bytes.Reader, stream []byte, w io.Writer, dst []byte, threads int) ([]byte, int64, error){
	"dc": func(r *Reader, br *bytes.Reader, _ []byte, w io.Writer, _ []byte, threads int) ([]byte, int64, error) {
		br.Seek(0, io.SeekStart)
		r.Reset(br)
		n, err := r.DecodeConcurrent(w, threads)
		return nil, n, err
	},
	"f1": func(_ *Reader, _ *bytes.Reader, stream []byte, w io.Writer, dst []byte, threads int) ([]byte, int64, error) {
		if w != nil {
			return nil, 0, errors.New("f1 decodes to memory only")
		}
		out, err := AppendDecompressed(dst, stream, -1, threads)
		return out, 0, err
	},
	"f2": func(r *Reader, br *bytes.Reader, _ []byte, w io.Writer, dst []byte, threads int) ([]byte, int64, error) {
		if w != nil {
			return nil, 0, errors.New("f2 decodes to memory only")
		}
		br.Seek(0, io.SeekStart)
		r.Reset(br)
		out, err := r.AppendTo(dst, -1, threads)
		return out, 0, err
	},
}

// benchConcAppender is gocomp's sink: a Write appends to a buffer sized in advance.
type benchConcAppender struct{ b []byte }

func (a *benchConcAppender) Write(p []byte) (int, error) {
	a.b = append(a.b, p...)
	return len(p), nil
}

var benchConc struct {
	src    map[string][]byte // by path
	key    string            // the encoding in stream; earlier ones are released
	stream []byte
	dst    []byte
}

func benchConcList(env, def string) []string {
	if v := os.Getenv(env); v != "" {
		def = v
	}
	return strings.Split(def, ",")
}

// benchConcStream returns src encoded with blocks of bs at level lvl. It keeps the last encoding in memory, and
// all of them in $MINLZ_BENCH_CACHE, by content.
func benchConcStream(b *testing.B, name string, src []byte, bs int, lvl string) []byte {
	key := fmt.Sprintf("%s.%016x.%d.%s.mz", name, xxh3.Hash(src), bs, lvl)
	if benchConc.key == key {
		return benchConc.stream
	}
	benchConc.key, benchConc.stream = "", nil
	cache := os.Getenv("MINLZ_BENCH_CACHE")
	if cache != "" {
		if s, err := os.ReadFile(filepath.Join(cache, key)); err == nil {
			benchConc.key, benchConc.stream = key, s
			return s
		}
	}
	opts := []WriterOption{WriterBlockSize(bs), WriterConcurrency(runtime.NumCPU())}
	switch lvl {
	case "stored":
		opts = append(opts, WriterUncompressed())
	case "balanced":
		opts = append(opts, WriterLevel(LevelBalanced))
	case "simd":
		opts = append(opts, WriterLevel(LevelBalancedSIMD))
	default:
		b.Fatalf("unknown level %q", lvl)
	}
	var buf bytes.Buffer
	w := NewWriter(&buf, opts...)
	if err := w.EncodeBuffer(src); err != nil {
		b.Fatal(err)
	}
	if err := w.Close(); err != nil {
		b.Fatal(err)
	}
	s := buf.Bytes()
	benchConc.key, benchConc.stream = key, s
	if cache != "" {
		if err := os.WriteFile(filepath.Join(cache, key), s, 0o644); err != nil {
			b.Fatal(err)
		}
	}
	return s
}

// BenchmarkDecodeConcurrent decodes whole streams at GOMAXPROCS threads; run one process per thread count,
// pinned (start /affinity). It is skipped unless MINLZ_BENCH_FILE lists input files ("random" is 1 GiB of random data).
// MINLZ_BENCH_BLOCKS, _LEVELS, _SINKS and _VARIANTS select the rest of the matrix.
func BenchmarkDecodeConcurrent(b *testing.B) {
	files := os.Getenv("MINLZ_BENCH_FILE")
	if files == "" {
		b.Skip("MINLZ_BENCH_FILE not set")
	}
	if benchConc.src == nil {
		benchConc.src = map[string][]byte{}
	}
	threads := runtime.GOMAXPROCS(0)
	for file := range strings.SplitSeq(files, ",") {
		name := filepath.Base(file)
		src, ok := benchConc.src[file]
		if !ok {
			if file == "random" {
				src = make([]byte, 1<<30)
				rand.New(rand.NewSource(1)).Read(src)
			} else {
				var err error
				if src, err = os.ReadFile(file); err != nil {
					b.Fatal(err)
				}
			}
			benchConc.src[file] = src
		}
		if cap(benchConc.dst) < len(src) {
			benchConc.dst = make([]byte, len(src)+64<<10)
		}
		for _, bsName := range benchConcList("MINLZ_BENCH_BLOCKS", "512K,2M,8M") {
			var bs int
			switch bsName {
			case "64K":
				bs = 64 << 10
			case "512K":
				bs = 512 << 10
			case "1M":
				bs = 1 << 20
			case "2M":
				bs = 2 << 20
			case "4M":
				bs = 4 << 20
			case "8M":
				bs = 8 << 20
			default:
				b.Fatalf("unknown block size %q", bsName)
			}
			for _, lvl := range benchConcList("MINLZ_BENCH_LEVELS", "stored,balanced,simd") {
				stream := benchConcStream(b, name, src, bs, lvl)
				for _, sink := range benchConcList("MINLZ_BENCH_SINKS", "mem,discard") {
					for _, v := range benchConcList("MINLZ_BENCH_VARIANTS", "dc,f2,f1") {
						fn := benchConcVariants[v]
						if fn == nil {
							b.Fatalf("unknown variant %q", v)
						}
						inPlace := v == "f1" || v == "f2"
						if inPlace && sink != "mem" {
							continue
						}
						b.Run(fmt.Sprintf("%s/%s/%s/%s/%s", name, bsName, lvl, sink, v), func(b *testing.B) {
							benchConcRun(b, fn, src, stream, sink, threads, inPlace)
						})
					}
				}
			}
		}
	}
}

func benchConcRun(b *testing.B, fn func(*Reader, *bytes.Reader, []byte, io.Writer, []byte, int) ([]byte, int64, error), src, stream []byte, sink string, threads int, inPlace bool) {
	var (
		w     io.Writer
		app   benchConcAppender
		buf   bytes.Buffer
		reset = func() {}
		check = func(out []byte, n int64) bool { return n == int64(len(src)) }
	)
	dst := benchConc.dst[:0]
	switch sink {
	case "mem":
		w = &app
		reset = func() { app.b = dst }
		check = func(out []byte, n int64) bool {
			if out == nil {
				out = app.b
			}
			return n == int64(len(src)) && bytes.Equal(out, src)
		}
	case "buf":
		buf.Grow(len(src))
		w = &buf
		reset = buf.Reset
	case "discard":
		w = io.Discard
	case "file":
		f, err := os.Create(filepath.Join(b.TempDir(), "out"))
		if err != nil {
			b.Fatal(err)
		}
		defer f.Close()
		w = f
		reset = func() { f.Seek(0, io.SeekStart) }
	case "pipe":
		pr, pw, err := os.Pipe()
		if err != nil {
			b.Fatal(err)
		}
		done := make(chan struct{})
		go func() {
			io.CopyBuffer(io.Discard, pr, make([]byte, 1<<20))
			close(done)
		}()
		defer func() { pw.Close(); <-done; pr.Close() }()
		w = pw
	default:
		b.Fatalf("unknown sink %q", sink)
	}
	if inPlace {
		w = nil
	}
	r := NewReader(nil)
	br := bytes.NewReader(stream)
	once := func() ([]byte, int64) {
		reset()
		out, n, err := fn(r, br, stream, w, dst, threads)
		if err != nil {
			b.Fatal(err)
		}
		if out != nil {
			n = int64(len(out))
		}
		return out, n
	}
	if out, n := once(); !check(out, n) {
		b.Fatalf("wrong output: %d bytes, want %d", n, len(src))
	}
	b.SetBytes(int64(len(src)))
	b.ResetTimer()
	for b.Loop() {
		once()
	}
}
