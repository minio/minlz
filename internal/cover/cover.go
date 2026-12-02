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
//
// Based on zstd v1.5.7 lib/dictBuilder/fastcover.c and cover.c,
// Copyright (c) Meta Platforms, Inc. and affiliates, released under BSD License.

// Package cover selects dictionary content from samples with a port of zstd's fastCover.
package cover

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
)

// Params are the fastCover parameters, named as in zstd.
//
// Memory: 2^F uint32 d-mer counts and 2^F uint16 window counts, 6 MiB at F=20, besides a copy of the samples.
type Params struct {
	K     int // Segment size, D up to the content size.
	D     int // D-mer size, 6 or 8.
	F     int // Log2 of the number of d-mer counts, 1-31. 0 means 20.
	Accel int // Count every Accel-th d-mer of each sample, 1-10. 0 means 1.
}

var errSamples = errors.New("cover: training samples must hold at least 8 bytes")

func (p Params) withDefaults() Params {
	p.F, p.Accel = cmp.Or(p.F, 20), cmp.Or(p.Accel, 1)
	return p
}

func (p Params) check(size int) error {
	if (p.D != 6 && p.D != 8) || p.K < p.D || p.K > size || p.F < 1 || p.F > 31 || p.Accel < 1 || p.Accel > 10 {
		return fmt.Errorf("cover: invalid parameters %+v for size %d", p, size)
	}
	return nil
}

// FastCover returns up to size bytes of content selected from samples.
// Segments are added from the back, so the most valuable come last.
//
// zstd selects the same bytes, then makes room for its header within size by
// keeping the front: the content of a zstd dictionary trained with the same
// samples, parameters and maximum size is a prefix of this content.
func FastCover(samples [][]byte, size int, p Params) ([]byte, error) {
	p = p.withDefaults()
	if err := p.check(size); err != nil {
		return nil, err
	}
	data := bytes.Join(samples, nil)
	if len(data) < 8 {
		return nil, errSamples
	}
	t := newTrainer(samples, data, p.D, p.F, p.Accel)
	return t.build(make([]byte, size), p.K, t.freqs, make([]uint16, len(t.freqs))), nil
}

// OptimizeParams select the candidates Optimize tries, as in zstd's
// ZDICT_optimizeTrainFromBuffer_fastCover.
type OptimizeParams struct {
	K       int // Segment size. 0 tries 50 to 2000 in Steps steps.
	D       int // D-mer size. 0 tries 6 and 8.
	Steps   int // 0 means 40.
	F       int // As in Params.
	Accel   int // As in Params.
	Workers int // Candidates built and scored at once. 0 means 1.
}

// Optimize builds content for each candidate from the first 75% of the samples
// and returns the content and parameters that score least on the rest.
// zstd scores with its dictionary size plus the zstd-compressed size of each test sample.
// Ties go to the first candidate, in zstd's order: d, then k, ascending.
// score must be safe for concurrent use when o.Workers > 1.
//
// Memory: a copy of the training samples, their d-mer counts, a copy of those
// counts and the window counts per worker, and the contents of each d's candidates.
func Optimize(samples [][]byte, size int, o OptimizeParams, score func(content []byte, test [][]byte) int64) ([]byte, Params, error) {
	dMin, dMax := 6, 8
	if o.D != 0 {
		dMin, dMax = o.D, o.D
	}
	kMin, kMax := 50, 2000
	if o.K != 0 {
		kMin, kMax = o.K, o.K
	}
	step := max((kMax-kMin)/cmp.Or(o.Steps, 40), 1)
	n := len(samples) * 3 / 4
	train, test := samples[:n], samples[n:]
	data := bytes.Join(train, nil)
	if len(data) < 8 {
		return nil, Params{}, errSamples
	}
	var best []byte
	var bestP Params
	var bestScore int64
	for d := dMin; d <= dMax; d += 2 {
		var cands []Params
		for k := kMin; k <= kMax; k += step {
			if p := (Params{K: k, D: d, F: o.F, Accel: o.Accel}).withDefaults(); p.check(size) == nil {
				cands = append(cands, p)
			}
		}
		if len(cands) == 0 {
			continue
		}
		t := newTrainer(train, data, d, cands[0].F, cands[0].Accel)
		contents, scores := make([][]byte, len(cands)), make([]int64, len(cands))
		jobs := make(chan int)
		var wg sync.WaitGroup
		for range min(max(o.Workers, 1), len(cands)) {
			wg.Go(func() {
				freqs, seg := make([]uint32, len(t.freqs)), make([]uint16, len(t.freqs))
				for i := range jobs {
					copy(freqs, t.freqs)
					contents[i] = t.build(make([]byte, size), cands[i].K, freqs, seg)
					scores[i] = score(contents[i], test)
				}
			})
		}
		for i := range cands {
			jobs <- i
		}
		close(jobs)
		wg.Wait()
		for i, s := range scores {
			if bestP.K == 0 || s < bestScore {
				best, bestP, bestScore = contents[i], cands[i], s
			}
		}
	}
	if bestP.K == 0 {
		return nil, Params{}, fmt.Errorf("cover: no valid parameters in %+v for size %d", o, size)
	}
	return best, bestP, nil
}

// trainer holds the training data and its d-mer counts for one d.
type trainer struct {
	data  []byte // The training samples, concatenated.
	dmers int    // D-mer positions in data. zstd reads 8 bytes at each, also for d=6.
	d, f  int
	freqs []uint32 // D-mer occurrences in the samples, by hash.
}

func newTrainer(samples [][]byte, data []byte, d, f, accel int) *trainer {
	t := &trainer{data: data, dmers: len(data) - 7, d: d, f: f, freqs: make([]uint32, 1<<f)}
	for _, s := range samples {
		// D-mers across sample ends aren't counted, but zstd still scores them by their hash's count.
		for i := 0; i+8 <= len(s); i += accel {
			t.freqs[t.hash(s[i:])]++
		}
	}
	return t
}

// hash is zstd's ZSTD_hash6Ptr or ZSTD_hash8Ptr, so the counts collide as in zstd.
func (t *trainer) hash(b []byte) uint32 {
	v := binary.LittleEndian.Uint64(b)
	if t.d == 6 {
		v = (v << 16) * 227718039650203
	} else {
		v *= 0xCF1BBCDCB7A56463
	}
	return uint32(v >> (64 - t.f))
}

// build fills dict from the back with the best segment of each epoch in turn,
// so the best segments are nearest to the data that follows the dictionary.
// It zeroes the counts of the d-mers it takes, so later segments add new d-mers.
func (t *trainer) build(dict []byte, k int, freqs []uint32, seg []uint16) []byte {
	num := max(1, len(dict)/k)
	size := t.dmers / num
	if size < 10*k {
		size = min(10*k, t.dmers)
		num = t.dmers / size
	}
	tail, zeros := len(dict), 0
	for epoch := 0; tail > 0; epoch = (epoch + 1) % num {
		b, e, score := t.segment(freqs, seg, epoch*size, epoch*size+size, k)
		if score == 0 {
			// Other epochs may still hold d-mers with counts.
			if zeros++; zeros == 10 {
				break
			}
			continue
		}
		zeros = 0
		n := min(e-b+t.d-1, tail)
		if n < t.d {
			break
		}
		tail -= n
		copy(dict[tail:], t.data[b:b+n])
	}
	return dict[tail:]
}

// segment returns the d-mer positions [b, e) of the first window of at most
// k bytes in [begin, end) with the highest summed count of its distinct d-mer
// hashes, and zeroes those counts. seg counts the window's hashes; it is all
// zero between calls. Its counts wrap, as zstd's U16 do.
func (t *trainer) segment(freqs []uint32, seg []uint16, begin, end, k int) (b, e int, best uint32) {
	dmers := k - t.d + 1
	var score uint32
	lo := begin
	for hi := begin; hi < end; {
		h := t.hash(t.data[hi:])
		if seg[h] == 0 {
			score += freqs[h]
		}
		seg[h]++
		hi++
		if hi-lo > dmers {
			h := t.hash(t.data[lo:])
			if seg[h]--; seg[h] == 0 {
				score -= freqs[h]
			}
			lo++
		}
		if score > best {
			b, e, best = lo, hi, score
		}
	}
	for ; lo < end; lo++ {
		seg[t.hash(t.data[lo:])]--
	}
	for p := b; p < e; p++ {
		freqs[t.hash(t.data[p:])] = 0
	}
	return b, e, best
}
