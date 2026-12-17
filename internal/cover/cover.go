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
// Copyright (c) Meta Platforms, Inc. and affiliates, released under BSD License, see LICENSE-zstd.

// Package cover selects dictionary content from samples with a port of zstd's fastCover.
package cover

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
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
	// PerSample counts a d-mer at most once per sample, as zstd's COVER does, instead of at each occurrence:
	// a sample finds its own repeats, so a dictionary helps it only with the first. It takes 2^F uint32 more.
	PerSample bool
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
	t := newTrainer(samples, data, p)
	return t.build(make([]byte, size), p.K, t.freqs, make([]uint16, len(t.freqs))), nil
}

// Refill returns for each i up to sizes[i] bytes of content that FastCover selects from samples with ps[i],
// from the d-mers that keeps[i] doesn't have: content to add to keeps[i]. The ps must have the same F, Accel
// and PerSample. Each size of d-mers is counted once.
func Refill(samples [][]byte, keeps [][]byte, sizes []int, ps []Params) ([][]byte, error) {
	data := joined(samples)
	if len(data) < 8 {
		return nil, errSamples
	}
	var ts [2]*trainer
	out := make([][]byte, len(keeps))
	for i, keep := range keeps {
		p := ps[i].withDefaults()
		p.K = min(p.K, sizes[i])
		if err := p.check(sizes[i]); err != nil {
			return nil, err
		}
		t := ts[p.D/8]
		if t == nil {
			t = newTrainer(samples, data, p)
			ts[p.D/8] = t
		}
		freqs := slices.Clone(t.freqs)
		// The hash of a 6-byte d-mer loads 8 bytes and drops the last 2.
		pad := append(slices.Clone(keep), 0, 0)
		for j := 0; j+p.D <= len(keep); j++ {
			freqs[t.hash(pad[j:])] = 0
		}
		out[i] = t.build(make([]byte, sizes[i]), p.K, freqs, make([]uint16, len(freqs)))
	}
	return out, nil
}

// OptimizeParams select the candidates Optimize tries, as in zstd's
// ZDICT_optimizeTrainFromBuffer_fastCover.
type OptimizeParams struct {
	K         int  // Segment size. 0 tries 50 to 2000 in Steps steps.
	D         int  // D-mer size. 0 tries 6 and 8.
	Steps     int  // 0 means 40.
	F         int  // As in Params.
	Accel     int  // As in Params.
	PerSample bool // As in Params.
	Levels    int  // Levels each candidate is scored at, which each choose a candidate. 0 means 1.
	Workers   int  // Candidates built and scored at once. 0 means 1.
}

// Optimize builds content for each candidate from the first 75% of the samples, and scores it on the rest
// at each level from 0 to o.Levels-1. It returns for each level the content and parameters that score least.
// zstd scores with its dictionary size plus the zstd-compressed size of each test sample.
// Ties go to the first candidate, in zstd's order: d, then k, ascending.
// score must be safe for concurrent use when o.Workers > 1.
//
// Memory: as Candidates of the first 75%.
func Optimize(samples [][]byte, size int, o OptimizeParams, score func(content []byte, test [][]byte, level int) int64) ([][]byte, []Params, error) {
	n := len(samples) * 3 / 4
	train, test := samples[:n], samples[n:]
	contents, cands, err := Candidates(train, size, o)
	if err != nil {
		return nil, nil, err
	}
	levels := max(o.Levels, 1)
	scores := make([]int64, len(cands)*levels)
	jobs := make(chan int)
	var wg sync.WaitGroup
	for range min(max(o.Workers, 1), len(cands)) {
		wg.Go(func() {
			for i := range jobs {
				for l := range levels {
					scores[i*levels+l] = score(contents[i], test, l)
				}
			}
		})
	}
	for i := range cands {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	best, bestP, bestScore := make([][]byte, levels), make([]Params, levels), make([]int64, levels)
	for i, s := range scores {
		c, l := i/levels, i%levels
		if bestP[l].K == 0 || s < bestScore[l] {
			best[l], bestP[l], bestScore[l] = contents[c], cands[c], s
		}
	}
	return best, bestP, nil
}

// Candidates returns the content that FastCover selects from samples with each candidate that Optimize tries,
// and the candidates, in Optimize's order. o.Levels is not used. o.Workers contents are built at once.
//
// Memory: a copy of the samples, unless each follows the one before in memory, their d-mer counts,
// a copy of those counts and the window counts per worker, and the contents of all candidates.
func Candidates(samples [][]byte, size int, o OptimizeParams) ([][]byte, []Params, error) {
	dMin, dMax := 6, 8
	if o.D != 0 {
		dMin, dMax = o.D, o.D
	}
	kMin, kMax := 50, 2000
	if o.K != 0 {
		kMin, kMax = o.K, o.K
	}
	step := max((kMax-kMin)/cmp.Or(o.Steps, 40), 1)
	data := joined(samples)
	if len(data) < 8 {
		return nil, nil, errSamples
	}
	var contents [][]byte
	var cands []Params
	for d := dMin; d <= dMax; d += 2 {
		first := len(cands)
		for k := kMin; k <= kMax; k += step {
			if p := (Params{K: k, D: d, F: o.F, Accel: o.Accel, PerSample: o.PerSample}).withDefaults(); p.check(size) == nil {
				cands = append(cands, p)
			}
		}
		if len(cands) == first {
			continue
		}
		t := newTrainer(samples, data, cands[first])
		contents = append(contents, make([][]byte, len(cands)-first)...)
		jobs := make(chan int)
		var wg sync.WaitGroup
		for range min(max(o.Workers, 1), len(cands)-first) {
			wg.Go(func() {
				freqs, seg := make([]uint32, len(t.freqs)), make([]uint16, len(t.freqs))
				for i := range jobs {
					copy(freqs, t.freqs)
					contents[i] = t.build(make([]byte, size), cands[i].K, freqs, seg)
				}
			})
		}
		for i := first; i < len(cands); i++ {
			jobs <- i
		}
		close(jobs)
		wg.Wait()
	}
	if len(cands) == 0 {
		return nil, nil, fmt.Errorf("cover: no valid parameters in %+v for size %d", o, size)
	}
	return contents, cands, nil
}

// joined returns the samples concatenated: the memory they are in if each follows the one before, else a copy.
func joined(samples [][]byte) []byte {
	n := 0
	for i, s := range samples {
		if i > 0 {
			p := samples[i-1]
			if len(s) == 0 || len(p) == cap(p) || &p[:len(p)+1][len(p)] != &s[0] {
				return bytes.Join(samples, nil)
			}
		}
		n += len(s)
	}
	if len(samples) == 0 || cap(samples[0]) < n {
		return bytes.Join(samples, nil)
	}
	return samples[0][:n]
}

// trainer holds the training data and its d-mer counts for one d.
type trainer struct {
	data  []byte // The training samples, concatenated.
	dmers int    // D-mer positions in data. zstd reads 8 bytes at each, also for d=6.
	d, f  int
	freqs []uint32 // D-mer occurrences in the samples, by hash.
}

// newTrainer counts the d-mers of samples, which data concatenates, with the D, F, Accel and PerSample of p.
func newTrainer(samples [][]byte, data []byte, p Params) *trainer {
	t := &trainer{data: data, dmers: len(data) - 7, d: p.D, f: p.F, freqs: make([]uint32, 1<<p.F)}
	// last holds the number, from 1, of the last sample that counted each d-mer.
	var last []uint32
	if p.PerSample {
		last = make([]uint32, len(t.freqs))
	}
	for n, s := range samples {
		// D-mers across sample ends aren't counted, but zstd still scores them by their hash's count.
		for i := 0; i+8 <= len(s); i += p.Accel {
			h := t.hash(s[i:])
			if last != nil {
				if last[h] == uint32(n+1) {
					continue
				}
				last[h] = uint32(n + 1)
			}
			// zstd takes less than 4 GiB of samples, so its counts can't wrap. Larger trainings saturate them.
			if t.freqs[h] != math.MaxUint32 {
				t.freqs[h]++
			}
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
func (t *trainer) segment(freqs []uint32, seg []uint16, begin, end, k int) (b, e int, best uint64) {
	dmers := k - t.d + 1
	// The counts of a window can add up to more than a uint32 holds in samples of 4 GiB or more.
	var score uint64
	lo := begin
	for hi := begin; hi < end; {
		h := t.hash(t.data[hi:])
		if seg[h] == 0 {
			score += uint64(freqs[h])
		}
		seg[h]++
		hi++
		if hi-lo > dmers {
			h := t.hash(t.data[lo:])
			if seg[h]--; seg[h] == 0 {
				score -= uint64(freqs[h])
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
