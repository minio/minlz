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

// Package dictbuild builds the phrase books of dictionaries (SPEC_DICT.md 1.4).
//
// Build fits a phrase book to a level and a content. It collects candidate entries once per level: it encodes the training
// blocks at the level after the training data before them as a dictionary, and takes the strings that they copy from it,
// cut into pieces of 4-64 bytes, that it sees at least twice. It then encodes the training blocks with the candidates,
// keeps the entries that they use, most used first, and trims those as Options say.
// Every choice is made with the encoders of the level, and every statistic comes from walking the blocks
// they write with the reference decoder.
//
// The same input and options give the same dictionary, whatever the number of workers, and with or without assembly.
package dictbuild

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"math/bits"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/minio/minlz"
	"github.com/minio/minlz/internal/reference"
	"github.com/zeebo/xxh3"
)

const (
	// maxEntries and maxEntry are the most entries of a phrase book, and the longest entry (SPEC_DICT.md 1.4).
	maxEntries = 65535
	maxEntry   = 64
	// minEntry is the shortest candidate. The encoders key entries by their first 4 bytes.
	minEntry = 4

	// Candidates come from units of the training blocks: blocks of bigBlock bytes or more are cut into
	// units of unitSize, and smaller blocks are units as they are. Units are encoded in groups of groupSize or more
	// after up to maxHistory bytes of the units before them.
	//
	// Groups of 4 MiB gave 0.5-4.3% smaller held-out blocks than groups of 16 KiB on records, logs, JSON and CSV
	// at every MinLZ level, with pieces from the start of matches only; groups of 256 KiB to 2 MiB gave less,
	// and 7 MiB no more. Pieces from the ends of matches too gained with groups of 16 KiB, but lost with larger ones.
	unitSize   = 16 << 10
	bigBlock   = 64 << 10
	groupSize  = 4 << 20
	maxHistory = minlz.MaxDictContentSize
)

// efforts are the settings of the efforts 1, 2 and 3.
var efforts = [3]struct {
	// budget is the most bytes of training blocks that candidates are collected from and that refinement encodes.
	budget int64
	// collectors are the levels whose blocks give the candidates, the same for every level.
	collectors []int
	// rounds is the most rounds of refinement.
	rounds int
}{
	{4 << 20, []int{minlz.LevelBalanced}, 1},
	{16 << 20, []int{minlz.LevelBalanced, minlz.LevelSmallest}, 2},
	{64 << 20, []int{minlz.LevelBalanced, minlz.LevelSmallest}, 3},
}

// Options control the phrase books that a Builder makes.
//
// The entries are trimmed after refinement. With MinShare or MaxSize, as they say, and otherwise to those that the
// training blocks use at least 1, 2 or 4 times, or to none, whichever compresses the held-out blocks best.
// The fast levels, SuperFast, Fastest and Balanced, take the fewest entries within 0.5% of the best (see tolerance).
type Options struct {
	// Entries is the most entries of a phrase book, at most 65535: the most used in training. 0 builds none.
	Entries int
	// MinShare drops the entries that the held-out blocks use less than this share of all their entry uses,
	// in millionths: 1000 is 0.1%. 0 drops none.
	MinShare int
	// MaxSize is the most bytes that a phrase book takes in a dictionary, with the varint of its size.
	// The entries with the most training uses per byte are kept. 0 sets no limit.
	MaxSize int
	// Effort is 1, 2 or 3, and 0 means 2. Each effort collects candidates for all levels from up to 4, 16 or 64 MiB
	// of the training blocks, which costs an encode of those, a dictionary for each 4 MiB of them, and a walk of the blocks,
	// at LevelBalanced, and with effort 2 and 3 also at LevelSmallest, whose candidates are added: on records, logs and JSON
	// their union gave each MinLZ level 0.3-4.6% smaller held-out blocks than the candidates of the level itself.
	// For each level, refinement then encodes and walks the same training blocks at the level up to 1, 2 or 3 times.
	// Trimming encodes the held-out blocks up to 4 times, or once with MinShare, and the final check encodes
	// and decodes them once. MaxSize compresses the phrase book about 2 log2(entries) times.
	Effort int
	// Workers is the number of blocks encoded at once. 0 means 1.
	Workers int
}

// Builder builds phrase books for dictionaries of training blocks. It is not safe for concurrent use.
type Builder struct {
	o           Options
	collectors  []int
	rounds      int
	train, test [][]byte

	// cands are the candidates, collected at the first Build that needs them.
	cands    [][]byte
	collated bool
}

// Result is a dictionary from Build, and the sizes of the held-out blocks encoded at its level.
type Result struct {
	Dict *minlz.Dict
	// Without, Content and Size are the sizes of the held-out blocks encoded without a dictionary,
	// with the content alone, and with Dict.
	Without, Content, Size int64
	// Candidates is the number of candidate entries, and Entries the number of entries of the phrase book of Dict.
	Candidates, Entries int
	// ContentSize is the number of bytes that the content takes in Dict, and BookSize those that the phrase book takes,
	// with the varint of its size, or 0 without one.
	ContentSize, BookSize int
}

// New returns a Builder of phrase books fitted to the training blocks train, which tests its choices on the held-out blocks test.
// Only training blocks spread evenly over train, up to the budget of the effort, are used.
func New(train, test [][]byte, o Options) (*Builder, error) {
	switch {
	case o.Entries < 0 || o.Entries > maxEntries:
		return nil, fmt.Errorf("dictbuild: %d entries, must be 0-%d", o.Entries, maxEntries)
	case o.MinShare < 0 || o.MinShare > 1e6:
		return nil, fmt.Errorf("dictbuild: share %d, must be 0-1000000", o.MinShare)
	case o.MaxSize < 0:
		return nil, fmt.Errorf("dictbuild: negative size %d", o.MaxSize)
	case o.Effort < 0 || o.Effort > len(efforts):
		return nil, fmt.Errorf("dictbuild: effort %d, must be 1-%d", o.Effort, len(efforts))
	case len(train) == 0:
		return nil, errors.New("dictbuild: no training blocks")
	}
	o.Workers = max(o.Workers, 1)
	e := efforts[cmp.Or(o.Effort, 2)-1]
	return &Builder{o: o, collectors: e.collectors, rounds: e.rounds, train: spread(train, e.budget), test: test}, nil
}

// spread returns blocks spread evenly over bs that hold at most budget bytes, or bs if it holds no more.
func spread(bs [][]byte, budget int64) [][]byte {
	var total int64
	for _, b := range bs {
		total += int64(len(b))
	}
	if total <= budget {
		return bs
	}
	var out [][]byte
	var seen, taken int64
	for _, b := range bs {
		// A block is taken while the bytes taken stay within the budget's share of the bytes seen.
		// The bytes seen are in memory, and the budget at most 64 MiB, so the product fits.
		if seen += int64(len(b)); taken+int64(len(b)) <= seen*budget/total {
			out = append(out, b)
			taken += int64(len(b))
		}
	}
	return out
}

// Build returns a dictionary of content with a phrase book fitted to the blocks of level, or of content alone if
// the options or the level want no phrase book, or no entry is kept. Its content and phrase book are each stored
// in the smallest block of several (SPEC_DICT.md 1.6), so unlike minlz.NewDict, the same content can get another ID.
func (b *Builder) Build(content []byte, level int) (*Result, error) {
	d, err := minlz.NewDict(content, -1)
	if err != nil {
		return nil, err
	}
	r := &Result{}
	if r.Without, err = b.encode(b.test, level, nil, nil); err != nil {
		return nil, err
	}
	if r.Content, err = b.encode(b.test, level, d, nil); err != nil {
		return nil, err
	}
	var ents [][]byte
	if b.o.Entries > 0 {
		if ents, r.Candidates, err = b.phrases(content, level, r.Content); err != nil {
			return nil, err
		}
	}
	var book []byte
	if len(ents) > 0 {
		ents = layout(ents, level)
		book = section(ents, smallest)
	}
	stored := smallest(content)
	dict := dictionary(stored, book)
	if d, err = minlz.ParseDict(dict); err != nil {
		return nil, fmt.Errorf("dictbuild: built dictionary: %w", err)
	}
	rd, err := reference.ParseDict(dict)
	if err != nil {
		return nil, fmt.Errorf("dictbuild: built dictionary, reference: %w", err)
	}
	// The final check decodes each held-out block with both decoders.
	size, err := b.encode(b.test, level, d, func(_, i int, blk []byte) error {
		out, err := d.Decode(nil, blk)
		if err != nil || !bytes.Equal(out, b.test[i]) {
			return fmt.Errorf("dictbuild: held-out block %d doesn't decode: %v", i, err)
		}
		if out, err = reference.DecodeBlockDict(rd, blk); err != nil || !bytes.Equal(out, b.test[i]) {
			return fmt.Errorf("dictbuild: held-out block %d doesn't decode with the reference decoder: %v", i, err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	r.Dict, r.Size, r.Entries, r.ContentSize, r.BookSize = d, size, len(ents), len(stored), len(book)
	return r, nil
}

// phrases returns the entries of a phrase book for content at level, in the order of their training uses,
// none if the blocks of level don't copy entries, and the number of candidates.
// contentSize is the size of the held-out blocks with content alone.
func (b *Builder) phrases(content []byte, level int, contentSize int64) ([][]byte, int, error) {
	if ok, err := usesEntries(level); err != nil || !ok {
		return nil, 0, err
	}
	cands, err := b.candidates()
	if err != nil {
		return nil, 0, err
	}
	ents, uses, err := b.refine(content, cands, level)
	if err != nil {
		return nil, 0, err
	}
	ents, err = b.trim(content, ents, uses, level, contentSize)
	return ents, len(cands), err
}

// usesEntries reports whether blocks of level copy entries of a phrase book: whether a block of 256 entries of random bytes,
// which only entries compress, encodes as a block with entries.
func usesEntries(level int) (bool, error) {
	rng := rand.New(rand.NewPCG(1, 2))
	ents := make([][]byte, 256)
	for i := range ents {
		ents[i] = binary.LittleEndian.AppendUint64(binary.LittleEndian.AppendUint64(nil, rng.Uint64()), rng.Uint64())
	}
	d, err := minlz.ParseDict(dictionary(raw(nil), section(ents, raw)))
	if err != nil {
		return false, err
	}
	blk, err := d.Encode(nil, bytes.Join(ents, nil), level)
	if err != nil {
		return false, err
	}
	typ, _ := binary.Uvarint(blk[1:])
	return typ>>24 >= 4, nil
}

// parallel calls f for each i below n on the workers, with the number of the worker, and returns an error of f, if any.
func (b *Builder) parallel(n int, f func(w, i int) error) error {
	var next atomic.Int64
	var mu sync.Mutex
	var first error
	var wg sync.WaitGroup
	for w := range min(b.o.Workers, n) {
		wg.Go(func() {
			for {
				i := int(next.Add(1) - 1)
				if i >= n {
					return
				}
				if err := f(w, i); err != nil {
					mu.Lock()
					first = cmp.Or(first, err)
					mu.Unlock()
					next.Store(int64(n))
					return
				}
			}
		})
	}
	wg.Wait()
	return first
}

// encode encodes blocks at level, with d unless it is nil, and returns their total size.
// walk, if set, gets each encoded block with the number of the worker and of the block.
func (b *Builder) encode(blocks [][]byte, level int, d *minlz.Dict, walk func(w, i int, blk []byte) error) (int64, error) {
	enc := minlz.Encode
	if d != nil {
		enc = d.Encode
	}
	bufs, sizes := make([][]byte, b.o.Workers), make([]int64, b.o.Workers)
	err := b.parallel(len(blocks), func(w, i int) error {
		blk, err := enc(bufs[w], blocks[i], level)
		if err != nil {
			return err
		}
		bufs[w] = blk
		sizes[w] += int64(len(blk))
		if walk != nil {
			return walk(w, i, blk)
		}
		return nil
	})
	var total int64
	for _, s := range sizes {
		total += s
	}
	return total, err
}

// uses encodes blocks at level with a dictionary of content and a phrase book of ents,
// and returns the uses of each entry and the size of the blocks.
func (b *Builder) uses(blocks [][]byte, level int, content []byte, ents [][]byte) ([]int64, int64, error) {
	dict := dictionary(raw(content), section(ents, raw))
	d, err := minlz.ParseDict(dict)
	if err != nil {
		return nil, 0, err
	}
	rd, err := reference.ParseDict(dict)
	if err != nil {
		return nil, 0, err
	}
	counts := make([][]int64, b.o.Workers)
	size, err := b.encode(blocks, level, d, func(w, i int, blk []byte) error {
		if counts[w] == nil {
			counts[w] = make([]int64, len(ents))
		}
		c := counts[w]
		out, err := reference.WalkBlockDict(rd, blk, &reference.DictWalker{Entry: func(_, num int) {
			if num < len(c) {
				c[num]++
			}
		}})
		if err == nil && !bytes.Equal(out, blocks[i]) {
			err = errors.New("reference decoder output differs")
		}
		if err != nil {
			return fmt.Errorf("dictbuild: block %d at level %d: %w", i, level, err)
		}
		return nil
	})
	uses := make([]int64, len(ents))
	for _, c := range counts {
		for i, n := range c {
			uses[i] += n
		}
	}
	return uses, size, err
}

// refine encodes the training blocks at level with content and a phrase book of ents, and keeps the entries
// that they use, most used first. It repeats this for the rounds of the effort, or until no entry drops.
// It returns the entries kept, and their uses in the last round.
func (b *Builder) refine(content []byte, ents [][]byte, level int) ([][]byte, []int64, error) {
	var uses []int64
	for range b.rounds {
		u, _, err := b.uses(b.train, level, content, ents)
		if err != nil {
			return nil, nil, err
		}
		n := len(ents)
		if ents, uses = byUses(ents, u); len(ents) == n {
			break
		}
	}
	return ents, uses, nil
}

// byUses returns the entries of ents that have uses, most first and then by bytes, and their uses.
func byUses(ents [][]byte, uses []int64) ([][]byte, []int64) {
	var idx []int
	for i, u := range uses {
		if u > 0 {
			idx = append(idx, i)
		}
	}
	slices.SortFunc(idx, func(x, y int) int {
		return cmp.Or(cmp.Compare(uses[y], uses[x]), bytes.Compare(ents[x], ents[y]))
	})
	out, ou := make([][]byte, len(idx)), make([]int64, len(idx))
	for i, j := range idx {
		out[i], ou[i] = ents[j], uses[j]
	}
	return out, ou
}

// trim returns the entries of ents, which are ordered by their training uses, that the options keep, in the same order.
// contentSize is the size of the held-out blocks with content alone.
func (b *Builder) trim(content []byte, ents [][]byte, uses []int64, level int, contentSize int64) ([][]byte, error) {
	n := min(len(ents), b.o.Entries)
	ents, uses = ents[:n], uses[:n]
	if b.o.MinShare == 0 && b.o.MaxSize == 0 {
		// The entries used at least u times in training are the first k: none, then for u = 4, 2 and 1.
		// None is the content alone, as without a phrase book the fast levels use other encoders, which are
		// stronger without entries than those with a phrase book, which take entries: up to 17% on small blocks.
		// Where the encoders without a phrase book differ between builds with and without assembly,
		// this choice can too.
		ks, sizes := []int{0}, []int64{contentSize}
		k := 0
		for _, u := range []int64{4, 2, 1} {
			for k < n && uses[k] >= u {
				k++
			}
			if k == ks[len(ks)-1] {
				continue
			}
			d, err := temp(content, layout(ents[:k], level))
			if err != nil {
				return nil, err
			}
			size, err := b.encode(b.test, level, d, nil)
			if err != nil {
				return nil, err
			}
			ks, sizes = append(ks, k), append(sizes, size)
		}
		// The fewest entries within the tolerance of the level of the least size.
		least, tol := slices.Min(sizes), tolerance(level)
		for i, s := range sizes {
			if s*1000 <= least*(1000+tol) {
				return ents[:ks[i]], nil
			}
		}
	}
	if b.o.MinShare > 0 {
		held, _, err := b.uses(b.test, level, content, ents)
		if err != nil {
			return nil, err
		}
		keep := byShare(held, b.o.MinShare)
		ents, uses = pick(ents, keep), pick(uses, keep)
	}
	if b.o.MaxSize > 0 {
		// Stored by smallest, the phrase book is no larger than stored by small.
		keep := bySize(ents, uses, b.o.MaxSize, func(ents [][]byte) int { return len(section(layout(ents, level), small)) })
		ents = pick(ents, keep)
	}
	return ents, nil
}

// tolerance returns how much larger, in permille, the default lets the held-out blocks of level be with fewer entries.
// The fast levels pay for entries in encode time, with a budget of 1.5x at most, so they keep fewer entries for 0.5%.
// Smallest and Ultra have 2x, and keep all that gain. The value is a guess, to tune with timings.
func tolerance(level int) int64 {
	switch level &^ minlz.LevelSIMDDelta {
	case minlz.LevelSmallest, minlz.LevelUltra, minlz.LevelSmallestSIMD, minlz.LevelUltraSIMD:
		return 0
	}
	return 5
}

// temp returns a dictionary of content and a phrase book of ents, which it stores as they are.
func temp(content []byte, ents [][]byte) (*minlz.Dict, error) {
	return minlz.ParseDict(dictionary(raw(content), section(ents, raw)))
}

// pick returns the values of v at the indexes idx.
func pick[T any](v []T, idx []int) []T {
	out := make([]T, len(idx))
	for i, j := range idx {
		out[i] = v[j]
	}
	return out
}

// byShare returns the indexes of the entries whose uses are at least share millionths of all uses, in order.
// With no uses at all, every entry has less.
func byShare(uses []int64, share int) []int {
	var total int64
	for _, u := range uses {
		total += u
	}
	var keep []int
	for i, u := range uses {
		if u > 0 && u*1e6 >= int64(share)*total {
			keep = append(keep, i)
		}
	}
	return keep
}

// bySize returns the indexes, in order, of the entries with the most uses per byte that size keeps at most limit bytes.
// Each entry takes its length plus a length byte in the phrase book, and ties go to more uses, then to bytes.
// The size of the first n entries of that order grows with n, except where compression varies, so this finds
// the most entries that fit by bisection, among sizes size measured.
func bySize(ents [][]byte, uses []int64, limit int, size func(ents [][]byte) int) []int {
	order := make([]int, len(ents))
	for i := range order {
		order[i] = i
	}
	slices.SortFunc(order, func(x, y int) int {
		// uses[x]/(len(x)+1) against uses[y]/(len(y)+1), in integers.
		return cmp.Or(cmp.Compare(uses[y]*int64(len(ents[x])+1), uses[x]*int64(len(ents[y])+1)),
			cmp.Compare(uses[y], uses[x]), bytes.Compare(ents[x], ents[y]))
	})
	first := func(n int) []int {
		return slices.Sorted(slices.Values(order[:n]))
	}
	lo, hi := 0, len(order)
	for lo < hi {
		mid := (lo + hi + 1) / 2
		if size(pick(ents, first(mid))) <= limit {
			lo = mid
		} else {
			hi = mid - 1
		}
	}
	return first(lo)
}

// layout returns ents with the entries of each cost class sorted by bytes. The blocks of level pay the same
// for each number of a class, so this changes no block of Smallest and Ultra, and sorted entries store smaller.
func layout(ents [][]byte, level int) [][]byte {
	simd := level&^minlz.LevelSIMDDelta >= minlz.LevelSuperFastSIMD && level != minlz.LevelUltra
	out := slices.Clone(ents)
	for lo := 0; lo < len(out); {
		hi := min(classEnd(lo, simd), len(out))
		slices.SortFunc(out[lo:hi], bytes.Compare)
		lo = hi
	}
	return out
}

// classEnd returns the end of the cost class of entry number i. In SIMD blocks, numbers 2^n-1 to 2^(n+1)-2 share
// a token and n raw bits (SPEC_DICT.md 2.4). In MinLZ blocks, numbers 0-63, 64-255, 256-16383 and the rest
// cost the same, with and without literals before them (2.5).
func classEnd(i int, simd bool) int {
	if simd {
		return 1<<bits.Len(uint(i+1)) - 1
	}
	for _, end := range []int{64, 256, 1 << 14} {
		if i < end {
			return end
		}
	}
	return maxEntries
}

// phraseBook returns the decoded phrase book of ents: their count, lengths and bytes (SPEC_DICT.md 1.4).
func phraseBook(ents [][]byte) []byte {
	n := 2 + len(ents)
	for _, e := range ents {
		n += len(e)
	}
	b := binary.LittleEndian.AppendUint16(make([]byte, 0, n), uint16(len(ents)))
	for _, e := range ents {
		b = append(b, byte(len(e)))
	}
	for _, e := range ents {
		b = append(b, e...)
	}
	return b
}

// section returns the phrase book of ents as a section of a dictionary: the size of its block, then the block,
// which store returns.
func section(ents [][]byte, store func([]byte) []byte) []byte {
	blk := store(phraseBook(ents))
	return append(binary.AppendUvarint(nil, uint64(len(blk))), blk...)
}

// dictionary returns a dictionary (SPEC_DICT.md 1) of the stored content block content,
// and the phrase book section book, unless it is nil.
func dictionary(content, book []byte) []byte {
	b := make([]byte, 9, 9+len(book)+len(content))
	if book != nil {
		b[8] = 4
		b = append(b, book...)
	}
	b = append(b, content...)
	binary.LittleEndian.PutUint64(b, xxh3.Hash(b[8:]))
	return b
}

// raw stores b in a MinLZ block that holds it as it is.
func raw(b []byte) []byte {
	return storeAt(b, minlz.LevelUncompressed)
}

// smallest stores b in the smallest of a stored, a MinLZ and a SIMD block at the levels that compress most
// (SPEC_DICT.md 1.6). A dictionary decodes them once, so their size is what counts.
func smallest(b []byte) []byte {
	return storeAt(b, minlz.LevelUncompressed, minlz.LevelSmallest, minlz.LevelUltra, minlz.LevelSmallestSIMD, minlz.LevelUltraSIMD)
}

// small is smallest without the Ultra levels, for bySize, which stores a phrase book many times.
func small(b []byte) []byte {
	return storeAt(b, minlz.LevelSmallest, minlz.LevelSmallestSIMD)
}

// storeAt returns the smallest block of b encoded at levels, the first of equal size.
// The blocks of a phrase book and a content are within the limits of Encode.
func storeAt(b []byte, levels ...int) []byte {
	var best []byte
	for _, l := range levels {
		if blk, _ := minlz.Encode(nil, b, l); best == nil || len(blk) < len(best) {
			best = blk
		}
	}
	return best
}
