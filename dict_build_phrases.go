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

package minlz

import (
	"bytes"
	// The tests of the package have a function cmp.
	gocmp "cmp"
	"encoding/binary"
	"fmt"
	"math"
	"math/bits"
	"math/rand/v2"
	"slices"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/zeebo/xxh3"
)

// The builder of phrase books (SPEC_DICT.md 1.4).
//
// phraseBuilder.start fits a phrase book to a level and a content. It collects candidate entries once for all levels:
// it encodes the training blocks after the training data before them as a dictionary, and takes the strings that they
// copy from it, cut into pieces of 4-64 bytes, that it sees at least twice. It then encodes the training blocks with
// the candidates at the level, and keeps the entries that they use, most used first. From effort 2, pass 2 (count)
// orders them again by their uses in all the training input. phraseBuilder.finish trims them as the options say.
// Every choice is made with the Go encoders of the level, which count the copies and the entries they write (dictSink).
//
// The same input and options give the same phrase book, whatever the number of workers, and with or without assembly.

const (
	// dictMaxEntries is the most entries of a phrase book (SPEC_DICT.md 1.4).
	dictMaxEntries = 65535

	// Candidates come from units of the training blocks: blocks of phraseBigBlock bytes or more are cut into
	// units of phraseUnit, and smaller blocks are units as they are. Units are encoded in groups of phraseGroup or more
	// after up to phraseHistory bytes of the units before them.
	//
	// Groups of 4 MiB gave 0.5-4.3% smaller test blocks than groups of 16 KiB on records, logs, JSON and CSV
	// at every MinLZ level, with pieces from the start of matches only; groups of 256 KiB to 2 MiB gave less,
	// and 7 MiB no more. Pieces from the ends of matches too gained with groups of 16 KiB, but lost with larger ones.
	phraseUnit     = 16 << 10
	phraseBigBlock = 64 << 10
	phraseGroup    = 4 << 20
	phraseHistory  = MaxDictContentSize
)

// phraseEfforts are the settings of the efforts 1, 2 and 3, which pass 2 follows from effort 2. With pass 2,
// candidates from 64 MiB of streams of 1 MiB blocks (apache, cockroach and github logs and JSON) made the test samples
// 0.6-1.3% smaller than from 16 MiB at Balanced, Smallest and their SIMD levels, but 0.6% larger at SmallestSIMD on
// cockroach, for 0.1-0.2 GB more memory; candidates from all 192 MiB of training samples 0.8-1.8% smaller, but for
// that case (0.0%), for 0.5-0.7 GB more. One to three rounds made no difference.
var phraseEfforts = [3]struct {
	// budget is the most bytes of training blocks that candidates are collected from and that refinement encodes.
	budget int64
	// collectors are the levels whose blocks give the candidates, the same for every level.
	collectors []int
	// rounds is the most rounds of refinement.
	rounds int
}{
	{16 << 20, []int{LevelBalanced, LevelSmallest}, 2},
	{64 << 20, []int{LevelBalanced, LevelSmallest}, 2},
	// phraseOcc keeps positions in 32 bits.
	{math.MaxUint32, []int{LevelBalanced, LevelSmallest}, 2},
}

// phraseBuilder builds phrase books for dictionaries of training blocks, and tests its choices on test blocks,
// which it doesn't build from.
//
// The entries are trimmed after refinement, or pass 2: to those that a share or a size limit keeps, and otherwise to
// those that the training blocks use at least 1, 2 or 4 times, times how many more bytes pass 2 counted, and with more
// also 1, whichever compresses the test blocks best; or to none, the content alone, if that compresses them best.
// The fast levels, SuperFast, Fastest and Balanced, take the fewest entries within 0.5% of the best, and none unless
// the entries save 0.3-3% against the content alone (see phraseTolerance).
//
// Each effort collects candidates for all levels from up to 16 MiB, 64 MiB or 4 GiB of the training blocks, which costs
// an encode of those, a dictionary for each 4 MiB of them, at LevelBalanced and LevelSmallest, whose candidates are added:
// on records, logs and JSON their union gave each MinLZ level 0.3-4.6% smaller test blocks than the candidates of
// the level itself. For each level, refinement then encodes the same training blocks at the level up to 2 times.
// Trimming encodes the test blocks up to 5 times, or twice with a share, or once with a size limit alone,
// and the final check encodes and decodes them once. A size limit compresses the phrase book about 2 log2(entries) times.
//
// It is not safe for concurrent use.
type phraseBuilder struct {
	// entries is the most entries, share the least share of their uses in the test blocks, in millionths, and size
	// the most bytes that a phrase book takes in a dictionary, with the varint of its size. 0 drops none and sets no limit.
	entries, share, size int
	workers              int
	collectors           []int
	rounds               int
	// train are the training blocks spread evenly up to the budget of the effort, and test gives the test blocks.
	train [][]byte
	test  dtBlocks
	// block is the size of the largest blocks, which refineKeyed fits the phrase tables to.
	block int
	// anyLevel adds the entries that LevelSmallest uses to the phrase books of the levels with phrase tables.
	anyLevel bool
	// whole counts the bytes that the content and the phrase book take in a dictionary in each choice (stored).
	whole bool

	// cands are the candidates, collected at the first build that needs them.
	cands    [][]byte
	collated bool
}

// newPhraseBuilder returns a phraseBuilder of phrase books fitted to the training blocks train, which tests its choices
// on the blocks test, with the options of o.
func newPhraseBuilder(train [][]byte, test dtBlocks, o *dictBuildOpts) *phraseBuilder {
	e := phraseEfforts[o.effort-1]
	b := &phraseBuilder{entries: o.phrases, share: o.phraseShare, size: o.phraseSize, workers: o.workers,
		collectors: e.collectors, rounds: e.rounds, train: dictSpread(train, e.budget), test: test, anyLevel: o.phrasesAny,
		whole: o.whole}
	if o.stream != nil {
		b.block = int(o.stream.block)
	}
	for _, t := range train {
		b.block = max(b.block, len(t))
	}
	return b
}

// start starts the phrase book of content at level. It sets the sizes of the test blocks without a dictionary
// and with the content alone in r, and returns the candidates that the training blocks use at level, most used first,
// and their uses, or none if the options or the level want no phrase book. With anyLevel, at a level with phrase tables,
// it also returns others, the candidates that LevelSmallest uses, most used first, for finish.
func (b *phraseBuilder) start(content []byte, level int, r *DictBuild) (ents [][]byte, uses []int64, others [][]byte, err error) {
	d, err := NewDict(content, -1)
	if err != nil {
		return nil, nil, nil, err
	}
	if r.Without, err = b.encode(b.test, level, nil, nil); err != nil {
		return nil, nil, nil, err
	}
	if r.Content, err = b.encode(b.test, level, d, nil); err != nil {
		return nil, nil, nil, err
	}
	if b.entries == 0 {
		return nil, nil, nil, nil
	}
	if ok, err := levelUsesEntries(level); err != nil || !ok {
		return nil, nil, nil, err
	}
	cands, err := b.candidates()
	if err != nil {
		return nil, nil, nil, err
	}
	ents, uses, err = b.refineLevel(content, cands, level)
	if err != nil || !b.anyLevel || phraseKeyOf(level, b.block, len(content)).hash == 0 {
		return ents, uses, nil, err
	}
	all, err := b.uses(dtMem(b.train), LevelSmallest, content, cands)
	if err != nil {
		return nil, nil, nil, err
	}
	others, _ = entriesByUses(cands, all)
	return ents, uses, others, nil
}

// finish returns a dictionary of content with a phrase book of the entries of ents, ordered by their uses,
// that the options keep (see trim), or of content alone if none is kept. The entries of others that those leave out
// follow, in order, as many as the limits on entries and size allow. Its content and phrase book are each stored
// in the smallest block of several (SPEC_DICT.md 1.6), so unlike NewDict, the same content can get another ID.
// It sets the stored sizes in r, whose Content must hold the size of the test blocks with the content alone.
func (b *phraseBuilder) finish(content []byte, ents [][]byte, uses []int64, others [][]byte, level int, scale int64, r *DictBuild) (*Dict, error) {
	if len(ents) > 0 {
		var err error
		if ents, err = b.trim(content, ents, uses, others, level, r.Content, scale); err != nil {
			return nil, err
		}
	}
	own := len(ents)
	ents = b.withOthers(ents, others, level)
	var book []byte
	if len(ents) > 0 {
		book = phraseSection(phraseLayout(ents, level, own), storeSmallest)
	}
	stored := storeSmallest(content)
	r.StoredContent, r.StoredPhrases = len(stored), len(book)
	return parseDict(dictAssemble(stored, book))
}

// withOthers returns ents followed by the entries of others that ents leaves out, in order, as many as the limits
// on entries and size allow.
func (b *phraseBuilder) withOthers(ents, others [][]byte, level int) [][]byte {
	if len(others) == 0 {
		return ents
	}
	own := len(ents)
	have := make(map[string]bool, own)
	for _, e := range ents {
		have[string(e)] = true
	}
	ents = slices.Clip(ents)
	for _, e := range others {
		if len(ents) == b.entries {
			break
		}
		if !have[string(e)] {
			ents = append(ents, e)
		}
	}
	if b.size > 0 {
		// trim kept the level's entries within the size. The others are added by bisection, as entriesBySize does.
		m := sort.Search(len(ents)-own, func(m int) bool {
			return len(phraseSection(phraseLayout(ents[:own+m+1], level, own), storeSmall)) > b.size
		})
		ents = ents[:own+m]
	}
	return ents
}

// levelUsesEntries reports whether blocks of level copy entries of a phrase book: whether a block of 256 entries of
// random bytes, which only entries compress, encodes as a block with entries.
func levelUsesEntries(level int) (bool, error) {
	rng := rand.New(rand.NewPCG(1, 2))
	ents := make([][]byte, 256)
	for i := range ents {
		ents[i] = binary.LittleEndian.AppendUint64(binary.LittleEndian.AppendUint64(nil, rng.Uint64()), rng.Uint64())
	}
	d, err := parseDict(dictAssemble(storeRaw(nil), phraseSection(ents, storeRaw)))
	if err != nil {
		return false, err
	}
	blk, err := dictEncodeGo(d, nil, bytes.Join(ents, nil), level, &dictSink{})
	if err != nil {
		return false, err
	}
	typ, _ := binary.Uvarint(blk[1:])
	return typ>>24 >= simdPhraseBlockType, nil
}

// parallel calls f for each i below n on the workers, with the number of the worker, below min(b.workers, n),
// and returns an error of f, if any.
func (b *phraseBuilder) parallel(n int, f func(w, i int) error) error {
	var next atomic.Int64
	var mu sync.Mutex
	var first error
	var wg sync.WaitGroup
	for w := range min(b.workers, n) {
		wg.Go(func() {
			for {
				i := int(next.Add(1) - 1)
				if i >= n {
					return
				}
				if err := f(w, i); err != nil {
					mu.Lock()
					first = gocmp.Or(first, err)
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
// f, if set, gets the number, the source and the encoding of each block.
func (b *phraseBuilder) encode(blocks dtBlocks, level int, d *Dict, f func(i int, src, blk []byte) error) (int64, error) {
	ws, err := b.each(blocks, level, d, func(_ *phraseWork, i int, src, blk []byte) error {
		if f != nil {
			return f(i, src, blk)
		}
		return nil
	})
	var total int64
	for _, w := range ws {
		total += w.size
	}
	return total, err
}

// uses encodes blocks at level with a dictionary of content and a phrase book of ents, and returns the uses of each entry.
func (b *phraseBuilder) uses(blocks dtBlocks, level int, content []byte, ents [][]byte) ([]int64, error) {
	d, err := phraseTemp(content, ents)
	if err != nil {
		return nil, err
	}
	ws, err := b.each(blocks, level, d, func(w *phraseWork, _ int, _, blk []byte) error {
		// A stored block copies no entries, whatever the encoder tried.
		if dictStored(blk) {
			return nil
		}
		if w.uses == nil {
			w.uses = make([]int64, len(ents))
		}
		for _, e := range w.sink.ents {
			w.uses[e]++
		}
		return nil
	})
	uses := make([]int64, len(ents))
	for _, w := range ws {
		for i, n := range w.uses {
			uses[i] += n
		}
	}
	return uses, err
}

// phraseWork is what a worker of each keeps: its encoded block and sink, the bytes it encoded, and for uses
// the uses of each entry it counted.
type phraseWork struct {
	buf  []byte
	sink dictSink
	size int64
	uses []int64
}

// each encodes blocks at level, with d unless it is nil, on the workers, and gives f the state of the worker,
// the number, the source and the encoding of each block. It returns the state of the workers.
func (b *phraseBuilder) each(blocks dtBlocks, level int, d *Dict, f func(w *phraseWork, i int, src, blk []byte) error) ([]phraseWork, error) {
	var ws []phraseWork
	first := 0
	err := blocks(func(bs [][]byte) error {
		if k := min(b.workers, len(bs)); len(ws) < k {
			ws = append(ws, make([]phraseWork, k-len(ws))...)
		}
		err := b.parallel(len(bs), func(w, i int) error {
			wk := &ws[w]
			blk, err := dictEncodeGo(d, wk.buf, bs[i], level, &wk.sink)
			if err != nil {
				return fmt.Errorf("minlz: block %d at level %d: %w", first+i, level, err)
			}
			wk.buf, wk.size = blk, wk.size+int64(len(blk))
			return f(wk, first+i, bs[i], blk)
		})
		first += len(bs)
		return err
	})
	return ws, err
}

// refine encodes the training blocks at level with content and a phrase book of ents, and keeps the entries
// that they use, most used first. It repeats this for the rounds of the effort, or until no entry drops.
// It returns the entries kept, and their uses in the last round.
func (b *phraseBuilder) refine(content []byte, ents [][]byte, level int) ([][]byte, []int64, error) {
	var uses []int64
	for range b.rounds {
		u, err := b.uses(dtMem(b.train), level, content, ents)
		if err != nil {
			return nil, nil, err
		}
		n := len(ents)
		if ents, uses = entriesByUses(ents, u); len(ents) == n {
			break
		}
	}
	return ents, uses, nil
}

// phraseKey has the phrase tables of a parser (phraseTab): the bytes and bits of the hash of its table,
// and the bits of its short table of 4 bytes, or 0. A table holds entries of max(phraseKeyMin, hash) bytes or more.
type phraseKey struct {
	hash, bits, short uint8
}

// phraseKeyOf returns the phrase tables that the parser of level checks in blocks of n bytes after c bytes of content,
// as dict5Run, parsePhrases and parseDictB choose them, or none if level doesn't check phrase tables.
func phraseKeyOf(level, n, c int) phraseKey {
	b := dictSetupFor(level, n) == dictSetupB
	var cl dictBClass
	switch level &^ LevelSIMDDelta {
	case LevelSuperFastSIMD:
		return phraseKey{hash: 8, bits: 13}
	case LevelFastest, LevelBalanced:
		cl = dict5Classes[level][4+dictClassA5(c+n)].dictBClass
		if b {
			cl = dict5Classes[level][dictBClassOf(n)].dictBClass
		}
	case LevelFastestSIMD:
		cl = simdBlockA
		switch {
		case b && c > 0:
			cl = dictBClasses[dictBFastestSIMD][dictBClassOf(n)]
		case c+n <= 64<<10:
			cl = simdBlockA64K
		}
	case LevelBalancedSIMD:
		cl = simdBetterA
		switch {
		case b && c > 0:
			cl = dictBClasses[dictBBalancedSIMD][dictBClassOf(n)]
		case c+n <= 64<<10:
			cl = simdBetterA64K
		}
	default:
		return phraseKey{}
	}
	return phraseKey{hash: cl.hash, bits: cl.bits[0], short: cl.bits[1]}
}

// refineLevel is refineKeyed at the levels that check phrase tables in the largest blocks, else refine.
func (b *phraseBuilder) refineLevel(content []byte, ents [][]byte, level int) ([][]byte, []int64, error) {
	if k := phraseKeyOf(level, b.block, len(content)); k.hash > 0 {
		return b.refineKeyed(content, ents, level, k)
	}
	return b.refine(content, ents, level)
}

// phraseSlotRounds is the most entries of each slot of a phrase table that refineKeyed tries.
const phraseSlotRounds = 3

// refineKeyed is refine for a level whose parser checks the phrase tables k. A slot holds the entry with the lowest number
// of those whose first bytes hash there, so the parser never takes the others, and refine would drop them, also where
// one of them gains more. So refineKeyed leaves out the entries that the tables can't hold, and gives each entry of a slot,
// up to phraseSlotRounds of them, the lowest number of the slot in turn. It then orders the entries of each slot by their
// uses there, and by the bytes those copied, refines both orders, and keeps the one that compresses the test blocks best:
// long entries gained more on JSON, frequent ones on logs. A slot is of the long table, or of the short one for entries
// shorter than its hash.
func (b *phraseBuilder) refineKeyed(content []byte, ents [][]byte, level int, k phraseKey) ([][]byte, []int64, error) {
	least := max(phraseKeyMin, int(k.hash))
	if k.short > 0 {
		least = phraseKeyMin
	}
	ents = slices.DeleteFunc(slices.Clone(ents), func(e []byte) bool { return len(e) < least })
	long, short := newDictHasher(k.hash, k.bits), newDictHasher(4, max(k.short, 8))
	// slots has the entries of each slot, in order, and the slots are in the order of their first entries.
	var slots [][]int
	at := map[int]int{}
	for i, e := range ents {
		var first [8]byte
		copy(first[:], e)
		v := binary.LittleEndian.Uint64(first[:])
		key := long.hash(v)
		if len(e) < int(k.hash) {
			key = 1<<k.bits + short.hash(v)
		}
		j, ok := at[key]
		if !ok {
			j, at[key] = len(slots), len(slots)
			slots = append(slots, nil)
		}
		slots[j] = append(slots[j], i)
	}
	// slotUses has the uses of each entry while it was first in its slot, or -1 if it never was.
	slotUses := make([]int64, len(ents))
	for i := range slotUses {
		slotUses[i] = -1
	}
	for r := range phraseSlotRounds {
		// Entry r of each slot takes the number of its first.
		order, more := make([]int, len(ents)), false
		for i := range order {
			order[i] = i
		}
		for _, s := range slots {
			if len(s) > r {
				order[s[0]], order[s[r]] = s[r], s[0]
			}
			more = more || len(s) > r+1
		}
		uses, err := b.uses(dtMem(b.train), level, content, pickAt(ents, order))
		if err != nil {
			return nil, nil, err
		}
		for _, s := range slots {
			if len(s) > r {
				slotUses[s[r]] = uses[s[0]]
			}
		}
		if !more {
			break
		}
	}
	var best [][]byte
	var bestUses []int64
	var bestSize int64
	var last []int
	for _, copied := range []bool{false, true} {
		// The entries of each slot take its numbers in the order of their gain.
		gain := func(i int) int64 {
			if copied && slotUses[i] > 0 {
				return slotUses[i] * int64(len(ents[i]))
			}
			return slotUses[i]
		}
		order := make([]int, len(ents))
		for _, s := range slots {
			by := slices.Clone(s)
			slices.SortStableFunc(by, func(x, y int) int { return gocmp.Compare(gain(y), gain(x)) })
			for i, j := range s {
				order[j] = by[i]
			}
		}
		if slices.Equal(order, last) {
			break
		}
		last = order
		refined, uses, err := b.refine(content, pickAt(ents, order), level)
		if err != nil {
			return nil, nil, err
		}
		d, err := phraseTemp(content, refined)
		if err != nil {
			return nil, nil, err
		}
		size, err := b.encode(b.test, level, d, nil)
		if err != nil {
			return nil, nil, err
		}
		if size += b.stored(content, refined, nil, level); best == nil || size < bestSize {
			best, bestUses, bestSize = refined, uses, size
		}
	}
	return best, bestUses, nil
}

// entriesByUses returns the entries of ents that have uses, most first and then by bytes, and their uses.
func entriesByUses(ents [][]byte, uses []int64) ([][]byte, []int64) {
	var idx []int
	for i, u := range uses {
		if u > 0 {
			idx = append(idx, i)
		}
	}
	slices.SortFunc(idx, func(x, y int) int {
		return gocmp.Or(gocmp.Compare(uses[y], uses[x]), bytes.Compare(ents[x], ents[y]))
	})
	out, ou := make([][]byte, len(idx)), make([]int64, len(idx))
	for i, j := range idx {
		out[i], ou[i] = ents[j], uses[j]
	}
	return out, ou
}

// trim returns the entries of ents, which are ordered by their training uses, that the options keep, in the same order.
// contentSize is the size of the test blocks with content alone. The uses were counted on scale times the bytes
// of the training blocks. The sizes it chooses by count the bytes of the dictionary where b does (stored), with the
// entries of others that finish adds.
func (b *phraseBuilder) trim(content []byte, ents [][]byte, uses []int64, others [][]byte, level int, contentSize, scale int64) ([][]byte, error) {
	n := min(len(ents), b.entries)
	ents, uses = ents[:n], uses[:n]
	if b.share == 0 && b.size == 0 {
		// The entries used at least u times in training are the first k: none, then for u = 4, 2 and 1, times scale,
		// and with more bytes counted also 1.
		// None is the content alone, as without a phrase book the fast levels use other encoders, which are
		// stronger without entries than those that take entries.
		ks, sizes := []int{0}, []int64{contentSize + b.stored(content, nil, others, level)}
		k := 0
		for _, u := range []int64{4 * scale, 2 * scale, scale, 1} {
			for k < n && uses[k] >= u {
				k++
			}
			if k == ks[len(ks)-1] {
				continue
			}
			d, err := phraseTemp(content, phraseLayout(ents[:k], level, k))
			if err != nil {
				return nil, err
			}
			size, err := b.encode(b.test, level, d, nil)
			if err != nil {
				return nil, err
			}
			ks, sizes = append(ks, k), append(sizes, size+b.stored(content, ents[:k], others, level))
		}
		return ents[:ks[phraseChoice(sizes, level)]], nil
	}
	if b.share > 0 {
		testUses, err := b.uses(b.test, level, content, ents)
		if err != nil {
			return nil, err
		}
		keep := entriesByShare(testUses, b.share)
		ents, uses = pickAt(ents, keep), pickAt(uses, keep)
	}
	if b.size > 0 {
		// Stored by storeSmallest, the phrase book is no larger than stored by storeSmall.
		keep := entriesBySize(ents, uses, b.size, func(ents [][]byte) int {
			return len(phraseSection(phraseLayout(ents, level, len(ents)), storeSmall))
		})
		ents, uses = pickAt(ents, keep), pickAt(uses, keep)
	}
	// As by default, the content alone stays a choice: the entries must save the minimum gain of the level against it.
	if len(ents) == 0 {
		return nil, nil
	}
	d, err := phraseTemp(content, phraseLayout(ents, level, len(ents)))
	if err != nil {
		return nil, err
	}
	size, err := b.encode(b.test, level, d, nil)
	if err != nil {
		return nil, err
	}
	if phraseChoice([]int64{contentSize + b.stored(content, nil, others, level), size + b.stored(content, ents, others, level)}, level) == 0 {
		return nil, nil
	}
	return ents, nil
}

// phraseChoice returns the index in sizes, the sizes of the test blocks with the content alone and then with more
// entries each, that the default keeps at level: none unless the least size saves the minimum gain of the level
// against the content alone, and otherwise the fewest entries within the tolerance of the level of the least size
// that save the minimum gain too.
func phraseChoice(sizes []int64, level int) int {
	least := slices.Min(sizes)
	tol, gain := phraseTolerance(level)
	if least == sizes[0] || (sizes[0]-least)*1000 < sizes[0]*gain {
		return 0
	}
	i := 1
	for sizes[i]*1000 > least*(1000+tol) || (sizes[0]-sizes[i])*1000 < sizes[0]*gain {
		i++
	}
	return i
}

// phraseTolerance returns, in permille, how much larger the default lets the test blocks of level be with fewer entries,
// and the least gain against the content alone for which it keeps entries at all.
// The fast levels pay for entries in encode time, with a budget of 1.5x at most, so they keep fewer entries for 0.5%.
// Their minimum gains are about half of what a phrase book needed to beat the next level without a dictionary,
// size per time, on 8 data sets (_DICT_IMPL.md, 2026-12-03): that need varies with the data, and a dictionary is used
// on other data than its test samples, so the minimum only drops phrase books that clearly don't pay.
// Smallest and Ultra have 2x, and keep any gain.
func phraseTolerance(level int) (tol, gain int64) {
	switch level &^ LevelSIMDDelta {
	case LevelSmallest, LevelUltra, LevelSmallestSIMD, LevelUltraSIMD:
		return 0, 0
	case LevelSuperFastSIMD:
		return 5, 30
	case LevelFastest:
		return 5, 15
	case LevelFastestSIMD:
		return 5, 8
	}
	return 5, 3
}

// phraseTemp returns a dictionary of content and a phrase book of ents, which it stores as they are.
func phraseTemp(content []byte, ents [][]byte) (*Dict, error) {
	return parseDict(dictAssemble(storeRaw(content), phraseSection(ents, storeRaw)))
}

// stored returns the bytes that content and a phrase book of ents, with the entries of others that finish adds, take
// in a dictionary for level, as finish stores them, if b counts them in its choices, else 0. Without whole,
// the dictionary is for other data too, which pays for it.
func (b *phraseBuilder) stored(content []byte, ents, others [][]byte, level int) int64 {
	if !b.whole {
		return 0
	}
	n := len(storeSmallest(content))
	if all := b.withOthers(ents, others, level); len(all) > 0 {
		n += len(phraseSection(phraseLayout(all, level, len(ents)), storeSmallest))
	}
	return int64(n)
}

// pickAt returns the values of v at the indexes idx.
func pickAt[T any](v []T, idx []int) []T {
	out := make([]T, len(idx))
	for i, j := range idx {
		out[i] = v[j]
	}
	return out
}

// entriesByShare returns the indexes of the entries whose uses are at least share millionths of all uses, in order.
// With no uses at all, every entry has less.
func entriesByShare(uses []int64, share int) []int {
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

// entriesBySize returns the indexes, in order, of the entries with the most uses per byte that size keeps at most
// limit bytes. Each entry takes its length plus a length byte in the phrase book, and ties go to more uses, then to bytes.
// The size of the first n entries of that order grows with n, except where compression varies, so this finds
// the most entries that fit by bisection, among sizes size measured.
func entriesBySize(ents [][]byte, uses []int64, limit int, size func(ents [][]byte) int) []int {
	order := make([]int, len(ents))
	for i := range order {
		order[i] = i
	}
	slices.SortFunc(order, func(x, y int) int {
		// uses[x]/(len(x)+1) against uses[y]/(len(y)+1), in integers.
		return gocmp.Or(gocmp.Compare(uses[y]*int64(len(ents[x])+1), uses[x]*int64(len(ents[y])+1)),
			gocmp.Compare(uses[y], uses[x]), bytes.Compare(ents[x], ents[y]))
	})
	first := func(n int) []int {
		return slices.Sorted(slices.Values(order[:n]))
	}
	lo, hi := 0, len(order)
	for lo < hi {
		mid := (lo + hi + 1) / 2
		if size(pickAt(ents, first(mid))) <= limit {
			lo = mid
		} else {
			hi = mid - 1
		}
	}
	return first(lo)
}

// phraseLayout returns ents with the entries of each cost class sorted by bytes. The blocks of level pay the same
// for each number of a class, so this changes no block of Smallest and Ultra, and sorted entries store smaller.
// The first own entries, those of level, are sorted apart from the others, which stay after them: a slot of a phrase
// table holds the entry with the lowest number, so the others only take the slots that own leave (DictBuildPhrasesAnyLevel).
func phraseLayout(ents [][]byte, level, own int) [][]byte {
	simd := level&^LevelSIMDDelta >= LevelSuperFastSIMD && level != LevelUltra
	out := slices.Clone(ents)
	for lo := 0; lo < len(out); {
		hi := min(phraseClassEnd(lo, simd), len(out))
		if lo < own {
			hi = min(hi, own)
		}
		slices.SortFunc(out[lo:hi], bytes.Compare)
		lo = hi
	}
	return out
}

// phraseClassEnd returns the end of the cost class of entry number i. In SIMD blocks, numbers 2^n-1 to 2^(n+1)-2 share
// a token and n raw bits (SPEC_DICT.md 2.4). In MinLZ blocks, numbers 0-63, 64-255, 256-16383 and the rest
// cost the same, with and without literals before them (2.5).
func phraseClassEnd(i int, simd bool) int {
	if simd {
		return 1<<bits.Len(uint(i+1)) - 1
	}
	for _, end := range []int{64, 256, 1 << 14} {
		if i < end {
			return end
		}
	}
	return dictMaxEntries
}

// phraseBookBytes returns the decoded phrase book of ents: their count, lengths and bytes (SPEC_DICT.md 1.4).
func phraseBookBytes(ents [][]byte) []byte {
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

// phraseSection returns the phrase book of ents as a section of a dictionary: the size of its block, then the block,
// which store returns.
func phraseSection(ents [][]byte, store func([]byte) []byte) []byte {
	blk := store(phraseBookBytes(ents))
	return append(binary.AppendUvarint(nil, uint64(len(blk))), blk...)
}

// dictAssemble returns a dictionary (SPEC_DICT.md 1) of the stored content block content,
// and the phrase book section book, unless it is nil.
func dictAssemble(content, book []byte) []byte {
	b := make([]byte, dictIDSize+1, dictIDSize+1+len(book)+len(content))
	if book != nil {
		b[dictIDSize] = dictFlagPhrases
		b = append(b, book...)
	}
	b = append(b, content...)
	binary.LittleEndian.PutUint64(b, xxh3.Hash(b[dictIDSize:]))
	return b
}

// storeRaw stores b in a MinLZ block that holds it as it is.
func storeRaw(b []byte) []byte {
	return storeBest(b, LevelUncompressed)
}

// storeSmallest stores b in the smallest of a stored, a MinLZ and a SIMD block at the levels that compress most
// (SPEC_DICT.md 1.6). A dictionary decodes them once, so their size is what counts.
func storeSmallest(b []byte) []byte {
	return storeBest(b, LevelUncompressed, LevelSmallest, LevelUltra, LevelSmallestSIMD, LevelUltraSIMD)
}

// storeSmall is storeSmallest without the Ultra levels, for entriesBySize, which stores a phrase book many times.
func storeSmall(b []byte) []byte {
	return storeBest(b, LevelSmallest, LevelSmallestSIMD)
}

// storeBest returns the smallest block of b encoded at levels, the first of equal size.
// The blocks of a phrase book and a content are within the limits of Encode.
func storeBest(b []byte, levels ...int) []byte {
	var best []byte
	var s dictSink
	for _, l := range levels {
		if blk, _ := dictEncodeGo(nil, nil, b, l, &s); best == nil || len(blk) < len(best) {
			best = blk
		}
	}
	return best
}

// phraseOcc is a piece of a match into earlier training data: its hash, and its position and length in the units.
type phraseOcc struct {
	h   uint64
	pos uint32
	n   uint8
}

// candidates returns the candidates that the collectors of the effort give, which it collects at the first call.
func (b *phraseBuilder) candidates() ([][]byte, error) {
	if b.collated {
		return b.cands, nil
	}
	c, err := b.collect(b.collectors...)
	if err == nil {
		b.cands, b.collated = c, true
	}
	return c, err
}

// collect returns up to 65535 candidate entries of the training blocks, most often seen first, then by bytes.
//
// The training blocks are cut into units (see phraseUnit), and each group of units is encoded at each of levels
// after the units before it, up to phraseHistory bytes, as the content of a dictionary. Each match whose source lies before
// its own unit, either in that content or in an earlier unit of the group, gives its bytes, cut into pieces of up to
// dictMaxEntry bytes from its start. Pieces of phraseMinEntry bytes or more that are seen at least twice, counting each
// level, are candidates. So the candidates are strings that recur across units, within up to phraseGroup bytes.
//
// Memory: the units, and twice 16 bytes for each piece, at most one for each 4 bytes of the units at each level.
func (b *phraseBuilder) collect(levels ...int) ([][]byte, error) {
	var size int
	for _, t := range b.train {
		size += len(t)
	}
	units := make([]byte, 0, size)
	// starts has the start of each unit in units, then the end of the last.
	var starts []int
	for _, t := range b.train {
		step := len(t)
		if step >= phraseBigBlock {
			step = phraseUnit
		}
		for p := 0; p < len(t); p += step {
			starts = append(starts, len(units))
			units = append(units, t[p:min(p+step, len(t))]...)
		}
	}
	n := len(starts)
	starts = append(starts, len(units))
	// groups has the first unit of each group, then n. A group and the history before it fit in a block.
	var groups []int
	for u := 0; u < n; {
		groups = append(groups, u)
		start := starts[u]
		for u < n && starts[u]-start < phraseGroup {
			u++
		}
	}
	groups = append(groups, n)

	// Each level encodes each group.
	gn := len(groups) - 1
	found := make([][]phraseOcc, min(b.workers, len(levels)*gn))
	err := b.parallel(len(levels)*gn, func(w, i int) error {
		level, g := levels[i/gn], i%gn
		gs, ge := starts[groups[g]], starts[groups[g+1]]
		// An empty phrase book makes LevelBalanced take its encoders of blocks of type 5, which give the sink their copies.
		d, err := phraseTemp(units[max(gs-phraseHistory, 0):gs], nil)
		if err != nil {
			return err
		}
		occ, u, mark := found[w], groups[g], len(found[w])
		// m is the last match that counts, at pos, with n bytes from offset off.
		var m struct{ pos, n, off int }
		flush := func() {
			if m.n > 0 {
				occ = phraseCut(occ, units, gs+m.pos, m.n)
				m.n = 0
			}
		}
		sink := &dictSink{copies: func(pos, n, off int, repeat bool) {
			// A repeat right after a match continues it.
			if repeat && m.n > 0 && pos == m.pos+m.n && off == m.off {
				m.n += n
				return
			}
			flush()
			for starts[u+1]-gs <= pos {
				u++
			}
			if !repeat && pos-off < starts[u]-gs {
				m.pos, m.n, m.off = pos, n, off
			}
		}}
		blk, err := dictEncodeGo(d, nil, units[gs:ge], level, sink)
		if err != nil {
			return fmt.Errorf("minlz: candidates of training bytes %d-%d: %w", gs, ge, err)
		}
		flush()
		// A stored block copies nothing, whatever the encoder tried.
		if dictStored(blk) {
			occ = occ[:mark]
		}
		found[w] = occ
		return nil
	})
	if err != nil {
		return nil, err
	}
	all := slices.Concat(found...)
	found = nil
	at := func(o phraseOcc) []byte { return units[o.pos : int(o.pos)+int(o.n)] }
	slices.SortFunc(all, func(x, y phraseOcc) int {
		return gocmp.Or(gocmp.Compare(x.h, y.h), bytes.Compare(at(x), at(y)))
	})
	type candidate struct {
		o     phraseOcc
		count int
	}
	var cands []candidate
	for i := 0; i < len(all); {
		j := i + 1
		for j < len(all) && all[j].h == all[i].h && bytes.Equal(at(all[j]), at(all[i])) {
			j++
		}
		if j-i >= 2 {
			cands = append(cands, candidate{all[i], j - i})
		}
		i = j
	}
	slices.SortFunc(cands, func(x, y candidate) int {
		return gocmp.Or(gocmp.Compare(y.count, x.count), bytes.Compare(at(x.o), at(y.o)))
	})
	out := make([][]byte, min(len(cands), dictMaxEntries))
	for i := range out {
		out[i] = bytes.Clone(at(cands[i].o))
	}
	return out, nil
}

// phraseCut appends to occ the pieces of up to dictMaxEntry bytes from the start of the match at units[pos:pos+n],
// without a last piece of less than phraseMinEntry bytes.
func phraseCut(occ []phraseOcc, units []byte, pos, n int) []phraseOcc {
	for p := pos; p < pos+n; p += dictMaxEntry {
		if l := min(dictMaxEntry, pos+n-p); l >= phraseMinEntry {
			occ = append(occ, phraseOcc{xxh3.Hash(units[p : p+l]), uint32(p), uint8(l)})
		}
	}
	return occ
}
