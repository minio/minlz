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
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"
	"math/rand/v2"
	"runtime"
	"slices"

	"github.com/minio/minlz/internal/cover"
)

// The builder of dictionaries. For each level, it selects the content from the samples with cover.Optimize (contents),
// starts a phrase book for the content (phraseBuilder.start, dict_build_phrases.go), and from effort 2 encodes all
// the training input with both (count, pass 2), which numbers the entries by their uses there and replaces content
// that it read rarely (refill). It then trims the phrase book (phraseBuilder.finish), and at the SIMD levels adds
// dictionary tables (buildDictTables, dict_build_tables.go). Each step is tested on the test samples, which give no
// content, phrases or tables, but choose between options, such as which phrases to keep. Pass 2 reads a stream
// in batches; every other step works on the samples in memory. With DictBuildWholeInput, all samples build, and every
// step tests on the whole input, which it reads in batches, and the content is the candidate of cover that does best
// there (wholeContents).

// DictBuild is a dictionary that BuildDicts or BuildStreamDicts built for a level, and how it did on the test samples:
// the samples kept apart to test the dictionaries. They give no content, phrases or tables, but choose between options,
// such as which phrases to keep (see BuildDicts). With DictBuildWholeInput, the test samples are the whole input.
type DictBuild struct {
	Level int
	Dict  *Dict
	// The test samples compressed without a dictionary, with the content alone, with the content and the phrase book,
	// and with the whole dictionary.
	Without, Content, Phrases, Size int64
	// StoredContent, StoredPhrases and StoredTables are the bytes that the content, the phrase book and the tables
	// take in Dict. The phrase book and the tables count the size before them, and are 0 if Dict has none.
	StoredContent, StoredPhrases, StoredTables int
	// TrainSamples and TrainBytes are the number and size of the samples that the dictionary was built from,
	// and TestSamples and TestBytes those of the test samples. They are the same for each level.
	// With DictBuildWholeInput, the test samples are every block of the stream, or every sample.
	TrainSamples, TestSamples int
	TrainBytes, TestBytes     int64
}

// DictBuildOption is an option of BuildDicts and BuildStreamDicts.
type DictBuildOption func(*dictBuildOpts) error

// dictBuildOpts are the options of a build, and its levels.
type dictBuildOpts struct {
	content int
	// phrases is the most entries of a phrase book, phraseShare the least share of their uses in the test samples,
	// in millionths, and phraseSize the most bytes of the phrase book. 0 drops none and sets no limit.
	phrases, phraseShare, phraseSize int
	tables, effort, workers          int
	memory                           int64
	// phrasesAny keeps the entries that LevelSmallest uses in the phrase books of the levels that find fewer.
	phrasesAny bool
	// whole fits the dictionaries to the input (DictBuildWholeInput), and input holds the samples of BuildDicts then.
	whole bool
	input [][]byte
	// stream is the stream of BuildStreamDicts, or nil.
	stream *dictStream
	levels []int
}

const (
	// dictBuildContent and dictBuildMemory are the defaults of DictBuildContentSize and DictBuildMemory.
	dictBuildContent = 64 << 10
	dictBuildMemory  = 256 << 20

	// dictBlockStart is the size of the samples of a stream: the first bytes of blocks. Later bytes find more in the block itself,
	// so a dictionary helps most at the start, and for the same reason stream samples count strings once per block.
	// They gain as much as whole blocks, and more than shorter starts of more blocks within the same memory.
	// Gains grow with the memory and level off from 256 MiB; 1 GiB gains a few % more in 4x the time.
	dictBlockStart = 1 << 20

	// dictPieceMin is the least that a sample or block of a stream counts against a budget. Each also takes about
	// 48 bytes to list and hold, so blocks of a few bytes would otherwise take many times the budget before any are read.
	dictPieceMin = 64
)

// DictBuildContentSize sets the most bytes of content of the dictionaries, from 64 to MaxDictContentSize.
// The default is 64 KiB. Blocks of streams hold the block size minus the content.
func DictBuildContentSize(n int) DictBuildOption {
	return func(o *dictBuildOpts) error {
		if n < 64 || n > MaxDictContentSize {
			return fmt.Errorf("minlz: content size %d out of range: must be 64-%d", n, MaxDictContentSize)
		}
		o.content = n
		return nil
	}
}

// DictBuildPhrases sets the most entries of a phrase book, up to 65535, which is the default. 0 builds none.
// A phrase book holds strings of 4-64 bytes of the samples, which blocks copy by number.
// Phrase books are built for the levels that copy entries: LevelFastest, LevelBalanced, LevelSmallest, LevelUltra,
// their SIMD levels, and LevelSuperFastSIMD. Each keeps the entries that compress its test samples best: by default
// the entries used most, cut at one of a few numbers of uses, or none, whichever is smallest. LevelSuperFastSIMD,
// LevelFastest and LevelBalanced and their SIMD levels take the fewest entries within 0.5% of that, as each entry
// costs them time, and none unless the entries save at least 3% (LevelSuperFastSIMD), 1.5% (LevelFastest),
// 0.8% (LevelFastestSIMD) or 0.3% (LevelBalanced and LevelBalancedSIMD) against the content alone.
// With DictBuildPhraseMinShare or DictBuildPhraseMaxSize, a level keeps the entries that they leave instead of a cut,
// or none, by the same rules.
func DictBuildPhrases(max int) DictBuildOption {
	return func(o *dictBuildOpts) error {
		if max < 0 || max > dictMaxEntries {
			return fmt.Errorf("minlz: %d phrases out of range: must be 0-%d", max, dictMaxEntries)
		}
		o.phrases = max
		return nil
	}
}

// DictBuildPhraseMinShare leaves out the entries of phrase books that the test samples use less than share
// of all their entry uses: 0.001 leaves out those below 0.1%. Shares below 0.000001 can't be set.
// The default, 0, leaves out none. Smaller phrase books suit dictionaries that streams include.
// A level keeps no phrase book if the entries left don't save enough, as DictBuildPhrases says.
func DictBuildPhraseMinShare(share float64) DictBuildOption {
	return func(o *dictBuildOpts) error {
		if !(share >= 0 && share <= 1) || share > 0 && share < 1e-6 {
			return fmt.Errorf("minlz: phrase share %v out of range: must be 0, or 0.000001-1", share)
		}
		o.phraseShare = int(math.Round(share * 1e6))
		return nil
	}
}

// DictBuildPhraseMaxSize keeps the entries of phrase books that the training samples use most for their size,
// that fit in n bytes of the dictionary. The default, 0, sets no limit.
// A level keeps no phrase book if those entries don't save enough, as DictBuildPhrases says.
func DictBuildPhraseMaxSize(n int) DictBuildOption {
	return func(o *dictBuildOpts) error {
		if n < 0 {
			return fmt.Errorf("minlz: phrase book size %d out of range: must be at least 0", n)
		}
		o.phraseSize = n
		return nil
	}
}

// DictBuildPhrasesAnyLevel keeps phrase books usable at every level. By default, the phrase book of a level holds
// only the entries that the level finds, and LevelSuperFastSIMD, LevelFastest, LevelBalanced and their SIMD levels
// find fewer than LevelSmallest and LevelUltra: none shorter than 6 bytes, 8 at LevelSuperFastSIMD, and one of those
// that start alike. With on, their phrase books also hold the entries that LevelSmallest uses, after their own,
// which makes them larger. A level keeps its own entries as without the option, DictBuildPhraseMinShare included,
// and the entries of LevelSmallest that it doesn't keep follow, as many as DictBuildPhrases and DictBuildPhraseMaxSize allow.
func DictBuildPhrasesAnyLevel(on bool) DictBuildOption {
	return func(o *dictBuildOpts) error {
		o.phrasesAny = on
		return nil
	}
}

// DictBuildTables sets the most dictionary tables of each stream of SIMD blocks (SPEC_DICT.md 1.3), up to 4,
// which is the default, and the literals take at most 3. 0 builds none. Blocks take a table of the dictionary
// instead of coding their own, which helps small blocks most, and saves decoders building a table for each block.
// Tables are built for the SIMD levels. Each stream keeps the tables that leave the test samples the fewest tables
// to build, of those that don't make them larger, or none.
func DictBuildTables(max int) DictBuildOption {
	return func(o *dictBuildOpts) error {
		if max < 0 || max > 4 {
			return fmt.Errorf("minlz: %d tables out of range: must be 0-4", max)
		}
		o.tables = max
		return nil
	}
}

// DictBuildEffort sets the effort of a build: 1, 2 or 3. The default is 3.
//
// Effort 1 builds the dictionaries from the samples alone, and takes phrases from up to 16 MiB of them.
// Effort 2 takes phrases from up to 64 MiB of the samples, and effort 3 from up to 4 GiB of them. Both then compress all the
// input that is not test samples once at each level with what they built, and improve the dictionaries with what that
// uses: the phrases used most get the numbers that cost least, and phrases and content used rarely are left out or
// replaced, where the test samples compress better. BuildStreamDicts reads the stream once more for that, every block
// but those of the test samples, and BuildDicts takes every training sample. That takes about as long as compressing
// the input once at each level without assembly.
//
// Memory grows with the effort, the levels and the concurrency. As a rough guide, with the default memory of 256 MiB
// (DictBuildMemory), a build for one level needs about 1-2 GB on a few cores, and each further encode at the slowest
// levels adds a few hundred MB, so a build on many cores can need several GB. DictBuildConcurrency limits that.
func DictBuildEffort(n int) DictBuildOption {
	return func(o *dictBuildOpts) error {
		if n < 1 || n > len(phraseEfforts) {
			return fmt.Errorf("minlz: effort %d out of range: must be 1-%d", n, len(phraseEfforts))
		}
		o.effort = n
		return nil
	}
}

// DictBuildMemory sets the most bytes of samples that a build holds in memory, spread evenly over the input:
// BuildStreamDicts reads that much of the stream, and BuildDicts uses that much of the samples. The default is 256 MiB.
// Where samples of uneven sizes spread evenly would be fewer than 2, BuildDicts takes those that fit, in their order.
// A build needs a few times that much memory, most at the default effort (see DictBuildEffort).
func DictBuildMemory(n int64) DictBuildOption {
	return func(o *dictBuildOpts) error {
		if n < 1 {
			return fmt.Errorf("minlz: memory %d out of range: must be at least 1", n)
		}
		o.memory = n
		return nil
	}
}

// DictBuildConcurrency sets how many encodes a build runs at once, at least 1. The default is GOMAXPROCS.
// Each encode has its own tables, which take up to a few hundred MB at the slowest levels.
// Any concurrency builds the same dictionaries.
func DictBuildConcurrency(n int) DictBuildOption {
	return func(o *dictBuildOpts) error {
		if n < 1 {
			return fmt.Errorf("minlz: concurrency %d out of range: must be at least 1", n)
		}
		o.workers = n
		return nil
	}
}

// DictBuildWholeInput fits the dictionaries to the input itself, for dictionaries that will compress that input alone,
// such as a large file compressed once with a dictionary of its own. No samples are kept apart to test: the dictionaries
// are built from all samples, and each choice is tested on the whole input: every block of the stream of BuildStreamDicts,
// or every sample of BuildDicts, also those beyond DictBuildMemory. The choices count the bytes that the content and
// the phrase book take in the dictionary, as a stream that includes it holds them. The levels keep their rules for
// phrase books (see DictBuildPhrases). From effort 2, the build also counts the uses of phrases on the whole input.
//
// That compresses the whole input about 100 times at each level, most of them to choose the content,
// so builds take far longer on large input. A stream is read in batches of at least one block for each encode
// that runs at once (DictBuildConcurrency), instead of 64 MiB.
func DictBuildWholeInput(on bool) DictBuildOption {
	return func(o *dictBuildOpts) error {
		o.whole = on
		return nil
	}
}

// BuildDicts builds a dictionary for each level of levels from samples of the data that the dictionaries will compress,
// such as records or files that are compressed one by one. Each level gets the dictionary that compresses its blocks best,
// so levels can get different ones. A dictionary holds content that blocks copy from as if it came just before them,
// a phrase book of strings that blocks copy by number, and for SIMD blocks tables that code their streams (SPEC_DICT.md).
//
// A quarter of the samples, rounded up, is kept apart to test the dictionaries. They give no content, phrases or tables,
// but the builder chooses between options on them, such as how many phrases to keep, and DictBuildPhraseMinShare
// counts phrase uses on them. So their sizes estimate what to expect on other data. A generator with a fixed seed
// picks them, so samples in any order test fairly, and the same samples in the same order give the same dictionaries.
// DictBuildWholeInput keeps none apart, and fits the dictionaries to the samples themselves.
// Samples should be like the blocks that the dictionaries will compress. At least 2 are needed, of at most
// MaxBlockSize minus the content size each, and those not kept apart to test need 8 bytes or more in all.
//
// Within one version of this package, the same samples and options give the same dictionaries, whatever the concurrency,
// and with or without assembly: the builder encodes with the Go encoders, as builds of the package without assembly do.
// Other versions can build other dictionaries, with other IDs, from the same samples.
func BuildDicts(samples [][]byte, levels []int, opts ...DictBuildOption) ([]DictBuild, error) {
	o, err := newDictBuildOpts(levels, opts)
	if err != nil {
		return nil, err
	}
	for i, s := range samples {
		if len(s) > MaxBlockSize-o.content {
			return nil, fmt.Errorf("minlz: sample %d holds %d bytes, more than the %d that a block after the content can", i, len(s), MaxBlockSize-o.content)
		}
	}
	all := samples
	samples = dictSpread(samples, o.memory)
	// The build joins the training samples, which can be the same memory more than once.
	if dictBytes(samples) > math.MaxInt {
		return nil, errors.New("minlz: samples too large for this platform")
	}
	if o.whole {
		o.input = all
		return o.build(samples, false)
	}
	return o.build(dictTestLast(samples), false)
}

// BuildStreamDicts builds a dictionary for each level of levels for the stream of size bytes in r, as BuildDicts does
// for samples. The dictionaries are fitted to the blocks that a Writer with WriterBlockSize(blockSize) and the dictionary
// writes: blocks of blockSize minus the content size. WriterBlockSize takes 4 KiB or more; dictionaries built for
// smaller blocks suit blocks of that size that Dict.Encode encodes. The build cuts the stream as if the content takes
// the most bytes that DictBuildContentSize allows. Where the samples hold too little to fill that, as on repetitive
// data, the content is smaller, so the Writer writes larger blocks than those the build sampled and tested.
//
// The samples are the first MiB of blocks spread evenly over the stream, where dictionaries help most.
// A quarter of them, picked as BuildDicts picks its test samples, is kept apart to test the dictionaries: as there,
// they give no content, phrases or tables, but choose between options, such as which phrases to keep.
// The stream needs at least 2 blocks, and 4 or more for a reliable result. The samples not kept apart to test need
// 8 bytes or more in all. Blocks of fewer than 64 bytes count as 64 bytes against the memory (DictBuildMemory),
// and against the 256 MiB of the tables below.
//
// Unless DictBuildEffort is 1, or the only level is LevelSuperFast, which has no phrase book, the build then reads
// every block of the stream but those of the test samples.
// For the tables of each SIMD level, the build reads up to 256 MiB of whole blocks spread evenly over the stream,
// other than those the test samples start, which it reads whole if they are larger than the samples.
// It holds at most 64 MiB of the blocks it reads at a time.
//
// With DictBuildWholeInput, no samples are kept apart, and the build tests on every block of the stream, which it reads
// many times.
func BuildStreamDicts(r io.ReaderAt, size int64, blockSize int, levels []int, opts ...DictBuildOption) ([]DictBuild, error) {
	o, err := newDictBuildOpts(levels, opts)
	if err != nil {
		return nil, err
	}
	if blockSize <= o.content || blockSize > MaxBlockSize {
		return nil, fmt.Errorf("minlz: block size %d out of range: must be more than the content size %d, and at most %d", blockSize, o.content, MaxBlockSize)
	}
	block := int64(blockSize - o.content)
	if size <= block {
		return nil, fmt.Errorf("minlz: stream of %d bytes too small for 2 blocks of %d bytes", size, block)
	}
	samples, pieces, err := dictStreamSamples(r, size, block, o.memory, !o.whole)
	if err != nil {
		return nil, err
	}
	o.stream = &dictStream{r: r, size: size, block: block}
	if !o.whole {
		o.stream.test = pieces[len(pieces)*3/4:]
	}
	return o.build(samples, true)
}

// newDictBuildOpts returns the options of a build for levels.
func newDictBuildOpts(levels []int, opts []DictBuildOption) (*dictBuildOpts, error) {
	o := &dictBuildOpts{content: dictBuildContent, phrases: dictMaxEntries, tables: 4, effort: 3,
		memory: dictBuildMemory, workers: runtime.GOMAXPROCS(0)}
	for _, opt := range opts {
		if err := opt(o); err != nil {
			return nil, err
		}
	}
	if len(levels) == 0 {
		return nil, errors.New("minlz: no levels to build dictionaries for")
	}
	for i, l := range levels {
		switch l {
		case LevelSuperFast, LevelFastest, LevelBalanced, LevelSmallest, LevelUltra,
			LevelSuperFastSIMD, LevelFastestSIMD, LevelBalancedSIMD, LevelSmallestSIMD, LevelUltraSIMD,
			LevelSuperFastSIMD | LevelSIMDDelta, LevelFastestSIMD | LevelSIMDDelta, LevelBalancedSIMD | LevelSIMDDelta:
		default:
			return nil, ErrInvalidLevel
		}
		if slices.Contains(levels[:i], l) {
			return nil, fmt.Errorf("minlz: level %d given twice", l)
		}
	}
	o.levels = slices.Clone(levels)
	return o, nil
}

// build builds the dictionaries of samples, whose last quarter are the test samples, or with o.whole of all samples.
// stream counts a string once per sample.
func (o *dictBuildOpts) build(samples [][]byte, stream bool) ([]DictBuild, error) {
	if len(samples) < 2 {
		return nil, fmt.Errorf("minlz: %d samples within the memory of the build, but at least 2 are needed", len(samples))
	}
	test := samples[len(samples)*3/4:]
	if o.whole {
		test = nil
	}
	train := samples[:len(samples)-len(test)]
	if n := dictBytes(train); n < 8 {
		return nil, fmt.Errorf("minlz: %d bytes in the samples not kept apart to test, but at least 8 are needed", n)
	}
	pb := newPhraseBuilder(train, o.testBlocks(test), o)
	contents, params, err := o.contents(pb, samples, stream)
	if err != nil {
		return nil, err
	}
	builds := make([]DictBuild, len(o.levels))
	trainBytes := dictBytes(train)
	testSamples, testBytes := len(test), dictBytes(test)
	switch {
	case o.whole && o.stream != nil:
		testSamples, testBytes = int((o.stream.size+o.stream.block-1)/o.stream.block), o.stream.size
	case o.whole:
		testSamples, testBytes = len(o.input), dictBytes(o.input)
	}
	books, uses, others := make([][][]byte, len(o.levels)), make([][]int64, len(o.levels)), make([][][]byte, len(o.levels))
	for l, level := range o.levels {
		r := &builds[l]
		r.Level, r.TrainSamples, r.TestSamples, r.TrainBytes, r.TestBytes = level, len(train), testSamples, trainBytes, testBytes
		if books[l], uses[l], others[l], err = pb.start(contents[l], level, r); err != nil {
			return nil, err
		}
	}
	// scale is how many times more bytes pass 2 counted than the phrase books were refined on.
	scale := int64(1)
	if o.effort >= 2 {
		counts, n, err := o.count(pb, o.trainBlocks(train), contents, books)
		if err != nil {
			return nil, err
		}
		scale = max(n/max(dictBytes(pb.train), 1), 1)
		for l := range o.levels {
			books[l], uses[l] = entriesByUses(books[l], counts[l].uses)
		}
		if err := o.refill(pb, train, contents, params, counts, n, books, builds); err != nil {
			return nil, err
		}
	}
	for l, level := range o.levels {
		r := &builds[l]
		d, err := pb.finish(contents[l], books[l], uses[l], others[l], level, scale, r)
		if err != nil {
			return nil, err
		}
		tables := o.tables > 0 && isSIMDLevel(level)
		if tables {
			// The tables come last, as they fit the blocks that the content and the phrase book leave.
			section, st, err := buildDictTables(d, o.tableTrain(train), o.tableTest(test), dictTablesOpts{level: level, max: o.tables, workers: o.workers})
			if err != nil {
				return nil, err
			}
			r.Phrases = st.test[0]
			if o.stream != nil && o.stream.block > dictBlockStart && !o.whole {
				// The tables were tested on the whole blocks that the test samples start.
				if r.Phrases, err = pb.encode(pb.test, level, d, nil); err != nil {
					return nil, err
				}
			}
			if section != nil {
				if d, err = d.withTables(section); err != nil {
					return nil, err
				}
				r.StoredTables = len(binary.AppendUvarint(nil, uint64(len(section)))) + len(section)
			}
		}
		if r.Size, err = pb.check(d, level); err != nil {
			return nil, err
		}
		if !tables {
			r.Phrases = r.Size
		}
		r.Dict = d
	}
	return builds, nil
}

// contents returns the content of each level, selected from samples by cover.Optimize, which tests on their last quarter,
// or with o.whole by wholeContents, and the parameters it selected them with.
func (o *dictBuildOpts) contents(pb *phraseBuilder, samples [][]byte, stream bool) ([][]byte, []cover.Params, error) {
	p := cover.OptimizeParams{PerSample: stream, Levels: len(o.levels), Workers: o.workers}
	if o.whole {
		return o.wholeContents(pb, samples, p)
	}
	return cover.Optimize(samples, o.content, p,
		func(content []byte, test [][]byte, l int) (n int64) {
			// The content, the samples and the levels are within the limits of NewDict and Encode.
			d, _ := NewDict(content, -1)
			var b []byte
			var s dictSink
			for _, t := range test {
				b, _ = dictEncodeGo(d, b, t, o.levels[l], &s)
				n += int64(len(b))
			}
			return n
		})
}

// wholeContents returns the content of each level, of those that cover selects from all samples with the candidates of p,
// that compresses the test blocks of pb least, with the bytes it takes in a dictionary, and the parameters it was
// selected with. Ties go to the first candidate, as in cover.Optimize.
func (o *dictBuildOpts) wholeContents(pb *phraseBuilder, samples [][]byte, p cover.OptimizeParams) ([][]byte, []cover.Params, error) {
	cands, ps, err := cover.Candidates(samples, o.content, p)
	if err != nil {
		return nil, nil, err
	}
	contents, params, least := make([][]byte, len(o.levels)), make([]cover.Params, len(o.levels)), make([]int64, len(o.levels))
	for i, c := range cands {
		d, err := NewDict(c, -1)
		if err != nil {
			return nil, nil, err
		}
		stored := pb.stored(c, nil, nil, 0)
		for l, level := range o.levels {
			size, err := pb.encode(pb.test, level, d, nil)
			if err != nil {
				return nil, nil, err
			}
			if size += stored; i == 0 || size < least[l] {
				contents[l], params[l], least[l] = c, ps[i], size
			}
		}
	}
	return contents, params, nil
}

// dictCount is what pass 2 counted at a level: the uses of each entry of the phrase book, and where the encoders of the
// level report copies (dictCopiesKnown), the copies and repeats that read each byte of the content.
type dictCount struct {
	uses, reads []int64
}

// count is pass 2: it encodes blocks at each level with its content and phrase book, and returns what the blocks used,
// and their size. Stored blocks use nothing. Levels without a phrase book or copies to count are left out.
// Without a level to count, it reads no blocks, and returns a size of 0: the size only scales what is counted.
//
// Memory: for each worker and level, a count of each entry and each byte of the content, and an encoded block.
func (o *dictBuildOpts) count(pb *phraseBuilder, blocks dtBlocks, contents [][]byte, books [][][]byte) ([]dictCount, int64, error) {
	var ls []int
	ds, counts := make([]*Dict, len(o.levels)), make([]dictCount, len(o.levels))
	for l, level := range o.levels {
		reads := len(contents[l]) > 0 && dictCopiesKnown(level, len(books[l]) > 0)
		if len(books[l]) == 0 && !reads {
			continue
		}
		d, err := phraseTemp(contents[l], books[l])
		if err != nil {
			return nil, 0, err
		}
		ls, ds[l] = append(ls, l), d
		counts[l].uses = make([]int64, len(books[l]))
		if reads {
			// Each span adds 1 at its start and takes it off after its end, so the sums from the start count the reads.
			counts[l].reads = make([]int64, len(contents[l])+1)
		}
	}
	if len(ls) == 0 {
		return counts, 0, nil
	}
	type worker struct {
		sinks  []dictSink
		counts []dictCount
		dst    []byte
	}
	var ws []worker
	var n int64
	err := blocks(func(bs [][]byte) error {
		n += dictBytes(bs)
		if k := min(o.workers, len(bs)*len(ls)); len(ws) < k {
			ws = append(ws, make([]worker, k-len(ws))...)
		}
		return pb.parallel(len(bs)*len(ls), func(w, i int) error {
			wk := &ws[w]
			if wk.sinks == nil {
				wk.sinks, wk.counts = make([]dictSink, len(o.levels)), make([]dictCount, len(o.levels))
				for _, l := range ls {
					c := &wk.counts[l]
					c.uses = make([]int64, len(counts[l].uses))
					if counts[l].reads != nil {
						c.reads, wk.sinks[l].content = make([]int64, len(counts[l].reads)), len(contents[l])
					}
				}
			}
			l := ls[i%len(ls)]
			s := &wk.sinks[l]
			blk, err := dictEncodeGo(ds[l], wk.dst, bs[i/len(ls)], o.levels[l], s)
			if err != nil {
				return err
			}
			wk.dst = blk
			if dictStored(blk) {
				return nil
			}
			c := &wk.counts[l]
			for _, e := range s.ents {
				c.uses[e]++
			}
			for _, sp := range s.spans {
				c.reads[sp.pos]++
				c.reads[sp.pos+sp.n]--
			}
			return nil
		})
	})
	if err != nil {
		return nil, 0, err
	}
	for _, wk := range ws {
		if wk.counts == nil {
			continue
		}
		for _, l := range ls {
			for i, u := range wk.counts[l].uses {
				counts[l].uses[i] += u
			}
			for i, r := range wk.counts[l].reads {
				counts[l].reads[i] += r
			}
		}
	}
	for _, l := range ls {
		if r := counts[l].reads; r != nil {
			for i := 1; i < len(r); i++ {
				r[i] += r[i-1]
			}
			counts[l].reads = r[:len(r)-1]
		}
	}
	return counts, n, nil
}

// trainBlocks returns the blocks of pass 2: the training samples, or for a stream every whole block but those of
// the test samples, or with o.whole the whole input.
func (o *dictBuildOpts) trainBlocks(train [][]byte) dtBlocks {
	switch {
	case o.whole:
		return o.testBlocks(nil)
	case o.stream == nil:
		return dtMem(train)
	}
	// The blocks are listed when read, as pass 2 reads none without a level to count.
	return func(f func([][]byte) error) error {
		return dictRead(o.stream.r, o.stream.blocks(o.stream.size), dictReadBatch)(f)
	}
}

// testBlocks returns the blocks that the build tests on: the test samples, or with o.whole the whole input,
// every block of the stream, read in batches of at least a block for each worker, or every sample.
func (o *dictBuildOpts) testBlocks(test [][]byte) dtBlocks {
	s := o.stream
	switch {
	case !o.whole:
		return dtMem(test)
	case s == nil:
		return dtMem(o.input)
	}
	// The blocks are listed for each read, so no list is held between reads.
	return func(f func([][]byte) error) error {
		return dictRead(s.r, s.blocks(s.size), max(dictReadBatch, int64(o.workers)*s.block))(f)
	}
}

// dictRefillRun is the fewest bytes in a row of the content that pass 2 read too rarely, which refill replaces.
var dictRefillRun = 32

// dictRefillPer is the bytes of pass 2 for each read that a byte of the content needs to be kept, which is at least 1 read.
// On the 10 GB cockroach log at 1 MiB blocks, keeping bytes read 100 times made the test samples 0.03-0.05% smaller,
// against 0.01% for bytes read once; at 1000 times, half the content was replaced, and tested larger.
var dictRefillPer int64 = 64 << 20

// refill replaces the bytes of the content of each level that copies and repeats read less than once per dictRefillPer
// of the n bytes of pass 2, in runs of at least dictRefillRun, by content that cover selects with the parameters of the
// level from the d-mers that the rest lacks, in front of the rest. Each level takes the new content if that makes its
// test samples smaller with its phrase book, with the bytes the content takes (phraseBuilder.stored), and then sets
// r.Content again.
func (o *dictBuildOpts) refill(pb *phraseBuilder, train [][]byte, contents [][]byte, params []cover.Params, counts []dictCount, n int64, books [][][]byte, builds []DictBuild) error {
	below := max(n/dictRefillPer, 1)
	var ls []int
	var keeps [][]byte
	var sizes []int
	var ps []cover.Params
	for l, c := range counts {
		if c.reads == nil {
			continue
		}
		content, keep := contents[l], make([]byte, 0, len(contents[l]))
		for i := 0; i < len(content); {
			j := i + 1
			if c.reads[i] < below {
				for j < len(content) && c.reads[j] < below {
					j++
				}
				if j-i >= dictRefillRun {
					i = j
					continue
				}
			}
			keep, i = append(keep, content[i:j]...), j
		}
		if free := len(content) - len(keep); free >= params[l].D {
			ls, keeps, sizes, ps = append(ls, l), append(keeps, keep), append(sizes, free), append(ps, params[l])
		}
	}
	if len(ls) == 0 {
		return nil
	}
	adds, err := cover.Refill(train, keeps, sizes, ps)
	if err != nil {
		return err
	}
	for i, l := range ls {
		level, next := o.levels[l], append(adds[i], keeps[i]...)
		var size [2]int64
		for j, c := range [][]byte{contents[l], next} {
			d, err := phraseTemp(c, books[l])
			if err != nil {
				return err
			}
			if size[j], err = pb.encode(pb.test, level, d, nil); err != nil {
				return err
			}
			// The phrase book is the same for both.
			size[j] += pb.stored(c, nil, nil, level)
		}
		if size[1] >= size[0] {
			continue
		}
		d, err := NewDict(next, -1)
		if err != nil {
			return err
		}
		contents[l] = next
		if builds[l].Content, err = pb.encode(pb.test, level, d, nil); err != nil {
			return err
		}
	}
	return nil
}

// dictBytes returns the size of samples.
func dictBytes(samples [][]byte) (n int64) {
	for _, s := range samples {
		n += int64(len(s))
	}
	return n
}

// dictSpread returns the samples spread evenly over ss that hold at most budget bytes, or ss if it holds no more.
// Where that takes fewer than the 2 samples a build needs, it returns those that fit in their order.
func dictSpread(ss [][]byte, budget int64) [][]byte {
	total := dictBytes(ss)
	if total <= budget {
		return ss
	}
	var out [][]byte
	var seen, taken int64
	for _, s := range ss {
		seen += int64(len(s))
		if dictTake(seen, taken+int64(len(s)), budget, total) {
			out = append(out, s)
			taken += int64(len(s))
		}
	}
	if len(out) >= 2 {
		return out
	}
	// Samples of uneven sizes: small ones are passed before the budget's share allows them, and large ones don't fit.
	out, taken = out[:0], 0
	for _, s := range ss {
		if taken+int64(len(s)) <= budget {
			out = append(out, s)
			taken += int64(len(s))
		}
	}
	return out
}

// dictTake reports whether a sample is taken that brings the bytes taken to taken, after seen bytes of the total:
// while the bytes taken stay within the budget's share of the bytes seen, which spreads the samples evenly.
// Integers keep the samples, and so the dictionaries, the same everywhere.
func dictTake(seen, taken, budget, total int64) bool {
	hi, lo := bits.Mul64(uint64(seen), uint64(budget))
	share, _ := bits.Div64(hi, lo, uint64(total))
	return uint64(taken) <= share
}

// dictPiece is a sample of a stream: n bytes from off.
type dictPiece struct {
	off, n int64
}

// dictStreamSamples reads the samples of the stream of size bytes in r with blocks of block bytes: the first
// dictBlockStart bytes of blocks spread evenly over it, at most budget bytes (see dictPieceBudget), with test
// the test samples, a quarter, at the end. They are read into one buffer, in order, so cover uses the training samples,
// which come first, without a copy. It also returns where the samples are.
func dictStreamSamples(r io.ReaderAt, size, block, budget int64, test bool) ([][]byte, []dictPiece, error) {
	n := min(dictBlockStart, block)
	pieces := dictPieces(size, block, n, dictPieceBudget(budget, n))
	if test {
		pieces = dictTestLast(pieces)
	}
	var total int64
	for _, p := range pieces {
		total += p.n
	}
	if total > math.MaxInt {
		return nil, nil, errors.New("minlz: samples too large for this platform")
	}
	buf := make([]byte, total)
	samples := make([][]byte, len(pieces))
	for i, p := range pieces {
		samples[i], buf = buf[:p.n], buf[p.n:]
		if err := dictReadAt(r, samples[i], p.off); err != nil {
			return nil, nil, err
		}
	}
	return samples, pieces, nil
}

// dictReadAt fills b from r at off. A read that fills b may end in io.EOF; one that doesn't gives io.ErrUnexpectedEOF
// unless r gives another error.
func dictReadAt(r io.ReaderAt, b []byte, off int64) error {
	n, err := r.ReadAt(b, off)
	switch {
	case err == io.EOF && n == len(b):
		return nil
	case (err == nil || err == io.EOF) && n < len(b):
		return io.ErrUnexpectedEOF
	}
	return err
}

// dictStream is the stream of a build of BuildStreamDicts, which pass 2 and the tables step read whole blocks of.
type dictStream struct {
	r           io.ReaderAt
	size, block int64
	// test has where the test samples are.
	test []dictPiece
}

// blocks returns the whole blocks of s spread evenly over it, at most budget bytes, but not those of the test samples.
func (s *dictStream) blocks(budget int64) []dictPiece {
	test := make(map[int64]bool, len(s.test))
	for _, p := range s.test {
		test[p.off] = true
	}
	return slices.DeleteFunc(dictPieces(s.size, s.block, s.block, budget), func(p dictPiece) bool { return test[p.off] })
}

// dictTableBytes is the most bytes of the blocks of a stream that the tables step encodes for training.
// 1 GiB compressed streams of 1 and 4 MiB blocks only 0.02% better than 256 MiB, for 4 times the time.
var dictTableBytes int64 = 256 << 20

// dictReadBatch is the most bytes of blocks that dictRead reads at once, unless a block is larger.
const dictReadBatch = 64 << 20

// tableTrain returns the blocks that the tables step trains on: the samples, or for a stream whole blocks
// spread evenly over it, at most dictTableBytes, but not those of the test samples.
func (o *dictBuildOpts) tableTrain(train [][]byte) dtBlocks {
	s := o.stream
	if s == nil {
		return dtMem(train)
	}
	return dictRead(s.r, s.blocks(dictPieceBudget(dictTableBytes, s.block)), dictReadBatch)
}

// tableTest returns the blocks that the tables step tests on: the test samples, or for a stream the whole blocks
// that they start, or with o.whole the whole input.
func (o *dictBuildOpts) tableTest(test [][]byte) dtBlocks {
	s := o.stream
	if o.whole || s == nil || s.block <= dictBlockStart {
		return o.testBlocks(test)
	}
	pieces := make([]dictPiece, len(s.test))
	for i, p := range s.test {
		pieces[i] = dictPiece{p.off, min(s.block, s.size-p.off)}
	}
	return dictRead(s.r, pieces, dictReadBatch)
}

// dictRead returns the pieces of r as blocks, read up to batch bytes of them at a time.
func dictRead(r io.ReaderAt, pieces []dictPiece, batch int64) dtBlocks {
	return func(f func([][]byte) error) error {
		var buf []byte
		var blocks [][]byte
		for ps := pieces; len(ps) > 0; {
			n, size := 1, ps[0].n
			for n < len(ps) && size+ps[n].n <= batch {
				size, n = size+ps[n].n, n+1
			}
			if int64(cap(buf)) < size {
				buf = make([]byte, size)
			}
			b := buf[:size]
			blocks = blocks[:0]
			for _, p := range ps[:n] {
				blk := b[:p.n]
				b = b[p.n:]
				if err := dictReadAt(r, blk, p.off); err != nil {
					return err
				}
				blocks = append(blocks, blk)
			}
			if err := f(blocks); err != nil {
				return err
			}
			ps = ps[n:]
		}
		return nil
	}
}

// dictPieces returns the samples of a stream of size bytes: the first n bytes of each block of step bytes, n <= step.
// If they hold more than budget bytes, pieces spread evenly over the stream are taken.
func dictPieces(size, step, n, budget int64) []dictPiece {
	blocks, last := size/step, min(n, size%step)
	total := blocks*n + last
	var pieces []dictPiece
	var taken int64
	// take reports whether block i of n bytes would be taken next. As the bytes seen only grow, it holds from the next
	// block taken on, so a search finds that block, in steps that double and then halve: streams can have many more
	// blocks than the budget takes, and with a budget that takes them all, the search takes one step for each.
	take := func(i int64) bool { return dictTake((i+1)*n, taken+n, budget, total) }
	for i := int64(0); ; i++ {
		lo, hi := i, i
		for d := int64(1); hi < blocks && !take(hi); d *= 2 {
			// Clamped before adding: hi+d can wrap.
			lo, hi = hi+1, hi+min(d, blocks-hi)
		}
		for lo < hi {
			if m := lo + (hi-lo)/2; take(m) {
				hi = m
			} else {
				lo = m + 1
			}
		}
		if lo == blocks {
			break
		}
		i, taken = lo, taken+n
		pieces = append(pieces, dictPiece{i * step, n})
	}
	if last > 0 && dictTake(total, taken+last, budget, total) {
		pieces = append(pieces, dictPiece{blocks * step, last})
	}
	return pieces
}

// dictPieceBudget returns the budget of dictPieces that counts pieces of n bytes as dictPieceMin bytes if they are smaller.
// Larger pieces keep budget, and so the same samples.
func dictPieceBudget(budget, n int64) int64 {
	if n >= dictPieceMin {
		return budget
	}
	return budget / dictPieceMin * n
}

// dictTestLast moves a quarter of the samples, rounded up, to the end, where builds take them as the test samples,
// keeping the order within each part. A generator with a fixed seed picks them, so samples in any order test fairly,
// and the same samples in the same order give the same dictionaries. It shuffles with the PCG generator itself, as math/rand/v2 fixes
// its algorithm, but not how its functions shuffle. Of 3 or more, the last sample stays for training: the last block
// of a stream is often short. Of 2, it is the test sample, so that the other, whole block trains.
func dictTestLast[T any](samples []T) []T {
	n := len(samples)
	t := n - n*3/4
	idx := make([]int, max(n-1, 0))
	for i := range idx {
		idx[i] = i
	}
	if n == 2 {
		idx[0] = 1
	}
	rng := rand.NewPCG(1, 2)
	isTest := make([]bool, n)
	for j := range min(t, len(idx)) {
		k := j + int(rng.Uint64()%uint64(len(idx)-j))
		idx[j], idx[k] = idx[k], idx[j]
		isTest[idx[j]] = true
	}
	var train, test []T
	for i, s := range samples {
		if isTest[i] {
			test = append(test, s)
		} else {
			train = append(train, s)
		}
	}
	return append(train, test...)
}

// dictSink gets what the Go encoders do with a block, for the builder. Encoders without one check for one once
// for each entry, copy or stream that they emit, and do nothing more. Encoders with one take Go everywhere,
// as builds without assembly encode. It holds what they did with one block: callers reset it before each.
type dictSink struct {
	// ents gets the number of each entry of the phrase book that the block copies, in block order.
	ents []uint16
	// copies, if set, gets each copy and repeat of the blocks of the levels that report them (dictCopiesKnown),
	// in block order: its position in the block, its length, its offset, and whether it repeats the offset of the
	// operation before. It copies from the content where its position minus its offset is below 0.
	// A copy that a MinLZ block writes in parts comes as one; a SIMD block may give its parts. At LevelUltraSIMD,
	// copies gets those of its first parse, which the block may not take, but spans holds those of the parse it takes.
	copies func(pos, n, off int, repeat bool)
	// content, if above 0, is the size of the content, and makes spans get the bytes of it that copies and repeats read.
	content int
	spans   []dictSpan
	// tables makes streams get the streams of SIMD blocks that put can code, for the table builder (see add).
	tables  bool
	streams []dictTableEnt
}

// dictSpan is the n bytes of the content from pos that a copy or repeat reads.
type dictSpan struct {
	pos, n int32
}

func (s *dictSink) reset() {
	s.ents, s.spans, s.streams = s.ents[:0], s.spans[:0], s.streams[:0]
}

// entry adds entry idx to s, if set.
func (s *dictSink) entry(idx int) {
	if s != nil {
		s.ents = append(s.ents, uint16(idx))
	}
}

// copy gives s, if set, the copy or repeat of n bytes at off that starts at pos in the block.
func (s *dictSink) copy(pos, n, off int, repeat bool) {
	if s != nil {
		s.addCopy(pos, n, off, repeat)
	}
}

func (s *dictSink) addCopy(pos, n, off int, repeat bool) {
	if s.copies != nil {
		s.copies(pos, n, off, repeat)
	}
	if from := s.content + pos - off; s.content > 0 && from < s.content {
		s.spans = append(s.spans, dictSpan{int32(from), int32(min(n, s.content-from))})
	}
}

// dictCopiesKnown reports whether the Go encoders of level give a sink their copies: those of LevelSmallest,
// LevelUltra and the SIMD levels, and of LevelBalanced in blocks with a phrase book.
func dictCopiesKnown(level int, phrases bool) bool {
	return level == LevelSmallest || level == LevelUltra || isSIMDLevel(level) || level == LevelBalanced && phrases
}

// dictEncodeGo is d.Encode, or Encode if d is nil, with the Go encoders, as builds without assembly encode.
// The builder encodes only so, which gives the same dictionaries in every build. It resets s, which must be set,
// and gives it what the encoders do.
func dictEncodeGo(d *Dict, dst, src []byte, level int, s *dictSink) ([]byte, error) {
	s.reset()
	switch {
	case d == nil:
		return encodeGoPlain(dst, src, level, s)
	case isSIMDLevel(level):
		return d.encodeSIMDSink(dst, src, level, s, encodeOpts{})
	}
	return d.encodeMinLZ(dst, src, level, s)
}

// encodeGoPlain is Encode with the Go encoders, as builds without assembly encode (encode_generic.go).
// s makes the SIMD encoder take Go, and gets what it does.
func encodeGoPlain(dst, src []byte, level int, s *dictSink) ([]byte, error) {
	n := MaxEncodedLen(len(src))
	if n < 0 {
		return nil, ErrTooLarge
	}
	if cap(dst) < n {
		dst = make([]byte, n)
	}
	dst = dst[:n]
	if len(src) < minNonLiteralBlockSize || level == LevelUncompressed {
		return encodeUncompressed(dst[:0], src), nil
	}
	dst[0] = 0
	h, m, small := 1, 0, len(src) <= 64<<10
	if !isSIMDLevel(level) {
		// The block starts with the varint-encoded length of the decompressed bytes.
		h += binary.PutUvarint(dst[h:], uint64(len(src)))
	}
	switch level {
	case LevelSuperFast:
		if small {
			m = encodeFastBlockGo64K(dst[h:], src, nil, 0, 1)
		} else {
			m = encodeFastBlockGo(dst[h:], src, nil, 0, 1)
		}
	case LevelFastest:
		if small {
			m = encodeBlockGo64K(dst[h:], src, nil, 0, 1)
		} else {
			m = encodeBlockGo(dst[h:], src, nil, 0, 1)
		}
	case LevelBalanced:
		if small {
			m = encodeBlockBetterGo64K(dst[h:], src, nil, nil, 0, 1)
		} else {
			m = encodeBlockBetterGo(dst[h:], src, nil, nil, 0, 1)
		}
	case LevelSmallest:
		m, _ = encodeBlockBest(dst[h:], src, nil, nil, 0, 1, nil, nil)
	case LevelUltra:
		m = encodeBlockUltra(dst[h:], src)
	case LevelSuperFastSIMD, LevelFastestSIMD, LevelBalancedSIMD, LevelSmallestSIMD, LevelUltraSIMD,
		LevelSuperFastSIMD | LevelSIMDDelta, LevelFastestSIMD | LevelSIMDDelta, LevelBalancedSIMD | LevelSIMDDelta:
		m = encodeBlockSIMDDict(dst[h:], src, level, nil, s, encodeOpts{})
	default:
		return nil, ErrInvalidLevel
	}
	if m > 0 {
		return dst[:h+m], nil
	}
	return encodeUncompressed(dst[:0], src), nil
}

// dictStored reports whether the block b, of Encode or Dict.Encode, is stored, so it has no operations.
func dictStored(b []byte) bool {
	return len(b) < 2 || b[1] == 0
}

// check encodes the test samples at level with d, checks that they decode, and returns their size.
func (b *phraseBuilder) check(d *Dict, level int) (int64, error) {
	return b.encode(b.test, level, d, func(i int, src, blk []byte) error {
		out, err := d.Decode(nil, blk)
		if err == nil && !bytes.Equal(out, src) {
			err = ErrCorrupt
		}
		if err != nil {
			return fmt.Errorf("minlz: test sample %d doesn't decode with its dictionary: %w", i, err)
		}
		return nil
	})
}
