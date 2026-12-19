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

package main

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"os/signal"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/minio/minlz"
	"github.com/minio/minlz/cmd/internal/filepathx"
	"github.com/minio/minlz/internal/cpu"
	"github.com/zeebo/xxh3"
)

// encOptKey is a key of -enc.opts. max is its largest step, 0 for an option without steps.
type encOptKey struct {
	key string
	max uint8
	opt func(n uint8) minlz.EncodeOption
}

// encOptKeys are the keys of -enc.opts.
var encOptKeys = [...]encOptKey{
	{"noov", 3, minlz.EncoderNoOverlap},
	{"split", 2, minlz.EncoderSplitLong},
	{"maxlen", 3, minlz.EncoderMaxLength},
	{"ent", 6, minlz.EncoderEntropyLimit},
	{"opcost", 4, minlz.EncoderOpCost},
	{"near", 0, func(uint8) minlz.EncodeOption { return minlz.EncoderNearAlign(true) }},
	{"shape", 0, func(uint8) minlz.EncodeOption { return minlz.EncoderShapeTables(true) }},
	{"backref", 3, minlz.EncoderLimitBackRef},
	{"minmatch", 5, minlz.EncoderMinMatch},
	{"nodelta", 0, func(uint8) minlz.EncodeOption { return minlz.EncoderDelta(false) }},
	{"bigchunks", 0, func(uint8) minlz.EncodeOption { return minlz.EncoderBigChunks(true) }},
	{"smallchunks", 0, func(uint8) minlz.EncodeOption { return minlz.EncoderSmallChunks(true) }},
	{"lits", 0, func(uint8) minlz.EncodeOption { return minlz.EncoderLiteralsOnly(true) }},
}

const encOptsUsage = "Options of SIMD blocks that trade size for decode speed, comma-separated: noov=0-3, split=0-2, maxlen=0-3, ent=0-6, opcost=0-4, " +
	"near, shape, backref=0-3, minmatch=0-5, nodelta, bigchunks, smallchunks, lits. A key alone is step 1. Of bigchunks and smallchunks, the last applies. " +
	"Levels an option doesn't apply to ignore it. " +
	"'mz tune' finds those that suit an input"

// encSteps holds a step of each option of encOptKeys, 0 for off.
type encSteps [len(encOptKeys)]uint8

// encChunkKeys are the indexes in encOptKeys of bigchunks and smallchunks, which exclude each other.
var encChunkKeys = [2]int{encOptIndex("bigchunks"), encOptIndex("smallchunks")}

// encOptIndex returns the index of key in encOptKeys, or -1.
func encOptIndex(key string) int {
	return slices.IndexFunc(encOptKeys[:], func(o encOptKey) bool { return o.key == key })
}

// set sets option i to step n. A chunk size that is on turns the other off, as the library takes the last.
func (st *encSteps) set(i int, n uint8) {
	st[i] = n
	if j := slices.Index(encChunkKeys[:], i); j >= 0 && n > 0 {
		st[encChunkKeys[1-j]] = 0
	}
}

// parseEncOpts returns the steps of an -enc.opts value, such as "split=1,ent=2,shape".
func parseEncOpts(s string) (st encSteps, err error) {
	var seen uint32
	for kv := range strings.SplitSeq(s, ",") {
		if kv = strings.TrimSpace(kv); kv == "" {
			continue
		}
		k, v, hasV := strings.Cut(kv, "=")
		k, v = strings.TrimSpace(k), strings.TrimSpace(v)
		i := encOptIndex(k)
		if i < 0 {
			return st, fmt.Errorf("-enc.opts: unknown option %q", k)
		}
		if seen&(1<<i) != 0 {
			return st, fmt.Errorf("-enc.opts: %s given twice", k)
		}
		seen |= 1 << i
		n, top := uint64(1), max(1, uint64(encOptKeys[i].max))
		if hasV {
			if n, err = strconv.ParseUint(v, 10, 8); err != nil || n > top {
				return st, fmt.Errorf("-enc.opts: %s: must be 0 to %d", kv, top)
			}
		}
		st.set(i, uint8(n))
	}
	return st, nil
}

// opts returns the options of st.
func (st encSteps) opts() (o []minlz.EncodeOption) {
	for i, n := range st {
		if n > 0 {
			o = append(o, encOptKeys[i].opt(n))
		}
	}
	return o
}

// count returns how many options st sets, and the sum of their steps.
func (st encSteps) count() (n, sum int) {
	for _, s := range st {
		if s > 0 {
			n, sum = n+1, sum+int(s)
		}
	}
	return n, sum
}

// String returns st as -enc.opts takes it, or "(none)".
func (st encSteps) String() string {
	var s []string
	for i, n := range st {
		switch {
		case n == 0:
		case encOptKeys[i].max == 0:
			s = append(s, encOptKeys[i].key)
		default:
			s = append(s, fmt.Sprintf("%s=%d", encOptKeys[i].key, n))
		}
	}
	if len(s) == 0 {
		return "(none)"
	}
	return strings.Join(s, ",")
}

// tunePoint is an encoding of the sample: its level, options and block size, size, encode time and decode speed in MB/s
// per tier.
type tunePoint struct {
	level  int
	steps  encSteps
	bs     int
	size   int
	enc    time.Duration
	dec    []float64
	blocks [][]byte
	// sum hashes the blocks, which tells encodings apart without them.
	sum uint64
	// gain is the decode speed gain over vs, which it was timed against.
	vs   tuneKey
	gain float64
}

// tuneKey is what tells points of a level apart.
type tuneKey struct {
	steps encSteps
	bs    int
}

func (p tunePoint) key() tuneKey { return tuneKey{p.steps, p.bs} }

// tuner finds the options and block sizes that decode fastest for their size.
type tuner struct {
	data         []byte
	bsMax, bsMin int
	cuts         map[int][][]byte // data in blocks of each size
	cpus         int
	tiers        []string
	samples      int
	least        time.Duration
	minGain      float64
	maxSize      float64
	verbose      bool
	all          bool
	beam         int
	passes       int
	quiet        bool
	start        time.Time
	shown        int // the length of the status line on stderr
	names        map[int]string
	// tried holds the points climb encoded at its level, without their blocks, and their decode speed once timed.
	tried map[tuneKey]tunePoint
	// stopped is set by an interrupt, whose handler also prints, so out orders the lines on stderr.
	stopped atomic.Bool
	out     sync.Mutex
}

func mainTune(args []string) {
	var (
		fs      = flag.NewFlagSet("tune", flag.ExitOnError)
		level   = fs.String("level", "2", "Compression levels to tune: xfast, 1, 2, 3 or ultra as the options of 'mz c', comma-separated")
		bs      = fs.String("bs", "8M", "The largest block size, as with 'mz c'")
		bsMin   = fs.String("bs.min", "1M", "The smallest block size to try: halves of -bs down to this. Smaller blocks are larger and may decode faster")
		sample  = fs.String("sample", "128M", "Tune on the first this many bytes of the input. 0 takes all of it")
		tiers   = fs.String("tiers", "", "Decoders to time, comma-separated: avx512, avx2. By default the one this CPU uses. With both, steps go by the geometric mean of their speeds")
		minGain = fs.Float64("min", 2, "The least decode speed gain in percent a step must give")
		maxSize = fs.Float64("max", 50, "The largest size increase in percent, against the level without options, to try")
		least   = fs.Duration("time", 125*time.Millisecond, "The least time of a decode sample. Longer is more precise")
		passes  = fs.Int("passes", 2, "Times a try that qualifies, or nearly does, is timed, each keeping its best speed. 1 times it once")
		cpus    = fs.Int("cpu", runtime.GOMAXPROCS(0), "Maximum number of threads to encode with")
		verbose = fs.Bool("v", false, "Print every step tried")
		quiet   = fs.Bool("q", false, "Don't print progress")
		all     = fs.Bool("all", false, "Print every encoding that no other beats on both size and decode speed, not only the fastest within each size cost")
		beam    = fs.Int("beam", 2, "Combinations to climb from at a time. More can find options that only pay together, in as many times the time")
		help    = fs.Bool("help", false, "Display help")
	)
	fs.Usage = func() {
		w := fs.Output()
		_, _ = fmt.Fprintln(w, `Finds the options of SIMD blocks that make the input decode fastest for their size,
on this CPU, and the block size of streams: smaller blocks may decode faster.
For each of -level it starts without options, in blocks of -bs, and takes one
step at a time: an option step, or half the block size, the one that gains the
most decode speed for its size, while a step gains at least -min percent, and
then tells why it stopped. It also
drops options and halvings that stopped paying, and follows the -beam best steps
at a time, as 1a, 1b and so on: 2a (from 1b) continues 1b, and a step without
"from" continues the one of its letter. Of the encodings that no other beats on
both size and decode speed, it prints the fastest within a size cost of 0.25, 0.5,
1, 2, 4, 8, 16 and 32% and -max over the smallest, with their 'mz c' options.
These are timed again for the table, each against the level without options,
which +size and +decode are against (the smallest, with more levels); a row that
then decodes less than half of -min percent faster than the row before it is
dropped.
An interrupt (Ctrl-C) stops the search and prints the table of the steps taken so
far; a second one exits.

Decode speeds are timed on one thread; other CPUs may differ.
Wildcards are accepted. The input is read in the order given.

Options:`)
		fs.PrintDefaults()
		fmt.Fprintf(w, "\nUsage: %v tune [options] <input...>\n", os.Args[0])
	}
	fs.Parse(args)
	if *help {
		fs.Usage()
		os.Exit(0)
	}
	if fs.NArg() == 0 {
		fs.Usage()
		os.Exit(1)
	}
	levels, lnames, err := dictLevels(*level, false)
	exitErr(err)
	bsize, err := toSize(*bs)
	exitErr(err)
	// As mz c takes them: powers of two from 4K.
	if bsize < 4<<10 || bsize > minlz.MaxBlockSize || bsize&(bsize-1) != 0 {
		exitErr(fmt.Errorf("-bs: must be a power of two from 4K to %d", minlz.MaxBlockSize))
	}
	bsLow, err := toSize(*bsMin)
	exitErr(err)
	if bsLow < 4<<10 || bsLow > bsize || bsLow&(bsLow-1) != 0 {
		exitErr(fmt.Errorf("-bs.min out of range: must be a power of two from 4K to -bs"))
	}
	limit, err := toSize(*sample)
	exitErr(err)
	if *least <= 0 || *cpus < 1 || *beam < 1 || *minGain < 0 || *maxSize < 0 || *passes < 1 {
		exitErr(errors.New("-time, -cpu, -beam and -passes must be positive, -min and -max not negative"))
	}
	t := &tuner{cpus: *cpus, samples: 3, least: *least, minGain: *minGain / 100, maxSize: *maxSize / 100, verbose: *verbose, all: *all, beam: *beam, passes: *passes, quiet: *quiet, start: time.Now(), names: map[int]string{}}
	for i, l := range levels {
		t.names[l] = lnames[i]
	}
	for tier := range strings.SplitSeq(*tiers, ",") {
		switch tier = strings.TrimSpace(tier); {
		case tier == "" && *tiers == "":
			t.tiers = []string{""}
		case tier == "avx512" && cpu.AVX512, tier == "avx2" && cpu.AVX2:
			t.tiers = append(t.tiers, tier)
		default:
			exitErr(fmt.Errorf("-tiers: %q is not a decoder this CPU has", tier))
		}
	}

	var data []byte
	var names []string
	for _, f := range expandFiles(fs.Args()) {
		if limit > 0 && int64(len(data)) >= limit {
			break
		}
		r, _, _ := openFile(f, false)
		var lr io.Reader = r
		if limit > 0 {
			lr = io.LimitReader(r, limit-int64(len(data)))
		}
		b, err := io.ReadAll(lr)
		r.Close()
		exitErr(err)
		data, names = append(data, b...), append(names, f)
	}
	if len(data) == 0 {
		exitErr(errors.New("no input"))
	}
	t.data, t.bsMax, t.bsMin, t.cuts = data, int(bsize), int(bsLow), map[int][][]byte{}
	tierNames := strings.Join(t.tiers, ", ")
	if tierNames == "" {
		tierNames = "AVX-512"
		switch {
		case !cpu.AVX512 && cpu.AVX2:
			tierNames = "AVX2"
		case !cpu.AVX512 && cpu.NEON:
			tierNames = "NEON"
		case !cpu.AVX512:
			tierNames = "generic"
		}
	}
	fmt.Printf("Tuning on %s of %s, in blocks of %s down to %s. Decoders: %s.\n", humanSize(int64(len(data))), strings.Join(names, ", "),
		bsString(t.bsMax), bsString(t.bsMin), tierNames)
	t.say("Keep the machine otherwise idle until tuning is done: other work skews the timings.\n")
	rows, base := t.tune(levels)
	printTune(rows, base, t, fs.Args())
}

// expandFiles returns the files of args, with wildcards expanded.
func expandFiles(args []string) (files []string) {
	for _, p := range args {
		if p != "-" && !isHTTP(p) && strings.ContainsAny(p, "*?[") {
			matches, err := filepathx.Glob(p)
			exitErr(err)
			if len(matches) == 0 {
				exitErr(fmt.Errorf("no files matched %v", p))
			}
			files = append(files, matches...)
			continue
		}
		files = append(files, p)
	}
	return files
}

// tune climbs from each level without options and returns the points that no other beats on both size and decode speed,
// smallest first, and the smallest level without options that the table compares them with.
func (t *tuner) tune(levels []int) ([]tunePoint, tunePoint) {
	// The levels without options are timed together, so the climbs, which time each step against the last, compare.
	bases := make([]tunePoint, len(levels))
	sets := make([][][]byte, len(levels))
	for i, l := range levels {
		t.status("level %s: encoding without options", t.names[l])
		bases[i] = t.encode(l, encSteps{}, t.bsMax)
		sets[i] = bases[i].blocks
	}
	// Options don't change stored blocks, which users should know.
	for i, b := range bases {
		// A last block shorter than the others can be stored for its size alone.
		stored, full := 0, len(b.blocks)
		if len(t.data)%t.bsMax != 0 && full > 1 {
			full--
		}
		for _, blk := range b.blocks[:full] {
			if len(blk) > 1 && blk[0] == 0 && blk[1] == 0 {
				stored++
			}
		}
		t.say("")
		switch {
		case stored == full:
			fmt.Printf("Level %s: the input doesn't compress, so the options have no effect on it.\n", t.names[levels[i]])
		case stored > 0:
			fmt.Printf("Level %s: %d of %d blocks don't compress and are stored as they are: the options have no effect on them.\n",
				t.names[levels[i]], stored, full)
		}
	}
	t.status("timing without options")
	for i, d := range t.race(sets...) {
		bases[i].dec = d
	}
	// The first interrupt stops the climbs, so the table has the steps taken so far. A second one exits.
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt)
	go func() {
		<-stop
		signal.Stop(stop)
		t.stopped.Store(true)
		// Told at once: the climbs stop when the timing under way is done, which can take a second.
		t.say("Interrupted: the table follows with the steps taken so far. Interrupt again to exit.")
	}()
	// The table compares with the smallest level without options, which keeps its blocks for that.
	ref := 0
	for i, b := range bases {
		if b.size < bases[ref].size {
			ref = i
		}
	}
	var all []tunePoint
	for i := range bases {
		all = append(all, t.climb(bases[i])...)
		if i != ref {
			bases[i].blocks = nil
		}
	}
	return t.final(bases[ref], t.pick(t.frontier(all)))
}

// frontier returns the points of all that no other beats on both size and decode speed, smallest first. A point that is
// no smaller must decode more than half of t.minGain faster than the one before, so that options that time faster by
// noise don't take its place. Points of the same blocks are the same: the first has the fewest options and steps.
func (t *tuner) frontier(all []tunePoint) []tunePoint {
	// By size, then with fewer options, smaller steps and larger blocks: an option that changes nothing loses to the
	// point without it, and minmatch=3 that makes the blocks of lits to lits.
	slices.SortStableFunc(all, func(a, b tunePoint) int {
		an, as := a.steps.count()
		bn, bs := b.steps.count()
		return cmp.Or(a.size-b.size, an-bn, as-bs, b.bs-a.bs)
	})
	margin := t.minGain / 2
	if t.all {
		margin = 0
	}
	var front []tunePoint
	// Of the same blocks only the first counts, also when others came between.
	seen := map[uint64]bool{}
	for _, p := range all {
		if seen[p.sum] {
			continue
		}
		seen[p.sum] = true
		switch {
		case len(front) == 0:
			front = append(front, p)
		case geomean(p.dec) <= geomean(front[len(front)-1].dec)*(1+margin):
		case p.size == front[len(front)-1].size:
			front[len(front)-1] = p
		default:
			front = append(front, p)
		}
	}
	return front
}

// pick returns the points of front to print: all with t.all, else the first and the fastest within each size cost
// over it of 0.25, 0.5, 1, 2, 4, 8, 16 and 32%, and t.maxSize. front is sorted by size and by decode speed.
func (t *tuner) pick(front []tunePoint) []tunePoint {
	if t.all {
		return front
	}
	rows, last := []tunePoint{front[0]}, 0
	for _, c := range []float64{0.0025, 0.005, 0.01, 0.02, 0.04, 0.08, 0.16, 0.32, t.maxSize} {
		i := last
		for i+1 < len(front) && float64(front[i+1].size) <= float64(front[0].size)*(1+min(c, t.maxSize)) {
			i++
		}
		if i > last {
			rows, last = append(rows, front[i]), i
		}
	}
	return rows
}

// final encodes the rows again and times each against base, the encoding without options that the table compares them
// with, so their speeds don't depend on the chain of steps that found them. A row that then doesn't decode more than
// half of t.minGain faster than the row before it is dropped. It returns the rows, and base with its speed.
func (t *tuner) final(base tunePoint, rows []tunePoint) ([]tunePoint, tunePoint) {
	defer t.say("")
	best, ratio := make([]float64, len(t.tiers)), make([][]float64, len(rows))
	raced := false
	for i := range rows {
		t.status("timing the table: %d/%d, %s", i+1, len(rows), t.label(rows[i]))
		c := t.encodeTimed(rows[i].level, rows[i].steps, rows[i].bs)
		rows[i].enc = c.enc
		// A row that is base is as fast as it, not as a timing of the two says.
		if c.level == base.level && c.key() == base.key() {
			ratio[i] = slices.Repeat([]float64{1}, len(t.tiers))
			continue
		}
		d := t.race(base.blocks, c.blocks)
		raced = true
		for j := range d[0] {
			best[j] = max(best[j], d[0][j])
			ratio[i] = append(ratio[i], d[1][j]/d[0][j])
		}
	}
	if !raced {
		best = t.race(base.blocks)[0]
	}
	base.dec = best
	keep := rows[:0]
	for i, p := range rows {
		p.dec = slices.Clone(best)
		for j := range ratio[i] {
			p.dec[j] *= ratio[i][j]
		}
		margin := t.minGain / 2
		if t.all {
			margin = 0
		}
		if len(keep) == 0 || geomean(p.dec) > geomean(keep[len(keep)-1].dec)*(1+margin) {
			keep = append(keep, p)
		}
	}
	return keep, base
}

// tuneSlots makes climb try less often what gained little: an option one step on (slot 2i) or off (2i+1), and smaller
// (slot 2n) or larger blocks (2n+1), for n options. A slot misses if none of its tries in a round qualifies, unless it
// is a step on that gains at least half of -min, which may qualify at the next point. It then waits 1, then 2, then at
// most 4 rounds before it is tried again, so surprises are still found.
type tuneSlots struct {
	wait, miss []int
	// Of the round: the best decode gain of the tries of each slot, NaN without tries, and whether one qualified.
	best []float64
	hit  []bool
	// all tries every slot: a round that finds no step tries again with all before the climb ends.
	all bool
}

func newTuneSlots(n int) *tuneSlots {
	s := &tuneSlots{wait: make([]int, n), miss: make([]int, n), best: make([]float64, n), hit: make([]bool, n)}
	for k := range s.best {
		s.best[k] = math.NaN()
	}
	return s
}

// skip reports whether slot k waits this round.
func (s *tuneSlots) skip(k int) bool { return !s.all && s.wait[k] > 0 }

// waiting reports whether a slot waits this round.
func (s *tuneSlots) waiting() bool {
	return !s.all && slices.ContainsFunc(s.wait, func(w int) bool { return w > 0 })
}

// note records a try of slot k: its decode gain, and whether it qualified.
func (s *tuneSlots) note(k int, gain float64, hit bool) {
	if math.IsNaN(s.best[k]) || gain > s.best[k] {
		s.best[k] = gain
	}
	s.hit[k] = s.hit[k] || hit
}

// end applies the tries of the round, with minGain as -min.
func (s *tuneSlots) end(minGain float64) {
	for k := range s.wait {
		switch {
		case math.IsNaN(s.best[k]):
			s.wait[k] = max(s.wait[k]-1, 0)
		case s.hit[k] || k%2 == 0 && s.best[k] >= minGain/2:
			s.wait[k], s.miss[k] = 0, 0
		default:
			s.miss[k]++
			s.wait[k] = min(1<<(s.miss[k]-1), 4)
		}
		s.best[k], s.hit[k] = math.NaN(), false
	}
}

// climb returns the points it steps to from base, from up to t.beam combinations at a time. From each, it tries every
// option one step off and one step on, and half and twice the block size, timed against it. A step off or a larger
// block scores above all steps on if it makes the blocks smaller without slowing decoding by half of t.minGain:
// options set earlier can stop paying once others are set. A step on or a smaller block scores its decode gain per size
// cost, if it gains at least t.minGain. The best t.beam steps of all are the next combinations. No combination is
// visited twice, so options don't go on and off in turns.
// A step that changes the blocks but doesn't qualify may hide one that does: one decoder may gain nothing from a
// length of 128 but from 64. So an option then tries its later steps, and turning it off, and the block size its
// smaller halves and -bs, the first that qualifies counting as the step.
// What gained little is tried less often for a while (tuneSlots); a round that finds no step without it tries again
// with all, so the climb only ends when nothing qualifies. A try that qualifies, or nearly does, is timed again at once
// (t.passes in all), as the best of many tries is likely to have been timed lucky.
func (t *tuner) climb(base tunePoint) []tunePoint {
	type step struct {
		p     tunePoint
		score float64
		// The decode speed and size against beam[from], which it was timed against unless it changes nothing.
		gain, cost float64
		from       int
		down       bool
	}
	beam, path := []tunePoint{base}, []tunePoint{base}
	path[0].blocks = nil
	visited := map[tuneKey]bool{base.key(): true}
	// A combination reached again keeps the size and decode speed it was timed with, so it isn't encoded or timed again.
	t.tried = map[tuneKey]tunePoint{base.key(): path[0]}
	// The options that change nothing at base: the level ignores them. Elsewhere, other options can make an option
	// change nothing (as storing every stream does shaping), so it is checked again at each point.
	var ignored [len(encOptKeys)]bool
	slots, nb := newTuneSlots(2*len(encOptKeys)+2), 2*len(encOptKeys)
	over := func(c tunePoint) bool { return float64(c.size) > float64(base.size)*(1+t.maxSize) }
	// Why a round finds no step, which the climb tells when it ends: steps that qualified but not when timed again,
	// else the step on that gained most, and whether steps were left out by t.maxSize. dropped lasts until a step is
	// taken: a round tried again with all finds those in t.tried, and doesn't time them again.
	var dropped []string
	for round := 1; ; round++ {
		if t.stopped.Load() {
			return path
		}
		var most step
		overMax := false
		skipping := slots.waiting()
		if skipping && t.verbose {
			var names []string
			for k := range slots.wait {
				switch {
				case !slots.skip(k):
				case k >= nb:
					names = append(names, [2]string{"smaller blocks", "larger blocks"}[k-nb])
				default:
					names = append(names, encOptKeys[k/2].key+[2]string{" on", " off"}[k%2])
				}
			}
			t.say("level %s, step %d: tried less often: %s", t.names[base.level], round, strings.Join(names, ", "))
		}
		var steps []step
		// The slots to try, of each point of the beam: a slot's tries, as its look-ahead, count as one, so the total
		// holds. It can end below it, as the tries of a slot may all have been visited.
		n, m, slot := 0, 0, -1
		for _, cur := range beam {
			for i, k := range encOptKeys {
				if cur.steps[i] > 0 && !slots.skip(2*i+1) {
					m++
				}
				if !ignored[i] && cur.steps[i] < max(1, k.max) && !slots.skip(2*i) {
					m++
				}
			}
			if cur.bs < t.bsMax && !slots.skip(nb+1) {
				m++
			}
			if cur.bs/2 >= t.bsMin && !slots.skip(nb) {
				m++
			}
		}
		progress := func(p tunePoint, k int) {
			if k != slot {
				slot, n = k, n+1
			}
			t.status("level %s, step %d: %d/%d, %s", t.names[base.level], round, n, m, t.label(p))
		}
		// add keeps s, or the better score of a combination reached from two.
		add := func(s step) {
			i := slices.IndexFunc(steps, func(o step) bool { return o.p.key() == s.p.key() })
			switch {
			case i < 0:
				steps = append(steps, s)
			case s.score > steps[i].score:
				steps[i] = s
			default:
				return
			}
			// Only the best t.beam go on, which need their blocks.
			slices.SortStableFunc(steps, func(a, b step) int { return cmp.Compare(b.score, a.score) })
			for j := t.beam; j < len(steps); j++ {
				steps[j].p.blocks = nil
			}
		}
		for bi, cur := range beam {
			if t.stopped.Load() {
				return path
			}
			slot = -1
			// try times c against cur, unless it was timed before, and keeps it if it qualifies, which it reports to slot k
			// and returns. Odd slots are steps off.
			try := func(c tunePoint, k int) bool {
				down := k%2 == 1
				cost := float64(c.size)/float64(cur.size) - 1
				note, gain := "", 0.0
				if c.dec == nil {
					near := func(g float64) bool { return t.passes > 1 && t.qualifies(down, g+t.minGain/2, cost) }
					var first float64
					c, first, gain = t.timed(cur, c, near)
					if near(first) {
						note = fmt.Sprintf(" (first %+.1f%%, timed again)", 100*first)
						if t.qualifies(down, first, cost) && !t.qualifies(down, gain, cost) {
							dropped = append(dropped, fmt.Sprintf("%s decode %+.1f%%, timed again %+.1f%%", t.label(c), 100*first, 100*gain))
						}
					}
				} else {
					// Timed before: against cur, in a round tried again with all, the gain is the one timed then.
					// Against another point, it is of the speeds timed then.
					note, gain = " (timed before)", c.gain
					if c.vs != cur.key() {
						gain = geomean(c.dec)/geomean(cur.dec) - 1
					}
				}
				if t.verbose {
					t.say("level %s %-44s size %+6.2f%% decode %+6.1f%%%s", t.names[c.level], t.label(c), 100*cost, 100*gain, note)
				}
				ok := t.qualifies(down, gain, cost)
				if !down && (most.p.size == 0 || gain > most.gain) {
					most = step{p: c, gain: gain, cost: cost}
				}
				if ok {
					score := gain / max(cost, 1e-4)
					if down {
						score = 1e6 - cost
					}
					add(step{p: c, score: score, gain: gain, cost: cost, from: bi, down: down})
				}
				slots.note(k, gain, ok)
				return ok
			}
			// The block sizes: larger is a step off, twice then -bs; smaller a step on, halving down to -bs.min.
			for j, bs := range []int{cur.bs * 2, t.bsMax} {
				if bs <= cur.bs || bs > t.bsMax || j > 0 && bs == cur.bs*2 || visited[tuneKey{cur.steps, bs}] || slots.skip(nb+1) {
					continue
				}
				progress(tunePoint{steps: cur.steps, bs: bs}, nb+1)
				if try(t.point(cur.level, cur.steps, bs), nb+1) {
					break
				}
			}
			for bs := cur.bs / 2; bs >= t.bsMin && !slots.skip(nb); bs /= 2 {
				if visited[tuneKey{cur.steps, bs}] {
					continue
				}
				progress(tunePoint{steps: cur.steps, bs: bs}, nb)
				c := t.point(cur.level, cur.steps, bs)
				if c.sum == cur.sum {
					continue
				}
				if over(c) {
					overMax = true
					break
				}
				if try(c, nb) {
					break
				}
			}
			for i, k := range encOptKeys {
				if t.stopped.Load() {
					return path
				}
				// Steps off: one step, then off.
				var downs []uint8
				switch s := cur.steps[i]; {
				case slots.skip(2*i + 1):
				case s > 1:
					downs = []uint8{s - 1, 0}
				case s == 1:
					downs = []uint8{0}
				}
				for _, d := range downs {
					st := cur.steps
					if st[i] = d; visited[tuneKey{st, cur.bs}] {
						continue
					}
					progress(tunePoint{steps: st, bs: cur.bs}, 2*i+1)
					c := t.point(cur.level, st, cur.bs)
					if c.sum == cur.sum {
						// The option no longer changes anything: drop it.
						c.dec = cur.dec
						add(step{p: c, score: math.Inf(1), from: bi, down: true})
						slots.note(2*i+1, 0, true)
						break
					}
					if try(c, 2*i+1) {
						break
					}
				}
				if ignored[i] || cur.steps[i] >= max(1, k.max) || slots.skip(2*i) {
					continue
				}
				st := cur.steps
				st.set(i, st[i]+1)
				progress(tunePoint{steps: st, bs: cur.bs}, 2*i)
				c := t.next(cur, i, cur.steps[i])
				if c.size == 0 {
					ignored[i] = ignored[i] || cur.key() == base.key()
					continue
				}
				// Steps on: the next that changes the blocks, then the later ones while none qualifies.
				for c.size > 0 && !over(c) {
					if !visited[c.key()] && try(c, 2*i) {
						break
					}
					for prev := c.sum; ; {
						if c = t.next(cur, i, c.steps[i]); c.size == 0 || c.sum != prev {
							break
						}
					}
					if c.size > 0 {
						progress(c, 2*i)
					}
				}
				overMax = overMax || c.size > 0 && over(c)
			}
		}
		slots.end(t.minGain)
		if len(steps) == 0 {
			if !skipping {
				why := fmt.Sprintf("no step gains %g%% decode speed", 100*t.minGain)
				switch {
				case len(dropped) > 0:
					why = "the steps that qualified didn't when timed again: " + strings.Join(dropped, "; ")
				case most.p.size > 0:
					why += fmt.Sprintf(", the most was %s with %+.1f%% for %+.2f%% size", t.label(most.p), 100*most.gain, 100*most.cost)
				}
				if overMax {
					why += fmt.Sprintf("; steps past -max %g%% size weren't tried", 100*t.maxSize)
				}
				t.say("level %s, step %d: done: %s", t.names[base.level], round, why)
				return path
			}
			// What waited may hold a step: try again with all, which mostly were timed now.
			if t.verbose {
				t.say("level %s, step %d: no step; trying all", t.names[base.level], round)
			}
			slots.all = true
			round--
			continue
		}
		slots.all, dropped = false, nil
		slices.SortStableFunc(steps, func(a, b step) int { return cmp.Compare(b.score, a.score) })
		clear(beam)
		beam = beam[:0]
		for i, s := range steps[:min(len(steps), t.beam)] {
			visited[s.p.key()] = true
			// Letters name the combinations of a round in the order of the beam, which s.from indexes.
			name := strconv.Itoa(round)
			if t.beam > 1 {
				name += tunePath(i)
				if round > 1 && s.from != i {
					name += fmt.Sprintf(" (from %d%s)", round-1, tunePath(s.from))
				}
			}
			t.say("level %s, step %s: %s, size %+.2f%%, decode %+.1f%% (%+.2f%%, %+.1f%% this step)", t.names[s.p.level], name,
				t.label(s.p), 100*(float64(s.p.size)/float64(base.size)-1), 100*(geomean(s.p.dec)/geomean(base.dec)-1),
				100*s.cost, 100*s.gain)
			// The next round times against its blocks, which a point from t.tried doesn't have.
			if s.p.blocks == nil {
				s.p.blocks = t.encode(s.p.level, s.p.steps, s.p.bs).blocks
			}
			beam = append(beam, s.p)
			s.p.blocks = nil
			path = append(path, s.p)
		}
	}
}

// tunePath returns the letters of the i-th combination of a round: a to z, then aa.
func tunePath(i int) string {
	s := string(rune('a' + i%26))
	if i >= 26 {
		s = tunePath(i/26-1) + s
	}
	return s
}

// timed returns c with its decode speed timed against cur, which t.tried keeps, and its gain over cur in the first pass
// and in all. If again holds for the first gain, the two are timed in t.passes passes while both are encoded, each
// keeping its best speed: other work only slows a timing, and a lucky gain most often had cur slowed.
// The speed is the one timed, not cur's times the gain: steps are picked for their gains, and the luck in each would
// add up over the steps.
func (t *tuner) timed(cur, c tunePoint, again func(gain float64) bool) (tunePoint, float64, float64) {
	if c.blocks == nil {
		c.blocks = t.encode(c.level, c.steps, c.bs).blocks
	}
	sets := [2][][]byte{cur.blocks, c.blocks}
	d := t.race(sets[0], sets[1])
	first := geomean(d[1])/geomean(d[0]) - 1
	// An interrupt ends the passes, keeping those done.
	for p := 1; p < t.passes && again(first) && !t.stopped.Load(); p++ {
		// Every other pass times c first, so in two passes each is timed first as often.
		k := p % 2
		e := t.race(sets[k], sets[1-k])
		for i := range d {
			for j := range d[i] {
				d[i][j] = max(d[i][j], e[i^k][j])
			}
		}
	}
	c.dec, c.vs, c.gain = d[1], cur.key(), geomean(d[1])/geomean(d[0])-1
	q := c
	q.blocks = nil
	t.tried[c.key()] = q
	return c, first, c.gain
}

// qualifies reports whether a step off makes the blocks smaller without slowing decoding by half of t.minGain,
// or a step on gains at least t.minGain.
func (t *tuner) qualifies(down bool, gain, cost float64) bool {
	if down {
		return cost < 0 && gain > -t.minGain/2
	}
	return gain >= t.minGain
}

// next returns cur with option i one step past from, or further while that changes no block of cur. It has size 0
// if no step does.
func (t *tuner) next(cur tunePoint, i int, from uint8) tunePoint {
	st := cur.steps
	st[i] = from
	for st[i] < max(1, encOptKeys[i].max) {
		st.set(i, st[i]+1)
		if c := t.point(cur.level, st, cur.bs); c.sum != cur.sum {
			return c
		}
	}
	return tunePoint{}
}

// cut returns the sample in blocks of bs bytes.
func (t *tuner) cut(bs int) [][]byte {
	if t.cuts[bs] == nil {
		for b := t.data; len(b) > 0; b = b[min(len(b), bs):] {
			t.cuts[bs] = append(t.cuts[bs], b[:min(len(b), bs)])
		}
	}
	return t.cuts[bs]
}

// encode encodes the sample in blocks of bs at level with the options of st, on t.cpus threads. Its time is that of
// the threads together: with few blocks, the slowest would set the time of all, and their number the speed.
func (t *tuner) encode(level int, st encSteps, bs int) tunePoint {
	src := t.cut(bs)
	p := tunePoint{level: level, steps: st, bs: bs, blocks: make([][]byte, len(src))}
	opts := st.opts()
	var next, busy atomic.Int64
	var wg sync.WaitGroup
	for range min(t.cpus, len(src)) {
		wg.Go(func() {
			dst := make([]byte, minlz.MaxEncodedLen(len(src[0])))
			// Per thread, not per block: the timer steps 0.5 ms on Windows.
			t0 := time.Now()
			defer func() { busy.Add(int64(time.Since(t0))) }()
			for i := int(next.Add(1)) - 1; i < len(src); i = int(next.Add(1)) - 1 {
				b, err := minlz.EncodeOpt(dst, src[i], level, opts...)
				exitErr(err)
				p.blocks[i] = bytes.Clone(b)
			}
		})
	}
	wg.Wait()
	p.enc = time.Duration(busy.Load())
	h := xxh3.New()
	for _, b := range p.blocks {
		p.size += len(b)
		_, _ = h.Write(binary.AppendUvarint(nil, uint64(len(b))))
		_, _ = h.Write(b)
	}
	p.sum = h.Sum64()
	return p
}

// encodeTimed returns t.encode of the arguments. If that takes less than t.least, its time is that of encodes it then
// repeats for at least t.least, as a small input encodes in less than the timer tells apart. Those encode into a buffer
// per thread and keep nothing: to allocate for each, as t.encode does, would time the collections that causes.
func (t *tuner) encodeTimed(level int, st encSteps, bs int) tunePoint {
	start := time.Now()
	p := t.encode(level, st, bs)
	if time.Since(start) >= t.least {
		return p
	}
	src, opts := t.cut(bs), st.opts()
	dsts := make([][]byte, min(t.cpus, len(src)))
	for i := range dsts {
		dsts[i] = make([]byte, minlz.MaxEncodedLen(len(src[0])))
	}
	var busy atomic.Int64
	n := int64(0)
	for start = time.Now(); n == 0 || time.Since(start) < t.least; n++ {
		var next atomic.Int64
		var wg sync.WaitGroup
		for _, dst := range dsts {
			wg.Go(func() {
				t0 := time.Now()
				for i := int(next.Add(1)) - 1; i < len(src); i = int(next.Add(1)) - 1 {
					_, err := minlz.EncodeOpt(dst, src[i], level, opts...)
					exitErr(err)
				}
				busy.Add(int64(time.Since(t0)))
			})
		}
		wg.Wait()
	}
	p.enc = time.Duration(busy.Load() / n)
	return p
}

// point returns the encoding of t.encode, or the point climb kept of it, without blocks.
func (t *tuner) point(level int, st encSteps, bs int) tunePoint {
	if p, ok := t.tried[tuneKey{st, bs}]; ok {
		return p
	}
	p := t.encode(level, st, bs)
	q := p
	q.blocks = nil
	t.tried[p.key()] = q
	return p
}

// race returns the decode speed in MB/s of each set of blocks with each tier: the best of t.samples samples of at least
// t.least, the sets in turn, every other round in reverse order.
func (t *tuner) race(sets ...[][]byte) [][]float64 {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	avx512 := cpu.AVX512
	defer func() { cpu.AVX512 = avx512 }()
	dst := make([]byte, t.bsMax)
	pass := func(set [][]byte) {
		for _, b := range set {
			_, err := minlz.Decode(dst, b)
			exitErr(err)
		}
	}
	res := make([][]float64, len(sets))
	for _, tier := range t.tiers {
		if tier != "" {
			cpu.AVX512 = tier == "avx512"
			// Pooled decoders keep the Huffman tier they started with. Two collections empty the pools.
			runtime.GC()
			runtime.GC()
		}
		best := make([]float64, len(sets))
		for s := range t.samples {
			for i := range sets {
				k := i
				if s&1 == 1 {
					k = len(sets) - 1 - i
				}
				// Whole passes until the sample is long enough, so no sample reads as zero on a coarse timer,
				// or is cut short by a calibration that was interrupted.
				n, t0 := 0, time.Now()
				var d time.Duration
				for ; d < t.least; d = time.Since(t0) {
					pass(sets[k])
					n++
				}
				best[k] = max(best[k], float64(n)*float64(len(t.data))/d.Seconds()/1e6)
			}
		}
		for k, v := range best {
			res[k] = append(res[k], v)
		}
	}
	return res
}

// label returns the options of p, and its block size if smaller than t.bsMax.
func (t *tuner) label(p tunePoint) string {
	if p.bs < t.bsMax {
		return fmt.Sprintf("-bs %s %s", bsString(p.bs), p.steps)
	}
	return p.steps.String()
}

// bsString returns the block size bs as -bs takes it.
func bsString(bs int) string {
	switch {
	case bs%(1<<20) == 0:
		return fmt.Sprintf("%dM", bs>>20)
	case bs%(1<<10) == 0:
		return fmt.Sprintf("%dK", bs>>10)
	}
	return strconv.Itoa(bs)
}

// status replaces the status line on stderr: the time so far and the message.
func (t *tuner) status(format string, args ...any) {
	if t.quiet {
		return
	}
	s := fmt.Sprintf("[%v] "+format, append([]any{time.Since(t.start).Round(time.Second)}, args...)...)
	t.out.Lock()
	defer t.out.Unlock()
	fmt.Fprintf(os.Stderr, "\r%-*s", t.shown, s)
	t.shown = len(s)
}

// say clears the status line and prints a line on stderr, unless it is empty.
func (t *tuner) say(format string, args ...any) {
	if t.quiet {
		return
	}
	t.out.Lock()
	defer t.out.Unlock()
	fmt.Fprintf(os.Stderr, "\r%*s\r", t.shown, "")
	t.shown = 0
	if format != "" {
		fmt.Fprintf(os.Stderr, format+"\n", args...)
	}
}

func geomean(v []float64) float64 {
	s := 0.0
	for _, x := range v {
		s += math.Log(x)
	}
	return math.Exp(s / float64(len(v)))
}

// printTune prints the points, against base, and how to compress inputs with one of them.
func printTune(front []tunePoint, base tunePoint, t *tuner, inputs []string) {
	fmt.Printf("\n%-6s %8s %8s", "level", "size", "+size")
	for _, tier := range t.tiers {
		fmt.Printf(" %15s", strings.TrimSpace("decode "+tier))
	}
	fmt.Printf(" %8s %11s %4s  %s\n", "+decode", "encode", "-bs", "-enc.opts")
	for _, p := range front {
		fmt.Printf("%-6s %7.2f%% %+7.2f%%", t.names[p.level], 100*float64(p.size)/float64(len(t.data)), 100*(float64(p.size)/float64(base.size)-1))
		for _, d := range p.dec {
			fmt.Printf(" %10.0f MB/s", d)
		}
		enc := "     -     "
		if p.enc > 0 {
			enc = fmt.Sprintf("%6.0f MB/s", float64(len(t.data))/p.enc.Seconds()/1e6)
		}
		fmt.Printf(" %+7.1f%% %s %4s  %s\n", 100*(geomean(p.dec)/geomean(base.dec)-1), enc, bsString(p.bs), p.steps)
	}
	// The third row usually carries options, without costing much size.
	fmt.Printf("\nTo use a row, copy its last column into mz c, leaving -enc.opts out for (none), for example:\n$ %s\n", tuneCommand(front[min(2, len(front)-1)], inputs))
}

// tuneCommand returns the mz c command that compresses inputs as p does, as a shell takes it.
func tuneCommand(p tunePoint, inputs []string) string {
	// Not t.names, which has the level as given: it can be an alias that mz c doesn't take.
	cmd := []string{"mz", "c", "-" + map[int]string{minlz.LevelSuperFastSIMD: "xfast", minlz.LevelFastestSIMD: "1", minlz.LevelBalancedSIMD: "2",
		minlz.LevelSmallestSIMD: "3", minlz.LevelUltraSIMD: "ultra"}[p.level], "-bs=" + bsString(p.bs)}
	if p.steps != (encSteps{}) {
		cmd = append(cmd, "-enc.opts="+p.steps.String())
	}
	// Options end at the first input, unless it reads as one. tune opens "-" as a file, which mz c takes as stdin.
	for i, in := range inputs {
		switch {
		case in == "-":
			in = "./-"
		case i == 0 && strings.HasPrefix(in, "-"):
			cmd = append(cmd, "--")
		}
		cmd = append(cmd, shellArg(in))
	}
	return strings.Join(cmd, " ")
}

// shellArg returns s as a shell takes it literally: as it is if no shell treats its characters specially, else in
// single quotes, or in double quotes on Windows, whose shells don't take single quotes.
func shellArg(s string) string {
	plain := "-_./:+,@"
	if runtime.GOOS == "windows" {
		plain += `\`
	}
	if s != "" && !strings.ContainsFunc(s, func(r rune) bool {
		return !('a' <= r && r <= 'z' || 'A' <= r && r <= 'Z' || '0' <= r && r <= '9' || strings.ContainsRune(plain, r))
	}) {
		return s
	}
	if runtime.GOOS == "windows" {
		return `"` + s + `"`
	}
	return `'` + strings.ReplaceAll(s, `'`, `'\''`) + `'`
}
