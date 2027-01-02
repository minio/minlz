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
	"encoding/binary"
	"slices"
	"sync"

	"github.com/minio/minlz/internal/pivco"
	"github.com/zeebo/xxh3"
)

// The builder of dictionary tables (SPEC_DICT.md 1.3), which SIMD blocks select instead of coding their own (2.3).
//
// The SIMD encoder gives it the counts of each stream it can code, a chunk's stream or a literal block, through a
// dictSink. The clustering starts as the research tool's (tableopt.go in the research worktree): a unit, such a stream,
// takes a table only if that codes it smaller than storing it and than a new table of its own with the table's bytes.
// Tables are added greedily, each saving the most given the ones before, then refit on the units that take them (Lloyd).
// Then the tables are refit and pruned for what put does with them, which also decides code or class lengths (dtTables).

// dictTableEnt is the stream of a chunk, or a literal block, that put can code, and what put did with it.
type dictTableEnt struct {
	// layout is the stream, or simdDelta for a block of delta literals.
	layout int
	// mode is the mode put chose, and size what it stored: the data, and the bytes of a new table.
	mode, size int
	h          []uint64
	// The settings of the encoder that put chose with.
	fastCode, tableBits int
	litSave             uint
}

// add adds the stream with layout and counts h, which put of e stored in mode with size bytes, if s takes streams.
func (s *dictSink) add(e *simdEncoder, layout int, h []uint64, mode, size int) {
	if s.tables {
		s.streams = append(s.streams, dictTableEnt{layout: layout, mode: mode, size: size, h: slices.Clone(h),
			fastCode: e.fastCode, tableBits: e.tableBits(), litSave: e.litSave})
	}
}

const (
	// dtUnits is the default number of units of each stream that the builder keeps (dtSample).
	dtUnits = 4096
	// dtSeeds bounds the units whose own tables dtOptimize tries.
	dtSeeds = 512
	// dtRefits and dtLloydRounds bound the refits of dtOptimize and dtCluster.
	dtRefits      = 20
	dtLloydRounds = 10
	// dtWidenScale multiplies the counts that dtWiden widens, so the values it adds get the longest codes.
	dtWidenScale = 1024
)

// dtBuildCost is the bytes that the builder counts for each table that a block builds, which a dictionary table,
// built once per dictionary, saves the time of. On streams of 1 and 4 MiB blocks, 8 made the test blocks both smaller
// and quicker to decode than 0; 64 saved a few more table builds for a little size.
var dtBuildCost = 8

// dictTablesMax is the most dictionary tables of each stream (SPEC_DICT.md 1.3).
var dictTablesMax = [simdLits + 1]int{4, 4, 4, 4, 3}

// dictTablesOpts are the options of buildDictTables.
type dictTablesOpts struct {
	// level is the SIMD level the tables are built for.
	level int
	// max is the most tables of each stream, within the limits of the format. 0 means those limits.
	max int
	// units is the most units of each stream that the builder samples. 0 means dtUnits.
	units int
	// workers is the number of blocks encoded at once. 0 means 1.
	workers int
}

// dictTablesStats describes what buildDictTables did.
type dictTablesStats struct {
	// units is the number of units of each stream, sampled from the training blocks.
	units [simdLits + 1]int
	// tables is the number of tables of each stream that were kept.
	tables [simdLits + 1]int
	// test is the size of the test blocks without and with the tables,
	// and testStream that of the units of each stream.
	test       [2]int64
	testStream [2][simdLits + 1]int64
	// builds is the number of tables that the test blocks build of each stream without and with the tables,
	// and picked the number of their units that took a dictionary table.
	builds [2][simdLits + 1]int
	picked [simdLits + 1]int
}

// dtBlocks gives blocks to f, in order, some at a time. f must not keep them after it returns.
type dtBlocks func(f func(blocks [][]byte) error) error

// dtMem returns blocks as dtBlocks.
func dtMem(blocks [][]byte) dtBlocks {
	return func(f func([][]byte) error) error {
		if len(blocks) == 0 {
			return nil
		}
		return f(blocks)
	}
}

// buildDictTables returns the dictionary tables section of d, after its size (SPEC_DICT.md 1.3), for blocks like train and test
// at a SIMD level. The tables are made from train, and each stream keeps those that test blocks take, if they don't
// make test larger (see build), or all tables if test is nil. It returns nil if no table is kept. Tables d has are not used.
//
// For input that doesn't fit in memory, give train as blocks that it reads.
func buildDictTables(d *Dict, train, test dtBlocks, o dictTablesOpts) ([]byte, dictTablesStats, error) {
	switch o.level {
	case LevelSuperFastSIMD, LevelFastestSIMD, LevelBalancedSIMD, LevelSmallestSIMD, LevelUltraSIMD,
		LevelSuperFastSIMD | LevelSIMDDelta, LevelFastestSIMD | LevelSIMDDelta, LevelBalancedSIMD | LevelSIMDDelta:
	default:
		return nil, dictTablesStats{}, ErrInvalidLevel
	}
	base, err := d.withTables(nil)
	if err != nil {
		return nil, dictTablesStats{}, err
	}
	s := dtSample{max: o.units}
	if _, err := dtEncode(base, train, o, s.add); err != nil {
		return nil, dictTablesStats{}, err
	}
	return s.build(base, test, o)
}

// dtTestRun is what the test blocks give with some tables: their size, and of each stream the size of their units,
// the tables they build, and the units that take each dictionary table.
type dtTestRun struct {
	total  int64
	size   [simdLits + 1]int64
	builds [simdLits + 1]int
	picks  [simdLits + 1][4]int
}

// build returns the tables section for the units of s, which the training blocks gave with base, a dictionary without tables,
// as buildDictTables does. With test, it builds tables for at most 1, 2 and o.max tables per stream, and each stream keeps
// the set that leaves its units of the test blocks the fewest tables to build, of those that don't make them larger,
// then the one that makes them smallest, then the one with the fewest tables.
// Of that set, it keeps the tables that the units take.
func (s *dtSample) build(base *Dict, test dtBlocks, o dictTablesOpts) ([]byte, dictTablesStats, error) {
	var st dictTablesStats
	for k := range st.units {
		st.units[k] = len(s.stream[k].units)
	}
	most := 4
	if o.max > 0 {
		most = min(most, o.max)
	}
	sizes := []int{most}
	if test != nil {
		sizes = slices.Compact([]int{1, min(2, most), most})
	}
	// sets[i] has the tables of each stream when it may have sizes[i].
	sets := make([][simdLits + 1][]*dtTable, len(sizes))
	var wg sync.WaitGroup
	sem := make(chan struct{}, max(o.workers, 1))
	for i, n := range sizes {
		for k := range sets[i] {
			wg.Go(func() {
				sem <- struct{}{}
				sets[i][k] = dtTables(k, s.stream[k].units, min(n, dictTablesMax[k]))
				<-sem
			})
		}
	}
	wg.Wait()
	if test == nil {
		if dtCount(&sets[0]) == 0 {
			return nil, st, nil
		}
		return dtSection(&sets[0]), st, nil
	}
	run := func(d *Dict) (r dtTestRun, err error) {
		r.total, err = dtEncode(d, test, o, func(ents []dictTableEnt) {
			for _, e := range ents {
				k := min(e.layout, simdLits)
				r.size[k] += int64(e.size)
				if i := dtPicked(k, e.mode); i >= 0 {
					r.picks[k][i]++
				} else if e.mode >= simdCodeLens {
					r.builds[k]++
				}
			}
		})
		return r, err
	}
	none, err := run(base)
	if err != nil {
		return nil, st, err
	}
	st.test[0], st.testStream[0], st.builds[0] = none.total, none.size, none.builds
	var tabs [simdLits + 1][]*dtTable
	best := none
	for i := range sets {
		if dtCount(&sets[i]) == 0 {
			continue
		}
		dt, err := base.withTables(dtSection(&sets[i]))
		if err != nil {
			return nil, st, err
		}
		r, err := run(dt)
		if err != nil {
			return nil, st, err
		}
		for k, ts := range sets[i] {
			switch {
			case r.size[k] > none.size[k],
				r.builds[k] > best.builds[k],
				r.builds[k] == best.builds[k] && r.size[k] >= best.size[k]:
				continue
			}
			best.size[k], best.builds[k], tabs[k] = r.size[k], r.builds[k], nil
			for j, t := range ts {
				if r.picks[k][j] > 0 {
					tabs[k] = append(tabs[k], t)
				}
			}
		}
	}
	if dtCount(&tabs) == 0 {
		st.test[1], st.testStream[1], st.builds[1] = st.test[0], st.testStream[0], st.builds[0]
		return nil, st, nil
	}
	section := dtSection(&tabs)
	dt, err := base.withTables(section)
	if err != nil {
		return nil, st, err
	}
	r, err := run(dt)
	if err != nil {
		return nil, st, err
	}
	// A block that the tables make stored drops out of the sizes of the streams, but not of the total.
	if r.total > none.total {
		st.test[1], st.testStream[1], st.builds[1] = st.test[0], st.testStream[0], st.builds[0]
		return nil, st, nil
	}
	st.test[1], st.testStream[1], st.builds[1] = r.total, r.size, r.builds
	for k, ts := range tabs {
		st.tables[k] = len(ts)
		for _, n := range r.picks[k] {
			st.picked[k] += n
		}
	}
	return section, st, nil
}

// dtCount returns the number of tables of tabs.
func dtCount(tabs *[simdLits + 1][]*dtTable) int {
	n := 0
	for _, ts := range tabs {
		n += len(ts)
	}
	return n
}

// dtPicked returns the dictionary table of stream k that the entry mode selects, or -1 (SPEC_DICT.md 2.3).
func dtPicked(k, mode int) int {
	i := mode - 4
	if k == simdLits {
		i--
	}
	if mode < 4 || i < 0 {
		return -1
	}
	return i
}

// dtEncode encodes blocks with d at o.level, o.workers at a time, and gives f the streams that the encoder could code
// in each block that is a block of type 2 or 4, in block order. It returns the size of the encoded blocks.
func dtEncode(d *Dict, blocks dtBlocks, o dictTablesOpts, f func(ents []dictTableEnt)) (int64, error) {
	type result struct {
		sink dictSink
		size int
		err  error
	}
	// A destination for each worker that has blocks, and a result for 4 blocks of each.
	var res []result
	var dsts [][]byte
	var total int64
	err := blocks(func(blocks [][]byte) error {
		for len(blocks) > 0 {
			if k := min(max(o.workers, 1), len(blocks)); len(dsts) < k {
				dsts = append(dsts, make([][]byte, k-len(dsts))...)
				res = append(res, make([]result, 4*k-len(res))...)
			}
			batch := blocks[:min(len(blocks), len(res))]
			blocks = blocks[len(batch):]
			var wg sync.WaitGroup
			workers := len(dsts)
			for w := range workers {
				wg.Go(func() {
					for i := w; i < len(batch); i += workers {
						r := &res[i]
						r.sink.reset()
						r.sink.tables = true
						b, err := d.encodeSIMDSink(dsts[w], batch[i], o.level, &r.sink, encodeOpts{})
						if r.err = err; err != nil {
							continue
						}
						dsts[w], r.size = b[:0], len(b)
						// A stored block was not coded, whatever the encoder tried.
						if v, n := binary.Uvarint(b[1:]); n <= 0 || v>>24 != simdDictBlockType && v>>24 != simdPhraseBlockType {
							r.sink.reset()
						}
					}
				})
			}
			wg.Wait()
			for i := range batch {
				r := &res[i]
				if r.err != nil {
					return r.err
				}
				total += int64(r.size)
				f(r.sink.streams)
			}
		}
		return nil
	})
	return total, err
}

// dtOwn is what a new table of a unit's own costs.
type dtOwn struct{ est, size int }

// dtUnit is a unit of the builder: the stream of a chunk, or a literal block, that the encoder can code.
type dtUnit struct {
	// vals are the values that the unit has, ascending, and cnts their counts.
	vals []uint8
	cnts []uint32
	// n is the number of values.
	n int
	// What put needs to choose for the unit: its code must take fewer bytes than limit, blockBits estimates the overhead
	// of a pivco block, and with fast, a table that beats storing stops new tables. own holds the new tables it tries,
	// code and class lengths: the bits of their codes and of their bytes, as put estimates them (-1: not tried),
	// and their sizes with their bytes.
	limit, blockBits int
	fast             bool
	own              [2]dtOwn
}

// newDTUnit returns the unit of e, of stream k.
func newDTUnit(k int, e *dictTableEnt) *dtUnit {
	u := &dtUnit{}
	var h [256]uint64
	for v, c := range e.h {
		if c != 0 {
			u.vals, u.cnts = append(u.vals, uint8(v)), append(u.cnts, uint32(c))
			h[v], u.n = c, u.n+int(c)
		}
	}
	u.limit, u.blockBits, u.fast = u.n, simdBlockBits, e.fastCode != 0
	if k == simdLits && e.litSave > 0 {
		u.limit -= u.n >> e.litSave
	}
	if u.fast {
		u.blockBits = simdFastBlockBits
	}
	// The tokens of a block with entries have the own tables of 200 values (SPEC_DICT.md 2.4), as put gave them.
	var t simdTable
	for i := range u.own {
		o := &u.own[i]
		o.est, o.size = -1, -1
		if i == 0 {
			t.setCode(&h, len(e.h))
		} else {
			t.setClass(e.layout, &h, len(e.h))
		}
		if t.t.SetLengths(&t.lens) != nil {
			continue
		}
		o.size = dtHdr(k) + t.t.BlockSize(h[:]) + t.n
		if i == 0 && u.n >= e.fastCode || i == 1 && (e.fastCode == 0 || u.n < e.fastCode) {
			bits, _ := t.cost(&h, len(h))
			o.est = bits + e.tableBits + 8*t.n
		}
	}
	return u
}

// hist returns the counts of u.
func (u *dtUnit) hist() *[256]uint64 {
	var h [256]uint64
	for i, v := range u.vals {
		h[v] = uint64(u.cnts[i])
	}
	return &h
}

// dtHdr is the size of the number of values that a pivco block of stream k stores before it (SPEC_SIMD.md 2.2).
func dtHdr(k int) int {
	if k == simdTok || k == simdLits {
		return 2
	}
	return 0
}

// dtTable is a dictionary table of the builder.
type dtTable struct {
	mode int // simdCodeLens, simdClassLens or simdDeltaLens
	lens [256]uint8
	// b holds the class lengths of modes simdClassLens and simdDeltaLens, as the tables section stores them.
	b []byte
	t pivco.Table
}

// dtCode returns the table of the code lengths of the counts h, or nil if h has none.
func dtCode(h *[256]uint64) *dtTable {
	t := &dtTable{mode: simdCodeLens}
	if !pivco.BuildLengths(h[:], &t.lens) || t.t.SetLengths(&t.lens) != nil {
		return nil
	}
	return t
}

// est returns the bits of the codes of u with t, or -1 if t has no code for one of its values.
func (u *dtUnit) est(t *dtTable) int {
	bits := 0
	for i, v := range u.vals {
		l := int(t.lens[v])
		if l == 0 {
			return -1
		}
		bits += l * int(u.cnts[i])
	}
	return bits
}

// coded returns the size of u coded with t, which has a code for each of its values:
// the pivco block and the number of values that tokens and literals store before it.
func (u *dtUnit) coded(k int, t *dtTable, sc *[256]uint64) int {
	for i, v := range u.vals {
		sc[v] = uint64(u.cnts[i])
	}
	s := t.t.BlockSize(sc[:])
	for _, v := range u.vals {
		sc[v] = 0
	}
	return dtHdr(k) + s
}

// cost returns the size of u coded with t, if it is below limit, or else -1.
// A pivco block holds at least the bits of its codes, so most tables that can't beat limit are rejected without sizing the block.
func (u *dtUnit) cost(k int, t *dtTable, limit int, sc *[256]uint64) int {
	bits := u.est(t)
	if bits < 0 || dtHdr(k)+bits>>3 >= limit {
		return -1
	}
	if s := u.coded(k, t, sc); s < limit {
		return s
	}
	return -1
}

// What put takes for a unit: storing it, a new table of code lengths or of class lengths, or a dictionary table.
const (
	dtStored   = -1
	dtOwnCode  = 0
	dtOwnClass = 1
	dtDict     = 2
)

// pick returns what put takes for u when est is the estimate of the best dictionary table, or -1 if none codes u.
func (u *dtUnit) pick(est int) int {
	p, bits := dtStored, 8*u.limit
	if est >= 0 && est+u.blockBits < bits {
		p, bits = dtDict, est+u.blockBits
	}
	if !u.fast || p == dtStored {
		for i, o := range u.own {
			if o.est >= 0 && o.est+u.blockBits < bits {
				p, bits = i, o.est+u.blockBits
			}
		}
	}
	return p
}

// size returns the size of u when put takes p, with dict the size of u coded with the dictionary table.
// put stores a unit that doesn't code smaller than its limit.
func (u *dtUnit) size(p, dict int) int {
	s := u.n
	switch p {
	case dtOwnCode, dtOwnClass:
		s = u.own[p].size
	case dtDict:
		s = dict
	}
	if s >= u.limit {
		return u.n
	}
	return s
}

// price returns what u costs when put takes p: its size, and dtBuildCost if that builds a table.
func (u *dtUnit) price(p, dict int) int {
	s := u.size(p, dict)
	if (p == dtOwnCode || p == dtOwnClass) && s < u.n {
		s += dtBuildCost
	}
	return s
}

// start returns what u costs without dictionary tables: the least of storing it and coding it with a new table of its own,
// code or class lengths, with the table's bytes and dtBuildCost, or with real, what put makes it.
func (u *dtUnit) start(real bool) int {
	if !real {
		c := u.n
		for _, o := range u.own {
			if o.size >= 0 {
				c = min(c, o.size+dtBuildCost)
			}
		}
		return c
	}
	return u.price(u.pick(-1), 0)
}

// with returns what u costs if the encoder also has table t, given what it costs with the tables before t, cost,
// and the estimate of the best of those, est (-1: none). It returns u's cost, the estimate of the best table,
// and whether u takes t. Without real, u takes t if that makes it smaller, and est is not used.
func (u *dtUnit) with(k int, t *dtTable, cost, est int, real bool, sc *[256]uint64) (int, int, bool) {
	if !real {
		if s := u.cost(k, t, cost, sc); s >= 0 {
			return s, est, true
		}
		return cost, est, false
	}
	// put takes the first of the dictionary tables with the least estimate.
	e := u.est(t)
	if e < 0 || est >= 0 && e >= est {
		return cost, est, false
	}
	if p := u.pick(e); p != dtDict {
		return u.price(p, 0), e, false
	}
	return u.price(dtDict, u.coded(k, t, sc)), e, true
}

// dtSum returns the counts of the units us that sel selects, or of all of them if sel is nil.
func dtSum(us []*dtUnit, sel []bool) *[256]uint64 {
	var h [256]uint64
	for i, u := range us {
		if sel == nil || sel[i] {
			for j, v := range u.vals {
				h[v] += uint64(u.cnts[j])
			}
		}
	}
	return &h
}

// dtUsed returns the values that the units us have.
func dtUsed(us []*dtUnit) *[256]bool {
	var used [256]bool
	for _, u := range us {
		for _, v := range u.vals {
			used[v] = true
		}
	}
	return &used
}

// dtWiden returns h with a small count for every value that used has, so its table fits h,
// and also codes the values of the other units.
func dtWiden(h *[256]uint64, used *[256]bool) *[256]uint64 {
	w := *h
	for v := range w {
		w[v] *= dtWidenScale
		if w[v] == 0 && used[v] {
			w[v] = 1
		}
	}
	return &w
}

// dtSave returns the bytes that t saves on the units us over what the tables before it make them cost, cost,
// where est has the estimates of their best tables, and which units take t.
func dtSave(k int, t *dtTable, us []*dtUnit, cost, est []int, real bool, sc *[256]uint64) (int, []bool) {
	save, take := 0, make([]bool, len(us))
	for i, u := range us {
		c, _, takes := u.with(k, t, cost[i], est[i], real, sc)
		save += cost[i] - c
		take[i] = takes
	}
	return save, take
}

// dtOptimize returns the table of stream k that saves the most on the units us, which cost cost without it,
// with what it saves and the units that take it. est has the estimates of their best tables.
// The candidates are the table of all units, the table of each unit, at most dtSeeds spread over them,
// then refits on the units that take the best one, also widened, while one saves more.
func dtOptimize(k int, us []*dtUnit, cost, est []int, real bool, used *[256]bool, sc *[256]uint64) (*dtTable, int, []bool) {
	var best *dtTable
	bestSave := 0
	var bestTake []bool
	try := func(t *dtTable) bool {
		if t == nil {
			return false
		}
		if s, take := dtSave(k, t, us, cost, est, real, sc); s > bestSave {
			best, bestSave, bestTake = t, s, take
			return true
		}
		return false
	}
	try(dtCode(dtSum(us, nil)))
	seeds := min(len(us), dtSeeds)
	for i := range seeds {
		try(dtCode(us[i*len(us)/seeds].hist()))
	}
	for range dtRefits {
		if bestTake == nil {
			break
		}
		h := dtSum(us, bestTake)
		a, b := try(dtCode(h)), try(dtCode(dtWiden(h, used)))
		if !a && !b {
			break
		}
	}
	return best, bestSave, bestTake
}

// dtCosts returns what each unit of stream k costs with tables, the estimate of its best table, the table it takes
// (-1: none), and the total.
func dtCosts(k int, us []*dtUnit, tables []*dtTable, real bool, sc *[256]uint64) (cost, est, pick []int, total int) {
	cost, est, pick = make([]int, len(us)), make([]int, len(us)), make([]int, len(us))
	for i, u := range us {
		cost[i], est[i], pick[i] = u.start(real), -1, -1
	}
	for j, t := range tables {
		for i, u := range us {
			var takes bool
			if cost[i], est[i], takes = u.with(k, t, cost[i], est[i], real, sc); takes {
				pick[i] = j
			}
		}
	}
	for _, c := range cost {
		total += c
	}
	return cost, est, pick, total
}

// dtTables returns up to n tables for the units us of stream k. It clusters twice, with the units costing the least of
// their exact sizes, as the research tool did, and costing what put makes them, refines both with what put makes them,
// and returns the one that makes the units and the tables smaller. The first fits tables tighter to the units that take
// them, which also serves put best on most data. In the second, units take tables that put prefers for their estimates
// and for its time, so tables also fit those.
func dtTables(k int, us []*dtUnit, n int) []*dtTable {
	used := dtUsed(us)
	sc := new([256]uint64)
	var best []*dtTable
	bestTotal := 0
	for i, real := range []bool{false, true} {
		ts := dtRefine(k, us, dtCluster(k, us, n, used, real, sc), used, sc)
		if t := dtTotal(k, us, ts, sc); i == 0 || t < bestTotal {
			best, bestTotal = ts, t
		}
	}
	return best
}

// dtCluster returns up to n tables for the units us of stream k, whose values are used.
// Each table saves the most over the units' costs given the tables before it, then dtLloyd refits them.
// With real, units cost what put makes them, else the least of their exact sizes.
func dtCluster(k int, us []*dtUnit, n int, used *[256]bool, real bool, sc *[256]uint64) []*dtTable {
	if len(us) == 0 || n <= 0 {
		return nil
	}
	var tables []*dtTable
	for range n {
		cost, est, _, _ := dtCosts(k, us, tables, real, sc)
		t, save, _ := dtOptimize(k, us, cost, est, real, used, sc)
		if t == nil || save <= 0 {
			break
		}
		tables = append(tables, t)
	}
	return dtLloyd(k, us, tables, used, real, sc)
}

// dtRefine fits the tables of stream k to what put does with them with dtLloyd,
// then drops tables, the last first, while that doesn't make the units and the tables larger.
func dtRefine(k int, us []*dtUnit, tables []*dtTable, used *[256]bool, sc *[256]uint64) []*dtTable {
	tables = dtLloyd(k, us, tables, used, true, sc)
	total := dtTotal(k, us, tables, sc)
	for j := range slices.Backward(tables) {
		rest := slices.Delete(slices.Clone(tables), j, j+1)
		if t := dtTotal(k, us, rest, sc); t <= total {
			tables, total = rest, t
		}
	}
	return tables
}

// dtTotal returns the size of the units us of stream k, as put codes them with tables, and of the tables.
func dtTotal(k int, us []*dtUnit, tables []*dtTable, sc *[256]uint64) int {
	_, _, _, total := dtCosts(k, us, tables, true, sc)
	for _, t := range tables {
		total += t.bytes(k)
	}
	return total
}

// bytes returns the size of t, a table of stream k, in the tables section.
func (t *dtTable) bytes(k int) int {
	switch {
	case t.mode != simdCodeLens:
		return 1 + len(t.b)
	case k == simdTok:
		return 1 + 100
	}
	return 1 + simdCodeBytes[k]
}

// dtClass returns the table of the class lengths of layout for the counts h of stream k, which must not be empty.
// Token tables have the layout of blocks of type 4 (SPEC_DICT.md 2.4): the entry groups have codes for the entries of h,
// and the flag code of entries has codes for flags 0 and 2.
func dtClass(k, layout int, h *[256]uint64) *dtTable {
	var s simdTable
	syms := 2 * simdCodeBytes[k]
	if k == simdTok {
		syms = simdEntToks
	}
	s.setClass(layout, h, syms)
	t := &dtTable{mode: s.mode, lens: s.lens, b: slices.Clone(s.b[:s.n])}
	if t.t.SetLengths(&t.lens) != nil {
		panic("invalid class lengths")
	}
	return t
}

// dtLloyd has the units take their best table, and refits each table on its units, plain or widened, while that
// lowers the total. With real, the units cost what put makes them, the tables count too, and refits also try
// class lengths, of the delta layout too for the literals.
func dtLloyd(k int, us []*dtUnit, tables []*dtTable, used *[256]bool, real bool, sc *[256]uint64) []*dtTable {
	costs := func() ([]int, int) {
		if !real {
			_, _, pick, total := dtCosts(k, us, tables, false, sc)
			return pick, total
		}
		_, _, pick, _ := dtCosts(k, us, tables, true, sc)
		return pick, dtTotal(k, us, tables, sc)
	}
	pick, total := costs()
	for range dtLloydRounds {
		improved := false
		for j := range tables {
			sel := make([]bool, len(us))
			found := false
			for i, p := range pick {
				sel[i] = p == j
				found = found || sel[i]
			}
			if !found {
				continue
			}
			h := dtSum(us, sel)
			cands := []*dtTable{dtCode(h), dtCode(dtWiden(h, used))}
			if real {
				cands = append(cands, dtClass(k, k, h))
				if k == simdLits {
					cands = append(cands, dtClass(k, simdDelta, h))
				}
			}
			for _, cand := range cands {
				if cand == nil {
					continue
				}
				old := tables[j]
				tables[j] = cand
				if p, t := costs(); t < total {
					pick, total, improved = p, t, true
				} else {
					tables[j] = old
				}
			}
		}
		if !improved {
			break
		}
	}
	return tables
}

// dtSample keeps an evenly spread sample of the units of each stream, at most max, or dtUnits if max is 0:
// every stride-th unit, where the stride doubles, keeping every other unit, when more are kept.
type dtSample struct {
	max    int
	stream [simdLits + 1]struct {
		units        []*dtUnit
		seen, stride int
	}
}

// add adds the units of a block, in block order.
func (s *dtSample) add(ents []dictTableEnt) {
	for i := range ents {
		e := &ents[i]
		k := min(e.layout, simdLits)
		ss := &s.stream[k]
		ss.stride = max(ss.stride, 1)
		if ss.seen%ss.stride == 0 {
			ss.units = append(ss.units, newDTUnit(k, e))
			if len(ss.units) > s.max && s.max > 0 || len(ss.units) > dtUnits && s.max <= 0 {
				// The units kept were seen at multiples of the stride, so these are at multiples of twice it.
				n := (len(ss.units) + 1) / 2
				for j := range n {
					ss.units[j] = ss.units[2*j]
				}
				clear(ss.units[n:])
				ss.units, ss.stride = ss.units[:n], 2*ss.stride
			}
		}
		ss.seen++
	}
}

// dtSection returns the tables section after its size (SPEC_DICT.md 1.3).
// Token tables have the range of blocks of type 4 (2.4).
func dtSection(tabs *[simdLits + 1][]*dtTable) []byte {
	b := make([]byte, len(tabs))
	for k, ts := range tabs {
		b[k] = byte(len(ts))
	}
	for k, ts := range tabs {
		for _, t := range ts {
			b = append(b, byte(t.mode))
			if t.mode != simdCodeLens {
				b = append(b, t.b...)
				continue
			}
			l := t.lens[:2*simdCodeBytes[k]]
			if k == simdTok {
				l = t.lens[:200]
			}
			var n simdTable
			n.setNibbles(l)
			b = append(b, n.b[:n.n]...)
		}
	}
	return b
}

// withTables returns d with the tables section b, after its size (SPEC_DICT.md 1.3), in place of the tables it has,
// or without tables if b is nil, and without a comment.
func (d *Dict) withTables(b []byte) (*Dict, error) {
	flags, rest := d.bare[dictIDSize], d.bare[dictIDSize+1:]
	out := make([]byte, dictIDSize+1, len(d.bare)+binary.MaxVarintLen64+len(b))
	// d was parsed, so its varints are valid.
	if flags&dictFlagRepeat != 0 {
		_, n := binary.Uvarint(rest)
		out, rest = append(out, rest[:n]...), rest[n:]
	}
	if flags&dictFlagTables != 0 {
		v, n := binary.Uvarint(rest)
		rest = rest[n+int(v):]
	}
	flags &^= dictFlagTables
	if b != nil {
		flags |= dictFlagTables
		out = append(binary.AppendUvarint(out, uint64(len(b))), b...)
	}
	out[dictIDSize] = flags
	out = append(out, rest...)
	binary.LittleEndian.PutUint64(out, xxh3.Hash(out[dictIDSize:]))
	return parseDict(out)
}
