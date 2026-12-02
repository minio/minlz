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
// dictTableSink. The clustering is the research tool's (tableopt.go in the research worktree): a unit, such a stream,
// takes a table only if that codes it smaller than storing it and than a new table of its own with the table's bytes.
// Tables are added greedily, each saving the most given the ones before, then refit on the units that take them (Lloyd).

// dictTableSink collects the streams that put can code, for the table builder.
type dictTableSink struct {
	ents []dictTableEnt
}

// dictTableEnt is the stream of a chunk, or a literal block, that put can code, and what put did with it.
type dictTableEnt struct {
	// layout is the stream, or simdDelta for a block of delta literals.
	layout int
	// mode is the mode put chose, and size what it stored: the data, and the bytes of a new table.
	mode, size int
	h          []uint64
}

func (s *dictTableSink) add(layout int, h []uint64, mode, size int) {
	s.ents = append(s.ents, dictTableEnt{layout: layout, mode: mode, size: size, h: slices.Clone(h)})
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
	// held is the size of the held-out blocks without and with the tables,
	// and heldStream that of the units of each stream.
	held       [2]int64
	heldStream [2][simdLits + 1]int64
	// picked is the number of held-out units that took a dictionary table.
	picked [simdLits + 1]int
}

// buildDictTables returns the dictionary tables section of d, after its size (SPEC_DICT.md 1.3), for blocks like train and test
// at a SIMD level: the tables are made from train, and those of a stream are kept only if they make test smaller.
// It returns nil if no table is kept. Tables d has are not used.
func buildDictTables(d *Dict, train, test [][]byte, o dictTablesOpts) ([]byte, dictTablesStats, error) {
	var st dictTablesStats
	switch o.level {
	case LevelSuperFastSIMD, LevelFastestSIMD, LevelBalancedSIMD, LevelSmallestSIMD,
		LevelSuperFastSIMD | LevelSIMDDelta, LevelFastestSIMD | LevelSIMDDelta, LevelBalancedSIMD | LevelSIMDDelta:
	default:
		// LevelUltraSIMD can parse a block twice, which the sink doesn't tell apart.
		return nil, st, ErrInvalidLevel
	}
	base, err := d.withTables(nil)
	if err != nil {
		return nil, st, err
	}
	s := dtSample{max: o.units}
	if s.max <= 0 {
		s.max = dtUnits
	}
	if _, err := dtEncode(base, train, o, s.add); err != nil {
		return nil, st, err
	}
	var tabs [simdLits + 1][]*dtTable
	var wg sync.WaitGroup
	for k := range tabs {
		st.units[k] = len(s.stream[k].units)
		n := dictTablesMax[k]
		if o.max > 0 {
			n = min(n, o.max)
		}
		wg.Go(func() {
			us := s.stream[k].units
			tabs[k] = dtCluster(k, us, n, dtUsed(us))
		})
	}
	wg.Wait()
	if slices.IndexFunc(tabs[:], func(ts []*dtTable) bool { return len(ts) > 0 }) < 0 {
		return nil, st, nil
	}

	// Keep the tables of a stream only if they make its held-out units smaller, and only the tables they take.
	held := func(d *Dict, picks *[simdLits + 1][4]int) (total int64, stream [simdLits + 1]int64, err error) {
		total, err = dtEncode(d, test, o, func(ents []dictTableEnt) {
			for _, e := range ents {
				k := min(e.layout, simdLits)
				stream[k] += int64(e.size)
				if i := dtPicked(k, e.mode); picks != nil && i >= 0 {
					picks[k][i]++
				}
			}
		})
		return total, stream, err
	}
	if st.held[0], st.heldStream[0], err = held(base, nil); err != nil {
		return nil, st, err
	}
	var picks [simdLits + 1][4]int
	dt, err := base.withTables(dtSection(&tabs))
	if err != nil {
		return nil, st, err
	}
	_, with, err := held(dt, &picks)
	if err != nil {
		return nil, st, err
	}
	count := 0
	for k := range tabs {
		if with[k] >= st.heldStream[0][k] {
			tabs[k] = nil
		}
		kept := tabs[k][:0]
		for i, t := range tabs[k] {
			if picks[k][i] > 0 {
				kept = append(kept, t)
			}
		}
		tabs[k], count = kept, count+len(kept)
	}
	if count == 0 {
		st.held[1], st.heldStream[1] = st.held[0], st.heldStream[0]
		return nil, st, nil
	}
	section := dtSection(&tabs)
	if dt, err = base.withTables(section); err != nil {
		return nil, st, err
	}
	clear(picks[:])
	if st.held[1], st.heldStream[1], err = held(dt, &picks); err != nil {
		return nil, st, err
	}
	for k, ts := range tabs {
		st.tables[k] = len(ts)
		for _, n := range picks[k] {
			st.picked[k] += n
		}
	}
	return section, st, nil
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
// in each block that is a block of type 2, in block order. It returns the size of the encoded blocks.
func dtEncode(d *Dict, blocks [][]byte, o dictTablesOpts, f func(ents []dictTableEnt)) (int64, error) {
	workers := max(o.workers, 1)
	type result struct {
		sink dictTableSink
		size int
		err  error
	}
	res := make([]result, 4*workers)
	dsts := make([][]byte, workers)
	var total int64
	for len(blocks) > 0 {
		batch := blocks[:min(len(blocks), len(res))]
		blocks = blocks[len(batch):]
		var wg sync.WaitGroup
		for w := range workers {
			wg.Go(func() {
				for i := w; i < len(batch); i += workers {
					r := &res[i]
					r.sink.ents = r.sink.ents[:0]
					b, err := d.encodeSIMDSink(dsts[w], batch[i], o.level, &r.sink)
					if r.err = err; err != nil {
						continue
					}
					dsts[w], r.size = b[:0], len(b)
					// A stored block was not coded, whatever the encoder tried.
					if v, n := binary.Uvarint(b[1:]); n <= 0 || v>>24 != simdDictBlockType {
						r.sink.ents = r.sink.ents[:0]
					}
				}
			})
		}
		wg.Wait()
		for i := range batch {
			r := &res[i]
			if r.err != nil {
				return 0, r.err
			}
			total += int64(r.size)
			f(r.sink.ents)
		}
	}
	return total, nil
}

// dtUnit is a unit of the builder: the stream of a chunk, or a literal block, that the encoder can code.
type dtUnit struct {
	// vals are the values that the unit has, ascending, and cnts their counts.
	vals []uint8
	cnts []uint32
	// base is the size of the unit without dictionary tables: the least of storing it,
	// and coding it with a new table of its own, code or class lengths, with the table's bytes.
	base int
}

// newDTUnit returns the unit of e, of stream k.
func newDTUnit(k int, e *dictTableEnt) *dtUnit {
	u := &dtUnit{}
	var h [256]uint64
	n := 0
	for v, c := range e.h {
		if c != 0 {
			u.vals, u.cnts = append(u.vals, uint8(v)), append(u.cnts, uint32(c))
			h[v], n = c, n+int(c)
		}
	}
	u.base = n
	var t simdTable
	for i := range 2 {
		if i == 0 {
			t.setCode(k, &h)
		} else {
			t.setClass(e.layout, &h, 2*simdCodeBytes[k])
		}
		if t.t.SetLengths(&t.lens) == nil {
			if s := t.t.BlockSize(h[:]); s >= 0 {
				u.base = min(u.base, dtHdr(k)+s+t.n)
			}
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
	// cl holds the class lengths of modes simdClassLens and simdDeltaLens.
	cl []uint8
	t  pivco.Table
}

// dtCode returns the table of the code lengths of the counts h, or nil if h has none.
func dtCode(h *[256]uint64) *dtTable {
	t := &dtTable{mode: simdCodeLens}
	if !pivco.BuildLengths(h[:], &t.lens) || t.t.SetLengths(&t.lens) != nil {
		return nil
	}
	return t
}

// cost returns the size of u coded with t, if it is below limit, or else -1.
// A pivco block holds at least the bits of its codes, so most tables that can't beat limit are rejected without sizing the block.
func (u *dtUnit) cost(k int, t *dtTable, limit int, sc *[256]uint64) int {
	bits := 0
	for i, v := range u.vals {
		l := int(t.lens[v])
		if l == 0 {
			return -1
		}
		bits += l * int(u.cnts[i])
	}
	hdr := dtHdr(k)
	if hdr+bits>>3 >= limit {
		return -1
	}
	for i, v := range u.vals {
		sc[v] = uint64(u.cnts[i])
	}
	s := t.t.BlockSize(sc[:])
	for _, v := range u.vals {
		sc[v] = 0
	}
	if s < 0 || hdr+s >= limit {
		return -1
	}
	return hdr + s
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

// dtSave returns the bytes that t saves on the units us over their costs, and which units take it.
func dtSave(k int, t *dtTable, us []*dtUnit, cost []int, sc *[256]uint64) (int, []bool) {
	save, take := 0, make([]bool, len(us))
	for i, u := range us {
		if s := u.cost(k, t, cost[i], sc); s >= 0 {
			save += cost[i] - s
			take[i] = true
		}
	}
	return save, take
}

// dtOptimize returns the table of stream k that saves the most on the units us, which cost cost without it,
// with what it saves and the units that take it. The candidates are the table of all units, the table of each unit,
// at most dtSeeds spread over them, then refits on the units that take the best one, also widened, while one saves more.
func dtOptimize(k int, us []*dtUnit, cost []int, used *[256]bool, sc *[256]uint64) (*dtTable, int, []bool) {
	var best *dtTable
	bestSave := 0
	var bestTake []bool
	try := func(t *dtTable) bool {
		if t == nil {
			return false
		}
		if s, take := dtSave(k, t, us, cost, sc); s > bestSave {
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

// dtCluster returns up to n tables for the units us of stream k, whose values are used.
// Each table saves the most over the units' costs given the tables before it.
// Then units take their best table, and each table is refit on its units, plain or widened, while that lowers the total.
func dtCluster(k int, us []*dtUnit, n int, used *[256]bool) []*dtTable {
	if len(us) == 0 || n <= 0 {
		return nil
	}
	sc := new([256]uint64)
	// costWith returns each unit's cost with tables, the table each takes (-1: none), and the total.
	costWith := func(tables []*dtTable) ([]int, []int, int) {
		cost, pick := make([]int, len(us)), make([]int, len(us))
		for i, u := range us {
			cost[i], pick[i] = u.base, -1
		}
		for j, t := range tables {
			for i, u := range us {
				if s := u.cost(k, t, cost[i], sc); s >= 0 {
					cost[i], pick[i] = s, j
				}
			}
		}
		total := 0
		for _, c := range cost {
			total += c
		}
		return cost, pick, total
	}
	var tables []*dtTable
	for range n {
		cost, _, _ := costWith(tables)
		t, save, _ := dtOptimize(k, us, cost, used, sc)
		if t == nil || save <= 0 {
			break
		}
		tables = append(tables, t)
	}
	_, pick, total := costWith(tables)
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
			for _, cand := range []*dtTable{dtCode(h), dtCode(dtWiden(h, used))} {
				if cand == nil {
					continue
				}
				old := tables[j]
				tables[j] = cand
				if _, p2, t2 := costWith(tables); t2 < total {
					pick, total, improved = p2, t2, true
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

// dtSample keeps an evenly spread sample of the units of each stream, at most max:
// every stride-th unit, where the stride doubles, keeping every other unit, when more than max are kept.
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
			if len(ss.units) > s.max {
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
			l := t.cl
			if t.mode == simdCodeLens {
				l = t.lens[:2*simdCodeBytes[k]]
				if k == simdTok {
					l = t.lens[:200]
				}
			}
			var n simdTable
			n.setNibbles(l)
			b = append(append(b, byte(t.mode)), n.b[:n.n]...)
		}
	}
	return b
}

// withTables returns d with the tables section b, after its size (SPEC_DICT.md 1.3), in place of the tables it has,
// or without tables if b is nil.
func (d *Dict) withTables(b []byte) (*Dict, error) {
	flags, rest := d.stored[dictIDSize], d.stored[dictIDSize+1:]
	out := make([]byte, dictIDSize+1, len(d.stored)+binary.MaxVarintLen64+len(b))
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
