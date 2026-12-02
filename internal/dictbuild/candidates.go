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

package dictbuild

import (
	"bytes"
	"cmp"
	"fmt"
	"slices"

	"github.com/minio/minlz/internal/reference"
	"github.com/zeebo/xxh3"
)

// occurrence is a piece of a match into earlier training data: its hash, and its position and length in the units.
type occurrence struct {
	h   uint64
	pos uint32
	n   uint8
}

// candidates returns the candidates that the collectors of the effort give, which it collects at the first call.
func (b *Builder) candidates() ([][]byte, error) {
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
// The training blocks are cut into units (see pieceSize), and each group of units is encoded at each of levels
// after the units before it, up to maxHistory bytes, as the content of a dictionary. Each match whose source lies before
// its own unit, either in that content or in an earlier unit of the group, gives its bytes, cut into pieces of up to
// maxEntry bytes from its start and from its end. Pieces of minEntry bytes or more that are seen at least twice,
// counting each level, are candidates. The groups only save dictionaries: a unit is encoded after all of the history
// it can use, as if alone.
//
// Memory: the units, and twice 16 bytes for each piece, at most one for each 4 bytes of the units at each level.
func (b *Builder) collect(levels ...int) ([][]byte, error) {
	var size int
	for _, t := range b.train {
		size += len(t)
	}
	units := make([]byte, 0, size)
	// starts has the start of each unit in units, then the end of the last.
	var starts []int
	for _, t := range b.train {
		step := len(t)
		if step >= bigBlock {
			step = pieceSize
		}
		for p := 0; p < len(t); p += step {
			starts = append(starts, len(units))
			units = append(units, t[p:min(p+step, len(t))]...)
		}
	}
	n := len(starts)
	starts = append(starts, len(units))
	// groups has the first unit of each group, then n.
	var groups []int
	for u := 0; u < n; {
		groups = append(groups, u)
		start := starts[u]
		for u < n && starts[u]-start < pieceSize {
			u++
		}
	}
	groups = append(groups, n)

	found := make([][]occurrence, b.o.Workers)
	// Each level encodes each group.
	gn := len(groups) - 1
	err := b.parallel(len(levels)*gn, func(w, i int) error {
		level, g := levels[i/gn], i%gn
		gs, ge := starts[groups[g]], starts[groups[g+1]]
		// An empty phrase book makes the fast levels use their Go encoders, as with entries, also in builds with assembly,
		// whose encoders write other blocks. So the candidates are the same everywhere.
		d, err := temp(units[max(gs-maxHistory, 0):gs], nil)
		if err != nil {
			return err
		}
		blk, err := d.Encode(nil, units[gs:ge], level)
		if err != nil {
			return err
		}
		rd, err := reference.ParseDict(d.Bytes())
		if err != nil {
			return err
		}
		occ, u := found[w], groups[g]
		// m is the last match that counts, at pos, with n bytes from offset off.
		var m struct{ pos, n, off int }
		flush := func() {
			if m.n > 0 {
				occ = cut(occ, units, gs+m.pos, m.n)
				m.n = 0
			}
		}
		out, err := reference.WalkBlockDict(rd, blk, &reference.DictWalker{Copy: func(pos, n, off int, repeat bool) {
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
		}})
		flush()
		found[w] = occ
		if err == nil && !bytes.Equal(out, units[gs:ge]) {
			err = fmt.Errorf("reference decoder output differs")
		}
		if err != nil {
			return fmt.Errorf("dictbuild: candidates of training bytes %d-%d: %w", gs, ge, err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	all := slices.Concat(found...)
	found = nil
	at := func(o occurrence) []byte { return units[o.pos : int(o.pos)+int(o.n)] }
	slices.SortFunc(all, func(x, y occurrence) int {
		return cmp.Or(cmp.Compare(x.h, y.h), bytes.Compare(at(x), at(y)))
	})
	type candidate struct {
		o     occurrence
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
		return cmp.Or(cmp.Compare(y.count, x.count), bytes.Compare(at(x.o), at(y.o)))
	})
	out := make([][]byte, min(len(cands), maxEntries))
	for i := range out {
		out[i] = bytes.Clone(at(cands[i].o))
	}
	return out, nil
}

// cut appends to occ the pieces of the match at units[pos:pos+n]: pieces of up to maxEntry bytes from its start,
// and if it is longer, also from its end, without pieces of less than minEntry bytes.
func cut(occ []occurrence, units []byte, pos, n int) []occurrence {
	add := func(p, n int) {
		if n >= minEntry {
			occ = append(occ, occurrence{xxh3.Hash(units[p : p+n]), uint32(p), uint8(n)})
		}
	}
	for p := 0; p < n; p += maxEntry {
		add(pos+p, min(maxEntry, n-p))
	}
	if n > maxEntry {
		for e := n; e > 0; e -= maxEntry {
			add(pos+max(e-maxEntry, 0), min(e, maxEntry))
		}
	}
	return occ
}
