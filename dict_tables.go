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

// dictTables are the dictionary tables (SPEC_DICT.md 1.3), built once, so blocks select them by pointer.
// Stream k has n[k] tables, in tab[k]. A table has t, lens, and as its mode the mode of the entries that select it (2.3).
type dictTables struct {
	n   [simdLits + 1]int
	tab [simdLits + 1][4]simdTable
}

// parseDictTables checks and builds the tables section b, after its size.
// Token tables always have the range of blocks of type 4 (SPEC_DICT.md 2.4).
func parseDictTables(b []byte) (*dictTables, error) {
	if len(b) < len(dictTables{}.n) {
		return nil, ErrCorrupt
	}
	t := new(dictTables)
	for k, c := range b[:len(t.n)] {
		if c > 4 || k == simdLits && c > 3 {
			return nil, ErrCorrupt
		}
		t.n[k] = int(c)
	}
	b = b[len(t.n):]
	for k := range t.tab {
		for i := range t.n[k] {
			if len(b) == 0 {
				return nil, ErrCorrupt
			}
			mode := int(b[0])
			if mode != simdCodeLens && mode != simdClassLens && (mode != simdDeltaLens || k != simdLits) {
				return nil, ErrCorrupt
			}
			tab := &t.tab[k][i]
			n, ok := simdTableLens(k, mode, b[1:], k == simdTok, &tab.lens)
			if !ok || tab.t.SetLengths(&tab.lens) != nil {
				return nil, ErrCorrupt
			}
			// Literal records select with modes 5-7, as their mode 4 is the delta layout.
			tab.mode = 4 + i + k/simdLits
			b = b[1+n:]
		}
	}
	if len(b) != 0 {
		return nil, ErrCorrupt
	}
	return t, nil
}
