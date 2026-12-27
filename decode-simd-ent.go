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

//go:build !lean

package minlz

// simdEntStats is simdTokStats for the tokens of a block of type 4, 0-199, whose match length codes 34-49
// copy entries (SPEC_DICT.md 2.4). It also returns the number of entries, and the raw bits of their numbers.
// out doesn't count the entries. ok is false for tokens above 199, and for entries with bit 0 set.
func simdEntStats(tok []byte) (out, nLit, nOff, nEsc, nEnt, bits int, ok bool) {
	out, nLit, nOff, nEsc, nEnt, bits, i, ok := simdEntStatsAsm(tok)
	bad := 0
	if !ok {
		bad = 1
	}
	for tok = tok[i:]; len(tok) > 0; {
		// The fields of 64 tokens don't carry into each other.
		var acc uint64
		n := min(len(tok), 64)
		for _, t := range tok[:n] {
			acc += simdEntTab[t]
		}
		tok = tok[n:]
		out += int(acc & 0xfff)
		nLit += int(acc >> 12 & 0x7f)
		nOff += int(acc >> 19 & 0x7f)
		nEsc += int(acc >> 26 & 0x7f)
		nEnt += int(acc >> 33 & 0x7f)
		bits += int(acc >> 40 & 0x3ff)
		bad += int(acc >> 50 & 0x7f)
	}
	return out, nLit, nOff, nEsc, nEnt, bits, bad == 0
}

// simdEntTab holds what each token adds to the results of simdEntStats, in fields of 12 bits for out,
// 7 bits for nLit, nOff, nEsc and nEnt, 10 bits for the raw bits of entries and 7 bits for bad tokens.
var simdEntTab = func() (tab [256]uint64) {
	for t := range tab {
		ml := t >> 2
		v := uint64(t>>1&1) << 12
		switch {
		case t > 199 || ml > 33 && t&1 != 0:
			v |= 1 << 50
		case ml > 33:
			v |= 1<<33 | uint64(ml-34)<<40
		default:
			v |= uint64(ml) | uint64(t&1^1)<<19
			if ml == simdMaxLen+1 {
				v |= 1 << 26
			}
		}
		tab[t] = v
	}
	return tab
}()

// simdWin is the output of a block: position p is dst[p-o]. With the content in place, o is its size,
// and the positions before o are in cont, which holds dictPad bytes after the content.
type simdWin struct {
	dst, cont []byte
	o         int
}

// at returns the byte at position p.
func (w *simdWin) at(p int) byte {
	if p < w.o {
		return w.cont[p]
	}
	return w.dst[p-w.o]
}

// load returns the 32 bytes from position p, which must be at least 32 bytes before the end of dst.
func (w *simdWin) load(p int) [32]byte {
	switch {
	case p >= w.o:
		return load256(w.dst, p-w.o)
	case p+32 <= w.o:
		return load256(w.cont, p)
	}
	var v [32]byte
	copy(v[copy(v[:], w.cont[p:w.o]):], w.dst)
	return v
}

// deltaRef adds the delta references of literals at d to lv, for repeat offset r above 0.
func (w *simdWin) deltaRef(lv *[32]byte, d, r int) {
	if r >= 32 {
		ref := w.load(d - r)
		for j := range lv {
			lv[j] += ref[j]
		}
		return
	}
	for j, k := 0, 0; j < len(lv); j++ {
		lv[j] += w.at(d - r + k)
		if k++; k == r {
			k = 0
		}
	}
}

// simdExecEnt runs operations k to n of c from stream positions cur, and returns where it stopped and the stream
// positions there. It stops before an operation that starts at position stop or later. It runs the chunks of blocks
// of type 4, with entries of book (SPEC_DICT.md 2.4), and the chunks of blocks whose content cont stays in place:
// then dst holds the output from position len(cont) on. Otherwise cont is nil, and dst holds all positions.
// The lengths of entries are only known as they run, so it flags an operation that would end past dst.
// Operations that start far enough from the end copy 32 bytes at a time, and entries 64.
func simdExecEnt(dst, cont, lits []byte, c *simdChunk, book *dictPhrases, k, n int, cur [4]int, stop int, st *[4]int) (int, [4]int) {
	w := simdWin{dst: dst, cont: cont[:cap(cont)], o: len(cont)}
	end := w.o + len(dst)
	d, l, last := st[0], st[1], st[2]
	li, oi, gi, pos := cur[0], cur[1], cur[2], cur[3]
	var buf []byte
	if book != nil {
		buf = book.buf
	}
	for ; k < n && d < stop; k++ {
		t := c.tok[k]
		// Literals and a match of up to simdMaxLong bytes each, rounded up to 32.
		fast := d+2*simdMaxLong+simdSlack <= end
		ll := 0
		if t&2 != 0 {
			ll = int(c.ll[li])
			li++
			if ll > simdMaxLen {
				ll += int(c.esc[gi])
				gi++
			}
		}
		r := min(last, d)
		if c.flat {
			r = min(max(last, simdMaxLen), d)
		}
		// Without content, entries of no bytes and their 64 byte stores can come before the first output byte,
		// so position 0 needn't hold 0: skip the references at r = 0, which are 0.
		if fast {
			lv := load256(lits, l)
			if c.delta && r > 0 {
				w.deltaRef(&lv, d, r)
			}
			store256(dst, d-w.o, lv)
			for j := 32; j < ll; j += 32 {
				store256(dst, d-w.o+j, load256(lits, l+j))
			}
		} else {
			if d+ll > end {
				st[3] = 1
				break
			}
			copy(dst[d-w.o:d-w.o+ll], lits[l:l+ll])
			if c.delta && r > 0 {
				for j := range min(ll, simdMaxLen) {
					dst[d-w.o+j] += w.at(d - r + j%r)
				}
			}
		}
		d += ll
		l += ll
		ml := int(t >> 2)
		if ml > simdMaxLen+1 {
			// An entry: n raw bits of its number, and no offset or escape. The repeat offset stays.
			nb := ml - 34
			e := book.dir[1<<nb-1+int(load64(c.raw, pos>>3)>>(pos&7)&(1<<nb-1))]
			pos += nb
			from, m := int(e&(1<<24-1)), int(e>>24)
			if fast {
				store256(dst, d-w.o, load256(buf, from))
				store256(dst, d-w.o+32, load256(buf, from+32))
			} else {
				if d+m > end {
					st[3] = 1
					break
				}
				copy(dst[d-w.o:d-w.o+m], buf[from:from+m])
			}
			d += m
			continue
		}
		if t&1 == 0 {
			ot := simdOffTab[c.offc[oi]]
			oi++
			nb := int(ot >> 24)
			last = int(ot&0xffffff) + int(load64(c.raw, pos>>3)>>(pos&7)&(1<<nb-1))
			pos += nb
		}
		r = min(last, d)
		if c.flat {
			r = min(max(last, min(ml, simdMaxLen)), d)
		}
		if ml > simdMaxLen {
			ml += int(c.esc[gi])
			gi++
			if r < simdMaxLen {
				st[3] = 1
			}
		}
		if r == 0 && ml > 0 {
			st[3] = 1
		}
		switch {
		case fast && r >= min(ml, simdMaxLen):
			for j := 0; j < ml; j += 32 {
				store256(dst, d-w.o+j, w.load(d-r+j))
			}
		case d+ml > end:
			st[3] = 1
		default:
			for j := range ml {
				dst[d-w.o+j] = w.at(d - r + j)
			}
		}
		if st[3] != 0 {
			break
		}
		d += ml
	}
	st[0], st[1], st[2] = d, l, last
	return k, [4]int{li, oi, gi, pos}
}
