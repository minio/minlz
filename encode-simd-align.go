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

// nearAligner serves EncoderNearAlign. The decoder stores literals and matches 32 bytes at a time,
// and a match that loads from fewer than 64 bytes back reads bytes of stores that may still be in flight.
// Many cores, such as Neoverse V2 and V3, forward a store to such a load only when the load starts
// a multiple of 8 bytes from the store; otherwise the load waits until the store is written.
// When a match would wait, nearAligner looks for the same bytes 64 or more bytes back: the bytes at
// base-offset were written by an earlier match with offset o, so base-offset-o holds them too.
// That costs a longer offset, and repeat matches become new offsets.
type nearAligner struct {
	hist [alignHist]alignMatch
	n    int // matches added; the newest is hist[(n-1)%alignHist]
	// The largest offset (EncoderLimitBackRef), and the shortest match that isn't a repeat (EncoderMinMatch),
	// and with minNear those of simdTooShort.
	limit, minMatch int
	minNear         bool
}

type alignMatch struct{ start, n, off int }

const (
	alignHist = 16 // matches remembered
	alignHops = 6  // earlier matches followed at most
	alignFar  = 64 // offsets from here load no bytes of stores in flight
)

func (a *nearAligner) reset(limit, minMatch int, minNear bool) {
	a.n, a.limit, a.minMatch, a.minNear = 0, limit, minMatch, minNear
}

// add records a match of n bytes at start with offset off.
func (a *nearAligner) add(start, n, off int) {
	a.hist[a.n%alignHist] = alignMatch{start: start, n: n, off: off}
	a.n++
}

// stores returns the starts of the two most recent 32 byte stores before the match load of an operation
// whose literals start at lit and whose match starts at base, newest first, and -1 for none.
// The decoder stores 32 bytes at lit even without literals.
func (a *nearAligner) stores(lit, base int) (s1, s0 int) {
	if ll := base - lit; ll > 32 {
		last := lit + 32*((ll-1)/32)
		return last, last - 32
	}
	s1, s0 = lit, -1
	if a.n > 0 {
		if h := a.hist[(a.n-1)%alignHist]; h.start+h.n == lit {
			s0 = h.start + 32*(max(h.n-1, 0)/32)
		}
	}
	return s1, s0
}

// alignBlocked reports whether a 32 byte load at src reads a byte whose youngest store, at s1 or the older s0
// (s0 < s1, -1 for none), doesn't start a multiple of 8 bytes before src.
func alignBlocked(src, s1, s0 int) bool {
	if s1 >= 0 && src < s1+32 && s1 < src+32 && (src-s1)&7 != 0 {
		return true
	}
	// Bytes of s0 that s1 doesn't store again.
	return s0 >= 0 && src < min(s0+32, s1) && s0 < src+32 && (src-s0)&7 != 0
}

// choose returns the offset and repeat flag to code a match of n bytes at base with, literals from lit.
func (a *nearAligner) choose(src []byte, lit, base, off, n int, rep bool) (int, bool) {
	if off >= alignFar || off < n || n > simdMaxLen || rep && n < a.minMatch {
		return off, rep
	}
	s1, s0 := a.stores(lit, base)
	if !alignBlocked(base-off, s1, s0) {
		return off, rep
	}
	p, tot := base-off, off
	for range alignHops {
		found := false
		for k := 1; k <= min(a.n, alignHist); k++ {
			h := a.hist[(a.n-k)%alignHist]
			if h.start <= p && p+n <= h.start+h.n {
				p -= h.off
				tot += h.off
				found = true
				break
			}
		}
		if !found || p < 0 || tot > a.limit {
			return off, rep
		}
		if tot >= alignFar || !alignBlocked(base-tot, s1, s0) {
			if matchAt(src, base, base-tot) >= n && !(a.minNear && simdTooShort(n, tot)) {
				return tot, false
			}
			return off, rep
		}
	}
	return off, rep
}

// emitNear adds lits src[lit:base] and a match of n bytes at offset off, or the repeat offset if rep,
// which e.align may move. The parsers call it out of line, so the moves cost nothing without EncoderNearAlign.
func (e *simdEncoder) emitNear(src []byte, lit, base, off, n int, rep bool) {
	off, rep = e.align.choose(src, lit, base, off, n, rep)
	if rep {
		e.emitRepeatLits(src[lit:base], n)
	} else {
		e.emitCopyLits(src[lit:base], off, n)
	}
	e.align.add(base, n, off)
}
