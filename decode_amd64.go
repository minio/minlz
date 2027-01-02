// Copyright 2025 MinIO Inc.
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

//go:build amd64 && !(appengine || !gc || noasm || purego)

package minlz

import (
	"github.com/minio/minlz/internal/cpu"
	"github.com/minio/minlz/internal/race"
)

// minLZDecode writes the decoding of src to dst. It assumes that the varint-encoded
// length of the decompressed bytes has already been read, and that len(dst)
// equals that length.
//
// It returns 0 on success or a decodeErrCodeXxx error code on failure.
func minLZDecode(dst, src []byte) int {
	if dst == nil {
		panic("nil dst")
	}

	race.ReadSlice(src)
	race.WriteSlice(dst)
	return decodeBlockAsm(dst, src)
}

// minLZDecodeDict is minLZDecodeDictGo in assembly.
func minLZDecodeDict(dst, src []byte, d0, offset int, cont []byte, ph *dictPhrases) int {
	race.ReadSlice(src)
	race.WriteSlice(dst)
	switch {
	case cont == nil && ph == nil:
		return decodeBlockDictAsm(dst, src, d0, offset)
	case cont == nil:
		return decodeBlockDictBookAsm(dst, src, d0, offset, &ph.buf[0], ph.dir)
	case ph == nil:
		return decodeBlockRelocAsm(dst, src, cont, offset)
	}
	return decodeBlockRelocBookAsm(dst, src, cont, offset, &ph.buf[0], ph.dir)
}

// simdEscKernel overrides simdManyEsc in tests: 1 never, 2 always.
var simdEscKernel int

// simdManyEsc reports whether the AVX-512 kernels for chunks with many escapes run c: at least 1/8 of its
// operations have an escaped length. They save the branches of lengths 33 to 64, but their 64-byte copies
// cost more than that in chunks of short operations, which have few escapes.
func simdManyEsc(c *simdChunk) bool {
	if simdEscKernel != 0 {
		return simdEscKernel == 2
	}
	return c.nEsc*8 >= len(c.tok)
}

// simdExec runs the first n operations of c. See simdExecGo.
//
//lean:trusted
//lean:requires c != nil && lastOk(st) && counted(c) && valid(c) && plain(c) && padded(c) && !c.flat && 0 < n && n <= len(c.tok)
//lean:requires 0 <= st[0] && st[0]+lenTo(c, n)+simdSlack <= len(dst) && 0 <= st[1] && st[1]+readTo(c, n)+simdPad <= len(lits) && (st[0] == 0 ==> dst[0] == 0 && litsTo(c, 1) == 1)
//lean:ensures len(dst) == len(old(dst)) && same(lits, old(lits)) && kept(c, old(c)) && lastOk(st) && moved(st, old(st), c, 0, n)
func simdExec(dst, lits []byte, c *simdChunk, n int, st *[4]int) {
	switch {
	case cpu.AVX512 && c.delta && simdManyEsc(c):
		simdExecDeltaAVX512Esc(&dst[0], &lits[0], &c.tok[0], &c.ll[0], &c.offc[0], &c.raw[0], len(c.raw), &c.esc[0], n, st)
	case cpu.AVX512 && simdManyEsc(c):
		simdExecAVX512Esc(&dst[0], &lits[0], &c.tok[0], &c.ll[0], &c.offc[0], &c.raw[0], len(c.raw), &c.esc[0], n, st)
	case cpu.AVX512 && c.delta && c.nEsc == 0:
		simdExecDeltaAVX512NoEsc(&dst[0], &lits[0], &c.tok[0], &c.ll[0], &c.offc[0], &c.raw[0], len(c.raw), &c.esc[0], n, st)
	case cpu.AVX512 && c.nEsc == 0:
		simdExecAVX512NoEsc(&dst[0], &lits[0], &c.tok[0], &c.ll[0], &c.offc[0], &c.raw[0], len(c.raw), &c.esc[0], n, st)
	case cpu.AVX512 && c.delta:
		simdExecDeltaAVX512(&dst[0], &lits[0], &c.tok[0], &c.ll[0], &c.offc[0], &c.raw[0], len(c.raw), &c.esc[0], n, st)
	case cpu.AVX512:
		simdExecAVX512(&dst[0], &lits[0], &c.tok[0], &c.ll[0], &c.offc[0], &c.raw[0], len(c.raw), &c.esc[0], n, st)
	case !cpu.AVX2:
		simdExecGo(dst, lits, c, n, st)
	case c.delta && c.nEsc == 0:
		simdExecDeltaAVX2NoEsc(&dst[0], &lits[0], &c.tok[0], &c.ll[0], &c.offc[0], &c.raw[0], &c.esc[0], n, st)
	case c.delta:
		simdExecDeltaAVX2(&dst[0], &lits[0], &c.tok[0], &c.ll[0], &c.offc[0], &c.raw[0], &c.esc[0], n, st)
	case c.nEsc == 0:
		simdExecAVX2NoEsc(&dst[0], &lits[0], &c.tok[0], &c.ll[0], &c.offc[0], &c.raw[0], &c.esc[0], n, st)
	default:
		simdExecAVX2(&dst[0], &lits[0], &c.tok[0], &c.ll[0], &c.offc[0], &c.raw[0], &c.esc[0], n, st)
	}
}

// simdExecFlat runs operations k0 to k of c, which has the no-overlap flag, from stream positions cur.
// See simdExecFlatGo.
//
//lean:trusted
//lean:requires c != nil && lastOk(st) && counted(c) && valid(c) && plain(c) && padded(c) && c.flat && 0 <= k0 && k0 < k && k <= len(c.tok) && at(c, k0, cur)
//lean:requires simdMaxLen <= st[0] && st[0]+lenTo(c, k)-lenTo(c, k0)+simdSlack <= len(dst) && 0 <= st[1] && st[1]+readTo(c, k)-readTo(c, k0)+simdPad <= len(lits)
//lean:ensures len(dst) == len(old(dst)) && same(lits, old(lits)) && kept(c, old(c)) && lastOk(st) && moved(st, old(st), c, k0, k)
func simdExecFlat(dst, lits []byte, c *simdChunk, k0, k int, cur [4]int, st *[4]int) {
	tok, ll, offc, esc, n := &c.tok[k0], &c.ll[cur[0]], &c.offc[cur[1]], &c.esc[cur[2]], k-k0
	switch {
	case cpu.AVX512 && c.delta && simdManyEsc(c):
		simdExecFlatDeltaAVX512Esc(&dst[0], &lits[0], tok, ll, offc, &c.raw[0], len(c.raw), esc, n, cur[3], st)
	case cpu.AVX512 && simdManyEsc(c):
		simdExecFlatAVX512Esc(&dst[0], &lits[0], tok, ll, offc, &c.raw[0], len(c.raw), esc, n, cur[3], st)
	case cpu.AVX512 && c.delta && c.nEsc == 0:
		simdExecFlatDeltaAVX512NoEsc(&dst[0], &lits[0], tok, ll, offc, &c.raw[0], len(c.raw), esc, n, cur[3], st)
	case cpu.AVX512 && c.nEsc == 0:
		simdExecFlatAVX512NoEsc(&dst[0], &lits[0], tok, ll, offc, &c.raw[0], len(c.raw), esc, n, cur[3], st)
	case cpu.AVX512 && c.delta:
		simdExecFlatDeltaAVX512(&dst[0], &lits[0], tok, ll, offc, &c.raw[0], len(c.raw), esc, n, cur[3], st)
	case cpu.AVX512:
		simdExecFlatAVX512(&dst[0], &lits[0], tok, ll, offc, &c.raw[0], len(c.raw), esc, n, cur[3], st)
	case !cpu.AVX2:
		simdExecFlatGo(dst, lits, c, k0, k, cur, st)
	case c.delta && c.nEsc == 0:
		simdExecFlatDeltaAVX2NoEsc(&dst[0], &lits[0], tok, ll, offc, &c.raw[0], esc, n, cur[3], st)
	case c.delta:
		simdExecFlatDeltaAVX2(&dst[0], &lits[0], tok, ll, offc, &c.raw[0], esc, n, cur[3], st)
	case c.nEsc == 0:
		simdExecFlatAVX2NoEsc(&dst[0], &lits[0], tok, ll, offc, &c.raw[0], esc, n, cur[3], st)
	default:
		simdExecFlatAVX2(&dst[0], &lits[0], tok, ll, offc, &c.raw[0], esc, n, cur[3], st)
	}
}

// simdTokStatsAsm returns the statistics of a prefix of tok, and its length. See simdTokStats.
//
//lean:trusted
func simdTokStatsAsm(tok []byte) (out, nLit, nRep, nEsc, n int, ok bool) {
	if cpu.AVX512 && len(tok) > 0 {
		out, lit, rep, esc, ok := simdTokStatsAVX512(&tok[0], len(tok))
		return out, lit >> 1, rep, esc >> 2, len(tok), ok
	}
	if n = len(tok) &^ 31; !cpu.AVX2 || n == 0 {
		return 0, 0, 0, 0, 0, true
	}
	out, lit, rep, esc, ok := simdTokStatsAVX2(&tok[0], n)
	return out, lit >> 1, rep, esc >> 2, n, ok
}

// simdLLStatsAsm returns the statistics of a prefix of ll, and its length. See simdLLStats.
//
//lean:trusted
func simdLLStatsAsm(ll []byte) (sum, nEsc, n int, ok bool) {
	if cpu.AVX512 && len(ll) > 0 {
		sum, nEsc, ok = simdLLStatsAVX512(&ll[0], len(ll))
		return sum, nEsc, len(ll), ok
	}
	if n = len(ll) &^ 31; !cpu.AVX2 || n == 0 {
		return 0, 0, 0, true
	}
	sum, nEsc, ok = simdLLStatsAVX2(&ll[0], n)
	return sum, nEsc, n, ok
}

// simdOffStatsAsm returns the raw bits of a prefix of offc, and its length. See simdOffStats.
//
//lean:trusted
func simdOffStatsAsm(offc []byte) (bits, n int, ok bool) {
	if cpu.AVX512 && len(offc) > 0 {
		sum, zeros, ok := simdOffStatsAVX512(&offc[0], len(offc))
		return sum - len(offc) + zeros, len(offc), ok
	}
	if n = len(offc) &^ 31; !cpu.AVX2 || n == 0 {
		return 0, 0, true
	}
	sum, zeros, ok := simdOffStatsAVX2(&offc[0], n)
	return sum - n + zeros, n, ok
}

// simdEntStatsAsm returns the statistics of a prefix of tok, the tokens of a chunk of a block of type 4,
// and its length. See simdEntStats.
//
//lean:trusted
func simdEntStatsAsm(tok []byte) (out, nLit, nOff, nEsc, nEnt, bits, n int, ok bool) {
	var codes, lit, rep, entc int
	switch {
	case cpu.AVX512 && len(tok) > 0:
		n = len(tok)
		codes, lit, rep, nEsc, nEnt, entc, ok = simdEntStatsAVX512(&tok[0], n)
	case cpu.AVX2 && len(tok) >= 32:
		n = len(tok) &^ 31
		codes, lit, rep, nEsc, nEnt, entc, ok = simdEntStatsAVX2(&tok[0], n)
	default:
		return 0, 0, 0, 0, 0, 0, 0, true
	}
	return codes - entc, lit >> 1, n - rep - nEnt, nEsc, nEnt, entc - 34*nEnt, n, ok
}

// simdEntAsm runs operations k to n of c, from stream positions cur, with the loops for chunks with entries of book,
// or with the content cont in place, and returns where they stopped: before an operation that could write at
// position end or later. It runs none without AVX2. See simdExecEnt.
//
//lean:trusted
//lean:requires c != nil && lastOk(st) && counted(c) && valid(c) && padded(c) && booked(book, c) && 0 <= k && k <= n && n <= len(c.tok) && at(c, k, cur)
//lean:requires 0 < st[0] && (c.flat ==> simdMaxLen <= st[0]) && len(cont) <= st[0] && st[0] <= len(cont)+len(dst) && 0 <= st[1] && st[1]+readTo(c, n)-readTo(c, k)+simdPad <= len(lits)
//lean:requires st[3] == 0 && simdPad <= len(dst) && 0 <= end && (end <= len(cont)+len(dst) || end == simdUnlimited && within(c, st, k, n, cont, dst))
//lean:ensures len(dst) == len(old(dst)) && same(cont, old(cont)) && same(lits, old(lits)) && kept(c, old(c)) && keptBook(book, old(book)) && k <= result && result <= n
//lean:ensures four(st) && (st[3] == 0 ==> lastOk(st) && movedEnt(st, old(st), c, k, result) && st[0] <= len(cont)+len(dst) && (end == simdUnlimited ==> result == n || result == k && movedEnt(st, old(st), c, k, k)))
func simdEntAsm(dst, cont, lits []byte, c *simdChunk, book *dictPhrases, k, n int, cur [4]int, end int, st *[4]int) int {
	if !cpu.AVX2 || k >= n {
		return k
	}
	var bk, cp *byte
	var dir *[65536]uint32
	if book != nil {
		bk, dir = &book.buf[0], book.dir
	}
	if len(cont) > 0 {
		cp = &cont[0]
	}
	d, l, tok, ll, offc, raw, esc, m, pos, cl := &dst[0], &lits[0], &c.tok[k], &c.ll[cur[0]], &c.offc[cur[1]], &c.raw[0], &c.esc[cur[2]], n-k, cur[3], len(cont)
	// Direct calls: through a func value, st would escape.
	switch {
	case cp == nil && cpu.AVX512 && c.flat && c.delta:
		k += simdExecEntFlatDeltaAVX512(d, l, tok, ll, offc, raw, len(c.raw), esc, m, pos, st, bk, dir, end)
	case cp == nil && cpu.AVX512 && c.flat:
		k += simdExecEntFlatAVX512(d, l, tok, ll, offc, raw, len(c.raw), esc, m, pos, st, bk, dir, end)
	case cp == nil && cpu.AVX512 && c.delta:
		k += simdExecEntDeltaAVX512(d, l, tok, ll, offc, raw, len(c.raw), esc, m, pos, st, bk, dir, end)
	case cp == nil && cpu.AVX512:
		k += simdExecEntAVX512(d, l, tok, ll, offc, raw, len(c.raw), esc, m, pos, st, bk, dir, end)
	case cp != nil && c.flat && c.delta:
		k += simdExecRelocFlatDeltaAVX2(d, l, tok, ll, offc, raw, esc, m, pos, st, bk, dir, end, cp, cl)
	case cp != nil && c.flat:
		k += simdExecRelocFlatAVX2(d, l, tok, ll, offc, raw, esc, m, pos, st, bk, dir, end, cp, cl)
	case cp != nil && c.delta:
		k += simdExecRelocDeltaAVX2(d, l, tok, ll, offc, raw, esc, m, pos, st, bk, dir, end, cp, cl)
	case cp != nil:
		k += simdExecRelocAVX2(d, l, tok, ll, offc, raw, esc, m, pos, st, bk, dir, end, cp, cl)
	case c.flat && c.delta:
		k += simdExecEntFlatDeltaAVX2(d, l, tok, ll, offc, raw, esc, m, pos, st, bk, dir, end, cp, cl)
	case c.flat:
		k += simdExecEntFlatAVX2(d, l, tok, ll, offc, raw, esc, m, pos, st, bk, dir, end, cp, cl)
	case c.delta:
		k += simdExecEntDeltaAVX2(d, l, tok, ll, offc, raw, esc, m, pos, st, bk, dir, end, cp, cl)
	default:
		k += simdExecEntAVX2(d, l, tok, ll, offc, raw, esc, m, pos, st, bk, dir, end, cp, cl)
	}
	return k
}
