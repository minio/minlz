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

// decodeBlockAsm here is generated: it is lowered to arm64 from the same avo
// program that produces the amd64 decoder, and it replaced a hand-written
// arm64 decoder that it outperformed. See asm_arm64.s.

//go:build arm64 && !appengine && !noasm && gc && !purego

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

// simdOffTabNEON is simdOffTab laid out for simdExecNEON: the mask of the raw bits in the
// low 32 bits, the number of raw bits in bits 32-39 and the base offset in the top 24 bits.
// Symbol 0 decodes to offset 0 with no raw bits: the batched loops give it to repeats,
// which keep the last offset. The other loops ignore the symbol of a repeat.
var simdOffTabNEON [256]uint64

// The init function in decode-simd.go, which fills simdOffTab, runs first: Go runs those of a
// package in the order of the file names.
func init() {
	//lean:invariant len(simdOffTabNEON) == 256
	for s, v := range simdOffTab {
		if s > 0 {
			nb := uint64(v >> 24)
			simdOffTabNEON[s] = 1<<nb - 1 | nb<<32 | uint64(v&0xffffff)<<40
		}
	}
}

// simdBatchNEON selects the batched operation loops, which expand the literal lengths and
// offset symbols of 8 operations at a time. They read up to 7 tokens past n, and 8 bytes past
// the literal lengths and offset symbols they use.
var simdBatchNEON = true

// simdExec runs the first n operations of c. See simdExecGo.
//
//lean:trusted
//lean:requires c != nil && lastOk(st) && counted(c) && valid(c) && plain(c) && padded(c) && !c.flat && 0 < n && n <= len(c.tok)
//lean:requires 0 <= st[0] && st[0]+lenTo(c, n)+simdSlack <= len(dst) && 0 <= st[1] && st[1]+readTo(c, n)+simdPad <= len(lits) && (st[0] == 0 ==> dst[0] == 0 && litsTo(c, 1) == 1)
//lean:ensures len(dst) == len(old(dst)) && same(lits, old(lits)) && kept(c, old(c)) && lastOk(st) && moved(st, old(st), c, 0, n)
func simdExec(dst, lits []byte, c *simdChunk, n int, st *[4]int) {
	switch {
	case !cpu.NEON:
		simdExecGo(dst, lits, c, n, st)
	case simdBatchNEON && c.delta:
		simdExecBatchDeltaNEON(&dst[0], &lits[0], &c.tok[0], &c.ll[0], &c.offc[0], &c.raw[0], &c.esc[0], n, st)
	case simdBatchNEON:
		simdExecBatchNEON(&dst[0], &lits[0], &c.tok[0], &c.ll[0], &c.offc[0], &c.raw[0], &c.esc[0], n, st)
	case c.delta:
		simdExecDeltaNEON(&dst[0], &lits[0], &c.tok[0], &c.ll[0], &c.offc[0], &c.raw[0], &c.esc[0], n, st)
	default:
		simdExecNEON(&dst[0], &lits[0], &c.tok[0], &c.ll[0], &c.offc[0], &c.raw[0], &c.esc[0], n, st)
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
	case !cpu.NEON:
		simdExecFlatGo(dst, lits, c, k0, k, cur, st)
	case simdBatchNEON && c.delta:
		simdExecBatchFlatDeltaNEON(&dst[0], &lits[0], tok, ll, offc, &c.raw[0], esc, n, cur[3], st)
	case simdBatchNEON:
		simdExecBatchFlatNEON(&dst[0], &lits[0], tok, ll, offc, &c.raw[0], esc, n, cur[3], st)
	case c.delta:
		simdExecFlatDeltaNEON(&dst[0], &lits[0], tok, ll, offc, &c.raw[0], esc, n, cur[3], st)
	default:
		simdExecFlatNEON(&dst[0], &lits[0], tok, ll, offc, &c.raw[0], esc, n, cur[3], st)
	}
}

// simdExecFlatNEON is simdExecNEON for chunks with the no-overlap flag, from bit pos of raw.
// Their matches must start at position 32 or later.
//
//go:noescape
func simdExecFlatNEON(dst, lits, tok, ll, offc, raw, esc *byte, n, pos int, st *[4]int)

// simdExecFlatDeltaNEON is simdExecFlatNEON for chunks with delta literals.
//
//go:noescape
func simdExecFlatDeltaNEON(dst, lits, tok, ll, offc, raw, esc *byte, n, pos int, st *[4]int)

// simdExecNEON runs the first n operations of a chunk. st holds the output position,
// the literal position, the repeat offset and an error flag.
//
//go:noescape
func simdExecNEON(dst, lits, tok, ll, offc, raw, esc *byte, n int, st *[4]int)

// simdExecDeltaNEON is simdExecNEON for chunks with delta literals.
//
//go:noescape
func simdExecDeltaNEON(dst, lits, tok, ll, offc, raw, esc *byte, n int, st *[4]int)

// simdExecBatchNEON is simdExecNEON with the batched loop. See simdBatchNEON.
//
//go:noescape
func simdExecBatchNEON(dst, lits, tok, ll, offc, raw, esc *byte, n int, st *[4]int)

// simdExecBatchDeltaNEON is simdExecDeltaNEON with the batched loop.
//
//go:noescape
func simdExecBatchDeltaNEON(dst, lits, tok, ll, offc, raw, esc *byte, n int, st *[4]int)

// simdExecBatchFlatNEON is simdExecFlatNEON with the batched loop.
//
//go:noescape
func simdExecBatchFlatNEON(dst, lits, tok, ll, offc, raw, esc *byte, n, pos int, st *[4]int)

// simdExecBatchFlatDeltaNEON is simdExecFlatDeltaNEON with the batched loop.
//
//go:noescape
func simdExecBatchFlatDeltaNEON(dst, lits, tok, ll, offc, raw, esc *byte, n, pos int, st *[4]int)

// simdTokStatsAsm returns the statistics of a prefix of tok, and its length. See simdTokStats.
//
//lean:trusted
func simdTokStatsAsm(tok []byte) (out, nLit, nRep, nEsc, n int, ok bool) {
	if n = len(tok) &^ 15; !cpu.NEON || n == 0 {
		return 0, 0, 0, 0, 0, true
	}
	out, nLit, nRep, nEsc, ok = simdTokStatsNEON(&tok[0], n)
	return out, nLit, nRep, nEsc, n, ok
}

// simdLLStatsAsm returns the statistics of a prefix of ll, and its length. See simdLLStats.
//
//lean:trusted
func simdLLStatsAsm(ll []byte) (sum, nEsc, n int, ok bool) {
	if n = len(ll) &^ 15; !cpu.NEON || n == 0 {
		return 0, 0, 0, true
	}
	sum, nEsc, ok = simdLLStatsNEON(&ll[0], n)
	return sum, nEsc, n, ok
}

// simdOffStatsAsm returns the raw bits of a prefix of offc, and its length. See simdOffStats.
//
//lean:trusted
func simdOffStatsAsm(offc []byte) (bits, n int, ok bool) {
	if n = len(offc) &^ 15; !cpu.NEON || n == 0 {
		return 0, 0, true
	}
	bits, ok = simdOffStatsNEON(&offc[0], n)
	return bits, n, ok
}

// simdTokStatsNEON returns the token statistics of n bytes, a multiple of 16 above 0.
//
//go:noescape
func simdTokStatsNEON(b *byte, n int) (out, lit, rep, esc int, ok bool)

// simdLLStatsNEON returns the sum of n bytes, a multiple of 16 above 0, and how many are 33.
// ok is false if a byte is outside 1-33.
//
//go:noescape
func simdLLStatsNEON(b *byte, n int) (sum, esc int, ok bool)

// simdOffStatsNEON returns the raw bits of the offset symbols of n bytes, a multiple of 16 above 0.
// ok is false if a byte is outside 1-175.
//
//go:noescape
func simdOffStatsNEON(b *byte, n int) (bits int, ok bool)

// simdEntStatsAsm returns the statistics of a prefix of tok, the tokens of a chunk of a block of type 4,
// and its length. See simdEntStats.
//
//lean:trusted
func simdEntStatsAsm(tok []byte) (out, nLit, nOff, nEsc, nEnt, bits, n int, ok bool) {
	if n = len(tok) &^ 15; !cpu.NEON || n == 0 {
		return 0, 0, 0, 0, 0, 0, 0, true
	}
	codes, lit, rep, nEsc, nEnt, entc, ok := simdEntStatsNEON(&tok[0], n)
	return codes - entc, lit >> 1, n - rep - nEnt, nEsc, nEnt, entc - 34*nEnt, n, ok
}

// simdEntStatsNEON returns the statistics of n tokens, a multiple of 16 above 0, of a block of type 4:
// the sum of the match length codes, how many tokens have the literal bit (counted 2 times) and the repeat bit,
// how many have code 33 and entry codes, and the sum of the entry codes. ok is false for tokens above 199,
// and for entry tokens with bit 0 set.
//
//go:noescape
func simdEntStatsNEON(b *byte, n int) (codes, lit, rep, esc, ent, entc int, ok bool)

// simdEntAsm runs operations k to n of c, from stream positions cur, with the loops for chunks with entries of book,
// or with the content cont in place, and returns where they stopped: before an operation that could write at
// position end or later. It runs none without NEON. See simdExecEnt.
//
//lean:trusted
//lean:requires c != nil && lastOk(st) && counted(c) && valid(c) && padded(c) && booked(book, c) && 0 <= k && k <= n && n <= len(c.tok) && at(c, k, cur)
//lean:requires 0 < st[0] && (c.flat ==> simdMaxLen <= st[0]) && len(cont) <= st[0] && st[0] <= len(cont)+len(dst) && 0 <= st[1] && st[1]+readTo(c, n)-readTo(c, k)+simdPad <= len(lits)
//lean:requires st[3] == 0 && simdPad <= len(dst) && 0 <= end && (end <= len(cont)+len(dst) || end == simdUnlimited && within(c, st, k, n, cont, dst))
//lean:ensures len(dst) == len(old(dst)) && same(cont, old(cont)) && same(lits, old(lits)) && kept(c, old(c)) && keptBook(book, old(book)) && k <= result && result <= n
//lean:ensures four(st) && (st[3] == 0 ==> lastOk(st) && movedEnt(st, old(st), c, k, result) && st[0] <= len(cont)+len(dst) && (end == simdUnlimited ==> result == n || result == k && movedEnt(st, old(st), c, k, k)))
func simdEntAsm(dst, cont, lits []byte, c *simdChunk, book *dictPhrases, k, n int, cur [4]int, end int, st *[4]int) int {
	if !cpu.NEON || k >= n {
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
	case cp != nil && c.flat && c.delta:
		k += simdExecRelocFlatDeltaNEON(d, l, tok, ll, offc, raw, esc, m, pos, st, bk, dir, end, cp, cl)
	case cp != nil && c.flat:
		k += simdExecRelocFlatNEON(d, l, tok, ll, offc, raw, esc, m, pos, st, bk, dir, end, cp, cl)
	case cp != nil && c.delta:
		k += simdExecRelocDeltaNEON(d, l, tok, ll, offc, raw, esc, m, pos, st, bk, dir, end, cp, cl)
	case cp != nil:
		k += simdExecRelocNEON(d, l, tok, ll, offc, raw, esc, m, pos, st, bk, dir, end, cp, cl)
	case c.flat && c.delta:
		k += simdExecEntFlatDeltaNEON(d, l, tok, ll, offc, raw, esc, m, pos, st, bk, dir, end, cp, cl)
	case c.flat:
		k += simdExecEntFlatNEON(d, l, tok, ll, offc, raw, esc, m, pos, st, bk, dir, end, cp, cl)
	case c.delta:
		k += simdExecEntDeltaNEON(d, l, tok, ll, offc, raw, esc, m, pos, st, bk, dir, end, cp, cl)
	default:
		k += simdExecEntNEON(d, l, tok, ll, offc, raw, esc, m, pos, st, bk, dir, end, cp, cl)
	}
	return k
}

// simdExecEntNEON runs up to n operations of a chunk with entries of the phrase book of a block of type 4,
// from bit pos of raw, and returns how many it ran. It stops before an operation that could write at position
// end or later. Entry e is the dir[e]>>24 bytes at book[dir[e]&(1<<24-1)]. cont and cl are not used.
// st holds the output position, the literal position, the repeat offset and an error flag.
//
//go:noescape
func simdExecEntNEON(dst, lits, tok, ll, offc, raw, esc *byte, n, pos int, st *[4]int, book *byte, dir *[65536]uint32, end int, cont *byte, cl int) int

// simdExecEntDeltaNEON is simdExecEntNEON for chunks with delta literals.
//
//go:noescape
func simdExecEntDeltaNEON(dst, lits, tok, ll, offc, raw, esc *byte, n, pos int, st *[4]int, book *byte, dir *[65536]uint32, end int, cont *byte, cl int) int

// simdExecEntFlatNEON is simdExecEntNEON for chunks with the no-overlap flag, whose operations must start at
// position 32 or later.
//
//go:noescape
func simdExecEntFlatNEON(dst, lits, tok, ll, offc, raw, esc *byte, n, pos int, st *[4]int, book *byte, dir *[65536]uint32, end int, cont *byte, cl int) int

// simdExecEntFlatDeltaNEON is simdExecEntFlatNEON for chunks with delta literals.
//
//go:noescape
func simdExecEntFlatDeltaNEON(dst, lits, tok, ll, offc, raw, esc *byte, n, pos int, st *[4]int, book *byte, dir *[65536]uint32, end int, cont *byte, cl int) int

// simdExecRelocNEON is simdExecEntNEON for any chunk of a block whose content of cl bytes stays at cont, with
// 64 readable bytes after it: dst is the output, which starts at position cl.
//
//go:noescape
func simdExecRelocNEON(dst, lits, tok, ll, offc, raw, esc *byte, n, pos int, st *[4]int, book *byte, dir *[65536]uint32, end int, cont *byte, cl int) int

// simdExecRelocDeltaNEON is simdExecRelocNEON for chunks with delta literals.
//
//go:noescape
func simdExecRelocDeltaNEON(dst, lits, tok, ll, offc, raw, esc *byte, n, pos int, st *[4]int, book *byte, dir *[65536]uint32, end int, cont *byte, cl int) int

// simdExecRelocFlatNEON is simdExecRelocNEON for chunks with the no-overlap flag.
//
//go:noescape
func simdExecRelocFlatNEON(dst, lits, tok, ll, offc, raw, esc *byte, n, pos int, st *[4]int, book *byte, dir *[65536]uint32, end int, cont *byte, cl int) int

// simdExecRelocFlatDeltaNEON is simdExecRelocFlatNEON for chunks with delta literals.
//
//go:noescape
func simdExecRelocFlatDeltaNEON(dst, lits, tok, ll, offc, raw, esc *byte, n, pos int, st *[4]int, book *byte, dir *[65536]uint32, end int, cont *byte, cl int) int
