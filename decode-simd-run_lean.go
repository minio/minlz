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

//go:build lean

package minlz

// go2lean reads this file in place of decode-simd-run_amd64.go and decode-simd-run_arm64.go: it can't read functions that give a chunk to
// assembly, which could store any address there. The contracts are what the theorems of the assembly say, and the bodies only change what the
// assembly changes.

// simdCounts gives one answer or the other, which depends on the CPU.
//
//lean:trusted
func simdCounts() bool { return true }

// The functions that count give a chunk the counts of its streams, one after another.
//
//lean:trusted
//lean:requires c != nil
//lean:ensures ranTok(c, old(c))
func simdCountTok(c *simdChunk) { c.cOut++; c.cLit++; c.cOff++; c.cEsc++; c.counted++ }

//lean:trusted
//lean:requires c != nil
//lean:ensures ranLL(c, old(c))
func simdCountLL(c *simdChunk) { c.cEsc++; c.cLLEsc++; c.cSumLL++; c.counted++ }

//lean:trusted
//lean:requires c != nil
//lean:ensures ranOffc(c, old(c))
func simdCountOffc(c *simdChunk) { c.cBits++; c.counted++ }

//lean:trusted
//lean:requires c != nil
//lean:ensures ranEsc(c, old(c))
func simdCountEsc(c *simdChunk) { c.cSumEsc++; c.counted++ }

// simdRunChunk runs operations of c from k0 on: Pre and Done of proofs/Minlz/Simd/RunAbi.lean.
//
//lean:trusted
//lean:requires c != nil && lastOk(st) && counted(c) && valid(c) && plain(c) && padded(c) && 0 <= k0 && k0 <= len(c.tok) && (c.counted == 15 ==> tallied(c))
//lean:requires 0 < len(dst) && 0 <= st[1] && st[1] <= len(lits) && (c.delta && st[0] == 0 ==> dst[0] == 0)
//lean:ensures len(dst) == len(old(dst)) && lastOk(st) && recut(c, old(c))
//lean:ensures result == -1 && moved(st, old(st), c, 0, 0) || k0 <= result && result <= len(c.tok) && st[0] <= len(dst) && moved(st, old(st), c, k0, result) && (result == len(c.tok) || at(c, result, c.cut))
func simdRunChunk(dst, lits []byte, c *simdChunk, k0 int, st *[4]int) int {
	dst[0] = lits[0]
	c.cut[0]++
	st[0]++
	return k0
}

// simdEntStats counts what the tokens of a block with a phrase book use.
//
//lean:trusted
//lean:requires len(tok) <= simdMaxChunk
//lean:ensures same(tok, old(tok)) && (ok ==> tokens(tok)) && (tokens(tok) ==> ok && tokCounts(tok, out, nLit, nOff, nEsc) && entCounts(tok, nEnt, bits))
func simdEntStats(tok []byte) (out, nLit, nOff, nEsc, nEnt, bits int, ok bool) {
	return len(tok), 0, 0, 0, 0, 0, false
}

// simdExecEnt runs operations k to n of c, or up to position stop.
//
//lean:trusted
//lean:requires c != nil && lastOk(st) && counted(c) && valid(c) && padded(c) && booked(book, c) && 0 <= k && k <= n && n <= len(c.tok) && at(c, k, cur)
//lean:requires len(cont) <= st[0] && st[0] <= len(cont)+len(dst) && 0 <= st[1] && st[1]+readTo(c, n)-readTo(c, k)+simdPad <= len(lits) && st[3] == 0
//lean:ensures len(dst) == len(old(dst)) && k <= result0 && result0 <= n
//lean:ensures four(st) && (st[3] == 0 ==> lastOk(st) && movedEnt(st, old(st), c, k, result0) && st[0] <= len(cont)+len(dst) && at(c, result0, result1) && (result0 == n || st[0] >= stop))
func simdExecEnt(dst, cont, lits []byte, c *simdChunk, book *dictPhrases, k, n int, cur [4]int, stop int, st *[4]int) (int, [4]int) {
	dst[0] = lits[0]
	st[0]++
	return k, cur
}
