//go:build lean

//lean:import Minlz.TCB.HuffmanTree
package tree

import (
	"math/bits"

	"github.com/minio/minlz/internal/pivco"
	"github.com/minio/minlz/internal/pivco/kernel"
)

// This package is only for go2lean, and nothing imports it. The functions here can't be in the package pivco: go2lean doesn't translate a package that uses one whose
// contracts need a Lean module, as these need Minlz/TCB/HuffmanTree.lean, and the package minlz uses pivco.

const MaxCodeLen = pivco.MaxCodeLen

type Table struct {
	lens   [256]uint8
	s2r    [256]uint8           // symbol to rank; 0xFF for unused symbols when nranks < 256
	r2s    [kernel.R2SLen]uint8 // rank to symbol, zero padded
	sched  [255]kernel.Rec      // pre-order schedule
	nsched uint16               // 0 for an invalid table
	nranks uint16               // leaves; 2 for a single-symbol table
}

// chunk is 2^bit same-length symbols under one subtree root at depth.
type chunk struct{ depth, bit, idx uint8 }

// The functions here are parts of Table.build in internal/pivco/table.go: those that make the tree and give each symbol its rank. proofs/check/check.py makes them from build,
// and fails if they differ. What a person has to check is that this means the same:
//   - Code that is not here changes neither the tree nor the ranks: what counts the symbols of each length into h, and what puts them into items. Both are
//     arguments, and nothing is assumed of what is in them.
//   - r2s is left out, as nothing here reads it.
//   - A function that changes an array gets it as a value, and returns it.
//   - An error is the result false.

type open struct {
	self, lrank, rrec, rrank int
	depth                    uint8
	right                    bool
}

// grid is that h has 8 rows of 16 elements.
//
//lean:def h.data.size = 8 ∧ ∀ i : Nat, i < 8 → h.data[i]!.data.size = 16
func grid(h [8][16]uint8) bool { return true }

// counted is that n is how many codes have the lengths below ln, and kraft the sum of 2^(MaxCodeLen-l) over them, of length l.
//
//lean:def count.data.size = 12 ∧ (0 ≤ n.toInt ∧ n.toInt ≤ 2040 * (ln.toInt - 1)) ∧ (0 ≤ kraft.toInt ∧ kraft.toInt ≤ 2088960 * (ln.toInt - 1)) ∧ n.toInt.toNat = Minlz.Huffman.Build.upTo (fun i => count.data[i + 1]!.toNat) (ln.toInt.toNat - 1) ∧ kraft.toInt.toNat = Minlz.Huffman.Build.upTo (fun i => count.data[i + 1]!.toNat * 2 ^ (10 - i)) (ln.toInt.toNat - 1)
func counted(count [MaxCodeLen + 1]uint16, n, kraft, ln int) bool { return true }

// countCopy adds up how many codes have each length.
//
//lean:requires h != nil && grid(*h)
//lean:ensures counted(count, n, kraft, 12)
func countCopy(h *[8][16]uint8) (count [MaxCodeLen + 1]uint16, n, kraft int) {
	//lean:invariant 1 <= ln && ln <= 12 && counted(count, n, kraft, ln)
	//lean:decreases 12 - ln
	for ln := 1; ln <= MaxCodeLen; ln++ {
		c := int(h[0][ln]) + int(h[1][ln]) + int(h[2][ln]) + int(h[3][ln]) +
			int(h[4][ln]) + int(h[5][ln]) + int(h[6][ln]) + int(h[7][ln])
		count[ln] = uint16(c)
		n += c
		kraft += c << (MaxCodeLen - ln)
	}
	return count, n, kraft
}

// whole is that count is of a complete code for at most 256 symbols.
//
//lean:def count.data.size = 12 ∧ Minlz.Huffman.Build.kraft (fun i => count.data[i]!.toNat) = 2 ^ 11 ∧ Minlz.Huffman.Build.codes (fun i => count.data[i]!.toNat) ≤ 256
func whole(count [MaxCodeLen + 1]uint16) bool { return true }

// splitting is that the first nc chunks have the codes of the lengths up to ln, but for the last r of these.
//
//lean:def chunks.data.size = 88 ∧ 0 ≤ nc.toInt ∧ 0 ≤ idx.toInt ∧ Minlz.Huffman.Build.Splitting (fun i => count.data[i]!.toNat) (fun i => ⟨chunks.data[i]!.depth.toNat, chunks.data[i]!.bit.toNat⟩) (fun i => chunks.data[i]!.idx.toNat) nc.toInt.toNat idx.toInt.toNat ln.toNat r.toNat
func splitting(count [MaxCodeLen + 1]uint16, chunks [MaxCodeLen * 8]chunk, nc, idx int, ln uint8, r uint16) bool {
	return true
}

// splitUpTo is that they have those of the lengths below ln.
//
//lean:def chunks.data.size = 88 ∧ 0 ≤ nc.toInt ∧ 0 ≤ idx.toInt ∧ Minlz.Huffman.Build.Splitting (fun i => count.data[i]!.toNat) (fun i => ⟨chunks.data[i]!.depth.toNat, chunks.data[i]!.bit.toNat⟩) (fun i => chunks.data[i]!.idx.toNat) nc.toInt.toNat idx.toInt.toNat (ln.toNat - 1) 0
func splitUpTo(count [MaxCodeLen + 1]uint16, chunks [MaxCodeLen * 8]chunk, nc, idx int, ln uint8) bool {
	return true
}

// sorting is that the first nc chunks are those of a complete code, and the first i of them in order.
//
//lean:def chunks.data.size = 88 ∧ 0 ≤ nc.toInt ∧ nc.toInt ≤ 88 ∧ 0 ≤ i.toInt ∧ Minlz.Huffman.Build.Sorting (fun i => ⟨chunks.data[i]!.depth.toNat, chunks.data[i]!.bit.toNat⟩) (fun i => chunks.data[i]!.idx.toNat) nc.toInt.toNat i.toInt.toNat
func sorting(chunks [MaxCodeLen * 8]chunk, nc, i int) bool { return true }

// shifting is that chunks has those of l, but from j to i-1 each is one place further up, and x, which was chunk i, goes in front of them.
//
//lean:def ∃ l : Slice chunk, sorting l nc i ∧ i.toInt < nc.toInt ∧ 0 ≤ j.toInt ∧ j.toInt ≤ i.toInt ∧ x = l.data[i.toInt.toNat]! ∧ chunks.data.size = 88 ∧ (∀ a : Nat, chunks.data[a]! = if j.toInt.toNat < a ∧ a ≤ i.toInt.toNat then l.data[a - 1]! else l.data[a]!) ∧ ∀ a : Nat, j.toInt.toNat ≤ a → a < i.toInt.toNat → x.depth.toNat < l.data[a]!.depth.toNat
func shifting(chunks [MaxCodeLen * 8]chunk, x chunk, nc, i, j int) bool { return true }

// splitCopy makes chunks of the codes of each length.
//
//lean:requires whole(count)
//lean:ensures sorting(chunks, nc, 1)
func splitCopy(count [MaxCodeLen + 1]uint16) (chunks [MaxCodeLen * 8]chunk, nc int) {
	idx := 0
	//lean:invariant 1 <= ln && ln <= 12 && splitUpTo(count, chunks, nc, idx, ln)
	//lean:decreases 12 - int(ln)
	for ln := uint8(1); ln <= MaxCodeLen; ln++ {
		//lean:invariant splitting(count, chunks, nc, idx, ln, c)
		//lean:decreases int(c)
		for c := count[ln]; c != 0; {
			b := uint8(bits.Len16(c) - 1)
			d := ln
			if b > 0 {
				d = ln - b
			}
			chunks[nc] = chunk{d, b, uint8(idx)}
			nc++
			idx += 1 << b
			c &^= 1 << b
		}
	}
	return chunks, nc
}

// sortCopy sorts the chunks by depth, and keeps the order of those with the same one.
//
//lean:requires sorting(chunks, nc, 1)
//lean:ensures planned(sorted, nc)
func sortCopy(chunks [MaxCodeLen * 8]chunk, nc int) (sorted [MaxCodeLen * 8]chunk) {
	//lean:invariant 1 <= i && i <= nc && sorting(chunks, nc, i)
	//lean:decreases nc - i
	for i := 1; i < nc; i++ {
		x := chunks[i]
		j := i
		//lean:invariant shifting(chunks, x, nc, i, j)
		//lean:decreases j
		for ; j > 0 && chunks[j-1].depth > x.depth; j-- {
			chunks[j] = chunks[j-1]
		}
		chunks[j] = x
	}
	return chunks
}

// planned is that the first nc chunks are those of a complete code, in order.
//
//lean:def chunks.data.size = 88 ∧ 0 ≤ nc.toInt ∧ nc.toInt ≤ 88 ∧ Minlz.Huffman.Build.Planned (fun i => ⟨chunks.data[i]!.depth.toNat, chunks.data[i]!.bit.toNat⟩) (fun i => chunks.data[i]!.idx.toNat) nc.toInt.toNat
func planned(chunks [MaxCodeLen * 8]chunk, nc int) bool { return true }

// treed is that the records are a tree whose leaves are the ranks, and that each symbol has one of these, or none.
//
//lean:def Minlz.Huffman.Build.Tree (fun i => ⟨t.sched.data[i]!.Op.toNat, t.sched.data[i]!.Param.toNat, t.sched.data[i]!.Right.toNat⟩) 0 0 t.nranks.toNat t.nsched.toNat ∧ ∀ i : Nat, i < 256 → t.s2r.data[i]!.toNat < t.nranks.toNat ∨ t.s2r.data[i]!.toNat = 255
func treed(t Table) bool { return true }

// ranked is that each symbol has a rank below r+n, or none.
//
//lean:def t.s2r.data.size = 256 ∧ t.sched.data.size = 255 ∧ ∀ i : Nat, i < 256 → (t.s2r.data[i]!.toNat : Int) < r.toInt + n.toInt ∨ t.s2r.data[i]!.toNat = 255
func ranked(t Table, r, n int) bool { return true }

// ready, placed and walking are how far walkCopy is. ready is about chunk j+a.
//
//lean:def (stack.data.size = 11 ∧ ∀ i : Nat, i < sp.toInt.toNat → 0 ≤ stack.data[i]!.self.toInt ∧ 0 ≤ stack.data[i]!.lrank.toInt ∧ 0 ≤ stack.data[i]!.rrec.toInt ∧ 0 ≤ stack.data[i]!.rrank.toInt) ∧ 0 ≤ sp.toInt ∧ 0 ≤ nrec.toInt ∧ 0 ≤ rank.toInt ∧ 0 ≤ j.toInt ∧ Minlz.Huffman.Build.Ready (fun i => ⟨t.sched.data[i]!.Op.toNat, t.sched.data[i]!.Param.toNat, t.sched.data[i]!.Right.toNat⟩) (fun i => ⟨stack.data[i]!.self.toInt.toNat, stack.data[i]!.lrank.toInt.toNat, stack.data[i]!.rrec.toInt.toNat, stack.data[i]!.rrank.toInt.toNat, stack.data[i]!.right⟩) (fun i => stack.data[i]!.depth.toNat) sp.toInt.toNat nrec.toInt.toNat rank.toInt.toNat depth.toNat (fun i => ⟨chunks.data[i]!.depth.toNat, chunks.data[i]!.bit.toNat⟩) (j.toInt.toNat + a.toInt.toNat)
func ready(t Table, stack [MaxCodeLen]open, sp, nrec, rank int, depth uint8, chunks [MaxCodeLen * 8]chunk, j, a int) bool {
	return true
}

//lean:def (stack.data.size = 11 ∧ ∀ i : Nat, i < sp.toInt.toNat → 0 ≤ stack.data[i]!.self.toInt ∧ 0 ≤ stack.data[i]!.lrank.toInt ∧ 0 ≤ stack.data[i]!.rrec.toInt ∧ 0 ≤ stack.data[i]!.rrank.toInt) ∧ 0 ≤ sp.toInt ∧ 0 ≤ nrec.toInt ∧ 0 ≤ rank.toInt ∧ 0 ≤ j.toInt ∧ Minlz.Huffman.Build.Placed (fun i => ⟨t.sched.data[i]!.Op.toNat, t.sched.data[i]!.Param.toNat, t.sched.data[i]!.Right.toNat⟩) (fun i => ⟨stack.data[i]!.self.toInt.toNat, stack.data[i]!.lrank.toInt.toNat, stack.data[i]!.rrec.toInt.toNat, stack.data[i]!.rrank.toInt.toNat, stack.data[i]!.right⟩) (fun i => stack.data[i]!.depth.toNat) sp.toInt.toNat nrec.toInt.toNat rank.toInt.toNat (fun i => ⟨chunks.data[i]!.depth.toNat, chunks.data[i]!.bit.toNat⟩) j.toInt.toNat
func placed(t Table, stack [MaxCodeLen]open, sp, nrec, rank int, chunks [MaxCodeLen * 8]chunk, j int) bool {
	return true
}

//lean:def (stack.data.size = 11 ∧ ∀ i : Nat, i < sp.toInt.toNat → 0 ≤ stack.data[i]!.self.toInt ∧ 0 ≤ stack.data[i]!.lrank.toInt ∧ 0 ≤ stack.data[i]!.rrec.toInt ∧ 0 ≤ stack.data[i]!.rrank.toInt) ∧ 0 ≤ sp.toInt ∧ 0 ≤ nrec.toInt ∧ 0 ≤ rank.toInt ∧ 0 ≤ j.toInt ∧ Minlz.Huffman.Build.Walking (fun i => ⟨t.sched.data[i]!.Op.toNat, t.sched.data[i]!.Param.toNat, t.sched.data[i]!.Right.toNat⟩) (fun i => ⟨stack.data[i]!.self.toInt.toNat, stack.data[i]!.lrank.toInt.toNat, stack.data[i]!.rrec.toInt.toNat, stack.data[i]!.rrank.toInt.toNat, stack.data[i]!.right⟩) (fun i => stack.data[i]!.depth.toNat) sp.toInt.toNat nrec.toInt.toNat rank.toInt.toNat depth.toNat (fun i => ⟨chunks.data[i]!.depth.toNat, chunks.data[i]!.bit.toNat⟩) nc.toInt.toNat j.toInt.toNat
func walking(t Table, stack [MaxCodeLen]open, sp, nrec, rank int, depth uint8, chunks [MaxCodeLen * 8]chunk, nc, j int) bool {
	return true
}

// sameRecs is that only ranks change.
//
//lean:def t.sched = t0.sched
func sameRecs(t, t0 Table) bool { return true }

// full is that a has its 256 elements.
//
//lean:def a.data.size = 256
func full(a [256]uint8) bool { return true }

// rankCopy gives the n symbols from idx on the ranks from rank on.
//
//lean:requires t != nil && full(items) && 0 <= rank && 0 <= idx && 0 <= n && idx+n <= 256 && rank+n <= 256 && ranked(*t, rank, 0)
//lean:ensures t != nil && ranked(*t, rank, n) && sameRecs(*t, old(*t))
func rankCopy(t *Table, items [256]uint8, idx, n, rank int) {
	//lean:invariant t != nil && 0 <= i && i <= n && ranked(*t, rank, i) && sameRecs(*t, old(*t))
	//lean:decreases n - i
	for i := 0; i < n; i++ {
		s := items[idx+i]
		t.s2r[s] = uint8(rank + i)
	}
}

// pushCopy puts nodes on the stack until the next one has the depth of chunk j.
//
//lean:requires ready(t, stack, sp, nrec, rank, depth, chunks, j, 0) && planned(chunks, nc) && j < nc && sp <= int(chunks[j].depth)
//lean:ensures ready(t, st, q, m, rank, d, chunks, j, 0) && q == int(chunks[j].depth)
func pushCopy(t Table, stack [MaxCodeLen]open, sp, nrec, rank int, depth uint8, chunks [MaxCodeLen * 8]chunk, nc, j int) (st [MaxCodeLen]open, q, m int, d uint8) {
	c := chunks[j]
	//lean:invariant ready(t, stack, sp, nrec, rank, depth, chunks, j, 0) && sp <= int(c.depth) && int(depth) == sp
	//lean:decreases int(c.depth) - int(depth)
	for ; depth < c.depth; depth++ {
		stack[sp] = open{self: nrec, lrank: rank, depth: depth}
		sp++
		nrec++
	}
	return stack, sp, nrec, depth
}

// placeCopy gives chunk j its ranks, and its record if it is not a leaf.
//
//lean:requires t != nil && full(items) && planned(chunks, nc) && ready(*t, stack, sp, nrec, rank, depth, chunks, j, 0) && j < nc && sp == int(chunks[j].depth) && ranked(*t, rank, 0)
//lean:ensures t != nil && placed(*t, stack, sp, m, k, chunks, j) && ranked(*t, k, 0) && k <= 256
func placeCopy(t *Table, stack [MaxCodeLen]open, sp, nrec, rank int, depth uint8, chunks [MaxCodeLen * 8]chunk, nc, j int, items [256]uint8) (m, k int) {
	c := chunks[j]
	if c.bit == 0 {
		s := items[c.idx] // a leaf has no record
		t.s2r[s] = uint8(rank)
		rank++
	} else {
		op := uint8(kernel.KindBoth)
		if c.bit > 1 {
			op = kernel.KindFlat | c.bit<<2
		}
		t.sched[nrec] = kernel.Rec{Op: op, Param: uint8(rank)}
		nrec++
		n := 1 << c.bit
		rankCopy(t, items, int(c.idx), n, rank)
		rank += n
	}
	return nrec, rank
}

// popCopy takes the nodes off the stack that chunk j completes.
//
//lean:requires t != nil && planned(chunks, nc) && placed(*t, stack, sp, nrec, rank, chunks, j) && j < nc && ranked(*t, rank, 0) && rank <= 256
//lean:ensures t != nil && 0 <= q && (q > 0 ==> ready(*t, st, q, nrec, rank, d, chunks, j, 1)) && (q == 0 ==> placed(*t, st, q, nrec, rank, chunks, j)) && ranked(*t, rank, 0) && q <= int(chunks[j].depth)
func popCopy(t *Table, stack [MaxCodeLen]open, sp, nrec, rank int, depth uint8, chunks [MaxCodeLen * 8]chunk, nc, j int) (st [MaxCodeLen]open, q int, d uint8) {
	//lean:invariant t != nil && placed(*t, stack, sp, nrec, rank, chunks, j) && ranked(*t, rank, 0)
	//lean:decreases sp
	for sp > 0 {
		f := stack[sp-1]
		if !f.right {
			stack[sp-1].right, stack[sp-1].rrec, stack[sp-1].rrank = true, nrec, rank
			depth = f.depth + 1
			return stack, sp, depth
		}
		// Only a left child can be a lone leaf: depth d's only singleton chunk is
		// length d's bit-0 chunk, which sorts first among depth-d chunks.
		op := uint8(kernel.KindFull)
		if f.rrec == f.self+1 && f.rrank == f.lrank+1 {
			op = kernel.KindLeafLeft
		}
		t.sched[f.self] = kernel.Rec{Op: op, Param: uint8(f.rrank - 1), Right: uint8(f.rrec - f.self)}
		sp--
	}
	return stack, sp, depth
}

//lean:requires t != nil && full(items) && planned(chunks, nc) && ranked(*t, 0, 0)
//lean:ensures t != nil && treed(*t) && 2 <= t.nranks && t.nranks <= 256
func walkCopy(t *Table, chunks [MaxCodeLen * 8]chunk, nc int, items [256]uint8) {
	var stack [MaxCodeLen]open
	sp, nrec, rank, depth := 0, 0, 0, uint8(0)
	//lean:invariant t != nil && ranked(*t, rank, 0) && walking(*t, stack, sp, nrec, rank, depth, chunks, nc, j) && rank <= 256
	//lean:decreases nc - j
	for j := 0; j < nc; j++ {
		stack, sp, nrec, depth = pushCopy(*t, stack, sp, nrec, rank, depth, chunks, nc, j)
		nrec, rank = placeCopy(t, stack, sp, nrec, rank, depth, chunks, nc, j, items)
		stack, sp, depth = popCopy(t, stack, sp, nrec, rank, depth, chunks, nc, j)
	}
	t.nranks, t.nsched = uint16(rank), uint16(nrec)
}

// sized is that the arrays of t have their lengths.
//
//lean:def t.s2r.data.size = 256 ∧ t.sched.data.size = 255
func sized(t Table) bool { return true }

// unset is that no symbol has a rank.
//
//lean:def r.data.size = 256 ∧ ∀ i : Nat, i < 256 → i < n.toInt.toNat → r.data[i]!.toNat = 255
func unset(r [256]uint8, n int) bool { return true }

// unusedCopy is the value of unusedRanks.
//
//lean:ensures unset(r, 256)
func unusedCopy() (r [256]uint8) {
	//lean:invariant 0 <= i && i <= 256 && unset(r, i)
	//lean:decreases 256 - i
	for i := 0; i < 256; i++ {
		r[i] = 0xFF
	}
	return r
}

// buildCopy makes the tree and the ranks from h, the numbers of codes in 8 parts of the symbols, and items, the symbols by length.
//
//lean:requires t != nil && sized(*t) && h != nil && grid(*h) && full(items)
//lean:ensures t != nil && (good ==> treed(*t) && 2 <= t.nranks && t.nranks <= 256)
func (t *Table) buildCopy(h *[8][16]uint8, items [256]uint8) (good bool) {
	count, n, kraft := countCopy(h)
	zeros := int(h[0][0]) + int(h[1][0]) + int(h[2][0]) + int(h[3][0]) +
		int(h[4][0]) + int(h[5][0]) + int(h[6][0]) + int(h[7][0])
	if n+zeros != 256 {
		return false // lengths 12..15
	}
	if n == 0 {
		return false
	}
	t.s2r = unusedCopy()
	if n == 1 {
		s := items[0]
		t.sched[0] = kernel.Rec{Op: kernel.KindBoth}
		t.s2r[s] = 0
		t.nranks, t.nsched = 2, 1
		return true
	}
	if kraft != 1<<MaxCodeLen {
		return false
	}

	// Each length splits into chunks by the set bits of its count, largest first,
	// taking that length's symbols in order. A count of at most 256 has at most 8 set bits.
	chunks, nc := splitCopy(count)
	// Stable sort by depth; generation order is already nearly sorted.
	chunks = sortCopy(chunks, nc)

	// C dc_gen as a loop: a pre-order walk over the depth-sorted chunks, where each
	// open internal node waits on the stack for its right child. A complete code
	// guarantees that the next chunk is never shallower than the current node.
	walkCopy(t, chunks, nc, items)
	return true
}
