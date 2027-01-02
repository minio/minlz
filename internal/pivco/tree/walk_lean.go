//go:build lean

package tree

import "github.com/minio/minlz/internal/pivco/kernel"

// encodeCopy and nodeCopy are parts of Encoder.Encode and encWalk.node in internal/pivco/encode.go: those that decide which ranks each call of the kernels gets. proofs/check/check.py
// makes them from these, and fails if they differ. What a person has to check is that this means the same:
//   - What writes to the block, and the bitmaps, are left out. They change no ranks.
//   - A kernel that splits ranks returns both sides here. In Go they are parts of ranks and of tmp. The calls for the two children get parts of memory that don't
//     overlap: a call changes only the ranks that it gets, and what is behind the right ones in tmp.

// within is that each of the first n ranks is one of those that record rec codes.
//
//lean:def 0 ≤ rec.toInt ∧ 0 ≤ n.toInt ∧ n.toInt ≤ ranks.data.size ∧ t.nsched.toNat ≤ 255 ∧ t.sched.data.size = 255 ∧ ∃ lo hi e, hi ≤ 256 ∧ e ≤ t.nsched.toNat ∧ Minlz.Huffman.Build.Tree (fun i => ⟨t.sched.data[i]!.Op.toNat, t.sched.data[i]!.Param.toNat, t.sched.data[i]!.Right.toNat⟩) rec.toInt.toNat lo hi e ∧ ∀ i : Nat, i < n.toInt.toNat → lo ≤ ranks.data[i]!.toNat ∧ ranks.data[i]!.toNat < hi
func within(t Table, rec int, ranks []byte, n int) bool { return true }

// fit is that each of the first n ranks is at least base, and less than base+2^d.
//
//lean:def 2 ≤ d.toNat ∧ d.toNat ≤ 8 ∧ 0 ≤ n.toInt ∧ n.toInt ≤ ranks.data.size ∧ ∀ i : Nat, i < n.toInt.toNat → base.toNat ≤ ranks.data[i]!.toNat ∧ ranks.data[i]!.toNat < base.toNat + 2 ^ d.toNat
func fit(ranks []byte, n int, d, base uint8) bool { return true }

// above is that the first m of right are some of the first n ranks, and larger than thr, and below the same for those that are not.
//
//lean:def 0 ≤ m.toInt ∧ m.toInt ≤ right.data.size ∧ ∀ i : Nat, i < m.toInt.toNat → thr.toNat < right.data[i]!.toNat ∧ ∃ j : Nat, j < n.toInt.toNat ∧ right.data[i]! = ranks.data[j]!
func above(right []byte, m int, ranks []byte, n int, thr uint8) bool { return true }

//lean:def m.toInt ≤ n.toInt ∧ n.toInt - m.toInt ≤ left.data.size ∧ ∀ i : Nat, i < (n.toInt - m.toInt).toNat → left.data[i]!.toNat ≤ thr.toNat ∧ ∃ j : Nat, j < n.toInt.toNat ∧ left.data[i]! = ranks.data[j]!
func below(left []byte, m int, ranks []byte, n int, thr uint8) bool { return true }

// partCopy stands for the kernels PartFull and PartRight. The second leaves out left.
//
//lean:trusted
//lean:requires 0 <= n && n <= len(ranks)
//lean:ensures above(right, nr, ranks, n, thr) && below(left, nr, ranks, n, thr)
func partCopy(ranks []byte, n int, thr uint8) (left, right []byte, nr int) { return nil, nil, 0 }

// packCopy stands for the kernel Pack.
//
//lean:trusted
//lean:requires fit(ranks, n, d, base)
//lean:ensures true
func packCopy(ranks []byte, n int, d, base uint8) {}

// ranksOf is that ranks has the rank of each symbol of src, of which mx is the largest.
//
//lean:def ranks.data.size = src.data.size ∧ ∀ i : Nat, i < src.data.size → ranks.data[i]! = s2r.data[src.data[i]!.toNat]! ∧ ranks.data[i]!.toNat ≤ mx.toNat
func ranksOf(ranks, src []byte, s2r [256]uint8, mx uint8) bool { return true }

// gatherCopy stands for the kernel Gather.
//
//lean:trusted
//lean:ensures ranksOf(ranks, src, s2r, mx)
func gatherCopy(src []byte, s2r [256]uint8) (ranks []byte, mx uint8) { return nil, 0 }

//lean:requires t != nil && within(*t, rec, ranks, n)
//lean:decreases 255 - rec
func nodeCopy(t *Table, rec int, ranks []byte, n int) {
	if n == 0 {
		return
	}
	r := t.sched[rec]
	kind := r.Kind()
	if kind == kernel.KindFlat {
		d := r.FlatDepth()
		packCopy(ranks, n, d, r.Param)
		return
	}
	if kind != kernel.KindBoth {
		left, tmp, nr := partCopy(ranks, n, r.Param)
		nl, right := n-nr, rec+int(r.Right)
		switch {
		case kind == kernel.KindLeafLeft:
			nodeCopy(t, rec+1, tmp, nr)
		case nr > nl:
			nodeCopy(t, right, tmp, nr)
			nodeCopy(t, rec+1, left, nl)
		default:
			nodeCopy(t, rec+1, left, nl)
			nodeCopy(t, right, tmp, nr)
		}
	}
}

// built, with treed, is that t is what buildCopy leaves if it accepts the lengths. SetLengths sets nsched to 0, and only build sets it after that, if it accepts them.
// So both hold if t.valid does.
//
//lean:def t.sched.data.size = 255 ∧ t.nranks.toNat ≤ 256
func built(t Table) bool { return true }

//lean:requires t != nil && built(*t) && treed(*t)
func encodeCopy(src []byte, t *Table) (good bool) {
	ranks, mx := gatherCopy(src, t.s2r)
	// Unused symbols map to rank 0xFF, which is a real rank only in a full table.
	if mx == 0xFF && t.nranks < 256 {
		return false
	}
	nodeCopy(t, 0, ranks, len(src))
	return true
}
