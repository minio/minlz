import Minlz.Spec.Huffman
/-! # What the encoder of a Huffman block computes

Go code ranks the bytes, splits the ranks at each inner node of the coding tree, and packs those of a flat one. The assembly does the work
on whole vectors, and Go code the rest. What each function has to leave is said here by how the decoder reads it, with the names of
`Minlz/Spec/Huffman.lean`: a bitmap and two children that the decoder merges into what was split, and a region of codes that it unpacks into
what was packed.

This file is trusted: a proof about the assembly says only that it does this. -/
namespace Minlz.Huffman
open Minlz.Block (Byte)

/-- The ranks `r` of the `n` bytes `src`, by the table `s2r`; and `mx`, the largest of them, or 0 if there are none. -/
structure Ranked (s2r src : Nat → Byte) (n : Nat) (r : Nat → Byte) (mx : Nat) : Prop where
  rank : ∀ i, i < n → r i = s2r (src i).toNat
  le : ∀ i, i < n → (r i).toNat ≤ mx
  max : mx = 0 ∨ ∃ i, i < n ∧ (r i).toNat = mx

/-- The `n` ranks `r` are split at `thr`: the bitmap `bm` has a 1 for each that is larger, and those are in `right`, in order. The others are
in `left`, in order, if that is wanted. So the decoder's merge gives `r` back. -/
structure Split (thr n : Nat) (r bm : Nat → Byte) (right left : Option (Nat → Byte)) : Prop where
  bits : ∀ j, j < n → bit bm j = if thr < (r j).toNat then 1 else 0
  right : ∀ f, right = some f → ∀ j, j < n → bit bm j = 1 → f (ones bm j) = r j
  left : ∀ f, left = some f → ∀ j, j < n → bit bm j = 0 → f (j - ones bm j) = r j

/-- Code `j` of `n`, of `d` bits, is rank `j` less `base`. `«at»` says where its bits are, as `vert` and `natural` do. -/
def Packed (out : Nat → Byte) («at» : Nat → Nat → Nat) (d base n : Nat) (r : Nat → Byte) : Prop :=
  ∀ j, j < n → code out («at» j) d = (r j).toNat - base
end Minlz.Huffman
