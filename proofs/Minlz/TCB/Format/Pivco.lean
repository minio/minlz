import Minlz.TCB.Format.Tables
/-! # Pivco blocks

Which bytes stand for some values that are coded with a Huffman table: `SPEC_PIVCO.md`, whose section numbers these are.

This file is trusted. -/
namespace Minlz.Fmt
open Minlz.Block (Byte)

/-! ### 2 The coding tree -/
/-- A tree, whose leaves are groups of values. The rank of a value is its place in `vals`. -/
inductive Tree
  | group (vals : List Byte)
  | node (left right : Tree)
def Tree.vals : Tree → List Byte
  | group vs => vs
  | node l r => l.vals ++ r.vals
/-- The groups from left to right, each with its depth, if the tree itself is at depth `d`. -/
def Tree.groups (d : Nat) : Tree → List (Nat × List Byte)
  | group vs => [(d, vs)]
  | node l r => l.groups (d + 1) ++ r.groups (d + 1)

/-- 2.1: the values `vs`, whose codes have length `len`, in groups, for the bits below `b` of their number: the highest one first. -/
def split (len : Nat) : Nat → List Byte → List (Nat × List Byte)
  | 0, _ => []
  | b + 1, vs => if vs.length / 2 ^ b % 2 = 1 then (len - b, vs.take (2 ^ b)) :: split len b (vs.drop (2 ^ b)) else split len b vs
/-- All groups, by length, and then by depth. Those of the same depth stay in the order of their lengths. -/
def byLength (t : Lens) : List (Nat × List Byte) := (List.range' 1 11).flatMap fun len => split len 9 (((List.range 256).filter fun v => t v = len).map byte)
def byDepth (t : Lens) : List (Nat × List Byte) := (List.range 12).flatMap fun d => (byLength t).filter fun g => g.1 = d
/-- 2.2: the tree of a complete code has these groups from left to right, at their depths. There is only one such tree. 2.5: that of a single value is a node with two leaves, both of this value. -/
def Codes (t : Lens) (tr : Tree) : Prop :=
  Complete 11 ((List.range 256).map t) ∧ tr.groups 0 = byDepth t ∨ ∃ v, Single t v ∧ tr = .group [byte v, byte v]

/-! ### 3 The regions -/
/-- 3.2: bits as bytes, the first one lowest. What is left of the last byte is 0. -/
def pack : List Bool → List Byte
  | [] => []
  | b :: l => byte ((List.range 8).map fun i => if (b :: l).getD i false then 2 ^ i else 0).sum :: pack ((b :: l).drop 8)
termination_by l => l.length
decreasing_by simp only [List.length_drop, List.length_cons]; omega
/-- The low `d` bits of a code, the lowest one first. -/
def bitsOf (d c : Nat) : List Bool := (List.range d).map fun m => c.testBit m
/-- 3.3: the first `8 * w` of the codes `c` of `d` bits in lanes: the number that lane `l` holds, and the bytes of the block. -/
def lane (w d : Nat) (c : List Nat) (l : Nat) : Nat := ((List.range 8).map fun s => c.getD (s * w + l) 0 * 2 ^ (d * s)).sum
def lanes (w d : Nat) (c : List Nat) : List Byte := (List.range (w * d)).map fun i => byte (lane w d c (i % w) / 2 ^ (8 * (i / w)))
/-- The codes `c` of `d` bits: blocks of 512 in 64 lanes, blocks of 128 in 16 lanes, and the rest one after the other. -/
def flat (d : Nat) (c : List Nat) : List Byte :=
  let a := c.length / 512
  let r := c.drop (512 * a)
  let b := r.length / 128
  if d = 8 then pack (c.flatMap (bitsOf d)) else
  (List.range a).flatMap (fun i => lanes 64 d (c.drop (512 * i))) ++ (List.range b).flatMap (fun i => lanes 16 d (r.drop (128 * i))) ++
    pack ((r.drop (128 * b)).flatMap (bitsOf d))

/-- 3.1: what a tree stores for the values `xs`. A group of one value stores nothing, one of two values a bitmap, and a larger one the place of each value in the group. An inner node stores
how many values go right, its children, the one with more values first, and a bitmap. If its left child has only one value, that stores nothing, so there is no rule for it here. -/
def Tree.store : Tree → List Byte → List Byte
  | group [_], _ => []
  | group [a, _], xs => pack (xs.map (· ≠ a))
  | group vs, xs => flat vs.length.log2 (xs.map (vs.idxOf ·))
  | node l r, xs =>
    if xs = [] then [] else
    let right := xs.filter (· ∈ r.vals)
    let left := xs.filter (· ∉ r.vals)
    le 2 right.length ++ (if left.length < right.length then r.store right ++ l.store left else l.store left ++ r.store right) ++ pack (xs.map (· ∈ r.vals))

/-- `data` is the block of the values `xs`, coded with the table `t`. The block doesn't say how many there are (1.1). -/
def Pivco (t : Lens) (xs data : List Byte) : Prop :=
  1 ≤ xs.length ∧ xs.length ≤ 65535 ∧ (∀ x ∈ xs, t x.toNat ≠ 0) ∧ ∃ tr, Codes t tr ∧ data = tr.store xs

/-! The examples of appendix A. -/
def exLens : Lens := fun v => if v = 0x65 then 2 else if 0x61 ≤ v ∧ v ≤ 0x67 then 3 else 0
def exTree : Tree := .node (.group [0x61, 0x62, 0x63, 0x64]) (.node (.group [0x65]) (.group [0x66, 0x67]))
example : exTree.store ("fedcbafeedbeef".toList.map (byte ·.toNat)) = [0x08, 0x00, 0x03, 0x00, 0x00, 0x85, 0x1B, 0x07, 0xC3, 0x39] := by decide +kernel
example : exTree.store ("eee".toList.map (byte ·.toNat)) = [0x03, 0, 0, 0, 0, 0x07] := by decide +kernel
example : exTree.store ("abba".toList.map (byte ·.toNat)) = [0, 0, 0x14, 0] := by decide +kernel
example : Tree.store (.group [0x78, 0x78]) (List.replicate 11 0x78) = [0, 0] := by decide +kernel
example : Tree.store (.group ("abcdefgh".toList.map (byte ·.toNat))) ((List.range 130).map fun i => byte (0x61 + i / 16 % 8)) =
    List.replicate 16 0x88 ++ List.replicate 16 0xC6 ++ List.replicate 16 0xFA ++ [0] := by decide +kernel
end Minlz.Fmt
