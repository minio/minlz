import Minlz.Spec.Block
/-! # The steps that decode a Huffman block

Go code reads a pivco block (`SPEC_PIVCO.md`), finds its regions, and writes a list of steps, one for each node of the coding tree and up
to three for a flat one. The assembly runs the list. It checks each step against the buffers itself, so that a wrong list cannot make it
leave them. This file says when a step is fine and which bytes it gives. The section numbers are those of `SPEC_PIVCO.md`.

This file is trusted: a proof about the assembly says only that it does this. -/
namespace Minlz.Huffman
open Minlz.Block (Byte)

/-- A step, with the names of Go's `kernel.Op`: numbers of 1 byte up to `q`, and of 4 bytes from `k` on. -/
structure Op where
  (kind flags d p q k kr bm out l r : Nat)

/-- What stays the same: the block, the lengths of the three buffers, and the value of each rank, if there is a table. -/
structure Prog where
  block : Nat → Byte
  (blockLen arenaLen dstLen : Nat)
  ranks : Option (Nat → Byte)
/-- The scratch buffer for the values of inner nodes, and the output. -/
structure Bufs where
  (arena dst : Nat → Byte)

/-- 128 bytes at the end of the scratch buffer are for reading only. -/
def Prog.room (P : Prog) : Nat := P.arenaLen - 128

/-- 3.2: bit `i`, and how many of the first `n` bits are 1. -/
def bit (f : Nat → Byte) (i : Nat) : Nat := (f (i / 8)).toNat / 2 ^ (i % 8) % 2
def ones (f : Nat → Byte) : Nat → Nat
  | 0 => 0
  | n + 1 => ones f n + bit f n

/-- 3.3: where bit `m` of code `j` is, in blocks of `w` lanes, and in the natural layout. -/
def vert (w d j m : Nat) : Nat :=
  let s := j % (8 * w) / w * d + m
  8 * (j / (8 * w) * (w * d) + s / 8 * w + j % w) + s % 8
def natural (d j m : Nat) : Nat := j * d + m
/-- The number whose bit `m` is bit `at m` of `f`, for `d` bits. -/
def code (f : Nat → Byte) («at» : Nat → Nat) : Nat → Nat
  | 0 => 0
  | d + 1 => code f «at» d + bit f («at» d) * 2 ^ d

/-- The step's region of the block. -/
def Op.region (o : Op) (P : Prog) (i : Nat) : Byte := P.block (o.bm + i)
/-- The value of rank `p` plus `x`. -/
def Op.value (o : Op) (P : Prog) (x : Nat) : Byte := match P.ranks with | some t => t (o.p + x) | none => 0

/-- 5: value `j` that the step gives, from the scratch buffer `a` before it. -/
def Op.val (o : Op) (P : Prog) (a : Nat → Byte) (j : Nat) : Byte :=
  let f := o.region P
  match o.kind with
  /- The next value of the right child or of the left one. -/
  | 0 => if bit f j = 1 then a (o.r + ones f j) else a (o.l + (j - ones f j))
  /- The next value of the right child, or `p`. -/
  | 1 => if bit f j = 1 then a (o.r + ones f j) else BitVec.ofNat 8 o.p
  /- One of two values. -/
  | 2 => BitVec.ofNat 8 (if bit f j = 1 then o.q else o.p)
  /- Flat codes: in blocks of 64 lanes, of 16 lanes, and natural. -/
  | 3 => o.value P (code f (vert 64 o.d j) o.d)
  | 4 => o.value P (code f (vert 16 o.d j) o.d)
  | 5 => o.value P (code f (natural o.d j) o.d)
  /- The values themselves. -/
  | _ => f j

/-- Whether there is a table that has values for all codes of `d` bits. -/
def Op.table (o : Op) (P : Prog) : Prop := P.ranks.isSome ∧ o.p + 2 ^ o.d ≤ 320
/-- When a step is fine: what it reads and writes is inside the buffers, and a bitmap has as many ones as the right child has values. -/
def Op.Fine (o : Op) (P : Prog) : Prop :=
  o.out + o.k ≤ (if o.flags % 2 = 1 then P.dstLen else P.room) ∧
  match o.kind with
  | 0 => o.bm + (o.k + 7) / 8 ≤ P.blockLen ∧ o.l + o.k ≤ P.room ∧ o.r + o.k ≤ P.room ∧ ones (o.region P) o.k = o.kr
  | 1 => o.bm + (o.k + 7) / 8 ≤ P.blockLen ∧ o.r + o.k ≤ P.room ∧ ones (o.region P) o.k = o.kr
  | 2 => o.bm + (o.k + 7) / 8 ≤ P.blockLen
  | 3 => o.k % 512 = 0 ∧ 2 ≤ o.d ∧ o.d ≤ 7 ∧ o.bm + o.k * o.d / 8 ≤ P.blockLen ∧ o.table P
  | 4 => o.k % 128 = 0 ∧ 2 ≤ o.d ∧ o.d ≤ 7 ∧ o.bm + o.k * o.d / 8 ≤ P.blockLen ∧ o.table P
  | 5 => 2 ≤ o.d ∧ o.d ≤ 8 ∧ o.bm + (o.k * o.d + 7) / 8 ≤ P.blockLen ∧ o.table P
  | 6 => o.d = 8 ∧ o.bm + o.k ≤ P.blockLen
  | _ => False
instance (o : Op) (P : Prog) : Decidable (o.table P) := inferInstanceAs (Decidable (_ ∧ _))
instance (o : Op) (P : Prog) : Decidable (o.Fine P) := by
  unfold Op.Fine; refine @instDecidableAnd _ _ inferInstance ?_; split <;> infer_instance

/-- A merge reads its children while it writes, so a child's `n` values at `c` have to be out of the way: apart from the `k` bytes
at `out`, or at their end, where Go code puts the larger child. -/
def Clear (out k c n : Nat) : Prop := c + n ≤ out ∨ out + k ≤ c + n
/-- The step's children are out of the way. -/
def Op.Clear (o : Op) (P : Prog) : Prop :=
  o.flags % 2 = 0 → let n := ones (o.region P) o.k
    (o.kind = 0 → Huffman.Clear o.out o.k o.l (o.k - n) ∧ Huffman.Clear o.out o.k o.r n) ∧ (o.kind = 1 → Huffman.Clear o.out o.k o.r n)

/-- `f` with the `n` bytes `v` at `a`. -/
def write (f : Nat → Byte) (a n : Nat) (v : Nat → Byte) (i : Nat) : Byte := if a ≤ i ∧ i < a + n then v (i - a) else f i
def Op.next (o : Op) (P : Prog) (b : Bufs) : Bufs :=
  if o.flags % 2 = 1 then { b with dst := write b.dst o.out o.k (o.val P b.arena) }
  else { b with arena := write b.arena o.out o.k (o.val P b.arena) }

/-- The buffers after all steps. -/
def run (P : Prog) : List Op → Bufs → Bufs
  | [], b => b
  | o :: l, b => run P l (o.next P b)
/-- The number of the first step that is not fine. -/
def bad (P : Prog) : List Op → Option Nat
  | [] => none
  | o :: l => if o.Fine P then (bad P l).map (· + 1) else some 0

/-! The examples of `SPEC_PIVCO.md`. -/
/-- A.2: the block of `fedcbafeedbeef`, whose ranks are `abcdefg`, by its four nodes: record 3, 2, 1 and 0. -/
def block : List Nat := [0x08, 0x00, 0x03, 0x00, 0x00, 0x85, 0x1B, 0x07, 0xC3, 0x39]
def ex : Prog := ⟨fun i => BitVec.ofNat 8 (block.getD i 0), 10, 28 + 128, 14, some fun i => BitVec.ofNat 8 (0x61 + i)⟩
def steps : List Op := [⟨2, 0, 0, 0x66, 0x67, 3, 0, 4, 5, 0, 0⟩, ⟨1, 0, 0, 0x65, 0, 8, 3, 5, 0, 0, 5⟩, ⟨5, 0, 2, 0, 0, 6, 0, 6, 8, 0, 0⟩,
  ⟨0, 1, 0, 0, 0, 14, 8, 8, 0, 8, 0⟩]
example : bad ex steps = none := by decide
example : (List.range 14).map (run ex steps ⟨fun _ => 0, fun _ => 0⟩).dst =
    [0x66, 0x65, 0x64, 0x63, 0x62, 0x61, 0x66, 0x65, 0x65, 0x64, 0x62, 0x65, 0x65, 0x66].map (BitVec.ofNat 8) := by decide
/-- A.5: code `j` of 128 codes in 16 lanes is `j / 16`. -/
example : (List.range 128).all fun j => code (fun i => BitVec.ofNat 8 ([0x88, 0xC6, 0xFA].getD (i / 16) 0)) (vert 16 3 j) 3 == j / 16 := by decide
end Minlz.Huffman
