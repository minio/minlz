import Minlz.TCB.Format.Ops
/-! # Numbers and Huffman tables

Sections 2.1, 2.3 and 4.2 and appendix A of `SPEC_SIMD.md`, and 2.4 of `SPEC_DICT.md`.

This file is trusted. -/
namespace Minlz.Fmt
open Minlz.Block (Byte)

/-! ### 2.1 Varints -/
/-- 7 bits in each byte, the low ones first. The top bit says that another byte follows. -/
inductive Digits : List Byte → Nat → Prop
  | last {b : Byte} : b.toNat < 128 → Digits [b] b.toNat
  | more {b : Byte} {l v} : 128 ≤ b.toNat → Digits l v → Digits (b :: l) (b.toNat - 128 + 128 * v)
/-- An unsigned varint. It doesn't have to be the shortest one. -/
def Varint (l : List Byte) (v : Nat) : Prop := Digits l v ∧ l.length ≤ 10 ∧ v < 2 ^ 64
def Reverse (l : List Byte) (v : Nat) : Prop := Varint l.reverse v

/-! ### 2.3 Huffman tables -/
/-- The length of the code of each value, or 0 if it has none. -/
abbrev Lens := Nat → Nat
/-- The sum of `2^(most - length)` over the codes, times whatever `l` has of each length. -/
def weight (most : Nat) (l : List Nat) : Nat := (l.map fun n => if n = 0 then 0 else 2 ^ (most - n)).sum
/-- Codes of these lengths are complete, and none is longer than `most`. -/
def Complete (most : Nat) (l : List Nat) : Prop := (∀ n ∈ l, n ≤ most) ∧ weight most l = 2 ^ most
/-- Only `v` has a code, of length 1. -/
def Single (t : Lens) (v : Nat) : Prop := v < 256 ∧ t = fun u => if u = v then 1 else 0

/-- 4.2: the streams that can be coded, and the literals. -/
inductive Kind | tok | ll | sym | esc | lit
/-- The values that a stream may have. `ent` is whether the block is of type 4: 2.4 of `SPEC_DICT.md` adds the tokens from 136 on, without the odd ones. -/
def Kind.InRange (ent : Bool) : Kind → Nat → Prop
  | tok, v => v ≤ 135 ∨ ent = true ∧ v ≤ 199 ∧ v % 2 = 0
  | ll, v => 1 ≤ v ∧ v ≤ 33
  | sym, v => 1 ≤ v ∧ v ≤ 175
  | _, v => v ≤ 255
instance {ent k v} : Decidable (Kind.InRange ent k v) := by cases k <;> unfold Kind.InRange <;> infer_instance
/-- How many lengths a table of code lengths stores: from value 0 to the highest one. -/
def Kind.count (ent : Bool) : Kind → Nat
  | tok => if ent then 200 else 136
  | ll => 34
  | sym => 176
  | _ => 256

/-- A table that a stream may use. -/
structure Good (ent : Bool) (k : Kind) (t : Lens) : Prop where
  code : Complete 11 ((List.range 256).map t) ∨ ∃ v, Single t v
  range : ∀ v, t v ≠ 0 → k.InRange ent v

/-- Two lengths in each byte, the low 4 bits first. -/
def nibble (b : List Byte) (i : Nat) : Nat := (b.getD (i / 2) 0).toNat / 16 ^ (i % 2) % 16

/-- Appendix A: a class layout, of the values from `lo` to `hi` in `n` classes. -/
structure Layout where
  (lo hi n : Nat)
  cls : Nat → Nat
/-- The values in the class of `v`. -/
def Layout.same (l : Layout) (v : Nat) : List Nat := (List.range' l.lo (l.hi + 1 - l.lo)).filter fun u => l.cls u = l.cls v
/-- The in-class length: a class of `n` values has a complete code of `k` or `k + 1` bits, with `k = floor(log2 n)`, of which the first `2^(k+1) - n` values get `k`. -/
def Layout.inner (l : Layout) (v : Nat) : Nat :=
  let n := (l.same v).length
  let k := n.log2
  if ((l.same v).filter (· < v)).length < 2 ^ (k + 1) - n then k else k + 1

/-- Classes of values next to each other, given the last value of each. -/
def bounds (last : List Nat) (v : Nat) : Nat := (last.filter (· < v)).length
def llLayout : Layout := ⟨1, 33, 11, bounds [1, 2, 3, 4, 6, 8, 12, 16, 24, 32, 33]⟩
def escLayout : Layout := ⟨0, 255, 16, bounds [0, 1, 2, 4, 6, 10, 14, 22, 30, 46, 62, 94, 126, 190, 254, 255]⟩
/-- A.3: symbols 1, 2-3, 4-7 and 8-15, and then 8 in each class. -/
def symLayout : Layout := ⟨1, 175, 24, fun s => if s < 16 then s.log2 else (s + 16) / 8⟩
/-- A.5 -/
def litClass (b : Nat) : Nat :=
  if b = 0 then 0
  else if b = 0x09 ∨ b = 0x0A ∨ b = 0x0D then 1
  else if b < 0x20 ∨ b = 0x7F then 2
  else if b = 0x20 then 3
  else if 0x30 ≤ b ∧ b ≤ 0x39 then 4
  else if b ∈ "aeinorst".toList.map Char.toNat then 5
  else if 0x61 ≤ b ∧ b ≤ 0x7A then 6
  else if 0x41 ≤ b ∧ b ≤ 0x5A then 7
  else if b ∈ "\",-./:_".toList.map Char.toNat then 8
  else if b ≤ 0x7E then 9
  else if b ≤ 0xBF then 10
  else if 0xC2 ≤ b ∧ b ≤ 0xF4 then 11
  else 12
def litLayout : Layout := ⟨0, 255, 13, litClass⟩
/-- A.6: by the distance from 0. -/
def deltaLayout : Layout := ⟨0, 255, 9, fun b => let d := min b (256 - b); if d = 0 then 0 else 1 + d.log2⟩
/-- A.4, and 2.4 of `SPEC_DICT.md`: the groups of match length codes, with those of entry codes in a block of type 4. -/
def groupLayout (ent : Bool) : Layout :=
  if ent then ⟨0, 49, 18, bounds [0, 3, 4, 5, 6, 7, 8, 10, 12, 16, 24, 31, 32, 33, 37, 41, 45, 49]⟩
  else ⟨0, 33, 14, bounds [0, 3, 4, 5, 6, 7, 8, 10, 12, 16, 24, 31, 32, 33]⟩
/-- Which of the flag codes a match length code uses. -/
def flagCode (ml : Nat) : Nat := if ml ≤ 31 then 0 else if ml ≤ 33 then 1 else 2

/-- The length of a code of parts with these lengths: a part of length 0 means that there is no code. -/
def joined (a inner b : Nat) : Nat := if a = 0 ∨ b = 0 then 0 else a + inner + b
/-- The code lengths that class lengths give. -/
def Layout.lens (l : Layout) (b : List Byte) : Lens := fun v =>
  if v < l.lo ∨ l.hi < v ∨ nibble b (l.cls v) = 0 then 0 else nibble b (l.cls v) + l.inner v
/-- Those of tokens: the length of the group, and that of the flags in one of the flag codes behind the groups. -/
def tokLens (ent : Bool) (b : List Byte) : Lens := fun t =>
  let g := groupLayout ent
  let ml := t / 4
  if g.hi < ml then 0 else joined (nibble b (g.cls ml)) (g.inner ml) (nibble b (g.n + 4 * flagCode ml + t % 4))

/-- `b` stores the table `t`, in the form that the mode of its entry says. An odd number of class lengths ends with 4 bits that are 0. In a block of type 4 the flags 1 and 3 of entry codes have no code, also when no group of entry codes has one: 2.4 of `SPEC_DICT.md`. -/
inductive Stores (ent : Bool) : Kind → Nat → List Byte → Lens → Prop
  | codes {k b} : 2 * b.length = k.count ent → Stores ent k 2 b fun v => if v < k.count ent then nibble b v else 0
  | tokens {b} : b.length = (if ent then 15 else 11) → Complete 15 ((List.range (groupLayout ent).n).map (nibble b)) →
      (∀ f, f < (if ent then 3 else 2) → Complete 15 ((List.range 4).map fun j => nibble b ((groupLayout ent).n + 4 * f + j))) →
      (ent = true → nibble b 27 = 0 ∧ nibble b 29 = 0) → Stores ent .tok 3 b (tokLens ent b)
  | ll {b} : b.length = 6 → nibble b 11 = 0 → Stores ent .ll 3 b (llLayout.lens b)
  | sym {b} : b.length = 12 → Stores ent .sym 3 b (symLayout.lens b)
  | esc {b} : b.length = 8 → Stores ent .esc 3 b (escLayout.lens b)
  | lit {b} : b.length = 7 → nibble b 13 = 0 → Stores ent .lit 3 b (litLayout.lens b)
  | delta {b} : b.length = 5 → nibble b 9 = 0 → Stores ent .lit 4 b (deltaLayout.lens b)
end Minlz.Fmt
