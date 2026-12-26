import Minlz.Spec.Simd
/-! # The operations of a SIMD block with a phrase book

`SPEC_DICT.md` 2.4: a token from 136 up copies an entry of the phrase book instead of a match. All other operations are those of
`Minlz/Spec/Simd.lean`. A loop for such blocks may stop before the last operation: `Stops` says where it is allowed to.

This file is trusted: a proof about the operation loops says only that they do this. -/
namespace Minlz.Simd.Ent
open Minlz.Block (Byte)

/-- The phrase book: the bytes of each entry, by its number. An entry that the book does not have is empty (1.4). -/
abbrev Book := Nat → List Byte

/-- Entry code 34 + n reads n raw bits, and the number of the entry is `2^n - 1` plus their value. -/
def numBits (t : Nat) : Nat := t / 4 - 34
def num (c : Chunk) (t : Nat) (p : Pos) : Nat := 2 ^ numBits t - 1 + bits c.raw p.bit (numBits t)

/-- The position after an operation. One that copies an entry reads its literals like the others, but no offset symbol and no escape for the length
of a match, and it leaves the repeat offset as it is. -/
def adv (b : Book) (c : Chunk) (t : Nat) (p : Pos) : Pos :=
  if t < 136 then Simd.adv c t p else
  { p with
    ll := p.ll + t / 2 % 2
    esc := (litLen c t p).2
    bit := p.bit + numBits t
    lit := p.lit + (litLen c t p).1
    len := p.len + (litLen c t p).1 + (b (num c t p)).length }

/-- The output after the operation. The literals before an entry can be differences too, from the repeat offset. -/
def step (b : Book) (c : Chunk) (t : Nat) (p : Pos) (out : List Byte) : Option (List Byte) :=
  if t < 136 then Simd.step c t p out else
  some (out ++ (List.range (litLen c t p).1).map (fun j => c.lits (p.lit + j) + ref c p.last out j) ++ b (num c t p))

/-- The position after `n` operations, from operation `k` on, and the output. -/
def go (b : Book) (c : Chunk) (k : Nat) : Nat → Pos → Pos
  | 0, p => p
  | n + 1, p => go b c (k + 1) n (adv b c (c.tok k).toNat p)
def run (b : Book) (c : Chunk) (k : Nat) : Nat → Pos → List Byte → Option (List Byte)
  | 0, _, out => some out
  | n + 1, p, out => (step b c (c.tok k).toNat p out).bind (run b c (k + 1) n (adv b c (c.tok k).toNat p))

/-- The values that operation `k` reads are in the range of their streams. -/
structure Good (c : Chunk) (k : Nat) (p : Pos) : Prop where
  tok : (c.tok k).toNat ≤ 199
  /-- Bit 0 of a token for an entry is reserved. -/
  ent : 136 ≤ (c.tok k).toNat → (c.tok k).toNat % 2 = 0
  ll : (c.tok k).toNat / 2 % 2 = 1 → 1 ≤ (c.ll p.ll).toNat ∧ (c.ll p.ll).toNat ≤ 33
  sym : (c.tok k).toNat < 136 → (c.tok k).toNat % 2 = 0 → 1 ≤ (c.sym p.sym).toNat ∧ (c.sym p.sym).toNat ≤ 175

/-- What a loop that has run `k` of `n` operations from `p` says of them. `flag` is whether it reports an error, and `out'` is the output that it leaves.
Without an error these are the output of the `k` operations, and it ran all of them, or the next one ends less than 128 bytes before `top`: with a `top` that
is out of reach, it runs them all. It reports an error only if an operation is refused, or ends after `top`, which is where the output of
the block ends. How many operations it has run says nothing then. -/
def Stops (b : Book) (c : Chunk) (n top k : Nat) (p : Pos) (out out' : List Byte) (flag : Prop) : Prop :=
  (¬ flag ∧ run b c 0 k p out = some out' ∧ (k = n ∨ top < (go b c 0 (k + 1) p).len + 128)) ∨ (flag ∧ ∃ j, j ≤ n ∧ (run b c 0 j p out = none ∨ (j < n ∧ top < (go b c 0 (j + 1) p).len)))

/-! Examples of `SPEC_DICT.md` 2.4: entry codes 34, 35 and 36, and 49. -/
example : (List.range 1).map (fun r => num ⟨false, false, of [], of [], of [], of [], of [r], of []⟩ (4 * 34) ⟨0, 0, 0, 0, 0, 1, 0⟩) = [0] := by decide
example : (List.range 2).map (fun r => num ⟨false, false, of [], of [], of [], of [], of [r], of []⟩ (4 * 35) ⟨0, 0, 0, 0, 0, 1, 0⟩) = [1, 2] := by decide
example : (List.range 4).map (fun r => num ⟨false, false, of [], of [], of [], of [], of [r], of []⟩ (4 * 36) ⟨0, 0, 0, 0, 0, 1, 0⟩) = [3, 4, 5, 6] := by decide
example : num ⟨false, false, of [], of [], of [], of [], of [0, 0], of []⟩ (4 * 49) ⟨0, 0, 0, 0, 0, 1, 0⟩ = 32767 ∧
    num ⟨false, false, of [], of [], of [], of [], of [255, 127], of []⟩ (4 * 49) ⟨0, 0, 0, 0, 0, 1, 0⟩ = 65534 := by decide
/-- Two literals and entry 2, then a match that repeats the offset 1. -/
example : run (fun e => if e = 2 then of [7, 8, 9] |> fun f => (List.range 3).map f else []) ⟨false, false, of [4 * 35 + 2, 4 * 4 + 1], of [2], of [], of [], of [1], of [1, 2]⟩ 0 2
    ⟨0, 0, 0, 0, 0, 1, 0⟩ [] = some ([1, 2, 7, 8, 9, 9, 9, 9, 9].map (BitVec.ofNat 8)) := by decide
end Minlz.Simd.Ent
