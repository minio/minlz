import Minlz.Spec.Block
/-! # The operations of a SIMD block

What the operations of a chunk of a SIMD block (no dictionary) output, byte by byte. This follows sections 4.2 to 4.5 of
`SPEC_SIMD.md`. Go code reads the block's header and its chunk records, decodes the Huffman streams and checks their sizes; the
assembly runs the operations, from streams that are laid out as one byte per value.

This file is trusted: a proof about the operation loops says only that they do this. -/
namespace Minlz.Simd
open Minlz.Block (Byte copy)

/-- A chunk: its two flags and its streams, each a value by its index. `raw` is the offset bits, by bytes. `lits` is of the block. -/
structure Chunk where
  /-- 4.5: the first 32 literals of an operation are stored as differences. -/
  delta : Bool
  /-- 4.1: no overlap. Offsets below the match length are raised to it, up to 32. -/
  flat : Bool
  (tok ll sym esc raw lits : Nat → Byte)

/-- Between two operations: how many values of each stream have been read, the repeat offset, and how long the output is. -/
structure Pos where
  (ll sym esc bit lit : Nat)
  (last len : Nat)

/-- 4.3: a length code is the length, except that 33 is 33 plus the next escape. The length, and how many escapes have been read. -/
def length (c : Chunk) (code esc : Nat) : Nat × Nat :=
  if code < 33 then (code, esc) else (33 + (c.esc esc).toNat, esc + 1)

/-- 4.4: the number of raw bits of an offset symbol, and the first offset it stands for. -/
def symBits (s : Nat) : Nat := if s < 16 then 0 else (s + 16) / 8 - 3
def symBase (s : Nat) : Nat := if s < 16 then s else (8 + (s + 16) % 8) * 2 ^ symBits s

/-- 4.4: the next `n` raw bits, from bit `i`. The first one is the least significant. -/
def bits (raw : Nat → Byte) (i : Nat) : Nat → Nat
  | 0 => 0
  | n + 1 => (raw (i / 8)).toNat / 2 ^ (i % 8) % 2 + 2 * bits raw (i + 1) n

/-- 4.5: what is added to literal `j` of an operation after the output `out`. -/
def ref (c : Chunk) (last : Nat) (out : List Byte) (j : Nat) : Byte :=
  let r := min (if c.flat then max last 32 else last) out.length
  if c.delta = false ∨ 32 ≤ j ∨ r = 0 then 0 else out.getD (out.length - r + j % r) 0

/-- 4.3: how far back a match of `n` bytes copies from, at position `p`. -/
def back (c : Chunk) (last n p : Nat) : Nat := min (if c.flat then max last (min n 32) else last) p

/-- The number of literals of the operation whose token is `t`, and the length of its match, each with how many escapes have been
read after it; and the offset of its match. -/
def litLen (c : Chunk) (t : Nat) (p : Pos) : Nat × Nat := if t / 2 % 2 = 1 then length c (c.ll p.ll).toNat p.esc else (0, p.esc)
def matchLen (c : Chunk) (t : Nat) (p : Pos) : Nat × Nat := length c (t / 4) (litLen c t p).2
def offset (c : Chunk) (t : Nat) (p : Pos) : Nat :=
  if t % 2 = 1 then p.last else symBase (c.sym p.sym).toNat + bits c.raw p.bit (symBits (c.sym p.sym).toNat)

/-- The position after the operation. -/
def adv (c : Chunk) (t : Nat) (p : Pos) : Pos where
  ll := p.ll + t / 2 % 2
  sym := if t % 2 = 1 then p.sym else p.sym + 1
  esc := (matchLen c t p).2
  bit := if t % 2 = 1 then p.bit else p.bit + symBits (c.sym p.sym).toNat
  lit := p.lit + (litLen c t p).1
  last := offset c t p
  len := p.len + (litLen c t p).1 + (matchLen c t p).1

/-- The output after the operation. `none` if its match is longer than 32 bytes and copies from less than 32 back, or if it copies
from before the start of the output. -/
def step (c : Chunk) (t : Nat) (p : Pos) (out : List Byte) : Option (List Byte) :=
  let out := out ++ (List.range (litLen c t p).1).map fun j => c.lits (p.lit + j) + ref c p.last out j
  let m := (matchLen c t p).1
  let r := back c (offset c t p) m out.length
  if (32 < m ∧ r < 32) ∨ (0 < m ∧ r = 0) then none else some (copy r m out)

/-- The position after `n` operations, from operation `k` on, and the output. -/
def go (c : Chunk) (k : Nat) : Nat → Pos → Pos
  | 0, p => p
  | n + 1, p => go c (k + 1) n (adv c (c.tok k).toNat p)
def run (c : Chunk) (k : Nat) : Nat → Pos → List Byte → Option (List Byte)
  | 0, _, out => some out
  | n + 1, p, out => (step c (c.tok k).toNat p out).bind (run c (k + 1) n (adv c (c.tok k).toNat p))

/-- 4.2: the values that operation `k` reads are in the range of their streams. -/
structure Good (c : Chunk) (k : Nat) (p : Pos) : Prop where
  tok : (c.tok k).toNat ≤ 135
  ll : (c.tok k).toNat / 2 % 2 = 1 → 1 ≤ (c.ll p.ll).toNat ∧ (c.ll p.ll).toNat ≤ 33
  sym : (c.tok k).toNat % 2 = 0 → 1 ≤ (c.sym p.sym).toNat ∧ (c.sym p.sym).toNat ≤ 175

/-! The examples of `SPEC_SIMD.md`. -/
/-- A stream of these values. -/
def of (l : List Nat) : Nat → Byte := fun i => BitVec.ofNat 8 (l.getD i 0)
/-- 4.4: offset 78, then 33. -/
example : symBase 33 = 72 ∧ symBits 33 = 3 ∧ symBase 24 = 32 ∧ symBits 24 = 2 ∧ symBase 175 = 15728640 ∧ symBits 175 = 20 := by decide
example : bits (of [0x0E]) 0 3 = 6 ∧ bits (of [0x0E]) 3 2 = 1 := by decide
/-- 4.5: with repeat offset 5, the literals `00 01 00 00 01 00` are `07 01 41 42 44 07`. -/
example : (List.range 6).map (fun j => of [0, 1, 0, 0, 1, 0] j + ref ⟨true, false, of [], of [], of [], of [], of [], of []⟩ 5
    [0x41, 0x42, 0x43, 0x07, 0x00, 0x41, 0x42, 0x43] j) = [0x07, 0x01, 0x41, 0x42, 0x44, 0x07] := by decide
/-- 4.1: a chunk with three operations, but with 21 literals first, so that offset 20 is not clamped. -/
example : run ⟨false, false, of [0x12, 0x1B, 0x20], of [21, 2], of [0x12, 3], of [], of [0], of (List.range 23)⟩ 0 3
    ⟨0, 0, 0, 0, 0, 1, 0⟩ [] =
    some ((List.range 21 ++ [1, 2, 3, 4] ++ [21, 22] ++ [7, 8, 9, 10, 11, 12] ++ [10, 11, 12, 10, 11, 12, 10, 11]).map (BitVec.ofNat 8)) := by decide
end Minlz.Simd
