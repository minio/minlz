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

/-- Between two operations: how many values of each stream have been read, the repeat offset, and the output so far. -/
structure State where
  (ll sym esc bit lit : Nat)
  last : Nat
  out : List Byte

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

/-- Do the operation whose token is `t`. `none` if its match is longer than 32 bytes and copies from less than 32 back, or if it
copies from before the start of the output. -/
def step (c : Chunk) (t : Nat) (s : State) : Option State :=
  -- 1. The literals.
  let (n, e) := if t / 2 % 2 = 1 then length c (c.ll s.ll).toNat s.esc else (0, s.esc)
  let out := s.out ++ (List.range n).map fun j => c.lits (s.lit + j) + ref c s.last s.out j
  -- 2. The offset.
  let y := (c.sym s.sym).toNat
  let last := if t % 2 = 1 then s.last else symBase y + bits c.raw s.bit (symBits y)
  -- 3. The match.
  let (m, e) := length c (t / 4) e
  let r := back c last m out.length
  if (32 < m ∧ r < 32) ∨ (0 < m ∧ r = 0) then none else
  some {
    ll := s.ll + t / 2 % 2, lit := s.lit + n, esc := e, last
    sym := if t % 2 = 1 then s.sym else s.sym + 1
    bit := if t % 2 = 1 then s.bit else s.bit + symBits y
    out := copy r m out }

/-- Do `n` operations, from operation `k` on. -/
def run (c : Chunk) (k : Nat) : Nat → State → Option State
  | 0, s => some s
  | n + 1, s => (step c (c.tok k).toNat s).bind (run c (k + 1) n)

/-- 4.2: the values that operation `k` reads are in the range of their streams. -/
structure Good (c : Chunk) (k : Nat) (s : State) : Prop where
  tok : (c.tok k).toNat ≤ 135
  ll : (c.tok k).toNat / 2 % 2 = 1 → 1 ≤ (c.ll s.ll).toNat ∧ (c.ll s.ll).toNat ≤ 33
  sym : (c.tok k).toNat % 2 = 0 → 1 ≤ (c.sym s.sym).toNat ∧ (c.sym s.sym).toNat ≤ 175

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
example : (run ⟨false, false, of [0x12, 0x1B, 0x20], of [21, 2], of [0x12, 3], of [], of [0], of (List.range 23)⟩ 0 3
    ⟨0, 0, 0, 0, 0, 1, []⟩).map (·.out) =
    some ((List.range 21 ++ [1, 2, 3, 4] ++ [21, 22] ++ [7, 8, 9, 10, 11, 12] ++ [10, 11, 12, 10, 11, 12, 10, 11]).map (BitVec.ofNat 8)) := by decide
end Minlz.Simd
