import Minlz.TCB.Dict
/-! # What the operations of a plain block can be read as

`Block.decode` and `Block.dictDecode` say what a decoder does. This says what the format allows, written from sections 2.1 to 2.5.2 of `SPEC.md` and from 2.1
and 2.5 of `SPEC_DICT.md`, and not from those decoders: which bytes stand for an operation, and what the operation does.

This file is trusted. -/
namespace Minlz.Fmt
open Minlz.Block (Byte Book copy)

/-- A byte with this number, and `n` in `k` bytes, little-endian. -/
def byte (n : Nat) : Byte := BitVec.ofNat 8 n
def le : Nat → Nat → List Byte
  | 0, _ => []
  | k + 1, n => byte n :: le k (n / 256)
/-- The number in some bytes, little-endian. -/
def number : List Byte → Nat
  | [] => 0
  | b :: l => b.toNat + 256 * number l

/-- The length `n` is `least` plus the value `v` in the tag, if that is below `ext`. If not, `v` says that 1, 2 or 3 bytes `x` follow, and `n` is `more` plus their number. -/
def Length (ext least more v : Nat) (x : List Byte) (n : Nat) : Prop :=
  v < ext ∧ x = [] ∧ n = least + v ∨ v = ext + (x.length - 1) ∧ x ≠ [] ∧ n = more + number x

/-- What an operation does: append literals and then copy from an offset, or from the last one, or copy an entry of the phrase book. -/
inductive Act
  | lits (l : List Byte)
  | rep (n : Nat)
  | copy (l : List Byte) (off n : Nat)
  | entry (l : List Byte) (e : Nat)

/-- The bytes that stand for each operation. `book` is whether the block is of type 5. -/
inductive Op (book : Bool) : List Byte → Act → Prop
  /-- 2.1 -/
  | lits {v x l} : v < 32 → Length 29 1 30 v x l.length → Op book (byte (8 * v) :: (x ++ l)) (.lits l)
  | rep {v x n} : v < 32 → (book = true → v < 25 ∨ 28 < v) → Length 29 1 30 v x n → Op book (byte (4 + 8 * v) :: x) (.rep n)
  /-- 2.3: the two low bits of the offset are in the tag. -/
  | copy1 {v o x n} : v < 16 → o < 2 ^ 10 → Length 15 4 18 v x n → Op book (byte (1 + 4 * v + 64 * (o % 4)) :: byte (o / 4) :: x) (.copy [] (1 + o) n)
  /-- 2.4 -/
  | copy2 {v o x n} : v < 64 → o < 2 ^ 16 → Length 61 4 64 v x n → Op book (byte (2 + 4 * v) :: (le 2 o ++ x)) (.copy [] (64 + o) n)
  /-- 2.5.1 -/
  | fused2 {l o n} : 1 ≤ l.length → l.length ≤ 4 → n < 8 → o < 2 ^ 16 → Op book (byte (3 + 8 * (l.length - 1) + 32 * n) :: (le 2 o ++ l)) (.copy l (64 + o) (4 + n))
  /-- 2.5.2: four bytes with all the fields, then what the length has more, then the literals. -/
  | copy3 {l v o x n} : l.length ≤ 3 → v < 64 → o < 2 ^ 21 → Length 61 4 64 v x n →
      Op book (le 4 (7 + 8 * l.length + 2 ^ 5 * v + 2 ^ 11 * o) ++ (x ++ l)) (.copy l (65536 + o) n)
  /-- 2.5 of `SPEC_DICT.md`: the length values 25 to 28 of a repeat. -/
  | entry25 {l e} : book = true → 1 ≤ l.length → l.length ≤ 4 → e < 2 ^ 6 → Op book (byte (4 + 8 * 25) :: (le 1 (e + 2 ^ 6 * (l.length - 1)) ++ l)) (.entry l e)
  | entry26 {e} : book = true → e < 2 ^ 8 → Op book (byte (4 + 8 * 26) :: le 1 e) (.entry [] e)
  | entry27 {l e} : book = true → 1 ≤ l.length → l.length ≤ 4 → e < 2 ^ 14 → Op book (byte (4 + 8 * 27) :: (le 2 (e + 2 ^ 14 * (l.length - 1)) ++ l)) (.entry l e)
  | entry28 {e} : book = true → e < 2 ^ 16 → Op book (byte (4 + 8 * 28) :: le 2 e) (.entry [] e)

/-- What it does to the offset for repeats and to the output. 2.2: a copy must not reach before the start of the output. -/
inductive Does (book : Book) (last : Nat) (out : List Byte) : Act → Nat → List Byte → Prop
  | lits {l} : Does book last out (.lits l) last (out ++ l)
  | rep {n} : last ≤ out.length → Does book last out (.rep n) last (copy last n out)
  | copy {l off n} : off ≤ (out ++ l).length → Does book last out (.copy l off n) off (copy off n (out ++ l))
  | entry {l e} : Does book last out (.entry l e) last (out ++ l ++ book e)

/-- The bytes `src` are operations that take the output from `out` to `fin`. -/
inductive Ops (book : Option Book) : Nat → List Byte → List Byte → List Byte → Prop
  | nil {last out} : Ops book last out [] out
  | cons {last out s a last' out' src fin} : Op book.isSome s a → Does (book.getD fun _ => []) last out a last' out' → Ops book last' out' src fin →
      Ops book last out (s ++ src) fin
end Minlz.Fmt
