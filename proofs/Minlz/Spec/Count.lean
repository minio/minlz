import Minlz.Spec.Simd
/-! # What the streams of a chunk use

Go code checks that a chunk's streams and the output have room for its operations before the assembly runs them. It takes the numbers from
these counts, so a proof about the operation loops is worth something only if they are right. `f` has the bytes of a stream, `n` of them.

This file is trusted: a proof about the counting functions says only that they give these numbers. -/
namespace Minlz.Simd
open Minlz.Block (Byte)

/-- `g (f 0) + … + g (f (n - 1))` -/
def total (g : Nat → Nat) (f : Nat → Byte) : Nat → Nat
  | 0 => 0
  | n + 1 => total g f n + g (f n).toNat
/-- 1 where `p` holds, so that `total` counts. -/
def one (p : Nat → Bool) (x : Nat) : Nat := if p x then 1 else 0

/-- `SPEC_SIMD.md` 4.2: a token is at most 135. -/
def TokOk (f : Nat → Byte) (n : Nat) : Prop := ∀ i, i < n → (f i).toNat ≤ 135
/-- A literal length is 1 to 33. -/
def LLOk (f : Nat → Byte) (n : Nat) : Prop := ∀ i, i < n → 1 ≤ (f i).toNat ∧ (f i).toNat ≤ 33
/-- An offset symbol is 1 to 175. -/
def SymOk (f : Nat → Byte) (n : Nat) : Prop := ∀ i, i < n → 1 ≤ (f i).toNat ∧ (f i).toNat ≤ 175
instance (f : Nat → Byte) (n : Nat) : Decidable (TokOk f n) := inferInstanceAs (Decidable (∀ i, i < n → _))
instance (f : Nat → Byte) (n : Nat) : Decidable (LLOk f n) := inferInstanceAs (Decidable (∀ i, i < n → _))
instance (f : Nat → Byte) (n : Nat) : Decidable (SymOk f n) := inferInstanceAs (Decidable (∀ i, i < n → _))

/-- The functions that count, of tokens, of literal lengths and of offset symbols. -/
inductive Fn | tok | ll | off
  deriving Repr, DecidableEq
/-- How a function gives what it counts. The code for amd64 leaves some of the arithmetic to its Go caller. -/
structure Form where
  /-- It gives so many times the number of operations with literals, and of tokens with an escape. -/
  (lit esc : Nat)
  /-- It gives the raw bits as two numbers, whose sum is too large by the number of symbols. -/
  two : Bool
/-- How many numbers a function gives, before `ok`. -/
def Fn.outs (x : Form) : Fn → Nat | .tok => 4 | .ll => 2 | .off => if x.two then 2 else 1
/-- What the numbers `r 0`, `r 1`, … and `ok` have to be for the stream `f` of `n` bytes. -/
def Counts (x : Form) (f : Nat → Byte) (n : Nat) (r : Nat → Nat) (ok : Nat) : Fn → Prop
  /- The match length codes added up, how many operations have literals, how many repeat an offset, and how many have the code 33, for an
  escape. The last one is right only if all tokens are. -/
  | .tok => r 0 = total (· / 4) f n ∧ r 1 = x.lit * total (one (· / 2 % 2 = 1)) f n ∧ r 2 = total (one (· % 2 = 1)) f n ∧
      (TokOk f n → r 3 = x.esc * total (one (· / 4 = 33)) f n) ∧ ok = if TokOk f n then 1 else 0
  /- The bytes added up, and how many are 33, for an escape. Go code also adds up escapes with this function, which may be any bytes. -/
  | .ll => r 0 = total id f n ∧ r 1 = total (one (· = 33)) f n ∧ ok = if LLOk f n then 1 else 0
  /- The raw bits of all symbols. -/
  | .off => (if x.two then r 0 + r 1 = n + total symBits f n else r 0 = total symBits f n) ∧ ok = if SymOk f n then 1 else 0
end Minlz.Simd
