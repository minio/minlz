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
/-- `SPEC_DICT.md` 2.4: with a phrase book a token is at most 199, and one from 136 up copies an entry of the book and has bit 0 clear. -/
def EntOk (f : Nat → Byte) (n : Nat) : Prop := ∀ i, i < n → (f i).toNat ≤ 199 ∧ (136 ≤ (f i).toNat → (f i).toNat % 2 = 0)
instance (f : Nat → Byte) (n : Nat) : Decidable (TokOk f n) := inferInstanceAs (Decidable (∀ i, i < n → _))
instance (f : Nat → Byte) (n : Nat) : Decidable (EntOk f n) := inferInstanceAs (Decidable (∀ i, i < n → _))
instance (f : Nat → Byte) (n : Nat) : Decidable (LLOk f n) := inferInstanceAs (Decidable (∀ i, i < n → _))
instance (f : Nat → Byte) (n : Nat) : Decidable (SymOk f n) := inferInstanceAs (Decidable (∀ i, i < n → _))

/-- The functions that count, of tokens, of literal lengths, of offset symbols, and of the tokens of a block with a phrase book. -/
inductive Fn | tok | ll | off | ent
  deriving Repr, DecidableEq
/-- How a function gives what it counts. The code for amd64 leaves some of the arithmetic to its Go caller. -/
structure Form where
  /-- It gives so many times the number of operations with literals, and of tokens with an escape. -/
  (lit esc : Nat)
  /-- It gives the raw bits as two numbers, whose sum is too large by the number of symbols. -/
  two : Bool
/-- How many numbers a function gives, before `ok`. -/
def Fn.outs (x : Form) : Fn → Nat | .tok => 4 | .ll => 2 | .off => if x.two then 2 else 1 | .ent => 6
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
  /- The match length codes added up, those of entries too, twice how many operations have literals, how many repeat an offset, how many have the
  code 33, how many copy an entry, and the length codes of these added up. -/
  | .ent => r 0 = total (· / 4) f n ∧ r 1 = 2 * total (one (· / 2 % 2 = 1)) f n ∧ r 2 = total (one (· % 2 = 1)) f n ∧ r 3 = total (one (· / 4 = 33)) f n ∧
      r 4 = total (one (136 ≤ ·)) f n ∧ r 5 = total (fun t => if 136 ≤ t then t / 4 else 0) f n ∧ ok = if EntOk f n then 1 else 0

/-! ### Counts that stay with a chunk
Newer functions take Go's record of a chunk. Each counts all that one stream has for the operations, and leaves the numbers in the
record, for a loop that checks the room itself. A record is seen here as numbers of 8 bytes, by their offsets in it. -/
/-- The functions, in the order in which they are called. -/
inductive Part | tok | ll | off | esc
  deriving Repr, DecidableEq
/-- Where the record has the address of the stream. Its length follows. -/
def Part.at : Part → Nat | .tok => 0 | .ll => 24 | .off => 48 | .esc => 72
/-- How many bytes of the stream to count: all tokens, and of the others what the counts before say. -/
def Part.need : Part → Nat | .tok => 8 | .ll => 168 | .off => 176 | .esc => 184
/-- The number that says which streams have been counted, at 224, before each function. -/
def Part.before : Part → Nat | .tok => 0 | .ll => 1 | .off => 3 | .esc => 7
/-- The numbers that a function sets. -/
def Part.sets : Part → List Nat | .tok => [160, 168, 176, 184, 224] | .ll => [184, 192, 200, 224] | .off => [216, 224] | .esc => [208, 224]
/-- What the numbers of the record become, from `r` to `r'`, for the stream `f` of `n` bytes that a function counts. -/
def Tally (f : Nat → Byte) (n : Nat) (r r' : Nat → Nat) : Part → Prop
  /- The match length codes added up, how many operations have literals, how many have a new offset, and how many the code 33. -/
  | .tok => r' 160 = total (· / 4) f n ∧ r' 168 = total (one (· / 2 % 2 = 1)) f n ∧ r' 176 = total (one (· % 2 = 0)) f n ∧
      (TokOk f n → r' 184 = total (one (· / 4 = 33)) f n) ∧ r' 224 = if TokOk f n then 1 else 0
  /- The literal lengths added up, and how many are 33, which is also added to the escapes so far. -/
  | .ll => r' 200 = total id f n ∧ r' 192 = total (one (· = 33)) f n ∧ r' 184 = (r 184 + total (one (· = 33)) f n) % 2 ^ 64 ∧
      r' 224 = if LLOk f n then 3 else 0
  /- The raw bits of the offset symbols. -/
  | .off => r' 216 = total symBits f n ∧ r' 224 = if SymOk f n then 7 else 0
  /- The escapes added up. -/
  | .esc => r' 208 = total id f n ∧ r' 224 = 15

/-! ### What a loop knows that has all the counts -/
/-- What the record says, seen as numbers by their offsets, when all of `n` operations are counted and all of their values are valid. -/
structure Counted (c : Chunk) (n : Nat) (r : Nat → Nat) : Prop where
  valid : TokOk c.tok n ∧ LLOk c.ll (r 168) ∧ SymOk c.sym (r 176)
  out : r 160 = total (· / 4) c.tok n
  lit : r 168 = total (one (· / 2 % 2 = 1)) c.tok n
  off : r 176 = total (one (· % 2 = 0)) c.tok n
  esc : r 184 = total (one (· / 4 = 33)) c.tok n + total (one (· = 33)) c.ll (r 168)
  llEsc : r 192 = total (one (· = 33)) c.ll (r 168)
  sumLL : r 200 = total id c.ll (r 168)
  sumEsc : r 208 = total id c.esc (r 184)
  bits : r 216 = total symBits c.sym (r 176)

/-- The operations of a chunk from operation `k` on. -/
def Chunk.from (c : Chunk) (k : Nat) : Chunk := { c with tok := fun i => c.tok (k + i) }
/-- The start of a chunk, and the position of operation `k` in the streams, with `len` bytes output, `lit` literals read, and the repeat offset `last`. -/
def nil : Pos := { ll := 0, sym := 0, esc := 0, bit := 0, lit := 0, last := 1, len := 0 }
def start (c : Chunk) (k len lit last : Nat) : Pos := { go c 0 k nil with len, lit, last }
end Minlz.Simd
