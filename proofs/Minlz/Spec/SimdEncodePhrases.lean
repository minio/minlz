import Minlz.Spec.SimdDict
import Minlz.Spec.SimdEncode
/-! # What an encoder of SIMD blocks that uses a phrase book must keep

This is `Minlz/Spec/SimdEncode.lean` for the encoders that also copy entries of the phrase book: for them the operations are those of `SPEC_DICT.md` 2.4, in
`Minlz/Spec/SimdDict.lean`. Go code counts the entries of a block, as only a block with entries is one of type 4, and the encoders add to that count.

This file is trusted. -/
namespace Minlz.Simd.Ent

/-- The operations from number `k` on, which begin at `p`, give `src` from `p.len` up to `s.pos`, for a decoder that has the book `b`. -/
structure Codes (b : Book) (src : List Block.Byte) (k : Nat) (p : Pos) (s : Streams) : Prop where
  le : k ≤ s.nTok ∧ p.len ≤ s.pos ∧ s.pos ≤ src.length
  /-- A decoder that has the source up to `p.len` gets it up to `s.pos`. -/
  out : run b (s.chunk false) k (s.nTok - k) p (src.take p.len) = some (src.take s.pos)
  /-- It has then read all of the streams, and has the same offset for a repeat. -/
  all : go b (s.chunk false) k (s.nTok - k) p = s.at
  /-- Every value is in the range of its stream. -/
  good : ∀ i, i < s.nTok - k → Good (s.chunk false) (k + i) (go b (s.chunk false) k i p)
  /-- If the chunk gets the flag that says that no match overlaps, which raises short offsets, that changes nothing. -/
  flat : s.overlap = false → run b (s.chunk true) k (s.nTok - k) p (src.take p.len) = some (src.take s.pos)
  /-- The pending bits are fewer than 32, with nothing above them. -/
  bits : s.nacc < 32 ∧ s.acc < 2 ^ s.nacc
  rep : 0 < s.rep

/-- How many of the `n` operations from number `k` on copy an entry. -/
def entries (tok : Nat → Block.Byte) (k n : Nat) : Nat := (List.range n).countP fun i => 136 ≤ (tok (k + i)).toNat

/-- What each result means, after a call that leaves `s`. -/
def _root_.Minlz.Simd.Answer.EntOk (a : Answer) (b : Book) (src : List Block.Byte) (s : Streams) : Prop :=
  a.Ok src s ∨
  /- 4: literals up to `base`, and the entry with the number `off`, which has `len` bytes. There is room in the chunk for one more operation. -/
  (a.code = 4 ∧ s.nTok < 32768 ∧ a.off < 65535 ∧ s.pos ≤ a.base ∧ 0 < a.len ∧ a.base + a.len ≤ src.length ∧ b a.off = (src.drop a.base).take a.len)

/-- **What a call must do.** `ents` and `ents'` are the count of entries before and after it. -/
structure Call.Right (b : Book) (src : List Block.Byte) (s s' : Streams) (ents ents' : Nat) (a : Answer) : Prop where
  codes : ∀ k p, Codes b src k p s → Codes b src k p s'
  /-- If it added no entries, no decoder needs the book for what it added. -/
  plain : entries s'.tok s.nTok (s'.nTok - s.nTok) = 0 → ∀ k p, Simd.Codes src k p s → Simd.Codes src k p s'
  count : ents' = (ents + entries s'.tok s.nTok (s'.nTok - s.nTok)) % 2 ^ 64
  on : s.pos ≤ s'.pos ∧ s.nTok ≤ s'.nTok ∧ s'.nTok ≤ 32768
  grows : Simd.Grows s s'
  answer : a.EntOk b src s'

/-- Two literals and entry 2: the token is 136 + 2 + 4, with the raw bit 1. -/
example : Codes (fun e => if e = 2 then [7, 8, 9].map (BitVec.ofNat 8) else []) ([1, 2, 7, 8, 9].map (BitVec.ofNat 8)) 0 ⟨0, 0, 0, 0, 0, 1, 0⟩
    ⟨of [142], of [2], of [], of [], of [], of [1, 2], 1, 1, 0, 0, 0, 2, 1, 1, 5, 1, false⟩ :=
  ⟨by decide, by decide, rfl, fun i h => by
    obtain rfl : i = 0 := by simp at h; omega
    constructor <;> decide, by decide, by decide, by decide⟩
end Minlz.Simd.Ent
