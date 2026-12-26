import Minlz.Spec.Simd
/-! # What an encoder of SIMD blocks must keep

`encodeBlockSIMDAsm` and its kin turn `src` into the operations of SIMD blocks. Go code calls one in a loop, and keeps the streams of the
current chunk in `simdStreams` between the calls. A call adds operations until the source ends, until the chunk is full, or until it finds
an operation that it leaves to Go code. Go code then codes the chunk or adds that operation, and calls again.

So this does not say what a whole block is. It says what holds of the streams before a call, and that it holds again after it.
Go code adds the last literals, codes the streams and writes the block, and no proof here is about that.

This file is trusted. -/
namespace Minlz.Simd

/-- What `simdStreams` holds. -/
structure Streams where
  (tok ll sym esc raw lits : Nat → Block.Byte)
  /-- How many values there are of each. -/
  (nTok nLL nSym nEsc nRaw nLits : Nat)
  /-- `nacc` bits of offsets that are not yet in `raw`, as a number. -/
  (nacc acc : Nat)
  /-- How much of `src` the operations give, and the offset for a repeat. -/
  (pos rep : Nat)
  /-- Whether a match of the chunk may overlap its output. -/
  overlap : Bool

/-- The chunk that the streams are, with the pending bits behind `raw`. -/
def Streams.chunk (s : Streams) (flat : Bool) : Chunk where
  delta := false
  flat := flat
  tok := s.tok
  ll := s.ll
  sym := s.sym
  esc := s.esc
  raw i := if i < s.nRaw then s.raw i else BitVec.ofNat 8 (s.acc / 256 ^ (i - s.nRaw))
  lits := s.lits

/-- Where a decoder is after all operations so far. -/
def Streams.at (s : Streams) : Pos := ⟨s.nLL, s.nSym, s.nEsc, 8 * s.nRaw + s.nacc, s.nLits, s.rep, s.pos⟩

/-- The operations from number `k` on, which begin at `p`, give `src` from `p.len` up to `s.pos`. -/
structure Codes (src : List Block.Byte) (k : Nat) (p : Pos) (s : Streams) : Prop where
  le : k ≤ s.nTok ∧ p.len ≤ s.pos ∧ s.pos ≤ src.length
  /-- A decoder that has the source up to `p.len` gets it up to `s.pos`. -/
  out : run (s.chunk false) k (s.nTok - k) p (src.take p.len) = some (src.take s.pos)
  /-- It has then read all of the streams, and has the same offset for a repeat. -/
  all : go (s.chunk false) k (s.nTok - k) p = s.at
  /-- 4.2: every value is in the range of its stream. -/
  good : ∀ i, i < s.nTok - k → Good (s.chunk false) (k + i) (go (s.chunk false) k i p)
  /-- 4.1: if the chunk gets the flag that says that no match overlaps, which raises short offsets, that changes nothing. -/
  flat : s.overlap = false → run (s.chunk true) k (s.nTok - k) p (src.take p.len) = some (src.take s.pos)
  /-- The pending bits are fewer than 32, with nothing above them. -/
  bits : s.nacc < 32 ∧ s.acc < 2 ^ s.nacc
  rep : 0 < s.rep

/-- The `n` bytes at `base` are also `off` before it. -/
structure Match (src : List Block.Byte) (base n off : Nat) : Prop where
  pos : 0 < n
  back : 0 < off ∧ off ≤ base
  le : base + n ≤ src.length
  eq : ∀ i, i < n → src.getD (base + i) 0 = src.getD (base + i - off) 0

/-- What a call tells Go code: its result, and the operation that it leaves. -/
structure Answer where
  (code site base len off : Nat)

/-- What each result means, after a call that leaves `s`. -/
def Answer.Ok (a : Answer) (src : List Block.Byte) (s : Streams) : Prop :=
  match a.code with
  /- The literals from `s.pos` end the block. -/
  | 0 => True
  /- The chunk is full: it has 32768 operations. -/
  | 1 => s.nTok = 32768
  /- Literals up to `base`, and a copy. There is room in the chunk for one more operation. -/
  | 2 => s.nTok < 32768 ∧ s.pos ≤ a.base ∧ Match src a.base a.len a.off
  /- Literals up to `base`, and a copy from the offset for a repeat. -/
  | 3 => s.nTok < 32768 ∧ s.pos ≤ a.base ∧ Match src a.base a.len s.rep
  | _ => False

/-- 4.2: a chunk outputs at least as many bytes as it has operations. What a call adds does so by itself: each of its operations has a match, or copies an entry, and
outputs something. A match cannot begin at position 0, as `run` refuses it, so if the first operation of a block is one of these, it has literals (4.3).
`Codes` does not ask this of the operations before the call, as Go code adds some without output, only to set the offset for a repeat. -/
structure Grows (s s' : Streams) : Prop where
  each : ∀ i, s.nTok ≤ i → i < s'.nTok → 4 ≤ (s'.tok i).toNat
  all : s'.nTok + s.pos ≤ s'.pos + s.nTok

/-- **What a call must do.** Whatever chunk the streams were in the middle of, they still are, further on. -/
structure Call.Right (src : List Block.Byte) (s s' : Streams) (a : Answer) : Prop where
  codes : ∀ k p, Codes src k p s → Codes src k p s'
  on : s.pos ≤ s'.pos ∧ s.nTok ≤ s'.nTok ∧ s'.nTok ≤ 32768
  grows : Grows s s'
  answer : a.Ok src s'

/-- An empty chunk is right, at the start of a block. -/
example (src : List Block.Byte) : Codes src 0 ⟨0, 0, 0, 0, 0, 1, 0⟩
    ⟨of [], of [], of [], of [], of [], of [], 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, false⟩ :=
  ⟨by simp, rfl, rfl, fun i h => absurd h (Nat.not_lt_zero i), fun _ => rfl, by decide, by decide⟩
/-- Literals `1 2 3`, then 6 bytes from 3 back: one operation, whose offset has the symbol 3 and no raw bits. The match overlaps. -/
example : Codes ([1, 2, 3, 1, 2, 3, 1, 2, 3].map (BitVec.ofNat 8)) 0 ⟨0, 0, 0, 0, 0, 1, 0⟩
    ⟨of [26], of [3], of [3], of [], of [], of [1, 2, 3], 1, 1, 1, 0, 0, 3, 0, 0, 9, 3, true⟩ :=
  ⟨by decide, by decide, rfl, fun i h => by
    obtain rfl : i = 0 := by simp at h; omega
    constructor <;> decide, by decide, by decide, by decide⟩
end Minlz.Simd
