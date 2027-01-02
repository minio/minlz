import Minlz.TCB.SimdAbi
import Minlz.TCB.CountAbi
/-! The loops for SIMD blocks that check the room themselves: what they are given, and what they do. -/
namespace Minlz.Simd
open Minlz.Asm
/-- How far the first `i` operations read, and how much they output. -/
abbrev upto (c : Chunk) (i : Nat) : Pos := go c 0 i nil
namespace Run
/-- How many bytes there are to read: of the streams, and of the literals. -/
structure Lens where
  (tok ll sym esc raw lit : Nat)
end Run
end Minlz.Simd

namespace Minlz.Simd.Run
open Minlz.Asm
open VG (Mem Addr Region)
open Count.Record (nums)
/-- The arguments of a loop, and what Go's record of the chunk says, which is at `c`. -/
structure Call where
  (dst lits st c tok ll offc esc raw : Addr)
  /-- The size of `dst`, the number of operations, and the first one to run. -/
  (dlen n k0 : Nat)
  /-- How many bytes may be read of each stream (the capacity of its slice), and the number of literals. -/
  cap : Lens
  (flat delta : Bool)
namespace Call
variable (a : Call) (mem : Mem)
/-- The chunk that is in memory. -/
def chunk : Chunk := chunkAt mem a.flat a.delta a.tok a.ll a.offc a.esc a.raw a.lits
/-- Where the operations begin: `st` has how long the output is, how many literals have been read, and the repeat offset. -/
def pos : Pos := start (a.chunk mem) a.k0 (mem.readW a.st 64).toNat (mem.readW (a.st + 8) 64).toNat (mem.readW (a.st + 16) 64).toNat
/-- What may be read. -/
def bufs : List (Addr × Nat) := [(a.tok, a.cap.tok), (a.ll, a.cap.ll), (a.offc, a.cap.sym), (a.esc, a.cap.esc), (a.raw, a.cap.raw), (a.lits, a.cap.lit)]
end Call
/-- What a loop is given, at its first instruction after Go's prologue. Its arguments are at `P`. It may read the streams, the literals, its tables
`tabs` and its arguments, may read and write `dst`, `st`, the record, its result and its own frame, `fr`, which is in the `low` bytes below `P`, and may touch
nothing else. Nothing is said of the room. -/
structure Pre (mem : Mem) (rd wr fr : List Region) (low : Nat) (P : Addr) (a : Call) (tabs : List (Addr × Nat)) : Prop where
  rd : rd = (a.bufs ++ tabs).map (fun b => ⟨b.1, b.2⟩) ++ [⟨P, 72⟩]
  wr : wr = [⟨a.dst, a.dlen⟩, ⟨a.st, 32⟩, ⟨a.c, 264⟩, ⟨P + 72, 8⟩] ++ fr
  a0 : mem.readW P 64 = a.dst
  a8 : mem.readW (P + 8) 64 = BitVec.ofNat 64 a.dlen
  a24 : mem.readW (P + 24) 64 = a.lits
  a32 : mem.readW (P + 32) 64 = BitVec.ofNat 64 a.cap.lit
  a48 : mem.readW (P + 48) 64 = a.c
  a56 : mem.readW (P + 56) 64 = BitVec.ofNat 64 a.k0
  a64 : mem.readW (P + 64) 64 = a.st
  k0 : a.k0 < 2 ^ 64
  /-- The slices of the record: where the streams are, how many tokens there are, and the capacities. -/
  base : nums mem a.c 0 = a.tok.toNat ∧ nums mem a.c 24 = a.ll.toNat ∧ nums mem a.c 48 = a.offc.toNat ∧ nums mem a.c 72 = a.esc.toNat ∧ nums mem a.c 96 = a.raw.toNat
  size : nums mem a.c 8 = a.n ∧ nums mem a.c 16 = a.cap.tok ∧ nums mem a.c 32 = a.cap.ll ∧ nums mem a.c 56 = a.cap.sym ∧ nums mem a.c 80 = a.cap.esc ∧ nums mem a.c 104 = a.cap.raw
  len : a.n ≤ a.cap.tok
  /-- If the record says that all streams are counted, the counts are right. -/
  counted : nums mem a.c 224 = 15 → Counted (a.chunk mem) a.n (nums mem a.c)
  /-- Literals that are differences are added to a byte before them. Go code has set the first byte of a block to 0, for the first ones. -/
  zero : a.delta = true → (mem.readW a.st 64).toNat = 0 → mem a.dst = 0
  /-- User addresses. -/
  dhi : a.dst.toNat + a.dlen < 2 ^ 48
  shi : a.st.toNat + 32 < 2 ^ 48
  chi : a.c.toNat + 264 < 2 ^ 48
  bhi : ∀ b ∈ a.bufs ++ tabs, b.1.toNat + b.2 < 2 ^ 48
  phi : P.toNat + 80 < 2 ^ 63
  plo : low ≤ P.toNat
  /-- What is written is apart from everything else. -/
  ds : Apart a.dst a.dlen a.st 32
  dc : Apart a.dst a.dlen a.c 264
  sc : Apart a.st 32 a.c 264
  bd : ∀ b ∈ a.bufs ++ tabs, Apart b.1 b.2 a.dst a.dlen
  bs : ∀ b ∈ a.bufs ++ tabs, Apart b.1 b.2 a.st 32
  bc : ∀ b ∈ a.bufs ++ tabs, Apart b.1 b.2 a.c 264
  dP : a.dst.toNat + a.dlen + low ≤ P.toNat ∨ P.toNat + 80 ≤ a.dst.toNat
  sP : a.st.toNat + 32 + low ≤ P.toNat ∨ P.toNat + 80 ≤ a.st.toNat
  cP : a.c.toNat + 264 + low ≤ P.toNat ∨ P.toNat + 80 ≤ a.c.toNat
  bP : ∀ b ∈ a.bufs ++ tabs, b.1.toNat + b.2 + low ≤ P.toNat ∨ P.toNat + 80 ≤ b.1.toNat

/-- What holds when it has run the operations from `k0` to `K`. -/
structure To (mem mem' : Mem) (fr : List Region) (P : Addr) (a : Call) (K : Nat) : Prop where
  result : mem'.readW (P + 72) 64 = BitVec.ofNat 64 K
  from_ : a.k0 ≤ K
  to : K ≤ a.n
  ran : Ran mem mem' a.dst a.st ((a.chunk mem).from a.k0) (K - a.k0) (a.pos mem)
  room : (go ((a.chunk mem).from a.k0) 0 (K - a.k0) (a.pos mem)).len ≤ a.dlen
  /-- If operations are left, the record has how much of the streams those before `K` read. -/
  cut : K < a.n → nums mem' a.c 232 = (upto (a.chunk mem) K).ll ∧ nums mem' a.c 240 = (upto (a.chunk mem) K).sym ∧ nums mem' a.c 248 = (upto (a.chunk mem) K).esc ∧
    nums mem' a.c 256 = (upto (a.chunk mem) K).bit
  /-- Nothing has changed but `dst`, `st`, those numbers, the result and the frame. -/
  frame : ∀ x : Addr, ¬ (⟨a.dst, a.dlen⟩ : Region).Contains x 1 → ¬ (⟨a.st, 32⟩ : Region).Contains x 1 → ¬ (⟨a.c + 232, 32⟩ : Region).Contains x 1 →
    ¬ (⟨P + 72, 8⟩ : Region).Contains x 1 → (∀ r ∈ fr, ¬ r.Contains x 1) → mem' x = mem x
/-- What holds when it returns: it ran some operations, or it ran none, returned -1, and nothing has changed but its frame. -/
def Done (mem mem' : Mem) (fr : List Region) (P : Addr) (a : Call) : Prop :=
  (∃ K, To mem mem' fr P a K) ∨ mem'.readW (P + 72) 64 = -1 ∧ ∀ x : Addr, ¬ (⟨P + 72, 8⟩ : Region).Contains x 1 → (∀ r ∈ fr, ¬ r.Contains x 1) → mem' x = mem x

@[reducible] def lay (slots sp vec : Nat) (sym : Nat → Option String) (arr : Nat := 0) : Lay := { args := 72, ret := 72, sp, slots, arr, vec, sym, ptrs := true, shx := true }
end Minlz.Simd.Run
