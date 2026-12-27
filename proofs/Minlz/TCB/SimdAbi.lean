import Minlz.TCB.Simd
import Minlz.TCB.Cpu
/-! What the loops of SIMD blocks are given, and what they do, in Verified Garbage's terms: `Pre` and `Done`. -/
namespace Minlz.Simd
open Minlz.Asm
/-- What Go code has checked of `n` operations of a chunk, that begin at `p`, when the first byte of `dst` is `z`. -/
structure Sound (c : Chunk) (n : Nat) (p : Pos) (z : Byte) : Prop where
  good : ∀ i, i < n → Good c i (go c 0 i p)
  /-- The first operation of a block has literals, and if they are differences, the first byte of `dst` is 0. -/
  first : p.len = 0 → 0 < n → (c.tok 0).toNat / 2 % 2 = 1
  zero : c.delta = true → p.len = 0 → z = 0
  last : p.last < 18446744073709551616 ∧ 0 < p.last
  flat : c.flat = true → 32 ≤ p.len

end Minlz.Simd

namespace Minlz.Simd
open Minlz.Asm
open VG (Mem Addr Region)
/-- The arguments of a loop. The chunk is at `tok` to `esc`, and its literals are at `lits`. -/
structure Call where
  (dst lits tok ll offc raw esc st : Addr)
  /-- The size of `dst`, the number of operations, and the first bit of `raw` that they use. -/
  (dlen n bit : Nat)
  (flat delta : Bool)
  /-- The length of `raw`, for the loops with AVX-512: they take it after `raw`, and read nothing after it. -/
  nraw : Option Nat := none
/-- A chunk that is in memory: where its streams and its literals begin. -/
def chunkAt (mem : Mem) (flat delta : Bool) (tok ll offc esc raw lits : Addr) : Chunk :=
  let s (b : Addr) (i : Nat) : Byte := mem (b + BitVec.ofNat 64 i)
  { delta, flat, tok := s tok, ll := s ll, sym := s offc, esc := s esc, raw := s raw, lits := s lits }
namespace Call
variable (a : Call) (mem : Mem)
/-- The chunk that is in memory. -/
def chunk : Chunk := chunkAt mem a.flat a.delta a.tok a.ll a.offc a.esc a.raw a.lits
/-- Where the operations begin: `st` has how long the output is, how many literals have been read, and the repeat offset. -/
def pos : Pos :=
  { ll := 0, sym := 0, esc := 0, bit := a.bit, len := (mem.readW a.st 64).toNat, lit := (mem.readW (a.st + 8) 64).toNat, last := (mem.readW (a.st + 16) 64).toNat }
/-- Where they end. -/
def fin : Pos := go (a.chunk mem) 0 a.n (a.pos mem)
/-- What may be read of each stream: what the operations use of it, and 8 bytes more, or 64 of the literals. -/
def bufs : List (Addr × Nat) :=
  [(a.tok, a.n + 8), (a.ll, (a.fin mem).ll + 8), (a.offc, (a.fin mem).sym + 8), (a.esc, (a.fin mem).esc + 8), (a.raw, max ((a.fin mem).bit / 8 + 8) (a.nraw.getD 0)),
    (a.lits, (a.fin mem).lit + 64)]
/-- How much further the arguments after `raw` are if there is its length. -/
def more : Nat := if a.nraw.isSome then 8 else 0
/-- The bytes that the arguments take: `bit` is only there in chunks without overlap. -/
def size : Nat := (if a.flat then 80 else 72) + a.more
end Call
/-- `n` bytes from `a` and `m` bytes from `b` have none in common. -/
def Apart (a : Addr) (n : Nat) (b : Addr) (m : Nat) : Prop := a.toNat + n ≤ b.toNat ∨ b.toNat + m ≤ a.toNat

/-- What a loop is given, at its first instruction after Go's prologue. Its arguments are at `P`. It may read the streams, its tables
`tabs` and its arguments, may read and write `dst`, `st`, the argument `esc` and `fr`, and may touch nothing else. Nothing is in `fr` but for the loops with
AVX-512: there it is their frame, in the `low` bytes below `P`, and the arguments from `ll` to the length of `raw`, of which they change the first two. -/
structure Pre (mem : Mem) (rd wr : List Region) (P : Addr) (a : Call) (tabs : List (Addr × Nat)) (fr : List Region := []) (low : Nat := 0) : Prop where
  rd : rd = (a.bufs mem ++ tabs).map (fun b => ⟨b.1, b.2⟩) ++ [⟨P, a.size⟩]
  wr : wr = [⟨a.dst, a.dlen⟩, ⟨a.st, 32⟩, ⟨P + BitVec.ofNat 64 (48 + a.more), 8⟩] ++ fr
  a0 : mem.readW P 64 = a.dst
  a8 : mem.readW (P + 8) 64 = a.lits
  a16 : mem.readW (P + 16) 64 = a.tok
  a24 : mem.readW (P + 24) 64 = a.ll
  a32 : mem.readW (P + 32) 64 = a.offc
  a40 : mem.readW (P + 40) 64 = a.raw
  a48 : mem.readW (P + BitVec.ofNat 64 (48 + a.more)) 64 = a.esc
  a56 : mem.readW (P + BitVec.ofNat 64 (56 + a.more)) 64 = BitVec.ofNat 64 a.n
  a64 : a.flat = true → mem.readW (P + BitVec.ofNat 64 (64 + a.more)) 64 = BitVec.ofNat 64 a.bit
  ast : mem.readW (P + BitVec.ofNat 64 ((if a.flat then 72 else 64) + a.more)) 64 = a.st
  /-- The length of `raw`: it has all bits that the operations use. -/
  raw : ∀ k, a.nraw = some k → mem.readW (P + 48) 64 = BitVec.ofNat 64 k ∧ (a.fin mem).bit ≤ 8 * k
  /-- Without `bit` among the arguments, the first bit is 0. -/
  bit : a.flat = false → a.bit = 0
  /-- User addresses. -/
  dhi : a.dst.toNat + a.dlen < 2 ^ 48
  shi : a.st.toNat + 32 < 2 ^ 48
  bhi : ∀ b ∈ a.bufs mem ++ tabs, b.1.toNat + b.2 < 2 ^ 48
  phi : P.toNat + 88 < 2 ^ 63
  plo : low ≤ P.toNat
  /-- What is written is apart from everything else. -/
  ds : Apart a.dst a.dlen a.st 32
  bd : ∀ b ∈ a.bufs mem ++ tabs, Apart b.1 b.2 a.dst a.dlen
  bs : ∀ b ∈ a.bufs mem ++ tabs, Apart b.1 b.2 a.st 32
  dP : a.dst.toNat + a.dlen + low ≤ P.toNat ∨ P.toNat + 88 ≤ a.dst.toNat
  sP : a.st.toNat + 32 + low ≤ P.toNat ∨ P.toNat + 88 ≤ a.st.toNat
  bP : ∀ b ∈ a.bufs mem ++ tabs, b.1.toNat + b.2 + low ≤ P.toNat ∨ P.toNat + 88 ≤ b.1.toNat
  /-- The operations end at least 64 bytes before the end of `dst`, and Go code has checked the streams. -/
  room : (a.fin mem).len + 64 ≤ a.dlen
  sound : Sound (a.chunk mem) a.n (a.pos mem) (mem a.dst)

/-- What the first `n` operations of a chunk leave, from the position `p`. -/
structure Ran (mem mem' : Mem) (dst st : Addr) (c : Chunk) (n : Nat) (p : Pos) : Prop where
  /-- `st` has where the operations end. -/
  len : (mem'.readW st 64).toNat = (go c 0 n p).len
  lit : (mem'.readW (st + 8) 64).toNat = (go c 0 n p).lit
  last : (mem'.readW (st + 16) 64).toNat = (go c 0 n p).last
  /-- `dst` begins with what the operations output, from the output so far; or one of them is refused, and the last word of `st` is 1. -/
  out : match run c 0 n p (bytes mem dst p.len) with
    | some o => bytes mem' dst (go c 0 n p).len = o ∧ mem'.readW (st + 24) 64 = mem.readW (st + 24) 64
    | none => mem'.readW (st + 24) 64 = 1
/-- What holds when it returns. -/
structure Done (mem mem' : Mem) (P : Addr) (a : Call) (fr : List Region := []) : Prop where
  ran : Ran mem mem' a.dst a.st (a.chunk mem) a.n (a.pos mem)
  /-- Nothing has changed but `dst`, `st`, the argument `esc` and `fr`. -/
  frame : ∀ x : Addr, ¬ (⟨a.dst, a.dlen⟩ : Region).Contains x 1 → ¬ (⟨a.st, 32⟩ : Region).Contains x 1 → ¬ (⟨P + BitVec.ofNat 64 (48 + a.more), 8⟩ : Region).Contains x 1 →
    (∀ r ∈ fr, ¬ r.Contains x 1) → mem' x = mem x

def lay (a : Call) (sp vec : Nat) (sym : Nat → Option String) (slots arr ups upa : Nat := 0) : Lay := { args := a.size, ret := 48 + a.more, sp, slots, arr, vec, sym, ptrs := true, shx := true, ups, upa }
end Minlz.Simd
