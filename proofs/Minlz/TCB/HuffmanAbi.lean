import Minlz.TCB.Huffman
import Minlz.TCB.SimdAbi
/-! What the Huffman decoder is given, and what it does, in Verified Garbage's terms. -/
namespace Minlz.Huffman
open Minlz.Asm
open VG (Mem Addr Region)
open Simd (Apart)
/-- The fields of Go's `Program`, which is at `args`: the steps, the block, the scratch buffer, the output, and the table of values, whose
address is 0 if there is none. -/
structure Call where
  (args ops blk arena dst rank : Addr)
  (n blkLen arenaLen dstLen : Nat)
/-- Go's record of a step, which has 32 bytes, at `x`. -/
def opAt (mem : Mem) (x : Addr) : Op :=
  let f (i w : Nat) : Nat := (mem.read (x + BitVec.ofNat 64 i) w).toNat
  { kind := f 0 1, flags := f 1 1, d := f 2 1, p := f 3 1, q := f 4 1, k := f 8 4, kr := f 12 4, bm := f 16 4, out := f 20 4, l := f 24 4, r := f 28 4 }
namespace Call
variable (a : Call) (mem : Mem)
/-- What is in memory: the steps, what they read, and the two buffers. -/
def list : List Op := (List.range a.n).map fun k => opAt mem (a.ops + BitVec.ofNat 64 (32 * k))
def prog : Prog where
  block i := mem (a.blk + BitVec.ofNat 64 i)
  blockLen := a.blkLen
  arenaLen := a.arenaLen
  dstLen := a.dstLen
  ranks := if a.rank = 0 then none else some fun i => mem (a.rank + BitVec.ofNat 64 i)
def bufs : Bufs := ⟨fun i => mem (a.arena + BitVec.ofNat 64 i), fun i => mem (a.dst + BitVec.ofNat 64 i)⟩
/-- What may only be read. The table has 320 values. -/
def reads : List (Addr × Nat) := [(a.args, 104), (a.ops, 32 * a.n), (a.blk, a.blkLen)] ++ if a.rank = 0 then [] else [(a.rank, 320)]
end Call
/-- What the decoder is given, at its first instruction after Go's prologue. Its argument, the address of Go's `Program`, is at `P`. It may read
that, the steps, the block, the table of values and its own tables `tabs`, may read and write the scratch buffer, the output, its result and its own
frame, `fr`, which is in the `low` bytes below `P`, and may touch nothing else. **Nothing is said of the steps**: any list will do, and any block. -/
structure Pre (mem : Mem) (rd wr fr : List Region) (low : Nat) (P : Addr) (a : Call) (tabs : List (Addr × Nat)) : Prop where
  rd : rd = (a.reads ++ tabs).map (fun b => ⟨b.1, b.2⟩) ++ [⟨P, 8⟩]
  wr : wr = [⟨a.dst, a.dstLen⟩, ⟨a.arena, a.arenaLen⟩, ⟨P + 8, 8⟩] ++ fr
  arg : mem.readW P 64 = a.args
  /-- The slices in Go's `Program`. -/
  ops : mem.readW a.args 64 = a.ops ∧ mem.readW (a.args + 8) 64 = BitVec.ofNat 64 a.n
  blk : mem.readW (a.args + 24) 64 = a.blk ∧ mem.readW (a.args + 32) 64 = BitVec.ofNat 64 a.blkLen
  arena : mem.readW (a.args + 48) 64 = a.arena ∧ mem.readW (a.args + 56) 64 = BitVec.ofNat 64 a.arenaLen
  dst : mem.readW (a.args + 72) 64 = a.dst ∧ mem.readW (a.args + 80) 64 = BitVec.ofNat 64 a.dstLen
  rank : mem.readW (a.args + 96) 64 = a.rank
  /-- User addresses. -/
  dhi : a.dst.toNat + a.dstLen < 2 ^ 48
  ahi : a.arena.toNat + a.arenaLen < 2 ^ 48
  bhi : ∀ b ∈ a.reads ++ tabs, b.1.toNat + b.2 < 2 ^ 48
  phi : P.toNat + 16 < 2 ^ 63
  plo : low ≤ P.toNat
  /-- What is written is apart from everything else. -/
  da : Apart a.dst a.dstLen a.arena a.arenaLen
  bd : ∀ b ∈ a.reads ++ tabs, Apart b.1 b.2 a.dst a.dstLen
  ba : ∀ b ∈ a.reads ++ tabs, Apart b.1 b.2 a.arena a.arenaLen
  dP : a.dst.toNat + a.dstLen + low ≤ P.toNat ∨ P.toNat + 16 ≤ a.dst.toNat
  aP : a.arena.toNat + a.arenaLen + low ≤ P.toNat ∨ P.toNat + 16 ≤ a.arena.toNat
  bP : ∀ b ∈ a.reads ++ tabs, b.1.toNat + b.2 + low ≤ P.toNat ∨ P.toNat + 16 ≤ b.1.toNat

/-- What holds when it returns. -/
structure Done (mem mem' : Mem) (fr : List Region) (P : Addr) (a : Call) : Prop where
  /-- The result is -1, or the number of the first step that is not fine. -/
  result : mem'.readW (P + 8) 64 = match bad (a.prog mem) (a.list mem) with | none => -1 | some i => BitVec.ofNat 64 i
  /-- If all steps are fine, and no merge has a child in its way, the buffers have what the steps give. -/
  out : bad (a.prog mem) (a.list mem) = none → (∀ o ∈ a.list mem, o.Clear (a.prog mem)) →
    (∀ j, j < a.dstLen → mem' (a.dst + BitVec.ofNat 64 j) = (run (a.prog mem) (a.list mem) (a.bufs mem)).dst j) ∧
    ∀ j, j < a.arenaLen → mem' (a.arena + BitVec.ofNat 64 j) = (run (a.prog mem) (a.list mem) (a.bufs mem)).arena j
  /-- Nothing has changed but the two buffers, the result and the frame. -/
  frame : ∀ x : Addr, ¬ (⟨a.dst, a.dstLen⟩ : Region).Contains x 1 → ¬ (⟨a.arena, a.arenaLen⟩ : Region).Contains x 1 → ¬ (⟨P + 8, 8⟩ : Region).Contains x 1 →
    (∀ r ∈ fr, ¬ r.Contains x 1) → mem' x = mem x

@[reducible] def lay (slots sp vec : Nat) (sym : Nat → Option String) : Lay := { args := 8, ret := 8, sp, slots, vec, sym, ptrs := true, shx := true }
end Minlz.Huffman
