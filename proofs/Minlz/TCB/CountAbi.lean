import Minlz.TCB.Count
import Minlz.TCB.Cpu
/-! What the functions are given that count what the streams of a SIMD block use, and what they do. `Record` is for those that take a chunk's record. -/
namespace Minlz.Simd.Count
open Minlz.Asm
open VG (Mem Addr Region)
/-- The size of the results after the first one: numbers, and the byte `ok`. -/
def more (x : Form) (g : Fn) : Nat := 8 * (g.outs x - 1) + 1
/-- What a function is given, at its first instruction after Go's prologue: the arguments, at `P`, are the address `b` and the length `n` of
a stream, which is above 0 and a multiple of `k`. It may read the stream, the tables `T` and its arguments, and write its results, and may touch
nothing else. -/
structure Pre (x : Form) (k : Nat) (g : Fn) (mem : Mem) (rd wr : List Region) (P b : Addr) (n : Nat) (T : List (Addr × Nat) := []) : Prop where
  rd : rd = [⟨b, n⟩, ⟨P, 16⟩] ++ T.map fun t => ⟨t.1, t.2⟩
  wr : wr = [⟨P + 16, 8⟩, ⟨P + 24, more x g⟩]
  a0 : mem.readW P 64 = b
  a8 : mem.readW (P + 8) 64 = BitVec.ofNat 64 n
  pos : 0 < n
  rows : n % k = 0
  /-- User addresses. -/
  bhi : b.toNat + n < 2 ^ 48
  phi : P.toNat + 72 < 2 ^ 48
  bP : b.toNat + n ≤ P.toNat ∨ P.toNat + 24 + more x g ≤ b.toNat
  tabs : ∀ t ∈ T, t.1.toNat + t.2 < 2 ^ 48 ∧ (t.1.toNat + t.2 ≤ P.toNat ∨ P.toNat + 24 + more x g ≤ t.1.toNat) := by simp
/-- What holds when it returns: its results count the stream, and nothing else has changed. -/
structure Done (x : Form) (g : Fn) (mem mem' : Mem) (P b : Addr) (n : Nat) : Prop where
  counts : Counts x (fun i => mem (b + BitVec.ofNat 64 i)) n (fun k => (mem'.readW (P + 16 + BitVec.ofNat 64 (8 * k)) 64).toNat)
    (mem' (P + 16 + BitVec.ofNat 64 (8 * g.outs x))).toNat g
  frame : ∀ a : Addr, ¬ (⟨P + 16, 8 + more x g⟩ : Region).Contains a 1 → mem' a = mem a

def lay (vec : Nat) (sym : Nat → Option String := fun _ => none) : Lay := { sym, args := 16, ret := 16, sp := 8, slots := 0, vec, ptrs := true, res := true }

end Minlz.Simd.Count

namespace Minlz.Simd.Count
open Minlz.Asm Minlz.Simd
namespace Record
open VG (Mem Addr Region)
/-- The record at `c` as numbers of 8 bytes, by their offsets. -/
def nums (mem : Mem) (c : Addr) (k : Nat) : Nat := (mem.readW (c + BitVec.ofNat 64 k) 64).toNat
/-- What a function is given, at its first instruction after Go's prologue: its argument, at `P`, is the address `c` of a chunk's record, which
says that the function's stream is the `len` bytes at `b`. It may read the stream and its argument, may read and write the record, and may touch
nothing else. -/
structure Pre (g : Part) (mem : Mem) (rd wr : List Region) (P c b : Addr) (len : Nat) : Prop where
  rd : rd = [⟨b, len⟩, ⟨P, 8⟩]
  wr : wr = [⟨c, 264⟩]
  arg : mem.readW P 64 = c
  base : mem.readW (c + BitVec.ofNat 64 g.at) 64 = b
  size : mem.readW (c + BitVec.ofNat 64 (g.at + 8)) 64 = BitVec.ofNat 64 len
  /-- User addresses. -/
  chi : c.toNat + 264 < 2 ^ 48
  bhi : b.toNat + len < 2 ^ 48
  phi : P.toNat + 16 < 2 ^ 63
  /-- The record, the stream, and the argument with the 8 bytes after it, which are Go's, have no byte in common. -/
  cb : c.toNat + 264 ≤ b.toNat ∨ b.toNat + len ≤ c.toNat
  cP : c.toNat + 264 ≤ P.toNat ∨ P.toNat + 16 ≤ c.toNat
  bP : b.toNat + len ≤ P.toNat ∨ P.toNat + 16 ≤ b.toNat
/-- What holds when it returns. If the function before it accepted its stream, and this stream has as many bytes as the counts say, the record has
what those bytes count for. Otherwise nothing is counted, and the record says so. -/
structure Done (g : Part) (mem mem' : Mem) (c b : Addr) (len : Nat) : Prop where
  counts : if (g = .tok ∨ nums mem c 224 = g.before) ∧ nums mem c g.need ≤ len then Tally (fun i => mem (b + BitVec.ofNat 64 i)) (nums mem c g.need) (nums mem c) (nums mem' c) g
    else nums mem' c 224 = 0
  /-- Only the numbers that the function sets have changed. -/
  frame : ∀ a : Addr, (∀ k ∈ g.sets, ¬ (⟨c + BitVec.ofNat 64 k, 8⟩ : Region).Contains a 1) → mem' a = mem a

/-- The use of the stack, for vectors of `vec` bytes. -/
def lay (vec : Nat) : Lay := { args := 8, ret := 8, sp := 8, slots := 0, vec, ptrs := true, shx := true, out := false }
end Record
end Minlz.Simd.Count

namespace Minlz.Simd.Count.AMD64
open Minlz.Asm Minlz.Simd
/-- How amd64 gives its counts. -/
def form : Form := ⟨2, 4, true⟩
end Minlz.Simd.Count.AMD64

namespace Minlz.Simd.Count.ARM64
open Minlz.Asm Minlz.Simd
/-- How arm64 gives its counts. -/
def form : Form := ⟨1, 1, false⟩
end Minlz.Simd.Count.ARM64
