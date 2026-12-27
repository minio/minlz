import Minlz.TCB.HuffmanEncode
import Minlz.TCB.Histogram
import Minlz.TCB.SearchTable
import Minlz.TCB.HuffmanTables
import Minlz.TCB.SimdAbi
/-! Functions that only have arguments, buffers and a result: what each of them is given, and what it does. These are those of the Huffman encoder, and `packBits`. -/
namespace Minlz.Huffman
open Minlz.Asm
open VG (Mem Addr Region)
open Simd (Apart)
/-- What a function is given, at its first instruction after Go's prologue. Its arguments are from `P` on, 8 bytes each, where the arguments of one byte
that are next to each other share 8, of which the rest may be anything. It may read `reads` and its arguments, may read and write `writes` and, if it has a
result, the 8 bytes for it after the arguments and its own frame, `fr`, which is in the `low` bytes below `P`, and may touch nothing else. -/
structure Given (mem : Mem) (rd wr fr : List Region) (low : Nat) (P : Addr) (args : List (BitVec 64)) (out : Bool) (writes reads : List (Addr × Nat)) : Prop where
  rd : rd = reads.map (fun b => ⟨b.1, b.2⟩) ++ [⟨P, 8 * args.length⟩]
  wr : wr = writes.map (fun b => ⟨b.1, b.2⟩) ++ (if out then [⟨P + BitVec.ofNat 64 (8 * args.length), 8⟩] else []) ++ fr
  has : ∀ k (h : k < args.length), mem.readW (P + BitVec.ofNat 64 (8 * k)) 64 = args[k]
  /-- User addresses. -/
  hi : ∀ b ∈ writes ++ reads, b.1.toNat + b.2 < 2 ^ 48
  phi : P.toNat + 8 * args.length + 8 < 2 ^ 63
  plo : low ≤ P.toNat
  /-- What is written is apart from everything else. -/
  apart : writes.Pairwise fun b c => Apart b.1 b.2 c.1 c.2
  sep : ∀ b ∈ writes, ∀ c ∈ reads, Apart b.1 b.2 c.1 c.2
  own : ∀ b ∈ writes ++ reads, b.1.toNat + b.2 + low ≤ P.toNat ∨ P.toNat + (8 * args.length + 8) ≤ b.1.toNat
/-- Nothing has changed but `writes`, the result and the frame. -/
def Frame (mem mem' : Mem) (fr : List Region) (P : Addr) (args : List (BitVec 64)) (writes : List (Addr × Nat)) : Prop :=
  ∀ x : Addr, (∀ b ∈ writes, ¬ (⟨b.1, b.2⟩ : Region).Contains x 1) → ¬ (⟨P + BitVec.ofNat 64 (8 * args.length), 8⟩ : Region).Contains x 1 →
    (∀ r ∈ fr, ¬ r.Contains x 1) → mem' x = mem x

/-- The use of the stack: `n` arguments from `sp` above the stack pointer on, and `slots` slots, of which the first `arr` are an array. -/
@[reducible] def encLay (slots sp arr vec n : Nat) (out : Bool) (sym : Nat → Option String) : Lay := { args := 8 * n, ret := 8 * n, sp, slots, arr, vec, sym, ptrs := true, shx := true, out }

/-- What a function leaves: `m` is the memory at the end, as the proof's machine has it. -/
def Leaves (mem mem' : Mem) (fr : List Region) (P : Addr) (args : List (BitVec 64)) (writes : List (Addr × Nat)) (Q : (Nat → Byte) → Nat → Prop) : Prop :=
  (∃ m, Q m (mem'.readW (P + BitVec.ofNat 64 (8 * args.length)) 64).toNat ∧ ∀ b ∈ writes, ∀ j, j < b.2 → m (b.1.toNat + j) = mem' (b.1 + BitVec.ofNat 64 j)) ∧ Frame mem mem' fr P args writes
end Minlz.Huffman

namespace Minlz.Huffman
open Minlz.Asm
open VG (Mem Addr)
/-- The bytes from `A` on. -/
def buf (mem : Mem) (A : Addr) (i : Nat) : Byte := mem (A + BitVec.ofNat 64 i)
/-- A call. `fine` is what has to hold of the numbers, and `does mem m r` says that the memory `m` and the result `r` are right, if the call began with `mem`. -/
structure Job where
  args : List (BitVec 64)
  out : Bool
  writes : List (Addr × Nat)
  reads : List (Addr × Nat)
  fine : Mem → Prop
  does : Mem → (Nat → Byte) → Nat → Prop
/-- **The code does the job on the CPU `C`.** From any state that `Given` allows, for numbers that are `fine`, it returns, no instruction having faulted,
nothing has changed that it may not write, and what it wrote is right. `L` is its use of the stack, and has the names of its tables. -/
def Job.Done (J : Job) (C : Cpu) (L : Lay) {Lab : Type} (code : Lab → List (Ln Lab)) (entry : Lab) (v : C.State) : Prop :=
  Given (C.mem v) (C.rd v) (C.wr v) (L.frame (C.sp v)) L.low (C.sp v + BitVec.ofNat 64 L.sp) J.args J.out J.writes J.reads → J.fine (C.mem v) → (C.sp v).toNat + L.sp < 2 ^ 64 →
    C.Runs L code (fun t => Leaves (C.mem v) (C.mem t) (L.frame (C.sp v)) (C.sp v + BitVec.ofNat 64 L.sp) J.args J.writes (J.does (C.mem v)) ∧ C.Kept v t) entry v

/-- The `n` bytes at `src` are ranked by the table `s2r`, and the result is the largest rank. `n` is a multiple of `w`. -/
def gather (w : Nat) (ranks src s2r : Addr) (n : Nat) : Job where
  args := [ranks, src, BitVec.ofNat 64 n, s2r]
  out := true
  writes := [(ranks, n)]
  reads := [(src, n), (s2r, 256)]
  fine _ := n % w = 0 ∧ 0 < n
  does mem m r := Ranked (buf mem s2r) (buf mem src) n (fun i => m (ranks.toNat + i)) (r % 256)
/-- `n` ranks are split at `thr`, the low byte of `w`: the larger ones go to `right`, the others stay. The result is how many are larger. The code may write `nr` bytes at
`right` and `nb` for the bitmap, which can be more than it is asked for. `tabs` are its tables, and `ok` is what they have to hold, and what `n` has to be. -/
def partFull (ranks right bm : Addr) (n nr nb thr : Nat) (w : BitVec 64) (tabs : List (Addr × Nat)) (ok : Mem → Prop) : Job where
  args := [ranks, right, bm, BitVec.ofNat 64 n, w]
  out := true
  writes := [(ranks, n), (right, nr), (bm, nb)]
  reads := tabs
  fine mem := w.toNat % 256 = thr ∧ ok mem
  does mem m r := Split thr n (buf mem ranks) (fun i => m (bm.toNat + i)) (some fun i => m (right.toNat + i)) (some fun i => m (ranks.toNat + i)) ∧ r = ones (fun i => m (bm.toNat + i)) n
/-- The same if only the larger ones are wanted. -/
def partRight (ranks right bm : Addr) (n nr nb thr : Nat) (w : BitVec 64) (tabs : List (Addr × Nat)) (ok : Mem → Prop) : Job where
  args := [ranks, right, bm, BitVec.ofNat 64 n, w]
  out := true
  writes := [(right, nr), (bm, nb)]
  reads := (ranks, n) :: tabs
  fine mem := w.toNat % 256 = thr ∧ ok mem
  does mem m r := Split thr n (buf mem ranks) (fun i => m (bm.toNat + i)) (some fun i => m (right.toNat + i)) none ∧ r = ones (fun i => m (bm.toNat + i)) n
/-- The same if only the bitmap is wanted. -/
def partNone (ranks bm : Addr) (n nb thr : Nat) (w : BitVec 64) (tabs : List (Addr × Nat)) (ok : Mem → Prop) : Job where
  args := [ranks, bm, BitVec.ofNat 64 n, w]
  out := true
  writes := [(bm, nb)]
  reads := (ranks, n) :: tabs
  fine mem := w.toNat % 256 = thr ∧ ok mem
  does mem m r := Split thr n (buf mem ranks) (fun i => m (bm.toNat + i)) none none ∧ r = ones (fun i => m (bm.toNat + i)) n
/-- The ranks fit `d` bits, less `base`. These are the two low bytes of `w`. -/
def Codes (mem : Mem) (ranks : Addr) (n d base : Nat) (w : BitVec 64) : Prop :=
  w.toNat % 256 = d ∧ w.toNat / 256 % 256 = base ∧ ∀ j, j < n → base ≤ (buf mem ranks j).toNat ∧ (buf mem ranks j).toNat < base + 2 ^ d
/-- `n` codes are packed vertically, in lanes of `ln` bytes. -/
def vertPack (dst ranks : Addr) (n ln d base : Nat) (w : BitVec 64) : Job where
  args := [dst, ranks, BitVec.ofNat 64 n, BitVec.ofNat 64 ln, w]
  out := false
  writes := [(dst, n * d / 8)]
  reads := [(ranks, n)]
  fine mem := (ln = 16 ∨ ln = 64) ∧ (2 ≤ d ∧ d ≤ 7) ∧ (n % (8 * ln) = 0 ∧ 0 < n) ∧ Codes mem ranks n d base w
  does mem m _ := Packed (fun i => m (dst.toNat + i)) (vert ln d) d base n (buf mem ranks)
/-- Codes are packed one after the other, into at most `z` bytes. The result is how many, a multiple of 16, and Go code packs the rest. If they have 8 bits,
there has to be room for all. `T` is its table. -/
def natPack (dst ranks : Addr) (n z d base : Nat) (w : BitVec 64) (T : Addr) : Job where
  args := [dst, ranks, BitVec.ofNat 64 n, BitVec.ofNat 64 z, w]
  out := true
  writes := [(dst, z)]
  reads := [(ranks, n), (T, 640)]
  fine mem := (2 ≤ d ∧ d ≤ 8) ∧ (d = 8 → n ≤ z) ∧ Codes mem ranks n d base w ∧ ∀ e q i, 2 ≤ e → e < 8 → q < 5 → i < 16 → buf mem T (80 * e + (16 * q + i)) = packTab e q i
  does mem m r := r ≤ n ∧ r % 16 = 0 ∧ Packed (fun i => m (dst.toNat + i)) (natural d) d base r (buf mem ranks)
/-- All `n` codes of a region are packed: `a` of them in blocks of 512, `b` in blocks of 128, and the others one after the other. `tabs` are its tables, and `ok` what these have to hold. -/
def pack (dst ranks : Addr) (n a b d base : Nat) (w : BitVec 64) (tabs : List (Addr × Nat)) (ok : Mem → Prop) : Job where
  args := [dst, ranks, BitVec.ofNat 64 n, BitVec.ofNat 64 a, BitVec.ofNat 64 b, w]
  out := false
  writes := [(dst, (n * d + 7) / 8)]
  reads := (ranks, n) :: tabs
  fine mem := (2 ≤ d ∧ d ≤ 8) ∧ (a % 512 = 0 ∧ b % 128 = 0 ∧ a + b ≤ n ∧ (d = 8 → a = 0 ∧ b = 0)) ∧ Codes mem ranks n d base w ∧ ok mem
  does mem m _ := FlatCodes d base n a b (buf mem ranks) fun i => m (dst.toNat + i)
/-- How often each byte is among the `n` at `src` is added to the 256 counters at `h`. The code also writes 65600 bytes at `scratch` and its frame of 584 bytes, which is at `sp`. -/
def hist (h src scratch sp : Addr) (n : Nat) (tabs : List (Addr × Nat)) (ok : Mem → Prop) : Job where
  args := [h, src, BitVec.ofNat 64 n, scratch]
  out := false
  writes := [(h, 1024), (scratch, 65600), (sp, 584)]
  reads := (src, n) :: tabs
  fine mem := 0 < n ∧ ok mem
  does mem m _ := Counted (buf mem h) (buf mem src) n fun i => m (h.toNat + i)
end Minlz.Huffman

namespace Minlz.Search
open Minlz.Asm Minlz.Huffman
open VG (Addr)
/-- The `n` entries at `src` are packed into the `n / 8` bytes at `dst`. `n` is a multiple of `w`. `c` and `c'` are the capacities of Go's slices, which the code does not look at. -/
def packBits (w : Nat) (dst src : Addr) (n : Nat) (c c' : BitVec 64) : Job where
  args := [dst, BitVec.ofNat 64 (n / 8), c, src, BitVec.ofNat 64 n, c']
  out := false
  writes := [(dst, n / 8)]
  reads := [(src, n)]
  fine mem := n % w = 0 ∧ Entries (buf mem src) n
  does mem m _ := Bits (buf mem src) (fun i => m (dst.toNat + i)) n
end Minlz.Search
