import minlz_gen
import Minlz.TCB.AMD64.Abi
import Minlz.TCB.ARM64.Abi
import Minlz.Search.Code
/-! What is trusted of every call of assembly in Go: it is a run of the machine code, and `At` says how Go keeps a slice in memory. Here is also what is trusted of `packBits`, and
what entry of a phrase book the bytes in Go are. -/
open Go2Lean Std.WP
open VG (Mem Addr)
open Minlz (Cpu)
open Minlz.Huffman (Job Given buf)
namespace Minlz
/-- **Trusted**: a run of the code from `v` ends in `t`, so `t` is all that is proved of where such a run ends. -/
def EndsIn (C : Cpu) (L : Asm.Lay) {Lab : Type} (code : Lab → List (Asm.Ln Lab)) (l : Lab) (v t : C.State) : Prop := ∀ Q, C.Runs L code Q l v → Q t
/-- **Trusted**: the code is called for the job `J`, with `v` after its prologue, and returns in `t`. -/
structure Job.Ran (J : Job) (C : Cpu) (L : Asm.Lay) {Lab : Type} (code : Lab → List (Asm.Ln Lab)) (l : Lab) (v t : C.State) : Prop where
  given : Given (C.mem v) (C.rd v) (C.wr v) (L.frame (C.sp v)) L.low (C.sp v + BitVec.ofNat 64 L.sp) J.args J.out J.writes J.reads
  sp : (C.sp v).toNat + L.sp < 2 ^ 64
  ends : EndsIn C L code l v t
namespace Search
/-- **Trusted**: a call of one of the three functions, from the memory `m` to the memory `m'`. -/
inductive Ran (dst src : Addr) (n : Nat) (c c' : BitVec 64) : Mem → Mem → Prop
  | sse2 {v t} : Job.Ran (packBits 256 dst src n c c') AMD64.cpu (AMD64.packBitsLay 16) SSE2.code .entry v t → Ran dst src n c c' (AMD64.cpu.mem v) (AMD64.cpu.mem t)
  | avx2 {v t} : Job.Ran (packBits 256 dst src n c c') AMD64.cpu (AMD64.packBitsLay 32) AVX2.code .entry v t → Ran dst src n c c' (AMD64.cpu.mem v) (AMD64.cpu.mem t)
  | neon {v t} : Job.Ran (packBits 128 dst src n c c') ARM64.cpu ARM64.packBitsLay NEON.code .entry v t → Ran dst src n c c' (ARM64.cpu.mem v) (ARM64.cpu.mem t)
end Search
end Minlz
namespace minlz
/-- The bytes of a slice are at `a`. -/
def At (m : Mem) (a : Addr) (b : Slice UInt8) : Prop := ∀ i, i < b.data.size → m (a + BitVec.ofNat 64 i) = (b.data[i]!).toBitVec

/-- **Trusted**: `packBits` calls one of the three functions with its slices. That is only asked of the calls that the contract
permits: a table has a multiple of 256 entries, and at most `2 ^ 23`, so there is memory for both slices. -/
def packBits.IsAsm : Prop := ∀ dst src w, src.data.size = 8 * dst.data.size → src.data.size % 256 = 0 → src.data.size ≤ 8388608 →
  ∃ d s c c' m m', Minlz.Search.Ran d s src.data.size c c' m m' ∧ At m s src ∧
    ∃ dst' src', packBits dst src w = .ok ((dst', src'), w) ∧ dst'.data.size = dst.data.size ∧ src'.data.size = src.data.size ∧ At m' d dst' ∧ At m' s src'

/-- What entry `e` of a phrase book is. -/
def entry (buf : Slice UInt8) (dir : Slice UInt32) (e : Nat) : List (BitVec 8) :=
  (List.range ((dir.data[e]!).toNat / 2 ^ 24)).map fun i => (buf.data[(dir.data[e]!).toNat % 2 ^ 24 + i]!).toBitVec

end minlz
