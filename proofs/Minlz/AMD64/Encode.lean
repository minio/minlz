import Minlz.Encode.Abi
import Minlz.Encode.All
import Minlz.AMD64.Sim
/-! The encoders of plain blocks, proved on Verified Garbage's x86-64 machine. -/
namespace Minlz.AMD64
open Minlz.Asm Minlz.Encode
open VG hiding Byte
open VG.X86_64 hiding Src Cond

/-- The frame is 40 bytes with five slots, below which Go saves BP, so that the arguments begin at 56(SP). -/
def enc : Lay := { args := 72, ret := 72, sp := 56, slots := 5 }

/-- `code` is right for `src` of `lo` to `hi` bytes and a table of `tlen` bytes: from any state that `Pre` allows it returns, no instruction
having faulted, and there `Done` holds. Go's prologue leaves the arguments at 56(SP). -/
def Encoder {Lab : Type} (code : Lab → List (Ln Lab)) (entry : Lab) (lo hi tlen : Nat) : Prop :=
  ∀ (v : State) (dst src tmp : Addr) (dlen slen : Nat), Pre v.mem v.rd v.wr [⟨v.gpr .rsp, 40⟩] 56 (v.gpr .rsp + 56) dst src tmp dlen slen tlen →
    (v.gpr .rsp).toNat + 56 < 2 ^ 64 → lo ≤ slen → slen ≤ hi →
    VRun vexec eval (vcode enc code) (fun t => Done v.mem t.mem v.wr (v.gpr .rsp + 56) dst src dlen slen ∧ t.gpr .rsp = v.gpr .rsp)
      (vcode enc code entry) v

theorem Encoder.of {Lab : Type} {code : Arch → Lab → List (Ln Lab)} {entry : Lab} {lo hi w N : Nat} (all : Whole enc (code .amd64))
    (h : Right code entry lo hi w N) (h1 : 16 < lo := by decide) (h2 : hi ≤ 8388608 := by decide) :
    Encoder (code .amd64) entry lo hi (w * N) := by
  intro v dst src tmp dlen slen p hsp a1 a2
  have hP : (v.gpr .rsp).toNat + 56 = (v.gpr .rsp + 56).toNat := by rw [BitVec.toNat_add]; exact (Nat.mod_eq_of_lt hsp).symm
  have ok : Lay.Ok enc := ⟨by decide, by decide, by decide, by decide, .inl rfl⟩
  have hf : 0 < 5 → (⟨v.gpr .rsp + 56 - BitVec.ofNat 64 56, 8 * 5⟩ : Region) ∈ [(⟨v.gpr .rsp, 40⟩ : Region)] := fun _ => by
    rw [show v.gpr .rsp + 56 - BitVec.ofNat 64 56 = v.gpr .rsp by bv_omega]; exact List.mem_cons_self ..
  have l := bytes_length (m := v.mem) (a := src) (n := slen)
  exact (run_vg all (by decide) hP (p.fixed ok rfl hf) (p.mrel rfl) (fun _ _ h => by cases h)
    ((h _ (p.env rfl (by omega) (by omega)) (by omega) (by omega) _ p.source p.table).same)).mono
      fun t ⟨u, _, q, g, e⟩ => ⟨p.done rfl hf (by decide) q g, e⟩

macro "whole" : tactic => `(tactic| (intro l; cases l <;> first | decide +kernel | (rename_i l; cases l <;> decide +kernel)))

/-! ### The fastest level -/
theorem encodeFastBlockAsm64K_vg : Encoder (Fast.code Fast.FastBlockAsm64K .s .amd64) .entry 33 65536 8192 := .of (by whole) encodeFastBlockAsm64K_ok
theorem encodeFastBlockAsm16K_vg : Encoder (Fast.code Fast.FastBlockAsm16K .s .amd64) .entry 33 65536 4096 := .of (by whole) encodeFastBlockAsm16K_ok
theorem encodeFastBlockAsm4K_vg : Encoder (Fast.code Fast.FastBlockAsm4K .s .amd64) .entry 33 65536 2048 := .of (by whole) encodeFastBlockAsm4K_ok
theorem encodeFastBlockAsm1K_vg : Encoder (Fast.code Fast.FastBlockAsm1K .s .amd64) .entry 33 65536 1024 := .of (by whole) encodeFastBlockAsm1K_ok
theorem encodeFastBlockAsm2MB_vg : Encoder (Fast.code Fast.FastBlockAsm2MB .l .amd64) .entry 33 2097152 32768 := .of (by whole) encodeFastBlockAsm2MB_ok
theorem encodeFastBlockAsm512K_vg : Encoder (Fast.code Fast.FastBlockAsm512K .l .amd64) .entry 33 2097152 32768 := .of (by whole) encodeFastBlockAsm512K_ok
theorem encodeFastBlockAsm_vg : Encoder (Fast.code Fast.FastBlockAsm .x .amd64) .entry 33 8388608 65536 := .of (by whole) encodeFastBlockAsm_ok

/-! ### The middle level -/
theorem encodeBlockAsm64K_vg : Encoder (Mid.code Mid.BlockAsm64K .s .amd64) .entry 17 65536 16384 := .of (by whole) encodeBlockAsm64K_ok
theorem encodeBlockAsm16K_vg : Encoder (Mid.code Mid.BlockAsm16K .s .amd64) .entry 17 65536 8192 := .of (by whole) encodeBlockAsm16K_ok
theorem encodeBlockAsm4K_vg : Encoder (Mid.code Mid.BlockAsm4K .s .amd64) .entry 17 65536 2048 := .of (by whole) encodeBlockAsm4K_ok
theorem encodeBlockAsm1K_vg : Encoder (Mid.code Mid.BlockAsm1K .s .amd64) .entry 17 65536 1024 := .of (by whole) encodeBlockAsm1K_ok
theorem encodeBlockAsm2MB_vg : Encoder (Mid.code Mid.BlockAsm2MB .l .amd64) .entry 17 2097152 131072 := .of (by whole) encodeBlockAsm2MB_ok
theorem encodeBlockAsm512K_vg : Encoder (Mid.code Mid.BlockAsm512K .l .amd64) .entry 17 2097152 65536 := .of (by whole) encodeBlockAsm512K_ok
theorem encodeBlockAsm_vg : Encoder (Mid.code Mid.BlockAsm .x .amd64) .entry 17 8388608 131072 := .of (by whole) encodeBlockAsm_ok

/-! ### The better level -/
theorem encodeBetterBlockAsm64K_vg : Encoder (Better.code Better.BetterBlockAsm64K .s .amd64) .entry 17 65536 73728 := .of (by whole) encodeBetterBlockAsm64K_ok
theorem encodeBetterBlockAsm16K_vg : Encoder (Better.code Better.BetterBlockAsm16K .s .amd64) .entry 17 65536 36864 := .of (by whole) encodeBetterBlockAsm16K_ok
theorem encodeBetterBlockAsm4K_vg : Encoder (Better.code Better.BetterBlockAsm4K .s .amd64) .entry 17 65536 10240 := .of (by whole) encodeBetterBlockAsm4K_ok
theorem encodeBetterBlockAsm1K_vg : Encoder (Better.code Better.BetterBlockAsm1K .s .amd64) .entry 17 65536 4608 := .of (by whole) encodeBetterBlockAsm1K_ok
theorem encodeBetterBlockAsm512K_vg : Encoder (Better.code Better.BetterBlockAsm512K .m .amd64) .entry 17 524288 294912 := .of (by whole) encodeBetterBlockAsm512K_ok
theorem encodeBetterBlockAsm2MB_vg : Encoder (Better.code Better.BetterBlockAsm2MB .l .amd64) .entry 17 2097152 589824 := .of (by whole) encodeBetterBlockAsm2MB_ok
theorem encodeBetterBlockAsm_vg : Encoder (Better.code Better.BetterBlockAsm .x .amd64) .entry 17 8388608 589824 := .of (by whole) encodeBetterBlockAsm_ok

#print axioms encodeFastBlockAsm64K_vg
#print axioms encodeFastBlockAsm16K_vg
#print axioms encodeFastBlockAsm4K_vg
#print axioms encodeFastBlockAsm1K_vg
#print axioms encodeFastBlockAsm2MB_vg
#print axioms encodeFastBlockAsm512K_vg
#print axioms encodeFastBlockAsm_vg
#print axioms encodeBlockAsm64K_vg
#print axioms encodeBlockAsm16K_vg
#print axioms encodeBlockAsm4K_vg
#print axioms encodeBlockAsm1K_vg
#print axioms encodeBlockAsm2MB_vg
#print axioms encodeBlockAsm512K_vg
#print axioms encodeBlockAsm_vg
#print axioms encodeBetterBlockAsm64K_vg
#print axioms encodeBetterBlockAsm16K_vg
#print axioms encodeBetterBlockAsm4K_vg
#print axioms encodeBetterBlockAsm1K_vg
#print axioms encodeBetterBlockAsm512K_vg
#print axioms encodeBetterBlockAsm2MB_vg
#print axioms encodeBetterBlockAsm_vg
end Minlz.AMD64
