import Minlz.Simd.Encode.Abi
import Minlz.ARM64.Sim
/-! The encoders of SIMD blocks, proved on Verified Garbage's arm64 machine. -/
namespace Minlz.ARM64
open Minlz.Asm Minlz.SimdEnc
open VG hiding Byte
open VG.AArch64 hiding Cond eval

/-- `code`, whose arguments take `ret` bytes, is right for a table of `tlen` bytes with entries of `w` bytes: from any state that `Pre` allows it
returns, no instruction having faulted, and there `Done` holds. The frame is 112 bytes, of which the first 8 have the return address, and
the code keeps `slots` numbers of 8 bytes behind that. The arguments begin at 120(SP). -/
def SimdEncoder (code : Lab → List (Ln Lab)) (slots ret w tlen : Nat) : Prop :=
  ∀ (s : State) (a : Args), Pre s.mem s.rd s.wr [⟨s.sp + 8, 8 * slots⟩] 112 (s.sp + 120) ret w tlen a → s.sp.toNat + 120 < 2 ^ 64 →
    VRun vexec eval (vcode (lay ret 120 slots 8) code) (fun t => Done s.mem t.mem s.wr (s.sp + 120) ret w tlen a ∧ Kept s t) (vcode (lay ret 120 slots 8) code .entry) s

theorem SimdEncoder.of {l : L} {v : V} {slots ret : Nat} (all : Whole (lay ret 120 slots 8) (real l v .arm64)) (hr : ret = 40 ∨ ret = 56 := by decide) (hl : l ≠ .better → ret = 40 := by first | exact fun _ => rfl | exact fun h => absurd rfl h)
    (hs : slots = 10 ∨ slots = 11 := by decide) : SimdEncoder (real l v .arm64) slots ret v.w (v.w * SimdEnc.size l v) := by
  intro s a p hsp
  have hP : s.sp.toNat + 120 = (s.sp + 120).toNat := by rw [BitVec.toNat_add]; exact (Nat.mod_eq_of_lt hsp).symm
  have ok : (lay ret 120 slots 8).Ok := by rcases hr with rfl | rfl <;> rcases hs with rfl | rfl <;> exact ⟨by decide, by decide, by decide, by decide, .inl rfl⟩
  have lo : (lay ret 120 slots 8).low = 112 := by rcases hs with rfl | rfl <;> rfl
  have hf : 0 < slots → (⟨s.sp + 120 - BitVec.ofNat 64 112, 8 * slots⟩ : Region) ∈ [(⟨s.sp + 8, 8 * slots⟩ : Region)] := fun _ => by
    rw [show s.sp + 120 - BitVec.ofNat 64 112 = s.sp + 8 by bv_omega]; exact List.mem_cons_self ..
  have hw : 0 < v.w := by cases v <;> decide
  exact (run_vg all hP (p.fixed hr ok lo hf) (p.mrel lo) (fun _ _ h => by cases h) (SimdEnc.run (p.env rfl) _ (p.given hl rfl)).same).mono
    fun t ⟨u, _, q, g, e⟩ => ⟨p.done hw hr lo (by omega) hf rfl q g, e⟩

theorem encodeFastBlockSIMDAsm_vg : SimdEncoder (real .fast .w4 .arm64) 10 40 4 32768 := .of (by simd_whole)
theorem encodeFastBlockSIMDAsm64K_vg : SimdEncoder (real .fast .w2 .arm64) 10 40 2 16384 := .of (by simd_whole)
theorem encodeBlockSIMDAsm_vg : SimdEncoder (real .mid .w4 .arm64) 11 40 4 131072 := .of (by simd_whole)
theorem encodeBlockSIMDAsm64K_vg : SimdEncoder (real .mid .w2 .arm64) 11 40 2 32768 := .of (by simd_whole)
theorem encodeBetterBlockSIMDAsm_vg : SimdEncoder (real .better .w4 .arm64) 11 56 4 589824 := .of (by simd_whole)
theorem encodeBetterBlockSIMDAsm64K_vg : SimdEncoder (real .better .w2 .arm64) 11 56 2 147456 := .of (by simd_whole)

#print axioms encodeFastBlockSIMDAsm_vg
#print axioms encodeFastBlockSIMDAsm64K_vg
#print axioms encodeBlockSIMDAsm_vg
#print axioms encodeBlockSIMDAsm64K_vg
#print axioms encodeBetterBlockSIMDAsm_vg
#print axioms encodeBetterBlockSIMDAsm64K_vg
end Minlz.ARM64
