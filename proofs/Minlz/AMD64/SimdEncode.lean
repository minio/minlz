import Minlz.Simd.Encode.Abi
import Minlz.AMD64.Sim
/-! The encoders of SIMD blocks, proved on Verified Garbage's x86-64 machine. -/
namespace Minlz.AMD64
open Minlz.Asm Minlz.SimdEnc
open VG hiding Byte
open VG.X86_64 hiding Src Cond

/-- `code`, whose arguments take `ret` bytes, is right for a table of `tlen` bytes with entries of `w` bytes: from any state that `Pre` allows it
returns, no instruction having faulted, and there `Done` holds. The frame is 88 bytes, above which Go saves BP, so that the arguments
begin at 104(SP). -/
def SimdEncoder (code : Lab → List (Ln Lab)) (ret w tlen : Nat) : Prop :=
  ∀ (s : State) (a : Args), Pre s.mem s.rd s.wr [⟨s.gpr .rsp, 88⟩] 104 (s.gpr .rsp + 104) ret w tlen a → (s.gpr .rsp).toNat + 104 < 2 ^ 64 →
    VRun vexec eval (vcode (lay ret 104 11 0) code) (fun t => Done s.mem t.mem s.wr (s.gpr .rsp + 104) ret w tlen a ∧ t.gpr .rsp = s.gpr .rsp)
      (vcode (lay ret 104 11 0) code .entry) s

theorem SimdEncoder.of {l : L} {v : V} {ret : Nat} (all : Whole (lay ret 104 11 0) (real l v .amd64)) (hr : ret = 40 ∨ ret = 56 := by decide) (hl : l ≠ .better → ret = 40 := by first | exact fun _ => rfl | exact fun h => absurd rfl h) :
    SimdEncoder (real l v .amd64) ret v.w (v.w * size l v) := by
  intro s a p hsp
  have hP : (s.gpr .rsp).toNat + 104 = (s.gpr .rsp + 104).toNat := by rw [BitVec.toNat_add]; exact (Nat.mod_eq_of_lt hsp).symm
  have ok : (lay ret 104 11 0).Ok := by rcases hr with rfl | rfl <;> exact ⟨by decide, by decide, by decide, by decide, .inl rfl⟩
  have hf : 0 < 11 → (⟨s.gpr .rsp + 104 - BitVec.ofNat 64 104, 8 * 11⟩ : Region) ∈ [(⟨s.gpr .rsp, 88⟩ : Region)] := fun _ => by
    rw [show s.gpr .rsp + 104 - BitVec.ofNat 64 104 = s.gpr .rsp by bv_omega]; exact List.mem_cons_self ..
  have hw : 0 < v.w := by cases v <;> decide
  exact (run_vg all (Nat.le_refl _) hP (p.fixed hr ok rfl hf) (p.mrel rfl) (fun _ _ h => by cases h) (SimdEnc.run (p.env rfl) _ (p.given hl rfl)).same).mono
    fun t ⟨u, _, q, g, e⟩ => ⟨p.done hw hr rfl (by decide) hf rfl q g, e⟩

theorem encodeFastBlockSIMDAsm_vg : SimdEncoder (real .fast .w4 .amd64) 40 4 32768 := .of (by simd_whole)
theorem encodeFastBlockSIMDAsm64K_vg : SimdEncoder (real .fast .w2 .amd64) 40 2 16384 := .of (by simd_whole)
theorem encodeBlockSIMDAsm_vg : SimdEncoder (real .mid .w4 .amd64) 40 4 131072 := .of (by simd_whole)
theorem encodeBlockSIMDAsm64K_vg : SimdEncoder (real .mid .w2 .amd64) 40 2 32768 := .of (by simd_whole)
theorem encodeBetterBlockSIMDAsm_vg : SimdEncoder (real .better .w4 .amd64) 56 4 589824 := .of (by simd_whole)
theorem encodeBetterBlockSIMDAsm64K_vg : SimdEncoder (real .better .w2 .amd64) 56 2 147456 := .of (by simd_whole)

#print axioms encodeFastBlockSIMDAsm_vg
#print axioms encodeFastBlockSIMDAsm64K_vg
#print axioms encodeBlockSIMDAsm_vg
#print axioms encodeBlockSIMDAsm64K_vg
#print axioms encodeBetterBlockSIMDAsm_vg
#print axioms encodeBetterBlockSIMDAsm64K_vg
end Minlz.AMD64
