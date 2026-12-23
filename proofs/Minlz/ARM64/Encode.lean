import Minlz.Encode.Abi
import Minlz.Encode.Fast.Whole
import Minlz.ARM64.Sim
/-! The encoders of plain blocks, proved on Verified Garbage's arm64 machine. -/
namespace Minlz.ARM64
open Minlz.Asm Minlz.Encode
open VG hiding Byte
open VG.AArch64 hiding Cond eval

/-- The frame is 64 bytes, in which the code after Go's prologue keeps nothing, so that the arguments begin at 72(SP). -/
def enc : Lay := ⟨72, 72, 72, 0⟩

/-- `code` is right for `src` of `lo` to `hi` bytes and a table of `tlen` bytes: from any state that `Pre` allows it returns, no instruction
having faulted, and there `Done` holds. Go's prologue leaves the arguments at 72(SP). -/
def Encoder {Lab : Type} (code : Lab → List (Ln Lab)) (entry : Lab) (lo hi tlen : Nat) : Prop :=
  ∀ (v : State) (dst src tmp : Addr) (dlen slen : Nat), Pre v.mem v.rd v.wr [] 0 (v.sp + 72) dst src tmp dlen slen tlen →
    v.sp.toNat + 72 < 2 ^ 64 → lo ≤ slen → slen ≤ hi →
    VRun vexec eval (vcode enc code) (fun t => Done v.mem t.mem v.wr (v.sp + 72) dst src dlen slen ∧ Kept v t) (vcode enc code entry) v

theorem Encoder.of {Lab : Type} {code : Lab → List (Ln Lab)} {entry : Lab} {lo hi w N : Nat} (all : Whole enc code) (h1 : 16 < lo) (h2 : hi ≤ 8388608)
    (h : ∀ {W : World} {src : Decode.Bytes}, Env W src w N → lo ≤ src.length → src.length ≤ hi → ∀ s : St,
      (∀ i, i < src.length → s.m (W.slo + i) = at' src i) → (∀ i, W.tlo ≤ i → i < W.thi → s.m i = 0) → Run code W (Fin W src) (code entry) s) :
    Encoder code entry lo hi (w * N) := by
  intro v dst src tmp dlen slen p hsp a1 a2
  have hP : v.sp.toNat + 72 = (v.sp + 72).toNat := by rw [BitVec.toNat_add]; exact (Nat.mod_eq_of_lt hsp).symm
  have ok : Lay.Ok enc := ⟨by decide, by decide, by decide, by decide⟩
  have hf : 0 < 0 → (⟨v.sp + 72 - BitVec.ofNat 64 0, 8 * 0⟩ : Region) ∈ ([] : List Region) := fun h => absurd h (by decide)
  have l := bytes_length (m := v.mem) (a := src) (n := slen)
  exact (run_vg all rfl hP (p.fixed ok rfl hf) (p.mrel rfl)
    ((h (p.env rfl (by omega) (by omega)) (by omega) (by omega) _ p.source p.table).same)).mono
      fun t ⟨u, _, q, g, e⟩ => ⟨p.done rfl hf (by decide) q g, e⟩

/-! ### Up to 64 KB, at the fastest level -/
macro "whole" : tactic => `(tactic| (intro l; cases l <;> first | decide +kernel | (rename_i l; cases l <;> decide +kernel)))
theorem encodeFastBlockAsm64K_vg : Encoder (Fast.code Fast.FastBlockAsm64K .arm64) .entry 33 65536 8192 :=
  .of (N := 4096) (by whole) (by decide) (by decide) fun E h1 h2 => Fast.run _ _ E (by decide) h1 h2
theorem encodeFastBlockAsm16K_vg : Encoder (Fast.code Fast.FastBlockAsm16K .arm64) .entry 33 65536 4096 :=
  .of (N := 2048) (by whole) (by decide) (by decide) fun E h1 h2 => Fast.run _ _ E (by decide) h1 h2
theorem encodeFastBlockAsm4K_vg : Encoder (Fast.code Fast.FastBlockAsm4K .arm64) .entry 33 65536 2048 :=
  .of (N := 1024) (by whole) (by decide) (by decide) fun E h1 h2 => Fast.run _ _ E (by decide) h1 h2
theorem encodeFastBlockAsm1K_vg : Encoder (Fast.code Fast.FastBlockAsm1K .arm64) .entry 33 65536 1024 :=
  .of (N := 512) (by whole) (by decide) (by decide) fun E h1 h2 => Fast.run _ _ E (by decide) h1 h2
#print axioms encodeFastBlockAsm64K_vg
#print axioms encodeFastBlockAsm16K_vg
#print axioms encodeFastBlockAsm4K_vg
#print axioms encodeFastBlockAsm1K_vg
end Minlz.ARM64
