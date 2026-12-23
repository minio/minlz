import Minlz.Encode.Abi
import Minlz.Encode.Fast.Whole
import Minlz.AMD64.Sim
/-! The encoders of plain blocks, proved on Verified Garbage's x86-64 machine. -/
namespace Minlz.AMD64
open Minlz.Asm Minlz.Encode
open VG hiding Byte
open VG.X86_64 hiding Src Cond

/-- The frame is 40 bytes with five slots, below which Go saves BP, so that the arguments begin at 56(SP). -/
def enc : Lay := ⟨72, 72, 56, 5⟩

/-- `code` is right for `src` of `lo` to `hi` bytes and a table of `tlen` bytes: from any state that `Pre` allows it returns, no instruction
having faulted, and there `Done` holds. Go's prologue leaves the arguments at 56(SP). -/
def Encoder {Lab : Type} (code : Lab → List (Ln Lab)) (entry : Lab) (lo hi tlen : Nat) : Prop :=
  ∀ (v : State) (dst src tmp : Addr) (dlen slen : Nat), Pre v.mem v.rd v.wr [⟨v.gpr .rsp, 40⟩] 56 (v.gpr .rsp + 56) dst src tmp dlen slen tlen →
    (v.gpr .rsp).toNat + 56 < 2 ^ 64 → lo ≤ slen → slen ≤ hi →
    VRun vexec eval (vcode enc code) (fun t => Done v.mem t.mem v.wr (v.gpr .rsp + 56) dst src dlen slen ∧ t.gpr .rsp = v.gpr .rsp)
      (vcode enc code entry) v

theorem Encoder.of {Lab : Type} {code : Lab → List (Ln Lab)} {entry : Lab} {lo hi w N : Nat} (all : Whole enc code) (h1 : 16 < lo) (h2 : hi ≤ 8388608)
    (h : ∀ {W : World} {src : Decode.Bytes}, Env W src w N → lo ≤ src.length → src.length ≤ hi → ∀ s : St,
      (∀ i, i < src.length → s.m (W.slo + i) = at' src i) → (∀ i, W.tlo ≤ i → i < W.thi → s.m i = 0) → Run code W (Fin W src) (code entry) s) :
    Encoder code entry lo hi (w * N) := by
  intro v dst src tmp dlen slen p hsp a1 a2
  have hP : (v.gpr .rsp).toNat + 56 = (v.gpr .rsp + 56).toNat := by rw [BitVec.toNat_add]; exact (Nat.mod_eq_of_lt hsp).symm
  have ok : Lay.Ok enc := ⟨by decide, by decide, by decide, by decide⟩
  have hf : 0 < 5 → (⟨v.gpr .rsp + 56 - BitVec.ofNat 64 56, 8 * 5⟩ : Region) ∈ [(⟨v.gpr .rsp, 40⟩ : Region)] := fun _ => by
    rw [show v.gpr .rsp + 56 - BitVec.ofNat 64 56 = v.gpr .rsp by bv_omega]; exact List.mem_cons_self ..
  have l := bytes_length (m := v.mem) (a := src) (n := slen)
  exact (run_vg all (by decide) hP (p.fixed ok rfl hf) (p.mrel rfl)
    ((h (p.env rfl (by omega) (by omega)) (by omega) (by omega) _ p.source p.table).same)).mono
      fun t ⟨u, _, q, g, e⟩ => ⟨p.done rfl hf (by decide) q g, e⟩

/-! ### Up to 64 KB, at the fastest level -/
macro "whole" : tactic => `(tactic| (intro l; cases l <;> first | decide +kernel | (rename_i l; cases l <;> decide +kernel)))
theorem encodeFastBlockAsm64K_vg : Encoder (Fast.code Fast.FastBlockAsm64K .amd64) .entry 33 65536 8192 :=
  .of (N := 4096) (by whole) (by decide) (by decide) fun E h1 h2 => Fast.run _ _ E (by decide) h1 h2
theorem encodeFastBlockAsm16K_vg : Encoder (Fast.code Fast.FastBlockAsm16K .amd64) .entry 33 65536 4096 :=
  .of (N := 2048) (by whole) (by decide) (by decide) fun E h1 h2 => Fast.run _ _ E (by decide) h1 h2
theorem encodeFastBlockAsm4K_vg : Encoder (Fast.code Fast.FastBlockAsm4K .amd64) .entry 33 65536 2048 :=
  .of (N := 1024) (by whole) (by decide) (by decide) fun E h1 h2 => Fast.run _ _ E (by decide) h1 h2
theorem encodeFastBlockAsm1K_vg : Encoder (Fast.code Fast.FastBlockAsm1K .amd64) .entry 33 65536 1024 :=
  .of (N := 512) (by whole) (by decide) (by decide) fun E h1 h2 => Fast.run _ _ E (by decide) h1 h2
#print axioms encodeFastBlockAsm64K_vg
#print axioms encodeFastBlockAsm16K_vg
#print axioms encodeFastBlockAsm4K_vg
#print axioms encodeFastBlockAsm1K_vg
end Minlz.AMD64
