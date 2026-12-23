import Minlz.Decode.Abi
import Minlz.ARM64.Sim
/-! `decodeBlockAsm`, proved on Verified Garbage's arm64 machine. -/
namespace Minlz.ARM64
open Minlz.Asm Minlz.Decode
open VG hiding Byte
open VG.AArch64 hiding Cond eval

/-- There is no frame, so the arguments begin at 8(SP). -/
theorem decode_all : Whole (lay 8) (Decode.code .arm64) := by intro l; cases l <;> decide +kernel

/-- **minlz's arm64 block decoder is right on Verified Garbage's machine.** From any state that `Pre` allows it returns, no
instruction having faulted, and there `Done` holds. The arguments are at 8(SP). -/
theorem decodeBlock_vg (v : State) (dst src : Addr) (dlen slen : Nat) (p : Pre v.mem v.rd v.wr (v.sp + 8) dst src dlen slen)
    (hsp : v.sp.toNat + 8 < 2 ^ 64) :
    VRun vexec eval (vcode (lay 8) (Decode.code .arm64)) (fun t => Done v.mem t.mem (v.sp + 8) dst src dlen slen ∧ Kept v t)
      (vcode (lay 8) (Decode.code .arm64) .entry) v :=
  (run_vg decode_all rfl (by rw [BitVec.toNat_add]; exact (Nat.mod_eq_of_lt hsp).symm) (p.fixed (by decide)) (p.mrel 8 fun _ => 0) (fun _ _ h => by cases h)
    (p.run .arm64 _ rfl)).mono fun t ⟨u, _, q, g, e⟩ => ⟨p.done q g, e⟩
#print axioms decodeBlock_vg
end Minlz.ARM64
