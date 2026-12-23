import Minlz.Decode.Abi
import Minlz.AMD64.Sim
/-! `decodeBlockAsm`, proved on Verified Garbage's x86-64 machine. -/
namespace Minlz.AMD64
open Minlz.Asm Minlz.Decode
open VG hiding Byte
open VG.X86_64 hiding Src Cond

/-- The frame is 8 bytes, below which Go saves BP, so that the arguments begin at 24(SP). -/
theorem decode_all : Whole (lay 24) (Decode.code .amd64) := by intro l; cases l <;> decide +kernel

/-- **minlz's amd64 block decoder is right on Verified Garbage's machine.** From any state that `Pre` allows it returns, no
instruction having faulted, and there `Done` holds. Go's prologue leaves the arguments at 24(SP). -/
theorem decodeBlock_vg (v : State) (dst src : Addr) (dlen slen : Nat) (p : Pre v.mem v.rd v.wr (v.gpr .rsp + 24) dst src dlen slen)
    (hsp : (v.gpr .rsp).toNat + 24 < 2 ^ 64) :
    VRun vexec eval (vcode (lay 24) (Decode.code .amd64)) (fun t => Done v.mem t.mem (v.gpr .rsp + 24) dst src dlen slen ∧ t.gpr .rsp = v.gpr .rsp)
      (vcode (lay 24) (Decode.code .amd64) .entry) v :=
  (run_vg decode_all (by decide) (by rw [BitVec.toNat_add]; exact (Nat.mod_eq_of_lt hsp).symm) (p.fixed (by decide)) (p.mrel 24 fun _ => 0) (fun _ _ h => by cases h)
    (p.run .amd64 _ rfl)).mono fun t ⟨u, _, q, g, e⟩ => ⟨p.done q g, e⟩
#print axioms decodeBlock_vg
end Minlz.AMD64
