import Minlz.AMD64.Sim
import Minlz.Cpu
/-! Verified Garbage's x86-64 machine as a `Cpu`. -/
namespace Minlz.AMD64
open Minlz.Asm
open VG.X86_64 hiding Src Cond

/-- Go code needs of the registers only the stack pointer back: the assembler adds the code that saves BP, and that is not in the listings. -/
def cpu : Cpu where
  arch := .amd64
  State := State
  mem := State.mem
  rd := State.rd
  wr := State.wr
  sp v := v.gpr .rsp
  syms := State.syms
  Kept v t := t.gpr .rsp = v.gpr .rsp
  Runs L code Q l v := VRun vexec eval (vcode L code) Q (vcode L code l) v
  -- Go saves BP above each frame, of 8, 40 and 88 bytes, and above that is the return address.
  dec := 24
  enc := 56
  senc := 104
  slots := 5
  base := 0
  few := 11

def link : cpu.Link where
  Whole := Whole
  runUp {_ _ _ _ P _ _ v _ _} all hs _ hP h X mr gl _ r :=
    (run_vg all hs (by subst hP; rw [BitVec.toNat_add, BitVec.toNat_ofNat, Nat.add_mod_mod]; exact (Nat.mod_eq_of_lt h).symm) X mr gl (r _ rfl rfl fun _ => ⟨rfl, fun hu => by simp only [absSt, Lay.up, hu, decide_true]; exact ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩⟩).same).mono fun _ ⟨u, sl, q, g, e, f⟩ => ⟨⟨u, sl, q, g, fun _ hu => by rw [f, slv_at]; simp only [Lay.up, hu, decide_true]; rfl⟩, e⟩
  mono h := VRun.mono h
end Minlz.AMD64
