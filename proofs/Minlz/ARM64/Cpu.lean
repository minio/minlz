import Minlz.ARM64.Sim
import Minlz.Cpu
/-! Verified Garbage's arm64 machine as a `Cpu`. -/
namespace Minlz.ARM64
open Minlz.Asm
open VG.AArch64 hiding Cond

def cpu : Cpu where
  arch := .arm64
  State := State
  mem := State.mem
  rd := State.rd
  wr := State.wr
  sp := State.sp
  syms := State.syms
  Kept := Kept
  Runs L code Q l v := VRun vexec eval (vcode L code) Q (vcode L code l) v
  -- The decoder has no frame. The others have 64 and 112 bytes, of which the first 8 have the return address. The arguments begin 8 above a frame.
  dec := 8
  enc := 72
  senc := 120
  slots := 0
  base := 8
  few := 10

def link : cpu.Link where
  Whole := Whole
  runUp {_ _ _ _ P _ _ v _ _} all _ hu hP h X mr gl bf r :=
    (run_vg all (hu rfl) (by subst hP; rw [BitVec.toNat_add, BitVec.toNat_ofNat, Nat.add_mod_mod]; exact (Nat.mod_eq_of_lt h).symm) X mr gl bf (r _ rfl rfl nofun).same).mono fun _ ⟨u, sl, q, g, e⟩ => ⟨⟨u, sl, q, g, nofun⟩, e⟩
  mono h := VRun.mono h
end Minlz.ARM64
