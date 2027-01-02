import Minlz.ARM64.Sim
import Minlz.Cpu
import Minlz.TCB.ARM64.Cpu
/-! The link of `cpu` to the machine of the proofs. -/
namespace Minlz.ARM64
open Minlz.Asm
open VG.AArch64 hiding Cond

def link : cpu.Link where
  Whole := Whole
  runUp {_ _ _ _ P _ _ v _ _} all _ hu hP h X mr gl bf r :=
    (run_vg all (hu rfl) (by subst hP; rw [BitVec.toNat_add, BitVec.toNat_ofNat, Nat.add_mod_mod]; exact (Nat.mod_eq_of_lt h).symm) X mr gl bf (r _ rfl rfl nofun).same).mono fun _ ⟨u, sl, q, g, e⟩ => ⟨⟨u, sl, q, g, nofun⟩, e⟩
  mono h := VRun.mono h
end Minlz.ARM64
