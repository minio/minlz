import Minlz.AMD64.Sim
import Minlz.Cpu
import Minlz.TCB.AMD64.Cpu
/-! The link of `cpu` to the machine of the proofs. -/
namespace Minlz.AMD64
open Minlz.Asm
open VG.X86_64 hiding Src Cond

def link : cpu.Link where
  Whole := Whole
  runUp {_ _ _ _ P _ _ v _ _} all hs _ hP h X mr gl _ r :=
    (run_vg all hs (by subst hP; rw [BitVec.toNat_add, BitVec.toNat_ofNat, Nat.add_mod_mod]; exact (Nat.mod_eq_of_lt h).symm) X mr gl (r _ rfl rfl fun _ => ⟨rfl, fun hu => by simp only [absSt, Lay.up, hu, decide_true]; exact ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩⟩).same).mono fun _ ⟨u, sl, q, g, e, f⟩ => ⟨⟨u, sl, q, g, fun _ hu => by rw [f, slv_at]; simp only [Lay.up, hu, decide_true]; rfl⟩, e⟩
  mono h := VRun.mono h
end Minlz.AMD64
