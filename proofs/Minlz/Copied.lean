import Minlz.Loops
import Minlz.Spec.Block
/-! Copies within the output, which may overlap: on lists, as the specs of the formats have them, and in memory. -/
namespace Minlz.Asm
open Minlz.Block (copy)
abbrev Bytes := List (BitVec 8)

/-! ### Copies, byte by byte -/
theorem getD_app (x y : Bytes) (i : Nat) :
    (x ++ y).getD i 0 = if i < x.length then x.getD i 0 else y.getD (i - x.length) 0 := by
  simp only [List.getD_eq_getElem?_getD]; split
  · next h => rw [List.getElem?_append_left h]
  · next h => rw [List.getElem?_append_right (by omega)]
/-- What was there stays. -/
theorem copy_lt {off : Nat} (n : Nat) (out : Bytes) {i : Nat} (h : i < out.length) :
    (copy off n out).getD i 0 = out.getD i 0 := by
  induction n generalizing out with
  | zero => rfl
  | succ n ih => rw [copy, ih _ (by simp; omega), getD_app, ite_eq_left h]
/-- Each new byte is the one `off` before it. -/
theorem copy_ge {off : Nat} (n : Nat) (out : Bytes) (h0 : 0 < off) (h1 : off ≤ out.length) {i : Nat}
    (a : out.length ≤ i) (b : i < out.length + n) : (copy off n out).getD i 0 = (copy off n out).getD (i - off) 0 := by
  induction n generalizing out with
  | zero => omega
  | succ n ih =>
    rw [copy]
    by_cases c : i = out.length
    · subst c
      rw [copy_lt _ _ (by simp), getD_app, ite_eq_right (by omega), Nat.sub_self, List.getD_cons_zero,
        copy_lt _ _ (by simp; omega), getD_app, ite_eq_left (by omega)]
    · exact ih _ (by simp; omega) (by simp; omega) (by simp; omega)

/-! ### What a copy leaves -/
/-- The bytes after a copy to `D`: before `D` what was there, and from `D` on each byte is the one `off` before it. -/
def spec (M : Nat → Byte) (D off i : Nat) : Byte :=
  if _h : D ≤ i ∧ 0 < off ∧ off ≤ i then spec M D off (i - off) else M i
termination_by i
decreasing_by omega

def Mul (off k : Nat) : Prop := ∃ q, k = q * off
theorem Mul.one {o} : Mul o o := ⟨1, by omega⟩
theorem Mul.add {o a b} : Mul o a → Mul o b → Mul o (a + b)
  | ⟨p, hp⟩, ⟨q, hq⟩ => ⟨p + q, by rw [Nat.add_mul, hp, hq]⟩
theorem spec_per {M D off k x y} (h0 : 0 < off) (hk : Mul off k) (hx : D ≤ x + off) (e : y = x + k) :
    spec M D off x = spec M D off y := by
  obtain ⟨q, rfl⟩ := hk
  subst e
  induction q with
  | zero => simp
  | succ q ih =>
    have e : x + (q + 1) * off = x + q * off + off := by rw [Nat.add_mul]; omega
    rw [ih, e]; conv => rhs; unfold spec
    rw [dite_eq_left (show D ≤ x + q * off + off ∧ 0 < off ∧ off ≤ x + q * off + off by omega), Nat.add_sub_cancel]
theorem spec_old {M D off i} (h : i < D) : spec M D off i = M i := by unfold spec; rw [dite_eq_right (by omega)]
theorem spec_new {M D off i} (h0 : 0 < off) (h : off ≤ D) (h1 : D ≤ i) (h2 : i < D + off) : spec M D off i = M (i - off) := by
  unfold spec; rw [dite_eq_left (by omega), spec_old (by omega)]

/-- Byte `j` of a copy is one of the `off` bytes before it. -/
theorem spec_mod {M D off j} (h0 : 0 < off) (h : off ≤ D) : spec M D off (D + j) = M (D - off + j % off) := by
  have := Nat.mod_lt j h0; have e := Nat.div_add_mod j off
  rw [← spec_per (k := (j / off + 1) * off) h0 ⟨_, rfl⟩ (show D ≤ D - off + j % off + off by omega) (by rw [Nat.add_mul, Nat.mul_comm]; omega), spec_old (by omega)]

/-- The spec of a copy in memory is the spec on lists. -/
theorem spec_copy {off : Nat} {m : Nat → Byte} {lo : Nat} {out : Bytes} (hb : ∀ i, i < out.length → m (lo + i) = out.getD i 0)
    (h0 : 0 < off) (h1 : off ≤ out.length) (n : Nat) :
    ∀ i, i < out.length + n → spec m (lo + out.length) off (lo + i) = (copy off n out).getD i 0 := by
  intro i
  induction i using Nat.strongRecOn with
  | _ i ih =>
    intro hi
    by_cases c : out.length ≤ i
    · rw [copy_ge n out h0 h1 c hi, ← ih (i - off) (by omega) (by omega)]
      conv => lhs; unfold spec
      rw [dite_eq_left (by omega)]; congr 1; omega
    · rw [spec_old (by omega), copy_lt n out (by omega)]; exact hb i (by omega)

/-- With an overlapping copy, what is before `D` is right too. -/
theorem Ag.low {m0 m D off e q x} (h : Ag m0 m (spec m0 D off) D e q) (hx : x < q) : m x = spec m0 D off x := by
  by_cases c : x < D
  · rw [spec_old c]; exact h.same x (by omega)
  · exact h.new x (by omega) hx
/-- The source is a multiple of `off` back, by `hk`, and in what is right already. -/
macro "back" hk:term : tactic => `(tactic| (refine (Ag.low (by assumption) (by omega)).trans (spec_per (by assumption) $hk (by omega) (by omega))))
end Minlz.Asm
