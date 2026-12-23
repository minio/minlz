import Minlz.Loops
import Minlz.Decode.Code
import Minlz.Decode.Spec
/-! What the proofs about blocks of the decoder share. A theorem here is about both architectures, and its proof runs the code of each. -/
namespace Minlz.Decode
open Minlz.Asm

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

/-- The spec of a copy in memory is the spec on lists. -/
theorem spec_copy {off : Nat} {m : Nat → Byte} {lo : Nat} {out : Bytes} (hb : ∀ i, i < out.length → m (lo + i) = out.getD i 0)
    (h0 : 0 < off) (h1 : off ≤ out.length) (n : Nat) :
    ∀ i, i < out.length + n → spec m (lo + out.length) off (lo + i) = (Block.copy off n out).getD i 0 := by
  intro i
  induction i using Nat.strongRecOn with
  | _ i ih =>
    intro hi
    by_cases c : out.length ≤ i
    · rw [copy_ge n out h0 h1 c hi, ← ih (i - off) (by omega) (by omega)]
      conv => lhs; unfold spec
      rw [dite_eq_left (by omega)]; congr 1; omega
    · rw [spec_old (by omega), copy_lt n out (by omega)]; exact hb i (by omega)

/-- `m'` has `n` bytes copied to `D` from `off` before it. -/
structure Mtd (W : World) (m m' : Nat → Byte) (D off n : Nat) : Prop where
  new : ∀ i, W.lo ≤ i → i < D + n → m' i = spec m D off i
  keep : ∀ i, ¬ (W.lo ≤ i ∧ i < W.hi) → m' i = m i
theorem _root_.Minlz.Asm.Cpd.mtd {W m m' D off n} (h : Cpd W m m' D (D - off) n) (h0 : 0 < off) (h1 : off ≤ D) (hn : n ≤ off) : Mtd W m m' D off n := by
  refine ⟨fun i a b => ?_, h.keep⟩
  by_cases c : i < D
  · rw [spec_old c]; exact h.old i a c
  · rw [spec_new h0 h1 (by omega) (by omega)]
    have := h.new (i - D) (by omega)
    rw [show D + (i - D) = i by omega] at this; rw [this]; congr 1; omega

/-- What a copy in the fast loop leaves alone. For literals `r10` is free. -/
abbrev keepL : List R := [.ax, .cx, .dx, .bx, .si, .di, .r8, .r9, .r12]
abbrev keepF : List R := [.ax, .cx, .dx, .bx, .si, .di, .r8, .r9, .r10, .r12]
/-- What a copy in the exact loop leaves alone, one of the literals of a fused copy, and one of the prefix of a pattern. -/
abbrev keepR : List R := [.ax, .cx, .si, .di, .r8, .r9, .dx]
abbrev keepU : List R := [.ax, .cx, .si, .di, .r8, .r9, .dx, .r10]
abbrev keepP : List R := [.ax, .cx, .si, .di, .r8, .r9, .dx, .bx, .r10, .r11]
/-- The same for the decoder, which copies to where `si` points. -/
abbrev Copies (a : Arch) (keep : List R) (S n w : St → Nat) (x y : Nat) (l l' : Lab) : Prop := CopiesTo (code a) keep (·.si) S n w x y l l'
end Minlz.Decode
