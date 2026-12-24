import Minlz.Huffman.ARM64.Tail
/-! The Huffman decoder: a step whose values are in the block as they are. -/
namespace Minlz.Huffman.ARM64
open Minlz.Asm
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {P : Prog} {op : Nat → Op} {n k : Nat} {m0 m : Nat → Byte} {Q : St → Prop} {a c z S : Nat} {f : Nat → Byte}

/-- The bytes `f` are copied from `S` up to `c`, and `r` are left. -/
structure Copying (W : World) (A : Adrs) (P : Prog) (n k : Nat) (m : Nat → Byte) (a S c z w : Nat) (f : Nat → Byte) (s : St) : Prop where
  F : Fixed A P n k s
  ax : s.ax = a + c
  cx : s.cx = S + c
  g0 : c + s.g 0 % w = z
  m : s.m = put m a c f

/-- What is copied. -/
structure Source (W : World) (m : Nat → Byte) (a S z : Nat) (f : Nat → Byte) : Prop where
  out : Out W a z
  top : a + z < 281474976710656 ∧ S + z < 281474976710656
  ro : ∀ x w, S ≤ x → x + w ≤ S + z → W.ro x w
  val : ∀ j, j < z → m (S + j) = f j
  apart : z = 0 ∨ S + z ≤ a ∨ a + z ≤ S
theorem Source.at (h : Source W m a S z f) {c j : Nat} (hj : c + j < z) (hc : c ≤ z) : put m a c f (S + c + j) = f (c + j) := by
  have := h.apart
  rw [put_out (by omega), Nat.add_assoc, h.val _ hj]

theorem copy1_ok (H : Source W m a S z f) (g : Goes W Q A P n k (put m a z f)) {s : St} (L : Copying W A P n k m a S c z 2 f s) : Run code W Q (code .copy1) s := by
  obtain ⟨F, ax, cx, g0, hm⟩ := L; have top := H.top
  uc; xj h
  · exact g _ F (by rw [hm, show c = z by omega])
  · xr (H.ro s.cx 1 (by omega) (by omega))
    xo (H.out.wr (a := s.ax) (w := 1) (by omega) (by omega) (by decide))
    refine .jmp (g _ ⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩ ?_)
    dsimp only; rw [hm, ax, cx, put_app fun x hx => by rw [byte_le _ _ hx, H.at (by omega) (by omega)], show c + 1 = z by omega]
theorem copy2_ok (H : Source W m a S z f) (g : Goes W Q A P n k (put m a z f)) {s : St} (L : Copying W A P n k m a S c z 4 f s) : Run code W Q (code .copy2) s := by
  obtain ⟨F, ax, cx, g0, hm⟩ := L; have top := H.top
  uc; xb h
  · exact copy1_ok H g ⟨F, ax, cx, by omega, hm⟩
  · xr (H.ro s.cx 2 (by omega) (by omega))
    xo (H.out.wr (a := s.ax) (w := 2) (by omega) (by omega) (by decide))
    refine .jmp (copy1_ok (c := c + 2) H g ⟨⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩, by dsimp only; omega, by dsimp only; omega, by dsimp only; omega, ?_⟩)
    dsimp only; rw [hm, ax, cx, put_app fun x hx => by rw [byte_le _ _ hx, H.at (by omega) (by omega)]]
theorem copy4_ok (H : Source W m a S z f) (g : Goes W Q A P n k (put m a z f)) {s : St} (L : Copying W A P n k m a S c z 8 f s) : Run code W Q (code .copy4) s := by
  obtain ⟨F, ax, cx, g0, hm⟩ := L; have top := H.top
  uc; xb h
  · exact copy2_ok H g ⟨F, ax, cx, by omega, hm⟩
  · xr (H.ro s.cx 4 (by omega) (by omega))
    xo (H.out.wr (a := s.ax) (w := 4) (by omega) (by omega) (by decide))
    refine .jmp (copy2_ok (c := c + 4) H g ⟨⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩, by dsimp only; omega, by dsimp only; omega, by dsimp only; omega, ?_⟩)
    dsimp only; rw [hm, ax, cx, put_app fun x hx => by rw [byte_le _ _ hx, H.at (by omega) (by omega)]]
theorem copy8_ok (H : Source W m a S z f) (g : Goes W Q A P n k (put m a z f)) {s : St} (L : Copying W A P n k m a S c z 16 f s) : Run code W Q (code .copy8) s := by
  obtain ⟨F, ax, cx, g0, hm⟩ := L; have top := H.top
  uc; xb h
  · exact copy4_ok H g ⟨F, ax, cx, by omega, hm⟩
  · xr (H.ro s.cx 8 (by omega) (by omega))
    xo (H.out.wr (a := s.ax) (w := 8) (by omega) (by omega) (by decide))
    refine .jmp (copy4_ok (c := c + 8) H g ⟨⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩, by dsimp only; omega, by dsimp only; omega, by dsimp only; omega, ?_⟩)
    dsimp only; rw [hm, ax, cx, put_app fun x hx => by rw [byte_le _ _ hx, H.at (by omega) (by omega)]]

/-- The same, with all that is left in the register. -/
theorem copy16_ok (H : Source W m a S z f) (g : Goes W Q A P n k (put m a z f)) : ∀ (r : Nat) {c : Nat} {s : St}, s.g 0 = r → r < 64 →
    Copying W A P n k m a S c z 64 f s → Run code W Q (code .copy16) s := by
  intro r
  induction r using Nat.strongRecOn with
  | _ r ih =>
  intro c s hr r64 L
  have ⟨F, ax, cx, g0, hm⟩ := L; have top := H.top
  uc; x1; xj h
  · exact copy8_ok H g ⟨⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩, ax, cx, by dsimp only; omega, hm⟩
  · xr (H.ro s.cx 16 (by omega) (by omega))
    xo (H.out.wr (a := s.ax) (w := 16) (by omega) (by omega) (by decide))
    x1
    refine .jmp (ih (r - 16) (by omega) (c := c + 16) (by simp only [ite_true]; omega) (by omega) ⟨⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩, by dsimp only; omega, by dsimp only; omega, by simp only [ite_true]; omega, ?_⟩)
    dsimp only
    rw [hm, ax, cx, put_app fun x hx => ?_]
    rw [dite_eq_left (show x / 16 < 1 by omega)]
    simp only [show x / 16 = 0 by omega, List.getElem_cons_zero, Nat.mod_eq_of_lt hx]
    exact H.at (by omega) (by omega)

theorem copy64_ok (H : Source W m a S z f) (g : Goes W Q A P n k (put m a z f)) : ∀ (r : Nat) {c : Nat} {s : St}, s.g 0 = r → r < 9223372036854775808 → c + r = z →
    Fixed A P n k s → s.ax = a + c → s.cx = S + c → s.m = put m a c f → Run code W Q (code .copy64) s := by
  intro r
  induction r using Nat.strongRecOn with
  | _ r ih =>
  intro c s hr rl g0 F ax cx hm
  have top := H.top
  uc; x1; xj h
  · exact copy16_ok H g r hr (by omega) ⟨⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩, ax, cx, by dsimp only; omega, hm⟩
  · xo (Or.inr (Or.inr (H.ro s.cx 64 (by omega) (by omega))))
    xo (H.out.wr (a := s.ax) (w := 64) (by omega) (by omega) (by decide))
    x1
    refine .jmp (ih (r - 64) (by omega) (c := c + 64) (by simp only [ite_true]; omega) (by omega) (by omega) ⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩ (by dsimp only; omega) (by dsimp only; omega) ?_)
    dsimp only
    rw [hm, ax, cx, put_app fun x hx => ?_]
    rw [dite_eq_left (show x / 16 < 4 by omega)]
    refine Eq.trans ?_ (H.at (c := c) (by omega) (by omega))
    obtain q | q | q | q : x / 16 = 0 ∨ x / 16 = 1 ∨ x / 16 = 2 ∨ x / 16 = 3 := by omega
    all_goals simp only [q, List.getElem_cons_zero, List.getElem_cons_succ]; congr 1; omega
end Minlz.Huffman.ARM64
