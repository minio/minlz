import Minlz.Simd.Encode.Weigh
import Minlz.Simd.Encode.Probe
/-! Behind the end of a match: the search for an entry where it begins. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Match)
open Minlz.Encode (at')
-- Lean's own `omega`, which takes less time for the goals here.
attribute [-tactic] Minlz.Near.omega
set_option maxHeartbeats 8000000
variable {l : L} {v : V} {a : Arch} {c : C} {W : World} {src : Bytes} {H : Nat → Byte} {B d : Nat} {z z0 : Streams}

set_option hygiene false in
/-- From the first bytes of what the slot has to the comparison, or not: `$no` where the bytes differ, and `$yes` where they do not. -/
macro "first6" no:term "," yes:term : tactic => `(tactic| (
  xw; xj c3
  · exact $no
  ys
  exact .jmp $yes))
/-- **Behind the end of a match**, from `x` to `bx`. `hat` says when the slots have what the tables have for `x`. -/
theorem ended_ok (hb : l.book = true) (h : Here l c) (hr : c ≠ .rep) (E : Env W src H (ew l v) (size l v)) (s : St) (I : Walk l v W src H z0 z B s) (tabs : Tabs l v W s) {x : Nat} (cx : s.cx = x)
    (le : x ≤ s.bx ∧ s.bx ≤ src.length) (l1 : z.pos ≤ x) (h8 : x + 8 ≤ src.length) (hat : c = .post ∨ s.g 13 = x → B ≤ x + 6 ∧ d < x + 6 ∧ s.g 12 < W64)
    (hat2 : l.top = true → s.g 15 = x → B ≤ x + 6 ∧ d < x + 6 ∧ s.g 14 < W64) (k : Goes l v a W src H z0 d)
    (go : ∀ t, Same (.bx :: .cx :: .r8 :: .ax :: .dx :: .f1 :: held) s t → t.m = s.m → (l.top = true → t.r12 = s.r12) → Tabs l v W t → Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a c.closed) t) :
    Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a (Ext.to l c .x0)) s := by
  have C := I.core; have M := C.mm; have gv := I.bk hb
  core E, C
  have len := E.len; have small := E.small
  -- What is known behind each comparison.
  have weigh : ∀ t : St, Same (.bx :: .ax :: .dx :: .f1 :: held) s t → t.m = s.m → (l.top = true → t.r12 = s.r12) → t.g 10 = s.r8 → t.g 17 = x → Fine W src x t → (t.g 8 ≠ 0 → B ≤ x + 6 ∧ d < x + 6) →
      Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a (c.weigh l)) t := fun t t1 t2 t0 t3 t4 t5 t6 => by
    refine weigh_ok hb h hr E t (I.on t1.sub (by rw [t2]; exact M)) t5 t4 (by rw [show t.bx = s.bx from t1.1]; exact le.1) l1 t6 k fun u u1 u2 u3 u4 u5 => ?_
    refine go u ?_ (u2.trans t2) (fun e => (show u.r12 = t.r12 from u1.2.1).trans (t0 e)) u5
    simp only [Same, St.get, and_true] at t1 u1 ⊢
    simp only [u1, t1, u3, u4, t3, cx, and_self]
  have looked : ∀ t : St, Same (.bx :: .cx :: .g 14 :: .g 15 :: .ax :: .dx :: .f1 :: held) s t → t.m = s.m → (l.top = true → t.r12 = s.r12) → t.g 10 = s.r8 → t.g 17 = x → Fine W src x t → (t.g 8 ≠ 0 → B ≤ x + 6 ∧ d < x + 6) →
      Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a c.look.to) t := fun t t1 t2 t0 t3 t4 t5 t6 => by
    have w := weigh t t1.sub t2 t0 t3 t4 t5 t6
    cases ht : l.top
    · booked
        first | (cases ht; done) | exact w
    · have t12 := t0 ht
      replace hat2 := hat2 ht
      have M' : Mm W src H (ew l v) (size l v) t.m B z := by rw [t2]; exact M
      simp only [Same, St.get, and_true] at t1
      have weigh' : ∀ u : St, Same (.bx :: .cx :: .r12 :: .g 7 :: .g 8 :: .g 10 :: .g 17 :: .ax :: .dx :: .f1 :: held) t u → u.m = t.m → Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a (c.weigh l)) u := fun u u1 u2 => by
        simp only [Same, St.get, and_true] at u1
        refine weigh u (by simp only [Same, St.get, and_true]; simp only [u1, t1, and_self]) (u2.trans t2) (fun _ => by omega) (by omega) (by omega) ?_ (by rw [show u.g 8 = t.g 8 by omega]; exact t6)
        unfold Fine at t5 ⊢; rw [show u.g 7 = t.g 7 by omega, show u.g 8 = t.g 8 by omega]; exact t5
      have seen : ∀ u : St, Same (.bx :: .cx :: .r12 :: .g 7 :: .g 8 :: .g 10 :: .g 17 :: .ax :: .dx :: .f1 :: held) t u → u.m = t.m → u.r11 < 65536 → (B ≤ x + 6 ∧ d < x + 6) →
          Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a (.look .copy2 .start)) u := fun u u1 u2 u3 u4 => by
        simp only [Same, St.get, and_true] at u1
        refine look_ok (p := .copy2) (x := x) (by cases l <;> first | (cases hb; done) | (cases ht; done) | trivial) E u (z := z) (B := B) (by rw [u2]; exact M') gv (by omega) (by dsimp only [P.pos, St.get]; omega) h8
          (by cases l <;> first | (cases hb; done) | (cases ht; done) | exact u3) (by unfold Fine at t5 ⊢; rw [show u.g 7 = t.g 7 by omega, show u.g 8 = t.g 8 by omega]; exact t5) fun y y1 y2 y3 => ?_
        have w' := weigh y
        simp only [Same, St.get, P.more, looks, List.cons_append, List.nil_append, and_true] at y1
        have w' := w' (by simp only [Same, St.get, and_true]; simp only [y1, u1, t1, and_self]) (y2.trans (u2.trans t2)) (fun _ => by omega) (by omega) (by omega) y3 fun _ => u4
        booked
          first | (cases ht; done) | exact w'
      clear weigh go hat
      booked
        first
        | (cases ht; done)
        | (dsimp only [ew, size] at E M'
           uc; ys; xj c2
           · exact weigh' _ (by same) rfl
           have ⟨b1, b2, b3⟩ := hat2 (by first | omega | (simp only [Decidable.not_not] at c2; omega))
           first6 (weigh' _ (by same) rfl), (seen _ (by same) rfl (by gm) ⟨b1, b2⟩))
  have looked0 : ∀ t : St, Same (.bx :: .cx :: .g 14 :: .g 15 :: .ax :: .dx :: .f1 :: held) s t → t.m = s.m → (l.top = true → t.r12 = s.r12) → t.g 10 = s.r8 → t.g 17 = x → t.g 8 = 0 →
      Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a c.look.to) t := fun t t1 t2 t0 t3 t4 t5 => looked t t1 t2 t0 t3 t4 (.inl t5) fun e => absurd t5 e
  have seen : ∀ t : St, Same (.bx :: .cx :: .g 14 :: .g 15 :: .ax :: .dx :: .f1 :: held) s t → t.m = s.m → (l.top = true → t.r12 = s.r12) → t.g 10 = s.r8 → t.g 17 = x → t.g 8 = 0 → t.get (P.raw l c.look) < 65536 → (B ≤ x + 6 ∧ d < x + 6) →
      Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a (.look c.look .start)) t := fun t t1 t2 t0 t3 t4 t5 t6 t7 => by
    simp only [Same, St.get, and_true] at t1
    refine look_ok (p := c.look) (x := x) (by cases l <;> first | (cases hb; done) | (cases c <;> first | exact h.elim | exact absurd rfl hr | trivial)) E t (z := z) (B := B) (by rw [t2]; exact M) gv (by omega)
      (by cases c <;> first | exact absurd rfl hr | exact (t1.2.1.trans cx) | (cases l <;> exact h.elim)) h8 t6 (.inl t5) fun u u1 u2 u3 => ?_
    have u0 : Same (.bx :: looks) t u ∧ (l.top = true → u.cx = t.cx ∧ u.r12 = t.r12) := by
      cases l <;> first | (cases hb; done) | (cases c <;> first | exact h.elim | exact absurd rfl hr | exact ⟨u1, fun e => nomatch e⟩ | exact ⟨⟨u1.1, u1.2.2.2⟩, fun _ => ⟨u1.2.1, u1.2.2.1⟩⟩)
    clear u1
    obtain ⟨u1, u4⟩ := u0
    simp only [Same, St.get, looks, and_true] at u1
    cases ht : l.top
    · have w := weigh u (by simp only [Same, St.get, and_true]; simp only [u1, t1, and_self]) (u2.trans t2) (fun e => nomatch ht.symm.trans e) (by omega) (by omega) u3 fun _ => t7
      booked
        first | (cases ht; done) | exact w
    · have := u4 ht; have := t0 ht
      exact looked u (by simp only [Same, St.get, and_true]; omega) (u2.trans t2) (fun _ => by omega) (by omega) (by omega) u3 fun _ => t7
  clear weigh looked
  booked
    dsimp only [ew, size] at E M
    uc; ys; xj c1
    · exact go _ (by same) rfl (fun _ => rfl) (by exact tabs)
    ys
    first
    | (have ⟨b1, b2, b3⟩ := hat (.inl rfl)
       first6 (looked0 _ (by same) rfl (fun _ => rfl) (by gm) (by gm) (by gm)), (seen _ (by same) rfl (fun _ => rfl) (by gm) (by gm) (by gm) (by simp only [P.raw, SimdEnc.C.look, L.top, Bool.false_eq_true, reduceIte, St.get] <;> gm) ⟨b1, b2⟩))
    | (xj c2
       · exact looked0 _ (by same) rfl (fun _ => rfl) (by gm) (by gm) (by gm)
       have ⟨b1, b2, b3⟩ := hat (.inr (by first | omega | (simp only [Decidable.not_not] at c2; omega)))
       first6 (looked0 _ (by same) rfl (fun _ => rfl) (by gm) (by gm) (by gm)), (seen _ (by same) rfl (fun _ => rfl) (by gm) (by gm) (by gm) (by simp only [P.raw, SimdEnc.C.look, L.top, Bool.false_eq_true, reduceIte, St.get] <;> gm) ⟨b1, b2⟩))
end Minlz.SimdEnc
