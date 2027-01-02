import Minlz.Simd.Encode.Sites
import Minlz.Simd.Encode.Extend
/-! The loops that extend a match, where the encoders have them. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams)
open Minlz.Encode (at')
set_option maxHeartbeats 4000000
variable {l : L} {v : V} {a : Arch} {c : C} {W : World} {Q : St → Prop} {src : Bytes} {H : Nat → Byte} {w N B : Nat} {z z0 zh : Streams}
theorem ext_site (h : Here l c) (s : St) {o : Nat} (S : Srcd W src s.m) (ax : s.ax = W.slo) (dx : s.dx = src.length - 8) (le : s.bx ≤ src.length) (hc : cand l s + o = s.bx)
    (k : ∀ u, Same (.cx :: off l c :: main) s u → u.m = s.m → (l.top = true → u.r9 = s.r9 ∧ u.r10 = s.r10 ∧ (c.new = true → u.r12 = s.r12)) → s.bx ≤ u.bx → u.bx ≤ src.length →
      Rp src o s.bx u.bx → Stop src o (gap l) u.bx → Run (code l v a) W Q (code l v a (Ext.to l c .x0)) u) : Run (code l v a) W Q (code l v a (.ext c .start)) s := by
  refine (Ext.at h).call .start rfl s (Ext.run _ _ (o := o) (P := fun t => t.rt = 0 ∧ Same (.cx :: main) s t ∧ t.get ((Ext.ren l c a).inv (off l c)) = s.get (off l c) ∧ t.m = s.m ∧
      (l.top = true → t.get ((Ext.ren l c a).inv .r9) = s.r9 ∧ t.get ((Ext.ren l c a).inv .r10) = s.r10 ∧ (c.new = true → t.get ((Ext.ren l c a).inv .r12) = s.r12)) ∧ s.bx ≤ t.bx ∧ t.bx ≤ src.length ∧ Rp src o s.bx t.bx ∧ Stop src o (gap l) t.bx)
    ⟨S, by at_site l c a h (exact ax), by at_site l c a h (exact dx), by at_site l c a h (exact le), by at_site l c a h (exact hc), fun t p1 p2 p3 p4 p5 p7 =>
      ⟨rfl, by at_site l c a h (regs p1), by at_site l c a h (regs p1), p2, by at_site l c a h (first | (intro e; cases e; done) | (refine fun _ => ⟨?_, ?_, fun e => ?_⟩ <;> first | (cases e; done) | regs p1)),
        by at_site l c a h (exact p3), p4, by at_site l c a h (exact p5), by at_site l c a h (exact p7)⟩⟩) fun x n hx u hu => ?_
  cases x <;> cases hx
  have ⟨_, p1, p0, p2, p3, p4, p5, p6, p7⟩ := hu
  exact k u (by at_site l c a h (exact ⟨p1.1, p0, p1.2⟩)) p2 (by at_site l c a h (first | (intro e; cases e; done) | (refine fun _ => ⟨(p3 rfl).1, (p3 rfl).2.1, ?_⟩; some (p3 rfl).2.2))) (by at_site l c a h (exact p4)) (by at_site l c a h (exact p5)) (by at_site l c a h (exact p6)) (by at_site l c a h (exact p7))
theorem mback_site (h : MBack.In l c) (s : St) {o y : Nat} (S : Srcd W src s.m) (ax : s.ax = W.slo) (le : s.bx ≤ src.length) (e : s.f1 ≤ s.bx) (cx : a = .amd64 → s.cx = s.f1) (hc : cand l s + o = s.bx)
    (r : Rp src o s.bx y)
    (k : ∀ u, Same main s u → u.m = s.m → (l.top = true → u.r9 = s.r9 ∧ u.r10 = s.r10 ∧ u.r12 = s.r12) → u.bx ≤ s.bx → s.f1 ≤ u.bx → cand l u + o = u.bx →
      Rp src o u.bx y → Run (code l v a) W Q (code l v a .match_back_end) u) : Run (code l v a) W Q (code l v a (.mBack c .start)) s := by
  refine (MBack.at h).call .start rfl s (MBack.run _ (o := o) (y := y) (P := fun t => t.rt = 0 ∧ Same main s t ∧ t.m = s.m ∧
      (l.top = true → t.get ((MBack.ren l c a).inv .r9) = s.r9 ∧ t.get ((MBack.ren l c a).inv .r10) = s.r10 ∧ t.get ((MBack.ren l c a).inv .r12) = s.r12) ∧ t.bx ≤ s.bx ∧ s.f1 ≤ t.bx ∧ t.r9 + o = t.bx ∧ Rp src o t.bx y)
    S (by at_site l c a h (exact ax)) (by at_site l c a h (exact le)) (by at_site l c a h (first | exact e | exact Nat.le_trans (Nat.le_of_eq (cx rfl)) e)) (by at_site l c a h (exact hc)) (by at_site l c a h (exact r))
    fun t p1 p2 p3 p4 p5 p6 => ⟨rfl, by at_site l c a h (regs p1), p2, by at_site l c a h (first | (intro e; cases e; done) | (intro _; regs p1)), by at_site l c a h (exact p3),
      by at_site l c a h (first | exact p4 | exact Nat.le_trans (Nat.le_of_eq (cx rfl).symm) p4), p5, p6⟩) fun x n hx u hu => ?_
  cases x <;> cases hx
  have ⟨_, p1, p2, p3, p4, p5, p6, p7⟩ := hu
  have go := k u (by at_site l c a h (exact p1)) p2 (by at_site l c a h (some p3)) (by at_site l c a h (exact p4)) (by at_site l c a h (exact p5)) (by at_site l c a h (exact p6)) (by at_site l c a h (exact p7))
  at_site l c a h (exact go)
theorem rback_site (h : RBack.In l c) (s : St) {o y : Nat} (S : Srcd W src s.m) (ax : s.ax = W.slo) (le : s.cx ≤ src.length) (e : s.f1 ≤ s.cx) (r9 : a = .amd64 → cand l s = s.f1) (hc : cand' l s + o = s.cx)
    (r : Rp src o s.cx y)
    (k : ∀ u, Same (.bx :: l.rep :: main) s u → u.m = s.m → (l.top = true → u.r9 = s.r9 ∧ u.r10 = s.r10) → u.cx ≤ s.cx → s.f1 ≤ u.cx → 
      Rp src o u.cx y → o ≤ u.cx → Run (code l v a) W Q (code l v a .rep_back_end) u) : Run (code l v a) W Q (code l v a (.rBack c .start)) s := by
  refine (RBack.at h).call .start rfl s (RBack.run _ (o := o) (y := y) (P := fun t => t.rt = 0 ∧ Same (.bx :: main) s t ∧ t.get ((RBack.ren l c a).inv l.rep) = s.get l.rep ∧ t.m = s.m ∧
      (l.top = true → t.get ((RBack.ren l c a).inv .r9) = s.r9 ∧ t.get ((RBack.ren l c a).inv .r10) = s.r10) ∧ t.cx ≤ s.cx ∧ s.f1 ≤ t.cx ∧ Rp src o t.cx y ∧ o ≤ t.cx)
    S (by at_site l c a h (exact ax)) (by at_site l c a h (exact le)) (by at_site l c a h (first | exact e | exact Nat.le_trans (Nat.le_of_eq (r9 rfl)) e)) (by at_site l c a h (exact hc)) (by at_site l c a h (exact r))
    fun t p1 p2 p3 p4 p5 p6 => ⟨rfl, by at_site l c a h (regs p1), by at_site l c a h (regs p1), p2, by at_site l c a h (first | (intro e; cases e; done) | (intro _; regs p1)), by at_site l c a h (exact p3),
      by at_site l c a h (first | exact p4 | exact Nat.le_trans (Nat.le_of_eq (r9 rfl).symm) p4), p6, by dsimp only; omega⟩) fun x n hx u hu => ?_
  cases x <;> cases hx
  have ⟨_, p1, p0, p2, p3, p4, p5, p6, p7⟩ := hu
  have go := k u (by at_site l c a h (exact ⟨p1.1, p0, p1.2⟩)) p2 (by at_site l c a h (some p3)) (by at_site l c a h (exact p4)) (by at_site l c a h (exact p5)) (by at_site l c a h (exact p6)) (by at_site l c a h (exact p7))
  at_site l c a h (exact go)

end Minlz.SimdEnc
