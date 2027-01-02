import Minlz.Simd.Encode.Sites
import Minlz.Simd.Encode.Fits
/-! `Fits`, where the encoders have it. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams)
open Minlz.Encode (at')
set_option maxHeartbeats 4000000
variable {l : L} {v : V} {a : Arch} {c : C} {W : World} {Q : St → Prop} {src : Bytes} {H : Nat → Byte} {w N B : Nat} {z z0 zh : Streams}
theorem fits_site (h : Here l c) (s : St) (h1 : s.cx ≤ s.bx) (h2 : s.bx ≤ 8388608) (h3 : c.lits = true → s.f1 ≤ s.cx) (h4 : s.f3 < 32768) (h5 : s.f0 < 8388608 ∨ 18446744073709551584 ≤ s.f0 ∧ s.f0 < W64) (h6 : s.get (off l c) < 281474976710656)
    (k0 : ∀ u, Same (.ax :: .bx :: .cx :: .dx :: .si :: .di :: .f1 :: slots) s u → u.m = s.m → (clob l c = true ∨ u.get (off l c) = s.get (off l c)) → (c.lits = true → u.get (nr l c) = s.cx - s.f1 ∧ s.cx ≤ s.f1 + 288 ∧ s.f1 ≤ s.f0 ∧ s.f0 < 8388608) →
      u.get (ln l c) = s.bx - s.cx → Fits.Enough l.any (s.bx - s.cx) (s.get (off l c)) (32768 - s.f3) → Run (code l v a) W Q (code l v a (Fits.to l c .x0)) u)
    (k1 : ∀ u, Same (.ax :: .bx :: .cx :: .dx :: .si :: .di :: .f1 :: slots) s u → u.m = s.m → (clob l c = true ∨ u.get (off l c) = s.get (off l c)) → Run (code l v a) W Q (code l v a (Fits.to l c .x1)) u) :
    Run (code l v a) W Q (code l v a (.fits c .start)) s := by
  refine (Fits.at h).call .start rfl s (Fits.run _ _ (P := fun t => (t.rt = 0 ∧ (Same (.ax :: .bx :: .cx :: .dx :: .si :: .di :: .f1 :: slots) s t ∧ t.m = s.m ∧ (clob l c = true ∨ t.get ((Fits.ren l c a).inv (off l c)) = s.get (off l c)) ∧
      (c.lits = true → t.r9 = s.cx - s.f1 ∧ s.cx ≤ s.f1 + 288 ∧ s.f1 ≤ s.f0 ∧ s.f0 < 8388608) ∧ t.r10 = s.bx - s.cx ∧ Fits.Enough l.any (s.bx - s.cx) (s.get (off l c)) (32768 - s.f3))) ∨
      (t.rt = 1 ∧ (Same (.ax :: .bx :: .cx :: .dx :: .si :: .di :: .f1 :: slots) s t ∧ t.m = s.m ∧ (clob l c = true ∨ t.get ((Fits.ren l c a).inv (off l c)) = s.get (off l c)))))
    (by at_site l c a h (exact h1)) (by at_site l c a h (exact h2)) (by at_site l c a h (exact h3)) (by at_site l c a h (exact h4)) (by at_site l c a h (exact h5)) (by at_site l c a h (exact h6))
    (fun t p1 p2 p3 p4 p5 p6 => .inl ⟨rfl, by at_site l c a h (regs p1), p2, by at_site l c a h (exact p3), by at_site l c a h (exact p4), by at_site l c a h (exact p5), by at_site l c a h (exact p6)⟩)
    (fun t p1 p2 p3 => .inr ⟨rfl, by at_site l c a h (regs p1), p2, by at_site l c a h (exact p3)⟩)) fun x n hx u hu => ?_
  cases x <;> cases hx
  · rcases hu with ⟨_, p1, p2, p3, p4, p5, p6⟩ | ⟨e, _⟩
    · exact k0 u (by at_site l c a h (exact p1)) p2 (by at_site l c a h (exact p3)) (by at_site l c a h (first | (intro e; cases e; done) | exact p4)) (by at_site l c a h (exact p5)) p6
    · cases e
  · rcases hu with ⟨e, _⟩ | ⟨_, p1, p2, p3⟩
    · cases e
    · exact k1 u (by at_site l c a h (exact p1)) p2 (by at_site l c a h (exact p3))

end Minlz.SimdEnc
