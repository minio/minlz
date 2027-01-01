import Minlz.Simd.Encode.Emits
import Minlz.Simd.Encode.Sites.Fits
import Minlz.Simd.Encode.Sites.Write
/-! The operation for a repeat. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Match)
set_option maxHeartbeats 2000000
variable {l : L} {v : V} {a : Arch} {c : C} {W : World} {Q : St → Prop} {src : Bytes} {H : Nat → Byte} {w N B : Nat} {z z0 : Streams}

/-- A match from the offset for a repeat. -/
theorem emit_rep (E : Env W src H w N) (s : St) (C : Core W src H w N B z s) (lt : z.nTok < 32768) (l1 : z.pos ≤ s.cx) (m : Match src s.cx (s.bx - s.cx) z.rep) (r8 : s.get l.rep = z.rep)
    (next : ∀ u z', Next W src H w N B z s u z' → z'.nTok < 32768 → Run (code l v a) W Q (code l v a (Mtch.to l .rep .x0)) u)
    (full : ∀ u z', Next W src H w N B z s u z' → z'.nTok = 32768 → Run (code l v a) W Q (code l v a (Mtch.to l .rep .x1)) u)
    (slow : ∀ u, Slow l .rep s u → Run (code l v a) W Q (code l v a (Fits.to l .rep .x1)) u) : Run (code l v a) W Q (code l v a (.fits .rep .start)) s := by
  have hh : Here l .rep := by cases l <;> trivial
  have hj : Lits.In l .rep := by cases l <;> trivial
  have e0 := m.le; have e2 := m.back; have e3 := m.pos
  core E, C
  refine fits_site hh s (by omega) (by omega) (fun _ => by omega) (by omega) (by omega) (by show s.get l.rep < _; omega) (fun u p1 p2 p3 p4 p5 p6 => ?_) (fun u p1 p2 p3 => by slow_of)
  have C' := C.of p1.sub p2
  simp only [Same, St.get, off, and_true] at p1
  replace p4 := p4 rfl
  have go : Run (code l v a) W Q (code l v a (.lits .rep .start)) u := by
    refine lits_site hj E u C'.mm C'.G (n := s.cx - z.pos) (by omega) (by omega) (by omega) (by omega) (by omega) (by omega) fun r t1 t2 t3 t4 t5 => ?_
    simp only [Same, St.get, off, and_true] at t1
    have go : ∀ x : St, Same [.ax, .bx, .dx, .si, .di, l.rep, ln l .rep, .f0, .f2, .f3, .f4, .g 0, .g 1, .g 2, .g 3, .g 4, .g 5, .g 6, .g 12, .g 13, .g 14, .g 15, .g 19] r x → x.m = r.m → x.get (tk l .rep) = 2 * r.get (fl l .rep) + 1 →
        Run (code l v a) W Q (code l v a (.mtch .rep .start)) x := fun x y1 y2 y4 => by
      simp only [Same, St.get, off, and_true] at y1
      obtain ⟨y5, y6, y7, y8, y9, y10, y11, y12, yf, y13, y14, y15, y16, y17, y18, y19, y20, y21⟩ := y1
      exact emit_end hh E C (n := s.cx - z.pos) (o := z.rep) (M := s.bx - s.cx) (r := true) (by rw [y2]; exact t3)
        ⟨y13.trans t4.tok, y14.trans t4.ll, y15.trans t4.sym, y16.trans t4.raw, y17.trans t4.lits, y18.trans t4.nacc, y20.trans t4.acc⟩
        ⟨rfl, .rfl, by omega, fun _ => rfl, (fun h => nomatch h), by rw [show z.pos + (s.cx - z.pos) = s.cx by omega]; exact m, C.room, lt, acc⟩
        (by omega) (by omega) (y11.trans (t1.2.2.2.2.2.1.trans p5)) (by rw [y4, t5]; unfold Mtch.low; simp) (by rw [← f3, ← r8]; exact p6)
        (fun e => by
          have : clob l .rep = false := by cases l <;> first | rfl | cases e
          rw [this] at p3 t2; simp only [Bool.false_eq_true, false_or] at p3 t2; exact y10.trans (t2.trans (p3.trans r8))) (by omega)
        (by simp only [Same, St.get, and_true]; omega) (by rw [yf, t1.2.2.2.2.2.2.2.1, show u.f2 = s.f2 by omega]; exact f2) next full
    have e : code l v a (Lits.to l .rep .x0) = code l v a .join_rep := by cases l <;> rfl
    rw [e]
    have cx1 : r.get (fl l .rep) ≤ 1 := by rw [t5]; split <;> omega
    cases l <;> cases v <;> cases a <;>
    each_goal
      uc; ys
      exact .jmp (go _ (by same) (by dsimp only) (by dsimp only [St.get, tk, fl] at cx1 ⊢; omega))
  cases l <;> exact go
end Minlz.SimdEnc
