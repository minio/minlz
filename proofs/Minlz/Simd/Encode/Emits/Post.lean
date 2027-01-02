import Minlz.Simd.Encode.Emits
import Minlz.Simd.Encode.Sites.Fits
import Minlz.Simd.Encode.Sites.Write
/-! The operation for a match right behind another one. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Match)
set_option maxHeartbeats 2000000
variable {l : L} {v : V} {a : Arch} {c : C} {W : World} {Q : St → Prop} {src : Bytes} {H : Nat → Byte} {w N B : Nat} {z z0 : Streams}

/-- The same right behind another match, so without literals. -/
theorem emit_post (hh : Here l .post) (E : Env W src H w N) (s : St) (C : Core W src H w N B z s) (lt : z.nTok < 32768) (l1 : z.pos = s.cx) (m : Match src s.cx (s.bx - s.cx) s.r8)
    (next : ∀ u z', Next W src H w N B z s u z' → z'.nTok < 32768 → Run (code l v a) W Q (code l v a (Mtch.to l .post .x0)) u)
    (full : ∀ u z', Next W src H w N B z s u z' → z'.nTok = 32768 → Run (code l v a) W Q (code l v a (Mtch.to l .post .x1)) u)
    (slow : ∀ u, Slow l .post s u → Run (code l v a) W Q (code l v a (Fits.to l .post .x1)) u) : Run (code l v a) W Q (code l v a (.fits .post .start)) s := by
  have hi : Offs.In l .post := by cases l <;> first | trivial | exact hh.elim
  have e0 := m.le; have e2 := m.back; have e3 := m.pos
  core E, C
  refine fits_site hh s (by omega) (by omega) (fun e => by cases e) (by omega) (by omega) (by show s.r8 < _; omega) (fun u p1 p2 p3 p4 p5 p6 => ?_) (fun u p1 p2 p3 => by slow_of)
  have C' := C.of p1.sub p2
  simp only [Same, St.get, off, and_true] at p1
  have p3 : u.r8 = s.r8 := by rcases p3 with h | h; (cases l <;> cases h); exact h
  have go : Run (code l v a) W Q (code l v a (.offs .post .start)) u := by
    refine offs_site hi E u C'.mm C'.G p3 (by omega) (by omega) (by omega) (by omega) acc fun t q1 q2 q5 q3 q4 => ?_
    simp only [Same, St.get, off, and_true] at q1
    have go : ∀ x : St, Same [.ax, .bx, .dx, .si, .di, .r8, ln l .post, .f0, .f3, .f4, .g 0, .g 1, .g 2, .g 3, .g 4, .g 5, .g 6, .g 12, .g 13, .g 14, .g 15, .g 19] t x → x.m = t.m → ((x.f2 + s.r8) % W64 = W.slo + 1 ∧ x.f2 < W64) → x.get (tk l .post) = 0 →
        Run (code l v a) W Q (code l v a (.mtch .post .start)) x := fun x y1 y2 y3 y4 => by
      simp only [Same, St.get, off, and_true] at y1
      obtain ⟨y5, y6, y7, y8, y9, y10, y11, y12, y13, y14, y15, y16, y17, y18, y19, y20, y21⟩ := y1
      exact emit_end hh E C (n := 0) (o := s.r8) (M := s.bx - s.cx) (r := false) (by rw [y2]; exact q3.lit0)
        (Regs.lit0 ⟨y13.trans q4.tok, y14.trans q4.ll, y15.trans q4.sym, y16.trans q4.raw, y17.trans q4.lits, y18.trans q4.nacc, y20.trans q4.acc⟩)
        ⟨rfl, .rfl, by omega, (fun h => nomatch h), fun _ => by omega, by rw [Nat.add_zero, l1]; exact m, C.room, lt, acc⟩
        (by omega) (by omega) (y11.trans (q5.trans p5)) y4 (by rw [← f3]; exact p6) (fun _ => y10.trans (q1.2.2.2.2.2.1.trans p3)) (by omega)
        (by simp only [Same, St.get, and_true]; omega) y3 next full
    cases l <;> first
    | exact hh.elim
    | (cases v <;> cases a <;>
      each_goal
        refine show Run _ W Q (code _ _ _ .join_post) t from ?_
        uc; ys
        exact .jmp (go _ (by same) (by dsimp only) (by dsimp only; omega) (by dsimp only [St.get, tk])))
  cases l <;> first | exact go | exact hh.elim
end Minlz.SimdEnc
