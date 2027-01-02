import Minlz.Simd.Encode.Emits
import Minlz.Simd.Encode.Sites.Fits
import Minlz.Simd.Encode.Sites.Write
/-! The operation for a match with a new offset. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Match)
set_option maxHeartbeats 2000000
variable {l : L} {v : V} {a : Arch} {c : C} {W : World} {Q : St → Prop} {src : Bytes} {H : Nat → Byte} {w N B : Nat} {z z0 : Streams}

/-- A match with literals before it, and a new offset. -/
theorem emit_copy (E : Env W src H w N) (s : St) (C : Core W src H w N B z s) (lt : z.nTok < 32768) (l1 : z.pos ≤ s.cx) (m : Match src s.cx (s.bx - s.cx) s.r8)
    (next : ∀ u z', Next W src H w N B z s u z' → z'.nTok < 32768 → Run (code l v a) W Q (code l v a (Mtch.to l .copy .x0)) u)
    (full : ∀ u z', Next W src H w N B z s u z' → z'.nTok = 32768 → Run (code l v a) W Q (code l v a (Mtch.to l .copy .x1)) u)
    (slow : ∀ u, Slow l .copy s u → Run (code l v a) W Q (code l v a (Fits.to l .copy .x1)) u) : Run (code l v a) W Q (code l v a (.fits .copy .start)) s := by
  have hh : Here l .copy := by cases l <;> trivial
  have hi : Offs.In l .copy := by cases l <;> trivial
  have hj : Lits.In l .copy := by cases l <;> trivial
  have e0 := m.le; have e2 := m.back; have e3 := m.pos
  core E, C
  refine fits_site hh s (by omega) (by omega) (fun _ => by omega) (by omega) (by omega) (by show s.r8 < _; omega) (fun u p1 p2 p3 p4 p5 p6 => ?_) (fun u p1 p2 p3 => by slow_of)
  have C' := C.of p1.sub p2
  simp only [Same, St.get, off, and_true] at p1
  have p3 : u.r8 = s.r8 := by rcases p3 with h | h; (cases l <;> cases h); exact h
  replace p4 := p4 rfl
  have go : Run (code l v a) W Q (code l v a (.offs .copy .start)) u := by
    refine offs_site hi E u C'.mm C'.G p3 (by omega) (by omega) (by omega) (by omega) acc fun t q1 q2 q5 q3 q4 => ?_
    replace q2 := q2 rfl
    have go : Run (code l v a) W Q (code l v a (.lits .copy .start)) t := by
      simp only [Same, St.get, off, and_true] at q1
      refine lits_site hj E t q3 q4 (n := s.cx - z.pos) (by omega) ⟨by exact (by omega : z.nTok ≤ 32768), by exact (by omega : z.nLL < 32768), by exact (by omega : z.nSym + 1 ≤ 32768), by exact (by omega : z.nEsc < 65536), ?_⟩
        (by omega) (by exact (by omega : z.nLits + W.s0 ≤ z.pos ∧ z.pos + 32 ≤ src.length ∧ z.pos + (s.cx - z.pos) ≤ src.length)) (by exact (by omega : t.f1 = z.pos)) (by omega) fun r t1 t2 t3 t4 t5 => ?_
      · have := Simd.rawBits_lt (o := s.r8) (by omega)
        show z.nRaw + 4 * ((z.nacc + Simd.rawBits s.r8) / 32) ≤ 131000; omega
      simp only [Same, St.get, off, and_true] at t1
      have t2 : r.r8 = s.r8 := by rcases t2 with h | h; (cases l <;> cases h); exact h.trans (q1.2.2.2.2.2.1.trans p3)
      have go : ∀ x : St, Same [.ax, .bx, .dx, .si, .di, .r8, ln l .copy, .f0, .f3, .f4, .g 0, .g 1, .g 2, .g 3, .g 4, .g 5, .g 6, .g 12, .g 13, .g 14, .g 15, .g 19] r x → x.m = r.m → ((x.f2 + s.r8) % W64 = W.slo + 1 ∧ x.f2 < W64) → x.get (tk l .copy) = 2 * r.get (fl l .copy) →
          Run (code l v a) W Q (code l v a (.mtch .copy .start)) x := fun x y1 y2 y3 y4 => by
        simp only [Same, St.get, off, and_true] at y1
        obtain ⟨y5, y6, y7, y8, y9, y10, y11, y12, y13, y14, y15, y16, y17, y18, y19, y20, y21⟩ := y1
        exact emit_end hh E C (n := s.cx - z.pos) (o := s.r8) (M := s.bx - s.cx) (r := false) (by rw [y2]; exact t3)
          ⟨y13.trans t4.tok, y14.trans t4.ll, y15.trans t4.sym, y16.trans t4.raw, y17.trans t4.lits, y18.trans t4.nacc, y20.trans t4.acc⟩
          ⟨rfl, .rfl, by omega, (fun h => nomatch h), fun _ => by omega, by rw [show z.pos + (s.cx - z.pos) = s.cx by omega]; exact m, C.room, lt, acc⟩
          (by omega) (by omega) (y11.trans (t1.2.2.2.2.2.1.trans (q5.trans p5))) (by rw [y4, t5]; unfold Mtch.low; simp) (by rw [← f3]; exact p6) (fun _ => y10.trans t2) (by omega)
          (by simp only [Same, St.get, and_true]; omega) y3 next full
      have e : code l v a (Lits.to l .copy .x0) = code l v a .join_copy := by cases l <;> rfl
      rw [e]
      have cx1 : r.get (fl l .copy) ≤ 1 := by rw [t5]; split <;> omega
      cases l <;> cases v <;> cases a <;>
      each_goal
        uc; ys
        exact .jmp (go _ (by same) (by dsimp only) (by dsimp only; omega) (by dsimp only [St.get, tk, fl] at cx1 ⊢; omega))
    cases l <;> exact go
  cases l <;> exact go
end Minlz.SimdEnc
