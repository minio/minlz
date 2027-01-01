import Minlz.Simd.Encode.Sites
import Minlz.Simd.Encode.Offset
import Minlz.Simd.Encode.Literals
/-! The offset and the literals of an operation, where the encoders write them. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams)
open Minlz.Encode (at')
set_option maxHeartbeats 4000000
variable {l : L} {v : V} {a : Arch} {c : C} {W : World} {Q : St → Prop} {src : Bytes} {H : Nat → Byte} {w N B : Nat} {z z0 zh : Streams}
theorem offs_site (h : Offs.In l c) (E : Env W src H w N) (s : St) (M : Mm W src H w N s.m B z) (G : Regs W z s) {o : Nat} (r8 : s.get (off l c) = o) (o0 : 0 < o) (o1 : o < 16777216)
    (b1 : z.nTok ≤ 32768 ∧ z.nLL ≤ 32768 ∧ z.nSym < 32768 ∧ z.nEsc ≤ 65536 ∧ W.xlo + z.nLits ≤ W.xhi) (b2 : z.nRaw ≤ 130000) (c1 : z.nacc < 32 ∧ z.acc < 2 ^ z.nacc)
    (k : ∀ u, Same [.ax, .bx, .dx, .si, .di, off l c, .f0, .f1, .f2, .g 4, .g 6, .g 12, .g 13, .g 14, .g 15, .g 19] s u → (c.lits = true → u.get (nr l c) = s.get (nr l c)) → u.get (ln l c) = s.get (ln l c) → Mm W src H w N u.m B (z.offs o) → Regs W (z.offs o) u →
      Run (code l v a) W Q (code l v a (Offs.to l c .x0)) u) : Run (code l v a) W Q (code l v a (.offs c .start)) s := by
  subst r8
  refine (Offs.at h).call .start rfl s (Offs.run _ E _ (z := z) (B := B) (P := fun t => t.rt = 0 ∧ Same [.ax, .bx, .dx, .si, .di, .f0, .f1, .f2, .g 4, .g 6, .g 12, .g 13, .g 14, .g 15, .g 19] s t ∧ t.get ((Offs.ren l c a).inv (off l c)) = s.get (off l c) ∧
      (c.lits = true → t.get ((Offs.ren l c a).inv (nr l c)) = s.get (nr l c)) ∧ t.get ((Offs.ren l c a).inv (ln l c)) = s.get (ln l c) ∧
      Mm W src H w N t.m B (z.offs (s.get (off l c))) ∧ Regs W (z.offs (s.get (off l c))) t)
    M (by at_site l c a h (regs_of G)) (by at_site l c a h (exact o0)) (by at_site l c a h (exact o1)) b1 b2 c1
    fun t p1 p2 p3 => ⟨rfl, by at_site l c a h (regs p1), by at_site l c a h (regs p1), by at_site l c a h (first | (intro e; cases e; done) | (intro _; regs p1)), by at_site l c a h (regs p1), by at_site l c a h (exact p2), by at_site l c a h (regs_of p3)⟩)
    fun x n hx u hu => ?_
  cases x <;> cases hx
  have ⟨_, p1, p0, p2, p5, p3, p4⟩ := hu
  exact k u (by at_site l c a h (exact ⟨p1.1, p1.2.1, p1.2.2.1, p1.2.2.2.1, p1.2.2.2.2.1, p0, p1.2.2.2.2.2⟩)) (by at_site l c a h (some p2)) (by at_site l c a h (exact p5)) p3 (by at_site l c a h (regs_of p4))
theorem lits_site (h : Lits.In l c) (E : Env W src H w N) (s : St) (M : Mm W src H w N s.m B z) (G : Regs W z s) {n : Nat} (r9 : s.get (nr l c) = n)
    (b1 : z.nTok ≤ 32768 ∧ z.nLL < 32768 ∧ z.nSym ≤ 32768 ∧ z.nEsc < 65536 ∧ z.nRaw ≤ 131000) (l1 : n ≤ 288) (p : z.nLits + W.s0 ≤ z.pos ∧ z.pos + 32 ≤ src.length ∧ z.pos + n ≤ src.length)
    (f1 : s.f1 = z.pos) (ax : s.ax = W.slo)
    (k : ∀ u, Same [.ax, .bx, .dx, .si, .di, ln l c, .f0, .f2, .g 4, .g 6, .g 12, .g 13, .g 14, .g 15, .g 19] s u → (clob l c = true ∨ u.get (off l c) = s.get (off l c)) → Mm W src H w N u.m B (z.lit src n) → Regs W (z.lit src n) u →
      u.get (fl l c) = (if n = 0 then 0 else 1) → Run (code l v a) W Q (code l v a (Lits.to l c .x0)) u) : Run (code l v a) W Q (code l v a (.lits c .start)) s := by
  subst r9
  refine (Lits.at h).call .start rfl s (Lits.run _ _ (z := z) (B := B) (P := fun t => t.rt = 0 ∧ Same [.ax, .bx, .dx, .si, .di, .f0, .f2, .g 4, .g 6, .g 12, .g 13, .g 14, .g 15, .g 19] s t ∧ t.get ((Lits.ren l c a).inv (ln l c)) = s.get (ln l c) ∧
      (clob l c = true ∨ t.get ((Lits.ren l c a).inv (off l c)) = s.get (off l c)) ∧
      Mm W src H w N t.m B (z.lit src (s.get (nr l c))) ∧ Regs W (z.lit src (s.get (nr l c))) t ∧ t.cx = (if s.get (nr l c) = 0 then 0 else 1))
    M ⟨E, by at_site l c a h (regs_of G), b1, by at_site l c a h (exact l1), by at_site l c a h (exact p),
      fun t p1 p2 p3 p4 => ⟨rfl, by at_site l c a h (regs p1), by at_site l c a h (regs p1), by at_site l c a h (first | exact .inl rfl | (refine .inr ?_; regs p1)), by at_site l c a h (exact p2), by at_site l c a h (regs_of p3),
        by at_site l c a h (exact p4)⟩⟩ (by at_site l c a h (exact f1)) (by at_site l c a h (exact ax)))
    fun x n hx u hu => ?_
  cases x <;> cases hx
  have ⟨_, p1, p0, p2, p3, p4, p5⟩ := hu
  exact k u (by at_site l c a h (exact ⟨p1.1, p1.2.1, p1.2.2.1, p1.2.2.2.1, p1.2.2.2.2.1, p0, p1.2.2.2.2.2⟩)) (by at_site l c a h (first | exact .inl rfl | exact p2)) p3 (by at_site l c a h (regs_of p4)) (by at_site l c a h (exact p5))
end Minlz.SimdEnc
