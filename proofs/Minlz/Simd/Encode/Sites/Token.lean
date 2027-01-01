import Minlz.Simd.Encode.Sites
import Minlz.Simd.Encode.Token
/-! The token of an operation, where the encoders write it. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams)
open Minlz.Encode (at')
set_option maxHeartbeats 4000000
variable {l : L} {v : V} {a : Arch} {c : C} {W : World} {Q : St → Prop} {src : Bytes} {H : Nat → Byte} {w N B : Nat} {z z0 zh : Streams}
theorem mtch_site (h : Here l c) (E : Env W src H w N) (s : St) (mm : Mm W src H w N s.m B zh) (G : Regs W zh s) {n o M : Nat} {r : Bool} (hf : Half W src z0 zh z n o r M)
    (hl : s.get (ln l c) = M) (bx : s.bx = z.pos + n + M) (cx : s.get (tk l c) = Mtch.low n r) (en : Fits.Enough l.any M o (32768 - z.nTok)) (r8 : l.any = true → s.get (off l c) = o) (ov : s.g 4 = Mtch.bit z.overlap)
    (k : ∀ u z', Same [.ax, .bx, .dx, .si, .di, .f0, .f2, .g 6, .g 12, .g 13, .g 14, .g 15, .g 19] s u → Mm W src H w N u.m B z' → Regs W z' u → u.g 4 = Mtch.bit z'.overlap → u.f1 = z'.pos → z'.pos = s.bx → z'.rep = o →
      Room W src z' → z'.nacc < 32 ∧ z'.acc < 2 ^ z'.nacc → Keeps src z0 z' →
      (z'.nTok < 32768 → Run (code l v a) W Q (code l v a (Mtch.to l c .x0)) u) ∧ (z'.nTok = 32768 → Run (code l v a) W Q (code l v a (Mtch.to l c .x1)) u)) :
    Run (code l v a) W Q (code l v a (.mtch c .start)) s := by
  refine (Mtch.at h).call .start rfl s (Mtch.run (Mtch.sh l c) (z := z) (zh := zh) (z0 := z0) (l := n) (M := M) (o := o) (r := r) (B := B) (P := fun t => ∃ z', Same [.ax, .bx, .dx, .si, .di, .f0, .f2, .g 6, .g 12, .g 13, .g 14, .g 15, .g 19] s t ∧
      Mm W src H w N t.m B z' ∧ Regs W z' t ∧ t.g 4 = Mtch.bit z'.overlap ∧ t.f1 = z'.pos ∧ z'.pos = s.bx ∧ z'.rep = o ∧ Room W src z' ∧ (z'.nacc < 32 ∧ z'.acc < 2 ^ z'.nacc) ∧ Keeps src z0 z' ∧
      (t.rt = 0 → z'.nTok < 32768) ∧ (t.rt = 1 → z'.nTok = 32768))
    ⟨E, fun t n z' p1 p2 p3 p4 p5 p6 p7 p8 p9 p10 _ p12 p13 => ⟨z', by at_site l c a h (regs p1), by at_site l c a h (exact p2), by at_site l c a h (regs_of p3), by at_site l c a h (exact p4), by at_site l c a h (exact p5),
      by at_site l c a h (exact p6), p7, p8, p9, p10, p12, p13⟩⟩
    ⟨by at_site l c a h (same), mm, by at_site l c a h (regs_of G), hf, by at_site l c a h (exact hl), by at_site l c a h (exact bx), by at_site l c a h (exact cx), by at_site l c a h (exact en)⟩
    (by at_site l c a h (first | exact r8 | (intro e; cases e; done))) (by at_site l c a h (exact ov))) fun x n hx u hu => ?_
  have ⟨z', p1, p2, p3, p4, p5, p6, p7, p8, p9, p10, p11, p12⟩ := hu
  have k := k u z' (by at_site l c a h (exact p1)) p2 (by at_site l c a h (regs_of p3)) (by at_site l c a h (exact p4)) (by at_site l c a h (exact p5)) p6 p7 p8 p9 p10
  cases x <;> cases hx
  · exact k.1 (p11 rfl)
  · exact k.2 (p12 rfl)
end Minlz.SimdEnc
