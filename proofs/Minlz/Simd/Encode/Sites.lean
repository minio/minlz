import Minlz.Simd.Encode.Extend
import Minlz.Simd.Encode.Token
import Minlz.Simd.Encode.Offset
import Minlz.Simd.Encode.Literals
/-! The routines, where the encoders have them: what each does, by the registers that it uses there. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams)
open Minlz.Encode (at')
set_option maxHeartbeats 4000000
variable {l : L} {v : V} {a : Arch} {c : C} {W : World} {Q : St → Prop} {src : Bytes} {H : Nat → Byte} {w N B : Nat} {z z0 zh : Streams}
/-- Whether there are literals, whether the offset is new, and whether it is lost. -/
@[reducible] def C.lits : C → Bool | .post => false | _ => true
@[reducible] def C.new : C → Bool | .rep => false | _ => true
@[reducible] def clob : L → C → Bool | .fast, .rep | .pfast, .rep => true | _, _ => false
@[reducible] def slots : List R := [.f0, .f2, .f3, .f4, .g 0, .g 1, .g 2, .g 3, .g 4, .g 5, .g 6, .g 12, .g 13, .g 14, .g 15, .g 19]
/-- Unfolding `Same` step by step takes minutes for as many registers as there are here. -/
macro_rules | `(tactic| same) => `(tactic| ((simp only [Same, St.get, off, L.rep, nr, ln, fl, tk, and_true]) <;> omega))
/-- From the registers of a routine to those of its copy. -/
macro "regs" p:ident : tactic => `(tactic|
  ((repeat (obtain ⟨_, $p:ident⟩ := $p:ident)); (repeat' first | trivial | assumption | (refine And.intro ?_ ?_)); done))
/-- A fact that only some of the levels have. -/
macro "some" t:term : tactic => `(tactic| first | (intro e; cases e; done) | exact $t)
macro "at_site" l:ident c:ident a:ident h:ident t:tactic : tactic => `(tactic| (cases $l:ident <;> cases $c:ident <;> first | exact ($h).elim | (cases $a:ident <;> $t)))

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

/-! ### Matches -/
/-- Where the bytes are that a match copies. -/
@[reducible] def cand : L → St → Nat | .better, s | .dbetter _, s | .pbetter, s | .pdbetter _, s => s.r11 | _, s => s.r9
@[reducible] def cand' : L → St → Nat | .better, s => s.r12 | .dbetter _, s | .pbetter, s | .pdbetter _, s => s.r8 | .pfast, s | .pmid, s | .pdmid _, s => s.r11 | _, s => s.r10
@[reducible] def main : List R := .ax :: .dx :: .si :: .di :: .f1 :: slots
/-- How close to the end of the source a match may stop for no other reason. -/
@[reducible] def gap : L → Nat | .better | .dbetter _ | .pbetter | .pdbetter _ => 1 | _ => 8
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

/-! ### What is written -/
macro "regs_of" G:term : tactic => `(tactic| (have g1 := Regs.tok $G; have g2 := Regs.ll $G; have g3 := Regs.sym $G; have g4 := Regs.raw $G; have g5 := Regs.lits $G; have g6 := Regs.nacc $G; have g7 := Regs.acc $G; exact ⟨g1, g2, g3, g4, g5, g6, g7⟩))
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
