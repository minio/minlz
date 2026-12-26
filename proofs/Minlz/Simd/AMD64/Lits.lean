import Minlz.Simd.AMD64.Parts
/-! The AVX2 loops of SIMD blocks: the literals of an operation. -/
namespace Minlz.Simd.AMD64
open Minlz.Asm
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {N : Nat} {F : Pos} {m0 : Nat → Byte} {Q : St → Prop} {ρ f d e : Bool} {c : Chunk}

/-- The literals after the first 32, of which `q` are written, from `m` on. The output, that begins at `B`, should be `G`. -/
structure Long (W : World) (B : Nat) (G : Nat → Byte) (A : Adrs) (N k : Nat) (p : Pos) (t n q : Nat) (m : Nat → Byte) (s : St) : Prop where
  R : Regs (W.at B) A N k { p with ll := p.ll + t / 2 % 2, esc := p.esc + 1 } s
  r12 : s.r12 = t
  r13 : s.r13 = n
  P : Ag m s.m G (B + p.len) W.hi (B + p.len + q)
  q : 32 ≤ q

set_option hygiene false in
/-- A load of 32 literals, and their store. -/
macro "lits32" : tactic => `(tactic|
  (xr (E.lit _ _ (by omega) (by omega))
   x1
   refine Run.cutg (Ag.st hP ?_ ?_ ?_ ?_) ?_
   · omega
   · omega
   · omega
   · intro j hj; try dsimp only
     exact lit_at E H ks far hP (by omega) hj (by omega) (by omega) (by omega)
   intro m1 hP; try dsimp only))
macro "lits64" : tactic => `(tactic| (lits32; lits32))

theorem litloop_ok {k t n : Nat} {p : Pos} {m : Nat → Byte} (E : Env W A N F) (H : A.Has m0 c) (k1 : Kept W m0 m) (h1 : p.lit + n ≤ F.lit) (h2 : p.len + n ≤ F.len)
    (g : ∀ u, Long W W.lo (lit W c p m) A N k p t n n m u → Run (code ρ f d true) W Q (code ρ f d true .litback) u) :
    ∀ (x q : Nat) (s : St), s.r14 = x → 0 < x → Long W W.lo (lit W c p m) A N k p t n q m s → q + x = n → s.r15 = A.lit + p.lit + q → s.bp = p.len + q →
      Run (code ρ f d true) W Q (code ρ f d true .litloop) s := by
  intro x
  induction x using Nat.strongRecOn with
  | _ x ih =>
  intro q s h14 h0 L hx h15 hbp
  obtain ⟨⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩, r12, r13, hP, h32⟩ := L
  have ax : s.ax = W.lo := ax
  have ks := E.still k1
  have far : ∀ j, 32 ≤ j → lit W c p m (W.lo + p.len + j) = c.lits (p.lit + j) := fun j h => by rw [lit_far (by omega)]; congr 2; omega
  have top := E.top; have room := E.room
  have bl := E.bnd (E.lit (A.lit + F.lit) 64 (by omega) (by omega)) (by decide)
  rw [show code ρ f d true .litloop = code false false false true .litloop by cases ρ <;> cases f <;> cases d <;> rfl]
  uc
  lits64
  dsimp only at *
  xs; xj h
  · refine ih (x - 64) (by omega) (q + 64) _ ?_ (by omega) ⟨⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩, r12, r13, hP.to (by omega), by omega⟩ (by omega) ?_ ?_ <;>
      dsimp only <;> omega
  · exact .jmp (g _ ⟨⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩, r12, r13, hP.to (by omega), by omega⟩)

theorem litlong_ok {k t : Nat} {p : Pos} {m : Nat → Byte} (E : Env W A N F) (H : A.Has m0 c) (k1 : Kept W m0 m) (h1 : p.lit + (33 + (c.esc p.esc).toNat) ≤ F.lit)
    (h2 : p.len + (33 + (c.esc p.esc).toNat) ≤ F.len) (h3 : p.esc < F.esc)
    (g : ∀ u, Long W W.lo (lit W c p m) A N k p t (33 + (c.esc p.esc).toNat) (33 + (c.esc p.esc).toNat) m u → Run (code ρ f d true) W Q (code ρ f d true .litback) u)
    (s : St) (R : Regs W A N k { p with ll := p.ll + t / 2 % 2 } s) (r12 : s.r12 = t)
    (hP : Ag m s.m (lit W c p m) (W.lo + p.len) W.hi (W.lo + p.len + 32)) : Run (code ρ f d true) W Q (code ρ f d true .litlong) s := by
  obtain ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ := R
  have ks := E.still k1
  have far : ∀ j, 32 ≤ j → lit W c p m (W.lo + p.len + j) = c.lits (p.lit + j) := fun j h => by rw [lit_far (by omega)]; congr 2; omega
  have top := E.top; have room := E.room
  have bl := E.bnd (E.lit (A.lit + F.lit) 64 (by omega) (by omega)) (by decide)
  have ge := E.esc (A.esc + p.esc) 1 (by omega) (by omega)
  have be := E.bnd ge (by decide)
  have b1 := (c.esc p.esc).isLt
  dsimp only at *
  rw [show code ρ f d true .litlong = code false false false true .litlong by cases ρ <;> cases f <;> cases d <;> rfl]
  uc
  x1
  xr (by rw [rt]; exact ge)
  rw [show s.rt = _ from rt, E.le (k1.trans (hP.kept (by omega) (Nat.le_refl _))) ge, le_one, H.esc]
  generalize (c.esc p.esc).toNat = b at *
  iterate 5 x1
  lits64
  xs; xj h
  · exact g _ ⟨⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, by dsimp only; omega, kp⟩, r12, by dsimp only; omega, hP.to (by omega), by omega⟩
  · xs
    refine .jmp (litloop_ok (n := 33 + b) E H k1 h1 h2 g (b - 63) 96 _ rfl (by omega)
      ⟨⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, by dsimp only; omega, kp⟩, r12, by dsimp only; omega, hP.to (by omega), by omega⟩ (by omega) ?_ ?_) <;> dsimp only <;> omega

/-- The token and the first 32 literals are read. -/
theorem lits_ok {κ : Lab → L} {c' : L} {k t B : Nat} {p : Pos} {s : St} (E : Env W A N F) (H : A.Has m0 c) (lt : k < N) (l3 : p.lit ≤ F.lit) (ht : (c.tok k).toNat = t)
    (R : Regs (W.at B) A N k p s) (K : Still W m0 s.m)
    (g : ∀ u : St, Regs (W.at B) A N k p u → u.r12 = t → u.m = s.m → (∀ j, j < 32 → u.x0 j = c.lits (p.lit + j)) → Run κ W Q c' u) :
    Run κ W Q (.i (.ld 1 .r12 ⟨.dx, none, 0, 0, .x1⟩) :: .i (.ldy .x0 ⟨.cx, none, 0, 0, .x1⟩) :: c') s := by
  have ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ := R
  have gt := E.tok (A.tok + k) 1 (by omega) (by omega)
  have gl := E.lit (A.lit + p.lit) 32 (by omega) (by omega)
  have bt := E.bnd gt (by decide); have bl := E.bnd gl (by decide)
  have h12 : le s.m s.dx 1 = t := by rw [dx, K.le gt, le_one, H.tok, ht]
  xr (by rw [dx]; exact gt)
  xr (by rw [cx]; exact gl)
  refine g _ ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ h12 rfl (fun j hj => ?_)
  dsimp only
  rw [cx, K.byte gl hj, Nat.add_assoc, H.lit]

/-- The first 32 literals are in `x0`, as they should be in the output. The code writes them all, and reads how many there are. -/
theorem first_ok {κ : Lab → L} {c' : L} {k t B : Nat} {p : Pos} {s : St} {G : Nat → Byte} (E : Env W A N F) (H : A.Has m0 c) (hb : W.lo ≤ B + p.len ∧ B + p.len + 32 ≤ W.hi) (hl : p.ll ≤ F.ll)
    (ht : (c.tok k).toNat = t) (r12 : s.r12 = t) (R : Regs (W.at B) A N k p s) (hx : ∀ j, j < 32 → s.x0 j = G (B + p.len + j)) (K : Still W m0 s.m)
    (g : ∀ u : St, Regs (W.at B) A N k { p with ll := p.ll + t / 2 % 2 } u → u.r12 = t → u.r13 = llc c t p → Ag s.m u.m G (B + p.len) W.hi (B + p.len + 32) → Run κ W Q c' u) :
    Run κ W Q (.i (.sty ⟨.ax, some .r10, 0, 0, .x1⟩ .x0) :: (lenI ++ c')) s := by
  have ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ := R
  have top := E.top
  have ea : s.ax = B := ax
  have hP : Ag s.m s.m G (B + p.len) W.hi (B + p.len) := .start
  x1
  refine Run.cutg (Ag.st hP ?_ ?_ ?_ ?_) ?_
  · omega
  · omega
  · omega
  · intro j hj; rw [hx j hj]; congr 1; omega
  intro m1 hP'
  have hP1 := hP'.to (q' := B + p.len + 32) (by omega)
  refine len_ok E H hl ht r12 bx (K.ag E hP1 (by omega) (Nat.le_refl _)) fun a b x z cf l ea eb => ?_
  exact g _ ⟨ax, cx, dx, eb, si, di, r8, r9, r10, r11, rt, kp⟩ r12 ea hP1

/-- The first 32 literals are in `x0`. The code writes them all, and reads the offset. -/
theorem lit_ok {k t : Nat} {p : Pos} {s : St} (E : Env W A N F) (H : A.Has m0 c) (T : Tabs W m0) (C : Cur c N F k p) (ht : (c.tok k).toNat = t) (r12 : s.r12 = t)
    (R : Regs W A N k p s) (hx : ∀ j, j < 32 → s.x0 j = lit W c p s.m (W.lo + p.len + j)) (K : Kept W m0 s.m) (ne : e = false → llc c t p ≠ 33)
    (g : ∀ u : St, Regs W A N k (offd c t p) u → u.r12 = t → u.r13 = offset c t p → Litd W c p (litLen c t p).1 s.m u.m → Kept W m0 u.m → bad W u.m = bad W s.m →
      Run (code ρ f d e) W Q (endI f) u) :
    Run (code ρ f d e) W Q (litI f e) s := by
  have top := E.top; have room := E.room
  have l3 := C.le.lit; have l4 := C.le.len; have l5 := C.le.esc
  have l6 : (litLen c t p).2 ≤ (matchLen c t p).2 := length_le ..
  have lp := adv_le c t p
  have le0 : Le p F := by have := C.le; rw [ht] at this; exact ⟨Nat.le_trans lp.ll this.ll, Nat.le_trans lp.sym this.sym, Nat.le_trans lp.esc this.esc, Nat.le_trans lp.bit this.bit, Nat.le_trans lp.lit this.lit, Nat.le_trans lp.len this.len⟩
  have le1 : Le (offd c t p) F := by
    have := C.le; rw [ht] at this
    exact ⟨this.ll, this.sym, Nat.le_trans l6 this.esc, this.bit, this.lit, Nat.le_trans (Nat.le_add_right ..) this.len⟩
  simp only [adv, ht] at l3 l4 l5
  have l33 : llc c t p ≤ 33 := by
    unfold llc; split
    · next q => exact (C.good.ll (by rw [ht]; exact q)).2
    · omega
  refine first_ok (c' := finI f e) (G := lit W c p s.m) E H ⟨by omega, by omega⟩ le0.ll ht r12 R hx (E.still K) fun u R1 h12 h13 hP1 => ?_
  have K1 := hP1.kept (by omega) (Nat.le_refl _)
  have fin : ∀ u : St, Regs W A N k { litd c t p with lit := p.lit, len := p.len } u → u.r12 = t → u.r13 = (litLen c t p).1 →
      Ag s.m u.m (lit W c p s.m) (W.lo + p.len) W.hi (W.lo + p.len + (litLen c t p).1) → Run (code ρ f d e) W Q (addI ++ (offI ++ endI f)) u := by
    intro u R' h12 h13 hP2
    refine add_ok E (by omega) (by omega) R' h13 fun v R1 e12 e1 => ?_
    refine off_ok E H T.toOffTab C le1 ht (e12.trans h12) R1 (E.still (e1 ▸ K.trans (hP2.kept (by omega) (Nat.le_refl _)))) fun v R2 v12 v13 em => ?_
    have em := em.trans e1
    exact g v R2 v12 v13 (em ▸ hP2.litd (Nat.le_refl _)) (em ▸ K.trans (hP2.kept (by omega) (Nat.le_refl _))) (em ▸ E.bad hP2 (by omega) (Nat.le_refl _))
  have short : llc c t p ≠ 33 → litLen c t p = (llc c t p, p.esc) := fun q => by rw [litLen_eq, length, ite_eq_left (by omega)]
  have goS : llc c t p ≠ 33 → ∀ v : St, Regs W A N k { p with ll := p.ll + t / 2 % 2 } v → v.r12 = t → v.r13 = llc c t p → v.m = u.m → Run (code ρ f d e) W Q (addI ++ (offI ++ endI f)) v := by
    intro q v R' e12 e13 em
    have := short q
    refine fin _ (by simp only [litd, this]; exact R') e12 (by rw [this]; exact e13) (em ▸ hP1.to (by rw [this]; dsimp only; omega))
  have ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ := R1
  cases e with
  | false => exact goS (ne rfl) u R1 h12 h13 rfl
  | true =>
    simp only [finI, ite_true]
    x1; xj h
    · have q : llc c t p = 33 := by omega
      have lg : litLen c t p = (33 + (c.esc p.esc).toNat, p.esc + 1) := by rw [litLen_eq, length, ite_eq_right (by omega)]
      rw [lg] at l3 l4 l6; dsimp only at l3 l4 l6
      refine litlong_ok (p := p) (m := s.m) E H K (by omega) (by omega) (by omega) (fun u L => ?_) _ ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ h12 hP1
      rw [litback_eq]
      exact fin u (by simp only [litd, lg]; exact L.R)
        L.r12 (by rw [lg]; exact L.r13) (by rw [lg]; exact L.P)
    · refine .jmp ?_
      rw [litback_eq]; exact goS (by omega) _ ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ h12 h13 rfl
end Minlz.Simd.AMD64
