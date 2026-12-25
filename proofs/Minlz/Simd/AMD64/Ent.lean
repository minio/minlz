import Minlz.Simd.Ent
import Minlz.Simd.AMD64.Match
/-! The AVX2 loops for SIMD blocks with a phrase book. They share with the other AVX2 loops the parts from the literals to the first 32 bytes of a match. -/
namespace Minlz.Simd.AMD64
open Minlz.Asm
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {N top lim bk dir : Nat} {m0 : Nat → Byte} {Q : St → Prop} {f d : Bool} {b : Ent.Book} {c : Chunk} {p0 : Pos} {F : Pos}

/-- What the slots have after the first instructions: `st`, the phrase book, and the end less 96, to compare with as a signed number. -/
structure Slots (W : World) (top lim bk dir : Nat) : Prop where
  keep : ∀ g x y, W.keep g x y ↔ g 2 = W.tlo ∧ g 3 = bk ∧ g 4 = dir ∧ g 5 = lim
  lim : (96 ≤ top ∧ lim + 96 = top) ∨ (top < 96 ∧ lim + 96 = 18446744073709551616 + top)

theorem ent_loop : ent f d .loop = .i (.cmp .q .r10 (.r (.g 5))) :: .jcc .gt .done :: x0I f d (litI f true) := by cases f <;> cases d <;> rfl
theorem ent_delta : HasDelta (ent false true) (litI false true) := ⟨rfl, rfl⟩
theorem ent_litback : ent f d .litback = addI ++ (.i (.cmp .q .r12 (.i 136)) :: .jcc .ae .book :: (offI ++ endI f)) := by cases f <;> cases d <;> rfl
def entAfter : L := [.i (.cmp .q .r12 (.i 33)), .jcc .e .long, .jmp .next]
theorem ent_match : HasMatch (ent f d) f true entAfter := by
  constructor <;> cases f <;> first | (intro h; cases h; done) | (try intro _) <;> cases d <;> rfl

/-! ### Literals -/
theorem ent_litloop {k t n Z : Nat} {p : Pos} {m : Nat → Byte} (E : Env W A N F) (H : A.Has m0 c) (k1 : Kept W m0 m) (h1 : p.lit + Z ≤ F.lit + 64) (h2 : W.lo + p.len + Z ≤ W.hi)
    (g : ∀ u, Long W A N k c p t n Z m u → Run (ent f d) W Q (ent f d .litback) u) :
    ∀ (x q : Nat) (s : St), s.r14 = x → 0 < x → Long W A N k c p t n q m s → q + 32 * x = Z → s.r15 = A.lit + p.lit + q → s.bp = p.len + q →
      Run (ent f d) W Q (ent f d .litloop) s := by
  intro x
  induction x with
  | zero => intro _ _ _ h; omega
  | succ x ih =>
  intro q s h14 _ L hx h15 hbp
  obtain ⟨⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩, r12, r13, hP, h32⟩ := L
  have top := E.top; have room := E.room
  have bl := E.bnd (E.lit (A.lit + F.lit) 64 (by omega) (by omega)) (by decide)
  uc
  lits32
  dsimp only at *
  xs; xj h
  · exact ih (q + 32) _ (by dsimp only; omega) (by omega) ⟨⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩, r12, r13, hP.to (by omega), by omega⟩ (by omega) (by dsimp only; omega) (by dsimp only; omega)
  · exact .jmp (g _ ⟨⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩, r12, r13, hP.to (by omega), by omega⟩)

/-- Many literals: the loop stops before the operation if they end too close to `top`. -/
theorem ent_litlong {k t : Nat} {p : Pos} {m : Nat → Byte} (E : Env W A N F) (H : A.Has m0 c) (S : Slots W top lim bk dir) (tb : top < 4611686018427387905) (k1 : Kept W m0 m)
    (h1 : p.lit + (33 + (c.esc p.esc).toNat) ≤ F.lit) (h2 : W.lo + p.len ≤ W.hi) (h3 : p.esc < F.esc)
    (fit : p.len + (c.esc p.esc).toNat + 97 ≤ top → W.lo + p.len + ((c.esc p.esc).toNat + 64) ≤ W.hi)
    (gd : ∀ u : St, Ag m u.m (lit W c p m) (W.lo + p.len) W.hi (W.lo + p.len) → u.r10 = p.len → u.cx = A.lit + p.lit → u.dx = A.tok + k → u.r9 = p.last → W.keep u.g u.f0 u.f1 →
      Run (ent f d) W Q (ent f d .done) u)
    (g : p.len + (c.esc p.esc).toNat + 97 ≤ top → ∀ u, Long W A N k c p t (33 + (c.esc p.esc).toNat) (33 + (c.esc p.esc).toNat) m u → Run (ent f d) W Q (ent f d .litback) u)
    (s : St) (R : Regs W A N k { p with ll := p.ll + t / 2 % 2 } s) (r12 : s.r12 = t)
    (hP : Ag m s.m (lit W c p m) (W.lo + p.len) W.hi (W.lo + p.len + 32)) : Run (ent f d) W Q (ent f d .litlong) s := by
  obtain ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ := R
  have etop := E.top; have room := E.room
  have bl := E.bnd (E.lit (A.lit + F.lit) 64 (by omega) (by omega)) (by decide)
  have ge := E.esc (A.esc + p.esc) 1 (by omega) (by omega)
  have be := E.bnd ge (by decide)
  have b1 := (c.esc p.esc).isLt
  obtain ⟨s2, s3, s4, s5⟩ := (S.keep _ _ _).1 kp; have lm := S.lim
  dsimp only at *
  uc
  x1
  xr (by rw [rt]; exact ge)
  rw [show s.rt = _ from rt, E.le (k1.trans (hP.kept (by omega) (Nat.le_refl _))) ge, le_one, H.esc]
  generalize (c.esc p.esc).toNat = b at *
  xs
  xj h
  · exact gd _ (hP.to (by omega)) r10 cx dx r9 kp
  · have ht : p.len + b + 97 ≤ top := by omega
    have ft := fit ht
    xs
    refine .jmp (ent_litloop (n := 33 + b) (Z := 32 + 32 * ((b + 32) / 32)) E H k1 (by omega) (by omega) (fun u L => g ht u ⟨L.R, L.r12, L.r13, L.P.to (by omega), by omega⟩)
      ((b + 32) / 32) 32 _ (by om) (by omega)
      ⟨⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, by dsimp only; omega, kp⟩, r12, by dsimp only; omega, hP, by omega⟩ (by omega) ?_ ?_) <;> dsimp only <;> omega

/-! ### Matches -/
theorem ent_longloop {k r n Z : Nat} {p : Pos} {mb : Nat → Byte} (E : Env W A N F) (h2 : W.lo + p.len + Z ≤ W.hi) (hr : 0 < r ∧ r ≤ p.len)
    (g : ∀ u, u.r14 = p.len - r → Mid W A N k p r n Z (32 ≤ r) mb u → Run (ent f d) W Q (ent f d .longlast) u) :
    ∀ (x q : Nat) (s : St), s.r13 = x → 0 < x → s.r14 = p.len - r → Mid W A N k p r n q (32 ≤ r) mb s → 32 ≤ q → q + 32 * x = Z → s.r15 = p.len + q - r → s.bp = p.len + q →
      Run (ent f d) W Q (ent f d .longloop) s := by
  intro x
  induction x with
  | zero => intro _ _ _ h; omega
  | succ x ih =>
  intro q s h13 _ h14 L h32 hx h15 hbp
  obtain ⟨⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩, r12, hP⟩ := L
  have top := E.top; have room := E.room
  uc
  copy32
  xs; xj h
  · exact ih (q + 32) _ (by dsimp only; omega) (by omega) h14 ⟨⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩, r12, hP.to (by omega)⟩ (by omega) (by omega) (by dsimp only; omega) (by dsimp only; omega)
  · exact .jmp (g _ h14 ⟨⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩, r12, hP.to (by omega)⟩)

/-- The rest of a long match: the loop stops and reports an error if it ends after `top`. -/
theorem ent_longok {k r : Nat} {p : Pos} {mb : Nat → Byte} (E : Env W A N F) (H : A.Has m0 c) (S : Slots W top lim bk dir) (tb : top < 4611686018427387905) (h3 : p.esc < F.esc)
    (fit : p.len + (33 + (c.esc p.esc).toNat) ≤ top → W.lo + p.len + (33 + (c.esc p.esc).toNat) ≤ W.hi) (h2 : W.lo + p.len + 32 ≤ W.hi)
    (k1 : Kept W m0 mb) (hr : 0 < r ∧ r ≤ p.len)
    (gd : top < p.len + (33 + (c.esc p.esc).toNat) → ∀ u : St, Kept W mb u.m → bad W u.m = 1 → u.cx = A.lit + p.lit → u.dx = A.tok + k → W.keep u.g u.f0 u.f1 → Run (ent f d) W Q (ent f d .done) u)
    (g : p.len + (33 + (c.esc p.esc).toNat) ≤ top → ∀ u, Mid W A N k { p with esc := p.esc + 1 } r (33 + (c.esc p.esc).toNat) (33 + (c.esc p.esc).toNat) (32 ≤ r) mb u → Run (ent f d) W Q (ent f d .next) u)
    (s : St) (R : Regs W A N k p s) (h14 : s.r14 = p.len - r)
    (hP : Agb (32 ≤ r) mb s.m (spec mb (W.lo + p.len) r) (W.lo + p.len) W.hi (W.lo + p.len + 32)) : Run (ent f d) W Q (ent f d .longok) s := by
  obtain ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ := R
  have etop := E.top; have room := E.room; have st := E.st
  have ge := E.esc (A.esc + p.esc) 1 (by omega) (by omega)
  have be := E.bnd ge (by decide)
  have b1 := (c.esc p.esc).isLt
  obtain ⟨s2, s3, s4, s5⟩ := (S.keep _ _ _).1 kp; have lm := S.lim
  have kb := hP.1.kept (W := W) (by omega) (Nat.le_refl _)
  uc
  x1
  xr (by rw [rt]; exact ge)
  rw [show s.rt = _ from rt, E.le (k1.trans kb) ge, le_one, H.esc]
  generalize (c.esc p.esc).toNat = b at *
  xs
  xj h
  · uc
    x1
    rw [s2]
    x1
    refine .jmp (gd (by omega) _ (kb.trans fun a _ y => ?_) le_put cx dx kp)
    simp only [put]; rw [ite_eq_right (by omega)]
  · have ht : p.len + (33 + b) ≤ top := by omega
    have ft := fit ht
    have last : ∀ u : St, u.r14 = p.len - r → Mid W A N k { p with esc := p.esc + 1 } r (33 + b) (32 + 32 * (b / 32)) (32 ≤ r) mb u → Run (ent f d) W Q (ent f d .longlast) u := by
      intro u u14 M
      obtain ⟨⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩, r12, hP⟩ := M
      dsimp only at *
      uc
      x1; x1
      copy32
      exact .jmp (g ht _ ⟨⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩, r12, hP.to (by dsimp only; omega)⟩)
    xs; xj h'
    · exact last _ h14 ⟨⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, by dsimp only; omega, kp⟩, by dsimp only; omega, hP.to (by dsimp only; omega)⟩
    · refine .jmp (ent_longloop (p := { p with esc := p.esc + 1 }) (n := 33 + b) (Z := 32 + 32 * (b / 32)) E (by dsimp only; omega) hr last (b / 32) 32 _ (by dsimp only; omega) (by omega) h14
        ⟨⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, by dsimp only; omega, kp⟩, by dsimp only; omega, hP⟩ (by omega) (by omega) ?_ ?_) <;> dsimp only <;> omega

/-! ### Entries -/
/-- An entry of the phrase book, after the literals. It copies 64 bytes. -/
theorem ent_book {k t : Nat} {p : Pos} {m : Nat → Byte} (E : Env W A N F) (H : A.Has m0 c) (lib : Ent.Lib W m0 b bk dir) (S : Slots W top lim bk dir) (t199 : t ≤ 199) (t136 : ¬ t < 136) {v : St}
    (K1 : Kept W m0 v.m) (lb : p.bit + Ent.numBits t ≤ F.bit) (D : p.len + (litLen c t p).1 + 64 ≤ W.hi - W.lo) (L1 : Litd W c p (litLen c t p).1 m v.m) (B1 : bad W v.m = bad W m)
    (g : ∀ u : St, Regs W A N k (Ent.adv b c t p) u → Kept W m0 u.m → Ent.Opd W b c t p m u.m → (Ent.adv b c t p).len ≤ W.hi - W.lo → Run (ent f d) W Q (ent f d .next2) u)
    (zf cf lf : Option Bool) (R1 : Regs W A N k (litd c t p) { v with zf := zf, cf := cf, lf := lf }) (r12 : v.r12 = t) : Run (ent f d) W Q (ent f d .book) { v with zf := zf, cf := cf, lf := lf } := by
  have etop := E.top; have room := E.room; have st := E.st; have ap := E.apart
  obtain ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ := R1
  have nl := Ent.num_lt (c := c) (p := p) t199
  obtain ⟨a1, a2⟩ := lib.len _ nl
  have ad : Ent.adv b c t p = { litd c t p with bit := p.bit + Ent.numBits t, last := p.last, len := p.len + (litLen c t p).1 + (b (Ent.num c t p)).length } := by
    rw [Ent.adv, ite_eq_right t136]
  have nb : Ent.numBits t ≤ 15 := by unfold Ent.numBits; omega
  have rr : W.ro (A.raw + p.bit / 8) 8 := E.raw _ _ (by omega) (by omega)
  have rp := lib.ptr _ nl; have re := fun a w => lib.ro _ a w nl
  have b1 := E.bnd rr (by decide); have b2 := E.bnd rp (by decide); have b3 := E.sep _ _ (re _ 64 (Nat.le_refl _) (Nat.le_refl _)) (by decide)
  have hn : Ent.num c t p = 2 ^ Ent.numBits t - 1 + le m0 (A.raw + p.bit / 8) 8 / 2 ^ (p.bit % 8) % 2 ^ Ent.numBits t := by
    rw [Ent.num, H.raw, bits_le _ _ _ _ (by omega)]
  have p1 := Nat.pow_pos (n := Ent.numBits t) (show 0 < 2 by decide)
  have p2 : 2 ^ Ent.numBits t ≤ 32768 := show 2 ^ Ent.numBits t ≤ 2 ^ 15 from Nat.pow_le_pow_right (by decide) nb
  obtain ⟨s2, s3, s4, s5⟩ := (S.keep _ _ _).1 kp
  have byt := fun j => lib.byte _ j nl
  have e11 : v.r11 = p.bit := r11
  have e10 : v.r10 = p.len + (litLen c t p).1 := r10
  have eax : v.ax = W.lo := ax
  have edi : v.di = A.raw := di
  have en : v.r12 / 2 ^ 2 - 34 = Ent.numBits t := by rw [r12]; rfl
  have new := Ent.Opd.entry (b := b) (m2 := put (put v.m (W.lo + (p.len + (litLen c t p).1)) 32 fun j => m0 (bk + le m0 (dir + 4 * Ent.num c t p) 4 % 16777216 + j))
      (W.lo + (p.len + (litLen c t p).1) + 32) 32 fun j => m0 (bk + le m0 (dir + 4 * Ent.num c t p) 4 % 16777216 + (32 + j))) t136 L1 B1
    (le_congr fun j hj => by simp only [put]; rw [ite_eq_right (by omega), ite_eq_right (by omega)])
    (fun i hi => by simp only [put]; rw [ite_eq_right (by omega), ite_eq_right (by omega)])
    (fun j hj => by
      rw [← byt j hj]; simp only [put]
      by_cases h : j < 32
      · rw [ite_eq_right (by omega), ite_eq_left (by omega)]; congr 2; omega
      · rw [ite_eq_left (by omega)]; congr 2; omega)
  uc
  iterate 4 x1
  xr (by rw [edi, e11]; exact rr)
  rw [show v.di + v.r11 / 2 ^ 3 = A.raw + p.bit / 8 by rw [edi, e11], E.le K1 rr, en, e11]
  generalize hw : le m0 (A.raw + p.bit / 8) 8 = w at *
  have l64 := Nat.mod_lt (w / 2 ^ (p.bit % 8)) p1
  generalize hnb : Ent.numBits t = n at *
  iterate 7 x1
  rw [show p.bit % 8 % 64 = p.bit % 8 by omega, show n % 256 = n by omega, show n % 64 = n by omega, Nat.one_mul]
  generalize w / 2 ^ (p.bit % 8) % 2 ^ n = z at *
  generalize 2 ^ n = y at *
  generalize he : Ent.num c t p = e at *
  x1; x1; x1
  rw [s4]
  xr (by rw [show dir + (y - 1 + z) * 4 = dir + 4 * e by omega]; exact rp)
  rw [show dir + (y - 1 + z) * 4 = dir + 4 * e by omega, E.le K1 rp]
  have q32 := le_lt m0 (dir + 4 * e) 4
  generalize le m0 (dir + 4 * e) 4 = q at *
  x1
  rw [s3]
  iterate 3 x1
  xr (re _ _ (by omega) (by omega))
  x1
  xr (re _ _ (by omega) (by omega))
  iterate 3 x1
  have em : (put (put v.m (v.ax + v.r10) 32 fun j => v.m (bk + q % 16777216 + j)) (v.ax + v.r10 + 32) 32 fun j =>
      put v.m (v.ax + v.r10) 32 (fun j => v.m (bk + q % 16777216 + j)) (bk + q % 16777216 + 32 + j)) =
      put (put v.m (W.lo + (p.len + (litLen c t p).1)) 32 fun j => m0 (bk + q % 16777216 + j)) (W.lo + (p.len + (litLen c t p).1) + 32) 32 fun j => m0 (bk + q % 16777216 + (32 + j)) := by
    rw [eax, e10]
    funext i; simp only [put]
    split
    · rw [ite_eq_right (by omega), Nat.add_assoc]
      exact K1 _ (by omega) (by omega)
    · split
      · exact K1 _ (by omega) (by omega)
      · rfl
  rw [em]
  refine .jmp (g _ (by rw [ad]; exact ⟨ax, cx, dx, bx, si, di, r8, r9, by dsimp only; omega, rfl, rt, kp⟩) (K1.trans fun a x y => ?_) new (by rw [ad]; dsimp only; omega))
  simp only [put]; rw [ite_eq_right (by omega), ite_eq_right (by omega)]

/-! ### One operation -/
/-- What the loop knows after `k` operations. -/
structure Upto (W : World) (A : Adrs) (N : Nat) (m0 : Nat → Byte) (b : Ent.Book) (c : Chunk) (p0 : Pos) (k : Nat) (s : St) : Prop where
  R : Regs W A N k (Ent.go b c 0 k p0) s
  K : Kept W m0 s.m
  o : Ent.Opds W b c k p0 m0 s.m
  room : (Ent.go b c 0 k p0).len ≤ W.hi - W.lo
/-- What holds at the end, and what a loop returns: how many operations it ran. -/
abbrev Ended (W : World) (b : Ent.Book) (c : Chunk) (N top : Nat) (p0 : Pos) (m0 : Nat → Byte) (t : St) : Prop := Ent.Final W b c N top t.f2 p0 m0 t.m

theorem ent_done {k : Nat} (st : W.thi = W.tlo + 32) (big : W.thi < 281474976710656) (hA : W.args 1 = A.lit ∧ W.args 2 = A.tok) (S : Slots W top lim bk dir) (hk : A.tok + k < W64)
    (s : St) (dx : s.dx = A.tok + k) (cx : A.lit ≤ s.cx) (cb : s.cx < W64) (kp : W.keep s.g s.f0 s.f1)
    (g : Ent.Final W b c N top k p0 m0 (put (put (put s.m W.tlo 8 (byteOf s.r10)) (W.tlo + 8) 8 (byteOf (s.cx - A.lit))) (W.tlo + 16) 8 (byteOf s.r9))) :
    Run (ent f d) W (Ended W b c N top p0 m0) (ent f d .done) s := by
  obtain ⟨s2, _⟩ := (S.keep _ _ _).1 kp
  uc
  iterate 2 x1
  rw [s2]
  iterate 2 x1
  rw [hA.1]
  iterate 4 x1
  rw [hA.2]
  xs
  refine .ret ?_
  dsimp only [Ended]
  rw [show s.dx - A.tok = k by omega]; exact g

/-- It stops between two operations. -/
theorem ent_stop {k : Nat} (G : Ent.Given W A N top m0 b c p0 bk dir) (S : Slots W top lim bk dir) (hA : W.args 1 = A.lit ∧ W.args 2 = A.tok) (hk : k ≤ N)
    (s : St) (K : Kept W m0 s.m) (o : Ent.Opds W b c k p0 m0 s.m) (room : (Ent.go b c 0 k p0).len ≤ W.hi - W.lo) (r10 : s.r10 = (Ent.go b c 0 k p0).len) (cx : s.cx = A.lit + (Ent.go b c 0 k p0).lit)
    (dx : s.dx = A.tok + k) (r9 : s.r9 = (Ent.go b c 0 k p0).last) (kp : W.keep s.g s.f0 s.f1) : Run (ent f d) W (Ended W b c N top p0 m0) (ent f d .done) s := by
  have E := G.env
  have top := E.top; have r : W.lo + (W.hi - W.lo - 64) + 64 ≤ W.hi := E.room; have la := G.lasts hk; have l := (Ent.upto_le b c p0 hk).lit
  have bt := E.bnd (E.tok (A.tok + N) 8 (by omega) (by omega)) (by decide)
  have bl := E.bnd (E.lit (A.lit + (Ent.go b c 0 N p0).lit) 64 (by omega) (Nat.le_refl _)) (by decide)
  refine ent_done E.st top.2 hA S (by omega) s dx (by omega) (by omega) kp ?_
  exact o.fin rfl hk E.st E.apart (by omega) ⟨by omega, by omega, la.1⟩ K (by rw [r10, r9, show s.cx - A.lit = (Ent.go b c 0 k p0).lit by omega])

theorem ent_op {k : Nat} (G : Ent.Given W A N top m0 b c p0 bk dir) (T : Tabs W m0) (S : Slots W top lim bk dir) (hA : W.args 1 = A.lit ∧ W.args 2 = A.tok) (hf : c.flat = f) (hd : c.delta = d) (hk : k < N)
    (g : ∀ v, Upto W A N m0 b c p0 (k + 1) v → Run (ent f d) W (Ended W b c N top p0 m0) (ent f d (if k + 1 < N then .loop else .done)) v)
    (s : St) (U : Upto W A N m0 b c p0 k s) : Run (ent f d) W (Ended W b c N top p0 m0) (ent f d .loop) s := by
  have E := G.env; have nx := G.next hk; have gd := G.good k hk; have ps := G.pos k; have la := G.lasts (Nat.le_of_lt hk); have cu := G.cur hk
  have ld := Ent.litd_le b c (c.tok k).toNat (Ent.go b c 0 k p0)
  have stop := ent_stop (f := f) (d := d) G S hA (Nat.le_of_lt hk)
  have past := fun (m : Nat → Byte) (h : Kept W m0 m) e x => Ent.Final.past (b := b) (c := c) (p := p0) (top := top) h (Nat.le_of_lt hk) hk e (by rw [Ent.go_snoc]; exact x)
  have g' : ∀ v : St, Regs W A N (k + 1) (Ent.adv b c (c.tok k).toNat (Ent.go b c 0 k p0)) v → Kept W m0 v.m → Ent.Opd W b c (c.tok k).toNat (Ent.go b c 0 k p0) s.m v.m →
      (Ent.adv b c (c.tok k).toNat (Ent.go b c 0 k p0)).len ≤ W.hi - W.lo → Run (ent f d) W (Ended W b c N top p0 m0) (ent f d (if k + 1 < N then .loop else .done)) v :=
    fun v R K o r => g v ⟨by rw [Ent.go_snoc]; exact R, K, U.o.snoc o, by rw [Ent.go_snoc]; exact r⟩
  obtain ⟨R, K, O, rm⟩ := U
  generalize hp : Ent.go b c 0 k p0 = p at *
  generalize ht : (c.tok k).toNat = t at *
  have tb := G.top; have fits := fun x => G.fits (x := x)
  have etop := E.top; have room : W.lo + (W.hi - W.lo - 64) + 64 ≤ W.hi := E.room; have st := E.st
  have t199 := gd.tok; rw [ht] at t199
  have lF := nx.len; have l1 := nx.lit; have l5 := nx.esc
  have d1 : p.len + (litLen c t p).1 ≤ (Ent.adv b c t p).len := ld.len
  have d2 : p.lit + (litLen c t p).1 ≤ (Ent.adv b c t p).lit := ld.lit
  have d3 : (litLen c t p).2 ≤ (Ent.adv b c t p).esc := ld.esc
  obtain ⟨s2, s3, s4, s5⟩ := (S.keep _ _ _).1 R.kp; have lm := S.lim
  rw [ent_loop]
  x1
  have ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ := R
  xj h
  · exact stop _ K O rm r10 cx dx r9 kp
  have h0 : p.len + 96 ≤ top := by omega
  have pF : p.len ≤ (Ent.go b c 0 N p0).len := by omega
  have r1 := fits (p.len + 64) (by omega) (by omega)
  have bk' := E.bnd (E.tok (A.tok + N) 8 (by omega) (by omega)) (by decide)
  have bl := E.bnd (E.lit (A.lit + (Ent.go b c 0 N p0).lit) 64 (by omega) (Nat.le_refl _)) (by decide)
  -- On to the next operation, from after the output of this one.
  have next2 : ∀ u : St, Regs W A N k (Ent.adv b c t p) u → Kept W m0 u.m → Ent.Opd W b c t p s.m u.m → (Ent.adv b c t p).len ≤ W.hi - W.lo → Run (ent f d) W (Ended W b c N top p0 m0) (ent f d .next2) u := by
    intro u R' K' o r
    have ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ := R'
    uc
    xs; xj h
    · rw [ite_eq_left (show k + 1 < N by omega)] at g'
      exact g' _ ⟨ax, cx, by dsimp only; omega, bx, si, di, r8, r9, r10, r11, rt, kp⟩ K' o r
    · rw [ite_eq_right (show ¬ k + 1 < N by omega)] at g'
      exact .jmp (g' _ ⟨ax, cx, by dsimp only; omega, bx, si, di, r8, r9, r10, r11, rt, kp⟩ K' o r)
  have D1 : (litLen c t p).1 ≤ 32 ∨ p.len + (litLen c t p).1 + 64 ≤ top → p.len + (litLen c t p).1 + 64 ≤ W.hi - W.lo := fun x => fits _ (by omega) (by omega)
  -- After the literals.
  have back : ∀ u : St, (litLen c t p).1 ≤ 32 ∨ p.len + (litLen c t p).1 + 64 ≤ top → Regs W A N k { litd c t p with lit := p.lit, len := p.len } u → u.r12 = t → u.r13 = (litLen c t p).1 →
      Ag s.m u.m (lit W c p s.m) (W.lo + p.len) W.hi (W.lo + p.len + (litLen c t p).1) → Run (ent f d) W (Ended W b c N top p0 m0) (ent f d .litback) u := by
    intro u hl R' r12 r13 hP
    have D := D1 hl
    rw [ent_litback]
    refine add_ok E (by show _ ≤ (Ent.go b c 0 N p0).lit; omega) (by show _ ≤ W.hi - W.lo - 64; omega) R' r13 fun v R1 e12 e1 => ?_
    have r12 := e12.trans r12
    rw [← e1] at hP
    have K1 := K.trans (hP.kept (W := W) (by omega) (Nat.le_refl _))
    have L1 := hP.litd (Nat.le_refl _)
    have B1 := E.bad hP (by omega) (Nat.le_refl _)
    have ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ := R1
    x1; xj h
    · -- An entry.
      have t136 : ¬ t < 136 := by omega
      have ad : Ent.adv b c t p = { litd c t p with bit := p.bit + Ent.numBits t, last := p.last, len := p.len + (litLen c t p).1 + (b (Ent.num c t p)).length } := by
        rw [Ent.adv, ite_eq_right t136]
      have lb := nx.bit; rw [ad] at lb
      exact ent_book E G.has (G.lib k hk (by rw [ht]; exact t136)) S t199 t136 K1 lb (by omega) L1 B1 next2 _ _ _ ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ r12
    · -- A match.
      have t136 : t < 136 := by omega
      have C := cu t136
      have ad := Ent.adv_plain (b := b) (c := c) (p := p) t136
      have oD : (offd c t p).len = p.len + (litLen c t p).1 := rfl
      have oE : (offd c t p).esc = (litLen c t p).2 := rfl
      have le' : Le (offd c t p) (Ent.cap W (Ent.go b c 0 N p0)) := by
        have nx' := nx; have ld' := ld
        rw [ad] at nx' ld'
        exact Ent.Le.cap ⟨Nat.le_trans ld'.ll nx'.ll, nx'.sym, Nat.le_trans ld'.esc nx'.esc, nx'.bit, Nat.le_trans ld'.lit nx'.lit, Nat.le_trans ld'.len nx'.len⟩ (by omega)
      refine off_ok E G.has T.toOffTab C le' ht r12 ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ K1 fun v2 R2 v12 v13 e2 => ?_
      have e2 : v2.m = v.m := e2
      rw [← e2] at K1 L1 B1
      refine first32_ok ent_match E T C ht le'.len hf (fun x => ps.2 (hf.trans x)) la v2 R2 v12 v13 K1 fun v3 R3 w12 w13 w14 hP3 => ?_
      have hr0 := back_pos C ht la (matchLen c t p).1
      have hr1 : Simd.back c (offset c t p) (matchLen c t p).1 (offd c t p).len ≤ (offd c t p).len := Nat.min_le_right ..
      have w13 := w13 rfl
      have Mk := fun (mb m2 : Nat → Byte) (h : Prop) => Agb.matd (h := h) (m1 := v2.m) (mb := mb) (m2 := m2) (n := (matchLen c t p).1) E (D := (offd c t p).len) (r := Simd.back c (offset c t p) (matchLen c t p).1 (offd c t p).len)
      have al : (Ent.adv b c t p).len = (offd c t p).len + (matchLen c t p).1 := by rw [ad]; rfl
      have a6 : (Ent.adv b c t p) = { offd c t p with esc := (matchLen c t p).2, len := (offd c t p).len + (matchLen c t p).1 } := by rw [ad]; rfl
      have aesc : (Ent.adv b c t p).esc = (matchLen c t p).2 := by rw [ad]; rfl
      have eopd := fun (m2 : Nat → Byte) (M : Matd W (W.lo + (offd c t p).len) (matchLen c t p).1 (Simd.back c (offset c t p) (matchLen c t p).1 (offd c t p).len) v2.m m2) =>
        Ent.Opd.plain (b := b) t136 ((show Matd W (W.lo + p.len + (litLen c t p).1) _ _ v2.m m2 by rw [Nat.add_assoc]; exact M).opd rfl rfl rfl L1 B1)
      generalize hrr : Simd.back c (offset c t p) (matchLen c t p).1 (offd c t p).len = r at *
      have next : ∀ (mb : Nat → Byte) (h : Prop) (q : Pos) (u : St), Mid W A N k q r (matchLen c t p).1 (matchLen c t p).1 h mb u → q.len = (offd c t p).len → { q with len := q.len + (matchLen c t p).1 } = Ent.adv b c t p →
          Kept W v2.m mb → (Bad (matchLen c t p).1 r → bad W mb = 1) → (¬ Bad (matchLen c t p).1 r → mb = v2.m ∧ h) → (offd c t p).len + (matchLen c t p).1 ≤ W.hi - W.lo →
          Run (ent f d) W (Ended W b c N top p0 m0) (ent f d .next) u := by
        intro mb h q u M hq ha kb hb1 hb2 hD
        obtain ⟨⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩, u12, hP4⟩ := M
        rw [hq] at hP4
        have M := Mk mb u.m h hP4 (by omega) kb hb1 hb2
        uc
        x1
        refine .jmp (next2 _ (ha ▸ ⟨ax, cx, dx, bx, si, di, r8, r9, by dsimp only; omega, r11, rt, kp⟩) (K1.trans M.kept) (eopd _ M) (by rw [al]; exact hD))
      have ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ := R3
      unfold entAfter
      x1; xj h'
      · have e1 : matchLen c t p = (33 + (c.esc (offd c t p).esc).toNat, (offd c t p).esc + 1) := by rw [matchLen, length, ite_eq_right (by omega)]
        have al : (Ent.adv b c t p).len = (offd c t p).len + (33 + (c.esc (offd c t p).esc).toNat) := by rw [al, e1]
        have aesc : (Ent.adv b c t p).esc = (offd c t p).esc + 1 := by rw [aesc, e1]
        have a6 : (Ent.adv b c t p) = { offd c t p with esc := (offd c t p).esc + 1, len := (offd c t p).len + (33 + (c.esc (offd c t p).esc).toNat) } := by rw [a6, e1]
        rw [e1] at next
        dsimp only at next
        have ov : ∀ (mb : Nat → Byte) (u : St), Regs W A N k (offd c t p) u → u.r14 = (offd c t p).len - r → Kept W v2.m mb → (Bad (33 + (c.esc (offd c t p).esc).toNat) r → bad W mb = 1) →
            (¬ Bad (33 + (c.esc (offd c t p).esc).toNat) r → mb = v2.m ∧ 32 ≤ r) →
            Agb (32 ≤ r) mb u.m (spec mb (W.lo + (offd c t p).len) r) (W.lo + (offd c t p).len) W.hi (W.lo + (offd c t p).len + 32) → Run (ent f d) W (Ended W b c N top p0 m0) (ent f d .longok) u := by
          intro mb u Ru u14 kb hb1 hb2 hP4
          have ft : (offd c t p).len + (33 + (c.esc (offd c t p).esc).toNat) ≤ top → (offd c t p).len + (33 + (c.esc (offd c t p).esc).toNat) ≤ W.hi - W.lo := fun x => fits _ x (by omega)
          refine ent_longok E G.has S tb (by show _ < (Ent.go b c 0 N p0).esc; omega) (fun x => by have := ft x; omega) (by omega) (K1.trans kb) ⟨hr0, hr1⟩ (fun x w kw bw cw dw pw => ?_) (fun x w M => ?_) u Ru u14 hP4
          · have lw : (offd c t p).lit ≤ (Ent.go b c 0 N p0).lit := le'.lit
            refine ent_done st etop.2 hA S (by omega) w dw (by omega) (by omega) pw (past _ ?_ ?_ (by rw [al]; exact x))
            · refine (K1.trans (kb.trans kw)).trans fun a _ y => ?_
              simp only [put]; rw [ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_right (by omega)]
            · refine (le_congr fun j hj => ?_).trans bw
              simp only [put]; rw [ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_right (by omega)]
          · exact next mb _ _ w M rfl a6.symm kb hb1 hb2 (ft x)
        have hP32 := hP3.to (q' := W.lo + (offd c t p).len + 32) (by omega)
        uc
        x1; xj h2
        · exact ov v2.m _ ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ w14 (fun _ _ _ => rfl) (fun x => by simp only [Bad] at x; omega) (fun _ => ⟨rfl, by omega⟩) ⟨hP3.to (by omega), fun _ => hP32⟩
        · have s2 := ((S.keep _ _ _).1 kp).1
          x1
          rw [s2]
          x1
          have ⟨q1, q2, q3⟩ := Agb.refuse E hP32 (h := 32 ≤ r) (by omega)
          exact .jmp (ov (put v2.m (W.tlo + 24) 8 (byteOf 1)) _ ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ w14 q1 (fun _ => q2) (fun x => absurd (.inl ⟨by omega, by omega⟩) x) (q3 _))
      · have e1 : matchLen c t p = (t / 4, (litLen c t p).2) := by rw [matchLen, length, ite_eq_left (by omega)]
        have a6 : (Ent.adv b c t p) = { offd c t p with esc := (litLen c t p).2, len := (offd c t p).len + t / 4 } := by rw [a6, e1]
        have al : (Ent.adv b c t p).len = (offd c t p).len + t / 4 := by rw [al, e1]
        rw [e1] at next
        dsimp only at next
        refine .jmp (next v2.m True (offd c t p) _ ⟨⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩, w12, ⟨hP3.to (by omega), fun _ => hP3.to (by omega)⟩⟩ rfl a6.symm (fun _ _ _ => rfl)
          (fun x => by simp only [Bad] at x; omega) (fun _ => ⟨rfl, trivial⟩) (by omega))
  refine x0_ok E G.has T hk (by show _ ≤ (Ent.go b c 0 N p0).lit; omega) (by show _ ≤ W.hi - W.lo - 64; omega) ht ⟨⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩, K, la, fun _ z => by omega⟩ hf hd (fun x => ps.2 (hf.trans x))
    (fun x y => by subst x; subst y; exact ent_delta) fun u R' r12 em hx => ?_
  have le0 := Ent.Le.cap (W := W) ((Ent.adv_le b c t p).trans nx) r1
  dsimp only at em
  refine first_ok (c' := finI f true) E G.has le0 ht r12 R' hx (em ▸ K) fun u' R1 h12 h13 hP1 => ?_
  rw [em] at hP1
  have ⟨ax', cx', dx', bx', si', di', r8', r9', r10', r11', rt', kp'⟩ := R1
  simp only [finI, ite_true]
  x1; xj h2
  · have q : llc c t p = 33 := by omega
    have lg : litLen c t p = (33 + (c.esc p.esc).toNat, p.esc + 1) := by rw [litLen_eq, length, ite_eq_right (by omega)]
    rw [lg] at back d1 d2 d3 D1
    dsimp only at back d1 d2 d3 D1
    refine ent_litlong (top := top) (lim := lim) (bk := bk) (dir := dir) (p := p) (m := s.m) E G.has S tb K (by show _ ≤ (Ent.go b c 0 N p0).lit; omega) (by omega) (by show _ < (Ent.go b c 0 N p0).esc; omega) (fun x => ?_) (fun w Pw w10 wc wd w9 kw => ?_)
      (fun x w L => ?_) _ ⟨ax', cx', dx', bx', si', di', r8', r9', r10', r11', rt', kp'⟩ h12 hP1
    · have := fits (p.len + (c.esc p.esc).toNat + 64) (by omega) (by omega); omega
    · exact stop w (K.trans (Pw.kept (by omega) (Nat.le_refl _))) (O.same (E.bad Pw (by omega) (Nat.le_refl _)) fun i hi => Pw.same _ (by rw [hp] at hi; omega)) rm w10 wc wd w9 kw
    · exact back w (.inr (by omega)) (by simp only [litd, lg]; exact L.R) L.r12 L.r13 (L.P.to (by omega))
  · have l33 : llc c t p ≤ 33 := by
      unfold llc; split
      · next q => exact (gd.ll (by rw [ht]; exact q)).2
      · omega
    have sh : litLen c t p = (llc c t p, p.esc) := by rw [litLen_eq, length, ite_eq_left (by omega)]
    rw [sh] at back
    dsimp only at back
    exact .jmp (back _ (.inl (by omega)) (by simp only [litd, sh]; exact ⟨ax', cx', dx', bx', si', di', r8', r9', r10', r11', rt', kp'⟩) h12 h13 (hP1.to (by omega)))
end Minlz.Simd.AMD64
