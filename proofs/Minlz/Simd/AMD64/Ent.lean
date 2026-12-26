import Minlz.Simd.AMD64.EntDelta
/-! The AVX2 loops for SIMD blocks with a phrase book, or with a content in a buffer of its own: one operation. -/
namespace Minlz.Simd.AMD64
open Minlz.Asm
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {N top lim bk dir cl ct B : Nat} {m0 : Nat → Byte} {Q : St → Prop} {rel f d : Bool} {b : Ent.Book} {c : Chunk} {p0 : Pos} {F : Pos} {k t : Nat} {p : Pos}

/-! ### Entries -/
/-- An entry of the phrase book, after the literals. It copies 64 bytes. -/
theorem ent_book {m : Nat → Byte} (E : Env W A N F) (H : A.Has m0 c) (C : Cont W rel cl ct B) (lib : Ent.Lib W m0 b bk dir) (S : Slots W rel top lim bk dir cl ct B) (t199 : t ≤ 199) (t136 : ¬ t < 136) {v : St}
    (K1 : Still W m0 v.m) (lb : p.bit + Ent.numBits t ≤ F.bit) (cD : cl ≤ p.len) (D : p.len + (litLen c t p).1 + 64 ≤ W.hi - W.lo + cl)
    (L1 : Litd (W.virt cl) c p (litLen c t p).1 (vw W cl ct m) (vw W cl ct v.m)) (B1 : bad W v.m = bad W m)
    (g : ∀ u : St, Regs (W.at B) A N k (Ent.adv b c t p) u → Still W m0 u.m → Ent.Opd (W.virt cl) b c t p (vw W cl ct m) (vw W cl ct u.m) → (Ent.adv b c t p).len ≤ W.hi - W.lo + cl →
      Run (ent rel f d) W Q (ent rel f d .next2) u)
    (zf cf lf : Option Bool) (R1 : Regs (W.at B) A N k (litd c t p) { v with zf := zf, cf := cf, lf := lf }) (r12 : v.r12 = t) : Run (ent rel f d) W Q (ent rel f d .book) { v with zf := zf, cf := cf, lf := lf } := by
  have etop := E.top; have room := E.room; have st := E.st; have ap := E.apart; have base := C.base; have Li := C.lies E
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
  obtain ⟨s2, s3, s4, s5, _⟩ := S.at kp
  have byt := fun j => lib.byte _ j nl
  have e11 : v.r11 = p.bit := r11
  have e10 : v.r10 = p.len + (litLen c t p).1 := r10
  have eax : v.ax = B := ax
  have edi : v.di = A.raw := di
  have en : v.r12 / 2 ^ 2 - 34 = Ent.numBits t := by rw [r12]; rfl
  have new := entry_ok E Li base lib t199 t136 K1 cD D L1 B1
  uc
  iterate 4 x1
  xr (by rw [edi, e11]; exact rr)
  rw [show v.di + v.r11 / 2 ^ 3 = A.raw + p.bit / 8 by rw [edi, e11], K1.le rr, en, e11]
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
  rw [show dir + (y - 1 + z) * 4 = dir + 4 * e by omega, K1.le rp]
  have q32 := le_lt m0 (dir + 4 * e) 4
  generalize le m0 (dir + 4 * e) 4 = q at *
  x1
  rw [s3]
  iterate 3 x1
  xr (re _ _ (by omega) (by omega))
  x1
  xr (re _ _ (by omega) (by omega))
  iterate 3 x1
  obtain ⟨n1, n2⟩ := new (put (put v.m (v.ax + v.r10) 32 fun j => v.m (bk + q % 16777216 + j)) (v.ax + v.r10 + 32) 32 fun j =>
      put v.m (v.ax + v.r10) 32 (fun j => v.m (bk + q % 16777216 + j)) (bk + q % 16777216 + 32 + j)) (by
    rw [eax, e10]
    funext i; simp only [put]
    split
    · rw [ite_eq_right (by omega), Nat.add_assoc (bk + q % 16777216)]
      exact K1 _ 64 _ (re _ _ (by omega) (by omega)) (by omega)
    · split
      · exact K1 _ 64 _ (re _ _ (by omega) (by omega)) (by omega)
      · rfl)
  exact .jmp (g _ (by rw [ad]; exact ⟨ax, cx, dx, bx, si, di, r8, r9, by dsimp only; omega, rfl, rt, kp⟩) n1 n2 (by rw [ad]; dsimp only; omega))

/-! ### One operation -/
/-- What the loop knows after `k` operations. -/
structure Upto (W : World) (A : Adrs) (N : Nat) (m0 : Nat → Byte) (cl ct B : Nat) (b : Ent.Book) (c : Chunk) (p0 : Pos) (k : Nat) (s : St) : Prop where
  R : Regs (W.at B) A N k (Ent.go b c 0 k p0) s
  K : Still W m0 s.m
  o : Ent.Opds (W.virt cl) b c k p0 (vw W cl ct m0) (vw W cl ct s.m)
  room : (Ent.go b c 0 k p0).len ≤ W.hi - W.lo + cl

/-- A long match: it is refused if it copies from less than 32 back, or if it ends after `top`. -/
theorem ent_long {m : Nat → Byte} (G : Ent.Given W A N top m0 b c p0 bk dir cl) (C : Cont W rel cl ct B) (S : Slots W rel top lim bk dir cl ct B) (hA : W.args 1 = A.lit ∧ W.args 2 = A.tok) (hk : k < N) (hp : Ent.go b c 0 k p0 = p)
    (ht : (c.tok k).toNat = t) (t33 : t / 4 = 33) (cD : cl ≤ (offd c t p).len) (hr : 0 < bk32 c t p ∧ bk32 c t p ≤ (offd c t p).len) (h2 : B + (offd c t p).len + 32 ≤ W.hi) (K : Still W m0 m)
    (nx : Le (Ent.adv b c t p) (Ent.go b c 0 N p0)) (al : Ent.adv b c t p = { offd c t p with esc := (offd c t p).esc + 1, len := (offd c t p).len + (33 + (c.esc (offd c t p).esc).toNat) })
    (g : ∀ u : St, Regs (W.at B) A N k (Ent.adv b c t p) u → Still W m0 u.m → Matd (W.virt cl) (0 + (offd c t p).len) (33 + (c.esc (offd c t p).esc).toNat) (bk32 c t p) (vw W cl ct m) (vw W cl ct u.m) → (Ent.adv b c t p).len ≤ W.hi - W.lo + cl →
      Run (ent rel f d) W (Ended W cl ct b c N top p0 m0) (ent rel f d .next2) u)
    (u : St) (q0 : Nat) (R : Regs (W.at B) A N k (offd c t p) u) (h13 : u.r13 = bk32 c t p) (h14 : At14 cl ct B (offd c t p).len (bk32 c t p) u.r14)
    (h0 : q0 = 32 ∨ ((offd c t p).len - bk32 c t p < cl ∧ cl - 1 - ((offd c t p).len - bk32 c t p) < 33))
    (hP : Ag m u.m (copv W cl ct B (offd c t p).len (bk32 c t p) m) (B + (offd c t p).len) W.hi (B + (offd c t p).len + q0)) :
    Run (ent rel f d) W (Ended W cl ct b c N top p0 m0) (ent rel f d .long) u := by
  have E := G.env; have Li := C.lies E; have base := C.base; have etop := E.top; have st := E.st; have ap := E.apart
  have room : W.lo + (W.hi - W.lo - 64) + 64 ≤ W.hi := E.room
  have fits := fun x => G.fits (x := x)
  have bt := E.bnd (E.tok (A.tok + N) 8 (by omega) (by omega)) (by decide)
  have bl := E.bnd (E.lit (A.lit + (Ent.go b c 0 N p0).lit) 64 (by omega) (Nat.le_refl _)) (by decide)
  have nl := nx.len; have ne := nx.esc; have ni := nx.lit
  have ll : (Ent.adv b c t p).len = (offd c t p).len + (33 + (c.esc (offd c t p).esc).toNat) := by rw [al]
  have le1 : (Ent.adv b c t p).esc = (offd c t p).esc + 1 := by rw [al]
  have li : (Ent.adv b c t p).lit = (offd c t p).lit := by rw [al]
  have ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ := R
  have go' : ∀ (mb : Nat → Byte) (w : St), Still W m0 mb → (¬ Bad (33 + (c.esc (offd c t p).esc).toNat) (bk32 c t p) → vw W cl ct mb = vw W cl ct m ∧ 32 ≤ bk32 c t p) → (Bad (33 + (c.esc (offd c t p).esc).toNat) (bk32 c t p) → bad W mb = 1) →
      Regs (W.at B) A N k (offd c t p) w → w.r13 = bk32 c t p → At14 cl ct B (offd c t p).len (bk32 c t p) w.r14 →
      Agb (32 ≤ bk32 c t p) mb w.m (copv W cl ct B (offd c t p).len (bk32 c t p) mb) (B + (offd c t p).len) W.hi (B + (offd c t p).len + q0) → Run (ent rel f d) W (Ended W cl ct b c N top p0 m0) (ent rel f d .longok) w := by
    intro mb w kb hv hb R w13 w14 hP
    have ft : (offd c t p).len + (33 + (c.esc (offd c t p).esc).toNat) ≤ top → (offd c t p).len + (33 + (c.esc (offd c t p).esc).toNat) ≤ W.hi - W.lo + cl := fun x => fits _ x (by omega)
    refine ent_longok (p := offd c t p) (mb := mb) E G.has S C G.top (by show _ < (Ent.go b c 0 N p0).esc; omega) (fun x => by have := ft x; omega) h2 kb hr cD (fun x w bw cw dw pw => ?_) (fun x w R M => ?_) w R w13 w14 h0 hP
    · refine ent_done st etop.2 hA S (by omega) w dw (by omega) (by omega) pw (Ent.Final.past vw_kept (Nat.le_of_lt hk) hk (vw_bad.trans (.trans (le_congr fun j hj => ?_) bw)) (by rw [Ent.go_snoc, hp, ht, ll]; exact x))
      simp only [put]; rw [ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_right (by omega)]
    · have := ft x
      exact g w (al ▸ R) (kb.ag E M.1 (by omega) (Nat.le_refl _)) (matdv M Li base cD (by omega) hv hb) (by omega)
  uc
  x1; xj h
  · have r32 : 32 ≤ bk32 c t p := by omega
    exact go' m _ K (fun _ => ⟨rfl, r32⟩) (fun x => by simp only [Bad] at x; omega) ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ h13 h14 ⟨hP.to (by omega), fun _ => hP⟩
  · obtain ⟨s2, _⟩ := S.at kp
    have no : ¬ 32 ≤ bk32 c t p := by omega
    x1
    rw [s2]
    x1
    refine .jmp (go' (put m (W.tlo + 24) 8 (byteOf 1)) _ (K.st E (by decide)) (fun x => absurd (.inl ⟨by omega, by omega⟩) x) (fun _ => le_put) ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ h13 h14
      ⟨⟨fun _ _ _ => by omega, fun i hi => ?_⟩, fun x => absurd x no⟩)
    simp only [put]; split
    · rfl
    · exact hP.same i (by omega)

/-- From the first 32 literals of an operation on. They are in `x0`. -/
theorem ent_tail (G : Ent.Given W A N top m0 b c p0 bk dir cl) (T : Tabs W m0) (C : Cont W rel cl ct B) (S : Slots W rel top lim bk dir cl ct B) (hA : W.args 1 = A.lit ∧ W.args 2 = A.tok) (hf : c.flat = f) (hk : k < N) (hp : Ent.go b c 0 k p0 = p)
    (ht : (c.tok k).toNat = t) (h0 : p.len + 96 ≤ top) (u : St) (K : Still W m0 u.m) (O : Ent.Opds (W.virt cl) b c k p0 (vw W cl ct m0) (vw W cl ct u.m)) (rm : p.len ≤ W.hi - W.lo + cl)
    (g : ∀ v : St, Regs (W.at B) A N (k + 1) (Ent.adv b c t p) v → Still W m0 v.m → Ent.Opd (W.virt cl) b c t p (vw W cl ct u.m) (vw W cl ct v.m) → (Ent.adv b c t p).len ≤ W.hi - W.lo + cl →
      Run (ent rel f d) W (Ended W cl ct b c N top p0 m0) (ent rel f d (if k + 1 < N then .loop else .done)) v)
    (R : Regs (W.at B) A N k p u) (r12 : u.r12 = t) (hx : ∀ j, j < 32 → u.x0 j = litv W cl ct B c p u.m (B + p.len + j)) :
    Run (ent rel f d) W (Ended W cl ct b c N top p0 m0) (litI f true) u := by
  have E := G.env; have nx := G.next hk; have gd := G.good k hk; have ps := G.pos k; have la := G.lasts (Nat.le_of_lt hk); have cu := G.cur hk; have cD := G.after k
  have ld := Ent.litd_le b c t p
  have stop := ent_stop (f := f) (d := d) G C S hA (Nat.le_of_lt hk)
  have lib := fun x => G.lib k hk x
  rw [hp] at nx gd ps la cu cD stop
  rw [ht] at nx cu lib
  have t199 := gd.tok; rw [ht] at t199
  have tb := G.top; have fits := fun x => G.fits (x := x)
  have base := C.base; have Li := C.lies E
  have etop := E.top; have room : W.lo + (W.hi - W.lo - 64) + 64 ≤ W.hi := E.room; have st := E.st
  have lF := nx.len; have l0 := nx.ll; have l1 := nx.lit; have l5 := nx.esc
  have d0 : p.ll + t / 2 % 2 ≤ (Ent.adv b c t p).ll := ld.ll
  have d1 : p.len + (litLen c t p).1 ≤ (Ent.adv b c t p).len := ld.len
  have d2 : p.lit + (litLen c t p).1 ≤ (Ent.adv b c t p).lit := ld.lit
  have d3 : (litLen c t p).2 ≤ (Ent.adv b c t p).esc := ld.esc
  have r1 := fits (p.len + 64) (by omega) (by omega)
  have bk' := E.bnd (E.tok (A.tok + N) 8 (by omega) (by omega)) (by decide)
  -- On to the next operation, from after the output of this one.
  have next2 : ∀ v : St, Regs (W.at B) A N k (Ent.adv b c t p) v → Still W m0 v.m → Ent.Opd (W.virt cl) b c t p (vw W cl ct u.m) (vw W cl ct v.m) → (Ent.adv b c t p).len ≤ W.hi - W.lo + cl →
      Run (ent rel f d) W (Ended W cl ct b c N top p0 m0) (ent rel f d .next2) v := by
    intro v R' K' o r
    have ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ := R'
    uc
    xs; xj h
    · rw [ite_eq_left (show k + 1 < N by omega)] at g
      exact g _ ⟨ax, cx, by dsimp only; omega, bx, si, di, r8, r9, r10, r11, rt, kp⟩ K' o r
    · rw [ite_eq_right (show ¬ k + 1 < N by omega)] at g
      exact .jmp (g _ ⟨ax, cx, by dsimp only; omega, bx, si, di, r8, r9, r10, r11, rt, kp⟩ K' o r)
  have D1 : (litLen c t p).1 ≤ 32 ∨ p.len + (litLen c t p).1 + 64 ≤ top → p.len + (litLen c t p).1 + 64 ≤ W.hi - W.lo + cl := fun x => fits _ (by omega) (by omega)
  -- After the literals.
  have back : ∀ v : St, (litLen c t p).1 ≤ 32 ∨ p.len + (litLen c t p).1 + 64 ≤ top → Regs (W.at B) A N k { litd c t p with lit := p.lit, len := p.len } v → v.r12 = t → v.r13 = (litLen c t p).1 →
      Ag u.m v.m (litv W cl ct B c p u.m) (B + p.len) W.hi (B + p.len + (litLen c t p).1) → Run (ent rel f d) W (Ended W cl ct b c N top p0 m0) (ent rel f d .litback) v := by
    intro v hl R' r12 r13 hP
    have D := D1 hl
    rw [ent_litback]
    refine add_ok E (by show _ ≤ (Ent.go b c 0 N p0).lit; omega) (by omega) R' r13 fun v R1 e12 e1 => ?_
    have r12 := e12.trans r12
    rw [← e1] at hP
    have K1 := K.ag E hP (by omega) (Nat.le_refl _)
    have L1 := litdv Li base cD (by omega) hP
    have B1 := E.bad hP (by omega) (Nat.le_refl _)
    have ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ := R1
    x1; xj h
    · -- An entry.
      have t136 : ¬ t < 136 := by omega
      have ad : Ent.adv b c t p = { litd c t p with bit := p.bit + Ent.numBits t, last := p.last, len := p.len + (litLen c t p).1 + (b (Ent.num c t p)).length } := by
        rw [Ent.adv, ite_eq_right t136]
      have lb := nx.bit; rw [ad] at lb
      exact ent_book E G.has C (lib t136) S t199 t136 K1 lb cD D L1 B1 next2 _ _ _ ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ r12
    · -- A match.
      have t136 : t < 136 := by omega
      have Cu := cu t136
      have ad := Ent.adv_plain (b := b) (c := c) (p := p) t136
      have oD : (offd c t p).len = p.len + (litLen c t p).1 := rfl
      have le' : Le (offd c t p) (Ent.go b c 0 N p0) := by
        have nx' := nx; have ld' := ld
        rw [ad] at nx' ld'
        exact ⟨Nat.le_trans ld'.ll nx'.ll, nx'.sym, Nat.le_trans ld'.esc nx'.esc, nx'.bit, Nat.le_trans ld'.lit nx'.lit, Nat.le_trans ld'.len nx'.len⟩
      refine off_ok (n := (Ent.go b c 0 N p0).len) E G.has T.toOffTab Cu le' ht r12 ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ K1 fun v2 R2 v12 v13 e2 => ?_
      have e2 : v2.m = v.m := e2
      rw [← e2] at K1 L1 B1
      have hr : 0 < bk32 c t p ∧ bk32 c t p ≤ (offd c t p).len := ⟨back_pos Cu ht la _, Nat.min_le_right ..⟩
      have eopd := fun (w : Nat → Byte) (M : Matd (W.virt cl) (0 + (offd c t p).len) (matchLen c t p).1 (bk32 c t p) (vw W cl ct v2.m) (vw W cl ct w)) =>
        Ent.Opd.plain (b := b) t136 ((show Matd (W.virt cl) (0 + p.len + (litLen c t p).1) _ _ (vw W cl ct v2.m) _ by rw [Nat.add_assoc]; exact M).opd rfl rfl rfl L1 (vw_bad.trans (B1.trans vw_bad.symm)))
      have a6 : (Ent.adv b c t p) = { offd c t p with esc := (matchLen c t p).2, len := (offd c t p).len + (matchLen c t p).1 } := by rw [ad]; rfl
      refine ent_first32 E C S T Cu ht (by show _ ≤ W.lo + (W.hi - W.lo - 64); omega) (by omega) (by omega) hf (fun x => ps.2 (hf.trans x)) la v2 R2 v12 v13 K1 ⟨fun t33 w Rw w12 Kw M => ?_, fun t33 w q0 Rw w13 w14 h0 hP => ?_⟩
      · have e1 : (matchLen c t p) = (t / 4, (litLen c t p).2) := by rw [matchLen, length, ite_eq_left (by omega)]
        have o := eopd _ M
        rw [e1] at a6
        have ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ := Rw
        uc
        x1
        exact .jmp (next2 _ (by rw [a6]; exact ⟨ax, cx, dx, bx, si, di, r8, r9, by dsimp only; omega, r11, rt, kp⟩) Kw o (by rw [a6]; dsimp only; omega))
      · have e1 : matchLen c t p = (33 + (c.esc (offd c t p).esc).toNat, (offd c t p).esc + 1) := by rw [matchLen, length, ite_eq_right (by omega)]
        rw [e1] at a6 eopd
        exact ent_long G C S hA hk hp ht t33 (by omega) hr (by omega) K1 nx a6 (fun w Rw Kw M r => next2 w Rw Kw (eopd _ M) r) w q0 Rw w13 w14 h0 hP
  refine first_ok (c' := finI f true) (G := litv W cl ct B c p u.m) E G.has (by omega) (by show _ ≤ (Ent.go b c 0 N p0).ll; omega) ht r12 R hx K fun v R1 h12 h13 hP1 => ?_
  have ⟨ax', cx', dx', bx', si', di', r8', r9', r10', r11', rt', kp'⟩ := R1
  simp only [finI, ite_true]
  x1; xj h2
  · have q : llc c t p = 33 := by omega
    have lg : litLen c t p = (33 + (c.esc p.esc).toNat, p.esc + 1) := by rw [litLen_eq, length, ite_eq_right (by omega)]
    rw [lg] at back d1 d2 d3 D1
    dsimp only at back d1 d2 d3 D1
    refine ent_litlong (p := p) (m := u.m) E G.has S tb K (fun j hj => litv_far hj) (by omega) (by show _ ≤ (Ent.go b c 0 N p0).lit; omega) (by omega) (by show _ < (Ent.go b c 0 N p0).esc; omega) (fun x => ?_)
      (fun x w Pw w10 wc wd w9 kw => ?_) (fun x w L => ?_) _ ⟨ax', cx', dx', bx', si', di', r8', r9', r10', r11', rt', kp'⟩ h12 hP1
    · have := fits (p.len + (c.esc p.esc).toNat + 64) (by omega) (by omega); omega
    · exact stop (.inr (by rw [Ent.go_snoc, hp, ht]; omega)) w (O.same (vw_bad.trans ((E.bad Pw (by omega) (Nat.le_refl _)).trans vw_bad.symm)) fun i hi => vw_same Li base cD Pw.same (.inl (by rw [hp] at hi; show 0 + i < _; omega))) rm w10 wc wd w9 kw
    · exact back w (.inr (by omega)) (by simp only [litd, lg]; exact L.R) L.r12 L.r13 (L.P.to (by omega))
  · have l33 : llc c t p ≤ 33 := by
      unfold llc; split
      · next q => exact (gd.ll (by rw [ht]; exact q)).2
      · omega
    have sh : litLen c t p = (llc c t p, p.esc) := by rw [litLen_eq, length, ite_eq_left (by omega)]
    rw [sh] at back
    dsimp only at back
    exact .jmp (back _ (.inl (by omega)) (by simp only [litd, sh]; exact ⟨ax', cx', dx', bx', si', di', r8', r9', r10', r11', rt', kp'⟩) h12 h13 (hP1.to (by omega)))

theorem ent_op (G : Ent.Given W A N top m0 b c p0 bk dir cl) (T : Tabs W m0) (C : Cont W rel cl ct B) (S : Slots W rel top lim bk dir cl ct B) (hA : W.args 1 = A.lit ∧ W.args 2 = A.tok) (hf : c.flat = f) (hd : c.delta = d) (hk : k < N)
    (g : ∀ v, Upto W A N m0 cl ct B b c p0 (k + 1) v → Run (ent rel f d) W (Ended W cl ct b c N top p0 m0) (ent rel f d (if k + 1 < N then .loop else .done)) v)
    (s : St) (U : Upto W A N m0 cl ct B b c p0 k s) : Run (ent rel f d) W (Ended W cl ct b c N top p0 m0) (ent rel f d .loop) s := by
  have E := G.env; have ps := G.pos k; have la := G.lasts (Nat.le_of_lt hk); have cD := G.after k; have l := Ent.upto_le b c p0 (Nat.le_of_lt hk)
  have l1 := l.lit; have l2 := l.len; have base := C.base
  have room : W.lo + (W.hi - W.lo - 64) + 64 ≤ W.hi := E.room
  have tb := G.top; have etop := E.top; have dl := (C.lies E).dst
  obtain ⟨R, K, O, rm⟩ := U
  obtain ⟨s2, s3, s4, s5, _⟩ := S.at R.kp; have lm := S.lim
  rw [ent_loop]
  x1
  have ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ := R
  xj h
  · exact ent_stop G C S hA (Nat.le_of_lt hk) (.inr (by have := (Ent.upto_le b c p0 (show k ≤ k + 1 by omega)).len; omega)) _ O rm r10 cx dx r9 kp
  · have h0 : (Ent.go b c 0 k p0).len + 96 ≤ top := by omega
    have := G.fits (x := (Ent.go b c 0 k p0).len + 64) (by omega) (by omega)
    refine ent_x0 (t := (c.tok k).toNat) (p := Ent.go b c 0 k p0) T E G.has C S hk (by show _ ≤ (Ent.go b c 0 N p0).lit; exact l1) (by show _ ≤ W.lo + (W.hi - W.lo - 64); omega) cD (by omega) rfl hf hd ps.1 (fun x => ps.2 (hf.trans x)) la _
      ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ K fun u R' h12 ev Ku hx => ?_
    exact ent_tail G T C S hA hf hk rfl rfl h0 u Ku (by rw [ev]; exact O) rm (fun v R K o r => g v ⟨by rw [Ent.go_snoc]; exact R, K, by rw [ev] at o; exact O.snoc o, by rw [Ent.go_snoc]; exact r⟩) R' h12 hx
end Minlz.Simd.AMD64
