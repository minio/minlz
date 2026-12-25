import Minlz.Simd.ARM64.Ent
/-! The NEON loops for SIMD blocks with a phrase book, whole. -/
namespace Minlz.Simd.ARM64
open Minlz.Asm
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {N top bk dir : Nat} {m0 : Nat → Byte} {Q : St → Prop} {f d : Bool} {b : Ent.Book} {c : Chunk} {p0 : Pos} {F : Pos} {o : O} {r : St} {κ : Lab → L} {c' : L}

/-! ### Between operations -/
/-- What the loop knows after `k` operations. -/
structure Upto (W : World) (A : Adrs) (m0 : Nat → Byte) (b : Ent.Book) (c : Chunk) (p0 : Pos) (k : Nat) (r s : St) : Prop where
  R : Regs W A r (Ent.go b c 0 k p0) s
  K : Kept W m0 s.m
  o : Ent.Opds W b c k p0 m0 s.m
  room : (Ent.go b c 0 k p0).len ≤ W.hi - W.lo
/-- What holds at the end, and what a loop returns: how many operations it ran. -/
abbrev Ended (W : World) (b : Ent.Book) (c : Chunk) (N top : Nat) (p0 : Pos) (m0 : Nat → Byte) (t : St) : Prop := Ent.Final W b c N top t.rt p0 m0 t.m
/-- What is read as the code of the offset: 0 if the offset is the last one, and for an entry. -/
def esye (c : Chunk) (t : Nat) (p : Pos) : Nat := if t % 2 = 1 ∨ 136 ≤ t then 0 else (c.sym p.sym).toNat
/-- The numbers with a byte for each operation. -/
@[reducible] def tokf (c : Chunk) (i : Nat) : Nat := (c.tok i).toNat
@[reducible] def llf (b : Ent.Book) (c : Chunk) (p0 : Pos) (i : Nat) : Nat := llc c (c.tok i).toNat (Ent.go b c 0 i p0)
@[reducible] def syf (b : Ent.Book) (c : Chunk) (p0 : Pos) (i : Nat) : Nat := esye c (c.tok i).toNat (Ent.go b c 0 i p0)
@[reducible] def Wine (b : Ent.Book) (c : Chunk) (N : Nat) (p0 : Pos) (o : O) (k : Nat) (s : St) : Prop :=
  Byts N o k (fun j => tokf c (k + j)) (fun j => llf b c p0 (k + j)) (fun j => syf b c p0 (k + j)) s
theorem Wine.next {o' : O} {k : Nat} {b' : St} (V : Wine b c N p0 o k r) (X : Aft o r b') (h : o = .t ∧ o' = .t ∨ o ≠ .t ∧ o' ≠ .t ∧ o'.num = o.num + 1) : Wine b c N p0 o' (k + 1) b' := by
  have Y := Byts.next V X.f0 X.f1 X.f4 h
  have e := fun j => show k + (j + 1) = k + 1 + j by omega
  exact ⟨fun j hj => by rw [← e j]; exact Y.tok j hj, fun j hj => by rw [← e j]; exact Y.ll j hj, fun j hj => by rw [← e j]; exact Y.sym j hj⟩
/-- How many of the operations that are left are not in `r8`. -/
def O.left : O → Nat | .e i => 8 - 2 * i.val | .o i => 7 - 2 * i.val | .t => 0

/-! ### Where the loops stop -/
theorem ent_exit {k : Nat} (E : Env W A N F) (I : Again W A N bk dir) (s : St) (ax : s.ax = W.lo) (r10 : W.lo ≤ s.r10 ∧ s.r10 < W64) (cx : A.lit ≤ s.cx ∧ s.cx < W64) (r15 : s.r15 = k)
    (g : Ent.Final W b c N top k p0 m0 (put (put (put s.m W.tlo 8 (byteOf (s.r10 - W.lo))) (W.tlo + 8) 8 (byteOf (s.cx - A.lit))) (W.tlo + 16) 8 (byteOf s.r11))) :
    Run (ent f d) W (Ended W b c N top p0 m0) (ent f d .exit) s := by
  have etop := E.top; have st := E.st
  rw [show ent f d .exit = ent false false .exit from rfl]
  uc
  x1; x1
  rw [I.st, ax]
  x1; x1
  rw [I.lit]
  xs
  refine .ret ?_
  dsimp only [Ended]
  rw [r15]; exact g
/-- It stops between two operations. -/
theorem ent_between {k : Nat} (G : Ent.Given W A N top m0 b c p0 bk dir) (I : Again W A N bk dir) (hk : k ≤ N) (s : St) (U : Upto W A m0 b c p0 k r s) (r15 : s.r15 = k) :
    Run (ent f d) W (Ended W b c N top p0 m0) (ent f d .exit) s := by
  obtain ⟨R, K, o, room⟩ := U
  have E := G.env
  have top := E.top; have r : W.lo + (W.hi - W.lo - 64) + 64 ≤ W.hi := E.room; have la := G.lasts hk; have l := (Ent.upto_le b c p0 hk).lit
  have bl := E.bnd (E.lit (A.lit + (Ent.go b c 0 N p0).lit) 64 (by omega) (Nat.le_refl _)) (by decide)
  have r10 := R.r10; have cx := R.cx
  refine ent_exit E I s R.ax (by omega) (by omega) r15 ?_
  exact o.fin rfl hk E.st E.apart (by omega) ⟨by omega, by omega, la.1⟩ K (by rw [R.r11, show s.r10 - W.lo = (Ent.go b c 0 k p0).len by omega, show s.cx - A.lit = (Ent.go b c 0 k p0).lit by omega])
theorem Upto.st {k : Nat} {s s' : St} (U : Upto W A m0 b c p0 k r s) (h : s' = { s with r15 := s'.r15, t1 := s'.t1, t2 := s'.t2, zf := s'.zf, cf := s'.cf, lf := s'.lf }) : Upto W A m0 b c p0 k r s' := by
  obtain ⟨⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩, K, o, room⟩ := U
  rw [h]; exact ⟨⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩, K, o, room⟩
theorem ent_done {k : Nat} (G : Ent.Given W A N top m0 b c p0 bk dir) (I : Again W A N bk dir) (hk : k = N) (s : St) (U : Upto W A m0 b c p0 k r s) :
    Run (ent f d) W (Ended W b c N top p0 m0) (ent f d .done) s := by
  subst hk
  rw [show ent f d .done = ent false false .done from rfl]
  uc
  x1
  exact .jmp (ent_between G I (Nat.le_refl _) _ (U.st rfl) I.n)
theorem ent_stop {k : Nat} (G : Ent.Given W A N top m0 b c p0 bk dir) (I : Again W A N bk dir) (hk : k ≤ N) (hl : r.r8 + o.left + k = N) (s : St) (U : Upto W A m0 b c p0 k r s) :
    Run (ent f d) W (Ended W b c N top p0 m0) (ent f d (.stop o)) s := by
  have r8 := U.R.r8
  have bt' := G.env.bnd (G.env.tok (A.tok + N) 8 (by omega) (by omega)) (by decide)
  have n := I.n
  cases o with
  | t =>
    simp only [O.left] at hl
    show Run _ _ _ [.i (.arg .r15 (.p 7)), .i (.sub .r15 .r15 (.r .r8)), .jmp Lab.exit] s
    x1; rw [n]; x1
    exact .jmp (ent_between G I hk _ (U.st rfl) (by dsimp only; omega))
  | e i =>
    simp only [O.left] at hl
    show Run _ _ _ [.i (.arg .r15 (.p 7)), .i (.sub .r15 .r15 (.r .r8)), .i (.sub .r15 .r15 (.i (8 - 2 * i.val))), .jmp Lab.exit] s
    x1; rw [n]; x1; x1
    exact .jmp (ent_between G I hk _ (U.st rfl) (by dsimp only; omega))
  | o i =>
    simp only [O.left] at hl
    show Run _ _ _ [.i (.arg .r15 (.p 7)), .i (.sub .r15 .r15 (.r .r8)), .i (.sub .r15 .r15 (.i (7 - 2 * i.val))), .jmp Lab.exit] s
    x1; rw [n]; x1; x1
    exact .jmp (ent_between G I hk _ (U.st rfl) (by dsimp only; omega))

/-! ### One operation -/
/-- After the first 32 bytes of a match: the rest of it, and where the next operation begins. -/
theorem ent_after {t z : Nat} {p : Pos} {m2 : Nat → Byte} (E : Env W A N F) (H : A.Has m0 c) (I : Again W A N bk dir) (g4 : r.g 4 + 96 = W.lo + top) (hf : c.flat = f)
    (hrr : Simd.back c (offset c t p) (matchLen c t p).1 (offd c t p).len = z) (hr : 0 < z ∧ z ≤ (offd c t p).len) (h32 : f = true → 32 ≤ (offd c t p).len)
    (t136 : t < 136) (h3 : 132 ≤ t → (offd c t p).esc < F.esc) (h2 : W.lo + (offd c t p).len + 32 ≤ W.hi)
    (fit : (offd c t p).len + (matchLen c t p).1 ≤ top ∨ t < 132 → W.lo + (offd c t p).len + (matchLen c t p).1 ≤ W.hi) (K1 : Kept W m0 m2)
    (gd : top < (offd c t p).len + (matchLen c t p).1 → ∀ u : St, Regs W A r { offd c t p with esc := (offd c t p).esc + 1 } u → Kept W m2 u.m → bad W u.m = 1 → Run (ent f d) W Q (ent f d .done) u)
    (g : ∀ u : St, Regs W A r (adv c t p) u → Matd W (W.lo + (offd c t p).len) (matchLen c t p).1 z m2 u.m → W.lo + (offd c t p).len + (matchLen c t p).1 ≤ W.hi → Run (ent f d) W Q (ent f d (.nxt o)) u)
    (s : St) (R : Regs W A r (offd c t p) s) (r13 : s.r13 = t) (w15 : s.r15 = W.lo + (offd c t p).len - z)
    (hP : Ag m2 s.m (spec m2 (W.lo + (offd c t p).len) z) (W.lo + (offd c t p).len) W.hi (W.lo + (offd c t p).len + min (t / 4) 32)) : Run (ent f d) W Q (afterI o) s := by
  obtain ⟨hr0, hr1⟩ := hr
  have etop := E.top; have st := E.st
  have hr2 : f = true → 32 < (matchLen c t p).1 → 32 ≤ z := fun x y => by
    have : 32 ≤ p.len + (litLen c t p).1 := h32 x
    rw [← hrr]; simp only [Simd.back, hf, x, ite_true]; omega
  have oD : (offd c t p).len = p.len + (litLen c t p).1 := rfl
  have next : ∀ (mb : Nat → Byte) (h : Prop) (u : St), Mid W A r { offd c t p with esc := (matchLen c t p).2 } z (matchLen c t p).1 (matchLen c t p).1 h mb u →
      Kept W m2 mb → (Bad (matchLen c t p).1 z → bad W mb = 1) → (¬ Bad (matchLen c t p).1 z → mb = m2 ∧ h) → W.lo + (offd c t p).len + (matchLen c t p).1 ≤ W.hi → Run (ent f d) W Q (ent f d (.next o)) u := by
    intro mb h u M kb hb1 hb2 hD
    obtain ⟨R4, u13, hP4⟩ := M
    have M := Agb.matd (h := h) (m1 := m2) (mb := mb) (m2 := u.m) (n := (matchLen c t p).1) E (D := (offd c t p).len) (r := z) hP4 (by omega) kb hb1 hb2
    have u10 : u.r10 = W.lo + (offd c t p).len := R4.r10
    show Run _ _ _ [.i (.addr .r10 .r10 .r13 2), .jmp (Lab.nxt o)] u
    x1
    exact .jmp (g _ (next_regs R4 (by rw [u10, u13, Nat.add_assoc]; rfl)) M hD)
  have ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R
  have e10 : s.r10 = W.lo + (offd c t p).len := r10
  unfold afterI
  x1; xj h'
  · have e1 : matchLen c t p = (33 + (c.esc (offd c t p).esc).toNat, (offd c t p).esc + 1) := by rw [matchLen, length, ite_eq_right (by omega)]
    rw [e1] at next hr2 gd fit
    dsimp only at next hr2 gd fit
    have ov : ∀ (mb : Nat → Byte) (u : St), Regs W A r (offd c t p) u → u.r15 = W.lo + (offd c t p).len - z → Kept W m2 mb → (Bad (33 + (c.esc (offd c t p).esc).toNat) z → bad W mb = 1) →
        (¬ Bad (33 + (c.esc (offd c t p).esc).toNat) z → mb = m2 ∧ 32 ≤ z) →
        Agb (32 ≤ z) mb u.m (spec mb (W.lo + (offd c t p).len) z) (W.lo + (offd c t p).len) W.hi (W.lo + (offd c t p).len + 32) → Run (ent f d) W Q (ent f d (longl f o)) u := fun mb u Ru u15 kb hb1 hb2 hP4 =>
      ent_longok E H I g4 (h3 (by omega)) (fun x => by have := fit (.inl x); omega) h2 (K1.trans kb) ⟨hr0, hr1⟩ (fun x w Rw kw bw => gd x w Rw (kb.trans kw) bw)
        (fun x w M => next mb _ w M kb hb1 hb2 (fit (.inl x))) u Ru u15 hP4
    have hP32 := hP.to (q' := W.lo + (offd c t p).len + 32) (by omega)
    have same : ∀ u : St, Regs W A r (offd c t p) u → u.r15 = W.lo + (offd c t p).len - z → u.m = s.m → 32 ≤ z → Run (ent f d) W Q (ent f d (longl f o)) u := fun u Ru u15 um h2 =>
      ov m2 u Ru u15 (fun _ _ _ => rfl) (fun x => by simp only [Bad] at x; omega) (fun _ => ⟨rfl, h2⟩) (by rw [um]; exact ⟨hP.to (by omega), fun _ => hP32⟩)
    clear next
    cases f with
    | true => exact same _ ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ w15 rfl (hr2 rfl (by omega))
    | false =>
      rw [show ent false d (.long o) = ent false false (.long o) by cases d <;> rfl]
      uc
      xs; xj h2
      · exact same _ ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ w15 rfl (by omega)
      · x1; x1
        rw [I.st]
        x1
        have ⟨q1, q2, q3⟩ := Agb.refuse E hP32 (h := 32 ≤ z) (by omega)
        exact .jmp (ov (put m2 (W.tlo + 24) 8 (byteOf 1)) _ ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ w15 q1 (fun _ => q2) (fun x => absurd (.inl ⟨by omega, by omega⟩) x) (q3 _))
  · have e1 : matchLen c t p = (t / 4, (litLen c t p).2) := by rw [matchLen, length, ite_eq_left (by omega)]
    rw [e1] at next fit
    dsimp only at next fit
    exact .jmp (next m2 True _ ⟨⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩, by dsimp only; omega, ⟨hP.to (by dsimp only; omega), fun _ => hP.to (by dsimp only; omega)⟩⟩ (fun _ _ _ => rfl)
      (fun x => by simp only [Bad] at x; omega) (fun _ => ⟨rfl, trivial⟩) (fit (.inr (by omega))))

/-- After the literals: the entry or the match, up to the next operation. -/
theorem ent_back {k t : Nat} {p Fe : Pos} {m : Nat → Byte} (E : Env W A N (Ent.cap W Fe)) (H : A.Has m0 c) (T : Tabs W m0) (I : Again W A N bk dir) (hf : c.flat = f) (g4 : r.g 4 + 96 = W.lo + top)
    (ht : (c.tok k).toNat = t) (t199 : t ≤ 199) (C : t < 136 → Cur c N (adv c t p) k p) (lib : ¬ t < 136 → Ent.Lib W m0 b bk dir) (nx : Le (Ent.adv b c t p) Fe) (ps : c.flat = true → 32 ≤ p.len)
    (la : p.last < W64 ∧ 0 < p.last) (v2 : bt r.f4 o.num = esye c t p) (hr : Rw c o p.bit r.r9) (fits : ∀ x, x ≤ top → x ≤ Fe.len + 64 → x ≤ W.hi - W.lo) (h0 : p.len + 96 ≤ top)
    (tb : top < 4611686018427387905) (K : Kept W m0 m)
    (gd : top < (Ent.adv b c t p).len → ∀ r' u, Regs W A r' { offd c t p with esc := (offd c t p).esc + 1 } u → Kept W m0 u.m → bad W u.m = 1 → Run (ent f d) W Q (ent f d .done) u)
    (g : ∀ r' v, Aft o r r' → Rw' c o (Ent.adv b c t p).bit r'.r9 → Regs W A r' (Ent.adv b c t p) v → Kept W m0 v.m → Ent.Opd W b c t p m v.m → (Ent.adv b c t p).len ≤ W.hi - W.lo →
      Run (ent f d) W Q (ent f d (.nxt o)) v)
    (u : St) (hl : (litLen c t p).1 ≤ 32 ∨ p.len + (litLen c t p).1 + 64 ≤ top) (R' : Regs W A { r with f0 := o.sh r.f0, f1 := o.sh r.f1 } { litd c t p with lit := p.lit, len := p.len } u) (r13 : u.r13 = t)
    (r14 : u.r14 = (litLen c t p).1) (hP : Ag m u.m (lit W c p m) (W.lo + p.len) W.hi (W.lo + p.len + (litLen c t p).1)) : Run (ent f d) W Q (ent f d (.litback o)) u := by
  have ld := Ent.litd_le b c t p
  have etop := E.top; have room : W.lo + (W.hi - W.lo - 64) + 64 ≤ W.hi := E.room; have st := E.st
  have lF := nx.len; have l1 := nx.lit; have l5 := nx.esc
  have d1 : p.len + (litLen c t p).1 ≤ (Ent.adv b c t p).len := ld.len
  have d2 : p.lit + (litLen c t p).1 ≤ (Ent.adv b c t p).lit := ld.lit
  have d3 : (litLen c t p).2 ≤ (Ent.adv b c t p).esc := ld.esc
  have D1 : (litLen c t p).1 ≤ 32 ∨ p.len + (litLen c t p).1 + 64 ≤ top → p.len + (litLen c t p).1 + 64 ≤ W.hi - W.lo := fun x => fits _ (by omega) (by omega)
  have D := D1 hl
  rw [ent_litback]
  refine add_ok E (by show _ ≤ (Fe).lit; omega) (by show _ ≤ W.hi - W.lo - 64; omega) ⟨rfl, rfl⟩ R' r14 fun v R1 e13 e1 => ?_
  have r13 := e13.trans r13
  rw [← e1] at hP
  have K1 := K.trans (hP.kept (W := W) (by omega) (Nat.le_refl _))
  have L1 := hP.litd (Nat.le_refl _)
  have B1 := E.bad hP (by omega) (Nat.le_refl _)
  have ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R1
  x1; xj h
  · -- An entry.
    have t136 : ¬ t < 136 := by omega
    have ad : Ent.adv b c t p = { litd c t p with bit := p.bit + Ent.numBits t, last := p.last, len := p.len + (litLen c t p).1 + (b (Ent.num c t p)).length } := by
      rw [Ent.adv, ite_eq_right t136]
    have lb := nx.bit; rw [ad] at lb
    exact ent_book E H (lib t136) I t199 t136 K1 lb D L1 B1 (by dsimp only; rw [r9]; exact hr) ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ r13
      fun r' w X hx R' K' o' l' => g r' w ⟨X.dx, X.bx, X.r8, X.f0, X.f1, X.f4, X.f3, X.g⟩ hx R' K' o' l'
  · -- A match.
    have t136 : t < 136 := by omega
    have C := C t136
    have ad := Ent.adv_plain (b := b) (c := c) (p := p) t136
    have le' : Le (offd c t p) (Ent.cap W (Fe)) := by
      have nx' := nx; have ld' := ld
      rw [ad] at nx' ld'
      exact Ent.Le.cap ⟨Nat.le_trans ld'.ll nx'.ll, nx'.sym, Nat.le_trans ld'.esc nx'.esc, nx'.bit, Nat.le_trans ld'.lit nx'.lit, Nat.le_trans ld'.len nx'.len⟩ (by show p.len + (litLen c t p).1 + 64 ≤ _; omega)
    refine off_ok E H T C le' ht r13 ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ K1
      (by dsimp only; rw [f4]; refine v2.trans ?_; unfold esye esy; split <;> split <;> first | rfl | omega) (by dsimp only; rw [r9]; exact hr) fun r' v2 X hx R2 v13 e2 => ?_
    have e2 : v2.m = v.m := e2
    rw [← e2] at K1 L1 B1
    have x8 : r'.r8 = r.r8 := X.r8
    have xg : r'.g 4 + 96 = W.lo + top := by rw [X.g]; exact g4
    have Xa : Aft o r r' := ⟨X.dx, X.bx, X.r8, X.f0, X.f1, X.f4, X.f3, X.g⟩
    refine first32_ok (d := d) ent_match E T C ht le'.len hf (fun x => ps (hf.trans x)) la noCst v2 R2 v13 K1 fun v3 R3 w13 w15 hP3 => ?_
    have oD : (offd c t p).len = p.len + (litLen c t p).1 := rfl
    have al : (Ent.adv b c t p).len = (offd c t p).len + (matchLen c t p).1 := by rw [ad]; rfl
    have me : 132 ≤ t → (matchLen c t p).2 = (offd c t p).esc + 1 := fun x => by rw [matchLen, length, ite_eq_right (by omega)]
    have aesc : (Ent.adv b c t p).esc = (matchLen c t p).2 := by rw [ad]; rfl
    have ms : t < 132 → (matchLen c t p).1 ≤ 32 := fun x => by rw [matchLen, length, ite_eq_left (by omega)]; dsimp only; omega
    refine ent_after (r := r') (z := _) E H I xg hf rfl ⟨back_pos C ht la _, Nat.min_le_right ..⟩ (fun x => Nat.le_trans (ps (hf.trans x)) (Nat.le_add_right ..)) t136
      (fun x => by have := me x; show _ < (Fe).esc; omega) (by omega) (fun x => ?_) K1 (fun x w Rw kw bw => ?_) (fun w Rw M hD => ?_) v3 R3 w13 w15 hP3
    · have := fits ((offd c t p).len + (matchLen c t p).1) (by rcases x with x | x <;> first | exact x | (have := ms x; omega)) (by omega); omega
    · exact gd (by rw [al]; exact x) _ _ Rw (K1.trans kw) bw
    · exact g r' w Xa (by rw [ad]; exact hx) (by rw [ad]; exact Rw) (K1.trans M.kept)
        (Ent.Opd.plain (b := b) t136 ((show Matd W (W.lo + p.len + (litLen c t p).1) _ _ v2.m w.m by rw [Nat.add_assoc]; exact M).opd rfl rfl rfl L1 B1)) (by rw [al]; omega)
theorem ent_op {k : Nat} (G : Ent.Given W A N top m0 b c p0 bk dir) (T : Tabs W m0) (I : Again W A N bk dir) (hf : c.flat = f) (hd : c.delta = d) (hk : k < N) (g4 : r.g 4 + 96 = W.lo + top)
    (hl : r.r8 + o.left + k = N) (hi : In N o k 0) (V : Wine b c N p0 o k r) (hr : Rw c o (Ent.go b c 0 k p0).bit r.r9)
    (g : ∀ r' v, Aft o r r' → Rw' c o (Ent.go b c 0 (k + 1) p0).bit r'.r9 → Upto W A m0 b c p0 (k + 1) r' v → Run (ent f d) W (Ended W b c N top p0 m0) (ent f d (.nxt o)) v)
    (s : St) (U : Upto W A m0 b c p0 k r s) : Run (ent f d) W (Ended W b c N top p0 m0) (ent f d (.op o)) s := by
  have E := G.env; have nx := G.next hk; have gd := G.good k hk; have ps := G.pos k; have la := G.lasts (Nat.le_of_lt hk); have cu := G.cur hk
  have ld := Ent.litd_le b c (c.tok k).toNat (Ent.go b c 0 k p0)
  have stop := fun r' (e : r'.r8 = r.r8) => ent_stop (f := f) (d := d) (r := r') (o := o) G I (Nat.le_of_lt hk) (by rw [e]; exact hl)
  have past := fun (m : Nat → Byte) (h : Kept W m0 m) e x => Ent.Final.past (b := b) (c := c) (p := p0) (top := top) h (Nat.le_refl N) hk e (by rw [Ent.go_snoc]; exact x)
  have v0 := V.tok 0 hi; have v1 := V.ll 0 hi; have v2 := V.sym 0 hi
  simp only [Nat.add_zero, tokf, llf, syf] at v0 v1 v2
  have g' : ∀ r' v, Aft o r r' → Rw' c o (Ent.adv b c (c.tok k).toNat (Ent.go b c 0 k p0)).bit r'.r9 → Regs W A r' (Ent.adv b c (c.tok k).toNat (Ent.go b c 0 k p0)) v → Kept W m0 v.m →
      Ent.Opd W b c (c.tok k).toNat (Ent.go b c 0 k p0) s.m v.m → (Ent.adv b c (c.tok k).toNat (Ent.go b c 0 k p0)).len ≤ W.hi - W.lo → Run (ent f d) W (Ended W b c N top p0 m0) (ent f d (.nxt o)) v :=
    fun r' v X x R K o r => g r' v X (by rw [Ent.go_snoc]; exact x) ⟨by rw [Ent.go_snoc]; exact R, K, U.o.snoc o, by rw [Ent.go_snoc]; exact r⟩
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
  have g4' : s.g 4 + 96 = W.lo + top := by rw [R.g]; exact g4
  have s10 := R.r10
  -- It stops where nothing of the operation was done but for literals after the output.
  have halt : ∀ (r' u : St), r'.r8 = r.r8 → Regs W A r' p u → Ag s.m u.m (lit W c p s.m) (W.lo + p.len) W.hi (W.lo + p.len) → W.lo + p.len ≤ W.hi →
      Run (ent f d) W (Ended W b c N top p0 m0) (ent f d (.stop o)) u := fun r' u e R' P h => stop r' e u
    ⟨by rw [hp]; exact R', K.trans (P.kept (by omega) (Nat.le_refl _)), O.same (E.bad P (by omega) (Nat.le_refl _)) fun i hi => P.same _ (by rw [hp] at hi; omega), by rw [hp]; exact rm⟩
  rw [ent_op_eq]
  x1
  have ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R
  xj h
  · exact halt r _ rfl ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ .start (by omega)
  have h0 : p.len + 96 ≤ top := by omega
  have pF : p.len ≤ (Ent.go b c 0 N p0).len := by omega
  have r1 := fits (p.len + 64) (by omega) (by omega)
  have bl := E.bnd (E.lit (A.lit + (Ent.go b c 0 N p0).lit) 64 (by omega) (Nat.le_refl _)) (by decide)
  -- After the literals.
  have back : ∀ u : St, (litLen c t p).1 ≤ 32 ∨ p.len + (litLen c t p).1 + 64 ≤ top → Regs W A { r with f0 := o.sh r.f0, f1 := o.sh r.f1 } { litd c t p with lit := p.lit, len := p.len } u → u.r13 = t →
      u.r14 = (litLen c t p).1 → Ag s.m u.m (lit W c p s.m) (W.lo + p.len) W.hi (W.lo + p.len + (litLen c t p).1) → Run (ent f d) W (Ended W b c N top p0 m0) (ent f d (.litback o)) u := by
    refine ent_back E G.has T I hf g4 ht t199 cu (fun x => G.lib k hk (by rw [ht]; exact x)) nx (fun x => ps.2 x) la v2 hr fits h0 tb K (fun x r' u Ru Ku bu => ?_) g'
    have lw := (Nat.le_trans ld.lit nx.lit : p.lit + (litLen c t p).1 ≤ (Ent.go b c 0 N p0).lit)
    have lp := ld.len; dsimp only [litd] at lp
    have w10 : u.r10 = W.lo + (p.len + (litLen c t p).1) := Ru.r10
    have wc : u.cx = A.lit + (p.lit + (litLen c t p).1) := Ru.cx
    rw [show ent f d .done = ent false false .done from rfl]
    uc
    x1
    refine .jmp (ent_exit (k := N) E I _ Ru.ax ⟨by dsimp only; omega, by dsimp only; omega⟩ ⟨by dsimp only; omega, by dsimp only; omega⟩ I.n (past _ ?_ ?_ x))
    · refine Ku.trans fun a _ y => ?_
      simp only [put]; rw [ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_right (by omega)]
    · refine (le_congr fun j hj => ?_).trans bu
      simp only [put]; rw [ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_right (by omega)]
  refine load_ok (fun x => by subst x; exact ent_delta) E G.has T (by show _ ≤ (Ent.go b c 0 N p0).lit; omega) (by show _ ≤ W.hi - W.lo - 64; omega) ⟨⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩, K, la, fun _ z => by omega⟩
    hd hf (fun x => ps.2 (hf.trans x)) noCst v0 fun u R' u13 um ux => ?_
  dsimp only at um ux
  refine first_ok (v := llc c t p) (c := c) E (by show _ ≤ W.hi - W.lo - 64; omega) R' (by rw [um]; exact ux) v1 fun u' R1 e13 h14 hP1 => ?_
  have h13 := e13.trans u13
  rw [um] at hP1
  have ⟨ax', cx', si', di', r10', r11', r12', f2', f3', dx', bx', r8', r9', f0', f1', f4', hg'⟩ := R1
  unfold finI
  x1; xj h2
  · have q : llc c t p = 33 := by omega
    have lg : litLen c t p = (33 + (c.esc p.esc).toNat, p.esc + 1) := by rw [litLen_eq, length, ite_eq_right (by omega)]
    rw [lg] at back d1 d2 d3
    dsimp only at back d1 d2 d3
    refine ent_litlong (r := { r with f0 := o.sh r.f0, f1 := o.sh r.f1 }) (top := top) (p := p) (m := s.m) E G.has g4 K (by show _ ≤ (Ent.go b c 0 N p0).lit; omega) (by omega) (by show _ < (Ent.go b c 0 N p0).esc; omega) (fun x => ?_)
      (fun w Rw Pw => halt _ w (by exact rfl) Rw Pw (by omega)) (fun x w L => ?_) _ ⟨ax', cx', si', di', r10', r11', r12', f2', f3', dx', bx', r8', r9', f0', f1', f4', hg'⟩ h13 hP1
    · have := fits (p.len + (c.esc p.esc).toNat + 64) (by omega) (by omega); omega
    · exact back w (.inr (by omega)) (L.R.pos (by simp [litd, lg])) L.r13 L.r14 (L.P.to (by omega))
  · have l33 : llc c t p ≤ 33 := by
      unfold llc; split
      · next q => exact (gd.ll (by rw [ht]; exact q)).2
      · omega
    have sh : litLen c t p = (llc c t p, p.esc) := by rw [litLen_eq, length, ite_eq_left (by omega)]
    rw [sh] at back
    dsimp only at back
    exact .jmp (back _ (.inl (by omega)) (by simp only [litd, sh]; exact ⟨ax', cx', si', di', r10', r11', r12', f2', f3', dx', bx', r8', r9', f0', f1', f4', hg'⟩) h13 h14 (hP1.to (by omega)))
end Minlz.Simd.ARM64
