import Minlz.Simd.ARM64.EntBook
/-! The NEON loops for SIMD blocks with a phrase book, or with a content in a buffer of its own: where they stop, and one operation. -/
namespace Minlz.Simd.ARM64
open Minlz.Asm
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {N top bk dir cl ct B : Nat} {m0 : Nat → Byte} {Q : St → Prop} {rel f d : Bool} {b : Ent.Book} {c : Chunk} {p0 : Pos} {F : Pos} {o : O} {r : St} {κ : Lab → L} {c' : L}

/-! ### Between operations -/
/-- What the loop knows after `k` operations. -/
structure Upto (W : World) (A : Adrs) (m0 : Nat → Byte) (cl ct B : Nat) (b : Ent.Book) (c : Chunk) (p0 : Pos) (k : Nat) (r s : St) : Prop where
  R : Regs (W.at B) A r (Ent.go b c 0 k p0) s
  K : Still W m0 s.m
  o : Ent.Opds (W.virt cl) b c k p0 (vw W cl ct m0) (vw W cl ct s.m)
  room : (Ent.go b c 0 k p0).len ≤ W.hi - W.lo + cl
/-- What holds at the end, and what a loop returns: how many operations it ran. It is about the output by positions. -/
abbrev Ended (W : World) (cl ct : Nat) (b : Ent.Book) (c : Chunk) (N top : Nat) (p0 : Pos) (m0 : Nat → Byte) (t : St) : Prop :=
  Ent.Final (W.virt cl) b c N top t.rt p0 (vw W cl ct m0) (vw W cl ct t.m)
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
theorem ent_exit {k : Nat} (E : Env W A N F) (I : Again W A N bk dir rel B) (s : St) (ax : s.ax = B) (r10 : B ≤ s.r10 ∧ s.r10 < W64) (cx : A.lit ≤ s.cx ∧ s.cx < W64) (r15 : s.r15 = k)
    (g : Ent.Final (W.virt cl) b c N top k p0 (vw W cl ct m0) (vw W cl ct (put (put (put s.m W.tlo 8 (byteOf (s.r10 - B))) (W.tlo + 8) 8 (byteOf (s.cx - A.lit))) (W.tlo + 16) 8 (byteOf s.r11)))) :
    Run (ent rel f d) W (Ended W cl ct b c N top p0 m0) (ent rel f d .exit) s := by
  have etop := E.top; have st := E.st
  rw [show ent rel f d .exit = ent false false false .exit from rfl]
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
theorem ent_between {k : Nat} (G : Ent.Given W A N top m0 b c p0 bk dir cl) (C : Cont W rel cl ct B) (I : Again W A N bk dir rel B) (hk : k ≤ N) (why : k = N ∨ top < (Ent.go b c 0 (k + 1) p0).len + 128) (s : St) (U : Upto W A m0 cl ct B b c p0 k r s) (r15 : s.r15 = k) :
    Run (ent rel f d) W (Ended W cl ct b c N top p0 m0) (ent rel f d .exit) s := by
  obtain ⟨R, K, o, room⟩ := U
  have E := G.env; have base := C.base; have Li := C.lies E
  have top := E.top; have q : W.lo + (W.hi - W.lo - 64) + 64 ≤ W.hi := E.room; have la := G.lasts hk; have l := (Ent.upto_le b c p0 hk).lit
  have bl := E.bnd (E.lit (A.lit + (Ent.go b c 0 N p0).lit) 64 (by omega) (Nat.le_refl _)) (by decide)
  have r10 : s.r10 = B + (Ent.go b c 0 k p0).len := R.r10
  have cx := R.cx
  refine ent_exit E I s R.ax (by omega) (by omega) r15 ?_
  exact o.fin rfl hk rfl (.inl (Nat.le_refl _)) (by dsimp only; omega) ⟨by omega, by omega, la.1⟩ vw_kept why
    (by rw [vw_puts Li, R.r11, show s.r10 - B = (Ent.go b c 0 k p0).len by omega, show s.cx - A.lit = (Ent.go b c 0 k p0).lit by omega])
theorem Upto.st {k : Nat} {s s' : St} (U : Upto W A m0 cl ct B b c p0 k r s) (h : s' = { s with r15 := s'.r15, t1 := s'.t1, t2 := s'.t2, zf := s'.zf, cf := s'.cf, lf := s'.lf }) : Upto W A m0 cl ct B b c p0 k r s' := by
  obtain ⟨⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩, K, o, room⟩ := U
  rw [h]; exact ⟨⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩, K, o, room⟩
theorem ent_done_eq : ent rel f d .done = ent false false false .done := rfl
theorem ent_done {k : Nat} (G : Ent.Given W A N top m0 b c p0 bk dir cl) (C : Cont W rel cl ct B) (I : Again W A N bk dir rel B) (hk : k = N) (s : St) (U : Upto W A m0 cl ct B b c p0 k r s) :
    Run (ent rel f d) W (Ended W cl ct b c N top p0 m0) (ent rel f d .done) s := by
  subst hk
  rw [ent_done_eq]
  uc
  x1
  exact .jmp (ent_between G C I (Nat.le_refl _) (.inl rfl) _ (U.st rfl) I.n)
theorem ent_stop {k : Nat} (G : Ent.Given W A N top m0 b c p0 bk dir cl) (C : Cont W rel cl ct B) (I : Again W A N bk dir rel B) (hk : k ≤ N) (why : k = N ∨ top < (Ent.go b c 0 (k + 1) p0).len + 128) (hl : r.r8 + o.left + k = N) (s : St) (U : Upto W A m0 cl ct B b c p0 k r s) :
    Run (ent rel f d) W (Ended W cl ct b c N top p0 m0) (ent rel f d (.stop o)) s := by
  have r8 := U.R.r8
  have bt' := G.env.bnd (G.env.tok (A.tok + N) 8 (by omega) (by omega)) (by decide)
  have n := I.n
  cases o with
  | t =>
    simp only [O.left] at hl
    show Run _ _ _ [.i (.arg .r15 (.p 7)), .i (.sub .r15 .r15 (.r .r8)), .jmp Lab.exit] s
    x1; rw [n]; x1
    exact .jmp (ent_between G C I hk why _ (U.st rfl) (by dsimp only; omega))
  | e i =>
    simp only [O.left] at hl
    show Run _ _ _ [.i (.arg .r15 (.p 7)), .i (.sub .r15 .r15 (.r .r8)), .i (.sub .r15 .r15 (.i (8 - 2 * i.val))), .jmp Lab.exit] s
    x1; rw [n]; x1; x1
    exact .jmp (ent_between G C I hk why _ (U.st rfl) (by dsimp only; omega))
  | o i =>
    simp only [O.left] at hl
    show Run _ _ _ [.i (.arg .r15 (.p 7)), .i (.sub .r15 .r15 (.r .r8)), .i (.sub .r15 .r15 (.i (7 - 2 * i.val))), .jmp Lab.exit] s
    x1; rw [n]; x1; x1
    exact .jmp (ent_between G C I hk why _ (U.st rfl) (by dsimp only; omega))

/-! ### One operation -/
/-- A long match: it is refused if it copies from less than 32 back, or if it ends after `top`. -/
theorem ent_long {k t : Nat} {p : Pos} {m : Nat → Byte} (G : Ent.Given W A N top m0 b c p0 bk dir cl) (C : Cont W rel cl ct B) (I : Again W A N bk dir rel B) (Hd : Hold W top rel ct B r) (hf : c.flat = f) (hk : k < N)
    (hp : Ent.go b c 0 k p0 = p) (ht : (c.tok k).toNat = t) (t33 : t / 4 = 33) (cD : cl ≤ (offd c t p).len) (hr : 0 < bk32 c t p ∧ bk32 c t p ≤ (offd c t p).len) (h32 : f = true → 32 ≤ p.len) (h2 : B + (offd c t p).len + 32 ≤ W.hi)
    (K : Still W m0 m) (nx : Le (Ent.adv b c t p) (Ent.go b c 0 N p0)) (al : Ent.adv b c t p = { offd c t p with esc := (offd c t p).esc + 1, len := (offd c t p).len + (33 + (c.esc (offd c t p).esc).toNat) })
    (g : ∀ u : St, Regs (W.at B) A r (Ent.adv b c t p) u → Still W m0 u.m → Matd (W.virt cl) (0 + (offd c t p).len) (33 + (c.esc (offd c t p).esc).toNat) (bk32 c t p) (vw W cl ct m) (vw W cl ct u.m) →
      (Ent.adv b c t p).len ≤ W.hi - W.lo + cl → Run (ent rel f d) W (Ended W cl ct b c N top p0 m0) (ent rel f d (.nxt o)) u)
    (u : St) (q0 : Nat) (R : Regs (W.at B) A r (offd c t p) u) (h15 : u.r15 = B + ((offd c t p).len - bk32 c t p))
    (h0 : (q0 = 32 ∧ Src cl ct B (offd c t p).len (bk32 c t p) (srcr rel u)) ∨ (rel = true ∧ (offd c t p).len - bk32 c t p < cl ∧ cl - 1 - ((offd c t p).len - bk32 c t p) < 33))
    (hP : Ag m u.m (copv W cl ct B (offd c t p).len (bk32 c t p) m) (B + (offd c t p).len) W.hi (B + (offd c t p).len + q0)) :
    Run (ent rel f d) W (Ended W cl ct b c N top p0 m0) (ent rel f d (.long o)) u := by
  have E := G.env; have Li := C.lies E; have base := C.base; have etop := E.top; have st := E.st; have ap := E.apart
  have room : W.lo + (W.hi - W.lo - 64) + 64 ≤ W.hi := E.room
  have fits := fun x => G.fits (x := x)
  have bl := E.bnd (E.lit (A.lit + (Ent.go b c 0 N p0).lit) 64 (by omega) (Nat.le_refl _)) (by decide)
  have nl := nx.len; have ne := nx.esc; have ni := nx.lit
  have ll : (Ent.adv b c t p).len = (offd c t p).len + (33 + (c.esc (offd c t p).esc).toNat) := by rw [al]
  have le1 : (Ent.adv b c t p).esc = (offd c t p).esc + 1 := by rw [al]
  have li : (Ent.adv b c t p).lit = (offd c t p).lit := by rw [al]
  have ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R
  have e10 : u.r10 = B + (offd c t p).len := r10
  have e11 : u.r11 = offset c t p := r11
  have eax : u.ax = B := ax
  have go' : ∀ (mb : Nat → Byte) (w : St), Still W m0 mb → (¬ Bad (33 + (c.esc (offd c t p).esc).toNat) (bk32 c t p) → vw W cl ct mb = vw W cl ct m ∧ 32 ≤ bk32 c t p) →
      (Bad (33 + (c.esc (offd c t p).esc).toNat) (bk32 c t p) → bad W mb = 1) → Regs (W.at B) A r (offd c t p) w → w.r15 = u.r15 → srcr rel w = srcr rel u →
      Agb (32 ≤ bk32 c t p) mb w.m (copv W cl ct B (offd c t p).len (bk32 c t p) mb) (B + (offd c t p).len) W.hi (B + (offd c t p).len + q0) →
      Run (ent rel f d) W (Ended W cl ct b c N top p0 m0) (ent rel f d (longl f o)) w := by
    intro mb w kb hv hb R w15 w1 hP
    have ft : (offd c t p).len + (33 + (c.esc (offd c t p).esc).toNat) ≤ top → (offd c t p).len + (33 + (c.esc (offd c t p).esc).toNat) ≤ W.hi - W.lo + cl := fun x => fits _ x (by omega)
    refine ent_longok (p := offd c t p) (mb := mb) E G.has I C Hd (by show _ < (Ent.go b c 0 N p0).esc; omega) (fun x => by have := ft x; omega) h2 kb hr cD (fun x w Rw bw => ?_) (fun x w R M => ?_) w R (w15.trans h15) (by rw [w1]; exact h0) hP
    · have w10 : w.r10 = B + (offd c t p).len := Rw.r10
      have wc : w.cx = A.lit + (offd c t p).lit := Rw.cx
      rw [ent_done_eq]
      uc
      x1
      refine .jmp (ent_exit (k := N) E I _ Rw.ax ⟨by dsimp only; omega, by dsimp only; omega⟩ ⟨by dsimp only; omega, by dsimp only; omega⟩ I.n (Ent.Final.past vw_kept (Nat.le_refl N) hk (vw_bad.trans (.trans (le_congr fun j hj => ?_) bw)) (by rw [Ent.go_snoc, hp, ht, ll]; exact x)))
      simp only [put]; rw [ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_right (by omega)]
    · have := ft x
      exact g w (al ▸ R) (kb.ag E M.1 (by omega) (Nat.le_refl _)) (matdv M Li base cD (by omega) hv hb) (by omega)
  have same : ∀ w : St, 32 ≤ bk32 c t p → Regs (W.at B) A r (offd c t p) w → w.r15 = u.r15 → srcr rel w = srcr rel u → w.m = u.m → Run (ent rel f d) W (Ended W cl ct b c N top p0 m0) (ent rel f d (longl f o)) w :=
    fun w r32 R w15 w1 em => go' m w K (fun _ => ⟨rfl, r32⟩) (fun x => by simp only [Bad] at x; omega) R w15 w1 (by rw [em]; exact ⟨hP.to (by omega), fun _ => hP⟩)
  -- It is refused.
  have refuse : ∀ w : St, ¬ 32 ≤ bk32 c t p → Regs (W.at B) A r (offd c t p) w → w.r15 = u.r15 → srcr rel w = srcr rel u → w.m = put u.m (W.tlo + 24) 8 (byteOf 1) → Run (ent rel f d) W (Ended W cl ct b c N top p0 m0) (ent rel f d (longl f o)) w := by
    intro w no R w15 w1 em
    refine go' (put m (W.tlo + 24) 8 (byteOf 1)) w (K.st E (by decide)) (fun x => absurd (.inl ⟨by omega, by omega⟩) x) (fun _ => le_put) R w15 w1 ⟨⟨fun _ _ _ => by omega, fun i hi => ?_⟩, fun x => absurd x no⟩
    rw [em]; simp only [put]; split
    · rfl
    · exact hP.same i (by omega)
  cases f with
  | true =>
    have : p.len ≤ (offd c t p).len := Nat.le_add_right ..
    have m33 : 33 ≤ (matchLen c t p).1 := by rw [matchLen, length, ite_eq_right (by omega)]; exact Nat.le_add_right ..
    exact same u (by have := h32 rfl; rw [bk32, back, ite_eq_left hf]; omega) R rfl rfl rfl
  | false =>
    have hb : bk32 c t p = min (offset c t p) (offd c t p).len := by rw [bk32, back, ite_eq_right (by rw [hf]; decide)]
    cases rel with
    | false =>
      have c0 := C.none rfl
      rw [show ent false false d (.long o) = ent false false false (.long o) by cases d <;> rfl]
      uc
      x1; x1; xj h
      · exact same _ (by omega) ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ rfl rfl rfl
      · x1; x1
        rw [I.st]
        x1
        exact .jmp (refuse _ (by omega) ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ rfl rfl rfl)
    | true =>
      rw [show ent true false d (.long o) = ent true false false (.long o) by cases d <;> rfl]
      uc
      iterate 3 x1
      simp only [holds, if_lt]
      x1; xj h
      · exact same _ (by omega) ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ rfl rfl rfl
      · x1; x1
        rw [I.st]
        x1
        exact .jmp (refuse _ (by omega) ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ rfl rfl rfl)

theorem ent_op {k : Nat} (G : Ent.Given W A N top m0 b c p0 bk dir cl) (T : Tabs W m0) (C : Cont W rel cl ct B) (I : Again W A N bk dir rel B) (hf : c.flat = f) (hd : c.delta = d) (hk : k < N) (Hd : Hold W top rel ct B r)
    (hl : r.r8 + o.left + k = N) (hi : In N o k 0) (V : Wine b c N p0 o k r) (hr : Rw c o (Ent.go b c 0 k p0).bit r.r9)
    (g : ∀ r' v, Aft o r r' → Rw' c o (Ent.go b c 0 (k + 1) p0).bit r'.r9 → Upto W A m0 cl ct B b c p0 (k + 1) r' v → Run (ent rel f d) W (Ended W cl ct b c N top p0 m0) (ent rel f d (.nxt o)) v)
    (s : St) (U : Upto W A m0 cl ct B b c p0 k r s) : Run (ent rel f d) W (Ended W cl ct b c N top p0 m0) (ent rel f d (.op o)) s := by
  have E := G.env; have nx := G.next hk; have gd := G.good k hk; have ps := G.pos k; have la := G.lasts (Nat.le_of_lt hk); have cu := G.cur hk; have cD := G.after k
  have ld := Ent.litd_le b c (c.tok k).toNat (Ent.go b c 0 k p0)
  have stop := fun r' (e : r'.r8 = r.r8) (y : top < (Ent.go b c 0 (k + 1) p0).len + 128) => ent_stop (f := f) (d := d) (r := r') (o := o) G C I (Nat.le_of_lt hk) (.inr y) (by rw [e]; exact hl)
  have lib := fun x => G.lib k hk x
  have v0 := V.tok 0 hi; have v1 := V.ll 0 hi; have v2 := V.sym 0 hi
  simp only [Nat.add_zero, tokf, llf, syf] at v0 v1 v2
  obtain ⟨R, K, O, rm⟩ := U
  have next : ∀ r' v (m : Nat → Byte), vw W cl ct m = vw W cl ct s.m → Aft o r r' → Rw' c o (Ent.adv b c (c.tok k).toNat (Ent.go b c 0 k p0)).bit r'.r9 → Regs (W.at B) A r' (Ent.adv b c (c.tok k).toNat (Ent.go b c 0 k p0)) v → Still W m0 v.m →
      Ent.Opd (W.virt cl) b c (c.tok k).toNat (Ent.go b c 0 k p0) (vw W cl ct m) (vw W cl ct v.m) → (Ent.adv b c (c.tok k).toNat (Ent.go b c 0 k p0)).len ≤ W.hi - W.lo + cl →
      Run (ent rel f d) W (Ended W cl ct b c N top p0 m0) (ent rel f d (.nxt o)) v :=
    fun r' v m em X x R K o r => g r' v X (by rw [Ent.go_snoc]; exact x) ⟨by rw [Ent.go_snoc]; exact R, K, by rw [em] at o; exact O.snoc o, by rw [Ent.go_snoc]; exact r⟩
  clear g
  have hp : ∃ p, Ent.go b c 0 k p0 = p := ⟨_, rfl⟩; obtain ⟨p, hp⟩ := hp
  have ht : ∃ t, (c.tok k).toNat = t := ⟨_, rfl⟩; obtain ⟨t, ht⟩ := ht
  rw [hp] at nx gd ps la cu cD ld v1 v2 hr R rm next
  rw [ht] at nx cu ld lib v0 v1 v2 next
  have tb := G.top; have fits := fun x => G.fits (x := x)
  have base := C.base; have Li := C.lies E
  have etop := E.top; have room : W.lo + (W.hi - W.lo - 64) + 64 ≤ W.hi := E.room; have st := E.st
  have t199 := gd.tok; rw [ht] at t199
  have lF := nx.len; have l1 := nx.lit; have l5 := nx.esc
  have d1 : p.len + (litLen c t p).1 ≤ (Ent.adv b c t p).len := ld.len
  have d2 : p.lit + (litLen c t p).1 ≤ (Ent.adv b c t p).lit := ld.lit
  have d3 : (litLen c t p).2 ≤ (Ent.adv b c t p).esc := ld.esc
  have g4' : s.g 4 + 96 = B + top := by rw [R.g]; exact Hd.g4
  have s10 : s.r10 = B + p.len := R.r10
  -- It stops where nothing of the operation was done but for literals after the output.
  have snoc : (Ent.go b c 0 (k + 1) p0).len = (Ent.adv b c t p).len := by rw [Ent.go_snoc, hp, ht]
  have halt : top < (Ent.adv b c t p).len + 128 → ∀ (r' u : St) (m : Nat → Byte), r'.r8 = r.r8 → Regs (W.at B) A r' p u → vw W cl ct m = vw W cl ct s.m → Still W m0 m → Ag m u.m (litv W cl ct B c p m) (B + p.len) W.hi (B + p.len) →
      Run (ent rel f d) W (Ended W cl ct b c N top p0 m0) (ent rel f d (.stop o)) u := fun y r' u m e R' em Km P => stop r' e (by rw [snoc]; exact y) u
    ⟨by rw [hp]; exact R', Km.ag E P (by omega) (Nat.le_refl _), O.same (vw_bad.trans ((E.bad P (by omega) (Nat.le_refl _)).trans (vw_bad.symm.trans (congrArg (bad (W.virt cl)) em))))
      fun i hi => (vw_same Li base cD P.same (.inl (by rw [hp] at hi; show 0 + i < _; omega))).trans (congrFun em _), by rw [hp]; exact rm⟩
  rw [ent_op_eq]
  x1
  have ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R
  xj h
  · exact halt (by omega) r _ s.m rfl ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ rfl K .start
  have h0 : p.len + 96 ≤ top := by omega
  have r1 := fits (p.len + 64) (by omega) (by omega)
  have bl := E.bnd (E.lit (A.lit + (Ent.go b c 0 N p0).lit) 64 (by omega) (Nat.le_refl _)) (by decide)
  have D1 : (litLen c t p).1 ≤ 32 ∨ p.len + (litLen c t p).1 + 64 ≤ top → p.len + (litLen c t p).1 + 64 ≤ W.hi - W.lo + cl := fun x => fits _ (by omega) (by omega)
  refine ent_x0 (t := t) (p := p) T E G.has I C Hd (by show _ ≤ (Ent.go b c 0 N p0).lit; omega) (by show _ ≤ W.lo + (W.hi - W.lo - 64); omega) cD (by omega) v0 hf hd ps.1 (fun x => ps.2 (hf.trans x)) la _
    ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ K fun u R' u13 ev Ku hx => ?_
  have ev : vw W cl ct u.m = vw W cl ct s.m := ev
  -- After the literals.
  have back : ∀ v : St, (litLen c t p).1 ≤ 32 ∨ p.len + (litLen c t p).1 + 64 ≤ top → Regs (W.at B) A { r with f0 := o.sh r.f0, f1 := o.sh r.f1 } { litd c t p with lit := p.lit, len := p.len } v → v.r13 = t →
      v.r14 = (litLen c t p).1 → Ag u.m v.m (litv W cl ct B c p u.m) (B + p.len) W.hi (B + p.len + (litLen c t p).1) → Run (ent rel f d) W (Ended W cl ct b c N top p0 m0) (ent rel f d (.litback o)) v := by
    intro v hl R' r13 r14 hP
    have D := D1 hl
    rw [ent_litback]
    refine add_ok E (by show _ ≤ (Ent.go b c 0 N p0).lit; omega) (by omega) ⟨rfl, rfl⟩ R' r14 fun v R1 e13 e1 => ?_
    have r13 := e13.trans r13
    rw [← e1] at hP
    have K1 := Ku.ag E hP (by omega) (Nat.le_refl _)
    have L1 := litdv Li base cD (by omega) hP
    have B1 := E.bad hP (by omega) (Nat.le_refl _)
    have ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R1
    x1; xj h
    · -- An entry.
      have t136 : ¬ t < 136 := by omega
      have ad : Ent.adv b c t p = { litd c t p with bit := p.bit + Ent.numBits t, last := p.last, len := p.len + (litLen c t p).1 + (b (Ent.num c t p)).length } := by
        rw [Ent.adv, ite_eq_right t136]
      have lb := nx.bit; rw [ad] at lb
      exact ent_book E G.has C (lib t136) I t199 t136 K1 lb cD D L1 B1 (by dsimp only; rw [r9]; exact hr) ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ r13
        fun r' w X hx R' K' o' l' => next r' w _ ev ⟨X.dx, X.bx, X.r8, X.f0, X.f1, X.f4, X.f3, X.g⟩ hx R' K' o' l'
    · -- A match.
      have t136 : t < 136 := by omega
      have Cu := cu t136
      have ad := Ent.adv_plain (b := b) (c := c) (p := p) t136
      have oD : (offd c t p).len = p.len + (litLen c t p).1 := rfl
      have le' : Le (offd c t p) (Ent.go b c 0 N p0) := by
        have nx' := nx; have ld' := ld
        rw [ad] at nx' ld'
        exact ⟨Nat.le_trans ld'.ll nx'.ll, nx'.sym, Nat.le_trans ld'.esc nx'.esc, nx'.bit, Nat.le_trans ld'.lit nx'.lit, Nat.le_trans ld'.len nx'.len⟩
      refine off_ok (n := (Ent.go b c 0 N p0).len) E G.has T Cu le' ht r13 ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ K1
        (by dsimp only; rw [f4]; refine v2.trans ?_; unfold esye esy; split <;> split <;> first | rfl | omega) (by dsimp only; rw [r9]; exact hr) fun r' v2 X hx R2 v13 e2 => ?_
      have e2 : v2.m = v.m := e2
      rw [← e2] at K1 L1 B1
      have Xa : Aft o r r' := ⟨X.dx, X.bx, X.r8, X.f0, X.f1, X.f4, X.f3, X.g⟩
      have Hd : Hold W top rel ct B r' := Hd.to X.f3 X.g
      have hr : 0 < bk32 c t p ∧ bk32 c t p ≤ (offd c t p).len := ⟨back_pos Cu ht la _, Nat.min_le_right ..⟩
      have eopd := fun (w : Nat → Byte) (M : Matd (W.virt cl) (0 + (offd c t p).len) (matchLen c t p).1 (bk32 c t p) (vw W cl ct v2.m) (vw W cl ct w)) =>
        Ent.Opd.plain (b := b) t136 ((show Matd (W.virt cl) (0 + p.len + (litLen c t p).1) _ _ (vw W cl ct v2.m) _ by rw [Nat.add_assoc]; exact M).opd rfl rfl rfl L1 (vw_bad.trans (B1.trans vw_bad.symm)))
      have a6 : (Ent.adv b c t p) = { offd c t p with esc := (matchLen c t p).2, len := (offd c t p).len + (matchLen c t p).1 } := by rw [ad]; rfl
      have hx : Rw' c o (Ent.adv b c t p).bit r'.r9 := by rw [a6]; exact hx
      refine ent_first32 E I C Hd T Cu ht (by show _ ≤ W.lo + (W.hi - W.lo - 64); omega) (by omega) (by omega) hf (fun x => ps.2 (hf.trans x)) la v2 R2 v13 K1 ⟨fun t33 w Rw Kw M => ?_, fun t33 w q0 Rw w15 h0 hP => ?_⟩
      · have e1 : (matchLen c t p) = (t / 4, (litLen c t p).2) := by rw [matchLen, length, ite_eq_left (by omega)]
        have o := eopd _ M
        rw [e1] at a6
        exact next r' w _ ev Xa hx (by rw [a6]; exact Rw) Kw o (by rw [a6]; dsimp only; omega)
      · have e1 : matchLen c t p = (33 + (c.esc (offd c t p).esc).toNat, (offd c t p).esc + 1) := by rw [matchLen, length, ite_eq_right (by omega)]
        rw [e1] at a6 eopd
        exact ent_long G C I Hd hf hk hp ht t33 (by omega) hr (fun x => ps.2 (hf.trans x)) (by omega) K1 nx a6 (fun w Rw Kw M r => next r' w _ ev Xa hx Rw Kw (eopd _ M) r) w q0 Rw w15 h0 hP
  refine first_ok (v := llc c t p) (G := litv W cl ct B c p u.m) E (by omega) (by omega) R' hx v1 fun u' R1 e13 h14 hP1 => ?_
  have h13 := e13.trans u13
  have ⟨ax', cx', si', di', r10', r11', r12', f2', f3', dx', bx', r8', r9', f0', f1', f4', hg'⟩ := R1
  unfold finI
  x1; xj h2
  · have q : llc c t p = 33 := by omega
    have lg : litLen c t p = (33 + (c.esc p.esc).toNat, p.esc + 1) := by rw [litLen_eq, length, ite_eq_right (by omega)]
    rw [lg] at back d1 d2 d3
    dsimp only at back d1 d2 d3
    refine ent_litlong (r := { r with f0 := o.sh r.f0, f1 := o.sh r.f1 }) (top := top) (p := p) (m := u.m) E G.has (Hd.to rfl rfl) Ku (fun j hj => litv_far hj) (by omega) (by show _ ≤ (Ent.go b c 0 N p0).lit; omega) (by omega)
      (by show _ < (Ent.go b c 0 N p0).esc; omega) (fun x => ?_) (fun x w Rw Pw => halt (by omega) _ w u.m (by exact rfl) Rw ev Ku Pw) (fun x w L => ?_) _
      ⟨ax', cx', si', di', r10', r11', r12', f2', f3', dx', bx', r8', r9', f0', f1', f4', hg'⟩ h13 hP1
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
