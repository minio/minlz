import Minlz.Simd.Ent
import Minlz.Simd.Cont
import Minlz.Simd.AMD64.Match
/-! The AVX2 loops for SIMD blocks with a phrase book, and those for blocks whose dictionary's content is in a buffer of its own. These are the same loops: `rel` says
that there is a content, and the others are proved as if there were one of 0 bytes. They share with the plain AVX2 loops the parts from the literals to the first 32
bytes of a match. -/
namespace Minlz.Simd.AMD64
open Minlz.Asm
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {N top lim bk dir cl ct B : Nat} {m0 : Nat → Byte} {Q : St → Prop} {rel f d : Bool} {b : Ent.Book} {c : Chunk} {p0 : Pos} {F : Pos}

/-! ### Where things are -/
/-- What the slots have after the first instructions: `st`, the phrase book, the end less 96, to compare with as a signed number, and for the content the distance from
the output to it, and the position of its last byte. -/
structure Slots (W : World) (rel : Bool) (top lim bk dir cl ct B : Nat) : Prop where
  keep : ∀ g x y, W.keep g x y ↔ g 2 = W.tlo ∧ g 3 = bk ∧ g 4 = dir ∧ g 5 = lim ∧ (rel = true → x = (ct + 18446744073709551616 - B) % 18446744073709551616 ∧ y = cl - 1 ∧ g 7 = W.xlo)
  lim : (96 ≤ top ∧ lim + 96 = top) ∨ (top < 96 ∧ lim + 96 = 18446744073709551616 + top)
theorem Slots.at (S : Slots W rel top lim bk dir cl ct B) {s : St} (kp : W.keep s.slots s.f0 s.f1) : s.g 2 = W.tlo ∧ s.g 3 = bk ∧ s.g 4 = dir ∧ s.g 5 = lim ∧
    (rel = true → s.f0 = (ct + 18446744073709551616 - B) % 18446744073709551616 ∧ s.f1 = cl - 1 ∧ s.t2 = W.xlo) := (S.keep _ _ _).1 kp

/-! ### The listings -/
/-- The literals of an operation with differences, and what is added to them, which can be in the content. -/
def x0R (f : Bool) : L := .i (.ld 1 .r12 ⟨.dx, none, 0, 0, .x1⟩) :: .i (.ldy .x0 ⟨.cx, none, 0, 0, .x1⟩) :: .i (.mov .q .r13 (.r .r9)) ::
  if f then [.i (.mov .d .r14 (.i 32)), .i (.cmp .q .r13 (.r .r14)), .i (.csel .b .q .r13 .r14 .r13), .i (.cmp .q .r13 (.r .r10)), .i (.csel .a .q .r13 .r10 .r13),
    .i (.mov .q .r14 (.r .r10)), .i (.subs .r14 .r14 (.r .r13)), .i (.mov .q .r15 (.r .r14)), .i (.add .q .r15 .r15 (.r .f0)), .i (.mov .q .r13 (.r .f1)), .i (.subs .r13 .r13 (.r .r14)),
    .i (.csel .ae .q .r14 .r15 .r14), .i (.cmp .q .r13 (.i 31)), .jcc .b .dcross, .i (.ldy .x1 ⟨.ax, some .r14, 0, 0, .x1⟩), .jmp .dadd]
  else [.i (.cmp .q .r13 (.r .r10)), .i (.csel .a .q .r13 .r10 .r13), .i (.mov .q .r14 (.r .r10)), .i (.subs .r14 .r14 (.r .r13)), .i (.mov .q .bp (.r .r14)), .i (.add .q .bp .bp (.r .f0)),
    .i (.mov .q .r15 (.r .f1)), .i (.subs .r15 .r15 (.r .r14)), .i (.csel .ae .q .r14 .bp .r14), .i (.cmp .q .r15 (.i 31)), .jcc .b .dcross, .i (.cmp .q .r13 (.i 32)), .jcc .b .dpattern,
    .i (.ldy .x1 ⟨.ax, some .r14, 0, 0, .x1⟩), .jmp .dadd]
theorem ent_loop : ent rel f d .loop = .i (.cmp .q .r10 (.r (.g 5))) :: .jcc .gt .done :: if rel && d then x0R f else x0I f d (litI f true) := by cases rel <;> cases f <;> cases d <;> rfl
theorem ent_delta : HasDelta (ent false false true) (litI false true) := ⟨rfl, rfl⟩
theorem ent_litback : ent rel f d .litback = addI ++ (.i (.cmp .q .r12 (.i 136)) :: .jcc .ae .book :: (offI ++ endI f)) := by cases rel <;> cases f <;> cases d <;> rfl
def entAfter : L := [.i (.cmp .q .r12 (.i 33)), .jcc .e .long, .jmp .next]
theorem ent_clamp : HasClamp (ent rel f d) f := by
  constructor <;> cases f <;> first | (intro h; cases h; done) | (try intro _) <;> cases rel <;> cases d <;> rfl
theorem ent_match : HasMatch (ent false f d) f true entAfter := by
  constructor <;> cases f <;> first | (intro h; cases h; done) | (try intro _) <;> cases d <;> rfl

/-! ### Literals -/
section
variable {k t : Nat} {p : Pos} {m G : Nat → Byte}
theorem ent_litloop {n Z : Nat} (E : Env W A N F) (H : A.Has m0 c) (ks : Still W m0 m) (far : ∀ j, 32 ≤ j → G (B + p.len + j) = c.lits (p.lit + j)) (hB : W.lo ≤ B + p.len) (h1 : p.lit + Z ≤ F.lit + 64)
    (h2 : B + p.len + Z ≤ W.hi) (g : ∀ u, Long W B G A N k p t n Z m u → Run (ent rel f d) W Q (ent rel f d .litback) u) :
    ∀ (x q : Nat) (s : St), s.r14 = x → 0 < x → Long W B G A N k p t n q m s → q + 32 * x = Z → s.r15 = A.lit + p.lit + q → s.bp = p.len + q →
      Run (ent rel f d) W Q (ent rel f d .litloop) s := by
  intro x
  induction x with
  | zero => intro _ _ _ h; omega
  | succ x ih =>
  intro q s h14 _ L hx h15 hbp
  obtain ⟨⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩, r12, r13, hP, h32⟩ := L
  have ax : s.ax = B := ax
  have top := E.top; have room := E.room
  have bl := E.bnd (E.lit (A.lit + F.lit) 64 (by omega) (by omega)) (by decide)
  uc
  lits32
  dsimp only at *
  xs; xj h
  · exact ih (q + 32) _ (by dsimp only; omega) (by omega) ⟨⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩, r12, r13, hP.to (by omega), by omega⟩ (by omega) (by dsimp only; omega) (by dsimp only; omega)
  · exact .jmp (g _ ⟨⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩, r12, r13, hP.to (by omega), by omega⟩)

/-- Many literals: the loop stops before the operation if they end too close to `top`. -/
theorem ent_litlong (E : Env W A N F) (H : A.Has m0 c) (S : Slots W rel top lim bk dir cl ct B) (tb : top < 4611686018427387905) (ks : Still W m0 m)
    (far : ∀ j, 32 ≤ j → G (B + p.len + j) = c.lits (p.lit + j)) (hB : W.lo ≤ B + p.len)
    (h1 : p.lit + (33 + (c.esc p.esc).toNat) ≤ F.lit) (h2 : B + p.len ≤ W.hi) (h3 : p.esc < F.esc)
    (fit : p.len + (c.esc p.esc).toNat + 97 ≤ top → B + p.len + ((c.esc p.esc).toNat + 64) ≤ W.hi)
    (gd : top < p.len + (c.esc p.esc).toNat + 97 → ∀ u : St, Ag m u.m G (B + p.len) W.hi (B + p.len) → u.r10 = p.len → u.cx = A.lit + p.lit → u.dx = A.tok + k → u.r9 = p.last → W.keep u.slots u.f0 u.f1 →
      Run (ent rel f d) W Q (ent rel f d .done) u)
    (g : p.len + (c.esc p.esc).toNat + 97 ≤ top → ∀ u, Long W B G A N k p t (33 + (c.esc p.esc).toNat) (33 + (c.esc p.esc).toNat) m u → Run (ent rel f d) W Q (ent rel f d .litback) u)
    (s : St) (R : Regs (W.at B) A N k { p with ll := p.ll + t / 2 % 2 } s) (r12 : s.r12 = t)
    (hP : Ag m s.m G (B + p.len) W.hi (B + p.len + 32)) : Run (ent rel f d) W Q (ent rel f d .litlong) s := by
  obtain ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ := R
  have etop := E.top; have room := E.room
  have bl := E.bnd (E.lit (A.lit + F.lit) 64 (by omega) (by omega)) (by decide)
  have ge := E.esc (A.esc + p.esc) 1 (by omega) (by omega)
  have be := E.bnd ge (by decide)
  have b1 := (c.esc p.esc).isLt
  obtain ⟨s2, s3, s4, s5, _⟩ := S.at kp; have lm := S.lim
  have ea : s.ax = B := ax
  dsimp only at *
  uc
  x1
  xr (by rw [rt]; exact ge)
  rw [show s.rt = _ from rt, (ks.ag E hP hB (Nat.le_refl _)).le ge, le_one, H.esc]
  generalize (c.esc p.esc).toNat = b at *
  xs
  xj h
  · exact gd (by omega) _ (hP.to (by omega)) r10 cx dx r9 kp
  · have ht : p.len + b + 97 ≤ top := by omega
    have ft := fit ht
    xs
    refine .jmp (ent_litloop (n := 33 + b) (Z := 32 + 32 * ((b + 32) / 32)) E H ks far hB (by omega) (by omega) (fun u L => g ht u ⟨L.R, L.r12, L.r13, L.P.to (by omega), by omega⟩)
      ((b + 32) / 32) 32 _ (by om) (by omega)
      ⟨⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, by dsimp only; omega, kp⟩, r12, by dsimp only; omega, hP, by omega⟩ (by omega) ?_ ?_) <;> dsimp only <;> omega
end

/-! ### The end -/
/-- What holds at the end, and what a loop returns: how many operations it ran. It is about the output by positions. -/
abbrev Ended (W : World) (cl ct : Nat) (b : Ent.Book) (c : Chunk) (N top : Nat) (p0 : Pos) (m0 : Nat → Byte) (t : St) : Prop :=
  Ent.Final (W.virt cl) b c N top t.f2 p0 (vw W cl ct m0) (vw W cl ct t.m)

theorem ent_done {k : Nat} (st : W.thi = W.tlo + 32) (big : W.thi < 281474976710656) (hA : W.args 1 = A.lit ∧ W.args 2 = A.tok) (S : Slots W rel top lim bk dir cl ct B) (hk : A.tok + k < W64)
    (s : St) (dx : s.dx = A.tok + k) (cx : A.lit ≤ s.cx) (cb : s.cx < W64) (kp : W.keep s.slots s.f0 s.f1)
    (g : Ent.Final (W.virt cl) b c N top k p0 (vw W cl ct m0) (vw W cl ct (put (put (put s.m W.tlo 8 (byteOf s.r10)) (W.tlo + 8) 8 (byteOf (s.cx - A.lit))) (W.tlo + 16) 8 (byteOf s.r9)))) :
    Run (ent rel f d) W (Ended W cl ct b c N top p0 m0) (ent rel f d .done) s := by
  obtain ⟨s2, _⟩ := S.at kp
  rw [show ent rel f d .done = ent false false false .done by cases rel <;> cases f <;> cases d <;> rfl]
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
theorem ent_stop {k : Nat} (G : Ent.Given W A N top m0 b c p0 bk dir cl) (C : Cont W rel cl ct B) (S : Slots W rel top lim bk dir cl ct B) (hA : W.args 1 = A.lit ∧ W.args 2 = A.tok) (hk : k ≤ N) (why : k = N ∨ top < (Ent.go b c 0 (k + 1) p0).len + 128)
    (s : St) (o : Ent.Opds (W.virt cl) b c k p0 (vw W cl ct m0) (vw W cl ct s.m)) (room : (Ent.go b c 0 k p0).len ≤ W.hi - W.lo + cl) (r10 : s.r10 = (Ent.go b c 0 k p0).len)
    (cx : s.cx = A.lit + (Ent.go b c 0 k p0).lit) (dx : s.dx = A.tok + k) (r9 : s.r9 = (Ent.go b c 0 k p0).last) (kp : W.keep s.slots s.f0 s.f1) :
    Run (ent rel f d) W (Ended W cl ct b c N top p0 m0) (ent rel f d .done) s := by
  have E := G.env
  have dl := (C.lies E).dst
  have top := E.top; have base := C.base; have la := G.lasts hk; have l := (Ent.upto_le b c p0 hk).lit
  have bt := E.bnd (E.tok (A.tok + N) 8 (by omega) (by omega)) (by decide)
  have bl := E.bnd (E.lit (A.lit + (Ent.go b c 0 N p0).lit) 64 (by omega) (Nat.le_refl _)) (by decide)
  refine ent_done E.st top.2 hA S (by omega) s dx (by omega) (by omega) kp ?_
  exact o.fin rfl hk rfl (.inl (Nat.le_refl _)) (by dsimp only; omega) ⟨by omega, by omega, la.1⟩ vw_kept why
    (by rw [vw_puts (C.lies E), r10, r9, show s.cx - A.lit = (Ent.go b c 0 k p0).lit by omega])
end Minlz.Simd.AMD64
