import Minlz.Simd.ARM64.Parts
/-! The NEON loops of SIMD blocks: the literals of an operation. -/
namespace Minlz.Simd.ARM64
open Minlz.Asm
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {N : Nat} {F : Pos} {m0 : Nat → Byte} {Q : St → Prop} {ρ f d : Bool} {c : Chunk} {o : O} {b : St} {κ : Lab → L} {c' : L}

/-- All 32 bytes of a pair of registers. -/
theorem pair {P : Nat → Byte → Prop} {x y : Nat → Byte} (hx : ∀ j, j < 16 → P j (x j)) (hy : ∀ j, j < 16 → P (16 + j) (y j)) :
    ∀ j, j < 32 → P j (if j < 16 then x j else y (j - 16)) := by
  intro j hj; split
  · next h => exact hx j h
  · next h => have := hy (j - 16) (by omega); rwa [show 16 + (j - 16) = j by omega] at this
/-- What a load of two registers leaves is what is in memory. -/
theorem ld2_eq {m : Nat → Byte} {a j : Nat} : (if j < 16 then m (a + j) else m (a + 16 + (j - 16))) = m (a + j) := by
  split
  · rfl
  · congr 1; omega

/-- The literals after the first 32, of which `q` are written, from `m` on. The output, that begins at `B`, should be `G`. -/
structure Long (W : World) (B : Nat) (G : Nat → Byte) (A : Adrs) (b : St) (p : Pos) (t n q : Nat) (m : Nat → Byte) (s : St) : Prop where
  R : Regs (W.at B) A b { p with esc := p.esc + 1 } s
  r13 : s.r13 = t
  r14 : s.r14 = n
  P : Ag m s.m G (B + p.len) W.hi (B + p.len + q)
  q : 32 ≤ q

set_option hygiene false in
/-- A load of 32 literals, and its store. -/
macro "lits32" : tactic => `(tactic|
  (xr (E.lit _ _ (by omega) (by omega))
   x1
   refine Run.cutg (Ag.st hP ?_ ?_ ?_ ?_) ?_
   · omega
   · omega
   · omega
   · intro j hj; try dsimp only
     rw [ld2_eq]
     exact lit_at E H ks far hP (by omega) hj (by omega) (by omega) (by omega)
   intro m1 hP; try dsimp only))
/-- Two of them. -/
macro "lits64" : tactic => `(tactic| iterate 2 lits32)

theorem litloop_ok {t n : Nat} {p : Pos} {m : Nat → Byte} (E : Env W A N F) (H : A.Has m0 c) (k1 : Kept W m0 m) (h1 : p.lit + n ≤ F.lit) (h2 : p.len + n ≤ F.len)
    (g : ∀ u, Long W W.lo (lit W c p m) A b p t n n m u → Run (code ρ f d) W Q (code ρ f d (.litback o)) u) :
    ∀ (x q : Nat) (s : St), s.t1 = x → 0 < x → Long W W.lo (lit W c p m) A b p t n q m s → q + x = n → s.r15 = A.lit + p.lit + q → s.t2 = W.lo + p.len + q →
      Run (code ρ f d) W Q (code ρ f d (.litloop o)) s := by
  intro x
  induction x using Nat.strongRecOn with
  | _ x ih =>
  intro q s ht1 h0 L hx h15 h16
  obtain ⟨⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩, r13, r14, hP, h32⟩ := L
  have ks := E.still k1
  have far : ∀ j, 32 ≤ j → lit W c p m (W.lo + p.len + j) = c.lits (p.lit + j) := fun j h => by rw [lit_far (by omega)]; congr 2; omega
  have r10 : s.r10 = W.lo + p.len := r10
  have top := E.top; have room := E.room
  have bl := E.bnd (E.lit (A.lit + F.lit) 64 (by omega) (by omega)) (by decide)
  uc
  lits64
  xs; xj h
  · refine ih (x - 64) (by omega) (q + 64) _ ?_ (by omega) ⟨⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩, r13, r14, hP.to (by omega), by omega⟩ (by omega) ?_ ?_ <;>
      dsimp only <;> omega
  · exact .jmp (g _ ⟨⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩, r13, r14, hP.to (by omega), by omega⟩)

theorem litlong_ok {t : Nat} {p : Pos} {m : Nat → Byte} (E : Env W A N F) (H : A.Has m0 c) (k1 : Kept W m0 m) (h1 : p.lit + (33 + (c.esc p.esc).toNat) ≤ F.lit)
    (h2 : p.len + (33 + (c.esc p.esc).toNat) ≤ F.len) (h3 : p.esc < F.esc)
    (g : ∀ u, Long W W.lo (lit W c p m) A b p t (33 + (c.esc p.esc).toNat) (33 + (c.esc p.esc).toNat) m u → Run (code ρ f d) W Q (code ρ f d (.litback o)) u)
    (s : St) (R : Regs W A b p s) (r13 : s.r13 = t)
    (hP : Ag m s.m (lit W c p m) (W.lo + p.len) W.hi (W.lo + p.len + 32)) : Run (code ρ f d) W Q (code ρ f d (.litlong o)) s := by
  obtain ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R
  have ks := E.still k1
  have far : ∀ j, 32 ≤ j → lit W c p m (W.lo + p.len + j) = c.lits (p.lit + j) := fun j h => by rw [lit_far (by omega)]; congr 2; omega
  have top := E.top; have room := E.room
  have bl := E.bnd (E.lit (A.lit + F.lit) 64 (by omega) (by omega)) (by decide)
  have ge := E.esc (A.esc + p.esc) 1 (by omega) (by omega)
  have be := E.bnd ge (by decide)
  have b1 := (c.esc p.esc).isLt
  uc
  xr (by rw [di]; exact ge)
  rw [show le s.m s.di 1 = (c.esc p.esc).toNat by rw [di, E.le (k1.trans (hP.kept (by omega) (Nat.le_refl _))) ge, le_one, H.esc]]
  generalize (c.esc p.esc).toNat = b at *
  x1
  lits64
  xs; xj h
  · exact g _ ⟨⟨ax, cx, si, by dsimp only; omega, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩, r13, by dsimp only; omega, hP.to (by omega), by omega⟩
  · xs
    refine .jmp (litloop_ok (n := 33 + b) E H k1 h1 h2 g (b - 63) 96 _ ?_ (by omega)
      ⟨⟨ax, cx, si, by dsimp only; omega, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩, r13, by dsimp only; omega, hP.to (by omega), by omega⟩ (by omega) ?_ ?_) <;> dsimp only <;> omega

/-- From where the first 32 literals are in `x0` and `x1`. -/
def finI (o : O) : L := [.i (.cmp .q .r14 (.i 33)), .jcc .e (.litlong o), .jmp (.litback o)]
def litI (o : O) : L := .i (.st2 ⟨.r10, none, 0, 0, .x1⟩ .x0 .x1) :: (lenI o ++ finI o)
/-- The first 32 literals, and the code of how many there are. -/
theorem first_ok {v B : Nat} {p : Pos} {s : St} {G : Nat → Byte} (E : Env W A N F) (l1 : W.lo ≤ B + p.len) (l2 : B + p.len + 32 ≤ W.hi)
    (R : Regs (W.at B) A b p s) (hx : ∀ j, j < 32 → (if j < 16 then s.x0 j else s.x1 (j - 16)) = G (B + p.len + j)) (hb : bt b.f1 o.num = v)
    (g : ∀ u : St, Regs (W.at B) A { b with f1 := o.sh b.f1 } p u → u.r13 = s.r13 → u.r14 = v →
      Ag s.m u.m G (B + p.len) W.hi (B + p.len + 32) → Run κ W Q (finI o) u) :
    Run κ W Q (litI o) s := by
  have ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R
  have r10' : s.r10 = B + p.len := r10
  have top := E.top; have room := E.room
  unfold litI
  have hP : Ag s.m s.m G (B + p.len) W.hi (B + p.len) := .start
  x1
  refine Run.cutg (Ag.st hP ?_ ?_ ?_ ?_) ?_
  · omega
  · omega
  · omega
  · intro j hj; rw [hx j hj]; congr 1; omega
  intro m1 hP'
  have hP1 := hP'.to (q' := B + p.len + 32) (by omega)
  refine len_ok (v := v) (by dsimp only; rw [f1]; exact hb) fun a x z cf l ea eb => ?_
  dsimp only at eb ⊢
  rw [f1] at eb
  exact g _ ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, eb, f4, hg⟩ rfl ea hP1
theorem lit_ok {k t : Nat} {p : Pos} {s : St} (E : Env W A N F) (H : A.Has m0 c) (C : Cur c N F k p) (ht : (c.tok k).toNat = t) (r13 : s.r13 = t)
    (R : Regs W A b p s) (hx : ∀ j, j < 32 → (if j < 16 then s.x0 j else s.x1 (j - 16)) = lit W c p s.m (W.lo + p.len + j)) (K : Kept W m0 s.m)
    (hb : bt b.f1 o.num = llc c t p)
    (g : ∀ u : St, Regs W A { b with f1 := o.sh b.f1 } { litd c t p with lit := p.lit, len := p.len } u → u.r13 = t → u.r14 = (litLen c t p).1 →
      Ag s.m u.m (lit W c p s.m) (W.lo + p.len) W.hi (W.lo + p.len + (litLen c t p).1) → Run (code ρ f d) W Q (code ρ f d (.litback o)) u) :
    Run (code ρ f d) W Q (litI o) s := by
  have l3 := C.le.lit; have l4 := C.le.len; have l5 := C.le.esc
  have l6 : (litLen c t p).2 ≤ (matchLen c t p).2 := length_le ..
  simp only [adv, ht] at l3 l4 l5
  have l33 : llc c t p ≤ 33 := by
    unfold llc; split
    · next q => exact (C.good.ll (by rw [ht]; exact q)).2
    · omega
  have top := E.top; have room := E.room
  refine first_ok (v := llc c t p) E (by omega) (by omega) R hx hb fun u R' u13 ea hP1 => ?_
  have R' : Regs W A { b with f1 := o.sh b.f1 } p u := R'
  have r13 := u13.trans r13
  have ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R'
  unfold finI
  x1; xj h
  · have q : llc c t p = 33 := by omega
    have lg : litLen c t p = (33 + (c.esc p.esc).toNat, p.esc + 1) := by rw [litLen_eq, length, ite_eq_right (by omega)]
    rw [lg] at l3 l4 l6; dsimp only at l3 l4 l6
    refine litlong_ok (b := { b with f1 := o.sh b.f1 }) (p := p) (m := s.m) E H K (by omega) (by omega) (by omega) (fun u L => ?_) _
      ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ r13 hP1
    exact g u (L.R.pos (by simp [litd, lg])) L.r13 (by rw [lg]; exact L.r14) (by rw [lg]; exact L.P)
  · have sh : litLen c t p = (llc c t p, p.esc) := by rw [litLen_eq, length, ite_eq_left (by omega)]
    refine .jmp ?_
    exact g _ ⟨ax, cx, si, by simp only [litd, sh]; exact di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ r13 (by rw [sh]; exact ea) (hP1.to (by rw [sh]; dsimp only; omega))

/-! ### From the beginning of an operation -/
/-- Row `x` of the second table, to `x4` and `x5`; `r` is used for where it is. -/
def rowI (e : Bool) (r x : R) : L := (if e then [.i (.glob r 1), .i (.adds r r x 5)] else [.i (.adds r .f3 x 5)]) ++ [.i (.ld2 .x4 .x5 ⟨r, none, 0, 0, .x1⟩)]
theorem row_ok {e : Bool} {r x : R} {v : Nat} {s : St} (hr : r = .t1 ∧ (x = .r11 ∨ x = .t2) ∨ r = .t2 ∧ (x = .r11 ∨ x = .t1)) (E : Env W A N F) (T : Tabs W m0) (hx : s.get x = v) (hv : v ≤ 32)
    (h3 : e = false → s.f3 = W.glob 1)
    (g : ∀ u1 u2 z cf l, (r = .t2 → u1 = s.t1) → Run κ W Q c' { s with t1 := u1, t2 := u2, zf := z, cf := cf, lf := l, x4 := fun j => s.m (W.glob 1 + v * 32 + j), x5 := fun j => s.m (W.glob 1 + v * 32 + 16 + j) }) :
    Run κ W Q (rowI e r x ++ c') s := by
  have gp := T.pat v hv
  have bp := E.bnd gp (by decide)
  rw [Nat.mul_comm] at gp bp
  rcases hr with ⟨rfl, rfl | rfl⟩ | ⟨rfl, rfl | rfl⟩ <;> cases e
  all_goals
    dsimp only [St.get] at hx
    subst hx
    try rw [← h3 rfl] at gp bp g
    simp only [rowI, ite_true, ite_false, Bool.false_eq_true, List.cons_append, List.nil_append]
    x1
    try x1
    xr (by exact gp)
    exact g _ _ _ _ _ fun h => by first | rfl | cases h

/-! ### From the beginning of an operation -/
/-- The literals, and if they are differences the bytes that they are added to. -/
def addsI (f : Bool) (o : O) : L := if f then .i (.vadd .x0 .x0 .x2) :: .i (.vadd .x1 .x1 .x3) :: litI o
  else [.i (.cmp .q .t1 (.i 32)), .jcc .b (.dpattern o), .i (.vadd .x0 .x0 .x2), .i (.vadd .x1 .x1 .x3), .jmp (.dstore o)]
def srcI (e f : Bool) : L := if f then (if e then [.i (.sub .t2 .r10 (.r .ax)), .i (.mov .q .t1 (.i 32))] else [.i (.sub .t2 .r10 (.r .ax))]) ++
    [.i (.cmp .q .r11 (.i 32)), .i (.csel .ae .q .t1 .r11 (if e then .t1 else .g 4)), .i (.cmp .q .t1 (.r .t2)), .i (.csel .a .q .t1 .t2 .t1)]
  else [.i (.sub .t2 .r10 (.r .ax)), .i (.cmp .q .r11 (.r .t2)), .i (.csel .b .q .t1 .r11 .t2)]
def opI (e f d : Bool) (o : O) : L := tokI o ++ (.i (.ld2 .x0 .x1 ⟨.cx, none, 0, 0, .x1⟩) ::
  if d then srcI e f ++ (.i (.sub .r15 .r10 (.r .t1)) :: .i (.ld2 .x2 .x3 ⟨.r15, none, 0, 0, .x1⟩) :: if e then [.jmp (.dloaded o)] else addsI f o) else litI o)
/-- The blocks for the differences. -/
structure HasDelta (κ : Lab → L) (e f : Bool) (o : O) : Prop where
  dloaded : e = true → κ (.dloaded o) = addsI f o
  dstore : f = false → κ (.dstore o) = litI o
  dpattern : f = false → κ (.dpattern o) = rowI e .t2 .t1 ++ [.i (.tbl (.v 0) .x2 .x3 .x4), .i (.tbl (.v 1) .x2 .x3 .x5), .i (.vadd .x0 .x0 (.v 0)), .i (.vadd .x1 .x1 (.v 1)), .jmp (.dstore o)]
theorem hasDelta (ρ f o) : HasDelta (code ρ f true) false f o := by
  constructor
  · intro h; cases h
  all_goals intro h; subst h; cases ρ <;> cases o <;> rfl
theorem op_eq (f d) : code ρ f d (.op o) = opI false f d o := by cases f <;> cases d <;> cases o <;> rfl

/-- What the loop knows between two operations. -/
structure At (W : World) (A : Adrs) (b : St) (m0 : Nat → Byte) (d : Bool) (p : Pos) (s : St) : Prop where
  R : Regs W A b p s
  K : Kept W m0 s.m
  last : p.last < W64 ∧ 0 < p.last
  zero : d = true → p.len = 0 → s.m W.lo = 0
theorem ix_low {r j : Nat} (h : j < r) : ix r j = j := by rw [ix, ite_eq_right (by omega), Nat.mod_eq_of_lt h]
theorem sh16 {a j : Nat} (h : ¬ j < 16) : a + 16 + (j - 16) = a + j := by omega
/-- What is picked by a row of the table from the 32 bytes in `x` and `y`. -/
theorem picked {x y V : Nat → Byte} {r j : Nat} {T : Byte} (hv : ∀ j, j < 32 → (if j < 16 then x j else y (j - 16)) = V j) (h : T.toNat = ix r j) (hj : j < 32) :
    (if T.toNat < 16 then x T.toNat else if T.toNat < 32 then y (T.toNat - 16) else 0) = V (ix r j) := by
  have : ix r j < 32 := by
    unfold ix; split
    · omega
    · exact Nat.lt_of_le_of_lt (Nat.mod_le ..) hj
  rw [h, ← hv _ this]
  by_cases q : ix r j < 16
  · rw [ite_eq_left q, ite_eq_left q]
  · rw [ite_eq_right q, ite_eq_left this, ite_eq_right q]
/-- And from those at `S`. -/
theorem tbl_val {m : Nat → Byte} {S r j : Nat} {T : Byte} (h : T.toNat = ix r j) (hj : j < 32) :
    (if T.toNat < 16 then m (S + T.toNat) else if T.toNat < 32 then m (S + 16 + (T.toNat - 16)) else 0) = m (S + ix r j) :=
  picked (x := fun j => m (S + j)) (y := fun j => m (S + 16 + j)) (V := fun j => m (S + j)) (fun _ _ => ld2_eq) h hj

theorem if_lt {a b : Nat} : (if some (decide (a < b)) = some true then a else b) = min a b := by simp only [Option.some.injEq, decide_eq_true_eq]; split <;> omega
theorem if_ge {a b : Nat} : (if some (!decide (a < b)) = some true then a else b) = max a b := by simp only [Option.some.injEq, Bool.not_eq_true', decide_eq_false_iff_not]; split <;> omega
theorem if_gt {a b : Nat} : (if some (!(decide (a < b) || decide (a = b))) = some true then b else a) = min a b := by
  simp only [Option.some.injEq, Bool.not_eq_true', Bool.or_eq_false_iff, decide_eq_false_iff_not]; split <;> omega

/-- The token of an operation, and its first 32 literals as they are in the chunk. -/
theorem lits_ok {t B : Nat} {p : Pos} {s : St} (E : Env W A N F) (H : A.Has m0 c) (l3 : p.lit ≤ F.lit) (R : Regs (W.at B) A b p s) (K : Still W m0 s.m) (h0 : bt b.f0 o.num = t)
    (g : ∀ u : St, Regs (W.at B) A { b with f0 := o.sh b.f0 } p u → u.r13 = t → u.m = s.m → (∀ j, j < 32 → (if j < 16 then u.x0 j else u.x1 (j - 16)) = c.lits (p.lit + j)) → Run κ W Q c' u) :
    Run κ W Q (tokI o ++ (.i (.ld2 .x0 .x1 ⟨.cx, none, 0, 0, .x1⟩) :: c')) s := by
  have ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R
  have gl := E.lit (A.lit + p.lit) 32 (by omega) (by omega)
  have bl := E.bnd gl (by decide)
  refine tok_ok (v := t) (by rw [f0]; exact h0) fun a x zf cf l ea eb => ?_
  rw [f0] at eb
  xr (by rw [cx]; exact gl)
  refine g _ ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, eb, f1, f4, hg⟩ ea rfl fun j hj => ?_
  dsimp only
  rw [ld2_eq, cx, K.byte gl hj, Nat.add_assoc, H.lit]

/-- How far back the bytes are that are added to the literals. -/
theorem srcI_ok {e : Bool} {B : Nat} {p : Pos} {s : St} (hb : B + p.len < W64) (R : Regs (W.at B) A b p s) (h4 : e = false → f = true → b.g 4 = 32)
    (g : ∀ x z cf l, Run κ W Q c' { s with t1 := min (if f then max p.last 32 else p.last) p.len, t2 := x, zf := z, cf := cf, lf := l }) : Run κ W Q (srcI e f ++ c') s := by
  have ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R
  have ax : s.ax = B := ax
  have r10 : s.r10 = B + p.len := r10
  rw [← r11] at g
  cases f with
  | true =>
    simp only [ite_true] at g
    cases e with
    | true =>
      simp only [srcI, ite_true, List.cons_append, List.nil_append]
      iterate 4 x1
      simp only [holds, Option.map_some, if_ge]
      iterate 2 x1
      simp only [holds, Option.bind_some, Option.map_some, if_gt]
      rw [show s.r10 - s.ax = p.len by omega]
      exact g _ _ _ _
    | false =>
      simp only [srcI, ite_true, ite_false, Bool.false_eq_true, List.cons_append, List.nil_append]
      iterate 3 x1
      rw [show s.g 4 = 32 by rw [hg]; exact h4 rfl rfl]
      simp only [holds, Option.map_some, if_ge]
      iterate 2 x1
      simp only [holds, Option.bind_some, Option.map_some, if_gt]
      rw [show s.r10 - s.ax = p.len by omega]
      exact g _ _ _ _
  | false =>
    simp only [Bool.false_eq_true, ite_false] at g
    simp only [srcI, ite_true, ite_false, Bool.false_eq_true, List.cons_append, List.nil_append]
    iterate 3 x1
    simp only [holds, if_lt]
    rw [show s.r10 - s.ax = p.len by omega]
    exact g _ _ _ _

/-- The bytes from `r` back are in `x2` and `x3`. They are added to the literals, by a row of the table if they overlap them. -/
theorem adds_ok {e : Bool} {r : Nat} {u : St} {V : Nat → Byte} (B : HasDelta κ e f o) (E : Env W A N F) (T : Tabs W m0) (K : Still W m0 u.m) (ut1 : u.t1 = r) (h32 : f = true → 32 ≤ r) (f3 : e = false → u.f3 = W.glob 1)
    (hv : ∀ j, j < 32 → (if j < 16 then u.x2 j else u.x3 (j - 16)) = V j)
    (fin : ∀ y0 y1 y4 y5 v' a1 a2 z cf l, (∀ j, j < 32 → (if j < 16 then y0 j else y1 (j - 16)) = (if j < 16 then u.x0 j else u.x1 (j - 16)) + V (ix r j)) →
      Run κ W Q (litI o) { u with x0 := y0, x1 := y1, x4 := y4, x5 := y5, v := v', t1 := a1, t2 := a2, zf := z, cf := cf, lf := l }) : Run κ W Q (addsI f o) u := by
  -- Rows of 32 or more are the bytes as they are.
  have far : ∀ j, j < 32 → 32 ≤ r → (if j < 16 then u.x0 j + u.x2 j else u.x1 (j - 16) + u.x3 (j - 16)) = (if j < 16 then u.x0 j else u.x1 (j - 16)) + V (ix r j) := fun j hj h => by
    rw [ix_low (by omega), ← hv j hj]; split <;> rfl
  cases f with
  | true =>
    have h32 := h32 rfl
    simp only [addsI, ite_true]
    iterate 2 x1
    exact fin _ _ _ _ _ _ _ _ _ _ fun j hj => far j hj h32
  | false =>
    simp only [addsI, Bool.false_eq_true, ite_false]
    x1; xj h
    · rw [B.dpattern rfl]
      refine row_ok (v := r) (.inr ⟨rfl, .inr rfl⟩) E T ut1 (by omega) f3 fun a1 a2 z1 z2 z3 _ => ?_
      iterate 4 x1
      refine .jmp ?_
      rw [B.dstore rfl]
      refine fin _ _ _ _ _ _ _ _ _ _ fun j hj => ?_
      have gp := T.pat r (by omega)
      have et : ∀ i, i < 32 → (u.m (W.glob 1 + r * 32 + i)).toNat = ix r i := fun i hi => by
        rw [Nat.mul_comm, K.byte gp hi]; exact T.patv r i (by omega) hi
      simp only [ite_true, show ((0 : Fin 26) = 1) = False from by decide, ite_false]
      by_cases q : j < 16
      · rw [ite_eq_left q, ite_eq_left q]; exact congrArg _ (picked hv (et j hj) hj)
      · rw [ite_eq_right q, ite_eq_right q]; exact congrArg _ (picked hv (by rw [sh16 q]; exact et j hj) hj)
    · xs
      refine .jmp ?_
      rw [B.dstore rfl]
      exact fin _ _ _ _ _ _ _ _ _ _ fun j hj => far j hj (by omega)

/-- To where the first 32 literals are in `x0` and `x1`. -/
theorem load_ok {e : Bool} {t : Nat} {p : Pos} {s : St} (B : d = true → HasDelta κ e f o) (E : Env W A N F) (H : A.Has m0 c) (T : Tabs W m0) (l3 : p.lit ≤ F.lit) (l4 : p.len ≤ F.len)
    (R : Regs W A b p s) (K : Still W m0 s.m) (hl : p.last < W64 ∧ 0 < p.last) (z : d = true → p.len = 0 → s.m W.lo = 0) (hd : c.delta = d) (hf : c.flat = f) (h32 : f = true → 32 ≤ p.len) (hc : Cst e f d W b)
    (h0 : bt b.f0 o.num = t)
    (fin : ∀ u : St, Regs W A { b with f0 := o.sh b.f0 } p u → u.r13 = t → u.m = s.m →
      (∀ j, j < 32 → (if j < 16 then u.x0 j else u.x1 (j - 16)) = lit W c p s.m (W.lo + p.len + j)) → Run κ W Q (litI o) u) :
    Run κ W Q (opI e f d o) s := by
  have top := E.top; have room := E.room
  unfold opI
  refine lits_ok E H l3 R K h0 fun u R' u13 um ux => ?_
  have R' : Regs W A { b with f0 := o.sh b.f0 } p u := R'
  cases d with
  | false =>
    simp only [Bool.false_eq_true, ite_false]
    refine fin u R' u13 um fun j hj => ?_
    rw [ux j hj, lit, Nat.add_sub_cancel_left, refm, ite_eq_left (.inl hd)]; simp
  | true =>
    have B := B rfl
    have z := z rfl
    have ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R'
    simp only [ite_true]
    refine srcI_ok (B := W.lo) (by omega) R' (fun x y => hc.g4 x y rfl) fun a z1 z2 z3 => ?_
    have hr : min (if f then max p.last 32 else p.last) p.len = min (if c.flat then max p.last 32 else p.last) p.len := by rw [hf]
    have h32' : f = true → 32 ≤ min (if f then max p.last 32 else p.last) p.len := fun x => by have := h32 x; rw [x]; simp only [ite_true]; omega
    have hr1 : min (if f then max p.last 32 else p.last) p.len ≤ p.len := Nat.min_le_right ..
    generalize min (if f then max p.last 32 else p.last) p.len = r at *
    iterate 2 x1
    have q : ∀ v : St, v = { u with r15 := v.r15, t1 := r, t2 := v.t2, x2 := v.x2, x3 := v.x3, zf := v.zf, cf := v.cf, lf := v.lf } → v.x2 = (fun j => u.m (u.r10 - r + j)) → v.x3 = (fun j => u.m (u.r10 - r + 16 + j)) →
        Run κ W Q (addsI f o) v := fun v h h2 h3 => by
      have e0 : v.x0 = u.x0 := by rw [h]
      have e1 : v.x1 = u.x1 := by rw [h]
      have em : v.m = s.m := by rw [h]; exact um
      refine adds_ok (r := r) (V := fun j => s.m (W.lo + p.len - r + j)) B E T (em ▸ K) (by rw [h]) h32' (fun x => by rw [h]; exact f3.trans (hc.f3 x)) (fun j hj => ?_) fun y0 y1 y4 y5 v' a1 a2 z1 z2 z3 hy => ?_
      · rw [h2, h3, um, r10]; exact ld2_eq
      · refine fin _ (by rw [h]; exact ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩) (by rw [h]; exact u13) em fun j hj => ?_
        rw [hy j hj, e0, e1, ux j hj, lit, Nat.add_sub_cancel_left, refm_ix hd hr hl.2 z hj]
    cases e with
    | true => simp only [ite_true]; refine .jmp ?_; rw [B.dloaded rfl]; exact q _ rfl rfl rfl
    | false => exact q _ rfl rfl rfl
theorem start_ok {k t : Nat} {p : Pos} {s : St} (E : Env W A N F) (H : A.Has m0 c) (T : Tabs W m0) (C : Cur c N F k p) (ht : (c.tok k).toNat = t)
    (S : At W A b m0 d p s) (hd : c.delta = d) (hf : c.flat = f) (h32 : f = true → 32 ≤ p.len) (hc : Cst false f d W b)
    (h0 : bt b.f0 o.num = t) (hb : bt b.f1 o.num = llc c t p)
    (g : ∀ u : St, Regs W A { b with f0 := o.sh b.f0, f1 := o.sh b.f1 } { litd c t p with lit := p.lit, len := p.len } u → u.r13 = t → u.r14 = (litLen c t p).1 →
      Ag s.m u.m (lit W c p s.m) (W.lo + p.len) W.hi (W.lo + p.len + (litLen c t p).1) → Run (code ρ f d) W Q (code ρ f d (.litback o)) u) :
    Run (code ρ f d) W Q (code ρ f d (.op o)) s := by
  have l := (Minlz.Simd.adv_le c (c.tok k).toNat p)
  have K := S.K
  rw [op_eq]
  refine load_ok (fun x => by subst x; exact hasDelta ρ f o) E H T (Nat.le_trans l.lit C.le.lit) (Nat.le_trans l.len C.le.len) S.R (E.still S.K) S.last S.zero hd hf h32 hc h0 fun u R' u13 um ux => ?_
  exact lit_ok (b := { b with f0 := o.sh b.f0 }) E H C ht u13 R' (um ▸ ux) (um ▸ K) hb (um ▸ g)
end Minlz.Simd.ARM64
