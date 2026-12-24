import Minlz.Simd.ARM64.Parts
/-! The NEON loops of SIMD blocks: the literals of an operation. -/
namespace Minlz.Simd.ARM64
open Minlz.Asm
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {N : Nat} {F : Pos} {m0 : Nat → Byte} {Q : St → Prop} {ρ f d : Bool} {c : Chunk} {o : O} {b : St}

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

/-- The literals after the first 32, of which `q` are written, from `m` on. -/
structure Long (W : World) (A : Adrs) (b : St) (c : Chunk) (p : Pos) (t n q : Nat) (m : Nat → Byte) (s : St) : Prop where
  R : Regs W A b { p with esc := p.esc + 1 } s
  r13 : s.r13 = t
  r14 : s.r14 = n
  P : Ag m s.m (lit W c p m) (W.lo + p.len) W.hi (W.lo + p.len + q)
  q : 32 ≤ q

set_option hygiene false in
/-- Two loads of 32 literals, and their stores. -/
macro "lits64" : tactic => `(tactic|
  (iterate 2
    xr (E.lit _ _ (by omega) (by omega))
    x1
    refine Run.cutg (Ag.st hP ?_ ?_ ?_ ?_) ?_
    · omega
    · omega
    · omega
    · intro j hj; try dsimp only
      rw [ld2_eq, lit_far (by omega)]
      refine ((k1.trans (hP.kept (by omega) (Nat.le_refl _))) _ ?_ ?_).trans ?_ <;> first
        | (have := E.sep _ _ (E.lit (A.lit + p.lit + 32) (F.lit + 32 - p.lit) (by omega) (by omega)) (by omega); omega)
        | (rw [← H.lit]; congr 1; omega)
    intro m1 hP; try dsimp only))

theorem litloop_ok {t n : Nat} {p : Pos} {m : Nat → Byte} (E : Env W A N F) (H : A.Has m0 c) (k1 : Kept W m0 m) (h1 : p.lit + n ≤ F.lit) (h2 : p.len + n ≤ F.len)
    (g : ∀ u, Long W A b c p t n n m u → Run (code ρ f d) W Q (code ρ f d (.litback o)) u) :
    ∀ (x q : Nat) (s : St), s.t1 = x → 0 < x → Long W A b c p t n q m s → q + x = n → s.r15 = A.lit + p.lit + q → s.t2 = W.lo + p.len + q →
      Run (code ρ f d) W Q (code ρ f d (.litloop o)) s := by
  intro x
  induction x using Nat.strongRecOn with
  | _ x ih =>
  intro q s ht1 h0 L hx h15 h16
  obtain ⟨⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩, r13, r14, hP, h32⟩ := L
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
    (g : ∀ u, Long W A b c p t (33 + (c.esc p.esc).toNat) (33 + (c.esc p.esc).toNat) m u → Run (code ρ f d) W Q (code ρ f d (.litback o)) u)
    (s : St) (R : Regs W A b p s) (r13 : s.r13 = t)
    (hP : Ag m s.m (lit W c p m) (W.lo + p.len) W.hi (W.lo + p.len + 32)) : Run (code ρ f d) W Q (code ρ f d (.litlong o)) s := by
  obtain ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R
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
def litI (o : O) : L := .i (.st2 ⟨.r10, none, 0, 0, .x1⟩ .x0 .x1) :: (lenI o ++ [.i (.cmp .q .r14 (.i 33)), .jcc .e (.litlong o), .jmp (.litback o)])
theorem lit_ok {k t : Nat} {p : Pos} {s : St} (E : Env W A N F) (H : A.Has m0 c) (C : Cur c N F k p) (ht : (c.tok k).toNat = t) (r13 : s.r13 = t)
    (R : Regs W A b p s) (hx : ∀ j, j < 32 → (if j < 16 then s.x0 j else s.x1 (j - 16)) = lit W c p s.m (W.lo + p.len + j)) (K : Kept W m0 s.m)
    (hb : bt b.f1 o.num = llc c t p)
    (g : ∀ u : St, Regs W A { b with f1 := o.sh b.f1 } { litd c t p with lit := p.lit, len := p.len } u → u.r13 = t → u.r14 = (litLen c t p).1 →
      Ag s.m u.m (lit W c p s.m) (W.lo + p.len) W.hi (W.lo + p.len + (litLen c t p).1) → Run (code ρ f d) W Q (code ρ f d (.litback o)) u) :
    Run (code ρ f d) W Q (litI o) s := by
  have ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R
  have top := E.top; have room := E.room
  have l3 := C.le.lit; have l4 := C.le.len; have l5 := C.le.esc
  have l6 : (litLen c t p).2 ≤ (matchLen c t p).2 := length_le ..
  simp only [adv, ht] at l3 l4 l5
  have l33 : llc c t p ≤ 33 := by
    unfold llc; split
    · next q => exact (C.good.ll (by rw [ht]; exact q)).2
    · omega
  unfold litI
  have hP : Ag s.m s.m (lit W c p s.m) (W.lo + p.len) W.hi (W.lo + p.len) := .start
  x1
  refine Run.cutg (Ag.st hP ?_ ?_ ?_ ?_) ?_
  · omega
  · omega
  · omega
  · intro j hj; rw [hx j hj]; congr 1; omega
  intro m1 hP'
  have hP1 := hP'.to (q' := W.lo + p.len + 32) (by omega)
  refine len_ok (v := llc c t p) (by dsimp only; rw [f1]; exact hb) fun a x z cf l ea eb => ?_
  dsimp only at eb ⊢
  rw [f1] at eb
  x1; xj h
  · have q : llc c t p = 33 := by omega
    have lg : litLen c t p = (33 + (c.esc p.esc).toNat, p.esc + 1) := by rw [litLen_eq, length, ite_eq_right (by omega)]
    rw [lg] at l3 l4 l6; dsimp only at l3 l4 l6
    refine litlong_ok (b := { b with f1 := o.sh b.f1 }) (p := p) (m := s.m) E H K (by omega) (by omega) (by omega) (fun u L => ?_) _
      ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, eb, f4, hg⟩ r13 hP1
    exact g u (L.R.pos (by simp [litd, lg])) L.r13 (by rw [lg]; exact L.r14) (by rw [lg]; exact L.P)
  · have sh : litLen c t p = (llc c t p, p.esc) := by rw [litLen_eq, length, ite_eq_left (by omega)]
    refine .jmp ?_
    exact g _ ⟨ax, cx, si, by simp only [litd, sh]; exact di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, eb, f4, hg⟩ r13 (by rw [sh]; exact ea) (hP1.to (by rw [sh]; dsimp only; omega))

/-! ### From the beginning of an operation -/
theorem op_plain (f) : code ρ f false (.op o) = tokI o ++ (.i (.ld2 .x0 .x1 ⟨.cx, none, 0, 0, .x1⟩) :: litI o) := by cases f <;> cases o <;> rfl
theorem op_delta : code ρ false true (.op o) = tokI o ++ [.i (.ld2 .x0 .x1 ⟨.cx, none, 0, 0, .x1⟩), .i (.sub .t2 .r10 (.r .ax)), .i (.cmp .q .r11 (.r .t2)),
    .i (.csel .b .q .t1 .r11 .t2), .i (.sub .r15 .r10 (.r .t1)), .i (.ld2 .x2 .x3 ⟨.r15, none, 0, 0, .x1⟩), .i (.cmp .q .t1 (.i 32)), .jcc .b (.dpattern o),
    .i (.vadd .x0 .x0 .x2), .i (.vadd .x1 .x1 .x3), .jmp (.dstore o)] := by cases o <;> rfl
theorem dstore_eq : code ρ false true (.dstore o) = litI o := by cases o <;> rfl
theorem op_flat_delta : code ρ true true (.op o) = tokI o ++ ([.i (.ld2 .x0 .x1 ⟨.cx, none, 0, 0, .x1⟩), .i (.sub .t2 .r10 (.r .ax)), .i (.cmp .q .r11 (.i 32)),
    .i (.csel .ae .q .t1 .r11 (.g 4)), .i (.cmp .q .t1 (.r .t2)), .i (.csel .a .q .t1 .t2 .t1), .i (.sub .r15 .r10 (.r .t1)), .i (.ld2 .x2 .x3 ⟨.r15, none, 0, 0, .x1⟩),
    .i (.vadd .x0 .x0 .x2), .i (.vadd .x1 .x1 .x3)] ++ litI o) := by cases o <;> rfl

/-- What the loop knows between two operations. -/
structure At (W : World) (A : Adrs) (b : St) (m0 : Nat → Byte) (d : Bool) (p : Pos) (s : St) : Prop where
  R : Regs W A b p s
  K : Kept W m0 s.m
  last : p.last < W64 ∧ 0 < p.last
  zero : d = true → p.len = 0 → s.m W.lo = 0
theorem ix_low {r j : Nat} (h : j < r) : ix r j = j := by rw [ix, ite_eq_right (by omega), Nat.mod_eq_of_lt h]
theorem sh16 {a j : Nat} (h : ¬ j < 16) : a + 16 + (j - 16) = a + j := by omega
/-- What is picked by a row of the table from the 32 bytes at `S`. -/
theorem tbl_val {m : Nat → Byte} {S r j : Nat} {T : Byte} (h : T.toNat = ix r j) (hj : j < 32) :
    (if T.toNat < 16 then m (S + T.toNat) else if T.toNat < 32 then m (S + 16 + (T.toNat - 16)) else 0) = m (S + ix r j) := by
  have : ix r j < 32 := by
    unfold ix; split
    · omega
    · exact Nat.lt_of_le_of_lt (Nat.mod_le ..) hj
  rw [h]
  by_cases q : ix r j < 16
  · rw [ite_eq_left q]
  · rw [ite_eq_right q, ite_eq_left this, sh16 q]

theorem if_lt {a b : Nat} : (if some (decide (a < b)) = some true then a else b) = min a b := by simp only [Option.some.injEq, decide_eq_true_eq]; split <;> omega
theorem if_ge {a b : Nat} : (if some (!decide (a < b)) = some true then a else b) = max a b := by simp only [Option.some.injEq, Bool.not_eq_true', decide_eq_false_iff_not]; split <;> omega
theorem if_gt {a b : Nat} : (if some (!(decide (a < b) || decide (a = b))) = some true then b else a) = min a b := by
  simp only [Option.some.injEq, Bool.not_eq_true', Bool.or_eq_false_iff, decide_eq_false_iff_not]; split <;> omega

theorem start_ok {k t : Nat} {p : Pos} {s : St} (E : Env W A N F) (H : A.Has m0 c) (T : Tabs W m0) (C : Cur c N F k p) (ht : (c.tok k).toNat = t)
    (S : At W A b m0 d p s) (hd : c.delta = d) (hf : c.flat = f) (h32 : f = true → 32 ≤ p.len) (hc : f = true → d = true → b.g 4 = 32)
    (h0 : bt b.f0 o.num = t) (hb : bt b.f1 o.num = llc c t p)
    (g : ∀ u : St, Regs W A { b with f0 := o.sh b.f0, f1 := o.sh b.f1 } { litd c t p with lit := p.lit, len := p.len } u → u.r13 = t → u.r14 = (litLen c t p).1 →
      Ag s.m u.m (lit W c p s.m) (W.lo + p.len) W.hi (W.lo + p.len + (litLen c t p).1) → Run (code ρ f d) W Q (code ρ f d (.litback o)) u) :
    Run (code ρ f d) W Q (code ρ f d (.op o)) s := by
  obtain ⟨R, K, ⟨hl, hl0⟩, z⟩ := S
  have ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R
  have l3 := C.le.lit; have l4 := C.le.len; simp only [adv, ht] at l3 l4
  have top := E.top; have room := E.room
  have gl := E.lit (A.lit + p.lit) 32 (by omega) (by omega)
  have bl := E.bnd gl (by decide)
  have lv : ∀ j, j < 32 → s.m (s.cx + j) = c.lits (p.lit + j) := fun j hj => by rw [cx, E.byte K gl hj, Nat.add_assoc, H.lit]
  -- Once the literals are in the registers.
  have fin : ∀ u : St, Regs W A { b with f0 := o.sh b.f0 } p u → u.r13 = t → u.m = s.m →
      (∀ j, j < 32 → (if j < 16 then u.x0 j else u.x1 (j - 16)) = lit W c p s.m (W.lo + p.len + j)) → Run (code ρ f d) W Q (litI o) u := by
    intro u R' u13 um ux
    exact lit_ok (b := { b with f0 := o.sh b.f0 }) E H C ht u13 R' (um ▸ ux) (um ▸ K) hb (um ▸ g)
  cases d with
  | false =>
    rw [op_plain]
    refine tok_ok (v := t) (by rw [f0]; exact h0) fun a x zf cf l ea eb => ?_
    rw [f0] at eb
    xr (by rw [cx]; exact gl)
    refine fin _ ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, eb, f1, f4, hg⟩ ea rfl fun j hj => ?_
    dsimp only
    rw [ld2_eq, lv j hj, lit, Nat.add_sub_cancel_left, refm, ite_eq_left (.inl hd)]; simp
  | true =>
    have z := z rfl
    cases f with
    | true =>
      have h32 := h32 rfl
      rw [op_flat_delta]
      refine tok_ok (v := t) (by rw [f0]; exact h0) fun a x zf cf l ea eb => ?_
      rw [f0] at eb
      simp only [List.cons_append, List.nil_append]
      xr (by rw [cx]; exact gl)
      iterate 3 x1
      rw [show s.g 4 = 32 by rw [hg]; exact hc rfl rfl]
      simp only [holds, Option.map_some, if_ge]
      iterate 2 x1
      simp only [holds, Option.bind_some, Option.map_some, if_gt]
      rw [show s.r10 - s.ax = p.len by omega, r11]
      have hr : min (max p.last 32) p.len = min (if c.flat then max p.last 32 else p.last) p.len := by rw [hf]; rfl
      have h1 : 32 ≤ min (max p.last 32) p.len ∧ min (max p.last 32) p.len ≤ p.len := by omega
      generalize min (max p.last 32) p.len = r at *
      iterate 4 x1
      refine fin _ ⟨ax, cx, si, di, r10, rfl, r12, f2, f3, dx, bx, r8, r9, eb, f1, f4, hg⟩ ea rfl fun j hj => ?_
      dsimp only
      rw [lit, Nat.add_sub_cancel_left, refm_ix hd hr hl0 z hj, ← lv j hj, ix_low (by omega), ← r10]
      by_cases q : j < 16
      · rw [ite_eq_left q]
      · rw [ite_eq_right q, sh16 q, sh16 q]
    | false =>
      rw [op_delta]
      refine tok_ok (v := t) (by rw [f0]; exact h0) fun a x zf cf l ea eb => ?_
      rw [f0] at eb
      xr (by rw [cx]; exact gl)
      iterate 3 x1
      simp only [holds, if_lt]
      rw [show s.r10 - s.ax = p.len by omega, r11]
      have hr : min p.last p.len = min (if c.flat then max p.last 32 else p.last) p.len := by rw [hf]; rfl
      have h1 : min p.last p.len ≤ p.len := by omega
      generalize min p.last p.len = r at *
      iterate 3 x1
      xj h
      · have gp := T.pat r (by omega)
        have bp := E.bnd gp (by decide)
        rw [show code ρ false true (.dpattern o) = [.i (.adds .t2 .f3 .t1 5), .i (.ld2 .x4 .x5 ⟨.t2, none, 0, 0, .x1⟩), .i (.tbl (.v 0) .x2 .x3 .x4), .i (.tbl (.v 1) .x2 .x3 .x5),
          .i (.vadd .x0 .x0 (.v 0)), .i (.vadd .x1 .x1 (.v 1)), .jmp (.dstore o)] by cases o <;> rfl]
        x1
        xr (by rw [f3, Nat.mul_comm]; exact gp)
        iterate 4 x1
        refine .jmp ?_
        rw [dstore_eq]
        refine fin _ ⟨ax, cx, si, di, r10, rfl, r12, f2, f3, dx, bx, r8, r9, eb, f1, f4, hg⟩ ea rfl fun j hj => ?_
        dsimp only
        have et : ∀ i, i < 32 → (s.m (s.f3 + r * 32 + i)).toNat = ix r i := fun i hi => by
          rw [f3, Nat.mul_comm, E.byte K gp hi]; exact T.patv r i (by omega) hi
        rw [lit, Nat.add_sub_cancel_left, refm_ix hd hr hl0 z hj, ← lv j hj, ← r10]
        simp only [ite_true, show ((0 : Fin 10) = 1) = False from by decide, ite_false]
        by_cases q : j < 16
        · rw [ite_eq_left q, tbl_val (et j hj) hj]
        · rw [ite_eq_right q]; exact congr (congrArg HAdd.hAdd (by rw [sh16 q])) (tbl_val (by rw [sh16 q]; exact et j hj) hj)
      · xs
        refine .jmp ?_
        rw [dstore_eq]
        refine fin _ ⟨ax, cx, si, di, r10, rfl, r12, f2, f3, dx, bx, r8, r9, eb, f1, f4, hg⟩ ea rfl fun j hj => ?_
        dsimp only
        rw [lit, Nat.add_sub_cancel_left, refm_ix hd hr hl0 z hj, ← lv j hj, ix_low (by omega), ← r10]
        by_cases q : j < 16
        · rw [ite_eq_left q]
        · rw [ite_eq_right q, sh16 q, sh16 q]
end Minlz.Simd.ARM64
