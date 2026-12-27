import Minlz.Simd.ARM64.EntLong
/-! The NEON loops for SIMD blocks with a phrase book, or with a content in a buffer of its own: the first 32 bytes of a match, and what is added to the first 32
literals. Where these begin in the content and go on at the start of `dst`, the code puts them together in a buffer on the stack. -/
namespace Minlz.Simd.ARM64
open Minlz.Asm
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {N top bk dir cl ct B : Nat} {m0 : Nat → Byte} {Q : St → Prop} {rel f d : Bool} {c : Chunk} {F : Pos} {o : O} {r : St} {κ : Lab → L} {c' : L}

/-- Two rows of 16 that say which of 32 bytes goes where, all from below `z`. The second one finds in `x2` what the first one has put there, which is the same. -/
theorem tbl2_ok {z : Nat} {s : St} {V : Nat → Byte} (hz : 0 < z ∧ z < 32) (hv : ∀ j, j < 32 → (if j < 16 then s.x2 j else s.x3 (j - 16)) = V j)
    (h4 : ∀ j, j < 32 → (if j < 16 then s.x4 j else s.x5 (j - 16)).toNat = ix z j)
    (g : ∀ x y, (∀ j, j < 32 → (if j < 16 then x j else y (j - 16)) = V (ix z j)) → Run κ W Q c' { s with x2 := x, x3 := y }) :
    Run κ W Q (.i (.tbl .x2 .x2 .x3 .x4) :: .i (.tbl .x3 .x2 .x3 .x5) :: c') s := by
  x1; x1
  refine g _ _ fun j hj => ?_
  have lz : ix z j < z := by rw [ix, ite_eq_right (by omega)]; exact Nat.mod_lt _ hz.1
  try dsimp only
  by_cases q : j < 16
  · rw [ite_eq_left q]
    exact picked hv (by have := h4 j hj; rwa [ite_eq_left q] at this) hj
  · rw [ite_eq_right q]
    have e5 : (s.x5 (j - 16)).toNat = ix z j := by have := h4 j hj; rwa [ite_eq_right q] at this
    rw [e5]
    by_cases q1 : ix z j < 16
    · rw [ite_eq_left q1]
      refine (picked hv (by have := h4 (ix z j) (by omega); rwa [ite_eq_left q1] at this) (by omega)).trans ?_
      rw [ix_low lz]
    · rw [ite_eq_right q1, ite_eq_left (by omega)]
      have := hv (ix z j) (by omega); rwa [ite_eq_right q1] at this

set_option hygiene false in
/-- The code that fills the buffer, from the source at `e1`, `n` bytes of which are in the content, and loads it. -/
macro "gather" : tactic => `(tactic|
  (x1
   refine Run.i ?_ ?_
   · run_ok; nw; rw [e1]; exact .inr (.inr (C.ro rfl _ _ (by omega) (by omega)))
   run_next
   nw
   rw [e1]
   x1
   xb
   x1
   x1
   x1
   xb
   refine Run.keepm (Gathered W cl ct i u.m) ?_ fun m2 hg' => ?_
   · dsimp only; simp only [ld2_eq]; exact C.gather hi hn hd (by omega) (by omega) (by omega)
   xb))

section
variable {t : Nat} {p : Pos} {m : Nat → Byte}
/-- What follows the first 32 bytes, for a match that is all there, and for one that is longer. -/
structure Ons (W : World) (A : Adrs) (r : St) (m0 : Nat → Byte) (cl ct B : Nat) (rel : Bool) (c : Chunk) (t : Nat) (p : Pos) (o : O) (κ : Lab → L) (Q : St → Prop) (m : Nat → Byte) : Prop where
  short : t / 4 ≠ 33 → ∀ u, Regs (W.at B) A r { offd c t p with len := (offd c t p).len + t / 4 } u → Still W m0 u.m → Matd (W.virt cl) (0 + (offd c t p).len) (matchLen c t p).1 (bk32 c t p) (vw W cl ct m) (vw W cl ct u.m) →
    Run κ W Q (κ (.nxt o)) u
  long : t / 4 = 33 → ∀ u q0, Regs (W.at B) A r (offd c t p) u → u.r15 = B + ((offd c t p).len - bk32 c t p) →
    ((q0 = 32 ∧ Src cl ct B (offd c t p).len (bk32 c t p) (srcr rel u)) ∨ (rel = true ∧ (offd c t p).len - bk32 c t p < cl ∧ cl - 1 - ((offd c t p).len - bk32 c t p) < 33)) →
    Ag m u.m (copv W cl ct B (offd c t p).len (bk32 c t p) m) (B + (offd c t p).len) W.hi (B + (offd c t p).len + q0) → Run κ W Q (κ (.long o)) u

theorem ent_after (O : Ons W A r m0 cl ct B rel c t p o (ent rel f d) Q m) (E : Env W A N F) (C : Cont W rel cl ct B) (t135 : t ≤ 135) (hr : 0 < bk32 c t p) (l4 : B + (offd c t p).len + 64 ≤ W.hi) (cD : cl ≤ (offd c t p).len)
    (K : Still W m0 m) (u : St) (R : Regs (W.at B) A r (offd c t p) u) (h13 : u.r13 = t) (h15 : u.r15 = B + ((offd c t p).len - bk32 c t p)) (hs : Src cl ct B (offd c t p).len (bk32 c t p) (srcr rel u))
    (hP : Ag m u.m (copv W cl ct B (offd c t p).len (bk32 c t p) m) (B + (offd c t p).len) W.hi (B + (offd c t p).len + min (t / 4) 32)) : Run (ent rel f d) W Q (afterI o) u := by
  have base := C.base; have etop := E.top
  have ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R
  unfold afterI
  x1; xj h
  · exact O.long (by omega) _ 32 ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ h15 (.inl ⟨rfl, hs⟩) (hP.to (by omega))
  · have e1 : (matchLen c t p).1 = t / 4 := by rw [matchLen, length, ite_eq_left (by omega)]
    have nb : ¬ Bad (matchLen c t p).1 (bk32 c t p) := by rw [e1]; simp only [Bad]; omega
    refine .jmp (ent_next (p := offd c t p) (n := t / 4) (by omega) ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ (by dsimp only; omega) fun v Rv ev => ?_)
    have ev : v.m = u.m := ev
    rw [← ev] at hP
    exact O.short (by omega) v Rv (K.ag E hP (by omega) (Nat.le_refl _))
      (matdv (h := True) (mb := m) (by rw [e1]; exact ⟨hP.to (by omega), fun _ => hP.to (by omega)⟩) (C.lies E) base cD (by omega) (fun _ => ⟨rfl, trivial⟩) (fun x => absurd x nb))

/-- The first 32 bytes begin in the content and end in `dst`. -/
theorem ent_cross (T : Tabs W m0) (E : Env W A N F) (I : Again W A N bk dir true B) (C : Cont W true cl ct B) (Hd : Hold W top true ct B r) (t135 : t ≤ 135) (hr : 0 < bk32 c t p ∧ bk32 c t p ≤ (offd c t p).len)
    (l4 : B + (offd c t p).len + 64 ≤ W.hi) (cD : cl ≤ (offd c t p).len) (hd : W.lo + 32 ≤ W.hi) (u : St) (O : Ons W A r m0 cl ct B true c t p o (ent true f d) Q u.m) (K : Still W m0 u.m)
    (R : Regs (W.at B) A r (offd c t p) u) (h13 : u.r13 = t) (h15 : u.r15 = B + ((offd c t p).len - bk32 c t p)) (ht2 : u.t2 = cl - 1 - ((offd c t p).len - bk32 c t p))
    (hc : (offd c t p).len - bk32 c t p < cl) (lt : cl - 1 - ((offd c t p).len - bk32 c t p) < t / 4) : Run (ent true f d) W Q (ent true f d (.cross o)) u := by
  have Li := C.lies E; have base := C.base; have etop := E.top
  have ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R
  have e10 : u.r10 = B + (offd c t p).len := r10
  have eg : u.g 3 = W.lo := by rw [hg]; exact (Hd.rel rfl).2
  have ef : u.f3 = (ct + 18446744073709551616 - B) % 18446744073709551616 := f3.trans (Hd.rel rfl).1
  have ib := I.buf rfl
  have ⟨x1, x2, x3, x4⟩ := C.buf rfl
  have cb := (E.sep _ _ (C.ro rfl ct cl (Nat.le_refl _) (by omega)) (by omega)).1
  uc
  x1; xj h
  · exact O.long (by omega) _ 0 ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ h15 (.inr ⟨rfl, hc, by omega⟩) .start
  have short := O.short (by omega)
  have e1' : (matchLen c t p).1 = t / 4 := by rw [matchLen, length, ite_eq_left (by omega)]
  have nb : ¬ Bad (matchLen c t p).1 (bk32 c t p) := by rw [e1']; simp only [Bad]; omega
  -- What is stored is right.
  have fin : ∀ (m2 : Nat → Byte) (w : St), Gathered W cl ct ((offd c t p).len - bk32 c t p) u.m m2 → (∀ j, j < t / 4 → (if j < 16 then w.x2 j else w.x3 (j - 16)) = vw W cl ct u.m ((offd c t p).len - bk32 c t p + j % bk32 c t p)) →
      Regs (W.at B) A r (offd c t p) w → w.r13 = t → w.m = m2 → Run (ent true f d) W Q (ent true f d (.crosscopy o)) w := by
    intro m2 w hg' hv R' w13 em
    have ev := C.vw_buf E rfl hg'.2
    have w10 : w.r10 = B + (offd c t p).len := R'.r10
    have hP : Ag m2 (put m2 (B + (offd c t p).len) 32 fun j => if j < 16 then w.x2 j else w.x3 (j - 16)) (copv W cl ct B (offd c t p).len (bk32 c t p) m2) (B + (offd c t p).len) W.hi (B + (offd c t p).len + t / 4) := by
      refine Ag.start.stgq (t / 4) rfl (Nat.le_refl _) (by omega) (Nat.le_refl _) (by omega) fun j hj => ?_
      rw [hv j hj]
      exact (congrFun ev.symm _).trans (copv_mod hr.1 hr.2).symm
    have ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R'
    uc
    x1
    refine .jmp (ent_next (p := offd c t p) (n := t / 4) (by omega) ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ (by dsimp only; omega) fun v Rv ev' => ?_)
    have em' : v.m = put m2 (B + (offd c t p).len) 32 fun j => if j < 16 then w.x2 j else w.x3 (j - 16) := by rw [ev']; dsimp only; rw [w10, em]
    refine short v Rv (by rw [em']; exact (C.still_buf rfl hg'.2 K).ag E hP (by omega) (Nat.le_refl _)) ?_
    rw [em']
    exact matdv (h := True) (mb := m2) (by rw [e1']; exact ⟨hP.to (by omega), fun _ => hP⟩) Li base cD (by omega) (fun _ => ⟨ev, trivial⟩) (fun x => absurd x nb)
  clear short O
  generalize hrr : bk32 c t p = z at *
  generalize hD : (offd c t p).len = D at *
  generalize hii : D - z = i at *
  obtain ⟨n, hi⟩ : ∃ n, i + n = cl := ⟨cl - i, by omega⟩
  have hn : n ≤ 32 := by omega
  have e1 : (u.r15 + u.f3) % 18446744073709551616 = ct + i := by omega
  gather
  -- The bytes in the buffer.
  have hv : ∀ j, j < 32 → (if j < 16 then m2 (W.glob 2 + j) else m2 (W.glob 2 + 16 + (j - 16))) = vw W cl ct u.m (i + j) := fun j hj => by rw [ld2_eq, ib]; exact hg'.1 j hj
  x1; x1; xj h2
  · refine fin m2 _ hg' (fun j hj => ?_) ⟨ax, cx, si, di, r10.trans (congrArg ((W.at B).lo + ·) hD.symm), r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ h13 rfl
    try dsimp only
    rw [hv j (by omega), Nat.mod_eq_of_lt (by omega)]
  · have ez : u.r10 - u.r15 = z := by omega
    refine row_ok (e := true) (r := .t1) (x := .t2) (v := z) (.inl ⟨rfl, .inr rfl⟩) E T ez (by omega) (fun x => nomatch x) fun a1 a2 z1 z2 z3 _ => ?_
    refine tbl2_ok (z := z) (V := fun j => vw W cl ct u.m (i + j)) ⟨hr.1, by omega⟩ hv (fun j hj => ?_) fun x y hxy => ?_
    · try dsimp only
      rw [ld2_eq (a := W.glob 1 + z * 32), show W.glob 1 + z * 32 = W.glob 1 + 32 * z by omega, (C.still_buf rfl hg'.2 K).byte (T.pat z (by omega)) hj]
      exact T.patv z j (by omega) hj
    · refine .jmp (fin m2 _ hg' (fun j hj => ?_) ⟨ax, cx, si, di, r10.trans (congrArg ((W.at B).lo + ·) hD.symm), r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ h13 rfl)
      try dsimp only
      rw [hxy j (by omega), ix, ite_eq_right (by omega)]

/-- What is looked at before 32 bytes of a match are copied, in a loop with a content: whether they go over its end, and else where they are. -/
def dsplitI (o : O) : L := [.i (.sub .t2 (.g 3) (.r .r15)), .i (.sub .t2 .t2 (.i 1)), .i (.cmpr .t2 .r13 2), .jcc .b (.cross o), .i (.add .q .t2 .r15 (.r .f3)), .i (.cmp .q .r15 (.r (.g 3))), .i (.csel .b .q .t1 .t2 .r15)]
theorem dsplit_ok (T : Tabs W m0) (E : Env W A N F) (I : Again W A N bk dir true B) (C : Cont W true cl ct B) (Hd : Hold W top true ct B r) (t135 : t ≤ 135) (hr : 0 < bk32 c t p ∧ bk32 c t p ≤ (offd c t p).len)
    (l4 : B + (offd c t p).len + 64 ≤ W.hi) (cD : cl ≤ (offd c t p).len) (hd : W.lo + 32 ≤ W.hi) (u : St) (O : Ons W A r m0 cl ct B true c t p o (ent true f d) Q u.m) (K : Still W m0 u.m)
    (R : Regs (W.at B) A r (offd c t p) u) (h13 : u.r13 = t) (h15 : u.r15 = B + ((offd c t p).len - bk32 c t p))
    (g : ¬ ((offd c t p).len - bk32 c t p < cl ∧ cl < (offd c t p).len - bk32 c t p + min (t / 4) 32) → ((offd c t p).len - bk32 c t p < cl → t / 4 < bk32 c t p ) → ∀ a1 a2 z cf l, Src cl ct B (offd c t p).len (bk32 c t p) a1 →
      Run (ent true f d) W Q c' { u with t1 := a1, t2 := a2, zf := z, cf := cf, lf := l }) : Run (ent true f d) W Q (dsplitI o ++ c') u := by
  have base := C.base; have etop := E.top; have cs := C.some rfl
  have ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R
  have eg : u.g 3 = W.lo := by rw [hg]; exact (Hd.rel rfl).2
  have ef : u.f3 = (ct + 18446744073709551616 - B) % 18446744073709551616 := f3.trans (Hd.rel rfl).1
  have cb := (E.sep _ _ (C.ro rfl ct cl (Nat.le_refl _) (by omega)) cs).1
  unfold dsplitI; simp only [List.cons_append, List.nil_append]
  iterate 3 x1
  xj h
  · exact ent_cross T E I C Hd t135 hr l4 cD hd _ O K ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ h13 h15 (by have eo : (offd c t p).len = p.len + (litLen c t p).1 := rfl; dsimp only; omega) (by omega) (by omega)
  · iterate 3 x1
    simp only [holds, Option.some.injEq, decide_eq_true_eq]
    exact g (by omega) (by omega) _ _ _ _ _ (src_if h15 eg ef base (.inr cb) (by omega))

theorem ent_clamped_eq : ent true false d (.clamped o) = dsplitI o ++ (.i (.cmpr .r11 .r13 2) :: .jcc .b (.pattern o) :: .i (.ld2 .x2 .x3 ⟨.t1, none, 0, 0, .x1⟩) :: .i (.st2 ⟨.r10, none, 0, 0, .x1⟩ .x2 .x3) :: [.jmp (.check o)]) := by cases d <;> rfl
theorem ent_copy_eq : ent true true d (.copy o) = dsplitI o ++ (.i (.ld2 .x2 .x3 ⟨.t1, none, 0, 0, .x1⟩) :: .i (.st2 ⟨.r10, none, 0, 0, .x1⟩ .x2 .x3) :: afterI o) := by cases d <;> rfl
theorem ent_check_eq : ent true false d (.check o) = afterI o := by cases d <;> rfl
theorem ent_pattern_eq : ent true false d (.pattern o) = .i (.ld2 .x2 .x3 ⟨.r15, none, 0, 0, .x1⟩) :: (rowI true .t2 .r11 ++
    [.i (.tbl (.v 0) .x2 .x3 .x4), .i (.tbl (.v 1) .x2 .x3 .x5), .i (.st2 ⟨.r10, none, 0, 0, .x1⟩ (.v 0) (.v 1)), .jmp (.check o)]) := by cases d <;> rfl
theorem ent_clamp_eq : ent true false d (.clamp o) = [.i (.mov .q .r15 (.r .ax)), .jmp (.clamped o)] := by cases d <;> rfl

/-- From the offset to the first 32 bytes of the match. -/
theorem ent_first32 {F' : Pos} {k : Nat} (E : Env W A N F) (I : Again W A N bk dir rel B) (C : Cont W rel cl ct B) (Hd : Hold W top rel ct B r) (T : Tabs W m0) (Cu : Cur c N F' k p) (ht : (c.tok k).toNat = t)
    (lF : B + (offd c t p).len ≤ W.lo + F.len) (cD : cl ≤ (offd c t p).len) (hd : W.lo + 32 ≤ W.hi) (hf : c.flat = f) (h32 : f = true → 32 ≤ p.len) (hl : p.last < W64 ∧ 0 < p.last)
    (s : St) (R : Regs (W.at B) A r (offd c t p) s) (r13 : s.r13 = t) (K : Still W m0 s.m) (O : Ons W A r m0 cl ct B rel c t p o (ent rel f d) Q s.m) :
    Run (ent rel f d) W Q (if rel then endR f o else endI f o) s := by
  have t135 := Cu.good.tok; rw [ht] at t135
  have hr : 0 < bk32 c t p ∧ bk32 c t p ≤ (offd c t p).len := ⟨back_pos Cu ht hl _, Nat.min_le_right ..⟩
  have base := C.base; have etop := E.top; have room := E.room
  have l4 : B + (offd c t p).len + 64 ≤ W.hi := by omega
  have after := fun m (O : Ons W A r m0 cl ct B rel c t p o (ent rel f d) Q m) (K : Still W m0 m) => ent_after (rel := rel) (f := f) (d := d) (Q := Q) (m := m) O E C t135 hr.1 l4 cD K
  cases rel with
  | false =>
    obtain rfl := C.none rfl
    obtain rfl : B = W.lo := base
    simp only [Bool.false_eq_true, ite_false]
    refine first32_ok ent_match E T Cu ht (by omega) hf h32 hl (noCst (d := d)) s R r13 K fun u R' h13 h15 hP => after _ O K u R' h13 ?_ (.inr ⟨Nat.zero_le _, ?_⟩) ⟨fun i a b => ?_, hP.same⟩
    · show u.r15 = W.lo + ((offd c t p).len - bk32 c t p); have : u.r15 = W.lo + (offd c t p).len - bk32 c t p := h15; omega
    · show u.r15 = W.lo + ((offd c t p).len - bk32 c t p); have : u.r15 = W.lo + (offd c t p).len - bk32 c t p := h15; omega
    obtain ⟨j, rfl⟩ : ∃ j, i = W.lo + (offd c t p).len + j := ⟨i - (W.lo + (offd c t p).len), by omega⟩
    exact (hP.new _ a b).trans (copv_dst rfl hr.1 hr.2 (Nat.zero_le _) (by omega)).symm
  | true =>
    have cs := C.some rfl
    have cb := (E.sep _ _ (C.ro rfl ct cl (Nat.le_refl _) (by omega)) cs).1
    simp only [ite_true]
    -- 32 bytes from one of the two buffers.
    have load : ∀ (u : St) (a1 : Nat), ¬ ((offd c t p).len - bk32 c t p < cl ∧ cl < (offd c t p).len - bk32 c t p + min (t / 4) 32) → min (t / 4) 32 ≤ bk32 c t p → Src cl ct B (offd c t p).len (bk32 c t p) a1 → u.m = s.m →
        Regs (W.at B) A r (offd c t p) u → u.r13 = t → u.r15 = B + ((offd c t p).len - bk32 c t p) → ∀ (c' : L), (∀ v : St, Regs (W.at B) A r (offd c t p) v → v.r13 = t → v.r15 = B + ((offd c t p).len - bk32 c t p) → v.t1 = a1 →
          Ag s.m v.m (copv W cl ct B (offd c t p).len (bk32 c t p) s.m) (B + (offd c t p).len) W.hi (B + (offd c t p).len + min (t / 4) 32) → Run (ent true f d) W Q c' v) → u.t1 = a1 →
          Run (ent true f d) W Q (.i (.ld2 .x2 .x3 ⟨.t1, none, 0, 0, .x1⟩) :: .i (.st2 ⟨.r10, none, 0, 0, .x1⟩ .x2 .x3) :: c') u := by
      intro u a1 nc hm hS em R' h13 h15 c' g e1
      have ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R'
      have e10 : u.r10 = B + (offd c t p).len := r10
      have lt1 : u.t1 < 281474976710656 := by rw [e1]; unfold Src at hS; omega
      obtain ⟨rd, val⟩ := C.first hS nc (by omega) (by omega)
      refine Run.i ?_ ?_
      · run_ok; nw; rw [e1]; exact rd
      run_next
      nw
      rw [e1]
      x1
      refine g _ ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ h13 h15 rfl ?_
      show Ag s.m (put u.m u.r10 32 _) _ _ _ _
      rw [em, e10]
      refine Ag.start.stgq (min (t / 4) 32) rfl (by omega) (by omega) (by omega) (by omega) fun j hj => ?_
      rw [copv_mod hr.1 hr.2, Nat.mod_eq_of_lt (by omega), ← val s.m j hj]
      exact ld2_eq
    cases f with
    | true =>
      simp only [endR, ite_true]
      have hr32 : min (t / 4) 32 ≤ bk32 c t p := by
        have ml : min (t / 4) 32 ≤ min (matchLen c t p).1 32 := by rw [matchLen, length]; split <;> dsimp only <;> omega
        have := h32 rfl
        have l0 : p.len ≤ (offd c t p).len := Nat.le_add_right ..
        rw [bk32, back, ite_eq_left hf]; omega
      refine flat_ok (D := B) ent_flat Cu ht (by omega) hf (h32 rfl) hl s R r13 fun u R' h13 h15 em => ?_
      have h15 : u.r15 = B + ((offd c t p).len - bk32 c t p) := by have : u.r15 = B + (offd c t p).len - bk32 c t p := h15; omega
      rw [ent_copy_eq]
      refine dsplit_ok T E I C Hd t135 hr l4 cD hd u (em ▸ O) (em ▸ K) R' h13 h15 fun nc _ a1 a2 z1 z2 z3 hS => ?_
      have ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R'
      exact load _ a1 nc hr32 hS (by exact em) (by exact ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩) (by exact h13) (by exact h15) _ (fun v Rv v13 v15 v1 hP => after _ O K v Rv v13 v15 (by show Src _ _ _ _ _ v.t1; rw [v1]; exact hS) hP) (by exact rfl)
    | false =>
      have hb : bk32 c t p = min (offset c t p) (offd c t p).len := by rw [bk32, back, ite_eq_right (by rw [hf]; decide)]
      have olt := offset_lt Cu hl; rw [ht] at olt
      have e10 : s.r10 = B + (offd c t p).len := R.r10
      have e11 : s.r11 = offset c t p := R.r11
      have eax : s.ax = B := R.ax
      simp only [endR, Bool.false_eq_true, ite_false]
      have go' : ∀ u : St, Regs (W.at B) A r (offd c t p) u → u.r13 = t → u.r15 = B + ((offd c t p).len - bk32 c t p) → u.m = s.m → Run (ent true false d) W Q (ent true false d (.clamped o)) u := by
        intro u R' h13 h15 em
        have u10 : u.r10 = B + (offd c t p).len := R'.r10
        have u11 : u.r11 = offset c t p := R'.r11
        rw [ent_clamped_eq]
        refine dsplit_ok T E I C Hd t135 hr l4 cD hd u (em ▸ O) (em ▸ K) R' h13 h15 fun nc nc' a1 a2 z1 z2 z3 hS => ?_
        have ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R'
        x1; xj h
        · -- It overlaps: a row of the table says which byte goes where. All of it is in `dst`.
          have a15 : cl ≤ (offd c t p).len - bk32 c t p := by omega
          have hz : offset c t p = bk32 c t p := by omega
          have gp := T.pat (bk32 c t p) (by omega)
          have et : ∀ i, i < 32 → (s.m (W.glob 1 + bk32 c t p * 32 + i)).toNat = ix (bk32 c t p) i := fun i hi => by rw [Nat.mul_comm, K.byte gp hi]; exact T.patv _ i (by omega) hi
          rw [ent_pattern_eq]
          x1
          refine row_ok (e := true) (r := .t2) (x := .r11) (v := bk32 c t p) (.inr ⟨rfl, .inl rfl⟩) E T (u11.trans hz) (by omega) (fun x => nomatch x) fun b1 b2 w1 w2 w3 hb1 => ?_
          iterate 3 x1
          refine .jmp ?_
          rw [ent_check_eq]
          refine after _ O K _ ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ h13 h15 (by show Src _ _ _ _ _ b1; rw [hb1 rfl]; exact hS) ?_
          show Ag s.m (put u.m u.r10 32 _) _ _ _ _
          rw [em, u10]
          refine Ag.start.stgq (min (t / 4) 32) rfl (by omega) (by omega) (by omega) (by omega) fun j hj => ?_
          have := Nat.mod_lt j hr.1
          have val : s.m (u.r15 + ix (bk32 c t p) j) = copv W cl ct B (offd c t p).len (bk32 c t p) s.m (B + (offd c t p).len + j) := by
            rw [copv_mod hr.1 hr.2, ix, ite_eq_right (by omega), h15, vw_dst base (by omega) (by omega)]; congr 1; omega
          rw [← val]
          try dsimp only
          simp only [ite_true, show ((0 : Fin 26) = 1) = False from by decide, ite_false]
          by_cases q : j < 16
          · rw [ite_eq_left q]; exact picked (x := fun j => s.m (u.r15 + j)) (y := fun j => s.m (u.r15 + 16 + j)) (V := fun j => s.m (u.r15 + j)) (fun _ _ => ld2_eq) (et j (by omega)) (by omega)
          · rw [ite_eq_right q]; exact picked (x := fun j => s.m (u.r15 + j)) (y := fun j => s.m (u.r15 + 16 + j)) (V := fun j => s.m (u.r15 + j)) (fun _ _ => ld2_eq) (by rw [sh16 q]; exact et j (by omega)) (by omega)
        · refine load _ a1 nc (by omega) hS (by exact em) (by exact ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩) (by exact h13) (by exact h15) _ (fun v Rv v13 v15 v1 hP => .jmp ?_) (by exact rfl)
          rw [ent_check_eq]
          exact after _ O K v Rv v13 v15 (by show Src _ _ _ _ _ v.t1; rw [v1]; exact hS) hP
      have ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R
      iterate 2 x1
      xj h
      · have hc : bk32 c t p = (offd c t p).len := by split at h <;> simp at * <;> omega
        rw [ent_clamp_eq]
        x1
        exact .jmp (go' _ ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ r13 (by have eo : (offd c t p).len = p.len + (litLen c t p).1 := rfl; dsimp only; omega) rfl)
      · have hc : (((s.r10 : Int) - (s.r11 : Nat)) % W64).toNat = B + ((offd c t p).len - bk32 c t p) := by split at h <;> simp at * <;> omega
        exact .jmp (go' _ ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ r13 hc rfl)
end
end Minlz.Simd.ARM64
