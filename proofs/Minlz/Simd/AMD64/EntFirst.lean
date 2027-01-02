import Minlz.Simd.AMD64.EntLong
/-! The AVX2 loops for SIMD blocks with a phrase book, or with a content in a buffer of its own: the first 32 bytes of a match, and what is added to the first 32
literals. Where these begin in the content and go on at the start of `dst`, the code puts them together in a buffer on the stack. -/
namespace Minlz.Simd.AMD64
open Minlz.Asm
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {N top lim bk dir cl ct B : Nat} {m0 : Nat → Byte} {Q : St → Prop} {rel f d : Bool} {c : Chunk} {F : Pos}

theorem Run.keep14 {κ : Lab → L} {c' : L} {s : St} (P : Nat → Prop) (h : P s.r14) (k : ∀ x, P x → Run κ W Q c' { s with r14 := x }) : Run κ W Q c' s := k s.r14 h

set_option hygiene false in
/-- The code that fills the buffer, from the source at `r14`. `e1` says where that is, and `hn` how many bytes of the content there are. -/
macro "gather" : tactic => `(tactic|
  (refine Run.i ?_ ?_
   · run_ok; nw; rw [e1]; exact .inr (.inr (C.ro rfl _ _ (by omega) (by omega)))
   run_next
   nw
   rw [e1]
   xb
   x1
   x1
   x1
   xb
   refine Run.keepm (Gathered W cl ct i u.m) ?_ fun m2 hg => ?_
   · dsimp only; exact C.gather hi hn hd (by omega) (by omega) (by omega)))

section
variable {k t : Nat} {p : Pos}
/-- What follows the first 32 bytes, for a match that is all there, and for one that is longer. -/
structure Ons (W : World) (A : Adrs) (N k : Nat) (m0 : Nat → Byte) (cl ct B : Nat) (c : Chunk) (t : Nat) (p : Pos) (κ : Lab → L) (Q : St → Prop) (m : Nat → Byte) : Prop where
  short : t / 4 ≠ 33 → ∀ u, Regs (W.at B) A N k (offd c t p) u → u.r12 = t / 4 → Still W m0 u.m → Matd (W.virt cl) (0 + (offd c t p).len) (matchLen c t p).1 (bk32 c t p) (vw W cl ct m) (vw W cl ct u.m) →
    Run κ W Q (κ .next) u
  long : t / 4 = 33 → ∀ u q0, Regs (W.at B) A N k (offd c t p) u → u.r13 = bk32 c t p → At14 cl ct B (offd c t p).len (bk32 c t p) u.r14 →
    (q0 = 32 ∨ ((offd c t p).len - bk32 c t p < cl ∧ cl - 1 - ((offd c t p).len - bk32 c t p) < 33)) →
    Ag m u.m (copv W cl ct B (offd c t p).len (bk32 c t p) m) (B + (offd c t p).len) W.hi (B + (offd c t p).len + q0) → Run κ W Q (κ .long) u

theorem ent_after (O : Ons W A N k m0 cl ct B c t p (ent rel f d) Q m) (E : Env W A N F) (C : Cont W rel cl ct B) (t135 : t ≤ 135) (hr : 0 < bk32 c t p) (l4 : B + (offd c t p).len + 64 ≤ W.hi) (cD : cl ≤ (offd c t p).len)
    (K : Still W m0 m) (u : St) (R : Regs (W.at B) A N k (offd c t p) u) (h12 : u.r12 = t / 4) (h13 : u.r13 = bk32 c t p) (h14 : At14 cl ct B (offd c t p).len (bk32 c t p) u.r14)
    (hP : Ag m u.m (copv W cl ct B (offd c t p).len (bk32 c t p) m) (B + (offd c t p).len) W.hi (B + (offd c t p).len + min (t / 4) 32)) : Run (ent rel f d) W Q entAfter u := by
  have base := C.base
  have ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ := R
  unfold entAfter
  x1; xj h
  · exact O.long (by omega) _ 32 ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ h13 h14 (.inl rfl) (hP.to (by omega))
  · have e1 : (matchLen c t p).1 = t / 4 := by rw [matchLen, length, ite_eq_left (by omega)]
    have nb : ¬ Bad (matchLen c t p).1 (bk32 c t p) := by rw [e1]; simp only [Bad]; omega
    exact .jmp (O.short (by omega) _ ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ h12 (K.ag E hP (by omega) (Nat.le_refl _))
      (matdv (h := True) (mb := m) (by rw [e1]; exact ⟨hP.to (by omega), fun _ => hP.to (by omega)⟩) (C.lies E) base cD (by omega) (fun _ => ⟨rfl, trivial⟩) (fun x => absurd x nb)))

/-- The first 32 bytes begin in the content and end in `dst`. -/
theorem ent_cross (T : Tabs W m0) (E : Env W A N F) (C : Cont W true cl ct B) (S : Slots W true top lim bk dir cl ct B) (t135 : t ≤ 135) (hr : 0 < bk32 c t p ∧ bk32 c t p ≤ (offd c t p).len)
    (l4 : B + (offd c t p).len + 64 ≤ W.hi) (cD : cl ≤ (offd c t p).len) (hd : W.lo + 32 ≤ W.hi) (u : St) (O : Ons W A N k m0 cl ct B c t p (ent true f d) Q u.m) (K : Still W m0 u.m)
    (R : Regs (W.at B) A N k (offd c t p) u) (h12 : u.r12 = t / 4) (h13 : u.r13 = bk32 c t p) (hc : (offd c t p).len - bk32 c t p < cl) (h14 : (B + u.r14) % W64 = ct + ((offd c t p).len - bk32 c t p))
    (h15 : u.r15 = cl - 1 - ((offd c t p).len - bk32 c t p)) (b14 : u.r14 < W64) (lt : cl - 1 - ((offd c t p).len - bk32 c t p) < t / 4) : Run (ent true f d) W Q (ent true f d .cross) u := by
  have Li := C.lies E; have base := C.base; have etop := E.top
  have ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ := R
  have ea : u.ax = B := ax
  have e10 : u.r10 = (offd c t p).len := r10
  obtain ⟨_, _, _, _, sr⟩ := S.at kp; obtain ⟨f0, f1, t2⟩ := sr rfl
  have ⟨x1, x2, x3, x4⟩ := C.buf rfl
  have cb := (E.sep _ _ (C.ro rfl ct cl (Nat.le_refl _) (by omega)) (by omega)).1
  uc
  x1; xj h
  · exact O.long (by omega) _ 0 ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ h13 (.inl ⟨hc, h14, b14⟩) (.inr ⟨hc, by omega⟩) .start
  have short := O.short (by omega)
  have e1 : (matchLen c t p).1 = t / 4 := by rw [matchLen, length, ite_eq_left (by omega)]
  have nb : ¬ Bad (matchLen c t p).1 (bk32 c t p) := by rw [e1]; simp only [Bad]; omega
  -- What is stored is right.
  have fin : ∀ (m2 : Nat → Byte) (v : Nat → Byte) (w : St), Gathered W cl ct ((offd c t p).len - bk32 c t p) u.m m2 → (∀ j, j < t / 4 → v j = m2 (W.xlo + j % bk32 c t p)) →
      Regs (W.at B) A N k (offd c t p) w → w.r12 = t / 4 → w.m = put m2 (B + (offd c t p).len) 32 v → Run (ent true f d) W Q (ent true f d .next) w := by
    intro m2 v w hg hv R' w12 em
    have ev := C.vw_buf E rfl hg.2
    have hP : Ag m2 (put m2 (B + (offd c t p).len) 32 v) (copv W cl ct B (offd c t p).len (bk32 c t p) m2) (B + (offd c t p).len) W.hi (B + (offd c t p).len + t / 4) := by
      refine Ag.start.stgq (t / 4) rfl (Nat.le_refl _) (by omega) (Nat.le_refl _) (by omega) fun j hj => ?_
      have := Nat.mod_lt j hr.1; have := Nat.mod_le j (bk32 c t p)
      rw [hv j hj, hg.1 _ (by omega)]
      exact (congrFun ev.symm _).trans (copv_mod hr.1 hr.2).symm
    refine short w R' w12 (by rw [em]; exact (C.still_buf rfl hg.2 K).ag E hP (by omega) (Nat.le_refl _)) ?_
    rw [em]
    exact matdv (h := True) (mb := m2) (by rw [e1]; exact ⟨hP.to (by omega), fun _ => hP⟩) Li base cD (by omega) (fun _ => ⟨ev, trivial⟩) (fun x => absurd x nb)
  generalize hrr : bk32 c t p = r at *
  generalize hD : (offd c t p).len = D at *
  generalize hii : D - r = i at *
  obtain ⟨n, hi⟩ : ∃ n, i + n = cl := ⟨cl - i, by omega⟩
  have hn : n ≤ 32 := by omega
  have e1 : ((((u.ax + u.r14 : Nat) : Int) - ((0 : Nat) : Int)) % 18446744073709551616).toNat = ct + i := by omega
  gather
  x1; xj h2
  · uc
    have gp := T.pat r (by omega)
    have bp := E.bnd gp (by decide)
    have et : ∀ j, j < 32 → m2 (W.glob 1 + r * 32 + j) = m0 (W.glob 1 + 32 * r + j) := fun j hj => by
      rw [show W.glob 1 + r * 32 = W.glob 1 + 32 * r by omega]; exact (C.still_buf rfl hg.2 K).byte gp hj
    x1; x1
    xb; xb
    xr (by rw [h13, show W.glob 1 + r * 32 = W.glob 1 + 32 * r by omega]; exact gp)
    iterate 3 x1
    refine .jmp (fin m2 _ _ hg (fun j hj => ?_) ⟨ax, cx, dx, bx, si, di, r8, r9, r10.trans hD.symm, r11, rt, kp⟩ h12 (by dsimp only; rw [ea, e10]))
    try dsimp only
    rw [h13]
    simp only [et j (by omega)]
    refine (pat_val (m := m2) (S := u.t2) (T := fun j => m0 (W.glob 1 + 32 * r + j)) (T.patv r j (by omega) (by omega))).trans ?_
    rw [ix, ite_eq_right (by omega), show u.t2 = W.xlo from t2]
  · xb; x1
    refine .jmp (fin m2 _ _ hg (fun j hj => ?_) ⟨ax, cx, dx, bx, si, di, r8, r9, r10.trans hD.symm, r11, rt, kp⟩ h12 (by dsimp only; rw [ea, e10]))
    try dsimp only
    rw [Nat.mod_eq_of_lt (by omega), ← show u.t2 = W.xlo from t2]

/-- What `r14` has after the code that looks whether a source is in the content. -/
theorem at14_if {D r x y z : Nat} (hy : y = cl - 1) (hz : z = (ct + 18446744073709551616 - B) % 18446744073709551616) (base : B + cl = W.lo) (hi : W.lo < 281474976710656) (cb : ct + cl < 281474976710656) (hx : x = D - r) (hD : D < 281474976710656) (pos : 0 < cl) :
    At14 cl ct B D r (if ¬ y < x then (x + z) % 18446744073709551616 else x) := by
  unfold At14; subst hx hy hz; split <;> omega

/-- From the offset to the first 32 bytes of the match. -/
theorem ent_first32 {F' : Pos} (E : Env W A N F) (C : Cont W rel cl ct B) (S : Slots W rel top lim bk dir cl ct B) (T : Tabs W m0) (Cu : Cur c N F' k p) (ht : (c.tok k).toNat = t)
    (lF : B + (offd c t p).len ≤ W.lo + F.len) (cD : cl ≤ (offd c t p).len) (hd : W.lo + 32 ≤ W.hi) (hf : c.flat = f) (h32 : f = true → 32 ≤ p.len) (hl : p.last < W64 ∧ 0 < p.last)
    (s : St) (R : Regs (W.at B) A N k (offd c t p) s) (r12 : s.r12 = t) (r13 : s.r13 = offset c t p) (K : Still W m0 s.m) (O : Ons W A N k m0 cl ct B c t p (ent rel f d) Q s.m) :
    Run (ent rel f d) W Q (endI f) s := by
  have t135 := Cu.good.tok; rw [ht] at t135
  have hr : 0 < bk32 c t p ∧ bk32 c t p ≤ (offd c t p).len := ⟨back_pos Cu ht hl _, Nat.min_le_right ..⟩
  have Li := C.lies E; have base := C.base; have etop := E.top; have room := E.room
  have l4 : B + (offd c t p).len + 64 ≤ W.hi := by omega
  have after := fun m (O : Ons W A N k m0 cl ct B c t p (ent rel f d) Q m) (K : Still W m0 m) => ent_after (rel := rel) (f := f) (d := d) (Q := Q) (m := m) O E C t135 hr.1 l4 cD K
  cases rel with
  | false =>
    obtain rfl := C.none rfl
    obtain rfl : B = W.lo := base
    refine first32_ok ent_match ent_clamp E T Cu ht (by omega) hf h32 hl s R r12 r13 K fun u R' h12 h13 h14 hP => after _ O K u R' h12 (h13 rfl) (.inr ⟨Nat.zero_le _, h14⟩) ⟨fun i a b => ?_, hP.same⟩
    obtain ⟨j, rfl⟩ : ∃ j, i = W.lo + (offd c t p).len + j := ⟨i - (W.lo + (offd c t p).len), by omega⟩
    exact (hP.new _ a b).trans (copv_dst rfl hr.1 hr.2 (Nat.zero_le _) (by omega)).symm
  | true =>
    refine clamp_ok ent_clamp Cu ht hf hl s R r12 r13 fun u R' h12 h13' em => ?_
    rw [← em] at K O
    have after := after _ O K
    have cross := fun (w : St) (Ow : Ons W A N k m0 cl ct B c t p (ent true f d) Q w.m) (Kw : Still W m0 w.m) => ent_cross (f := f) (d := d) (Q := Q) T E C S t135 hr l4 cD hd w Ow Kw
    have hr32 : f = true → min (t / 4) 32 ≤ bk32 c t p := fun x => by
      have ml : min (t / 4) 32 ≤ min (matchLen c t p).1 32 := by rw [matchLen, length]; split <;> dsimp only <;> omega
      have := h32 x
      have l0 : p.len ≤ (offd c t p).len := Nat.le_add_right ..
      rw [bk32, back, ite_eq_left (hf.trans x)]; omega
    have ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ := R'
    have ea : u.ax = B := ax
    have e10 : u.r10 = (offd c t p).len := r10
    have h13 : u.r13 = bk32 c t p := h13'
    clear h13'
    obtain ⟨_, _, _, _, sr⟩ := S.at kp; obtain ⟨f0, f1, t2⟩ := sr rfl
    have pos := C.some rfl
    have cb := (E.sep _ _ (C.ro rfl ct cl (Nat.le_refl _) (by omega)) (by omega)).1
    have h14' := at14_if (D := (offd c t p).len) (r := bk32 c t p) (x := u.r10 - u.r13) f1 f0 base (by omega) cb (by rw [e10, h13]) (by omega) pos
    -- 32 bytes from one of the two buffers.
    have load : ∀ w, At14 cl ct B (offd c t p).len (bk32 c t p) w → ¬ ((offd c t p).len - bk32 c t p < cl ∧ cl - 1 - ((offd c t p).len - bk32 c t p) < t / 4) → min (t / 4) 32 ≤ bk32 c t p →
        ∃ X, (((((B + w : Nat) : Int) - ((0 : Nat) : Int)) % 18446744073709551616).toNat = X) ∧ Rd W X 32 ∧
          ∀ j, j < min (t / 4) 32 → u.m (X + j) = copv W cl ct B (offd c t p).len (bk32 c t p) u.m (B + (offd c t p).len + j) := by
      intro w h nc hm
      have src := fun Y h => src_ok (r := bk32 c t p) (mb := u.m) (D := (offd c t p).len) (q := 0) (q' := 0) (w := min (t / 4) 32) (Y := Y) Li base hr cD .start (by omega) (by omega) h
      rcases h with ⟨a, b, _⟩ | ⟨a, b⟩
      · exact ⟨_, rfl, by rw [show (((((B + w : Nat) : Int) - ((0 : Nat) : Int)) % 18446744073709551616).toNat) = ct + ((offd c t p).len - bk32 c t p) by omega]; exact .inr (.inr (C.ro rfl _ _ (by omega) (by omega))),
          src _ (.inl ⟨by omega, by omega⟩)⟩
      · exact ⟨_, rfl, .inl (.inl ⟨by omega, by omega⟩), src _ (.inr ⟨by omega, by omega⟩)⟩
    generalize hrr : bk32 c t p = r at *
    generalize hD : (offd c t p).len = D at *
    cases f with
    | true =>
      simp only [ite_true] at h12
      uc
      iterate 7 x1
      simp only [holds, Option.map_some, Option.some.injEq, Bool.not_eq_true', decide_eq_false_iff_not]
      x1; xj h
      · have hc : D - r < cl ∧ cl - 1 - (D - r) < t / 4 := by omega
        refine cross _ O K ⟨ax, cx, dx, bx, si, di, r8, r9, r10.trans hD.symm, r11, rt, kp⟩ h12 h13 hc.1 ?_ (by dsimp only; omega) ?_ hc.2 <;>
        each_goal
          rcases h14' with ⟨_, y, z⟩ | ⟨y, _⟩
          · first | exact y | exact z
          · omega
      · have nc : ¬ (D - r < cl ∧ cl - 1 - (D - r) < t / 4) := by omega
        obtain ⟨X, eX, rX, vX⟩ := load _ h14' nc (hr32 rfl)
        refine Run.i ?_ ?_
        · run_ok; nw; rw [ea, eX]; exact rX
        run_next
        nw
        rw [ea, eX]
        x1
        refine after _ ⟨rfl, cx, dx, bx, si, di, r8, r9, r10.trans hD.symm, r11, rt, kp⟩ h12 h13 h14' ?_
        exact Ag.start.stgq (min (t / 4) 32) (by first | omega | (dsimp only; omega)) (by omega) (by omega) (by omega) (by omega) fun j hj => by rw [e10]; exact vX j hj
    | false =>
      simp only [Bool.false_eq_true, ite_false] at h12
      uc
      iterate 8 x1
      simp only [holds, Option.map_some, Option.some.injEq, Bool.not_eq_true', decide_eq_false_iff_not]
      x1; xj h
      · have hc : D - r < cl ∧ cl - 1 - (D - r) < t / 4 := by omega
        refine cross _ O K ⟨ax, cx, dx, bx, si, di, r8, r9, r10.trans hD.symm, r11, rt, kp⟩ (by dsimp only; omega) h13 hc.1 ?_ (by dsimp only; omega) ?_ hc.2 <;>
        each_goal
          rcases h14' with ⟨_, y, z⟩ | ⟨y, _⟩
          · first | exact y | exact z
          · omega
      have nc : ¬ (D - r < cl ∧ cl - 1 - (D - r) < t / 4) := by omega
      x1; xj h2
      · -- It overlaps: a row of the table says which byte goes where.
        have a14 : cl ≤ D - r := by omega
        have x14 := h14'.resolve_left (fun x => by omega)
        have gp := T.pat r (by omega)
        have bp := E.bnd gp (by decide)
        have et : ∀ j, j < 32 → u.m (W.glob 1 + r * 32 + j) = m0 (W.glob 1 + 32 * r + j) := fun j hj => by
          rw [show W.glob 1 + r * 32 = W.glob 1 + 32 * r by omega]; exact K.byte gp hj
        refine Run.keep14 (fun x => x = D - r) x14.2 fun x hx => ?_
        dsimp only
        uc
        iterate 5 x1
        xr (by rw [h13, show W.glob 1 + r * 32 = W.glob 1 + 32 * r by omega]; exact gp)
        iterate 3 x1
        refine .jmp (after _ ⟨ax, cx, dx, bx, si, di, r8, r9, r10.trans hD.symm, r11, rt, kp⟩ (by dsimp only; omega) h13 (.inr ⟨a14, hx⟩) ?_)
        refine Ag.start.stgq (min (t / 4) 32) (by first | omega | (dsimp only; omega)) (by omega) (by omega) (by omega) (by omega) fun j hj => ?_
        have := Nat.mod_lt j hr.1
        rw [e10, h13, ea]
        simp only [et j (by omega)]
        refine (pat_val (m := u.m) (S := B + x) (T := fun j => m0 (W.glob 1 + 32 * r + j)) (T.patv r j (by omega) (by omega))).trans (.trans ?_ (copv_mod hr.1 hr.2).symm)
        rw [ix, ite_eq_right (by omega), vw_dst base (by omega) (by omega)]; congr 1; omega
      · obtain ⟨X, eX, rX, vX⟩ := load _ h14' nc (by omega)
        refine Run.i ?_ ?_
        · run_ok; nw; rw [ea, eX]; exact rX
        run_next
        nw
        rw [ea, eX]
        x1
        refine .jmp (after _ ⟨rfl, cx, dx, bx, si, di, r8, r9, r10.trans hD.symm, r11, rt, kp⟩ (by dsimp only; omega) h13 h14' ?_)
        exact Ag.start.stgq (min (t / 4) 32) (by first | omega | (dsimp only; omega)) (by omega) (by omega) (by omega) (by omega) fun j hj => by rw [e10]; exact vX j hj
end
end Minlz.Simd.AMD64
