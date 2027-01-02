import Minlz.Simd.AMD64.EntFirst
/-! The AVX2 loops for SIMD blocks with a phrase book, or with a content in a buffer of its own: the first 32 literals of an operation, with what is added to them. -/
namespace Minlz.Simd.AMD64
open Minlz.Asm
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {N top lim bk dir cl ct B : Nat} {m0 : Nat → Byte} {Q : St → Prop} {rel f d : Bool} {c : Chunk} {F : Pos} {k t r : Nat} {p : Pos}

/-- 32 bytes of the output, from `r` before `D` on, that are not partly in the content and partly in `dst`. -/
theorem _root_.Minlz.Simd.Cont.load (C : Cont W true cl ct B) (E : Env W A N F) {D w : Nat} (h : At14 cl ct B D r w) (nc : ¬ (D - r < cl ∧ cl - 1 - (D - r) < 31)) (hh : B + D + 32 ≤ W.hi) :
    ∃ X, ((((B + w : Nat) : Int) - ((0 : Nat) : Int)) % 18446744073709551616).toNat = X ∧ Rd W X 32 ∧ Rd W X 16 ∧ ∀ (m : Nat → Byte) j, j < 32 → m (X + j) = vw W cl ct m (D - r + j) := by
  have base := C.base; have etop := E.top; have cs := C.some rfl
  have cb := (E.sep _ _ (C.ro rfl ct cl (Nat.le_refl _) (by omega)) cs).1
  rcases h with ⟨a, b, _⟩ | ⟨a, b⟩
  · exact ⟨ct + (D - r), by omega, .inr (.inr (C.ro rfl _ _ (by omega) (by omega))), .inr (.inr (C.ro rfl _ _ (by omega) (by omega))), fun m j hj => vw_in (w := 32) (by omega) hj⟩
  · refine ⟨B + (D - r), by omega, .inl (.inl ⟨by omega, by omega⟩), .inl (.inl ⟨by omega, by omega⟩), fun m j hj => ?_⟩
    rw [vw_dst base (by omega) (by omega)]; congr 1; omega

/-- Where the bytes that are added begin in the content and end in `dst`. -/
theorem ent_dcross (T : Tabs W m0) (E : Env W A N F) (C : Cont W true cl ct B) (S : Slots W true top lim bk dir cl ct B) (hr : 0 < r ∧ r ≤ p.len) (l4 : B + p.len + 64 ≤ W.hi) (hd : W.lo + 32 ≤ W.hi)
    (h32 : f = true → 32 ≤ r) (hc : p.len - r < cl) (lt : cl - 1 - (p.len - r) < 31) (u : St) (R : Regs (W.at B) A N k p u) (h14 : (B + u.r14) % W64 = ct + (p.len - r))
    (h15 : (if f then u.r13 else u.r15) = cl - 1 - (p.len - r)) (h13 : f = false → u.r13 = r) (K : Still W m0 u.m)
    (g : ∀ v : St, Regs (W.at B) A N k p v → v.r12 = u.r12 → v.x0 = u.x0 → (∀ i, ¬ (W.xlo ≤ i ∧ i < W.xhi) → v.m i = u.m i) → (∀ j, j < 32 → v.x1 j = vw W cl ct u.m (p.len - r + ix r j)) →
      Run (ent true f true) W Q (ent true f true .dadd) v) : Run (ent true f true) W Q (ent true f true .dcross) u := by
  have base := C.base; have etop := E.top
  have ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ := R
  have ea : u.ax = B := ax
  obtain ⟨_, _, _, _, sr⟩ := S.at kp; obtain ⟨f0, f1, t2⟩ := sr rfl
  have ⟨x1, x2, x3, x4⟩ := C.buf rfl
  have cb := (E.sep _ _ (C.ro rfl ct cl (Nat.le_refl _) (by omega)) (by omega)).1
  generalize hii : p.len - r = i at *
  obtain ⟨n, hi⟩ : ∃ n, i + n = cl := ⟨cl - i, by omega⟩
  have hn : n ≤ 32 := by omega
  have e1 : ((((u.ax + u.r14 : Nat) : Int) - ((0 : Nat) : Int)) % 18446744073709551616).toNat = ct + i := by omega
  cases f with
  | true =>
    have h32 := h32 rfl
    simp only [ite_true] at h15
    uc
    gather
    xb
    refine .jmp (g _ ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ rfl rfl hg.2 fun j hj => ?_)
    try dsimp only
    rw [ix, ite_eq_right (by omega), Nat.mod_eq_of_lt (by omega), ← hg.1 j hj, ← show u.t2 = W.xlo from t2]
  | false =>
    have h13 := h13 rfl
    simp only [Bool.false_eq_true, ite_false] at h15
    uc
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
      x1; x1
      refine .jmp (g _ ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ rfl rfl hg.2 fun j hj => ?_)
      try dsimp only
      rw [h13]
      simp only [et j hj]
      refine (pat_val (m := m2) (S := u.t2) (T := fun j => m0 (W.glob 1 + 32 * r + j)) (T.patv r j (by omega) hj)).trans ?_
      have := Nat.mod_lt j hr.1; have := Nat.mod_le j r
      rw [show u.t2 = W.xlo from t2, ix, ite_eq_right (by omega), hg.1 _ (by omega)]
    · xb
      refine .jmp (g _ ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ rfl rfl hg.2 fun j hj => ?_)
      try dsimp only
      rw [ix, ite_eq_right (by omega), Nat.mod_eq_of_lt (by omega), ← hg.1 j hj, ← show u.t2 = W.xlo from t2]

theorem ent_dadd : ent true f true .dadd = .i (.vadd .x0 .x0 .x1) :: litI f true := by cases f <;> rfl

/-- The first 32 literals, with what is added to them, which can be in the content. -/
theorem ent_x0R (T : Tabs W m0) (E : Env W A N F) (H : A.Has m0 c) (C : Cont W true cl ct B) (S : Slots W true top lim bk dir cl ct B) (lt : k < N) (l3 : p.lit ≤ F.lit) (l4 : B + p.len + 64 ≤ W.hi)
    (cD : cl ≤ p.len) (hd : W.lo + 32 ≤ W.hi) (ht : (c.tok k).toNat = t) (hf : c.flat = f) (hdl : c.delta = true) (h32 : f = true → 32 ≤ p.len) (hl : p.last < W64 ∧ 0 < p.last) (s : St)
    (R : Regs (W.at B) A N k p s) (K : Still W m0 s.m)
    (g : ∀ u : St, Regs (W.at B) A N k p u → u.r12 = t → (∀ i, ¬ (W.xlo ≤ i ∧ i < W.xhi) → u.m i = s.m i) → (∀ j, j < 32 → u.x0 j = litv W cl ct B c p s.m (B + p.len + j)) →
      Run (ent true f true) W Q (litI f true) u) : Run (ent true f true) W Q (x0R f) s := by
  have base := C.base; have etop := E.top; have cs := C.some rfl
  unfold x0R
  refine lits_ok E H lt l3 ht R K fun v R h12 em hv' => ?_
  rw [← em] at K g
  have ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ := R
  have ea : v.ax = B := ax
  obtain ⟨_, _, _, _, sr⟩ := S.at kp; obtain ⟨f0, f1, t2⟩ := sr rfl
  have cb := (E.sep _ _ (C.ro rfl ct cl (Nat.le_refl _) (by omega)) cs).1
  have fin : ∀ (r : Nat) (u : St), r = min (if c.flat then max p.last 32 else p.last) p.len → Regs (W.at B) A N k p u → u.r12 = t → (∀ i, ¬ (W.xlo ≤ i ∧ i < W.xhi) → u.m i = v.m i) → u.x0 = v.x0 →
      (∀ j, j < 32 → u.x1 j = vw W cl ct v.m (p.len - r + ix r j)) → Run (ent true f true) W Q (ent true f true .dadd) u := by
    each_goal
      intro r u hr R' u12 um u0 u1
      rw [ent_dadd]
      have ⟨ax', cx', dx', bx', si', di', r8', r9', r10', r11', rt', kp'⟩ := R'
      x1
      refine g _ ⟨ax', cx', dx', bx', si', di', r8', r9', r10', r11', rt', kp'⟩ u12 um fun j hj => ?_
      try dsimp only
      rw [u0, hv' j hj, u1 j hj]
      show _ = lit (W.virt cl) c p (vw W cl ct v.m) (B + p.len + j - B)
      rw [lit, show B + p.len + j - B - ((W.virt cl).lo + p.len) = j by first | omega | (dsimp only; omega), refm_ix (W := W.virt cl) hdl hr hl.2 (fun z => by omega) hj]
      congr 2; first | omega | (dsimp only; omega)
  cases f with
  | true =>
    have h32 := h32 rfl
    simp only [ite_true]
    iterate 4 x1
    simp only [holds, if_max]
    iterate 2 x1
    simp only [holds, Option.bind_some, Option.map_some, if_min]
    rw [r9, r10]
    have hr : min (max p.last 32) p.len = min (if c.flat then max p.last 32 else p.last) p.len := by rw [hf]; rfl
    have h1 : 32 ≤ min (max p.last 32) p.len ∧ min (max p.last 32) p.len ≤ p.len := by omega
    generalize min (max p.last 32) p.len = r at *
    iterate 7 x1
    simp only [holds, Option.map_some, Option.some.injEq, Bool.not_eq_true', decide_eq_false_iff_not]
    have h14' := at14_if (D := p.len) (r := r) f1 f0 base (by omega) cb rfl (by omega) cs
    x1; xj h
    · have hc : p.len - r < cl ∧ cl - 1 - (p.len - r) < 31 := by omega
      refine ent_dcross (f := true) T E C S ⟨by omega, h1.2⟩ l4 hd (fun _ => h1.1) hc.1 hc.2 _ ⟨ax, cx, dx, bx, si, di, r8, by first | rfl | exact r9, by first | rfl | exact r10, r11, rt, kp⟩ ?_ ?_ (fun x => nomatch x) K
        fun u R' u12 u0 um u1 => fin r u hr R' (u12.trans h12) um u0 u1
      · rcases h14' with ⟨_, y, z⟩ | ⟨y, _⟩
        · exact y
        · omega
      · simp only [ite_true]; omega
    · obtain ⟨X, eX, rX, _, vX⟩ := C.load E h14' (by omega) (by omega)
      refine Run.i ?_ ?_
      · run_ok; nw; rw [ea, eX]; exact rX
      run_next
      nw
      rw [ea, eX]
      refine .jmp (fin r _ hr ⟨by first | rfl | exact ax, cx, dx, bx, si, di, r8, by first | rfl | exact r9, by first | rfl | exact r10, r11, rt, kp⟩ h12 (fun _ _ => rfl) rfl fun j hj => ?_)
      try dsimp only
      rw [vX v.m j hj, ix, ite_eq_right (by omega), Nat.mod_eq_of_lt (by omega)]
  | false =>
    simp only [Bool.false_eq_true, ite_false]
    iterate 3 x1
    simp only [holds, Option.bind_some, Option.map_some, if_min]
    rw [r9, r10]
    have hr : min p.last p.len = min (if c.flat then max p.last 32 else p.last) p.len := by rw [hf]; rfl
    have h1 : 0 < min p.last p.len ∧ min p.last p.len ≤ p.len := by omega
    generalize min p.last p.len = r at *
    iterate 7 x1
    simp only [holds, Option.map_some, Option.some.injEq, Bool.not_eq_true', decide_eq_false_iff_not]
    have h14' := at14_if (D := p.len) (r := r) f1 f0 base (by omega) cb rfl (by omega) cs
    x1; xj h
    · have hc : p.len - r < cl ∧ cl - 1 - (p.len - r) < 31 := by omega
      refine ent_dcross (f := false) T E C S h1 l4 hd (fun x => nomatch x) hc.1 hc.2 _ ⟨ax, cx, dx, bx, si, di, r8, by first | rfl | exact r9, by first | rfl | exact r10, r11, rt, kp⟩ ?_ ?_ (fun _ => rfl) K
        fun u R' u12 u0 um u1 => fin r u hr R' (u12.trans h12) um u0 u1
      · rcases h14' with ⟨_, y, z⟩ | ⟨y, _⟩
        · exact y
        · omega
      · simp only [Bool.false_eq_true, ite_false]; omega
    obtain ⟨X, eX, rX, rY, vX⟩ := C.load E h14' (by omega) (by omega)
    x1; xj h2
    · rw [(⟨rfl, rfl⟩ : HasDelta (ent true false true) (litI false true)).pat]
      have gp := T.pat r (by omega)
      have bp := E.bnd gp (by decide)
      have et : ∀ j, j < 32 → v.m (W.glob 1 + r * 32 + j) = m0 (W.glob 1 + 32 * r + j) := fun j hj => by
        rw [show W.glob 1 + r * 32 = W.glob 1 + 32 * r by omega]; exact K.byte gp hj
      refine Run.keep14 (fun x => ((((B + x : Nat) : Int) - ((0 : Nat) : Int)) % 18446744073709551616).toNat = X) eX fun x eX => ?_
      dsimp only
      x1; x1
      refine Run.i ?_ ?_
      · run_ok; nw; rw [ea, eX]; exact rX
      run_next
      nw
      rw [ea, eX]
      refine Run.i ?_ ?_
      · run_ok; nw; rw [eX]; exact rY
      run_next
      nw
      rw [eX]
      xr (by rw [show W.glob 1 + r * 32 = W.glob 1 + 32 * r by omega]; exact gp)
      x1; x1
      refine .jmp (fin r _ hr ⟨by first | rfl | exact ax, cx, dx, bx, si, di, r8, by first | rfl | exact r9, by first | rfl | exact r10, r11, rt, kp⟩ h12 (fun _ _ => rfl) rfl fun j hj => ?_)
      try dsimp only
      simp only [et j hj]
      refine (pat_val (m := v.m) (S := X) (T := fun j => m0 (W.glob 1 + 32 * r + j)) (T.patv r j (by omega) hj)).trans ?_
      have := Nat.mod_lt j h1.1
      exact vX v.m _ (by unfold ix; rw [ite_eq_right (by omega)]; omega)
    · refine Run.i ?_ ?_
      · run_ok; nw; rw [ea, eX]; exact rX
      run_next
      nw
      rw [ea, eX]
      refine .jmp (fin r _ hr ⟨by first | rfl | exact ax, cx, dx, bx, si, di, r8, by first | rfl | exact r9, by first | rfl | exact r10, r11, rt, kp⟩ h12 (fun _ _ => rfl) rfl fun j hj => ?_)
      try dsimp only
      rw [vX v.m j hj, ix, ite_eq_right (by omega), Nat.mod_eq_of_lt (by omega)]

/-- From the start of an operation to its first 32 literals. -/
theorem ent_x0 (T : Tabs W m0) (E : Env W A N F) (H : A.Has m0 c) (C : Cont W rel cl ct B) (S : Slots W rel top lim bk dir cl ct B) (lt : k < N) (l3 : p.lit ≤ F.lit) (l4 : B + p.len ≤ W.lo + F.len)
    (cD : cl ≤ p.len) (hd : W.lo + 32 ≤ W.hi) (ht : (c.tok k).toNat = t) (hf : c.flat = f) (hdl : c.delta = d) (pos : 0 < p.len) (h32 : f = true → 32 ≤ p.len) (hl : p.last < W64 ∧ 0 < p.last) (s : St)
    (R : Regs (W.at B) A N k p s) (K : Still W m0 s.m)
    (g : ∀ u : St, Regs (W.at B) A N k p u → u.r12 = t → vw W cl ct u.m = vw W cl ct s.m → Still W m0 u.m → (∀ j, j < 32 → u.x0 j = litv W cl ct B c p u.m (B + p.len + j)) →
      Run (ent rel f d) W Q (litI f true) u) : Run (ent rel f d) W Q (if rel && d then x0R f else x0I f d (litI f true)) s := by
  have room := E.room
  cases d with
  | false =>
    simp only [Bool.and_false, Bool.false_eq_true, ite_false, x0I]
    refine lits_ok E H lt l3 ht R K fun u R' h12 em hx => ?_
    refine g u R' h12 (by rw [em]) (em ▸ K) fun j hj => ?_
    show _ = lit (W.virt cl) c p (vw W cl ct u.m) (B + p.len + j - B)
    rw [hx j hj, lit, show B + p.len + j - B - ((W.virt cl).lo + p.len) = j by first | omega | (dsimp only; omega), refm, ite_eq_left (.inl hdl)]; simp
  | true =>
    cases rel with
    | false =>
      obtain rfl := C.none rfl
      obtain rfl : B = W.lo := C.base
      simp only [Bool.false_and, Bool.false_eq_true, ite_false]
      refine x0_ok E H T lt l3 (by omega) ht R K hl (fun _ z => by omega) hf hdl h32 (fun x _ => by subst x; exact ent_delta) fun u R' h12 em hx => ?_
      exact g u R' h12 (by rw [em]) (em ▸ K) fun j hj => (hx j hj).trans (litv_lo (by omega)).symm
    | true =>
      simp only [Bool.and_self, ite_true]
      refine ent_x0R T E H C S lt l3 (by omega) cD hd ht hf hdl h32 hl s R K fun u R' h12 em hx => ?_
      have ev := C.vw_buf E rfl em
      exact g u R' h12 ev (C.still_buf rfl em K) fun j hj => (hx j hj).trans (by show lit _ _ _ _ _ = lit _ _ _ _ _; rw [ev])
end Minlz.Simd.AMD64
