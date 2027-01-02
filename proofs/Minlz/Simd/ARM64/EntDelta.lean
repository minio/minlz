import Minlz.Simd.ARM64.EntFirst
/-! The NEON loops for SIMD blocks with a phrase book, or with a content in a buffer of its own: the first 32 literals of an operation, with what is added to them. -/
namespace Minlz.Simd.ARM64
open Minlz.Asm
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {N top bk dir cl ct B : Nat} {m0 : Nat → Byte} {Q : St → Prop} {rel f d : Bool} {c : Chunk} {F : Pos} {o : O} {r : St} {t z : Nat} {p : Pos}

theorem Run.keep15 {κ : Lab → L} {c' : L} {s : St} (P : Nat → Prop) (h : P s.r15) (k : ∀ x, P x → Run κ W Q c' { s with r15 := x }) : Run κ W Q c' s := k s.r15 h

/-- Where the bytes that are added begin in the content and end in `dst`. -/
theorem ent_dcross (E : Env W A N F) (I : Again W A N bk dir true B) (C : Cont W true cl ct B) (Hd : Hold W top true ct B r) (hr : 0 < z ∧ z ≤ p.len) (l4 : B + p.len + 64 ≤ W.hi) (hd : W.lo + 32 ≤ W.hi)
    (hc : p.len - z < cl) (lt : cl - 1 - (p.len - z) < 31) (u : St) (R : Regs (W.at B) A r p u) (h15 : u.r15 = B + (p.len - z)) (ht2 : u.t2 = cl - 1 - (p.len - z))
    (g : ∀ v : St, Regs (W.at B) A r p v → v.r13 = u.r13 → v.t1 = u.t1 → v.x0 = u.x0 → v.x1 = u.x1 → (∀ i, ¬ (W.xlo ≤ i ∧ i < W.xhi) → v.m i = u.m i) →
      (∀ j, j < 32 → (if j < 16 then v.x2 j else v.x3 (j - 16)) = vw W cl ct u.m (p.len - z + j)) → Run (ent true f true) W Q (ent true f true (.dloaded o)) v) :
    Run (ent true f true) W Q (ent true f true (.dcross o)) u := by
  have base := C.base; have etop := E.top
  have ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R
  have eg : u.g 3 = W.lo := by rw [hg]; exact (Hd.rel rfl).2
  have ef : u.f3 = (ct + 18446744073709551616 - B) % 18446744073709551616 := f3.trans (Hd.rel rfl).1
  have ib := I.buf rfl
  have ⟨x1, x2, x3, x4⟩ := C.buf rfl
  have cb := (E.sep _ _ (C.ro rfl ct cl (Nat.le_refl _) (by omega)) (by omega)).1
  generalize hii : p.len - z = i at *
  obtain ⟨n, hi⟩ : ∃ n, i + n = cl := ⟨cl - i, by omega⟩
  have hn : n ≤ 32 := by omega
  have e1 : (u.r15 + u.f3) % 18446744073709551616 = ct + i := by omega
  uc
  gather
  refine .jmp (g _ ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ rfl rfl rfl rfl hg'.2 fun j hj => ?_)
  try dsimp only
  rw [ld2_eq, ib]; exact hg'.1 j hj

/-- The first 32 literals, with what is added to them, which can be in the content. -/
theorem ent_opR (T : Tabs W m0) (E : Env W A N F) (H : A.Has m0 c) (I : Again W A N bk dir true B) (C : Cont W true cl ct B) (Hd : Hold W top true ct B r) (l3 : p.lit ≤ F.lit) (l4 : B + p.len + 64 ≤ W.hi)
    (cD : cl ≤ p.len) (hd : W.lo + 32 ≤ W.hi) (h0 : bt r.f0 o.num = t) (hf : c.flat = f) (hdl : c.delta = true) (h32 : f = true → 32 ≤ p.len) (hl : p.last < W64 ∧ 0 < p.last) (s : St)
    (R : Regs (W.at B) A r p s) (K : Still W m0 s.m)
    (g : ∀ u : St, Regs (W.at B) A { r with f0 := o.sh r.f0 } p u → u.r13 = t → (∀ i, ¬ (W.xlo ≤ i ∧ i < W.xhi) → u.m i = s.m i) →
      (∀ j, j < 32 → (if j < 16 then u.x0 j else u.x1 (j - 16)) = litv W cl ct B c p s.m (B + p.len + j)) → Run (ent true f true) W Q (litI o) u) : Run (ent true f true) W Q (opR f o) s := by
  have base := C.base; have etop := E.top; have cs := C.some rfl
  unfold opR
  refine lits_ok E H l3 R K h0 fun v R v13 em hv' => ?_
  rw [← em] at K g
  have Hd : Hold W top true ct B { r with f0 := o.sh r.f0 } := Hd.to rfl rfl
  have ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R
  have e10 : v.r10 = B + p.len := r10
  have eg : v.g 3 = W.lo := by rw [hg]; exact (Hd.rel rfl).2
  have ef : v.f3 = (ct + 18446744073709551616 - B) % 18446744073709551616 := f3.trans (Hd.rel rfl).1
  have cb := (E.sep _ _ (C.ro rfl ct cl (Nat.le_refl _) (by omega)) cs).1
  refine srcI_ok (B := B) (by omega) R (fun h => nomatch h) fun a z1 z2 z3 => ?_
  have hz : min (if f then max p.last 32 else p.last) p.len = min (if c.flat then max p.last 32 else p.last) p.len := by rw [hf]
  have h1 : 0 < min (if f then max p.last 32 else p.last) p.len ∧ min (if f then max p.last 32 else p.last) p.len ≤ p.len := by split <;> omega
  have h32' : f = true → 32 ≤ min (if f then max p.last 32 else p.last) p.len := fun x => by have := h32 x; rw [x]; simp only [ite_true]; omega
  generalize min (if f then max p.last 32 else p.last) p.len = z at *
  -- With the bytes that are added in `x2` and `x3`.
  have fin : ∀ u : St, Regs (W.at B) A { r with f0 := o.sh r.f0 } p u → u.r13 = t → u.t1 = z → u.x0 = v.x0 → u.x1 = v.x1 → (∀ i, ¬ (W.xlo ≤ i ∧ i < W.xhi) → u.m i = v.m i) →
      (∀ j, j < 32 → (if j < 16 then u.x2 j else u.x3 (j - 16)) = vw W cl ct v.m (p.len - z + j)) → Run (ent true f true) W Q (ent true f true (.dloaded o)) u := by
    intro u R' u13 u1 e0 e1 um hx
    rw [ent_delta.dloaded rfl]
    refine adds_ok (e := true) (r := z) (V := fun j => vw W cl ct v.m (p.len - z + j)) ent_delta E T (C.still_buf rfl um K) u1 h32' (fun x => nomatch x) hx fun y0 y1 y4 y5 v' a1 a2 z1 z2 z3 hy => ?_
    have ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R'
    refine g _ ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ u13 um fun j hj => ?_
    try dsimp only
    rw [hy j hj, e0, e1, hv' j hj]
    show _ = lit (W.virt cl) c p (vw W cl ct v.m) (B + p.len + j - B)
    rw [lit, show B + p.len + j - B - ((W.virt cl).lo + p.len) = j by first | omega | (dsimp only; omega), refm_ix (W := W.virt cl) hdl hz hl.2 (fun z => by omega) hj]
    congr 2; first | omega | (dsimp only; omega)
  iterate 4 x1
  xj h
  · have hc : p.len - z < cl ∧ cl - 1 - (p.len - z) < 31 := by omega
    exact ent_dcross E I C Hd h1 l4 hd hc.1 hc.2 _ ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ (by dsimp only; omega) (by dsimp only; omega)
      fun u R' u13 u1 e0 e1 um hx => fin u R' (u13.trans v13) u1 e0 e1 um hx
  · iterate 3 x1
    simp only [holds, Option.some.injEq, decide_eq_true_eq]
    refine Run.keep15 (Src cl ct B p.len z) (src_if (by omega) eg ef base (.inr cb) (by omega)) fun X hS => ?_
    have lX : X < 281474976710656 := by unfold Src at hS; omega
    obtain ⟨rd, val⟩ := C.first (w := 32) hS (by omega) (Nat.le_refl _) (by omega)
    try dsimp only
    refine Run.i ?_ ?_
    · run_ok; nw; exact rd
    run_next
    nw
    refine .jmp (fin _ ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ v13 rfl rfl rfl (fun _ _ => rfl) fun j hj => ?_)
    try dsimp only
    rw [ld2_eq]; exact val v.m j hj

/-- From the start of an operation to its first 32 literals. -/
theorem ent_x0 (T : Tabs W m0) (E : Env W A N F) (H : A.Has m0 c) (I : Again W A N bk dir rel B) (C : Cont W rel cl ct B) (Hd : Hold W top rel ct B r) (l3 : p.lit ≤ F.lit) (l4 : B + p.len ≤ W.lo + F.len)
    (cD : cl ≤ p.len) (hd : W.lo + 32 ≤ W.hi) (h0 : bt r.f0 o.num = t) (hf : c.flat = f) (hdl : c.delta = d) (pos : 0 < p.len) (h32 : f = true → 32 ≤ p.len) (hl : p.last < W64 ∧ 0 < p.last) (s : St)
    (R : Regs (W.at B) A r p s) (K : Still W m0 s.m)
    (g : ∀ u : St, Regs (W.at B) A { r with f0 := o.sh r.f0 } p u → u.r13 = t → vw W cl ct u.m = vw W cl ct s.m → Still W m0 u.m →
      (∀ j, j < 32 → (if j < 16 then u.x0 j else u.x1 (j - 16)) = litv W cl ct B c p u.m (B + p.len + j)) → Run (ent rel f d) W Q (litI o) u) :
    Run (ent rel f d) W Q (if rel && d then opR f o else opI true f d o) s := by
  have room := E.room
  cases d with
  | false =>
    simp only [Bool.and_false, Bool.false_eq_true, ite_false, opI]
    refine lits_ok E H l3 R K h0 fun u R' u13 em hx => ?_
    refine g u R' u13 (by rw [em]) (em ▸ K) fun j hj => ?_
    show _ = lit (W.virt cl) c p (vw W cl ct u.m) (B + p.len + j - B)
    rw [hx j hj, lit, show B + p.len + j - B - ((W.virt cl).lo + p.len) = j by first | omega | (dsimp only; omega), refm, ite_eq_left (.inl hdl)]; simp
  | true =>
    cases rel with
    | false =>
      obtain rfl := C.none rfl
      obtain rfl : B = W.lo := C.base
      simp only [Bool.false_and, Bool.false_eq_true, ite_false]
      refine load_ok (fun _ => ent_delta) E H T l3 (by omega) R K hl (fun _ z => by omega) hdl hf h32 noCst h0 fun u R' u13 em hx => ?_
      exact g u R' u13 (by rw [em]) (em ▸ K) fun j hj => by rw [em]; exact (hx j hj).trans (litv_lo (by omega)).symm
    | true =>
      simp only [Bool.and_self, ite_true]
      refine ent_opR T E H I C Hd l3 (by omega) cD hd h0 hf hdl h32 hl s R K fun u R' u13 em hx => ?_
      have ev := C.vw_buf E rfl em
      exact g u R' u13 ev (C.still_buf rfl em K) fun j hj => (hx j hj).trans (by show lit _ _ _ _ _ = lit _ _ _ _ _; rw [ev])
end Minlz.Simd.ARM64
