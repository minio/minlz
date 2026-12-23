import Minlz.Decode.Tac
/-! Copies that go forward from the first byte, which may overlap: the loops. -/
namespace Minlz.Decode
set_option maxHeartbeats 1000000

/-- Memory in the middle of a copy that began with `m0`: only `D` to `e` has changed, and up to `q` it is what should be there
in the end, `G`. -/
structure Ag (m0 m G : Nat → Byte) (D e q : Nat) : Prop where
  new : ∀ i, D ≤ i → i < q → m i = G i
  same : ∀ i, ¬ (D ≤ i ∧ i < e) → m i = m0 i
theorem Ag.start {m0 G D e} : Ag m0 m0 G D e D := ⟨fun _ _ _ => by omega, fun _ _ => rfl⟩
/-- A store at `a` of `w` bytes, of which the first `g` are right. -/
theorem Ag.stg {m0 m G D e q a w v} (h : Ag m0 m G D e q) (g : Nat) (h1 : D ≤ a) (h2 : a + w ≤ e) (h3 : a ≤ q) (h4 : g ≤ w)
    (hv : ∀ j, j < g → v j = G (a + j)) : Ag m0 (put m a w v) G D e (a + g) := by
  refine ⟨fun i hi hq => ?_, fun i hi => ?_⟩ <;> simp only [put]
  · split
    · next c => rw [hv _ (by omega)]; congr 1; omega
    · next c => exact h.new i hi (by omega)
  · rw [ite_eq_right (by omega)]; exact h.same i hi
theorem Ag.st {m0 m G D e q a w v} (h : Ag m0 m G D e q) (h1 : D ≤ a) (h2 : a + w ≤ e) (h3 : a ≤ q)
    (hv : ∀ j, j < w → v j = G (a + j)) : Ag m0 (put m a w v) G D e (max q (a + w)) := by
  refine ⟨fun i hi hq => ?_, fun i hi => ?_⟩ <;> simp only [put]
  · split
    · next c => rw [hv _ (by omega)]; congr 1; omega
    · next c => exact h.new i hi (by omega)
  · rw [ite_eq_right (by omega)]; exact h.same i hi
theorem Ag.to {m0 m G D e q q'} (h : Ag m0 m G D e q) (k : q' ≤ q) : Ag m0 m G D e q' := ⟨fun i a b => h.new i a (by omega), h.same⟩
/-- With an overlapping copy, what is before `D` is right too. -/
theorem Ag.low {m0 m D off e q x} (h : Ag m0 m (spec m0 D off) D e q) (hx : x < q) : m x = spec m0 D off x := by
  by_cases c : x < D
  · rw [spec_old c]; exact h.same x (by omega)
  · exact h.new x (by omega) hx
theorem Ag.mtd {W m0 m D off e n} (h : Ag m0 m (spec m0 D off) D e (D + n)) (l : W.lo ≤ D) (l' : e ≤ W.hi) : Mtd W m0 m D off n :=
  ⟨fun _ _ h2 => h.low h2, fun i h1 => h.same i (by omega)⟩
theorem Ag.cpd {W m0 m D S e n} (h : Ag m0 m (fun i => m0 (i - D + S)) D e (D + n)) (l : W.lo ≤ D) (l' : e ≤ W.hi) : Cpd W m0 m D S n :=
  ⟨fun i _ => (h.new _ (by omega) (by omega)).trans (congrArg m0 (by omega)), fun i _ h2 => h.same i (by omega), fun i h1 => h.same i (by omega)⟩
theorem Run.cutg {Lab} {code : Lab → List (Ln Lab)} {W Q c} {s : St} {m0 G D e q} (h : Ag m0 s.m G D e q)
    (k : ∀ m, Ag m0 m G D e q → Run code W Q c { s with m := m }) : Run code W Q c s := k s.m h

theorem Run.cutgg {Lab} {code : Lab → List (Ln Lab)} {W Q c} {s : St} {m0 G D e a w v m} (h : Ag m0 m G D e a) (g : Nat)
    (e' : s.m = put m a w v) (h1 : D ≤ a) (h2 : a + w ≤ e) (h4 : g ≤ w) (hv : ∀ j, j < g → v j = G (a + j))
    (k : ∀ m, Ag m0 m G D e (a + g) → Run code W Q c { s with m := m }) : Run code W Q c s :=
  k s.m (e' ▸ h.stg g h1 h2 (Nat.le_refl _) h4 hv)

macro "part" : tactic => `(tactic|
  ((try rw [byte_lower (by omega)]); (try rw [byte_low (by omega)]); (try rw [byte_le _ _ (by omega)]); try dsimp only))
set_option hygiene false in
/-- Runs to the next jump, and after each store keeps only what `hP` says of the memory. `v` proves the bytes stored. -/
macro "xg" v:tactic : tactic => `(tactic|
  repeat (x1; try (refine Run.cutg (Ag.st hP ?_ ?_ ?_ ?_) ?_
                   · omega
                   · omega
                   · omega
                   · intro j hj; part; $v
                   intro m hP; dsimp only)))
/-- The source is apart from where the copy goes. -/
macro "apart" : tactic => `(tactic| (refine (Ag.same (by assumption) _ (by omega)).trans ?_; congr 1; omega))
/-- The source is a multiple of `off` back, by `hk`, and in what is right already. -/
macro "back" hk:term : tactic => `(tactic| (refine (Ag.low (by assumption) (by omega)).trans (spec_per (by assumption) $hk (by omega) (by omega))))

/-! ### arm64: 32 bytes at a time -/
/-- At `p`, with `left` bytes to go: `src` is where the next come from. `S` and `D` are where the copy began. -/
abbrev By32 (over : Bool) (keep : List R) (S n src dst left : St → Nat) (l l' : Lab) : Prop :=
  ∀ {W : World} {Q : St → Prop} (m0 : Nat → Byte) (s : St) (G : Nat → Byte),
    (if over then ∃ off, 32 ≤ off ∧ W.lo + off ≤ s.si ∧ S s + off = s.si ∧ G = spec m0 s.si off
     else Cp W s.si (S s) (n s) (n s) ∧ G = fun i => m0 (i - s.si + S s)) →
    W.lo ≤ s.si → s.si + n s ≤ W.hi → W.hi < 281474976710656 → 32 ≤ n s →
    Ag m0 s.m G s.si (s.si + n s) (dst s) → s.si ≤ dst s → src s + s.si = dst s + S s → dst s + left s = s.si + n s → 32 ≤ left s →
    (∀ t, Same keep s t → Ag m0 t.m G s.si (s.si + n s) (s.si + n s) → Run (code .arm64) W Q (code .arm64 l') t) →
    Run (code .arm64) W Q (code .arm64 l) s
set_option hygiene false in
macro "by32" left:term : tactic => `(tactic|
  (intro W Q m0 s G hG lo hi top h1 hP hD h2 h3 h4 k
   dsimp only at *
   generalize hj : $left s = j
   induction j using Nat.strongRecOn generalizing s with
   | _ j ih =>
   dsimp only at hj
   first
     | (obtain ⟨off, o1, o2, o3, rfl⟩ := hG
        have o0 : 0 < off := by omega
        have hk : Mul off off := .one
        uc; xg (back hk); xj h
        · refine ih _ ?_ _ ⟨off, o1, o2, o3, rfl⟩ lo hi h1 (hP.to ?_) ?_ ?_ ?_ ?_ k rfl <;> dsimp only <;> omega
        · xg (back hk)
          exact .jmp (k _ (by same) (hP.to (by omega))))
     | (obtain ⟨c, rfl⟩ := hG
        have ⟨_, _, n0, nw, src, off, top'⟩ := c
        uc; xg apart; xj h
        · refine ih _ ?_ _ ⟨c, rfl⟩ lo hi h1 (hP.to ?_) ?_ ?_ ?_ ?_ k rfl <;> dsimp only <;> omega
        · xg apart
          exact .jmp (k _ (by same) (hP.to (by omega))))))

theorem fast_litcopy_by32 : By32 false keepL (·.r8) (·.r12) (·.r10) (·.r11) (·.r13) .fast_litcopy_longlarge_big_loop_back .fast_litcopy_done := by
  by32 (·.r13)
theorem fast_copy_long_by32 : By32 true keepF (·.r11) (·.r12) (·.r13) (·.r14) (·.r15) .fast_copy_long_longlarge_big_loop_back .fast_copy_done := by
  by32 (·.r15)
theorem fast_copy_by32 : By32 false keepF (·.r11) (·.r12) (·.r13) (·.r14) (·.r15) .fast_copy_longlarge_big_loop_back .fast_copy_done := by
  by32 (·.r15)
theorem remain_litcopy_by32 : By32 false keepR (·.r8) (·.dx) (·.bx) (·.r10) (·.r11) .remain_litcopy_longlarge_big_loop_back .remain_litcopy_done := by
  by32 (·.r11)
theorem remain_copy_long_by32 : By32 true keepR (·.bx) (·.dx) (·.r10) (·.r11) (·.r12) .remain_copy_long_longlarge_big_loop_back .remain_copy_done := by
  by32 (·.r12)
theorem remain_copy_by32 : By32 false keepR (·.bx) (·.dx) (·.r10) (·.r11) (·.r12) .remain_copy_longlarge_big_loop_back .remain_copy_done := by
  by32 (·.r12)

end Minlz.Decode
