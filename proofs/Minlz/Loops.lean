import Minlz.Tac
import Minlz.Omega
/-! Copies of any length, in loops. -/
namespace Minlz.Asm
set_option maxHeartbeats 1000000

/-! ### amd64: with the stores aligned -/
/-- amd64's loop, at offset `ix - 32` of the copy. The first and last 32 bytes are in `x0` to `x3`. `E` is what holds of the
registers afterwards. -/
abbrev Aligned {Lab : Type} (code : Lab → List (Ln Lab)) (E : St → St → Prop) (D S n ix : St → Nat) (l l' : Lab) : Prop :=
  ∀ {W : World} {Q : St → Prop} (m0 : Nat → Byte) (s : St) (A : Nat → Prop), Cp W (D s) (S s) (n s) (n s) → 64 ≤ n s →
    Pt m0 s.m (fun i => m0 (i - (D s) + S s)) (D s) ((D s) + n s) A → (∀ i, (D s) + 32 ≤ i → i + 32 < (D s) + ix s → A i) →
    32 < ix s → ix s ≤ n s → ((D s) + ix s) % 32 = 0 →
    (∀ j, j < 16 → s.x0 j = m0 (S s + j)) → (∀ j, j < 16 → s.x1 j = m0 (S s + 16 + j)) →
    (∀ j, j < 16 → s.x2 j = m0 (S s + n s - 32 + j)) → (∀ j, j < 16 → s.x3 j = m0 (S s + n s - 16 + j)) →
    (∀ t, E s t → Cpd W m0 t.m (D s) (S s) (n s) → Run code W Q (code l') t) →
    Run code W Q (code l) s
set_option hygiene false in
macro "aligned" d:term "," n:term "," ix:term : tactic => `(tactic|
  (intro W Q m0 s A c h1 hP hA h2 h3 h4 v0 v1 v2 v3 k
   dsimp only at *
   generalize hj : $n s + 32 - $ix s = j
   induction j using Nat.strongRecOn generalizing s A with
   | _ j ih =>
   have rd := c.rds
   have ⟨lo, hi, n0, nw, _, off, top⟩ := c
   dsimp only at hj rd
   (try rw [hC]); uc; xm; xj h
   · refine ih _ ?_ _ _ c h1 hP (fun i a b => ?_) ?_ ?_ ?_ v0 v1 v2 v3 k rfl <;> dsimp only at * <;> try omega
     by_cases e : i + 32 < $d s + $ix s <;> dsimp only at e
     · exact .inr (.inr (hA i a e))
     · omega
   · xm
     refine .jmp (k _ (by same) (Cpd.of hP lo hi fun i a b => ?_))
     by_cases e : $d s + 32 ≤ i ∧ i + 32 < $d s + $ix s <;> dsimp only at e
     · have := hA i e.1 e.2; simp only [this, or_true]
     · omega))


/-! ### Forward from the first byte -/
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
  repeat (x1s; try (refine Run.cutg (Ag.st hP ?_ ?_ ?_ ?_) ?_
                    · omega
                    · omega
                    · omega
                    · intro j hj; part; $v
                    intro m hP; dsimp only)))
/-- The source is apart from where the copy goes. -/
macro "apart" : tactic => `(tactic| (refine (Ag.same (by assumption) _ (by omega)).trans ?_; congr 1; omega))
end Minlz.Asm
