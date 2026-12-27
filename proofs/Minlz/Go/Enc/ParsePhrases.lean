import Minlz.Go.Enc.ParseDict
/-! # A block with a phrase book

`parsePhrases` calls the assembly only for the keys of the level, and with the tables of `parseDict`. -/
open Go2Lean Std.WP
namespace minlz
/-- A condition that says nothing of the world can be taken before the function is read. -/
theorem io_given {α : Type} {x : GoIO α} {P : Prop} {Q : α → Prop} (h : P → ⦃ fun _ => True ⦄ x ⦃ fun r _ => Q r ⦄) : ⦃ fun _ => P ⦄ x ⦃ fun r _ => Q r ⦄ :=
  Triple.intro fun w p => (h p).le_wp w trivial
theorem classes_size : ∀ i : Nat, i < 2 → (dictSIMDClasses.data[i]!).data.size = 6 := by decide
/-- `asmClass_at` and `loaded_at` for the number of a parser. -/
theorem asmClass_nat {j : Nat} (h : j < 6) : asmClass (dictSIMDClasses.data[1]!.data[j]!) :=
  asmClass_at (i := j) (by omega) (by omega)
theorem loaded_nat {K : Int64} {j : Nat} {t : Slice UInt8} {n : Int64} (L : loaded (dictSIMDClasses.data[1]!.data[j]!) t n) (e : K.toInt = j) (h : j < 6) : (t.data.size : Int) = tabSize K ∧ tabBefore t K n 0 :=
  loaded_at e (by omega) (by omega) L
/-- What is left when the keys and the parser are known. The facts about numbers cost the most, so only the goals that need them get them. -/
macro "phrases_ok" k0:ident k1:ident : tactic => `(tactic| (
  all_goals try simp only [Option.getD_some]
  all_goals try first
    | with_reducible first | assumption | exact Option.some_ne_none _
    | exact (loaded_nat (by assumption) (by rfl) (by decide)).1
    | exact (loaded_nat (by assumption) (by rfl) (by decide)).2
    | exact asmClass_nat (by decide)
    | decide
  all_goals go_split_ands
  all_goals try first
    | with_reducible assumption
    | omega
  all_goals go_norm
  all_goals go_split_ands
  all_goals first
    | with_reducible assumption
    | omega
    | (rw [classes_size _ (by decide)]; omega)
    | (rw [classes_size _ (by decide), add3 ($k0).1 ($k0).2]; omega)
    | exact ($k1) fun l => by have := (by assumption : atLevel _ 4 → _) l; omega
    | (simp only [forall_const, true_implies] at *
       go_split_ands
       assumption)))
set_option maxHeartbeats 4000000 in
theorem asmEncoder.parsePhrases.correct : asmEncoder.parsePhrases.spec := by
  intro e src level k asm content
  refine io_given fun p => ?_
  rcases e with _ | d
  · exact absurd rfl p.1.1.1.1
  obtain ⟨⟨⟨⟨_, O⟩, L⟩, K⟩, ⟨⟨⟨⟨s16, s8⟩, p0⟩, ps⟩, D⟩, A⟩ := p
  have k0 : 0 ≤ k.toInt ∧ k.toInt ≤ 2 := by omega
  have k1 : ¬ atLevel level 4 → 1 ≤ k.toInt := fun n => by
    rcases L with (h | h) | h
    · exact absurd h.2 n
    · omega
    · omega
  have V := L.imp (Or.imp And.right And.right) And.right
  clear L
  simp only [Option.getD_some] at *
  unfold asmEncoder.parsePhrases
  cases asm with
  | false =>
    clear K A
    simp only [Bool.false_eq_true, ite_false, get_some, liftM_pure, pure_bind]
    vcgen
    phrases_ok k0 k1
  | true =>
    obtain ⟨⟨⟨⟨⟨⟨⟨⟨⟨_, A1⟩, A2⟩, A3⟩, A4⟩, _⟩, _⟩, _⟩, A5⟩, A6⟩ := A rfl
    clear A
    rcases K rfl with (⟨e, h⟩ | ⟨e, h⟩) | ⟨e, h⟩ <;> clear K
    · obtain rfl : k = 0 := Int64.toInt_inj.1 e
      have h : d.keys = 97 := UInt8.toNat_inj.1 (Int.ofNat.inj h)
      simp only [get_some, liftM_pure, pure_bind, h, decide_true, ite_true]
      vcgen
      phrases_ok k0 k1
    · obtain rfl : k = 1 := Int64.toInt_inj.1 e
      have h : d.keys = 103 := UInt8.toNat_inj.1 (Int.ofNat.inj h)
      simp only [get_some, liftM_pure, pure_bind, h, decide_true, ite_true, show ¬ (1 : Int64) = 0 by decide, ite_false, Bool.false_eq_true]
      vcgen
      phrases_ok k0 k1
    · obtain rfl : k = 2 := Int64.toInt_inj.1 e
      have h : d.keys = 41 := UInt8.toNat_inj.1 (Int.ofNat.inj h)
      simp only [get_some, liftM_pure, pure_bind, h, decide_true, ite_true, show ¬ (2 : Int64) = 0 by decide, show ¬ (2 : Int64) = 1 by decide, ite_false, Bool.false_eq_true]
      vcgen
      phrases_ok k0 k1
go_spec asmEncoder.parsePhrases.correct
end minlz
