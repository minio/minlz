import Minlz.Go.Enc.Run
/-! # The calls of the assembly with the tables of a dictionary

`runAsmB` is `runAsm` for the encoders that also read the tables of a dictionary. -/
open Go2Lean Std.WP
namespace minlz
theorem wordsBefore.at {t : Slice UInt32} {p n q : Int64} (h : wordsBefore t p n) (e : q.toInt = p.toInt + n.toInt) : wordsBefore t q 0 := by
  intro i hi
  have := h i hi
  rw [Int64.toInt_zero, e, Int.add_zero]; exact this
theorem held.at {t : Slice UInt32} {src : Slice UInt8} {s s' : simdStreams} (h : held t src s) (e : (s'.lits.data.size : Int) = s.lits.data.size) : held t src s' := by
  unfold held at *; rw [e]; exact h
set_option maxHeartbeats 8000000 in
theorem asmEncoder.runAsmB.correct : asmEncoder.runAsmB.spec := by
  intro e src k c t dt dts
  vcgen [asmEncoder.runAsmB]
  each_goal
    all_goals go_norm
    all_goals try simp only [Lean.Order.meet_apply, Lean.Order.meet_prop_eq_and, Lean.Order.CompleteLattice.ofProp_apply,
      Lean.Order.CompleteLattice.ofProp_prop_eq, same, sameWords, sameTab] at *
    all_goals go_split_ands
    all_goals try subst_vars
    all_goals try simp only [true_implies, reduceCtorEq, false_implies, and_true, true_and] at *
    enc_opens
    all_goals try simp only [Option.getD_some] at *
    all_goals try simp_all only [true_or, or_true, or_false, false_or, or_self, true_implies, false_implies, not_false_eq_true, not_true_eq_false, Int.reduceEq, Int.reduceNeg, Int.reduceLE]
    all_goals go_split_ands
    all_goals first
      | with_reducible assumption
      | omega
      | assumption
      | exact options_others (by assumption) (by assumption) (by omega)
      | exact Option.some_ne_none _
      | exact wordsBefore.at (by assumption) (by omega)
      | exact held.at (by assumption) (by omega)
      | (rename opened _ => O; exact O)
      | skip
    all_goals repeat' (with_reducible apply And.intro)
    all_goals first
      | assumption
      | exact trivial
      | exact Option.some_ne_none _
      | omega
      | exact options_goal (by assumption) rfl
      | exact counts_site (by assumption)
      | exact wordsBefore.at (by assumption) (by omega)
      | exact wordsBefore.at (by assumption) (by rw [Int64.toInt_zero]; omega)
      | exact held.at (by assumption) (by omega)
      | exact held.at (by assumption) (by simp only [Slice.size] at *; omega)
      | exact fun _ => ⟨by omega, held.at (by assumption) (by omega)⟩
      | (intro K; have := (by assumption : _ → _ ∧ _) K; exact ⟨by omega, held.at this.2 (by omega)⟩)
      | exact (counts.at (by assumption)).1
      | exact fun _ => trivial
go_spec asmEncoder.runAsmB.correct
end minlz
