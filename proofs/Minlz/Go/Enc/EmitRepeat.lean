import Minlz.Go.Enc.Long
/-! # `emitRepeatLits` -/
open Go2Lean Std.WP
namespace minlz
set_option maxHeartbeats 16000000 in
theorem asmEncoder.emitRepeatLits.correct : asmEncoder.emitRepeatLits.spec := by
  intro e lits length
  rcases e with _ | d
  · enc_nil [asmEncoder.emitRepeatLits]
  simp only [asmEncoder.emitRepeatLits, modify_eq, get_some, bind_assoc, pure_bind]
  vcgen
  each_goal
    enc_clean
    enc_opens
    all_goals try enc_clean
    all_goals first
      | with_reducible assumption
      | omega
      | assumption
      | exact options_goal (by assumption) rfl
      | exact (counts.more (by assumption)).1
      | exact .inr trivial
      | exact absurd trivial (by assumption)
      | skip
    all_goals enc_know
    all_goals enc_finish
    all_goals enc_bools
    all_goals (simp only [Bool.not_eq_false', decide_eq_true_eq] at *; omega)
go_spec asmEncoder.emitRepeatLits.correct
end minlz
