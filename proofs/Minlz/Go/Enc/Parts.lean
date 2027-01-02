import Minlz.Go.Enc.Base
/-! # The parts of `emitLong` -/
open Go2Lean Std.WP
namespace minlz
set_option maxHeartbeats 4000000 in
theorem asmEncoder.longPart.correct : asmEncoder.longPart.spec := by
  intro e t length step
  rcases e with _ | d
  · enc_nil [asmEncoder.longPart]
  simp only [asmEncoder.longPart, modify_eq, get_some, bind_assoc, pure_bind]
  vcgen
  each_goal
    enc_conds
    all_goals try enc_done
go_spec asmEncoder.longPart.correct
set_option maxHeartbeats 4000000 in
theorem asmEncoder.longStart.correct : asmEncoder.longStart.spec := by
  intro e lits prev t
  rcases e with _ | d
  · enc_nil [asmEncoder.longStart]
  simp only [asmEncoder.longStart, modify_eq, get_some, bind_assoc, pure_bind]
  vcgen
  each_goal
    enc_conds
    all_goals try enc_done
go_spec asmEncoder.longStart.correct
set_option maxHeartbeats 4000000 in
theorem asmEncoder.longStep.correct : asmEncoder.longStep.spec := by
  intro e length
  rcases e with _ | d
  · vcgen [asmEncoder.longStep, simdSplitBudget] <;> simp_all
  simp only [asmEncoder.longStep, modify_eq, get_some, bind_assoc, pure_bind]
  vcgen [simdSplitBudget]
  each_goal
    enc_conds
    all_goals try enc_done
go_spec asmEncoder.longStep.correct
set_option maxHeartbeats 4000000 in
theorem asmEncoder.longNext.correct : asmEncoder.longNext.spec := by
  intro e length n step split cost
  rcases e with _ | d
  · enc_nil [asmEncoder.longNext]
  simp only [asmEncoder.longNext, modify_eq, get_some, bind_assoc, pure_bind, and_if, or_if, Bool.false_eq_true, ite_false]
  vcgen
  each_goal
    enc_clean
    all_goals have P := counts.at (by assumption : counts d.simdStreams 0)
    all_goals have O := options.below (by assumption : options d)
    all_goals try have T := twice (r := d.simdStreams.rep) (by omega) (by omega)
    all_goals try have M := multiple (r := d.simdStreams.rep) (q := (32 + d.simdStreams.rep - 1) / d.simdStreams.rep) (by omega) (by omega) (above (by omega) (by omega))
    all_goals first
      | with_reducible assumption
      | omega
      | assumption
      | exact options_goal (by assumption) rfl
      | exact (counts.more (by assumption)).1
      | (unfold counts at *; dsimp only; omega)
      | exact .inr trivial
go_spec asmEncoder.longNext.correct
end minlz
