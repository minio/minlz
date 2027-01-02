import Minlz.Go.Enc.Base
/-! # A chunk that is full, and short operations -/
open Go2Lean Std.WP
namespace minlz
set_option maxHeartbeats 2000000 in
theorem asmEncoder.endChunk.correct : asmEncoder.endChunk.spec := by
  intro e
  rcases e with _ | d
  · enc_nil [asmEncoder.endChunk]
  simp only [asmEncoder.endChunk, modify_eq, get_some, bind_assoc, pure_bind, ↓and_if, ↓or_if]
  vcgen
  each_goal
    all_goals go_norm
    all_goals go_split_ands
    all_goals try exact Option.some_ne_none _
    all_goals try (rename flushed _ _ => F; obtain ⟨⟨_, _, _, _, F⟩, F1, F2, F3, F4⟩ := F; subst F)
    all_goals simp only [options, counts, flushed, Slice.size, Option.some_ne_none, not_false_eq_true] at *
    all_goals go_split_ands
    all_goals enc_ints
    all_goals try and_intros
    all_goals first
      | with_reducible assumption
      | omega
      | assumption
      | trivial
      | exact Nat.two_pow_pos _
      | exact ⟨_, _, _, _, rfl⟩
      | (rw [bmod_of_range (by omega) (by omega)]; omega)
      | (have := (by assumption : d.big = true → d.tokStart.toInt = 0) (by assumption); omega)
go_spec asmEncoder.endChunk.correct
set_option maxHeartbeats 4000000 in
theorem asmEncoder.shortCopy.correct : asmEncoder.shortCopy.spec := by
  intro e lits prev offset length
  rcases e with _ | d
  · enc_nil [asmEncoder.shortCopy]
  simp only [asmEncoder.shortCopy, modify_eq, get_some, bind_assoc, pure_bind]
  vcgen
  each_goal
    enc_conds
    all_goals try enc_done
go_spec asmEncoder.shortCopy.correct
set_option maxHeartbeats 4000000 in
theorem asmEncoder.shortRepeat.correct : asmEncoder.shortRepeat.spec := by
  intro e lits length
  rcases e with _ | d
  · enc_nil [asmEncoder.shortRepeat]
  simp only [asmEncoder.shortRepeat, modify_eq, get_some, bind_assoc, pure_bind]
  vcgen
  each_goal
    enc_conds
    all_goals try enc_done
go_spec asmEncoder.shortRepeat.correct
end minlz
