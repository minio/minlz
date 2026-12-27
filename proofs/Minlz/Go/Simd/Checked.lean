import Minlz.Go.Simd.Head
import Minlz.Go.Simd.Moves
/-! # `runChecked` -/
open Go2Lean Std.WP
namespace minlz
theorem readAll_nonneg {c : Option simdChunk} (_ : counted c) : 0 ≤ readAll c := by
  cases c with
  | none => exact Int.le_refl 0
  | some d => show 0 ≤ readTo (some d) _; rw [readTo_eq]; exact Int.natCast_nonneg _
set_option maxHeartbeats 4000000 in
theorem simdChunk.runChecked.correct : simdChunk.runChecked.spec := by
  intro c dst lits st
  vcgen [simdChunk.runChecked]
  all_goals go_norm
  all_goals go_split_ands
  all_goals try with_reducible assumption
  all_goals try exact lastOk.some (by assumption)
  all_goals try exact recut.some (by assumption)
  all_goals try exact at_zero
  all_goals try exact ⟨_, _, rfl, rfl, rfl⟩
  all_goals try (have := lastOk.size (by assumption); omega)
  all_goals try (rename recut _ _ => R; have R := recut.same R; first | exact R.1.2 (by assumption) | exact R.2.1.2 (by assumption) | exact R.2.2.1.2 (by assumption) | exact R.2.2.2.1.2 (by assumption) | exact (R.2.2.2.2.2.2.2.1 _ _).2 (by with_reducible assumption))
  all_goals try exact (by assumption : _ → tallied _) (by omega)
  all_goals try (rename _ ∨ (((_ ∧ _) ∧ _) ∧ moved _ _ _ _ _) ∧ _ => D; rcases D with ⟨_, _⟩ | ⟨_, D⟩; (omega); exact D.resolve_left (by omega))
  all_goals try refine movedAll.of (by with_reducible assumption) (by with_reducible assumption) ⟨?_, ?_⟩
  all_goals try (have := readAll_nonneg (by with_reducible assumption))
  all_goals try omega
  all_goals moves
go_spec simdChunk.runChecked.correct
end minlz
