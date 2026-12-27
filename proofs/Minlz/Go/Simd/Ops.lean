import Minlz.Go.Simd.Chunk
import Minlz.Go.Simd.Runs
/-! # `opsCopy` -/
open Go2Lean Std.WP
namespace minlz
theorem loadable.correct : loadable.spec := by
  intro room n
  go_verify [loadable]
go_spec loadable.correct
set_option maxHeartbeats 8000000 in
theorem opsCopy.correct : opsCopy.spec := by
  intro dst body cont ent dict e limit size st
  vcgen [opsCopy]
  each_goal
    chunk_goals
    all_goals (try (have := lastOk.size (by with_reducible assumption); omega))
    all_goals (try ((with_reducible rename Option simdChunk => c); obtain _ | c := c; · exact absurd rfl (by assumption)))
    all_goals (simp only [Option.getD_some, show Int.toNat 0 = 0 from rfl, show Int.toNat 1 = 1 from rfl, show Int.toNat 3 = 3 from rfl] at *)
    all_goals (repeat' with_reducible apply And.intro)
    all_goals try with_reducible assumption
    all_goals try exact rfl
    all_goals try exact lastOk.some (by with_reducible assumption)
    all_goals try exact Option.some_ne_none _
    all_goals try omega
    all_goals try exact (by assumption : _ → tallied _) (by assumption)
    all_goals try exact (by assumption : _ ∧ _ → litsTo _ 1 = 1) ⟨by assumption, by omega⟩
    all_goals try exact ((by assumption : _ → _ ∧ _) (by assumption)).2
    all_goals try (intro _; omega)
go_spec opsCopy.correct
end minlz
