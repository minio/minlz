import Minlz.Go.Simd.Head
import Minlz.Go.Simd.Split
import Minlz.Go.Simd.Checked
/-! # `run` -/
open Go2Lean Std.WP
namespace minlz
/-- Which of two operations comes first, and that nothing has moved before the first one. -/
theorem at_pair {d : simdChunk} {k n : Int64} {v w : Slice Int64} (_ : «at» (some d) k v) (_ : «at» (some d) n w) : (k.toInt ≤ n.toInt → lenTo (some d) k ≤ lenTo (some d) n ∧ readTo (some d) k ≤ readTo (some d) n) ∧
    (n.toInt ≤ k.toInt → lenTo (some d) n ≤ lenTo (some d) k ∧ readTo (some d) n ≤ readTo (some d) k) :=
  ⟨fun q => by have := read_le (c := some d) q; omega, fun q => by have := read_le (c := some d) q; omega⟩
theorem at_first {d : simdChunk} {k : Int64} {v : Slice Int64} (_ : «at» (some d) k v) : k.toInt ≤ 0 → lenTo (some d) k ≤ 0 ∧ readTo (some d) k ≤ 0 := fun q => by
  have := read_le (c := some d) (show k.toInt ≤ (0 : Int64).toInt from q); have := to_zero (some d); omega
theorem zero_facts {d : simdChunk} (_ : counted (some d)) : lenTo (some d) 0 = 0 ∧ readTo (some d) 0 = 0 := to_zero _
set_option maxHeartbeats 4000000 in
theorem simdChunk.run.correct : simdChunk.run.spec := by
  intro c dst lits out st
  vcgen [simdChunk.run]
  each_goal
    all_goals go_norm
    all_goals go_split_ands
    all_goals try with_reducible assumption
    all_goals try with_reducible exact lastOk.some (by assumption)
    all_goals try with_reducible exact at_zero
    all_goals try exact ⟨_, _, rfl, rfl, rfl⟩
    all_goals repeat ((with_reducible rename kept _ _ => K); replace K : _ = _ := K; first | (injection K with K; subst K) | subst K)
    all_goals repeat ((with_reducible rename same _ _ => K); replace K : _ = _ := K; first | subst K | clear K)
    all_goals try with_reducible assumption
    all_goals try with_reducible exact Option.some_ne_none _
    all_goals try exact ⟨_, _, rfl, rfl, rfl⟩
    all_goals try with_reducible exact at_zero
    all_goals try ((with_reducible rename (Bool.not _) = _ => F); first | (simp; done) | simpa using F)
    all_goals try (have := lastOk.size (by assumption); omega)
    all_goals try omega
    all_goals try with_reducible exact (by assumption : _ → tallied _) (by omega)
    all_goals try with_reducible exact ((by assumption : _ → _ ∧ litsTo _ 1 = 1) (by assumption)).1
    all_goals try with_reducible exact ((by assumption : _ → _ ∧ litsTo _ 1 = 1) (by assumption)).2
    all_goals try refine movedAll.of (by with_reducible assumption) (by with_reducible assumption) ⟨?_, ?_⟩
    all_goals
      (try have := zero_facts (by with_reducible assumption))
      (first
       | ((with_reducible rename «at» _ _ _ => A); have := at_first A; revert A; (with_reducible rename «at» _ _ _ => B); intro A; have := at_first B; have := at_pair A B)
       | ((with_reducible rename «at» _ _ _ => A); have := at_first A)
       | skip)
    all_goals moves
go_spec simdChunk.run.correct
end minlz
