import Minlz.Go.Simd.Ints
/-! # The content of a dictionary and the offset for the first repeat

`parseCopy` has what `parseDict` does to find them: the content has at most 128 KB, and the offset is in it, or 1. -/
open Go2Lean Std.WP
namespace minlz
theorem sectionCopy.correct : sectionCopy.spec := by
  intro rest
  vcgen [sectionCopy]
  all_goals go_norm
  all_goals try omega
  all_goals
    have v : ((‹UInt64›.toNat : Nat) : Int) ≤ rest.data.size - ‹Int64›.toInt := by omega
    have e : ((‹UInt64›.toNat : Nat) : Int).bmod (2 ^ 64) = (‹UInt64›.toNat : Nat) := Int.bmod_eq_of_le (by omega) (by omega)
    have e' : (‹Int64›.toInt + ((‹UInt64›.toNat : Nat) : Int)).bmod (2 ^ 64) = ‹Int64›.toInt + (‹UInt64›.toNat : Nat) := Int.bmod_eq_of_le (by omega) (by omega)
    simp only [e, e'] at *
    try omega
go_spec sectionCopy.correct
theorem offset_in {n p r : Int} (c : n ≤ 131072) (h : 0 ≤ p ∧ p < n ∧ r = (n - p).bmod (2 ^ 64) ∨ p < 0 ∧ r = 1) : 1 ≤ r ∧ (r ≤ n ∨ r = 1) := by
  rcases h with ⟨p0, p1, e⟩ | ⟨_, e⟩
  · rw [Int.bmod_eq_of_le (by omega) (by omega)] at e; omega
  · omega
theorem parseCopy.correct : parseCopy.spec := by
  intro b
  vcgen +jp [parseCopy]
  all_goals go_norm
  all_goals try omega
  all_goals try simp only [Bool.not_eq_eq_eq_not, Bool.not_false] at *
  all_goals try (subst_vars; simp only [List.map_cons, List.map_nil, List.sum_cons, List.sum_nil, Slice.ofList] at *; simp at *; omega)
  case vc12 =>
    rename_i h
    rcases h with ⟨_, _, _, _, _, _, ⟨z, _⟩, _, ⟨_, e⟩, _, _, rfl, _⟩ | ⟨_, _, _, rfl, _⟩
    · rw [e]; simp only [List.map_cons, List.map_nil, List.sum_cons, List.sum_nil]; omega
    · omega
  -- What is left is that the offset is in the content.
  all_goals rename_i c o _ _ _ t _
  · exact (offset_in (c t) o).1
  · exact (offset_in (c t) o).2
end minlz
