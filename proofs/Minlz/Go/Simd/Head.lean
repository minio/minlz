import Minlz.Go.Simd.Off
import Minlz.Go.Simd.Counts
/-! # Which operations of a chunk start before position 32

`head` counts forward from the start of a chunk to the first operation that starts at position 32 or later. It relies on the counts of the chunk (`counted`). -/
open Go2Lean Std.WP
namespace minlz
theorem start (c : Option simdChunk) : litsTo c 0 = 0 ∧ offsTo c 0 = 0 ∧ escsTo c 0 = 0 ∧ bitsTo c 0 = 0 ∧ lenTo c 0 = 0 := by
  cases c with
  | none => exact ⟨rfl, rfl, rfl, rfl, rfl⟩
  | some d => simp only [litsTo_eq, offsTo_eq, escsTo_eq, bitsTo_eq, lenTo_eq, show (0 : Int64).toInt.toNat = 0 from rfl]; simp [Ls, Os, Es, Gs, Bs, Ns, sm]
set_option maxHeartbeats 4000000 in
theorem simdChunk.head.correct : simdChunk.head.spec := by
  intro c d k
  vcgen [simdChunk.head]
  each_goal
    all_goals go_norm
    all_goals go_split_ands
    all_goals try omega
    all_goals try with_reducible assumption
    all_goals try (show ¬ _ = none; rintro rfl; obtain ⟨_, h, _⟩ := ‹minlz.counted none›; cases h; done)
    all_goals try exact ⟨rfl, by assumption, by assumption, by assumption, by assumption⟩
    all_goals try (have S := start c; omega)
    all_goals
      obtain ⟨⟨g1, g2, g3⟩, ⟨A1, A2, A3⟩, ⟨B1, B2, B3⟩, ⟨C1, C2, C3, C4, C5⟩, ⟨D1, D2, D3, D4⟩, E1, E2, E3⟩ := next (by with_reducible assumption) (by with_reducible assumption) (by with_reducible assumption) (by with_reducible assumption) (by omega) (by with_reducible assumption) (by with_reducible assumption) (Slice.size_lt _) (Slice.size_lt _) (Slice.size_lt _) (Slice.size_lt _)
      simp only [g1, g2, g3, and1, and2] at *
      try simp only [show (gi.toInt + 1).bmod (2 ^ 64) = gi.toInt + 1 from bm (by omega) (by omega)] at *
      try simp only [show (gi.toInt + 1 + 1).bmod (2 ^ 64) = gi.toInt + 1 + 1 from bm (by omega) (by omega)] at *
      (try simp (disch := omega) only [bm]); omega
go_spec simdChunk.head.correct
end minlz
