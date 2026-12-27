import Minlz.Go.Simd.Off
import Minlz.Go.Simd.Counts
/-! # Which operations of a chunk a loop may run

`split` counts back from the end of a chunk to the last operation that ends far enough before the end of the output. It relies on the counts of the chunk (`counted`). -/
open Go2Lean Std.WP
namespace minlz
set_option maxHeartbeats 4000000 in
theorem simdChunk.split.correct : simdChunk.split.spec := by
  intro c e limit
  vcgen [simdChunk.split]
  all_goals go_norm
  all_goals go_split_ands
  all_goals try omega
  case vc1 h _ => rintro rfl; obtain ⟨_, h, _⟩ := h; cases h
  all_goals try assumption
  all_goals try exact ⟨rfl, by assumption, by assumption, by assumption, by assumption⟩
  case vc8 => rw [litsTo_eq, size_len _ (Slice.size_lt _)]; exact (ends (by assumption) (Slice.size_lt _)).1
  case vc9 => rw [offsTo_eq, size_len _ (Slice.size_lt _)]; exact (ends (by assumption) (Slice.size_lt _)).2.1
  case vc10 => rw [escsTo_eq, size_len _ (Slice.size_lt _)]; exact (ends (by assumption) (Slice.size_lt _)).2.2.1
  case vc11 => rw [bitsTo_eq, size_len _ (Slice.size_lt _)]; have := (ends (by assumption) (Slice.size_lt _)).2.2.2.1; have := Vs_plain (by assumption) _ (Nat.le_refl _); omega
  case vc12 => rw [lenTo_eq, size_len _ (Slice.size_lt _), (ends (by assumption) (Slice.size_lt _)).2.2.2.2.2.2.2]; omega
  case vc16 =>
    by_cases q : 0 < k.toInt
    · obtain ⟨-, -, -, -, -, -, B1, B2⟩ := back (by with_reducible assumption) (by with_reducible assumption) (by with_reducible assumption) (by with_reducible assumption) (by with_reducible assumption) (by with_reducible assumption) q (by with_reducible assumption) (by with_reducible assumption) (Slice.size_lt _) (Slice.size_lt _) (Slice.size_lt _) (Slice.size_lt _)
      have b := bm (x := end_1.toInt + 64) (by omega) (by omega)
      omega
    · omega
  all_goals
    obtain ⟨⟨g1, g2, g3, g4⟩, ⟨A1, A2, A3⟩, ⟨B1, B2, B3⟩, ⟨C1, C2, C3⟩, ⟨D1, D2, D3⟩, E1, E2, E3⟩ := back (by with_reducible assumption) (by with_reducible assumption) (by with_reducible assumption) (by with_reducible assumption) (by with_reducible assumption) (by with_reducible assumption) (by with_reducible assumption) (by with_reducible assumption) (by with_reducible assumption) (Slice.size_lt _) (Slice.size_lt _) (Slice.size_lt _) (Slice.size_lt _)
    simp only [g1, g2, g3, g4, and1, and2] at *
    (try simp (disch := omega) only [bm]); omega
go_spec simdChunk.split.correct
end minlz
