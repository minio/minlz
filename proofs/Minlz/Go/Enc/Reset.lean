import Minlz.Go.Enc.Base
/-! # What an encoder begins with -/
open Go2Lean Std.WP
namespace minlz
theorem split_ok : ∀ i : Nat, i < 3 → (simdSplit.data[i]!).toNat < 2 ^ 63 := by decide
theorem ops_ok : ∀ i : Nat, i < 4 → 64 ≤ (simdMaxOps.data[i]!).toInt ∧ (simdMaxOps.data[i]!).toInt ≤ 288 := by decide
theorem below_ok : ∀ i : Nat, i < 4 → 0 ≤ (simdSplitBelow.data[i]!).toInt ∧ (simdSplitBelow.data[i]!).toInt ≤ 64 := by decide
theorem below_max : ∀ i : Nat, i < 4 → 0 ≤ (max simdSplitBelow.data[i]! 32).toInt ∧ (max simdSplitBelow.data[i]! 32).toInt ≤ 64 := by decide
set_option maxHeartbeats 4000000 in
theorem asmEncoder.reset.correct : asmEncoder.reset.spec := by
  intro e src deltaDiv s0 rep o
  rcases e with _ | d
  · enc_nil [asmEncoder.reset]
  simp only [asmEncoder.reset, modify_eq, get_some, bind_assoc, pure_bind]
  vcgen
  all_goals go_norm
  all_goals go_split_ands
  all_goals have A := split_ok o.splitLong.toNat (by omega)
  all_goals have B := ops_ok o.maxLen.toNat (by omega)
  all_goals have C := below_ok o.noOverlap.toNat (by omega)
  all_goals have D := below_max o.noOverlap.toNat (by omega)
  all_goals first
    | with_reducible assumption
    | omega
    | assumption
    | exact ⟨rfl, rfl⟩
    | skip
  all_goals try simp only [cast_eq, Int.toNat_natCast] at *
  all_goals first
    | (refine ⟨C.1, ?_⟩; omega)
    | (rename arrays _ => S; unfold arrays at S; simp only [counts, Slice.size, Int64.toInt_zero, Int64.reduceToInt] at *; refine ⟨S.1, S.2.1, S.2.2.1, S.2.2.2.1, S.2.2.2.2, ?_⟩; refine ⟨by omega, by omega, by omega, by omega, by omega, by omega, by omega, by omega, by omega, by omega, by omega, by omega, Nat.one_pos, ?_⟩; omega)
    | (simp only [options, Int64.toInt_zero, Int64.reduceToInt] at *; refine ⟨by omega, B.1, B.2, A, ?_⟩; omega)
    | (simp only [options, Int64.toInt_zero, Int64.reduceToInt] at *; refine ⟨by omega, B.1, B.2, A, ?_, ?_, ?_⟩ <;> simp_all <;> omega)
go_spec asmEncoder.reset.correct
end minlz
