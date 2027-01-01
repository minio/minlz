import Minlz.Quiet
import minlz_gen
/-! # `Int64` as an `Int` -/
open Go2Lean
namespace minlz
theorem nat_len (s : Slice UInt8) : (Int64.ofNat s.data.size).toInt.toNat = s.data.size := by rw [Int64.toInt_ofNat_of_lt s.size_lt, Int.toNat_natCast]
theorem min_toInt (a b : Int64) : (min a b).toInt = min a.toInt b.toInt := by
  show (if a ≤ b then a else b).toInt = _; split <;> rename_i h <;> rw [Int64.le_iff_toInt_le] at h <;> omega
theorem max_toInt (a b : Int64) : (max a b).toInt = max a.toInt b.toInt := by
  show (if a ≤ b then b else a).toInt = _; split <;> rename_i h <;> rw [Int64.le_iff_toInt_le] at h <;> omega
/-- A number in range is what it wraps to. -/
theorem bm {x : Int} (a : -9223372036854775808 ≤ x) (b : x < 9223372036854775808) : x.bmod (2 ^ 64) = x := by
  apply Int.bmod_eq_of_le <;> omega
end minlz
