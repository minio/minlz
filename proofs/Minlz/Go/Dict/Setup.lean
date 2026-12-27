import Minlz.Go.Simd.Ints
import Minlz.Go.Dict.Prepare
/-! # The tables that a dictionary has for the blocks of setup B

`dictBTable` makes them: `1 << bits` entries, each 0 or a position in the content. -/
open Go2Lean Std.WP
namespace minlz
theorem dictBBits.correct : dictBBits.spec := by
  intro n
  vcgen [dictBBits]
  all_goals go_norm
  all_goals rw [min_toInt, max_toInt, show (16 : Int64).toInt = 16 from rfl, show (8 : Int64).toInt = 8 from rfl]; omega
theorem shl1 : ∀ k : Nat, k ≤ 17 → 8 ≤ k → ((1 : Int64) <<< Int64.ofNat k).toInt = (2 : Int) ^ k := by decide
theorem slots_eq {b : UInt8} (h : 8 ≤ (b.toNat : Int) ∧ (b.toNat : Int) ≤ 16) : (if b.toNat < 64 then (1 : Int64) <<< Int64.ofNat b.toNat else 0).toInt = slots b := by
  rw [ite_eq_left (by omega)]; exact shl1 _ (by omega) (by omega)
theorem slots_nonneg {b : UInt8} : 0 ≤ slots b := Int.le_of_lt (Int.pow_pos (by omega))
/-- Entries stay positions in the content when one more is written. -/
theorem behind_set {s t : Slice UInt32} {n p : Int64} {k : Nat} (B : behind s n) (h0 : t.data.size = s.data.size) (h1 : ∀ j : Nat, t.data[j]! = if j = k then (conv p : UInt32) else s.data[j]!)
    (p0 : 0 ≤ p.toInt) (p1 : p.toInt < n.toInt) : behind t n := by
  intro i hi
  rw [h1]; split
  · have := conv32 p p0; omega
  · exact B i (by omega)
theorem behind_zero {s : Slice UInt32} {n : Int64} (h : ∀ k : Nat, s.data[k]! = default) : behind s n := fun i _ => by rw [h]; show ((0 : Nat) : Int) < _; omega
theorem hashes_slots {b h : UInt8} (e : (h.toNat : Int) = 64 - (b.toNat : Int)) (l : (b.toNat : Int) ≤ 16) : hashes h = slots b := by
  show (2 : Int) ^ (64 - h.toNat) = 2 ^ b.toNat; rw [show 64 - h.toNat = b.toNat by omega]
theorem dictBTable.correct : dictBTable.spec := by
  intro content n hash bits
  vcgen [dictBTable]
  all_goals tidy
  all_goals try first | omega | assumption
  all_goals have E := slots_eq (b := bits) ⟨by assumption, by assumption⟩
  all_goals try first
    | (rw [E]; exact slots_nonneg)
    | (rw [← E]; omega)
    | exact behind_zero (by assumption)
  all_goals have H := hashes_slots (b := bits) ‹(_ : Int) = 64 - (bits.toNat : Int)› (by assumption)
  all_goals try omega
  case vc6 => exact ⟨⟨⟨by omega, by assumption⟩, by rw [← E]; assumption⟩, behind_zero (by assumption)⟩
  case vc17 => exact ⟨⟨⟨⟨by assumption, by assumption⟩, by assumption⟩, by assumption⟩, by assumption⟩
  all_goals have e : (p.toInt + hash.toNat).bmod (2 ^ 64) = p.toInt + hash.toNat := Int.bmod_eq_of_le (by omega) (by omega)
  all_goals have e1 : (p.toInt + 1).bmod (2 ^ 64) = p.toInt + 1 := Int.bmod_eq_of_le (by omega) (by omega)
  all_goals rw [e1]
  case vc15 => omega
  case vc16 => exact ⟨⟨⟨by omega, by omega⟩, by omega⟩, behind_set (by assumption) (by assumption) (by assumption) (by assumption) (by omega)⟩
end minlz
