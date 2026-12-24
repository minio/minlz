import Minlz.Tac
/-! The bytes that are left over after the last whole row of a stream, 1 to 15 of them, in two registers of 8 bytes each: two or three loads that overlap,
put together with shifts, and perhaps the byte 1 in the other places. These are facts about numbers, for both architectures. -/
namespace Minlz.Simd.Count
open Minlz.Asm

/-! ### Bytes of numbers -/
theorem byteOf_or {x y j : Nat} : byteOf (x ||| y) j = byteOf x j ||| byteOf y j := by
  apply BitVec.eq_of_getLsbD_eq; intro i hi
  simp only [byteOf, show 256 = 2 ^ 8 from rfl, ← Nat.pow_mul, BitVec.getLsbD_or, BitVec.getLsbD_ofNat, Nat.testBit_div_two_pow, Nat.testBit_or, hi, decide_true, Bool.true_and]
theorem byteOf_shl {v k j : Nat} (hj : j < 8) : byteOf (v * 2 ^ (8 * k) % W64) j = if j < k then 0 else byteOf v (j - k) := by
  apply BitVec.eq_of_getLsbD_eq; intro i hi
  rw [show W64 = 2 ^ 64 from rfl, apply_ite (fun b : Byte => b.getLsbD i)]
  simp only [byteOf, show 256 = 2 ^ 8 from rfl, ← Nat.pow_mul, BitVec.getLsbD_ofNat, Nat.testBit_div_two_pow, Nat.testBit_mod_two_pow, Nat.testBit_mul_two_pow, hi, decide_true, Bool.true_and,
    BitVec.getLsbD_zero]
  split
  · rw [decide_eq_false (show ¬ 8 * k ≤ i + 8 * j by omega)]; simp
  · rw [decide_eq_true (show i + 8 * j < 64 by omega), decide_eq_true (show 8 * k ≤ i + 8 * j by omega)]; simp only [Bool.true_and]; congr 1; omega
theorem byteOf_shr {v k j : Nat} : byteOf (v / 2 ^ (8 * k)) j = byteOf v (j + k) := by
  rw [byteOf, byteOf, show 256 = 2 ^ 8 from rfl, ← Nat.pow_mul, ← Nat.pow_mul, Nat.div_div_eq_div_mul, ← Nat.pow_add]; congr 3; omega
theorem byteOf_le {m : Nat → Byte} {a w j : Nat} : byteOf (le m a w) j = if j < w then m (a + j) else 0 := by
  split
  · exact byte_le m a (by assumption)
  · have := le_lt m a w
    rw [byteOf, Nat.div_eq_of_lt (Nat.lt_of_lt_of_le this (Nat.pow_le_pow_right (by decide) (by omega)))]; rfl
theorem byteOf_nil {j : Nat} : byteOf 0 j = 0 := by rw [byteOf, Nat.zero_div]; rfl
theorem byteOf_ones {j : Nat} (h : j < 8) : byteOf 72340172838076673 j = 1 := by
  have : ∀ j : Fin 8, byteOf 72340172838076673 j = 1 := by decide +kernel
  exact this ⟨j, h⟩

theorem ones {k j : Nat} (hj : j < 8) : byteOf (72340172838076673 * 2 ^ (8 * k) % W64) j = if j < k then 0 else 1 := by
  rw [byteOf_shl hj]; split
  · rfl
  · exact byteOf_ones (by omega)

/-! ### The two registers -/
/-- The two registers have the `r` bytes at `a`, and `c` after them. -/
def Loaded (m : Nat → Byte) (a r : Nat) (c : Byte) (x y : Nat) : Prop :=
  ∀ j, j < 8 → byteOf x j = (if j < r then m (a + j) else c) ∧ byteOf y j = if 8 + j < r then m (a + (8 + j)) else c
variable {m : Nat → Byte} {a r e e' x y : Nat}
/-- Up to 3 bytes: the first one, the middle one, and the last one. -/
theorem loaded1 (h : 1 ≤ r) (h' : r < 4) (he : e = 8 * (r / 2)) (he' : e' = 8 * (r - 1)) :
    Loaded m a r 0 (le m a 1 ||| le m (a + r / 2) 1 * 2 ^ e % W64 ||| le m (a + (r - 1)) 1 * 2 ^ e' % W64) 0 := by
  intro j hj
  simp only [he, he', byteOf_or, byteOf_shl hj, byteOf_le, byteOf_nil]
  refine ⟨?_, (ite_eq_right (by omega)).symm⟩
  rcases (show r = 1 ∨ r = 2 ∨ r = 3 by omega) with rfl | rfl | rfl <;>
    rcases (show j = 0 ∨ j = 1 ∨ j = 2 ∨ j = 3 ∨ j = 4 ∨ j = 5 ∨ j = 6 ∨ j = 7 by omega) with rfl | rfl | rfl | rfl | rfl | rfl | rfl | rfl <;> simp
/-- 4 to 7 bytes: the first 4 and the last 4. -/
theorem loaded4 (h : 4 ≤ r) (h' : r < 8) (he : e = 8 * (r - 4)) : Loaded m a r 0 (le m a 4 ||| le m (a + (r - 4)) 4 * 2 ^ e % W64) 0 := by
  intro j hj
  simp only [he, byteOf_or, byteOf_shl hj, byteOf_le, byteOf_nil]
  refine ⟨?_, (ite_eq_right (by omega)).symm⟩
  by_cases h1 : j < r - 4
  · rw [ite_eq_left (by omega), ite_eq_left h1, ite_eq_left (by omega)]; exact BitVec.or_zero
  · rw [ite_eq_right h1, show a + (r - 4) + (j - (r - 4)) = a + j by omega]
    by_cases h2 : j < r
    · rw [ite_eq_left h2, ite_eq_left (show j - (r - 4) < 4 by omega)]; split
      · exact BitVec.or_self
      · exact BitVec.zero_or
    · rw [ite_eq_right h2, ite_eq_right (by omega), ite_eq_right (by omega)]; rfl
/-- 8 bytes or more: the first 8, and of the last 8 those that are not among them. A shift by 64 needs two instructions. -/
theorem loaded8 (h : 8 ≤ r) (h' : r < 16) (he : e = 8 * (15 - r)) : Loaded m a r 0 (le m a 8) (le m (a + (r - 8)) 8 / 2 ^ e / 256) := by
  intro j hj
  rw [he, Nat.div_div_eq_div_mul, show 256 = 2 ^ 8 from rfl, ← Nat.pow_add, show 8 * (15 - r) + 8 = 8 * (16 - r) by omega, byteOf_shr, byteOf_le, byteOf_le, ite_eq_left hj, ite_eq_left (by omega)]
  refine ⟨rfl, ?_⟩
  by_cases h1 : 8 + j < r
  · rw [ite_eq_left h1, ite_eq_left (by omega)]; congr 1; omega
  · rw [ite_eq_right h1, ite_eq_right (by omega)]
/-- The byte 1 in the places that are left, with a shift of the lower register or of the higher one. -/
theorem Loaded.fillL (l : Loaded m a r 0 x y) (h : r < 8) (he : e = 8 * r) : Loaded m a r 1 (x ||| 72340172838076673 * 2 ^ e % W64) 72340172838076673 := by
  intro j hj
  rw [he, byteOf_or, ones hj, (l j hj).1, byteOf_ones hj]
  refine ⟨?_, (ite_eq_right (by omega)).symm⟩
  split
  · exact BitVec.or_zero
  · exact BitVec.zero_or
theorem Loaded.fillH (l : Loaded m a r 0 x y) (h : 8 ≤ r) (h' : r < 16) (he : e = 8 * (r - 8)) : Loaded m a r 1 x (y ||| 72340172838076673 * 2 ^ e % W64) := by
  intro j hj
  rw [he, byteOf_or, ones hj, (l j hj).1, (l j hj).2, ite_eq_left (by omega), ite_eq_left (by omega)]
  refine ⟨rfl, ?_⟩
  by_cases e : 8 + j < r
  · rw [ite_eq_left e, ite_eq_left e, ite_eq_left (by omega)]; exact BitVec.or_zero
  · rw [ite_eq_right e, ite_eq_right e, ite_eq_right (by omega)]; exact BitVec.zero_or
end Minlz.Simd.Count
