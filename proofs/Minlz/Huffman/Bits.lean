import Minlz.Huffman.Env
/-! The bitmaps of the Huffman decoder. -/
namespace Minlz.Huffman
open Minlz.Asm

theorem bit_lt {f : Nat → Byte} {i : Nat} : bit f i < 2 := Nat.mod_lt _ (by decide)
theorem bit_at {f : Nat → Byte} {c j : Nat} (h : c % 8 = 0) : bit f (c + j) = (f (c / 8 + j / 8)).toNat / 2 ^ (j % 8) % 2 := by
  unfold bit; rw [show (c + j) / 8 = c / 8 + j / 8 by omega, show (c + j) % 8 = j % 8 by omega]
/-- The last bits of a bitmap, fewer than 16, from its last one or two bytes. -/
def rest (b0 b1 z : Nat) : Nat := (b0 ||| b1 * 256) &&& (2 ^ z - 1)
theorem rest_lt {b0 b1 z : Nat} : rest b0 b1 z < 2 ^ z := by
  unfold rest; rw [Nat.and_two_pow_sub_one_eq_mod]; exact Nat.mod_lt _ (Nat.pow_pos (by decide))
theorem rest_bit {b0 b1 z j : Nat} (h0 : b0 < 256) : rest b0 b1 z / 2 ^ j % 2 = if j < z then (if j < 8 then b0 / 2 ^ j % 2 else b1 / 2 ^ (j - 8) % 2) else 0 := by
  have t : ∀ x i, x / 2 ^ i % 2 = (x.testBit i).toNat := fun x i => (Nat.toNat_testBit x i).symm
  rw [t, rest, Nat.and_two_pow_sub_one_eq_mod, Nat.testBit_mod_two_pow, Nat.testBit_or, show 256 = 2 ^ 8 from rfl, Nat.testBit_mul_two_pow]
  by_cases c : j < z
  · by_cases d : j < 8
    · simp [c, d, t, show ¬ 8 ≤ j by omega]
    · have : b0.testBit j = false := Nat.testBit_lt_two_pow (Nat.lt_of_lt_of_le h0 (Nat.pow_le_pow_right (n := 2) (by decide) (by omega : 8 ≤ j)))
      simp [c, d, t, this, show 8 ≤ j by omega]
  · simp [c]
theorem byteOf_bit {a i t : Nat} (h : t < 8) : (byteOf a i).toNat / 2 ^ t % 2 = a / 2 ^ (8 * i + t) % 2 := by
  have e : ∀ x i, x / 2 ^ i % 2 = (x.testBit i).toNat := fun x i => (Nat.toNat_testBit x i).symm
  rw [e, e, byteOf, BitVec.toNat_ofNat, Nat.testBit_mod_two_pow, show 256 ^ i = 2 ^ (8 * i) by rw [Nat.pow_mul], Nat.testBit_div_two_pow, Nat.add_comm t]
  simp [h]

/-- Bit `t` of a byte. -/
def bt (b : Byte) (t : Nat) : Nat := b.toNat / 2 ^ t % 2
theorem bt_bit {f : Nat → Byte} {i : Nat} : bit f i = bt (f (i / 8)) (i % 8) := rfl
theorem bt_test {b : Byte} {t : Nat} : bt b t = (b.toNat.testBit t).toNat := (Nat.toNat_testBit _ _).symm
theorem bt_zero {t : Nat} : bt 0 t = 0 := by simp [bt_test]
theorem bt_high {b : Byte} {t : Nat} (h : 8 ≤ t) : bt b t = 0 := by
  rw [bt_test, Nat.testBit_lt_two_pow (Nat.lt_of_lt_of_le b.isLt (Nat.pow_le_pow_right (by decide) h))]; rfl
theorem bt_ext {a b : Byte} (h : ∀ t, t < 8 → bt a t = bt b t) : a = b := by
  apply BitVec.eq_of_toNat_eq; apply Nat.eq_of_testBit_eq; intro t
  have q : bt a t = bt b t := if c : t < 8 then h t c else by rw [bt_high (by omega), bt_high (by omega)]
  rw [bt_test, bt_test] at q
  cases h1 : a.toNat.testBit t <;> cases h2 : b.toNat.testBit t <;> simp [h1, h2] at q ⊢
theorem bt_lt {b : Byte} {t : Nat} : bt b t < 2 := Nat.mod_lt _ (by decide)
end Minlz.Huffman
