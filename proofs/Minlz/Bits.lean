import Minlz.Tac
import Minlz.Omega
/-! Where two numbers differ first: the lowest one bit of their `xor`. -/
namespace Minlz.Asm
theorem tz_dvd (k v : Nat) : v % 2 ^ tz k v = 0 := by
  induction k generalizing v with
  | zero => simp [tz, Nat.mod_one]
  | succ k ih =>
    simp only [tz]; split
    · simp [Nat.mod_one]
    · have := ih (v / 2)
      rw [Nat.add_comm, Nat.pow_succ, Nat.mul_comm, Nat.mod_mul]; omega
theorem tz_lt {k v : Nat} (h : v < 2 ^ k) (h0 : v ≠ 0) : tz k v < k := by
  induction k generalizing v with
  | zero => simp at h; omega
  | succ k ih =>
    simp only [tz]; split
    · omega
    · have := ih (v := v / 2) (by rw [Nat.pow_succ] at h; omega) (by omega); omega
theorem rev_lt (k v : Nat) : rev k v < 2 ^ k := by
  induction k generalizing v with
  | zero => simp [rev]
  | succ k ih =>
    have := ih (v / 2); have : v % 2 * 2 ^ k ≤ 1 * 2 ^ k := Nat.mul_le_mul_right _ (by omega)
    simp only [rev, Nat.pow_succ]; omega
/-- Bits in reverse, from the other end. -/
theorem rev_snoc (k v : Nat) (h : v < 2 ^ (k + 1)) : rev (k + 1) v = 2 * rev k (v % 2 ^ k) + v / 2 ^ k := by
  induction k generalizing v with
  | zero => simp [rev]; omega
  | succ k ih =>
    rw [rev, ih (v / 2) (by rw [Nat.pow_succ] at h; omega)]
    have e1 : v % 2 ^ (k + 1) % 2 = v % 2 := by rw [Nat.pow_succ, Nat.mul_comm]; exact Nat.mod_mul_right_mod _ _ _
    have e2 : v % 2 ^ (k + 1) / 2 = v / 2 % 2 ^ k := by rw [Nat.pow_succ, Nat.mul_comm, Nat.mod_mul_right_div_self]
    rw [rev, e1, e2, Nat.div_div_eq_div_mul, show 2 * 2 ^ k = 2 ^ (k + 1) by rw [Nat.pow_succ, Nat.mul_comm]]
    rw [Nat.pow_succ, ← Nat.mul_assoc]; omega
theorem rev_rev (k v : Nat) (h : v < 2 ^ k) : rev k (rev k v) = v := by
  induction k generalizing v with
  | zero => simp [rev]; simp at h; omega
  | succ k ih =>
    have r := rev_lt k (v / 2)
    rw [rev_snoc k _ (rev_lt _ _), rev]
    have p : 0 < 2 ^ k := Nat.pow_pos (by decide)
    rw [Nat.add_comm (v % 2 * 2 ^ k), Nat.add_mul_mod_self_right, Nat.mod_eq_of_lt r, ih _ (by rw [Nat.pow_succ] at h; omega),
      Nat.add_mul_div_right _ _ p, Nat.div_eq_of_lt r]; omega
theorem xor_zero {a b : Nat} (h : a ^^^ b = 0) : a = b := by
  have : a ^^^ b ^^^ b = a := by rw [Nat.xor_assoc, Nat.xor_self, Nat.xor_zero]
  rw [← this, h, Nat.zero_xor]
theorem xor_eq {a b : Nat} : (a ^^^ b = 0) = (a = b) := propext ⟨xor_zero, fun h => by rw [h, Nat.xor_self]⟩
/-- The low bytes that agree. -/
theorem xor_bytes {a b j : Nat} (h : j < ctz (a ^^^ b) / 8) : byteOf a j = byteOf b j := by
  rw [ctz, shut_eq] at h
  have d := tz_dvd 64 (a ^^^ b)
  generalize tz 64 (a ^^^ b) = t at *
  rw [Nat.xor_mod_two_pow] at d
  have d := xor_zero d
  obtain ⟨c, rfl⟩ : ∃ c, t = 8 * j + 8 + c := ⟨t - (8 * j + 8), by omega⟩
  have key : ∀ x, byteOf x j = byteOf (x % 2 ^ (8 * j + 8 + c)) j := by
    intro x; apply BitVec.eq_of_toNat_eq
    simp only [byteOf, BitVec.toNat_ofNat]
    rw [show 256 ^ j = 2 ^ (8 * j) by rw [Nat.pow_mul], show 8 * j + 8 + c = 8 * j + (8 + c) by omega, Nat.pow_add 2 (8 * j),
      Nat.mod_mul_right_div_self, Nat.pow_add 2 8 c, Nat.mod_mul_right_mod]
  rw [key a, key b, d]
theorem xor_tz {a b : Nat} (ha : a < 18446744073709551616) (hb : b < 18446744073709551616) (h : a ≠ b) : ctz (a ^^^ b) / 8 < 8 := by
  rw [ctz, shut_eq]
  have := tz_lt (k := 64) (v := a ^^^ b) (Nat.xor_lt_two_pow ha hb) (fun e => h (xor_zero e)); omega
theorem xor_lt {a b : Nat} (ha : a < 18446744073709551616) (hb : b < 18446744073709551616) : a ^^^ b < 18446744073709551616 :=
  Nat.xor_lt_two_pow (n := 64) ha hb
theorem tz_rbit {v : Nat} (h : v < 18446744073709551616) : clz (rbit v) = ctz v := by rw [clz, rbit, ctz, shut_eq, shut_eq, shut_eq, rev_rev 64 v h]
theorem tz_bit {k v : Nat} (h : v < 2 ^ k) (h0 : v ≠ 0) : v.testBit (tz k v) = true := by
  induction k generalizing v with
  | zero => simp at h; omega
  | succ k ih =>
    simp only [tz]; split
    · next c => simp [Nat.testBit_zero, c]
    · have := ih (v := v / 2) (by rw [Nat.pow_succ] at h; omega) (by omega)
      rw [Nat.add_comm, Nat.testBit_succ]; exact this
/-- The first byte that does not. -/
theorem xor_byte {a b : Nat} (ha : a < 18446744073709551616) (hb : b < 18446744073709551616) (h : a ≠ b) :
    byteOf a (ctz (a ^^^ b) / 8) ≠ byteOf b (ctz (a ^^^ b) / 8) := by
  rw [ctz, shut_eq]
  have q := tz_bit (k := 64) (v := a ^^^ b) (Nat.xor_lt_two_pow ha hb) (fun e => h (xor_zero e))
  generalize tz 64 (a ^^^ b) = t at *
  rw [Nat.testBit_xor] at q
  intro e
  have key : ∀ x, (byteOf x (t / 8)).getLsbD (t % 8) = x.testBit t := by
    intro x
    have i := Nat.mod_lt t (show 0 < 8 by decide)
    rw [byteOf, BitVec.getLsbD_ofNat, show 256 ^ (t / 8) = 2 ^ (8 * (t / 8)) by rw [Nat.pow_mul], Nat.testBit_div_two_pow,
      show t % 8 + 8 * (t / 8) = t by omega]
    simp [i]
  rw [← key a, ← key b, e] at q; simp at q
theorem lower_mod {w d v : Nat} (h : v < 256 ^ w) : lower w d v % 256 ^ w = v := by
  unfold lower; rw [Nat.add_comm, Nat.add_mul_mod_self_right]; exact Nat.mod_eq_of_lt h
/-- Loads that agree. -/
theorem le_bytes {m : Nat → Byte} {x y w : Nat} (h : le m x w = le m y w) : ∀ j, j < w → m (x + j) = m (y + j) :=
  fun j hj => by rw [← byte_le m x hj, h, byte_le m y hj]
theorem le_diff {m : Nat → Byte} {x y : Nat} : ∀ j, j < 8 → j < ctz (le m x 8 ^^^ le m y 8) / 8 → m (x + j) = m (y + j) :=
  fun j h8 hj => by rw [← byte_le m x h8, xor_bytes hj, byte_le m y h8]
theorem le_byte {m : Nat → Byte} {x y : Nat} (h : le m x 8 ≠ le m y 8) (h8 : ctz (le m x 8 ^^^ le m y 8) / 8 < 8) :
    m (x + ctz (le m x 8 ^^^ le m y 8) / 8) ≠ m (y + ctz (le m x 8 ^^^ le m y 8) / 8) := by
  rw [← byte_le m x h8, ← byte_le m y h8]; exact xor_byte (le_lt _ _ 8) (le_lt _ _ 8) h
end Minlz.Asm
