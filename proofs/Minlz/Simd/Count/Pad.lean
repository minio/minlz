import Minlz.Simd.Count.Sums
/-! A stream in rows of 16 bytes, for functions that count all of it. What is left over after the last whole row comes first, in a row
that is filled up with the byte `c`. -/
namespace Minlz.Simd.Count
open Minlz.Asm Minlz.Simd
variable {f : Nat → Byte} {n : Nat} {c : Byte}

/-- Whether there is such a row, 0 or 1, and how many rows there are with it. -/
def pad (n : Nat) : Nat := if n % 16 = 0 then 0 else 1
def rows (n : Nat) : Nat := n / 16 + pad n
/-- Byte `k` of the rows. -/
def padded (f : Nat → Byte) (n : Nat) (c : Byte) (k : Nat) : Byte :=
  if n % 16 = 0 then f k else if k < 16 then if k < n % 16 then f (16 * (n / 16) + k) else c else f (k - 16)

theorem pad_le : pad n ≤ 1 := by unfold pad; split <;> omega
theorem padded_row {k : Nat} (h : 16 * pad n ≤ k) : padded f n c k = f (k - 16 * pad n) := by
  unfold padded pad at *; split <;> rename_i e
  · rfl
  · rw [ite_eq_right e] at h; rw [ite_eq_right (by omega)]
theorem padded_first (h : n % 16 ≠ 0) {j : Nat} (hj : j < 16) : padded f n c j = if j < n % 16 then f (16 * (n / 16) + j) else c := by
  rw [padded, ite_eq_right h, ite_eq_left hj]
/-- The rows count for what the stream does, and for what they were filled up with. -/
theorem padded_total (g : Nat → Nat) (f : Nat → Byte) (n : Nat) (c : Byte) :
    total g (padded f n c) (16 * rows n) = total g f n + pad n * (16 - n % 16) * g c.toNat := by
  by_cases h : n % 16 = 0
  · have e : padded f n c = f := funext fun k => by rw [padded, ite_eq_left h]
    rw [e, rows, pad, ite_eq_left h, show 16 * (n / 16 + 0) = n by omega, Nat.zero_mul, Nat.zero_mul, Nat.add_zero]
  · have p : pad n = 1 := ite_eq_right h
    have r := Nat.mod_lt n (show 0 < 16 by decide)
    rw [rows, p, show 16 * (n / 16 + 1) = n % 16 + (16 - n % 16) + 16 * (n / 16) by omega, total_more, total_more, total_eq,
      sum_congr (g := fun i => g (padded f n c i).toNat) (h := fun i => g (f (16 * (n / 16) + i)).toNat) fun i hi => by
        rw [padded_first h (by omega), ite_eq_left hi],
      sum_congr (g := fun i => g (padded f n c (n % 16 + i)).toNat) (h := fun _ => 1 * g c.toNat) fun i hi => by
        rw [padded_first h (by omega), ite_eq_right (by omega), Nat.one_mul],
      sum_congr (g := fun i => g (padded f n c (n % 16 + (16 - n % 16) + i)).toNat) (h := fun i => g (f i).toNat) fun i hi => by
        rw [padded_row (by omega), p]; congr 3; omega, sum_mul]
    have s : ∀ m, sum (fun _ => 1) m = m := fun m => by induction m with | zero => rfl | succ m ih => rw [sum, ih]
    have t := total_more g f (16 * (n / 16)) (n % 16)
    rw [show 16 * (n / 16) + n % 16 = n by omega, total_eq g f (16 * (n / 16))] at t
    rw [s, t, Nat.one_mul]; omega
/-- What holds for all bytes of the rows holds for the stream. -/
theorem padded_all {P : Byte → Prop} (hc : P c) : (∀ k, k < 16 * rows n → P (padded f n c k)) ↔ ∀ k, k < n → P (f k) := by
  by_cases h : n % 16 = 0
  · have e : 16 * rows n = n := by rw [rows, pad, ite_eq_left h]; omega
    rw [e]; exact forall_congr' fun k => forall_congr' fun _ => by rw [padded, ite_eq_left h]
  · have p : pad n = 1 := ite_eq_right h
    constructor
    · intro a k hk
      by_cases l : k < 16 * (n / 16)
      · have := a (k + 16) (by rw [rows, p]; omega); rwa [padded_row (by omega), p, show k + 16 - 16 * 1 = k by omega] at this
      · have := a (k - 16 * (n / 16)) (by rw [rows, p]; omega)
        rwa [padded_first h (by omega), ite_eq_left (by omega), show 16 * (n / 16) + (k - 16 * (n / 16)) = k by omega] at this
    · intro a k hk
      by_cases l : k < 16
      · rw [padded_first h l]; split
        · exact a _ (by omega)
        · exact hc
      · rw [padded_row (by omega), p]; exact a _ (by rw [rows, p] at hk; omega)
end Minlz.Simd.Count
