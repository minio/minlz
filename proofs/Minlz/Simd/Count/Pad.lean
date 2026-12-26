import Minlz.Simd.Count.Sums
/-! A stream in rows of 16 bytes, for functions that count all of it. What is left over after the last whole row comes first, in a row
that is filled up with the byte `c`. -/
namespace Minlz.Simd.Count
open Minlz.Asm Minlz.Simd
variable {f : Nat → Byte} {n : Nat} {c : Byte}

/-- A row of `w` bytes, of which `a` has the first `t` and the others are `c`, with `f` after it. -/
def pre (w t : Nat) (a : Nat → Byte) (c : Byte) (f : Nat → Byte) (k : Nat) : Byte := if k < w then if k < t then a k else c else f (k - w)
section
variable {w t m : Nat} {a : Nat → Byte}
theorem pre_row {j : Nat} (hj : j < w) : pre w t a c f j = if j < t then a j else c := ite_eq_left hj
theorem pre_rest {k : Nat} (h : w ≤ k) : pre w t a c f k = f (k - w) := ite_eq_right (by omega)
/-- What it counts for. -/
theorem pre_total (g : Nat → Nat) (h : t ≤ w) : total g (pre w t a c f) (w + m) = total g a t + (w - t) * g c.toNat + total g f m := by
  have one : ∀ m, sum (fun _ => 1 * g c.toNat) m = m * g c.toNat := fun m => by
    rw [sum_mul]; congr 1; induction m with | zero => rfl | succ m ih => rw [sum, ih]
  obtain ⟨d, rfl⟩ := Nat.exists_eq_add_of_le h
  rw [total_more, total_more, total_eq, total_eq g a, total_eq g f, Nat.add_sub_cancel_left, ← one,
    sum_congr (g := fun i => g (pre (t + d) t a c f i).toNat) (h := fun i => g (a i).toNat) fun i hi => by rw [pre_row (by omega), ite_eq_left hi],
    sum_congr (g := fun i => g (pre (t + d) t a c f (t + i)).toNat) (h := fun _ => 1 * g c.toNat) fun i hi => by rw [pre_row (by omega), ite_eq_right (by omega), Nat.one_mul],
    sum_congr (g := fun i => g (pre (t + d) t a c f (t + d + i)).toNat) (h := fun i => g (f i).toNat) fun i hi => by rw [pre_rest (by omega), Nat.add_sub_cancel_left]]
/-- What holds for all bytes of it. -/
theorem pre_all {P : Byte → Prop} (h : t ≤ w) (hc : P c) : (∀ k, k < w + m → P (pre w t a c f k)) ↔ (∀ k, k < t → P (a k)) ∧ ∀ k, k < m → P (f k) := by
  refine ⟨fun h' => ⟨fun k hk => ?_, fun k hk => ?_⟩, fun ⟨h1, h2⟩ k hk => ?_⟩
  · have := h' k (by omega); rwa [pre_row (by omega), ite_eq_left hk] at this
  · have := h' (w + k) (by omega); rwa [pre_rest (by omega), Nat.add_sub_cancel_left] at this
  · by_cases l : k < w
    · rw [pre_row l]; split
      · exact h1 _ (by assumption)
      · exact hc
    · rw [pre_rest (by omega)]; exact h2 _ (by omega)
end
/-- What holds for all bytes of a stream in two parts. -/
theorem all_more {P : Byte → Prop} {m : Nat} : (∀ k, k < n + m → P (f k)) ↔ (∀ k, k < n → P (f k)) ∧ ∀ k, k < m → P (f (n + k)) :=
  ⟨fun h => ⟨fun k hk => h k (by omega), fun k hk => h _ (by omega)⟩, fun ⟨h1, h2⟩ k hk => by
    by_cases l : k < n
    · exact h1 k l
    · have := h2 (k - n) (by omega); rwa [show n + (k - n) = k by omega] at this⟩

/-! ### For NEON -/
/-- Whether there is such a row, 0 or 1, and how many rows there are with it. -/
def pad (n : Nat) : Nat := if n % 16 = 0 then 0 else 1
def rows (n : Nat) : Nat := n / 16 + pad n
/-- Byte `k` of the rows. -/
def padded (f : Nat → Byte) (n : Nat) (c : Byte) : Nat → Byte := if n % 16 = 0 then f else pre 16 (n % 16) (fun k => f (16 * (n / 16) + k)) c f

theorem pad_le : pad n ≤ 1 := by unfold pad; split <;> omega
theorem padded_row {k : Nat} (h : 16 * pad n ≤ k) : padded f n c k = f (k - 16 * pad n) := by
  unfold padded pad at *; split <;> rename_i e
  · rfl
  · rw [ite_eq_right e] at h; exact pre_rest (by omega)
theorem padded_first (h : n % 16 ≠ 0) {j : Nat} (hj : j < 16) : padded f n c j = if j < n % 16 then f (16 * (n / 16) + j) else c := by
  rw [padded, ite_eq_right h, pre_row hj]
/-- The rows count for what the stream does, and for what they were filled up with. -/
theorem padded_total (g : Nat → Nat) (f : Nat → Byte) (n : Nat) (c : Byte) :
    total g (padded f n c) (16 * rows n) = total g f n + pad n * (16 - n % 16) * g c.toNat := by
  unfold padded rows pad; split <;> rename_i h
  · rw [show 16 * (n / 16 + 0) = n by omega, Nat.zero_mul, Nat.zero_mul, Nat.add_zero]
  · have t := total_more g f (16 * (n / 16)) (n % 16)
    rw [Nat.div_add_mod, ← total_eq g fun k => f (16 * (n / 16) + k)] at t
    rw [show 16 * (n / 16 + 1) = 16 + 16 * (n / 16) by omega, pre_total g (by omega), t, Nat.one_mul]; omega
/-- What holds for all bytes of the rows holds for the stream. -/
theorem padded_all {P : Byte → Prop} (hc : P c) : (∀ k, k < 16 * rows n → P (padded f n c k)) ↔ ∀ k, k < n → P (f k) := by
  unfold padded rows pad; split <;> rename_i h
  · rw [show 16 * (n / 16 + 0) = n by omega]
  · have t := all_more (f := f) (n := 16 * (n / 16)) (m := n % 16) (P := P)
    rw [Nat.div_add_mod] at t
    rw [show 16 * (n / 16 + 1) = 16 + 16 * (n / 16) by omega, pre_all (by omega) hc, t]; exact And.comm

/-! ### For AVX2
Rows of 32 bytes. The bytes after the last whole 16 come first, in the low half of a row, then the first 16, if that leaves an odd number of
halves, in the low half of another one, and then all others. -/
def body (f : Nat → Byte) (n : Nat) (c : Byte) : Nat → Byte := if n / 16 % 2 = 0 then f else pre 32 16 f c fun k => f (16 + k)
def wide (f : Nat → Byte) (n : Nat) (c : Byte) : Nat → Byte := if n % 16 = 0 then body f n c else pre 32 (n % 16) (fun k => f (16 * (n / 16) + k)) c (body f n c)
/-- How many there are. -/
def rows32 (n : Nat) : Nat := pad n + n / 16 % 2 + n / 32
theorem wide_last (h : n % 16 ≠ 0) {j : Nat} (hj : j < 32) : wide f n c j = if j < n % 16 then f (16 * (n / 16) + j) else c := by
  rw [wide, ite_eq_right h, pre_row hj]
theorem wide_body (k : Nat) : wide f n c (32 * pad n + k) = body f n c k := by
  unfold wide pad; split
  · rw [Nat.mul_zero, Nat.zero_add]
  · rw [pre_rest (by omega)]; congr 1; omega
theorem wide_half (h : n / 16 % 2 = 1) {j : Nat} (hj : j < 32) : wide f n c (32 * pad n + j) = if j < 16 then f j else c := by
  rw [wide_body, body, ite_eq_right (by omega), pre_row hj]
theorem wide_rest (k : Nat) : wide f n c (32 * (pad n + n / 16 % 2) + k) = f (16 * (n / 16 % 2) + k) := by
  rw [Nat.mul_add, Nat.add_assoc, wide_body, body]; split <;> rename_i h
  · simp only [h, Nat.mul_zero, Nat.zero_add]
  · rw [show n / 16 % 2 = 1 by omega, pre_rest (by omega)]; congr 1; omega
theorem wide_total (g : Nat → Nat) (f : Nat → Byte) (n : Nat) (c : Byte) :
    total g (wide f n c) (32 * rows32 n) = total g f n + (32 * rows32 n - n) * g c.toNat := by
  have b : total g (body f n c) (32 * (n / 16 % 2 + n / 32)) = total g f (16 * (n / 16)) + 16 * (n / 16 % 2) * g c.toNat := by
    unfold body; split <;> rename_i h
    · rw [h, show 32 * (0 + n / 32) = 16 * (n / 16) by omega, Nat.mul_zero, Nat.zero_mul, Nat.add_zero]
    · have t := total_more g f 16 (32 * (n / 32))
      rw [show 16 + 32 * (n / 32) = 16 * (n / 16) by omega, ← total_eq g fun k => f (16 + k)] at t
      rw [show n / 16 % 2 = 1 by omega, show 32 * (1 + n / 32) = 32 + 32 * (n / 32) by omega, pre_total g (by decide), t]; omega
  unfold wide rows32 pad; split <;> rename_i h
  · rw [Nat.zero_add, b, show 16 * (n / 16) = n by omega]; congr 2; omega
  · have t := total_more g f (16 * (n / 16)) (n % 16)
    rw [Nat.div_add_mod, ← total_eq g fun k => f (16 * (n / 16) + k)] at t
    rw [show 32 * (1 + n / 16 % 2 + n / 32) = 32 + 32 * (n / 16 % 2 + n / 32) by omega, pre_total g (by omega), b, t,
      show 32 + 32 * (n / 16 % 2 + n / 32) - n = (32 - n % 16) + 16 * (n / 16 % 2) by omega, Nat.add_mul]; omega
theorem wide_all {P : Byte → Prop} (hc : P c) : (∀ k, k < 32 * rows32 n → P (wide f n c k)) ↔ ∀ k, k < n → P (f k) := by
  have b : (∀ k, k < 32 * (n / 16 % 2 + n / 32) → P (body f n c k)) ↔ ∀ k, k < 16 * (n / 16) → P (f k) := by
    unfold body; split <;> rename_i h
    · rw [show 32 * (n / 16 % 2 + n / 32) = 16 * (n / 16) by omega]
    · rw [show 32 * (n / 16 % 2 + n / 32) = 32 + 32 * (n / 32) by omega, pre_all (by decide) hc, ← all_more, show 16 + 32 * (n / 32) = 16 * (n / 16) by omega]
  unfold wide rows32 pad; split <;> rename_i h
  · rw [Nat.zero_add, b, show 16 * (n / 16) = n by omega]
  · have t := all_more (f := f) (n := 16 * (n / 16)) (m := n % 16) (P := P)
    rw [Nat.div_add_mod] at t
    rw [show 32 * (1 + n / 16 % 2 + n / 32) = 32 + 32 * (n / 16 % 2 + n / 32) by omega, pre_all (by omega) hc, b, t]; exact And.comm
end Minlz.Simd.Count
