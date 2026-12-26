import Minlz.Huffman.PackBlocks
/-! The Huffman encoder on amd64: how 8 codes that follow each other are put together, with multiplications that add neighbours, as numbers of 2, 4 and 8 codes. -/
namespace Minlz.Huffman.Packs
open Minlz.Asm
variable {d z : Nat} {c : Nat → Byte}
/-- The five rows of the table `avx2EncTab` for `d` bits, each of 32 bytes. The code for AVX-512 has the first three in registers. -/
def mulTab (d r j : Nat) : Byte := match r with
  | 0 => if j % 2 = 0 then 1 else BitVec.ofNat 8 (2 ^ d)
  | 1 => lanes 2 (fun i => if i % 2 = 0 then 1 else 2 ^ (2 * d)) j
  | 2 => lanes 8 (fun _ => 2 ^ (4 * d) - 1) j
  | 3 => lanes 8 (fun _ => 2 ^ 64 - 2 ^ (4 * d)) j
  | _ => if j % 16 < d then BitVec.ofNat 8 (j % 16) else if j % 16 < 2 * d then BitVec.ofNat 8 (8 + (j % 16 - d)) else 128
theorem mulTab_low : ∀ d, d < 8 → 2 ≤ d → ∀ j, j < 64 → ∀ t, t < 8 → bt (mulTab d 2 j) t = (if 8 * (j % 8) + t < 4 * d then 1 else 0) ∧ bt (mulTab d 3 j) t = if 8 * (j % 8) + t < 4 * d then 0 else 1 := by decide +kernel
/-- 2 codes, and 4. -/
theorem two_ok (h2 : 2 ≤ d) (h7 : d ≤ 7) {x y A : Nat → Byte} (hx : ∀ j, j < z → x j = mulTab d 0 j) (hy : ∀ j, j < z → y j = c j) (hc : ∀ j, j < z → (c j).toNat < 2 ^ d)
    (hA : ∀ j, j < z → A j = Yf.op x y .mad1 j) {i : Nat} (hi : 2 * i + 2 ≤ z) : lane 2 A i = codes d c (2 * i) 2 := by
  simp only [Yf.op] at hA
  have t0 : mulTab d 0 (2 * i) = 1 := ite_eq_left (by omega)
  have t1 : mulTab d 0 (2 * i + 1) = BitVec.ofNat 8 (2 ^ d) := ite_eq_right (by omega)
  rw [lane_of hA hi, hx _ (by omega), hx _ (by omega), hy _ (by omega), hy _ (by omega), t0, t1]
  have a := hc (2 * i) (by omega); have b := hc (2 * i + 1) (by omega)
  simp only [codes, sat16, sgn]
  obtain rfl | rfl | rfl | rfl | rfl | rfl : d = 2 ∨ d = 3 ∨ d = 4 ∨ d = 5 ∨ d = 6 ∨ d = 7 := by omega
  all_goals
    simp only [Nat.reducePow, Nat.reduceMul, Nat.reduceSub, BitVec.toNat_ofNat, Nat.reduceMod, show (1 : Byte).toNat = 1 from rfl] at a b ⊢
    rw [ite_eq_left (show (c (2 * i)).toNat < 128 by omega), ite_eq_left (show (c (2 * i + 1)).toNat < 128 by omega), ite_eq_right (by omega), ite_eq_right (by omega)]
    omega
theorem codes_four {a : Nat} : codes d c a 4 = codes d c a 2 + 2 ^ (2 * d) * codes d c (a + 2) 2 := by
  simp only [codes, Nat.two_mul d, Nat.pow_add, Nat.mul_add, Nat.mul_assoc, Nat.mul_zero, Nat.zero_add, show a + 1 + 1 = a + 2 from rfl, show a + 2 + 1 = a + 3 from rfl]; omega
theorem two_lt (h7 : d ≤ 7) {a : Nat} (h0 : (c a).toNat < 2 ^ d) (h1 : (c (a + 1)).toNat < 2 ^ d) : codes d c a 2 < 2 ^ (2 * d) := by
  have := Nat.mul_le_mul_left (2 ^ d) (show (c (a + 1)).toNat + 1 ≤ 2 ^ d from h1)
  simp only [codes, Nat.two_mul d, Nat.pow_add, Nat.mul_add, Nat.mul_zero, Nat.zero_add] at this ⊢; omega
theorem four_ok (h2 : 2 ≤ d) (h7 : d ≤ 7) {A y B : Nat → Byte} (hA : ∀ i, 2 * i + 2 ≤ z → lane 2 A i = codes d c (2 * i) 2) (hc : ∀ j, j < z → (c j).toNat < 2 ^ d) (hy : ∀ j, j < z → y j = mulTab d 1 j)
    (hB : ∀ j, j < z → B j = Yf.op A y .mad2 j) {i : Nat} (hi : 4 * i + 4 ≤ z) : lane 4 B i = codes d c (4 * i) 4 ∧ lane 4 B i < 2 ^ (4 * d) := by
  simp only [Yf.op] at hB
  have hy : ∀ j, j < z → y j = lanes 2 (fun i => if i % 2 = 0 then 1 else 2 ^ (2 * d)) j := hy
  rw [lane_of hB hi, hA (2 * i) (by omega), hA (2 * i + 1) (by omega), lane_of (i := 2 * i) hy (by omega), lane_of (i := 2 * i + 1) hy (by omega), codes_four, show 2 * (2 * i) = 4 * i by omega, show 2 * (2 * i + 1) = 4 * i + 2 by omega]
  have a := two_lt h7 (hc (4 * i) (by omega)) (hc (4 * i + 1) (by omega)); have b := two_lt h7 (hc (4 * i + 2) (by omega)) (hc (4 * i + 3) (by omega))
  generalize codes d c (4 * i) 2 = p at *; generalize codes d c (4 * i + 2) 2 = q at *
  simp only [sgn, show 2 * i % 2 = 0 by omega, show (2 * i + 1) % 2 = 1 by omega, ite_true, show ¬ (1 : Nat) = 0 by decide, ite_false]
  obtain rfl | rfl | rfl | rfl | rfl | rfl : d = 2 ∨ d = 3 ∨ d = 4 ∨ d = 5 ∨ d = 6 ∨ d = 7 := by omega
  all_goals
    simp only [Nat.reducePow, Nat.reduceMul, Nat.reduceSub, Nat.reduceMod, Nat.reduceLT, ite_true] at a b ⊢
    rw [ite_eq_left (show p < 32768 by omega), ite_eq_left (show q < 32768 by omega)]
    omega
/-- Byte `b` of 8 codes, which are `d` bytes. -/
theorem nbyte_at {i b t : Nat} (h : 0 < d) (ht : t < 8) : bt (nbyte d c (d * i + b)) t = bt (c (8 * i + (8 * b + t) / d)) ((8 * b + t) % d) := by
  have e1 : (8 * (d * i + b) + t) / d = 8 * i + (8 * b + t) / d := by rw [show 8 * (d * i + b) + t = 8 * b + t + d * (8 * i) by rw [Nat.mul_add, ← Nat.mul_assoc, ← Nat.mul_assoc, Nat.mul_comm d]; omega, Nat.add_mul_div_left _ _ (by omega)]; omega
  have e2 : (8 * (d * i + b) + t) % d = (8 * b + t) % d := by rw [show 8 * (d * i + b) + t = 8 * b + t + d * (8 * i) by rw [Nat.mul_add, ← Nat.mul_assoc, ← Nat.mul_assoc, Nat.mul_comm d]; omega, Nat.add_mul_mod_self_left]
  rw [nbyte, bt_by ht (by exact bt_lt), e1, e2]
/-- 8 codes, in the low `d` bytes of 8. -/
theorem eight_ok (h2 : 2 ≤ d) (h7 : d ≤ 7) (z64 : z ≤ 64) {B y2 y3 C F : Nat → Byte} (hB : ∀ i, 4 * i + 4 ≤ z → lane 4 B i = codes d c (4 * i) 4 ∧ lane 4 B i < 2 ^ (4 * d)) (hc : ∀ j, j < z → (c j).toNat < 2 ^ d)
    (hy2 : ∀ j, j < z → y2 j = mulTab d 2 j) (hy3 : ∀ j, j < z → y3 j = mulTab d 3 j) (hC : ∀ j, j < z → C j = lanes 8 (fun i => lane 8 B i / 2 ^ (32 - 4 * d)) j)
    (hF : ∀ j, j < z → F j = (B j &&& y2 j) ||| (C j &&& y3 j)) {i b : Nat} (hi : 8 * i + 8 ≤ z) (hb : b < d) : F (8 * i + b) = nbyte d c (d * i + b) := by
  refine bt_ext fun t ht => ?_
  have p8 : 8 * b + t < 8 * d := by omega
  obtain ⟨m2, m3⟩ := mulTab_low d (by omega) h2 (8 * i + b) (by omega) t ht
  rw [show (8 * i + b) % 8 = b by omega] at m2 m3
  rw [hF _ (by omega), bt_or, bt_and, bt_and, hy2 _ (by omega), hy3 _ (by omega), m2, m3, nbyte_at (by omega) ht]
  have bits : ∀ k, k < 2 → ∀ s, s < 4 * d → lane 4 B (2 * i + k) / 2 ^ s % 2 = bt (c (8 * i + 4 * k + s / d)) (s % d) := fun k hk s hs => by
    rw [(hB _ (by omega)).1, codes_bit (fun j hj => hc _ (by omega)) hs, show 4 * (2 * i + k) = 8 * i + 4 * k by omega]
  by_cases q : 8 * b + t < 4 * d
  · simp only [ite_eq_left q, ite_true, show ¬ (0 : Nat) = 1 by decide, ite_false]
    have := bits 0 (by decide) _ q
    rw [bt_lane (by omega), show 4 * (2 * i + 0) + (8 * b + t) / 8 = 8 * i + b by omega, show (8 * b + t) % 8 = t by omega] at this
    rw [this, show 8 * i + 4 * 0 = 8 * i by omega]
    have := bt_lt (b := c (8 * i + (8 * b + t) / d)) (t := (8 * b + t) % d); split <;> omega
  · simp only [ite_eq_right q, ite_true, show ¬ (0 : Nat) = 1 by decide, ite_false]
    have r := bits 1 (by decide) (8 * b + t - 4 * d) (by omega)
    have s1 : 4 + (8 * b + t - 4 * d) / d = (8 * b + t) / d := by
      have := Nat.sub_mul_div (8 * b + t) d 4; rw [Nat.mul_comm d 4] at this; have := (Nat.le_div_iff_mul_le (show 0 < d by omega)).2 (show 4 * d ≤ 8 * b + t by omega); omega
    have s2 : (8 * b + t - 4 * d) % d = (8 * b + t) % d := by have := Nat.sub_mul_mod (x := 8 * b + t) (k := 4) (n := d) (by rw [Nat.mul_comm]; omega); rwa [Nat.mul_comm d 4] at this
    rw [s2, show 8 * i + 4 * 1 + (8 * b + t - 4 * d) / d = 8 * i + (8 * b + t) / d by omega] at r
    rw [← r, hC _ (by omega), lanes, bt, byteOf_bit ht, show (8 * i + b) / 8 = i by omega, show (8 * i + b) % 8 = b by omega, Nat.div_div_eq_div_mul, ← Nat.pow_add, bt_lane (x := B) (by omega), bt_lane (by omega),
      show 8 * i + (32 - 4 * d + (8 * b + t)) / 8 = 4 * (2 * i + 1) + (8 * b + t - 4 * d) / 8 by omega, show (32 - 4 * d + (8 * b + t)) % 8 = (8 * b + t - 4 * d) % 8 by omega]
end Minlz.Huffman.Packs
