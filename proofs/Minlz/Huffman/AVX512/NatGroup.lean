import Minlz.Huffman.PackNatural
import Minlz.Huffman.AVX512.Natural
/-! The Huffman encoder with AVX-512: how `packAsm` puts 64 codes together that follow each other, as vectors. Codes of 2 and of 4 bits are moved by shuffles
and shifts, those of 3 bits by `VPMULTISHIFTQB`, and those of 5 to 7 bits by multiplications, as with AVX2. -/
namespace Minlz.Huffman.AVX512.Pack
open Minlz.Asm Packs
open _root_.Minlz.AMD64 (el els el_els els_bit el_vec el_el)
set_option linter.unusedSimpArgs false
variable {d : Nat} {c : Nat → Byte}

/-! ### Vectors as bytes -/
/-- Byte `j` of what is made by elements of `k` bytes. -/
theorem els_byte {k n j : Nat} {f : Nat → BitVec (8 * k)} (hk : 0 < k) (h : k * n ≤ 64) (hj : j < k * n) : el 8 (els (8 * k) f n) j = lanes k (fun i => (f i).toNat) j := by
  apply BitVec.eq_of_getLsbD_eq; intro i hi
  have d1 : (8 * j + i) / (8 * k) = j / k := by rw [← Nat.div_div_eq_div_mul]; congr 1; omega
  have d2 : (8 * j + i) % (8 * k) = 8 * (j % k) + i := by rw [Nat.mod_mul, show (8 * j + i) / 8 = j by omega]; omega
  have m := Nat.mod_lt j hk
  have e : 8 * k * n = 8 * (k * n) := Nat.mul_assoc ..
  rw [el_bit hi, els_bit (8 * k) f (by omega) n _ (by omega), d1, d2, decide_eq_true (show 8 * j + i < 8 * k * n by omega), Bool.true_and, lanes, byteOf, BitVec.getLsbD_ofNat, decide_eq_true hi, Bool.true_and,
    show 256 ^ (j % k) = 2 ^ (8 * (j % k)) by rw [Nat.pow_mul], Nat.testBit_div_two_pow, BitVec.getLsbD]; congr 1; omega
theorem lane_el {k i : Nat} {x : BitVec 512} : lane k (el 8 x) i = (el (8 * k) x i).toNat := by
  rw [lane, le_of (v := (el (8 * k) x i).toNat) fun j hj => ?_]
  · exact Nat.mod_eq_of_lt (by have := (el (8 * k) x i).isLt; rwa [Nat.pow_mul] at this)
  · apply BitVec.eq_of_getLsbD_eq; intro t ht
    rw [el_bit ht, byteOf, BitVec.getLsbD_ofNat, decide_eq_true ht, Bool.true_and, show 256 ^ j = 2 ^ (8 * j) by rw [Nat.pow_mul], Nat.testBit_div_two_pow, ← BitVec.getLsbD, el, BitVec.getLsbD_extractLsb',
      decide_eq_true (show t + 8 * j < 8 * k by omega), Bool.true_and, Nat.mul_add, ← Nat.mul_assoc]; congr 1; omega
theorem lanes_congr {k : Nat} {f g : Nat → Nat} {j : Nat} (h : f (j / k) = g (j / k)) : lanes k f j = lanes k g j := by unfold lanes; rw [h]
theorem low512 {x : BitVec 512} : AMD64.low 512 x = x := by simp [AMD64.low]
/-- One value in all places. -/
theorem all_byte {k n v j : Nat} (hk : 0 < k) (h : k * n = 64) (e : 512 / (8 * k) = n) (hj : j < 64) : el 8 (AMD64.all (8 * k) (BitVec.ofNat _ v)) j = byteOf v (j % k) := by
  have m := Nat.mod_lt j hk
  rw [AMD64.all, e, els_byte hk (Nat.le_of_eq h) (by omega), lanes, byteOf, byteOf]
  apply BitVec.eq_of_getLsbD_eq; intro i hi
  rw [BitVec.getLsbD_ofNat, BitVec.getLsbD_ofNat, show 256 ^ (j % k) = 2 ^ (8 * (j % k)) by rw [Nat.pow_mul], Nat.testBit_div_two_pow, Nat.testBit_div_two_pow, BitVec.toNat_ofNat, Nat.testBit_mod_two_pow, decide_eq_true (show i + 8 * (j % k) < 8 * k by omega), Bool.true_and]
theorem srlq_byte {x : BitVec 512} {q j : Nat} (hj : j < 64) : el 8 (AMD64.shi .srlq x q) j = lanes 8 (fun i => lane 8 (el 8 x) i / 2 ^ q) j := by
  refine (els_byte (k := 8) (n := 8) (by decide) (by decide) hj).trans (lanes_congr ?_)
  rw [lane_el]; dsimp only [AMD64.Shi.op]; rw [BitVec.toNat_ushiftRight, Nat.shiftRight_eq_div_pow]
theorem sgn_int {w : Nat} (hw : 0 < w) (x : BitVec w) : x.toInt = sgn w x.toNat := by
  rw [BitVec.toInt_eq_toNat_cond, sgn]
  have : 2 ^ w = 2 * 2 ^ (w - 1) := by rw [← Nat.pow_succ', show (w - 1).succ = w by omega]
  by_cases c : x.toNat < 2 ^ (w - 1)
  · rw [ite_eq_left c, ite_eq_left (by omega)]
  · rw [ite_eq_right c, ite_eq_right (by omega)]; push_cast; rfl
theorem mad1_byte {x y : BitVec 512} {j : Nat} (hj : j < 64) : el 8 (AMD64.bin .maddubsw 512 x y) j = Yf.op (el 8 x) (el 8 y) .mad1 j := by
  rw [AMD64.bin, low512]; dsimp only [Yf.op]
  refine (els_byte (k := 2) (n := 32) (by decide) (by decide) hj).trans (lanes_congr ?_)
  have a : ∀ v : BitVec 512, (el 16 v (j / 2)).extractLsb' 0 8 = el 8 v (2 * (j / 2)) := fun v => (el_el (w := 16) (v := 8) (j := 0) (by decide)).trans (congrArg (fun k => v.extractLsb' k 8) (by omega))
  have b : ∀ v : BitVec 512, (el 16 v (j / 2)).extractLsb' 8 8 = el 8 v (2 * (j / 2) + 1) := fun v => (el_el (w := 16) (v := 8) (j := 1) (by decide)).trans (congrArg (fun k => v.extractLsb' k 8) (by omega))
  dsimp only [AMD64.Bin.op]
  rw [a, a, b, b, sgn_int (by decide), sgn_int (by decide), BitVec.toNat_ofInt, sat16]
  generalize (_ * _ + _ * _ : Int) = v
  repeat' split
  all_goals omega
theorem mad2_byte {x y : BitVec 512} {j : Nat} (hj : j < 64) : el 8 (AMD64.bin .maddwd 512 x y) j = Yf.op (el 8 y) (el 8 x) .mad2 j := by
  rw [AMD64.bin, low512]; dsimp only [Yf.op]
  refine (els_byte (k := 4) (n := 16) (by decide) (by decide) hj).trans (lanes_congr ?_)
  have a : ∀ v : BitVec 512, (el 32 v (j / 4)).extractLsb' 0 16 = el 16 v (2 * (j / 4)) := fun v => (el_el (w := 32) (v := 16) (j := 0) (by decide)).trans (congrArg (fun k => v.extractLsb' k 16) (by omega))
  have b : ∀ v : BitVec 512, (el 32 v (j / 4)).extractLsb' 16 16 = el 16 v (2 * (j / 4) + 1) := fun v => (el_el (w := 32) (v := 16) (j := 1) (by decide)).trans (congrArg (fun k => v.extractLsb' k 16) (by omega))
  dsimp only [AMD64.Bin.op]
  rw [a, a, b, b, sgn_int (by decide), sgn_int (by decide), sgn_int (by decide), sgn_int (by decide), BitVec.toNat_ofInt, lane_el, lane_el, lane_el, lane_el, Int.mul_comm (sgn 16 (el (8 * 2) y _).toNat), Int.mul_comm (sgn 16 (el (8 * 2) y _).toNat)]; rfl

/-! ### Codes of 5 to 7 bits -/
/-- The table that moves the low `d` bytes of each 8 together. -/
def compact (d j : Nat) : Byte := if j < 8 * d then BitVec.ofNat 8 (j / d * 8 + j % d) else 0
theorem compact_ok (d1 : 0 < d) (d8 : d ≤ 8) {F Z : BitVec 512} (hF : ∀ i b, 8 * i + 8 ≤ 64 → b < d → el 8 F (8 * i + b) = nbyte d c (d * i + b)) (hZ : ∀ j, j < 64 → el 8 Z j = compact d j) {j : Nat} (hj : j < 8 * d) :
    el 8 (AMD64.perm 8 64 Z F) j = nbyte d c j := by
  have m := Nat.mod_lt j d1
  have q : j / d < 8 := by rwa [Nat.div_lt_iff_lt_mul d1]
  rw [perm_at (by decide) (by omega), hZ j (by omega), compact, ite_eq_left hj, BitVec.toNat_ofNat, Nat.mod_eq_of_lt (show j / d * 8 + j % d < 256 by omega), Nat.mod_eq_of_lt (show j / d * 8 + j % d < 64 by omega), Nat.mul_comm, hF _ _ (by omega) m, Nat.div_add_mod]
theorem muls_ok (h5 : 5 ≤ d) (h7 : d ≤ 7) {C z1 z2 z3 z4 : BitVec 512} (hC : ∀ j, j < 64 → el 8 C j = c j) (hc : ∀ j, j < 64 → (c j).toNat < 2 ^ d) (h1 : ∀ j, j < 64 → el 8 z1 j = mulTab d 0 j) (h2 : ∀ j, j < 64 → el 8 z2 j = mulTab d 1 j)
    (h3 : ∀ j, j < 64 → el 8 z3 j = mulTab d 2 j) (h4 : ∀ j, j < 64 → el 8 z4 j = compact d j) {q : Nat} (hq : q = 32 - 4 * d) {j : Nat} (hj : j < 8 * d) :
    el 8 (AMD64.perm 8 64 z4 (AMD64.ternlog 228 (AMD64.bin .maddwd 512 z2 (AMD64.bin .maddubsw 512 z1 C)) (AMD64.shi .srlq (AMD64.bin .maddwd 512 z2 (AMD64.bin .maddubsw 512 z1 C)) q) z3)) j = nbyte d c j := by
  subst hq
  refine compact_ok (by omega) (by omega) (fun i b hi hb => ?_) h4 hj
  have A := fun i hi => two_ok (z := 64) (by omega) h7 h1 hC hc (fun j hj => mad1_byte (x := z1) (y := C) hj) (i := i) hi
  have B := fun i hi => four_ok (z := 64) (by omega) h7 A hc h2 (fun j hj => mad2_byte (x := z2) hj) (i := i) hi
  refine eight_ok (z := 64) (y2 := mulTab d 2) (y3 := mulTab d 3) (by omega) h7 (by decide) B hc (fun _ _ => rfl) (fun _ _ => rfl) (fun j hj => srlq_byte hj) (fun j hj => ?_) hi hb
  refine bt_ext fun t ht => ?_
  obtain ⟨m2, m3⟩ := mulTab_low d (by omega) (by omega) j hj t ht
  rw [bt_get, tern_bit hj ht, h3 j hj, bt_or, bt_and, bt_and, m2, m3]
  by_cases q : 8 * (j % 8) + t < 4 * d
  · rw [ite_eq_left q] at m2; rw [bt_get] at m2
    simp only [ite_eq_left q, ite_true, show ¬ (0 : Nat) = 1 by decide, ite_false]
    rw [show (mulTab d 2 j).getLsbD t = true by cases h : (mulTab d 2 j).getLsbD t <;> simp [h] at m2 ⊢, ite_eq_left rfl, ← bt_get]
    have := bt_lt (b := el 8 (AMD64.bin .maddwd 512 z2 (AMD64.bin .maddubsw 512 z1 C)) j) (t := t); split <;> omega
  · rw [ite_eq_right q] at m2; rw [bt_get] at m2
    simp only [ite_eq_right q, ite_true, show ¬ (0 : Nat) = 1 by decide, ite_false]
    rw [show (mulTab d 2 j).getLsbD t = false by cases h : (mulTab d 2 j).getLsbD t <;> simp [h] at m2 ⊢, ite_eq_right (by decide), ← bt_get]

/-! ### Codes of 2 and of 4 bits -/
theorem or3_bit {D a M : BitVec 512} {j i : Nat} (hj : j < 64) (hi : i < 8) : (el 8 (AMD64.ternlog 254 D a M) j).getLsbD i = ((el 8 D j).getLsbD i || (el 8 a j).getLsbD i || (el 8 M j).getLsbD i) := by
  rw [el_bit hi, el_bit hi, el_bit hi, el_bit hi]
  refine (els_bit 1 _ (by decide) 512 _ (by decide)).trans ?_
  rw [Nat.div_one, Nat.mod_one, decide_eq_true (show 8 * j + i < 1 * 512 by omega), Bool.true_and]
  cases D.getLsbD (8 * j + i) <;> cases a.getLsbD (8 * j + i) <;> cases M.getLsbD (8 * j + i) <;> rfl
theorem ord_bit {x y : BitVec 512} {j i : Nat} (hj : j < 64) (hi : i < 8) : (el 8 (AMD64.bin .ord 512 x y) j).getLsbD i = ((el 8 x j).getLsbD i || (el 8 y j).getLsbD i) := by
  rw [AMD64.bin, low512, el_bit hi, el_bit hi, el_bit hi]
  refine (els_bit 32 _ (by decide) (512 / 32) _ (by decide)).trans ?_
  simp only [AMD64.Bin.op, el, BitVec.getLsbD_or, BitVec.getLsbD_extractLsb']
  rw [decide_eq_true (show 8 * j + i < 32 * (512 / 32) by omega), decide_eq_true (show (8 * j + i) % 32 < 32 by omega), Nat.div_add_mod]; simp only [Bool.true_and]
theorem high_bit {b : Byte} {i : Nat} (h : b.toNat < 2 ^ d) (hi : d ≤ i) : b.getLsbD i = false :=
  Nat.testBit_lt_two_pow (Nat.lt_of_lt_of_le h (Nat.pow_le_pow_right (by decide) hi))
/-- A shift of 4 bytes at a time, of small numbers, which stay in their bytes. -/
theorem slld_bit {x : BitVec 512} {q j i : Nat} (hq : q + d ≤ 8) (hx : ∀ j, j < 64 → (el 8 x j).toNat < 2 ^ d) (hj : j < 64) (hi : i < 8) : (el 8 (AMD64.shi .slld x q) j).getLsbD i = (decide (q ≤ i) && (el 8 x j).getLsbD (i - q)) := by
  rw [el_bit hi]
  refine (els_bit 32 _ (by decide) (512 / 32) _ (by decide)).trans ?_
  simp only [AMD64.Shi.op, el, BitVec.getLsbD_shiftLeft, BitVec.getLsbD_extractLsb']
  rw [decide_eq_true (show 8 * j + i < 32 * (512 / 32) by omega), decide_eq_true (show (8 * j + i) % 32 < 32 by omega)]
  by_cases c : q ≤ i
  · rw [decide_eq_true c, decide_eq_false (show ¬ (8 * j + i) % 32 < q by omega), decide_eq_true (show (8 * j + i) % 32 - q < 32 by omega), decide_eq_true (show i - q < 8 by omega)]
    simp only [Bool.true_and, Bool.not_false]; congr 1; omega
  · rw [decide_eq_false c, Bool.false_and]
    by_cases c' : (8 * j + i) % 32 < q
    · simp [c']
    · have := high_bit (hx (j - 1) (by omega)) (show d ≤ i + 8 - q by omega)
      rw [el_bit (by omega)] at this
      rw [show 32 * ((8 * j + i) / 32) + ((8 * j + i) % 32 - q) = 8 * (j - 1) + (i + 8 - q) by omega, this]; simp
/-- Every `8 / d`-th code. -/
def every (d k j : Nat) : Byte := if j < 8 * d then BitVec.ofNat 8 (k + 8 / d * j) else 0
theorem small_perm {C Z : BitVec 512} (hC : ∀ j, j < 64 → el 8 C j = c j) (hc : ∀ j, j < 64 → (c j).toNat < 2 ^ d) (j : Nat) (hj : j < 64) : (el 8 (AMD64.perm 8 64 Z C) j).toNat < 2 ^ d := by
  rw [perm_at (by decide) hj, hC _ (Nat.mod_lt _ (by decide))]; exact hc _ (Nat.mod_lt _ (by decide))
theorem two2_ok {C z1 z2 z3 z4 : BitVec 512} (hC : ∀ j, j < 64 → el 8 C j = c j) (hc : ∀ j, j < 64 → (c j).toNat < 2 ^ 2) (h1 : ∀ j, j < 64 → el 8 z1 j = every 2 0 j) (h2 : ∀ j, j < 64 → el 8 z2 j = every 2 1 j)
    (h3 : ∀ j, j < 64 → el 8 z3 j = every 2 2 j) (h4 : ∀ j, j < 64 → el 8 z4 j = every 2 3 j) {j : Nat} (hj : j < 8 * 2) :
    el 8 (AMD64.bin .ord 512 (AMD64.ternlog 254 (AMD64.perm 8 64 z1 C) (AMD64.shi .slld (AMD64.perm 8 64 z2 C) 2) (AMD64.shi .slld (AMD64.perm 8 64 z3 C) 4)) (AMD64.shi .slld (AMD64.perm 8 64 z4 C) 6)) j = nbyte 2 c j := by
  have p : ∀ {Z k}, k < 4 → (∀ j, j < 64 → el 8 Z j = every 2 k j) → el 8 (AMD64.perm 8 64 Z C) j = c (k + 4 * j) := fun {Z k} hk h => by
    rw [perm_at (by decide) (by omega), h j (by omega), every, ite_eq_left hj, BitVec.toNat_ofNat, show (k + 8 / 2 * j) % 2 ^ 8 % 64 = k + 4 * j by omega, hC _ (by omega)]
  have hi : ∀ k i, k < 4 → 2 ≤ i → (c (k + 4 * j)).getLsbD i = false := fun k i hk h => high_bit (hc (k + 4 * j) (by omega)) h
  refine bt_ext fun t ht => ?_
  rw [bt_get, ord_bit (by omega) ht, or3_bit (by omega) ht, slld_bit (d := 2) (by decide) (small_perm hC hc) (by omega) ht, slld_bit (d := 2) (by decide) (small_perm hC hc) (by omega) ht, slld_bit (d := 2) (by decide) (small_perm hC hc) (by omega) ht,
    p (by decide) h1, p (by decide) h2, p (by decide) h3, p (by decide) h4, nbyte, bt_by ht (by exact bt_lt), bt_get, show (8 * j + t) / 2 = t / 2 + 4 * j by omega, show (8 * j + t) % 2 = t % 2 by omega]
  obtain rfl | rfl | rfl | rfl | rfl | rfl | rfl | rfl : t = 0 ∨ t = 1 ∨ t = 2 ∨ t = 3 ∨ t = 4 ∨ t = 5 ∨ t = 6 ∨ t = 7 := by omega
  all_goals (try simp (disch := decide) only [hi]); simp
theorem two4_ok {C z1 z2 : BitVec 512} (hC : ∀ j, j < 64 → el 8 C j = c j) (hc : ∀ j, j < 64 → (c j).toNat < 2 ^ 4) (h1 : ∀ j, j < 64 → el 8 z1 j = every 4 0 j) (h2 : ∀ j, j < 64 → el 8 z2 j = every 4 1 j) {j : Nat} (hj : j < 8 * 4) :
    el 8 (AMD64.bin .ord 512 (AMD64.perm 8 64 z1 C) (AMD64.shi .slld (AMD64.perm 8 64 z2 C) 4)) j = nbyte 4 c j := by
  have p : ∀ {Z k}, k < 2 → (∀ j, j < 64 → el 8 Z j = every 4 k j) → el 8 (AMD64.perm 8 64 Z C) j = c (k + 2 * j) := fun {Z k} hk h => by
    rw [perm_at (by decide) (by omega), h j (by omega), every, ite_eq_left hj, BitVec.toNat_ofNat, show (k + 8 / 4 * j) % 2 ^ 8 % 64 = k + 2 * j by omega, hC _ (by omega)]
  have hi : ∀ k i, k < 2 → 4 ≤ i → (c (k + 2 * j)).getLsbD i = false := fun k i hk h => high_bit (hc (k + 2 * j) (by omega)) h
  refine bt_ext fun t ht => ?_
  rw [bt_get, ord_bit (by omega) ht, slld_bit (d := 4) (by decide) (small_perm hC hc) (by omega) ht, p (by decide) h1, p (by decide) h2, nbyte, bt_by ht (by exact bt_lt), bt_get, show (8 * j + t) / 4 = t / 4 + 2 * j by omega, show (8 * j + t) % 4 = t % 4 by omega]
  obtain rfl | rfl | rfl | rfl | rfl | rfl | rfl | rfl : t = 0 ∨ t = 1 ∨ t = 2 ∨ t = 3 ∨ t = 4 ∨ t = 5 ∨ t = 6 ∨ t = 7 := by omega
  all_goals (try simp (disch := decide) only [hi]); simp

/-! ### Codes of 3 bits -/
/-- `packD3`: 4 masks, each for 2 of 8 codes, and for each of them how far to move them. -/
def three (i : Nat) : Byte := byteOf ([0x0000000700000007, 0x0000070000000700, 0x0007000000070000, 0x0700000007000000, 0x0000000000081C00, 0x0000000000292105, 0x00000000002E120A, 0x0000000000331700].getD (i / 8) 0) (i % 8)
/-- Every bit of the output is a bit of one of the four, which is the right one, and the others are 0. -/
theorem three_ok : ∀ b, b < 3 → ∀ t, t < 8 → (∀ k, k < 4 → (three (32 + 8 * k + b)).toNat + t < 64 ∧ ((three (8 * k + ((three (32 + 8 * k + b)).toNat + t) / 8)).getLsbD (((three (32 + 8 * k + b)).toNat + t) % 8) = true →
    ((three (32 + 8 * k + b)).toNat + t) / 8 = (8 * b + t) / 3 ∧ ((three (32 + 8 * k + b)).toNat + t) % 8 = (8 * b + t) % 3)) ∧
    ((three (((three (32 + b)).toNat + t) / 8)).getLsbD (((three (32 + b)).toNat + t) % 8) || (three (8 + ((three (40 + b)).toNat + t) / 8)).getLsbD (((three (40 + b)).toNat + t) % 8) ||
      (three (16 + ((three (48 + b)).toNat + t) / 8)).getLsbD (((three (48 + b)).toNat + t) % 8) || (three (24 + ((three (56 + b)).toNat + t) / 8)).getLsbD (((three (56 + b)).toNat + t) % 8)) = true := by decide +kernel
theorem andq_at {x y : BitVec 512} {j : Nat} (hj : j < 64) : el 8 (AMD64.bin .andq 512 x y) j = el 8 x j &&& el 8 y j := by
  rw [AMD64.bin, low512]
  apply BitVec.eq_of_getLsbD_eq; intro i hi
  rw [el_bit hi, BitVec.getLsbD_and, el_bit hi, el_bit hi]
  refine (els_bit 64 _ (by decide) (512 / 64) _ (by decide)).trans ?_
  simp only [AMD64.Bin.op, el, BitVec.getLsbD_and, BitVec.getLsbD_extractLsb']
  rw [decide_eq_true (show 8 * j + i < 64 * (512 / 64) by omega), decide_eq_true (show (8 * j + i) % 64 < 64 by omega), Nat.div_add_mod]; simp only [Bool.true_and]
theorem threes_ok {C m1 c1 m2 c2 m3 c3 m4 c4 Z : BitVec 512} (hC : ∀ j, j < 64 → el 8 C j = c j)
    (h1 : ∀ j, j < 64 → el 8 m1 j = three (8 * 0 + j % 8) ∧ el 8 c1 j = three (32 + 8 * 0 + j % 8)) (h2 : ∀ j, j < 64 → el 8 m2 j = three (8 * 1 + j % 8) ∧ el 8 c2 j = three (32 + 8 * 1 + j % 8))
    (h3 : ∀ j, j < 64 → el 8 m3 j = three (8 * 2 + j % 8) ∧ el 8 c3 j = three (32 + 8 * 2 + j % 8)) (h4 : ∀ j, j < 64 → el 8 m4 j = three (8 * 3 + j % 8) ∧ el 8 c4 j = three (32 + 8 * 3 + j % 8))
    (hZ : ∀ j, j < 64 → el 8 Z j = compact 3 j) {j : Nat} (hj : j < 8 * 3) :
    el 8 (AMD64.perm 8 64 Z (AMD64.bin .ord 512 (AMD64.ternlog 254 (AMD64.multishift c1 (AMD64.bin .andq 512 C m1)) (AMD64.multishift c2 (AMD64.bin .andq 512 C m2)) (AMD64.multishift c3 (AMD64.bin .andq 512 C m3)))
      (AMD64.multishift c4 (AMD64.bin .andq 512 C m4)))) j = nbyte 3 c j := by
  refine compact_ok (by decide) (by decide) (fun i b hi hb => ?_) hZ hj
  refine bt_ext fun t ht => ?_
  obtain ⟨T, one⟩ := three_ok b hb t ht
  have v : ∀ {k M S}, k < 4 → (∀ j, j < 64 → el 8 M j = three (8 * k + j % 8) ∧ el 8 S j = three (32 + 8 * k + j % 8)) → (el 8 (AMD64.multishift S (AMD64.bin .andq 512 C M)) (8 * i + b)).getLsbD t =
      ((c (8 * i + (8 * b + t) / 3)).getLsbD ((8 * b + t) % 3) && (three (8 * k + ((three (32 + 8 * k + b)).toNat + t) / 8)).getLsbD (((three (32 + 8 * k + b)).toNat + t) % 8)) := fun {k M S} hk h => by
    obtain ⟨l, r⟩ := T k hk
    have e := (h (8 * i + b) (by omega)).2
    rw [show (8 * i + b) % 8 = b by omega] at e
    rw [shift_bit (by omega) (congrArg BitVec.toNat e) l ht, show (8 * i + b) / 8 * 8 = 8 * i by omega]
    generalize (three (32 + 8 * k + b)).toNat + t = p at *
    rw [andq_at (by omega), BitVec.getLsbD_and, hC _ (by omega), (h _ (by omega)).1, show (8 * i + p / 8) % 8 = p / 8 by omega]
    cases q : (three (8 * k + p / 8)).getLsbD (p % 8) with
    | false => simp
    | true => rw [(r q).1, (r q).2]
  rw [nbyte_at (by decide) ht, bt_get, bt_get, ord_bit (by omega) ht, or3_bit (by omega) ht, v (by decide) h1, v (by decide) h2, v (by decide) h3, v (by decide) h4]
  simp only [Nat.mul_zero, Nat.zero_add, Nat.mul_one, Nat.reduceMul, Nat.reduceAdd] at one ⊢
  rw [← Bool.and_or_distrib_left, ← Bool.and_or_distrib_left, ← Bool.and_or_distrib_left, one, Bool.and_true]
end Minlz.Huffman.AVX512.Pack
