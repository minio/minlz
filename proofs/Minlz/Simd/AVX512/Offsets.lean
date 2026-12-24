import Minlz.Simd.AVX512.Scan
import Minlz.Simd.Op
/-! The offsets of 16 operations, from their symbols and the raw bits. -/
namespace Minlz.AMD64
open Minlz.Simd (symBase symBits)

theorem el_ternlog {z x y : BitVec 512} {i : Nat} (hi : i < 16) : el 32 (ternlog 0xd8 z x y) i = (el 32 y i &&& el 32 x i) ||| (~~~ el 32 y i &&& el 32 z i) := by
  apply BitVec.eq_of_getLsbD_eq; intro j hj
  have b : ∀ k, k < 512 → (ternlog 0xd8 z x y).getLsbD k = if y.getLsbD k then x.getLsbD k else z.getLsbD k := by
    intro k hk
    rw [ternlog, els_bit 1 _ (by decide) 512 k (by decide)]
    simp only [Nat.one_mul, hk, decide_true, Bool.true_and, Nat.div_one, Nat.mod_one, BitVec.getLsbD_ofBool]
    cases x.getLsbD k <;> cases y.getLsbD k <;> cases z.getLsbD k <;> decide
  simp only [el, BitVec.getLsbD_or, BitVec.getLsbD_and, BitVec.getLsbD_not, BitVec.getLsbD_extractLsb', hj, decide_true, Bool.true_and, b (32 * i + j) (by omega)]
  cases y.getLsbD (32 * i + j) <;> simp

/-- The number of raw bits of offset symbol `s`, and the first offset that it stands for, as the instructions make them. -/
theorem sym_vals : ∀ s : Fin 176, let v := BitVec.ofNat 32 s.val; let nb := s.val / 8 % 32 - 1
    ((7 &&& v) ||| (~~~(7 : BitVec 32) &&& (if v.toNat < (8 : BitVec 32).toNat then v else 8))) <<< nb = BitVec.ofNat 32 (Simd.symBase s.val) ∧ nb = Simd.symBits s.val := by
  decide +kernel
/-- The raw bits of an offset, below what stands for its first offset. -/
theorem raw_add {w nb v : Nat} (h : nb ≤ 20) : ~~~(BitVec.allOnes 32 <<< nb) &&& BitVec.ofNat 32 w = BitVec.ofNat 32 (w % 2 ^ nb) := by
  apply BitVec.eq_of_getLsbD_eq; intro j hj
  simp only [BitVec.getLsbD_and, BitVec.getLsbD_not, BitVec.getLsbD_shiftLeft, BitVec.getLsbD_allOnes, BitVec.getLsbD_ofNat, Nat.testBit_mod_two_pow, hj, decide_true, Bool.true_and]
  by_cases c : j < nb
  · simp [c]
  · simp [c, show j - nb < 32 by omega]

/-- A bit of a 32-bit element is a bit of one of its bytes. -/
theorem el32_bit {v : BitVec 512} {i j : Nat} (hi : i < 16) (hj : j < 32) : (el 32 v i).getLsbD j = (el 8 v (4 * i + j / 8)).getLsbD (j % 8) := by
  simp only [el, BitVec.getLsbD_extractLsb', hj, show j % 8 < 8 by omega, decide_true, Bool.true_and]; congr 1; omega
theorem el8_32 {v : BitVec 512} {i b : Nat} (hb : b < 4) : el 8 v (4 * i + b) = (el 32 v i).extractLsb' (8 * b) 8 := by
  apply BitVec.eq_of_getLsbD_eq; intro k hk
  simp only [el, BitVec.getLsbD_extractLsb', hk, show 8 * b + k < 32 by omega, decide_true, Bool.true_and]; congr 1; omega
theorem el_srld {x : BitVec 512} {k i : Nat} (hi : i < 16) : el 32 (shi .srld x k) i = el 32 x i >>> k := el_shi (w := 32) (n := 16) rfl rfl (by decide) hi
theorem el_addd {x y : BitVec 512} {i : Nat} (hi : i < 16) : el 32 (bin .addd 512 x y) i = el 32 x i + el 32 y i := el_bin (w := 32) (n := 16) rfl rfl (by decide) hi
theorem el_subd {x y : BitVec 512} {i : Nat} (hi : i < 16) : el 32 (bin .subd 512 x y) i = el 32 x i - el 32 y i := el_bin (w := 32) (n := 16) rfl rfl (by decide) hi
theorem el_andd {x y : BitVec 512} {i : Nat} (hi : i < 16) : el 32 (bin .andd 512 x y) i = el 32 x i &&& el 32 y i := el_bin (w := 32) (n := 16) rfl rfl (by decide) hi
theorem el_andnd {x y : BitVec 512} {i : Nat} (hi : i < 16) : el 32 (bin .andnd 512 x y) i = ~~~ el 32 x i &&& el 32 y i := el_bin (w := 32) (n := 16) rfl rfl (by decide) hi
theorem el_minud {x y : BitVec 512} {i : Nat} (hi : i < 16) : el 32 (bin .minud 512 x y) i = if (el 32 x i).toNat < (el 32 y i).toNat then el 32 x i else el 32 y i := el_bin (w := 32) (n := 16) rfl rfl (by decide) hi
theorem el_maxud {x y : BitVec 512} {i : Nat} (hi : i < 16) : el 32 (bin .maxud 512 x y) i = if (el 32 y i).toNat < (el 32 x i).toNat then el 32 x i else el 32 y i := el_bin (w := 32) (n := 16) rfl rfl (by decide) hi
theorem el_sllvd {x y : BitVec 512} {i : Nat} (hi : i < 16) : el 32 (bin .sllvd 512 x y) i = el 32 x i <<< (el 32 y i).toNat := el_bin (w := 32) (n := 16) rfl rfl (by decide) hi
theorem el_srlvd {x y : BitVec 512} {i : Nat} (hi : i < 16) : el 32 (bin .srlvd 512 x y) i = el 32 x i >>> (el 32 y i).toNat := el_bin (w := 32) (n := 16) rfl rfl (by decide) hi
/-- For each number of a byte: 4 bytes that count on from it. -/
theorem count4 {x l c : BitVec 512} (hl : ∀ j, j < 64 → el 8 l j = BitVec.ofNat 8 (j % 16 / 4 * 4)) (hc : ∀ j, j < 64 → el 8 c j = BitVec.ofNat 8 (j % 4)) {i b : Nat} (hi : i < 16) (hb : b < 4)
    {n : Nat} (hn : (el 32 x i).toNat = n) (h : n + 4 ≤ 64) : (el 8 (bin .addb 512 (shufb x l) c) (4 * i + b)).toNat = n + b := by
  have e : el 8 (shufb x l) (4 * i + b) = el 8 x (4 * i + 0) := by
    rw [shufb, el_els (by decide) (by decide) (by omega), hl _ (by omega)]
    have q : (BitVec.ofNat 8 ((4 * i + b) % 16 / 4 * 4)).toNat = (4 * i + b) % 16 / 4 * 4 := by rw [BitVec.toNat_ofNat]; omega
    have q' : (BitVec.ofNat 8 ((4 * i + b) % 16 / 4 * 4)).getLsbD 7 = false := by rw [BitVec.getLsbD, q]; exact Nat.testBit_lt_two_pow (by omega)
    rw [q, q', ite_eq_right (by decide)]; congr 1; omega
  have a : el 8 (bin .addb 512 (shufb x l) c) (4 * i + b) = el 8 (shufb x l) (4 * i + b) + el 8 c (4 * i + b) := el_bin (w := 8) (n := 64) rfl rfl (by decide) (by omega)
  rw [a, e, el8_32 (by decide), hc _ (by omega), BitVec.toNat_add, BitVec.extractLsb'_toNat, hn, BitVec.toNat_ofNat]
  simp only [Nat.mul_zero, Nat.shiftRight_zero]; omega

theorem bits_cut {raw : Nat → BitVec 8} {n i k : Nat} (h : i + k ≤ 8 * n) : Simd.bits (fun a => if a < n then raw a else 0) i k = Simd.bits raw i k := by
  apply Nat.eq_of_testBit_eq; intro j
  rw [Simd.bits_testBit, Simd.bits_testBit]
  by_cases c : j < k
  · rw [ite_eq_left (by omega)]
  · simp [c]

/-- The instructions, from the bit positions `p`, the symbols `s`, their numbers of raw bits `b`, and 64 bytes of raw bits. -/
def offsets (p s b r r8 low cnt six ei on : BitVec 512) : BitVec 512 :=
  let x := bin .addb 512 (shufb (shi .srld (bin .subd 512 p r8) 3) low) cnt
  let y := bin .andnd 512 (bin .sllvd 512 on b) (bin .srlvd 512 (perm 8 64 x r) (bin .andd 512 p six))
  bin .addd 512 (bin .sllvd 512 (ternlog 0xd8 (bin .minud 512 s ei) s six) b) y

theorem offsets_ok {raw : Nat → BitVec 8} {p s b r r8 low cnt six ei on : BitVec 512} {B n i P S : Nat} (hi : i < 16)
    (hl : ∀ j, j < 64 → el 8 low j = BitVec.ofNat 8 (j % 16 / 4 * 4)) (hc : ∀ j, j < 64 → el 8 cnt j = BitVec.ofNat 8 (j % 4))
    (h7 : ∀ i, i < 16 → el 32 six i = 7) (h8 : ∀ i, i < 16 → el 32 ei i = 8) (h1 : ∀ i, i < 16 → el 32 on i = BitVec.allOnes 32)
    (hr8 : el 32 r8 i = BitVec.ofNat 32 (8 * B)) (hr : ∀ j, j < 64 → el 8 r j = if B + j < n then raw (B + j) else 0)
    (hp : el 32 p i = BitVec.ofNat 32 P) (hP : 8 * B ≤ P ∧ P < 8 * B + 480) (hs : el 32 s i = BitVec.ofNat 32 S) (hS : S < 176)
    (hb : el 32 b i = BitVec.ofNat 32 (S / 8 % 32 - 1)) (hn : P + symBits S ≤ 8 * n ∨ symBits S = 0) :
    el 32 (offsets p s b r r8 low cnt six ei on) i = BitVec.ofNat 32 (symBase S + Simd.bits raw P (symBits S)) := by
  have sv := sym_vals ⟨S, hS⟩
  dsimp only at sv
  obtain ⟨s1, s2⟩ := sv
  have s20 : symBits S ≤ 20 := (by decide +kernel : ∀ s : Fin 176, symBits s.val ≤ 20) ⟨S, hS⟩
  have nb : (BitVec.ofNat 32 (S / 8 % 32 - 1)).toNat = symBits S := by rw [BitVec.toNat_ofNat, ← s2]; omega
  have ix : (el 32 (shi .srld (bin .subd 512 p r8) 3) i).toNat = P / 8 - B := by
    rw [el_srld hi, el_subd hi, hp, hr8]
    rw [BitVec.toNat_ushiftRight, BitVec.toNat_sub, BitVec.toNat_ofNat, BitVec.toNat_ofNat, Nat.shiftRight_eq_div_pow]; omega
  -- The 4 bytes that have the raw bits.
  have rd : ∀ j, j < 32 → (el 32 (perm 8 64 (bin .addb 512 (shufb (shi .srld (bin .subd 512 p r8) 3) low) cnt) r) i).getLsbD j =
      ((fun a => if a < n then raw a else 0) (P / 8 + j / 8)).toNat.testBit (j % 8) := by
    intro j hj
    rw [el32_bit hi hj, perm, el_els (by decide) (by decide) (by omega), count4 hl hc hi (by omega) ix (by omega), Nat.mod_eq_of_lt (by omega), hr _ (by omega),
      show B + (P / 8 - B + j / 8) = P / 8 + j / 8 by omega]; rfl
  have a7 : (BitVec.ofNat 32 P &&& 7).toNat = P % 8 := by
    rw [BitVec.toNat_and, BitVec.toNat_ofNat, show (7 : BitVec 32).toNat = 2 ^ 3 - 1 from rfl, Nat.and_two_pow_sub_one_eq_mod]; omega
  have w : ~~~(BitVec.allOnes 32 <<< symBits S) &&& el 32 (perm 8 64 (bin .addb 512 (shufb (shi .srld (bin .subd 512 p r8) 3) low) cnt) r) i >>> (P % 8) =
      BitVec.ofNat 32 (Simd.bits raw P (symBits S)) := by
    have : Simd.bits raw P (symBits S) = Simd.bits (fun a => if a < n then raw a else 0) P (symBits S) := by
      rcases hn with h | h
      · exact (bits_cut h).symm
      · rw [h]; rfl
    rw [this]
    apply BitVec.eq_of_getLsbD_eq; intro j hj
    simp only [BitVec.getLsbD_and, BitVec.getLsbD_not, BitVec.getLsbD_shiftLeft, BitVec.getLsbD_ushiftRight, BitVec.getLsbD_allOnes, BitVec.getLsbD_ofNat, Simd.bits_testBit, hj, decide_true, Bool.true_and]
    by_cases c : j < symBits S
    · rw [rd _ (by omega), show P / 8 + (P % 8 + j) / 8 = (P + j) / 8 by omega, show (P % 8 + j) % 8 = (P + j) % 8 by omega]; simp [c]
    · simp [c, show j - symBits S < 32 by omega]
  rw [offsets]; dsimp only
  rw [el_addd hi, el_sllvd hi, el_ternlog hi, el_minud hi, el_andnd hi, el_sllvd hi, el_srlvd hi, el_andd hi, h7 i hi, h8 i hi, h1 i hi, hs, hb, hp, nb, a7, w, ← s2, s1, s2, BitVec.ofNat_add]
end Minlz.AMD64
