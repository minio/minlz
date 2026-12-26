import Minlz.Huffman.Bits
/-! Merges of the Huffman decoder: counts of ones, the table for 16 values, and children that are out of the way. -/
namespace Minlz.Huffman
open Minlz.Asm

/-! ### Counts -/
theorem pop_top : ∀ {n v : Nat}, pop (n + 1) v = pop n v + v / 2 ^ n % 2
  | 0, v => by simp [pop]
  | n + 1, v => by rw [pop, pop_top (n := n), pop, Nat.div_div_eq_div_mul, Nat.pow_succ', Nat.add_assoc]
theorem pop_le : ∀ {n v : Nat}, pop n v ≤ n
  | 0, _ => Nat.le_refl _
  | n + 1, v => by rw [pop_top]; have := pop_le (n := n) (v := v); omega
theorem ones_le {f : Nat → Byte} : ∀ {n : Nat}, ones f n ≤ n
  | 0 => Nat.le_refl _
  | n + 1 => by rw [ones]; have := ones_le (f := f) (n := n); have := bit_lt (f := f) (i := n); omega
theorem ones_mono {f : Nat → Byte} {a : Nat} : ∀ {b : Nat}, ones f a ≤ ones f (a + b) ∧ ones f (a + b) ≤ ones f a + b
  | 0 => ⟨Nat.le_refl _, Nat.le_refl _⟩
  | b + 1 => by rw [← Nat.add_assoc, ones]; have := ones_mono (f := f) (a := a) (b := b); have := bit_lt (f := f) (i := a + b); omega
/-- `w` has the bits of the map from `c` on, for `n` bits. -/
def Bits (f : Nat → Byte) (c n w : Nat) : Prop := ∀ j, j < n → w / 2 ^ j % 2 = bit f (c + j)
theorem Bits.ones {f : Nat → Byte} {c n w : Nat} (h : Bits f c n w) : ∀ {j}, j ≤ n → Huffman.ones f (c + j) = Huffman.ones f c + pop j w
  | 0, _ => rfl
  | j + 1, hj => by rw [← Nat.add_assoc, Huffman.ones, h.ones (by omega), pop_top, h j (by omega), Nat.add_assoc]
theorem pop_congr {v w : Nat} : ∀ {n : Nat}, (∀ j, j < n → v / 2 ^ j % 2 = w / 2 ^ j % 2) → pop n v = pop n w
  | 0, _ => rfl
  | n + 1, h => by rw [pop_top, pop_top, pop_congr fun j hj => h j (by omega), h n (by omega)]
theorem pop_split {v a : Nat} : ∀ {b : Nat}, pop (a + b) v = pop a v + pop b (v / 2 ^ a)
  | 0 => rfl
  | b + 1 => by rw [← Nat.add_assoc, pop_top, pop_split, pop_top, Nat.div_div_eq_div_mul, ← Nat.pow_add, Nat.add_assoc]
theorem pop_mod {v a n : Nat} (h : n ≤ a) : pop n (v % 2 ^ a) = pop n v := pop_congr fun j hj => by
  have t : ∀ x i, x / 2 ^ i % 2 = (x.testBit i).toNat := fun x i => (Nat.toNat_testBit x i).symm
  rw [t, t, Nat.testBit_mod_two_pow]; simp [show j < a by omega]

/-! ### 16 values -/
/-- The two rows of the table for the low and the high 8 bits, as Go fills it: their difference is, for a value of the right child, which of its next
ones it is, and for one of the left child, 240 less that. -/
def row0 (b j : Nat) : Byte := BitVec.ofNat 8 (if j < 8 then (if b / 2 ^ j % 2 = 1 then pop j b else 240 + pop j b - j) else pop 8 b)
def row1 (b j : Nat) : Byte := BitVec.ofNat 8 (if j < 8 then 0 else if b / 2 ^ (j - 8) % 2 = 1 then 256 - pop (j - 8) b else 272 + j - pop (j - 8) b)
def pick (w j : Nat) : Nat := if w / 2 ^ j % 2 = 1 then pop j w else 240 + pop j w - j
theorem pick_lt {w j : Nat} (h : j < 16) : pick w j < 256 := by have := pop_le (n := j) (v := w); unfold pick; split <;> omega
theorem rows {w j : Nat} (h : j < 16) : (row0 (w % 256) j - row1 (w / 256 % 256) j).toNat = pick w j := by
  have p8 := pop_le (n := 8) (v := w); have pj := pop_le (n := j) (v := w)
  have t : ∀ x i, x / 2 ^ i % 2 = (x.testBit i).toNat := fun x i => (Nat.toNat_testBit x i).symm
  rw [BitVec.toNat_sub, row0, row1, BitVec.toNat_ofNat, BitVec.toNat_ofNat]; unfold pick
  by_cases c : j < 8
  · have b0 : w % 256 / 2 ^ j % 2 = w / 2 ^ j % 2 := by rw [t, t, show 256 = 2 ^ 8 from rfl, Nat.testBit_mod_two_pow]; simp [c]
    rw [ite_eq_left c, ite_eq_left c, b0, show 256 = 2 ^ 8 from rfl, pop_mod (by omega)]
    split <;> omega
  · obtain ⟨i, rfl⟩ : ∃ i, j = 8 + i := ⟨j - 8, by omega⟩
    have b1 : w / 256 % 256 / 2 ^ i % 2 = w / 2 ^ (8 + i) % 2 := by
      rw [t, t, show 256 = 2 ^ 8 from rfl, Nat.testBit_mod_two_pow, Nat.testBit_div_two_pow, Nat.add_comm]; simp [show i < 8 by omega]
    have e : pop (8 + i) w = pop 8 w + pop i (w / 2 ^ 8) := pop_split
    have pi := pop_le (n := i) (v := w / 2 ^ 8)
    rw [ite_eq_right c, ite_eq_right c, Nat.add_sub_cancel_left, b1, show 256 = 2 ^ 8 from rfl, pop_mod (by omega), pop_mod (by omega)]
    split <;> omega

/-! ### The code's counts -/
theorem pop_zero : ∀ {n : Nat}, pop n 0 = 0
  | 0 => rfl
  | n + 1 => by rw [pop, Nat.zero_div, pop_zero (n := n)]
/-- The bits of `n` bytes of the map, as a number. -/
theorem bits_le {f m : Nat → Byte} {c a n : Nat} (h : c % 8 = 0) (e : ∀ i, i < n → m (a + i) = f (c / 8 + i)) : Bits f c (8 * n) (le m a n) := fun j hj => by
  have b := byteOf_bit (a := le m a n) (i := j / 8) (t := j % 8) (by omega)
  rw [byte_le _ _ (by omega), e _ (by omega), show 8 * (j / 8) + j % 8 = j by omega] at b
  rw [← b, bit_at h]
theorem Bits.part {f : Nat → Byte} {c n w : Nat} (h : Bits f c n w) (i : Nat) {l : Nat} (hl : i + l ≤ n) : Bits f (c + i) l (w / 2 ^ i) := fun j hj => by
  rw [Nat.div_div_eq_div_mul, ← Nat.pow_add, h _ (by omega), Nat.add_assoc]
theorem pop_byte {m : Nat → Byte} {a n i : Nat} (h : i < n) : pop (8 * i + 8) (le m a n) = pop (8 * i) (le m a n) + pop 8 (m (a + i)).toNat := by
  rw [pop_split, ← byte_le m a h, byteOf, BitVec.toNat_ofNat, pop_mod (Nat.le_refl 8), show 256 ^ i = 2 ^ (8 * i) by rw [Nat.pow_mul]]
/-- The product of 8 bytes and `0x0101010101010101`: sums of the first bytes, and what is above 64 bits. -/
theorem mul_ones {b0 b1 b2 b3 b4 b5 b6 b7 : Nat} :
    (b0 + 256 * (b1 + 256 * (b2 + 256 * (b3 + 256 * (b4 + 256 * (b5 + 256 * (b6 + 256 * b7))))))) * 72340172838076673 =
      b0 + 256 * (b0 + b1 + 256 * (b0 + b1 + b2 + 256 * (b0 + b1 + b2 + b3 + 256 * (b0 + b1 + b2 + b3 + b4 + 256 * (b0 + b1 + b2 + b3 + b4 + b5 + 256 * (b0 + b1 + b2 + b3 + b4 + b5 + b6 + 256 * (b0 + b1 + b2 + b3 + b4 + b5 + b6 + b7))))))) +
      18446744073709551616 * (b1 + b2 + b3 + b4 + b5 + b6 + b7 + 256 * (b2 + b3 + b4 + b5 + b6 + b7 + 256 * (b3 + b4 + b5 + b6 + b7 + 256 * (b4 + b5 + b6 + b7 + 256 * (b5 + b6 + b7 + 256 * (b6 + b7 + 256 * b7)))))) := by
  omega
theorem mul_ones_bytes {s0 s1 s2 s3 s4 s5 s6 s7 : Nat} (l0 : s0 ≤ 64) (l1 : s1 ≤ 64) (l2 : s2 ≤ 64) (l3 : s3 ≤ 64) (l4 : s4 ≤ 64) (l5 : s5 ≤ 64) (l6 : s6 ≤ 64) (l7 : s7 ≤ 64) {p : Nat}
   (h : p = s0 + 256 * (s1 + 256 * (s2 + 256 * (s3 + 256 * (s4 + 256 * (s5 + 256 * (s6 + 256 * (s7)))))))) :
   p < 18446744073709551616 ∧ p % 256 = s0 ∧ p / 256 % 256 = s1 ∧ p / 65536 % 256 = s2 ∧ p / 16777216 % 256 = s3 ∧ p / 4294967296 % 256 = s4 ∧ p / 1099511627776 % 256 = s5 ∧ p / 281474976710656 % 256 = s6 ∧ p / 72057594037927936 = s7 := by
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩ <;> omega
theorem byte_sums {b0 b1 b2 b3 b4 b5 b6 b7 : Nat} (l0 : b0 ≤ 8) (l1 : b1 ≤ 8) (l2 : b2 ≤ 8) (l3 : b3 ≤ 8) (l4 : b4 ≤ 8) (l5 : b5 ≤ 8) (l6 : b6 ≤ 8) (l7 : b7 ≤ 8) {x p : Nat}
    (q : x = b0 + 256 * (b1 + 256 * (b2 + 256 * (b3 + 256 * (b4 + 256 * (b5 + 256 * (b6 + 256 * b7))))))) (hp : p = x * 72340172838076673 % 18446744073709551616) :
    p % 256 = b0 ∧ p / 256 % 256 = b0 + b1 ∧ p / 65536 % 256 = b0 + b1 + b2 ∧ p / 16777216 % 256 = b0 + b1 + b2 + b3 ∧ p / 4294967296 % 256 = b0 + b1 + b2 + b3 + b4 ∧ p / 1099511627776 % 256 = b0 + b1 + b2 + b3 + b4 + b5 ∧ p / 281474976710656 % 256 = b0 + b1 + b2 + b3 + b4 + b5 + b6 ∧ p / 72057594037927936 = b0 + b1 + b2 + b3 + b4 + b5 + b6 + b7 := by
  have r := mul_ones_bytes (s0 := b0) (s1 := b0 + b1) (s2 := b0 + b1 + b2) (s3 := b0 + b1 + b2 + b3) (s4 := b0 + b1 + b2 + b3 + b4) (s5 := b0 + b1 + b2 + b3 + b4 + b5)
    (s6 := b0 + b1 + b2 + b3 + b4 + b5 + b6) (s7 := b0 + b1 + b2 + b3 + b4 + b5 + b6 + b7) (by omega) (by omega) (by omega) (by omega) (by omega) (by omega) (by omega) (by omega) rfl
  rw [q, mul_ones, Nat.add_mul_mod_self_left, Nat.mod_eq_of_lt r.1] at hp
  rw [← hp] at r; exact r.2
/-- The counts of 8 bytes, multiplied so that each byte has the sum of those up to it. -/
theorem counts64 {m X : Nat → Byte} {a : Nat} (h : ∀ j, j < 8 → X j = BitVec.ofNat 8 (pop 8 (m (a + j)).toNat)) :
    let T := le X 0 8 * 72340172838076673 % 18446744073709551616
    T % 256 = pop 8 (le m a 8) ∧ T / 256 % 256 = pop 16 (le m a 8) ∧ T / 65536 % 256 = pop 24 (le m a 8) ∧ T / 16777216 % 256 = pop 32 (le m a 8) ∧ T / 4294967296 % 256 = pop 40 (le m a 8) ∧ T / 1099511627776 % 256 = pop 48 (le m a 8) ∧ T / 281474976710656 % 256 = pop 56 (le m a 8) ∧ T / 72057594037927936 = pop 64 (le m a 8) := by
  have l : ∀ j, pop 8 (m (a + j)).toNat ≤ 8 := fun _ => pop_le
  have e : ∀ j, j < 8 → (X j).toNat = pop 8 (m (a + j)).toNat := fun j hj => by rw [h j hj, BitVec.toNat_ofNat]; have := l j; omega
  have s := fun i (h : i < 8) => pop_byte (m := m) (a := a) h
  have s0 := s 0 (by decide); have s1 := s 1 (by decide); have s2 := s 2 (by decide); have s3 := s 3 (by decide)
  have s4 := s 4 (by decide); have s5 := s 5 (by decide); have s6 := s 6 (by decide); have s7 := s 7 (by decide)
  have z : pop 0 (le m a 8) = 0 := rfl
  simp only [Nat.reduceMul, Nat.reduceAdd, Nat.zero_add] at s0 s1 s2 s3 s4 s5 s6 s7
  have q : le X 0 8 = (X 0).toNat + 256 * ((X 1).toNat + 256 * ((X 2).toNat + 256 * ((X 3).toNat + 256 * ((X 4).toNat + 256 * ((X 5).toNat + 256 * ((X 6).toNat + 256 * (X 7).toNat)))))) := by
    simp only [le, Nat.reduceAdd, Nat.mul_zero, Nat.add_zero]
  rw [e 0 (by decide), e 1 (by decide), e 2 (by decide), e 3 (by decide), e 4 (by decide), e 5 (by decide), e 6 (by decide), e 7 (by decide)] at q
  have l0 := l 0; have l1 := l 1; have l2 := l 2; have l3 := l 3; have l4 := l 4; have l5 := l 5; have l6 := l 6; have l7 := l 7
  generalize le X 0 8 = x at *
  generalize pop 8 (m (a + 0)).toNat = b0 at *; generalize pop 8 (m (a + 1)).toNat = b1 at *; generalize pop 8 (m (a + 2)).toNat = b2 at *; generalize pop 8 (m (a + 3)).toNat = b3 at *
  generalize pop 8 (m (a + 4)).toNat = b4 at *; generalize pop 8 (m (a + 5)).toNat = b5 at *; generalize pop 8 (m (a + 6)).toNat = b6 at *; generalize pop 8 (m (a + 7)).toNat = b7 at *
  have r := byte_sums l0 l1 l2 l3 l4 l5 l6 l7 q rfl
  intro T
  refine ⟨r.1.trans ?_, r.2.1.trans ?_, r.2.2.1.trans ?_, r.2.2.2.1.trans ?_, r.2.2.2.2.1.trans ?_, r.2.2.2.2.2.1.trans ?_, r.2.2.2.2.2.2.1.trans ?_, r.2.2.2.2.2.2.2.trans ?_⟩
  · rw [s0, z, Nat.zero_add]
  · rw [s1, s0, z, Nat.zero_add]
  · rw [s2, s1, s0, z, Nat.zero_add]
  · rw [s3, s2, s1, s0, z, Nat.zero_add]
  · rw [s4, s3, s2, s1, s0, z, Nat.zero_add]
  · rw [s5, s4, s3, s2, s1, s0, z, Nat.zero_add]
  · rw [s6, s5, s4, s3, s2, s1, s0, z, Nat.zero_add]
  · rw [s7, s6, s5, s4, s3, s2, s1, s0, z, Nat.zero_add]
theorem count64 {m X : Nat → Byte} {a : Nat} (h : ∀ j, j < 8 → X j = BitVec.ofNat 8 (pop 8 (m (a + j)).toNat)) :
    let T := le X 0 8 * 72340172838076673 % 18446744073709551616
    T / 256 % 256 = pop 16 (le m a 8) ∧ T / 16777216 % 256 = pop 32 (le m a 8) ∧ T / 1099511627776 % 256 = pop 48 (le m a 8) ∧ T / 72057594037927936 = pop 64 (le m a 8) :=
  have r := counts64 h; ⟨r.2.1, r.2.2.2.1, r.2.2.2.2.2.1, r.2.2.2.2.2.2.2⟩
/-- The count of 16 bits. -/
theorem count16 {w : Nat} {X : Nat → Byte} (hw : w < 65536) (h : ∀ j, j < 8 → X j = BitVec.ofNat 8 (pop 8 (if j < 4 then byteOf w j else 0).toNat)) :
    sum (fun i => (X i).toNat) 8 = pop 16 w := by
  have l : ∀ v, pop 8 v % 256 = pop 8 v := fun v => by have := pop_le (n := 8) (v := v); omega
  have b : ∀ j, (byteOf w j).toNat = w / 256 ^ j % 256 := fun j => by rw [byteOf, BitVec.toNat_ofNat]
  have e := @pop_split w 8 8
  have m0 := @pop_mod w 8 8 (Nat.le_refl 8)
  simp only [Nat.reduceAdd, Nat.reducePow] at e m0
  simp only [sum, h 0 (by decide), h 1 (by decide), h 2 (by decide), h 3 (by decide), h 4 (by decide), h 5 (by decide), h 6 (by decide), h 7 (by decide), BitVec.toNat_ofNat, Nat.reducePow, l, b,
    Nat.reduceLT, ite_true, ite_false, Nat.div_one, m0, e, show w / 256 % 256 = w / 256 by omega, show w / 65536 % 256 = 0 by omega, show w / 16777216 % 256 = 0 by omega, pop_zero,
    show (0 : Byte).toNat = 0 from rfl]
  omega
theorem pop_rest {w z : Nat} (h : w < 2 ^ z) (hz : z ≤ 16) : pop 16 w = pop z w := by
  obtain ⟨b, e⟩ : ∃ b, 16 = z + b := ⟨16 - z, by omega⟩
  rw [e, pop_split, Nat.div_eq_of_lt h, pop_zero]; rfl
end Minlz.Huffman
