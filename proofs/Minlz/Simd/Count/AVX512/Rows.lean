import Minlz.Zmm
import Minlz.Simd.Count.Sums
/-! What the AVX-512 functions that count do with 64 bytes, and how they add up the lanes of a sum. The last load is masked, so that the bytes
after the end are 0. -/
namespace Minlz.Simd.Count.AVX512
open Minlz.Asm Minlz.Simd
open _root_.Minlz.AMD64 (el els el_els el_els_far els_bit el_vec bin shi sadbw)
set_option linter.unusedSimpArgs false

/-! ### Elements -/
theorem quad_at {x : BitVec 512} {i j : Nat} (hj : j < 8) : el 8 x (8 * i + j) = (el 64 x i).extractLsb' (8 * j) 8 := by
  rw [AMD64.el_el (by omega), el]; congr 1; omega
/-- An instruction that works on bits does so on bytes. -/
theorem andd_at {x y : BitVec 512} {j : Nat} (h : j < 64) : el 8 (bin .andd 512 x y) j = el 8 x j &&& el 8 y j := by
  have e : el 32 (bin .andd 512 x y) (j / 4) = el 32 x (j / 4) &&& el 32 y (j / 4) := by
    rw [bin, low_512]; exact el_els (w := 32) (n := 16) (f := fun i => el 32 x i &&& el 32 y i) (by decide) (by decide) (by omega)
  have a : ∀ z : BitVec 512, el 8 z j = (el 32 z (j / 4)).extractLsb' (8 * (j % 4)) 8 := fun z => by rw [AMD64.el_el (by omega), el]; congr 1; omega
  rw [a, a x, a y, e]; exact BitVec.extractLsb'_and ..
theorem xord_self {x : BitVec 512} : bin .xord 512 x x = 0 := by
  rw [bin, low_512]; refine AMD64.ext_el (w := 32) (n := 16) (by decide) (by decide) fun i hi => ?_
  have e : el 32 (els 32 (fun i => el 32 x i ^^^ el 32 x i) 16) i = el 32 x i ^^^ el 32 x i := el_els (by decide) (by decide) hi
  exact e.trans (BitVec.xor_self.trans (by simp [el]))
theorem zero_el {w j : Nat} : el w (0 : BitVec 512) j = 0 := by simp [el]
/-- The byte that is in all places. -/
theorem all_at4 {n b : Nat} {j : Nat} (hj : j < 64) (h : ∀ i, i < 4 → n / 256 ^ i % 256 = b) : (el 8 (AMD64.all (8 * 4) (BitVec.ofNat (8 * 4) n)) j).toNat = b := by
  have e : el 32 (AMD64.all 32 (BitVec.ofNat 32 n)) (j / 4) = BitVec.ofNat 32 n := el_els (w := 32) (n := 16) (by decide) (by decide) (by omega)
  have a : el 8 (AMD64.all 32 (BitVec.ofNat 32 n)) j = (el 32 (AMD64.all 32 (BitVec.ofNat 32 n)) (j / 4)).extractLsb' (8 * (j % 4)) 8 := by rw [AMD64.el_el (by omega), el]; congr 1; omega
  change (el 8 (AMD64.all 32 (BitVec.ofNat 32 n)) j).toNat = b
  rw [a, e, BitVec.extractLsb'_toNat, BitVec.toNat_ofNat, Nat.shiftRight_eq_div_pow]
  have q := h (j % 4) (by omega)
  have : j % 4 = 0 ∨ j % 4 = 1 ∨ j % 4 = 2 ∨ j % 4 = 3 := by omega
  rcases this with r | r | r | r <;> rw [r] at q ⊢ <;> simp only [Nat.reducePow, Nat.reduceMul, Nat.pow_zero, Nat.mul_zero, Nat.div_one] at q ⊢ <;> omega
/-- `VPSRLW` and a mask, byte by byte: the bits that come from the byte above are cleared. -/
theorem srlw_low {x : BitVec 512} {k j : Nat} (hk : k ≤ 8) (h : j < 64) : (el 8 (shi .srlw x k) j).toNat % 2 ^ (8 - k) = (el 8 x j).toNat / 2 ^ k := by
  have e : el 16 (shi .srlw x k) (j / 2) = el 16 x (j / 2) >>> k := el_els (w := 16) (n := 32) (f := fun i => el 16 x i >>> k) (by decide) (by decide) (by omega)
  have a : ∀ z : BitVec 512, el 8 z j = (el 16 z (j / 2)).extractLsb' (8 * (j % 2)) 8 := fun z => by rw [AMD64.el_el (by omega), el]; congr 1; omega
  rw [a, a x, e]
  generalize el 16 x (j / 2) = v
  have hv := v.isLt
  simp only [BitVec.extractLsb'_toNat, BitVec.toNat_ushiftRight, Nat.shiftRight_eq_div_pow]
  have : k = 0 ∨ k = 1 ∨ k = 2 ∨ k = 3 ∨ k = 4 ∨ k = 5 ∨ k = 6 ∨ k = 7 ∨ k = 8 := by omega
  have : j % 2 = 0 ∨ j % 2 = 1 := by omega
  rcases this with r | r <;> rw [r] <;> rcases ‹k = 0 ∨ _› with r | r | r | r | r | r | r | r | r <;> subst r <;> simp only [Nat.reducePow, Nat.reduceMul, Nat.reduceSub] <;> omega

/-! ### Sums -/
/-- The sum of the 8 lanes. -/
def quads (x : BitVec 512) : Nat := sum (fun i => (el 64 x i).toNat) 8
theorem quads_zero : quads 0 = 0 := sum_zero fun i _ => by rw [zero_el]; rfl
theorem sad_quads {x z : BitVec 512} (hz : z = 0) : ∀ i, i < 8 → (el 64 (sadbw x z) i).toNat = sum (fun j => (el 8 x (8 * i + j)).toNat) 8 := fun i hi => by
  subst hz
  have b := fun j => (el 8 x (8 * i + j)).isLt
  rw [sadbw, el_els (by decide) (by decide) hi]
  simp only [zero_el, show List.range 8 = [0, 1, 2, 3, 4, 5, 6, 7] from rfl, List.map_cons, List.map_nil, List.sum_cons, List.sum_nil, sum, BitVec.toNat_ofNat, show (0 : BitVec 8).toNat = 0 from rfl, Nat.sub_zero, Nat.zero_sub, Nat.add_zero, Nat.zero_add]
  have b0 := b 0; have b1 := b 1; have b2 := b 2; have b3 := b 3; have b4 := b 4; have b5 := b 5; have b6 := b 6; have b7 := b 7
  simp only [Nat.add_zero] at b0 ⊢
  omega
/-- The next 64 bytes in a sum: `x` is what the code adds, and `g` what it is to count. -/
theorem more {y x z : BitVec 512} {g : Nat → Nat} {f : Nat → Byte} {i : Nat} (h : quads y = total g f (64 * i)) (hz : z = 0)
    (e : ∀ j, j < 64 → (el 8 x j).toNat = g (f (64 * i + j)).toNat) (hg : ∀ b : Byte, g b.toNat ≤ 255) (hi : 64 * i ≤ 281474976710720) :
    quads (bin .addq 512 y (sadbw x z)) = total g f (64 * (i + 1)) := by
  have r := room g f hg (64 * i)
  have s := sad_quads (x := x) hz
  have a : ∀ q, q < 8 → (el 64 (bin .addq 512 y (sadbw x z)) q).toNat = (el 64 y q).toNat + sum (fun j => g (f (64 * i + (8 * q + j))).toNat) 8 := fun q hq => by
    have le := le_sum (h := fun i => (el 64 y i).toNat) hq
    have se := s q hq
    rw [sum_congr fun j hj => e (8 * q + j) (by omega)] at se
    have sb := sum_le (h := fun j => g (f (64 * i + (8 * q + j))).toNat) (b := 255) (n := 8) fun j _ => hg _
    have ad : el 64 (bin .addq 512 y (sadbw x z)) q = el 64 y q + el 64 (sadbw x z) q := by
      rw [bin, low_512]; exact el_els (w := 64) (n := 8) (f := fun i => el 64 y i + el 64 (sadbw x z) i) (by decide) (by decide) hq
    rw [ad, BitVec.toNat_add, se]
    rw [← quads, h] at le
    exact Nat.mod_eq_of_lt (by omega)
  rw [quads, sum_congr a, sum_plus, ← quads, h, Nat.mul_succ, total_more, show (64 : Nat) = 8 * 8 from rfl, sum_rows]

/-- What the code does with a sum at the end: it adds the lanes up in halves. -/
theorem fold_ok {x : BitVec 512} {S : Nat} (h : quads x = S) (hS : S < W64) {a b c d e f : BitVec 512} (ha : a = (el 256 x 1).setWidth 512) (hb : b = bin .addq 256 x a) (hc : c = (el 128 b 1).setWidth 512)
    (hd : d = bin .addq 128 b c) (he : e = AMD64.shufd 78 d) (hf : f = bin .addq 128 d e) : f.toNat % 256 ^ 8 = S := by
  have low_at : ∀ {l q : Nat} {v : BitVec 512}, 64 * q + 64 ≤ l → l ≤ 512 → el 64 (AMD64.low l v) q = el 64 v q := fun {l q v} h1 h2 => by
    apply BitVec.eq_of_getLsbD_eq; intro i hi
    simp only [el, AMD64.low, BitVec.getLsbD_extractLsb', BitVec.getLsbD_setWidth, hi, show 64 * q + i < 512 by omega, show 64 * q + i < l by omega, decide_true, Bool.true_and]
  have ext_at : ∀ {w q p : Nat} {v : BitVec 512}, 64 * q + 64 ≤ w → w ≤ 512 → w + 64 * q = 64 * p → el 64 ((el w v 1).setWidth 512) q = el 64 v p := fun {w q p v} h1 h2 h3 => by
    apply BitVec.eq_of_getLsbD_eq; intro i hi
    simp only [el, BitVec.getLsbD_extractLsb', BitVec.getLsbD_setWidth, hi, show 64 * q + i < 512 by omega, show 64 * q + i < w by omega, decide_true, Bool.true_and]
    congr 1; omega
  have add_at : ∀ {l q : Nat} {u v : BitVec 512}, 64 * q + 64 ≤ l → l ≤ 512 → q < 8 → el 64 (bin .addq l u v) q = el 64 u q + el 64 v q := fun {l q u v} h1 h2 h3 => by
    rw [bin, low_at h1 h2]; exact el_els (w := 64) (n := 8) (f := fun i => el 64 u i + el 64 v i) (by decide) (by decide) h3
  have b0 : el 64 b 0 = el 64 x 0 + el 64 x 4 := by rw [hb, add_at (by decide) (by decide) (by decide), ha, ext_at (p := 4) (by decide) (by decide) (by decide)]
  have b1 : el 64 b 1 = el 64 x 1 + el 64 x 5 := by rw [hb, add_at (by decide) (by decide) (by decide), ha, ext_at (p := 5) (by decide) (by decide) (by decide)]
  have b2 : el 64 b 2 = el 64 x 2 + el 64 x 6 := by rw [hb, add_at (by decide) (by decide) (by decide), ha, ext_at (p := 6) (by decide) (by decide) (by decide)]
  have b3 : el 64 b 3 = el 64 x 3 + el 64 x 7 := by rw [hb, add_at (by decide) (by decide) (by decide), ha, ext_at (p := 7) (by decide) (by decide) (by decide)]
  have d0 : el 64 d 0 = el 64 b 0 + el 64 b 2 := by rw [hd, add_at (by decide) (by decide) (by decide), hc, ext_at (p := 2) (by decide) (by decide) (by decide)]
  have d1 : el 64 d 1 = el 64 b 1 + el 64 b 3 := by rw [hd, add_at (by decide) (by decide) (by decide), hc, ext_at (p := 3) (by decide) (by decide) (by decide)]
  have e0 : el 64 e 0 = el 64 d 1 := by
    have s : ∀ i, i < 4 → el 32 e i = el 32 d (78 / 4 ^ i % 4) := fun i hi => by rw [he, AMD64.shufd]; exact el_els (w := 32) (n := 4) (by decide) (by decide) hi
    have s0 := s 0 (by decide); have s1 := s 1 (by decide)
    apply BitVec.eq_of_getLsbD_eq; intro i hi
    have p : ∀ (v : BitVec 512) (q : Nat), (el 64 v q).getLsbD i = (el 32 v (2 * q + i / 32)).getLsbD (i % 32) := fun v q => by
      simp only [el, BitVec.getLsbD_extractLsb', hi, Nat.mod_lt _ (show 32 > 0 by decide), decide_true, Bool.true_and]; congr 1; omega
    rw [p, p]
    rcases (show i / 32 = 0 ∨ i / 32 = 1 by omega) with r | r <;> rw [r]
    · rw [s0]
    · rw [s1]
  have f0 : el 64 f 0 = el 64 d 0 + el 64 d 1 := by rw [hf, add_at (by decide) (by decide) (by decide), e0]
  have ff : f.toNat % 256 ^ 8 = (el 64 f 0).toNat := by rw [el, BitVec.extractLsb'_toNat, Nat.mul_zero, Nat.shiftRight_zero]
  rw [ff, f0, d0, d1, b0, b1, b2, b3]
  simp only [quads, sum, Nat.zero_add] at h
  simp only [BitVec.toNat_add]
  omega

/-! ### Bytes that are not valid -/
/-- The mask of the lanes in which a row had a bad byte: it is 0 if all bytes so far were as they should be. -/
def Clean (P : Nat → Prop) (b : BitVec 64) (i : Nat) : Prop := b = 0 ↔ ∀ k, k < 64 * i → P k
theorem Clean.zero {P : Nat → Prop} : Clean P 0 0 := ⟨fun _ k hk => absurd hk (by omega), fun _ => rfl⟩
theorem or_zero {a b : BitVec 64} : a ||| b = 0 ↔ a = 0 ∧ b = 0 := BitVec.or_eq_zero_iff
theorem Clean.step {P : Nat → Prop} {b m : BitVec 64} {i : Nat} (h : Clean P b i) (e : ∀ j, j < 64 → (m.getLsbD j = false ↔ P (64 * i + j))) : Clean P (b ||| m) (i + 1) := by
  refine or_zero.trans ⟨fun ⟨h1, h2⟩ k hk => ?_, fun a => ⟨h.2 fun k hk => a k (by omega), BitVec.eq_of_getLsbD_eq fun j hj => ?_⟩⟩
  · by_cases c : k < 64 * i
    · exact h.1 h1 k c
    · have := (e (k - 64 * i) (by omega)).1 (by rw [h2]; exact BitVec.getLsbD_zero)
      rwa [show 64 * i + (k - 64 * i) = k by omega] at this
  · rw [(e j hj).2 (a _ (by omega))]; exact BitVec.getLsbD_zero.symm

/-! ### The stream with zeros after it -/
def ext (f : Nat → Byte) (n k : Nat) : Byte := if k < n then f k else 0
theorem ext_total {g : Nat → Nat} (g0 : g 0 = 0) {f : Nat → Byte} {n N : Nat} (h : n ≤ N) : total g (ext f n) N = total g f n := by
  obtain ⟨d, rfl⟩ := Nat.exists_eq_add_of_le h
  rw [total_more, sum_zero (h := fun j => g (ext f n (n + j)).toNat) fun j _ => by rw [ext, ite_eq_right (by omega)]; exact g0, Nat.add_zero, total_eq, total_eq]
  exact sum_congr fun i hi => by rw [ext, ite_eq_left hi]
/-- How many bytes a mask picks. -/
theorem ones_sum {k : BitVec 64} {p : Nat → Bool} {g : Nat → Nat} (h : ∀ j, j < 64 → k.getLsbD j = p j) (e : ∀ j, j < 64 → g j = if p j then 1 else 0) : AMD64.ones k 64 = sum g 64 := by
  have : ∀ n, n ≤ 64 → AMD64.ones k n = sum g n := fun n => by
    induction n with
    | zero => intro _; rfl
    | succ n ih =>
      intro hn
      rw [sum, ← ih (by omega), AMD64.ones, List.range_succ, List.countP_append, ← AMD64.ones, e n (by omega), ← h n (by omega)]; simp [List.countP_cons]
  exact this 64 (Nat.le_refl _)
end Minlz.Simd.Count.AVX512
