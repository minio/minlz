import Minlz.Huffman.Unpack
import Minlz.Huffman.Part
/-! The encoder of Huffman blocks: codes of a few bits, packed. Every byte of the output is said by where its bits come from. -/
namespace Minlz.Huffman
open Minlz.Asm

/-- The byte with given bits. -/
def byteBy (g : Nat → Nat) : Byte := BitVec.ofNat 8 (sum (fun t => if g t = 1 then 2 ^ t else 0) 8)
theorem bt_by {g : Nat → Nat} {t : Nat} (h : t < 8) (l : g t < 2) : bt (byteBy g) t = g t := by
  rw [bt, byteBy, BitVec.toNat_ofNat, Nat.mod_eq_of_lt (sum_bit fun t => g t = 1).1, (sum_bit fun t => g t = 1).2 _ h]; split <;> omega

/-! ### Vertical codes -/
/-- Where bit `t` of byte `i` comes from, in blocks of `w` lanes: the code, and its bit. -/
def vcode (w d i t : Nat) : Nat := i / (w * d) * (8 * w) + (8 * (i % (w * d) / w) + t) / d * w + i % w
def vbyte (w d : Nat) (c : Nat → Byte) (i : Nat) : Byte := byteBy fun t => bt (c (vcode w d i t)) ((8 * (i % (w * d) / w) + t) % d)
theorem vert_packed {w d n base : Nat} {m c r : Nat → Byte} (hw : w = 16 ∨ w = 64) (h2 : 2 ≤ d) (h7 : d ≤ 7) (hn : n % (8 * w) = 0) (h : ∀ i, i < n * d / 8 → m i = vbyte w d c i)
    (hc : ∀ j, j < n → (c j).toNat = (r j).toNat - base ∧ (c j).toNat < 2 ^ d) : Packed m (vert w d) d base n r := fun j hj => by
  rw [← (hc j hj).1]
  refine (code_of (X := (c j).toNat) (a := 0) fun k hk => ?_).trans (by rw [Nat.pow_zero, Nat.div_one, Nat.mod_eq_of_lt (hc j hj).2])
  have e : vert w d j k / 8 < n * d / 8 ∧ vcode w d (vert w d j k / 8) (vert w d j k % 8) = j ∧ (8 * (vert w d j k / 8 % (w * d) / w) + vert w d j k % 8) % d = k := by
    unfold vert vcode; dsimp only
    obtain rfl | rfl | rfl | rfl | rfl | rfl : d = 2 ∨ d = 3 ∨ d = 4 ∨ d = 5 ∨ d = 6 ∨ d = 7 := by omega
    all_goals rcases hw with rfl | rfl <;> refine ⟨?_, ?_, ?_⟩ <;> omega
  rw [bt_bit, h _ e.1, vbyte, bt_by (Nat.mod_lt _ (by decide)) (by exact bt_lt), e.2.1, e.2.2, Nat.zero_add]; rfl

/-! ### Natural codes -/
/-- Byte `i` of codes that follow each other. -/
def nbyte (d : Nat) (c : Nat → Byte) (i : Nat) : Byte := byteBy fun t => bt (c ((8 * i + t) / d)) ((8 * i + t) % d)
/-- `n` of them, and zeros after them. -/
theorem natural_all {d n base : Nat} {m c r : Nat → Byte} (h2 : 2 ≤ d) (h : ∀ i, i < (n * d + 7) / 8 → m i = nbyte d c i)
    (hc : ∀ j, j < n → (c j).toNat = (r j).toNat - base ∧ (c j).toNat < 2 ^ d) : Packed m (natural d) d base n r := fun j hj => by
  rw [← (hc j hj).1]
  refine (code_of (X := (c j).toNat) (a := 0) fun k hk => ?_).trans (by rw [Nat.pow_zero, Nat.div_one, Nat.mod_eq_of_lt (hc j hj).2])
  have lt : j * d + k < n * d := by
    have := Nat.mul_le_mul_right d (show j + 1 ≤ n from hj)
    rw [Nat.add_mul, Nat.one_mul] at this; omega
  have e : 8 * ((j * d + k) / 8) + (j * d + k) % 8 = k + d * j := by rw [Nat.mul_comm d]; omega
  rw [bt_bit, natural, h _ (by omega), nbyte, bt_by (Nat.mod_lt _ (by decide)) (by exact bt_lt), e, Nat.add_mul_div_left _ _ (by omega), Nat.div_eq_of_lt hk, Nat.add_mul_mod_self_left, Nat.mod_eq_of_lt hk, Nat.zero_add, Nat.zero_add]; rfl
theorem natural_rest {d n : Nat} {m c : Nat → Byte} (h2 : 2 ≤ d) (h : ∀ i, i < (n * d + 7) / 8 → m i = nbyte d c i) (hc : ∀ j, n ≤ j → c j = 0) {i : Nat} (h1 : n * d ≤ i) (h3 : i < 8 * ((n * d + 7) / 8)) : bit m i = 0 := by
  rw [bt_bit, h _ (by omega), nbyte, bt_by (Nat.mod_lt _ (by decide)) (by exact bt_lt), show 8 * (i / 8) + i % 8 = i by omega, hc _ ((Nat.le_div_iff_mul_le (by omega)).2 h1), bt_zero]
theorem natural_packed {d q base : Nat} {m c r : Nat → Byte} (h2 : 2 ≤ d) (h : ∀ i, i < 2 * (q * d) → m i = nbyte d c i)
    (hc : ∀ j, j < 16 * q → (c j).toNat = (r j).toNat - base ∧ (c j).toNat < 2 ^ d) : Packed m (natural d) d base (16 * q) r :=
  natural_all h2 (fun i hi => h i (by rw [Nat.mul_assoc] at hi; omega)) hc
theorem nbyte8 {c : Nat → Byte} {i : Nat} : nbyte 8 c i = c i := bt_ext fun t h => by
  rw [nbyte, bt_by h (by exact bt_lt), show (8 * i + t) / 8 = i by omega, show (8 * i + t) % 8 = t by omega]
theorem bit_app {g : Nat → Byte} {a w s : Nat} (h : s < 8 * w) : le g a w / 2 ^ s % 2 = bit g (8 * a + s) := by
  rw [le_congr (m' := fun i => g (a + i)) (y := 0) (fun j _ => by rw [Nat.zero_add]), bit_le h, bit, show (8 * a + s) / 8 = a + s / 8 by omega, show (8 * a + s) % 8 = s % 8 by omega]

/-- The `k` codes from `a` on, of `d` bits each, as one number. -/
def codes (d : Nat) (c : Nat → Byte) : Nat → Nat → Nat
  | _, 0 => 0
  | a, k + 1 => 2 ^ d * codes d c (a + 1) k + (c a).toNat
theorem codes_bit {d : Nat} {c : Nat → Byte} : ∀ {k a s : Nat}, (∀ j, j < k → (c (a + j)).toNat < 2 ^ d) → s < k * d → codes d c a k / 2 ^ s % 2 = bt (c (a + s / d)) (s % d)
  | 0, _, _, _, h => by omega
  | k + 1, a, s, l, h => by
    have h0 := l 0 (by omega)
    have d0 : 0 < d := Nat.pos_of_ne_zero fun e => by subst e; exact absurd h (Nat.not_lt_zero _)
    rw [Nat.succ_mul] at h
    rw [codes, ← Nat.toNat_testBit, Nat.testBit_two_pow_mul_add _ (by exact h0)]
    by_cases q : s < d
    · rw [ite_eq_left q, Nat.div_eq_of_lt q, Nat.mod_eq_of_lt q, bt_test]; rfl
    · rw [ite_eq_right q, Nat.toNat_testBit, codes_bit (fun j hj => by rw [show a + 1 + j = a + (j + 1) by omega]; exact l _ (by omega)) (by omega),
        show a + 1 + (s - d) / d = a + s / d by rw [Nat.div_eq_sub_div (by omega) (by omega : d ≤ s)]; omega, ← Nat.mod_eq_sub_mod (by omega)]
theorem lane_of {k z i : Nat} {F : Nat → Byte} {g : Nat → Nat} (h : ∀ j, j < z → F j = lanes k g j) (l : k * i + k ≤ z) : lane k F i = g i % 256 ^ k :=
  le_of fun j hj => by rw [h _ (by omega), lanes, Nat.mul_add_div (by omega), Nat.div_eq_of_lt hj, Nat.add_zero, Nat.mul_add_mod, Nat.mod_eq_of_lt hj]
theorem bt_lane {k i s : Nat} {x : Nat → Byte} (h : s < 8 * k) : lane k x i / 2 ^ s % 2 = bt (x (k * i + s / 8)) (s % 8) := by
  rw [lane, bit_app h, bt_bit, show (8 * (k * i) + s) / 8 = k * i + s / 8 by omega, show (8 * (k * i) + s) % 8 = s % 8 by omega]
theorem bt_and {a b : Byte} {t : Nat} : bt (a &&& b) t = if bt b t = 1 then bt a t else 0 := by
  simp only [bt_test, BitVec.toNat_and, Nat.testBit_and]; cases a.toNat.testBit t <;> cases b.toNat.testBit t <;> simp
/-- Bytes from a later code on. -/
theorem nbyte_from {d q i : Nat} {c : Nat → Byte} (h : 0 < d) : nbyte d (fun j => c (16 * q + j)) i = nbyte d c (2 * (q * d) + i) := by
  refine bt_ext fun t ht => ?_
  rw [nbyte, nbyte, bt_by ht (by exact bt_lt), bt_by ht (by exact bt_lt), show 8 * (2 * (q * d) + i) + t = (8 * i + t) + d * (16 * q) by rw [Nat.mul_comm d, Nat.mul_assoc]; omega, Nat.add_mul_div_left _ _ h, Nat.add_mul_mod_self_left, Nat.add_comm (16 * q)]
/-- Where a bit of a vector comes from when each lane is moved up by its own count, or down if that is negative. 128 stands for a zero. -/
def moved (w : Nat) (M : Nat → Byte) (T : Nat → Nat) (p : Nat) : Nat :=
  let m := (M (w * (p / (8 * w)))).toNat
  if m < 128 then if m ≤ p % (8 * w) then T (p - m) else 128 else if p % (8 * w) + (256 - m) < 8 * w then T (p + (256 - m)) else 128
/-- The first 128 bits of `X` are bits of `C`, or 0. -/
def From (C : Nat → Byte) (T : Nat → Nat) (X : Nat → Byte) : Prop := ∀ p, p < 128 → bit X p = if T p < 128 then bit C (T p) else 0
theorem From.ushl {C : Nat → Byte} {T : Nat → Nat} {X M : Nat → Byte} {w : Nat} (hw : w = 1 ∨ w = 2 ∨ w = 4 ∨ w = 8) (F : From C T X) :
    From C (moved w M T) (lanes w fun i => shs w (lane w X i) (M (w * i)).toNat) := fun p hp => by
  have k8 : p % (8 * w) < 8 * w := Nat.mod_lt _ (by omega)
  have e : bit (lanes w fun i => shs w (lane w X i) (M (w * i)).toNat) p = shs w (lane w X (p / (8 * w))) (M (w * (p / (8 * w)))).toNat / 2 ^ (p % (8 * w)) % 2 := by
    rw [bit, lanes, byteOf_bit (Nat.mod_lt _ (by decide)), Nat.div_div_eq_div_mul, show 8 * (p / 8 % w) + p % 8 = p % (8 * w) by rcases hw with rfl | rfl | rfl | rfl <;> omega]
  have b : ∀ s, s < 8 * w → lane w X (p / (8 * w)) / 2 ^ s % 2 = bit X (8 * w * (p / (8 * w)) + s) := fun s h => by rw [lane, bit_app h, Nat.mul_assoc]
  have dm := Nat.div_add_mod p (8 * w)
  have pw : 256 ^ w = 2 ^ (8 * w) := by rw [Nat.pow_mul]
  rw [e]; unfold moved shs; dsimp only
  generalize (M (w * (p / (8 * w)))).toNat = m at *
  by_cases c : m < 128
  · simp only [ite_eq_left c]
    have t : lane w X (p / (8 * w)) * 2 ^ m % 256 ^ w / 2 ^ (p % (8 * w)) % 2 = if m ≤ p % (8 * w) then lane w X (p / (8 * w)) / 2 ^ (p % (8 * w) - m) % 2 else 0 := by
      rw [← Nat.toNat_testBit, ← Nat.toNat_testBit, pw, Nat.testBit_mod_two_pow, Nat.testBit_mul_two_pow]
      by_cases c' : m ≤ p % (8 * w) <;> simp [k8, c']
    rw [t]
    by_cases c' : m ≤ p % (8 * w)
    · simp only [ite_eq_left c']; rw [b _ (by omega), show 8 * w * (p / (8 * w)) + (p % (8 * w) - m) = p - m by omega]; exact F _ (by omega)
    · simp only [ite_eq_right c']; rfl
  · simp only [ite_eq_right c]
    rw [Nat.div_div_eq_div_mul, ← Nat.pow_add]
    by_cases c' : p % (8 * w) + (256 - m) < 8 * w
    · simp only [ite_eq_left c']
      rw [b _ (by omega), show 8 * w * (p / (8 * w)) + (256 - m + p % (8 * w)) = p + (256 - m) by omega]
      exact F _ (by rcases hw with rfl | rfl | rfl | rfl <;> omega)
    · simp only [ite_eq_right c']
      have l : lane w X (p / (8 * w)) < 2 ^ (8 * w) := pw ▸ le_lt _ _ _
      rw [Nat.div_eq_of_lt (Nat.lt_of_lt_of_le l (Nat.pow_le_pow_right (by decide) (by omega)))]; rfl
/-- The table `natPackTab` for `d` bits, as Go fills it: which bytes to keep at the end, and how far to move the lanes of 1, 2, 4 and 8 bytes. -/
def packTab (d q i : Nat) : Byte := match q with
  | 0 => let b := (32 - 4 * d - 4 * (d % 2)) / 8; if i < d then BitVec.ofNat 8 (b + i) else if i < 2 * d then BitVec.ofNat 8 (8 + b + (i - d)) else 255
  | 1 => if i % 2 = 0 then BitVec.ofNat 8 (8 - d) else 0
  | 2 => if i % 4 = 0 then BitVec.ofNat 8 (8 - d) else if i % 4 = 2 then BitVec.ofNat 8 (256 - (8 - d)) else 0
  | 3 => if i % 8 = 0 then BitVec.ofNat 8 (2 * (8 - d)) else if i % 8 = 4 then BitVec.ofNat 8 (256 - 2 * (8 - d)) else 0
  | _ => if i % 8 = 0 then BitVec.ofNat 8 (256 - 4 * (d % 2)) else 0
/-- Where the bits are after the four moves. -/
def pyramid (d : Nat) : Nat → Nat := moved 8 (packTab d 4) (moved 4 (packTab d 3) (moved 2 (packTab d 2) (moved 1 (packTab d 1) fun p => if p % 8 < d then p else 128)))
set_option maxRecDepth 20000 in
/-- Every bit that is kept is the right one. -/
theorem pyramid_ok : ∀ d, d < 8 → 2 ≤ d → ∀ i, i < 2 * d → (packTab d 0 i).toNat < 16 ∧ ∀ t, t < 8 → pyramid d (8 * (packTab d 0 i).toNat + t) = 8 * ((8 * i + t) / d) + (8 * i + t) % d := by decide +kernel
theorem moved_congr {w : Nat} {M M' : Nat → Byte} {T : Nat → Nat} (hw : w = 1 ∨ w = 2 ∨ w = 4 ∨ w = 8) (h : ∀ i, i < 16 → M i = M' i) {p : Nat} (hp : p < 128) : moved w M T p = moved w M' T p := by
  unfold moved; rw [h _ (by rcases hw with rfl | rfl | rfl | rfl <;> omega)]
theorem From.congr {C : Nat → Byte} {T T' : Nat → Nat} {X : Nat → Byte} (F : From C T X) (h : ∀ p, p < 128 → T p = T' p) : From C T' X := fun p hp => by rw [← h p hp]; exact F p hp
/-- The codes `C`, moved together by the rows of the table, make the bytes of the output. -/
theorem pyramid_packed {d : Nat} (h2 : 2 ≤ d) (h7 : d < 8) {C X : Nat → Byte} (F : From C (pyramid d) X) {c : Nat → Byte} {q : Nat} (hC : ∀ j, j < 16 → C j = c (16 * q + j)) {i : Nat} (hi : i < 2 * d) :
    X (packTab d 0 i).toNat = nbyte d c (2 * (q * d) + i) := by
  obtain ⟨l, h⟩ := pyramid_ok d h7 h2 i hi
  refine bt_ext fun t ht => ?_
  have f := F (8 * (packTab d 0 i).toNat + t) (by omega)
  have a : (8 * i + t) / d < 16 := by rw [Nat.div_lt_iff_lt_mul (by omega)]; omega
  have b : (8 * i + t) % d < d := Nat.mod_lt _ (by omega)
  rw [h t ht, ite_eq_left (by omega), bt_bit, bt_bit, show (8 * (packTab d 0 i).toNat + t) / 8 = (packTab d 0 i).toNat by omega, show (8 * (packTab d 0 i).toNat + t) % 8 = t by omega,
    show (8 * ((8 * i + t) / d) + (8 * i + t) % d) / 8 = (8 * i + t) / d by omega, show (8 * ((8 * i + t) / d) + (8 * i + t) % d) % 8 = (8 * i + t) % d by omega, hC _ a] at f
  rw [f, nbyte, bt_by ht (by exact bt_lt), show 8 * (2 * (q * d) + i) + t = (8 * i + t) + d * (16 * q) by rw [Nat.mul_comm d, Nat.mul_assoc]; omega, Nat.add_mul_div_left _ _ (by omega), Nat.add_mul_mod_self_left, Nat.add_comm (16 * q)]
end Minlz.Huffman
