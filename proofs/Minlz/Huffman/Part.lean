import Minlz.Huffman.Merge
import Minlz.Spec.HuffmanEncode
/-! The encoder of Huffman blocks: the bitmap of ranks that are larger than a threshold, and where the ranks go. -/
namespace Minlz.Huffman
open Minlz.Asm

/-- The bitmap for the ranks `r`. -/
def marks (thr : Nat) (r : Nat → Byte) (i : Nat) : Byte := BitVec.ofNat 8 (sum (fun t => if thr < (r (8 * i + t)).toNat then 2 ^ t else 0) 8)
theorem bits8 : ∀ (b0 b1 b2 b3 b4 b5 b6 b7 : Bool) (t : Fin 8),
    ((bif b0 then 1 else 0) + (bif b1 then 2 else 0) + (bif b2 then 4 else 0) + (bif b3 then 8 else 0) + (bif b4 then 16 else 0) + (bif b5 then 32 else 0) + (bif b6 then 64 else 0) +
      (bif b7 then 128 else 0)) % 256 / 2 ^ t.val % 2 = bif [b0, b1, b2, b3, b4, b5, b6, b7][t] then 1 else 0 := by decide
theorem cond_dec {p : Prop} [Decidable p] {a b : Nat} : (bif decide p then a else b) = if p then a else b := by by_cases h : p <;> simp [h]
theorem sum8 (p : Nat → Prop) [DecidablePred p] {t : Nat} (h : t < 8) : sum (fun t => if p t then 2 ^ t else 0) 8 % 256 / 2 ^ t % 2 = if p t then 1 else 0 := by
  have b := bits8 (decide (p 0)) (decide (p 1)) (decide (p 2)) (decide (p 3)) (decide (p 4)) (decide (p 5)) (decide (p 6)) (decide (p 7)) ⟨t, h⟩
  simp only [cond_dec] at b
  simp only [sum, Nat.zero_add, Nat.reducePow]; rw [b]
  obtain rfl | rfl | rfl | rfl | rfl | rfl | rfl | rfl : t = 0 ∨ t = 1 ∨ t = 2 ∨ t = 3 ∨ t = 4 ∨ t = 5 ∨ t = 6 ∨ t = 7 := by omega
  all_goals exact cond_dec
theorem marks_bit {thr : Nat} {r : Nat → Byte} {j : Nat} : bit (marks thr r) j = if thr < (r j).toNat then 1 else 0 := by
  unfold bit marks
  rw [BitVec.toNat_ofNat, sum8 (fun t => thr < (r (8 * (j / 8) + t)).toNat) (Nat.mod_lt _ (by decide)), show 8 * (j / 8) + j % 8 = j by omega]
theorem bit_congr {f g : Nat → Byte} {j : Nat} (h : f (j / 8) = g (j / 8)) : bit f j = bit g j := by unfold bit; rw [h]
theorem ones_congr {f g : Nat → Byte} : ∀ {n : Nat}, (∀ i, i < (n + 7) / 8 → f i = g i) → ones f n = ones g n
  | 0, _ => rfl
  | n + 1, h => by rw [ones, ones, ones_congr fun i hi => h i (by omega), bit_congr (h _ (by omega))]

/-! ### Where the ranks go -/
variable {f r v m : Nat → Byte} {A c w n : Nat}
/-- Of the first `c` ranks, those with a 1 are at `A`, in order; and the same of those with a 0. -/
def Rights (f r : Nat → Byte) (A : Nat) (m : Nat → Byte) (c : Nat) : Prop := ∀ j, j < c → bit f j = 1 → m (A + ones f j) = r j
def Lefts (f r : Nat → Byte) (A : Nat) (m : Nat → Byte) (c : Nat) : Prop := ∀ j, j < c → bit f j = 0 → m (A + (j - ones f j)) = r j
theorem ones_one {j : Nat} (h : j < c) (b : bit f j = 1) : ones f j < ones f c := by
  have := ones_mono (f := f) (a := j + 1) (b := c - (j + 1)); rw [show j + 1 + (c - (j + 1)) = c by omega, ones, b] at this; omega
theorem ones_zero {j : Nat} (h : j < c) (b : bit f j = 0) : j - ones f j < c - ones f c := by
  have := ones_mono (f := f) (a := j + 1) (b := c - (j + 1)); rw [show j + 1 + (c - (j + 1)) = c by omega, ones, b] at this
  have := ones_le (f := f) (n := j); omega
theorem Rights.more (h : Rights f r A m c) (e : ∀ t, t < w → bit f (c + t) = 1 → v (ones f (c + t) - ones f c) = r (c + t)) : Rights f r A (put m (A + ones f c) w v) (c + w) := fun j hj b => by
  by_cases q : j < c
  · rw [put_out (by have := ones_one q b; omega)]; exact h j q b
  · obtain ⟨t, rfl⟩ : ∃ t, j = c + t := ⟨j - c, by omega⟩
    have o := ones_mono (f := f) (a := c) (b := t)
    rw [← e t (by omega) b]; unfold put; rw [ite_eq_left (by omega)]; exact congrArg v (by omega)
theorem Lefts.more (h : Lefts f r A m c) (e : ∀ t, t < w → bit f (c + t) = 0 → v (c + t - ones f (c + t) - (c - ones f c)) = r (c + t)) :
    Lefts f r A (put m (A + (c - ones f c)) w v) (c + w) := fun j hj b => by
  by_cases q : j < c
  · rw [put_out (by have := ones_zero q b; omega)]; exact h j q b
  · obtain ⟨t, rfl⟩ : ∃ t, j = c + t := ⟨j - c, by omega⟩
    have o := ones_mono (f := f) (a := c) (b := t); have := ones_le (f := f) (n := c)
    rw [← e t (by omega) b]; unfold put; rw [ite_eq_left (by omega)]; exact congrArg v (by omega)
/-- A store elsewhere. -/
theorem Rights.keep (h : Rights f r A m c) {a : Nat} (o : a + w ≤ A ∨ A + c ≤ a) : Rights f r A (put m a w v) c := fun j hj b => by
  rw [put_out (by have := ones_le (f := f) (n := j); omega)]; exact h j hj b
theorem Lefts.keep (h : Lefts f r A m c) {a : Nat} (o : a + w ≤ A ∨ A + c ≤ a) : Lefts f r A (put m a w v) c := fun j hj b => by
  rw [put_out (by omega)]; exact h j hj b
/-- What is in memory at the end is what the decoder merges. -/
theorem split_of {thr n B Rt : Nat} {L : Option Nat} (n8 : n % 8 = 0) (hb : ∀ i, i < n / 8 → m (B + i) = marks thr r i) (hr : ∀ R, some R = some Rt → Rights (marks thr r) r R m n) (hl : ∀ R, L = some R → Lefts (marks thr r) r R m n) :
    Split thr n r (fun i => m (B + i)) (some fun i => m (Rt + i)) (L.map fun R i => m (R + i)) := by
  have b : ∀ j, j < n → bit (fun i => m (B + i)) j = bit (marks thr r) j := fun j hj => bit_congr (hb _ (by omega))
  have o : ∀ j, j < n → ones (fun i => m (B + i)) j = ones (marks thr r) j := fun j hj => ones_congr fun i hi => hb i (by omega)
  refine ⟨fun j hj => (b j hj).trans marks_bit, fun g hg j hj h => ?_, fun g hg j hj h => ?_⟩
  · cases hg; rw [o j hj]; exact hr _ rfl j hj ((b j hj).symm.trans h)
  · obtain ⟨R, rfl, rfl⟩ := Option.map_eq_some_iff.1 hg
    rw [o j hj]; exact hl _ rfl j hj ((b j hj).symm.trans h)

/-! ### The tables -/
/-- Where rank `t` of 16 with the bits `w` goes: those with a 0 to the front, in order, and those with a 1 to the back, the first one last. -/
def spot (w t : Nat) : Nat := if w / 2 ^ t % 2 = 1 then 15 - pop t w else t - pop t w
/-- What Go's tables `p16A` and `p16B` hold: at the place of each rank its number, for the low and the high 8 bits, and 0 where the other table
has a number. -/
def P16Ok (a b : Nat → Byte) : Prop :=
  (∀ m, m < 256 → (∀ k, k < 8 → a (m * 16 + spot m k) = BitVec.ofNat 8 k) ∧ ∀ j, j < 16 → 8 ≤ j + pop 8 m → j + pop 8 m < 16 → a (m * 16 + j) = 0) ∧
  ∀ m, m < 256 → (∀ k, k < 8 → b (m * 32 + if m / 2 ^ k % 2 = 1 then 15 - pop k m else 8 + k - pop k m) = BitVec.ofNat 8 (8 + k)) ∧ ∀ j, j < 32 → j < 8 ∨ 16 ≤ j → b (m * 32 + j) = 0
instance (a b : Nat → Byte) : Decidable (P16Ok a b) := inferInstanceAs (Decidable (_ ∧ _))
/-- What `ctab` holds, of 2 times 256 rows of 8 bytes: the numbers of the bits that are 1, and the same plus 8. -/
def CtabOk (c : Nat → Byte) : Prop :=
  ∀ m, m < 256 → ∀ k, k < 8 → m / 2 ^ k % 2 = 1 → c (m * 8 + pop k m) = BitVec.ofNat 8 k ∧ c (2048 + (m * 8 + pop k m)) = BitVec.ofNat 8 (8 + k)
instance (c : Nat → Byte) : Decidable (CtabOk c) := by unfold CtabOk; infer_instance
theorem low_bit {w k : Nat} (h : k < 8) : w % 256 / 2 ^ k % 2 = w / 2 ^ k % 2 := by
  have t : ∀ x i, x / 2 ^ i % 2 = (x.testBit i).toNat := fun x i => (Nat.toNat_testBit x i).symm
  rw [t, t, show 256 = 2 ^ 8 from rfl, Nat.testBit_mod_two_pow]; simp [h]
theorem low_pop {w k : Nat} (h : k ≤ 8) : pop k (w % 256) = pop k w := pop_mod h
theorem spot_lt {w t : Nat} (h : t < 16) : spot w t < 16 := by have := pop_le (n := t) (v := w); unfold spot; split <;> omega
theorem pop_one {w t : Nat} (h : t < n) (b : w / 2 ^ t % 2 = 1) : pop t w < pop n w := by
  have e : pop n w = pop (t + 1) w + pop (n - (t + 1)) (w / 2 ^ (t + 1)) := by rw [← pop_split]; congr 1; omega
  rw [e, pop_top, b]; omega
theorem pop_none {w t : Nat} (h : t < n) (b : w / 2 ^ t % 2 = 0) : t - pop t w < n - pop n w := by
  have e : pop n w = pop (t + 1) w + pop (n - (t + 1)) (w / 2 ^ (t + 1)) := by rw [← pop_split]; congr 1; omega
  have := pop_le (n := n - (t + 1)) (v := w / 2 ^ (t + 1)); have := pop_le (n := t) (v := w)
  rw [e, pop_top, b]; omega
theorem p16 {a b : Nat → Byte} (T : P16Ok a b) {w t : Nat} (h : t < 16) :
    a (w % 256 * 16 + spot w t) ||| b (w / 256 % 256 * 32 + (pop 8 w + spot w t)) = BitVec.ofNat 8 t := by
  have p8 := pop_le (n := 8) (v := w)
  have A := T.1 (w % 256) (Nat.mod_lt _ (by decide)); have B := T.2 (w / 256 % 256) (Nat.mod_lt _ (by decide))
  rw [low_pop (Nat.le_refl 8)] at A
  by_cases c : t < 8
  · have A1 := A.1 t c
    have e : spot (w % 256) t = spot w t := by unfold spot; rw [low_bit c, low_pop (by omega)]
    rw [e] at A1
    rw [A1, B.2 _ (by have := spot_lt (w := w) h; omega) ?_]
    · exact BitVec.or_zero
    · unfold spot; split
      · next q => have := pop_one (n := 8) c q; omega
      · next q => have := pop_none (n := 8) c (Nat.mod_two_ne_one.1 q); omega
  · obtain ⟨k, rfl⟩ : ∃ k, t = 8 + k := ⟨t - 8, by omega⟩
    have e : pop (8 + k) w = pop 8 w + pop k (w / 256) := pop_split
    have pk := pop_le (n := k) (v := w / 256)
    have B1 := B.1 k (by omega)
    have d : w / 2 ^ (8 + k) = w / 256 / 2 ^ k := by rw [Nat.pow_add, ← Nat.div_div_eq_div_mul]
    rw [low_bit (by omega), low_pop (by omega)] at B1
    have s : pop 8 w + spot w (8 + k) = if w / 256 / 2 ^ k % 2 = 1 then 15 - pop k (w / 256) else 8 + k - pop k (w / 256) := by unfold spot; rw [e, d]; split <;> omega
    rw [s, B1, A.2 _ (spot_lt h) ?_ ?_]
    · exact BitVec.zero_or
    · split at s <;> omega
    · split at s <;> omega

/-! ### Splitting 16 ranks in place -/
/-- The ranks are at `R`, and the larger ones go to `Rt`, and the bitmap to `B`. -/
structure Places (R Rt B n : Nat) : Prop where
  rr : R + n ≤ Rt ∨ Rt + n ≤ R
  rb : R + n ≤ B ∨ B + n / 8 ≤ R
  tb : Rt + n ≤ B ∨ B + n / 8 ≤ Rt
/-- Nothing has changed but the three buffers. -/
def Kept3 (W : World) (m0 m : Nat → Byte) : Prop := ∀ i, ¬ (W.lo ≤ i ∧ i < W.hi) → ¬ (W.tlo ≤ i ∧ i < W.thi) → ¬ (W.xlo ≤ i ∧ i < W.xhi) → m i = m0 i
/-- `c` ranks are where they should be, those from `e` on have not moved, and the bitmap has `e` bits. -/
structure Mid (R Rt B n thr : Nat) (r : Nat → Byte) (e c : Nat) (m : Nat → Byte) : Prop where
  right : Rights (marks thr r) r Rt m c
  left : Lefts (marks thr r) r R m c
  rest : ∀ j, e ≤ j → j < n → m (R + j) = r j
  bits : ∀ i, i < e / 8 → m (B + i) = marks thr r i
/-- What a vector has to hold that is stored for 16 ranks from `c` on, `x`, whose bits are `w`: the smaller ones at the front, and the larger ones, the last one first, at the back. -/
theorem Mid.step {R Rt B n thr e c w : Nat} {r m f g x : Nat → Byte} (P : Places R Rt B n) (h : Mid R Rt B n thr r e c m) (hc : c + 16 ≤ e) (he : e ≤ n) (hw : Bits (marks thr r) c 16 w)
    (hx : ∀ t, t < 16 → x t = r (c + t)) (hf : ∀ t, t < 16 → f (spot w t) = x t) (hg : ∀ t, t < 16 → g (15 - spot w t) = x t) :
    Mid R Rt B n thr r e (c + 16) (put (put m (R + (c - ones (marks thr r) c)) 16 f) (Rt + ones (marks thr r) c) 16 g) := by
  have o := ones_le (f := marks thr r) (n := c)
  obtain ⟨p1, p2, p3⟩ := P
  have q : ∀ t, t < 16 → ones (marks thr r) (c + t) = ones (marks thr r) c + pop t w := fun t ht => hw.ones (by omega)
  refine ⟨(h.right.keep (by omega)).more fun t ht b => ?_, (h.left.more fun t ht b => ?_).keep (by omega), fun j h1 h2 => ?_, fun i hi => ?_⟩
  · have g' := hg t ht; have := pop_le (n := t) (v := w)
    rw [q t ht, Nat.add_sub_cancel_left, ← hx t ht, ← g']; rw [← hw t ht] at b
    unfold spot; rw [ite_eq_left b]; exact congrArg g (by omega)
  · have f' := hf t ht; have := pop_le (n := t) (v := w)
    rw [q t ht, ← hx t ht, ← f']; rw [← hw t ht] at b
    unfold spot; rw [ite_eq_right (by omega)]; exact congrArg f (by omega)
  · rw [put_out (by omega), put_out (by omega)]; exact h.rest j h1 h2
  · rw [put_out (by omega), put_out (by omega)]; exact h.bits i hi
/-- The bitmap of the next 64. -/
theorem Mid.mark {R Rt B n thr k : Nat} {r m : Nat → Byte} (P : Places R Rt B n) (h : Mid R Rt B n thr r k k m) (hk : k % 64 = 0) (he : k + 64 ≤ n) :
    Mid R Rt B n thr r (k + 64) k (put m (B + k / 8) 8 fun i => marks thr r (k / 8 + i)) := by
  obtain ⟨p1, p2, p3⟩ := P
  refine ⟨h.right.keep (by omega), h.left.keep (by omega), fun j h1 h2 => ?_, fun i hi => ?_⟩
  · rw [put_out (by omega)]; exact h.rest j (by omega) h2
  · by_cases c : i < k / 8
    · rw [put_out (by omega)]; exact h.bits i c
    · unfold put; rw [ite_eq_left (by omega)]; exact congrArg _ (by omega)
theorem Mid.split {R Rt B n thr : Nat} {r m : Nat → Byte} (h : Mid R Rt B n thr r n n m) (hn : n % 8 = 0) :
    Split thr n r (fun i => m (B + i)) (some fun i => m (Rt + i)) (some fun i => m (R + i)) :=
  split_of (L := some R) hn h.bits (fun _ h' => by cases h'; exact h.right) fun _ h' => by cases h'; exact h.left
theorem Kept3.put {W : World} {m0 m : Nat → Byte} (K : Kept3 W m0 m) {a w : Nat} {v : Nat → Byte} (h : Wr W a w) : Kept3 W m0 (put m a w v) := fun i h1 h2 h3 => by
  unfold Wr World.More at h
  rw [put_out (by omega)]; exact K i h1 h2 h3
/-- The count of one byte, from those of all 8. -/
theorem count_at {X Y : Nat → Byte} (h : ∀ j, j < 8 → Y j = BitVec.ofNat 8 (pop 8 (X j).toNat)) {j : Nat} (hj : j < 8) : le Y 0 8 / 256 ^ j % 256 = pop 8 (le X 0 8 / 256 ^ j) := by
  have b : ∀ Z : Nat → Byte, le Z 0 8 / 256 ^ j % 256 = (Z j).toNat := fun Z => by have := congrArg BitVec.toNat (byte_le Z 0 hj); rwa [byteOf, BitVec.toNat_ofNat, Nat.zero_add] at this
  have p := pop_le (n := 8) (v := (X j).toNat)
  rw [b, h j hj, BitVec.toNat_ofNat, Nat.mod_eq_of_lt (by omega), ← b X]; exact pop_mod (a := 8) (Nat.le_refl 8)
theorem le_byte {X : Nat → Byte} (h : ∀ j, j < 4 → 0 < j → X j = 0) : le X 0 4 = (X 0).toNat := by
  simp only [le, Nat.zero_add, Nat.reduceAdd, h 1 (by decide) (by decide), h 2 (by decide) (by decide), h 3 (by decide) (by decide), show (0 : Byte).toNat = 0 from rfl, Nat.mul_zero, Nat.add_zero]
/-- The count of 64, as the sum of 8. -/
theorem sum_counts {X Y : Nat → Byte} (h : ∀ j, j < 8 → Y j = BitVec.ofNat 8 (pop 8 (X j).toNat)) : sum (fun i => (Y i).toNat) 8 = pop 64 (le X 0 8) := by
  have e : ∀ j, j < 8 → (Y j).toNat = pop 8 (X j).toNat := fun j hj => by rw [h j hj, BitVec.toNat_ofNat]; have := pop_le (n := 8) (v := (X j).toNat); omega
  have p : ∀ i, i ≤ 8 → sum (fun i => (Y i).toNat) i = pop (8 * i) (le X 0 8) := fun i => by
    induction i with
    | zero => exact fun _ => rfl
    | succ i ih => intro hi; rw [sum, ih (by omega), Nat.mul_succ, pop_byte (by omega), e i (by omega), Nat.zero_add]
  exact p 8 (Nat.le_refl _)
theorem mark_bits {f : Nat → Byte} {k : Nat} (h : k % 8 = 0) : Bits f k 8 (f (k / 8)).toNat := fun j hj => by
  rw [bit_at h, show j / 8 = 0 by omega, Nat.add_zero, Nat.mod_eq_of_lt hj]
/-- The bitmap has the bits of `k` ranks. -/
def Marked (thr : Nat) (r : Nat → Byte) (B : Nat) (m : Nat → Byte) (k : Nat) : Prop := ∀ i, i < k / 8 → m (B + i) = marks thr r i
theorem Marked.more {thr B k w : Nat} {r m : Nat → Byte} (h : Marked thr r B m k) (hk : k % 8 = 0) (hw : w % 8 = 0) : Marked thr r B (put m (B + k / 8) (w / 8) fun i => marks thr r (k / 8 + i)) (k + w) := fun i hi => by
  by_cases c : i < k / 8
  · rw [put_out (by omega)]; exact h i c
  · unfold put; rw [ite_eq_left (by omega)]; exact congrArg _ (by omega)
theorem Marked.keep {thr B k w a : Nat} {r m v : Nat → Byte} (h : Marked thr r B m k) (o : a + w ≤ B ∨ B + k / 8 ≤ a) : Marked thr r B (put m a w v) k := fun i hi => by
  rw [put_out (by omega)]; exact h i hi
/-- A byte of an argument, in all lanes. -/
theorem dup_arg {a k t j : Nat} (h : a / 256 ^ k % 256 = t) : byteOf (a / 256 ^ k % 256) (j % 1) = BitVec.ofNat 8 t := by
  rw [Nat.mod_one, byteOf, Nat.pow_zero, Nat.div_one, h]
end Minlz.Huffman
