import Minlz.Huffman.Merge
import Minlz.Spec.HuffmanEncode
/-! The encoder of Huffman blocks: the bitmap of ranks that are larger than a threshold, and where the ranks go. -/
namespace Minlz.Huffman
open Minlz.Asm

/-- The bitmap for the ranks `r`. -/
def marks (thr : Nat) (r : Nat → Byte) (i : Nat) : Byte := BitVec.ofNat 8 (sum (fun t => if thr < (r (8 * i + t)).toNat then 2 ^ t else 0) 8)
/-- The number with these `n` bits. -/
theorem sum_bit (p : Nat → Prop) [DecidablePred p] : ∀ {n : Nat}, sum (fun t => if p t then 2 ^ t else 0) n < 2 ^ n ∧ ∀ t, t < n → sum (fun t => if p t then 2 ^ t else 0) n / 2 ^ t % 2 = if p t then 1 else 0
  | 0 => ⟨Nat.one_pos, fun _ h => absurd h (Nat.not_lt_zero _)⟩
  | n + 1 => by
    obtain ⟨h1, h2⟩ := sum_bit p (n := n)
    refine ⟨?_, fun t ht => ?_⟩
    · rw [sum, Nat.pow_succ]; split <;> omega
    · rw [sum]
      by_cases c : t = n
      · subst c; split
        · rw [Nat.add_div_right _ (Nat.two_pow_pos _), Nat.div_eq_of_lt h1]
        · rw [Nat.add_zero, Nat.div_eq_of_lt h1]
      · rw [← h2 t (by omega)]; split
        · obtain ⟨d, rfl⟩ : ∃ d, n = t + (d + 1) := ⟨n - t - 1, by omega⟩
          rw [Nat.pow_add, Nat.add_mul_div_left _ _ (Nat.two_pow_pos _), Nat.pow_succ]; omega
        · rfl
theorem marks_bit {thr : Nat} {r : Nat → Byte} {j : Nat} : bit (marks thr r) j = if thr < (r j).toNat then 1 else 0 := by
  unfold bit marks
  have b := sum_bit (fun t => thr < (r (8 * (j / 8) + t)).toNat) (n := 8)
  rw [BitVec.toNat_ofNat, Nat.mod_eq_of_lt b.1, b.2 _ (Nat.mod_lt _ (by decide)), show 8 * (j / 8) + j % 8 = j by omega]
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
theorem split_of {thr n B : Nat} {G L : Option Nat} (hz : ∀ j, n ≤ j → j < 8 * ((n + 7) / 8) → (r j).toNat = 0) (hb : ∀ i, i < (n + 7) / 8 → m (B + i) = marks thr r i) (hr : ∀ R, G = some R → Rights (marks thr r) r R m n) (hl : ∀ R, L = some R → Lefts (marks thr r) r R m n) :
    Split thr n r (fun i => m (B + i)) (G.map fun R i => m (R + i)) (L.map fun R i => m (R + i)) := by
  have b : ∀ j, j < n → bit (fun i => m (B + i)) j = bit (marks thr r) j := fun j hj => bit_congr (hb _ (by omega))
  have o : ∀ j, j < n → ones (fun i => m (B + i)) j = ones (marks thr r) j := fun j hj => ones_congr fun i hi => hb i (by omega)
  refine ⟨fun j hj => (b j hj).trans marks_bit, fun j h1 h2 => (bit_congr (hb _ (by omega))).trans (marks_bit.trans (ite_eq_right (by rw [hz j h1 h2]; exact Nat.not_lt_zero _))), fun g hg j hj h => ?_, fun g hg j hj h => ?_⟩
  · obtain ⟨R, rfl, rfl⟩ := Option.map_eq_some_iff.1 hg
    rw [o j hj]; exact hr _ rfl j hj ((b j hj).symm.trans h)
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

/-! ### The last ranks -/
/-- The first `n`, and 0 after them, which is never larger than a threshold. -/
def pad (n : Nat) (r : Nat → Byte) (j : Nat) : Byte := if j < n then r j else 0
theorem pad_in {n j : Nat} {r : Nat → Byte} (h : j < n) : pad n r j = r j := ite_eq_left h
theorem pad_zero {n j : Nat} {r : Nat → Byte} (h : n ≤ j) : (pad n r j).toNat = 0 := by unfold pad; rw [ite_eq_right (by omega)]; rfl
theorem ones_zeros {thr n : Nat} {r : Nat → Byte} (zero : ∀ j, n ≤ j → (r j).toNat = 0) : ∀ {t : Nat}, ones (marks thr r) (n + t) = ones (marks thr r) n
  | 0 => by rw [Nat.add_zero]
  | t + 1 => by rw [← Nat.add_assoc, ones, ones_zeros zero, marks_bit, zero _ (by omega), ite_eq_right (Nat.not_lt_zero _), Nat.add_zero]
theorem Bits.zero {thr n k q w : Nat} {r : Nat → Byte} (h : Bits (marks thr r) k 16 w) (zero : ∀ j, n ≤ j → (r j).toNat = 0) (hq : k + q = n) (q16 : q ≤ 16) : pop 16 w = pop q w := by
  have a := h.ones (j := 16) (Nat.le_refl _); have b := h.ones q16
  have c := ones_zeros zero (thr := thr) (t := 16 - q); rw [← hq, show k + q + (16 - q) = k + 16 by omega] at c; omega
theorem Split.pad {thr n : Nat} {r bm : Nat → Byte} {R L : Option (Nat → Byte)} (h : Split thr n (Huffman.pad n r) bm R L) : Split thr n r bm R L :=
  ⟨fun j hj => by rw [h.bits j hj, pad_in hj], h.unused, fun f e j hj b => (h.right f e j hj b).trans (pad_in hj), fun f e j hj b => (h.left f e j hj b).trans (pad_in hj)⟩
/-- The count of all that the bitmap has. -/
theorem count_of {thr n e B : Nat} {r m : Nat → Byte} (zero : ∀ j, n ≤ j → (r j).toNat = 0) (he : n ≤ e) (hb : ∀ i, i < (n + 7) / 8 → m (B + i) = marks thr r i) : ones (marks thr r) e = ones (fun i => m (B + i)) n := by
  obtain ⟨t, rfl⟩ : ∃ t, e = n + t := ⟨e - n, by omega⟩
  rw [ones_zeros zero]; exact ones_congr fun i hi => (hb i hi).symm

theorem Split.count {thr n e : Nat} {r bm : Nat → Byte} {R L : Option (Nat → Byte)} (h : Split thr n r bm R L) (zero : ∀ j, n ≤ j → (r j).toNat = 0) (he : n ≤ e) : ones (marks thr r) e = ones bm n := by
  obtain ⟨t, rfl⟩ : ∃ t, e = n + t := ⟨e - n, by omega⟩
  rw [ones_zeros zero]
  have : ∀ k, k ≤ n → ones (marks thr r) k = ones bm k := fun k => by
    induction k with
    | zero => exact fun _ => rfl
    | succ k ih => intro hk; rw [ones, ones, ih (by omega), marks_bit, h.bits k (by omega)]
  exact this n (Nat.le_refl _)

/-! ### The bits of a group of ranks, as a number -/
def group (thr : Nat) (r : Nat → Byte) (k n : Nat) : Nat := sum (fun t => if thr < (r (k + t)).toNat then 2 ^ t else 0) n
theorem group_lt {thr k n : Nat} {r : Nat → Byte} : group thr r k n < 2 ^ n := (sum_bit _).1
theorem group_bits {thr k n : Nat} {r : Nat → Byte} : Bits (marks thr r) k n (group thr r k n) := fun j hj => by
  rw [marks_bit]; exact (sum_bit fun t => thr < (r (k + t)).toNat).2 j hj
theorem group_byte {thr k n i : Nat} {r : Nat → Byte} (hk : k % 8 = 0) (hi : 8 * i + 8 ≤ n) : byteOf (group thr r k n) i = marks thr r (k / 8 + i) := bt_ext fun t ht => by
  unfold bt; rw [byteOf_bit ht, group_bits _ (by omega), bit_at hk, show (8 * i + t) / 8 = i by omega, show (8 * i + t) % 8 = t by omega]
/-- The number of those that are not larger, as a compare gives it, is what is missing. -/
theorem group_not {thr k : Nat} {r y : Nat → Byte} : ∀ {n : Nat}, (∀ j, j < n → (y j).toNat / 128 = if thr < (r (k + j)).toNat then 0 else 1) → sum (fun i => (y i).toNat / 128 * 2 ^ i) n + group thr r k n + 1 = 2 ^ n
  | 0, _ => rfl
  | n + 1, h => by
    have i := group_not (n := n) fun j hj => h j (by omega)
    unfold group at i ⊢
    rw [sum, sum, h n (by omega), Nat.pow_succ]; split <;> omega

/-! ### Splitting 16 ranks in place -/
/-- The ranks are at `R`, and the larger ones go to `Rt`, where there is room for `nr`, and the bitmap to `B`, with room for `nb` bytes. -/
structure Places (R Rt B n : Nat) (nr : Nat := n) (nb : Nat := n / 8) : Prop where
  rr : R + n ≤ Rt ∨ Rt + nr ≤ R
  rb : R + n ≤ B ∨ B + nb ≤ R
  tb : Rt + nr ≤ B ∨ B + nb ≤ Rt
  ge : n ≤ nr ∧ n / 8 ≤ nb
/-- Nothing has changed but the three buffers. -/
def Kept3 (W : World) (m0 m : Nat → Byte) : Prop := ∀ i, ¬ (W.lo ≤ i ∧ i < W.hi) → ¬ (W.tlo ≤ i ∧ i < W.thi) → ¬ (W.xlo ≤ i ∧ i < W.xhi) → m i = m0 i
/-- `c` ranks are where they should be, those from `e` on have not moved, and the bitmap has `e` bits. -/
structure Mid (R Rt B n thr : Nat) (r : Nat → Byte) (e c : Nat) (m : Nat → Byte) : Prop where
  right : Rights (marks thr r) r Rt m c
  left : Lefts (marks thr r) r R m c
  rest : ∀ j, e ≤ j → j < n → m (R + j) = r j
  bits : ∀ i, i < e / 8 → m (B + i) = marks thr r i
/-- What a vector has to hold that is stored for 16 ranks from `c` on, `x`, whose bits are `w`: the smaller ones at the front, and the larger ones, the last one first, at the back. -/
theorem Mid.step {R Rt B n nr nb thr e c w : Nat} {r m f g x : Nat → Byte} (P : Places R Rt B n nr nb) (h : Mid R Rt B n thr r e c m) (hc : c + 16 ≤ e) (he : e ≤ n) (hw : Bits (marks thr r) c 16 w)
    (hx : ∀ t, t < 16 → x t = r (c + t)) (hf : ∀ t, t < 16 → f (spot w t) = x t) (hg : ∀ t, t < 16 → g (15 - spot w t) = x t) :
    Mid R Rt B n thr r e (c + 16) (put (put m (R + (c - ones (marks thr r) c)) 16 f) (Rt + ones (marks thr r) c) 16 g) := by
  have o := ones_le (f := marks thr r) (n := c)
  obtain ⟨p1, p2, p3, p4⟩ := P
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
/-- The bitmap of the next `w`. -/
theorem Mid.mark {R Rt B n nr nb thr k w : Nat} {r m : Nat → Byte} (P : Places R Rt B n nr nb) (h : Mid R Rt B n thr r k k m) (hk : k % 8 = 0) (hw : w % 8 = 0) (he : k + w ≤ n) :
    Mid R Rt B n thr r (k + w) k (put m (B + k / 8) (w / 8) fun i => marks thr r (k / 8 + i)) := by
  obtain ⟨p1, p2, p3, p4⟩ := P
  refine ⟨h.right.keep (by omega), h.left.keep (by omega), fun j h1 h2 => ?_, fun i hi => ?_⟩
  · rw [put_out (by omega)]; exact h.rest j (by omega) h2
  · by_cases c : i < k / 8
    · rw [put_out (by omega)]; exact h.bits i c
    · unfold put; rw [ite_eq_left (by omega)]; exact congrArg _ (by omega)
theorem Mid.split {R Rt B n thr : Nat} {r m : Nat → Byte} (h : Mid R Rt B n thr r n n m) (hn : n % 8 = 0) :
    Split thr n r (fun i => m (B + i)) (some fun i => m (Rt + i)) (some fun i => m (R + i)) :=
  split_of (G := some Rt) (L := some R) (fun j h1 h2 => by omega) (fun i hi => h.bits i (by omega)) (fun _ h' => by cases h'; exact h.right) fun _ h' => by cases h'; exact h.left
/-- The last ones, fewer than 16, of which only the first `q - pop 16 w` smaller ones are stored. -/
theorem Mid.last {R Rt B n nr nb thr k q w : Nat} {r m f g : Nat → Byte} (P : Places R Rt B n nr nb) (h : Mid R Rt B n thr r k k m) (hk : k % 8 = 0) (hq : q < 16 ∧ k + q = n) (hn : k + 16 ≤ nr ∧ k / 8 + 2 ≤ nb)
    (zero : ∀ j, n ≤ j → (r j).toNat = 0) (hw : Bits (marks thr r) k 16 w) (hf : ∀ t, t < 16 → f (spot w t) = r (k + t)) (hg : ∀ t, t < 16 → g (15 - spot w t) = r (k + t)) :
    let m' := put (put (put m (B + k / 8) 2 fun i => marks thr r (k / 8 + i)) (R + (k - ones (marks thr r) k)) (q - pop 16 w) f) (Rt + ones (marks thr r) k) 16 g
    Split thr n r (fun i => m' (B + i)) (some fun i => m' (Rt + i)) (some fun i => m' (R + i)) := by
  have o := ones_le (f := marks thr r) (n := k)
  obtain ⟨p1, p2, p3, p4⟩ := P
  have pw : pop 16 w = pop q w := hw.zero zero hq.2 (by omega)
  have pq := pop_le (n := q) (v := w)
  refine split_of (G := some Rt) (L := some R) (fun j h _ => zero j h) (fun i hi => ?_) (fun _ e => ?_) fun _ e => ?_
  · rw [put_out (by omega), put_out (by omega)]
    by_cases c : i < k / 8
    · rw [put_out (by omega)]; exact h.bits i c
    · unfold put; rw [ite_eq_left (by omega)]; exact congrArg _ (by omega)
  · cases e; intro j hj b
    refine (((h.right.keep (by omega)).keep (by omega)).more (w := 16) fun t ht b => ?_) j (by omega) b
    have g' := hg t ht; have := pop_le (n := t) (v := w)
    rw [hw.ones (by omega), Nat.add_sub_cancel_left, ← g']; rw [← hw t ht] at b
    unfold spot; rw [ite_eq_left b]; exact congrArg g (by omega)
  · cases e; intro j hj b
    have ol := ones_le (f := marks thr r) (n := j)
    rw [put_out (by omega)]
    by_cases c : j < k
    · rw [put_out (by have := ones_zero c b; omega)]
      exact h.left.keep (by omega) j c b
    · obtain ⟨t, rfl⟩ : ∃ t, j = k + t := ⟨j - k, by omega⟩
      have b' := (hw t (by omega)).trans b
      have pt := pop_le (n := t) (v := w); have pn := pop_none (show t < q by omega) b'
      have f' := hf t (by omega); unfold spot at f'; rw [ite_eq_right (by omega)] at f'
      rw [hw.ones (by omega), ← f']; unfold put; rw [ite_eq_left (by omega)]; exact congrArg f (by omega)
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
/-- What a split of `n` ranks at `R` leaves: the bitmap at `B`, the right child at `G` and, with `l`, the left one at `R`, if the function writes them; and it returns how many ranks go right. -/
def Parted (R B n thr : Nat) (G : Option Nat) (l : Bool) (m0 m : Nat → Byte) (rt : Nat) : Prop :=
  Split thr n (fun j => m0 (R + j)) (fun i => m (B + i)) (G.map fun A i => m (A + i)) (if l then some fun i => m (R + i) else none) ∧ rt = ones (fun i => m (B + i)) n
end Minlz.Huffman
