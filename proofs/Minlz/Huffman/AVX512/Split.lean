import Minlz.Huffman.Part
import Minlz.Huffman.AVX512.Masks
import Minlz.Huffman.AVX512.EncodeCode
/-! The Huffman encoder with AVX-512: the three functions that split ranks at a node, 64 at a time, and the last ones by a mask. -/
namespace Minlz.Huffman.AVX512
open Minlz.Asm
open _root_.Minlz.AMD64 (el els el_els els_bit el_vec)
set_option linter.unusedSimpArgs false
variable {W : World} {Q : St → Prop} {m0 m r f g : Nat → Byte} {R B n nr nb thr c z : Nat} {G : Option Nat} {l : Bool}

theorem bits_bit {f : Nat → Bool} {i : Nat} (h : i < 64) : (AMD64.bits f).getLsbD i = f i := by
  rw [AMD64.bits, BitVec.getLsbD_setWidth, els_bit 1 _ (by decide) 64 _ (by decide), Nat.div_one, Nat.mod_one]; simp [h]

/-! ### Bytes that a mask picks, in a row -/
theorem places_at {k : BitVec 64} : ∀ {n j : Nat}, j < n → k.getLsbD j = true → (AMD64.places k n)[AMD64.ones k j]? = some j
  | 0, _, h, _ => absurd h (Nat.not_lt_zero _)
  | n + 1, j, h, b => by
    have len : ((List.range n).filter k.getLsbD).length = AMD64.ones k n := by rw [AMD64.ones, List.countP_eq_length_filter]
    unfold AMD64.places; rw [List.range_succ, List.filter_append]
    by_cases c : j < n
    · have i := places_at (n := n) c b
      unfold AMD64.places at i
      rw [List.getElem?_append_left (List.getElem?_eq_some_iff.1 i).1]; exact i
    · obtain rfl : j = n := by omega
      rw [List.getElem?_append_right (by omega), len, Nat.sub_self]; simp [b]
theorem ones_max {k : BitVec 64} {j : Nat} : AMD64.ones k j ≤ j := by unfold AMD64.ones; exact Nat.le_trans List.countP_le_length (by simp)
theorem squeeze_at {k : BitVec 64} {d x : BitVec 512} {j : Nat} (h : j < 64) (b : k.getLsbD j = true) : el 8 (AMD64.squeeze k d x) (AMD64.ones k j) = el 8 x j := by
  have := ones_max (k := k) (j := j)
  rw [AMD64.squeeze, el_els (by decide) (by decide) (by omega)]; simp only [places_at h b]

/-! ### What is stored for up to 64 ranks -/
/-- The mask of the ranks that are larger, if those that `k` leaves out are 0. -/
theorem cmp_num {x t : BitVec 512} {k : BitVec 64} (ht : ∀ j, j < 64 → (el 8 t j).toNat = thr) (hx : ∀ j, j < 64 → el 8 x j = r (c + j)) (hk : ∀ j, j < 64 → k.getLsbD j = false → (r (c + j)).toNat = 0) :
    AMD64.cmpb .gtu k x t = BitVec.ofNat 64 (group thr r c 64) := by
  apply BitVec.eq_of_getLsbD_eq; intro i hi
  have b := (sum_bit (fun t => thr < (r (c + t)).toNat) (n := 64)).2 i hi
  rw [AMD64.cmpb, bits_bit hi, AMD64.Cmp.op, hx i hi, ht i hi]
  have e : (BitVec.ofNat 64 (group thr r c 64)).getLsbD i = decide (thr < (r (c + i)).toNat) := by
    by_cases q : thr < (r (c + i)).toNat
    · rw [decide_eq_true q]; exact mask_bit.mpr ⟨hi, b.trans (ite_eq_left q)⟩
    · rw [decide_eq_false q]; cases h : (BitVec.ofNat 64 (group thr r c 64)).getLsbD i with
      | false => rfl
      | true => have := (mask_bit.mp h).2; rw [show group thr r c 64 / 2 ^ i % 2 = 0 from b.trans (ite_eq_right q)] at this; exact absurd this (by decide)
  rw [e]
  cases h : k.getLsbD i with
  | true => rw [Bool.and_true]
  | false => rw [Bool.and_false, hk i hi h]; rfl
theorem right_at {k : BitVec 64} {d x : BitVec 512} (hk : k = BitVec.ofNat 64 (group thr r c 64)) (hx : ∀ j, j < 64 → el 8 x j = r (c + j)) {t : Nat} (ht : t < 64) (b : bit (marks thr r) (c + t) = 1) :
    el 8 (AMD64.squeeze k d x) (ones (marks thr r) (c + t) - ones (marks thr r) c) = r (c + t) := by
  have B := group_bits (thr := thr) (k := c) (n := 64) (r := r)
  rw [B.ones (Nat.le_of_lt ht), Nat.add_sub_cancel_left, ← ones_pop (Nat.le_of_lt ht), ← hk, squeeze_at ht (by rw [hk]; exact mask_bit.mpr ⟨ht, (B t ht).trans b⟩), hx t ht]
theorem left_at {k : BitVec 64} {d x : BitVec 512} (hk : ∀ j, j < z → k.getLsbD j = !(BitVec.ofNat 64 (group thr r c 64)).getLsbD j) (hz : z ≤ 64) (hx : ∀ j, j < 64 → el 8 x j = r (c + j)) {t : Nat} (ht : t < z)
    (b : bit (marks thr r) (c + t) = 0) : el 8 (AMD64.squeeze k d x) (c + t - ones (marks thr r) (c + t) - (c - ones (marks thr r) c)) = r (c + t) := by
  have B := group_bits (thr := thr) (k := c) (n := 64) (r := r)
  have o := ones_not (n := t) fun i hi => hk i (by omega)
  have ol := ones_le (f := marks thr r) (n := c)
  rw [ones_pop (by omega)] at o
  rw [B.ones (by omega), show c + t - (ones (marks thr r) c + pop t (group thr r c 64)) - (c - ones (marks thr r) c) = AMD64.ones k t by omega, squeeze_at (by omega) ?_, hx t (by omega)]
  rw [hk t ht, Bool.not_eq_true']
  cases h : (BitVec.ofNat 64 (group thr r c 64)).getLsbD t with
  | false => rfl
  | true => have := (mask_bit.mp h).2; rw [B t (by omega), b] at this; exact absurd this (by decide)

/-! ### Memory -/
/-- The ranks are at `R`, the bitmap goes to `B`, and the larger ranks go to `G`, if they are wanted. -/
structure Room (R B n nr nb : Nat) (G : Option Nat) : Prop where
  rb : R + n ≤ B ∨ B + nb ≤ R
  g : ∀ A, G = some A → (R + n ≤ A ∨ A + nr ≤ R) ∧ (A + nr ≤ B ∨ B + nb ≤ A)
  nr : n + 63 ≤ nr
  nb : (n + 7) / 8 + 7 ≤ nb
/-- What is in memory after `c` ranks. `l` says whether the smaller ones are moved together. -/
structure Sofar (r : Nat → Byte) (thr R B n : Nat) (G : Option Nat) (l : Bool) (c : Nat) (m : Nat → Byte) : Prop where
  src : ∀ j, c ≤ j → j < n → m (R + j) = r j
  right : ∀ A, G = some A → Rights (marks thr r) r A m c
  left : l = true → Lefts (marks thr r) r R m c
  bits : ∀ i, i < (c + 7) / 8 → m (B + i) = marks thr r i
/-- The stores for `z` more: 8 bytes of the bitmap, 64 for the larger ranks, and `z` for the others. -/
def stored (r : Nat → Byte) (thr R B : Nat) (G : Option Nat) (l : Bool) (c z : Nat) (f g m : Nat → Byte) : Nat → Byte :=
  let m1 := put m (B + c / 8) 8 (byteOf (group thr r c 64))
  let m2 := match G with | some A => put m1 (A + ones (marks thr r) c) 64 f | none => m1
  if l then put m2 (R + (c - ones (marks thr r) c)) z g else m2
theorem Sofar.more (P : Room R B n nr nb G) (h : Sofar r thr R B n G l c m) (c64 : c % 64 = 0) (hz : 0 < z ∧ z ≤ 64 ∧ c + z ≤ n)
    (hf : G ≠ none → ∀ t, t < 64 → bit (marks thr r) (c + t) = 1 → f (ones (marks thr r) (c + t) - ones (marks thr r) c) = r (c + t))
    (hg : l = true → ∀ t, t < z → bit (marks thr r) (c + t) = 0 → g (c + t - ones (marks thr r) (c + t) - (c - ones (marks thr r) c)) = r (c + t)) :
    Sofar r thr R B n G l (c + z) (stored r thr R B G l c z f g m) := by
  obtain ⟨p1, p2, p3, p4⟩ := P
  have o := ones_le (f := marks thr r) (n := c)
  have b1 : ∀ i, i < (c + z + 7) / 8 → put m (B + c / 8) 8 (byteOf (group thr r c 64)) (B + i) = marks thr r i := fun i hi => by
    by_cases q : i < c / 8
    · rw [put_out (by omega)]; exact h.bits i (by omega)
    · unfold put; rw [ite_eq_left (by omega), group_byte (by omega) (by omega)]; exact congrArg _ (by omega)
  have s1 : ∀ j, c + z ≤ j → j < n → put m (B + c / 8) 8 (byteOf (group thr r c 64)) (R + j) = r j := fun j h1 h2 => by rw [put_out (by omega)]; exact h.src j (by omega) h2
  have l1 : l = true → Lefts (marks thr r) r R (put m (B + c / 8) 8 (byteOf (group thr r c 64))) c := fun e => (h.left e).keep (by omega)
  unfold stored
  cases G with
  | none =>
    cases l with
    | false => exact ⟨s1, fun _ e => (by cases e), fun e => (by cases e), b1⟩
    | true =>
      simp only [ite_true]
      exact ⟨fun j h1 h2 => by rw [put_out (by omega)]; exact s1 j h1 h2, fun _ e => (by cases e), fun _ => (l1 rfl).more (hg rfl), fun i hi => by rw [put_out (by omega)]; exact b1 i hi⟩
  | some A =>
    obtain ⟨q1, q2⟩ := p2 A rfl
    have r2 : Rights (marks thr r) r A (put (put m (B + c / 8) 8 (byteOf (group thr r c 64))) (A + ones (marks thr r) c) 64 f) (c + 64) := ((h.right A rfl).keep (by omega)).more (hf (by simp))
    have b2 : ∀ i, i < (c + z + 7) / 8 → put (put m (B + c / 8) 8 (byteOf (group thr r c 64))) (A + ones (marks thr r) c) 64 f (B + i) = marks thr r i := fun i hi => by rw [put_out (by omega)]; exact b1 i hi
    have s2 : ∀ j, c + z ≤ j → j < n → put (put m (B + c / 8) 8 (byteOf (group thr r c 64))) (A + ones (marks thr r) c) 64 f (R + j) = r j := fun j h1 h2 => by rw [put_out (by omega)]; exact s1 j h1 h2
    cases l with
    | false => exact ⟨s2, fun _ e => (by cases e; exact fun j hj => r2 j (by omega)), fun e => (by cases e), b2⟩
    | true =>
      simp only [ite_true]
      refine ⟨fun j h1 h2 => by rw [put_out (by omega)]; exact s2 j h1 h2, fun _ e => ?_, fun _ => ((l1 rfl).keep (by omega)).more (hg rfl), fun i hi => by rw [put_out (by omega)]; exact b2 i hi⟩
      cases e; exact fun j hj => (r2.keep (by omega)) j (by omega)
/-- What a function leaves: the ranks that were there are split, and the result is how many are larger. -/
def Done (R B n thr : Nat) (G : Option Nat) (l : Bool) (m0 m : Nat → Byte) (rt : Nat) : Prop :=
  Split thr n (fun j => m0 (R + j)) (fun i => m (B + i)) (G.map fun A i => m (A + i)) (if l then some fun i => m (R + i) else none) ∧ rt = ones (fun i => m (B + i)) n
/-- The ranks that a function is given, and 0 after them. -/
abbrev rk (m0 : Nat → Byte) (R n : Nat) : Nat → Byte := pad n fun j => m0 (R + j)
theorem Sofar.done (h : Sofar (rk m0 R n) thr R B n G l n m) {rt : Nat} (e : rt = ones (marks thr (rk m0 R n)) n) : Done R B n thr G l m0 m rt := by
  have z : ∀ j, n ≤ j → (rk m0 R n j).toNat = 0 := fun j hj => pad_zero hj
  refine ⟨?_, e.trans (count_of z (Nat.le_refl _) h.bits)⟩
  cases l with
  | false => exact (split_of (L := none) (fun j h1 _ => z j h1) h.bits h.right fun _ e => by cases e).pad
  | true => exact (split_of (L := some R) (fun j h1 _ => z j h1) h.bits h.right fun _ e => by cases e; exact h.left rfl).pad
theorem Sofar.to {c' : Nat} (h : Sofar r thr R B n G l c m) (e : c = c') : Sofar r thr R B n G l c' m := e ▸ h
theorem Sofar.start : Sofar (rk m0 R n) thr R B n G l 0 m0 :=
  ⟨fun j _ hj => (pad_in (n := n) (r := fun j => m0 (R + j)) hj).symm, fun _ _ j hj => absurd hj (Nat.not_lt_zero _), fun _ j hj => absurd hj (Nat.not_lt_zero _), fun i hi => absurd hi (by omega)⟩

/-! ### Machine -/
theorem z_setz {z : Zs} {r x : Fin 32} {v : BitVec 512} : (z.setz r v).z x = if x = r then v else z.z x := rfl
theorem k_setk {z : Zs} {r x : Fin 8} {v : BitVec 64} : (z.setk r v).k x = if x = r then v else z.k x := rfl
theorem z_setk {z : Zs} {r : Fin 8} {v : BitVec 64} : (z.setk r v).z = z.z := rfl
theorem k_setz {z : Zs} {r : Fin 32} {v : BitVec 512} : (z.setz r v).k = z.k := rfl
/-- What vectors and masks are after several steps. -/
macro "zv" : tactic => `(tactic| simp only [z_setz, k_setk, z_setk, k_setz, Fin.isValue, Fin.reduceEq, reduceIte])
/-- What the code may read and write. -/
structure In (W : World) (R B n nb thr : Nat) : Prop where
  rd : ∀ a w, R ≤ a → a + w ≤ R + n → Rd W a w
  wr : ∀ a w, B ≤ a → a + w ≤ B + nb → 0 < w → Wr W a w
  top : R + n < 281474976710656 ∧ B + nb < 281474976710656
  thr : thr < 256
/-- The threshold is in all places of `z0`. -/
def Thr (thr : Nat) (s : St) : Prop := ∀ j, j < 64 → (el 8 (s.zs.z 0) j).toNat = thr
theorem thr_all {a : Nat} (h : a % 256 = thr) {j : Nat} (hj : j < 64) : (el 8 (AMD64.all (8 * 1) (BitVec.ofNat (8 * 1) (a / 256 ^ 0 % 256))) j).toNat = thr := by
  rw [show el 8 (AMD64.all (8 * 1) (BitVec.ofNat (8 * 1) (a / 256 ^ 0 % 256))) j = BitVec.ofNat 8 (a / 256 ^ 0 % 256) from el_els (by decide) (by decide) hj, BitVec.toNat_ofNat, Nat.pow_zero, Nat.div_one]; omega
/-- 64 ranks, and the last ones with 0 after them, as a load gives them. -/
theorem load_at (h : ∀ j, c ≤ j → j < n → m (R + j) = rk m0 R n j) (hc : c + 64 ≤ n) {a : Nat} (ha : a = R + c) {j : Nat} (hj : j < 64) : el 8 (vec 64 fun i => m (a + i)) j = rk m0 R n (c + j) := by
  rw [el_vec hj, ite_eq_left hj, ha, Nat.add_assoc]; exact h _ (by omega) (by omega)
theorem all_at {j : Nat} (hj : j < 64) (h : (BitVec.allOnes 64).getLsbD j = false) {p : Prop} : p := by
  rw [BitVec.getLsbD_allOnes, decide_eq_true hj] at h; cases h
theorem last_at (h : ∀ j, c ≤ j → j < n → m (R + j) = rk m0 R n j) (hc : c + z = n) {k : BitVec 64} (lo : Low k z) {a : Nat} (ha : a = R + c) {j : Nat} (hj : j < 64) :
    el 8 (els 8 (fun i => if k.getLsbD i = true then m (a + i) else 0) 64) j = rk m0 R n (c + j) := by
  rw [el_els (by decide) (by decide) hj, lo j hj]
  by_cases q : j < z
  · rw [ite_eq_left (decide_eq_true q), ha, Nat.add_assoc]; exact h _ (by omega) (by omega)
  · rw [ite_eq_right (by simpa using q)]; exact (ite_eq_right (by omega)).symm
theorem low_zero (hc : c + z = n) {k : BitVec 64} (lo : Low k z) {j : Nat} (hj : j < 64) (h : k.getLsbD j = false) : (rk m0 R n (c + j)).toNat = 0 :=
  pad_zero (by have := of_decide_eq_false ((lo j hj).symm.trans h); omega)
theorem group_num (F : Nat → Byte) (c : Nat) : (BitVec.ofNat 64 (group thr F c 64)).toNat = group thr F c 64 := by
  rw [BitVec.toNat_ofNat]; exact Nat.mod_eq_of_lt group_lt
theorem group_ones {F : Nat → Byte} : ones (marks thr F) (c + 64) = ones (marks thr F) c + pop 64 (group thr F c 64) := group_bits.ones (Nat.le_refl _)
theorem group_last (hc : c + z = n) (hz : z ≤ 64) : ones (marks thr (rk m0 R n)) n = ones (marks thr (rk m0 R n)) c + pop 64 (group thr (rk m0 R n) c 64) := by
  rw [← group_ones, show c + 64 = n + (64 - z) by omega]; exact (ones_zeros fun j hj => pad_zero hj).symm
end Minlz.Huffman.AVX512
