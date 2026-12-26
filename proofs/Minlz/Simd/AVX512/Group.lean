import Minlz.Simd.AVX512.Batch
import Minlz.Zmm
/-! Masks, expanded streams, where the raw bits of each of 64 operations begin, and the offsets of a group of 16, with repeats. -/
namespace Minlz.AMD64
open Minlz.Asm (sum bits_bit)
open Minlz.Simd (sum_add sum_le sum_congr sum_rows)
open Minlz.Simd (Chunk Pos Bat go symBase symBits cnt hasOff symOf bitOf offOf go_batch last_congr last_none)

/-- Bytes with a bit, or without it, of those that a mask has. -/
theorem test_and : ∀ (t : BitVec 8), (t &&& 2 != 0) = decide (t.toNat / 2 % 2 = 1) ∧ (t &&& 1 == 0) = decide (t.toNat % 2 = 0) := by decide +kernel
theorem and_comm8 (a b : BitVec 8) : a &&& b = b &&& a := BitVec.and_comm ..
theorem mask_lit {d t : BitVec 512} {f : Nat → BitVec 8} {n : Nat} (ht : ∀ i, i < 64 → el 8 t i = 2) (hd : ∀ i, i < 64 → el 8 d i = if i < n then f i else 0) {i : Nat} (hi : i < 64) :
    (cmpb .testm (BitVec.allOnes 64) d t).getLsbD i = (decide (i < n) && decide ((f i).toNat / 2 % 2 = 1)) := by
  rw [cmpb, bits_bit hi, ht i hi, hd i hi]
  show ((if i < n then f i else 0) &&& 2 != 0 && _) = _
  rw [(test_and _).1, BitVec.getLsbD_allOnes]; by_cases h : i < n
  · simp [h, hi]
  · simp [h]
theorem mask_off {d t : BitVec 512} {k : BitVec 64} {f : Nat → BitVec 8} {n : Nat} (ht : ∀ i, i < 64 → el 8 t i = 1) (hk : ∀ i, i < 64 → k.getLsbD i = decide (i < n))
    (hd : ∀ i, i < 64 → el 8 d i = if i < n then f i else 0) {i : Nat} (hi : i < 64) : (cmpb .testnm k d t).getLsbD i = (decide (i < n) && decide ((f i).toNat % 2 = 0)) := by
  rw [cmpb, bits_bit hi, ht i hi, hd i hi, hk i hi]
  show ((if i < n then f i else 0) &&& 1 == 0 && _) = _
  rw [(test_and _).2]; by_cases h : i < n
  · simp [h]
  · simp [h]

/-- The number of raw bits of each symbol, as a byte. -/
def nbits (s m o : BitVec 512) : BitVec 512 := bin .subusb 512 (bin .andd 512 (shi .srlw s 3) m) o
theorem el8_and {x y : BitVec 512} {j : Nat} (hj : j < 64) : el 8 (bin .andd 512 x y) j = el 8 x j &&& el 8 y j := by
  rw [show j = 4 * (j / 4) + j % 4 by omega, el8_32 (by omega), el8_32 (by omega), el8_32 (by omega), el_andd (by omega)]
  apply BitVec.eq_of_getLsbD_eq; intro k hk; simp [hk]
theorem el8_srlw {x : BitVec 512} {j : Nat} (hj : j < 64) : el 8 (shi .srlw x 3) j &&& 31 = BitVec.ofNat 8 ((el 8 x j).toNat / 8) := by
  have a := el_el (w := 16) (v := 8) (i := j / 2) (j := j % 2) (x := shi .srlw x 3) (by omega)
  have s : el 16 (shi .srlw x 3) (j / 2) = el 16 x (j / 2) >>> 3 := el_shi (w := 16) (n := 32) rfl rfl (by decide) (by omega)
  have e : el 8 (shi .srlw x 3) j = (shi .srlw x 3).extractLsb' (16 * (j / 2) + 8 * (j % 2)) 8 := by rw [el]; congr 1; omega
  rw [e, ← a, s]
  apply BitVec.eq_of_getLsbD_eq; intro k hk
  have m31 : (31 : BitVec 8).getLsbD k = decide (k < 5) := (by decide : ∀ k : Fin 8, (31 : BitVec 8).getLsbD k = decide (k.val < 5)) ⟨k, hk⟩
  rw [BitVec.getLsbD_and, m31, BitVec.getLsbD_ofNat, show (8 : Nat) = 2 ^ 3 from rfl, Nat.testBit_div_two_pow]
  simp only [el, BitVec.getLsbD_extractLsb', BitVec.getLsbD_ushiftRight, hk, decide_true, Bool.true_and]
  show _ = (BitVec.extractLsb' (2 ^ 3 * j) (2 ^ 3) x).getLsbD (k + 3)
  rw [BitVec.getLsbD_extractLsb']
  by_cases c : k < 5
  · simp only [c, decide_true, Bool.and_true, show 3 + (8 * (j % 2) + k) < 16 by omega, show k + 3 < 2 ^ 3 by omega, Bool.true_and]; congr 1; omega
  · simp [c, show ¬ k + 3 < 2 ^ 3 by omega]
theorem nbits_ok {s m o : BitVec 512} {f : Nat → Nat} (hm : ∀ i, i < 64 → el 8 m i = 31) (ho : ∀ i, i < 64 → el 8 o i = 1) (hs : Has 8 64 s f) (hf : ∀ i, i < 64 → f i < 176) :
    Has 8 64 (nbits s m o) fun i => symBits (f i) := by
  intro i hi
  have e : el 8 (nbits s m o) i = if (el 8 (bin .andd 512 (shi .srlw s 3) m) i).toNat < (el 8 o i).toNat then 0 else el 8 (bin .andd 512 (shi .srlw s 3) m) i - el 8 o i :=
    el_bin (w := 8) (n := 64) rfl rfl (by decide) hi
  rw [e, el8_and hi, hm i hi, ho i hi, el8_srlw hi, hs.toNat hi (by have := hf i hi; omega)]
  exact (by decide +kernel : ∀ s : Fin 176, (if (BitVec.ofNat 8 (s.val / 8)).toNat < (1 : BitVec 8).toNat then 0 else BitVec.ofNat 8 (s.val / 8) - 1) = BitVec.ofNat 8 (symBits s.val)) ⟨f i, hf i hi⟩

/-- The positions in each quadword, and the position where each quadword begins, make the positions. -/
theorem bitpos_ok {a q t : BitVec 512} {f : Nat → Nat} {B g i : Nat} (hg : g < 4) (hi : i < 16)
    (ha : Has 8 64 a fun j => sum (fun i => f (j / 8 * 8 + i)) (j % 8)) (hb : ∀ j, j < 64 → f j ≤ 20)
    (hq : Has 64 8 q fun i => B + sum f (8 * i)) (ht : ∀ i, i < 16 → (el 32 t i).toNat % 16 = i / 8 * 2) :
    el 32 (bin .addd 512 (zx 32 ((el 128 a g).setWidth 512)) (perm 32 16 t (align 64 (2 * g) q q))) i = BitVec.ofNat 32 (B + sum f (16 * g + i)) := by
  have e1 : el 32 (zx 32 ((el 128 a g).setWidth 512)) i = BitVec.ofNat 32 (sum (fun j => f ((16 * g + i) / 8 * 8 + j)) ((16 * g + i) % 8)) := by
    have x : el 8 ((el 128 a g).setWidth 512) i = el 8 a (16 * g + i) := by
      apply BitVec.eq_of_getLsbD_eq; intro k hk
      simp only [el, BitVec.getLsbD_extractLsb', BitVec.getLsbD_setWidth, hk, show 8 * i + k < 512 by omega, show 8 * i + k < 128 by omega, decide_true, Bool.true_and]; congr 1; omega
    have s : sum (fun j => f ((16 * g + i) / 8 * 8 + j)) ((16 * g + i) % 8) ≤ (16 * g + i) % 8 * 20 := sum_le fun j hj => hb _ (by omega)
    rw [zx, el_els (by decide) (by decide) (by omega), x]
    apply BitVec.eq_of_toNat_eq
    rw [BitVec.toNat_setWidth, ha.toNat (by omega) (by omega), BitVec.toNat_ofNat]
  have e2 : el 32 (perm 32 16 t (align 64 (2 * g) q q)) i = BitVec.ofNat 32 (B + sum f (8 * (2 * g + i / 8))) := by
    rw [perm, el_els (by decide) (by decide) hi, ht i hi]
    have y : el 32 (align 64 (2 * g) q q) (i / 8 * 2) = (el 64 (align 64 (2 * g) q q) (i / 8)).extractLsb' (32 * 0) 32 := by
      rw [el_el (by decide), el]; congr 1; omega
    rw [y, el_align (n := 8) rfl (by decide) (by omega), ite_eq_left (by omega), show i / 8 + 2 * g = 2 * g + i / 8 by omega, hq _ (by omega)]
    apply BitVec.eq_of_toNat_eq; simp only [BitVec.extractLsb'_toNat, BitVec.toNat_ofNat, Nat.mul_zero, Nat.shiftRight_zero]; omega
  rw [el_addd hi, e1, e2, ← BitVec.ofNat_add]; congr 1
  have := sum_add f (8 * (2 * g + i / 8)) ((16 * g + i) % 8)
  rw [show 8 * (2 * g + i / 8) + (16 * g + i) % 8 = 16 * g + i by omega] at this
  rw [this, show (16 * g + i) / 8 * 8 = 8 * (2 * g + i / 8) by omega]; omega

/-! ### A group -/
theorem last_mem {f : Nat → Bool} {n : Nat} (h : last f n ≠ 0) : f (last f n - 1) = true := by
  induction n with
  | zero => exact absurd rfl h
  | succ n ih => rw [last] at h ⊢; split
                 · next c => exact c
                 · next c => rw [ite_eq_right c] at h; exact ih h
theorem last_add (f : Nat → Bool) (m n : Nat) : last f (m + n) = if last (fun i => f (m + i)) n = 0 then last f m else m + last (fun i => f (m + i)) n := by
  induction n with
  | zero => rfl
  | succ n ih =>
    rw [← Nat.add_assoc, last, ih, last]
    by_cases c : f (m + n) = true
    · rw [ite_eq_left c]; simp only [c, ite_true]; rw [ite_eq_right (by omega)]; omega
    · rw [ite_eq_right c]; simp only [c]; rfl

/-- The operations of the batch that have an offset, of which there are `n`. -/
def offs (c : Chunk) (k n i : Nat) : Bool := decide (i < n) && hasOff c k i
theorem last_offs (c : Chunk) (k n j : Nat) : last (offs c k n) j = last (hasOff c k) (min j n) := by
  have a : last (offs c k n) j = last (offs c k n) (min j n) := last_none (Nat.min_le_left ..) fun i h h' => by simp only [offs, decide_eq_false (show ¬ i < n by omega), Bool.false_and]
  rw [a]; exact last_congr fun i h => by simp only [offs, decide_eq_true (show i < n by omega), Bool.true_and]
/-- The repeat offset after operations of the batch. -/
theorem last_go (c : Chunk) (k : Nat) (p : Pos) (n j : Nat) :
    (go c k (min j n) p).last = if last (offs c k n) j = 0 then p.last else offOf c k p (last (offs c k n) j - 1) := by
  rw [last_offs]; exact (go_batch c k p (min j n)).2.2.2

theorem group_ok {b : Bat} {g : Nat} {x v y : BitVec 512} (hv : ∀ i, i < 16 → el 32 v i = BitVec.ofNat 32 (b.val (16 * g + i)))
    (hx : Pred x fun i => last (fun i => b.O (16 * g + i)) (i + 1)) (hy : ∀ i, i < 16 → el 32 y i = BitVec.ofNat 32 (b.off (16 * g))) {i : Nat} (hi : i < 16) :
    el 32 (permi2d x v y) i = BitVec.ofNat 32 (b.off (16 * g + (i + 1))) := by
  rw [el_permi2d hx hv hy hi, Bat.off, Bat.off, last_add b.O (16 * g) (i + 1)]
  generalize last (fun i => b.O (16 * g + i)) (i + 1) = L at *
  cases L with
  | zero => rfl
  | succ L =>
    have e : (if L + 1 = 0 then last b.O (16 * g) else 16 * g + (L + 1)) = 16 * g + (L + 1) := rfl
    rw [e, ite_eq_right (by omega), ite_eq_right (by omega)]; congr 2

/-- The symbols and the bit positions, with zeros after the `n` operations. -/
def syms (c : Chunk) (k n : Nat) (p : Pos) (i : Nat) : Nat := if i < n then symOf c k p i else 0
theorem syms_bit {c : Chunk} {k n i : Nat} {p : Pos} (h : i ≤ n) : p.bit + sum (fun i => symBits (syms c k n p i)) i = bitOf c k p i := by
  rw [bitOf, sum_congr fun j hj => by rw [syms, ite_eq_left (by omega)]]
theorem syms_zero {c : Chunk} {k n i : Nat} {p : Pos} (h : n ≤ i) : sum (fun i => symBits (syms c k n p i)) i = sum (fun i => symBits (syms c k n p i)) n := by
  obtain ⟨d, rfl⟩ : ∃ d, i = n + d := ⟨i - n, by omega⟩
  rw [sum_add]
  have : sum (fun j => symBits (syms c k n p (n + j))) d ≤ d * 0 := sum_le fun j _ => by rw [syms, ite_eq_right (by omega)]; exact Nat.le_refl _
  omega
/-- What a mask expands: the byte of place `j` is the next one of the stream. -/
theorem expand_ok {k : BitVec 64} {m : Nat → BitVec 8} {f : Nat → Bool} (hk : ∀ i, i < 64 → k.getLsbD i = f i) {j : Nat} (hj : j < 64) :
    el 8 (els 8 (fun i => if k.getLsbD i then m (ones k i) else 0) 64) j = if f j then m (cnt f j) else 0 := by
  rw [el_els (by decide) (by decide) hj, hk j hj, Simd.ones_eq, Simd.cnt_congr fun i hi => hk i (by omega)]
/-- The places of a mask, as `VPMAXSD` wants them. -/
theorem iota_ok {k : BitVec 64} {o t : BitVec 512} {f : Nat → Bool} (hk : ∀ i, i < 16 → k.getLsbD i = f i) (ho : ∀ i, i < 16 → el 32 o i = BitVec.allOnes 32) (ht : ∀ i, i < 16 → el 32 t i = BitVec.ofNat 32 i) :
    Pred (pick 32 k t o) fun i => if f i then i + 1 else 0 := by
  intro i hi
  rw [pick, el_els (by decide) (by decide) hi, hk i hi, ho i hi, ht i hi]
  dsimp only
  cases f i with
  | true => exact ⟨by apply BitVec.eq_of_toNat_eq; simp only [ite_true]; bv_omega, by simp only [ite_true]; omega⟩
  | false => exact ⟨rfl, Nat.zero_le _⟩
/-- Group `g` of 16 bytes, each to 32 bits. -/
def quarter (v : BitVec 512) (g : Nat) : BitVec 512 := zx 32 ((el 128 v g).setWidth 512)
theorem quarter_ok {v : BitVec 512} {f : Nat → Nat} (h : Has 8 64 v f) (b : ∀ j, j < 64 → f j < 256) {g i : Nat} (hg : g < 4) (hi : i < 16) : el 32 (quarter v g) i = BitVec.ofNat 32 (f (16 * g + i)) := by
  have x : el 8 ((el 128 v g).setWidth 512) i = el 8 v (16 * g + i) := by
    apply BitVec.eq_of_getLsbD_eq; intro k hk
    simp only [el, BitVec.getLsbD_extractLsb', BitVec.getLsbD_setWidth, hk, show 8 * i + k < 512 by omega, show 8 * i + k < 128 by omega, decide_true, Bool.true_and]; congr 1; omega
  rw [quarter, zx, el_els (by decide) (by decide) (by omega), x]
  have := b (16 * g + i) (by omega)
  apply BitVec.eq_of_toNat_eq
  rw [BitVec.toNat_setWidth, h.toNat (by omega) (by omega), BitVec.toNat_ofNat]
theorem symBits_le {s : Nat} (h : s < 176) : symBits s ≤ 20 := (by decide +kernel : ∀ s : Fin 176, symBits s.val ≤ 20) ⟨s, h⟩

theorem group16_ok {b : Bat} {n g nr R : Nat} {en : Bool} {k : BitVec 64} {s nb a q t r r8 low cnt six ei on x y : BitVec 512} (ok : b.Ok n) (hg : g < 4)
    (hs : Has 8 64 s b.S) (hb : Has 8 64 nb b.B) (ha : Has 8 64 a fun j => sum (fun i => b.B (j / 8 * 8 + i)) (j % 8)) (hq : Has 64 8 q fun i => b.bit + sum b.B (8 * i))
    (ht : ∀ i, i < 16 → (el 32 t i).toNat % 16 = i / 8 * 2) (hk : ∀ i, i < 16 → (en && k.getLsbD i) = b.E (16 * g + i))
    (hR : R = b.pos (16 * g) / 8) (hr8 : ∀ i, i < 16 → el 32 r8 i = BitVec.ofNat 32 (8 * R))
    (hr : ∀ j, j < 64 → el 8 r j = if R + j < nr then b.raw (R + j) else 0) (room : b.pos n ≤ 8 * nr)
    (hl : ∀ j, j < 64 → el 8 low j = BitVec.ofNat 8 (j % 16 / 4 * 4)) (hc : ∀ j, j < 64 → el 8 cnt j = BitVec.ofNat 8 (j % 4))
    (h7 : ∀ i, i < 16 → el 32 six i = 7) (h8 : ∀ i, i < 16 → el 32 ei i = 8) (h1 : ∀ i, i < 16 → el 32 on i = BitVec.allOnes 32)
    (hx : Pred x fun i => last (fun i => b.O (16 * g + i)) (i + 1)) (hy : ∀ i, i < 16 → el 32 y i = BitVec.ofNat 32 (b.off (16 * g))) :
    let v := offsets en k (bin .addd 512 (quarter a g) (perm 32 16 t (align 64 (2 * g) q q))) (quarter s g) (quarter nb g) r r8 low cnt six ei on
    ∀ i, i < 16 → el 32 v i = BitVec.ofNat 32 (b.val (16 * g + i)) ∧ el 32 (permi2d x v y) i = BitVec.ofNat 32 (b.off (16 * g + (i + 1))) := by
  intro v
  have hv : ∀ i, i < 16 → el 32 v i = BitVec.ofNat 32 (b.val (16 * g + i)) := fun i hi => by
    have d := sum_add b.B (16 * g) i
    have u : sum (fun j => b.B (16 * g + j)) i ≤ i * 20 := sum_le fun j _ => ok.b20 _
    have m := ok.pos (16 * g + i + 1)
    rw [Bat.pos, sum, ← Nat.add_assoc] at m
    unfold Bat.pos at hR
    have hP := bitpos_ok (f := b.B) (B := b.bit) hg hi ha (fun j _ => ok.b20 j) hq ht
    exact offsets_ok (raw := b.raw) (P := b.bit + sum b.B (16 * g + i)) hi hl hc h7 h8 h1 (hr8 i hi) hr hP ⟨by omega, by omega⟩ (quarter_ok hs (fun j _ => by have := ok.s176 j; omega) hg hi) (ok.s176 _)
      (quarter_ok hb (fun j _ => by have := ok.b20 j; omega) hg hi) (ok.b20 _) (hk i hi) (ok.plain _) (.inl (by omega))
  exact fun i hi => ⟨hv i hi, group_ok hv hx hy hi⟩

/-! ### The operations of a block without a phrase book -/
/-- The tokens, with zeros after the `n` operations. -/
def toks (c : Chunk) (k n i : Nat) : Nat := if i < n then (c.tok (k + i)).toNat else 0
def ofPlain (c : Chunk) (k n : Nat) (p : Pos) : Bat := ⟨c.raw, syms c k n p, fun i => symBits (syms c k n p i), toks c k n, offs c k n, fun _ => false, p.bit, p.last⟩
variable {c : Chunk} {k n : Nat} {p : Pos}
theorem plain_ok (s176 : ∀ i, i < n → symOf c k p i < 176) : (ofPlain c k n p).Ok n := by
  have s1 : ∀ i, syms c k n p i < 176 := fun i => by rw [syms]; split
                                                     · next h => exact s176 i h
                                                     · decide
  refine ⟨s1, fun i => symBits_le (s1 i), fun _ _ => rfl, fun i hi => ⟨?_, ?_⟩, fun i => ?_⟩
  · show symBits (syms c k n p i) = 0; rw [syms, ite_eq_right (by omega)]; rfl
  · show offs c k n i = false; rw [offs, decide_eq_false (by omega), Bool.false_and]
  · show toks c k n i < 256; unfold toks; split <;> omega
theorem plain_pos {i : Nat} (h : i ≤ n) : (ofPlain c k n p).pos i = bitOf c k p i := syms_bit h
theorem plain_off (i : Nat) : (ofPlain c k n p).off i = (go c k (min i n) p).last := by
  rw [last_go, Bat.off]; show (if last (offs c k n) i = 0 then _ else (ofPlain c k n p).val (last (offs c k n) i - 1)) = _
  have m := last_mem (f := offs c k n) (n := i)
  split
  · rfl
  · next z =>
    have m := m z
    generalize last (offs c k n) i - 1 = j at *
    have lt : j < n := by simp only [offs, Bool.and_eq_true, decide_eq_true_eq] at m; exact m.1
    show symBase (syms c k n p j) + Simd.bits c.raw ((ofPlain c k n p).pos j) (symBits (syms c k n p j)) = _
    rw [plain_pos (Nat.le_of_lt lt), offOf, syms, ite_eq_left lt]
end Minlz.AMD64
