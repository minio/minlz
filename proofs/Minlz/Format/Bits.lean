import Minlz.Format.Numbers
/-! Bits and flat codes in bytes: what `unpack` and `unflat` read is what `pack` and `flat` wrote. -/
namespace Minlz.Fmt
open Minlz.Block (Byte)

/-- Bit `i` of some bytes. -/
def bitAt (s : List Byte) (i : Nat) : Bool := (s.getD (i / 8) 0).toNat.testBit (i % 8)
theorem bitAt_left {s r i} (h : i < 8 * s.length) : bitAt (s ++ r) i = bitAt s i := by
  simp only [bitAt, List.getD_eq_getElem?_getD]; rw [List.getElem?_append_left (by omega)]
theorem bitAt_right {s r i} : bitAt (s ++ r) (8 * s.length + i) = bitAt r i := by
  simp only [bitAt, List.getD_eq_getElem?_getD]; rw [List.getElem?_append_right (by omega)]
  rw [show (8 * s.length + i) / 8 - s.length = i / 8 by omega, show (8 * s.length + i) % 8 = i % 8 by omega]
theorem byte_testBit {n i} (h : i < 8) : (byte n).toNat.testBit i = n.testBit i := by
  simp only [byte, BitVec.toNat_ofNat]; rw [Nat.testBit_mod_two_pow]; simp [h]

/-- The number with the bits `f`. -/
def ofBits (f : Nat → Bool) : Nat → Nat
  | 0 => 0
  | n + 1 => ofBits f n + if f n then 2 ^ n else 0
theorem ofBits_lt (f n) : ofBits f n < 2 ^ n := by
  induction n with
  | zero => simp [ofBits]
  | succ n ih => simp only [ofBits, Nat.pow_succ]; split <;> omega
theorem ofBits_testBit {f n i} (h : i < n) : (ofBits f n).testBit i = f i := by
  induction n with
  | zero => omega
  | succ n ih =>
    simp only [ofBits]
    by_cases e : i = n
    · subst e; split
      · rw [Nat.add_comm, Nat.testBit_two_pow_add_eq, Nat.testBit_lt_two_pow (ofBits_lt f i)]; simp [*]
      · simp only [Nat.add_zero, Nat.testBit_lt_two_pow (ofBits_lt f i)]; simp [*]
    · split
      · rw [Nat.add_comm, Nat.testBit_two_pow_add_gt (by omega), ih (by omega)]
      · rw [Nat.add_zero, ih (by omega)]
theorem sum_range {f : Nat → Bool} {n} : ((List.range n).map fun i => if f i then 2 ^ i else 0).sum = ofBits f n := by
  induction n with
  | zero => rfl
  | succ n ih => simp only [List.range_succ, List.map_append, List.sum_append, ih, ofBits, List.map_cons, List.map_nil, List.sum_cons, List.sum_nil, Nat.add_zero]
theorem ofBits_of {c n} (h : c < 2 ^ n) {f} (e : ∀ i, i < n → f i = c.testBit i) : ofBits f n = c := by
  apply Nat.eq_of_testBit_eq; intro i
  by_cases l : i < n
  · rw [ofBits_testBit l, e i l]
  · rw [Nat.testBit_lt_two_pow, Nat.testBit_lt_two_pow]
    · exact Nat.lt_of_lt_of_le h (Nat.pow_le_pow_right (by omega) (by omega))
    · exact Nat.lt_of_lt_of_le (ofBits_lt f n) (Nat.pow_le_pow_right (by omega) (by omega))

/-! ### Bitmaps -/
theorem pack_length (l : List Bool) : (pack l).length = (l.length + 7) / 8 := by
  induction h : l.length using Nat.strongRecOn generalizing l with
  | _ n ih =>
    cases l with
    | nil => simp only [List.length_nil] at h; subst h; simp [pack]
    | cons b l =>
      rw [pack, List.length_cons, ih ((b :: l).drop 8).length (by simp at h ⊢; omega) _ rfl]
      simp only [List.length_drop, List.length_cons] at h ⊢; omega
theorem pack_bit (l : List Bool) (i : Nat) : bitAt (pack l) i = l.getD i false := by
  induction h : l.length using Nat.strongRecOn generalizing l i with
  | _ n ih =>
    cases l with
    | nil => simp [pack, bitAt]
    | cons b l =>
      rw [pack]
      by_cases c : i < 8
      · rw [bitAt, show i / 8 = 0 by omega, show i % 8 = i by omega, List.getD_cons_zero, byte_testBit c, sum_range, ofBits_testBit c]
      · have := ih ((b :: l).drop 8).length (by simp at h ⊢; omega) ((b :: l).drop 8) (i - 8) rfl
        rw [bitAt, show i / 8 = (i - 8) / 8 + 1 by omega, List.getD_cons_succ, show i % 8 = (i - 8) % 8 by omega]
        rw [bitAt] at this; rw [this]
        simp only [List.getD_eq_getElem?_getD, List.getElem?_drop]; rw [show 8 + (i - 8) = i by omega]
theorem unpack_eq (n s) : unpack n s = (List.range n).map (bitAt s) := by
  apply List.map_congr_left; intro i _; simp [bitAt, List.getD_eq_getElem?_getD]
theorem unpack_pack (l : List Bool) (r) : unpack l.length (pack l ++ r) = l := by
  rw [unpack_eq]
  apply List.ext_getElem (by simp)
  intro i h h'
  rw [List.getElem_map, List.getElem_range, bitAt_left (by rw [pack_length]; omega), pack_bit]
  simp [List.getD_eq_getElem?_getD, h']

/-! ### Lanes -/
/-- The sum of digits `c 0`, `c 1`, ... of `d` bits. -/
def digitsSum (d : Nat) (c : Nat → Nat) : Nat → Nat
  | 0 => 0
  | n + 1 => digitsSum d c n + c n * 2 ^ (d * n)
theorem digitsSum_lt {d c n} (h : ∀ i, i < n → c i < 2 ^ d) : digitsSum d c n < 2 ^ (d * n) := by
  induction n with
  | zero => simp [digitsSum]
  | succ n ih =>
    have a := ih fun i l => h i (by omega)
    have b := h n (by omega)
    have : (c n + 1) * 2 ^ (d * n) ≤ 2 ^ d * 2 ^ (d * n) := Nat.mul_le_mul_right _ b
    simp only [digitsSum, Nat.mul_succ, Nat.pow_add, Nat.add_mul, Nat.one_mul] at *
    rw [Nat.mul_comm (2 ^ (d * n))]; omega
theorem digitsSum_bit {d c n i m} (h : ∀ i, i < n → c i < 2 ^ d) (hi : i < n) (hm : m < d) : (digitsSum d c n).testBit (d * i + m) = (c i).testBit m := by
  induction n with
  | zero => omega
  | succ n ih =>
    have l := digitsSum_lt (n := n) fun i l => h i (by omega)
    have e : digitsSum d c n + c n * 2 ^ (d * n) = 2 ^ (d * n) * c n + digitsSum d c n := by rw [Nat.mul_comm]; omega
    simp only [digitsSum, e]
    rw [Nat.testBit_two_pow_mul_add _ l]
    by_cases q : i = n
    · subst q; rw [ite_eq_right (by omega)]; congr 1; omega
    · have : d * (i + 1) ≤ d * n := Nat.mul_le_mul_left _ (by omega)
      rw [Nat.mul_succ] at this
      rw [ite_eq_left (by omega), ih (fun i l => h i (by omega)) (by omega)]
theorem lane_eq (w d c l) : lane w d c l = digitsSum d (fun s => c.getD (s * w + l) 0) 8 := by
  simp only [lane, List.range, List.range.loop, List.map_cons, List.map_nil, List.sum_cons, List.sum_nil, digitsSum]; omega
theorem lanes_length (w d c) : (lanes w d c).length = w * d := by simp [lanes]
theorem lanes_bit {w d c j m} (h : ∀ x ∈ c, x < 2 ^ d) (hj : j < 8 * w) (hm : m < d) :
    bitAt (lanes w d c) (8 * ((j / w * d + m) / 8 * w + j % w) + (j / w * d + m) % 8) = (c.getD j 0).testBit m := by
  have w0 : 0 < w := by omega
  have a : j / w < 8 := Nat.div_lt_of_lt_mul (by rwa [Nat.mul_comm])
  generalize hs : j / w * d + m = s
  have b : s < 8 * d := by
    have : (j / w + 1) * d ≤ 8 * d := Nat.mul_le_mul_right _ a
    rw [Nat.add_mul] at this; omega
  have r := Nat.mod_lt j w0
  have k : s / 8 * w + j % w < w * d := by
    have : (s / 8 + 1) * w ≤ d * w := Nat.mul_le_mul_right _ (by omega)
    rw [Nat.add_mul, Nat.mul_comm d] at this; omega
  have g : ∀ i, c.getD i 0 < 2 ^ d := fun i => by
    rw [List.getD_eq_getElem?_getD]
    cases q : c[i]? with
    | none => exact Nat.two_pow_pos d
    | some x => exact h x (List.mem_of_getElem? q)
  rw [bitAt, show (8 * (s / 8 * w + j % w) + s % 8) / 8 = s / 8 * w + j % w by omega, show (8 * (s / 8 * w + j % w) + s % 8) % 8 = s % 8 by omega]
  rw [lanes, List.getD_eq_getElem?_getD, List.getElem?_map, List.getElem?_range k, Option.map_some, Option.getD_some, byte_testBit (by omega)]
  have m1 : (s / 8 * w + j % w) % w = j % w := by rw [Nat.mul_comm, Nat.mul_add_mod, Nat.mod_mod]
  have m2 : (s / 8 * w + j % w) / w = s / 8 := by rw [Nat.mul_comm, Nat.mul_add_div w0, Nat.div_eq_of_lt r, Nat.add_zero]
  rw [m1, m2, Nat.testBit_div_two_pow, lane_eq, show s % 8 + 8 * (s / 8) = d * (j / w) + m by rw [Nat.mul_comm d, hs]; omega]
  rw [digitsSum_bit (fun i _ => g _) a hm]
  congr 2; rw [Nat.mul_comm]; exact Nat.div_add_mod j w

/-! ### Flat codes -/
theorem blocks_length {α β} {f : β → List α} {L} (h : ∀ x, (f x).length = L) (l : List β) : (l.flatMap f).length = l.length * L := by
  induction l with
  | nil => simp
  | cons b l ih => rw [List.flatMap_cons, List.length_append, h, ih, List.length_cons, Nat.add_mul]; omega
theorem blocks_get {α β} {f : β → List α} {L} (h : ∀ x, (f x).length = L) {l : List β} {k i} (hk : k < l.length) (hi : i < L) :
    (l.flatMap f)[k * L + i]? = (f l[k])[i]? := by
  induction l generalizing k with
  | nil => simp at hk
  | cons b l ih =>
    rw [List.flatMap_cons]
    cases k with
    | zero => rw [Nat.zero_mul, Nat.zero_add, List.getElem?_append_left (by rw [h]; exact hi)]; rfl
    | succ k =>
      rw [List.getElem?_append_right (by rw [h, Nat.add_mul]; omega), h, show (k + 1) * L + i - L = k * L + i by rw [Nat.add_mul]; omega]
      exact ih (by simpa using hk)
/-- `n` blocks of lanes. -/
theorem vert_length (w d n) (c : Nat → List Nat) : ((List.range n).flatMap fun i => lanes w d (c i)).length = n * (w * d) := by
  rw [blocks_length (L := w * d) (fun i => lanes_length w d _), List.length_range]
theorem vert_bit {w d n j m} {c : List Nat} (h : ∀ x ∈ c, x < 2 ^ d) (hj : j < 8 * w * n) (hm : m < d) :
    let s := j % (8 * w) / w * d + m
    bitAt ((List.range n).flatMap fun i => lanes w d (c.drop (8 * w * i))) (8 * (j / (8 * w) * (w * d) + s / 8 * w + j % w) + s % 8) = (c.getD j 0).testBit m := by
  intro s
  have w0 : 0 < 8 * w := by rcases Nat.eq_zero_or_pos (8 * w) with e | e <;> simp_all
  have a : j / (8 * w) < n := Nat.div_lt_of_lt_mul hj
  have r := Nat.mod_lt j w0
  have q := lanes_bit (w := w) (c := c.drop (8 * w * (j / (8 * w)))) (fun x h' => h x (List.mem_of_mem_drop h')) r hm
  have e : j % (8 * w) % w = j % w := Nat.mod_mod_of_dvd _ ⟨8, by omega⟩
  rw [e] at q
  have k : s / 8 * w + j % w < w * d := by
    have b : j % (8 * w) / w < 8 := Nat.div_lt_of_lt_mul (by omega)
    have : (j % (8 * w) / w + 1) * d ≤ 8 * d := Nat.mul_le_mul_right _ b
    rw [Nat.add_mul] at this
    have : (s / 8 + 1) * w ≤ d * w := Nat.mul_le_mul_right _ (by omega)
    have := Nat.mod_lt j (show 0 < w by omega)
    rw [Nat.add_mul, Nat.mul_comm d] at *; omega
  rw [bitAt] at q ⊢
  rw [show (8 * (j / (8 * w) * (w * d) + s / 8 * w + j % w) + s % 8) / 8 = j / (8 * w) * (w * d) + (s / 8 * w + j % w) by omega,
    show (8 * (j / (8 * w) * (w * d) + s / 8 * w + j % w) + s % 8) % 8 = s % 8 by omega, List.getD_eq_getElem?_getD,
    blocks_get (L := w * d) (fun i => lanes_length w d _) (by simpa using a) k]
  rw [show (8 * (s / 8 * w + j % w) + s % 8) / 8 = s / 8 * w + j % w by omega, show (8 * (s / 8 * w + j % w) + s % 8) % 8 = s % 8 by omega, List.getD_eq_getElem?_getD] at q
  rw [List.getElem_range, q]
  congr 1
  rw [List.getD_eq_getElem?_getD, List.getElem?_drop, Nat.div_add_mod, ← List.getD_eq_getElem?_getD]
theorem natural_bit {d j m} {c : List Nat} (hj : j < c.length) (hm : m < d) : bitAt (pack (c.flatMap (bitsOf d))) (d * j + m) = (c.getD j 0).testBit m := by
  rw [pack_bit, List.getD_eq_getElem?_getD, Nat.mul_comm, blocks_get (L := d) (fun x => by simp [bitsOf]) hj hm]
  simp [bitsOf, hm, List.getD_eq_getElem?_getD, hj]
theorem natural_length (d) (c : List Nat) : (pack (c.flatMap (bitsOf d))).length = (c.length * d + 7) / 8 := by
  rw [pack_length, blocks_length (L := d) (fun x => by simp [bitsOf])]
theorem flat_length (d) (c : List Nat) : (flat d c).length = (c.length * d + 7) / 8 := by
  unfold flat; dsimp only
  split
  · exact natural_length d c
  · rw [List.length_append, List.length_append, vert_length, vert_length, natural_length]
    simp only [List.length_drop]
    generalize ha : c.length / 512 = a
    generalize hb : (c.length - 512 * a) / 128 = b
    generalize hr : c.length - 512 * a - 128 * b = r
    have : c.length = 512 * a + 128 * b + r := by omega
    rw [this, Nat.add_mul, Nat.add_mul, show 512 * a * d = 8 * (a * (64 * d)) by rw [Nat.mul_assoc 512, Nat.mul_left_comm a]; omega,
      show 128 * b * d = 8 * (b * (16 * d)) by rw [Nat.mul_assoc 128, Nat.mul_left_comm b]; omega]
    omega
theorem flat_bit {d j m} {c : List Nat} (h : ∀ x ∈ c, x < 2 ^ d) (hj : j < c.length) (hm : m < d) (r) : bitAt (flat d c ++ r) (place d c.length j m) = (c.getD j 0).testBit m := by
  have nat : ∀ (c : List Nat) j, j < c.length → d * j + m < 8 * (pack (c.flatMap (bitsOf d))).length := fun c j hj => by
    rw [natural_length]
    have : (j + 1) * d ≤ c.length * d := Nat.mul_le_mul_right _ hj
    rw [Nat.add_mul, Nat.mul_comm j] at this; omega
  have vert : ∀ w j n, j < 8 * w * n → 8 * (j / (8 * w) * (w * d) + (j % (8 * w) / w * d + m) / 8 * w + j % w) + (j % (8 * w) / w * d + m) % 8 < 8 * (n * (w * d)) := fun w j n hj => by
    have w0 : 0 < 8 * w := by rcases Nat.eq_zero_or_pos (8 * w) with e | e <;> simp_all
    have a : j / (8 * w) < n := Nat.div_lt_of_lt_mul hj
    have b : j % (8 * w) / w < 8 := Nat.div_lt_of_lt_mul (by have := Nat.mod_lt j w0; omega)
    have e : (j % (8 * w) / w + 1) * d ≤ 8 * d := Nat.mul_le_mul_right _ b
    rw [Nat.add_mul] at e
    generalize hs : j % (8 * w) / w * d + m = s
    have f : (s / 8 + 1) * w ≤ d * w := Nat.mul_le_mul_right _ (by omega)
    have g := Nat.mod_lt j (show 0 < w by omega)
    have i : (j / (8 * w) + 1) * (w * d) ≤ n * (w * d) := Nat.mul_le_mul_right _ a
    rw [Nat.add_mul, Nat.mul_comm d] at f; rw [Nat.add_mul] at i; omega
  unfold place flat; dsimp only
  split
  · rename_i e; subst e
    rw [bitAt_left (nat c j hj), natural_bit hj hm]
  · generalize ha : c.length / 512 = a
    simp only [List.length_drop]
    generalize hb : (c.length - 512 * a) / 128 = b
    have l1 := vert_length 64 d a fun i => c.drop (512 * i)
    have l2 := vert_length 16 d b fun i => (c.drop (512 * a)).drop (128 * i)
    split
    · rw [List.append_assoc, List.append_assoc, bitAt_left (by rw [l1]; exact vert 64 j a (by omega))]
      exact vert_bit (w := 64) h (by omega) hm
    · split
      · have q := vert_bit (w := 16) (n := b) (c := c.drop (512 * a)) (j := j - 512 * a) (fun x h' => h x (List.mem_of_mem_drop h')) (by omega) hm
        have p : 512 * a / 8 * d = a * (64 * d) := by rw [show 512 * a / 8 = a * 64 by omega, Nat.mul_assoc]
        rw [p, List.append_assoc, List.append_assoc, ← l1, bitAt_right, bitAt_left (by rw [l2]; exact vert 16 _ b (by omega))]
        refine Eq.trans q ?_
        rw [List.getD_eq_getElem?_getD, List.getElem?_drop, show 512 * a + (j - 512 * a) = j by omega, ← List.getD_eq_getElem?_getD]
      · have lt : j - 512 * a - 128 * b < ((c.drop (512 * a)).drop (128 * b)).length := by simp only [List.length_drop]; omega
        have p : (512 * a + 128 * b) / 8 * d = a * (64 * d) + b * (16 * d) := by
          rw [show (512 * a + 128 * b) / 8 = a * 64 + b * 16 by omega, Nat.add_mul, Nat.mul_assoc, Nat.mul_assoc]
        rw [p, Nat.mul_comm (j - 512 * a - 128 * b), Nat.add_assoc, List.append_assoc, ← l1, ← l2, ← List.length_append, bitAt_right, bitAt_left (nat _ _ lt), natural_bit lt hm]
        congr 1
        simp only [List.getD_eq_getElem?_getD, List.getElem?_drop]; rw [show 512 * a + (128 * b + (j - 512 * a - 128 * b)) = j by omega]
theorem unflat_flat {d} {c : List Nat} (h : ∀ x ∈ c, x < 2 ^ d) (r) : unflat d c.length (flat d c ++ r) = c := by
  apply List.ext_getElem (by simp [unflat])
  intro j hj hj'
  have e : ∀ s : List Byte, ∀ i, (if (s.toArray.getD (i / 8) 0).toNat.testBit (i % 8) then 1 else 0) = if bitAt s i then 1 else 0 := fun s i => by
    simp [bitAt, List.getD_eq_getElem?_getD]
  simp only [unflat, List.getElem_map, List.getElem_range]
  have q : ∀ s : List Byte, ((List.range d).map fun m => if (s.toArray.getD (place d c.length j m / 8) 0).toNat.testBit (place d c.length j m % 8) then 2 ^ m else 0).sum =
      ofBits (fun m => bitAt s (place d c.length j m)) d := fun s => by
    rw [← sum_range]; congr 1; apply List.map_congr_left; intro m _; simp [bitAt, List.getD_eq_getElem?_getD]
  rw [q]
  apply ofBits_of (h _ (List.getElem_mem _))
  intro m hm
  rw [flat_bit h hj' hm]; simp [List.getD_eq_getElem?_getD, hj']
end Minlz.Fmt
