import Minlz.Spec.Count
import Minlz.Simd.Env
/-! Sums of bytes in the lanes of vector registers. A vector is a function from the index of a byte. -/
namespace Minlz.Simd
open Minlz.Asm

theorem total_eq (g : Nat → Nat) (f : Nat → Byte) (n : Nat) : total g f n = sum (fun i => g (f i).toNat) n := by
  induction n with
  | zero => rfl
  | succ n ih => rw [total, sum, ih]
theorem sum_congr {g h : Nat → Nat} : ∀ {n : Nat}, (∀ i, i < n → g i = h i) → sum g n = sum h n
  | 0, _ => rfl
  | n + 1, e => by rw [sum, sum, sum_congr fun i hi => e i (by omega), e n (by omega)]
theorem sum_add (h : Nat → Nat) (m n : Nat) : sum h (m + n) = sum h m + sum (fun i => h (m + i)) n := by
  induction n with
  | zero => rfl
  | succ n ih => rw [← Nat.add_assoc, sum, ih, sum]; omega
theorem sum_plus (g h : Nat → Nat) (n : Nat) : sum (fun i => g i + h i) n = sum g n + sum h n := by
  induction n with
  | zero => rfl
  | succ n ih => simp only [sum, ih]; omega
theorem sum_mul (h : Nat → Nat) (k n : Nat) : sum (fun i => h i * k) n = sum h n * k := by
  induction n with
  | zero => simp [sum]
  | succ n ih => simp only [sum, ih, Nat.add_mul]
theorem sum_le {h : Nat → Nat} {b : Nat} : ∀ {n : Nat}, (∀ i, i < n → h i ≤ b) → sum h n ≤ n * b
  | 0, _ => by simp [sum]
  | n + 1, e => by have := sum_le (n := n) fun i hi => e i (by omega); have := e n (by omega); rw [sum, Nat.succ_mul]; omega
theorem le_sum {h : Nat → Nat} : ∀ {n i : Nat}, i < n → h i ≤ sum h n
  | n + 1, i, hi => by
    rw [sum]
    rcases Nat.lt_succ_iff_lt_or_eq.1 hi with l | rfl
    · have := le_sum (h := h) l; omega
    · omega
/-- In rows of `k`. -/
theorem sum_rows (h : Nat → Nat) (k n : Nat) : sum h (k * n) = sum (fun i => sum (fun j => h (k * i + j)) k) n := by
  induction n with
  | zero => rfl
  | succ n ih => rw [Nat.mul_succ, sum_add, ih, sum]

/-- The sum of `n` lanes. -/
def tot (k n : Nat) (x : Nat → Byte) : Nat := sum (lane k x) n

theorem lane_lanes {k : Nat} {g : Nat → Nat} {i : Nat} (hk : 0 < k) (h : g i < 256 ^ k) : lane k (lanes k g) i = g i := by
  rw [lane, le_of (v := g i) fun j hj => ?_, Nat.mod_eq_of_lt h]
  rw [lanes, Nat.mul_add_div hk, Nat.div_eq_of_lt hj, Nat.mul_add_mod, Nat.mod_eq_of_lt hj, Nat.add_zero]
theorem lane_one (x : Nat → Byte) (i : Nat) : lane 1 x i = (x i).toNat := by simp [lane, le]
theorem lane_two (x : Nat → Byte) (i : Nat) : lane 2 x i = (x (2 * i)).toNat + 256 * (x (2 * i + 1)).toNat := by simp [lane, le]

/-- `VPADDQ`: if no sum is too large, the sums add up. -/
theorem tot_add {k n : Nat} {x y : Nat → Byte} (hk : 0 < k) (h : ∀ i, i < n → lane k x i + lane k y i < 256 ^ k) :
    tot k n (lanes k fun i => lane k x i + lane k y i) = tot k n x + tot k n y := by
  have e : ∀ i, i < n → lane k (lanes k fun i => lane k x i + lane k y i) i = lane k x i + lane k y i := fun i hi =>
    lane_lanes (g := fun i => lane k x i + lane k y i) hk (h i hi)
  rw [tot, sum_congr e, sum_plus]; rfl
/-- `VPSADBW` with zero: each lane of 8 bytes has the sum of its bytes. -/
theorem tot_sad {n : Nat} {x : Nat → Byte} : tot 8 n (lanes 8 fun i => sum (fun j => (x (8 * i + j)).toNat) 8) = sum (fun j => (x j).toNat) (8 * n) := by
  rw [tot, sum_rows]
  refine sum_congr fun i _ => lane_lanes (by decide) ?_
  have := sum_le (h := fun j => (x (8 * i + j)).toNat) (b := 255) (n := 8) fun j _ => by have := (x (8 * i + j)).isLt; omega
  omega
/-- `UADDW` and `UADDW2`: the low and then the high 8 bytes of `y` go to the lanes of 2 bytes of `x`. -/
theorem tot_wide {x y : Nat → Byte} {b : Nat} (hx : ∀ i, i < 8 → lane 2 x i ≤ b) (hb : b + 510 < 65536) :
    let z := lanes 2 fun i => lane 2 (lanes 2 fun i => lane 2 x i + (y i).toNat) i + (y (8 + i)).toNat
    tot 2 8 z = tot 2 8 x + sum (fun j => (y j).toNat) 16 ∧ ∀ i, i < 8 → lane 2 z i ≤ b + 510 := by
  have a : ∀ i, i < 8 → lane 2 (lanes 2 fun i => lane 2 x i + (y i).toNat) i = lane 2 x i + (y i).toNat := fun i hi =>
    lane_lanes (by decide) (by have := hx i hi; have := (y i).isLt; omega)
  have c : ∀ i, i < 8 → lane 2 (lanes 2 fun i => lane 2 (lanes 2 fun i => lane 2 x i + (y i).toNat) i + (y (8 + i)).toNat) i =
      lane 2 x i + (y i).toNat + (y (8 + i)).toNat := fun i hi => by
    rw [lane_lanes (by decide) (by rw [a i hi]; have := hx i hi; have := (y i).isLt; have := (y (8 + i)).isLt; omega), a i hi]
  refine ⟨?_, fun i hi => by rw [c i hi]; have := hx i hi; have := (y i).isLt; have := (y (8 + i)).isLt; omega⟩
  rw [tot, sum_congr c, sum_plus, sum_plus, show (16 : Nat) = 8 + 8 from rfl, sum_add, Nat.add_assoc]; rfl

/-! ### What one byte of a stream adds -/
/-- `VPSRLW` by `k`. -/
def srlw (k : Nat) (x : Nat → Byte) : Nat → Byte := lanes 2 fun i => lane 2 x i / 2 ^ k
/-- The low bits of a byte are the high bits it had: the bits from the byte above are higher. -/
theorem srlw_byte {k : Nat} (hk : k = 2 ∨ k = 3 ∨ k = 5) (x : Nat → Byte) (j : Nat) : (srlw k x j).toNat % 2 ^ (8 - k) = (x j).toNat / 2 ^ k := by
  have h0 := (x (2 * (j / 2))).isLt; have h1 := (x (2 * (j / 2) + 1)).isLt
  rw [srlw, lanes, lane_two, byteOf, BitVec.toNat_ofNat]
  rcases (show j % 2 = 0 ∨ j % 2 = 1 by omega) with e | e
  · have : x j = x (2 * (j / 2)) := by congr 1; omega
    rw [this, e]; rcases hk with rfl | rfl | rfl <;> simp only [Nat.pow_zero, Nat.div_one] <;> omega
  · have : x j = x (2 * (j / 2) + 1) := by congr 1; omega
    rw [this, e]; rcases hk with rfl | rfl | rfl <;> simp only [Nat.pow_one] <;> omega
/-- A mask of low bits. -/
theorem and_low {a : Byte} {n m : Nat} (hm : m = 2 ^ n - 1) (hn : n ≤ 8) : (a &&& BitVec.ofNat 8 m).toNat = a.toNat % 2 ^ n := by
  have : 2 ^ n ≤ 2 ^ 8 := Nat.pow_le_pow_right (by decide) hn
  rw [BitVec.toNat_and, BitVec.toNat_ofNat, Nat.mod_eq_of_lt (by omega), hm, Nat.and_two_pow_sub_one_eq_mod]
theorem quarter_byte (x : Nat → Byte) (j : Nat) : (srlw 2 x j &&& 0x3f#8).toNat = (x j).toNat / 4 := by
  rw [show (0x3f#8) = BitVec.ofNat 8 63 from rfl, and_low (n := 6) rfl (by decide)]; exact srlw_byte (.inl rfl) x j
theorem eighth_byte (x : Nat → Byte) (j : Nat) : (srlw 3 x j &&& 0x1f#8).toNat = (x j).toNat / 8 := by
  rw [show (0x1f#8) = BitVec.ofNat 8 31 from rfl, and_low (n := 5) rfl (by decide)]; exact srlw_byte (.inr (.inl rfl)) x j
/-- Twice whether there are literals, whether the offset is a repeat. -/
theorem lit_byte (b : Byte) : (b &&& 2#8).toNat = b.toNat / 2 % 2 * 2 := by revert b; decide +kernel
theorem rep_byte (b : Byte) : (b &&& 1#8).toNat = b.toNat % 2 := by rw [show (1#8) = BitVec.ofNat 8 1 from rfl, and_low (n := 1) rfl (by decide)]
/-- Bits 7 and 2 of a token. Up to 135 both are set only in those with length code 33. -/
theorem esc_byte (x : Nat → Byte) (j : Nat) (h : (x j).toNat ≤ 135) : (srlw 5 x j &&& x j &&& 4#8).toNat = one (· / 4 = 33) (x j).toNat * 4 := by
  have a := srlw_byte (k := 5) (.inr (.inr rfl)) x j
  have e : srlw 5 x j &&& x j &&& 4#8 = (srlw 5 x j &&& 7#8) &&& x j &&& 4#8 := by
    apply BitVec.eq_of_getLsbD_eq; intro i hi
    simp only [BitVec.getLsbD_and]
    have : ∀ i : Fin 8, (4#8).getLsbD i = ((7#8).getLsbD i && (4#8).getLsbD i) := by decide
    have := this ⟨i, hi⟩; dsimp only at this
    rw [this]; cases (srlw 5 x j).getLsbD i <;> cases (x j).getLsbD i <;> cases (7#8).getLsbD i <;> cases (4#8).getLsbD i <;> rfl
  have q : srlw 5 x j &&& 7#8 = BitVec.ofNat 8 ((x j).toNat / 32) := by
    apply BitVec.eq_of_toNat_eq
    rw [show (7#8) = BitVec.ofNat 8 7 from rfl, and_low (n := 3) rfl (by decide), BitVec.toNat_ofNat]
    have := (x j).isLt; simp only [show 8 - 5 = 3 from rfl, show 2 ^ 5 = 32 from rfl] at a; omega
  rw [e, q]
  generalize x j = b at h; revert b; decide +kernel

/-! ### Limits -/
theorem tok_min (b : Byte) : (if b.toNat < 135 then b else 135#8) = b ↔ b.toNat ≤ 135 := by revert b; decide +kernel
/-- `VPMAXUB` and `VPMINUB` leave what is from `l` to `h`. -/
theorem clamp_byte {l h : Nat} (hl : l ≤ h) (b : Byte) : min (max b.toNat l) h = b.toNat ↔ l ≤ b.toNat ∧ b.toNat ≤ h := by omega
/-- 0 wraps to 255. -/
theorem wrap_byte {h : Nat} (hh : h < 255) (b : Byte) : (b - 1#8).toNat ≤ h ↔ 1 ≤ b.toNat ∧ b.toNat ≤ h + 1 := by
  have := b.isLt; rw [BitVec.toNat_sub]; simp only [BitVec.toNat_ofNat]; omega

/-! ### The raw bits of a symbol -/
theorem bits_byte (b : Byte) : symBits b.toNat = b.toNat / 8 - 1 := by
  have : ∀ b : Byte, symBits b.toNat = b.toNat / 8 - 1 := by decide +kernel
  exact this b
/-- How AVX2 counts them: the sum of `s / 8`, less the number of symbols, and one more for each that is below 8. -/
theorem bits_sum (f : Nat → Byte) (n : Nat) : total symBits f n + n = total (· / 8) f n + total (one (· / 8 = 0)) f n := by
  induction n with
  | zero => rfl
  | succ n ih => simp only [total, bits_byte, one, decide_eq_true_eq]; split <;> omega
/-- How NEON does: the sum of the larger of `s / 8` and 1. -/
theorem bits_max (f : Nat → Byte) (n : Nat) : total symBits f n + n = total (fun s => max (s / 8) 1) f n := by
  induction n with
  | zero => rfl
  | succ n ih => simp only [total, bits_byte]; omega

/-! ### The steps of the counting loops -/
theorem lane_congr {k i i' : Nat} {x y : Nat → Byte} (h : ∀ j, j < k → x (k * i + j) = y (k * i' + j)) : lane k x i = lane k y i' := le_congr h
theorem lane_lt (k : Nat) (x : Nat → Byte) (i : Nat) : lane k x i < 256 ^ k := le_lt ..
theorem tot_congr {k n : Nat} {x y : Nat → Byte} (h : ∀ j, j < k * n → x j = y j) : tot k n x = tot k n y :=
  sum_congr fun i hi => lane_congr fun j hj => h _ (by have := Nat.mul_le_mul_left k (show i + 1 ≤ n from hi); rw [Nat.mul_succ] at this; omega)
/-- The count so far, with 32 more bytes. -/
theorem total_more (g : Nat → Nat) (f : Nat → Byte) (n k : Nat) : total g f (n + k) = total g f n + sum (fun j => g (f (n + j)).toNat) k := by
  rw [total_eq, total_eq, sum_add]
theorem total_le {g : Nat → Nat} {f : Nat → Byte} {b : Nat} (h : ∀ x, x < 256 → g x ≤ b) (n : Nat) : total g f n ≤ n * b := by
  rw [total_eq]; exact sum_le fun i _ => h _ (f i).isLt
/-- `VPSADBW` with zeros and `VPADDQ`: the bytes of `x` are added to a sum. -/
theorem acc {y x z : Nat → Byte} {g : Nat → Nat} {S : Nat} (h : tot 8 4 y = S) (hz : ∀ j, j < 32 → z j = 0) (e : ∀ j, j < 32 → (x j).toNat = g j) (b : S + 8160 < W64) :
    tot 8 4 (fun j => if j < 32 then Vop.op y (fun j => if j < 32 then Vop.op x z .sad j else 0) .addq j else 0) = S + sum g 32 := by
  have a : tot 8 4 (fun j => if j < 32 then Vop.op x z .sad j else 0) = sum g 32 := by
    rw [tot_congr (y := lanes 8 fun i => sum (fun j => (x (8 * i + j)).toNat) 8) fun j hj => ?_, tot_sad]
    · exact sum_congr e
    · rw [ite_eq_left hj]; simp only [Vop.op, lanes]; congr 1
      exact sum_congr fun i hi => by rw [hz _ (by omega)]; simp
  have c := sum_le (h := g) (b := 255) (n := 32) fun j hj => by rw [← e j hj]; have := (x j).isLt; omega
  generalize (fun j => if j < 32 then Vop.op x z .sad j else 0) = u at a ⊢
  rw [tot_congr (y := lanes 8 fun i => lane 8 y i + lane 8 u i) fun j hj => by rw [ite_eq_left hj]; rfl, tot_add (by decide) fun i hi => ?_, h, a]
  have p := le_sum (h := lane 8 y) hi; have q := le_sum (h := lane 8 u) hi
  simp only [tot] at h a; omega
/-- The sum of the four lanes, as the AVX2 code makes it: `a` is the high half, `b` that and the low one, and `c` is `b` the other way round. -/
theorem four {y : Nat → Byte} (h : tot 8 4 y < W64) :
    let a : Nat → Byte := fun j => if j < 16 then y (16 + j) else 0
    let b : Nat → Byte := fun j => if j < 16 then Vop.op y a .addq j else 0
    let c : Nat → Byte := fun j => if j < 16 then b ((j + 8) % 16) else 0
    le (fun j => if j < 16 then Vop.op b c .addq j else 0) 0 8 = tot 8 4 y := by
  intro a b c
  simp only [tot, sum] at h ⊢
  have ha : ∀ i, i < 2 → lane 8 a i = lane 8 y (2 + i) := fun i hi => lane_congr fun j hj => by dsimp only [a]; rw [ite_eq_left (by omega)]; congr 1; omega
  have hb : ∀ i, i < 2 → lane 8 b i = lane 8 y i + lane 8 y (2 + i) := fun i hi => by
    have e : lane 8 b i = lane 8 (lanes 8 fun i => lane 8 y i + lane 8 a i) i := lane_congr fun j hj => by dsimp only [b]; rw [ite_eq_left (by omega)]; rfl
    rw [e, lane_lanes (by decide)]
    · rw [ha i hi]
    · rw [ha i hi]; rcases (show i = 0 ∨ i = 1 by omega) with rfl | rfl <;> simp only [Nat.add_zero, Nat.reduceAdd, Nat.reducePow] at * <;> omega
  have hc : lane 8 c 0 = lane 8 b 1 := lane_congr fun j hj => by dsimp only [c]; rw [ite_eq_left (by omega)]; congr 1; omega
  have e : ∀ x : Nat → Byte, le x 0 8 = lane 8 x 0 := fun _ => rfl
  rw [e]
  have r : lane 8 (fun j => if j < 16 then Vop.op b c .addq j else 0) 0 = lane 8 (lanes 8 fun i => lane 8 b i + lane 8 c i) 0 := lane_congr fun j hj => by rw [ite_eq_left (by omega)]; rfl
  rw [r, lane_lanes (by decide)]
  · rw [hc, hb 0 (by decide), hb 1 (by decide)]; simp only [Nat.add_zero, Nat.reduceAdd]; omega
  · rw [hc, hb 0 (by decide), hb 1 (by decide)]; simp only [Nat.add_zero, Nat.reduceAdd, Nat.reducePow]; omega

/-- Byte `j` of `y` is 255 if `P` holds for all the bytes in place `j` so far, and otherwise 0. -/
def Flag (P : Nat → Prop) (y : Nat → Byte) (i : Nat) : Prop := ∀ j, j < 32 → (y j = 255 ∧ ∀ r, r < i → P (32 * r + j)) ∨ (y j = 0 ∧ ∃ r, r < i ∧ ¬ P (32 * r + j))
theorem Flag.step {P : Nat → Prop} {y x : Nat → Byte} {i : Nat} (h : Flag P y i) (e : ∀ j, j < 32 → (P (32 * i + j) → x j = 255) ∧ (¬ P (32 * i + j) → x j = 0)) :
    Flag P (fun j => if j < 32 then Vop.op y x .and j else 0) (i + 1) := by
  intro j hj
  dsimp only; rw [ite_eq_left hj]; simp only [Vop.op]
  rcases h j hj with ⟨a, b⟩ | ⟨a, r, b, c⟩
  · by_cases p : P (32 * i + j)
    · refine .inl ⟨by rw [a, (e j hj).1 p]; rfl, fun r hr => ?_⟩
      rcases Nat.lt_succ_iff_lt_or_eq.1 hr with l | rfl
      · exact b r l
      · exact p
    · exact .inr ⟨by rw [(e j hj).2 p]; exact BitVec.and_zero, i, by omega, p⟩
  · exact .inr ⟨by rw [a]; exact BitVec.zero_and, r, by omega, c⟩
theorem Flag.congr {P : Nat → Prop} {y z : Nat → Byte} {i : Nat} (h : Flag P y i) (e : ∀ j, j < 32 → z j = y j) : Flag P z i := fun j hj => by rw [e j hj]; exact h j hj
theorem Flag.lt {P : Nat → Prop} {y : Nat → Byte} {i : Nat} (_ : Flag P y i) : sum (fun j => (y j).toNat / 128 * 2 ^ j) 32 < 4294967296 := by
  have key : ∀ n, sum (fun j => (y j).toNat / 128 * 2 ^ j) n < 2 ^ n := by
    intro n
    induction n with
    | zero => exact Nat.zero_lt_one
    | succ n ih =>
      have b := (y n).isLt
      rw [sum, Nat.pow_succ]
      have := Nat.mul_le_mul_right (2 ^ n) (show (y n).toNat / 128 ≤ 1 by omega)
      omega
  exact key 32
/-- The top bits are all set only if there is no byte for which `P` does not hold. -/
theorem Flag.all {P : Nat → Prop} {y : Nat → Byte} {i : Nat} (h : Flag P y i) : sum (fun j => (y j).toNat / 128 * 2 ^ j) 32 = 4294967295 ↔ ∀ k, k < 32 * i → P k := by
  have key : ∀ n, sum (fun j => (y j).toNat / 128 * 2 ^ j) n + 1 ≤ 2 ^ n ∧ (sum (fun j => (y j).toNat / 128 * 2 ^ j) n + 1 = 2 ^ n ↔ ∀ j, j < n → (y j).toNat / 128 = 1) := by
    intro n
    induction n with
    | zero => exact ⟨Nat.le_refl _, fun _ j hj => absurd hj (by omega), fun _ => rfl⟩
    | succ n ih =>
      have b := (y n).isLt
      rw [sum, Nat.pow_succ]
      rcases (show (y n).toNat / 128 = 0 ∨ (y n).toNat / 128 = 1 by omega) with e | e
      · rw [e]; have p := Nat.pow_pos (n := n) (show 0 < 2 by decide)
        exact ⟨by omega, fun q => by omega, fun q => by have := q n (by omega); omega⟩
      · rw [e]
        refine ⟨by omega, fun q j hj => ?_, fun q => ?_⟩
        · rcases Nat.lt_succ_iff_lt_or_eq.1 hj with l | rfl
          · exact ih.2.1 (by omega) j l
          · exact e
        · have := ih.2.2 fun j hj => q j (by omega); omega
  have k32 := (key 32).2
  constructor
  · intro q k hk
    have := k32.1 (by omega) (k % 32) (by omega)
    rcases h (k % 32) (by omega) with ⟨_, b⟩ | ⟨a, _⟩
    · have := b (k / 32) (by omega); rwa [show 32 * (k / 32) + k % 32 = k by omega] at this
    · rw [a] at this; exact absurd this (by decide)
  · intro q
    have := k32.2 fun j hj => by
      rcases h j hj with ⟨a, _⟩ | ⟨_, r, b, c⟩
      · rw [a]; rfl
      · exact absurd (q _ (by omega)) c
    omega

/-- What a proof about the function on the proof's machine has to show of its last state: the first result is in the result's slot, and the
others are in the additional buffer. -/
def Count.Post (x : Form) (g : Fn) (W : World) (f : Nat → Byte) (n : Nat) (t : St) : Prop :=
  Counts x f n (fun | 0 => t.rt | k + 1 => le t.m (W.xlo + 8 * k) 8) (le t.m (W.xlo + 8 * (g.outs x - 1)) 1) g


/-! ### What the proofs of both architectures share -/
namespace Count
/-- `n` bytes to read at `B`, and `K` bytes for the results after the first one. -/
structure Env (W : World) (B n K : Nat) : Prop where
  pos : 0 < n
  top : B + n < 281474976710656
  slo : W.slo = B
  shi : W.shi = B + n
  a0 : W.args 0 = B
  a1 : W.args 1 = n
  res : W.xhi = W.xlo + K

/-- What only the vector registers have changed of. -/
structure Same (s t : St) : Prop where
  r : ∀ r, t.get r = s.get r
  m : t.m = s.m
  rt : t.rt = s.rt

/-- An instruction that needs nothing and changes only registers. -/
macro "xv" : tactic => `(tactic| (refine Run.i trivial ?_; run_next))
/-- `xv`, after which what is known of the vector registers is found by their numbers. -/
macro "xw" : tactic => `(tactic| (xv; try simp only [Fin.isValue, Fin.reduceEq, ite_true, ite_false]))
/-- A store of a result. -/
macro "xo" h:ident : tactic => `(tactic| (refine Run.i (by dsimp only [ok, World.More]; rw [$h:ident]; omega) ?_; run_next))

theorem le_put1 {m : Nat → Byte} {a v : Nat} : le (put m a 1 (byteOf v)) a 1 = v % 256 := le_put
theorem le_off {m : Nat → Byte} {a w k n : Nat} {v : Nat → Byte} (h : k + n ≤ a ∨ a + w ≤ k) : le (put m a w v) k n = le m k n :=
  le_congr fun j hj => by simp only [put]; rw [ite_eq_right (by omega)]
theorem le_put8 {m : Nat → Byte} {a v : Nat} (h : v < W64) : le (put m a 8 (byteOf v)) a 8 = v := le_put.trans (Nat.mod_eq_of_lt h)

/-- The length code of a token that copies an entry of the phrase book. -/
abbrev entCode (t : Nat) : Nat := if 136 ≤ t then t / 4 else 0
/-- `g` of each byte is at most 255, so that a sum has room in 64 bits. -/
theorem room (g : Nat → Nat) (f : Nat → Byte) (h : ∀ b : Byte, g b.toNat ≤ 255) (n : Nat) : total g f n ≤ n * 255 := by
  rw [total_eq]; exact sum_le fun i _ => h _
theorem twice (f : Nat → Byte) (n : Nat) : total (· / 2 % 2 * 2) f n = 2 * total (one (· / 2 % 2 = 1)) f n := by
  induction n with
  | zero => rfl
  | succ n ih => simp only [total, ih, one, decide_eq_true_eq]; split <;> omega
theorem odds (f : Nat → Byte) (n : Nat) : total (· % 2) f n = total (one (· % 2 = 1)) f n := by
  induction n with
  | zero => rfl
  | succ n ih => simp only [total, ih, one, decide_eq_true_eq]; split <;> omega
/-- An operation either has a new offset or repeats one. -/
theorem evens (f : Nat → Byte) (n : Nat) : total (one (· % 2 = 0)) f n + total (one (· % 2 = 1)) f n = n := by
  induction n with
  | zero => rfl
  | succ n ih => simp only [total, one, decide_eq_true_eq] at *; split <;> split <;> omega
theorem mono {Lab : Type} {code : Lab → List (Ln Lab)} {P P' : St → Prop} (hp : ∀ t, P t → P' t) {c s} (h : Run code W P c s) : Run code W P' c s := by
  induction h with
  | ret h => exact .ret (hp _ h)
  | i o _ ih => exact .i o ih
  | jmp _ ih => exact .jmp ih
  | taken o _ ih => exact .taken o ih
  | not o _ ih => exact .not o ih

end Count

/-! ### NEON: a block of up to 126 rows of 16 bytes
`f` is the stream, of which `a` rows come before the block, and `g` is what a byte counts for. -/
section Rows
variable {f q : Nat → Byte} {g : Nat → Nat} {a i c : Nat} {x y z : Nat → Byte}
/-- Lanes of 2 bytes have the count of the first `i` rows of the block. -/
def Wide (g : Nat → Nat) (f : Nat → Byte) (a i : Nat) (y : Nat → Byte) : Prop :=
  tot 2 8 y + total g f (16 * a) = total g f (16 * (a + i)) ∧ ∀ k, k < 8 → lane 2 y k ≤ 510 * i
/-- So have the bytes, each row having added `c` at most. -/
def Narrow (g : Nat → Nat) (c : Nat) (f : Nat → Byte) (a i : Nat) (y : Nat → Byte) : Prop :=
  sum (fun j => (y j).toNat) 16 + total g f (16 * a) = total g f (16 * (a + i)) ∧ ∀ j, j < 16 → (y j).toNat ≤ c * i
theorem sum_zero {h : Nat → Nat} : ∀ {n : Nat}, (∀ i, i < n → h i = 0) → sum h n = 0
  | 0, _ => rfl
  | n + 1, e => by rw [sum, sum_zero fun i hi => e i (by omega), e n (by omega)]
theorem Wide.zero (h : ∀ j, j < 16 → y j = 0) : Wide g f a 0 y := by
  have e : ∀ k, k < 8 → lane 2 y k = 0 := fun k hk => by rw [lane_two, h _ (by omega), h _ (by omega)]; rfl
  exact ⟨by rw [tot, sum_zero e]; simp, fun k hk => by rw [e k hk]; omega⟩
theorem Narrow.zero (h : ∀ j, j < 16 → y j = 0) : Narrow g c f a 0 y :=
  ⟨by rw [sum_zero fun j hj => by rw [h j hj]; rfl]; simp, fun j hj => by rw [h j hj]; exact Nat.zero_le _⟩
theorem Wide.step (h : Wide g f a i y) (e : ∀ j, j < 16 → (x j).toNat = g (f (16 * (a + i) + j)).toNat) (hi : i < 127) :
    Wide g f a (i + 1) (fun j => if j < 16 then Vop.op (fun j => if j < 16 then Vop.op y x .addwl j else 0) x .addwh j else 0) := by
  obtain ⟨p, q⟩ := tot_wide (x := y) (y := x) (b := 510 * i) h.2 (by omega)
  have k : ∀ j, j < 16 → (fun j => if j < 16 then Vop.op (fun j => if j < 16 then Vop.op y x .addwl j else 0) x .addwh j else 0) j =
      lanes 2 (fun i => lane 2 (lanes 2 fun i => lane 2 y i + (x i).toNat) i + (x (8 + i)).toNat) j := fun j hj => by
    dsimp only; rw [ite_eq_left hj]
    exact congrArg (fun u => byteOf (u + (x (8 + j / 2)).toNat) (j % 2)) (lane_congr fun r hr => ite_eq_left (by omega))
  refine ⟨?_, fun r hr => ?_⟩
  · rw [tot_congr k, p, show 16 * (a + (i + 1)) = 16 * (a + i) + 16 by omega, total_more, ← sum_congr e, ← h.1]; omega
  · rw [lane_congr (y := lanes 2 fun i => lane 2 (lanes 2 fun i => lane 2 y i + (x i).toNat) i + (x (8 + i)).toNat) (i' := r) fun j hj => k _ (by omega)]
    have := q r hr; omega
theorem Narrow.step (h : Narrow g c f a i y) (e : ∀ j, j < 16 → (z j).toNat = (y j).toNat + g (f (16 * (a + i) + j)).toNat) (hg : ∀ b : Byte, g b.toNat ≤ c) : Narrow g c f a (i + 1) z := by
  refine ⟨?_, fun j hj => ?_⟩
  · rw [sum_congr e, sum_plus, show 16 * (a + (i + 1)) = 16 * (a + i) + 16 by omega, total_more, ← h.1]; omega
  · rw [e j hj, Nat.mul_succ]; have := h.2 j hj; have := hg (f (16 * (a + i) + j)); omega
theorem add_byte {a b : Byte} (h : a.toNat + b.toNat < 256) : (a + b).toNat = a.toNat + b.toNat := by rw [BitVec.toNat_add]; exact Nat.mod_eq_of_lt h
/-- A mask that is subtracted adds 1. -/
theorem sub_mask {a : Byte} {p : Prop} [Decidable p] (h : a.toNat < 255) : (a - (if p then (255 : Byte) else 0)).toNat = a.toNat + if p then 1 else 0 := by
  split
  · rw [BitVec.toNat_sub, show (255 : Byte).toNat = 255 from rfl]; omega
  · simp
/-- `UADDLV`, and the move of its result to a register. -/
theorem Wide.out (h : Wide g f a i y) (hi : i ≤ 127) : lane 4 (fun j => if j < 2 * 2 then byteOf (sum (lane 2 y) (16 / 2)) j else 0) 0 + total g f (16 * a) = total g f (16 * (a + i)) := by
  have b := sum_le (h := lane 2 y) (n := 8) h.2
  rw [← h.1, lane, le_of (v := tot 2 8 y) fun j hj => by rw [Nat.mul_zero, Nat.zero_add, ite_eq_left (show j < 2 * 2 by omega)]; rfl]
  rw [show tot 2 8 y % 256 ^ 4 = tot 2 8 y from Nat.mod_eq_of_lt (Nat.lt_of_le_of_lt b (by omega))]
theorem Narrow.out (h : Narrow g c f a i y) (hi : c * i ≤ 255) : lane 2 (fun j => if j < 2 * 1 then byteOf (sum (lane 1 y) (16 / 1)) j else 0) 0 + total g f (16 * a) = total g f (16 * (a + i)) := by
  have b := sum_le (h := fun j => (y j).toNat) (n := 16) h.2
  have e : sum (lane 1 y) (16 / 1) = sum (fun j => (y j).toNat) 16 := sum_congr fun j _ => lane_one y j
  rw [← h.1, e, lane, le_of (v := sum (fun j => (y j).toNat) 16) fun j hj => by rw [Nat.mul_zero, Nat.zero_add, ite_eq_left (show j < 2 * 1 by omega)]]
  rw [Nat.mod_eq_of_lt (Nat.lt_of_le_of_lt b (by omega))]

/-- Byte `j` of `y` is the largest one in place `j` of the first `r` rows of `q`: it is within a limit if they all are. -/
def Max (q : Nat → Byte) (r : Nat) (y : Nat → Byte) : Prop := ∀ j, j < 16 → ∀ t, (y j).toNat ≤ t ↔ ∀ k, k < r → (q (16 * k + j)).toNat ≤ t
theorem Max.zero (h : ∀ j, j < 16 → y j = 0) : Max q 0 y := fun j hj t => ⟨fun _ k hk => absurd hk (by omega), fun _ => by rw [h j hj]; exact Nat.zero_le _⟩
theorem Max.step {r : Nat} (h : Max q r y) (e : ∀ j, j < 16 → x j = q (16 * r + j)) : Max q (r + 1) (fun j => if j < 16 then Vop.op y x .maxu j else 0) := by
  intro j hj t
  have m : (if (x j).toNat < (y j).toNat then y j else x j).toNat ≤ t ↔ (y j).toNat ≤ t ∧ (x j).toNat ≤ t := by split <;> omega
  dsimp only; rw [ite_eq_left hj]; simp only [Vop.op]
  rw [m, h j hj t, e j hj]
  refine ⟨fun ⟨a, b⟩ k hk => ?_, fun a => ⟨fun k hk => a k (by omega), a r (by omega)⟩⟩
  rcases Nat.lt_succ_iff_lt_or_eq.1 hk with l | rfl
  · exact a k l
  · exact b
/-- Byte `j` of `y` is 0 if `P` holds for all the bytes in place `j` of the first `r` rows. -/
def Nul (P : Nat → Prop) (r : Nat) (y : Nat → Byte) : Prop := ∀ j, j < 16 → (y j = 0 ↔ ∀ k, k < r → P (16 * k + j))
theorem Nul.zero {P : Nat → Prop} (h : ∀ j, j < 16 → y j = 0) : Nul P 0 y := fun j hj => ⟨fun _ k hk => absurd hk (by omega), fun _ => h j hj⟩
theorem Nul.step {P : Nat → Prop} {r : Nat} (h : Nul P r y) (e : ∀ j, j < 16 → (x j = 0 ↔ P (16 * r + j))) (hz : ∀ j, j < 16 → z j = y j ||| x j) : Nul P (r + 1) z := by
  intro j hj
  rw [hz j hj]
  refine (BitVec.or_eq_zero_iff.trans (and_congr (h j hj) (e j hj))).trans ⟨fun ⟨a, b⟩ k hk => ?_, fun a => ⟨fun k hk => a k (by omega), a r (by omega)⟩⟩
  rcases Nat.lt_succ_iff_lt_or_eq.1 hk with l | rfl
  · exact a k l
  · exact b
theorem le_nil {m : Nat → Byte} {b : Nat} : le m b 8 = 0 ↔ ∀ j, j < 8 → m (b + j) = 0 := by
  refine ⟨fun h j hj => ?_, fun h => (le_congr (m' := fun _ => 0) (y := 0) fun j hj => h j hj).trans (by decide +kernel)⟩
  rw [← byte_le m b hj, h]; exact by rw [byteOf, Nat.zero_div]; rfl
theorem Nul.all {P : Nat → Prop} {r : Nat} (h : Nul P r y) : (lane 8 y 0 ||| lane 8 y 1) = 0 ↔ ∀ k, k < 16 * r → P k := by
  rw [Nat.or_eq_zero_iff, lane, lane, le_nil, le_nil]
  constructor
  · intro ⟨a, b⟩ k hk
    have : y (k % 16) = 0 := by
      by_cases c : k % 16 < 8
      · have := a _ c; rwa [Nat.mul_zero, Nat.zero_add] at this
      · have := b (k % 16 - 8) (by omega); rwa [show 8 * 1 + (k % 16 - 8) = k % 16 by omega] at this
    have := (h _ (by omega)).1 this (k / 16) (by omega)
    rwa [show 16 * (k / 16) + k % 16 = k by omega] at this
  · intro a
    have : ∀ j, j < 16 → y j = 0 := fun j hj => (h j hj).2 fun k hk => a _ (by omega)
    exact ⟨fun j hj => this _ (by omega), fun j hj => this _ (by omega)⟩
theorem le_ones {m : Nat → Byte} {b : Nat} : le m b 8 = 18446744073709551615 ↔ ∀ j, j < 8 → m (b + j) = 255 := by
  refine ⟨fun h j hj => ?_, fun h => (le_congr (m' := fun _ => 255) (y := 0) fun j hj => h j hj).trans (by decide +kernel)⟩
  rw [← byte_le m b hj, h]
  have : ∀ j : Fin 8, byteOf 18446744073709551615 j = 255 := by decide +kernel
  exact this ⟨j, hj⟩
/-- The end of each function: whether no byte is above `t`. -/
theorem Max.ok {r t : Nat} (h : Max q r y) (ht : t < 256) :
    let w : Nat → Byte := fun j => if j < 16 then Vop.op y (fun j => if j < 16 then Vop.op y (fun _ => BitVec.ofNat 8 t) .minu j else 0) .eq j else 0
    (lane 8 w 0 &&& lane 8 w 1) = 18446744073709551615 ↔ ∀ k, k < 16 * r → (q k).toNat ≤ t := by
  intro w
  have e : ∀ j, j < 16 → (w j = 255 ↔ (y j).toNat ≤ t) := fun j hj => by
    dsimp only [w]; simp only [hj, ite_true, Vop.op, BitVec.toNat_ofNat, Nat.mod_eq_of_lt (show t < 2 ^ 8 from ht)]
    by_cases c : (y j).toNat < t
    · simp only [c, ite_true]; exact ⟨fun _ => by omega, fun _ => trivial⟩
    · simp only [c, ite_false]
      by_cases d : y j = BitVec.ofNat 8 t
      · rw [ite_eq_left d]; exact ⟨fun _ => by rw [d, BitVec.toNat_ofNat]; omega, fun _ => rfl⟩
      · rw [ite_eq_right d]
        refine ⟨fun h => absurd h (by decide), fun h => absurd (BitVec.eq_of_toNat_eq ?_) d⟩
        rw [BitVec.toNat_ofNat]; omega
  have both : (lane 8 w 0 &&& lane 8 w 1) = 18446744073709551615 ↔ lane 8 w 0 = 18446744073709551615 ∧ lane 8 w 1 = 18446744073709551615 := by
    refine ⟨fun h => ?_, fun ⟨a, b⟩ => by rw [a, b]; decide +kernel⟩
    have a := lane_lt 8 w 0; have b := lane_lt 8 w 1
    have c := Nat.and_le_left (n := lane 8 w 0) (m := lane 8 w 1); have d := Nat.and_le_right (n := lane 8 w 0) (m := lane 8 w 1)
    omega
  rw [both, lane, lane, le_ones, le_ones]
  constructor
  · intro ⟨a, b⟩ k hk
    have : w (k % 16) = 255 := by
      by_cases c : k % 16 < 8
      · have := a _ c; rwa [Nat.mul_zero, Nat.zero_add] at this
      · have := b (k % 16 - 8) (by omega); rwa [show 8 * 1 + (k % 16 - 8) = k % 16 by omega] at this
    have := (h _ (by omega) t).1 ((e _ (by omega)).1 this) (k / 16) (by omega)
    rwa [show 16 * (k / 16) + k % 16 = k by omega] at this
  · intro a
    have : ∀ j, j < 16 → w j = 255 := fun j hj => (e j hj).2 ((h j hj t).2 fun k hk => a _ (by omega))
    exact ⟨fun j hj => this _ (by omega), fun j hj => this _ (by omega)⟩
end Rows
end Minlz.Simd
