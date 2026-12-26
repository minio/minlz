import Minlz.Simd.AVX512.Begin
/-! The escapes of 64 operations at once. Each operation may have one for its literals and one for its match: they are places `2 * i` and `2 * i + 1`. -/
namespace Minlz.Simd
open Minlz.Asm (sum le put World St Run bits_bit)
open Minlz.AMD64
variable {c : Chunk} {k n : Nat} {p : Pos}

/-- Whether operation `i` has an escape for its literals, and for its match. -/
def litE (c : Chunk) (k : Nat) (p : Pos) (i : Nat) : Bool := decide (llc c (c.tok (k + i)).toNat (go c k i p) = 33)
def matE (c : Chunk) (k i : Nat) : Bool := decide (132 ≤ (c.tok (k + i)).toNat)
/-- The places of the first `n` operations that have an escape. -/
def hasE (c : Chunk) (k n : Nat) (p : Pos) (j : Nat) : Bool := decide (j / 2 < n) && if j % 2 = 0 then litE c k p (j / 2) else matE c k (j / 2)
theorem length_code {code e : Nat} (h : code ≤ 33) : length c code e = if code = 33 then (33 + (c.esc e).toNat, e + 1) else (code, e) := by
  unfold length; by_cases g : code = 33
  · rw [ite_eq_right (by omega), ite_eq_left g]
  · rw [ite_eq_left (by omega), ite_eq_right g]
theorem esc_ok (hg : ∀ i, i < n → Good c (k + i) (go c k i p)) {i : Nat} (hi : i ≤ n) : (go c k i p).esc = p.esc + cnt (hasE c k n p) (2 * i) ∧
    (i < n → (litLen c (c.tok (k + i)).toNat (go c k i p)).1 = (if hasE c k n p (2 * i) then 33 + (c.esc (p.esc + cnt (hasE c k n p) (2 * i))).toNat else llc c (c.tok (k + i)).toNat (go c k i p)) ∧
      (matchLen c (c.tok (k + i)).toNat (go c k i p)).1 = (if hasE c k n p (2 * i + 1) then 33 + (c.esc (p.esc + cnt (hasE c k n p) (2 * i + 1))).toNat else (c.tok (k + i)).toNat / 4)) := by
  have step : ∀ i, i < n → (go c k i p).esc = p.esc + cnt (hasE c k n p) (2 * i) →
      (litLen c (c.tok (k + i)).toNat (go c k i p)).1 = (if hasE c k n p (2 * i) then 33 + (c.esc (p.esc + cnt (hasE c k n p) (2 * i))).toNat else llc c (c.tok (k + i)).toNat (go c k i p)) ∧
      (matchLen c (c.tok (k + i)).toNat (go c k i p)).1 = (if hasE c k n p (2 * i + 1) then 33 + (c.esc (p.esc + cnt (hasE c k n p) (2 * i + 1))).toNat else (c.tok (k + i)).toNat / 4) ∧
      (matchLen c (c.tok (k + i)).toNat (go c k i p)).2 = p.esc + cnt (hasE c k n p) (2 * i + 2) := by
    intro i hi h
    have g := hg i hi
    have t := g.tok
    have l33 : llc c (c.tok (k + i)).toNat (go c k i p) ≤ 33 := by
      unfold llc; split
      · next q => exact (g.ll q).2
      · decide
    have a0 : hasE c k n p (2 * i) = decide (llc c (c.tok (k + i)).toNat (go c k i p) = 33) := by
      rw [hasE, show 2 * i / 2 = i by omega, decide_eq_true hi, ite_eq_left (by omega)]; rfl
    have a1 : hasE c k n p (2 * i + 1) = decide ((c.tok (k + i)).toNat / 4 = 33) := by
      rw [hasE, show (2 * i + 1) / 2 = i by omega, decide_eq_true hi, ite_eq_right (by omega), matE, Bool.true_and, decide_eq_decide]; omega
    have s1 : cnt (hasE c k n p) (2 * i + 1) = cnt (hasE c k n p) (2 * i) + if hasE c k n p (2 * i) then 1 else 0 := rfl
    have s2 : cnt (hasE c k n p) (2 * i + 2) = cnt (hasE c k n p) (2 * i + 1) + if hasE c k n p (2 * i + 1) then 1 else 0 := rfl
    have L : litLen c (c.tok (k + i)).toNat (go c k i p) =
        (if hasE c k n p (2 * i) then 33 + (c.esc (p.esc + cnt (hasE c k n p) (2 * i))).toNat else llc c (c.tok (k + i)).toNat (go c k i p), p.esc + cnt (hasE c k n p) (2 * i + 1)) := by
      rw [litLen_eq, length_code l33, h, s1, a0]
      by_cases q : llc c (c.tok (k + i)).toNat (go c k i p) = 33
      · simp only [q, decide_true, ite_true, Nat.add_assoc]
      · simp only [q, decide_false, ite_false, Bool.false_eq_true, Nat.add_zero]
    have M : matchLen c (c.tok (k + i)).toNat (go c k i p) =
        (if hasE c k n p (2 * i + 1) then 33 + (c.esc (p.esc + cnt (hasE c k n p) (2 * i + 1))).toNat else (c.tok (k + i)).toNat / 4, p.esc + cnt (hasE c k n p) (2 * i + 2)) := by
      rw [matchLen, L, length_code (by omega), s2, a1]
      by_cases q : (c.tok (k + i)).toNat / 4 = 33
      · simp only [q, decide_true, ite_true, Nat.add_assoc]
      · simp only [q, decide_false, ite_false, Bool.false_eq_true, Nat.add_zero]
    exact ⟨congrArg Prod.fst L, congrArg Prod.fst M, congrArg Prod.snd M⟩
  have all : ∀ i, i ≤ n → (go c k i p).esc = p.esc + cnt (hasE c k n p) (2 * i) := by
    intro i; induction i with
    | zero => intro _; rfl
    | succ i ih => intro h; rw [go_snoc]; exact (step i (by omega) (ih (by omega))).2.2
  exact ⟨all i hi, fun h => ⟨(step i h (all i hi)).1, (step i h (all i hi)).2.1⟩⟩

theorem cnt_add (f : Nat → Bool) (m n : Nat) : cnt f (m + n) = cnt f m + cnt (fun i => f (m + i)) n := sum_add ..

/-! ### The mask -/
theorem ones_even : ∀ j : Fin 64, (0x5555555555555555 : BitVec 64).getLsbD j.val = decide (j.val % 2 = 0) ∧ (j.val % 2 = 0 → ones 0x5555555555555555 j.val = j.val / 2) := by decide +kernel
theorem ones_odd : ∀ j : Fin 64, (0xAAAAAAAAAAAAAAAA : BitVec 64).getLsbD j.val = decide (j.val % 2 = 1) ∧ (j.val % 2 = 1 → ones 0xAAAAAAAAAAAAAAAA j.val = j.val / 2) := by decide +kernel
/-- The bits of two masks in turn. -/
theorem weave {x y : BitVec 64} {j : Nat} (hj : j < 64) :
    (pdep x 0x5555555555555555 ||| pdep y 0xAAAAAAAAAAAAAAAA).getLsbD j = if j % 2 = 0 then x.getLsbD (j / 2) else y.getLsbD (j / 2) := by
  obtain ⟨a1, a2⟩ := ones_even ⟨j, hj⟩; obtain ⟨b1, b2⟩ := ones_odd ⟨j, hj⟩
  dsimp only at a1 a2 b1 b2
  rw [BitVec.getLsbD_or, pdep, pdep, bits_bit hj, bits_bit hj, a1, b1]
  by_cases h : j % 2 = 0
  · rw [a2 h, ite_eq_left h, decide_eq_true h, decide_eq_false (by omega)]; simp
  · rw [b2 (by omega), ite_eq_right h, decide_eq_false h, decide_eq_true (by omega)]; simp

/-! ### Words of 16 bits -/
theorem el16_two {x : BitVec 512} {i : Nat} : (el 16 x i).toNat = (el 8 x (2 * i)).toNat + 256 * (el 8 x (2 * i + 1)).toNat := by
  rw [AVX512.el_nat, AVX512.el_nat, AVX512.el_nat, show 8 * (2 * i) = 16 * i by omega, show 8 * (2 * i + 1) = 16 * i + 8 by omega, Nat.pow_add, ← Nat.div_div_eq_div_mul]
  generalize x.toNat / 2 ^ (16 * i) = y; omega
theorem el_zxbw {x : BitVec 512} {i : Nat} (hi : i < 32) : (el 16 (zx 16 x) i).toNat = (el 8 x i).toNat := by
  rw [zx, el_els (by decide) (by decide) hi, BitVec.toNat_setWidth]; have := (el 8 x i).isLt; omega
theorem el_half {x : BitVec 512} {i : Nat} (hi : i < 32) : el 8 ((el 256 x 1).setWidth 512) i = el 8 x (32 + i) := by
  apply BitVec.eq_of_getLsbD_eq; intro j hj
  simp only [el, BitVec.getLsbD_extractLsb', BitVec.getLsbD_setWidth, hj, show 8 * i + j < 512 by omega, show 8 * i + j < 256 by omega, decide_true, Bool.true_and]; congr 1; omega
end Minlz.Simd
