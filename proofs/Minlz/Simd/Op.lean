import Minlz.Copied
import Minlz.Spec.Simd
/-! What one operation of a SIMD block does to memory, for any code that writes its literals and then copies its match. -/
namespace Minlz.Simd
open Minlz.Asm
variable {W : World} {c : Chunk} {p : Pos} {t : Nat} {m m1 m2 : Nat → Byte} {out : Bytes}

/-! ### Bits of memory -/
theorem le_testBit (m : Nat → Byte) (a w k : Nat) : (le m a w).testBit k = (decide (k < 8 * w) && (m (a + k / 8)).toNat.testBit (k % 8)) := by
  induction w generalizing a k with
  | zero => simp [le]
  | succ w ih =>
    rw [le, Nat.add_comm, show (256 : Nat) = 2 ^ 8 from rfl, Nat.testBit_two_pow_mul_add _ (m a).isLt]
    split
    · next h => rw [show k / 8 = 0 by omega, show k % 8 = k by omega, decide_eq_true (by omega)]; simp
    · next h =>
      rw [ih, show a + 1 + (k - 8) / 8 = a + k / 8 by omega, show (k - 8) % 8 = k % 8 by omega]
      congr 1; simp only [decide_eq_decide]; omega
theorem bits_testBit (raw : Nat → Byte) (i n k : Nat) : (bits raw i n).testBit k = (decide (k < n) && (raw ((i + k) / 8)).toNat.testBit ((i + k) % 8)) := by
  induction n generalizing i k with
  | zero => simp [bits]
  | succ n ih =>
    rw [bits, Nat.add_comm, show ∀ x : Nat, 2 * x = 2 ^ 1 * x from fun _ => rfl, Nat.testBit_two_pow_mul_add _ (show _ % 2 < 2 ^ 1 by omega)]
    split
    · next h =>
      obtain rfl : k = 0 := by omega
      simp [Nat.testBit_eq_decide_div_mod_eq]
    · next h =>
      rw [ih, show i + 1 + (k - 1) = i + k by omega]; congr 1; simp only [decide_eq_decide]; omega
/-- Raw bits, from a load of 8 bytes. -/
theorem bits_le (m : Nat → Byte) (a i n : Nat) (h : i % 8 + n ≤ 64) :
    bits (fun j => m (a + j)) i n = le m (a + i / 8) 8 / 2 ^ (i % 8) % 2 ^ n := by
  apply Nat.eq_of_testBit_eq; intro k
  rw [bits_testBit, Nat.testBit_mod_two_pow, Nat.testBit_div_two_pow, le_testBit]
  by_cases c : k < n
  · rw [show a + i / 8 + (k + i % 8) / 8 = a + (i + k) / 8 by omega, show (k + i % 8) % 8 = (i + k) % 8 by omega,
      show decide (k + i % 8 < 8 * 8) = true from decide_eq_true (by omega), Bool.true_and]
  · simp [c]
theorem bits_lt (raw : Nat → Byte) (i n : Nat) : bits raw i n < 2 ^ n := by
  induction n generalizing i with
  | zero => simp [bits]
  | succ n ih => have := ih (i + 1); rw [bits, Nat.pow_succ]; omega

/-! ### One operation -/
/-- The output so far is `out`: the first `n` bytes of `dst`. -/
structure Out (W : World) (m : Nat → Byte) (n : Nat) (out : Bytes) : Prop where
  len : out.length = n
  bytes : ∀ i, i < n → m (W.lo + i) = out.getD i 0

/-- What is added to literal `j` of an operation that begins at `D`. -/
def refm (c : Chunk) (last len : Nat) (m : Nat → Byte) (D j : Nat) : Byte :=
  let r := min (if c.flat then max last 32 else last) len
  if c.delta = false ∨ 32 ≤ j ∨ r = 0 then 0 else m (D - r + j % r)

/-- The literals of an operation are written, `n` of them. -/
structure Litd (W : World) (c : Chunk) (p : Pos) (n : Nat) (m m1 : Nat → Byte) : Prop where
  old : ∀ i, W.lo ≤ i → i < W.lo + p.len → m1 i = m i
  new : ∀ j, j < n → m1 (W.lo + p.len + j) = c.lits (p.lit + j) + refm c p.last p.len m (W.lo + p.len) j

/-- What says that a match was refused. -/
abbrev bad (W : World) (m : Nat → Byte) : Nat := le m (W.tlo + 24) 8

/-- `m'` is `m` after the operation `t`. -/
structure Opd (W : World) (c : Chunk) (t : Nat) (p : Pos) (m m' : Nat → Byte) : Prop where
  out : ∀ out, Out W m p.len out → match step c t p out with
    | some o => Out W m' (adv c t p).len o ∧ bad W m' = bad W m
    | none => bad W m' = 1
  keep : bad W m = 1 → bad W m' = 1

theorem ref_mem (h : Out W m p.len out) (j : Nat) : ref c p.last out j = refm c p.last p.len m (W.lo + p.len) j := by
  simp only [ref, refm, h.len]
  have l := Nat.min_le_right (if c.flat then max p.last 32 else p.last) p.len
  generalize min (if c.flat then max p.last 32 else p.last) p.len = r at *
  by_cases z : c.delta = false ∨ 32 ≤ j ∨ r = 0
  · rw [ite_eq_left z, ite_eq_left z]
  · have := Nat.mod_lt j (show 0 < r by omega)
    rw [ite_eq_right z, ite_eq_right z, ← h.bytes _ (by omega)]; congr 1; omega

/-- The output with the literals. -/
theorem Litd.output {l : Nat} (hl : (litLen c t p).1 = l) (L : Litd W c p l m m1) (h : Out W m p.len out) :
    Out W m1 (p.len + l) (out ++ (List.range (litLen c t p).1).map fun j => c.lits (p.lit + j) + ref c p.last out j) := by
  rw [hl]
  refine ⟨by simp [h.len], fun i hi => ?_⟩
  rw [getD_app, h.len]; split
  · next q => rw [L.old _ (by omega) (by omega), h.bytes _ q]
  · next q =>
    have := L.new (i - p.len) (by omega)
    rw [show W.lo + p.len + (i - p.len) = W.lo + i by omega] at this
    rw [this, ← ref_mem h, List.getD_eq_getElem?_getD, List.getElem?_map, List.getElem?_range (by omega)]; rfl

/-- Whether a match is refused. -/
abbrev Bad (n r : Nat) : Prop := (32 < n ∧ r < 32) ∨ (0 < n ∧ r = 0)

theorem Opd.of {n r l : Nat} (hl : (litLen c t p).1 = l) (hn : (matchLen c t p).1 = n) (hr : back c (offset c t p) n (p.len + l) = r)
    (L : Litd W c p l m m1) (e : bad W m1 = bad W m)
    (b1 : Bad n r → Asm.le m2 (W.tlo + 24) 8 = 1)
    (good : ¬ Bad n r → bad W m2 = bad W m1 ∧ (0 < n → ∀ i, W.lo ≤ i → i < W.lo + p.len + l + n → m2 i = spec m1 (W.lo + p.len + l) r i) ∧
      (n = 0 → ∀ i, W.lo ≤ i → i < W.lo + p.len + l → m2 i = m1 i)) : Opd W c t p m m2 := by
  refine ⟨fun out h => ?_, fun h => ?_⟩
  · have h1 := L.output hl h
    rw [hl] at h1
    simp only [step, hl, hn, h1.len, hr, adv]
    generalize out ++ _ = o1 at h1
    by_cases b : Bad n r
    · rw [ite_eq_left b]; exact b1 b
    · rw [ite_eq_right b]
      obtain ⟨g1, g2, g3⟩ := good b
      refine ⟨⟨by rw [Block.copy_length, h1.len], fun i hi => ?_⟩, g1.trans e⟩
      have rl : r ≤ o1.length := by rw [h1.len, ← hr]; exact Nat.min_le_right ..
      by_cases z : n = 0
      · subst z; rw [g3 rfl _ (by omega) (by omega)]; exact h1.bytes _ (by omega)
      · rw [g2 (by omega) _ (by omega) (by omega), ← spec_copy (lo := W.lo) (m := m1) (fun i q => h1.bytes i (by rw [← h1.len]; exact q)) (by unfold Bad at b; omega) rl n i (by rw [h1.len]; omega), h1.len, Nat.add_assoc]
  · by_cases b : Bad n r
    · exact b1 b
    · exact (good b).1.trans (e.trans h)

/-! ### Positions only grow -/
/-- `p` is not after `q`. -/
structure Le (p q : Pos) : Prop where
  ll : p.ll ≤ q.ll
  sym : p.sym ≤ q.sym
  esc : p.esc ≤ q.esc
  bit : p.bit ≤ q.bit
  lit : p.lit ≤ q.lit
  len : p.len ≤ q.len
theorem length_le (c : Chunk) (code e : Nat) : e ≤ (length c code e).2 := by unfold length; split <;> dsimp only <;> omega
theorem litLen_le (c : Chunk) (t : Nat) (p : Pos) : p.esc ≤ (litLen c t p).2 := by
  unfold litLen; split
  · exact length_le ..
  · exact Nat.le_refl _
theorem Le.trans {p q r : Pos} (h : Le p q) (h' : Le q r) : Le p r :=
  ⟨Nat.le_trans h.ll h'.ll, Nat.le_trans h.sym h'.sym, Nat.le_trans h.esc h'.esc, Nat.le_trans h.bit h'.bit, Nat.le_trans h.lit h'.lit, Nat.le_trans h.len h'.len⟩
theorem adv_le (c : Chunk) (t : Nat) (p : Pos) : Le p (adv c t p) := by
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_⟩ <;> simp only [adv]
  · omega
  · split <;> omega
  · exact Nat.le_trans (litLen_le ..) (length_le ..)
  · split <;> omega
  · omega
  · omega
theorem go_le (c : Chunk) (k n : Nat) (p : Pos) : Le p (go c k n p) := by
  induction n generalizing k p with
  | zero => exact ⟨Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _⟩
  | succ n ih =>
    have a := adv_le c (c.tok k).toNat p; have b := ih (k + 1) (adv c (c.tok k).toNat p)
    exact ⟨Nat.le_trans a.ll b.ll, Nat.le_trans a.sym b.sym, Nat.le_trans a.esc b.esc, Nat.le_trans a.bit b.bit, Nat.le_trans a.lit b.lit, Nat.le_trans a.len b.len⟩
/-- One more operation, at the end. -/
theorem go_add (c : Chunk) (k a n : Nat) (p : Pos) : go c k (a + n) p = go c (k + a) n (go c k a p) := by
  induction a generalizing k p with
  | zero => simp [go]
  | succ a ih => rw [Nat.add_right_comm, go, ih, go]; congr 1; omega
theorem go_snoc (c : Chunk) (k n : Nat) (p : Pos) : go c k (n + 1) p = adv c (c.tok (k + n)).toNat (go c k n p) := by
  induction n generalizing k p with
  | zero => rfl
  | succ n ih => rw [go, ih, show k + 1 + n = k + (n + 1) by omega]; rfl
end Minlz.Simd
