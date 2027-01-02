import Minlz.Simd.AVX512.Offsets
import Minlz.Simd.Env
/-! What 64 operations at a time have to do with the positions of the spec. -/
namespace Minlz.Simd
open Minlz.Asm (sum sum_congr)
open Minlz.AMD64 (last ones)

/-- Whether operation `j` of a batch from `k` on has literals, and whether it has an offset. -/
def hasLit (c : Chunk) (k j : Nat) : Bool := decide ((c.tok (k + j)).toNat / 2 % 2 = 1)
def hasOff (c : Chunk) (k j : Nat) : Bool := decide ((c.tok (k + j)).toNat % 2 = 0)
/-- How many of the first `n` have. -/
def cnt (f : Nat → Bool) (n : Nat) : Nat := sum (fun j => if f j then 1 else 0) n
/-- The offset symbol of operation `j`, 0 if it has none. -/
def symOf (c : Chunk) (k : Nat) (p : Pos) (j : Nat) : Nat := if hasOff c k j then (c.sym (p.sym + cnt (hasOff c k) j)).toNat else 0
/-- Where the raw bits of operation `j` begin. -/
def bitOf (c : Chunk) (k : Nat) (p : Pos) (j : Nat) : Nat := p.bit + sum (fun j => symBits (symOf c k p j)) j
def offOf (c : Chunk) (k : Nat) (p : Pos) (j : Nat) : Nat := symBase (symOf c k p j) + bits c.raw (bitOf c k p j) (symBits (symOf c k p j))

theorem go_batch (c : Chunk) (k : Nat) (p : Pos) (n : Nat) :
    (go c k n p).ll = p.ll + cnt (hasLit c k) n ∧ (go c k n p).sym = p.sym + cnt (hasOff c k) n ∧ (go c k n p).bit = bitOf c k p n ∧
    (go c k n p).last = if last (hasOff c k) n = 0 then p.last else offOf c k p (last (hasOff c k) n - 1) := by
  induction n with
  | zero => exact ⟨rfl, rfl, rfl, rfl⟩
  | succ n ih =>
    obtain ⟨h1, h2, h3, h4⟩ := ih
    rw [go_snoc]
    have s0 : symBits 0 = 0 := rfl
    refine ⟨?_, ?_, ?_, ?_⟩
    · simp only [adv, h1, cnt, sum, hasLit, decide_eq_true_eq]; split <;> omega
    · simp only [adv, h2, cnt, sum, hasOff, decide_eq_true_eq]; split <;> split <;> omega
    · simp only [adv, h3, bitOf, sum]
      by_cases o : (c.tok (k + n)).toNat % 2 = 1
      · rw [ite_eq_left o, symOf, hasOff, decide_eq_false (by omega)]; simp [s0]
      · rw [ite_eq_right o, h2]
        have : symOf c k p n = (c.sym (p.sym + cnt (hasOff c k) n)).toNat := by rw [symOf, hasOff, decide_eq_true (by omega)]; rfl
        rw [this, Nat.add_assoc]
    · simp only [adv, offset]
      by_cases o : (c.tok (k + n)).toNat % 2 = 1
      · have t : hasOff c k n = false := by rw [hasOff, decide_eq_false (by omega)]
        have l : last (hasOff c k) (n + 1) = last (hasOff c k) n := by simp [last, t]
        rw [ite_eq_left o, h4, l]
      · have t : hasOff c k n = true := by rw [hasOff, decide_eq_true (by omega)]
        have l : last (hasOff c k) (n + 1) = n + 1 := by simp [last, t]
        have : symOf c k p n = (c.sym (p.sym + cnt (hasOff c k) n)).toNat := by rw [symOf, t]; rfl
        rw [ite_eq_right o, l, ite_eq_right (by omega), h2, h3, offOf, Nat.add_sub_cancel, this]
/-- The number of literals of operation `j`, without its escape. -/
theorem llc_batch (c : Chunk) (k : Nat) (p : Pos) (j : Nat) :
    llc c (c.tok (k + j)).toNat (go c k j p) = if hasLit c k j then (c.ll (p.ll + cnt (hasLit c k) j)).toNat else 0 := by
  rw [llc, (go_batch c k p j).1]; simp only [hasLit, decide_eq_true_eq]
theorem ones_eq (v : BitVec 64) (i : Nat) : ones v i = cnt v.getLsbD i := by
  induction i with
  | zero => rfl
  | succ i ih =>
    have : ones v (i + 1) = ones v i + if v.getLsbD i then 1 else 0 := by simp [ones, List.range_succ, List.countP_append, List.countP_cons]
    rw [this, ih]; rfl
theorem cnt_congr {f g : Nat → Bool} {n : Nat} (h : ∀ j, j < n → f j = g j) : cnt f n = cnt g n := sum_congr fun j hj => by rw [h j hj]
theorem cnt_le (f : Nat → Bool) (n : Nat) : cnt f n ≤ n := by have := sum_le (h := fun j => if f j then 1 else 0) (b := 1) (n := n) fun j _ => by split <;> omega
                                                              rw [cnt]; omega
theorem last_congr {f g : Nat → Bool} {n : Nat} (h : ∀ j, j < n → f j = g j) : last f n = last g n := by
  induction n with
  | zero => rfl
  | succ n ih => rw [last, last, h n (by omega), ih fun j hj => h j (by omega)]
theorem last_none {f : Nat → Bool} {m n : Nat} (hm : m ≤ n) (h : ∀ j, m ≤ j → j < n → f j = false) : last f n = last f m := by
  obtain ⟨d, rfl⟩ : ∃ d, n = m + d := ⟨n - m, by omega⟩
  induction d with
  | zero => rfl
  | succ d ih => rw [← Nat.add_assoc, last, h _ (by omega) (by omega)]; exact ih (by omega) fun j a b => h j a (by omega)

/-! ### What the code that finds the offsets knows -/
/-- Up to 64 operations: the raw bits; for each operation the offset symbol, 0 if it has none, how many raw bits it reads, its token, whether it has an offset, and whether it copies an
entry of a phrase book; and where the raw bits of the first one begin, and the last offset before it. -/
structure Bat where
  raw : Nat → Block.Byte
  (S B T : Nat → Nat)
  (O E : Nat → Bool)
  (bit last : Nat)
namespace Bat
/-- Where the raw bits of operation `i` begin. -/
def pos (b : Bat) (i : Nat) : Nat := b.bit + sum b.B i
/-- Its offset, or the number of its entry. -/
def val (b : Bat) (i : Nat) : Nat := (if b.E i then 2 ^ b.B i - 1 else symBase (b.S i)) + bits b.raw (b.pos i) (b.B i)
/-- The last offset before it. -/
def off (b : Bat) (i : Nat) : Nat := if AMD64.last b.O i = 0 then b.last else b.val (AMD64.last b.O i - 1)
/-- The offset that the array has for it: in a flat block it is at least as large as the match is long, or 32. -/
def arr (fl : Bool) (b : Bat) (i : Nat) : Nat := if fl then max (min (b.T i / 4) 32) (b.off (i + 1)) else b.off (i + 1)
/-- What holds if there are `n`. -/
structure Ok (b : Bat) (n : Nat) : Prop where
  s176 : ∀ i, b.S i < 176
  b20 : ∀ i, b.B i ≤ 20
  plain : ∀ i, b.E i = false → b.B i = symBits (b.S i)
  far : ∀ i, n ≤ i → b.B i = 0 ∧ b.O i = false
  tok : ∀ i, b.T i < 256
theorem Ok.pos {b : Bat} {n : Nat} (h : b.Ok n) (i : Nat) : b.pos i ≤ b.pos n := by
  unfold Bat.pos
  by_cases c : i ≤ n
  · have := AMD64.sum_mono b.B c; omega
  · obtain ⟨d, rfl⟩ : ∃ d, i = n + d := ⟨i - n, by omega⟩
    rw [sum_add]
    have : sum (fun j => b.B (n + j)) d ≤ d * 0 := sum_le fun j _ => Nat.le_of_eq (h.far _ (by omega)).1
    omega
theorem Ok.off {b : Bat} {n : Nat} (h : b.Ok n) (i : Nat) : b.off (min i n) = b.off i := by
  unfold Bat.off
  rw [last_none (f := b.O) (Nat.min_le_left i n) fun j h1 h2 => (h.far j (by omega)).2]
theorem base_lt : ∀ s : Fin 176, symBase s.val < 2 ^ 24 := by decide +kernel
/-- None is large. -/
theorem Ok.val_lt {b : Bat} {n : Nat} (h : b.Ok n) (i : Nat) : b.val i < 4294967296 := by
  unfold Bat.val
  have a := base_lt ⟨_, h.s176 i⟩; have c := bits_lt b.raw (b.pos i) (b.B i)
  have := Nat.pow_le_pow_right (show 2 > 0 by decide) (h.b20 i)
  dsimp only at a; split <;> omega
end Bat
end Minlz.Simd
