import Minlz.Simd.AVX512.Offsets
import Minlz.Simd.Env
/-! What 64 operations at a time have to do with the positions of the spec. -/
namespace Minlz.Simd
open Minlz.Asm (sum)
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
end Minlz.Simd
