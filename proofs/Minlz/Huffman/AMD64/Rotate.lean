import Minlz.Huffman.Merge
import Minlz.Huffman.AMD64.Tac
/-! Huffman blocks on amd64: eight bits of 32, as the offset of a row in a table, and how many of 16 bits are 1. -/
namespace Minlz.Huffman.AMD64
open Minlz.Asm

theorem and_row {x k : Nat} : x &&& 255 * 2 ^ k = x / 2 ^ k % 256 * 2 ^ k := by
  apply Nat.eq_of_testBit_eq; intro i
  rw [Nat.testBit_and, show 256 = 2 ^ 8 from rfl, show 255 = 2 ^ 8 - 1 from rfl, Nat.testBit_mul_two_pow, Nat.testBit_mul_two_pow, Nat.testBit_mod_two_pow, Nat.testBit_div_two_pow, Nat.testBit_two_pow_sub_one]
  by_cases c : k ≤ i
  · rw [show i - k + k = i by omega]; simp [c, Bool.and_comm]
  · simp [c]
/-- Eight bits of `n`, times `2^j`. -/
theorem bits8_ok {Lab : Type} {code : Lab → List (Ln Lab)} {W : World} {Q : St → Prop} {s : St} {d n : R} {k j K v : Nat} {c' : List (Ln Lab)} (hK : K = 255 * 2 ^ j) (h : (s.get n % 4294967296 / 2 ^ k + s.get n * 2 ^ (32 - k)) % 4294967296 / 2 ^ j % 256 * 2 ^ j = v)
    (g : Run code W Q c' ((s.set d v).fl none none)) : Run code W Q (.i (.avx2 (.ror d n k)) :: .i (.avx2 (.andl d K)) :: c') s := by
  refine .i trivial (.i trivial ?_)
  dsimp only [next, Y.next]
  rw [get_set, set_set, hK, and_row, h]; exact g
theorem ror_row {a : Nat} (h : a < 4294967296) : (a / 268435456 + a * 16) % 4294967296 / 16 % 256 = a % 256 ∧ (a / 16 + a * 268435456) % 4294967296 / 16 % 256 = a / 256 % 256 ∧
    (a / 4096 + a * 1048576) % 4294967296 / 16 % 256 = a / 65536 % 256 ∧ (a / 1048576 + a * 4096) % 4294967296 / 16 % 256 = a / 65536 / 256 % 256 := by
  refine ⟨?_, ?_, ?_, ?_⟩
  · have e : (a / 268435456 + a * 16) % 4294967296 = a / 268435456 + a % 268435456 * 16 := by omega
    have e' : (a / 268435456 + a % 268435456 * 16) / 16 = a % 268435456 := by omega
    rw [e, e']; omega
  · have e : (a / 16 + a * 268435456) % 4294967296 = a / 16 + a % 16 * 268435456 := by omega
    have e' : (a / 16 + a % 16 * 268435456) / 16 = a / 256 + a % 16 * 16777216 := by omega
    rw [e, e']; omega
  · have e : (a / 4096 + a * 1048576) % 4294967296 = a / 4096 + a % 4096 * 1048576 := by omega
    have e' : (a / 4096 + a % 4096 * 1048576) / 16 = a / 65536 + a % 4096 * 65536 := by omega
    rw [e, e']; omega
  · have e : (a / 1048576 + a * 4096) % 4294967296 = a / 1048576 + a % 1048576 * 4096 := by omega
    have e' : (a / 1048576 + a % 1048576 * 4096) / 16 = a / 65536 / 256 + a % 1048576 * 256 := by omega
    rw [e, e']; omega
/-- The same for rows of 32 bytes. -/
theorem ror_row5 {a : Nat} (h : a < 4294967296) : (a / 8 + a * 536870912) % 4294967296 / 32 % 256 = a / 256 % 256 ∧ (a / 524288 + a * 8192) % 4294967296 / 32 % 256 = a / 65536 / 256 % 256 := by
  refine ⟨?_, ?_⟩
  · have e : (a / 8 + a * 536870912) % 4294967296 = a / 8 + a % 8 * 536870912 := by omega
    have e' : (a / 8 + a % 8 * 536870912) / 32 = a / 256 + a % 8 * 16777216 := by omega
    rw [e, e']; omega
  · have e : (a / 524288 + a * 8192) % 4294967296 = a / 524288 + a % 524288 * 8192 := by omega
    have e' : (a / 524288 + a % 524288 * 8192) / 32 = a / 65536 / 256 + a % 524288 * 256 := by omega
    rw [e, e']; omega

theorem pop_up {n x : Nat} : ∀ {s : Nat}, pop (n + s) (x * 2 ^ s) = pop n x
  | 0 => by rw [Nat.pow_zero, Nat.mul_one, Nat.add_zero]
  | s + 1 => by rw [← Nat.add_assoc, pop, Nat.pow_succ, ← Nat.mul_assoc, Nat.mul_div_cancel _ (by decide), Nat.mul_mod_left, Nat.zero_add, pop_up]
/-- The ones of eight bits that are the offset of a row of 16 bytes. -/
theorem pop_row {x : Nat} (h : x < 256) : pop 32 (x * 16) = pop 8 x := by
  have a := pop_up (n := 28) (x := x) (s := 4); have b := @pop_split x 8 20
  rw [Nat.div_eq_of_lt h, pop_zero] at b; exact a.trans b
theorem pop_low {w : Nat} : pop 32 (w % 65536) = pop 16 w := by
  have e := @pop_split (w % 65536) 16 16
  have z : w % 65536 / 2 ^ 16 = 0 := Nat.div_eq_of_lt (Nat.mod_lt _ (by decide))
  rw [z, pop_zero, show (65536 : Nat) = 2 ^ 16 from rfl, pop_mod (Nat.le_refl 16)] at e
  exact e
theorem pop32 {w : Nat} (h : w < 65536) : pop 32 w = pop 16 w := by have := pop_low (w := w); rwa [Nat.mod_eq_of_lt h] at this
end Minlz.Huffman.AMD64
