import Minlz.Huffman.Pack
/-! The encoder of Huffman blocks: which bytes of vertical codes are done, when `z` lanes are packed at a time. Blocks have `w` lanes. -/
namespace Minlz.Huffman
open Minlz.Asm
variable {n w d z : Nat}

/-- The lanes that go together. -/
def Wide (w z : Nat) : Prop := w = 16 ∧ z = 16 ∨ w = 64 ∧ z = 16 ∨ w = 64 ∧ z = 32
theorem Wide.lanes (h : Wide w z) : w = 16 ∨ w = 64 := by unfold Wide at h; omega
theorem Wide.size (h : Wide w z) : z = 32 ∨ z = 16 := by unfold Wide at h; omega
/-- Byte `i`, after `b` blocks, `di` lanes of the next one, and `q` rows of `z` more. -/
def Dom (w d z b di q i : Nat) : Prop := i / (w * d) < b ∨ i / (w * d) = b ∧ (i % w < di ∨ i % w < di + z ∧ i % (w * d) / w < q)
set_option hygiene false in
/-- One goal for each number of bits and of lanes, so that everything is linear. -/
macro "conc" : tactic => `(tactic| (
  obtain rfl | rfl | rfl | rfl | rfl | rfl : d = 2 ∨ d = 3 ∨ d = 4 ∨ d = 5 ∨ d = 6 ∨ d = 7 := by omega
  all_goals rcases hw with ⟨rfl, rfl⟩ | ⟨rfl, rfl⟩ | ⟨rfl, rfl⟩))
/-- `Wide`, or all 64 lanes. -/
def Fits (w z : Nat) : Prop := w = 16 ∧ z = 16 ∨ w = 64 ∧ (z = 16 ∨ z = 32 ∨ z = 64)
theorem Wide.fits (h : Wide w z) : Fits w z := by unfold Wide at h; unfold Fits; omega
theorem at_row {b di q j : Nat} (hw : Fits w z) (h2 : 2 ≤ d) (h7 : d ≤ 7) (dz : di % z = 0) (lt : di < w) (hq : q < d) (hj : j < z) :
    (b * (w * d) + di + q * w + j) / (w * d) = b ∧ (b * (w * d) + di + q * w + j) % (w * d) / w = q ∧ (b * (w * d) + di + q * w + j) % w = di + j := by
  obtain rfl | rfl | rfl | rfl | rfl | rfl : d = 2 ∨ d = 3 ∨ d = 4 ∨ d = 5 ∨ d = 6 ∨ d = 7 := by omega
  all_goals rcases hw with ⟨rfl, rfl⟩ | ⟨rfl, rfl | rfl | rfl⟩ <;> refine ⟨?_, ?_, ?_⟩ <;> omega
theorem Dom.store {b di q i : Nat} (hw : Wide w z) (h2 : 2 ≤ d) (h7 : d ≤ 7) (dz : di % z = 0) (lt : di < w) (hq : q < d) (h : Dom w d z b di (q + 1) i) :
    Dom w d z b di q i ∨ b * (w * d) + di + q * w ≤ i ∧ i < b * (w * d) + di + q * w + z := by
  unfold Dom at *; conc <;> omega
theorem Dom.lanes {b di i : Nat} (hw : Wide w z) (h2 : 2 ≤ d) (h7 : d ≤ 7) (h : Dom w d z b (di + z) 0 i) : Dom w d z b di d i := by
  unfold Dom at *; conc <;> omega
theorem Dom.block {b i : Nat} (hw : Wide w z) (h : Dom w d z (b + 1) 0 0 i) : Dom w d z b w 0 i := by
  have : i % w < w := Nat.mod_lt _ (by have := hw.lanes; omega)
  unfold Dom at h ⊢
  rcases h with h | ⟨_, h | ⟨_, h⟩⟩
  · by_cases c : i / (w * d) < b
    · exact .inl c
    · exact .inr ⟨by omega, .inl this⟩
  · exact absurd h (Nat.not_lt_zero _)
  · exact absurd h (Nat.not_lt_zero _)
set_option maxRecDepth 4000 in
theorem in_out {b di q : Nat} (hw : Wide w z) (h2 : 2 ≤ d) (h7 : d ≤ 7) (dz : di % z = 0) (lt : di < w) (hq : q < d) (hb : b * (8 * w) + 8 * w ≤ n) : b * (w * d) + di + q * w + z ≤ n * d / 8 := by
  conc <;> omega
end Minlz.Huffman
