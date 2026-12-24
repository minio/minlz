import Minlz.Huffman.Bits
/-! Flat codes of the Huffman decoder: each code is a few bits next to each other in a number, vertical or not. -/
namespace Minlz.Huffman
open Minlz.Asm

theorem code_of {f : Nat → Byte} {p : Nat → Nat} {X a : Nat} : ∀ {d : Nat}, (∀ m, m < d → bit f (p m) = X / 2 ^ (a + m) % 2) → code f p d = X / 2 ^ a % 2 ^ d
  | 0, _ => by rw [code, Nat.pow_zero, Nat.mod_one]
  | d + 1, h => by
    rw [code, code_of fun m hm => h m (by omega), h d (by omega), Nat.pow_add, ← Nat.div_div_eq_div_mul, Nat.mod_pow_succ, Nat.mul_comm (2 ^ d)]
/-- A bit of `d` bytes, of which `X` has 8 bits each. -/
theorem bit_le {g : Nat → Byte} {d s : Nat} (h : s < 8 * d) : le g 0 d / 2 ^ s % 2 = (g (s / 8)).toNat / 2 ^ (s % 8) % 2 := by
  have b := byteOf_bit (a := le g 0 d) (i := s / 8) (t := s % 8) (by omega)
  rw [byte_le _ _ (by omega), Nat.zero_add, show 8 * (s / 8) + s % 8 = s by omega] at b
  exact b.symm
/-- Vertical codes: row `r` of block `b`, whose lanes are bytes. Lane `l` of all `d` rows has the codes of the lane's 8 values. -/
def row (f : Nat → Byte) (w d b l r : Nat) : Byte := f (b * (w * d) + r * w + l)
theorem vert_code {f : Nat → Byte} {w d b t l : Nat} (hw : w = 16 ∨ w = 64) (ht : t < 8) (hl : l < w) :
    code f (vert w d (8 * w * b + t * w + l)) d = le (row f w d b l) 0 d / 2 ^ (t * d) % 2 ^ d := by
  refine code_of fun m hm => ?_
  have s : t * d + m < 8 * d := by
    have : t * d ≤ 7 * d := Nat.mul_le_mul_right d (by omega)
    omega
  rw [bit_le s, row]
  have e : (8 * w * b + t * w + l) % (8 * w) / w = t ∧ (8 * w * b + t * w + l) / (8 * w) = b ∧ (8 * w * b + t * w + l) % w = l := by
    rcases hw with rfl | rfl <;> omega
  unfold vert bit; simp only [e.1, e.2.1, e.2.2]
  rw [show (8 * (b * (w * d) + (t * d + m) / 8 * w + l) + (t * d + m) % 8) / 8 = b * (w * d) + (t * d + m) / 8 * w + l by omega,
    show (8 * (b * (w * d) + (t * d + m) / 8 * w + l) + (t * d + m) % 8) % 8 = (t * d + m) % 8 by omega]

/-! ### Natural codes -/
/-- The code in lane `j` of the next 16, from the two bytes in which it begins, where `X` has the bytes from the 16 codes' first one on. -/
def lane16 (X : Nat → Byte) (d j : Nat) : Nat := ((X (j * d / 8)).toNat + 256 * (X (j * d / 8 + 1)).toNat) / 2 ^ (j * d % 8) % 2 ^ d
/-- Bytes from `need` on make no difference. -/
theorem natural_code {f X : Nat → Byte} {q d j need : Nat} (hX : ∀ i, i < need → X i = f (2 * (q * d) + i)) (h : j * d + d ≤ 8 * need) (d8 : d ≤ 8) :
    code f (natural d (16 * q + j)) d = lane16 X d j := by
  refine code_of fun m hm => ?_
  have e : ∀ g : Nat → Byte, le g 0 2 = (g 0).toNat + 256 * (g 1).toNat := fun g => by simp only [le, Nat.mul_zero, Nat.add_zero, Nat.zero_add]
  have b := bit_le (g := fun i => X (j * d / 8 + i)) (d := 2) (s := j * d % 8 + m) (by omega)
  rw [e] at b; simp only [Nat.add_zero] at b
  rw [b, hX _ (by omega)]
  unfold natural bit
  rw [show (16 * q + j) * d = 16 * (q * d) + j * d by rw [Nat.add_mul, Nat.mul_assoc]]
  rw [show (16 * (q * d) + j * d + m) / 8 = 2 * (q * d) + (j * d / 8 + (j * d % 8 + m) / 8) by omega, show (16 * (q * d) + j * d + m) % 8 = (j * d % 8 + m) % 8 by omega]
/-- The table `natUnpackTab` for `d` bits, as Go fills it: where the two bytes of each code are, how far to move them down, and the mask. -/
def natTab (d q i : Nat) : Byte := match q with
  | 0 => BitVec.ofNat 8 (i / 2 * d / 8 + i % 2)
  | 1 => BitVec.ofNat 8 ((8 + i / 2) * d / 8 + i % 2)
  | 2 => if i % 2 = 0 then BitVec.ofNat 8 (256 - i / 2 * d % 8) else 0
  | _ => BitVec.ofNat 8 (2 ^ d - 1)
end Minlz.Huffman
