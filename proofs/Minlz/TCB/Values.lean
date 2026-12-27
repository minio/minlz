/-! Bytes, and numbers in memory and in vectors. -/
namespace Minlz.Asm

abbrev Byte := BitVec 8
abbrev Bytes := List (BitVec 8)

inductive Arch | amd64 | arm64

/-- The little-endian number in `w` bytes at `a`. -/
def le (m : Nat → Byte) (a : Nat) : Nat → Nat
  | 0 => 0
  | w + 1 => (m a).toNat + 256 * le m (a + 1) w
theorem le_succ (m : Nat → Byte) (a w : Nat) : le m a (w + 1) = (m a).toNat + 256 * le m (a + 1) w := by simp only [le]
/-! From here on a load stays closed. To tell whether two numbers are the same, `omega` would unfold it, byte by byte, which takes seconds. -/
attribute [irreducible] le
def byteOf (v j : Nat) : Byte := BitVec.ofNat 8 (v / 256 ^ j)
/-- The vector with the lanes `g`, of `k` bytes each. -/
def lanes (k : Nat) (g : Nat → Nat) (j : Nat) : Byte := byteOf (g (j / k)) (j % k)
/-- How many of the low `n` bits are 1. -/
def pop : Nat → Nat → Nat
  | 0, _ => 0
  | n + 1, v => v % 2 + pop n (v / 2)
end Minlz.Asm
