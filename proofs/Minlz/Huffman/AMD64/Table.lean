import Minlz.Huffman.Steps
/-! The table `avx2DecTab` of amd64's Huffman decoder. -/
namespace Minlz.Huffman.AMD64
open Minlz.Asm

/-- For the low and the high 8 of 16 bits: the sum of both is, for a value of the right child, which of its next ones it is, and for one of
the left child, 255 less that. -/
def sum0 (b j : Nat) : Byte := BitVec.ofNat 8 (if j < 8 then (if b / 2 ^ j % 2 = 1 then pop j b else 255 + pop j b - j) else pop 8 b)
def sum1 (b j : Nat) : Byte := BitVec.ofNat 8 (if j < 8 then 0 else if b / 2 ^ (j - 8) % 2 = 1 then pop (j - 8) b else 255 + pop (j - 8) b - j)
/-- For natural codes of `d` bits: where the two bytes of each code are, and what moves the code to the top of these. -/
def nat3 (d q i : Nat) : Byte := match q with
  | 0 => BitVec.ofNat 8 (i / 2 * d / 8 + i % 2)
  | 1 => BitVec.ofNat 8 ((8 + i / 2) * d / 8 + i % 2)
  | _ => byteOf (2 ^ (16 - d - i / 2 * d % 8)) (i % 2)
/-- Bytes that fill 32 places each. -/
def fills : List Nat := [127, 1, 126, 3, 124, 7, 120, 15, 112, 31, 96, 63, 64, 60, 48, 24, 30, 16, 28, 4, 6]
/-- Byte `i` of the table. -/
def decTab (i : Nat) : Byte :=
  if i < 4096 then sum0 (i / 16) (i % 16)
  else if i < 8192 then sum1 ((i - 4096) / 16) (i % 16)
  else if i < 8224 then BitVec.ofNat 8 ((i - 8192) / 8)
  else if i < 8256 then BitVec.ofNat 8 (2 ^ (i % 8))
  else if i < 8304 then BitVec.ofNat 8 (if 8272 ≤ i ∧ i < 8288 then i - 8272 else 128)
  else if i < 8320 then 0
  else if i < 8896 then nat3 (2 + (i - 8320) / 96) ((i - 8320) % 96 / 32) (i % 16)
  else BitVec.ofNat 8 (fills.getD ((i - 8896) / 32) 0)

/-- The table is in memory. -/
structure Tab (W : World) (m0 : Nat → Byte) : Prop where
  ro : ∀ i w, i + w ≤ 9568 → W.ro (W.glob 0 + i) w
  val : ∀ i, i < 9568 → m0 (W.glob 0 + i) = decTab i
variable {W : World} {A : Adrs} {P : Prog} {ops : List Op} {m0 m : Nat → Byte}
theorem Tab.rd (T : Tab W m0) {a w : Nat} (i : Nat) (e : a = W.glob 0 + i) (h : i + w ≤ 9568) : W.ro a w := e ▸ T.ro i w h
theorem Tab.at (T : Tab W m0) (E : Env W A P ops m0) (K : Kept W m0 m) {a : Nat} (i : Nat) (e : a = W.glob 0 + i) {j : Nat} (h : i + j < 9568) : m (a + j) = decTab (i + j) := by
  rw [← T.val _ h, e, Nat.add_assoc]; exact E.byte K (T.ro (i + j) 1 (by omega)) (j := 0) (by decide)
theorem Tab.top (T : Tab W m0) (E : Env W A P ops m0) : W.glob 0 + 9568 < 281474976710656 := (E.sep _ _ (T.ro 0 9568 (by decide)) (by decide)).2.2
end Minlz.Huffman.AMD64
