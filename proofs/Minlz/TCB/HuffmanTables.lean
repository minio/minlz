import Minlz.Syntax
/-! What the tables of the Huffman decoder and encoder hold. check/check.py checks it of the tables that Go and the assembly have. -/
namespace Minlz.Huffman
open Minlz.Asm
/-- The two rows of the table for the low and the high 8 bits, as Go fills it: their difference is, for a value of the right child, which of its next
ones it is, and for one of the left child, 240 less that. -/
def row0 (b j : Nat) : Byte := BitVec.ofNat 8 (if j < 8 then (if b / 2 ^ j % 2 = 1 then pop j b else 240 + pop j b - j) else pop 8 b)
def row1 (b j : Nat) : Byte := BitVec.ofNat 8 (if j < 8 then 0 else if b / 2 ^ (j - 8) % 2 = 1 then 256 - pop (j - 8) b else 272 + j - pop (j - 8) b)
end Minlz.Huffman

namespace Minlz.Huffman
open Minlz.Asm
/-- The table `natUnpackTab` for `d` bits, as Go fills it: where the two bytes of each code are, how far to move them down, and the mask. -/
def natTab (d q i : Nat) : Byte := match q with
  | 0 => BitVec.ofNat 8 (i / 2 * d / 8 + i % 2)
  | 1 => BitVec.ofNat 8 ((8 + i / 2) * d / 8 + i % 2)
  | 2 => if i % 2 = 0 then BitVec.ofNat 8 (256 - i / 2 * d % 8) else 0
  | _ => BitVec.ofNat 8 (2 ^ d - 1)
end Minlz.Huffman

namespace Minlz.Huffman
open Minlz.Asm
/-- The table `natPackTab` for `d` bits, as Go fills it: which bytes to keep at the end, and how far to move the lanes of 1, 2, 4 and 8 bytes. -/
def packTab (d q i : Nat) : Byte := match q with
  | 0 => let b := (32 - 4 * d - 4 * (d % 2)) / 8; if i < d then BitVec.ofNat 8 (b + i) else if i < 2 * d then BitVec.ofNat 8 (8 + b + (i - d)) else 255
  | 1 => if i % 2 = 0 then BitVec.ofNat 8 (8 - d) else 0
  | 2 => if i % 4 = 0 then BitVec.ofNat 8 (8 - d) else if i % 4 = 2 then BitVec.ofNat 8 (256 - (8 - d)) else 0
  | 3 => if i % 8 = 0 then BitVec.ofNat 8 (2 * (8 - d)) else if i % 8 = 4 then BitVec.ofNat 8 (256 - 2 * (8 - d)) else 0
  | _ => if i % 8 = 0 then BitVec.ofNat 8 (256 - 4 * (d % 2)) else 0
end Minlz.Huffman

namespace Minlz.Huffman
open Minlz.Asm
/-- Where rank `t` of 16 with the bits `w` goes: those with a 0 to the front, in order, and those with a 1 to the back, the first one last. -/
def spot (w t : Nat) : Nat := if w / 2 ^ t % 2 = 1 then 15 - pop t w else t - pop t w
/-- What Go's tables `p16A` and `p16B` hold: at the place of each rank its number, for the low and the high 8 bits, and 0 where the other table
has a number. -/
def P16Ok (a b : Nat → Byte) : Prop :=
  (∀ m, m < 256 → (∀ k, k < 8 → a (m * 16 + spot m k) = BitVec.ofNat 8 k) ∧ ∀ j, j < 16 → 8 ≤ j + pop 8 m → j + pop 8 m < 16 → a (m * 16 + j) = 0) ∧
  ∀ m, m < 256 → (∀ k, k < 8 → b (m * 32 + if m / 2 ^ k % 2 = 1 then 15 - pop k m else 8 + k - pop k m) = BitVec.ofNat 8 (8 + k)) ∧ ∀ j, j < 32 → j < 8 ∨ 16 ≤ j → b (m * 32 + j) = 0
/-- What `ctab` holds, of 2 times 256 rows of 8 bytes: the numbers of the bits that are 1, and the same plus 8. -/
def CtabOk (c : Nat → Byte) : Prop :=
  ∀ m, m < 256 → ∀ k, k < 8 → m / 2 ^ k % 2 = 1 → c (m * 8 + pop k m) = BitVec.ofNat 8 k ∧ c (2048 + (m * 8 + pop k m)) = BitVec.ofNat 8 (8 + k)
end Minlz.Huffman

namespace Minlz.Huffman.Packs
open Minlz.Asm
def maskByte (left : Bool) (k : Nat) : Byte := BitVec.ofNat 8 (if left then 255 * 2 ^ k else 255 / 2 ^ k)
def Masked (left : Bool) (k : Nat) : Prop := 0 < k ∧ k < if left then 8 else 7
end Minlz.Huffman.Packs

namespace Minlz.Huffman.Packs
open Minlz.Asm
/-- The five rows of the table `avx2EncTab` for `d` bits, each of 32 bytes. The code for AVX-512 has the first three in registers. -/
def mulTab (d r j : Nat) : Byte := match r with
  | 0 => if j % 2 = 0 then 1 else BitVec.ofNat 8 (2 ^ d)
  | 1 => lanes 2 (fun i => if i % 2 = 0 then 1 else 2 ^ (2 * d)) j
  | 2 => lanes 8 (fun _ => 2 ^ (4 * d) - 1) j
  | 3 => lanes 8 (fun _ => 2 ^ 64 - 2 ^ (4 * d)) j
  | _ => if j % 16 < d then BitVec.ofNat 8 (j % 16) else if j % 16 < 2 * d then BitVec.ofNat 8 (8 + (j % 16 - d)) else 128
end Minlz.Huffman.Packs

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

end Minlz.Huffman.AMD64

namespace Minlz.Huffman.AMD64
open Minlz.Asm
/-- 48 bytes in both architectures' tables: the numbers from 0 to 15, and 16 times 128 on each side. -/
def shiftTab (i : Nat) : Byte := BitVec.ofNat 8 (if 16 ≤ i ∧ i < 32 then i - 16 else 128)
end Minlz.Huffman.AMD64

namespace Minlz.Huffman.AMD64.Partition
open Minlz.Asm
/-- What `avx2EncTab` holds for the splits: the rows of `P16Ok`; the numbers of the bits that are 1, of 8, and 128 after them; the same plus 8, `q` places further on,
for each `q` up to 8, with 128 before them; the table that moves bytes; and the numbers from 15 down to 0. -/
structure TabOk (t : Nat → Byte) : Prop where
  p16 : P16Ok t fun i => t (4096 + i)
  low : ∀ b, b < 256 → (∀ j, j < 8 → b / 2 ^ j % 2 = 1 → t (12288 + (b * 16 + pop j b)) = BitVec.ofNat 8 j) ∧ ∀ j, j < 16 → pop 8 b ≤ j → t (12288 + (b * 16 + j)) = 128
  high : ∀ q, q < 9 → ∀ b, b < 256 → (∀ j, j < 8 → b / 2 ^ j % 2 = 1 → t (16384 + (q * 4096 + b * 16 + (q + pop j b))) = BitVec.ofNat 8 (8 + j)) ∧ ∀ j, j < q → t (16384 + (q * 4096 + b * 16 + j)) = 128
  shift : ∀ i, i < 48 → t (53248 + i) = shiftTab i
  back : ∀ i, i < 16 → t (53296 + i) = BitVec.ofNat 8 (15 - i)
end Minlz.Huffman.AMD64.Partition

namespace Minlz.Huffman.AMD64.Pack
open Minlz.Asm Packs
/-- Where the masks are in the table: 32 bytes with 255 * 2^k or 255 / 2^k. -/
def mask : Bool → Nat → Nat
  | true, k => [0, 53632, 53312, 53568, 53344, 53728, 53376, 53664].getD k 0
  | false, k => [0, 53696, 53600, 54080, 54112, 54464, 54496].getD k 0
end Minlz.Huffman.AMD64.Pack

namespace Minlz.Huffman.AMD64.Pack
open Minlz.Asm Packs
/-- Where the rows for `d` bits are. -/
def natOff : Nat → Nat | 2 => 53408 | 3 => 53760 | 4 => 53920 | 5 => 54144 | 6 => 54304 | _ => 54528
/-- The table has them. 4 bits need only the first. -/
def NatRows (d : Nat) (t : Nat → Byte) : Prop := ∀ r, r < 5 → (d = 4 → r = 0) → ∀ j, j < 32 → t (natOff d + 32 * r + j) = mulTab d r j
end Minlz.Huffman.AMD64.Pack

namespace Minlz.Huffman.AMD64.Pack
open Minlz.Asm Packs
/-- What `avx2EncTab` holds for `packAVX2Asm`: the rows for each number of bits, the table that moves bytes, and the masks for vertical codes. -/
structure PackOk (t : Nat → Byte) : Prop where
  rows : ∀ d, d < 8 → 2 ≤ d → NatRows d t
  shift : ∀ i, i < 48 → t (53248 + i) = shiftTab i
  masks : ∀ k, k < 8 → ∀ l, Masked l k → ∀ i, i < 32 → t (mask l k + i) = maskByte l k
end Minlz.Huffman.AMD64.Pack

namespace Minlz.Huffman.AVX512
open Minlz.Asm
/-- What `decTernMask`, `decPeriodic`, `decNatShuf` and `decNatCtrl` have. -/
def masks (i : Nat) : Byte := BitVec.ofNat 8 (2 ^ (6 - i / 4) - 1)
def periodic (i : Nat) : Byte := BitVec.ofNat 8 (i % 64 % 2 ^ (i / 64 + 2))
def natShuf (i : Nat) : Byte := BitVec.ofNat 8 ((i / 64 + 2) * (i % 64 / 8) + i % 8)
def natCtrl (i : Nat) : Byte := BitVec.ofNat 8 ((i / 8 + 2) * (i % 8))
end Minlz.Huffman.AVX512

namespace Minlz.Huffman.AVX512.Pack
open Minlz.Asm Packs
/-- The table that moves the low `d` bytes of each 8 together. -/
def compact (d j : Nat) : Byte := if j < 8 * d then BitVec.ofNat 8 (j / d * 8 + j % d) else 0
/-- Every `8 / d`-th code. -/
def every (d k j : Nat) : Byte := if j < 8 * d then BitVec.ofNat 8 (k + 8 / d * j) else 0
/-- `packD3`: 4 masks, each for 2 of 8 codes, and for each of them how far to move them. -/
def three (i : Nat) : Byte := byteOf ([0x0000000700000007, 0x0000070000000700, 0x0007000000070000, 0x0700000007000000, 0x0000000000081C00, 0x0000000000292105, 0x00000000002E120A, 0x0000000000331700].getD (i / 8) 0) (i % 8)
end Minlz.Huffman.AVX512.Pack

namespace Minlz.Huffman.AVX512.Pack
open Minlz.Asm Packs
/-- The tables `packMasks`, `packShufD2`, `packShufD4`, `packCompact` and `packD3`: how long they are, and what is in them. -/
def tabLen : Nat → Nat | 0 => 64 | 1 => 256 | 2 => 128 | 3 => 256 | _ => 64
def tabAt : Nat → Nat → Byte
  | 0, i => maskByte (decide (i / 4 < 8)) (i / 4 % 8)
  | 1, i => every 2 (i / 64) (i % 64)
  | 2, i => every 4 (i / 64) (i % 64)
  | 3, i => compact ([3, 5, 6, 7].getD (i / 64) 0) (i % 64)
  | _, i => three i
end Minlz.Huffman.AVX512.Pack

namespace Minlz.Huffman.AVX512
open Minlz.Asm
/-- `histTranspose`. -/
def turn (i : Nat) : Byte := BitVec.ofNat 8 (i % 8 * 8 + i / 8)
end Minlz.Huffman.AVX512
