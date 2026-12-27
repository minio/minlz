import Minlz.TCB.ARM64.Cpu
import Minlz.TCB.SimdRunAbi
import Minlz.TCB.SimdEntAbi
import Minlz.TCB.HuffmanAbi
import Minlz.TCB.Jobs
/-! How the functions for arm64 use the stack, and the tables that they read. check/check.py checks of the tables of Go that they hold what is said here. -/
namespace Minlz.ARM64
open Minlz.Asm Minlz.Huffman
open VG (Mem Addr)
/-- The names of its tables, and what they hold: `merge` is Go's `mergeTab`, of 2 times 256 rows of 16 bytes, and `nat` is `natUnpackTab`,
with 4 rows of 16 bytes for each number of bits. check/check.py checks this of the tables that Go has. -/
def huffSym : Nat → Option String | 0 => some "mergeTab" | 1 => some "natUnpackTab" | _ => none
def HuffTabOk (merge nat : Nat → Byte) : Prop :=
  (∀ b, b < 256 → ∀ j, j < 16 → merge (b * 16 + j) = row0 b j ∧ merge (4096 + b * 16 + j) = row1 b j) ∧
  ∀ d, d < 8 → 2 ≤ d → ∀ q, q < 4 → ∀ i, i < 16 → nat (d * 64 + 16 * q + i) = natTab d q i
def HuffTables (mem : Mem) (merge nat : Addr) : Prop := HuffTabOk (fun i => mem (merge + BitVec.ofNat 64 i)) fun i => mem (nat + BitVec.ofNat 64 i)

end Minlz.ARM64

namespace Minlz.ARM64
open Minlz.Asm Minlz.Huffman
/-- The names of the tables. check/check.py checks that those of Go hold what `P16Ok`, `CtabOk` and `packTab` say. -/
def fullSym : Nat → Option String | 0 => some "p16A" | 1 => some "p16B" | _ => none
def rightSym : Nat → Option String | 0 => some "ctab" | _ => none
def packSym : Nat → Option String | 0 => some "natPackTab" | _ => none
/-- They have no frame, and `n` arguments. -/
@[reducible] def neonLay (n : Nat) (out : Bool) (sym : Nat → Option String) : Lay := encLay 0 8 0 16 n out sym
end Minlz.ARM64

namespace Minlz.ARM64
open Minlz.Asm Minlz.Huffman Minlz.Search
/-- It has no frame. -/
@[reducible] def packBitsLay : Lay := encLay 0 8 0 16 6 false fun _ => none
end Minlz.ARM64

namespace Minlz.ARM64
open Minlz.Asm Minlz.Simd
open VG (Mem Addr)
/-- The names of the tables, and what the tables hold. `simdOffTabNEON` is a Go variable of 256 numbers of 64 bits: for each offset symbol a
mask of its raw bits, from bit 32 on how many there are, and from bit 40 on the first offset; and 0 for symbol 0. `simdPermTabNEON` has a
row of 32 bytes for each offset up to 32. Byte `j` of a copy from `r` back is byte `j % r` of the source: the row has that number.
check/check.py checks it of the tables that Go has. -/
def simdSym : Nat → Option String | 0 => some "simdOffTabNEON" | 1 => some "simdPermTabNEON" | _ => none
def TabOk (off : Nat → Nat) (pat : Nat → Nat → Nat) : Prop :=
  off 0 = 0 ∧ (∀ s, s < 176 → 1 ≤ s → off s = 2 ^ symBits s - 1 + symBits s * 2 ^ 32 + symBase s * 2 ^ 40) ∧
  ∀ r, r < 33 → ∀ j, j < 32 → pat r j = if r = 0 then 0 else j % r
def Tables (mem : Mem) (off pat : Addr) : Prop :=
  TabOk (fun s => (mem.readW (off + BitVec.ofNat 64 (8 * s)) 64).toNat) (fun r j => (mem (pat + BitVec.ofNat 64 (32 * r + j))).toNat)

/-- How far the arguments are above the stack pointer, and what of the frame a loop writes to. One that has the content in a buffer of its own has 64 bytes there. -/
@[reducible] def entSp (r : Bool) : Nat := if r then 88 else 8
@[reducible] def entFr (r : Bool) (sp : Addr) : List VG.Region := if r then [⟨sp + 8, 64⟩] else []
@[reducible] def entBuf (r : Bool) : Option (Nat × Nat) := if r then some (2, 8) else none
end Minlz.ARM64
