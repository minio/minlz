import Minlz.TCB.AMD64.Cpu
import Minlz.TCB.CountAbi
import Minlz.TCB.SimdRunAbi
import Minlz.TCB.SimdEntAbi
import Minlz.TCB.HuffmanAbi
import Minlz.TCB.Jobs
import Minlz.TCB.Helpers
import Minlz.Simd.AVX512.Code
/-! How the functions for amd64 use the stack, and the tables that they read. check/check.py checks of the tables of Go and the assembly that they hold what is said here. -/
namespace Minlz.AMD64
open Minlz.Asm Minlz.Simd Minlz.Simd.Count
/-- `simdEntStatsAVX2` has its numbers in a table, 32 times each. check/check.py checks it of the table that Go has. -/
def EntTabOk (t : Nat → Nat) : Prop := ∀ r, r < 6 → ∀ j, j < 32 → t (32 * r + j) = [63, 2, 1, 33, 136, 199].getD r 0
def statsSym (g : Fn) (k : Nat) : Option String := if g = .ent ∧ k = 0 then some "simdEntStatsTab" else none
def statsTab (v : cpu.State) (g : Fn) : List (VG.Addr × Nat) := if g = .ent then [(v.syms "simdEntStatsTab", 192)] else []

end Minlz.AMD64

namespace Minlz.AMD64
open Minlz.Asm Minlz.Huffman Minlz.Encode Minlz.Encode.Helper
/-- None has a frame. -/
@[reducible] def helpLay (n : Nat) : Lay := encLay 0 8 0 16 n true fun _ => none
end Minlz.AMD64

namespace Minlz.AMD64
open Minlz.Asm Minlz.Huffman
open VG (Mem Addr)
/-- The name of its table, and what it holds: 9568 bytes, of which `decTab` says what each is. check/check.py checks this of the table that the
assembly has. -/
def huffSym : Nat → Option String | 0 => some "avx2DecTab" | _ => none
def HuffTabOk (t : Nat → Byte) : Prop := ∀ i, i < 9568 → t i = Huffman.AMD64.decTab i
def HuffTable (mem : Mem) (t : Addr) : Prop := HuffTabOk fun i => mem (t + BitVec.ofNat 64 i)

/-- The use of the stack: two slots in a frame of 16 bytes, below which Go saves BP, so that the arguments begin at 32(SP). -/
@[reducible] def huffLay : Lay := lay 2 32 32 huffSym
/-- The names of its tables, and what they hold: the masks `2 ^ n - 1` for `n` from 6 down to 1, 4 times each; for 2 to 5 bits the numbers from 0 on,
again and again; and for natural codes of 2 to 7 bits which bytes to move to each quadword, and where the codes begin in it. check/check.py checks
this of the tables that the assembly has. -/
def huffSym512 : Nat → Option String | 0 => some "decTernMask" | 1 => some "decPeriodic" | 2 => some "decNatShuf" | 3 => some "decNatCtrl" | _ => none
def HuffTabOk512 (mask per shuf ctrl : Nat → Byte) : Prop :=
  (∀ i, i < 24 → mask i = Huffman.AVX512.masks i) ∧ (∀ i, i < 256 → per i = Huffman.AVX512.periodic i) ∧ (∀ i, i < 384 → shuf i = Huffman.AVX512.natShuf i) ∧
  ∀ i, i < 48 → ctrl i = Huffman.AVX512.natCtrl i
def HuffTables512 (mem : Mem) (mask per shuf ctrl : Addr) : Prop :=
  HuffTabOk512 (fun i => mem (mask + BitVec.ofNat 64 i)) (fun i => mem (per + BitVec.ofNat 64 i)) (fun i => mem (shuf + BitVec.ofNat 64 i)) fun i => mem (ctrl + BitVec.ofNat 64 i)
@[reducible] def huffTabs512 (v : cpu.State) : List (Addr × Nat) := [(v.syms "decTernMask", 24), (v.syms "decPeriodic", 256), (v.syms "decNatShuf", 384), (v.syms "decNatCtrl", 48)]

/-- It has no frame. -/
@[reducible] def huffLay512 : Lay := lay 0 8 0 huffSym512
end Minlz.AMD64

namespace Minlz.AMD64
open Minlz.Asm Minlz.Huffman Minlz.Huffman.AMD64
open VG (Addr)
/-- Its frame of 512 bytes is an array. Go saves BP above it, so that the arguments begin at 528(SP). -/
@[reducible] def gatherLay : Lay := encLay 64 528 64 32 4 true fun _ => none
/-- The splits have no frame. check/check.py checks that Go's table holds what `TabOk` says. -/
def encSym : Nat → Option String | 0 => some "avx2EncTab" | _ => none
@[reducible] def partLay (n : Nat) : Lay := encLay 0 8 0 32 n true encSym
/-- None of them has a frame. -/
@[reducible] def encLay512 (n : Nat) (out : Bool) (sym : Nat → Option String) : Lay := encLay 0 8 0 0 n out sym
/-- The names of the tables for packing. `tabAt` says what they hold, and check/check.py checks this of the tables that the assembly has. -/
def packSym512 : Nat → Option String | 0 => some "packMasks" | 1 => some "packShufD2" | 2 => some "packShufD4" | 3 => some "packCompact" | 4 => some "packD3" | _ => none
def packTab512 (v : cpu.State) (k : Nat) : Addr := v.syms ((packSym512 k).getD "")
@[reducible] def packTabs512 (v : cpu.State) : List (Addr × Nat) := (List.range 5).map fun k => (packTab512 v k, AVX512.Pack.tabLen k)
def PackTabOk512 (t : Nat → Nat → Byte) : Prop := ∀ k, k < 5 → ∀ i, i < AVX512.Pack.tabLen k → t k i = AVX512.Pack.tabAt k i
def histSym : Nat → Option String | 0 => some "histTranspose" | _ => none
/-- What the table of `histAsm` holds: which byte goes where when 8 quadwords are turned into 64 bytes. -/
def HistTabOk (t : Nat → Byte) : Prop := ∀ i, i < 64 → t i = AVX512.turn i
/-- Its frame of 584 bytes is at the stack pointer. Go saves BP above it, so that the arguments begin at 600(SP). -/
@[reducible] def histLay : Lay := encLay 0 600 0 0 4 false histSym
end Minlz.AMD64

namespace Minlz.AMD64
open Minlz.Asm Minlz.Huffman Minlz.Search
/-- They have no frame, and vectors of `vec` bytes. -/
@[reducible] def packBitsLay (vec : Nat) : Lay := encLay 0 8 0 vec 6 false fun _ => none
end Minlz.AMD64

namespace Minlz.AMD64
open Minlz.Asm Minlz.Simd
open VG (Mem Addr)
/-- The names of the tables, and what the tables hold. `simdOffTab` is a Go variable of 256 numbers of 32 bits: for each offset symbol the
first offset, and in the top byte the number of raw bits. `simdPatternTab` has a row of 32 bytes for each offset up to 32. Byte `j` of a
copy from `r` back is byte `j % r` of the source: the row has that number, or 128 where that is `j` itself. check/check.py checks it of the
tables that Go has. -/
def simdSym : Nat → Option String | 0 => some "simdOffTab" | 1 => some "simdPatternTab" | _ => none
def TabOk (off : Nat → Nat) (pat : Nat → Nat → Nat) : Prop :=
  (∀ s, s < 176 → 1 ≤ s → off s = symBase s + symBits s * 2 ^ 24) ∧
  ∀ r, r < 33 → ∀ j, j < 32 → pat r j = 128 ∧ j = (if r = 0 then 0 else j % r) ∨ pat r j < 16 ∧ pat r j = if r = 0 then 0 else j % r
def Tables (mem : Mem) (off pat : Addr) : Prop :=
  TabOk (fun s => (mem.readW (off + BitVec.ofNat 64 (4 * s)) 32).toNat) (fun r j => (mem (pat + BitVec.ofNat 64 (32 * r + j))).toNat)

/-- The use of the stack: a flat loop has four slots. -/
@[reducible] def runLay (f : Bool) : Lay := if f then Run.lay 4 48 32 simdSym else Run.lay 0 24 32 simdSym
/-- How far the arguments are above the stack pointer, and what of the frame a loop writes to. One that has the content in a buffer of its own has 64 bytes there. -/
@[reducible] def entSp (r : Bool) : Nat := if r then 80 else 24
@[reducible] def entFr (r : Bool) (sp : Addr) : List VG.Region := if r then [⟨sp, 64⟩] else []
end Minlz.AMD64

namespace Minlz.AMD64
open Minlz.Asm Minlz.Simd
open Minlz.Simd.AVX512 (Esc)
open VG (Mem Addr)
/-- The names of the tables, and what they hold: `simdOffTab` as for AVX2; `simdPermTab`, whose byte `j` of row `r` is the number of the byte that byte `j` of a copy
from `r` back is of the source; `simdLowByteTab`, which is 4 times 0, 4 times 4, 4 times 8 and 4 times 12; and `simdIotaTab`, the numbers of 32 bits from 0 to 15.
check/check.py checks it of the tables that Go has. -/
def simdSym512 : Nat → Option String | 0 => some "simdOffTab" | 1 => some "simdPermTab" | 2 => some "simdLowByteTab" | 3 => some "simdIotaTab" | _ => none
def TabOk512 (off : Nat → Nat) (perm : Nat → Nat → Nat) (low iota : Nat → Nat) : Prop :=
  (∀ s, s < 176 → 1 ≤ s → off s = symBase s + symBits s * 2 ^ 24) ∧ (∀ r, r < 33 → ∀ j, j < 32 → perm r j = if r = 0 then 0 else j % r) ∧
  (∀ j, j < 16 → low j = j / 4 * 4) ∧ ∀ i, i < 16 → iota i = i
def Tables512 (mem : Mem) (off perm low iota : Addr) : Prop :=
  TabOk512 (fun s => (mem.readW (off + BitVec.ofNat 64 (4 * s)) 32).toNat) (fun r j => (mem (perm + BitVec.ofNat 64 (32 * r + j))).toNat)
    (fun j => (mem (low + BitVec.ofNat 64 j)).toNat) fun i => (mem.readW (iota + BitVec.ofNat 64 (4 * i)) 32).toNat
@[reducible] def tabs512 (off perm low iota : Addr) : List (Addr × Nat) := [(off, 1024), (perm, 1056), (low, 16), (iota, 64)]

/-- The use of the stack by the loops that do not check the room: 320 bytes of arrays, or 576 in those for many escapes, and two slots. Four arguments are slots too. -/
@[reducible] def execLay512 (a : Call) : Esc → Lay | .many => lay a 608 0 simdSym512 74 72 4 24 | _ => lay a 352 0 simdSym512 42 40 4 24
/-- The use of the stack: 320 bytes of arrays, or 576 in the loops for many escapes, and 13 slots. Above them are BP and the return address. -/
@[reducible] def runLay512 : Esc → Lay | .many => Run.lay 85 696 0 simdSym512 72 | _ => Run.lay 53 440 0 simdSym512 40
/-- The loops for blocks with a phrase book have one more table, `simdEntTab`: 64 bytes each of the first token for an entry, of what is taken from a fourth of such a token for
the number of raw bits, and of the bits that a fourth of it has. -/
def entSym512 (k : Nat) : Option String := if k = 4 then some "simdEntTab" else simdSym512 k
def EntTabOk512 (t : Nat → Nat) : Prop := ∀ r, r < 3 → ∀ j, j < 64 → t (64 * r + j) = [136, 34, 63].getD r 0
end Minlz.AMD64
