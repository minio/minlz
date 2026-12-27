import Minlz.TCB.Jobs
import Minlz.Huffman.EncodeAbi
import Minlz.Huffman.Pack
import Minlz.TCB.Histogram
/-! The contracts of the functions that encode Huffman blocks, for both architectures: what each is called with, and what it does. -/
namespace Minlz.Huffman
open Minlz.Asm
open VG (Mem Addr)

theorem flat_buf {mem : Mem} {A : Addr} {i : Nat} : flat mem (A.toNat + i) = buf mem A i := by simp [flat, buf, BitVec.ofNat_add]

/-! ### The functions -/
end Minlz.Huffman
