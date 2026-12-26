import Minlz.Huffman.Jobs
import Minlz.Spec.SearchTable
/-! The contract of `packBits`, for both architectures. -/
namespace Minlz.Search
open Minlz.Asm Minlz.Huffman
open VG (Addr)

/-- The `n` entries at `src` are packed into the `n / 8` bytes at `dst`. `n` is a multiple of `w`. `c` and `c'` are the capacities of Go's slices, which the code does not look at. -/
def packBits (w : Nat) (dst src : Addr) (n : Nat) (c c' : BitVec 64) : Job where
  args := [dst, BitVec.ofNat 64 (n / 8), c, src, BitVec.ofNat 64 n, c']
  out := false
  writes := [(dst, n / 8)]
  reads := [(src, n)]
  fine mem := n % w = 0 ∧ Entries (buf mem src) n
  does mem m _ := Bits (buf mem src) (fun i => m (dst.toNat + i)) n
end Minlz.Search
