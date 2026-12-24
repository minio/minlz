import Minlz.Machine
/-! What `histAsm` has to do: count how often each byte occurs. Trusted. -/
namespace Minlz.Huffman
open Minlz.Asm

/-- How many `i` below `n` have the property `p`. -/
def cnt (p : Nat → Bool) (n : Nat) : Nat := (List.range n).countP p
/-- How often the byte `b` is among the first `n` bytes of `f`. -/
def times (f : Nat → Byte) (n b : Nat) : Nat := cnt (fun i => (f i).toNat == b) n
/-- `h'` has 256 counters of 4 bytes, and each of them is that of `h` and how often its byte is in `src`, modulo 2^32. -/
def Counted (h : Nat → Byte) (src : Nat → Byte) (n : Nat) (h' : Nat → Byte) : Prop :=
  ∀ b, b < 256 → le h' (4 * b) 4 = (le h (4 * b) 4 + times src n b) % 4294967296
end Minlz.Huffman
