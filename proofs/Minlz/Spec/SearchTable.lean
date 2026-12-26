import Minlz.Machine
/-! What the table of a search holds, after SPEC_SEARCH.md 2 and `setBit` in search_index.go. Go fills a table with a byte for each entry first, 255 if the
entry is set and 0 if not, and `packBits` makes the real one of it, which has a bit for each entry. -/
namespace Minlz.Search
open Minlz.Asm

/-- `t` has the `n` entries of `b`, one bit each: entry `i` is bit `i % 8` of byte `i / 8`, counted from the lowest bit. -/
def Bits (b t : Nat → Byte) (n : Nat) : Prop := ∀ i, i < n → (t (i / 8)).toNat / 2 ^ (i % 8) % 2 = if b i = 255 then 1 else 0
/-- Each of the `n` entries of `b` is 0 or 255. -/
def Entries (b : Nat → Byte) (n : Nat) : Prop := ∀ i, i < n → b i = 0 ∨ b i = 255
end Minlz.Search
