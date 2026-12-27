import Minlz.TCB.Format.Simd
/-! # What a block can be read as

The header of a block, and its types: 1.0 and 1.1 of `SPEC.md`, 1.0 and 1.1 of `SPEC_SIMD.md`, and 2 to 2.2 of `SPEC_DICT.md`. `Body.unique` and `Block.unique` prove that no block can be read in two ways.

This file is trusted. -/
namespace Minlz.Fmt
open Minlz.Block (Byte)

/-- 8 MiB -/
def maxSize : Nat := 2 ^ 23
/-- 1.1: the number in front of a block has its size and its type. -/
def Header (h : List Byte) (type size : Nat) : Prop := Varint h (size + 2 ^ 24 * type)

/-- A block without the indicator byte, as a file has it. A block that uses a dictionary has at least one byte of output, and at most 8 MiB together with the content.
A plain block is not bigger than its output, less the header, and a SIMD block with its header is at least 64 bytes smaller. -/
inductive Body (dict : Option Dict) : (type : Nat) → (b out : List Byte) → Prop
  | plain {h ops out} : Header h 0 out.length → 1 ≤ out.length → out.length ≤ maxSize → ops.length ≤ out.length → Ops .none 1 [] ops out → Body dict 0 (h ++ ops) out
  | simd {h b out} : Header h 1 out.length → out.length ≤ maxSize → (h ++ b).length + 64 ≤ out.length → Simd true false .none out.length b out → Body dict 1 (h ++ b) out
  | plainDict {type d book h ops out} : dict = some d → (type = 3 ∧ book = .none ∨ type = 5 ∧ book.isSome ∧ book = d.book) → Header h type out.length → 1 ≤ out.length →
      d.content.length + out.length ≤ maxSize → ops.length ≤ out.length → Ops book d.last d.content ops (d.content ++ out) → Body dict type (h ++ ops) out
  | simdDict {type d ent h b out} : dict = some d → (type = 2 ∧ ent = false ∨ type = 4 ∧ ent = true ∧ d.book.isSome) → Header h type out.length → 1 ≤ out.length →
      d.content.length + out.length ≤ maxSize → (h ++ b).length + 64 ≤ out.length → Simd false ent d out.length b out → Body dict type (h ++ b) out

/-- A block on its own, with the indicator byte 0. Nothing behind that is an empty block, and a size of 0 means that the output follows as it is. -/
inductive Block (dict : Option Dict) : (b out : List Byte) → Prop
  | empty : Block dict [0] []
  | stored {h out} : Header h 0 0 → 1 ≤ out.length → out.length ≤ maxSize → Block dict (0 :: (h ++ out)) out
  | body {type b out} : Body dict type b out → Block dict (0 :: b) out
end Minlz.Fmt
