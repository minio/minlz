import Minlz.Spec.Dict
/-! # What an encoder of plain blocks must give back

`encodeBlockAsm` and its kin turn `src` into the operations of a block, or return 0 where they find nothing to gain. A decoder
accepts more than an encoder may write, so this asks for more than that decoding gives `src` back.

This file is trusted. -/
namespace Minlz.Block

/-- A length whose value in the tag is `v`, as `length` reads it, is not longer than it has to be: the number in the bytes that
follow does not fit in one byte fewer. -/
def short (v ext : Nat) (src : List Byte) : Bool :=
  v ≤ ext || match num (v - ext + 1) src with | some (n, _) => 256 ^ (v - ext) ≤ n | none => false

/-- So is the length of the operation that `src` starts with. -/
def shortOp : List Byte → Bool
  | [] => true
  | tag :: src =>
    let v := tag.toNat / 4
    match tag.toNat % 4 with
    | 0 => short (v / 2) 29 src
    | 1 => true -- its extra length is always one byte
    | 2 => short v 61 (src.drop 2)
    | _ => v % 2 = 0 || match num 3 src with | some (x, r) => short ((v + 64 * x) / 8 % 64) 61 r | none => false

/-- So are the lengths of all operations. -/
def shorts : Nat → List Byte → Bool
  | _, [] => true
  | 0, _ => false
  | fuel + 1, src => shortOp src && match op 0 src with | some (o, r) => shorts fuel (r.drop o.lits) | none => false

/-- `b` is a block of `src`, less its header. -/
structure Encodes (src b : List Byte) : Prop where
  /-- It decodes to `src`. So every offset stays within the output, and nothing is cut short or left over. -/
  decodes : decode src.length b = some src
  /-- `SPEC.md` 1.1: a block is not larger than what it decodes to. -/
  small : b.length ≤ src.length
  /-- Every length is in its shortest form. -/
  short : shorts b.length b = true

/-- The same with a dictionary of this `content`, and `last` as the offset for a repeat at the start: the block follows the content. -/
structure DictEncodes (content : List Byte) (last : Nat) (src b : List Byte) : Prop where
  decodes : dictDecode none content last src.length b = some src
  small : b.length ≤ src.length
  short : shorts b.length b = true

/-- A literal "xab", then 4 bytes from 2 back. -/
example : Encodes [120, 97, 98, 97, 98, 97, 98] [0x10, 120, 97, 98, 0x41, 0] := by constructor <;> decide
/-- 30 bytes need the first long form, and 29 do not. -/
example : short 29 29 [0] = true := by decide
/-- 285 bytes in two bytes, where one is enough, and 286, which need two. -/
example : short 30 29 [255, 0] = false := by decide
example : short 30 29 [0, 1] = true := by decide
end Minlz.Block
