import Minlz.Spec.Encode
/-! # What an encoder of plain blocks with a phrase book must give back

`encodeBlockDictA5Asm` and its kin may copy entries of a dictionary's phrase book. They say whether they did, as only a block of type 5 can: Go writes a
block without entries as one of type 3, where the same bytes can mean something else. This follows section 2.5 of `SPEC_DICT.md`.

This file is trusted, like `Minlz/Spec/Encode.lean`. -/
namespace Minlz.Block

/-- The length of the operation that `src` starts with is in its shortest form, in a block of type 5. An entry's number is too: there are two bytes for it only if
it does not fit in the form with one, which has 6 bits for it behind literals, and 8 without. -/
def shortOp5 : List Byte → Bool
  | [] => true
  | tag :: src =>
    if isEntry tag then
      match entry (tag.toNat / 8) src with
      | some (lits, e, _) => tag.toNat / 8 ≤ 26 || (if lits = 0 then 256 ≤ e else 64 ≤ e)
      | none => false
    else shortOp (tag :: src)
/-- What follows that operation. -/
def rest5 : List Byte → Option (List Byte)
  | [] => none
  | tag :: src =>
    if isEntry tag then (entry (tag.toNat / 8) src).map fun (lits, _, r) => r.drop lits
    else (op 0 (tag :: src)).map fun (o, r) => r.drop o.lits
/-- So are all of them. -/
def shorts5 : Nat → List Byte → Bool
  | _, [] => true
  | 0, _ => false
  | fuel + 1, src => shortOp5 src && match rest5 src with | some r => shorts5 fuel r | none => false

/-- `b` is a block of `src` with a dictionary of this `content` and this `book`, and `last` as the offset for a repeat at the start. It is of type 5 if `entries`
is true, and otherwise of type 3. -/
structure BookEncodes (book : Book) (content : List Byte) (last : Nat) (entries : Bool) (src b : List Byte) : Prop where
  decodes : dictDecode (if entries then some book else none) content last src.length b = some src
  small : b.length ≤ src.length
  short : (if entries then shorts5 b.length b else shorts b.length b) = true

/-- Entry 2 after two literals "xy", and entry 1. -/
example : BookEncodes (fun | 1 => [97, 97] | 2 => [98, 99, 100] | _ => []) [] 1 true [120, 121, 98, 99, 100, 97, 97] [0xcc, 0x42, 120, 121, 0xd4, 1] := by
  constructor <;> decide
/-- Number 63 behind a literal does not need two bytes, and 64 does. -/
example : shortOp5 [0xdc, 63, 0, 120] = false := by decide
example : shortOp5 [0xdc, 64, 0, 120] = true := by decide
end Minlz.Block
