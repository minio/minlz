import Minlz.Spec.Block
/-! # MinLZ blocks that use a dictionary

What the operations of a block of type 3 or 5 decode to. This follows sections 2.1 and 2.5 of `SPEC_DICT.md`, and is the format of
`Block` with three changes: the output starts with the content of the dictionary, the offset for a repeat starts at what the dictionary says, and
a block of type 5 can copy entries of the phrase book.

This file is trusted, like `Minlz/Spec/Block.lean`. -/
namespace Minlz.Block

/-- A phrase book (1.4): the bytes of each entry, by its number. Entries that it does not have are empty. -/
abbrev Book := Nat → List Byte

/-- 2.5: the entry operations are the repeats with length values 25 to 28. After such a tag: how many literals come before the entry, the number of
the entry, and what follows that. -/
def entry (v : Nat) (src : List Byte) : Option (Nat × Nat × List Byte) :=
  if v = 25 then (num 1 src).map fun (x, src) => (x / 64 + 1, x % 64, src)
  else if v = 26 then (num 1 src).map fun (x, src) => (0, x, src)
  else if v = 27 then (num 2 src).map fun (x, src) => (x / 16384 + 1, x % 16384, src)
  else (num 2 src).map fun (x, src) => (0, x, src)
/-- Whether a tag is that of an entry operation. -/
def isEntry (tag : Byte) : Prop := tag.toNat % 8 = 4 ∧ 25 ≤ tag.toNat / 8 ∧ tag.toNat / 8 ≤ 28
instance (tag : Byte) : Decidable (isEntry tag) := inferInstanceAs (Decidable (_ ∧ _))

/-- Do one operation, as `step` does. A block of type 5 has a book. An entry operation leaves the offset for later repeats as it is. -/
def dictStep (book : Option Book) (size last : Nat) (src out : List Byte) : Option (Nat × List Byte × List Byte) :=
  match book, src with
  | some book, tag :: src =>
    if isEntry tag then do
      let (lits, e, src) ← entry (tag.toNat / 8) src
      if lits > src.length ∨ out.length + lits + (book e).length > size then none else
      some (last, src.drop lits, out ++ src.take lits ++ book e)
    else step size last (tag :: src) out
  | _, src => step size last src out

/-- All operations, to the end of the block. -/
def dictSteps (book : Option Book) (size : Nat) : Nat → Nat → List Byte → List Byte → Option (List Byte)
  | _, _, [], out => some out
  | 0, _, _, _ => none
  | fuel + 1, last, src, out => (dictStep book size last src out).bind fun (last, src, out) => dictSteps book size fuel last src out

/-- What the operations `src` decode to, in a block whose size is `size`, with a dictionary that has this `content`, and `last` as the offset for a
repeat at the start: `size` bytes, which follow the content. -/
def dictDecode (book : Option Book) (content : List Byte) (last size : Nat) (src : List Byte) : Option (List Byte) :=
  (dictSteps book (content.length + size) src.length last src content).bind fun out =>
    if out.length = content.length + size then some (out.drop content.length) else none

theorem entry_le {v s l e r} (h : entry v s = some (l, e, r)) : r.length ≤ s.length := by
  unfold entry at h
  repeat' split at h
  all_goals
    simp only [Option.map_eq_some_iff] at h
    obtain ⟨⟨x, r'⟩, h, q⟩ := h; cases q; exact num_le h
/-- Every operation consumes some of the block, so `dictDecode` never runs out of fuel. -/
theorem dictStep_lt {book size last s out l' s' o'} (h : dictStep book size last s out = some (l', s', o')) : s'.length < s.length := by
  unfold dictStep at h; split at h
  · split at h
    · simp only [Option.bind_eq_bind, Option.bind_eq_some_iff] at h
      obtain ⟨⟨l, e, r⟩, h1, h⟩ := h
      have := entry_le h1
      dsimp only at h; split at h
      · cases h
      · cases h; simp only [List.length_drop, List.length_cons]; omega
    · exact step_lt h
  · exact step_lt h

/-- Without a dictionary, this is the format of `Block`. -/
theorem dictSteps_none {size n last s out} : dictSteps none size n last s out = steps size n last s out := by
  induction n generalizing last s out with
  | zero => cases s <;> rfl
  | succ n ih => cases s with
    | nil => rfl
    | cons b s => simp only [dictSteps, steps, dictStep, ih]
theorem dictDecode_none {size s} : dictDecode none [] 1 size s = decode size s := by
  simp [dictDecode, decode, dictSteps_none]

/-- A repeat of 3 bytes from the content "abc", whose repeat position is its start, and a literal. -/
example : dictDecode none [97, 98, 99] 3 4 [0x14, 0x00, 120] = some [97, 98, 99, 120] := by decide
/-- A copy must not reach before the content. -/
example : dictDecode none [97, 98, 99] 4 3 [0x14] = none := by decide
/-- Entry 2 after two literals "xy", and entry 1. -/
example : dictDecode (some fun | 1 => [97] | 2 => [98, 99] | _ => []) [] 1 5 [0xcc, 0x42, 120, 121, 0xd4, 1] = some [120, 121, 98, 99, 97] := by decide
/-- The same length values are repeats without a phrase book: here one of 27 bytes. -/
example : dictDecode none [97] 1 27 [0xd4] = some (List.replicate 27 97) := by decide
end Minlz.Block
