/-! # The MinLZ block format

What the operations of a plain MinLZ block (type 0, no dictionary) decode to, byte by byte. This follows sections 2 to
2.5.2 of `SPEC.md`. A block's indicator byte and size (1.0 and 1.1) come before the operations, and Go code reads them.

This file is trusted: a proof about the decoder says only that it does this. -/
namespace Minlz.Block

abbrev Byte := BitVec 8

/-- The number in the next `k` bytes, little-endian, and what follows. `none` if the block ends first. -/
def num : Nat → List Byte → Option (Nat × List Byte)
  | 0, src => some (0, src)
  | _ + 1, [] => none
  | k + 1, b :: src => (num k src).map fun (n, src) => (b.toNat + 256 * n, src)

/-- A length, from its value `v` in the tag. Values below `ext` are the length itself, less `least`. From `ext` on, the
length is `more` plus the number in the next 1, 2 or 3 bytes. -/
def length (v ext least more : Nat) (src : List Byte) : Option (Nat × List Byte) :=
  if v < ext then some (least + v, src) else (num (v - ext + 1) src).map fun (n, src) => (more + n, src)

/-- An operation: append the next `lits` bytes of the block, then copy `len` bytes from `off` back. -/
structure Op where
  lits : Nat
  off : Nat
  len : Nat

/-- Read one operation, up to its literals. `last` is the offset of the last copy, for a repeat, and to be kept by an
operation that has only literals. -/
def op (last : Nat) : List Byte → Option (Op × List Byte)
  | [] => none
  | tag :: src =>
    let v := tag.toNat / 4
    match tag.toNat % 4 with
    | 0 => do -- 2.1 Literals, or a repeat
      let (n, src) ← length (v / 2) 29 1 30 src
      some (if v % 2 = 0 then ⟨n, last, 0⟩ else ⟨0, last, n⟩, src)
    | 1 => do -- 2.3 Copy1
      let (o, src) ← num 1 src
      let (n, src) ← length (v % 16) 15 4 18 src
      some (⟨0, 1 + v / 16 + 4 * o, n⟩, src)
    | 2 => do -- 2.4 Copy2
      let (o, src) ← num 2 src
      let (n, src) ← length v 61 4 64 src
      some (⟨0, 64 + o, n⟩, src)
    | _ =>
      if v % 2 = 0 then do -- 2.5.1 Fused Copy2
        let (o, src) ← num 2 src
        some (⟨1 + v / 2 % 4, 64 + o, 4 + v / 8⟩, src)
      else do -- 2.5.2 Copy3
        let (x, src) ← num 3 src
        let x := v + 64 * x
        let (n, src) ← length (x / 8 % 64) 61 4 64 src
        some (⟨x / 2 % 4, 65536 + x / 512, n⟩, src)

/-- Append `n` bytes, each the one `off` before it. One at a time, so that a copy may repeat bytes that it wrote. -/
def copy (off : Nat) : Nat → List Byte → List Byte
  | 0, out => out
  | n + 1, out => copy off n (out ++ [out.getD (out.length - off) 0])

/-- Do one operation: the offset for later repeats, what is left of the block, and the output so far. `none` if the
operation is cut short, copies from before the start of the output, or gives more than `size` bytes in all. -/
def step (size last : Nat) (src out : List Byte) : Option (Nat × List Byte × List Byte) := do
  let (o, src) ← op last src
  if o.lits > src.length ∨ out.length + o.lits + o.len > size then none else
  let out := out ++ src.take o.lits
  if o.len > 0 ∧ o.off > out.length then none else
  some (o.off, src.drop o.lits, copy o.off o.len out)

/-- All operations, to the end of the block. -/
def steps (size : Nat) : Nat → Nat → List Byte → List Byte → Option (List Byte)
  | _, _, [], out => some out
  | 0, _, _, _ => none
  | fuel + 1, last, src, out => (step size last src out).bind fun (last, src, out) => steps size fuel last src out

/-- What the operations `src` decode to, in a block whose size is `size`, which is `len(dst)` in Go. They must give
exactly that many bytes. The offset for a repeat starts at 1. -/
def decode (size : Nat) (src : List Byte) : Option (List Byte) :=
  -- Each operation takes at least one byte, so `src.length` of them are enough.
  (steps size src.length 1 src []).bind fun out => if out.length = size then some out else none

theorem num_le {k s n r} (h : num k s = some (n, r)) : r.length ≤ s.length := by
  induction k generalizing s n r with
  | zero => cases h; exact Nat.le_refl _
  | succ k ih =>
    cases s with
    | nil => cases h
    | cons b s =>
      simp only [num, Option.map_eq_some_iff] at h
      obtain ⟨⟨n', r'⟩, h, e⟩ := h; cases e
      exact Nat.le_succ_of_le (ih h)
theorem length_le {v e a b s n r} (h : length v e a b s = some (n, r)) : r.length ≤ s.length := by
  unfold length at h; split at h
  · cases h; exact Nat.le_refl _
  · simp only [Option.map_eq_some_iff] at h
    obtain ⟨⟨n', r'⟩, h, e⟩ := h; cases e; exact num_le h

theorem op_lt {last s o r} (h : op last s = some (o, r)) : r.length < s.length := by
  cases s with
  | nil => cases h
  | cons t s =>
    refine Nat.lt_succ_of_le ?_
    simp only [op, Option.bind_eq_bind] at h
    split at h
    · simp only [Option.bind_eq_some_iff] at h
      obtain ⟨⟨n, s1⟩, h1, h⟩ := h; cases h; exact length_le h1
    · simp only [Option.bind_eq_some_iff] at h
      obtain ⟨⟨n, s1⟩, h1, ⟨m, s2⟩, h2, h⟩ := h; cases h; exact Nat.le_trans (length_le h2) (num_le h1)
    · simp only [Option.bind_eq_some_iff] at h
      obtain ⟨⟨n, s1⟩, h1, ⟨m, s2⟩, h2, h⟩ := h; cases h; exact Nat.le_trans (length_le h2) (num_le h1)
    · split at h
      · simp only [Option.bind_eq_some_iff] at h
        obtain ⟨⟨n, s1⟩, h1, h⟩ := h; cases h; exact num_le h1
      · simp only [Option.bind_eq_some_iff] at h
        obtain ⟨⟨n, s1⟩, h1, ⟨m, s2⟩, h2, h⟩ := h; cases h; exact Nat.le_trans (length_le h2) (num_le h1)

/-- Every operation consumes some of the block, so `decode` never runs out of fuel. -/
theorem step_lt {size last s out l' s' o'} (h : step size last s out = some (l', s', o')) : s'.length < s.length := by
  simp only [step, Option.bind_eq_bind, Option.bind_eq_some_iff] at h
  obtain ⟨⟨o, s1⟩, h1, h⟩ := h
  have a := op_lt h1
  dsimp only at h
  split at h
  · cases h
  · split at h
    · cases h
    · cases h; simp only [List.length_drop]; omega

theorem copy_length (off n : Nat) (out : List Byte) : (copy off n out).length = out.length + n := by
  induction n generalizing out with
  | zero => rfl
  | succ n ih => simp only [copy, ih, List.length_append, List.length_cons, List.length_nil]; omega

/-- `SPEC.md` 2.2: a literal "xab", then 4 bytes from 2 back, as a Copy1. -/
example : decode 7 [0x10, 120, 97, 98, 0x41, 0] = some [120, 97, 98, 97, 98, 97, 98] := by decide
/-- `SPEC.md` 2.2: a literal "x", then a repeat of 4 bytes, from the first offset of 1. -/
example : decode 5 [0x00, 120, 0x1c] = some [120, 120, 120, 120, 120] := by decide
/-- The same in a block that says it is shorter, or longer. -/
example : decode 4 [0x00, 120, 0x1c] = none := by decide
example : decode 6 [0x00, 120, 0x1c] = none := by decide
/-- A repeat at the start, where there is nothing to copy. -/
example : decode 4 [0x1c] = none := by decide
end Minlz.Block
