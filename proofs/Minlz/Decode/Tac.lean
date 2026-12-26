import Minlz.Loops
import Minlz.Decode.Roles
import Minlz.Decode.Spec
/-! What the proofs about blocks of the decoder share. A theorem here is about both architectures, and its proof runs the code of each. -/
namespace Minlz.Decode
open Minlz.Asm

/-- `m'` has `n` bytes copied to `D` from `off` before it. -/
structure Mtd (W : World) (m m' : Nat → Byte) (D off n : Nat) : Prop where
  new : ∀ i, W.lo ≤ i → i < D + n → m' i = spec m D off i
  keep : ∀ i, ¬ (W.lo ≤ i ∧ i < W.hi) → m' i = m i
theorem _root_.Minlz.Asm.Cpd.mtd {W m m' D off n} (h : Cpd W m m' D (D - off) n) (h0 : 0 < off) (h1 : off ≤ D) (hn : n ≤ off) : Mtd W m m' D off n := by
  refine ⟨fun i a b => ?_, h.keep⟩
  by_cases c : i < D
  · rw [spec_old c]; exact h.old i a c
  · rw [spec_new h0 h1 (by omega) (by omega)]
    have := h.new (i - D) (by omega)
    rw [show D + (i - D) = i by omega] at this; rw [this]; congr 1; omega

/-- What a proof is about: which decoder; the entries of the phrase book, if it uses one; a state whose slots the code leaves as they are; and the content of the
dictionary with the address where it ends, if it is in a buffer of its own. -/
structure Dct where
  kind : Kind
  ent : Block.Book
  fr : St
  cont : Bytes
  cend : Nat
/-- What the block can use. -/
def Dct.dict (dc : Dct) : Dict := ⟨match dc.kind.booked with | true => some dc.ent | false => none, match dc.kind.rel with | true => dc.cont | false => []⟩
theorem Dct.no_book {dc : Dct} (h : dc.kind.booked = false) : dc.dict.book = none := by unfold dict; rw [h]
theorem Dct.has_book {dc : Dct} (h : dc.kind.booked = true) : dc.dict.book = some dc.ent := by unfold dict; rw [h]
theorem Dct.no_cont {dc : Dct} (h : dc.kind.rel = false) : dc.dict.cont.length = 0 := by unfold dict; rw [h]; rfl
theorem Dct.has_cont {dc : Dct} (h : dc.kind.rel = true) : dc.dict.cont = dc.cont := by unfold dict; rw [h]
/-- Where the exact loop has the lowest two bits of a tag. -/
def Kind.tag (k : Kind) : Arch → R | .amd64 => .dx | .arm64 => match k.rel with | true => .f4 | false => .dx

/-- What a copy in the fast loop leaves alone. For literals `r10` is free. -/
abbrev keepL : List R := [.ax, .cx, .dx, .bx, .si, .di, .r8, .r9, .r12, .f0, .f1, .f2, .f3]
abbrev keepF : List R := [.ax, .cx, .dx, .bx, .si, .di, .r8, .r9, .r10, .r12, .f0, .f1, .f2, .f3]
/-- What a copy in the exact loop leaves alone, one of the literals of a fused copy, and one of the prefix of a pattern. -/
abbrev keepR : List R := [.ax, .cx, .si, .di, .r8, .r9, .dx, .f0, .f1, .f2, .f3]
abbrev keepU : List R := [.ax, .cx, .si, .di, .r8, .r9, .dx, .r10, .f0, .f1, .f2, .f3]
abbrev keepP : List R := [.ax, .cx, .si, .di, .r8, .r9, .dx, .bx, .r10, .r11, .f0, .f1, .f2, .f3]
/-- The same for the decoder, which copies to where `si` points. -/
abbrev Copies (v : Loop) (kd : Kind) (a : Arch) (keep : List R) (S n w : St → Nat) (x y : Nat) (l l' : Lab) : Prop := CopiesTo (code v kd a) keep (·.si) S n w x y l l'
end Minlz.Decode
