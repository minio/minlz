import Minlz.Loops
import Minlz.Decode.Code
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

/-- What a proof is about: which decoder, the entries of the phrase book if it uses one, and a state whose slots the code leaves as they are. That
decoder has the address of the phrase book, and of the directory of its entries, in two of them. -/
structure Dct where
  kind : Kind
  ent : Block.Book
  fr : St
def Dct.bk (dc : Dct) : Option Block.Book := match dc.kind with | .book => some dc.ent | _ => none
theorem Dct.bk_none {dc : Dct} (h : dc.kind ≠ .book) : dc.bk = none := by unfold bk; split <;> first | contradiction | rfl
theorem Dct.bk_some {dc : Dct} (h : dc.kind = .book) : dc.bk = some dc.ent := by unfold bk; rw [h]
theorem _root_.Minlz.Asm.Same.trans {l : List R} {s t u : St} (h : Same l s t) (h' : Same l t u) : Same l s u := by
  induction l with
  | nil => trivial
  | cons r l ih => exact ⟨h'.1.trans h.1, ih h.2 h'.2⟩

/-- What a copy in the fast loop leaves alone. For literals `r10` is free. -/
abbrev keepL : List R := [.ax, .cx, .dx, .bx, .si, .di, .r8, .r9, .r12, .f0, .f1, .f2, .f3]
abbrev keepF : List R := [.ax, .cx, .dx, .bx, .si, .di, .r8, .r9, .r10, .r12, .f0, .f1, .f2, .f3]
/-- What a copy in the exact loop leaves alone, one of the literals of a fused copy, and one of the prefix of a pattern. -/
abbrev keepR : List R := [.ax, .cx, .si, .di, .r8, .r9, .dx, .f0, .f1, .f2, .f3]
abbrev keepU : List R := [.ax, .cx, .si, .di, .r8, .r9, .dx, .r10, .f0, .f1, .f2, .f3]
abbrev keepP : List R := [.ax, .cx, .si, .di, .r8, .r9, .dx, .bx, .r10, .r11, .f0, .f1, .f2, .f3]
/-- The same for the decoder, which copies to where `si` points. -/
abbrev Copies (kd : Kind) (a : Arch) (keep : List R) (S n w : St → Nat) (x y : Nat) (l l' : Lab) : Prop := CopiesTo (code kd a) keep (·.si) S n w x y l l'
end Minlz.Decode
