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

/-- What a copy in the fast loop leaves alone. For literals `r10` is free. -/
abbrev keepL : List R := [.ax, .cx, .dx, .bx, .si, .di, .r8, .r9, .r12]
abbrev keepF : List R := [.ax, .cx, .dx, .bx, .si, .di, .r8, .r9, .r10, .r12]
/-- What a copy in the exact loop leaves alone, one of the literals of a fused copy, and one of the prefix of a pattern. -/
abbrev keepR : List R := [.ax, .cx, .si, .di, .r8, .r9, .dx]
abbrev keepU : List R := [.ax, .cx, .si, .di, .r8, .r9, .dx, .r10]
abbrev keepP : List R := [.ax, .cx, .si, .di, .r8, .r9, .dx, .bx, .r10, .r11]
/-- The same for the decoder, which copies to where `si` points. -/
abbrev Copies (a : Arch) (keep : List R) (S n w : St → Nat) (x y : Nat) (l l' : Lab) : Prop := CopiesTo (code a) keep (·.si) S n w x y l l'
end Minlz.Decode
