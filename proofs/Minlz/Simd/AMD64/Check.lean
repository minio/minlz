import Minlz.Simd.Run
import Minlz.Simd.AMD64.Parts
/-! The check for room, with which the amd64 loops that take a chunk begin. It is the same code in the loops with AVX2 and in those with
AVX-512, so what is proved here is about any listing `κ` that has it, under labels that `γ` says. -/
namespace Minlz.Asm
/-- A line with the labels of another listing. -/
@[reducible] def Ln.to {S L : Type} (g : S → L) : Ln S → Ln L | .i j => .i j | .jcc c l => .jcc c (g l) | .jmp l => .jmp (g l) | .ret => .ret
end Minlz.Asm
namespace Minlz.Simd.AMD64
open Minlz.Asm Minlz.Simd.Run

/-- The blocks of the check. -/
def checks (f : Bool) : Lab → Bool
  | .entry | .fits | .refuse | .split | .splitloop | .splitlit | .splitoff | .splitnext | .splitdone => true
  | .firstok | .first => !f
  | .headdone | .head | .headloop | .headlit | .headoff | .headnext => f
  | _ => false
def Chk {Lab' : Type} (κ : Lab' → List (Ln Lab')) (γ : Lab → Lab') (f d e : Bool) : Prop := ∀ l, checks f l = true → κ (γ l) = (code true f d e l).map (.to γ)
variable {Lab' : Type} {κ : Lab' → List (Ln Lab')} {γ : Lab → Lab'} {W : World} {A : Adrs} {L : Lens} {C n k0 : Nat} {m0 : Nat → Byte} {f d e : Bool} {Q : St → Prop} {s : St}
theorem Chk.run (G : Chk κ γ f d e) {l} (h : checks f l = true) (r : Asm.Run κ W Q ((code true f d e l).map (.to γ)) s) : Asm.Run κ W Q (κ (γ l)) s := by rw [G l h]; exact r

/-- What is known where the operations `k0` to `K` begin, all of which fit. -/
structure Fitted (W : World) (A : Adrs) (L : Lens) (C n k0 : Nat) (f d e : Bool) (m0 : Nat → Byte) (K : Nat) (m1 : Nat → Byte) (p : Pos) (u : St) : Prop where
  b : Begin W A (A.chunk f d m0) ({ A with tok := A.tok + k0 }.chunk f d m1) C n k0 K m0 m1 p
  cut : Cut C m0 m1
  hk : k0 ≤ K
  hK : K ≤ n
  len : p.len ≤ W.hi - W.lo
  lit : p.lit ≤ L.lit
  raw : (upto (A.chunk f d m0) K).bit / 8 + 8 ≤ L.raw
  ne : e = false → (upto (A.chunk f d m0) n).esc = 0
  regs : Regs W { A with tok := A.tok + k0 } (K - k0) 0 p u
  m : u.m = m1
/-- What the loop does from there on. -/
def Starts {Lab' : Type} (κ : Lab' → List (Ln Lab')) (γ : Lab → Lab') (W : World) (A : Adrs) (L : Lens) (C n k0 : Nat) (f d e : Bool) (m0 : Nat → Byte) : Prop :=
  ∀ K m1 p u, Fitted W A L C n k0 f d e m0 K m1 p u → Asm.Run κ W (fun t => Run.Final W (A.chunk f d m0) C n k0 m0 t.m t.rt) (κ (γ .start)) u
end Minlz.Simd.AMD64
set_option hygiene false in
/-- The code of a block of the check. -/
macro "blk" : tactic => `(tactic| first | refine G.run rfl ?_ | skip)
