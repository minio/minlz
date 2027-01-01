import Minlz.Simd.Encode.Step
/-! The routines, where the encoders have them: the registers that they use there, and how each site is proved. The sites are in the folder `Sites`. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams)
open Minlz.Encode (at')
set_option maxHeartbeats 4000000
variable {l : L} {v : V} {a : Arch} {c : C} {W : World} {Q : St → Prop} {src : Bytes} {H : Nat → Byte} {w N B : Nat} {z z0 zh : Streams}
/-- Whether there are literals, whether the offset is new, and whether it is lost. -/
@[reducible] def C.lits : C → Bool | .post => false | _ => true
@[reducible] def C.new : C → Bool | .rep => false | _ => true
@[reducible] def clob : L → C → Bool | .fast, .rep | .pfast, .rep => true | _, _ => false
@[reducible] def slots : List R := [.f0, .f2, .f3, .f4, .g 0, .g 1, .g 2, .g 3, .g 4, .g 5, .g 6, .g 12, .g 13, .g 14, .g 15, .g 19]
/-- Unfolding `Same` step by step takes minutes for as many registers as there are here. -/
macro_rules | `(tactic| same) => `(tactic| ((simp only [Same, St.get, off, L.rep, nr, ln, fl, tk, and_true]) <;> omega))
/-- From the registers of a routine to those of its copy. -/
macro "regs" p:ident : tactic => `(tactic|
  ((repeat (obtain ⟨_, $p:ident⟩ := $p:ident)); (repeat' first | (refine And.intro ?_ ?_) | exact True.intro | assumption); done))
/-- A fact that only some of the levels have. -/
macro "some" t:term : tactic => `(tactic| first | (intro e; cases e; done) | exact $t)
macro "at_site" l:ident c:ident a:ident h:ident t:tactic : tactic => `(tactic| (cases $l:ident <;> cases $c:ident <;> first | exact ($h).elim | (cases $a:ident <;> $t)))

/-- Where the bytes are that a match copies. -/
@[reducible] def cand : L → St → Nat | .better, s | .dbetter _, s | .pbetter, s | .pdbetter _, s => s.r11 | _, s => s.r9
@[reducible] def cand' : L → St → Nat | .better, s => s.r12 | .dbetter _, s | .pbetter, s | .pdbetter _, s => s.r8 | .pfast, s | .pmid, s | .pdmid _, s => s.r11 | _, s => s.r10
@[reducible] def main : List R := .ax :: .dx :: .si :: .di :: .f1 :: slots
/-- How close to the end of the source a match may stop for no other reason. -/
@[reducible] def gap : L → Nat | .better | .dbetter _ | .pbetter | .pdbetter _ => 1 | _ => 8
macro "regs_of" G:term : tactic => `(tactic| (have g1 := Regs.tok $G; have g2 := Regs.ll $G; have g3 := Regs.sym $G; have g4 := Regs.raw $G; have g5 := Regs.lits $G; have g6 := Regs.nacc $G; have g7 := Regs.acc $G; exact ⟨g1, g2, g3, g4, g5, g6, g7⟩))
end Minlz.SimdEnc
