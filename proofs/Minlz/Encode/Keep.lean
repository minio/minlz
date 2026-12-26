import Minlz.Encode.Entry
import Minlz.Encode.Fused
/-! What a routine keeps, one register at a time, and an entry in other registers. -/
namespace Minlz.Encode
open Minlz.Asm
theorem _root_.Minlz.Asm.Same.mem {keep : List R} {s t : St} (h : Same keep s t) {r : R} (m : r ∈ keep) : t.get r = s.get r := by
  induction keep with
  | nil => cases m
  | cons x xs ih =>
    cases m with
    | head => exact h.1
    | tail _ m => exact ih h.2 m
theorem _root_.Minlz.Asm.Same.sub {keep l : List R} {s t : St} (h : Same keep s t) (m : ∀ r, r ∈ l → r ∈ keep) : Same l s t := by
  induction l with
  | nil => trivial
  | cons x xs ih => exact ⟨h.mem (m x (.head _)), ih fun r q => m r (.tail _ q)⟩
theorem Ent.to {src : Bytes} {K : Nat → List Byte} {x q n x' q' n' : Nat} (h : Ent src K x q n) (h1 : x' = x) (h2 : q' = q) (h3 : n' = n) : Ent src K x' q' n' := by
  subst h1 h2 h3; exact h
/-- The two bytes of a short repeat were stored after the literals before it, behind them. -/
macro "past" : tactic => `(tactic|
  refine Has.skip (Has.skip ?_ (by simp only [fuB_1, List.length_append, bytesOf_length, List.length_take, List.length_drop]; omega))
    (by simp only [fuB_1, List.length_append, bytesOf_length, List.length_take, List.length_drop]; omega))
end Minlz.Encode
