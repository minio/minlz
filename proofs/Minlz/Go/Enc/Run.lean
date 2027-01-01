import Minlz.Go.Enc.EmitRepeat
import Minlz.Go.Enc.EmitCopy
import Minlz.Go.Enc.EmitEntry
import Minlz.Go.Enc.Tabs
/-! # The calls of the assembly -/
open Go2Lean Std.WP
namespace minlz
set_option maxHeartbeats 8000000 in
theorem asmEncoder.betterMaxOff.correct : asmEncoder.betterMaxOff.spec := by
  intro e n
  vcgen [asmEncoder.betterMaxOff, simdBetterMaxOff]
  each_goal
    all_goals go_norm
    all_goals first | done | omega | decide
go_spec asmEncoder.betterMaxOff.correct
/-- `counts` says nothing of `asmSite`. -/
theorem counts_site {s : simdStreams} {a m : Int64} (h : counts s m) : counts { s with asmSite := a } m := h
set_option maxHeartbeats 8000000 in
theorem asmEncoder.runAsm.correct : asmEncoder.runAsm.spec := by
  intro e src k tab
  vcgen [asmEncoder.runAsm]
  each_goal
    all_goals go_norm
    all_goals try simp only [Lean.Order.meet_apply, Lean.Order.meet_prop_eq_and, Lean.Order.CompleteLattice.ofProp_apply,
      Lean.Order.CompleteLattice.ofProp_prop_eq, same, sameTab] at *
    all_goals go_split_ands
    all_goals try subst_vars
    all_goals try simp only [true_implies, reduceCtorEq, false_implies, and_true, true_and] at *
    enc_opens
    all_goals try simp only [Option.getD_some] at *
    all_goals try simp_all only [true_or, or_true, or_false, false_or, or_self, true_implies, false_implies, not_false_eq_true, not_true_eq_false, Int.reduceEq, Int.reduceNeg, Int.reduceLE]
    all_goals go_split_ands
    all_goals first
      | with_reducible assumption
      | omega
      | assumption
      | exact options_others (by assumption) (by assumption) (by omega)
      | exact Option.some_ne_none _
      | exact tabBefore.at (by assumption) (by omega)
      | (rename opened _ => O; exact O)
      | skip
    all_goals repeat' (with_reducible apply And.intro)
    all_goals first
      | assumption
      | exact trivial
      | exact Option.some_ne_none _
      | omega
      | exact options_goal (by assumption) rfl
      | exact counts_site (by assumption)
      | exact tabBefore.at (by assumption) (by omega)
      | exact tabBefore.at (by assumption) (by rw [Int64.toInt_zero]; omega)
      | exact (counts.at (by assumption)).1
      | exact fun _ => trivial
go_spec asmEncoder.runAsm.correct
/-- A table of zeros. -/
theorem zeros_before {tab : Slice UInt8} {k p : Int64} (z : ∀ i : Nat, i < tab.data.size → tab.data[i]! = 0) : tabBefore tab k p 0 := by
  have o : (0 : Int64).toInt = 0 := rfl
  intro i hi
  have h : ∀ w : Nat, w * i + w ≤ tab.data.size → Binary.leValue ((List.range w).map fun j => tab.data[w * i + j]!) = Binary.leValue ((List.range w).map fun _ => (0 : UInt8)) := by
    intro w hw
    congr 1
    refine List.map_congr_left fun j hj => ?_
    rw [List.mem_range] at hj
    exact z _ (by omega)
  try simp only at hi
  try simp only
  rw [h _ hi]
  have e : ∀ w : Nat, w = 4 ∨ w = 2 → Binary.leValue ((List.range w).map fun _ => (0 : UInt8)) = 0 := by rintro _ (rfl | rfl) <;> decide
  rw [e _ (by split <;> simp)]
  omega
set_option maxHeartbeats 8000000 in
theorem asmEncoder.parseAsm.correct : asmEncoder.parseAsm.spec := by
  intro e src k
  vcgen [asmEncoder.parseAsm]
  each_goal
    all_goals try simp only [t] at *
    all_goals go_split_ands
    all_goals first
      | assumption
      | (simp only [Option.some.injEq, reduceCtorEq, not_false_eq_true] at *; done)
      | skip
    all_goals try simp only [Option.some.injEq, Option.getD_some, Slice.size, Slice.toInt_len, Int64.toInt_zero] at *
    all_goals try subst_vars
    all_goals try simp only [Option.getD_some, Option.some.injEq] at *
    all_goals first
      | with_reducible assumption
      | omega
      | assumption
      | exact Option.some_ne_none _
      | exact Int.le_refl _
      | (rename ∀ k : Nat, k < _ → _ => Z; exact zeros_before fun i hi => Z i (by omega))
      | (simp_all [tabSize]; done)
      | (simp only [← Int64.toInt_inj, Int64.reduceToInt] at *; omega)
      | (simp_all [same, ← Int64.toInt_inj]; done)
      | (simp_all [same, ← Int64.toInt_inj]; omega)
go_spec asmEncoder.parseAsm.correct
end minlz
