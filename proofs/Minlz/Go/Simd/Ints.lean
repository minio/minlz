import minlz_gen
/-! # `Int64` as an `Int` -/
open Go2Lean
namespace minlz
theorem nat_len (s : Slice UInt8) : (Int64.ofNat s.data.size).toInt.toNat = s.data.size := by rw [Int64.toInt_ofNat_of_lt s.size_lt, Int.toNat_natCast]
theorem min_toInt (a b : Int64) : (min a b).toInt = min a.toInt b.toInt := by
  show (if a ≤ b then a else b).toInt = _; split <;> rename_i h <;> rw [Int64.le_iff_toInt_le] at h <;> omega
theorem max_toInt (a b : Int64) : (max a b).toInt = max a.toInt b.toInt := by
  show (if a ≤ b then b else a).toInt = _; split <;> rename_i h <;> rw [Int64.le_iff_toInt_le] at h <;> omega
/-- A number in range is what it wraps to. -/
theorem bm {x : Int} (a : -9223372036854775808 ≤ x) (b : x < 9223372036854775808) : x.bmod (2 ^ 64) = x := by
  apply Int.bmod_eq_of_le <;> omega
open Lean Meta Elab Tactic in
/-- Proves each goal by `t`, as a lemma of its own. What Lean kept to find the proof of one is gone before the next, where `all_goals` keeps it until the theorem ends.
It is an error if `t` leaves something of a goal. The error names every such goal. -/
elab "each_goal " t:tacticSeq : tactic => do
  let mut errors : Array MessageData := #[]
  for g in ← getUnsolvedGoals do
    let tag := (← g.getTag).eraseMacroScopes
    let m ← getMCtx
    try
      setGoals [g]
      Term.withoutErrToSorry <| withoutRecover <| withEnableInfoTree false <| evalTactic t
      let left ← getUnsolvedGoals
      unless left.isEmpty do throwError "unsolved goals\n{goalsToMessageData left}"
      let v ← instantiateMVars (.mvar g)
      if v.hasSorry || v.hasExprMVar then throwError "the proof has a gap"
      -- A `let` in the goal goes into the lemma as its value. Without that, Lean can take one that the proof needs for a variable.
      let p ← g.withContext do mkAuxTheorem (← instantiateMVars (← g.getType)) v (zetaDelta := true)
      setMCtx m
      g.assign p
    catch e =>
      errors := errors.push m!"{tag}: {e.toMessageData}"
      setMCtx m
  unless errors.isEmpty do throwError MessageData.joinSep errors.toList "\n"
  setGoals []
end minlz
