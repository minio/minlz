import Lean.Elab.Declaration
/-! Less memory for long proofs. For each step of a proof Lean keeps what was known before and after it, which an editor shows, and it keeps that until the end of the file, several
hundred MB for some theorems here. Outside an editor only the index of names (`.ilean`) and the linters use it. So a build doesn't keep it for theorems.
This saves memory only with `Elab.async = false`, which `lakefile.toml` sets. -/
namespace Minlz.Quiet
open Lean Elab Command
/-- Lean's own, without that. In an editor it is only Lean's own. -/
@[command_elab Lean.Parser.Command.declaration] def declaration : CommandElab := fun stx => do
  unless internal.cmdlineSnapshots.get (← getOptions) && stx[1].isOfKind ``Parser.Command.theorem do throwUnsupportedSyntax
  withEnableInfoTree false (elabDeclaration stx)
end Minlz.Quiet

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
