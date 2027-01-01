import Lean.Elab.Tactic.Omega.Frontend
import Minlz.Quiet
/-! `omega`, with less to look at. Lean's own takes every hypothesis there is, and each `∨`, `max` and subtraction among them can double its work, also for a goal that
follows from one of them. In these proofs there are often 60. So this tries the facts that have to do with the goal first, and all of them only if these are not enough.
It proves whatever Lean's `omega` proves, and it is not trusted: it only chooses what Lean's `omega` gets, and Lean's kernel checks the proof as always. -/
namespace Minlz.Near
open Lean Meta Elab Tactic

abbrev Terms := Std.HashSet Expr
/-- The terms in `e` that omega takes as unknowns. -/
partial def unknowns (e : Expr) (s : Terms) : Terms :=
  let e := e.consumeMData
  if !e.hasFVar then s else
  let a := e.getAppArgs
  let n := e.getAppFn.constName?.getD .anonymous
  if a.size ≥ 2 && [``HAdd.hAdd, ``HSub.hSub, ``HMul.hMul, ``HDiv.hDiv, ``HMod.hMod, ``HPow.hPow, ``Max.max, ``Min.min, ``LE.le, ``LT.lt, ``GE.ge, ``GT.gt, ``Eq, ``Ne, ``And, ``Or, ``Iff].contains n then
    unknowns a[a.size - 1]! (unknowns a[a.size - 2]! s)
  else if a.size ≥ 1 && [``Not, ``Nat.cast, ``NatCast.natCast, ``Neg.neg, ``Int.toNat].contains n then unknowns a[a.size - 1]! s
  else s.insert e

structure Fact where
  proof : Expr
  has : Terms
  /-- The sides of an equation that are a single unknown. -/
  defines : List Expr
  /-- omega may have to look at cases. -/
  cases : Bool
  deriving Inhabited

def hasCases (e : Expr) : Bool :=
  (e.find? fun e => [``Or, ``Ne, ``Iff, ``Max.max, ``Min.min, ``HSub.hSub].contains (e.getAppFn.constName?.getD .anonymous)).isSome || (e.isAppOf ``Not && e.appArg!.isAppOf ``Eq)

/-- The facts of a hypothesis, one for each side of an `∧`. -/
partial def facts (h ty : Expr) (fs : Array Fact) : MetaM (Array Fact) := do
  let ty ← whnfR ty
  match_expr ty with
  | And p q => facts (mkApp3 (.const ``And.right []) p q h) q (← facts (mkApp3 (.const ``And.left []) p q h) p fs)
  | Eq t x y =>
    unless t.isConstOf ``Nat || t.isConstOf ``Int do return fs
    let single (e : Expr) : Bool := e.hasFVar && (unknowns e {}).contains e.consumeMData
    return fs.push ⟨h, unknowns ty {}, ([x, y].filter single).map (·.consumeMData), false⟩
  | _ =>
    unless [``LE.le, ``LT.lt, ``GE.ge, ``GT.gt, ``Ne, ``Not, ``Or, ``Iff].contains (ty.getAppFn.constName?.getD .anonymous) do return fs
    return fs.push ⟨h, unknowns ty {}, [], hasCases ty⟩

/-- Which facts are taken, and what these have. -/
structure Taken where
  used : Array Bool
  has : Terms
def Taken.add (t : Taken) (fs : Array Fact) (p : Terms → Fact → Bool) : Taken := Id.run do
  let mut t := t
  let has := t.has
  for i in [0:fs.size] do
    if !t.used[i]! && p has fs[i]! then t := ⟨t.used.set! i true, fs[i]!.has.fold (·.insert ·) t.has⟩
  return t
/-- With what the unknowns are, as far as equations say that, and then the facts that have no other unknowns. -/
partial def Taken.close (t : Taken) (fs : Array Fact) : Taken :=
  let u := t.add fs fun has f => f.defines.any has.contains
  if u.used == t.used then u.add fs fun has f => !f.cases && f.has.all has.contains else u.close fs
/-- With all that has to do with one of the unknowns. -/
def Taken.touch (t : Taken) (fs : Array Fact) : Taken := (t.add fs fun has f => f.has.any has.contains).close fs

/-- How many steps a try may take, as in `maxHeartbeats`. -/
def limit : Nat := 10000

def prove (cfg : Omega.OmegaConfig) (g : MVarId) : MetaM Unit := do
  let before := (← g.getDecl).lctx
  let some g ← g.falseOrByContra | return
  g.withContext do
    let type ← g.getType
    let by' (hs : List Expr) (cfg : Omega.OmegaConfig) : MetaM Unit := do
      let p ← mkFreshExprSyntheticOpaqueMVar type
      Omega.omega hs p.mvarId! cfg
      g.assign (← mkAuxTheorem type (← instantiateMVars p) (zetaDelta := true))
    let all := (← getLocalHyps).toList
    let (old, goal) := all.partition fun h => before.contains h.fvarId!
    let mut fs := #[]
    for h in old do
      let ty ← instantiateMVars (← inferType h)
      if ← isProp ty then fs ← facts h ty fs
    let mut has : Terms := {}
    for h in goal do has := unknowns (← instantiateMVars (← inferType h)) has
    let pick (t : Taken) := goal ++ ((List.range fs.size).filter (t.used[·]!)).map (fs[·]!.proof)
    let near := (Taken.mk (fs.map fun _ => false) has).close fs
    let far := near.touch fs
    -- Without enough facts, omega would go through all cases before it gives up. So the first tries have no cases, and the next ones a limit.
    let line := { cfg with splitDisjunctions := false }
    for (hs, c) in [(pick near, line), (pick far, line), (pick near, cfg), (pick far, cfg), (all, line)] do
      let st ← saveState
      let try' : MetaM Bool := do
        withCurrHeartbeats <| withTheReader Core.Context ({ · with maxHeartbeats := limit * 1000 }) <| by' hs c
        return true
      if ← tryCatchRuntimeEx try' fun _ => do st.restore; return false then return
    by' all cfg
end Minlz.Near

open Lean Elab Tactic in
@[tactic Lean.Parser.Tactic.omega] def Minlz.Near.omega : Tactic
  | `(tactic| omega%$tk $cfg:optConfig) => do
    Meta.withReducibleAndInstances (evalAssumption tk) <|> do
    let cfg ← Omega.elabOmegaConfig cfg
    liftMetaFinishingTactic (Near.prove cfg)
  | _ => throwUnsupportedSyntax
