import Lean
/-! `lean --run Proved.lean LISTINGS MODULE…` has Lean's kernel take each theorem in these modules that Statements.lean names as a proof of the statement there. It also checks the axioms that the theorem rests on, and that no
other file of proofs than `allowed` names is behind the statements, for which LISTINGS is a file with the names of the listings. It imports only Lean, and reads the compiled files as data: nothing in a file of proofs, such as a macro or an instance, has a part in this. -/
open Lean

/-- What a definition or theorem uses: in its type, its value, and the constructors of an inductive type. -/
def uses (c : ConstantInfo) : Array Name := c.type.getUsedConstants ++ match c with
  | .defnInfo v => v.value.getUsedConstants
  | .thmInfo v => v.value.getUsedConstants
  | .opaqueInfo v => v.value.getUsedConstants
  | .inductInfo v => v.ctors.toArray
  | _ => #[]
/-- Every axiom that `t` rests on. Lean 4.30 to 4.37 have a `collectAxioms` that can miss one in the type of an imported structure's field:
https://github.com/leanprover/lean4/issues/15226. -/
def axiomsOf (env : Environment) (t : Name) : IO (Array Name) := do
  let mut todo := #[t]
  let mut seen := NameHashSet.empty.insert t
  let mut found := #[]
  repeat
    let some c := todo.back? | break
    todo := todo.pop
    let some info := env.find? c | throw (.userError s!"{c} is not there")
    if info matches .axiomInfo _ then found := found.push c
    for u in uses info do
      unless seen.contains u do
        seen := seen.insert u
        todo := todo.push u
  return found

/-- The files outside Minlz/TCB that the statements may need, besides the listings: what the listings are written in, and three files of proofs that those of the encoders import. -/
def allowed : List Name := [`Minlz.Syntax, `Minlz.Rename, `Minlz.Avx512, `Minlz.AMD64.Avx512, `Minlz.AMD64.Vg, `Minlz.ARM64.Vg, `Minlz.Machine, `Minlz.Tac, `Minlz.Embed]

unsafe def main (args : List String) : IO UInt32 := do
  let file :: modules := args | throw (.userError "the arguments are a file with the names of the listings, and the modules with the theorems")
  initSearchPath (← findSysroot)
  let env ← importModules ((`Stated :: modules.map String.toName).toArray.map fun m => {module := m}) {}
  let listings ← IO.FS.lines file
  let mut bad : Array String := #[]
  let mut todo := #[`Stated]
  let mut seen : NameSet := {}
  while !todo.isEmpty do
    let m := todo.back!
    todo := todo.pop
    if seen.contains m then continue
    seen := seen.insert m
    if (`Minlz).isPrefixOf m && !(`Minlz.TCB).isPrefixOf m && !allowed.contains m && !listings.contains m.toString then bad := bad.push s!"the statements import {m}, a file of proofs"
    let some i := env.getModuleIdx? m | throw (.userError s!"no module {m}")
    todo := todo ++ env.header.moduleData[i]!.imports.map (·.module)
  let some i := env.getModuleIdx? `Stated | throw (.userError "no statements")
  let mut n := 0
  for s in env.header.moduleData[i]!.constNames do
    -- Lean makes others, such as `stated.t.match_1`.
    unless (`stated).isPrefixOf s && (env.find? s).any (fun c => c.isDefinition && c.type == .sort .zero) do continue
    let t := s.replacePrefix `stated .anonymous
    let ts ← if env.getModuleIdxFor? (`given ++ t) == some i then IO.ofExcept (env.evalConst (List Name) {} (`given ++ t)) else pure []
    unless (env.find? t).any (·.isTheorem) do bad := bad.push s!"{t} is not a theorem"; continue
    if let .error e := env.toKernelEnv.addDecl {} (.thmDecl {name := `check ++ t, levelParams := [], type := mkConst s, value := mkConst t}) then
      bad := bad.push s!"{t} states something else: {← (e.toMessageData {}).toString}"; continue
    let more := (← axiomsOf env t).filter fun a => !([``propext, ``Classical.choice, ``Quot.sound] ++ ts).contains a
    unless more.isEmpty do bad := bad.push s!"{t} rests on {more}"; continue
    n := n + 1
    IO.println s!"proved: {t}{if ts.isEmpty then "" else ", given "}{", ".intercalate (ts.map toString)}"
  if n == 0 then bad := bad.push "no statements"
  for b in bad do IO.eprintln b
  return if bad.isEmpty then 0 else 1
