import Lean
/-! `lean --run Contracts.lean FILE MODEL… -- MODULE…` says for which functions of Go code, one in each line of FILE, no theorem in these modules has the contract that go2lean wrote into the models as its statement.
It reads the compiled files as data. -/
open Lean

unsafe def main (args : List String) : IO UInt32 := do
  let file :: rest := args | throw (.userError "the arguments are a file with the names of functions, the models, -- and the modules with the theorems")
  let consts (ms : List String) : IO (Array ConstantInfo) := ms.toArray.flatMapM fun m =>
    return (← readModuleData (modToFilePath ".lake/build/lib/lean" m.toName "olean")).1.constants
  let plain (n : Name) := n.toString (escape := false)
  -- As names, because two of them can have the same text.
  let model : NameSet := (← consts (rest.takeWhile (· != "--"))).foldl (fun s c => s.insert c.name) {}
  let contracts : Std.HashSet String := .ofList (model.toList.map plain)
  -- A theorem that assumes anything more has another type than the contract itself.
  let proved : Std.HashSet String := .ofArray ((← consts ((rest.dropWhile (· != "--")).drop 1)).filterMap fun
    | .thmInfo v => if let .const n _ := v.type then if model.contains n then some (plain n) else none else none
    | _ => none)
  let mut bad := 0
  for f in ← IO.FS.lines file do
    if !contracts.contains (f ++ ".spec") then IO.eprintln s!"{f} has a contract in Go, but none in the model"; bad := bad + 1
    else if !proved.contains (f ++ ".spec") then IO.eprintln s!"the contract of {f} has no theorem {f}.correct : {f}.spec"; bad := bad + 1
  return if bad == 0 then 0 else 1
