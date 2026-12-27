import Lean
/-! Every definition of ours that the theorems in Statements.lean speak of is in Minlz/TCB, or this fails: a proof file can't give one of their names, or of the names in a definition, another meaning.
It goes from each theorem that check.py lists in .lake/theorems.txt to all that its statement is made of. It stops at the listings, which check.py makes, at the notation that they are in, and at `vcode`,
which has their instructions: check.py compares those with the machine code. It lets pass the model that go2lean makes of the Go code. So the contracts are trusted, too: the comments that start with `//lean:`.
A pattern in a statement, such as `fun (r, s) => …`, makes Lean define a function `match_1` next to the theorem. That one can be in a proof file, as Statements.lean writes the pattern again and Lean compares the two, but
what is in it has to be in Minlz/TCB as well.
It reads the compiled files as data and imports only Lean, so that no file of the proofs has a say in it. -/
open Lean

run_cmd do
  let lib : System.FilePath := ".lake/build/lib/lean"
  let mut found : Std.HashMap Name (String × ConstantInfo) := {}
  for top in ["Minlz", "internal", "minlz_gen"] do
    for f in ← (if top == "minlz_gen" then pure #[lib / "minlz_gen.olean"] else System.FilePath.walkDir (lib / top)) do
      if f.extension == some "olean" then
        let path := (f.withExtension "").components.drop lib.components.length
        -- Lake leaves the compiled file of a module that has been moved or removed.
        if top == "Minlz" && !(← (System.mkFilePath path |>.withExtension "lean").pathExists) then continue
        let file := ".".intercalate path
        let (d, _) ← readModuleData f
        for c in d.constants do found := found.insert c.name (file, c)
  -- What a definition is made of. A theorem in it, such as one that says that a recursion ends, does not change what it means.
  let parts (c : ConstantInfo) : List Expr := match c with
    | .thmInfo _ => []
    | .defnInfo d => [d.type, d.value]
    | .opaqueInfo d => [d.type, d.value]
    | .inductInfo d => d.type :: d.ctors.filterMap fun n => (found[n]?).map (·.2.type)
    | c => [c.type]
  let uses (e : Expr) : Array Name := e.getUsedConstants.filter fun n => (found[n]?).any fun (_, c) => !c.isTheorem
  let listings ← IO.FS.lines ".lake/listings.txt"
  let stops : List Name := [`Minlz.AMD64.vcode, `Minlz.ARM64.vcode, `Minlz.Asm.Ln, `Minlz.Asm.R, `Minlz.Asm.Ren, `Minlz.Asm.Ln.ren]
  for n in stops do unless found.contains n do throwError "{n} is not there"
  let mut bad : Array String := #[]
  let mut todo : Array Name := #[]
  let mut seen : NameSet := {}
  for t in (← IO.FS.lines ".lake/theorems.txt") do
    let some (_, .thmInfo c) := found[t.toName]? | throwError "{t} is not a theorem of the proofs"
    todo := todo ++ uses c.type
  while !todo.isEmpty do
    let n := todo.back!
    todo := todo.pop
    if seen.contains n then continue
    seen := seen.insert n
    let some (f, c) := found[n]? | continue
    -- With a type go its constructors, its fields and what Lean makes of it.
    if listings.contains f || stops.contains n || stops.contains n.getPrefix && found[n.getPrefix]?.any (·.1 == f) then continue
    let pattern := match n with | .str (.str _ _) s => s.startsWith "match_" | _ => false
    if f.startsWith "Minlz." && !f.startsWith "Minlz.TCB." && !pattern then bad := bad.push s!"{n}, in {f}"
    for e in parts c do todo := todo ++ uses e
  unless bad.isEmpty do throwError "trusted, but not in Minlz/TCB: {"; ".intercalate (bad.qsort (· < ·)).toList}"
  if seen.isEmpty then throwError "no definitions"
