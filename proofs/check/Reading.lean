import Lean
/-! `lean --run Reading.lean FILE` fails if a file of proofs that FILE imports has something that could change how the statements in FILE read. Lean writes a coercion, a notation, a macro and an `export` out in
full, which leaves no name for Trusted.lean to find. A macro could also take the place of a word in what FILE says `proved` does.
This is a program that imports only Lean and reads the compiled proofs as data. A command in FILE could not do it: a file of proofs can give the command itself another meaning. -/
open Lean

/-- What module `i` adds to `x`. -/
def entries {α β σ : Type} (env : Environment) (i : Nat) (x : ScopedEnvExtension α β σ) : Array α :=
  (x.ext.getModuleEntries env i).map fun | .global a => a | .scoped _ a => a
/-- Short forms that only proofs use. No statement here, and no trusted file, may have one. -/
def short : List Name := [
  `Minlz.Asm.termW32, `Minlz.Asm.termW64, `Minlz.Encode.termBlk__, `Minlz.Encode.termMid_,
  `Minlz.Encode.Better.«commandEach_case__:_:=By_», `Minlz.Huffman.AMD64.termConst_, `Minlz.Huffman.AMD64.termFixed_, `Minlz.Huffman.AMD64.termSame,
  `Minlz.Huffman.ARM64.termConst_, `Minlz.Huffman.ARM64.termNt_, `Minlz.Huffman.AVX512.Hist.termMid_, `Minlz.Huffman.AVX512.termFixed_,
  `Minlz.Simd.Count.ARM64.termFar_, `Minlz.Simd.Ent.termLn, `minlz.termChunk_made, `Parser.Attr.rens,
  `Parser.Attr.rens_proc]

def main (args : List String) : IO UInt32 := do
  let [file] := args | throw (.userError "the only argument is the file with the statements")
  initSearchPath (← findSysroot)
  let env ← importModules (← parseImports' (← IO.FS.readFile file) file).imports {}
  let proofs (m : Name) := (`Minlz).isPrefixOf m && !(`Minlz.TCB).isPrefixOf m
  let own (c : Name) := (env.getModuleIdxFor? c).any fun i => proofs env.header.moduleNames[i]!
  let mut bad := #[]
  let mut n := 0
  for m in env.header.moduleNames, d in env.header.moduleData, i in [0:env.header.moduleNames.size] do
    unless proofs m do continue
    n := n + 1
    for (e, xs) in d.entries do if e == ``aliasExtension && !xs.isEmpty then bad := bad.push s!"an `export`, in {m}"
    for e in entries env i Meta.instanceExtension do
      let some c := e.globalName? | continue
      let some ty := (env.find? c).map (·.type) | bad := bad.push s!"the instance {c}, in {m}"
      -- One about something that only proofs define says nothing of what is trusted, and any two instances of `Decidable` for the same are equal.
      unless [``SizeOf, ``Decidable, ``DecidableEq, ``Repr].contains ty.getForallBody.getAppFn.constName || ty.getUsedConstants.any own do bad := bad.push s!"the instance {c}, in {m}"
    for e in entries env i Parser.parserExtension do
      if let .parser cat k .. := e then
        unless cat == `tactic || short.contains k do bad := bad.push s!"new syntax {k}, in {m}"
    -- Proofs may say what each other's syntax means.
    for k in (entries env i Elab.macroAttribute.ext).map (·.key) ++ (entries env i Elab.Term.termElabAttribute.ext).map (·.key) ++ (entries env i Elab.Command.commandElabAttribute.ext).map (·.key) do
      unless own k do bad := bad.push s!"a new meaning of {k}, in {m}"
    -- What `register_simp_attr` makes is harmless.
    for (c, f) in regularInitAttr.ext.getModuleEntries env i do
      let simp := ((env.find? f).bind (·.value? (allowOpaque := true))).any fun v => [``Meta.registerSimpAttr, ``Meta.Simp.registerSimprocAttr].contains v.getAppFn.constName
      unless simp do bad := bad.push s!"code that runs when a file imports it, {c}, in {m}"
  if n == 0 then bad := bad.push "no file of proofs"
  for b in bad do IO.eprintln b
  if bad.isEmpty then IO.println s!"reading: none of the {n} files of proofs that {file} imports changes how it reads"
  return if bad.isEmpty then 0 else 1
