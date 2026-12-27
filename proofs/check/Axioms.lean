import Lean
/-! Every constant in the compiled proofs, whether a theorem is one of check.py's or not, uses no axiom but Lean's three standard ones and, about Go code,
the contracts of the functions marked `//lean:trusted` that `given` names. This finds `sorry` under
any name, also where its warning is switched off. It reads each module's file, so that no module has to be loaded with another. -/
open Lean

run_cmd do
  let env ← getEnv
  let ok := [``propext, ``Classical.choice, ``Quot.sound]
  let given := [
    `minlz.load64.trusted, `minlz.store8.trusted, `minlz.packBits.trusted, `minlz.streamCopy.trusted, `minlz.recCopy.trusted,
    `minlz.rvarintCopy.trusted, `minlz.uvarintCopy.trusted, `minlz.rawCopy.trusted, `minlz.fillCopy.trusted, `minlz.chunkLitsCopy.trusted,
    `minlz.simdTokStats.trusted, `minlz.simdCountTok.trusted, `minlz.simdCountLL.trusted, `minlz.simdCountOffc.trusted, `minlz.simdCountEsc.trusted,
    `minlz.simdExec.trusted, `minlz.simdExecFlat.trusted, `minlz.simdExecExact.trusted, `minlz.simdRunChunk.trusted, `minlz.simdLLStats.trusted,
    `minlz.simdOffStats.trusted, `minlz.simdEntStats.trusted, `minlz.simdExecEnt.trusted, `minlz.simdEntAsm.trusted,
    `minlz.uvarintOf.trusted, `minlz.hashCopy.trusted, `minlz.blockCopy.trusted, `minlz.unmade.trusted, `minlz.asmEncoder.inGo.trusted,
    `minlz.asmEncoder.callAsm.trusted, `minlz.asmEncoder.callAsmB.trusted, `internal.pivco.tree.gatherCopy.trusted, `internal.pivco.tree.packCopy.trusted, `internal.pivco.tree.partCopy.trusted]
  let lib : System.FilePath := ".lake/build/lib/lean"
  -- The axioms of what the proofs import from Verified Garbage and go2lean, and of the model of the Go code. Those of Lean itself are in `env`. For a file that is a `module`, Lean writes three parts, and only
  -- the last tells a theorem from an axiom.
  let mut axs : NameSet := {}
  for f in (← System.FilePath.walkDir (lib / "VerifiedGarbage")) ++ (← System.FilePath.walkDir ".lake/go2lean/lean/.lake/build/lib/lean") ++
      (← System.FilePath.walkDir (lib / "internal")) ++ #[lib / "minlz_gen.olean"] do
    if f.extension == some "olean" then
      let parts := #[f, f.addExtension "server", f.addExtension "private"]
      let ds ← if ← parts[2]!.pathExists then readModuleDataParts parts else readModuleDataParts #[f]
      for (d, _) in ds.back? do
        for c in d.constants do
          if c.isAxiom then axs := axs.insert c.name
  let mut modules := 0
  let mut constants := 0
  let mut bad : Array MessageData := #[]
  for f in ← System.FilePath.walkDir "Minlz" do
    if f.extension == some "lean" then
      let ok := if (System.FilePath.mk "Minlz" / "Go").toString.isPrefixOf f.toString then ok ++ given else ok
      let (d, _) ← readModuleData (lib / f.withExtension "olean")
      modules := modules + 1
      for c in d.constants do
        constants := constants + 1
        if c.isAxiom then bad := bad.push m!"{f}: {c.name} is an axiom"
        for u in c.getUsedConstantsAsSet do
          if !ok.contains u && (axs.contains u || (env.find? u).any (·.isAxiom)) then bad := bad.push m!"{f}: {c.name} uses {u}"
  if modules == 0 || constants == 0 then throwError "no modules"
  unless bad.isEmpty do throwError MessageData.joinSep bad.toList "\n"
  logInfo m!"{constants} constants in {modules} modules; axioms in what they import, of which only those in Minlz/Go use {given}, and none another: {axs.toList}"
