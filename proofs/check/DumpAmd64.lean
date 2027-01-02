import Minlz.AMD64.Decode
import Minlz.AMD64.Encode
import Minlz.AMD64.Helpers
import Minlz.AMD64.Simd512
import Minlz.AMD64.SimdEncode
import Minlz.AMD64.Count
import Minlz.AMD64.HuffmanEncode
import Minlz.AMD64.Huffman
import Minlz.AMD64.Search
import Minlz.Listing
import VerifiedGarbage.TCB.X86_64.Print
/-! The Intel text of each proved amd64 instruction, for check/match.py: Verified Garbage's own, and ours for an operand at a variable. -/
open Minlz.Asm Minlz.AMD64
open VG.X86_64 hiding Src Cond
/-- An operand at a variable is a line of its own kind, with the name of the variable: match.py looks for that where the text here has RAX. -/
def text : Op → String
  | .vg (.leaSym d n) => s!"sym {d.name} {n}"
  | .vg i => "i " ++ ins i
  | .sym i n => s!"rip {n} {ins i}"
where ins (i : Instr) : String := "; ".intercalate (i.ins.map Ins.intel)
def dump {L : Type} (fn : String) (w : L → String) (ls : List L) (lay : Lay) (c : L → List (Ln L)) : IO Unit := Minlz.Listing.print text (·.name) fn w ls (vcode lay c)
#eval Minlz.Listing.all cpu dump
#eval Minlz.Listing.counts dump "AVX2" reprStr Minlz.Simd.Count.AMD64.Lab.all 32 Minlz.Simd.Count.AMD64.code statsSym
#eval Minlz.Listing.records dump "AVX2" reprStr Minlz.Simd.Count.AMD64.Record.Lab.all 32 Minlz.Simd.Count.AMD64.Record.code
#eval Minlz.Listing.counts dump "AVX512" reprStr Minlz.Simd.Count.AVX512.Lab.all 0 Minlz.Simd.Count.AVX512.code
#eval Minlz.Listing.records dump "AVX512" reprStr Minlz.Simd.Count.AVX512.Record.Lab.all 0 Minlz.Simd.Count.AVX512.Record.code
open Minlz.Simd.AMD64 in
#eval do
  for (f, flat) in [("", false), ("Flat", true)] do
    for (d, delta) in [("", false), ("Delta", true)] do
      for (e, rel) in [("Ent", false), ("Reloc", true)] do
        dump s!"simdExec{e}{f}{d}AVX2" reprStr (Lab.all.filter fun l => !(ent rel flat delta l).isEmpty) (Minlz.Simd.Ent.lay (entSp rel) 32 simdSym) (ent rel flat delta)
      for (e, esc) in [("", true), ("NoEsc", false)] do
        let c run := (Lab.all.filter fun l => !(code run flat delta esc l).isEmpty, code run flat delta esc)
        dump s!"simdExec{f}{d}AVX2{e}" reprStr (c false).1 (Minlz.Simd.lay (Minlz.Listing.call flat delta) 24 32 simdSym) (c false).2
        dump s!"simdRun{f}{d}AVX2{e}" reprStr (c true).1 (runLay flat) (c true).2
open Minlz.Simd.AVX512 in
#eval do
  for (f, flat) in [("", false), ("Flat", true)] do
    for (d, delta) in [("", false), ("Delta", true)] do
      dump s!"simdExecEnt{f}{d}AVX512" reprStr (Lab.all.filter fun l => !(ent false flat delta l).isEmpty) (Minlz.Simd.Ent.lay512 entSym512) (ent false flat delta)
      for (e, esc) in [("", Esc.few), ("NoEsc", .no), ("Esc", .many)] do
        let c run := (Lab.all.filter fun l => !(code run flat delta esc l).isEmpty, code run flat delta esc)
        dump s!"simdExec{f}{d}AVX512{e}" reprStr (c false).1 (execLay512 (Minlz.Listing.call flat delta (some 0)) esc) (c false).2
        dump s!"simdRun{f}{d}AVX512{e}" reprStr (c true).1 (runLay512 esc) (c true).2
open Minlz.Encode.Helper in
#eval do
  dump "emitLiteral" reprStr EmitLiteral.Lab.all (helpLay 6) EmitLiteral.code
  dump "emitRepeat" reprStr EmitRepeat.Lab.all (helpLay 4) EmitRepeat.code
  dump "emitCopy" reprStr EmitCopy.Lab.all (helpLay 5) EmitCopy.code
  dump "emitCopyLits2" reprStr EmitCopyLits2.Lab.all (helpLay 8) EmitCopyLits2.code
  dump "emitCopyLits3" reprStr EmitCopyLits3.Lab.all (helpLay 8) EmitCopyLits3.code
  dump "matchLen" reprStr MatchLen.Lab.all (helpLay 6) MatchLen.code
#eval dump "internal/pivco/kernel.execAVX2Asm" reprStr Minlz.Huffman.AMD64.Lab.all huffLay Minlz.Huffman.AMD64.code
#eval dump "internal/pivco/kernel.execAVX512Asm" reprStr Minlz.Huffman.AVX512.Lab.all huffLay512 Minlz.Huffman.AVX512.code
open Minlz.Huffman Minlz.Huffman.AMD64 in
#eval do
  let p := "internal/pivco/kernel."
  dump (p ++ "gatherAVX2Asm") reprStr Gather.Lab.all gatherLay Gather.code
  dump (p ++ "partFullAVX2Asm") reprStr PartFull.Lab.all (partLay 5) PartFull.code
  dump (p ++ "partRightAVX2Asm") reprStr PartRight.Lab.all (partLay 5) PartRight.code
  dump (p ++ "partNoneAVX2Asm") reprStr PartNone.Lab.all (partLay 4) PartNone.code
  dump (p ++ "packAVX2Asm") reprStr Pack.Lab.all (encLay 0 8 0 32 6 false encSym) Pack.code
open Minlz.Huffman.AVX512 in
#eval do
  let p := "internal/pivco/kernel."
  dump (p ++ "gatherAsm") reprStr Gather.Lab.all (encLay512 4 true fun _ => none) Gather.code
  dump (p ++ "partFullAsm") reprStr PartFull.Lab.all (encLay512 5 true fun _ => none) PartFull.code
  dump (p ++ "partRightAsm") reprStr PartRight.Lab.all (encLay512 5 true fun _ => none) PartRight.code
  dump (p ++ "partNoneAsm") reprStr PartNone.Lab.all (encLay512 4 true fun _ => none) PartNone.code
  dump (p ++ "packAsm") reprStr Pack.Lab.all (encLay512 6 false packSym512) Pack.code
  dump (p ++ "histAsm") reprStr Hist.Lab.all histLay Hist.code
open Minlz.Search in
#eval do
  dump "packBitsSSE2" reprStr SSE2.Lab.all (packBitsLay 16) SSE2.code
  dump "packBitsAVX2" reprStr AVX2.Lab.all (packBitsLay 32) AVX2.code
