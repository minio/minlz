import Minlz.AMD64.Decode
import Minlz.AMD64.Encode
import Minlz.AMD64.Simd
import Minlz.AMD64.SimdEncode
import Minlz.AMD64.Count
import Minlz.Listing
import VerifiedGarbage.TCB.X86_64.Print
/-! The Intel text of each proved amd64 instruction, for check/match.py: Verified Garbage's own, and ours for those that we add. -/
open Minlz.Asm Minlz.AMD64
open VG.X86_64 hiding Src Cond
def y (x : XReg) : String := s!"ymm{x.num}"
def text : VI → String
  | .vg (.leaSym d n) => s!"sym {d.name} {n}"
  | .vg i => "i " ++ "; ".intercalate (i.ins.map Ins.intel)
  | .bzhi d n m => "i " ++ s!"bzhi {d.name}, {n.name}, {m.name}"
  | .setcc c d => "i " ++ s!"set{c.name} {d.name8}"
  | .cmpmi m n => "i " ++ s!"cmp QWORD PTR {m.addr}, {n.toInt}"
  | .addm m n => "i " ++ s!"add QWORD PTR {m.addr}, {n.name}"
  | .incm m => "i " ++ s!"inc QWORD PTR {m.addr}"
  | .orm m n => "i " ++ s!"or QWORD PTR {m.addr}, {n.name}"
  | .ormi m n => "i " ++ s!"or QWORD PTR {m.addr}, {n.toInt}"
  | .vb (.srlw k) d n _ => "i " ++ s!"vpsrlw {y d}, {y n}, {k}"
  | .vb op d a b => "i " ++ (match op with | .minub => "vpminub" | .maxub => "vpmaxub" | .cmpeqb => "vpcmpeqb" | _ => "vpsadbw") ++ s!" {y d}, {y a}, {y b}"
  | .vpbroadcastb d a => "i " ++ s!"vpbroadcastb {y d}, xmm{a.num}"
  | .vmovd d a => "i " ++ s!"vmovd xmm{d.num}, {a.name32}"
def dump {L : Type} (fn : String) (w : L → String) (ls : List L) (lay : Lay) (c : L → List (Ln L)) : IO Unit := Minlz.Listing.print text (·.name) fn w ls (vcode lay c)
#eval Minlz.Listing.all cpu dump
#eval Minlz.Listing.counts dump "AVX2" reprStr Minlz.Simd.Count.AMD64.Lab.all 32 Minlz.Simd.Count.AMD64.code
#eval Minlz.Listing.records dump "AVX2" reprStr Minlz.Simd.Count.AMD64.Record.Lab.all 32 Minlz.Simd.Count.AMD64.Record.code
open Minlz.Simd.AMD64 in
#eval do
  for (f, flat) in [("", false), ("Flat", true)] do
    for (d, delta) in [("", false), ("Delta", true)] do
      for (e, esc) in [("", true), ("NoEsc", false)] do
        let c run := (Lab.all.filter fun l => !(code run flat delta esc l).isEmpty, code run flat delta esc)
        dump s!"simdExec{f}{d}AVX2{e}" reprStr (c false).1 (Minlz.Simd.lay (Minlz.Listing.call flat delta) 24 32 simdSym) (c false).2
        dump s!"simdRun{f}{d}AVX2{e}" reprStr (c true).1 (runLay flat) (c true).2
