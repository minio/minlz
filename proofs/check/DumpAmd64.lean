import Minlz.AMD64.Decode
import Minlz.AMD64.Encode
import Minlz.AMD64.Simd
import Minlz.AMD64.SimdEncode
import Minlz.Listing
import VerifiedGarbage.TCB.X86_64.Print
/-! The Intel text of each proved amd64 instruction, for check/match.py: Verified Garbage's own, and ours for those that we add. -/
open Minlz.Asm Minlz.AMD64
open VG.X86_64 hiding Src Cond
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
def dump {L : Type} (fn : String) (w : L → String) (ls : List L) (lay : Lay) (c : L → List (Ln L)) : IO Unit := Minlz.Listing.print text (·.name) fn w ls (vcode lay c)
#eval Minlz.Listing.all cpu dump
open Minlz.Simd.AMD64 in
#eval do
  for (f, flat) in [("", false), ("Flat", true)] do
    for (d, delta) in [("", false), ("Delta", true)] do
      for (e, esc) in [("", true), ("NoEsc", false)] do
        dump s!"simdExec{f}{d}AVX2{e}" reprStr Lab.all (Minlz.Simd.lay (Minlz.Listing.call flat delta) 24 32 simdSym) (code flat delta esc)
