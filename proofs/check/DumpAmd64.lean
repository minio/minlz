import Minlz.AMD64.Vg
import VerifiedGarbage.TCB.X86_64.Print
/-! The Intel text of each proved amd64 instruction, for check/match.py: Verified Garbage's own, and ours for those that we add. -/
open Minlz.Decode Minlz.AMD64
open VG.X86_64 hiding Src Cond
def text : VI → String
  | .vg i => "; ".intercalate (i.ins.map Ins.intel)
  | .bt0 r => s!"bt {r.name32}, 0"
  | .cmove32 d n => s!"cmove {d.name32}, {n.name32}"
  | .inc32 d => s!"inc {d.name32}"
  | .lea32 d m => s!"lea {d.name32}, {m.addr}"
  | .movb d m => s!"mov {d.name8}, BYTE PTR {m.addr}"
  | .movw d m => s!"mov {d.name16}, WORD PTR {m.addr}"
  | .movdqa m x => s!"movdqa XMMWORD PTR {m.addr}, xmm{x.num}"
  | .movzxb d n => s!"movzx {d.name32}, {n.name8}"
  | .movzxw d n => s!"movzx {d.name32}, {n.name16}"
def name {L : Type} [Repr L] (l : L) : String := ((reprStr l).splitOn ".").getLast!
def line {L : Type} [Repr L] : Vn VI VG.X86_64.Cond L → String
  | .i x => "i " ++ text x | .jcc c l => s!"jcc {c.name} {name l}" | .jmp l => s!"jmp {name l}" | .ret => "ret"
def dump {L : Type} [Repr L] (fn : String) (ls : List L) (c : L → List (Vn VI VG.X86_64.Cond L)) : IO Unit :=
  IO.print (s!"== {fn}\n" ++ String.join (ls.map fun l => s!"L {name l}\n" ++ String.join ((c l).map fun x => line x ++ "\n")))
#eval dump "decodeBlockAsm" Lab.all vcode
