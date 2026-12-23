import Minlz.AMD64.Decode
import Minlz.AMD64.Encode
import VerifiedGarbage.TCB.X86_64.Print
/-! The Intel text of each proved amd64 instruction, for check/match.py: Verified Garbage's own, and ours for those that we add. -/
open Minlz.Asm Minlz.AMD64
open VG.X86_64 hiding Src Cond
def cname : VC → String | .c c => c.name | .l => "l" | .ge => "ge" | .g => "g" | .le => "le"
def text : VI → String
  | .vg i => "; ".intercalate (i.ins.map Ins.intel)
  | .bt0 r => s!"bt {r.name32}, 0"
  | .cmov32 c d n => s!"cmov{cname c} {d.name32}, {n.name32}"
  | .inc32 d => s!"inc {d.name32}"
  | .dec32 d => s!"dec {d.name32}"
  | .cmp8 a b => s!"cmp {a.name8}, {b.name8}"
  | .lea32 d m => s!"lea {d.name32}, {m.addr}"
  | .movb d m => s!"mov {d.name8}, BYTE PTR {m.addr}"
  | .movw d m => s!"mov {d.name16}, WORD PTR {m.addr}"
  | .movdqa m x => s!"movdqa XMMWORD PTR {m.addr}, xmm{x.num}"
  | .movzxb d n => s!"movzx {d.name32}, {n.name8}"
  | .movzxw d n => s!"movzx {d.name32}, {n.name16}"
  | .cmpm8 m r => s!"cmp BYTE PTR {m.addr}, {r.name8}"
  | .cmpm16 m r => s!"cmp WORD PTR {m.addr}, {r.name16}"
  | .cmpm32 m r => s!"cmp DWORD PTR {m.addr}, {r.name32}"
  | .cmpm64 m r => s!"cmp QWORD PTR {m.addr}, {r.name}"
  | .movbi m n => s!"mov BYTE PTR {m.addr}, {n.toNat}"
  | .shlb d k => s!"shl {d.name8}, {k}"
  | .sar d k => s!"sar {d.name}, {k}"
  | .tzcnt d n => s!"tzcnt {d.name}, {n.name}"
/-- A label, as one word: that of a routine written out in an encoder has two parts. -/
def name {L : Type} [Repr L] (l : L) : String :=
  let one (w : String) := ((w.splitOn ".").getLast!.replace "(" "").replace ")" ""
  ".".intercalate (((toString (reprStr l)).split Char.isWhitespace).toList.map (one ·.toString) |>.filter (· ≠ ""))
def line {L : Type} [Repr L] : Vn VI VC L → String
  | .i x => "i " ++ text x | .jcc c l => s!"jcc {cname c} {name l}" | .jmp l => s!"jmp {name l}" | .ret => "ret"
def dump {L : Type} [Repr L] (fn : String) (ls : List L) (c : L → List (Vn VI VC L)) : IO Unit :=
  IO.print (s!"== {fn}\n" ++ String.join (ls.map fun l => s!"L {name l}\n" ++ String.join ((c l).map fun x => line x ++ "\n")))
#eval dump "decodeBlockAsm" Minlz.Decode.Lab.all (vcode (Minlz.Decode.lay 24) (Minlz.Decode.code .amd64))
open Minlz.Encode.Fast in
#eval do
  let enc (fn : String) (p : Par) (v : V) := dump fn Lab.all (vcode enc (code p v .amd64))
  enc "encodeFastBlockAsm64K" FastBlockAsm64K .s
  enc "encodeFastBlockAsm16K" FastBlockAsm16K .s
  enc "encodeFastBlockAsm4K" FastBlockAsm4K .s
  enc "encodeFastBlockAsm1K" FastBlockAsm1K .s
  enc "encodeFastBlockAsm2MB" FastBlockAsm2MB .l
  enc "encodeFastBlockAsm512K" FastBlockAsm512K .l
  enc "encodeFastBlockAsm" FastBlockAsm .x
open Minlz.Encode.Mid in
#eval do
  let enc (fn : String) (p : Par) (v : V) := dump fn Lab.all (vcode enc (code p v .amd64))
  enc "encodeBlockAsm64K" BlockAsm64K .s
  enc "encodeBlockAsm16K" BlockAsm16K .s
  enc "encodeBlockAsm4K" BlockAsm4K .s
  enc "encodeBlockAsm1K" BlockAsm1K .s
  enc "encodeBlockAsm2MB" BlockAsm2MB .l
  enc "encodeBlockAsm512K" BlockAsm512K .l
  enc "encodeBlockAsm" BlockAsm .x
open Minlz.Encode.Better in
#eval do
  let enc (fn : String) (p : Par) (v : V) := dump fn Lab.all (vcode enc (code p v .amd64))
  enc "encodeBetterBlockAsm64K" BetterBlockAsm64K .s
  enc "encodeBetterBlockAsm16K" BetterBlockAsm16K .s
  enc "encodeBetterBlockAsm4K" BetterBlockAsm4K .s
  enc "encodeBetterBlockAsm1K" BetterBlockAsm1K .s
  enc "encodeBetterBlockAsm512K" BetterBlockAsm512K .m
  enc "encodeBetterBlockAsm2MB" BetterBlockAsm2MB .l
  enc "encodeBetterBlockAsm" BetterBlockAsm .x
