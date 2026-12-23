import Minlz.ARM64.Vg
import VerifiedGarbage.TCB.AArch64.Encode
/-! Verified Garbage's encoding of each proved arm64 instruction, and GNU assembly for those that we add, for check/match.py. -/
open Minlz.Decode Minlz.ARM64
open VG.AArch64 hiding Cond
def rn (z : Size) (r : Reg) : String := (match z with | .w => "w" | .x => "x") ++ toString r.index
def at_ (n : Reg) (i : BitVec 9) : String := s!"[{rn .x n}, #{i.toInt}]"
def text : VI → String
  | .vg i => match i.encode with | some ws => "i " ++ String.intercalate " " (ws.map toString) | none => "BAD"
  | .and32 d n k => s!"t and {rn .w d}, {rn .w n}, #{2 ^ k - 1}"
  | .ands d n k => s!"t ands {rn .x d}, {rn .x n}, #{2 ^ k - 1}"
  | .add32hi d n i => s!"t add {rn .w d}, {rn .w n}, #{i}, lsl #12"
  | .cmp32 n m => s!"t cmp {rn .w n}, {rn .w m}"
  | .cmp32i n i => s!"t cmp {rn .w n}, #{i}"
  | .bfxil w d n => s!"t bfxil {rn .x d}, {rn .x n}, #0, #{8 * w}"
  | .ubfx d n k => s!"t ubfx {rn .x d}, {rn .x n}, #0, #{k}"
  | .mov32 d n => s!"t mov {rn .w d}, {rn .w n}"
  | .ldrR t n m => s!"t ldr {rn .w t}, [{rn .x n}, {rn .x m}]"
  | .strR t n m => s!"t str {rn .w t}, [{rn .x n}, {rn .x m}]"
  | .strhR t n m => s!"t strh {rn .w t}, [{rn .x n}, {rn .x m}]"
  | .ldurb t n i => s!"t ldurb {rn .w t}, {at_ n i}"
  | .ldur z t n i => s!"t ldur {rn z t}, {at_ n i}"
  | .sturb t n i => s!"t sturb {rn .w t}, {at_ n i}"
  | .stur z t n i => s!"t stur {rn z t}, {at_ n i}"
  | .sturq t n i => s!"t stur q{t.index}, {at_ n i}"
def name {L : Type} [Repr L] (l : L) : String := ((reprStr l).splitOn ".").getLast!
def line {L : Type} [Repr L] : Vn VI VC L → String
  | .i x => text x | .jcc (.c c) l => s!"jcc {Enc.cond c} {name l}" | .jcc (.tb nz r) l => s!"jcc tb{if nz then "nz" else "z"},{r.index} {name l}"
  | .jmp l => s!"jmp {name l}" | .ret => "ret"
def dump {L : Type} [Repr L] (fn : String) (ls : List L) (c : L → List (Vn VI VC L)) : IO Unit :=
  IO.print (s!"== {fn}\n" ++ String.join (ls.map fun l => s!"L {name l}\n" ++ String.join ((c l).map fun x => line x ++ "\n")))
#eval dump "decodeBlockAsm" Lab.all vcode
