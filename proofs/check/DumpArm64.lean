import Minlz.ARM64.Decode
import Minlz.ARM64.Encode
import VerifiedGarbage.TCB.AArch64.Encode
/-! Verified Garbage's encoding of each proved arm64 instruction, and GNU assembly for those that we add, for check/match.py. -/
open Minlz.Asm Minlz.ARM64
open VG.AArch64 hiding Cond
def rn (z : Size) (r : Reg) : String := (match z with | .w => "w" | .x => "x") ++ toString r.index
def at_ (n : Reg) (i : BitVec 9) : String := s!"[{rn .x n}, #{i.toInt}]"
/-- The end of the name of a load or a store of `w` bytes, and its register. -/
def wd (w : Nat) (t : Reg) : String := match w with | 1 => s!"b {rn .w t}" | 2 => s!"h {rn .w t}" | 4 => s!" {rn .w t}" | _ => s!" {rn .x t}"
def idx (n m : Reg) (k : Nat) : String := if k = 0 then s!"[{rn .x n}, {rn .x m}]" else s!"[{rn .x n}, {rn .x m}, lsl #{k}]"
def text : VI → String
  | .vg i => match i.encode with | some ws => "i " ++ String.intercalate " " (ws.map toString) | none => "BAD"
  | .and32 d n k => s!"t and {rn .w d}, {rn .w n}, #{2 ^ k - 1}"
  | .ands d n k => s!"t ands {rn .x d}, {rn .x n}, #{2 ^ k - 1}"
  | .addlsl d n m k => s!"t add {rn .x d}, {rn .x n}, {rn .x m}, lsl #{k}"
  | .addhi z d n i => s!"t add {rn z d}, {rn z n}, #{i}, lsl #12"
  | .subhi z d n i => s!"t sub {rn z d}, {rn z n}, #{i}, lsl #12"
  | .subs32i d n i => s!"t subs {rn .w d}, {rn .w n}, #{i}"
  | .cmp32 n m => s!"t cmp {rn .w n}, {rn .w m}"
  | .cmp32i n i => s!"t cmp {rn .w n}, #{i}"
  | .cmp32hi n i => s!"t cmp {rn .w n}, #{i}, lsl #12"
  | .asr d n k => s!"t asr {rn .x d}, {rn .x n}, #{k}"
  | .bfxil w d n => s!"t bfxil {rn .x d}, {rn .x n}, #0, #{8 * w}"
  | .ubfx d n k => s!"t ubfx {rn .x d}, {rn .x n}, #0, #{k}"
  | .mov32 d n => s!"t mov {rn .w d}, {rn .w n}"
  | .ldrR w t n m k => s!"t ldr{wd w t}, {idx n m k}"
  | .strR w t n m k => s!"t str{wd w t}, {idx n m k}"
  | .ldurb t n i => s!"t ldurb {rn .w t}, {at_ n i}"
  | .ldur z t n i => s!"t ldur {rn z t}, {at_ n i}"
  | .sturb t n i => s!"t sturb {rn .w t}, {at_ n i}"
  | .sturh t n i => s!"t sturh {rn .w t}, {at_ n i}"
  | .stur z t n i => s!"t stur {rn z t}, {at_ n i}"
  | .sturq t n i => s!"t stur q{t.index}, {at_ n i}"
/-- A label, as one word: that of a routine written out in an encoder has two parts. -/
def name {L : Type} [Repr L] (l : L) : String :=
  let one (w : String) := ((w.splitOn ".").getLast!.replace "(" "").replace ")" ""
  ".".intercalate (((toString (reprStr l)).split Char.isWhitespace).toList.map (one ·.toString) |>.filter (· ≠ ""))
def line {L : Type} [Repr L] : Vn VI VC L → String
  | .i x => text x | .jcc (.c c) l => s!"jcc {Enc.cond c} {name l}" | .jcc (.tb nz r) l => s!"jcc tb{if nz then "nz" else "z"},{r.index} {name l}"
  | .jmp l => s!"jmp {name l}" | .ret => "ret"
def dump {L : Type} [Repr L] (fn : String) (ls : List L) (c : L → List (Vn VI VC L)) : IO Unit :=
  IO.print (s!"== {fn}\n" ++ String.join (ls.map fun l => s!"L {name l}\n" ++ String.join ((c l).map fun x => line x ++ "\n")))
#eval dump "decodeBlockAsm" Minlz.Decode.Lab.all (vcode (Minlz.Decode.lay 8) (Minlz.Decode.code .arm64))
open Minlz.Encode.Fast in
#eval do
  let enc (fn : String) (p : Par) (v : V) := dump fn Lab.all (vcode enc (code p v .arm64))
  enc "encodeFastBlockAsm64K" FastBlockAsm64K .s
  enc "encodeFastBlockAsm16K" FastBlockAsm16K .s
  enc "encodeFastBlockAsm4K" FastBlockAsm4K .s
  enc "encodeFastBlockAsm1K" FastBlockAsm1K .s
  enc "encodeFastBlockAsm2MB" FastBlockAsm2MB .l
  enc "encodeFastBlockAsm512K" FastBlockAsm512K .l
  enc "encodeFastBlockAsm" FastBlockAsm .x
open Minlz.Encode.Mid in
#eval do
  let enc (fn : String) (p : Par) (v : V) := dump fn Lab.all (vcode enc (code p v .arm64))
  enc "encodeBlockAsm64K" BlockAsm64K .s
  enc "encodeBlockAsm16K" BlockAsm16K .s
  enc "encodeBlockAsm4K" BlockAsm4K .s
  enc "encodeBlockAsm1K" BlockAsm1K .s
  enc "encodeBlockAsm2MB" BlockAsm2MB .l
  enc "encodeBlockAsm512K" BlockAsm512K .l
  enc "encodeBlockAsm" BlockAsm .x
open Minlz.Encode.Better in
#eval do
  let enc (fn : String) (p : Par) (v : V) := dump fn Lab.all (vcode enc (code p v .arm64))
  enc "encodeBetterBlockAsm64K" BetterBlockAsm64K .s
  enc "encodeBetterBlockAsm16K" BetterBlockAsm16K .s
  enc "encodeBetterBlockAsm4K" BetterBlockAsm4K .s
  enc "encodeBetterBlockAsm1K" BetterBlockAsm1K .s
  enc "encodeBetterBlockAsm512K" BetterBlockAsm512K .m
  enc "encodeBetterBlockAsm2MB" BetterBlockAsm2MB .l
  enc "encodeBetterBlockAsm" BetterBlockAsm .x
