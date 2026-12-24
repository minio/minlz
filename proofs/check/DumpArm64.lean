import Minlz.ARM64.Decode
import Minlz.ARM64.Encode
import Minlz.ARM64.Simd
import Minlz.ARM64.SimdEncode
import Minlz.ARM64.Count
import Minlz.Listing
import VerifiedGarbage.TCB.AArch64.Encode
/-! Verified Garbage's encoding of each proved arm64 instruction, and GNU assembly for those that we add, for check/match.py. -/
open Minlz.Asm Minlz.ARM64
open VG.AArch64 hiding Cond
def rn (z : Size) (r : Reg) : String := (match z with | .w => "w" | .x => "x") ++ toString r.index
def text : VI → String
  | .vg (.adrSym d n) => s!"sym {d.index} {n}"
  | .vg i => match i.encode with | some ws => "i " ++ String.intercalate " " (ws.map toString) | none => "BAD"
  | .eorImm d n b r i => s!"t eor {rn .x d}, {rn .x n}, #{(decodeBitMask b r i).toNat}"
  | .cset d c => s!"t cset {rn .x d}, {((reprStr c).splitOn ".").getLast!}"
  | .cmnImm n k => s!"t cmn {rn .x n}, #{k}"
  | .strbSp t o => s!"t strb {rn .w t}, [sp, #{o}]"
  | .ld1Post t n => s!"t ld1 " ++ "{" ++ s!"v{t.index}.16b" ++ "}" ++ s!", [{rn .x n}], #16"
  | .uminB d n m => s!"t umin v{d.index}.16b, v{n.index}.16b, v{m.index}.16b"
  | .umaxB d n m => s!"t umax v{d.index}.16b, v{n.index}.16b, v{m.index}.16b"
  | .uaddw false d n m => s!"t uaddw v{d.index}.8h, v{n.index}.8h, v{m.index}.8b"
  | .uaddw true d n m => s!"t uaddw2 v{d.index}.8h, v{n.index}.8h, v{m.index}.16b"
  | .moviB d b => s!"t movi v{d.index}.16b, #{b}"
  | .umovH d n i => s!"t umov {rn .w d}, v{n.index}.h[{i}]"
  | .subLsr d n m k => s!"t sub {rn .x d}, {rn .x n}, {rn .x m}, lsr #{k}"
  | .neg d m => s!"t neg {rn .x d}, {rn .x m}"
def jump : VC → String | .c c => toString (Enc.cond c) | .tb nz k r => s!"tb{if nz then "nz" else "z"},{r.index},{k}" | .cbz r => s!"cbz,{r.index}" | .cbnz r => s!"cbnz,{r.index}"
def dump {L : Type} (fn : String) (w : L → String) (ls : List L) (lay : Lay) (c : L → List (Ln L)) : IO Unit := Minlz.Listing.print text jump fn w ls (vcode lay c)
#eval Minlz.Listing.all cpu dump
#eval Minlz.Listing.counts dump "NEON" reprStr Minlz.Simd.Count.ARM64.Lab.all 16 Minlz.Simd.Count.ARM64.code
open Minlz.Simd.Count in
#eval do for (f, g) in [("Tok", Minlz.Simd.Part.tok), ("LL", .ll), ("Offc", .off), ("Esc", .esc)] do dump s!"simdCount{f}NEON" reprStr ((ARM64.Record.Lab.all).filter fun l => !(ARM64.Record.code g l).isEmpty) Record.lay (ARM64.Record.code g)
open Minlz.Simd.ARM64 in
#eval do
  for (f, flat) in [("", false), ("Flat", true)] do
    for (d, delta) in [("", false), ("Delta", true)] do
      let c run := (Lab.all.filter fun l => !(code run flat delta l).isEmpty, code run flat delta)
      dump s!"simdExecBatch{f}{d}NEON" reprStr (c false).1 (Minlz.Simd.lay (Minlz.Listing.call flat delta) 8 16 simdSym) (c false).2
      dump s!"simdRun{f}{d}NEON" reprStr (c true).1 (Minlz.Simd.Run.lay 8 16 simdSym) (c true).2
