import Minlz.ARM64.Decode
import Minlz.ARM64.Encode
import Minlz.ARM64.Simd
import Minlz.ARM64.SimdEncode
import Minlz.ARM64.Count
import Minlz.ARM64.Huffman
import Minlz.ARM64.HuffmanEncode
import Minlz.Listing
import VerifiedGarbage.TCB.AArch64.Encode
/-! Verified Garbage's encoding of each proved arm64 instruction, and GNU assembly for those that we add, for check/match.py. -/
open Minlz.Asm Minlz.ARM64
open VG.AArch64 hiding Cond
def rn (z : Size) (r : Reg) : String := (match z with | .w => "w" | .x => "x") ++ toString r.index
def vs (len : Nat) (t : VReg) : String := "{" ++ ", ".intercalate ((List.range len).map fun i => s!"v{(t.index + i) % 32}.16b") ++ "}"
def cc (c : CondCode) : String := ((reprStr c).splitOn ".").getLast!
def text : VI → String
  | .vg (.adrSym d n) => s!"sym {d.index} {n}"
  | .vg i => match i.encode with | some ws => "i " ++ String.intercalate " " (ws.map toString) | none => "BAD"
  | .eorImm d n b r i => s!"t eor {rn .x d}, {rn .x n}, #{(decodeBitMask b r i).toNat}"
  | .cset d c => s!"t cset {rn .x d}, {cc c}"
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
  | .cntB d n => s!"t cnt v{d.index}.8b, v{n.index}.8b"
  | .uaddlvB d n => s!"t uaddlv h{d.index}, v{n.index}.8b"
  | .ushl a d n m => let a := ((reprStr a).splitOn ".").getLast!; let w := (a.drop 1).toString ++ (a.take 1).toString; s!"t ushl v{d.index}.{w}, v{n.index}.{w}, v{m.index}.{w}"
  | .cmtstB d n m => s!"t cmtst v{d.index}.16b, v{n.index}.16b, v{m.index}.16b"
  | .fmovWS d n => s!"t fmov {rn .w d}, s{n.index}"
  | .fmovSW d n => s!"t fmov s{d.index}, {rn .w n}"
  | .ld1 len t n post => s!"t ld1 {vs len t}, [{rn .x n}]" ++ if post then s!", #{16 * len}" else ""
  | .st1 len t n post => s!"t st1 {vs len t}, [{rn .x n}]" ++ if post then s!", #{16 * len}" else ""
  | .ld1R t n m => s!"t ld1 {vs 1 t}, [{rn .x n}], {rn .x m}"
  | .st1R t n m => s!"t st1 {vs 1 t}, [{rn .x n}], {rn .x m}"
  | .ldrdPost t n off => s!"t ldr d{t.index}, [{rn .x n}], #{off}"
  | .ld1rH t n => s!"t ld1r " ++ "{" ++ s!"v{t.index}.8h" ++ "}" ++ s!", [{rn .x n}], #2"
  | .strPost ms t n off => (match ms with | .b => s!"t strb {rn .w t}" | .h => s!"t strh {rn .w t}" | .w => s!"t str {rn .w t}" | .x => s!"t str {rn .x t}") ++ s!", [{rn .x n}], #{off}"
  | .csinc d n m c => s!"t csinc {rn .x d}, {rn .x n}, {rn .x m}, {cc c}"
  | .cselZr d m c => s!"t csel {rn .x d}, xzr, {rn .x m}, {cc c}"
  | .udiv d n m => s!"t udiv {rn .x d}, {rn .x n}, {rn .x m}"
  | .subsLsl d n m k => s!"t subs {rn .x d}, {rn .x n}, {rn .x m}, lsl #{k}"
  | .ldrbSp t o => s!"t ldrb {rn .w t}, [sp, #{o}]"
  | .addpB d n m => s!"t addp v{d.index}.16b, v{n.index}.16b, v{m.index}.16b"
  | .addvB d n => s!"t addv b{d.index}, v{n.index}.8b"
  | .umovB d n i => s!"t umov {rn .w d}, v{n.index}.b[{i}]"
  | .ldrdR t n m => s!"t ldr d{t.index}, [{rn .x n}, {rn .x m}, lsl #3]"
  | .strdR t n m => s!"t str d{t.index}, [{rn .x n}, {rn .x m}]"
  | .strdZr t n => s!"t str d{t.index}, [{rn .x n}, xzr]"
  | .addZr sub d n => s!"t {if sub then "sub" else "add"} {rn .x d}, {rn .x n}, xzr"
def jump : VC → String | .c c => toString (Enc.cond c) | .tb nz k r => s!"tb{if nz then "nz" else "z"},{r.index},{k}" | .cbz r => s!"cbz,{r.index}" | .cbnz r => s!"cbnz,{r.index}"
def dump {L : Type} (fn : String) (w : L → String) (ls : List L) (lay : Lay) (c : L → List (Ln L)) : IO Unit := Minlz.Listing.print text jump fn w ls (vcode lay c)
#eval Minlz.Listing.all cpu dump
#eval Minlz.Listing.counts dump "NEON" reprStr Minlz.Simd.Count.ARM64.Lab.all 16 Minlz.Simd.Count.ARM64.code
#eval Minlz.Listing.records dump "NEON" reprStr Minlz.Simd.Count.ARM64.Record.Lab.all 16 Minlz.Simd.Count.ARM64.Record.code
open Minlz.Simd.ARM64 in
#eval do
  for (f, flat) in [("", false), ("Flat", true)] do
    for (d, delta) in [("", false), ("Delta", true)] do
      let c run := (Lab.all.filter fun l => !(code run flat delta l).isEmpty, code run flat delta)
      dump s!"simdExecBatch{f}{d}NEON" reprStr (c false).1 (Minlz.Simd.lay (Minlz.Listing.call flat delta) 8 16 simdSym) (c false).2
      dump s!"simdRun{f}{d}NEON" reprStr (c true).1 (Minlz.Simd.Run.lay 0 8 16 simdSym) (c true).2
#eval dump "internal/pivco/kernel.execNEONAsm" reprStr Minlz.Huffman.ARM64.Lab.all (Minlz.Huffman.lay 0 8 16 huffSym) Minlz.Huffman.ARM64.code
open Minlz.Huffman Minlz.Huffman.ARM64 in
#eval do
  let p := "internal/pivco/kernel."
  dump (p ++ "gatherNEONAsm") reprStr Gather.Lab.all (Minlz.ARM64.neonLay 4 true fun _ => none) Gather.code
  dump (p ++ "partFullNEONAsm") reprStr PartFull.Lab.all (Minlz.ARM64.neonLay 5 true fullSym) PartFull.code
  dump (p ++ "partRightNEONAsm") reprStr PartRight.Lab.all (Minlz.ARM64.neonLay 5 true rightSym) PartRight.code
  dump (p ++ "partNoneNEONAsm") reprStr PartNone.Lab.all (Minlz.ARM64.neonLay 4 true fun _ => none) PartNone.code
  dump (p ++ "vertPackNEONAsm") reprStr VertPack.Lab.all (Minlz.ARM64.neonLay 5 false fun _ => none) VertPack.code
  dump (p ++ "natPackNEONAsm") reprStr NatPack.Lab.all (Minlz.ARM64.neonLay 5 true packSym) NatPack.code
