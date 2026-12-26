import Minlz.ARM64.Decode
import Minlz.ARM64.Encode
import Minlz.ARM64.Simd
import Minlz.ARM64.SimdEncode
import Minlz.ARM64.Count
import Minlz.ARM64.Huffman
import Minlz.ARM64.HuffmanEncode
import Minlz.ARM64.Search
import Minlz.Listing
import VerifiedGarbage.TCB.AArch64.Encode
/-! Verified Garbage's encoding of each proved arm64 instruction, for check/match.py, and the text of those that we add, which GNU as assembles. -/
open Minlz.Asm Minlz.ARM64
open VG.AArch64 hiding Cond
def rn (z : Char) (r : Reg) : String := s!"{z}{r.index}"
def text : VI → String
  | .vg (.adrSym d n) => s!"sym {d.index} {n}"
  | .vg i => match i.encode with | some ws => "i " ++ String.intercalate " " (ws.map toString) | none => "BAD"
  | .orrImm32 d n r i => s!"t orr {rn 'w' d}, {rn 'w' n}, #{((decodeBitMask 0 r i).setWidth 32).toNat}"
  | .eorImm32 d n r i => s!"t eor {rn 'w' d}, {rn 'w' n}, #{((decodeBitMask 0 r i).setWidth 32).toNat}"
  | .neg32 d m => s!"t neg {rn 'w' d}, {rn 'w' m}"
  | .ldrSp32 t o => s!"t ldr {rn 'w' t}, [sp, #{o}]"
  | .strSp32 t o => s!"t str {rn 'w' t}, [sp, #{o}]"
def jump : VG.AArch64.Cond → String
  | .bitSet r k => s!"tbnz,{r.index},{k}" | .bitClear r k => s!"tbz,{r.index},{k}" | .zero .x r => s!"cbz,{r.index}" | .nonzero .x r => s!"cbnz,{r.index}"
  | .eq => cc .eq | .ne => cc .ne | .hs => cc .hs | .lo => cc .lo | .mi => cc .mi | .pl => cc .pl | .hi => cc .hi | .ls => cc .ls
  | .ge => cc .ge | .lt => cc .lt | .gt => cc .gt | .le => cc .le | _ => "BAD"
where cc (c : CondCode) : String := toString (Enc.cond c)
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
      for (e, rel) in [("Ent", false), ("Reloc", true)] do
        dump s!"simdExec{e}{f}{d}NEON" reprStr (Lab.all.filter fun l => !(ent rel flat delta l).isEmpty) (Minlz.Simd.Ent.lay64 (entSp rel) simdSym (entBuf rel)) (ent rel flat delta)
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
#eval dump "packBitsNEON" reprStr Minlz.Search.NEON.Lab.all packBitsLay Minlz.Search.NEON.code
