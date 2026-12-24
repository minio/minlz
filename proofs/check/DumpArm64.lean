import Minlz.ARM64.Decode
import Minlz.ARM64.Encode
import Minlz.ARM64.Simd
import Minlz.ARM64.SimdEncode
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
def jump : VC → String | .c c => toString (Enc.cond c) | .tb nz r => s!"tb{if nz then "nz" else "z"},{r.index}" | .cbz r => s!"cbz,{r.index}"
def dump {L : Type} (fn : String) (w : L → String) (ls : List L) (lay : Lay) (c : L → List (Ln L)) : IO Unit := Minlz.Listing.print text jump fn w ls (vcode lay c)
#eval Minlz.Listing.all cpu dump
open Minlz.Simd.ARM64 in
#eval do
  for (f, flat) in [("", false), ("Flat", true)] do
    for (d, delta) in [("", false), ("Delta", true)] do
      dump s!"simdExecBatch{f}{d}NEON" reprStr Lab.all (Minlz.Simd.lay (Minlz.Listing.call flat delta) 8 16 simdSym) (code flat delta)
