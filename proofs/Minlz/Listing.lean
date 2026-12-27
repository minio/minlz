import Minlz.Decode.Abi
import Minlz.Encode.All
import Minlz.Encode.Abi
import Minlz.Simd.Abi
import Minlz.Simd.Encode.Abi
import Minlz.Simd.Count.Abi
import Minlz.Simd.Count.Record
/-! The text of the proved listings, for check/match.py. `check/DumpAmd64.lean` and `check/DumpArm64.lean` add the text of an instruction. -/
namespace Minlz.Listing
open Minlz.Asm

/-- A label, as one word: that of a routine written out in an encoder has two parts. -/
def word (l : String) : String :=
  let one (w : String) := ((w.splitOn ".").getLast!.replace "(" "").replace ")" ""
  ".".intercalate ((l.split Char.isWhitespace).toList.map (one ·.toString) |>.filter (· ≠ ""))
/-- One function, whose labels are `ls`. -/
def print {J C L : Type} (ins : J → String) (cond : C → String) (fn : String) (show' : L → String) (ls : List L) (c : L → List (Vn J C L)) : IO Unit :=
  let line : Vn J C L → String | .i x => ins x | .jcc c l => s!"jcc {cond c} {word (show' l)}" | .jmp l => s!"jmp {word (show' l)}" | .ret => "ret"
  IO.print (s!"== {fn}\n" ++ String.join (ls.map fun l => s!"L {word (show' l)}\n" ++ String.join ((c l).map fun x => line x ++ "\n")))
/-- All functions but the loops of SIMD blocks, given what prints one in the instructions of the CPU `C`. -/
def all (C : Cpu) (p : {L : Type} → String → (L → String) → List L → Lay → (L → List (Ln L)) → IO Unit) : IO Unit := do
  -- Each decoder lacks some of the blocks.
  for (f, k) in [("", Decode.Kind.plain), ("Dict", .withDict), ("DictBook", .book), ("Reloc", .reloc), ("RelocBook", .relocBook)] do
    let c := Decode.real k C.arch
    p s!"decodeBlock{f}Asm" reprStr (Decode.Lab.all.filter fun l => !(c l).isEmpty) (Decode.lay k (k.frame C).1 (k.frame C).2) c
  for f in Encode.encoders ++ Encode.dictOnly ++ Encode.bookOnes do p f.name f.word (f.labels.filter fun l => !(f.code C.arch l).isEmpty) (f.lay C) (f.code C.arch)
  for f in SimdEnc.encoders do p f.name reprStr (SimdEnc.Lab.all f.l) (f.lay C) (SimdEnc.real f.l f.v C.arch)
/-- The functions that count, whose names end in `k`. -/
def counts {L : Type} (p : String → (L → String) → List L → Lay → (L → List (Ln L)) → IO Unit) (k : String) (w : L → String) (ls : List L) (vec : Nat) (c : Simd.Fn → L → List (Ln L)) (sym : Simd.Fn → Nat → Option String := fun _ _ => none) : IO Unit := do
  for (f, g) in [("Tok", Simd.Fn.tok), ("LL", .ll), ("Off", .off), ("Ent", .ent)] do p s!"simd{f}Stats{k}" w ls (Simd.Count.lay vec (sym g)) (c g)
/-- Those that count the streams of a chunk. The first one lacks a block. -/
def records {L : Type} (p : String → (L → String) → List L → Lay → (L → List (Ln L)) → IO Unit) (k : String) (w : L → String) (ls : List L) (vec : Nat) (c : Simd.Part → L → List (Ln L)) : IO Unit := do
  for (f, g) in [("Tok", Simd.Part.tok), ("LL", .ll), ("Offc", .off), ("Esc", .esc)] do p s!"simdCount{f}{k}" w (ls.filter fun l => !(c g l).isEmpty) (Simd.Count.Record.lay vec) (c g)
/-- Any call of a SIMD loop: the listing depends only on which loop it is. -/
def call (flat delta : Bool) (nraw : Option Nat := none) : Simd.Call := ⟨0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, flat, delta, nraw⟩
end Minlz.Listing
