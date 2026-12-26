import Minlz.Simd.Encode.Code
/-! Where the encoders of SIMD blocks have the copies of the routines, and what in them depends on the level. -/
namespace Minlz.SimdEnc
open Minlz.Asm
/-- Whether it looks for entries of a phrase book. -/
@[reducible] def L.book : L → Bool | .pfast | .pmid | .pbetter | .pdmid _ | .pdbetter _ => true | _ => false
/-- Whether it is one of those that have a second table, and never look for a match right behind another. -/
@[reducible] def L.top : L → Bool | .better | .dbetter _ | .pbetter | .pdbetter _ => true | _ => false
/-- The highest levels never look for a match right behind another. -/
@[reducible] def Here : L → C → Prop | _, .ent => False | .better, .post | .dbetter _, .post | .pbetter, .post | .pdbetter _, .post => False | _, _ => True
macro "at_all" h:ident l:ident v:ident a:ident c:ident : tactic => `(tactic| (cases $l:ident <;> cases $c:ident <;> first | exact ($h).elim | (cases $v:ident <;> cases $a:ident <;> emb2)))
section
variable {l : L} {v : V} {a : Arch} {c : C}
theorem Ext.at (h : Here l c) : Emb2 (Ext.code (Ext.sh l c) a) (SimdEnc.code l v a) (Ext.to l c) (Ext.ren l c a) Ext.ex := by at_all h l v a c
theorem Fits.at (h : Here l c) : Emb2 (Fits.code (Fits.sh l c) a) (SimdEnc.code l v a) (Fits.to l c) (Fits.ren l c a) Fits.ex := by at_all h l v a c
theorem Mtch.at (h : Here l c) : Emb2 (Mtch.code (Mtch.sh l c) a) (SimdEnc.code l v a) (Mtch.to l c) (Mtch.ren l c a) Mtch.ex := by at_all h l v a c
/-- Where the others are. -/
@[reducible] def Offs.In : L → C → Prop | _, .rep | _, .ent => False | .better, .post | .dbetter _, .post | .pbetter, .post | .pdbetter _, .post => False | _, _ => True
@[reducible] def Lits.In : L → C → Prop
  | _, .post => False | .pfast, .ent | .pmid, .ent | .pbetter, .ent | .pdmid _, .ent | .pdbetter _, .ent => True | _, .ent => False | _, _ => True
@[reducible] def MBack.In : L → C → Prop | .fast, _ | .pfast, _ => False | _, .copy => True | _, _ => False
@[reducible] def RBack.In : L → C → Prop | _, .rep => True | _, _ => False
theorem Offs.at (h : Offs.In l c) : Emb2 (Offs.code (Offs.sh l c) a) (SimdEnc.code l v a) (Offs.to l c) (Offs.ren l c a) Offs.ex := by at_all h l v a c
theorem Lits.at (h : Lits.In l c) : Emb2 (Lits.code (Lits.sh l c) a) (SimdEnc.code l v a) (Lits.to l c) (Lits.ren l c a) Lits.ex := by at_all h l v a c
theorem MBack.at (h : MBack.In l c) : Emb2 (MBack.code (MBack.sh l c) a) (SimdEnc.code l v a) (MBack.to l c) (MBack.ren l c a) MBack.ex := by at_all h l v a c
theorem RBack.at (h : RBack.In l c) : Emb2 (RBack.code (RBack.sh l c) a) (SimdEnc.code l v a) (RBack.to l c) (RBack.ren l c a) RBack.ex := by at_all h l v a c
end

/-! ### The levels -/
/-- Whether a level takes matches that overlap. -/
@[reducible] def L.any : L → Bool | .fast | .pfast => false | _ => true
/-- How many bytes an entry of its tables has. -/
@[reducible] def ew : L → V → Nat | .dmid _, _ | .dbetter _, _ | .pdmid _, _ | .pdbetter _, _ => 4 | _, .w4 => 4 | _, .w2 => 2
/-- How many entries the table has for blocks of a size, if there is a dictionary, or the two tables. -/
@[reducible] def Z.n : Z → Nat | .k64 => 8192 | .k16 => 4096 | .k4 => 1024 | .k1 => 512
@[reducible] def Z.n1 : Z → Nat | .k64 => 65536 | .k16 => 32768 | .k4 => 8192 | .k1 => 4096
@[reducible] def Z.n2 : Z → Nat | .k64 => 8192 | .k16 => 4096 | .k4 => 2048 | .k1 => 512
theorem Z.fit (z : Z) : W64 ≤ z.n * 2 ^ z.hash ∧ W64 ≤ z.n1 * 2 ^ z.hash1 ∧ W64 ≤ z.n2 * 2 ^ z.hash2 ∧ z.tab2 = 4 * z.n1 := by cases z <;> decide
/-- How many entries there are. The highest levels have two tables, the second right behind the first. -/
@[reducible] def size : L → V → Nat
  | .fast, _ | .pfast, _ => 8192 | .mid, .w4 | .pmid, .w4 => 32768 | .mid, .w2 | .pmid, .w2 => 16384 | .better, .w4 | .pbetter, .w4 => 147456 | .better, .w2 | .pbetter, .w2 => 73728
  | .dmid z, _ | .pdmid z, _ => z.n | .dbetter z, _ | .pdbetter z, _ => z.n1 + z.n2
/-- Where the second table is, behind the first. -/
@[reducible] def second : L → V → Nat | .dbetter z, _ | .pdbetter z, _ => z.tab2 | _, .w4 => 524288 | _, .w2 => 131072
/-- The arguments that point to the tables of a dictionary, and the one with how many entries each of them has. -/
@[reducible] def L.books : L → List Nat | .dmid _ | .pdmid _ => [5] | .dbetter _ | .pdbetter _ => [7, 10] | _ => []
/-- The slot with the shift for a hash into them. With a phrase book, slot 6 counts the entries. -/
@[reducible] def L.shift : L → Fin 26 | .pdmid _ | .pdbetter _ => 19 | _ => 6
@[reducible] def L.blen : L → Nat | .dbetter _ | .pdbetter _ => 8 | _ => 6
/-- The registers that a level has the offset, the number of literals, the length of the match, and the token in, for an operation. An entry has its number instead of an offset and a length. -/
@[reducible] def L.rep : L → R | .dbetter _ | .pbetter | .pdbetter _ => .r12 | _ => .r8
@[reducible] def off (l : L) : C → R | .rep => l.rep | .ent => .r9 | _ => .r8
@[reducible] def nr : L → C → R | .dmid _, .copy => .r10 | .dbetter _, .rep => .r11 | .pbetter, .ent | .pdbetter _, .ent => .r10 | _, .ent => .r8 | _, _ => .r9
@[reducible] def ln : L → C → R
  | _, .ent => .r9
  | .dmid _, .copy | .pfast, .copy | .pmid, .copy | .pdmid _, .copy | .pfast, .rep | .pmid, .rep | .pdmid _, .rep => .r11
  | .dbetter _, .rep | .fast, .post | .mid, .post | .pfast, .post | .pmid, .post | .pdmid _, .post => .r9 | _, _ => .r10
/-- The register that says whether there are literals, behind them. -/
@[reducible] def fl : L → C → R | .dmid _, .copy => .r9 | .dbetter _, .copy => .r11 | .dbetter _, .rep => .r10 | _, _ => .cx
@[reducible] def tk : L → C → R | .dmid _, _ => .r9 | .dbetter _, _ => .r11 | .pbetter, .rep | .pdbetter _, .rep => .r9 | _, _ => .cx
end Minlz.SimdEnc
