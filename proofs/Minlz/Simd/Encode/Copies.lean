import Minlz.Simd.Encode.Code
/-! Where the encoders of SIMD blocks have the copies of the routines. -/
namespace Minlz.SimdEnc
open Minlz.Asm
/-- The highest level never looks for a match right behind another. -/
@[reducible] def Here : L → C → Prop | .better, .post => False | _, _ => True
macro "at_all" h:ident l:ident v:ident a:ident c:ident : tactic => `(tactic| (cases $l:ident <;> cases $c:ident <;> first | exact ($h).elim | (cases $v:ident <;> cases $a:ident <;> emb2)))
section
variable {l : L} {v : V} {a : Arch} {c : C}
theorem Ext.at (h : Here l c) : Emb2 (Ext.code (Ext.sh l c) a) (SimdEnc.code l v a) (Ext.to l c) (Ext.ren l c a) Ext.ex := by at_all h l v a c
theorem Fits.at (h : Here l c) : Emb2 (Fits.code (Fits.sh l c) a) (SimdEnc.code l v a) (Fits.to l c) (Fits.ren l c a) Fits.ex := by at_all h l v a c
theorem Mtch.at (h : Here l c) : Emb2 (Mtch.code (Mtch.sh l c) a) (SimdEnc.code l v a) (Mtch.to l c) (Mtch.ren l c a) Mtch.ex := by at_all h l v a c
/-- Where the others are. -/
@[reducible] def Offs.In : L → C → Prop | _, .rep => False | .better, .post => False | _, _ => True
@[reducible] def Lits.In : L → C → Prop | _, .post => False | _, _ => True
@[reducible] def MBack.In : L → C → Prop | .fast, _ => False | _, .copy => True | _, _ => False
@[reducible] def RBack.In : L → C → Prop | _, .rep => True | _, _ => False
theorem Offs.at (h : Offs.In l c) : Emb2 (Offs.code (Offs.sh l c) a) (SimdEnc.code l v a) (Offs.to l c) (Offs.ren l c a) Offs.ex := by at_all h l v a c
theorem Lits.at (h : Lits.In l c) : Emb2 (Lits.code (Lits.sh l c) a) (SimdEnc.code l v a) (Lits.to l c) (Lits.ren l c a) Lits.ex := by at_all h l v a c
theorem MBack.at (h : MBack.In l c) : Emb2 (MBack.code (MBack.sh l c) a) (SimdEnc.code l v a) (MBack.to l c) (MBack.ren l c a) MBack.ex := by at_all h l v a c
theorem RBack.at (h : RBack.In l c) : Emb2 (RBack.code (RBack.sh l c) a) (SimdEnc.code l v a) (RBack.to l c) (RBack.ren l c a) RBack.ex := by at_all h l v a c
end
end Minlz.SimdEnc
