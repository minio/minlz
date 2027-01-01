import Minlz.Simd.Encode.Walk
import Minlz.Simd.Encode.Sites.Match
/-! A match at the offset for a repeat. Each CPU has its own file, because Lean keeps what it needs for a listing until the file ends. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Match)
open Minlz.Encode (at')
set_option maxHeartbeats 4000000

/-- The bytes behind `bx` are the same `rep` before. It begins at `cx`, once it is as long as it can be, and ends at `bx`. -/
def RepeatOk (a : Arch) : Prop :=
  ∀ {l : L} {v : V} {W : World} {src : Bytes} {H : Nat → Byte} {B : Nat} {z z0 : Streams} (E : Env W src H (ew l v) (size l v)) (s : St) (I : Walk l v W src H z0 z B s) (pos : z.pos ≤ s.bx ∧ 1 ≤ s.bx ∧ B ≤ s.bx + 2 ∧ s.bx + 8 ≤ src.length)
    (r : Rp src z.rep (s.bx + 1) (s.bx + 5))
    (k : ∀ u, Same (main) s u → u.m = s.m → (l.top = true → u.r9 = s.r9 ∧ u.r10 = s.r10) → s.bx + 5 ≤ u.bx → z.pos ≤ u.cx → u.cx ≤ s.bx + 1 → u.get l.rep = z.rep → Match src u.cx (u.bx - u.cx) z.rep →
      Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .ext_end_rep) u),
    Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .repeat) s
set_option hygiene false in
/-- The proof, the same text for both. -/
macro "repeat_proof" a:term:max : tactic => `(tactic|
  (intro l v W src H B z z0 E s I pos r k
   have C := I.core; have M := C.mm; have S := M.srcd E
   have dx := C.dx
   core E, C
   have r8 : (((W.slo + 1 : Nat) : Int) - s.f2) % W64 = z.rep := by omega
   have fin : ∀ t : St, Same main s t → t.m = s.m → (l.top = true → t.r9 = s.r9 ∧ t.r10 = s.r10) → t.bx = s.bx + 5 → z.pos ≤ t.cx → t.cx ≤ s.bx + 1 → t.get l.rep = z.rep → cand l t + z.rep = t.bx → z.rep ≤ t.cx →
       Rp src z.rep t.cx (s.bx + 5) → Run (code l v $a) W (Post l W src H (ew l v) (size l v) z0) (code l v $a (.ext .rep .start)) t := fun t t1 t2 t3 t4 t5 t6 t7 t8 t9 t10 => by
     have t1' := t1
     simp only [Same, St.get, and_true] at t1
     refine show Run _ W _ (code l v $a (.ext .rep .start)) t from ext_site (c := .rep) (by cases l <;> trivial) t (by rw [t2]; exact S) (by omega) (by omega) (by omega) t8 fun u p1 p2 p3 p4 p5 p6 _ => ?_
     have r8 : u.get l.rep = z.rep := p1.2.1.trans t7
     simp only [Same, St.get, off, and_true] at p1
     have e : code l v $a (Ext.to l .rep .x0) = code l v $a .ext_end_rep := by cases l <;> rfl
     rw [e]
     refine k u (by simp only [Same, St.get, and_true]; omega) (p2.trans t2) (fun h => ⟨(p3 h).1.trans (t3 h).1, (p3 h).2.1.trans (t3 h).2⟩) (by omega) (by omega) (by omega) r8 ?_
     have j := t10.join (t4 ▸ p6)
     exact j.mt (by omega) (by omega) (by omega) (by omega) p5
   cases l <;> cv v <;> dsimp only [ew, size] at E M <;>
   each_goal
     uc; xs
     refine .jmp (rback_site (o := z.rep) (y := s.bx + 5) trivial _ (by exact S) (by om) (by om) (by om) (by first | (intro e; cases e; done) | (intro _; dsimp only [cand] <;> omega)) (by dsimp only [cand'] <;> omega)
       (by exact r) fun u p1 p2 p3 p4 p5 p6 p7 => ?_)
     simp only [Same, St.get, and_true] at p1
     dsimp only at p1 p2 p4 p5 p6
     uc; xs
     exact .jmp (fin _ (by simp only [Same, St.get, and_true]; omega) p2 (by first | (intro e; cases e; done) | exact p3) (by om) (by om) (by om) (by dsimp only [L.rep, St.get]; omega) (by first | om | (dsimp only [cand] <;> omega)) (by om) (by exact p6))))
end Minlz.SimdEnc
