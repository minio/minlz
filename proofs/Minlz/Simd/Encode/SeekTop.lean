import Minlz.Simd.Encode.Probe
import Minlz.Simd.Encode.Book
/-! Behind the search for an entry where there is no match, for the highest levels, which have two numbers for each position. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Match)
open Minlz.Encode (at')
-- Lean's own `omega`, which takes less time for the goals here.
attribute [-tactic] Minlz.Near.omega
set_option maxHeartbeats 8000000
variable {l : L} {v : V} {a : Arch} {W : World} {Q : St → Prop} {src : Bytes} {H : Nat → Byte} {w N B d : Nat} {z z0 : Streams}

set_option hygiene false in
macro "highs" t:tacticSeq : tactic => `(tactic| (rcases l with _ | _ | _ | _ | _ | _ | _ | _ | zz | zz <;> first
  | (cases hb; done)
  | (cases ht; done)
  | ((first | have zt := zz.fit.2.2.2 | skip); cv v <;> cases a <;> ($t))))
theorem seek_top (ht : l.top = true) (hb : l.book = true) (E : Env W src H (ew l v) (size l v)) (s : St) (I : Walk l v W src H z0 z B s) {x : Nat} (f : Fine W src x s) (g17 : s.g 17 = x) (l1 : z.pos ≤ x)
    (r12 : x + 1 ≤ s.r12 ∧ B ≤ x + 1 ∧ s.r12 + 8 ≤ src.length) (k : Goes l v a W src H z0 x) : Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .looked_search2) s := by
  have C := I.core; have M := C.mm; have gv := I.bk hb
  core E, C
  have a4 := E.args.2.2.2; have dx := C.dx; have e7 := E.tab
  have lose : ∀ t : St, Same (.ax :: .dx :: .r12 :: .f1 :: .g 17 :: held) s t → t.m = s.m → Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .lose_search) t := fun t t1 t2 => by
    have I' := I.on (u := t) t1.sub (by rw [t2]; exact M)
    have M := I'.core.mm; have ax' := I'.core.ax
    simp only [Same, St.get, and_true] at t1
    highs
      dsimp only [ew, size] at E M e7
      uc; xw
      exact .jmp (k.search _ B z ⟨I'.on (by same) M, by dsimp only [Tabs, second]; exact ⟨by gm, by gm⟩, ⟨by gm, by gm, by gm, by gm⟩, by (try dsimp only); congr 1; omega⟩ (by gm))
  highs
    uc; ys; xj c
    · exact lose _ (by same) rfl
    ys; xj c1
    · exact lose _ (by same) rfl
    have e := f.resolve_left c
    ys
    exact .jmp (book_ok rfl E _ (I.on (by same) M) (by gm) (by exact e) l1 (by omega) (by omega) k)
/-- Behind the first of the two. -/
theorem look2_ok (ht : l.top = true) (hb : l.book = true) (E : Env W src H (ew l v) (size l v)) (s : St) (I : Walk l v W src H z0 z B s) {x : Nat} (f : Fine W src x s) (g17 : s.g 17 = x) (bx : s.bx = x) (g14 : s.g 14 < W64) (l1 : z.pos ≤ x)
    (r12 : x + 1 ≤ s.r12 ∧ B ≤ x + 1 ∧ s.r12 + 8 ≤ src.length) (k : Goes l v a W src H z0 x) : Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .looked_search) s := by
  have C := I.core; have M := C.mm; have gv := I.bk hb
  core E, C
  have len := E.len
  have last : ∀ t : St, Same (.r12 :: .g 7 :: .g 8 :: .g 17 :: .ax :: .dx :: .f1 :: held) s t → t.m = s.m → Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .looked_search2) t := fun t t1 t2 => by
    have I' := I.on (u := t) t1.sub (by rw [t2]; exact M)
    simp only [Same, St.get, and_true] at t1
    exact seek_top ht hb E t I' (by unfold Fine at f ⊢; rw [show t.g 7 = s.g 7 by omega, show t.g 8 = s.g 8 by omega]; exact f) (by omega) l1 (by omega) k
  have seen : ∀ t : St, Same (.bx :: .r12 :: .g 7 :: .g 8 :: .g 17 :: .ax :: .dx :: .f1 :: held) s t → t.m = s.m → t.cx < 65536 → Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a (.look .search2 .start)) t := fun t t1 t2 t3 => by
    simp only [Same, St.get, and_true] at t1
    refine look_ok (p := .search2) (x := x) (by cases l <;> first | (cases hb; done) | (cases ht; done) | trivial) E t (z := z) (B := B) (by rw [t2]; exact M) gv (by omega) (by dsimp only [P.pos, St.get]; omega) (by omega)
      (by cases l <;> first | (cases hb; done) | (cases ht; done) | exact t3) (by unfold Fine at f ⊢; rw [show t.g 7 = s.g 7 by omega, show t.g 8 = s.g 8 by omega]; exact f) fun u u1 u2 u3 => ?_
    simp only [Same, St.get, P.more, looks, List.cons_append, List.nil_append, and_true] at u1
    have I' := I.on (u := u) (by simp only [Same, St.get, and_true]; simp only [u1, t1, and_self]) (by rw [u2, t2]; exact M)
    exact seek_top ht hb E u I' u3 (by omega) l1 (by omega) k
  highs
    dsimp only [ew, size] at E M
    uc; xw; xj c
    · exact last _ (by same) rfl
    ys
    exact .jmp (seen _ (by same) rfl (by gm))
end Minlz.SimdEnc
