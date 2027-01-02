import Minlz.Simd.Encode.Book
import Minlz.Simd.Encode.Look
/-! Behind the search for an entry where there is no match, for the two fastest levels. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Match)
open Minlz.Encode (at')
-- Lean's own `omega`, which takes less time for the goals here.
attribute [-tactic] Minlz.Near.omega
set_option maxHeartbeats 8000000
variable {l : L} {v : V} {a : Arch} {W : World} {Q : St → Prop} {src : Bytes} {H : Nat → Byte} {w N B d : Nat} {z z0 : Streams}

theorem seek_ok (ht : l.top = false) (hb : l.book = true) (E : Env W src H (ew l v) (size l v)) (s : St) (I : Walk l v W src H z0 z B s) {x : Nat} (f : Fine W src x s) (g17 : s.g 17 = x) (l1 : z.pos ≤ x)
    (hB : B ≤ x + 3) (r8 : x + 4 ≤ s.r8 ∧ s.r8 + 8 ≤ src.length) (k : Goes l v a W src H z0 x) : Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .looked_search) s := by
  have C := I.core; have M := C.mm; have gv := I.bk hb
  core E, C
  have a4 := E.args.2.2.2; have dx := C.dx
  have lose : ∀ t : St, Same (.ax :: .dx :: .r8 :: .f1 :: .g 17 :: held) s t → t.m = s.m → Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .lose_search) t := fun t t1 t2 => by
    have I' := I.on (u := t) t1.sub (by rw [t2]; exact M)
    have M := I'.core.mm; have ax' := I'.core.ax
    simp only [Same, St.get, and_true] at t1
    cases l <;> first
    | (cases hb; done)
    | (cases ht; done)
    | (cv v <;> cases a <;>
      each_goal
        dsimp only [ew, size] at E M
        uc; xw
        exact .jmp (k.search _ B z ⟨I'.on (by same) M, by gm, ⟨by gm, by gm, by gm, by gm⟩, by (try dsimp only); congr 1; omega⟩ (by gm)))
  cases l <;> first
  | (cases hb; done)
  | (cases ht; done)
  | (cv v <;> cases a <;>
    each_goal
      uc; ys; xj c
      · exact lose _ (by same) rfl
      ys; xj c1
      · exact lose _ (by same) rfl
      have e := f.resolve_left c
      ys
      exact .jmp (book_ok rfl E _ (I.on (by same) M) (by gm) (by exact e) l1 (by omega) (by omega) k))
theorem none_ok (ht : l.top = false) (hb : l.book = true) (E : Env W src H (ew l v) (size l v)) (s : St) (I : Walk l v W src H z0 z B s) {x : Nat} (f : Fine W src x s) (g17 : s.g 17 = x) (l1 : z.pos ≤ x)
    (hB : B ≤ x + 1) (le : x + 9 ≤ src.length) (k : Goes l v a W src H z0 x) : Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .looked_none) s := by
  have C := I.core; have M := C.mm; have gv := I.bk hb
  core E, C
  have a4 := E.args.2.2.2; have dx := C.dx
  have lose : ∀ t : St, Same (.ax :: .dx :: .f1 :: .g 17 :: held) s t → t.m = s.m → Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .lose_none) t := fun t t1 t2 => by
    have I' := I.on (u := t) t1.sub (by rw [t2]; exact M)
    have M := I'.core.mm; have ax' := I'.core.ax
    simp only [Same, St.get, and_true] at t1
    cases l <;> first
    | (cases hb; done)
    | (cases ht; done)
    | (cv v <;> cases a <;>
      each_goal
        dsimp only [ew, size] at E M
        uc; xw
        exact .jmp (k.search _ B z ⟨I'.on (by same) M, by gm, ⟨by gm, by gm, by gm, by gm⟩, by (try dsimp only); congr 1; omega⟩ (by gm)))
  cases l <;> first
  | (cases hb; done)
  | (cases ht; done)
  | (cv v <;> cases a <;>
    each_goal
      uc; ys; xj c
      · exact lose _ (by same) rfl
      ys; xj c1
      · exact lose _ (by same) rfl
      have e := f.resolve_left c
      ys
      exact .jmp (book_ok rfl E _ (I.on (by same) M) (by gm) (by exact e) l1 (by omega) (by omega) k))
end Minlz.SimdEnc
