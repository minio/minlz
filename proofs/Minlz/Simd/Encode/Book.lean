import Minlz.Simd.Encode.BookLow
/-! The block for an entry that is chosen, at the highest levels, and for all of them. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Match)
open Minlz.Encode (at')
set_option maxHeartbeats 8000000
-- One proof at a time: together they need more than 4 GB of memory.
set_option Elab.async false
variable {l : L} {v : V} {a : Arch} {W : World} {src : Bytes} {H : Nat → Byte} {w N B d : Nat} {z z0 : Streams}

section
variable (hb : l.book = true) (E : Env W src H (ew l v) (size l v)) (s : St) (I : Walk l v W src H z0 z B s) {x n : Nat}
include hb E I
/-- The highest levels put positions inside the entry into their tables first. -/
theorem indexed_ok (ht : l.top = true) (cx : s.cx = x) (bx : s.bx = x + n) (e : Encode.Ent src W.book x (s.g 7) n) (l1 : z.pos ≤ x) (hB : B ≤ x + n) (hd : d < x + n) (k : Goes l v a W src H z0 d) :
    Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .indexed_ent) s := by
  have C := I.core; have M := C.mm
  core E, C
  have x1 := e.fit; have x3 := e.num
  have go : ∀ t : St, Same (.ax :: .dx :: .f1 :: held) s t → t.m = s.m → t.cx = x → t.bx = x + n → t.r9 = s.g 7 → _ := fun t t1 t2 t3 t4 t5 =>
    chosen_ok (d := d) (a := a) hb E t (I.on t1 (by rw [t2]; exact M)) t3 t4 (by rw [t5]; exact e) (fun h => nomatch ht.symm.trans h) l1 (by omega) (by omega) k
  cases l <;> first
  | (cases hb; done)
  | (cases ht; done)
  | (cv v <;> cases a <;>
    each_goal
      uc; ys; xj c
      · exact (go _ (by same) (by rfl) (by gm) (by gm) (by gm)).1
      ys; xj c1
      · exact (go _ (by same) (by rfl) (by gm) (by gm) (by gm)).1
      · exact .jmp ((go _ (by same) (by rfl) (by gm) (by gm) (by gm)).2 (by dsimp only [nr, St.get]; gm) (by omega) (by omega)))
end
theorem index_ent (hb : l.book = true) (ht : l.top = true) (E : Env W src H (ew l v) (size l v)) (s : St) (I : Walk l v W src H z0 z B s) (r9 : s.r9 = W.tlo) {x n : Nat} (cx : s.cx = x) (bx : s.bx = x + n)
    (e : Encode.Ent src W.book x (s.g 7) n) (l1 : z.pos ≤ x) (hB : B ≤ x + n) (hd : d < x + n) (h : s.r11 ≤ s.r10 ∧ s.r12 + 2 ≤ s.bx ∧ s.bx + 8 ≤ src.length ∧ s.r10 ≤ s.bx + 2) (k : Goes l v a W src H z0 d) :
    Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .index_loop_ent) s := by
  generalize hj : s.bx + 2 - s.r10 = j
  induction j using Nat.strongRecOn generalizing s B with
  | _ j ih =>
  have C := I.core; have M := C.mm.up hB; have R := C.room
  core E, C
  have e7 := E.tab
  rcases l with _ | _ | _ | _ | _ | _ | _ | _ | zz | zz <;> first
  | (cases hb; done)
  | (cases ht; done)
  | ((first | have zf := zz.fit | skip); cv v <;> cases a <;> dsimp only [ew, size] at E M e7 <;>
    each_goal
      uc; xs; xi c
      · exact indexed_ok rfl E _ (I.on (by same) C.mm) rfl (by exact cx) (by exact bx) (by exact e) l1 hB hd k
      have c : s.r10 < s.r12 := by omega
      xq
      exact .jmp (ih _ (by om) _ (I.on (by same) M) (by exact r9) (by exact cx) (by exact bx) (by exact e) (by om) (by dsimp only; omega) rfl))
theorem book_top (hb : l.book = true) (ht : l.top = true) (E : Env W src H (ew l v) (size l v)) (s : St) (I : Walk l v W src H z0 z B s) {x : Nat} (bx : s.bx = x) (e : Encode.Ent src W.book x (s.g 7) (s.g 8))
    (l1 : z.pos ≤ x) (hB : B ≤ x + 6) (hd : d < x + 6) (k : Goes l v a W src H z0 d) : Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .book) s := by
  have C := I.core; have x1 := e.fit; have x2 := e.six; have x3 := e.num
  have M := C.mm.up (show B ≤ x + s.g 8 by omega); have R := C.room; have dx := C.dx
  core E, C
  have a4 := E.args.2.2.2; have e7 := E.tab
  rcases l with _ | _ | _ | _ | _ | _ | _ | _ | zz | zz <;> first
  | (cases hb; done)
  | (cases ht; done)
  | ((first | have zf := zz.fit | skip); (first | have zt := zf.2.2.2 | skip); cv v <;> cases a <;> dsimp only [ew, size] at E M e7 <;>
    each_goal
      uc; xq; xi c
      · exact indexed_ok rfl E _ (I.on (by same) M) rfl (by exact bx) (by om) (by exact e) l1 (Nat.le_refl _) (by omega) k
      xq
      exact .jmp (index_ent (n := s.g 8) rfl rfl E _ (I.on (by same) M) (by exact a4) (by exact bx) (by om) (by exact e) l1 (by omega) (by omega) (by dsimp only; omega) k))
/-- **The entry for `x` in the slots is what comes next.** -/
theorem book_ok (hb : l.book = true) (E : Env W src H (ew l v) (size l v)) (s : St) (I : Walk l v W src H z0 z B s) {x : Nat} (bx : s.bx = x) (e : Encode.Ent src W.book x (s.g 7) (s.g 8))
    (l1 : z.pos ≤ x) (hB : B ≤ x + 6) (hd : d < x + 6) (k : Goes l v a W src H z0 d) : Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .book) s := by
  cases ht : l.top
  · exact book_low hb E s I ht bx e l1 hB hd k
  · exact book_top hb ht E s I bx e l1 hB hd k
end Minlz.SimdEnc
