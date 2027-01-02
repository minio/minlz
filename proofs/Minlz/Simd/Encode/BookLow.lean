import Minlz.Simd.Encode.Give
/-! The block for an entry that is chosen, at the two fastest levels. -/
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
/-- For the two fastest levels, the entry for `x` is the one in the slots. -/
theorem book_low (ht : l.top = false) (bx : s.bx = x) (e : Encode.Ent src W.book x (s.g 7) (s.g 8)) (l1 : z.pos ≤ x) (hB : B ≤ x + 6) (hd : d < x + 6) (k : Goes l v a W src H z0 d) :
    Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .book) s := by
  have C := I.core; have M := C.mm
  core E, C
  have a4 := E.args.2.2.2; have x1 := e.fit; have x2 := e.six; have x3 := e.num
  have go : ∀ t : St, Same (.ax :: .dx :: .f1 :: held) s t → t.m = s.m → t.cx = x → t.bx = x + s.g 8 → t.r9 = s.g 7 → t.si = W.tlo → _ := fun t t1 t2 t3 t4 t5 t6 =>
    chosen_ok (d := d) (a := a) hb E t (I.on t1 (by rw [t2]; exact M)) t3 t4 (by rw [t5]; exact e) (fun _ => t6) l1 (by omega) (by omega) k
  cases l <;> first
  | (cases hb; done)
  | (cases ht; done)
  | (cv v <;> cases a <;>
    each_goal
      uc; ys; xj c
      · exact (go _ (by same) (by rfl) (by gm) (by gm) (by gm) (by gm)).1
      ys; xj c1
      · exact (go _ (by same) (by rfl) (by gm) (by gm) (by gm) (by gm)).1
      · exact .jmp ((go _ (by same) (by rfl) (by gm) (by gm) (by gm) (by gm)).2 (by dsimp only [nr, St.get]; gm) (by omega) (by omega)))
end
end Minlz.SimdEnc
