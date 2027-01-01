import Minlz.Simd.Encode.Seek
import Minlz.Simd.Encode.Probe
/-! Where there is no match right behind another: the search for an entry there. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Match)
open Minlz.Encode (at')
-- Lean's own `omega`, which takes less time for the goals here.
attribute [-tactic] Minlz.Near.omega
set_option maxHeartbeats 8000000
variable {l : L} {v : V} {a : Arch} {c : C} {W : World} {src : Bytes} {H : Nat → Byte} {B d : Nat} {z z0 : Streams}

/-- Where there is no match right behind another. -/
theorem nope_ok (ht : l.top = false) (hb : l.book = true) (E : Env W src H (ew l v) (size l v)) (s : St) (I : Walk l v W src H z0 z B s) {x : Nat} (bx : s.bx = x) (r13 : s.r13 < W64) (l1 : z.pos ≤ x)
    (hB : B ≤ x + 1) (le : x + 9 ≤ src.length) (k : Goes l v a W src H z0 x) : Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .post_none) s := by
  have C := I.core; have M := C.mm; have gv := I.bk hb
  core E, C
  have len := E.len; have small := E.small
  have looked : ∀ t : St, Same (.ax :: .dx :: .f1 :: held) s t → t.m = s.m → t.g 17 = x → Fine W src x t → Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .looked_none) t := fun t t1 t2 t3 t4 =>
    none_ok ht hb E t (I.on t1 (by rw [t2]; exact M)) t4 t3 l1 hB le k
  have seen : ∀ t : St, Same (.bx :: .ax :: .dx :: .f1 :: held) s t → t.m = s.m → t.g 17 = x → t.g 8 = 0 → t.r9 < 65536 → Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a (.look .none .start)) t :=
    fun t t1 t2 t3 t4 t5 => by
      simp only [Same, St.get, and_true] at t1
      refine look_ok (p := .none) (x := x) (by cases l <;> first | (cases hb; done) | (cases ht; done) | trivial) E t (z := z) (B := B) (by rw [t2]; exact M) gv (by omega) (by dsimp only [P.pos, St.get]; omega) (by omega)
        (by cases l <;> first | (cases hb; done) | (cases ht; done) | exact t5) (.inl t4) fun u u1 u2 u3 => ?_
      have u1 : Same looks t u := by cases l <;> first | (cases hb; done) | (cases ht; done) | exact u1
      simp only [Same, St.get, looks, and_true] at u1
      exact looked u (by simp only [Same, St.get, and_true]; simp only [u1, t1, and_self]) (u2.trans t2) (by omega) u3
  cases l <;> first
  | (cases hb; done)
  | (cases ht; done)
  | (cv v <;> cases a <;>
    each_goal
      uc; xw; xj c
      · exact looked _ (by same) rfl (by gm) (.inl (by gm))
      ys
      exact .jmp (seen _ (by same) rfl (by gm) (by gm) (by gm)))
end Minlz.SimdEnc
