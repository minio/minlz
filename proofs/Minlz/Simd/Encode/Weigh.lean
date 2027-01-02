import Minlz.Simd.Encode.Book
import Minlz.Simd.Encode.Look
/-! A match or an entry: once the end of a match is known, the encoder looks for an entry where it begins, and takes what saves more. Both are right. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Match)
open Minlz.Encode (at')
-- Lean's own `omega`, which takes less time for the goals here.
attribute [-tactic] Minlz.Near.omega
set_option maxHeartbeats 8000000
variable {l : L} {v : V} {a : Arch} {c : C} {W : World} {src : Bytes} {H : Nat → Byte} {B d : Nat} {z z0 : Streams}

/-- The blocks behind a match. -/
@[reducible] def C.look : C → P | .post => .post | _ => .copy
@[reducible] def C.weigh : L → C → SimdEnc.Lab | _, .post => .looked_post | l, _ => if l.top then .looked_copy2 else .looked_copy
@[reducible] def C.lose : C → SimdEnc.Lab | .post => .lose_post | _ => .lose_copy
@[reducible] def C.gain : C → SimdEnc.Lab | .post => .gain_post | _ => .gain_copy
@[reducible] def C.closed : C → SimdEnc.Lab | .post => .closed_post | _ => .closed_copy
set_option hygiene false in
/-- A goal for each level with a phrase book, and for a match and one right behind another. For a size `zz`, `zt` is what is known of it. -/
macro "booked" t:tacticSeq : tactic => `(tactic| (rcases l with _ | _ | _ | _ | _ | _ | _ | _ | zz | zz <;> first
  | (cases hb; done)
  | (cases c <;> first | exact h.elim | exact absurd rfl hr | ((first | have zt := zz.fit.2.2.2 | skip); cv v <;> cases a <;> ($t)))))
/-- The registers with the tables. -/
macro "tb" : tactic => `(tactic| first | gm | (refine ⟨?_, ?_⟩ <;> gm))

/-- What saves more. -/
theorem weigh_ok (hb : l.book = true) (h : Here l c) (hr : c ≠ .rep) (E : Env W src H (ew l v) (size l v)) (s : St) (I : Walk l v W src H z0 z B s) {x : Nat} (f : Fine W src x s) (g17 : s.g 17 = x)
    (le : x ≤ s.bx) (l1 : z.pos ≤ x) (hB : s.g 8 ≠ 0 → B ≤ x + 6 ∧ d < x + 6) (k : Goes l v a W src H z0 d)
    (lose : ∀ t, Same (.bx :: .r12 :: .ax :: .dx :: .f1 :: held) s t → t.m = s.m → t.cx = x → t.r8 = s.g 10 → Tabs l v W t → Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a c.closed) t) :
    Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a (c.weigh l)) s := by
  have C := I.core; have M := C.mm
  core E, C
  have a4 := E.args.2.2.2; have e7 := E.tab
  have or8 : s.g 10 ||| 8 ≠ 0 := by
    intro e; have : (s.g 10 ||| 8).testBit 3 = false := by rw [e]; exact Nat.zero_testBit 3
    rw [Nat.testBit_or, show Nat.testBit 8 3 = true by decide, Bool.or_true] at this; cases this
  have lose' : ∀ t : St, Same (.bx :: .r12 :: .ax :: .dx :: .f1 :: .g 10 :: .g 17 :: held) s t → t.m = s.m → Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a c.lose) t := fun t t1 t2 => by
    simp only [Same, St.get, and_true] at t1
    booked
      dsimp only [ew, size, second, Tabs] at e7 lose
      uc; ys
      exact .jmp (lose _ (by simp only [Same, St.get, and_true]; (try gs); omega) t2 (by gm) (by gm) (by tb))
  have gain : ∀ t : St, Same (.bx :: .r12 :: .ax :: .dx :: .f1 :: .g 7 :: .g 8 :: .g 10 :: .g 17 :: held) s t → t.m = s.m → s.g 8 ≠ 0 → Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a c.gain) t := fun t t1 t2 t3 => by
    have I' := I.on (u := t) t1.sub (by rw [t2]; exact M)
    have e := f.resolve_left t3
    have ⟨b1, b2⟩ := hB t3
    simp only [Same, St.get, and_true] at t1
    booked
      uc; ys; xj c1
      · exact lose' _ (by simp only [Same, St.get, and_true]; (try gs); omega) t2
      ys
      exact .jmp (book_ok rfl E _ (I'.on (by same) I'.core.mm) (by gm) (by dsimp only; rw [show t.g 7 = s.g 7 by omega, show t.g 8 = s.g 8 by omega]; exact e) l1 b1 b2 k)
  booked
    uc; yf; xj c1
    · exact lose' _ (by same) rfl
    have e := (f.resolve_left c1).num
    yf; xj c2
    · exact gain _ (by same) rfl c1
    yf
    exact .jmp (gain _ (by same) rfl c1)
end Minlz.SimdEnc
