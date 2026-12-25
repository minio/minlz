import Minlz.Simd.AVX512.Literals
/-! The copies of the loops with AVX-512: from the literals to the match, and the offset that it is copied with. -/
namespace Minlz.Simd.AVX512
open Minlz.Asm Minlz.AMD64
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {q : Par} {W : World} {m0 m : Nat → Byte} {Q : St → Prop} {p : Pos} {f d mn cl : Bool} {e : Esc} {ρ : Bool} {F : Pos} {x o t X r off : Nat} {s : St}

/-- On to the next operation. -/
@[reducible] def stepI (d cl : Bool) : L := [.i (.add .q .di .di (.r (MR d))), .i (.inc .q (XR d)), .i (.cmp .q (XR d) (.r .ax)), .jcc .b (cq cl .loop), .jmp .bend]
/-- After the first 32 bytes of a match, in the loops where the token has its length. -/
@[reducible] def checkI (d cl : Bool) : Esc → L | .few => [.i (.cmp .q (MR d) (.i 33)), .jcc .e (cq cl .long), .jmp (cq cl .next)] | _ => stepI d cl
/-- The first 32 bytes of a match, or 64. -/
@[reducible] def copyI (f d cl : Bool) (e : Esc) : L :=
  if many e then .i (.avx (.lda 2 (MR d) (XR d) .x2 448)) :: .i (.cmp .q (OR d true) (.r (MR d))) :: .jcc .b (cq cl .slow) ::
    mvI 64 (a2 .cx (BR d true)) (a2 .cx .di) [.i (.cmp .q (MR d) (.i 64)), .jcc .a (cq cl .long), .jmp (cq cl .next)]
  else (if f && d then [] else [.i (.shr .q (MR d) (MR d) 2)]) ++
    if f then mvI 32 (a2 .cx (BR d false)) (a2 .cx .di) (checkI d cl e) else .i (.cmp .q (OR d false) (.r (MR d))) :: .jcc .b (cq cl .pattern) :: mvI 32 (a2 .cx (BR d false)) (a2 .cx .di) [.jmp (cq cl .check)]
@[reducible] def matI (f d cl : Bool) (e : Esc) : L := .i (.mov .q (BR d (many e)) (.r .di)) :: .i (.subs (BR d (many e)) (BR d (many e)) (.r (OR d (many e)))) :: copyI f d cl e
/-- To the match, with the offset, which is not more than there is to copy from. -/
@[reducible] def clampI (f d cl : Bool) (e : Esc) : L := if cl then [.i (.cmp .q (OR d (many e)) (.r .di)), .jcc .a .c_clamp, .jmp .c_clamped] else matI f d cl e
/-- Over the literals. -/
@[reducible] def litbackI (f d cl : Bool) (e : Esc) : L := .i (.add .q .di .di (.r (LR d (many e)))) :: .i (.add .q .dx .dx (.r (LR d (many e)))) ::
  ((if d then [.i (.mov .q .si (.r .r10))] else []) ++
    if f && d then [.i (.shr .q .r9 .r9 2), .i (.cmp .q .r10 (.r .r9)), .jcc .b (cq cl .raise), .jmp (cq cl .raised)] else clampI f d cl e)

set_option maxRecDepth 20000 in
theorem code_litback : ∀ ρ f d cl e, e ≠ .no → code ρ f d e (cq cl .litback) = litbackI f d cl e := by
  intro ρ f d cl e h; cases ρ <;> cases e <;> cases f <;> cases d <;> cases cl <;> first | rfl | exact absurd rfl h
theorem code_clamp : ∀ ρ f d e, code ρ f d e .c_clamped = matI f d true e ∧ code ρ f d e .c_clamp = [.i (.mov .q (OR d (many e)) (.r .di)), .jmp .c_clamped] := by
  intro ρ f d e; cases ρ <;> cases e <;> cases f <;> cases d <;> exact ⟨rfl, rfl⟩
theorem code_raise : ∀ ρ cl e, code ρ true true e (cq cl .raised) = clampI true true cl e ∧ code ρ true true e (cq cl .raiseml) = [.i (.mov .q .r10 (.r .r9)), .jmp (cq cl .raised)] ∧
    code ρ true true e (cq cl .raise) = [.i (.cmp .q .r9 (.i 33)), .jcc .ne (cq cl .raiseml), .i (.cmp .q .r10 (.i 32)), .jcc .ae (cq cl .raised), .i (.mov .q .r10 (.i 32)), .jmp (cq cl .raised)] := by
  intro ρ cl e; cases ρ <;> cases e <;> cases cl <;> exact ⟨rfl, rfl, rfl⟩

/-- `MR` before the match: the token, or what the loops that raise the offset have made of it, but nothing where there are many escapes. -/
@[reducible] def tokv (f d : Bool) (t : Nat) : Nat := if f && d then t / 4 else t
theorem clamp_ok {D L S v : Nat} (R : RgS d (many e) q L D S X s) (hr : r = min o D) (ncl : cl = false → o ≤ D) (or : s.get (OR d (many e)) = o)
    (mr : many e = false → s.get (MR d) = v)
    (g : ∀ u, RgS d (many e) q L D S X u → u.get (OR d (many e)) = r → (many e = false → u.get (MR d) = v) → u.m = s.m → Asm.Run (code ρ f d e) W Q (matI f d cl e) u) :
    Asm.Run (code ρ f d e) W Q (clampI f d cl e) s := by
  cases cl with
  | false => exact g s R (by rw [hr, or]; have := ncl rfl; omega) mr rfl
  | true =>
    have di := R.di
    simp only [clampI, ite_true]
    generalize hmn : many e = mn at *
    cases d <;> cases mn <;>
    · rn
      x1; xj h
      · rw [(code_clamp ρ f _ e).2, hmn]
        x1
        refine .jmp ?_
        rw [(code_clamp ρ f _ e).1]
        exact g _ R (by og) mr rfl
      · refine .jmp ?_
        rw [(code_clamp ρ f _ e).1]
        exact g _ R (by og) mr rfl
/-- In flat blocks whose literals are differences, the loop raises the offset. -/
theorem raise_ok {D L S t : Nat} (R : RgS true (many e) q L D S X s) (t4 : t / 4 ≤ 33) (h32 : 32 ≤ D) (hr : r = min (max o (min (t / 4) 32)) D) (ncl : cl = false → o ≤ D) (or : s.r10 = o) (mr : s.r9 = t)
    (g : ∀ u, RgS true (many e) q L D S X u → u.r10 = r → (many e = false → u.r9 = t / 4) → u.m = s.m → Asm.Run (code ρ true true e) W Q (matI true true cl e) u) :
    Asm.Run (code ρ true true e) W Q [.i (.shr .q .r9 .r9 2), .i (.cmp .q .r10 (.r .r9)), .jcc .b (cq cl .raise), .jmp (cq cl .raised)] s := by
  have go : ∀ u, RgS true (many e) q L D S X u → u.r10 = max o (min (t / 4) 32) → u.r9 = t / 4 → u.m = s.m → Asm.Run (code ρ true true e) W Q (code ρ true true e (cq cl .raised)) u := by
    intro u R' h1 h2 em
    rw [(code_raise ρ cl e).1]
    exact clamp_ok (f := true) (d := true) R' hr (fun h => by have := ncl h; omega) (v := t / 4) h1 (fun _ => h2) fun v Rv a b c => g v Rv a b (c.trans em)
  x1; x1; xj h
  · rw [(code_raise ρ cl e).2.2]
    x1; xj h1
    · rw [(code_raise ρ cl e).2.1]
      x1; exact .jmp (go _ R (by og) (by og) rfl)
    · x1; xj h2
      · exact go _ R (by og) (by og) rfl
      · x1; exact .jmp (go _ R (by og) (by og) rfl)
  · exact .jmp (go _ R (by og) (by og) rfl)

/-- From the literals, `x` of them, to the match. -/
theorem litback_ok {X t D L : Nat} (R : RgS d (many e) q p.lit p.len x X s) (lr : s.get (LR d (many e)) = x) (or : s.get (OR d (many e)) = o) (mr : (!many e || f && d) = true → s.get (MR d) = t)
    (t4 : t / 4 ≤ 33) (hD : p.len + x = D) (hL : p.lit + x = L) (bd : D < 281474976710656 ∧ q.A.lit + L < 281474976710656) (h32 : f = true → 32 ≤ D) (ncl : cl = false → off ≤ D)
    (ho : o = if f && !d then max (min (t / 4) 32) off else off) (hr : r = min (if f then max off (min (t / 4) 32) else off) D)
    (g : ∀ u, RgS d (many e) q L D off X u → u.get (OR d (many e)) = r → (many e = false → u.get (MR d) = if f && d then t / 4 else t) → u.m = s.m → Asm.Run (code ρ f d e) W Q (matI f d cl e) u) :
    Asm.Run (code ρ f d e) W Q (litbackI f d cl e) s := by
  have dx := R.dx; have di := R.di
  have rt := R.rt
  cases d with
  | false =>
    have K : ∀ u, RgS false (many e) q L D off X u → u.get (OR false (many e)) = o → (many e = false → u.get (MR false) = t) → u.m = s.m → Asm.Run (code ρ f false e) W Q (clampI f false cl e) u := by
      intro u R' a b em
      refine clamp_ok (r := r) R' ?_ ?_ a b fun v Rv a' b' c' => g v Rv a' (by simpa using b') (c'.trans em)
      · rw [hr, ho]; cases f
        · rfl
        · simp only [Bool.true_and, Bool.not_false, ite_true]; rw [Nat.max_comm]
      · intro h; have := ncl h; rw [ho]; cases f
        · simpa using this
        · have := h32 rfl; simp only [Bool.true_and, Bool.not_false, ite_true]; omega
    simp only [litbackI, Bool.and_false, Bool.false_eq_true, ite_false, List.nil_append]
    generalize many e = mn at *
    cases mn <;>
    · rn
      x1; x1
      exact K _ (R.to (by og) (by og) (fun h => by cases h) rt) or (fun h => by first | (cases h; done) | exact mr (by simp)) rfl
  | true =>
    have or : s.r10 = o := by generalize many e = mn at or; cases mn <;> exact or
    have ho : o = off := by rw [ho]; simp
    subst ho
    simp only [litbackI, ite_true, List.cons_append, List.nil_append, Bool.and_true]
    rn
    x1; x1; x1
    have R' := R.to (dx' := s.dx + s.si) (di' := s.di + s.si) (si' := s.r10) (S' := o) (L' := L) (D' := D) (X' := X) (by omega) (by omega) (fun _ => or) rt
    cases f with
    | false =>
      simp only [Bool.false_eq_true, ite_false]
      refine clamp_ok (r := r) (v := t) R' hr ncl ?_ (fun h => mr (by simp [h])) fun v Rv a' b' c' => g v Rv a' b' c'
      generalize many e = mn; cases mn <;> exact or
    | true =>
      simp only [ite_true]
      refine raise_ok R' t4 (h32 rfl) hr ncl or (mr (by simp)) fun v Rv a' b' c' => g v Rv ?_ b' c'
      generalize many e = mn; cases mn <;> exact a'
end Minlz.Simd.AVX512
