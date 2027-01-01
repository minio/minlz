import Minlz.Simd.Encode.Step
/-! Whether the encoder's own code can add an operation, or leaves it to Go code: `Fits`. -/
namespace Minlz.SimdEnc.Fits
open Minlz.Asm
set_option maxHeartbeats 20000000
variable {a : Arch} {W : World} {P : St → Prop}
@[reducible] def keep : List R := [.ax, .bx, .cx, .dx, .si, .di, .r12, .r13, .r14, .r15, .f0, .f1, .f2, .f3, .f4, .g 0, .g 1, .g 2, .g 3, .g 4, .g 5, .g 6, .g 12, .g 13, .g 14, .g 15, .g 19]
/-- The highest and the middle level take matches that overlap, and all but the copy right behind a match have literals. -/
@[reducible] def Sh.any : Sh → Bool | .s3 | .s4 | .s5 => true | _ => false
/-- Whether the offset is lost. -/
@[reducible] def Sh.clob : Sh → Bool | .s2 => true | _ => false
@[reducible] def Sh.lit : Sh → Bool | .s1 | .s4 => false | _ => true
/-- `n` bytes from `o` back need no more than `k` operations. -/
structure Enough (any : Bool) (n o k : Nat) : Prop where
  near : any = false → min n 32 ≤ o
  k : n ≤ 32 ∨ (32 ≤ o ∧ n ≤ 288 * k) ∨ (o < 32 ∧ n ≤ 32 * k)
syntax "fits" : tactic
set_option hygiene false in
macro_rules | `(tactic| fits) => `(tactic|
  first
  | (refine go _ (by same) rfl ?_ ?_ ?_ ⟨?_, ?_⟩ <;> first | trivial | rfl | exact .inl rfl | exact .inr rfl | omega | (dsimp only; omega) | (intro h; first | exact absurd h (by decide) | omega | (dsimp only; omega)))
  | (refine no _ (by same) rfl ?_ <;> first | exact .inl rfl | exact .inr rfl)
  | (refine Run.jmp ?_; fits)
  | (y1; fits)
  | (xj c <;> fits))
theorem run (v : Sh) (s : St) (h1 : s.cx ≤ s.bx) (h2 : s.bx ≤ 8388608) (h3 : v.lit = true → s.f1 ≤ s.cx) (h4 : s.f3 < 32768) (h5 : s.f0 < 8388608 ∨ 18446744073709551584 ≤ s.f0 ∧ s.f0 < W64) (h6 : s.r8 < 281474976710656)
    (k0 : ∀ t, Same keep s t → t.m = s.m → (v.clob = true ∨ t.r8 = s.r8) → (v.lit = true → t.r9 = s.cx - s.f1 ∧ s.cx ≤ s.f1 + 288 ∧ s.f1 ≤ s.f0 ∧ s.f0 < 8388608) → t.r10 = s.bx - s.cx →
      Enough v.any (s.bx - s.cx) s.r8 (32768 - s.f3) → P { t with rt := 0 })
    (k1 : ∀ t, Same keep s t → t.m = s.m → (v.clob = true ∨ t.r8 = s.r8) → P { t with rt := 1 }) :
    Run (code v a) W P (code v a .start) s := by
  have go : ∀ t, Same keep s t → t.m = s.m → (v.clob = true ∨ t.r8 = s.r8) → (v.lit = true → t.r9 = s.cx - s.f1 ∧ s.cx ≤ s.f1 + 288 ∧ s.f1 ≤ s.f0 ∧ s.f0 < 8388608) → t.r10 = s.bx - s.cx →
      Enough v.any (s.bx - s.cx) s.r8 (32768 - s.f3) → Run (code v a) W P (code v a .x0) t := fun t a1 a2 a3 a4 a5 a6 => by
    cases v <;> cases a <;> exact .i trivial (.ret (k0 t a1 a2 a3 a4 a5 a6))
  have no : ∀ t, Same keep s t → t.m = s.m → (v.clob = true ∨ t.r8 = s.r8) → Run (code v a) W P (code v a .x1) t := fun t a1 a2 a3 => by
    cases v <;> cases a <;> exact .i trivial (.ret (k1 t a1 a2 a3))
  clear k0 k1
  replace h3 : v.lit = true → s.f1 ≤ s.cx := h3
  cases v <;> (first | replace h3 := h3 rfl | clear h3) <;> cases a <;>
  each_goal
    fits
end Minlz.SimdEnc.Fits
