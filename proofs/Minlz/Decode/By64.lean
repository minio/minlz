import Minlz.Decode.Onward
namespace Minlz.Decode
open Minlz.Asm
-- Lean's own `omega`, which takes less time for the goals here.
attribute [-tactic] Minlz.Near.omega
variable {kd : Kind}
set_option maxHeartbeats 1000000

/-! ### amd64: 64 bytes at a time, for a copy from 64 or more back, or from another buffer -/
/-- `times` is how many whole steps are left. -/
abbrev By64 (v : Loop) (kd : Kind) (keep : List R) (n src dst left times : St → Nat) (l l' : Lab) : Prop :=
  ∀ {W : World} {Q : St → Prop} (m0 : Nat → Byte) (s : St) (S : Nat) (G : Nat → Byte), Source W m0 G S s.si (n s) 64 →
    W.lo ≤ s.si → s.si + n s ≤ W.hi → W.hi < 281474976710656 → 64 ≤ n s →
    Ag m0 s.m G s.si (s.si + n s) (dst s) → s.si ≤ dst s → src s + s.si = dst s + S →
    dst s + left s = s.si + n s → 0 < times s → 64 * times s ≤ left s → left s < 64 * times s + 64 →
    (∀ t, Same keep s t → Ag m0 t.m G s.si (s.si + n s) (s.si + n s) → Run (code v kd .amd64) W Q (code v kd .amd64 l') t) →
    Run (code v kd .amd64) W Q (code v kd .amd64 l) s
set_option hygiene false in
macro "by64" left:term : tactic => `(tactic|
  (intro W Q m0 s S G hG lo hi top h1 hP hD h2 h3 h4 h5 h6 k
   dsimp only at *
   generalize hj : $left s = j
   induction j using Nat.strongRecOn generalizing s with
   | _ j ih =>
   dsimp only at hj
   have ⟨rd, top'⟩ := hG.rds lo hi top
   uc; xg (from_ hG); xj h
   · exact k _ (by same) (hP.to (by omega))
   · xg (from_ hG); xj h'
     · refine ih _ ?_ _ hG lo hi h1 (hP.to ?_) ?_ ?_ ?_ ?_ ?_ ?_ k rfl <;> dsimp only <;> omega
     · xg (from_ hG); xj h'
       · exact k _ (by same) (hP.to (by omega))
       · xg (from_ hG)
         exact .jmp (k _ (by same) (hP.to (by omega)))))

theorem fast_copy_long_by64 : By64 .fast kd keepF (·.r12) (·.r11) (·.r14) (·.r15) (·.r13) .fast_copy_long_longlarge_big_loop_back .fast_copy_done := by
  by64 (·.r15)
theorem remain_copy_long_by64 : By64 .exact kd keepR (·.dx) (·.bx) (·.r11) (·.r12) (·.r10) .remain_copy_long_longlarge_big_loop_back .remain_copy_done := by
  by64 (·.r12)
theorem remain_prefix_by64 : By64 .exact kd keepP (·.r11) (·.r13) (·.r14) (·.r15) (·.r12) .remain_overlap_prefixlarge_big_loop_back .remain_copy_overlap_prefix_done := by
  by64 (·.r15)
end Minlz.Decode
