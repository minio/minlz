import Minlz.Decode.Onward
namespace Minlz.Decode
open Minlz.Asm
variable {kd : Kind}
set_option maxHeartbeats 1000000

/-! ### amd64: 64 bytes at a time, for a copy from 64 or more back -/
/-- `times` is how many whole steps are left. -/
abbrev By64 (kd : Kind) (keep : List R) (n off src dst left times : St → Nat) (l l' : Lab) : Prop :=
  ∀ {W : World} {Q : St → Prop} (m0 : Nat → Byte) (s : St), 64 ≤ off s → W.lo + off s ≤ s.si →
    s.si + n s ≤ W.hi → W.hi < 281474976710656 → 64 ≤ n s →
    Ag m0 s.m (spec m0 s.si (off s)) s.si (s.si + n s) (dst s) → s.si ≤ dst s → src s + off s = dst s →
    dst s + left s = s.si + n s → 0 < times s → 64 * times s ≤ left s → left s < 64 * times s + 64 →
    (∀ t, Same keep s t → Ag m0 t.m (spec m0 s.si (off s)) s.si (s.si + n s) (s.si + n s) → Run (code kd .amd64) W Q (code kd .amd64 l') t) →
    Run (code kd .amd64) W Q (code kd .amd64 l) s
set_option hygiene false in
macro "by64" left:term "," off:term : tactic => `(tactic|
  (intro W Q m0 s o1 lo hi top h1 hP hD h2 h3 h4 h5 h6 k
   dsimp only at *
   generalize hj : $left s = j
   induction j using Nat.strongRecOn generalizing s with
   | _ j ih =>
   dsimp only at hj
   have o0 : 0 < $off s := by dsimp only; omega
   have hk : Mul ($off s) ($off s) := .one
   dsimp only at o0 hk
   uc; xg (back hk); xj h
   · exact k _ (by same) (hP.to (by omega))
   · xg (back hk); xj h'
     · refine ih _ ?_ _ o1 lo hi h1 (hP.to ?_) ?_ ?_ ?_ ?_ ?_ ?_ k rfl <;> dsimp only <;> omega
     · xg (back hk); xj h'
       · exact k _ (by same) (hP.to (by omega))
       · xg (back hk)
         exact .jmp (k _ (by same) (hP.to (by omega)))))

theorem fast_copy_long_by64 : By64 kd keepF (·.r12) (·.r9) (·.r11) (·.r14) (·.r15) (·.r13) .fast_copy_long_longlarge_big_loop_back .fast_copy_done := by
  by64 (·.r15), (·.r9)
theorem remain_copy_long_by64 : By64 kd keepR (·.dx) (·.r9) (·.bx) (·.r11) (·.r12) (·.r10) .remain_copy_long_longlarge_big_loop_back .remain_copy_done := by
  by64 (·.r12), (·.r9)
theorem remain_prefix_by64 : By64 kd keepP (·.r11) (·.r10) (·.r13) (·.r14) (·.r15) (·.r12) .remain_overlap_prefixlarge_big_loop_back .remain_copy_overlap_prefix_done := by
  by64 (·.r15), (·.r10)
end Minlz.Decode
