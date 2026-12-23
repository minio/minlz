import Minlz.Decode.Blocks
/-! The loops that copy more than 64 bytes that do not overlap. amd64 stores its first and last 32 bytes apart and aligns the
stores between them; arm64 goes from the start in steps of 32 bytes, and ends with the last 32. -/
namespace Minlz.Decode
set_option maxHeartbeats 1000000

/-- amd64's loop, at offset `ix - 32` of the copy. The first and last 32 bytes are in `x0` to `x3`. -/
abbrev Aligned (keep : List R) (S n ix : St → Nat) (l l' : Lab) : Prop :=
  ∀ {W : World} {Q : St → Prop} (m0 : Nat → Byte) (s : St) (A : Nat → Prop), Cp W s.si (S s) (n s) (n s) → 64 ≤ n s →
    Pt m0 s.m (fun i => m0 (i - s.si + S s)) s.si (s.si + n s) A → (∀ i, s.si + 32 ≤ i → i + 32 < s.si + ix s → A i) →
    32 < ix s → ix s ≤ n s → (s.si + ix s) % 32 = 0 →
    (∀ j, j < 16 → s.x0 j = m0 (S s + j)) → (∀ j, j < 16 → s.x1 j = m0 (S s + 16 + j)) →
    (∀ j, j < 16 → s.x2 j = m0 (S s + n s - 32 + j)) → (∀ j, j < 16 → s.x3 j = m0 (S s + n s - 16 + j)) →
    (∀ t, Same keep s t → Cpd W m0 t.m s.si (S s) (n s) → Run (code .amd64) W Q (code .amd64 l') t) →
    Run (code .amd64) W Q (code .amd64 l) s
set_option hygiene false in
macro "aligned" n:term "," ix:term : tactic => `(tactic|
  (intro W Q m0 s A c h1 hP hA h2 h3 h4 v0 v1 v2 v3 k
   dsimp only at *
   generalize hj : $n s + 32 - $ix s = j
   induction j using Nat.strongRecOn generalizing s A with
   | _ j ih =>
   have ⟨lo, hi, n0, nw, src, off, top⟩ := c
   dsimp only at hj
   uc; xm; xj h
   · refine ih _ ?_ _ _ c h1 hP (fun i a b => ?_) ?_ ?_ ?_ v0 v1 v2 v3 k rfl <;> dsimp only at * <;> try omega
     by_cases e : i + 32 < s.si + $ix s <;> dsimp only at e
     · exact .inr (.inr (hA i a e))
     · omega
   · xm
     refine .jmp (k _ (by same) (Cpd.of hP lo hi fun i a b => ?_))
     by_cases e : s.si + 32 ≤ i ∧ i + 32 < s.si + $ix s <;> dsimp only at e
     · have := hA i e.1 e.2; simp only [this, or_true]
     · omega))

theorem fast_litcopy_aligned : Aligned keepL (·.r8) (·.r12) (·.r13) .fast_litcopy_longlarge_forward_sse_loop_32 .fast_litcopy_done := by
  aligned (·.r12), (·.r13)
theorem fast_copy_aligned : Aligned keepF (·.r11) (·.r12) (·.r15) .fast_copy_longlarge_forward_sse_loop_32 .fast_copy_done := by
  aligned (·.r12), (·.r15)
theorem remain_litcopy_aligned : Aligned keepR (·.r8) (·.dx) (·.r11) .remain_litcopy_longlarge_forward_sse_loop_32 .remain_litcopy_done := by
  aligned (·.dx), (·.r11)
theorem remain_copy_aligned : Aligned keepR (·.bx) (·.dx) (·.r12) .remain_copy_longlarge_forward_sse_loop_32 .remain_copy_done := by
  aligned (·.dx), (·.r12)
end Minlz.Decode
