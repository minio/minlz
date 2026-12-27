import Minlz.Decode.Tac
/-! Copies that go forward from the first byte, which may overlap: the loops. -/
namespace Minlz.Decode
open Minlz.Asm
variable {kd : Kind}
set_option maxHeartbeats 1000000

theorem _root_.Minlz.Asm.Ag.mtd {W m0 m D off e n} (h : Ag m0 m (spec m0 D off) D e (D + n)) (l : W.lo ≤ D) (l' : e ≤ W.hi) : Mtd W m0 m D off n :=
  ⟨fun _ _ h2 => h.low h2, fun i h1 => h.same i (by omega)⟩
/-- Where a copy of `n` bytes to `D` that began with the memory `m0` reads, from `S` on, and what should be there in the end, `G`: from at least `w` back in what is
right already, or apart from it. -/
def Source (W : World) (m0 G : Nat → Byte) (S D n w : Nat) : Prop :=
  (∃ off, w ≤ off ∧ W.lo + off ≤ D ∧ S + off = D ∧ G = spec m0 D off) ∨ (Cp W D S n n ∧ G = fun i => m0 (i - D + S))
theorem Source.rds {W m0 G S D n w} (h : Source W m0 G S D n w) (_ : W.lo ≤ D) (hi : D + n ≤ W.hi) (top : W.hi < 281474976710656) : Rds W S n ∧ S + n < 281474976710656 := by
  rcases h with ⟨off, _, _, _, _⟩ | ⟨c, _⟩
  · exact ⟨fun x k _ _ => .inl (.inl (by omega)), by omega⟩
  · exact ⟨c.rds, c.top.2⟩
/-- Before the byte for `a` is needed, it is there where it comes from. -/
theorem Source.load {W m0 m G S D n w e q x a} (h : Source W m0 G S D n w) (w0 : 0 < w) (n16 : 16 < n) (hP : Ag m0 m G D e q) (he : e ≤ D + n) (hx : x + D = a + S) (h1 : D ≤ a) (h2 : a < q + w)
    (h3 : a < D + n) : m x = G a := by
  rcases h with ⟨off, o1, o2, o3, rfl⟩ | ⟨c, rfl⟩
  · exact (hP.low (by omega)).trans (spec_per (by omega) .one (by omega) (by omega))
  · have := c.off
    exact (hP.same _ (by omega)).trans (by congr 1; omega)
/-- What a store in such a loop puts there. -/
macro "from_" h:term : tactic => `(tactic| exact Source.load $h (by decide) (by omega) (by assumption) (by omega) (by omega) (by omega) (by omega) (by omega))
/-! ### arm64: 32 bytes at a time -/
/-- At `p`, with `left` bytes to go: `src` is where the next come from. `S` and `D` are where the copy began. -/
abbrev By32 (v : Loop) (kd : Kind) (keep : List R) (S n src dst left : St → Nat) (l l' : Lab) : Prop :=
  ∀ {W : World} {Q : St → Prop} (m0 : Nat → Byte) (s : St) (G : Nat → Byte), Source W m0 G (S s) s.si (n s) 32 →
    W.lo ≤ s.si → s.si + n s ≤ W.hi → W.hi < 281474976710656 → 32 ≤ n s →
    Ag m0 s.m G s.si (s.si + n s) (dst s) → s.si ≤ dst s → src s + s.si = dst s + S s → dst s + left s = s.si + n s → 32 ≤ left s →
    (∀ t, Same keep s t → Ag m0 t.m G s.si (s.si + n s) (s.si + n s) → Run (code v kd .arm64) W Q (code v kd .arm64 l') t) →
    Run (code v kd .arm64) W Q (code v kd .arm64 l) s
set_option hygiene false in
macro "by32" left:term : tactic => `(tactic|
  (intro W Q m0 s G hG lo hi top h1 hP hD h2 h3 h4 k
   dsimp only at *
   generalize hj : $left s = j
   induction j using Nat.strongRecOn generalizing s with
   | _ j ih =>
   dsimp only at hj
   have ⟨rd, top'⟩ := hG.rds lo hi top
   uc; xg (from_ hG); xj h
   · refine ih _ ?_ _ hG lo hi h1 (hP.to ?_) ?_ ?_ ?_ ?_ k rfl <;> dsimp only <;> omega
   · xg (from_ hG)
     exact .jmp (k _ (by same) (hP.to (by omega)))))

theorem fast_litcopy_by32 : By32 .fast kd keepL (·.r8) (·.r12) (·.r10) (·.r11) (·.r13) .fast_litcopy_longlarge_big_loop_back .fast_litcopy_done := by
  by32 (·.r13)
theorem fast_copy_long_by32 : By32 .fast kd keepF (·.r11) (·.r12) (·.r13) (·.r14) (·.r15) .fast_copy_long_longlarge_big_loop_back .fast_copy_done := by
  by32 (·.r15)
theorem fast_copy_by32 : By32 .fast kd keepF (·.r11) (·.r12) (·.r13) (·.r14) (·.r15) .fast_copy_longlarge_big_loop_back .fast_copy_done := by
  by32 (·.r15)
theorem remain_litcopy_by32 : By32 .exact kd keepR (·.r8) (·.dx) (·.bx) (·.r10) (·.r11) .remain_litcopy_longlarge_big_loop_back .remain_litcopy_done := by
  by32 (·.r11)
theorem remain_copy_long_by32 : By32 .exact kd keepR (·.bx) (·.dx) (·.r10) (·.r11) (·.r12) .remain_copy_long_longlarge_big_loop_back .remain_copy_done := by
  by32 (·.r12)
theorem remain_copy_by32 : By32 .exact kd keepR (·.bx) (·.dx) (·.r10) (·.r11) (·.r12) .remain_copy_longlarge_big_loop_back .remain_copy_done := by
  by32 (·.r12)

end Minlz.Decode
