import Minlz.Encode.Mid.Match
/-! The middle level: right after a copy. -/
namespace Minlz.Encode.Mid
open Minlz.Asm
-- Lean's own `omega`, which takes less time for the goals here.
attribute [-tactic] Minlz.Near.omega
set_option maxHeartbeats 8000000
variable {p : Par} {v : V} {a : Arch} {W : World} [NoBook W] {src : Bytes} {N B d e last : Nat}

/-- A match at `r8`, right behind a copy, with the candidate `si`. -/
theorem found (E : Env W src V.b.w N) (h64 : Fits .b W src) (k : Next p .b a W src N d) (s : St) (R : Reg (cap W src) (Shift W) W src s last) (f2 : s.f2 = s.r8)
    (H : Blk W src V.b.w N s.m B s.cx s.r8 last) (hB : B ≤ s.r8 + 1) (hd : d ≤ s.r8) (dx : s.dx = s.r8 + 1) (hl : s.r8 + 17 ≤ src.length) (lt : s.si < s.r8)
    (q : Rpt src s.r8 (s.r8 - s.si) 4) (cx : s.cx ≤ s.f0 + 9) : Runs p .b a W src .match_nolit_found s := by
  obtain ⟨ax, bx, f0, f1, f3, look⟩ := R
  have := E.big
  have hc := cap_add E.big
  facts E, H
  have h64' := h64
  cases a <;> dsimp only [V.w, V.top, Fits] at * <;>
  each_goal
    uc; found_ok 4, s.r8, s.si, e7

theorem behind (E : Env W src v.w N) (hN : W64 ≤ N * 2 ^ p.h0) (h64 : Fits v W src) (s : St) (I : Encode.Behind (cap W src) 9 v.w (Shift W) W src N s last)
    (k : Next p v a W src N s.dx) : Runs p v a W src .match_nolit_emitcopy_end s := by
  obtain ⟨⟨ax, bx, f0, f1, f3, look⟩, f2, H, ⟨l1, l2⟩, cx⟩ := I
  have := E.big
  facts E, H
  have hc := cap_add E.big
  have b8 := le_lt (at' src) (s.dx - 2) 8
  have h64' := h64
  have look0 := look
  cases v
  case b =>
    rcases look0 with h0 | ⟨K, hK, hT, hR⟩
    · dsimp only [Fits] at h64; omega
    have hM : max W.s0 1 ≤ s.dx := by omega
    cases a <;> dsimp only [V.w, V.top, Fits] at * <;>
    each_goal
      uc; xe; xj c
      · exact remainder E h64' _ ⟨by om, by om, by om, by om, by om, look.of (by om)⟩ (by om) H (by om)
      xe; rw [show s.bx + s.dx - 2 - W.slo = s.dx - 2 by omega]; xj c1
      · uc; xe; xj c2
        · exact found E h64' k _ ⟨by om, by om, by om, by om, by om, look.of (by om)⟩ (by om) H (by om) (by om) (by om) (by om) (by om) (by four_bytes trivial, c2) (by om)
        xd s.dx; xj c3
        · exact k.search _ _ last ⟨⟨by om, by om, by om, by om, by om, look.of (by om)⟩, by om, H.up (by om), ⟨by om, by om, by om⟩, by om⟩ (by om)
        exact .jmp (found E h64' k _ ⟨by om, by om, by om, by om, by om, look.of (by om)⟩ (by om) H (by om) (by om) (by om) (by om) (by om) (by four_bytes trivial, c3) (by om))
      · xs; exact .ret (.inl rfl)
  case x =>
    cases a <;> dsimp only [V.w, V.top, Fits] at * <;>
    each_goal
      uc; xb; xj c
      · exact remainder E h64' _ ⟨by om, by om, by om, by om, by om, look.of (by om)⟩ (by om) H (by om)
      xb; rw [show s.bx + s.dx - 2 - W.slo = s.dx - 2 by omega]; xj c1
      · uc; xb; xj c4
        · uc; behind_ok 4, (four_bytes trivial, c2), e7
        · exact .jmp (k.search _ _ last ⟨⟨by om, by om, by om, by om, by om, look.of (by om)⟩, by om, H.up (by om), ⟨by om, by om, by om⟩, by om⟩ (by om))
      · xs; exact .ret (.inl rfl)
  all_goals
    cases a <;> dsimp only [V.w, V.top, Fits] at * <;>
    each_goal
      uc; xe; xj c
      · exact remainder E h64' _ ⟨by om, by om, by om, by om, by om, look.of (by om)⟩ (by om) H (by om)
      xe; rw [show s.bx + s.dx - 2 - W.slo = s.dx - 2 by omega]; xj c1
      · uc; behind_ok 4, (four_bytes trivial, c2), e7
      · xs; exact .ret (.inl rfl)
end Minlz.Encode.Mid
