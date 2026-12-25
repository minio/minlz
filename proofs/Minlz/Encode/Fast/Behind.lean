import Minlz.Encode.Fast.Match
/-! The fastest level: right after a copy. -/
namespace Minlz.Encode.Fast
open Minlz.Asm
set_option maxHeartbeats 2000000
variable {p : Par} {v : V} {a : Arch} {W : World} {src : Bytes} {N B d e last : Nat}

theorem behind (E : Env W src v.w N) (hN : W64 ≤ N * 2 ^ p.h0) (h33 : 32 < blen W src) (h64 : src.length ≤ v.top) (s : St) (I : Encode.Behind (cap W src) 7 v.w W src N s last)
    (k : Next p v a W src N s.dx) : Runs p v a W src .match_nolit_emitcopy_end s := by
  obtain ⟨⟨ax, bx, f0, f1, f3⟩, f2, H, ⟨l1, l2⟩, cx⟩ := I
  have hc : cap W src = blen W src - 17 - blen W src / 8 := rfl
  facts E, H
  have b8 := le_lt (at' src) s.dx 8
  have h64' := h64
  cases v
  case x =>
    cases a <;> dsimp only [V.w, V.top] at * <;>
    · uc; xb; xj c
      · exact remainder E h33 (by exact h64') _ ⟨by om, by om, by om, by om, by om⟩ (by om) H (by om)
      xb; xj c1
      · uc; xb; xj c4
        · uc; behind_ok 8, same_bytes c2, e6
        · exact .jmp (k.search _ _ last ⟨⟨by om, by om, by om, by om, by om⟩, by om, H.up (by om), ⟨by om, by om, by om⟩, by om⟩ (by om))
      · xs; exact .ret (.inl rfl)
  all_goals
    cases a <;> dsimp only [V.w, V.top] at * <;>
    · uc; xe; xj c
      · exact remainder E h33 (by exact h64') _ ⟨by om, by om, by om, by om, by om⟩ (by om) H (by om)
      xe; xj c1
      · uc; behind_ok 8, same_bytes c2, e6
      · xs; exact .ret (.inl rfl)
end Minlz.Encode.Fast
