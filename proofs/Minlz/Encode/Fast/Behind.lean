import Minlz.Encode.Fast.Match
/-! The fastest level: right after a copy. -/
namespace Minlz.Encode.Fast
open Minlz.Asm
open Minlz.Decode (Bytes)
set_option maxHeartbeats 2000000
variable {p : Par} {v : V} {a : Arch} {W : World} {src : Bytes} {N B d e last : Nat}

set_option hygiene false in
/-- The table gave the candidate `v` for `dx`. -/
macro "found" : tactic => `(tactic|
  (xe; xj c2
   · exact k.search _ _ last ⟨⟨by om, by om, by om, by om, by om⟩, by om, H.up (by om), ⟨by om, by om, by om⟩, by om⟩ (by om)
   xe; xj c3
   · uc; xs
     have q : Rpt src s.dx (s.dx - v) 8 := by same_bytes c2
     refine .jmp (MatchLen.call e6 E (s.dx + 8) (v + 8) (s.dx - v) (src.length - (s.dx + 8)) _ (by exact H) (by rn) (by rn) (by rn) (by omega) (by omega)
       fun u hu hm q' hq _ => ?_)
     simp only [List.map, Same, St.get, c6.ren, and_true] at hu
     dsimp only [St.get, c6.ren] at q' hq
     have q := q.app q'
     dsimp only at hm
     rw [← hm] at H
     uc; xs
     refine .jmp (copy_ok E h64' k _ ⟨by om, by om, by om, by om, by om⟩ rfl (by rn) (e := s.dx) (last := s.dx - v) (last' := last)
       (by dsimp only; rw [show u.cx = s.cx by omega]; exact H) (by om) (by om) (by om) (by om) (by om) (by dsimp only; rw [Nat.add_comm u.r11]; exact q)
       (by omega) (by omega) (by omega) (by om))
   · xs; exact .ret (.inl rfl)))

theorem behind (E : Env W src v.w N) (hN : W64 ≤ N * 2 ^ p.h0) (h33 : 32 < src.length) (h64 : src.length ≤ v.top) (s : St) (I : Encode.Behind (cap src) 7 v.w W src N s last)
    (k : Next p v a W src N s.dx) : Runs p v a W src .match_nolit_emitcopy_end s := by
  obtain ⟨⟨ax, bx, f0, f1, f3⟩, f2, H, ⟨l1, l2⟩, cx⟩ := I
  have hc : cap src = src.length - 17 - src.length / 8 := rfl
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
        · uc; found
        · exact .jmp (k.search _ _ last ⟨⟨by om, by om, by om, by om, by om⟩, by om, H.up (by om), ⟨by om, by om, by om⟩, by om⟩ (by om))
      · xs; exact .ret (.inl rfl)
  all_goals
    cases a <;> dsimp only [V.w, V.top] at * <;>
    · uc; xe; xj c
      · exact remainder E h33 (by exact h64') _ ⟨by om, by om, by om, by om, by om⟩ (by om) H (by om)
      xe; xj c1
      · uc; found
      · xs; exact .ret (.inl rfl)
end Minlz.Encode.Fast
