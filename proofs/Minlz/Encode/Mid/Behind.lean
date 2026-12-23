import Minlz.Encode.Mid.Match
/-! The middle level: right after a copy. -/
namespace Minlz.Encode.Mid
open Minlz.Asm
open Minlz.Decode (Bytes)
set_option maxHeartbeats 8000000
variable {p : Par} {v : V} {a : Arch} {W : World} {src : Bytes} {N B d e last : Nat}

set_option hygiene false in
/-- The table gave the candidate `v` for `dx`, and `l` is what was loaded there. -/
macro "found" l:term : tactic => `(tactic|
  (xe; xj c2
   · exact k.search _ _ last ⟨⟨by om, by om, by om, by om, by om⟩, by om, H.up (by om), ⟨by om, by om, by om⟩, by om⟩ (by om)
   have q : Rpt src s.dx (s.dx - v) 4 := by four_bytes $l, c2
   xe; xj c3
   · uc; xs
     refine .jmp (MatchLen.call e7 E (s.dx + 4) (v + 4) (s.dx - v) (src.length - (s.dx + 4)) _ (by exact H) (by rn) (by rn) (by rn) (by omega) (by omega)
       fun u hu hm q' hq _ => ?_)
     simp only [List.map, Same, St.get, c7.ren, and_true] at hu
     dsimp only [St.get, c7.ren] at q' hq
     have q := q.app q'
     dsimp only at hm
     rw [← hm] at H
     uc; xs
     refine .jmp (copy_ok E h64' k _ ⟨by om, by om, by om, by om, by om⟩ rfl (by rn) (e := s.dx) (last := s.dx - v) (last' := last)
       (by dsimp only; rw [show u.cx = s.cx by omega]; exact H) (by om) (by om) (by om) (by om) (by om) (by dsimp only; rw [Nat.add_comm u.r11]; exact q)
       (by omega) (by omega) (by omega) (by om))
   · xs; exact .ret (.inl rfl)))

theorem behind (E : Env W src v.w N) (hN : W64 ≤ N * 2 ^ p.h0) (h64 : src.length ≤ v.top) (s : St) (I : Encode.Behind (cap src) 9 v.w W src N s last)
    (k : Next p v a W src N s.dx) : Runs p v a W src .match_nolit_emitcopy_end s := by
  obtain ⟨⟨ax, bx, f0, f1, f3⟩, f2, H, ⟨l1, l2⟩, cx⟩ := I
  have := E.big
  facts E, H
  have hc : cap src = src.length - 17 - src.length / 32 := rfl
  have b8 := le_lt (at' src) (s.dx - 2) 8
  have h64' := h64
  cases v
  case x =>
    cases a <;> dsimp only [V.w, V.top] at * <;>
    · uc; xb; xj c
      · exact remainder E h64' _ ⟨by om, by om, by om, by om, by om⟩ (by om) H (by om)
      xb; rw [show s.bx + s.dx - 2 - W.slo = s.dx - 2 by omega]; xj c1
      · uc; xb; xj c4
        · uc; found trivial
        · exact .jmp (k.search _ _ last ⟨⟨by om, by om, by om, by om, by om⟩, by om, H.up (by om), ⟨by om, by om, by om⟩, by om⟩ (by om))
      · xs; exact .ret (.inl rfl)
  all_goals
    cases a <;> dsimp only [V.w, V.top] at * <;>
    · uc; xe; xj c
      · exact remainder E h64' _ ⟨by om, by om, by om, by om, by om⟩ (by om) H (by om)
      xe; rw [show s.bx + s.dx - 2 - W.slo = s.dx - 2 by omega]; xj c1
      · uc; found trivial
      · xs; exact .ret (.inl rfl)
end Minlz.Encode.Mid
