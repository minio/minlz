import Minlz.Encode.Fast.Match
/-! The fastest level: the search for a match. -/
namespace Minlz.Encode.Fast
open Minlz.Asm
set_option maxHeartbeats 6000000
variable {p : Par} {v : V} {a : Arch} {W : World} [NoBook W] {src : Bytes} {N B d e last : Nat}

theorem search (E : Env W src v.w N) (hN : W64 ≤ N * 2 ^ p.h0) (h33 : 18 < blen W src) (h64 : Fits v W src) (s : St) (I : Srch (cap W src) 7 v.w (Shift W) W src N s e last)
    (k : Next p v a W src N s.dx) : Runs p v a W src .search_loop s := by
  obtain ⟨⟨ax, bx, f0, f1, f3, look⟩, f2, H, ⟨l1, l2, l3⟩, cx⟩ := I
  have hc : cap W src = blen W src - 17 - blen W src / 8 := rfl
  facts E, H
  have h64' := h64
  cases v <;> cases a <;> (try dsimp only [V.w, V.top, Fits] at *) <;>
  each_goal
    uc; xb; xj c
    · exact remainder E h33 (by exact h64') _ ⟨by om, by om, by om, by om, by om, look.of (by om)⟩ (by om) H (by om)
    xb; xj c1
    · exact no_repeat E h33 (by exact h64') k _ ⟨by om, by om, by om, by om, by om, look.of (by om)⟩ (by om) H (by om) (by om) (by om) (by om) ⟨by om, by om⟩ (by dsimp only [Cands]; and_intros <;> first | omega | exact hl)
        (by dsimp only; congr 1; omega) (by om)
    have q : Rpt src (s.dx + 1) last 4 := Rpt.of4 c1 (by omega) (by omega)
    xe; xj c2
    · uc; xs; xj c3
      · omega
      xs
      refine .jmp (Lit.at e0 rfl E (by decide) (s.dx + 1 - e) _ 16 (by decide) _ (by exact H) (by rn) (by rn)
        (by omega) (by head_fits) (by rn) (by omega) (by omega) fun v hv H' cx' _ => ?_)
      renamed at hv
      dsimp only at H' cx'
      refine repeat_ext E k _ ⟨by omega, by omega, by omega, by omega, by omega, look.of (by omega)⟩ (last := last)
        (by rw [show v.dx + 1 = e + (s.dx + 1 - e) by omega]; exact H') (by omega) (by omega) (by omega) (by omega) (by omega) (by rw [show v.dx = s.dx by omega]; exact q) (by omega)
    · xs; exact .ret (.inl rfl)
end Minlz.Encode.Fast
