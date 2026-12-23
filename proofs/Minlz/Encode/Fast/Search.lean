import Minlz.Encode.Fast.Match
/-! The fastest level: the search for a match. -/
namespace Minlz.Encode.Fast
open Minlz.Asm
open Minlz.Decode (Bytes)
set_option maxHeartbeats 2000000
variable {p : Par} {v : V} {a : Arch} {W : World} {src : Bytes} {N B d e last : Nat}

theorem search (E : Env W src v.w N) (hN : W64 ≤ N * 2 ^ p.h0) (h33 : 32 < src.length) (h64 : src.length ≤ v.top) (s : St) (I : Srch (cap src) 7 v.w W src N s e last)
    (k : Next p v a W src N s.dx) : Runs p v a W src .search_loop s := by
  obtain ⟨⟨ax, bx, f0, f1, f3⟩, f2, H, ⟨l1, l2, l3⟩, cx⟩ := I
  have hc : cap src = src.length - 17 - src.length / 8 := rfl
  facts E, H
  have h64' := h64
  cases v <;> cases a <;> (try dsimp only [V.w, V.top] at *) <;>
  · uc; xb; xj c
    · exact remainder E h33 (by exact h64') _ ⟨by om, by om, by om, by om, by om⟩ (by om) H (by om)
    xb; xj c1
    · exact no_repeat E h64' k _ ⟨by om, by om, by om, by om, by om⟩ (by om) H (by om) (by om) (by om) (by om) ⟨by om, by om⟩ (by dsimp only [Cands]; and_intros <;> first | omega | exact hl)
        (by dsimp only; congr 1; omega) (by om)
    have q : Rpt src (s.dx + 1) last 4 := Rpt.of4 c1 (by omega) (by omega)
    xe; xj c2
    · uc; xs; xj c3
      · omega
      xs
      refine .jmp (Lit.at e0 rfl E (by decide) (s.dx + 1 - e) _ 16 (by decide) _ (by exact H) (by rn) (by rn)
        (by omega) (by head_fits) (by rn) (by omega) (by omega) fun v hv H' cx' => ?_)
      simp only [List.map, Same, St.get, c0.ren, Lit.keep, and_true] at hv
      dsimp only at H' cx'
      refine repeat_ext E k _ ⟨by omega, by omega, by omega, by omega, by omega⟩ (last := last)
        (by rw [show v.dx + 1 = e + (s.dx + 1 - e) by omega]; exact H') (by omega) (by omega) (by omega) (by omega) (by omega) (by rw [show v.dx = s.dx by omega]; exact q) (by omega)
    · xs; exact .ret (.inl rfl)
end Minlz.Encode.Fast
