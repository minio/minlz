import Minlz.Encode.Mid.Found
/-! The middle level: the search for a match. -/
namespace Minlz.Encode.Mid
open Minlz.Asm
-- Lean's own `omega`, which takes less time for the goals here.
attribute [-tactic] Minlz.Near.omega
set_option maxHeartbeats 8000000
variable {p : Par} {v : V} {a : Arch} {W : World} [NoBook W] {src : Bytes} {N B d e last : Nat}

set_option hygiene false in
/-- What an encoder without a dictionary looks at. -/
macro "probes" : tactic => `(tactic|
  (try have hb := cs.2.2.2
   uc; xl; xj c
   · exact candidate E h64' k _ ⟨by om, by om, by om, by om, by om, look.of (by om)⟩ (by om) H (by om) (by om) (by om) (by om) (by om)
       (by four_bytes di, c) (by om) (by om)
   xl; xj c1
   · uc; xl
     refine .jmp (candidate E h64' k _ ⟨by om, by om, by om, by om, by om, look.of (by om)⟩ (by om) H (by om) (by om) (by om) (by om) (by om)
       (by four_bytes di, c1) (by om) (by om))
   xl; xj c2
   · uc; xl
     refine .jmp (candidate E h64' k _ ⟨by om, by om, by om, by om, by om, look.of (by om)⟩ (by om) H (by om) (by om) (by om) (by om) (by om)
       (by four_bytes di, c2) (by om) (by om))))
/-- No repeat: look at what the table has for `dx`, `dx + 1` and `dx + 2`. -/
theorem no_repeat (E : Env W src v.w N) (h64 : Fits v W src) (k : Next p v a W src N d) (s : St) (R : Reg (cap W src) (Shift W) W src s last) (f2 : s.f2 = e)
    (H : Blk W src v.w N s.m B s.cx e last) (hB : B ≤ s.dx + 2) (hd : d ≤ s.dx) (he : e ≤ s.dx) (hl : last ≤ s.dx) (f4 : s.dx + 3 ≤ s.f4 ∧ s.f4 < s.f1)
    (cs : Cands v.far N s) (di : s.di = le (at' src) s.dx 8) (cx : s.cx ≤ s.f0 + 9) : Runs p v a W src .no_repeat_found s := by
  obtain ⟨ax, bx, f0, f1, f3, look⟩ := R
  have hc := cap_add E.big
  facts E, H
  have b8 := le_lt (at' src) s.dx 8
  have h64' := h64
  have look0 := look
  cases v
  case b =>
    rcases look0 with h0 | ⟨K, hK, hT, hR⟩
    · dsimp only [Fits] at h64; omega
    have hM : max W.s0 1 ≤ s.dx := by omega
    cases a <;> dsimp only [V.w, V.top, Fits] at * <;> dsimp only [Cands] at cs <;>
    each_goal
      probes
      xd s.dx; xj c3
      · exact candidate E h64' k _ ⟨by om, by om, by om, by om, by om, look.of (by om)⟩ (by om) H (by om) (by om) (by om) (by om) (by om)
          (by four_bytes trivial, c3) (by om) (by om)
      xd s.dx; xj c4
      · uc; xd s.dx
        refine .jmp (candidate E h64' k _ ⟨by om, by om, by om, by om, by om, look.of (by om)⟩ (by om) H (by om) (by om) (by om) (by om) (by om)
          (by four_bytes trivial, c4) (by om) (by om))
      xd s.dx
      exact .jmp (k.search _ _ last ⟨⟨by om, by om, by om, by om, by om, look.of (by om)⟩, by om, H.up (by om), ⟨by om, by om, by om⟩, by om⟩ (by om))
  all_goals
    cases a <;> dsimp only [V.w, V.top, Fits] at * <;> dsimp only [Cands] at cs <;>
    each_goal
      probes
      xl
      exact .jmp (k.search _ _ last ⟨⟨by om, by om, by om, by om, by om, look.of (by om)⟩, by om, H.up (by om), ⟨by om, by om, by om⟩, by om⟩ (by om))

/-- A repeat, extended backwards to `di`: its literals are written, then the repeat. -/
theorem repeat_back (E : Env W src v.w N) (h64 : Fits v W src) (k : Next p v a W src N d) (s : St) (R : Reg (cap W src) (Shift W) W src s last) (f2 : s.f2 = e)
    (H : Blk W src v.w N s.m B s.cx e last) (hB : B ≤ s.dx + 2) (hd : d ≤ s.dx) (h1 : e ≤ s.di) (h2 : s.di ≤ s.dx + 1) (h3 : last ≤ s.di)
    (h17 : s.dx + 17 ≤ src.length) (q : Rpt src s.di last (s.dx + 5 - s.di)) (cx : s.cx ≤ s.f0 + 9) : Runs p v a W src .repeat_extend_back_end s := by
  obtain ⟨ax, bx, f0, f1, f3, look⟩ := R
  have hc := cap_add E.big
  facts E, H
  have h64' := h64
  cases v <;> cases a <;> (try dsimp only [V.w, V.top, Fits] at *) <;>
  each_goal
    uc; xs; xj c
    · uc; xs; xj c1
      · obtain rfl : s.di = e := by omega
        exact repeat_ext E k _ ⟨by om, by om, by om, by om, by om, look.of (by om)⟩ (last := last) (B := B) (by exact H) (by om) (by om) (by om) (by om) (by om) (by exact q) (by om)
      xs
      refine .jmp (Lit.at e0 rfl E (by decide) (s.di - e) _ 16 (by decide) _ (by exact H) (by rn) (by rn) (by omega) (by head_fits) (by om) (by omega) (by omega)
        fun u hu H' cx' _ => ?_)
      renamed at hu
      dsimp only at H' cx'
      exact repeat_ext E k u ⟨by omega, by omega, by omega, by omega, by omega, look.of (by omega)⟩ (last := last) (B := B)
        (by rw [show u.di = e + (s.di - e) by omega]; exact H') (by omega) (by omega) (by omega) (by omega) (by omega)
        (q.to (by omega) rfl (by omega)) (by omega)
    · xs; exact .ret (.inl rfl)

theorem search (E : Env W src v.w N) (hN : W64 ≤ N * 2 ^ p.h0) (h64 : Fits v W src) (s : St) (I : Srch (cap W src) 9 v.w (Shift W) W src N s e last)
    (k : Next p v a W src N s.dx) : Runs p v a W src .search_loop s := by
  obtain ⟨⟨ax, bx, f0, f1, f3, look⟩, f2, H, ⟨l1, l2, l3⟩, cx⟩ := I
  have := E.big
  have hc := cap_add E.big
  facts E, H
  have h64' := h64
  cases v <;> cases a <;> (try dsimp only [V.w, V.top, Fits] at *) <;>
  each_goal
    uc; xb; xj c
    · exact remainder E h64' _ ⟨by om, by om, by om, by om, by om, look.of (by om)⟩ (by om) H (by om)
    xb; xj c1
    · exact no_repeat E h64' k _ ⟨by om, by om, by om, by om, by om, look.of (by om)⟩ (by om) H (by om) (by om) (by om) (by om) ⟨by om, by om⟩ (by dsimp only [Cands]; and_intros <;> first | omega | exact hl)
        (by dsimp only; congr 1; omega) (by om)
    have q : Rpt src (s.dx + 1) last 4 := Rpt.of4 c1 (by omega) (by omega)
    xe; xj c2
    · exact repeat_back E h64' k _ ⟨by om, by om, by om, by om, by om, look.of (by om)⟩ (by om) H (by om) (by om) (by om) (by om) (by om) (by om)
        (by exact q.to rfl rfl (by om)) (by om)
    · refine .jmp (back1 E _ H (by om) (by om) (fun h => by first | (cases h; done) | om) (by om) (by om) (by om) (X := s.dx + 5) (by om)
        (by exact q.to rfl rfl (by om)) fun t hu hm h1 h2 h3 q' => ?_)
      simp only [Same, St.get, and_true] at hu
      dsimp only at hm h2
      exact repeat_back E h64' k t (e := e) (last := last) ⟨by omega, by omega, by omega, by omega, by omega, look.of (by omega)⟩ (by omega)
        (by rw [hm, show t.cx = s.cx by omega]; exact H) (by omega) (by omega) (by omega) (by omega) (by omega) (by omega)
        (by rw [show t.dx = s.dx by omega]; exact q') (by omega)
end Minlz.Encode.Mid
