import Minlz.Encode.Mid.Found
/-! The middle level: the search for a match. -/
namespace Minlz.Encode.Mid
open Minlz.Asm
open Minlz.Decode (Bytes)
set_option maxHeartbeats 8000000
variable {p : Par} {v : V} {a : Arch} {W : World} {src : Bytes} {N B d e last : Nat}

/-- No repeat: look at what the table has for `dx`, `dx + 1` and `dx + 2`. -/
theorem no_repeat (E : Env W src v.w N) (h64 : src.length ≤ v.top) (k : Next p v a W src N d) (s : St) (R : Reg (cap src) W src s last) (f2 : s.f2 = e)
    (H : Blk W src v.w N s.m B s.cx e last) (hB : B ≤ s.dx + 2) (hd : d ≤ s.dx) (he : e ≤ s.dx) (hl : last ≤ s.dx) (f4 : s.dx + 3 ≤ s.f4 ∧ s.f4 < s.f1)
    (cs : Cands v.far N s) (di : s.di = le (at' src) s.dx 8) (cx : s.cx ≤ s.f0 + 9) : Runs p v a W src .no_repeat_found s := by
  obtain ⟨ax, bx, f0, f1, f3⟩ := R
  have hc : cap src = src.length - 17 - src.length / 32 := rfl
  facts E, H
  have b8 := le_lt (at' src) s.dx 8
  have h64' := h64
  cases v <;> cases a <;> (try dsimp only [V.w, V.top] at *) <;> dsimp only [Cands] at cs <;>
  · try have hb := cs.2.2.2
    uc; xl; xj c
    · exact candidate E h64' k _ ⟨by om, by om, by om, by om, by om⟩ (by om) H (by om) (by om) (by om) (by om) (by om)
        (by four_bytes di, c) (by om) (by om)
    xl; xj c1
    · uc; xl
      refine .jmp (candidate E h64' k _ ⟨by om, by om, by om, by om, by om⟩ (by om) H (by om) (by om) (by om) (by om) (by om)
        (by four_bytes di, c1) (by om) (by om))
    xl; xj c2
    · uc; xl
      refine .jmp (candidate E h64' k _ ⟨by om, by om, by om, by om, by om⟩ (by om) H (by om) (by om) (by om) (by om) (by om)
        (by four_bytes di, c2) (by om) (by om))
    xl
    exact .jmp (k.search _ _ last ⟨⟨by om, by om, by om, by om, by om⟩, by om, H.up (by om), ⟨by om, by om, by om⟩, by om⟩ (by om))

/-- A repeat, extended backwards to `di`: its literals are written, then the repeat. -/
theorem repeat_back (E : Env W src v.w N) (h64 : src.length ≤ v.top) (k : Next p v a W src N d) (s : St) (R : Reg (cap src) W src s last) (f2 : s.f2 = e)
    (H : Blk W src v.w N s.m B s.cx e last) (hB : B ≤ s.dx + 2) (hd : d ≤ s.dx) (h1 : e ≤ s.di) (h2 : s.di ≤ s.dx + 1) (h3 : last ≤ s.di)
    (h17 : s.dx + 17 ≤ src.length) (q : Rpt src s.di last (s.dx + 5 - s.di)) (cx : s.cx ≤ s.f0 + 9) : Runs p v a W src .repeat_extend_back_end s := by
  obtain ⟨ax, bx, f0, f1, f3⟩ := R
  have hc : cap src = src.length - 17 - src.length / 32 := rfl
  facts E, H
  have h64' := h64
  cases v <;> cases a <;> (try dsimp only [V.w, V.top] at *) <;>
  · uc; xs; xj c
    · uc; xs; xj c1
      · obtain rfl : s.di = e := by omega
        exact repeat_ext E k _ ⟨by om, by om, by om, by om, by om⟩ (last := last) (B := B) (by exact H) (by om) (by om) (by om) (by om) (by om) (by exact q) (by om)
      xs
      refine .jmp (Lit.at e0 rfl E (by decide) (s.di - e) _ 16 (by decide) _ (by exact H) (by rn) (by rn) (by omega) (by head_fits) (by om) (by omega) (by omega)
        fun u hu H' cx' => ?_)
      simp only [List.map, Same, St.get, c0.ren, Lit.keep, and_true] at hu
      dsimp only at H' cx'
      exact repeat_ext E k u ⟨by omega, by omega, by omega, by omega, by omega⟩ (last := last) (B := B)
        (by rw [show u.di = e + (s.di - e) by omega]; exact H') (by omega) (by omega) (by omega) (by omega) (by omega)
        (q.to (by omega) rfl (by omega)) (by omega)
    · xs; exact .ret (.inl rfl)

theorem search (E : Env W src v.w N) (hN : W64 ≤ N * 2 ^ p.h0) (h64 : src.length ≤ v.top) (s : St) (I : Srch (cap src) 9 v.w W src N s e last)
    (k : Next p v a W src N s.dx) : Runs p v a W src .search_loop s := by
  obtain ⟨⟨ax, bx, f0, f1, f3⟩, f2, H, ⟨l1, l2, l3⟩, cx⟩ := I
  have := E.big
  have hc : cap src = src.length - 17 - src.length / 32 := rfl
  facts E, H
  have h64' := h64
  cases v <;> cases a <;> (try dsimp only [V.w, V.top] at *) <;>
  · uc; xb; xj c
    · exact remainder E h64' _ ⟨by om, by om, by om, by om, by om⟩ (by om) H (by om)
    xb; xj c1
    · exact no_repeat E h64' k _ ⟨by om, by om, by om, by om, by om⟩ (by om) H (by om) (by om) (by om) (by om) ⟨by om, by om⟩ (by dsimp only [Cands]; and_intros <;> first | omega | exact hl)
        (by dsimp only; congr 1; omega) (by om)
    have q : Rpt src (s.dx + 1) last 4 := Rpt.of4 c1 (by omega) (by omega)
    xe; xj c2
    · exact repeat_back E h64' k _ ⟨by om, by om, by om, by om, by om⟩ (by om) H (by om) (by om) (by om) (by om) (by om) (by om)
        (by exact q.to rfl rfl (by om)) (by om)
    · refine .jmp (back1 E _ H (by om) (by om) (fun h => by first | (cases h; done) | om) (by om) (by om) (by om) (X := s.dx + 5) (by om)
        (by exact q.to rfl rfl (by om)) fun t hu hm h1 h2 h3 q' => ?_)
      simp only [Same, St.get, and_true] at hu
      dsimp only at hm h2
      exact repeat_back E h64' k t (e := e) (last := last) ⟨by omega, by omega, by omega, by omega, by omega⟩ (by omega)
        (by rw [hm, show t.cx = s.cx by omega]; exact H) (by omega) (by omega) (by omega) (by omega) (by omega) (by omega)
        (by rw [show t.dx = s.dx by omega]; exact q') (by omega)
end Minlz.Encode.Mid
