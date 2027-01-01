import Minlz.Encode.Better.Found
/-! The better level: what is written for a repeat. -/
namespace Minlz.Encode.Better
open Minlz.Asm
set_option Elab.async false
set_option maxHeartbeats 16000000
-- Lean would unfold loads when it compares them.
variable {p : Par} {v : V} {a : Arch} {W : World} [NoBook W] {src : Bytes} {N N0 N1 B d e last : Nat}

/-- A repeat from `bx` on, up to `cx + 5` at least; the literals before it are written. -/
theorem repeat_ext (E : Env W src v.w (N0 + N1)) (h64 : Fits v W src) (T : Tabs p v N0 N1) (k : Next p v a W src (N0 + N1) d) (s : St) (R : Reg v a W src s last)
    (H : Blk W src v.w (N0 + N1) s.m B s.ax s.bx last) (hB : B ≤ s.cx + 2) (hd : d ≤ s.cx) (hl : last ≤ s.bx) (bx : s.bx ≤ s.cx + 1)
    (h5 : s.cx + 5 ≤ src.length) (q : Rpt src s.bx last (s.cx + 5 - s.bx)) (ax : s.ax < s.get (lim a)) : Runs p v a W src .emit_literal_done_repeat_emit s := by
  obtain ⟨dx, li, f1, f3, look⟩ := R
  have := E.big
  facts E, H; have := E.tab
  have h64' := h64
  each <;>
  each_goal
    uc; xs
    refine .jmp (MatchLen.call e1 E (s.cx + 5) (s.cx + 5 - last) last (src.length - (s.cx + 5)) _ (by exact H) (by rn) (by rn) (by rn) (by omega) (by omega)
      fun u hu hm q' hq _ _ => ?_)
    renamed at hu
    dsimp only [St.get, rens] at q' hq
    have q := q.app (q'.to (by omega) rfl (Nat.le_refl _))
    dsimp only at hm
    rw [← hm] at H
    uc; xs
    refine .jmp (Rep.call e2 E (by decide) (D := u.ax) (n := s.cx + 5 - s.bx + u.r10) (e := s.bx) (last := last) _ rfl (by (try dsimp only); rw [show u.ax = s.ax by omega]; exact H) (.inl NoBook.bks) (by rn) (by og) (by og) (by og)
      (by og) q fun v hv H' cx' _ => ?_)
    renamed at hv
    dsimp only [St.get, rens] at H' cx'
    rw [show s.bx + (s.cx + 5 - s.bx + u.r10) = v.cx by omega] at H'
    exact behind_repeat E h64' T k v (last := last) ⟨by omega, by og, by og, by omega, look.of (by om)⟩ (H'.up (by omega)) (by omega) (by omega) (by og) (by omega)

/-- A repeat, extended backwards to `bx`: its literals are written, then the repeat. -/
theorem repeat_back (E : Env W src v.w (N0 + N1)) (h64 : Fits v W src) (T : Tabs p v N0 N1) (k : Next p v a W src (N0 + N1) d) (s : St) (R : Reg v a W src s last) (f2 : s.f2 = e)
    (H : Blk W src v.w (N0 + N1) s.m B s.ax e last) (hB : B ≤ s.cx + 2) (hd : d ≤ s.cx) (h1 : e ≤ s.bx) (h2 : s.bx ≤ s.cx + 1) (h3 : last ≤ s.bx)
    (h17 : s.cx + 1 + v.back ≤ src.length) (q : Rpt src s.bx last (s.cx + 5 - s.bx)) (ax : s.ax ≤ s.get (lim a) + 6) : Runs p v a W src .repeat_extend_back_end s := by
  obtain ⟨dx, li, f1, f3, look⟩ := R
  have := E.big
  facts E, H; have := E.tab
  have h64' := h64
  obtain ⟨y, hy⟩ : ∃ y, y = v.pad := ⟨_, rfl⟩
  each <;>
  each_goal
    uc; xs; xj c
    · uc; xs; xj c1
      · obtain rfl : s.bx = e := by omega
        exact repeat_ext E h64' T k _ (last := last) ⟨by og, by og, by og, by og, look.of (by om)⟩ (B := B) (by exact H) (by og) (by og) (by og) (by og) (by og) (by exact q) (by og)
      xs
      refine .jmp (Lit.call e0 E (by decide) (n := s.bx - e) (D := s.ax) _ y (by subst hy; decide) _ rfl (by exact H) (by rn) (by rn) (by omega) (by head_fits) (by og) (by omega) (by omega)
        fun u hu H' cx' _ => ?_)
      renamed at hu
      dsimp only [St.get, rens] at H' cx'
      exact repeat_ext E h64' T k u (last := last) ⟨by omega, by og, by og, by omega, look.of (by om)⟩ (B := B)
        (by rw [show u.bx = e + (s.bx - e) by omega]; exact H') (by omega) (by omega) (by omega) (by omega) (by omega)
        (q.to (by omega) rfl (by omega)) (by og)
    · xs; exact .ret (.inl rfl)
end Minlz.Encode.Better
