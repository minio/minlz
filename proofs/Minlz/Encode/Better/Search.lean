import Minlz.Encode.Better.Repeat
import Minlz.Encode.Better.NoRepeat
/-! The better level: the search for a match. -/
namespace Minlz.Encode.Better
open Minlz.Asm
set_option Elab.async false
set_option maxHeartbeats 16000000
-- Lean would unfold loads when it compares them.
variable {p : Par} {v : V} {a : Arch} {W : World} [NoBook W] {src : Bytes} {N N0 N1 B d e last : Nat}

/-- Where the position to go on at is, once it is known. -/
@[reducible] def tmp : V → Arch → R | _, .amd64 => .si | v, .arm64 => nxt v .arm64
/-- `search_loop` from there on. The larger encoders have a block of its own for it. -/
def look (p : Par) : V → Arch → List (Ln Lab)
  | .s, .amd64 => (code p .s .amd64 .search_loop).drop 5
  | .s, .arm64 => (code p .s .arm64 .search_loop).drop 7
  | .b, .amd64 => (code p .b .amd64 .search_loop).drop 5
  | .b, .arm64 => (code p .b .arm64 .search_loop).drop 7
  | v, a => code p v a .check_maxskip_cont
theorem look_ok (E : Env W src v.w (N0 + N1)) (h64 : Fits v W src) (T : Tabs p v N0 N1) (s : St) (I : Srch v a W src (N0 + N1) s e last)
    (k : Next p v a W src (N0 + N1) s.cx) (bx : s.bx = W.tlo) (n : s.cx + 1 ≤ s.get (tmp v a)) : Run (code p v a) W (Fin W src) (look p v a) s := by
  obtain ⟨⟨dx, li, f1, f3, look⟩, f2, H, ⟨l1, l2, l3⟩, ax⟩ := I
  obtain ⟨hN0, hN1, ht⟩ := T
  have T : Tabs p v N0 N1 := ⟨hN0, hN1, ht⟩
  have := E.big
  facts E, H; have := E.tab
  have h64' := h64
  have L : le (at' src) (s.dx + s.cx - W.slo) 8 = le (at' src) s.cx 8 := by congr 1; omega
  dsimp only [tmp] at n
  each <;>
  each_goal
    uc; xt s.cx; xj c
    · exact remainder E h64' _ ⟨by og, by og, by og, by og, look.of (by om)⟩ (by og) H (by og)
    xt1 s.cx; rw [L]
    xt s.cx; xj c1
    · exact four E h64' T k _ ⟨by og, by og, by og, by og, look.of (by om)⟩ (by og) H (by og) (by og) (by og) (by og) (by og) (by og) (by four_bytes trivial, c1) (by og) (by og)
    xt s.cx; xj c2
    · exact no_repeat E h64' T k _ ⟨by og, by og, by og, by og, look.of (by om)⟩ (by og) H (by og) (by og) (by og) (by og) (by og) (by og) (by og)
        (by dsimp only [Cands]; and_intros <;> first | omega | exact hl | (congr 1; omega)) rfl (by og)
    have q := mask_eq c2
    simp only [le_div8] at q
    replace q : Rpt src (s.cx + 1) last 4 := Rpt.both q.symm (by decide) (by decide) rfl (by omega)
    xt s.cx; xj c3
    · exact repeat_back E h64' T k _ ⟨by og, by og, by og, by og, look.of (by om)⟩ (by og) H (by og) (by og) (by og) (by og) (by og) (by og)
        (by exact q.to rfl rfl (by og)) (by og)
    · refine .jmp (back1 E _ H (by og) (by og) (fun h => by first | (cases h; done) | om) (by og) (by og) (by og) (X := s.cx + 5) (by og)
        (by exact q.to rfl rfl (by og)) fun t hu hm h1 h2 h3 q' => ?_)
      simp only [Same, St.get, and_true] at hu
      dsimp only at hm h2
      exact repeat_back E h64' T k t (e := e) (last := last) ⟨by omega, by og, by og, by omega, look.of (by om)⟩ (by omega)
        (by rw [hm, show t.ax = s.ax by omega]; exact H) (by og) (by og) (by og) (by og) (by og) (by og)
        (by rw [show t.cx = s.cx by omega]; exact q') (by og)

theorem search (E : Env W src v.w (N0 + N1)) (h64 : Fits v W src) (T : Tabs p v N0 N1) (s : St) (I : Srch v a W src (N0 + N1) s e last)
    (k : Next p v a W src (N0 + N1) s.cx) : Runs p v a W src .search_loop s := by
  have I' := I
  obtain ⟨⟨dx, li, f1, f3, look⟩, f2, H, ⟨l1, l2, l3⟩, ax⟩ := I
  facts E, H; have := E.tab
  have h64' := h64
  cases v
  case s =>
    cases a <;> dsimp only [V.w, V.top, Fits, V.back, V.free, lim, stop, St.get] at * <;> uc
    · iterate 5 xt1 s.cx
      exact look_ok E h64' T _ ⟨⟨by og, by og, by og, by og, look.of (by om)⟩, by og, H, ⟨by og, by og, by og⟩, by og⟩ k rfl (by og)
    · iterate 7 xt1 s.cx
      exact look_ok E h64' T _ ⟨⟨by og, by og, by og, by og, look.of (by om)⟩, by og, H, ⟨by og, by og, by og⟩, by og⟩ k rfl (by og)
  case b =>
    cases a <;> dsimp only [V.w, V.top, Fits, V.back, V.free, lim, stop, St.get] at * <;> uc
    · iterate 5 xt1 s.cx
      exact look_ok E h64' T _ ⟨⟨by og, by og, by og, by og, look.of (by om)⟩, by og, H, ⟨by og, by og, by og⟩, by og⟩ k rfl (by og)
    · iterate 7 xt1 s.cx
      exact look_ok E h64' T _ ⟨⟨by og, by og, by og, by og, look.of (by om)⟩, by og, H, ⟨by og, by og, by og⟩, by og⟩ k rfl (by og)
  all_goals
    cases a <;> dsimp only [V.w, V.top, Fits, V.back, V.free, lim, stop, St.get] at * <;>
    each_goal
      uc; xe; xj c
      · uc; xe
        exact .jmp (look_ok E h64' T _ ⟨⟨by og, by og, by og, by og, look.of (by om)⟩, by og, H, ⟨by og, by og, by og⟩, by og⟩ k (by og) (by og))
      · xe
        exact .jmp (look_ok E h64' T _ ⟨⟨by og, by og, by og, by og, look.of (by om)⟩, by og, H, ⟨by og, by og, by og⟩, by og⟩ k (by og) (by og))
end Minlz.Encode.Better
