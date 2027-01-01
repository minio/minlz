import Minlz.Encode.BetterBook.Repeat
import Minlz.Encode.BetterBook.NoRepeat
/-! The better level with a phrase book: the search for a match, a repeat or an entry. -/
namespace Minlz.Encode.BetterBook
open Minlz.Asm
open Better (Fits Looks)
set_option Elab.async false
set_option maxHeartbeats 16000000
variable {p : Par} {v : V} {a : Arch} {W : World} {src : Bytes} {N N0 N1 B d e last c0 : Nat} {K : Nat → List Byte} {f : Bool}

/-- Where the position to go on at is, once it is known. -/
@[reducible] def tmp : Arch → R | .amd64 => .si | .arm64 => .f4
/-- `search_loop` from there on. The larger encoders have a block of its own for it. -/
def look (p : Par) : V → Arch → List (Ln Lab)
  | .s, .amd64 => (code p .s .amd64 .search_loop).drop 5
  | .s, .arm64 => (code p .s .arm64 .search_loop).drop 7
  | .b, .amd64 => (code p .b .amd64 .search_loop).drop 5
  | .b, .arm64 => (code p .b .arm64 .search_loop).drop 7
  | v, a => code p v a .check_maxskip_cont
theorem look_ok (c : Ctx p v a W src K N0 N1 d f) (s : St) (I : Srch v f W src (N0 + N1) s e last) (hd : d ≤ s.cx) (bx : s.get (tp v) = W.tlo) (n : s.cx + 1 ≤ s.get (tmp a)) :
    Run (code p v a) W (Out W src K) (look p v a) s := by
  obtain ⟨⟨dx, li, f1, f3, look, g1⟩, f2, H, ⟨l1, l2, l3⟩, ax⟩ := I
  have ⟨hN0, hN1, ht⟩ := c.T
  have C := c; have E := c.E; have gv := c.gv
  have := E.big
  facts E, H; have := E.tab
  have h64' := c.h64
  have L : le (at' src) (s.dx + s.cx - W.slo) 8 = le (at' src) s.cx 8 := by congr 1; omega
  cases v <;> cases a <;> dsimp only [Better.V.w, Better.V.top, Fits, Better.V.back, Better.V.free, tp, tmp, St.get] at * <;>
  each_goal
    uc; xt s.cx; xj c1
    · exact remainder E h64' C.hp C.hf _ ⟨by og, by og, by og, by og, look.of (by om), g1⟩ (by og) H (by og)
    xt1 s.cx; rw [L]
    xq s.cx; xj c2
    · exact at_s C _ (e := e) (last := last) (by at_ok trivial, c2) (by given_ok) (by given_ok)
    xq s.cx; xj c3
    · exact no_repeat C _ ⟨by og, by og, by og, by og, look.of (by om), g1⟩ (by og) H (by og) (by og) (by og) (by og) (by og) (by dsimp only [tp, St.get]; first | rfl | omega)
        (by dsimp only [cand, cand2, St.get]; og) (by dsimp only [Cands]; and_intros <;> first | omega | exact hl | (congr 1; omega)) rfl (by og) (by given_ok) (by given_ok)
    have q := mask_eq c3
    simp only [le_div8] at q
    replace q : Rpt src (s.cx + 1) last 4 := Rpt.both q.symm (by decide) (by decide) rfl (by omega)
    xt s.cx; xj c4
    · exact repeat_back C _ ⟨by og, by og, by og, by og, look.of (by om), g1⟩ (by og) (x := s.cx + 1) (by dsimp only [rs, St.get]) H (by og) (by og) (by og) (by og) (by og) (by og)
        (by exact q.to rfl rfl (by og)) (by og)
    · refine .jmp (back1 E _ H (by og) (j := s.cx + 1) (by dsimp only [rs, St.get]) (by dsimp only [rl, St.get]; first | rfl | omega) (by dsimp only [rc, St.get]; omega)
        (by dsimp only [rc, St.get]; omega) (by og) (X := s.cx + 5) (by og) (by exact q.to rfl rfl (by og)) fun t hu hm h1 h2 h3 q' => ?_)
      simp only [Same, St.get, and_true, Fin.isValue, Fin.reduceEq, ↓reduceIte] at hu
      dsimp only at hm
      exact repeat_back C t (e := e) (last := last) ⟨by omega, by og, by og, by omega, look.of (by omega), by omega⟩ (by omega) rfl
        (by rw [hm, show t.ax = s.ax by omega]; exact H) (by og) (by og) h1 (by omega) h3 (by og)
        (by rw [show t.cx = s.cx by omega]; exact q') (by og)

theorem search (c : Ctx p v a W src K N0 N1 d f) (s : St) (I : Srch v f W src (N0 + N1) s e last) (hd : d ≤ s.cx) : Runs p v a W src K .search_loop s := by
  obtain ⟨⟨dx, li, f1, f3, look, g1⟩, f2, H, ⟨l1, l2, l3⟩, ax⟩ := I
  have C := c; have E := c.E
  facts E, H; have := E.tab
  cases v
  case s =>
    cases a <;> dsimp only [Better.V.w, Better.V.top, Better.V.back, Better.V.free, St.get] at * <;> uc
    · iterate 5 xt1 s.cx
      exact look_ok C _ ⟨⟨by og, by og, by og, by og, look.of (by om), g1⟩, by og, H, ⟨by og, by og, by og⟩, by og⟩ hd rfl (by dsimp only [tmp, St.get]; omega)
    · iterate 7 xt1 s.cx
      exact look_ok C _ ⟨⟨by og, by og, by og, by og, look.of (by om), g1⟩, by og, H, ⟨by og, by og, by og⟩, by og⟩ hd rfl (by dsimp only [tmp, St.get]; omega)
  case b =>
    cases a <;> dsimp only [Better.V.w, Better.V.top, Better.V.back, Better.V.free, St.get] at * <;> uc
    · iterate 5 xt1 s.cx
      exact look_ok C _ ⟨⟨by og, by og, by og, by og, look.of (by om), g1⟩, by og, H, ⟨by og, by og, by og⟩, by og⟩ hd rfl (by dsimp only [tmp, St.get]; omega)
    · iterate 7 xt1 s.cx
      exact look_ok C _ ⟨⟨by og, by og, by og, by og, look.of (by om), g1⟩, by og, H, ⟨by og, by og, by og⟩, by og⟩ hd rfl (by dsimp only [tmp, St.get]; omega)
  all_goals
    cases a <;> dsimp only [Better.V.w, Better.V.top, Better.V.back, Better.V.free, St.get] at * <;>
    each_goal
      uc; xe; xj c1
      · uc; xe
        exact .jmp (look_ok C _ ⟨⟨by og, by og, by og, by og, look.of (by om), g1⟩, by og, H, ⟨by og, by og, by og⟩, by og⟩ hd rfl (by dsimp only [tmp, St.get]; omega))
      · xe
        exact .jmp (look_ok C _ ⟨⟨by og, by og, by og, by og, look.of (by om), g1⟩, by og, H, ⟨by og, by og, by og⟩, by og⟩ hd rfl (by dsimp only [tmp, St.get]; omega))
end Minlz.Encode.BetterBook
