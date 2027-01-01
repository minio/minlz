import Minlz.Encode.BetterBook.Long
/-! The better level with a phrase book: from the candidate for a match to its length. -/
namespace Minlz.Encode.BetterBook
open Minlz.Asm
open Better (Fits Looks)
set_option Elab.async false
set_option maxHeartbeats 8000000
variable {p : Par} {v : V} {a : Arch} {W : World} {src : Bytes} {N N0 N1 B d e last o x : Nat} {K : Nat → List Byte} {f : Bool}

/-- What is kept from finding a match until it is known how long it is. `X` is how far it is known from the start. -/
structure Cand (v : V) (f : Bool) (W : World) (src : Bytes) (N B d X : Nat) (s : St) (e last o : Nat) : Prop where
  reg : Reg v f W src s last
  f2 : s.f2 = e
  dst : Blk W src v.w N s.m B s.ax e last
  tab : B ≤ X
  prog : d < X
  he : e ≤ s.cx
  hX : s.cx + 4 ≤ X ∧ X ≤ src.length
  l1 : s.cx + v.back ≤ src.length
  si : s.get (cand v) + o = s.cx
  ho : 0 < o ∧ o < 2162688
  q : Rpt src s.cx o (X - s.cx)
  n : s.f4 < s.f1 ∧ e ≤ s.f4 ∧ last ≤ s.f4 ∧ d ≤ s.f4 ∧ B ≤ s.f4 + 1
  ax : s.ax ≤ s.f0 + 6
  marks : Marks B d last s

/-- A match has been extended both ways. If it is short and far, the search goes on. -/
theorem nolit_end (c : Ctx p v a W src K N0 N1 d f) (s : St) (R : Reg v f W src s last) (f2 : s.f2 = e) (H : Blk W src v.w (N0 + N1) s.m B s.ax e last)
    (hB : B ≤ s.cx + s.r11) (hd : d < s.cx + s.r11) (cx : s.cx = s.bx + 4) (he : e ≤ s.bx) (hl : s.cx + s.r11 ≤ src.length) (l1 : s.bx + v.back ≤ src.length)
    (q : Rpt src s.bx o (4 + s.r11)) (ho : 0 < o ∧ o ≤ s.bx ∧ o < 2162688) (si : s.get (cand v) + o = s.cx)
    (n : s.f4 < s.f1 ∧ e ≤ s.f4 ∧ last ≤ s.f4 ∧ d ≤ s.f4 ∧ B ≤ s.f4 + 1) (ax : s.ax + (s.bx - e) + v.head < s.f0) (M : Marks B d last s) :
    Runs p v a W src K .match_nolit_end s := by
  obtain ⟨dx, li, f1, f3, look, g1⟩ := R
  have := c.E.small; have := c.E.big; have ⟨_, _, _⟩ := c.E.top; have := c.E.len
  have G : ∀ t : St, Same [.ax, .bx, .cx, .dx, .r11, .f0, .f1, .f2, .f3, .g 0, .g 1] s t → t.m = s.m → t.di = o → Met v f W src (N0 + N1) B d t e last o := by
    intro t h m hdi
    simp only [Same, St.get, and_true] at h
    obtain ⟨r1, r2, r3, r4, r5, r6, r7, r8, r9, r10, r11⟩ := h
    exact ⟨⟨⟨by omega, by omega, by omega, by omega, look.of r10, by omega⟩, by rw [m, r1]; exact H, by omega, by omega, by omega, by omega, by omega, by omega,
      by rw [r2, r5]; exact q, by omega, hdi⟩, by omega, by rw [r1, r2, r6]; exact ax⟩
  have L : ∀ t : St, Same [.ax, .bx, .cx, .dx, .r11, .f0, .f1, .f2, .f3, .g 0, .g 1] s t → t.m = s.m → t.di = o → Same [.g 7, .g 8, .g 9, .g 10] s t →
      Run (code p v a) W (Out W src K) (long p v a) t := fun t h m hdi hm => length_ok c t (G t h m hdi) (M.to hm)
  cases v <;> cases a <;> (try dsimp only [Better.V.w, Better.V.top, Better.V.back, Better.V.free, Better.V.head, cand, St.get] at *) <;>
  each_goal
    uc
    first
    | (xe1; xe1; exact L _ (by same) rfl (by om) (by same))
    | (xs; xj c0
       · exact L _ (by same) rfl (by om) (by same)
       xs; xj c1
       · exact L _ (by same) rfl (by om) (by same)
       xs; xj c2
       · exact L _ (by same) rfl (by om) (by same)
       xs
       exact .jmp (c.own _ e last ⟨⟨by og, by og, by og, by og, look.of (by om), g1⟩, by og, H.up (by og), ⟨by og, by og, by og⟩, by og⟩ (by og)))

theorem ext_end (c : Ctx p v a W src K N0 N1 d f) (s : St) {X : Nat} (F : Cand v f W src (N0 + N1) B d X s e last o) : Runs p v a W src K .match_extend_back_end s := by
  obtain ⟨⟨dx, li, f1, f3, look, g1⟩, f2, H, hB, hd, he, hX, l1, si, ⟨o0, o2⟩, q, n, ax, M⟩ := F
  have E := c.E
  have := E.big
  facts E, H
  have h64' := c.h64
  -- What is known of the match, and what is left of the source, as sums.
  obtain ⟨g, rfl⟩ : ∃ g, X = s.cx + 4 + g := ⟨X - (s.cx + 4), by omega⟩
  obtain ⟨r, hr⟩ : ∃ r, s.cx + 4 + r = src.length := ⟨src.length - (s.cx + 4), by omega⟩
  replace q : Rpt src s.cx o (4 + g) := q.to rfl rfl (by omega)
  cases v <;> cases a <;> (try dsimp only [Better.V.w, Better.V.top, Fits, Better.V.back, Better.V.free, Better.V.head, cand, St.get] at *) <;>
  each_goal
    uc; xs; xj c0
    · uc; xs
      refine .jmp (MatchLen.call e7 E (s.cx + 4) (s.cx - o + 4) o r _ (by exact H) (by rn) (by rn) (by rn) (by omega) (by omega)
        fun u hu hm q' hq mx sl => ?_)
      renamed at hu
      dsimp only [St.get, rens] at q' hq mx
      have m4 := mx g (by omega) (q.tail rfl)
      clear mx
      have q := (q.first 4 (by omega)).app q'
      dsimp only at hm
      rw [← hm] at H
      refine nolit_end c u (e := e) (B := B) (last := last) (o := o) ⟨by omega, by og, by og, by omega, look.of (sl 0), (sl 1).trans g1⟩ (by omega)
        (by rw [show u.ax = s.ax by omega]; exact H) (by omega) (by omega) (by omega) (by omega) (by omega) (by og)
        (by rw [show u.bx = s.cx by omega]; exact q) (by omega) (by dsimp only [cand, St.get]; omega) (by omega) (by og) (M.to ⟨sl 7, sl 8, sl 9, sl 10, trivial⟩)
    · xs; exact .ret (.inl rfl)

/-- A match was found: 4 bytes at `cx` are also at the candidate. -/
theorem candidate (c : Ctx p v a W src K N0 N1 d f) (s : St) (F : Cand v f W src (N0 + N1) B d (s.cx + 4) s e last o) : Runs p v a W src K .candidate_match s := by
  obtain ⟨⟨dx, li, f1, f3, look, g1⟩, f2, H, hB, hd, he, hX, l1, si, ho, q, n, ax, M⟩ := F
  have E := c.E
  facts E, H
  cases v <;> cases a <;> (try dsimp only [Better.V.w, Better.V.top, Better.V.back, Better.V.free, cand, St.get] at *) <;>
  each_goal
    uc; xs; xj c0
    · exact ext_end c _ (B := B) (e := e) (last := last) (X := s.cx + 4) (o := o)
        ⟨⟨by og, by og, by og, by og, look.of (by om), g1⟩, by og, by exact H, by og, by og, by og, by og, by og, by dsimp only [cand, St.get]; omega, ho, by exact q, by og, by og, M.to (by same)⟩
    · refine .jmp (back2 E _ (by exact H) (by og) (j := s.cx) rfl (by dsimp only [low, St.get]; first | exact f2 | rfl | omega) (o := o) (by dsimp only [cand, St.get]; omega)
        (by dsimp only [cand, St.get]; omega) ho.1 he (X := s.cx + 4) (by og) (by exact q) fun t hu hm h1 h2 h3 q' => ?_)
      have M' := M.to (t := t) (Same.trans (by same) hu.sub)
      simp only [Same, St.get, and_true] at hu
      dsimp only at hm h2
      rw [← hm] at H
      exact ext_end c t (B := B) (e := e) (last := last) (X := s.cx + 4) (o := o) ⟨⟨by omega, by og, by og, by omega, look.of (by omega), by omega⟩, by omega,
        by rw [show t.ax = s.ax by omega]; exact H, by og, by og, by og, by og, by og, h3, ho, q', by og, by og, M'⟩
end Minlz.Encode.BetterBook
