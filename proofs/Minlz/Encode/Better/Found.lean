import Minlz.Encode.Better.Fused2AMD64
import Minlz.Encode.Better.Fused2ARM64
import Minlz.Encode.Better.Fused3AMD64
import Minlz.Encode.Better.Fused3ARM64
/-! The better level: a match, from finding it to its copy. -/
namespace Minlz.Encode.Better
open Minlz.Asm
set_option Elab.async false
set_option maxHeartbeats 8000000
variable {p : Par} {v : V} {a : Arch} {W : World} [NoBook W] {src : Bytes} {N N0 N1 B d e last : Nat}

theorem fused2 : Fused2 v a := by cases a; exact fused2_amd64; exact fused2_arm64
theorem fused3 : Fused3 v a := by cases a; exact fused3_amd64; exact fused3_arm64

/-- Which way a match is written, by its literals and its offset: the blocks from `match_length_ok` on. -/
theorem length_ok (E : Env W src v.w (N0 + N1)) (h64 : Fits v W src) (T : Tabs p v N0 N1) (k : Next p v a W src (N0 + N1) d) (hv : v ≠ .s) (s : St) {last o : Nat}
    (F : ∀ t : St, Same [.ax, .bx, .cx, .dx, .di, .r11, .f0, .f1, .f2, .f4, .g 0] s t → t.m = s.m → t.f3 = o → Hit v a W src (N0 + N1) B d t e last o) (f2 : s.f2 = e) (di : s.di = o)
    (small : s.bx < 4294967296) (ax : s.ax + (s.bx - e) + v.head < s.get (lim a)) : Runs p v a W src .match_length_ok s := by
  have G := F { s with f3 := o } (by same) rfl rfl
  have he := G.he; have ho := G.ho; dsimp only at he
  cases v <;> (first | exact absurd rfl hv | skip) <;> cases a <;> (try dsimp only [V.w, V.top, Fits, V.head, lim, stop, St.get] at *) <;>
  each_goal
    uc; xs; xj c
    · refine nolits E h64 T k _ (B := B) (last := last) (o := o) ?_ (by og)
      obtain rfl : e = s.bx := by omega
      exact F _ (by same) rfl di
    xs; xj c1
    · exact lits E h64 T k _ (F _ (by same) rfl di) (by og) (by og) (by og) (by og)
    xs; xj c2
    · exact fused3 E h64 T k (nofun) _ (F _ (by same) rfl di) (by og) (by og) (by og) (by og) (by omega) (by og)
    xs; xj c3
    · exact lits E h64 T k _ (F _ (by same) rfl di) (by og) (by og) (by og) (by og)
    · exact fused2 E h64 T k _ (F _ (by same) rfl di) (by og) (by og) (by og) (by og) (by omega) (by omega) (by og)

/-- A match has been extended both ways. If it is short and far, the search goes on. -/
theorem nolit_end (E : Env W src v.w (N0 + N1)) (h64 : Fits v W src) (T : Tabs p v N0 N1) (k : Next p v a W src (N0 + N1) d) (s : St) {last o : Nat}
    (F : ∀ t : St, Same [.ax, .bx, .cx, .dx, .r11, .f0, .f1, .f2, .f4, .g 0] s t → t.m = s.m → t.di = o → t.f3 = o → Hit v a W src (N0 + N1) B d t e last o) (f2 : s.f2 = e)
    (R : Reg v a W src s last) (cx : s.cx = s.bx + 4) (si : s.si + o = s.cx) (ho : 0 < o) (small : s.cx ≤ src.length)
    (n : s.get (nxt v a) < s.get (stop v a) ∧ e ≤ s.get (nxt v a) ∧ last ≤ s.get (nxt v a) ∧ d ≤ s.get (nxt v a) ∧ B ≤ s.get (nxt v a) + 1)
    (ax : s.ax + (s.bx - e) + v.head < s.get (lim a)) : Runs p v a W src .match_nolit_end s := by
  have G := F { s with di := o, f3 := o } (by same) rfl rfl rfl
  have he := G.he; have ho := G.ho; have H := G.dst; dsimp only at he H
  obtain ⟨dx, li, f1, f3, look⟩ := R
  have := E.small; have := E.big; have := E.top
  have L : v ≠ .s → ∀ t : St, Same [.ax, .bx, .cx, .dx, .r11, .f0, .f1, .f2, .f4, .g 0] s t → t.m = s.m → t.di = o → Runs p v a W src .match_length_ok t := by
    intro hv t ht hm hd
    simp only [Same, St.get, and_true] at ht
    have hl : t.get (lim a) = s.get (lim a) := by cases a <;> dsimp only [lim, St.get] <;> omega
    refine length_ok E h64 T k hv t (e := e) (B := B) (last := last) (o := o) (fun u hu hm' h3 => ?_) (by omega) hd (by omega) (by rw [hl]; omega)
    simp only [Same, St.get, and_true] at hu
    exact F u (by simp only [Same, St.get, and_true]; and_intros <;> omega) (hm'.trans hm) (by omega) h3
  each <;>
  each_goal
    uc; xs
    first
    | (xj c
       · refine nolits E h64 T k _ (B := B) (last := last) (o := o) ?_ (by og)
         obtain rfl : e = s.bx := by omega
         exact F _ (by same) rfl (by og) (by og)
       xs; xj c1
       · exact lits E h64 T k _ (F _ (by same) rfl (by og) (by og)) (by og) (by og) (by og) (by og)
       xs; xj c3
       · exact lits E h64 T k _ (F _ (by same) rfl (by og) (by og)) (by og) (by og) (by og) (by og)
       · exact fused2 E h64 T k _ (F _ (by same) rfl (by og) (by og)) (by og) (by og) (by og) (by og) (by omega) (by omega) (by og))
    | (xj c
       · exact L (nofun) _ (by same) rfl (by og)
       xs; xj c1
       · exact L (nofun) _ (by same) rfl (by og)
       xs; xj c2
       · exact L (nofun) _ (by same) rfl (by og)
       xs
       exact .jmp (k _ e last ⟨⟨by og, by og, by og, by og, look.of (by om)⟩, by og, H.up (by og), ⟨by og, by og, by og⟩, by og⟩ (by og)))

/-- What is kept from finding a match until it is known how long it is. `X` is how far it is known from the start. -/
structure Cand (v : V) (a : Arch) (W : World) (src : Bytes) (N B d X : Nat) (s : St) (e last o : Nat) : Prop where
  reg : Reg v a W src s last
  f2 : s.f2 = e
  dst : Blk W src v.w N s.m B s.ax e last
  tab : B ≤ X
  prog : d < X
  he : e ≤ s.cx
  hX : s.cx + 4 ≤ X ∧ X ≤ src.length
  l1 : s.cx + v.back ≤ src.length
  si : s.si + o = s.cx
  ho : 0 < o ∧ o < 2162688
  q : Rpt src s.cx o (X - s.cx)
  n : s.get (nxt v a) < s.get (stop v a) ∧ e ≤ s.get (nxt v a) ∧ last ≤ s.get (nxt v a) ∧ d ≤ s.get (nxt v a) ∧ B ≤ s.get (nxt v a) + 1
  ax : s.ax ≤ s.get (lim a) + 6

/-- `og`, for a goal about a state whose registers `h` gives by those of an earlier one. They are written out first and `h` is dropped, as `omega`
takes seconds and hundreds of MB to work through so many equations. -/
macro "og" "[" h:ident "]" : tactic => `(tactic|
  ((try dsimp only [V.w, V.top, Fits, V.head, V.back, V.free, V.pad, lim, stop, nxt, St.get]) <;> (try simp only [$h:ident]) <;> (clear $h:ident; omega)))

theorem ext_end (E : Env W src v.w (N0 + N1)) (h64 : Fits v W src) (T : Tabs p v N0 N1) (k : Next p v a W src (N0 + N1) d) (s : St) {X last o : Nat}
    (F : Cand v a W src (N0 + N1) B d X s e last o) : Runs p v a W src .match_extend_back_end s := by
  obtain ⟨R, f2, H, hB, hd, he, hX, l1, si, ⟨o0, o2⟩, q, n, ax⟩ := F
  have R' := R
  obtain ⟨dx, li, f1, f3, look⟩ := R
  have := E.big
  facts E, H
  have h64' := h64
  -- What is known of the match, and what is left of the source, as sums.
  obtain ⟨g, rfl⟩ : ∃ g, X = s.cx + 4 + g := ⟨X - (s.cx + 4), by omega⟩
  obtain ⟨r, hr⟩ : ∃ r, s.cx + 4 + r = src.length := ⟨src.length - (s.cx + 4), by omega⟩
  replace q : Rpt src s.cx o (4 + g) := q.to rfl rfl (by omega)
  each <;>
  each_goal
    uc; xs; xj c
    · uc; xs
      refine .jmp (MatchLen.call e3 E (s.cx + 4) (s.si + 4) o r _ (by exact H) (by rn) (by rn) (by rn) (by omega) (by omega)
        fun u hu hm q' hq mx _ => ?_)
      renamed at hu
      dsimp only [St.get, rens] at q' hq mx
      have m4 := mx g (by omega) (q.tail rfl)
      clear mx
      have q := (q.first 4 (by omega)).app q'
      dsimp only at hm
      refine nolit_end E h64' T k u (e := e) (B := B) (last := last) (o := o) (fun t ht hm' hd h3 => ?_) (by og [hu]) ⟨by og [hu], by og [hu], by og [hu], by og [hu], look.of (by og [hu])⟩ (by og [hu]) (by og [hu]) o0 (by og [hu])
        (by og [hu]) (by og [hu])
      · simp only [Same, St.get, and_true, hu] at ht
        clear hu
        refine ⟨⟨by og [ht], by og [ht], by og [ht], h3, look.of (by og [ht])⟩, ?_, by og [ht], by og [ht], by og [ht], by og [ht], by og [ht], by og [ht], q.to (by og [ht]) rfl (by og [ht]), by omega, hd⟩
        rw [hm', hm, ht.1]; exact H
    · xs; exact .ret (.inl rfl)

theorem candidate (E : Env W src v.w (N0 + N1)) (h64 : Fits v W src) (T : Tabs p v N0 N1) (k : Next p v a W src (N0 + N1) d) (s : St) {last o : Nat}
    (F : Cand v a W src (N0 + N1) B d (s.cx + 4) s e last o) : Runs p v a W src .candidate_match s := by
  have F' := F
  obtain ⟨⟨dx, li, f1, f3, look⟩, f2, H, hB, hd, he, hX, l1, si, ho, q, n, ax⟩ := F
  facts E, H
  have h64' := h64
  each <;>
  each_goal
    uc; xs; xj c
    · exact ext_end E h64' T k _ (B := B) (e := e) (last := last) (X := s.cx + 4) (o := o) ⟨⟨by og, by og, by og, by og, look.of (by om)⟩, by og, by exact H, by og, by og, by og, by og, by og, by og, ho, by exact q, by og, by og⟩
    · refine .jmp (back2 E _ (by exact H) (by og) (by og) (fun h => by first | (cases h; done) | om) (o := o) (by og) (by og) (by og) (by og)
        (X := s.cx + 4) (by og) (by exact q) fun t hu hm h1 h2 h3 q' => ?_)
      simp only [Same, St.get, and_true] at hu
      dsimp only at hm h2
      refine ext_end E h64' T k t (B := B) (e := e) (last := last) (X := s.cx + 4) (o := o) ⟨⟨by omega, by og, by og, by omega, look.of (by om)⟩, by omega, ?_, by og, by og, by og, by og, by og, by og, ho, q', by og, by og⟩
      rw [hm, show t.ax = s.ax by omega]; exact H
end Minlz.Encode.Better
