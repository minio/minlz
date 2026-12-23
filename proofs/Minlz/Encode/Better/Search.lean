import Minlz.Encode.Better.Found
/-! The better level: the search for a match. -/
namespace Minlz.Encode.Better
open Minlz.Asm
open Minlz.Decode (Bytes)
set_option maxHeartbeats 16000000
-- Lean would unfold loads when it compares them.
attribute [local irreducible] Minlz.Asm.le
variable {p : Par} {v : V} {a : Arch} {W : World} {src : Bytes} {N N0 N1 B d e last : Nat}

/-- A repeat from `bx` on, up to `cx + 5` at least; the literals before it are written. -/
theorem repeat_ext (E : Env W src v.w (N0 + N1)) (h64 : src.length ≤ v.top) (T : Tabs p v N0 N1) (k : Next p v a W src (N0 + N1) d) (s : St) (R : Reg v a W src s last)
    (H : Blk W src v.w (N0 + N1) s.m B s.ax s.bx last) (hB : B ≤ s.cx + 2) (hd : d ≤ s.cx) (hl : last ≤ s.bx) (bx : s.bx ≤ s.cx + 1)
    (h5 : s.cx + 5 ≤ src.length) (q : Rpt src s.bx last (s.cx + 5 - s.bx)) (ax : s.ax < s.get (lim a)) : Runs p v a W src .emit_literal_done_repeat_emit s := by
  obtain ⟨dx, li, f1, f3⟩ := R
  have := E.big
  facts E, H; have := E.tab
  have h64' := h64
  each <;>
  · uc; xs
    refine .jmp (MatchLen.call e1 E (s.cx + 5) (s.cx + 5 - last) last (src.length - (s.cx + 5)) _ (by exact H) (by rn) (by rn) (by rn) (by omega) (by omega)
      fun u hu hm q' hq _ => ?_)
    simp only [List.map, Same, St.get, c1.ren, and_true] at hu
    dsimp only [St.get, c1.ren] at q' hq
    have q := q.app (q'.to (by omega) rfl (Nat.le_refl _))
    dsimp only at hm
    rw [← hm] at H
    uc; xs
    refine .jmp (Rep.call e2 E (by decide) (D := u.ax) (n := s.cx + 5 - s.bx + u.r10) (e := s.bx) (last := last) _ rfl (by (try dsimp only); rw [show u.ax = s.ax by omega]; exact H) (by rn) (by og) (by og) (by og)
      (by og) q fun v hv H' cx' => ?_)
    simp only [List.map, Same, St.get, c2.ren, and_true] at hv
    dsimp only [St.get, c2.ren] at H' cx'
    rw [show s.bx + (s.cx + 5 - s.bx + u.r10) = v.cx by omega] at H'
    exact behind_repeat E h64' T k v (last := last) ⟨by omega, by og, by og, by omega⟩ (H'.up (by omega)) (by omega) (by omega) (by og) (by omega)

/-- A repeat, extended backwards to `bx`: its literals are written, then the repeat. -/
theorem repeat_back (E : Env W src v.w (N0 + N1)) (h64 : src.length ≤ v.top) (T : Tabs p v N0 N1) (k : Next p v a W src (N0 + N1) d) (s : St) (R : Reg v a W src s last) (f2 : s.f2 = e)
    (H : Blk W src v.w (N0 + N1) s.m B s.ax e last) (hB : B ≤ s.cx + 2) (hd : d ≤ s.cx) (h1 : e ≤ s.bx) (h2 : s.bx ≤ s.cx + 1) (h3 : last ≤ s.bx)
    (h17 : s.cx + 1 + v.back ≤ src.length) (q : Rpt src s.bx last (s.cx + 5 - s.bx)) (ax : s.ax ≤ s.get (lim a) + 6) : Runs p v a W src .repeat_extend_back_end s := by
  obtain ⟨dx, li, f1, f3⟩ := R
  have := E.big
  facts E, H; have := E.tab
  have h64' := h64
  obtain ⟨y, hy⟩ : ∃ y, y = v.pad := ⟨_, rfl⟩
  each <;>
  · uc; xs; xj c
    · uc; xs; xj c1
      · obtain rfl : s.bx = e := by omega
        exact repeat_ext E h64' T k _ (last := last) ⟨by og, by og, by og, by og⟩ (B := B) (by exact H) (by og) (by og) (by og) (by og) (by og) (by exact q) (by og)
      xs
      refine .jmp (Lit.call e0 E (by decide) (n := s.bx - e) (D := s.ax) _ y (by subst hy; decide) _ rfl (by exact H) (by rn) (by rn) (by omega) (by head_fits) (by og) (by omega) (by omega)
        fun u hu H' cx' => ?_)
      simp only [List.map, Same, St.get, c0.ren, Lit.keep, and_true] at hu
      dsimp only [St.get, c0.ren] at H' cx'
      exact repeat_ext E h64' T k u (last := last) ⟨by omega, by og, by og, by omega⟩ (B := B)
        (by rw [show u.bx = e + (s.bx - e) by omega]; exact H') (by omega) (by omega) (by omega) (by omega) (by omega)
        (q.to (by omega) rfl (by omega)) (by og)
    · xs; exact .ret (.inl rfl)

/-- What was loaded at the two candidates for `cx`, `si` and `r8`. Where offsets are limited, `r10` is the limit. -/
def Cands (v : V) (src : Bytes) (s : St) : Prop := match v with
  | .x => s.r11 = le (at' src) s.si 8 ∧ s.r12 = le (at' src) s.r8 8 ∧ Back 2162685 s.cx s.r10 ∧ s.cx ≤ s.si + 2162685 ∧ s.cx ≤ s.r8 + 2162685
  | _ => s.r10 = le (at' src) s.si 8 ∧ s.r11 = le (at' src) s.r8 8

/-- `candidate` for 4 bytes at `cx` that are also at `si`. -/
theorem four (E : Env W src v.w (N0 + N1)) (h64 : src.length ≤ v.top) (T : Tabs p v N0 N1) (k : Next p v a W src (N0 + N1) d) (s : St) (R : Reg v a W src s last) (f2 : s.f2 = e)
    (H : Blk W src v.w (N0 + N1) s.m B s.ax e last) (hB : B ≤ s.cx + 4) (hd : d ≤ s.cx) (he : e ≤ s.cx) (l1 : s.cx + v.back ≤ src.length) (lt : s.si < s.cx)
    (o2 : s.cx < s.si + 2162688) (q : Rpt src s.cx (s.cx - s.si) 4)
    (n : s.get (nxt v a) < s.get (stop v a) ∧ e ≤ s.get (nxt v a) ∧ last ≤ s.get (nxt v a) ∧ d ≤ s.get (nxt v a) ∧ B ≤ s.get (nxt v a) + 1) (ax : s.ax ≤ s.get (lim a) + 6) :
    Runs p v a W src .candidate_match s :=
  candidate E h64 T k s (o := s.cx - s.si) ⟨R, f2, H, hB, by omega, he, ⟨Nat.le_refl _, by have h8 : 8 ≤ v.back := (by cases v <;> decide); omega⟩, l1, by omega, by omega, q.to rfl rfl (by omega), n, ax⟩

/-- No repeat, and neither candidate has 8 bytes: look for 4. -/
theorem no_repeat (E : Env W src v.w (N0 + N1)) (h64 : src.length ≤ v.top) (T : Tabs p v N0 N1) (k : Next p v a W src (N0 + N1) d) (s : St) (R : Reg v a W src s last) (f2 : s.f2 = e)
    (H : Blk W src v.w (N0 + N1) s.m B s.ax e last) (hB : B ≤ s.cx + 1) (hd : d ≤ s.cx) (he : e ≤ s.cx) (hl : last ≤ s.cx) (n : s.cx + 1 ≤ s.get (nxt v a) ∧ s.get (nxt v a) < s.get (stop v a))
    (bx : s.bx = W.tlo) (lt : s.si < s.cx ∧ s.r8 < s.cx) (cs : Cands v src s) (di : s.di = le (at' src) s.cx 8) (ax : s.ax ≤ s.get (lim a) + 6) :
    Runs p v a W src .no_repeat_found s := by
  obtain ⟨dx, li, f1, f3⟩ := R
  obtain ⟨hN0, hN1, ht⟩ := T
  have T : Tabs p v N0 N1 := ⟨hN0, hN1, ht⟩
  have := E.big
  facts E, H; have := E.tab
  have b8 := le_lt (at' src) s.cx 8
  have h64' := h64
  each <;> dsimp only [Cands] at cs <;>
  · have c5 := cs.1
    first
    | (have c6 := cs.2.1; have hb := cs.2.2.1; have h5 := cs.2.2.2)
    | have c6 := cs.2
    uc; xt s.cx; xj c
    · rw [c5] at c
      exact four E h64' T k _ ⟨by og, by og, by og, by og⟩ (by og) H (by og) (by og) (by og) (by og) (by og) (by og) (by four_bytes di, c) (by og) (by og)
    xt s.cx; xj c1
    · rw [c6] at c1
      uc; xt s.cx; xj c2
      · exact four E h64' T k _ ⟨by og, by og, by og, by og⟩ (by og) H (by og) (by og) (by og) (by og) (by og) (by og) (by four_bytes di, c2) (by og) (by og)
      · xt s.cx
        exact .jmp (four E h64' T k _ ⟨by og, by og, by og, by og⟩ (by og) H (by og) (by og) (by og) (by og) (by og) (by og) (by four_bytes di, c1) (by og) (by og))
    xt s.cx
    exact .jmp (k _ e last ⟨⟨by og, by og, by og, by og⟩, by og, H.up (by og), ⟨by og, by og, by og⟩, by og⟩ (by og))

/-- Where the position to go on at is, once it is known. -/
@[reducible] def tmp : V → Arch → R | _, .amd64 => .si | v, .arm64 => nxt v .arm64
/-- `search_loop` from there on. The larger encoders have a block of its own for it. -/
def look (p : Par) : V → Arch → List (Ln Lab)
  | .s, .amd64 => (code p .s .amd64 .search_loop).drop 5
  | .s, .arm64 => (code p .s .arm64 .search_loop).drop 7
  | v, a => code p v a .check_maxskip_cont
theorem look_ok (E : Env W src v.w (N0 + N1)) (h64 : src.length ≤ v.top) (T : Tabs p v N0 N1) (s : St) (I : Srch v a W src (N0 + N1) s e last)
    (k : Next p v a W src (N0 + N1) s.cx) (bx : s.bx = W.tlo) (n : s.cx + 1 ≤ s.get (tmp v a)) : Run (code p v a) W (Fin W src) (look p v a) s := by
  obtain ⟨⟨dx, li, f1, f3⟩, f2, H, ⟨l1, l2, l3⟩, ax⟩ := I
  obtain ⟨hN0, hN1, ht⟩ := T
  have T : Tabs p v N0 N1 := ⟨hN0, hN1, ht⟩
  have := E.big
  facts E, H; have := E.tab
  have h64' := h64
  have L : le (at' src) (s.dx + s.cx - W.slo) 8 = le (at' src) s.cx 8 := by congr 1; omega
  dsimp only [tmp] at n
  each <;>
  · uc; xt s.cx; xj c
    · exact remainder E h64' _ ⟨by og, by og, by og, by og⟩ (by og) H (by og)
    xt1 s.cx; rw [L]
    xt s.cx; xj c1
    · exact four E h64' T k _ ⟨by og, by og, by og, by og⟩ (by og) H (by og) (by og) (by og) (by og) (by og) (by og) (by four_bytes trivial, c1) (by og) (by og)
    xt s.cx; xj c2
    · exact no_repeat E h64' T k _ ⟨by og, by og, by og, by og⟩ (by og) H (by og) (by og) (by og) (by og) (by og) (by og) (by og)
        (by dsimp only [Cands]; and_intros <;> first | omega | exact hl | (congr 1; omega)) rfl (by og)
    have q := mask_eq c2
    simp only [le_div8] at q
    replace q : Rpt src (s.cx + 1) last 4 := Rpt.both q.symm (by decide) (by decide) rfl (by omega)
    xt s.cx; xj c3
    · exact repeat_back E h64' T k _ ⟨by og, by og, by og, by og⟩ (by og) H (by og) (by og) (by og) (by og) (by og) (by og)
        (by exact q.to rfl rfl (by og)) (by og)
    · refine .jmp (back1 E _ H (by og) (by og) (fun h => by first | (cases h; done) | om) (by og) (by og) (by og) (X := s.cx + 5) (by og)
        (by exact q.to rfl rfl (by og)) fun t hu hm h1 h2 h3 q' => ?_)
      simp only [Same, St.get, and_true] at hu
      dsimp only at hm h2
      exact repeat_back E h64' T k t (e := e) (last := last) ⟨by omega, by og, by og, by omega⟩ (by omega)
        (by rw [hm, show t.ax = s.ax by omega]; exact H) (by og) (by og) (by og) (by og) (by og) (by og)
        (by rw [show t.cx = s.cx by omega]; exact q') (by og)

theorem search (E : Env W src v.w (N0 + N1)) (h64 : src.length ≤ v.top) (T : Tabs p v N0 N1) (s : St) (I : Srch v a W src (N0 + N1) s e last)
    (k : Next p v a W src (N0 + N1) s.cx) : Runs p v a W src .search_loop s := by
  have I' := I
  obtain ⟨⟨dx, li, f1, f3⟩, f2, H, ⟨l1, l2, l3⟩, ax⟩ := I
  facts E, H; have := E.tab
  have h64' := h64
  cases v
  case s =>
    cases a <;> dsimp only [V.w, V.top, V.back, V.free, lim, stop, St.get] at * <;> uc
    · iterate 5 xt1 s.cx
      exact look_ok E h64' T _ ⟨⟨by og, by og, by og, by og⟩, by og, H, ⟨by og, by og, by og⟩, by og⟩ k rfl (by og)
    · iterate 7 xt1 s.cx
      exact look_ok E h64' T _ ⟨⟨by og, by og, by og, by og⟩, by og, H, ⟨by og, by og, by og⟩, by og⟩ k rfl (by og)
  all_goals
    cases a <;> dsimp only [V.w, V.top, V.back, V.free, lim, stop, St.get] at * <;>
    · uc; xe; xj c
      · uc; xe
        exact .jmp (look_ok E h64' T _ ⟨⟨by og, by og, by og, by og⟩, by og, H, ⟨by og, by og, by og⟩, by og⟩ k (by og) (by og))
      · xe
        exact .jmp (look_ok E h64' T _ ⟨⟨by og, by og, by og, by og⟩, by og, H, ⟨by og, by og, by og⟩, by og⟩ k (by og) (by og))
end Minlz.Encode.Better
