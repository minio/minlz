import Minlz.Decode.FastEntry
/-! The fast loop's literals, and repeats, which have the same tags. -/
namespace Minlz.Decode
open Minlz.Asm
open Minlz.Block (num length)
set_option maxHeartbeats 1000000
variable {dc : Dct} {a : Arch} {W : World} {M : Nat → Byte} {N last off n : Nat} {r out : Bytes} {s s' : St} {t : Byte}

/-- Ready to append `n` literals: they are there, and there is room. -/
structure GoL (dc : Dct) (W : World) (M : Nat → Byte) (last n : Nat) (r out : Bytes) (s : St) : Prop where
  inv : Inv dc W M last r out s
  f : Fm W s
  r12 : s.r12 = n
  n0 : 0 < n
  has : n ≤ r.length
  fits : W.lo + out.length + n ≤ W.hi

theorem FastOk.stop' (k : FastOk dc a W M N) (h : Inv dc W M last r out s) : Does dc a W M (dec dc.dict W.size last r out) .fast_end_done s := by
  cases a <;> (ud; exact .jmp (k.rest h))

theorem fast_litcopy_done_ok (k : FastOk dc a W M N) (g : GoL dc W M last n r out s) (hr : r.length ≤ N) (e : Same keepL s s')
    (c : Cpd W s.m s'.m s.si s.r8 n) : Does dc a W M (dec dc.dict W.size last (r.drop n) (out ++ r.take n)) .fast_litcopy_done s' := by
  obtain ⟨ax, cx, dx, bx, si, di, r8, r9, r12, fr⟩ := e
  dsimp only [St.get] at *
  have hsi := g.inv.si; have hdi := g.inv.di; have hf := g.fits; have := k.bufs.hi; have hz := k.bufs.size; have h12 := g.r12
  have h8 := g.inv.r8; have f1 := g.f.dx; have f2 := g.f.bx; have := k.bufs.shi; have hn := g.has; have n0 := g.n0; have hsl := g.inv.slo
  have I : ∀ u : St, Same [.ax, .cx, .r9, .f0, .f1, .f2, .f3] s u → u.m = s'.m → u.r8 = s.r8 + n → u.si = s.si + n → u.di = s.di + n →
      Inv dc W M last (r.drop n) (out ++ r.take n) u := fun u e hm h1 h2 h3 => g.inv.lits k.bufs hn (by omega) c e hm h1 h2 h3
  cases a <;>
  each_goal
    ud; xs; xj h
    · exact k.stop' (I _ (by exact ⟨ax, cx, r9, fr⟩) (by exact rfl) (by om) (by om) (by om))
    · have I' := I { s' with r8 := s'.r8 + s'.r12, si := s'.si + s'.r12, di := s'.di + s'.r12 } ⟨ax, cx, r9, fr⟩ rfl (by om) (by om) (by om)
      obtain ⟨b, r', hb, ld⟩ := I'.tag k.bufs fun q => by have := congrArg List.length q; simp only [List.length_drop, List.length_nil] at this; omega
      have hl := congrArg List.length hb; simp only [List.length_drop, List.length_cons] at hl
      xs; rw [ld]; xj h'
      · exact k.stop' (I _ (by exact ⟨ax, cx, r9, fr⟩) (by exact rfl) (by om) (by om) (by om))
      · xs
        have q := fun u e m r8 si di => k.op (t := b) (r := r') (last := last) (out := out ++ r.take n) (s := u) (by omega) (hb ▸ I u e m r8 si di)
        rw [hb]
        xj c'
        · exact (q _ (by exact ⟨ax, cx, r9, fr⟩) (by exact rfl) (by om) (by om) (by om) ⟨by om, by om⟩ (by om) (by om) (by om)).1 (by omega)
        · exact .jmp ((q _ (by exact ⟨ax, cx, r9, fr⟩) (by exact rfl) (by om) (by om) (by om) ⟨by om, by om⟩ (by om) (by om) (by om)).2 (by omega) (by om))

theorem GoL.cp (g : GoL dc W M last n r out s) (B : Bufs W) (w : Nat) (h : n ≤ w) (h' : s.si + w ≤ W.hi) (h2 : s.r8 + w ≤ W.shi) :
    Cp W s.si s.r8 s.r12 w := by
  have := g.inv.si; have := B.hi; have := B.shi; have := g.r12; have := g.n0; have := g.inv.slo; have := B.apart
  exact ⟨by omega, by omega, by omega, by omega, .inr (by omega), by omega, by omega⟩

/-- Literals of up to 29 bytes, and repeats as short. -/
theorem fast_lit_0_ok (k : FastOk dc a W M N) (h : Inv dc W M last (t :: r) out s) (f : Fm W s) (hr : r.length ≤ N) (h1 : s.r8 < s.dx)
    (h2 : s.si < s.bx) (h3 : s.r11 = t.toNat / 4) (h4 : s.r12 = t.toNat / 8) (h5 : t.toNat % 4 = 0) (h6 : t.toNat / 8 < 29) :
    Does dc a W M (dec dc.dict W.size last (t :: r) out) .fast_lit_0 s := by
  facts; have f1 := f.dx; have f2 := f.bx
  simp only [List.length_cons] at h8
  have I := fun u e m (e8 : u.r8 = s.r8 + 1) e9 => h.adv (t := u) 1 last (by simp only [List.length_cons]; omega) e8 e9 hl e m
  have hr' := fun u (hk : dc.kind.booked = true) (c : s.r11 % 2 = 1) q1 q2 q3 q4 => fast_repeat_ok (s := u) (last := last) (out := out) (b0 := t) hk k q1 q2 hr (by omega) q3 q4 (by omega) h6
  have hp := fun (hk : dc.kind.booked = false) (q : t.toNat % 8 = 4) (ho : out.length ≤ W.size) =>
    rep_0 (dt := dc.dict) (last := last) (r := r) (n := t.toNat / 8 + 1) q (.inl (Dct.no_book hk)) ho h6 rfl
  have g : ∀ u : St, t.toNat / 8 + 1 ≤ r.length → W.lo + out.length + (t.toNat / 8 + 1) ≤ W.hi →
      Same [.ax, .cx, .si, .di, .dx, .bx, .f0, .f1, .f2, .f3] s u → u.m = s.m → u.r8 = s.r8 + 1 → u.r9 = last → u.r12 = s.r12 + 1 →
      GoL dc W M last (t.toNat / 8 + 1) r out u := fun u q1 q2 e m e8 e9 e12 =>
    ⟨I u ⟨e.1, e.2.1, e.2.2.1, e.2.2.2.1, e.2.2.2.2.2.2⟩ m e8 e9, ⟨(congrArg (· + 20) e.2.2.2.2.1).trans f1, (congrArg (· + 20) e.2.2.2.2.2.1).trans f2⟩,
      by omega, by omega, q1, q2⟩
  obtain ⟨⟨kt, kb, kr⟩, ent, fr, cont, cend⟩ := dc
  cases a <;> cases kb <;>
  each_goal
    ud; xs; xj c
    · first
        | exact hr' _ rfl (by omega) (I _ (by same) rfl rfl h9) ⟨f1, f2⟩ h2 (by om)
        | (rw [hp rfl (by omega) (by omega)]
           exact fast_copy_exec_short_ok k ⟨I _ (by same) rfl rfl h9, ⟨f1, f2⟩, by om, by omega, by omega, by om, by omega⟩ hr (by omega))
    · rw [lit_0 (n := t.toNat / 8 + 1) (by omega) h6 rfl]
      xs; xj c1
      · exact h.none_ (lits_none (by omega)) rfl
      xs; xj c2
      · exact h.none_ (lits_none (by omega)) rfl
      rw [lits_some (by omega) (by omega)]
      have g := fun u => g u (by omega) (by omega)
      xs; xj c3
      · have g := g { s with r8 := s.r8 + 1, r12 := s.r12 + 1 } (by same) rfl rfl h9 rfl
        exact fast_lit_0_copy_memmove_move_8through16 _ (g.cp k.bufs 16 (by omega) (by om) (by om)) (by om) (by om)
          fun t e c => fast_litcopy_done_ok k g hr e (by rw [← g.r12]; exact c)
      xs; xj c4
      · have g := g { s with r8 := s.r8 + 1, r12 := s.r12 + 1 } (by same) rfl rfl h9 rfl
        exact fast_lit_0_copy_memmove_move_17through32 _ (g.cp k.bufs _ (by om) (by om) (by om)) (by om) (by om)
          fun t e c => fast_litcopy_done_ok k g hr e (by rw [← g.r12]; exact c)
      · have g := g { s with r8 := s.r8 + 1, r12 := s.r12 + 1 } (by same) rfl rfl h9 rfl
        exact .jmp (fast_lit_0_copy_memmove_move_33through64 _ (g.cp k.bufs _ (by om) (by om) (by om)) (by om) (by om)
          fun t e c => fast_litcopy_done_ok k g hr e (by rw [← g.r12]; exact c))

theorem fast_lit_long (k : FastOk dc a W M N) (g : GoL dc W M last n r out s) (hr : r.length ≤ N) (h1 : 16 < n) (h2 : n ≤ 64) :
    Does dc a W M (dec dc.dict W.size last (r.drop n) (out ++ r.take n)) .fast_litcopy_short_reduced s := by
  have := g.r12; have := g.inv.si; have := g.inv.r8; have := g.has; have := g.fits; have := k.bufs.hi
  have g' : ∀ z c l, GoL dc W M last n r out { s with zf := z, cf := c, lf := l } := fun _ _ _ => ⟨g.inv.same (by same) rfl, ⟨g.f.dx, g.f.bx⟩, g.r12, g.n0, g.has, g.fits⟩
  cases a <;>
  each_goal
    ud; xs; xj c4
    · have g := g' (some (decide (s.r12 = 32))) (some (decide (s.r12 < 32))) none
      exact fast_lit_longer_copy_memmove_move_17through32 _ (g.cp k.bufs _ (by om) (by om) (by om)) (by om) (by om)
        fun t e c => fast_litcopy_done_ok k g hr e (by rw [← g.r12]; exact c)
    · have g := g' (some (decide (s.r12 = 32))) (some (decide (s.r12 < 32))) none
      exact .jmp (fast_lit_longer_copy_memmove_move_33through64 _ (g.cp k.bufs _ (by om) (by om) (by om)) (by om) (by om)
        fun t e c => fast_litcopy_done_ok k g hr e (by rw [← g.r12]; exact c))

/-- From 30 bytes on: `n` literals, or a repeat of `n` bytes. -/
theorem fast_litcopy_long_ok (k : FastOk dc a W M N) (h : Inv dc W M last r out s) (f : Fm W s) (hr : r.length ≤ N) (h1 : 0 < r.length)
    (h2 : s.si + 16 ≤ W.hi) (h4 : s.r12 + 30 = n) (h5 : n < 33554432) :
    (s.r11 % 2 = 1 → Does dc a W M (cpy dc.dict W.size n last r out) .fast_litcopy_long s) ∧
    (s.r11 % 2 = 0 → Does dc a W M (lits W.size n r out (dec dc.dict W.size last)) .fast_litcopy_long s) := by
  facts; have f1 := f.dx; have f2 := f.bx
  refine ⟨fun h3 => ?_, fun h3 => ?_⟩
  · cases a <;>
    each_goal
      ud; xs; xj c
      · exact fast_copy_exec_ok k ⟨h.same (by same) rfl, ⟨f1, f2⟩, by om, by omega, h5, h2, h1⟩ hr
      · omega
  · have g : ∀ u : St, n ≤ r.length → W.lo + out.length + n ≤ W.hi → Same [.ax, .cx, .si, .di, .r8, .r9, .f0, .f1, .f2, .f3] s u → u.m = s.m → u.dx = s.dx → u.bx = s.bx → u.r12 = s.r12 + 30 →
        GoL dc W M last n r out u := fun u q1 q2 e m d b e12 =>
      ⟨h.same e m, ⟨(congrArg (· + 20) d).trans f1, (congrArg (· + 20) b).trans f2⟩, by omega, by omega, q1, q2⟩
    cases a
    · ud; xs; xj c
      · omega
      xs; xj c1
      · exact h.none_ (lits_none (by omega)) rfl
      xs; xj c2
      · exact h.none_ (lits_none (by omega)) rfl
      rw [lits_some (by omega) (by omega)]
      xs; xj c3
      · exact fast_lit_long k (g _ (by omega) (by omega) (by same) rfl rfl rfl rfl) hr (by omega) (by omega)
      · xs; xj c4
        · have g := g { s with r12 := s.r12 + 30 } (by omega) (by omega) (by same) rfl rfl rfl rfl
          have cp := g.cp k.bufs (s.r12 + 30) (by omega) (by om) (by om)
          exact fast_litcopy_aligned s.m _ _ cp (by om) (cp.start s.m) (fun i h1 h2 => by dsimp only at h1 h2; omega) (by om)
            (by om) (by om) (fun _ _ => rfl) (fun _ _ => rfl) (fun _ _ => rfl) (fun _ _ => rfl)
            fun t e c => fast_litcopy_done_ok k g hr e (by rw [← h4]; exact c)
        · omega
    · ud; xs; xj c
      · omega
      xs; xj c1
      · exact h.none_ (lits_none (by omega)) rfl
      xs; xj c2
      · exact h.none_ (lits_none (by omega)) rfl
      rw [lits_some (by omega) (by omega)]
      xs; xj c3
      · exact fast_lit_long k (g _ (by omega) (by omega) (by same) rfl rfl rfl rfl) hr (by omega) (by omega)
      · xs
        have g := g { s with r12 := s.r12 + 30 } (by omega) (by omega) (by same) rfl rfl rfl rfl
        have cp := g.cp k.bufs (s.r12 + 30) (by omega) (by om) (by om)
        exact .jmp (fast_litcopy_by32 s.m _ _ (.inr ⟨cp, rfl⟩) cp.lo cp.hi bhi (by om) .start (Nat.le_refl _) (by om) (by om) (by om)
          fun t e p => fast_litcopy_done_ok k g hr e (by rw [← h4]; exact p.cpd cp.lo cp.hi))
end Minlz.Decode
