import Minlz.Decode.ExactEntry
/-! The exact loop: its end, its top, and its literals and repeats, which have the same tags. -/
namespace Minlz.Decode
open Minlz.Asm
open Minlz.Block (num length)
set_option maxHeartbeats 2000000
variable {dc : Dct} {a : Arch} {W : World} {M : Nat → Byte} {N last off n : Nat} {r out : Bytes} {s s' : St} {t : Byte}

/-! ### The end -/
theorem bind_none' {α β} {x : Option α} {f : α → Option β} (h : ∀ y, x = some y → f y = none) : x.bind f = none := by
  cases x with
  | none => rfl
  | some y => exact h y rfl

/-- Without a phrase book every operation appends something, so none fits once `dst` is full. -/
theorem dec_full {dt size} (hb : dt.book = none) (h : out.length = size) : dec dt size last (t :: r) out = none := by
  have c : ∀ n off r, 0 < n → cpy dt size n off r out = none := fun n off r n0 => cpy_none (.inl (by omega))
  rcases (by omega : t.toNat % 8 = 0 ∨ t.toNat % 8 = 4 ∨ t.toNat % 4 = 1 ∨ t.toNat % 4 = 2 ∨ t.toNat % 8 = 3 ∨ t.toNat % 8 = 7)
    with q | q | q | q | q | q
  · rw [dec_lits q]
    exact bind_none' fun ⟨n, r'⟩ e => lits_none (.inr (by have := length_pos e (by decide) (by decide); omega))
  · rw [dec_rep q (.inl hb) (by omega)]; exact bind_none' fun ⟨n, r'⟩ e => c _ _ _ (length_pos e (by decide) (by decide))
  · rw [dec_copy1 q (by omega)]
    exact bind_none' fun ⟨o, r'⟩ _ => bind_none' fun ⟨n, r''⟩ e => c _ _ _ (length_pos e (by decide) (by decide))
  · rw [dec_copy2 q (by omega)]
    exact bind_none' fun ⟨o, r'⟩ _ => bind_none' fun ⟨n, r''⟩ e => c _ _ _ (length_pos e (by decide) (by decide))
  · rw [dec_fused q]; exact bind_none' fun ⟨o, r'⟩ _ => lits_none (.inr (by omega))
  · rw [dec_copy3 q]
    refine bind_none' fun ⟨o, r'⟩ _ => bind_none' fun ⟨n, r''⟩ e => ?_
    have n0 := length_pos e (by decide) (by decide)
    show lits size (t.toNat / 8 % 4) r'' out _ = none
    by_cases z : t.toNat / 8 % 4 = 0
    · rw [z, lits_zero (by omega)]; exact c _ _ _ n0
    · exact lits_none (.inr (by omega))

theorem remain_end_done_ok (B : Bufs W) (h : Inv dc W M last r out s) (e : W.shi ≤ s.r8 ∨ dc.dict.book = none ∧ W.hi ≤ s.si) :
    DoesE dc a W M (dec dc.dict W.size last r out) .remain_end_done s := by
  have hsi := h.si; have h8 := h.r8; have hw := h.hi; have hsl := h.slo; have hax := h.ax; have hcx := h.cx
  have hz : W.size = W.hi - W.lo := rfl
  have b1 := B.dst; have b2 := B.src; have b3 := B.hi; have b4 := B.shi
  have ⟨a0, a1, a3, a4⟩ := B.args
  obtain ⟨⟨kt, kb, kr⟩, ent, fr, cont, cend⟩ := dc
  have nil : r.length = 0 → r = [] := List.eq_nil_of_length_eq_zero
  cases a <;> cases kr <;>
  each_goal
    ud; xs; xj c
    · obtain rfl := nil (by omega)
      exact h.none_ (by rw [dec_nil, ite_eq_right (by omega)]) rfl
    xs; xj c2
    · cases r with
      | nil => simp only [List.length_nil] at h8; omega
      | cons t r => exact h.none_ (dec_full (e.resolve_left (by omega)).1 (by omega)) rfl
    · xs
      obtain rfl := nil (by omega)
      rw [dec_nil, ite_eq_left (by omega)]
      exact .ret ⟨h.keep, h.still, rfl, h.out⟩

theorem remain_end_copy_ok (B : Bufs W) (h : Inv dc W M last r out s) (e : W.shi ≤ s.r8 ∨ dc.dict.book = none ∧ W.hi ≤ s.si) :
    DoesE dc a W M (dec dc.dict W.size last r out) .remain_end_copy s := by
  cases a <;> (ud; exact .jmp (remain_end_done_ok B h e))

/-- `ExactOk.op`, for one block. -/
abbrev OpE (dc : Dct) (a : Arch) (W : World) (M : Nat → Byte) (last : Nat) (t : Byte) (r out : Bytes) (s : St) : Prop :=
  (t.toNat % 4 = 0 → DoesE dc a W M (dec dc.dict W.size last (t :: r) out) .remain_lits s) ∧
  (t.toNat % 4 ≠ 0 → s.get (dc.kind.tag a) = t.toNat % 4 → DoesE dc a W M (dec dc.dict W.size last (t :: r) out) .remain_copy s)

theorem remain_loop_ok (B : Bufs W) (h : Inv dc W M last r out s)
    (op : ∀ t r' u, r = t :: r' → Inv dc W M last (t :: r') out u → u.bx = t.toNat / 4 → OpE dc a W M last t r' out u) :
    DoesE dc a W M (dec dc.dict W.size last r out) .remain_loop s := by
  have hsi := h.si; have h8 := h.r8; have hax := h.ax; have hcx := h.cx; have b4 := B.shi; have hsl := h.slo
  have ec := fun u e m => remain_end_copy_ok (a := a) B (h.same (t := u) e m)
  obtain ⟨⟨kt, kb, kr⟩, ent, fr, cont, cend⟩ := dc
  cases a <;> cases kb <;> cases kr <;>
  each_goal
    ud; xs; xj c
    · exact ec _ (by same) (by exact rfl) (.inl (by om))
    cases r with
    | nil => simp only [List.length_nil] at h8; omega
    | cons b r =>
      simp only [List.length_cons] at h8
      have ld : le s.m s.r8 1 = b.toNat := h.ld B (w := 1) (k := 0) rfl (by simp only [List.length_cons]; omega)
      have q := fun u e m bx => op b r u rfl (h.same (t := u) e m) bx
      xs; rw [ld]
      -- With a phrase book the code goes on when `dst` is full, as an entry may be empty.
      first
        | (xj c1
           · exact ec _ (by same) (by exact rfl) (.inr ⟨rfl, by om⟩)
           xs; xj c2
           · exact (q _ (by same) (by exact rfl) (by om)).2 (by omega) (by omt)
           · exact .jmp ((q _ (by same) (by exact rfl) (by om)).1 (by omega)))
        | (xj c2
           · exact (q _ (by same) (by exact rfl) (by om)).2 (by omega) (by omt)
           · exact .jmp ((q _ (by same) (by exact rfl) (by om)).1 (by omega)))

/-! ### Literals -/
/-- Ready to append `n` literals: they are there, and there is room. -/
structure GoLE (dc : Dct) (W : World) (M : Nat → Byte) (last n : Nat) (r out : Bytes) (s : St) : Prop where
  inv : Inv dc W M last r out s
  dx : s.dx = n
  n0 : 0 < n
  has : n ≤ r.length
  fits : W.lo + out.length + n ≤ W.hi

theorem GoLE.cp (g : GoLE dc W M last n r out s) (B : Bufs W) : Cp W s.si s.r8 s.dx s.dx := by
  have := g.inv.si; have := B.hi; have := B.shi; have := g.dx; have := g.n0; have := g.inv.slo; have := B.apart
  have := g.has; have := g.fits; have := g.inv.r8
  exact ⟨by omega, by omega, by omega, by omega, .inr (by omega), by omega, by omega⟩

theorem remain_litcopy_done_ok (k : ExactOk dc a W M N) (g : GoLE dc W M last n r out s) (hr : r.length ≤ N) (e : Same keepR s s')
    (c : Cpd W s.m s'.m s.si s.r8 s.dx) : DoesE dc a W M (dec dc.dict W.size last (r.drop n) (out ++ r.take n)) .remain_litcopy_done s' := by
  rw [g.dx] at c
  obtain ⟨ax, cx, si, di, r8, r9, dx, fr⟩ := e
  dsimp only [St.get] at *
  have hsi := g.inv.si; have hdi := g.inv.di; have hf := g.fits; have := k.bufs.hi; have hz := k.bufs.size; have h12 := g.dx
  have h8 := g.inv.r8; have hax := g.inv.ax; have hcx := g.inv.cx
  have := k.bufs.shi; have hn := g.has; have n0 := g.n0; have hsl := g.inv.slo
  have I : ∀ u : St, Same [.ax, .cx, .r9, .f0, .f1, .f2, .f3] s u → u.m = s'.m → u.r8 = s.r8 + n → u.si = s.si + n → u.di = s.di + n →
      Inv dc W M last (r.drop n) (out ++ r.take n) u := fun u e hm h1 h2 h3 => g.inv.lits k.bufs hn (by omega) c e hm h1 h2 h3
  have ed := fun u e hm h1 h2 h3 => remain_end_done_ok (a := a) k.bufs (I u e hm h1 h2 h3)
  obtain ⟨⟨kt, kb, kr⟩, ent, fr', cont, cend⟩ := dc
  cases a <;> cases kb <;> cases kr <;>
  each_goal
    ud; xs; xj h
    · exact ed _ (by exact ⟨ax, cx, r9, fr⟩) (by exact rfl) (by om) (by om) (by om) (.inl (by om))
    · have I' := I { s' with r8 := s'.r8 + s'.dx, si := s'.si + s'.dx, di := s'.di + s'.dx } ⟨ax, cx, r9, fr⟩ rfl (by om) (by om) (by om)
      obtain ⟨b, r', hb, ld⟩ := I'.tag k.bufs fun q => by have := congrArg List.length q; simp only [List.length_drop, List.length_nil] at this; omega
      have hl := congrArg List.length hb; simp only [List.length_drop, List.length_cons] at hl
      have q := fun u e m r8 si di bx => k.op (t := b) (r := r') (last := last) (out := out ++ r.take n) (s := u) (by omega) (hb ▸ I u e m r8 si di) bx
      xs; rw [ld]
      first
        | (xj h'
           · exact ed _ (by exact ⟨ax, cx, r9, fr⟩) (by exact rfl) (by om) (by om) (by om) (.inr ⟨rfl, by om⟩)
           xs; rw [hb]; xj c'
           · exact (q _ (by exact ⟨ax, cx, r9, fr⟩) (by exact rfl) (by om) (by om) (by om) (by om)).1 (by omega)
           · exact .jmp ((q _ (by exact ⟨ax, cx, r9, fr⟩) (by exact rfl) (by om) (by om) (by om) (by om)).2 (by omega) (by omt)))
        | (rw [hb]; xj c'
           · exact (q _ (by exact ⟨ax, cx, r9, fr⟩) (by exact rfl) (by om) (by om) (by om) (by om)).1 (by omega)
           · exact .jmp ((q _ (by exact ⟨ax, cx, r9, fr⟩) (by exact rfl) (by om) (by om) (by om) (by om)).2 (by omega) (by omt)))

theorem remain_lit_long (k : ExactOk dc a W M N) (g : GoLE dc W M last n r out s) (hr : r.length ≤ N) (h1 : 16 < n) (h2 : n ≤ 64) :
    DoesE dc a W M (dec dc.dict W.size last (r.drop n) (out ++ r.take n)) .remain_litcopy_short_reduced s := by
  have := g.dx
  have cn := g.cp k.bufs
  have fin := fun t e c => remain_litcopy_done_ok (s' := t) k g hr e c
  cases a <;>
  each_goal
    ud; xs; xj h
    · exact remain_lit_longer_copy_memmove_move_17through32 _ cn (by om) (by om) fin
    · exact .jmp (remain_lit_longer_copy_memmove_move_33through64 _ cn (by om) (by om) fin)

/-- Literals of up to 29 bytes, and repeats as short. -/
theorem remain_lit_0_ok (k : ExactOk dc a W M N) (h : Inv dc W M last (t :: r) out s) (hr : r.length ≤ N) (h3 : s.bx = t.toNat / 4)
    (h4 : s.dx = t.toNat / 8) (h5 : t.toNat % 4 = 0) (h6 : t.toNat / 8 < 29) :
    DoesE dc a W M (dec dc.dict W.size last (t :: r) out) .remain_lit_0 s := by
  facts; have hdst := k.bufs.dst
  simp only [List.length_cons] at h8
  have I := fun u e m (e8 : u.r8 = s.r8 + 1) e9 => h.adv (t := u) 1 last (by simp only [List.length_cons]; omega) e8 e9 hl e m
  have hr' := fun u (hk : dc.kind.booked = true) (c : s.bx % 2 = 1) q1 q2 => remain_repeat_ok (s := u) (last := last) (r := r) (out := out) (b0 := t) hk k q1 hr q2 (by omega) h6
  have hp := fun (hk : dc.kind.booked = false) (q : t.toNat % 8 = 4) (ho : out.length ≤ W.size) =>
    rep_0 (dt := dc.dict) (last := last) (r := r) (n := t.toNat / 8 + 1) q (.inl (Dct.no_book hk)) ho h6 rfl
  have g : ∀ u : St, t.toNat / 8 + 1 ≤ r.length → W.lo + out.length + (t.toNat / 8 + 1) ≤ W.hi →
      Same [.ax, .cx, .si, .di, .f0, .f1, .f2, .f3] s u → u.m = s.m → u.r8 = s.r8 + 1 → u.r9 = last → u.dx = s.dx + 1 →
      GoLE dc W M last (t.toNat / 8 + 1) r out u := fun u q1 q2 e m e8 e9 d =>
    ⟨I u e m e8 e9, by omega, by omega, q1, q2⟩
  obtain ⟨⟨kt, kb, kr⟩, ent, fr, cont, cend⟩ := dc
  cases a <;> cases kb <;>
  each_goal
    ud; xs; xj c
    · first
        | exact hr' _ rfl (by omega) (I _ (by same) rfl rfl h9) (by om)
        | (rw [hp rfl (by omega) (by omega)]
           exact remain_copy_exec_short_ok k ⟨I _ (by same) rfl rfl h9, by om, by omega, by omega⟩ hr (by omega))
    · rw [lit_0 (n := t.toNat / 8 + 1) (by omega) h6 rfl]
      xs; xj c1
      · exact h.none_ (lits_none (by omega)) rfl
      xs; xj c2
      · exact h.none_ (lits_none (by omega)) rfl
      rw [lits_some (by omega) (by omega)]
      have g := g { s with r8 := s.r8 + 1, dx := s.dx + 1 } (by omega) (by omega) (by same) rfl rfl h9 rfl
      have cn := g.cp k.bufs
      have fin := fun t e c => remain_litcopy_done_ok (s' := t) k g hr e c
      xs; xj c3
      · exact remain_lit_0_copy_memmove_move_1or2 _ cn (by om) (by om) fin
      xj c4
      · exact remain_lit_0_copy_memmove_move_3 _ cn (by om) (by om) fin
      xs; xj c5
      · exact remain_lit_0_copy_memmove_move_4through8 _ cn (by om) (by om) fin
      xs; xj c6
      · exact remain_lit_0_copy_memmove_move_8through16 _ cn (by om) (by om) fin
      xs; xj c7
      · exact remain_lit_0_copy_memmove_move_17through32 _ cn (by om) (by om) fin
      · exact .jmp (remain_lit_0_copy_memmove_move_33through64 _ cn (by om) (by om) fin)

/-- From 30 bytes on: `n` literals, or a repeat of `n` bytes. -/
theorem remain_litcopy_long_ok (k : ExactOk dc a W M N) (h : Inv dc W M last r out s) (hr : r.length ≤ N) (h4 : s.dx + 30 = n) (h5 : n < 33554432) :
    (s.bx % 2 = 1 → DoesE dc a W M (cpy dc.dict W.size n last r out) .remain_litcopy_long s) ∧
    (s.bx % 2 = 0 → DoesE dc a W M (lits W.size n r out (dec dc.dict W.size last)) .remain_litcopy_long s) := by
  facts; have hdst := k.bufs.dst
  refine ⟨fun h3 => ?_, fun h3 => ?_⟩
  · cases a <;>
    each_goal
      ud; xs; xj c
      · exact remain_copy_exec_ok k ⟨h.same (by same) rfl, by om, by omega, h5⟩ hr
      · omega
  · have g : ∀ u : St, n ≤ r.length → W.lo + out.length + n ≤ W.hi → Same [.ax, .cx, .si, .di, .r8, .r9, .f0, .f1, .f2, .f3] s u → u.m = s.m → u.dx = s.dx + 30 →
        GoLE dc W M last n r out u := fun u q1 q2 e m d => ⟨h.same e m, by omega, by omega, q1, q2⟩
    cases a
    · ud; xs; xj c
      · omega
      xs; xj c1
      · exact h.none_ (lits_none (by omega)) rfl
      xs; xj c2
      · exact h.none_ (lits_none (by omega)) rfl
      rw [lits_some (by omega) (by omega)]
      xs; xj c3
      · exact remain_lit_long k (g _ (by omega) (by omega) (by same) rfl rfl) hr (by omega) (by omega)
      · xs; xj c4
        · have g := g { s with dx := s.dx + 30 } (by omega) (by omega) (by same) rfl rfl
          have cp := g.cp k.bufs
          exact remain_litcopy_aligned s.m _ _ cp (by om) (cp.start s.m) (fun i h1 h2 => by dsimp only at h1 h2; omega) (by om)
            (by om) (by om) (fun _ _ => rfl) (fun _ _ => rfl) (fun _ _ => rfl) (fun _ _ => rfl)
            fun t e c => remain_litcopy_done_ok k g hr e c
        · omega
    · ud; xs; xj c
      · omega
      xs; xj c1
      · exact h.none_ (lits_none (by omega)) rfl
      xs; xj c2
      · exact h.none_ (lits_none (by omega)) rfl
      rw [lits_some (by omega) (by omega)]
      xs; xj c3
      · exact remain_lit_long k (g _ (by omega) (by omega) (by same) rfl rfl) hr (by omega) (by omega)
      · xs
        have g := g { s with dx := s.dx + 30 } (by omega) (by omega) (by same) rfl rfl
        have cp := g.cp k.bufs
        exact .jmp (remain_litcopy_by32 s.m _ _ (.inr ⟨cp, rfl⟩) cp.lo cp.hi bhi (by om) .start (Nat.le_refl _) (by om) (by om) (by om)
          fun t e p => remain_litcopy_done_ok k g hr e (p.cpd cp.lo cp.hi))

/-! ### From the tag -/
theorem num'_nil (w : Nat) : num' w [] = 0 := by cases w <;> rfl
theorem num'_tail (w : Nat) (r : Bytes) : num' (w + 1) r / 256 = num' w (r.drop 1) := by
  cases r with
  | nil => simp [num'_nil]
  | cons b r => have := b.isLt; simp only [num', List.drop_succ_cons, List.drop_zero]; omega

theorem remain_lits_ok (k : ExactOk dc a W M N) (h : Inv dc W M last (t :: r) out s) (hr : r.length ≤ N) (h3 : s.bx = t.toNat / 4) (h5 : t.toNat % 4 = 0) :
    DoesE dc a W M (dec dc.dict W.size last (t :: r) out) .remain_lits s := by
  facts; have hdst := k.bufs.dst; have tl := t.isLt
  simp only [List.length_cons] at h8
  have L (x j w) (hx : x = s.r8 + j) (hw : w + j ≤ r.length + 1) : le s.m x w = num' w ((t :: r).drop j) :=
    h.ld k.bufs hx (by simp only [List.length_cons]; omega)
  have L1 : 1 ≤ r.length → le s.m (s.r8 + 2 - 1) 1 = num' 1 r := fun _ => L _ 1 1 (by omega) (by omega)
  have L2 : 2 ≤ r.length → le s.m (s.r8 + 3 - 2) 2 = num' 2 r := fun _ => L _ 1 2 (by omega) (by omega)
  have L3 : 3 ≤ r.length → le s.m (s.r8 + 4 - 4) 4 = t.toNat + 256 * num' 3 r := fun _ => L _ 0 4 (by omega) (by omega)
  have cut : ∀ w, t.toNat / 8 = 28 + w → 0 < w → r.length < w → dec dc.dict W.size last (t :: r) out = none := by
    intro w hv w0 c
    by_cases e : t.toNat % 8 = 0
    · rw [lit_x w e hv w0, num_cut c]; rfl
    · rw [rep_x w (by omega) (by omega) hv w0, num_cut c]; rfl
  have fin : ∀ (w : Nat) (u : St), 0 < w → w ≤ 3 → w ≤ r.length → t.toNat / 8 = 28 + w → Same [.ax, .cx, .si, .di, .r9, .bx, .f0, .f1, .f2, .f3] s u → u.m = s.m →
      u.r8 = s.r8 + (w + 1) → u.dx = num' w r → DoesE dc a W M (dec dc.dict W.size last (t :: r) out) .remain_litcopy_long u := by
    intro w u w0 w3 wr hv e m e8 e12
    have hb := num'_lt w r
    have hw : 256 ^ w ≤ 16777216 := Nat.pow_le_pow_right (by decide) w3
    have I := h.adv (t := u) (w + 1) last (by simp only [List.length_cons]; omega) e8 (e.2.2.2.2.1.trans h9) hl ⟨e.1, e.2.1, e.2.2.1, e.2.2.2.1, e.2.2.2.2.2.2⟩ m
    obtain ⟨_, _, _, _, _, bx, fr⟩ := e
    dsimp only [St.get] at *
    have q := remain_litcopy_long_ok k I (by simp only [List.length_drop, List.length_cons]; omega) (n := 30 + num' w r) (by omega) (by omega)
    by_cases c : t.toNat % 8 = 0
    · rw [lit_x w c hv w0, num_eq wr]; exact q.2 (by omega)
    · rw [rep_x w (by omega) (by omega) hv w0, num_eq wr]; exact q.1 (by omega)
  cases a <;>
  each_goal
    ud; xs; xj c
    · exact remain_lit_0_ok k (h.same (by same) rfl) hr h3 (by om) h5 (by omega)
    xs; xj c1
    · ud; xs; xj q
      · exact h.none_ (cut 2 (by omega) (by decide) (by omega)) rfl
      · xs
        have L2 := L2 (by omega)
        exact .jmp (fin 2 _ (by decide) (by decide) (by omega) (by omega) (by same) rfl (by om) (by om))
    xj c2
    · ud; xs; xj q
      · exact h.none_ (cut 3 (by omega) (by decide) (by omega)) rfl
      · xs
        have L3 := L3 (by omega)
        have B3 : num' 3 r < 16777216 := num'_lt 3 r
        exact .jmp (fin 3 _ (by decide) (by decide) (by omega) (by omega) (by same) rfl (by om) (by om))
    xs; xj q
    · exact h.none_ (cut 1 (by omega) (by decide) (by omega)) rfl
    · xs
      have L1 := L1 (by omega)
      exact .jmp (fin 1 _ (by decide) (by decide) (by omega) (by omega) (by same) rfl (by om) (by om))
end Minlz.Decode
