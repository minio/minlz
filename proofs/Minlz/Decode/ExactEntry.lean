import Minlz.Decode.ExactOps
/-! The exact loop's entries of the phrase book: from a repeat of up to 29 bytes, some of which are entries, to the next operation. -/
namespace Minlz.Decode
open Minlz.Asm
open Minlz.Block (num length isEntry)
set_option maxHeartbeats 2000000
variable {kd : Kind} {dc : Dct} {a : Arch} {W : World} {M : Nat → Byte} {N last e n : Nat} {r out : Bytes} {s t : St} {b0 b1 b2 : Byte}

/-- An entry is copied, and its length is in `dx`. -/
theorem remain_entered (k : ExactOk dc a W M N) (h : Inv dc W M last r out s) (hr : r.length ≤ N) {A : Nat} (E : EntOk W M (dc.ent e) A)
    (hs : s.si + (dc.ent e).length ≤ W.hi) (q : Same [.ax, .cx, .si, .di, .r8, .r9, .f0, .f1, .f2, .f3] s t) (dx : t.dx = (dc.ent e).length)
    (c : Cpd W s.m t.m s.si A (dc.ent e).length) : DoesE dc a W M (dec dc.dict W.size last r (out ++ dc.ent e)) .remain_copy_done t := by
  obtain ⟨ax, cx, si, di, r8, r9, fr⟩ := q
  dsimp only [St.get] at *
  facts
  have I := fun u m (c' : Cpd W s.m m s.si A (dc.ent e).length) (hm : u.m = m) q si di => h.enter (t := u) E hs (hm ▸ c') q si di
  cases a <;>
  each_goal
    ud; xs
    exact .jmp (k.loop hr (I _ _ c rfl (by exact ⟨ax, cx, r8, r9, fr⟩) (by om) (by om)))

theorem remain_entry_ok (hk : dc.kind.booked = true) (k : ExactOk dc a W M N) (h : Inv dc W M last r out s) (hr : r.length ≤ N)
    (hbx : s.bx = e) (he : e < 65536) : DoesE dc a W M (enter dc.dict dc.ent W.size e last r out) .remain_entry s := by
  have B := k.book hk
  obtain ⟨o, o1, o2, E⟩ := B.ent e he
  have hL := (B.load h he).trans o2
  have hro := B.ro e he
  have done := fun t c => remain_entered (t := t) k h hr E c
  have hfr := h.fr
  obtain ⟨⟨kt, kb, kr⟩, ent, fr, cont, cend⟩ := dc
  obtain rfl : kb = true := hk
  facts; have hE := E.len; have hoff := E.off; have htop := E.top; have hT := B.top
  have ro := E.ro'
  dsimp only at *
  generalize hl : (ent e).length = l at *
  have sizes : ∀ u : St, Same [.ax, .cx, .si, .di, .r8, .r9, .f0, .f1, .f2, .f3] s u → u.m = s.m → u.bx = Dct.base ⟨⟨kt, true, kr⟩, ent, fr, cont, cend⟩ a + o → u.dx = l →
      s.si + l ≤ W.hi → 0 < l → ∀ {x y l'}, Copies .exact ⟨kt, true, kr⟩ a keepR (·.bx) (·.dx) (·.dx) x y l' .remain_copy_done → x ≤ u.dx → u.dx ≤ y →
        DoesE ⟨⟨kt, true, kr⟩, ent, fr, cont, cend⟩ a W M (enter (Dct.dict ⟨⟨kt, true, kr⟩, ent, fr, cont, cend⟩) ent W.size e last r out) l' u := by
    intro u q m ebx edx fit l0 x y l' L hx hy
    obtain ⟨ax, cx, si, di, r8, r9, fr'⟩ := q
    dsimp only [St.get] at *
    refine L u ⟨by om, by om, by om, by om, .inr (.inr fun x w a1 a2 => .inr (.inr (ro x w (by dsimp only at a1; omega) (by dsimp only at a2; omega)))), by om, by om⟩ hx hy fun v q c => ?_
    obtain ⟨ax', cx', si', di', r8', r9', dx', fr''⟩ := q
    dsimp only [St.get] at *
    rw [enter_some (by omega)]
    rw [m, si, ebx, edx] at c
    exact done v fit ⟨ax'.trans ax, cx'.trans cx, si'.trans si, di'.trans di, r8'.trans r8, r9'.trans r9, fr'.trans fr''⟩ (by omega) c
  have hP : Pt s.m s.m (fun i => s.m (i - s.si + (Dct.base ⟨⟨kt, true, kr⟩, ent, fr, cont, cend⟩ a + o))) s.si (s.si + 64) (fun _ => False) := .start
  cases a <;>
  each_goal
    have hf0 := hfr.1; have hf1 := hfr.2.1; have hf2 := hfr.2.2.1; have hf3 := hfr.2.2.2.1
    dsimp only [St.get, Dct.dir, Dct.base] at *
    ud
    try (x1; try dsimp only)
    refine Run.i ?_ ?_
    · run_ok; nw; simp only [hbx, hf1, hf3]; exact Or.inr (Or.inr hro)
    run_next; nw
    simp only [hbx, hf1, hf3, hL]
    xs; xj c
    · -- the end of `dst` is near
      ud; xs; xj c1
      · exact h.none_ (enter_none (by omega)) rfl
      xs; xj c2
      · have l0 : l = 0 := by omega
        rw [enter_some (by omega)]
        refine done _ (by omega) (by same) (by om) ?_
        rw [l0]; exact Cpd.zero
      have S := fun u {x y l'} (L : Copies .exact ⟨kt, true, kr⟩ _ keepR (·.bx) (·.dx) (·.dx) x y l' .remain_copy_done) q m a b => sizes u q m a b (by omega) (by omega) L
      xs; xj c3
      · exact S _ remain_entry_1or2 (by same) rfl (by om) (by om) (by om) (by om)
      xj c3
      · exact S _ remain_entry_3 (by same) rfl (by om) (by om) (by om) (by om)
      xs; xj c3
      · exact S _ remain_entry_4through8 (by same) rfl (by om) (by om) (by om) (by om)
      xs; xj c3
      · exact S _ remain_entry_8through16 (by same) rfl (by om) (by om) (by om) (by om)
      xs; xj c3
      · exact S _ remain_entry_17through32 (by same) rfl (by om) (by om) (by om) (by om)
      · exact .jmp (S _ remain_entry_33through64 (by same) rfl (by om) (by om) (by om) (by om))
    · -- 64 bytes at once
      rw [enter_some (by omega)]
      xs
      have rd : Rds W _ 64 := fun x w a1 a2 => .inr (.inr (ro x w a1 a2))
      xm
      refine .jmp (done _ (by omega) (by same) (by om) (Cpd.of hP (by omega) (by omega) fun i a b => ?_))
      omega

/-! ### Up to 4 literals before an entry -/
abbrev keepE : List R := [.ax, .cx, .si, .di, .r8, .r9, .dx, .bx, .f0, .f1, .f2, .f3, .f4]
theorem fuseE_3 : Copies .exact kd a keepE (·.r8) (fun _ => 3) (fun _ => 3) 3 3 .remain_entry_litcopy_move_3 .remain_entry_lits_done := by copies
theorem fuseE_4 : Copies .exact kd a keepE (·.r8) (fun _ => 4) (fun _ => 4) 4 4 .remain_entry_litcopy_move_4 .remain_entry_lits_done := by copies

theorem remain_entry_lits_ok (hk : dc.kind.booked = true) (k : ExactOk dc a W M N) (h : Inv dc W M last r out s) (hr : r.length ≤ N)
    (hbx : s.bx = e) (he : e < 65536) (hdx : s.get (dc.kind.tag a) + 1 = n) (hn : n ≤ 4) :
    DoesE dc a W M (lits W.size n r out (enter dc.dict dc.ent W.size e last)) .remain_entry_lits s := by
  have go := fun u q => remain_entry_ok (s := u) (last := last) (r := r.drop n) (out := out ++ r.take n) (e := e) hk k q (by simp only [List.length_drop]; omega)
  obtain ⟨⟨kt, kb, kr⟩, ent, fr, cont, cend⟩ := dc
  obtain rfl : kb = true := hk
  facts; have ap := k.bufs.apart
  have fin : n ≤ r.length → W.lo + out.length + n ≤ W.hi → ∀ u : St, Same [.ax, .cx, .si, .di, .r8, .r9, .bx, .f0, .f1, .f2, .f3] s u → u.get (Kind.tag ⟨kt, true, kr⟩ a) = n →
      Cpd W s.m u.m s.si s.r8 n →
      DoesE ⟨⟨kt, true, kr⟩, ent, fr, cont, cend⟩ a W M (enter (Dct.dict ⟨⟨kt, true, kr⟩, ent, fr, cont, cend⟩) ent W.size e last (r.drop n) (out ++ r.take n)) .remain_entry_lits_done u := by
    intro l1 l2 u q un c
    obtain ⟨ax, cx, si, di, r8, r9, bx, fr⟩ := q
    dsimp only [St.get] at ax cx si di r8 r9 bx
    cases a <;> cases kr <;>
    each_goal
      dsimp only [Kind.tag, St.get] at un
      ud; xs
      exact .jmp (go _ (h.lits k.bufs l1 (by omega) c (by exact ⟨ax, cx, r9, fr⟩) rfl (by om) (by om) (by om)) (by om) he)
  cases a <;> cases kr <;>
  each_goal
    dsimp only [Kind.tag, St.get] at hdx fin
    ud; xs; xj c1
    · exact h.none_ (lits_none (by omega)) rfl
    xs; xj c2
    · exact h.none_ (lits_none (by omega)) rfl
    rw [lits_some (by omega) (by omega)]
    have fin := fin (by omega) (by omega)
    have cp : Cp W s.si s.r8 n n := ⟨by omega, by omega, by omega, by omega, .inr (by omega), by omega, by omega⟩
    xs; xj c3
    · obtain rfl : n = 3 := by omega
      exact fuseE_3 _ cp (Nat.le_refl _) (Nat.le_refl _) fun t ⟨ax, cx, si, di, r8, r9, dx, bx, f0, f1, f2, f3, f4, _⟩ c =>
        fin t ⟨ax, cx, si, di, r8, r9, bx, f0, f1, f2, f3, trivial⟩ (by first | exact dx.trans (by om) | exact f4.trans (by om)) c
    xj c4
    · obtain rfl : n = 4 := by omega
      exact fuseE_4 _ cp (Nat.le_refl _) (Nat.le_refl _) fun t ⟨ax, cx, si, di, r8, r9, dx, bx, f0, f1, f2, f3, f4, _⟩ c =>
        fin t ⟨ax, cx, si, di, r8, r9, bx, f0, f1, f2, f3, trivial⟩ (by first | exact dx.trans (by om) | exact f4.trans (by om)) c
    have hP := cp.start s.m
    xm
    exact .jmp (fin _ (by same) (by om) (Cpd.of hP cp.lo cp.hi (by intro i a b; omega)))

/-- A repeat of 1 to 29 bytes in a block that can have entries, `b0` being its tag. -/
theorem remain_repeat_ok (hk : dc.kind.booked = true) (k : ExactOk dc a W M N) (h : Inv dc W M last r out s) (hr : r.length ≤ N)
    (hdx : s.dx = b0.toNat / 8 + 1) (h5 : b0.toNat % 8 = 4) (h6 : b0.toNat / 8 < 29) :
    DoesE dc a W M (dec dc.dict W.size last (b0 :: r) out) .remain_repeat s := by
  have hb := Dct.has_book hk
  have en := fun u e r' (hr' : r'.length ≤ N) q => remain_entry_ok (s := u) (last := last) (r := r') (out := out) (e := e) hk k q hr'
  have li := fun u e n r' (hr' : r'.length ≤ N) q => remain_entry_lits_ok (s := u) (last := last) (r := r') (out := out) (e := e) (n := n) hk k q hr'
  have rp := fun (u : St) (q1 : b0.toNat / 8 < 25) q2 q3 => remain_copy_exec_short_ok (s := u) (n := b0.toNat / 8 + 1) (off := last) (r := r) (out := out) k
    ⟨q2, q3, by omega, by omega⟩ hr (by omega)
  facts; have hdst := k.bufs.dst
  have L1 : 1 ≤ r.length → le s.m (s.r8 + 1 - 1) 1 = num' 1 r := fun _ => h.ld k.bufs (w := 1) (k := 0) (by omega) (by omega)
  have L2 : 2 ≤ r.length → le s.m (s.r8 + 2 - 2) 2 = num' 2 r := fun _ => h.ld k.bufs (w := 2) (k := 0) (by omega) (by omega)
  have I := fun u j (hj : j ≤ r.length) q m (e8 : u.r8 = s.r8 + j) e9 => h.adv (t := u) j last hj e8 e9 hl q m
  obtain ⟨⟨kt, kb, kr⟩, ent, fr, cont, cend⟩ := dc
  obtain rfl : kb = true := hk
  cases a <;> cases kr <;>
  each_goal
    ud; xs; xj c
    · rw [rep_0 (n := b0.toNat / 8 + 1) h5 (not_entry (by omega)) (by omega) h6 rfl]
      exact rp _ (by omega) (h.same (by same) rfl) (by om)
    xs; xj c1
    · ud; xs; xj c2
      · exact h.none_ (en_nil hb ⟨h5, by omega, by omega⟩ (.inr ⟨by omega, by omega⟩)) rfl
      have L2 := L2 (by omega)
      have I := fun u => I u 2 (by omega)
      obtain ⟨b1, b2, r, rfl⟩ : ∃ b1 b2 r', r = b1 :: b2 :: r' := by
        match r, (show 2 ≤ r.length by omega) with
        | b1 :: b2 :: r', _ => exact ⟨_, _, _, rfl⟩
      have L2 : _ = b1.toNat + 256 * (b2.toNat + 256 * 0) := L2
      have l1 := b1.isLt; have l2 := b2.isLt
      simp only [List.length_cons] at hr
      xs; rw [L2]; xj c3
      · rw [en_28 hb h5 (by omega) (by omega)]
        exact en _ _ _ (by omega) (I _ (by same) rfl (by om) (by om)) (by om) (by omega)
      · xs; rw [en_27 hb h5 (by omega)]
        exact .jmp (li _ _ _ _ (by omega) (I _ (by same) rfl (by om) (by om)) (by om) (by omega) (by omt) (by omega))
    · xs; xj c2
      · exact h.none_ (en_nil hb ⟨h5, by omega, by omega⟩ (.inl (List.eq_nil_of_length_eq_zero (by omega)))) rfl
      have L1 := L1 (by omega)
      have I := fun u => I u 1 (by omega)
      obtain ⟨b1, r, rfl⟩ : ∃ b1 r', r = b1 :: r' := by
        match r, (show 1 ≤ r.length by omega) with
        | b1 :: r', _ => exact ⟨_, _, rfl⟩
      have L1 : _ = b1.toNat + 256 * 0 := L1
      have l1 := b1.isLt
      simp only [List.length_cons] at hr
      xs; rw [L1]; xj c3
      · rw [en_26 hb h5 (by omega) (by omega)]
        exact en _ _ _ (by omega) (I _ (by same) rfl (by om) (by om)) (by om) (by omega)
      · xs; rw [en_25 hb h5 (by omega)]
        exact .jmp (li _ _ _ _ (by omega) (I _ (by same) rfl (by om) (by om)) (by om) (by omega) (by omt) (by omega))
end Minlz.Decode
