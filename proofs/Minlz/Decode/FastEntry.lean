import Minlz.Decode.FastCopies
import Minlz.Decode.Enter
/-! The fast loop's entries of the phrase book: from a repeat of up to 29 bytes, some of which are entries, to the next tag. -/
namespace Minlz.Decode
open Minlz.Asm
open Minlz.Block (num length isEntry)
set_option maxHeartbeats 2000000
variable {dc : Dct} {a : Arch} {W : World} {M : Nat → Byte} {N last e n : Nat} {r out : Bytes} {s t : St} {b0 b1 b2 : Byte}

theorem BookOk.load (B : BookOk dc a W M) (h : Inv dc W M last r out s) (he : e < 65536) : le s.m (dc.dir a + e * 4) 4 = le M (dc.dir a + e * 4) 4 :=
  le_congr fun j hj => h.keep _ (by have := B.off e he; omega)

/-- An entry is copied, and its length is in `r12`. -/
theorem fast_entered (k : FastOk dc a W M N) (h : Inv dc W M last r out s) (f : Fm W s) (hr : r.length ≤ N) {A : Nat} (E : EntOk W M (dc.ent e) A)
    (hs : s.si + (dc.ent e).length ≤ W.hi) (q : Same [.ax, .cx, .dx, .bx, .si, .di, .r8, .r9, .f0, .f1, .f2, .f3] s t) (r12 : t.r12 = (dc.ent e).length)
    (r10 : t.r10 = num' 1 r) (c : Cpd W s.m t.m s.si A (dc.ent e).length) : Does dc a W M (dec dc.dict W.size last r (out ++ dc.ent e)) .fast_copy_done t := by
  obtain ⟨ax, cx, dx, bx, si, di, r8, r9, fr⟩ := q
  dsimp only [St.get] at *
  facts; have f1 := f.dx; have f2 := f.bx
  have I := fun u m (c' : Cpd W s.m m s.si A (dc.ent e).length) (hm : u.m = m) q si di => h.enter (t := u) E hs (hm ▸ c') q si di
  have := num'_lt 1 r
  cases a <;>
  each_goal
    ud; xs; xj h'
    · exact k.nofetch hr (I _ _ c rfl (by exact ⟨ax, cx, r8, r9, fr⟩) (by om) (by om)) ⟨by om, by om⟩ h' (by om) (by om)
    · exact .jmp (k.stop (I _ _ c rfl (by exact ⟨ax, cx, r8, r9, fr⟩) (by om) (by om)))

theorem Cpd.zero {W m D S} : Cpd W m m D S 0 := ⟨fun _ h => absurd h (Nat.not_lt_zero _), fun _ _ _ => rfl, fun _ _ => rfl⟩

theorem fast_entry_ok (hk : dc.kind.booked = true) (k : FastOk dc a W M N) (h : Inv dc W M last r out s) (f : Fm W s) (hr : r.length ≤ N) (h1 : 0 < r.length)
    (h11 : s.r11 = e) (he : e < 65536) : Does dc a W M (enter dc.dict dc.ent W.size e last r out) .fast_entry s := by
  have B := k.book hk
  obtain ⟨o, o1, o2, E⟩ := B.ent e he
  have hL := (B.load h he).trans o2
  have hro := B.ro e he
  have done := fun t c => fast_entered (t := t) k h f hr E c
  have hfr := h.fr
  obtain ⟨⟨kt, kb, kr⟩, ent, fr, cont, cend⟩ := dc
  obtain rfl : kb = true := hk
  facts; have f1 := f.dx; have f2 := f.bx; have hE := E.len; have hoff := E.off; have htop := E.top; have hT := B.top
  have ro := E.ro'
  have tag : le s.m s.r8 1 = num' 1 r := h.ld k.bufs (w := 1) (k := 0) rfl (by omega)
  dsimp only at *
  generalize hl : (ent e).length = l at *
  have sizes : ∀ u : St, Same [.ax, .cx, .dx, .bx, .si, .di, .r8, .r9, .f0, .f1, .f2, .f3] s u → u.m = s.m → u.r11 = Dct.base ⟨⟨kt, true, kr⟩, ent, fr, cont, cend⟩ a + o → u.r12 = l →
      u.r10 = num' 1 r → s.si + l ≤ W.hi → 0 < l → ∀ {x y l'}, Copies .fast ⟨kt, true, kr⟩ a keepF (·.r11) (·.r12) (·.r12) x y l' .fast_copy_done → x ≤ u.r12 → u.r12 ≤ y →
        Does ⟨⟨kt, true, kr⟩, ent, fr, cont, cend⟩ a W M (enter (Dct.dict ⟨⟨kt, true, kr⟩, ent, fr, cont, cend⟩) ent W.size e last r out) l' u := by
    intro u q m e11 e12 e10 fit l0 x y l' L hx hy
    obtain ⟨ax, cx, dx, bx, si, di, r8, r9, fr'⟩ := q
    dsimp only [St.get] at *
    refine L u ⟨by om, by om, by om, by om, .inr (.inr fun x w a1 a2 => .inr (.inr (ro x w (by dsimp only at a1; omega) (by dsimp only at a2; omega)))), by om, by om⟩ hx hy fun v q c => ?_
    obtain ⟨ax', cx', dx', bx', si', di', r8', r9', r10', r12', fr''⟩ := q
    dsimp only [St.get] at *
    rw [enter_some (by omega)]
    rw [m, si, e11, e12] at c
    exact done v fit ⟨ax'.trans ax, cx'.trans cx, dx'.trans dx, bx'.trans bx, si'.trans si, di'.trans di, r8'.trans r8, r9'.trans r9, fr'.trans fr''⟩ (by omega) (by omega) c
  have hP : Pt s.m s.m (fun i => s.m (i - s.si + (Dct.base ⟨⟨kt, true, kr⟩, ent, fr, cont, cend⟩ a + o))) s.si (s.si + 64) (fun _ => False) := .start
  cases a <;>
  each_goal
    have hf0 := hfr.1; have hf1 := hfr.2.1; have hf2 := hfr.2.2.1; have hf3 := hfr.2.2.2.1
    dsimp only [St.get, Dct.dir, Dct.base] at *
    ud
    try (x1; try dsimp only)
    refine Run.i ?_ ?_
    · run_ok; nw; simp only [h11, hf1, hf3]; exact Or.inr (Or.inr hro)
    run_next; nw
    simp only [h11, hf1, hf3, hL]
    xs; xj c
    · -- the end of `dst` is near
      ud; xs; xj c1
      · exact h.none_ (enter_none (by omega)) rfl
      xs; rw [tag]; xj c2
      · have l0 : l = 0 := by omega
        rw [enter_some (by omega)]
        refine done _ (by omega) (by same) (by om) (by om) ?_
        rw [l0]; exact Cpd.zero
      have S := fun u {x y l'} (L : Copies .fast ⟨kt, true, kr⟩ _ keepF (·.r11) (·.r12) (·.r12) x y l' .fast_copy_done) q m a b c => sizes u q m a b c (by omega) (by omega) L
      xs; xj c3
      · exact S _ fast_entry_1or2 (by same) rfl (by om) (by om) (by om) (by om) (by om)
      xj c3
      · exact S _ fast_entry_3 (by same) rfl (by om) (by om) (by om) (by om) (by om)
      xs; xj c3
      · exact S _ fast_entry_4through8 (by same) rfl (by om) (by om) (by om) (by om) (by om)
      xs; xj c3
      · exact S _ fast_entry_8through16 (by same) rfl (by om) (by om) (by om) (by om) (by om)
      xs; xj c3
      · exact S _ fast_entry_17through32 (by same) rfl (by om) (by om) (by om) (by om) (by om)
      · exact .jmp (S _ fast_entry_33through64 (by same) rfl (by om) (by om) (by om) (by om) (by om))
    · -- 64 bytes at once
      rw [enter_some (by omega)]
      xs; rw [tag]
      have rd : Rds W _ 64 := fun x w a1 a2 => .inr (.inr (ro x w a1 a2))
      xm
      refine .jmp (done _ (by omega) (by same) (by om) (by om) (Cpd.of hP (by omega) (by omega) fun i a b => ?_))
      omega

/-- Up to 4 literals before an entry. The code always copies 4 bytes. -/
theorem fast_entry_lits_ok (hk : dc.kind.booked = true) (k : FastOk dc a W M N) (h : Inv dc W M last r out s) (f : Fm W s) (hr : r.length ≤ N) (h1 : 4 < r.length)
    (h2 : s.si + 4 ≤ W.hi) (h11 : s.r11 = e) (he : e < 65536) (h10 : s.r10 + 1 = n) (hn : n ≤ 4) :
    Does dc a W M (lits W.size n r out (enter dc.dict dc.ent W.size e last)) .fast_entry_lits s := by
  have fin := fun u q1 q2 q3 q4 => fast_entry_ok (s := u) (last := last) (r := r.drop n) (out := out ++ r.take n) (e := e) hk k q1 q2 (by simp only [List.length_drop]; omega)
    (by simp only [List.length_drop]; omega) q3 q4
  obtain ⟨⟨kt, kb, kr⟩, ent, fr, cont, cend⟩ := dc
  obtain rfl : kb = true := hk
  facts; have f1 := f.dx; have f2 := f.bx; have ap := k.bufs.apart
  rw [lits_some (by omega) (by omega)]
  have hP : Pt s.m s.m (fun i => s.m (i - s.si + s.r8)) s.si (s.si + 4) (fun _ => False) := .start
  cases a <;> cases kr <;>
  each_goal
    ud; xm
    refine .jmp (fin _ (h.lits k.bufs (n := n) (by omega) (by omega) (Cpd.of hP (by omega) (by omega) fun i a b => ?_) (by same) rfl (by om) (by om) (by om)) ⟨by om, by om⟩ (by om) he)
    omega

/-- A repeat of 1 to 29 bytes in a block that can have entries, `b0` being its tag. -/
theorem fast_repeat_ok (hk : dc.kind.booked = true) (k : FastOk dc a W M N) (h : Inv dc W M last r out s) (f : Fm W s) (hr : r.length ≤ N) (h1 : 19 ≤ r.length)
    (h2 : s.si < s.bx) (h12 : s.r12 = b0.toNat / 8 + 1) (h5 : b0.toNat % 8 = 4) (h6 : b0.toNat / 8 < 29) :
    Does dc a W M (dec dc.dict W.size last (b0 :: r) out) .fast_repeat s := by
  have hb := Dct.has_book hk
  obtain ⟨b1, b2, r', rfl⟩ : ∃ b1 b2 r', r = b1 :: b2 :: r' := by
    match r, h1 with
    | b1 :: b2 :: r', _ => exact ⟨_, _, _, rfl⟩
  simp only [List.length_cons] at hr h1
  have en := fun u e q1 q2 q3 q4 => fast_entry_ok (s := u) (last := last) (r := r') (out := out) (e := e) hk k q1 q2 (by omega) (by omega) q3 q4
  have en1 := fun u e q1 q2 q3 q4 => fast_entry_ok (s := u) (last := last) (r := b2 :: r') (out := out) (e := e) hk k q1 q2 (by simp only [List.length_cons]; omega) (by simp) q3 q4
  have li := fun u e n q1 q2 => fast_entry_lits_ok (s := u) (last := last) (r := r') (out := out) (e := e) (n := n) hk k q1 q2 (by omega) (by omega)
  have li1 := fun u e n q1 q2 => fast_entry_lits_ok (s := u) (last := last) (r := b2 :: r') (out := out) (e := e) (n := n) hk k q1 q2 (by simp only [List.length_cons]; omega) (by simp only [List.length_cons]; omega)
  have rp := fun (u : St) (q1 : b0.toNat / 8 < 25) q2 q3 q4 => fast_copy_exec_short_ok (s := u) (n := b0.toNat / 8 + 1) (off := last) (r := b1 :: b2 :: r') (out := out) k
    ⟨q2, q3, q4, by omega, by omega, by have := f.bx; have := q2.si; have := h.si; omega, by simp⟩ (by simp only [List.length_cons]; omega) (by omega)
  have l1 := b1.isLt; have l2 := b2.isLt
  facts; have f1 := f.dx; have f2 := f.bx
  simp only [List.length_cons] at h8
  have L1 : le s.m s.r8 1 = b1.toNat + 256 * 0 := h.ld k.bufs (w := 1) (k := 0) rfl (by simp only [List.length_cons]; omega)
  have L2 : le s.m s.r8 2 = b1.toNat + 256 * (b2.toNat + 256 * 0) := h.ld k.bufs (w := 2) (k := 0) rfl (by simp only [List.length_cons]; omega)
  have I1 := fun u q m (e8 : u.r8 = s.r8 + 1) e9 => h.adv (t := u) 1 last (by simp) e8 e9 hl q m
  have I2 := fun u q m (e8 : u.r8 = s.r8 + 2) e9 => h.adv (t := u) 2 last (by simp) e8 e9 hl q m
  obtain ⟨⟨kt, kb, kr⟩, ent, fr, cont, cend⟩ := dc
  obtain rfl : kb = true := hk
  cases a <;>
  each_goal
    ud; xs; xj c
    · rw [rep_0 (n := b0.toNat / 8 + 1) h5 (not_entry (by omega)) (by omega) h6 rfl]
      exact rp _ (by omega) (h.same (by same) rfl) ⟨by om, by om⟩ (by om)
    xs; xj c1
    · ud; xs; rw [L2]; xj c2
      · rw [en_28 hb h5 (by omega) (by omega)]
        exact en _ _ (I2 _ (by same) rfl (by om) (by om)) ⟨by om, by om⟩ (by om) (by omega)
      · xs; rw [en_27 hb h5 (by omega)]
        exact .jmp (li _ _ _ (I2 _ (by same) rfl (by om) (by om)) ⟨by om, by om⟩ (by om) (by om) (by omega) (by om) (by omega))
    · xs; rw [L1]; xs; xj c2
      · rw [en_26 hb h5 (by omega) (by omega)]
        exact en1 _ _ (I1 _ (by same) rfl (by om) (by om)) ⟨by om, by om⟩ (by om) (by omega)
      · xs; rw [en_25 hb h5 (by omega)]
        exact .jmp (li1 _ _ _ (I1 _ (by same) rfl (by om) (by om)) ⟨by om, by om⟩ (by om) (by om) (by omega) (by om) (by omega))
end Minlz.Decode
