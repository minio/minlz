import Minlz.Decode.ExactLit
/-! The exact loop: copies, from the tag. -/
namespace Minlz.Decode
open Minlz.Asm
open Minlz.Block (num length)
set_option maxHeartbeats 2000000
variable {dc : Dct} {a : Arch} {W : World} {M : Nat → Byte} {N last off n j : Nat} {r out : Bytes} {s s' : St} {t b1 b2 b3 : Byte}

theorem _root_.Minlz.Asm.Cpd.to {m m' D S S' n n'} (c : Cpd W m m' D S n) (h : S' = S) (h' : n' = n) : Cpd W m m' D S' n' := by
  subst h h'; exact c

theorem take2 (r : Bytes) (h : 2 ≤ r.length) : ∃ b1 b2 r', r = b1 :: b2 :: r' := by
  match r, h with
  | b1 :: b2 :: r', _ => exact ⟨_, _, _, rfl⟩

/-- `ExactOk`'s state at a tag. -/
structure AtE (dc : Dct) (W : World) (M : Nat → Byte) (last : Nat) (t : Byte) (r out : Bytes) (s : St) : Prop where
  h : Inv dc W M last (t :: r) out s
  bx : s.bx = t.toNat / 4

set_option hygiene false in
macro "ate_" : tactic => `(tactic|
  (have h := g.h; have h3 := g.bx; have tl := t.isLt
   facts; have hdst := k.bufs.dst
   have L (x j w) (hx : x = s.r8 + j) (hw : w + j ≤ (t :: r).length) : le s.m x w = num' w ((t :: r).drop j) := h.ld k.bufs hx (by omega)
   simp only [List.length_cons] at h8 L))

theorem remain_copy_1_ok (k : ExactOk dc a W M N) (g : AtE dc W M last t r out s) (hr : r.length ≤ N) (h5 : t.toNat % 4 = 1) :
    DoesE dc a W M (dec dc.dict W.size last (t :: r) out) .remain_copy_1 s := by
  ate_
  by_cases q : r.length = 0
  · obtain rfl := List.eq_nil_of_length_eq_zero q
    cases a <;>
    each_goal
      ud; xs; xj c
      · exact h.none_ (c1_nil h5 (by omega)) rfl
      · omega
  obtain ⟨b1, r, rfl⟩ : ∃ b r', r = b :: r' := by
    cases r with
    | nil => simp at q
    | cons b r => exact ⟨b, r, rfl⟩
  simp only [List.length_cons] at h8 L hr
  have l1 := b1.isLt
  have L1 : le s.m (s.r8 + 2 - 2) 2 = t.toNat + 256 * (b1.toNat + 256 * 0) := L _ 0 2 (by omega) (by omega)
  have L2 : 1 ≤ r.length → le s.m (s.r8 + 3 - 1) 1 = num' 1 r := fun _ => L _ 2 1 (by omega) (by omega)
  have B1 : num' 1 r < 256 := num'_lt 1 r
  have I := fun u j (_ : j ≤ r.length + 2) e m e8 e9 => h.adv (t := u) j (1 + t.toNat / 64 + 4 * b1.toNat) (by simp only [List.length_cons]; omega) e8 e9 (by omega) e m
  cases a <;>
  each_goal
    ud; xs; xj c
    · omega
    xs; rw [L1]; xj c1
    · ud; xs
      rw [c1_0 h5 (by omega) (by omega) rfl rfl]
      exact .jmp (remain_copy_exec_short_ok k ⟨I _ 2 (by omega) (by same) (by exact rfl) (by om) (by om), by om, by omega, by omega⟩ (by omega) (by omega))
    rw [c1_x h5 (by omega) (by omega)]
    xs; xj c2
    · exact h.none_ (by rw [num_cut (by omega)]; rfl) rfl
    · have L2 := L2 (by omega)
      xs
      rw [num_eq (by omega)]
      exact .jmp (remain_copy_exec_ok k ⟨I _ 3 (by omega) (by same) (by exact rfl) (by om) (by om), by om, by omega, by omega⟩
        (by simp only [List.length_drop]; omega))

theorem remain_copy_2_ok (k : ExactOk dc a W M N) (g : AtE dc W M last t r out s) (hr : r.length ≤ N) (h5 : t.toNat % 4 = 2) :
    DoesE dc a W M (dec dc.dict W.size last (t :: r) out) .remain_copy_2 s := by
  ate_
  have cut : ∀ w, t.toNat / 4 = 60 + w → 0 < w → r.length < 2 + w → dec dc.dict W.size last (t :: r) out = none := by
    intro w hv w0 c
    match r, c with
    | [], _ => exact c2_nil h5 (by omega) (by simp)
    | [_], _ => exact c2_nil h5 (by omega) (by simp)
    | b1 :: b2 :: r, c => simp only [List.length_cons] at c; rw [c2_x w h5 (by omega) hv w0 rfl, num_cut (by omega)]; rfl
  have B0 : num' 2 r < 65536 := num'_lt 2 r
  have fin0 : ∀ (u : St), 2 ≤ r.length → t.toNat / 4 < 61 → Same [.ax, .cx, .si, .di, .f0, .f1, .f2, .f3] s u → u.m = s.m → u.r8 = s.r8 + 3 → u.r9 = 64 + num' 2 r →
      u.dx = 4 + t.toNat / 4 → DoesE dc a W M (dec dc.dict W.size last (t :: r) out) .remain_copy_short_no_ol u := by
    intro u c hv e m e8 e9 e12
    obtain ⟨b1, b2, r, rfl⟩ := take2 r c
    · have l1 := b1.isLt; have l2 := b2.isLt
      simp only [List.length_cons] at hr h8
      have e9 : u.r9 = 64 + (b1.toNat + 256 * (b2.toNat + 256 * 0)) := e9
      rw [c2_0 h5 (by omega) hv rfl rfl]
      exact remain_copy_short_no_ol_ok k ⟨h.adv 3 _ (by simp only [List.length_cons]; omega) e8 (by omega) (by omega) e m, e12, by omega, by omega⟩
        (by omega) (by omega) (by omega) (by omega)
  have fin : ∀ (w : Nat) (u : St), 0 < w → w ≤ 3 → 2 + w ≤ r.length → t.toNat / 4 = 60 + w → Same [.ax, .cx, .si, .di, .f0, .f1, .f2, .f3] s u → u.m = s.m →
      u.r8 = s.r8 + (3 + w) → u.r9 = 64 + num' 2 r → u.dx = 64 + num' w (r.drop 2) →
      DoesE dc a W M (dec dc.dict W.size last (t :: r) out) .remain_copy_exec_long_long u := by
    intro w u w0 w3 c hv e m e8 e9 e12
    obtain ⟨b1, b2, r, rfl⟩ := take2 r (by omega)
    · have l1 := b1.isLt; have l2 := b2.isLt
      simp only [List.length_cons] at hr h8 c
      have e9 : u.r9 = 64 + (b1.toNat + 256 * (b2.toNat + 256 * 0)) := e9
      have e12 : u.dx = 64 + num' w r := e12
      have hb := num'_lt w r
      have hw : 256 ^ w ≤ 16777216 := Nat.pow_le_pow_right (by decide) w3
      have I := h.adv (t := u) (3 + w) (64 + b1.toNat + 256 * b2.toNat) (by simp only [List.length_cons]; omega) e8 (by omega) (by omega) e m
      rw [show (t :: b1 :: b2 :: r).drop (3 + w) = r.drop w by rw [Nat.add_comm]; rfl] at I
      rw [c2_x w h5 (by omega) hv w0 rfl, num_eq (by omega)]
      exact remain_copy_exec_long_long_ok k ⟨I, e12, by omega, by omega⟩ (by simp only [List.length_drop]; omega) (by omega) (by omega)
  have L0 : 2 ≤ r.length → le s.m (s.r8 + 3 - 2) 2 = num' 2 r := fun _ => L _ 1 2 (by omega) (by omega)
  have L1 : 3 ≤ r.length → le s.m (s.r8 + 4 - 3) 2 = num' 2 r ∧ le s.m (s.r8 + 4 - 1) 1 = num' 1 (r.drop 2) :=
    fun _ => ⟨L _ 1 2 (by omega) (by omega), L _ 3 1 (by omega) (by omega)⟩
  have L2 : 4 ≤ r.length → le s.m (s.r8 + 5 - 4) 2 = num' 2 r ∧ le s.m (s.r8 + 5 - 2) 2 = num' 2 (r.drop 2) :=
    fun _ => ⟨L _ 1 2 (by omega) (by omega), L _ 3 2 (by omega) (by omega)⟩
  have L3 : 5 ≤ r.length → le s.m (s.r8 + 6 - 5) 2 = num' 2 r ∧ le s.m (s.r8 + 6 - 4) 4 / 256 = num' 3 (r.drop 2) :=
    fun _ => ⟨L _ 1 2 (by omega) (by omega), by
      rw [L _ 2 4 (by omega) (by omega), num'_tail, List.drop_drop]; rfl⟩
  have B1 : num' 1 (r.drop 2) < 256 := num'_lt 1 _
  have B2 : num' 2 (r.drop 2) < 65536 := num'_lt 2 _
  have B3 : num' 3 (r.drop 2) < 16777216 := num'_lt 3 _
  cases a <;>
  each_goal
    ud; xs; xj c
    · ud; xs; xj q
      · exact h.none_ (c2_nil h5 (by omega) (by omega)) rfl
      · have L0 := L0 (by omega)
        xs
        exact .jmp (fin0 _ (by omega) (by omega) (by same) (by exact rfl) (by om) (by om) (by om))
    xj c1
    · ud; xs; xj q
      · exact h.none_ (cut 1 (by omega) (by decide) (by omega)) rfl
      · have ⟨L1, L1'⟩ := L1 (by omega)
        xs
        exact .jmp (fin 1 _ (by decide) (by decide) (by omega) (by omega) (by same) (by exact rfl) (by om) (by om) (by om))
    xs; xj c2
    · ud; xs; xj q
      · exact h.none_ (cut 2 (by omega) (by decide) (by omega)) rfl
      · have ⟨L2, L2'⟩ := L2 (by omega)
        xs
        exact .jmp (fin 2 _ (by decide) (by decide) (by omega) (by omega) (by same) (by exact rfl) (by om) (by om) (by om))
    xs; xj q
    · exact h.none_ (cut 3 (by omega) (by decide) (by omega)) rfl
    · have ⟨L3, L3'⟩ := L3 (by omega)
      xs
      exact .jmp (fin 3 _ (by decide) (by decide) (by omega) (by omega) (by same) (by exact rfl) (by om) (by om) (by om))

theorem remain_copy_3_ok (k : ExactOk dc a W M N) (g : AtE dc W M last t r out s) (hr : r.length ≤ N) (h5 : t.toNat % 4 = 3) :
    DoesE dc a W M (dec dc.dict W.size last (t :: r) out) .remain_copy_3 s := by
  ate_
  by_cases q : r.length < 3
  · have cut : dec dc.dict W.size last (t :: r) out = none := by
      by_cases c : t.toNat % 8 = 7
      · exact c3_nil c q
      · match r, q with
        | [], _ => exact fu_nil (by omega) (by simp)
        | [_], _ => exact fu_nil (by omega) (by simp)
        | [b1, b2], _ => rw [fu (by omega) rfl rfl rfl]; exact lits_none (.inl (by simp only [List.length_nil]; omega))
    cases a <;>
    each_goal
      ud; xs; xj c
      · exact h.none_ cut rfl
      · omega
  obtain ⟨b1, b2, b3, r', rfl⟩ : ∃ b1 b2 b3 r', r = b1 :: b2 :: b3 :: r' := by
    match r, q with
    | b1 :: b2 :: b3 :: r, _ => exact ⟨_, _, _, _, rfl⟩
    | [], q => simp at q
    | [_], q => simp at q
    | [_, _], q => simp at q
  simp only [List.length_cons] at h8 L hr
  have l1 := b1.isLt; have l2 := b2.isLt; have l3 := b3.isLt
  have L0 : le s.m (s.r8 + 4 - 4) 4 = t.toNat + 256 * (b1.toNat + 256 * (b2.toNat + 256 * (b3.toNat + 256 * 0))) := L _ 0 4 (by omega) (by omega)
  have Lf : le s.m (s.r8 + 4 - 3) 2 = b1.toNat + 256 * (b2.toNat + 256 * 0) := L _ 1 2 (by omega) (by omega)
  have L1 : 1 ≤ r'.length → le s.m (s.r8 + 5 - 1) 1 = num' 1 r' := fun _ => L _ 4 1 (by omega) (by omega)
  have L2 : 2 ≤ r'.length → le s.m (s.r8 + 6 - 2) 2 = num' 2 r' := fun _ => L _ 4 2 (by omega) (by omega)
  have L3 : 3 ≤ r'.length → le s.m (s.r8 + 7 - 4) 4 = b3.toNat + 256 * num' 3 r' := fun _ => L _ 3 4 (by omega) (by omega)
  have B1 : num' 1 r' < 256 := num'_lt 1 _
  have B2 : num' 2 r' < 65536 := num'_lt 2 _
  have B3 : num' 3 r' < 16777216 := num'_lt 3 _
  obtain ⟨o3, ho3⟩ : ∃ o, o = 65536 + (t.toNat + 256 * b1.toNat + 65536 * b2.toNat + 16777216 * b3.toNat) / 2048 := ⟨_, rfl⟩
  have cut : ∀ w, t.toNat % 8 = 7 → (t.toNat + 256 * b1.toNat) / 32 % 64 = 60 + w → 0 < w → r'.length < w →
      dec dc.dict W.size last (t :: b1 :: b2 :: b3 :: r') out = none := by
    intro w h7 hv w0 c
    rw [c3_x w h7 hv w0 rfl ho3, num_cut c]; rfl
  have fin : ∀ (w : Nat) (u : St), 0 < w → w ≤ 3 → w ≤ r'.length → t.toNat % 8 = 7 → (t.toNat + 256 * b1.toNat) / 32 % 64 = 60 + w →
      Same [.ax, .cx, .si, .di, .f0, .f1, .f2, .f3] s u → u.m = s.m → u.r8 = s.r8 + (4 + w) → u.r9 = o3 → u.r10 = t.toNat / 8 % 4 → u.dx = 64 + num' w r' →
      DoesE dc a W M (dec dc.dict W.size last (t :: b1 :: b2 :: b3 :: r') out) .remain_copy_fused_long u := by
    intro w u w0 w3 wr h7 hv e m e8 e9 e10 e12
    have hb := num'_lt w r'
    have hw : 256 ^ w ≤ 16777216 := Nat.pow_le_pow_right (by decide) w3
    have I := h.adv (t := u) (4 + w) o3 (by simp only [List.length_cons]; omega) e8 e9 (by omega) e m
    rw [show (t :: b1 :: b2 :: b3 :: r').drop (4 + w) = r'.drop w by rw [Nat.add_comm]; rfl] at I
    rw [c3_x w h7 hv w0 rfl ho3, num_eq wr]
    exact remain_copy_fused_long_ok k I (by simp only [List.length_drop]; omega) e10 (by omega) e12 (by omega) (by omega) (by omega)
  -- A fused Copy2: 1 to 4 literals from the byte after the offset, then the copy.
  have I3 := h.adv (t := { s with r8 := s.r8 + 3, r9 := 64 + b1.toNat + 256 * b2.toNat }) 3 (64 + b1.toNat + 256 * b2.toNat)
    (by simp only [List.length_cons]; omega) rfl rfl (by omega) (by same) rfl
  have I3 : Inv dc W M (64 + b1.toNat + 256 * b2.toNat) (b3 :: r') out _ := I3
  have fin2 : 1 + t.toNat / 8 % 4 ≤ (b3 :: r').length → W.lo + out.length + (1 + t.toNat / 8 % 4) ≤ W.hi → ∀ u : St,
      Same keepU { s with r8 := s.r8 + 4 - 1, r10 := s.bx / 2 % 4 + 1, dx := s.bx / 8 % 8 + 4, r9 := le s.m (s.r8 + 4 - 3) 2 } u →
      Cpd W s.m u.m s.si (s.r8 + 4 - 1) (s.bx / 2 % 4 + 1) →
      DoesE dc a W M (cpy dc.dict W.size (4 + t.toNat / 32) (64 + b1.toNat + 256 * b2.toNat) ((b3 :: r').drop (1 + t.toNat / 8 % 4))
        (out ++ (b3 :: r').take (1 + t.toNat / 8 % 4))) .remain_copy2_fused_lits_done u := by
    intro q1 q2 u e c
    have c := c.to (S' := s.r8 + 3) (n' := 1 + t.toNat / 8 % 4) (by omega) (by omega)
    obtain ⟨ax, cx, si, di, r8, r9, dx, r10, fr⟩ := e
    dsimp only [St.get] at *
    rw [Lf] at r9
    cases a <;>
    each_goal
      ud; xs
      refine .jmp (remain_copy_short_no_ol_ok k ?_ ?_ (by omega) (by omega) (by omega))
      · exact I3.askE k.bufs q1 (by om) c (by exact ⟨ax, cx, by dsimp only [St.get]; omega, fr⟩) (by om) (by om) (by om) (by om) (by omega) (by omega)
      · simp only [List.length_drop, List.length_cons]; omega
  have ap := k.bufs.apart
  cases a <;>
  each_goal
    ud; xs; xj c
    · omega
    xs; xj c0
    · ud; xs; rw [L0]; xj c1
      · rw [c3_0 (by omega) (by omega) rfl rfl ho3]
        have I := fun u e m e8 e9 => h.adv (t := u) 4 o3 (by simp only [List.length_cons]; omega) e8 e9 (by omega) e m
        exact remain_copy_3_0_extra_ok k (I _ (by same) (by exact rfl) (by om) (by om)) (by omega)
          (by om) (by omega) (by om) (by omega) (by omega)
      xj c2
      · ud; xs; xj q
        · exact h.none_ (cut 1 (by omega) (by omega) (by decide) (by omega)) rfl
        · have L1 := L1 (by omega)
          xs
          exact .jmp (fin 1 _ (by decide) (by decide) (by omega) (by omega) (by omega) (by same) (by exact rfl) (by om) (by om) (by om) (by om))
      xs; xj c3
      · ud; xs; xj q
        · exact h.none_ (cut 2 (by omega) (by omega) (by decide) (by omega)) rfl
        · have L2 := L2 (by omega)
          xs
          exact .jmp (fin 2 _ (by decide) (by decide) (by omega) (by omega) (by omega) (by same) (by exact rfl) (by om) (by om) (by om) (by om))
      xs; xj q
      · exact h.none_ (cut 3 (by omega) (by omega) (by decide) (by omega)) rfl
      · have L3 := L3 (by omega)
        xs
        exact .jmp (fin 3 _ (by decide) (by decide) (by omega) (by omega) (by omega) (by same) (by exact rfl) (by om) (by om) (by om) (by om))
    · rw [fu (by omega) rfl rfl rfl]
      xs; xj c1
      · exact h.none_ (lits_none (by simp only [List.length_cons]; omega)) rfl
      xs; xj c2
      · exact h.none_ (lits_none (by omega)) rfl
      have hq : 1 + t.toNat / 8 % 4 ≤ (b3 :: r').length := by simp only [List.length_cons]; omega
      rw [lits_some hq (by omega)]
      have fin := fin2 hq (by omega)
      have cp : Cp W s.si (s.r8 + 4 - 1) (s.bx / 2 % 4 + 1) (s.bx / 2 % 4 + 1) := ⟨by omega, by omega, by omega, by omega, .inr (by omega), by omega, by omega⟩
      fuse fuse2_3 fuse2_4

theorem remain_copy_ok (k : ExactOk dc a W M N) (g : AtE dc W M last t r out s) (hr : r.length ≤ N) (h5 : t.toNat % 4 ≠ 0) (hd : s.get (dc.kind.tag a) = t.toNat % 4) :
    DoesE dc a W M (dec dc.dict W.size last (t :: r) out) .remain_copy s := by
  have G : ∀ z c l, AtE dc W M last t r out { s with zf := z, cf := c, lf := l } := fun _ _ _ => ⟨g.h.same (by same) rfl, g.bx⟩
  obtain ⟨⟨kt, kb, kr⟩, ent, fr, cont, cend⟩ := dc
  cases a <;> cases kr <;>
  each_goal
    dsimp only [Kind.tag, St.get] at hd
    ud; xs; xj c
    · exact remain_copy_1_ok k (G _ _ _) hr (by omega)
    xj c1
    · exact remain_copy_2_ok k (G _ _ _) hr (by omega)
    · exact .jmp (remain_copy_3_ok k (G _ _ _) hr (by omega))
end Minlz.Decode
