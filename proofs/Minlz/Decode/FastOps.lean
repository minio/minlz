import Minlz.Decode.FastLit
/-! The fast loop, from a tag to the copy: which operation it is, its lengths and its offset. -/
namespace Minlz.Decode
open Minlz.Asm
open Minlz.Block (num length)
set_option maxHeartbeats 2000000
variable {dc : Dct} {a : Arch} {W : World} {M : Nat → Byte} {N last off n : Nat} {r r0 out : Bytes} {s s' : St} {t b1 b2 b3 b4 b5 b6 : Byte}

/-- The `if` of a conditional move whose condition is known. -/
theorem csel_t {p : Prop} [Decidable p] {x y : Nat} (h : p) : (if some (decide p) = some true then x else y) = x := by simp [h]
theorem csel_f {p : Prop} [Decidable p] {x y : Nat} (h : ¬ p) : (if some (decide p) = some true then x else y) = y := by simp [h]

/-- `FastOk`'s state at a tag. -/
structure At (dc : Dct) (W : World) (M : Nat → Byte) (last : Nat) (t : Byte) (r out : Bytes) (s : St) : Prop where
  h : Inv dc W M last (t :: r) out s
  f : Fm W s
  dx : s.r8 < s.dx
  bx : s.si < s.bx
  r11 : s.r11 = t.toNat / 4

set_option hygiene false in
macro "at_" : tactic => `(tactic|
  (have h := g.h; have f := g.f; have h1 := g.dx; have h2 := g.bx; have h3 := g.r11; have tl := t.isLt
   facts; have f1 := f.dx; have f2 := f.bx
   simp only [List.length_cons] at h8))

theorem fast_lits_ok (k : FastOk dc a W M N) (g : At dc W M last t r out s) (hr : r.length ≤ N) (h5 : t.toNat % 4 = 0) :
    Does dc a W M (dec dc.dict W.size last (t :: r) out) .fast_lits s := by
  at_
  have L (j w) (hw : w + j ≤ r.length + 1) : le s.m (s.r8 + j) w = num' w ((t :: r).drop j) :=
    h.ld k.bufs rfl (by simp only [List.length_cons]; omega)
  have L1 : le s.m (s.r8 + 1) 1 = num' 1 r := L 1 1 (by omega)
  have L2 : le s.m (s.r8 + 1) 2 = num' 2 r := L 1 2 (by omega)
  have L4 : le s.m s.r8 4 = t.toNat + 256 * num' 3 r := L 0 4 (by omega)
  have B1 : num' 1 r < 256 := num'_lt 1 r
  have B2 : num' 2 r < 65536 := num'_lt 2 r
  have B3 : num' 3 r < 16777216 := num'_lt 3 r
  -- After the length: `w` bytes of it.
  have fin : ∀ (w : Nat) (u : St), 0 < w → w ≤ 3 → t.toNat / 8 = 28 + w → Same [.ax, .cx, .si, .di, .r9, .dx, .bx, .r11, .f0, .f1, .f2, .f3] s u → u.m = s.m →
      u.r8 = s.r8 + (w + 1) → u.r12 = num' w r → Does dc a W M (dec dc.dict W.size last (t :: r) out) .fast_litcopy_long u := by
    intro w u w0 w3 hv e m e8 e12
    have hb := num'_lt w r
    have hw : 256 ^ w ≤ 16777216 := Nat.pow_le_pow_right (by decide) w3
    have I := h.adv (t := u) (w + 1) last (by simp only [List.length_cons]; omega) e8 (e.2.2.2.2.1.trans h9) hl ⟨e.1, e.2.1, e.2.2.1, e.2.2.2.1, e.2.2.2.2.2.2.2.2⟩ m
    obtain ⟨_, _, si, _, _, dx, bx, r11, fr⟩ := e
    dsimp only [St.get] at *
    have q := fast_litcopy_long_ok k I ⟨by omega, by omega⟩ (by simp only [List.length_drop, List.length_cons]; omega)
      (by simp only [List.length_drop, List.length_cons]; omega) (by omega) (n := 30 + num' w r) (by omega) (by omega)
    by_cases c : t.toNat % 8 = 0
    · rw [lit_x w c hv w0, num_eq (by omega)]; exact q.2 (by omega)
    · rw [rep_x w (by omega) (by omega) hv w0, num_eq (by omega)]; exact q.1 (by omega)
  cases a <;>
  each_goal
    ud; xs; xj c
    · exact fast_lit_0_ok k (h.same (by same) rfl) ⟨f1, f2⟩ hr h1 h2 h3 (by om) h5 (by omega)
    xs; xj c1
    · ud; xs
      exact .jmp (fin 3 _ (by decide) (by decide) (by omega) (by same) rfl (by om) (by om))
    · xs
      by_cases c2 : s.r11 / 2 = 30
      · simp only [csel_t c2]
        exact .jmp (fin 2 _ (by decide) (by decide) (by omega) (by same) rfl (by om) (by om))
      · simp only [csel_f c2]
        exact .jmp (fin 1 _ (by decide) (by decide) (by omega) (by same) rfl (by om) (by om))

/-- The bytes after a tag, where there are at least 6. -/
theorem fast_copy_1_ok (k : FastOk dc a W M N) (g : At dc W M last t (b1 :: b2 :: b3 :: r) out s) (hr : r.length + 3 ≤ N) (h5 : t.toNat % 4 = 1)
    (h6 : s.r13 = t.toNat + 256 * (b1.toNat + 256 * (b2.toNat + 256 * b3.toNat))) :
    Does dc a W M (dec dc.dict W.size last (t :: b1 :: b2 :: b3 :: r) out) .fast_copy_1 s := by
  at_
  have l1 := b1.isLt; have l2 := b2.isLt; have l3 := b3.isLt
  have I := fun u j (_ : j ≤ 4) e m e8 e9 => h.adv (t := u) j (1 + t.toNat / 64 + 4 * b1.toNat) (by simp only [List.length_cons]; omega) e8 e9 (by omega) e m
  cases a <;>
  each_goal
    ud; xs
    by_cases c : t.toNat / 4 % 16 = 15
    · simp only [csel_t (show s.r11 % 16 + 4 = 19 by omega)]
      rw [c1_x h5 (by omega) c]
      exact .jmp (fast_copy_exec_ok k ⟨I _ 3 (by decide) (by same) rfl (by om) (by om), ⟨f1, f2⟩, by om, by omega, by omega, by om, by simp only [List.length_cons]; omega⟩
        (by simp only [List.length_cons]; omega))
    · simp only [csel_f (show ¬ s.r11 % 16 + 4 = 19 by omega)]
      rw [c1_0 h5 (by omega) (by omega) rfl rfl]
      exact .jmp (fast_copy_exec_ok k ⟨I _ 2 (by decide) (by same) rfl (by om) (by om), ⟨f1, f2⟩, by om, by omega, by omega, by om, by simp only [List.length_cons]; omega⟩
        (by simp only [List.length_cons]; omega))

theorem fast_copy_2_ok (k : FastOk dc a W M N) (g : At dc W M last t (b1 :: b2 :: b3 :: r) out s) (hr : r.length + 3 ≤ N) (h5 : t.toNat % 4 = 2)
    (h6 : s.r13 = t.toNat + 256 * (b1.toNat + 256 * (b2.toNat + 256 * b3.toNat))) :
    Does dc a W M (dec dc.dict W.size last (t :: b1 :: b2 :: b3 :: r) out) .fast_copy_2 s := by
  at_
  have l1 := b1.isLt; have l2 := b2.isLt; have l3 := b3.isLt
  have L (j w) (hw : w + j ≤ r.length + 4) : le s.m (s.r8 + j) w = num' w ((t :: b1 :: b2 :: b3 :: r).drop j) :=
    h.ld k.bufs rfl (by simp only [List.length_cons]; omega)
  have L1 : le s.m (s.r8 + 1) 2 = b1.toNat + 256 * (b2.toNat + 256 * 0) := L 1 2 (by omega)
  have L2 : le s.m (s.r8 + 3) 2 = num' 2 (b3 :: r) := L 3 2 (by omega)
  have L3 : le s.m (s.r8 + 2) 4 = b2.toNat + 256 * num' 3 (b3 :: r) := L 2 4 (by omega)
  have N1 : num' 1 (b3 :: r) = b3.toNat + 256 * 0 := rfl
  have B2 : num' 2 (b3 :: r) < 65536 := num'_lt 2 _
  have B3 : num' 3 (b3 :: r) < 16777216 := num'_lt 3 _
  have I := fun u j (_ : j ≤ 6) e m e8 e9 => h.adv (t := u) j (64 + b1.toNat + 256 * b2.toNat) (by simp only [List.length_cons]; omega) e8 e9 (by omega) e m
  have fin : ∀ (w : Nat) (u : St), 0 < w → w ≤ 3 → t.toNat / 4 = 60 + w → Same [.ax, .cx, .si, .di, .dx, .bx, .f0, .f1, .f2, .f3] s u → u.m = s.m →
      u.r8 = s.r8 + (3 + w) → u.r9 = 64 + b1.toNat + 256 * b2.toNat → u.r12 = 64 + num' w (b3 :: r) →
      Does dc a W M (dec dc.dict W.size last (t :: b1 :: b2 :: b3 :: r) out) .fast_copy_exec_long_long u := by
    intro w u w0 w3 hv e m e8 e9 e12
    have hb := num'_lt w (b3 :: r)
    have hw : 256 ^ w ≤ 16777216 := Nat.pow_le_pow_right (by decide) w3
    have I := I u (3 + w) (by omega) ⟨e.1, e.2.1, e.2.2.1, e.2.2.2.1, e.2.2.2.2.2.2⟩ m e8 e9
    rw [show (t :: b1 :: b2 :: b3 :: r).drop (3 + w) = (b3 :: r).drop w by rw [Nat.add_comm]; rfl] at I
    obtain ⟨_, _, si, _, dx, bx, fr⟩ := e
    dsimp only [St.get] at *
    rw [c2_x w h5 (by omega) hv w0 rfl, num_eq (by simp only [List.length_cons]; omega)]
    exact fast_copy_exec_long_long_ok k ⟨I, ⟨by omega, by omega⟩, e12, by omega, by omega, by omega, by simp only [List.length_drop, List.length_cons]; omega⟩
      (by simp only [List.length_drop, List.length_cons]; omega) (by omega) (by omega)
  cases a <;>
  each_goal
    ud; xs; xj c
    · ud; xs
      rw [c2_0 h5 (by omega) (by omega) rfl rfl]
      exact .jmp (fast_copy_short_no_ol_ok k ⟨I _ 3 (by decide) (by same) rfl (by om) (by om), ⟨f1, f2⟩, by om, by omega, by omega, by om, by simp only [List.length_cons]; omega⟩
        (by simp only [List.length_cons]; omega) (by omega) (by omega))
    xj c1
    · ud; xs
      exact .jmp (fin 1 _ (by decide) (by decide) (by omega) (by same) rfl (by om) (by om) (by om))
    xs; xj c2
    · ud; xs
      exact .jmp (fin 2 _ (by decide) (by decide) (by omega) (by same) rfl (by om) (by om) (by om))
    · xs
      exact .jmp (fin 3 _ (by decide) (by decide) (by omega) (by same) rfl (by om) (by om) (by om))

/-! ### Up to 4 literals before a copy: 4 bytes are copied, however many there are -/
theorem _root_.Minlz.Asm.Cpd.four {m : Nat → Byte} {D S S' k : Nat} (hk : k ≤ 4) (lo : W.lo ≤ D) (hi : D + 4 ≤ W.hi) (e : S' = S) :
    Cpd W m (put m D 4 (byteOf (le m S' 4))) D S k := by
  subst e
  refine ⟨fun i hi => ?_, fun i _ h => ?_, fun i h => ?_⟩ <;> simp only [put]
  · rw [ite_eq_left (by omega), byte_le _ _ (by omega)]; congr 1; omega
  · rw [ite_eq_right (by omega)]
  · rw [ite_eq_right (by omega)]

/-- `n` bytes are to be copied from `off` back, once `j` literals have been. -/
theorem Inv.ask (h : Inv dc W M off r out s) (B : Bufs W) {S j : Nat} (hj : j ≤ 4) (hr : j < r.length) (hs : s.si + 21 ≤ W.hi) (hS : S = s.r8)
    (e : Same [.ax, .cx, .r9, .f0, .f1, .f2, .f3] s s') (f : Fm W s') (hm : s'.m = put s.m s.si 4 (byteOf (le s.m S 4))) (r8 : s'.r8 = s.r8 + j) (si : s'.si = s.si + j)
    (di : s'.di = s.di + j) (r12 : s'.r12 = n) (n0 : 0 < n) (nh : n < 33554432) : Ask dc W M off n (r.drop j) (out ++ r.take j) s' :=
  have := h.si
  ⟨h.lits B (by omega) (by omega) (Cpd.four hj (by omega) (by omega) hS) e hm r8 si di, f, r12, n0, nh, by omega, by simp only [List.length_drop]; omega⟩

theorem fast_copy_fused_long_ok {j : Nat} (k : FastOk dc a W M N) (h : Inv dc W M off r out s) (f : Fm W s) (hr : r.length ≤ N) (hj : 4 ≤ r.length)
    (hs : s.si + 21 ≤ W.hi) (h10 : s.r10 = j) (j3 : j ≤ 3) (h12 : s.r12 = n) (hn : 64 ≤ n) (nh : n < 33554432) (ho : 64 ≤ off) :
    Does dc a W M (lits W.size j r out (cpy dc.dict W.size n off)) .fast_copy_fused_long s := by
  facts; have f1 := f.dx; have f2 := f.bx
  rw [lits_some (by omega) (by omega)]
  cases a <;>
  each_goal
    ud; xs
    refine .jmp (fast_copy_exec_long_long_ok k ?_ ?_ hn ho)
    · exact h.ask k.bufs (j := j) (by omega) (by omega) hs rfl (by same) ⟨f1, f2⟩ rfl (by om) (by om) (by om) h12 (by omega) nh
    · simp only [List.length_drop]; omega

theorem fast_copy_3_ok (k : FastOk dc a W M N) (g : At dc W M last t (b1 :: b2 :: b3 :: r) out s) (hr : r.length + 3 ≤ N) (h5 : t.toNat % 4 = 3)
    (h6 : s.r13 = t.toNat + 256 * (b1.toNat + 256 * (b2.toNat + 256 * b3.toNat))) :
    Does dc a W M (dec dc.dict W.size last (t :: b1 :: b2 :: b3 :: r) out) .fast_copy_3 s := by
  at_
  have l1 := b1.isLt; have l2 := b2.isLt; have l3 := b3.isLt
  have L (j w) (hw : w + j ≤ r.length + 4) : le s.m (s.r8 + j) w = num' w ((t :: b1 :: b2 :: b3 :: r).drop j) :=
    h.ld k.bufs rfl (by simp only [List.length_cons]; omega)
  have L1 : le s.m (s.r8 + 4) 1 = num' 1 r := L 4 1 (by omega)
  have L2 : le s.m (s.r8 + 4) 2 = num' 2 r := L 4 2 (by omega)
  have L3 : le s.m (s.r8 + 4 - 1) 4 = b3.toNat + 256 * num' 3 r := L 3 4 (by omega)
  have B1 : num' 1 r < 256 := num'_lt 1 _
  have B2 : num' 2 r < 65536 := num'_lt 2 _
  have B3 : num' 3 r < 16777216 := num'_lt 3 _
  obtain ⟨o3, ho3⟩ : ∃ o, o = 65536 + (t.toNat + 256 * b1.toNat + 65536 * b2.toNat + 16777216 * b3.toNat) / 2048 := ⟨_, rfl⟩
  have fin : ∀ (w : Nat) (u : St), 0 < w → w ≤ 3 → t.toNat % 8 = 7 → (t.toNat + 256 * b1.toNat) / 32 % 64 = 60 + w →
      Same [.ax, .cx, .si, .di, .dx, .bx, .f0, .f1, .f2, .f3] s u → u.m = s.m → u.r8 = s.r8 + (4 + w) → u.r9 = o3 → u.r10 = t.toNat / 8 % 4 → u.r12 = 64 + num' w r →
      Does dc a W M (dec dc.dict W.size last (t :: b1 :: b2 :: b3 :: r) out) .fast_copy_fused_long u := by
    intro w u w0 w3 h7 hv e m e8 e9 e10 e12
    have hb := num'_lt w r
    have hw : 256 ^ w ≤ 16777216 := Nat.pow_le_pow_right (by decide) w3
    have I := h.adv (t := u) (4 + w) o3 (by simp only [List.length_cons]; omega) e8 e9 (by omega) ⟨e.1, e.2.1, e.2.2.1, e.2.2.2.1, e.2.2.2.2.2.2⟩ m
    rw [show (t :: b1 :: b2 :: b3 :: r).drop (4 + w) = r.drop w by rw [Nat.add_comm]; rfl] at I
    obtain ⟨_, _, si, _, dx, bx, fr⟩ := e
    dsimp only [St.get] at *
    rw [c3_x w h7 hv w0 rfl ho3, num_eq (by omega)]
    exact fast_copy_fused_long_ok k I ⟨by omega, by omega⟩ (by simp only [List.length_drop]; omega) (by simp only [List.length_drop]; omega)
      (by omega) e10 (by omega) e12 (by omega) (by omega) (by omega)
  -- The state once the tag is read, on paper: the literals begin `j` bytes on.
  have I := fun j o (_ : j ≤ 4) ho => h.adv (t := { s with r8 := s.r8 + j, r9 := o }) j o (by simp only [List.length_cons]; omega) rfl rfl ho (by same) rfl
  cases a <;>
  each_goal
    ud; xs; xj c
    · ud; xs; xj c1
      · ud; xs
        rw [c3_0 (by omega) (by omega) rfl rfl ho3, lits_some (by omega) (by omega)]
        exact .jmp (fast_copy_short_no_ol_ok k ((I 4 o3 (by decide) (by omega)).ask k.bufs (j := t.toNat / 8 % 4) (by omega) (by simp only [List.drop_succ_cons, List.drop_zero]; omega) (by om) rfl
          (by same) ⟨f1, f2⟩ (by exact rfl) (by om) (by om) (by om) (by om) (by omega) (by omega)) (by simp only [List.length_drop]; omega) (by omega) (by omega))
      xj c2
      · ud; xs
        exact .jmp (fin 1 _ (by decide) (by decide) (by omega) (by omega) (by same) rfl (by om) (by om) (by om) (by om))
      xs; xj c3
      · ud; xs
        exact .jmp (fin 2 _ (by decide) (by decide) (by omega) (by omega) (by same) rfl (by om) (by om) (by om) (by om))
      · xs
        exact .jmp (fin 3 _ (by decide) (by decide) (by omega) (by omega) (by same) rfl (by om) (by om) (by om) (by om))
    · xs
      rw [fu (by omega) rfl rfl rfl, lits_some (by simp only [List.length_cons]; omega) (by omega)]
      exact .jmp (fast_copy_short_no_ol_ok k ((I 3 (64 + b1.toNat + 256 * b2.toNat) (by decide) (by omega)).ask k.bufs (S := s.r8 + 4 - 1) (j := 1 + t.toNat / 8 % 4) (by omega)
        (by simp only [List.drop_succ_cons, List.drop_zero, List.length_cons]; omega) (by om) (by om)
        (by same) ⟨f1, f2⟩ (by exact rfl) (by om) (by om) (by om) (by om) (by omega) (by omega)) (by simp only [List.length_drop, List.length_cons]; omega) (by omega) (by omega))

theorem fast_copy_ok (k : FastOk dc a W M N) (g : At dc W M last t r out s) (hr : r.length ≤ N) (h5 : t.toNat % 4 ≠ 0) (h10 : s.r10 = t.toNat % 4) :
    Does dc a W M (dec dc.dict W.size last (t :: r) out) .fast_copy s := by
  at_
  obtain ⟨b1, b2, b3, b4, b5, b6, r', rfl⟩ := take6 r (by omega)
  have L : le s.m s.r8 4 = t.toNat + 256 * (b1.toNat + 256 * (b2.toNat + 256 * (b3.toNat + 256 * 0))) :=
    h.ld k.bufs (w := 4) (k := 0) rfl (by simp only [List.length_cons]; omega)
  simp only [List.length_cons] at hr
  have G : ∀ z c l, At dc W M last t (b1 :: b2 :: b3 :: b4 :: b5 :: b6 :: r') out { s with r13 := le s.m s.r8 4, zf := z, cf := c, lf := l } :=
    fun _ _ _ => ⟨h.same (by same) rfl, ⟨f1, f2⟩, h1, h2, h3⟩
  cases a <;>
  each_goal
    ud; xs; xj c
    · exact fast_copy_1_ok k (G _ _ _) (by simp only [List.length_cons]; omega) (by omega) L
    xj c1
    · exact fast_copy_2_ok k (G _ _ _) (by simp only [List.length_cons]; omega) (by omega) L
    · exact .jmp (fast_copy_3_ok k (G _ _ _) (by simp only [List.length_cons]; omega) (by omega) L)
end Minlz.Decode
