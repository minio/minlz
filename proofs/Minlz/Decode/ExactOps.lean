import Minlz.Decode.ExactCopy
/-! The exact loop, from a tag to the copy. Unlike the fast loop, it checks before each load that the block goes on. -/
namespace Minlz.Decode
open Minlz.Asm
open Minlz.Block (num length)
set_option maxHeartbeats 2000000
variable {dc : Dct} {a : Arch} {W : World} {M : Nat → Byte} {N last off n j : Nat} {r out : Bytes} {s s' : St} {t b1 b2 b3 : Byte}

/-! ### The checks before a copy -/
set_option hygiene false in
macro "askse" : tactic => `(tactic|
  (have hsi := g.inv.si; have hdi := g.inv.di; have h12 := g.dx; have ht := k.bufs.hi; have hz := k.bufs.size; have hw := g.inv.hi
   have h9 := g.inv.r9; have o0 := g.inv.last; have hax := g.inv.ax; have hn := g.nh; have n0 := g.n0
   have hsz : W.size = W.hi - W.lo := rfl))
set_option hygiene false in
macro "goe" : tactic => `(tactic| exact ⟨⟨g.inv.same' (by same) rfl, h12, g.n0, hn⟩, by omega, by omega, by om⟩)

theorem Inv.same' (h : Inv dc W M last r out s) (e : Same [.ax, .cx, .si, .di, .r8, .r9, .f0, .f1, .f2, .f3] s s') (m : s'.m = s.m) : Inv dc W M last r out s' := h.same e m

theorem remain_copy_exec_ok (k : ExactOk dc a W M N) (g : AskE dc W M off n r out s) (hr : r.length ≤ N) :
    Does dc a W M (cpy dc.bk W.size n off r out) .remain_copy_exec s := by
  askse
  cases a <;>
  · ud; xs; xj h1
    · exact g.inv.none_ (cpy_none (.inr (by omega))) rfl
    xs; xj h2
    · exact g.inv.none_ (cpy_none (.inl (by omega))) rfl
    rw [cpy_some (by omega) (by omega)]
    xs; xj h3
    · refine remain_overlap k ?_ hr (by omega); goe
    xs; xj h4
    · refine remain_long k ?_ hr (by omega) (by omega); goe
    · refine .jmp (remain_short k ?_ hr (by omega) (by omega)); goe

theorem remain_copy_exec_short_ok (k : ExactOk dc a W M N) (g : AskE dc W M off n r out s) (hr : r.length ≤ N) (hn' : n ≤ 64) :
    Does dc a W M (cpy dc.bk W.size n off r out) .remain_copy_exec_short s := by
  askse
  cases a <;>
  · ud; xs; xj h1
    · exact g.inv.none_ (cpy_none (.inr (by omega))) rfl
    xs; xj h2
    · exact g.inv.none_ (cpy_none (.inl (by omega))) rfl
    rw [cpy_some (by omega) (by omega)]
    xs; xj h3
    · refine remain_overlap k ?_ hr (by omega); goe
    · refine .jmp (remain_short k ?_ hr (by omega) (by omega)); goe

theorem remain_copy_short_no_ol_ok (k : ExactOk dc a W M N) (g : AskE dc W M off n r out s) (hr : r.length ≤ N) (hn' : n ≤ 64) (h4 : 4 ≤ n) (ho : 64 ≤ off) :
    Does dc a W M (cpy dc.bk W.size n off r out) .remain_copy_short_no_ol s := by
  askse
  cases a <;>
  · ud; xs; xj h1
    · exact g.inv.none_ (cpy_none (.inr (by omega))) rfl
    xs; xj h2
    · exact g.inv.none_ (cpy_none (.inl (by omega))) rfl
    rw [cpy_some (by omega) (by omega)]
    have G : ∀ u : St, Same [.ax, .cx, .si, .di, .r8, .r9, .f0, .f1, .f2, .f3] s u → u.m = s.m → u.dx = s.dx → u.bx + s.r9 = s.si → GoE dc W M off n r out u :=
      fun u e m dx bx => ⟨⟨g.inv.same e m, dx.trans h12, g.n0, hn⟩, by omega, by omega, by have := e.2.2.1; dsimp only [St.get] at this; omega⟩
    xs; xj h
    · have g := G { s with bx := s.si - s.r9, r10 := s.si + s.dx } (by same) rfl rfl (by om)
      exact remain_copy_short_no_ol_memmove_move_4through8 _ (g.cp k.bufs (by omega)) (by om) (by om) (g.fin k hr (by omega))
    xs; xj h
    · have g := G { s with bx := s.si - s.r9, r10 := s.si + s.dx } (by same) rfl rfl (by om)
      exact remain_copy_short_no_ol_memmove_move_8through16 _ (g.cp k.bufs (by omega)) (by om) (by om) (g.fin k hr (by omega))
    xs; xj h
    · have g := G { s with bx := s.si - s.r9, r10 := s.si + s.dx } (by same) rfl rfl (by om)
      exact remain_copy_short_no_ol_memmove_move_17through32 _ (g.cp k.bufs (by omega)) (by om) (by om) (g.fin k hr (by omega))
    · have g := G { s with bx := s.si - s.r9, r10 := s.si + s.dx } (by same) rfl rfl (by om)
      exact .jmp (remain_copy_short_no_ol_memmove_move_33through64 _ (g.cp k.bufs (by omega)) (by om) (by om) (g.fin k hr (by omega)))

set_option hygiene false in
macro "lle" : tactic => `(tactic|
  (ud; xs; xj h1
   · exact g.inv.none_ (cpy_none (.inr (by omega))) rfl
   xs; xj h2
   · exact g.inv.none_ (cpy_none (.inl (by omega))) rfl
   rw [cpy_some (by omega) (by omega)]
   have g' : GoE dc W M off n r out { s with bx := s.si - s.r9 } := by goe
   xs))
theorem remain_copy_exec_long_long_ok (k : ExactOk dc a W M N) (g : AskE dc W M off n r out s) (hr : r.length ≤ N) (hn' : 64 ≤ n) (ho : 64 ≤ off) :
    Does dc a W M (cpy dc.bk W.size n off r out) .remain_copy_exec_long_long s := by
  askse
  cases a
  · lle
    exact .jmp (remain_copy_long_by64 s.m _ (by om) (by om) (by om) ht (by om) .start (Nat.le_refl _) (by om) (by om) (by om)
      (by om) (by om) fun t e p => remain_copy_done_ok k g' hr e (by
        dsimp only at p ⊢; rw [h12, h9] at p; exact p.mtd (by omega) (by omega)))
  · lle
    exact .jmp (remain_copy_long_by32 s.m _ _ ⟨off, by om, by om, by om, rfl⟩ (by om) (by om) ht (by om) .start (Nat.le_refl _) (by om) (by om)
      (by om) fun t e p => remain_copy_done_ok k g' hr e (by dsimp only at p ⊢; rw [h12] at p; exact p.mtd (by omega) (by omega)))

/-! ### Up to 4 literals before a copy -/
theorem fuse2_3 : Copies dc.kind a keepU (·.r8) (·.r10) (·.r10) 3 3 .remain_copy2_fused_lits_move_3 .remain_copy2_fused_lits_done := by copies
theorem fuse2_4 : Copies dc.kind a keepU (·.r8) (·.r10) (·.r10) 4 4 .remain_copy2_fused_lits_move_4 .remain_copy2_fused_lits_done := by copies
theorem fuse3s_3 : Copies dc.kind a keepU (·.r8) (·.r10) (·.r10) 3 3 .remain_copy3s_fused_lits_move_3 .remain_copy3s_fused_lits_done := by copies
theorem fuse3s_4 : Copies dc.kind a keepU (·.r8) (·.r10) (·.r10) 4 4 .remain_copy3s_fused_lits_move_4 .remain_copy3s_fused_lits_done := by copies
theorem fuse3_3 : Copies dc.kind a keepU (·.r8) (·.r10) (·.r10) 3 3 .remain_copy3_fused_lits_move_3 .remain_copy3_fused_lits_done := by copies
theorem fuse3_4 : Copies dc.kind a keepU (·.r8) (·.r10) (·.r10) 4 4 .remain_copy3_fused_lits_move_4 .remain_copy3_fused_lits_done := by copies

/-- `n` bytes are to be copied from `off` back, once `j` literals have been. -/
theorem Inv.askE (h : Inv dc W M off r out s) (B : Bufs W) (hj : j ≤ r.length) (hs : s.si + j ≤ W.hi) (c : Cpd W s.m s'.m s.si s.r8 j)
    (e : Same [.ax, .cx, .r9, .f0, .f1, .f2, .f3] s s') (r8 : s'.r8 = s.r8 + j) (si : s'.si = s.si + j) (di : s'.di = s.di + j) (dx : s'.dx = n) (n0 : 0 < n)
    (nh : n < 33554432) : AskE dc W M off n (r.drop j) (out ++ r.take j) s' :=
  ⟨h.lits B hj hs c e rfl r8 si di, dx, n0, nh⟩

set_option hygiene false in
/-- After the checks: 1 or 2 literals, 3, or 4. `cp` is about the state before, and `fin` goes on. -/
macro "fuse" m3:ident m4:ident : tactic => `(tactic|
  (xs; xj c3
   · exact $m3 _ cp (by om) (by om) fin
   xj c4
   · exact $m4 _ cp (by om) (by om) fin
   have hP := cp.start s.m
   xm
   exact .jmp (fin _ (by same) (Cpd.of hP cp.lo cp.hi (by intro i a b; omega)))))

theorem remain_copy_fused_long_ok (k : ExactOk dc a W M N) (h : Inv dc W M off r out s) (hr : r.length ≤ N) (h10 : s.r10 = j) (j3 : j ≤ 4)
    (h12 : s.dx = n) (hn : 64 ≤ n) (nh : n < 33554432) (ho : 64 ≤ off) :
    Does dc a W M (lits W.size j r out (cpy dc.bk W.size n off)) .remain_copy_fused_long s := by
  facts; have ap := k.bufs.apart
  have fin : j ≤ r.length → W.lo + out.length + j ≤ W.hi → ∀ u : St, Same keepU s u → Cpd W s.m u.m s.si s.r8 s.r10 →
      Does dc a W M (cpy dc.bk W.size n off (r.drop j) (out ++ r.take j)) .remain_copy3_fused_lits_done u := by
    intro l1 l2 u e c
    obtain ⟨ax, cx, si, di, r8, r9, dx, r10, fr⟩ := e
    dsimp only [St.get] at *
    rw [h10] at c
    cases a <;>
    · ud; xs
      refine .jmp (remain_copy_exec_long_long_ok k ?_ ?_ hn ho)
      · exact h.askE k.bufs l1 (by omega) c (by exact ⟨ax, cx, r9, fr⟩) (by om) (by om) (by om) (by om) (by omega) nh
      · simp only [List.length_drop]; omega
  cases a <;>
  · ud; xs; xj z
    · have z : j = 0 := by omega
      subst z; rw [lits_zero (by omega)]
      exact remain_copy_exec_long_long_ok k ⟨h.same (by same) rfl, h12, by omega, nh⟩ hr hn ho
    xs; xj c1
    · exact h.none_ (lits_none (by omega)) rfl
    xs; xj c2
    · exact h.none_ (lits_none (by omega)) rfl
    rw [lits_some (by omega) (by omega)]
    have fin := fin (by omega) (by omega)
    have cp : Cp W s.si s.r8 s.r10 s.r10 := ⟨by omega, by omega, by omega, by omega, .inr (by omega), by omega, by omega⟩
    fuse fuse3_3 fuse3_4

theorem remain_copy_3_0_extra_ok (k : ExactOk dc a W M N) (h : Inv dc W M off r out s) (hr : r.length ≤ N) (h10 : s.r10 = j) (j3 : j ≤ 4)
    (h12 : s.dx + 4 = n) (hn : n ≤ 64) (ho : 64 ≤ off) :
    Does dc a W M (lits W.size j r out (cpy dc.bk W.size n off)) .remain_copy_3_0_extra s := by
  facts; have ap := k.bufs.apart
  have fin : j ≤ r.length → W.lo + out.length + j ≤ W.hi → ∀ u : St, Same keepU { s with dx := s.dx + 4 } u → Cpd W s.m u.m s.si s.r8 s.r10 →
      Does dc a W M (cpy dc.bk W.size n off (r.drop j) (out ++ r.take j)) .remain_copy3s_fused_lits_done u := by
    intro l1 l2 u e c
    obtain ⟨ax, cx, si, di, r8, r9, dx, r10, fr⟩ := e
    dsimp only [St.get] at *
    rw [h10] at c
    cases a <;>
    · ud; xs
      refine .jmp (remain_copy_short_no_ol_ok k ?_ ?_ hn (by omega) ho)
      · exact h.askE k.bufs l1 (by omega) c (by exact ⟨ax, cx, r9, fr⟩) (by om) (by om) (by om) (by om) (by omega) (by omega)
      · simp only [List.length_drop]; omega
  cases a <;>
  · ud; xs; xj z
    · have z : j = 0 := by omega
      subst z; rw [lits_zero (by omega)]
      exact remain_copy_short_no_ol_ok k ⟨h.same (by same) rfl, h12, by omega, by omega⟩ hr hn (by omega) ho
    xs; xj c1
    · exact h.none_ (lits_none (by omega)) rfl
    xs; xj c2
    · exact h.none_ (lits_none (by omega)) rfl
    rw [lits_some (by omega) (by omega)]
    have fin := fin (by omega) (by omega)
    have cp : Cp W s.si s.r8 s.r10 s.r10 := ⟨by omega, by omega, by omega, by omega, .inr (by omega), by omega, by omega⟩
    fuse fuse3s_3 fuse3s_4
end Minlz.Decode
