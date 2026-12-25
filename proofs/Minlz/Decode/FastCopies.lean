import Minlz.Decode.FastCopy
/-! The fast loop's copies, continued: long ones, those that overlap, and the checks before all of them. -/
namespace Minlz.Decode
open Minlz.Asm
set_option maxHeartbeats 1000000
variable {dc : Dct} {a : Arch} {W : World} {M : Nat → Byte} {N last off n : Nat} {r out : Bytes} {s t : St}

theorem fast_no_ol (k : FastOk dc a W M N) (g : Go dc W M off n r out s) (hr : r.length ≤ N) (hn : n ≤ 64) (ho : 64 ≤ off) {l}
    (hl : l = .fast_copy_short_no_ol_memmove_move_8through16 ∧ n ≤ 16 ∨ l = .fast_copy_short_no_ol_memmove_move_17through32 ∧ 16 < n ∧ n ≤ 32 ∨
      l = .fast_copy_short_no_ol_memmove_move_33through64 ∧ 32 < n) :
    Does dc a W M (dec dc.bk W.size off r (Block.copy off n out)) l s := by
  have := g.inv.si; have := g.r12; have := g.r11; have := g.fits; have := g.n0; have := g.room; have := g.inv.last
  have c16 := g.cp k.bufs 16
  have cn := g.cp k.bufs s.r12 (by omega) (by omega) (by omega)
  have fin : ∀ t, Same keepF s t → Cpd W s.m t.m s.si s.r11 s.r12 → Does dc a W M (dec dc.bk W.size off r (Block.copy off n out)) .fast_copy_done t :=
    fun t e c => fast_copy_done_ok k g hr e (Cpd.mtd (by rw [g.r12, show s.r11 = s.si - off by omega] at c; exact c) (by omega) (by omega) (by omega))
  rcases hl with ⟨rfl, h⟩ | ⟨rfl, h⟩ | ⟨rfl, h⟩
  · exact fast_copy_short_no_ol_memmove_move_8through16 _ (c16 (by omega) (by omega) (by omega)) (by om) (by om) fin
  · exact fast_copy_short_no_ol_memmove_move_17through32 _ cn (by om) (by om) fin
  · exact fast_copy_short_no_ol_memmove_move_33through64 _ cn (by om) (by om) fin

theorem fast_long (k : FastOk dc a W M N) (g : Go dc W M off n r out s) (hr : r.length ≤ N) (hn : 64 ≤ n) (ho : n ≤ off) :
    Does dc a W M (dec dc.bk W.size off r (Block.copy off n out)) .fast_copy_long s := by
  have hsi := g.inv.si; have h12 := g.r12; have h11 := g.r11; have := g.fits; have hb := g.back; have ht := k.bufs.hi
  have cn := g.cp k.bufs s.r12 (by omega) (by omega) (by omega)
  have ⟨lo, hi, n0, nw, src, off', top⟩ := cn
  have fin : ∀ t, Same keepF s t → Cpd W s.m t.m s.si s.r11 s.r12 → Does dc a W M (dec dc.bk W.size off r (Block.copy off n out)) .fast_copy_done t :=
    fun t e c => fast_copy_done_ok k g hr e (Cpd.mtd (by rw [g.r12, show s.r11 = s.si - off by omega] at c; exact c) (by omega) (by omega) ho)
  cases a
  · ud; xs; xj h
    · exact fast_copy_aligned s.m _ _ cn (by om) (cn.start s.m) (fun i h1 h2 => by dsimp only at h1 h2; omega) (by om)
        (by om) (by om) (fun _ _ => rfl) (fun _ _ => rfl) (fun _ _ => by dsimp only) (fun _ _ => by dsimp only) fin
    · omega
  · ud; xs
    exact .jmp (fast_copy_by32 s.m _ _ ⟨cn, rfl⟩ lo hi ht (by om) .start (Nat.le_refl _) (by om) rfl (by om)
      fun t e p => fin t e (p.cpd lo hi))

theorem fast_overlap (k : FastOk dc a W M N) (g : Go dc W M off n r out s) (hr : r.length ≤ N) (ho : off < n) :
    Does dc a W M (dec dc.bk W.size off r (Block.copy off n out)) .fast_copy_overlap s := by
  have hsi := g.inv.si; have hdi := g.inv.di; have h12 := g.r12; have h11 := g.r11; have hf := g.fits; have hb := g.back
  have ht := k.bufs.hi; have hz := k.bufs.size; have o0 := g.inv.last; have h9 := g.inv.r9; have o1 := o0.1
  have tag : s.r10 < 256 := by
    have := g.r10
    match r, this with
    | [], h => simp only [num'] at h; omega
    | b :: _, h => simp only [num', Nat.mul_zero, Nat.add_zero] at h; have := b.isLt; omega
  have kk := fun (t : St) (e : Same [.ax, .cx, .dx, .bx, .r8, .r9, .r10, .f0, .f1, .f2, .f3] s t) (di : t.di = s.di + n) => after k g hr e di
  have P0 : ∀ e, Ag s.m s.m (spec s.m s.si off) s.si e s.si := fun _ => .start
  have old : ∀ x, x < s.si → s.m x = spec s.m s.si off x := fun x h => (spec_old h).symm
  cases a <;>
  · ud; xs; xj h1
    · ud; xs
      exact .jmp (loop_16 (D := s.si) (off := off) (n := n) _ ⟨o0.1, by omega, by omega, ht, P0 _, Nat.le_refl _, by om, tag⟩
        (by om) (by omega) h11 (kk _ (by same) (by om)))
    xs; xj h2
    · ud; xs
      exact .jmp (loop_4 (D := s.si) (off := off) (n := n) _ ⟨o0.1, by omega, by omega, ht, P0 _, Nat.le_refl _, by om, tag⟩
        (by om) (by omega) h11 (kk _ (by same) (by om)))
    xj h3
    · have o3 : off = 3 := by omega
      subst o3
      ud; xs
      refine .jmp (loop_3 (D := s.si) (n := n) _ 0 ⟨o0.1, by omega, by omega, ht, P0 _, Nat.le_refl _, by om, tag⟩
        (by om) h11 rfl ⟨0, by omega⟩ (fun j hj => ?_) (kk _ (by same) (by om)))
      dsimp only; rw [byte_le _ _ (by omega), old _ (by omega)]; exact spec_per o0.1 .one (by omega) (by omega)
    xs; xj h4
    · have o2 : off = 2 := by omega
      subst o2
      have v0 : ∀ j, j < 2 → s.m (s.r11 + j) = spec s.m s.si 2 (s.si + j) :=
        fun j hj => (old _ (by omega)).trans (spec_per o0.1 .one (by omega) (by omega))
      ud; xs; xj h5
      · refine loop_2 (D := s.si) (n := n) _ ⟨o0.1, by omega, by omega, ht, P0 _, Nat.le_refl _, by om, tag⟩
          (by om) (by om) (fun j hj => ?_) (kk _ (by same) (by om))
        dsimp only; rw [byte_lower (by omega), byte_le _ _ (by omega)]; exact v0 j hj
      · have hP := P0 (s.si + n)
        have hk : Mul 2 2 := .one
        xg (first | exact v0 _ (by omega) | back hk)
        refine .jmp (loop_2 (D := s.si) (n := n) _ ⟨o0.1, by omega, by omega, ht, hP.to (by om), by om, by om, tag⟩
          (by om) (by om) (fun j hj => ?_) (kk _ (by same) (by om)))
        dsimp only; rw [byte_lower (by omega), byte_le _ _ (by omega)]; back hk
    · have o1 : off = 1 := by omega
      subst o1
      xs
      refine .jmp (loop_1 (D := s.si) (n := n) _ ⟨o0.1, by omega, by omega, ht, P0 _, Nat.le_refl _, by om, tag⟩
        (by om) (fun x hx => ?_) (kk _ (by same) (by om)))
      dsimp only; rw [byte_lower (by omega), byte_le _ _ (by omega), old _ (by omega)]
      exact spec_per o0.1 (show Mul 1 (x - s.r11) from ⟨x - s.r11, by omega⟩) (by omega) (by omega)

/-- Before the checks: `n` bytes are to be copied from `off` back. -/
structure Ask (dc : Dct) (W : World) (M : Nat → Byte) (off n : Nat) (r out : Bytes) (s : St) : Prop where
  inv : Inv dc W M off r out s
  f : Fm W s
  r12 : s.r12 = n
  n0 : 0 < n
  nh : n < 33554432
  room : s.si + 16 ≤ W.hi
  next : 0 < r.length

set_option hygiene false in
macro "asks" : tactic => `(tactic|
  (have hsi := g.inv.si; have hdi := g.inv.di; have h12 := g.r12; have ht := k.bufs.hi; have hz := k.bufs.size; have hw := g.inv.hi
   have h9 := g.inv.r9; have o0 := g.inv.last; have hax := g.inv.ax; have h8 := g.inv.r8; have h0 := g.next; have hn := g.nh; have hs := k.bufs.shi
   have hsl := g.inv.slo; have hsz : W.size = W.hi - W.lo := rfl; have rm := g.room))
set_option hygiene false in
/-- `Go` of a later state. -/
macro "go" : tactic => `(tactic|
  exact ⟨g.inv.same (by same) rfl, ⟨g.f.dx, g.f.bx⟩, h12, g.n0, hn, by omega, rm, by omega, by om,
    g.inv.ld k.bufs (w := 1) (k := 0) rfl (by omega)⟩)

theorem fast_copy_exec_ok (k : FastOk dc a W M N) (g : Ask dc W M off n r out s) (hr : r.length ≤ N) :
    Does dc a W M (cpy dc.bk W.size n off r out) .fast_copy_exec s := by
  asks
  cases a <;>
  · ud; xs; xj h1
    · exact g.inv.none_ (cpy_none (.inr (by omega))) rfl
    xs; xj h2
    · exact g.inv.none_ (cpy_none (.inl (by omega))) rfl
    rw [cpy_some (by omega) (by omega)]
    xs; xj h3
    · refine fast_overlap k ?_ hr (by omega); go
    xs; xj h4
    · refine fast_long k ?_ hr (by omega) (by omega); go
    · refine .jmp (fast_short k ?_ hr (by omega) (by omega)); go

theorem fast_copy_exec_short_ok (k : FastOk dc a W M N) (g : Ask dc W M off n r out s) (hr : r.length ≤ N) (hn' : n ≤ 64) :
    Does dc a W M (cpy dc.bk W.size n off r out) .fast_copy_exec_short s := by
  asks
  cases a <;>
  · ud; xs; xj h1
    · exact g.inv.none_ (cpy_none (.inr (by omega))) rfl
    xs; xj h2
    · exact g.inv.none_ (cpy_none (.inl (by omega))) rfl
    rw [cpy_some (by omega) (by omega)]
    xs; xj h3
    · refine fast_overlap k ?_ hr (by omega); go
    · refine .jmp (fast_short k ?_ hr (by omega) (by omega)); go

theorem fast_copy_short_no_ol_ok (k : FastOk dc a W M N) (g : Ask dc W M off n r out s) (hr : r.length ≤ N) (hn' : n ≤ 64) (ho : 64 ≤ off) :
    Does dc a W M (cpy dc.bk W.size n off r out) .fast_copy_short_no_ol s := by
  asks
  cases a <;>
  · ud; xs; xj h1
    · exact g.inv.none_ (cpy_none (.inr (by omega))) rfl
    xs; xj h2
    · exact g.inv.none_ (cpy_none (.inl (by omega))) rfl
    rw [cpy_some (by omega) (by omega)]
    xs; xj h3
    · refine fast_no_ol k ?_ hr hn' ho (.inl ⟨rfl, by omega⟩); go
    xs; xj h4
    · refine fast_no_ol k ?_ hr hn' ho (.inr (.inl ⟨rfl, by omega⟩)); go
    · refine .jmp (fast_no_ol k ?_ hr hn' ho (.inr (.inr ⟨rfl, by omega⟩))); go

set_option hygiene false in
macro "ll" : tactic => `(tactic|
  (ud; xs; xj h1
   · exact g.inv.none_ (cpy_none (.inr (by omega))) rfl
   xs; xj h2
   · exact g.inv.none_ (cpy_none (.inl (by omega))) rfl
   rw [cpy_some (by omega) (by omega)]
   have g' : Go dc W M off n r out { s with r11 := s.si - s.r9, r10 := le s.m s.r8 1 } := by go
   xs))
theorem fast_copy_exec_long_long_ok (k : FastOk dc a W M N) (g : Ask dc W M off n r out s) (hr : r.length ≤ N) (hn' : 64 ≤ n) (ho : 64 ≤ off) :
    Does dc a W M (cpy dc.bk W.size n off r out) .fast_copy_exec_long_long s := by
  asks
  cases a
  · ll
    exact .jmp (fast_copy_long_by64 s.m _ (by om) (by om) (by om) ht (by om) .start (Nat.le_refl _) (by om) (by om) (by om)
      (by om) (by om) fun t e p => fast_copy_done_ok k g' hr e (by
        dsimp only at p ⊢; rw [h12, h9] at p; exact p.mtd (by omega) (by omega)))
  · ll
    exact .jmp (fast_copy_long_by32 s.m _ _ ⟨off, by om, by om, by om, rfl⟩ (by om) (by om) ht (by om) .start (Nat.le_refl _) (by om) (by om)
      (by om) fun t e p => fast_copy_done_ok k g' hr e (by dsimp only at p ⊢; rw [h12] at p; exact p.mtd (by omega) (by omega)))
end Minlz.Decode
