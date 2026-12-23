import Minlz.Decode.FastCopies
import Minlz.Decode.Ops
/-! The fast loop's literals, and repeats, which have the same tags. -/
namespace Minlz.Decode
open Minlz.Asm
open Minlz.Block (num length)
set_option maxHeartbeats 1000000
variable {a : Arch} {W : World} {M : Nat → Byte} {N last off n : Nat} {r out : Bytes} {s s' : St} {t : Byte}

/-- The number that `w` bytes hold. -/
theorem num_eq {w : Nat} {r : Bytes} (h : w ≤ r.length) : num w r = some (num' w r, r.drop w) := by
  induction w generalizing r with
  | zero => rfl
  | succ w ih =>
    cases r with
    | nil => simp at h
    | cons b r => simp only [List.length_cons] at h; simp only [num, ih (by omega : w ≤ r.length), num', List.drop_succ_cons]; rfl

/-- Ready to append `n` literals: they are there, and there is room. -/
structure GoL (W : World) (M : Nat → Byte) (last n : Nat) (r out : Bytes) (s : St) : Prop where
  inv : Inv W M last r out s
  f : Fm W s
  r12 : s.r12 = n
  n0 : 0 < n
  has : n ≤ r.length
  fits : W.lo + out.length + n ≤ W.hi

theorem lits_none {size F} (h : n > r.length ∨ out.length + n > size) : lits size n r out F = none := by rw [lits, ite_eq_left h]
theorem lits_some {size F} (h1 : n ≤ r.length) (h2 : out.length + n ≤ size) : lits size n r out F = F (r.drop n) (out ++ r.take n) := by
  rw [lits, ite_eq_right (by omega)]

theorem FastOk.stop' (k : FastOk a W M N) (h : Inv W M last r out s) : Does a W M (dec W.size last r out) .fast_end_done s := by
  cases a <;> (ud; exact .jmp (k.rest h))

theorem fast_litcopy_done_ok (k : FastOk a W M N) (g : GoL W M last n r out s) (hr : r.length ≤ N) (e : Same keepL s s')
    (c : Cpd W s.m s'.m s.si s.r8 n) : Does a W M (dec W.size last (r.drop n) (out ++ r.take n)) .fast_litcopy_done s' := by
  obtain ⟨ax, cx, dx, bx, si, di, r8, r9, r12, _⟩ := e
  dsimp only [St.get] at *
  have hsi := g.inv.si; have hdi := g.inv.di; have hf := g.fits; have := k.bufs.hi; have hz := k.bufs.size; have h12 := g.r12
  have h8 := g.inv.r8; have f1 := g.f.dx; have f2 := g.f.bx; have := k.bufs.shi; have hn := g.has; have n0 := g.n0; have hsl := g.inv.slo
  have I : ∀ u : St, Same [.ax, .cx, .r9] s u → u.m = s'.m → u.r8 = s.r8 + n → u.si = s.si + n → u.di = s.di + n →
      Inv W M last (r.drop n) (out ++ r.take n) u := fun u e hm h1 h2 h3 => g.inv.lits k.bufs hn (by omega) c e hm h1 h2 h3
  cases a <;>
  · ud; xs; xj h
    · exact k.stop' (I _ (by exact ⟨ax, cx, r9, trivial⟩) (by exact rfl) (by om) (by om) (by om))
    · obtain ⟨b, r', hb⟩ : ∃ b r', r.drop n = b :: r' := by
        cases q : r.drop n with
        | nil => have := congrArg List.length q; simp only [List.length_drop, List.length_nil] at this; omega
        | cons b r' => exact ⟨b, r', rfl⟩
      have hl := congrArg List.length hb; simp only [List.length_drop, List.length_cons] at hl
      have I' := I { s' with r8 := s'.r8 + s'.r12, si := s'.si + s'.r12, di := s'.di + s'.r12 } ⟨ax, cx, r9, trivial⟩ rfl (by om) (by om) (by om)
      have ld : le s'.m (s'.r8 + s'.r12) 1 = b.toNat := by
        have := I'.ld k.bufs (w := 1) (k := 0) (x := s'.r8 + s'.r12) rfl (by simp only [List.length_drop]; omega)
        rw [hb] at this; exact this
      xs; rw [ld]; xj h'
      · exact k.stop' (I _ (by exact ⟨ax, cx, r9, trivial⟩) (by exact rfl) (by om) (by om) (by om))
      · xs
        have q := fun u e m r8 si di => k.op (t := b) (r := r') (last := last) (out := out ++ r.take n) (s := u) (by omega) (hb ▸ I u e m r8 si di)
        rw [hb]
        xj c'
        · exact (q _ (by exact ⟨ax, cx, r9, trivial⟩) (by exact rfl) (by om) (by om) (by om) ⟨by om, by om⟩ (by om) (by om) (by om)).1 (by omega)
        · exact .jmp ((q _ (by exact ⟨ax, cx, r9, trivial⟩) (by exact rfl) (by om) (by om) (by om) ⟨by om, by om⟩ (by om) (by om) (by om)).2 (by omega) (by om))

theorem GoL.cp (g : GoL W M last n r out s) (B : Bufs W) (w : Nat) (h : n ≤ w) (h' : s.si + w ≤ W.hi) (h2 : s.r8 + w ≤ W.shi) :
    Cp W s.si s.r8 s.r12 w := by
  have := g.inv.si; have := B.hi; have := B.shi; have := g.r12; have := g.n0; have := g.inv.slo; have := B.apart
  exact ⟨by omega, by omega, by omega, by omega, .inr (by omega), by omega, by omega⟩

set_option hygiene false in
/-- What the invariant `h` says of the numbers, for omega. -/
macro "facts" : tactic => `(tactic|
  (have hsi := h.si; have hdi := h.di; have h9 := h.r9; have hl := h.last; have hax := h.ax; have hcx := h.cx; have h8 := h.r8
   have hsl := h.slo; have hw := h.hi; have bhi := k.bufs.hi; have bshi := k.bufs.shi; have bsz := k.bufs.size
   have hsz : W.size = W.hi - W.lo := rfl))

/-- Literals of up to 29 bytes, and repeats as short. -/
theorem fast_lit_0_ok (k : FastOk a W M N) (h : Inv W M last (t :: r) out s) (f : Fm W s) (hr : r.length ≤ N) (h1 : s.r8 < s.dx)
    (h2 : s.si < s.bx) (h3 : s.r11 = t.toNat / 4) (h4 : s.r12 = t.toNat / 8) (h5 : t.toNat % 4 = 0) (h6 : t.toNat / 8 < 29) :
    Does a W M (dec W.size last (t :: r) out) .fast_lit_0 s := by
  facts; have f1 := f.dx; have f2 := f.bx
  simp only [List.length_cons] at h8
  have I := fun u e m (e8 : u.r8 = s.r8 + 1) e9 => h.adv (t := u) 1 last (by simp only [List.length_cons]; omega) e8 e9 hl e m
  cases a <;>
  · ud; xs; xj c
    · rw [rep_0 (n := t.toNat / 8 + 1) (by omega) (by omega) h6 rfl]
      exact fast_copy_exec_short_ok k ⟨I _ (by same) rfl rfl h9, ⟨f1, f2⟩, by om, by omega, by omega, by om, by omega⟩ hr (by omega)
    · rw [lit_0 (n := t.toNat / 8 + 1) (by omega) h6 rfl]
      xs; xj c1
      · exact h.none_ (lits_none (by omega)) rfl
      xs; xj c2
      · exact h.none_ (lits_none (by omega)) rfl
      rw [lits_some (by omega) (by omega)]
      have g : ∀ u : St, Same [.ax, .cx, .si, .di, .dx, .bx] s u → u.m = s.m → u.r8 = s.r8 + 1 → u.r9 = last → u.r12 = s.r12 + 1 →
          GoL W M last (t.toNat / 8 + 1) r out u := fun u e m e8 e9 e12 =>
        ⟨I u ⟨e.1, e.2.1, e.2.2.1, e.2.2.2.1, trivial⟩ m e8 e9, ⟨(congrArg (· + 20) e.2.2.2.2.1).trans f1, (congrArg (· + 20) e.2.2.2.2.2.1).trans f2⟩,
          by omega, by omega, by omega, by omega⟩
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

theorem fast_lit_long (k : FastOk a W M N) (g : GoL W M last n r out s) (hr : r.length ≤ N) (h1 : 16 < n) (h2 : n ≤ 64) :
    Does a W M (dec W.size last (r.drop n) (out ++ r.take n)) .fast_litcopy_short_reduced s := by
  have := g.r12; have := g.inv.si; have := g.inv.r8; have := g.has; have := g.fits; have := k.bufs.hi
  have g' : ∀ z c l, GoL W M last n r out { s with zf := z, cf := c, lf := l } := fun _ _ _ => ⟨g.inv.same (by same) rfl, ⟨g.f.dx, g.f.bx⟩, g.r12, g.n0, g.has, g.fits⟩
  cases a <;>
  · ud; xs; xj c4
    · have g := g' (some (decide (s.r12 = 32))) (some (decide (s.r12 < 32))) none
      exact fast_lit_longer_copy_memmove_move_17through32 _ (g.cp k.bufs _ (by om) (by om) (by om)) (by om) (by om)
        fun t e c => fast_litcopy_done_ok k g hr e (by rw [← g.r12]; exact c)
    · have g := g' (some (decide (s.r12 = 32))) (some (decide (s.r12 < 32))) none
      exact .jmp (fast_lit_longer_copy_memmove_move_33through64 _ (g.cp k.bufs _ (by om) (by om) (by om)) (by om) (by om)
        fun t e c => fast_litcopy_done_ok k g hr e (by rw [← g.r12]; exact c))

/-- From 30 bytes on: `n` literals, or a repeat of `n` bytes. -/
theorem fast_litcopy_long_ok (k : FastOk a W M N) (h : Inv W M last r out s) (f : Fm W s) (hr : r.length ≤ N) (h1 : 0 < r.length)
    (h2 : s.si + 16 ≤ W.hi) (h4 : s.r12 + 30 = n) (h5 : n < 33554432) :
    (s.r11 % 2 = 1 → Does a W M (cpy W.size n last r out) .fast_litcopy_long s) ∧
    (s.r11 % 2 = 0 → Does a W M (lits W.size n r out (dec W.size last)) .fast_litcopy_long s) := by
  facts; have f1 := f.dx; have f2 := f.bx
  refine ⟨fun h3 => ?_, fun h3 => ?_⟩
  · cases a <;>
    · ud; xs; xj c
      · exact fast_copy_exec_ok k ⟨h.same (by same) rfl, ⟨f1, f2⟩, by om, by omega, h5, h2, h1⟩ hr
      · omega
  · have g : ∀ u : St, n ≤ r.length → W.lo + out.length + n ≤ W.hi → Same [.ax, .cx, .si, .di, .r8, .r9] s u → u.m = s.m → u.dx = s.dx → u.bx = s.bx → u.r12 = s.r12 + 30 →
        GoL W M last n r out u := fun u q1 q2 e m d b e12 =>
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
        exact .jmp (fast_litcopy_by32 s.m _ _ ⟨cp, rfl⟩ cp.lo cp.hi bhi (by om) .start (Nat.le_refl _) (by om) (by om) (by om)
          fun t e p => fast_litcopy_done_ok k g hr e (by rw [← h4]; exact p.cpd cp.lo cp.hi))
end Minlz.Decode
