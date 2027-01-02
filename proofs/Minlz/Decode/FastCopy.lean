import Minlz.Decode.Step
import Minlz.Decode.Loops
import Minlz.Decode.By64
import Minlz.Decode.Overlap
import Minlz.Decode.Ops
/-! The copies of the fast loop, from the checks of offset and length to the next tag. -/
namespace Minlz.Decode
open Minlz.Asm
open Minlz.Block (num)
set_option maxHeartbeats 1000000
variable {dc : Dct} {a : Arch} {W : World} {M : Nat → Byte} {N last off n : Nat} {r out : Bytes} {s t : St}

abbrev _root_.Minlz.Asm.World.size (W : World) : Nat := W.hi - W.lo

theorem Inv.same (h : Inv dc W M last r out s) (e : Same [.ax, .cx, .si, .di, .r8, .r9, .f0, .f1, .f2, .f3] s t) (m : t.m = s.m) : Inv dc W M last r out t :=
  h.adv 0 last (by omega) e.2.2.2.2.1 (e.2.2.2.2.2.1.trans h.r9) h.last ⟨e.1, e.2.1, e.2.2.1, e.2.2.2.1, e.2.2.2.2.2.2⟩ m

theorem cpy_none {dt size} (h : out.length + n > size ∨ off > dt.cont.length + out.length) : cpy dt size n off r out = none := by rw [cpy, ite_eq_left h]
theorem cpy_some {dt size} (h1 : out.length + n ≤ size) (h2 : off ≤ dt.cont.length + out.length) :
    cpy dt size n off r out = dec dt size off r (grow dt off n out) := by rw [cpy, ite_eq_right (by omega)]

theorem lits_none {size F} (h : n > r.length ∨ out.length + n > size) : lits size n r out F = none := by rw [lits, ite_eq_left h]
theorem lits_some {size F} (h1 : n ≤ r.length) (h2 : out.length + n ≤ size) : lits size n r out F = F (r.drop n) (out ++ r.take n) := by
  rw [lits, ite_eq_right (by omega)]
/-- The number that `w` bytes hold. -/
theorem num_eq {w : Nat} {r : Bytes} (h : w ≤ r.length) : num w r = some (num' w r, r.drop w) := by
  induction w generalizing r with
  | zero => rfl
  | succ w ih =>
    cases r with
    | nil => simp at h
    | cons b r => simp only [List.length_cons] at h; simp only [num, ih (by omega : w ≤ r.length), num', List.drop_succ_cons]; rfl
set_option hygiene false in
/-- What the invariant `h` says of the numbers, for omega. -/
macro "facts" : tactic => `(tactic|
  (have hsi := h.si; have hdi := h.di; have h9 := h.r9; have hl := h.last; have hax := h.ax; have hcx := h.cx; have h8 := h.r8
   have hsl := h.slo; have hw := h.hi; have bhi := k.bufs.hi; have bshi := k.bufs.shi; have bsz := k.bufs.size
   have hsz : W.size = W.hi - W.lo := rfl))

/-- The fast loop's registers: 20 bytes before the end of `src` and of `dst`. -/
structure Fm (W : World) (s : St) : Prop where
  dx : s.dx + 20 = W.shi
  bx : s.bx + 20 = W.hi

/-- The code does what the spec says from an operation on, if fewer than `N` bytes follow its tag, and from the exact loop. -/
structure FastOk (dc : Dct) (a : Arch) (W : World) (M : Nat → Byte) (N : Nat) : Prop where
  bufs : Bufs W
  book : dc.kind.booked = true → BookOk dc a W M
  cont : dc.kind.rel = true → ContOk dc a W M
  op : ∀ {t : Byte} {r last out s}, r.length < N → Inv dc W M last (t :: r) out s → Fm W s → s.r8 < s.dx → s.si < s.bx → s.r11 = t.toNat / 4 →
    (t.toNat % 4 = 0 → Does dc a W M (dec dc.dict W.size last (t :: r) out) .fast_lits s) ∧
    (t.toNat % 4 ≠ 0 → s.r10 = t.toNat % 4 → Does dc a W M (dec dc.dict W.size last (t :: r) out) .fast_copy s)
  rest : ∀ {r last out s}, Inv dc W M last r out s → Does dc a W M (dec dc.dict W.size last r out) .remain_loop s

theorem FastOk.stop (k : FastOk dc a W M N) (h : Inv dc W M last r out s) : Does dc a W M (dec dc.dict W.size last r out) .fast_end_copy s := by
  cases a <;> (ud; refine .jmp ?_; ud; exact .jmp (k.rest h))

theorem FastOk.nofetch (k : FastOk dc a W M N) (hr : r.length ≤ N) (h : Inv dc W M last r out s) (f : Fm W s) (h1 : s.r8 < s.dx)
    (h2 : s.r10 = num' 1 r) (h3 : s.r11 = s.r10 / 4) : Does dc a W M (dec dc.dict W.size last r out) .fast_loop_nofetch s := by
  have h8 := h.r8; have := f.dx
  match r, hr, h, h2, h8 with
  | [], _, _, _, h8 => simp only [List.length_nil] at h8; omega
  | b :: r, hr, h, h2, h8 =>
    simp only [num', Nat.mul_zero, Nat.add_zero] at h2
    simp only [List.length_cons] at hr
    cases a <;>
    each_goal
      ud; xs; xj c
      · exact k.stop (h.same (by same) rfl)
      · xs; have q := k.op (s := { s with r10 := s.r10 % 4, zf := some (decide (s.r10 % 4 = 0)), cf := none, lf := none }) (by omega)
          (h.same (by same) rfl) ⟨f.dx, f.bx⟩ h1 (by om) (by om)
        xj c'
        · exact q.2 (by omega) (by om)
        · exact .jmp (q.1 (by omega))

/-- Ready to copy: `n` bytes from `off` back, both checked, and the next tag is loaded. -/
structure Go (dc : Dct) (W : World) (M : Nat → Byte) (off n : Nat) (r out : Bytes) (s : St) : Prop where
  inv : Inv dc W M off r out s
  f : Fm W s
  r12 : s.r12 = n
  n0 : 0 < n
  nh : n < 33554432
  fits : W.lo + out.length + n ≤ W.hi
  room : s.si + 16 ≤ W.hi
  src : Src dc off n out s.r11 s.si
  r10 : s.r10 = num' 1 r

/-- The next tag, after a copy. -/
theorem copied (k : FastOk dc a W M N) (g : Go dc W M off n r out s) (hr : r.length ≤ N) (e : Same [.ax, .cx, .dx, .bx, .r8, .r9, .r10, .f0, .f1, .f2, .f3] s t)
    (si : t.si = s.si + n) (di : t.di = s.di + n) (r11 : t.r11 = t.r10 / 4) (c : Grown dc.dict W s.m t.m off n out) :
    (t.r8 < t.dx → Does dc a W M (dec dc.dict W.size off r (grow dc.dict off n out)) .fast_loop_nofetch t) ∧
    (t.dx ≤ t.r8 → Does dc a W M (dec dc.dict W.size off r (grow dc.dict off n out)) .fast_end_copy t) := by
  obtain ⟨ax, cx, dx, bx, r8, r9, r10, fr⟩ := e
  dsimp only [St.get] at *
  have := g.inv.si; have := g.fits; have f1 := g.f.dx; have f2 := g.f.bx; have tg := g.r10
  have h := g.inv.copy (t := t) (by omega) c ⟨ax, cx, r8, r9, fr⟩ rfl si di
  exact ⟨fun c => k.nofetch hr h ⟨by omega, by omega⟩ c (by omega) r11, fun _ => k.stop h⟩

theorem after (k : FastOk dc a W M N) (g : Go dc W M off n r out s) (hr : r.length ≤ N) (hb : off ≤ out.length) (e : Same [.ax, .cx, .dx, .bx, .r8, .r9, .r10, .f0, .f1, .f2, .f3] s t)
    (di : t.di = s.di + n) : After dc.kind a W (Post dc.had W M (dec dc.dict W.size off r (grow dc.dict off n out))) s.m s.si off n t := by
  intro u e' si' r11 c
  obtain ⟨ax, cx, dx, bx, r8, r9, r10, fr⟩ := e
  obtain ⟨ax', cx', dx', bx', r8', r9', r10', di', fr'⟩ := e'
  exact copied k g hr ⟨ax'.trans ax, cx'.trans cx, dx'.trans dx, bx'.trans bx, r8'.trans r8, r9'.trans r9, r10'.trans r10, fr.trans fr'⟩ si'
    (di'.trans di) r11 (g.inv.grown hb c)

theorem fast_copy_done_ok (k : FastOk dc a W M N) (g : Go dc W M off n r out s) (hr : r.length ≤ N) (e : Same keepF s t)
    (c : Grown dc.dict W s.m t.m off n out) : Does dc a W M (dec dc.dict W.size off r (grow dc.dict off n out)) .fast_copy_done t := by
  obtain ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r12, fr⟩ := e
  dsimp only [St.get] at *
  have := g.inv.si; have := g.inv.di; have := g.fits; have := k.bufs.hi; have := k.bufs.size; have h12 := g.r12
  have := g.inv.r8; have := g.f.dx; have := k.bufs.shi
  cases a <;>
  each_goal
    ud; xs; xj h
    · exact (copied k g hr (by exact ⟨ax, cx, dx, bx, r8, r9, r10, fr⟩) (by om) (by om) rfl (by exact c)).1 h
    · exact .jmp ((copied k g hr (by exact ⟨ax, cx, dx, bx, r8, r9, r10, fr⟩) (by om) (by om) rfl (by exact c)).2
        (by om))

theorem Go.cp (g : Go dc W M off n r out s) (k : FastOk dc a W M N) (w : Nat) (h : n ≤ w) (h' : s.si + w ≤ W.hi) (h2 : n ≤ 16 ∨ w ≤ off) (h3 : w ≤ 64 ∨ w = n) :
    Cp W s.si s.r11 s.r12 w := by
  rw [g.r12]; exact g.src.cp g.inv k.bufs k.cont g.n0 h h' h2 h3
theorem Go.fin (g : Go dc W M off n r out s) (k : FastOk dc a W M N) (hr : r.length ≤ N) (ho : n ≤ off) (t : St) (e : Same keepF s t) (c : Cpd W s.m t.m s.si s.r11 s.r12) :
    Does dc a W M (dec dc.dict W.size off r (grow dc.dict off n out)) .fast_copy_done t :=
  fast_copy_done_ok k g hr e (g.src.grown g.inv k.cont ho (g.r12 ▸ c))

theorem fast_short (k : FastOk dc a W M N) (g : Go dc W M off n r out s) (hr : r.length ≤ N) (hn : n ≤ 64) (ho : n ≤ off) :
    Does dc a W M (dec dc.dict W.size off r (grow dc.dict off n out)) .fast_copy_short s := by
  have := g.inv.si; have h12 := g.r12; have := g.fits; have := g.n0; have := g.room
  have c16 := g.cp k 16
  have cn := g.cp k s.r12 (by omega) (by omega) (by omega) (by omega)
  have fin := g.fin k hr ho
  cases a <;>
  each_goal
    ud; xs; xj h
    · exact fast_copy_short_memmove_move_8through16 _ (c16 (by omega) (by omega) (by omega) (by omega)) (by om) (by om) fin
    · xs; xj h'
      · exact fast_copy_short_memmove_move_17through32 _ cn (by om) (by om) fin
      · exact .jmp (fast_copy_short_memmove_move_33through64 _ cn (by om) (by om) fin)

end Minlz.Decode
