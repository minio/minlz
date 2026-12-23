import Minlz.Decode.Step
import Minlz.Decode.Loops
import Minlz.Decode.By64
import Minlz.Decode.Overlap
/-! The copies of the fast loop, from the checks of offset and length to the next tag. -/
namespace Minlz.Decode
open Minlz.Asm
set_option maxHeartbeats 1000000
variable {a : Arch} {W : World} {M : Nat → Byte} {N last off n : Nat} {r out : Bytes} {s t : St}

abbrev _root_.Minlz.Asm.World.size (W : World) : Nat := W.hi - W.lo

theorem Inv.same (h : Inv W M last r out s) (e : Same [.ax, .cx, .si, .di, .r8, .r9] s t) (m : t.m = s.m) : Inv W M last r out t :=
  h.adv 0 last (by omega) e.2.2.2.2.1 (e.2.2.2.2.2.1.trans h.r9) h.last ⟨e.1, e.2.1, e.2.2.1, e.2.2.2.1, trivial⟩ m

theorem cpy_none {size} (h : out.length + n > size ∨ off > out.length) : cpy size n off r out = none := by rw [cpy, ite_eq_left h]
theorem cpy_some {size} (h1 : out.length + n ≤ size) (h2 : off ≤ out.length) :
    cpy size n off r out = dec size off r (Block.copy off n out) := by rw [cpy, ite_eq_right (by omega)]

/-- The fast loop's registers: 20 bytes before the end of `src` and of `dst`. -/
structure Fm (W : World) (s : St) : Prop where
  dx : s.dx + 20 = W.shi
  bx : s.bx + 20 = W.hi

/-- The code does what the spec says from an operation on, if fewer than `N` bytes follow its tag, and from the exact loop. -/
structure FastOk (a : Arch) (W : World) (M : Nat → Byte) (N : Nat) : Prop where
  bufs : Bufs W
  op : ∀ {t : Byte} {r last out s}, r.length < N → Inv W M last (t :: r) out s → Fm W s → s.r8 < s.dx → s.si < s.bx → s.r11 = t.toNat / 4 →
    (t.toNat % 4 = 0 → Does a W M (dec W.size last (t :: r) out) .fast_lits s) ∧
    (t.toNat % 4 ≠ 0 → s.r10 = t.toNat % 4 → Does a W M (dec W.size last (t :: r) out) .fast_copy s)
  rest : ∀ {r last out s}, Inv W M last r out s → Does a W M (dec W.size last r out) .remain_loop s

theorem FastOk.stop (k : FastOk a W M N) (h : Inv W M last r out s) : Does a W M (dec W.size last r out) .fast_end_copy s := by
  cases a <;> (ud; refine .jmp ?_; ud; exact .jmp (k.rest h))

theorem FastOk.nofetch (k : FastOk a W M N) (hr : r.length ≤ N) (h : Inv W M last r out s) (f : Fm W s) (h1 : s.r8 < s.dx)
    (h2 : s.r10 = num' 1 r) (h3 : s.r11 = s.r10 / 4) : Does a W M (dec W.size last r out) .fast_loop_nofetch s := by
  have h8 := h.r8; have := f.dx
  match r, hr, h, h2, h8 with
  | [], _, _, _, h8 => simp only [List.length_nil] at h8; omega
  | b :: r, hr, h, h2, h8 =>
    simp only [num', Nat.mul_zero, Nat.add_zero] at h2
    simp only [List.length_cons] at hr
    cases a <;>
    · ud; xs; xj c
      · exact k.stop (h.same (by same) rfl)
      · xs; have q := k.op (s := { s with r10 := s.r10 % 4, zf := some (decide (s.r10 % 4 = 0)), cf := none, lf := none }) (by omega)
          (h.same (by same) rfl) ⟨f.dx, f.bx⟩ h1 (by om) (by om)
        xj c'
        · exact q.2 (by omega) (by om)
        · exact .jmp (q.1 (by omega))

/-- Ready to copy: `n` bytes from `off` back, both checked, and the next tag is loaded. -/
structure Go (W : World) (M : Nat → Byte) (off n : Nat) (r out : Bytes) (s : St) : Prop where
  inv : Inv W M off r out s
  f : Fm W s
  r12 : s.r12 = n
  n0 : 0 < n
  nh : n < 33554432
  fits : W.lo + out.length + n ≤ W.hi
  room : s.si + 16 ≤ W.hi
  back : off ≤ out.length
  r11 : s.r11 + off = s.si
  r10 : s.r10 = num' 1 r

/-- The next tag, after a copy. -/
theorem copied (k : FastOk a W M N) (g : Go W M off n r out s) (hr : r.length ≤ N) (e : Same [.ax, .cx, .dx, .bx, .r8, .r9, .r10] s t)
    (si : t.si = s.si + n) (di : t.di = s.di + n) (r11 : t.r11 = t.r10 / 4) (c : Mtd W s.m t.m s.si off n) :
    (t.r8 < t.dx → Does a W M (dec W.size off r (Block.copy off n out)) .fast_loop_nofetch t) ∧
    (t.dx ≤ t.r8 → Does a W M (dec W.size off r (Block.copy off n out)) .fast_end_copy t) := by
  obtain ⟨ax, cx, dx, bx, r8, r9, r10, _⟩ := e
  dsimp only [St.get] at *
  have := g.inv.si; have := g.fits; have f1 := g.f.dx; have f2 := g.f.bx; have tg := g.r10
  have h := g.inv.copy (t := t) g.back (by omega) c ⟨ax, cx, r8, r9, trivial⟩ rfl si di
  exact ⟨fun c => k.nofetch hr h ⟨by omega, by omega⟩ c (by omega) r11, fun _ => k.stop h⟩

theorem after (k : FastOk a W M N) (g : Go W M off n r out s) (hr : r.length ≤ N) (e : Same [.ax, .cx, .dx, .bx, .r8, .r9, .r10] s t)
    (di : t.di = s.di + n) : After a W (Post W M (dec W.size off r (Block.copy off n out))) s.m s.si off n t := by
  intro u e' si' r11 c
  obtain ⟨ax, cx, dx, bx, r8, r9, r10, _⟩ := e
  obtain ⟨ax', cx', dx', bx', r8', r9', r10', di', _⟩ := e'
  exact copied k g hr ⟨ax'.trans ax, cx'.trans cx, dx'.trans dx, bx'.trans bx, r8'.trans r8, r9'.trans r9, r10'.trans r10, trivial⟩ si'
    (di'.trans di) r11 c

theorem fast_copy_done_ok (k : FastOk a W M N) (g : Go W M off n r out s) (hr : r.length ≤ N) (e : Same keepF s t)
    (c : Mtd W s.m t.m s.si off n) : Does a W M (dec W.size off r (Block.copy off n out)) .fast_copy_done t := by
  obtain ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r12, _⟩ := e
  dsimp only [St.get] at *
  have := g.inv.si; have := g.inv.di; have := g.fits; have := k.bufs.hi; have := k.bufs.size; have h12 := g.r12
  have := g.inv.r8; have := g.f.dx; have := k.bufs.shi
  cases a <;>
  · ud; xs; xj h
    · exact (copied k g hr (by exact ⟨ax, cx, dx, bx, r8, r9, r10, trivial⟩) (by om) (by om) rfl (by exact c)).1 h
    · exact .jmp ((copied k g hr (by exact ⟨ax, cx, dx, bx, r8, r9, r10, trivial⟩) (by om) (by om) rfl (by exact c)).2
        (by om))

theorem Go.cp (g : Go W M off n r out s) (B : Bufs W) (w : Nat) (h : n ≤ w) (h' : s.si + w ≤ W.hi) (h2 : n ≤ 16 ∨ w ≤ off) :
    Cp W s.si s.r11 s.r12 w := by
  have := g.inv.si; have := g.r11; have := B.hi; have := g.r12; have := g.n0; have := g.back
  exact ⟨by omega, by omega, by omega, by omega, .inl (by omega), by omega, by omega⟩

theorem fast_short (k : FastOk a W M N) (g : Go W M off n r out s) (hr : r.length ≤ N) (hn : n ≤ 64) (ho : n ≤ off) :
    Does a W M (dec W.size off r (Block.copy off n out)) .fast_copy_short s := by
  have := g.inv.si; have := g.r12; have := g.r11; have := g.fits; have := g.n0; have := g.room; have := g.inv.last
  have c16 := g.cp k.bufs 16
  have cn := g.cp k.bufs s.r12 (by omega) (by omega) (by omega)
  have fin : ∀ t, Same keepF s t → Cpd W s.m t.m s.si s.r11 s.r12 → Does a W M (dec W.size off r (Block.copy off n out)) .fast_copy_done t :=
    fun t e c => fast_copy_done_ok k g hr e (Cpd.mtd (by rw [g.r12, show s.r11 = s.si - off by omega] at c; exact c) (by omega) (by omega) ho)
  cases a <;>
  · ud; xs; xj h
    · exact fast_copy_short_memmove_move_8through16 _ (c16 (by omega) (by omega) (by omega)) (by om) (by om) fin
    · xs; xj h'
      · exact fast_copy_short_memmove_move_17through32 _ cn (by om) (by om) fin
      · exact .jmp (fast_copy_short_memmove_move_33through64 _ cn (by om) (by om) fin)

end Minlz.Decode
