import Minlz.Encode.BetterBook.Index
import Minlz.Encode.Keep
/-! The better level with a phrase book: what is written for a match. -/
namespace Minlz.Encode.BetterBook
open Minlz.Asm
open Better (Fits Looks)
set_option Elab.async false
set_option maxHeartbeats 8000000
variable {p : Par} {v : V} {a : Arch} {W : World} {src : Bytes} {N N0 N1 B d e last o : Nat} {K : Nat → List Byte} {f : Bool}

/-- `omega`, for a goal that names limits by variant. The names go first: an `omega` that fails has looked at every case before, which can take GBs of memory. -/
macro "og" : tactic => `(tactic| ((try dsimp only [Better.V.w, Better.V.top, Fits, Better.V.head, Better.V.back, Better.V.free, Better.V.pad, St.get]) <;> first | omega | (simp only [Fin.isValue, Fin.reduceEq, ↓reduceIte] <;> omega)))

/-- What the blocks that write a match share. It starts at `bx`, `o` behind what it repeats, and has `4 + r11` bytes; `cx` is 4 bytes into it.
The last offset is `last'`, and there are still `bx - e` literals to be written. -/
structure Hit (v : V) (f : Bool) (W : World) (src : Bytes) (N B d : Nat) (s : St) (e last last' o : Nat) : Prop where
  reg : Reg v f W src s last'
  dst : Blk W src v.w N s.m B s.ax e last
  tab : B ≤ s.cx + s.r11
  prog : d < s.cx + s.r11
  cx : s.cx = s.bx + 4
  he : e ≤ s.bx
  l : s.cx + s.r11 ≤ src.length
  l1 : s.bx + v.back ≤ src.length
  q : Rpt src s.bx o (4 + s.r11)
  ho : 0 < o ∧ o ≤ s.bx ∧ o < 2162688
  di : s.di = o

/-- The copy, with all before it written. -/
theorem nolits (c : Ctx p v a W src K N0 N1 d f) (s : St) (F : Hit v f W src (N0 + N1) B d s s.bx last o o) (ax : s.ax < s.f0) : Runs p v a W src K .match_emit_nolits s := by
  obtain ⟨⟨dx, li, f1, f3, look, g1⟩, H, hB, hd, hx, he, hl, l1, q, ⟨o0, o1, o2⟩, di⟩ := F
  have E := c.E
  have := E.big
  facts E, H
  have h64' := c.h64
  each_v <;>
  each_goal
    uc; xs
    refine .jmp (Copy.call e14 E (by decide) (e := s.bx) (last := last) (n := s.r11 + 4) (D := s.ax) o _ rfl (by exact H) rfl
      (by exact di) (by omega) (by og) (by og) o0 o1 o2 (by first | exact .inl rfl | exact .inr (by omega)) (q.to rfl rfl (by omega))
      fun u hu H' cx' sl => ?_)
    renamed at hu
    dsimp only [St.get, rens] at H' cx'
    refine c.behind u (last := o) ⟨⟨by omega, by og, by og, by omega, look.of (sl 0), (sl 1).trans g1⟩, by omega, ?_, by omega, by og⟩ (by omega)
    rw [show u.cx = s.bx + (s.r11 + 4) by omega]
    exact H'.up (by omega)

/-- Literals, and then the copy. -/
theorem lits (c : Ctx p v a W src K N0 N1 d f) (s : St) (F : Hit v f W src (N0 + N1) B d s e last o o) (r8 : s.r8 = e) (si : s.si = s.bx - e) (h1 : 1 ≤ s.si)
    (ax : s.ax + s.si + v.head < s.f0) : Runs p v a W src K .match_emit_lits s := by
  obtain ⟨⟨dx, li, f1, f3, look, g1⟩, H, hB, hd, hx, he, hl, l1, q, ho, di⟩ := F
  have E := c.E
  have := E.big
  facts E, H
  have h64' := c.h64
  obtain ⟨y, hy⟩ : ∃ y, y = v.pad := ⟨_, rfl⟩
  each_v <;>
  each_goal
    uc; xs
    refine .jmp (Lit.call e13 E (by decide) (n := s.si) (D := s.ax) _ y (by subst hy; decide) _ rfl (by exact H) (by rn) rfl h1 (by head_fits) (by og) (by omega) (by omega)
      fun u hu H' cx' sl => ?_)
    renamed at hu
    dsimp only [St.get, rens] at H' cx'
    refine nolits c u (B := B) (last := last) (o := o) ⟨⟨by omega, by og, by og, by omega, look.of (sl 0), (sl 1).trans g1⟩, ?_, by og, by og, by og, by og, by og, by og,
      q.to (by omega) rfl (by omega), by omega, by omega⟩ (by og)
    rw [show u.bx = e + s.si by omega]; exact H'

set_option hygiene false in
/-- After an operation that took the literals along, in the state `t`. -/
macro "over" t:term : tactic => `(tactic|
  refine c.behind $t (last := o) ⟨⟨by og, by og, by og, by og, look.of (by om), by om⟩, by og, ?_, ⟨by og, by og⟩, by og⟩ (by og))

theorem Hit.to {s t : St} {last' last'' : Nat} (F : Hit v f W src N B d s e last last' o) (h : Same [.ax, .bx, .cx, .dx, .di, .r11, .f0, .f1, .g 0, .g 1] s t) (m : t.m = s.m)
    (f3 : t.f3 = last'') : Hit v f W src N B d t e last last'' o := by
  obtain ⟨⟨dx, li, f1, _, look, g1⟩, H, hB, hd, hx, he, hl, l1, q, ho, di⟩ := F
  simp only [Same, St.get, and_true] at h
  obtain ⟨r1, r2, r3, r4, r5, r6, r7, r8, r9, r10⟩ := h
  exact ⟨⟨by omega, by omega, by omega, f3, look.of r9, by omega⟩, by rw [m, r1]; exact H, by omega, by omega, by omega, by omega, by omega, by omega, by rw [r2, r6]; exact q, by omega, by omega⟩
end Minlz.Encode.BetterBook
