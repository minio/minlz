import Minlz.Encode.Better.Index
/-! The better level: what is written for a match. -/
namespace Minlz.Encode.Better
open Minlz.Asm
set_option maxHeartbeats 8000000
variable {p : Par} {v : V} {a : Arch} {W : World} {src : Bytes} {N N0 N1 B d e last : Nat}

/-- `omega`, for a goal that names registers and limits by variant and architecture. The names go first: an `omega` that fails has looked at
every case before, which can take GBs of memory. -/
macro "og" : tactic => `(tactic| ((try dsimp only [V.w, V.top, Fits, V.head, V.back, V.free, V.pad, lim, stop, nxt, St.get]) <;> omega))

/-- What the blocks that write a match share. It starts at `bx`, `o` behind what it repeats, and has `4 + r11` bytes; `cx` is 4 bytes into it.
Its literals, `si` of them, start at `r8`. -/
structure Hit (v : V) (a : Arch) (W : World) (src : Bytes) (N B d : Nat) (s : St) (e last o : Nat) : Prop where
  reg : Reg v a W src s o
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
theorem nolits (E : Env W src v.w (N0 + N1)) (h64 : Fits v W src) (T : Tabs p v N0 N1) (k : Next p v a W src (N0 + N1) d) (s : St) {last o : Nat}
    (F : Hit v a W src (N0 + N1) B d s s.bx last o) (ax : s.ax < s.get (lim a)) : Runs p v a W src .match_emit_nolits s := by
  obtain ⟨⟨dx, li, f1, f3, look⟩, H, hB, hd, hx, he, hl, l1, q, ⟨o0, o1, o2⟩, di⟩ := F
  have := E.big
  facts E, H
  have h64' := h64
  each <;>
  each_goal
    uc; xs
    refine .jmp (Copy.call e6 E (by decide) (e := s.bx) (last := last) (n := s.r11 + 4) (D := s.ax) o _ rfl (by exact H) rfl
      (by exact di) (by omega) (by og) (by og) o0 o1 o2 (by first | exact .inl rfl | exact .inr (by omega)) (q.to rfl rfl (by omega))
      fun u hu H' cx' _ => ?_)
    renamed at hu
    dsimp only [St.get, rens] at H' cx'
    refine behind E h64' T k u (last := o) ⟨⟨by omega, by og, by og, by omega, look.of (by om)⟩, by omega, ?_, by omega, by og⟩ (by omega)
    rw [show u.cx = s.bx + (s.r11 + 4) by omega]
    exact H'.up (by omega)

/-- Literals, and then the copy. -/
theorem lits (E : Env W src v.w (N0 + N1)) (h64 : Fits v W src) (T : Tabs p v N0 N1) (k : Next p v a W src (N0 + N1) d) (s : St) {last o : Nat}
    (F : Hit v a W src (N0 + N1) B d s e last o) (r8 : s.r8 = e) (si : s.si = s.bx - e) (h1 : 1 ≤ s.si) (ax : s.ax + s.si + v.head < s.get (lim a)) :
    Runs p v a W src .match_emit_lits s := by
  obtain ⟨⟨dx, li, f1, f3, look⟩, H, hB, hd, hx, he, hl, l1, q, ho, di⟩ := F
  have := E.big
  facts E, H
  have h64' := h64
  obtain ⟨y, hy⟩ : ∃ y, y = v.pad := ⟨_, rfl⟩
  each <;>
  each_goal
    uc; xs
    refine .jmp (Lit.call e5 E (by decide) (n := s.si) (D := s.ax) _ y (by subst hy; decide) _ rfl (by exact H) (by rn) rfl h1 (by head_fits) (by og) (by omega) (by omega)
      fun u hu H' cx' _ => ?_)
    renamed at hu
    dsimp only [St.get, rens] at H' cx'
    refine nolits E h64' T k u (B := B) (last := last) (o := o) ⟨⟨by omega, by og, by og, by omega, look.of (by om)⟩, ?_, by og, by og, by og, by og, by og, by og,
      q.to (by omega) rfl (by omega), by omega, by omega⟩ (by og)
    rw [show u.bx = e + s.si by omega]; exact H'

set_option hygiene false in
/-- After an operation that took the literals along, in the state `t`. -/
macro "over" t:term : tactic => `(tactic|
  refine behind E h64' T k $t (last := o) ⟨⟨by og, by og, by og, by og, look.of (by om)⟩, by og, ?_, ⟨by og, by og⟩, by og⟩ (by og))
end Minlz.Encode.Better
