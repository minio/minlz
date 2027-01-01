import Minlz.Simd.Encode.Sites
/-! What holds where an encoder is between two operations. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Match)
set_option maxHeartbeats 2000000
variable {l : L} {v : V} {a : Arch} {c : C} {W : World} {Q : St → Prop} {src : Bytes} {H : Nat → Byte} {w N B : Nat} {z z0 : Streams}

/-- What the registers have wherever an encoder is between two operations. -/
structure Core (W : World) (src : Bytes) (H : Nat → Byte) (w N B : Nat) (z : Streams) (s : St) : Prop where
  mm : Mm W src H w N s.m B z
  G : Regs W z s
  room : Room W src z
  acc : z.nacc < 32 ∧ z.acc < 2 ^ z.nacc
  ov : s.g 4 = Mtch.bit z.overlap
  ax : s.ax = W.slo
  dx : s.dx = src.length - 8
  f0 : s.f0 + 32 = src.length ∨ (src.length < 32 ∧ s.f0 + 32 = src.length + W64)
  f1 : s.f1 = z.pos
  /-- `src + 1 - rep`, which is below 0 if the source is at a very low address. -/
  f2 : (s.f2 + z.rep) % W64 = W.slo + 1 ∧ s.f2 < W64
  rep : 0 < z.rep ∧ z.rep ≤ max z.pos 1
/-- `s` with more operations, up to where `bx` was. -/
structure Next (W : World) (src : Bytes) (H : Nat → Byte) (w N B : Nat) (z : Streams) (s u : St) (z' : Streams) : Prop where
  core : Core W src H w N B z' u
  keep : Keeps src z z'
  pos : z'.pos = s.bx
  bx : u.bx = s.bx
  si : u.si = s.si
  di : u.di = s.di
  g6 : u.g 6 = s.g 6
  g19 : u.g 19 = s.g 19
/-- Nothing has changed, and the offset is where it was. -/
structure Slow (l : L) (c : C) (s u : St) : Prop where
  same : Same (.ax :: .bx :: .cx :: .dx :: .f1 :: slots) s u
  m : u.m = s.m
  r8 : clob l c = true ∨ u.get (off l c) = s.get (off l c)
/-- The slot for the shift of a dictionary's tables may change. -/
theorem Core.free {s u : St} (C : Core W src H w N B z s) (h : Same [.ax, .dx, .f1, .f0, .f2, .f3, .f4, .g 0, .g 1, .g 2, .g 3, .g 4, .g 5] s u) (m : u.m = s.m) : Core W src H w N B z u := by
  obtain ⟨mm, ⟨g1, g2, g3, g4, g5, g6, g7⟩, room, acc, ov, ax, dx, f0, f1, f2, rep⟩ := C
  simp only [Same, St.get, and_true] at h
  obtain ⟨h1, h2, h3, h4, h5, h6, h7, h8, h9, h10, h11, h12, h13⟩ := h
  exact ⟨by rw [m]; exact mm, ⟨h6.trans g1, h7.trans g2, h8.trans g3, h9.trans g4, h10.trans g5, h11.trans g6, h13.trans g7⟩, room, acc, h12.trans ov, h1.trans ax, h2.trans dx, (by rw [h4]; exact f0),
    h3.trans f1, by rw [h5]; exact f2, rep⟩
theorem Core.of {s u : St} (C : Core W src H w N B z s) (h : Same (.ax :: .dx :: .f1 :: slots) s u) (m : u.m = s.m) : Core W src H w N B z u :=
  C.free h.sub m
set_option hygiene false in
/-- The facts that omega needs of what holds before an operation. -/
macro "core" E:term "," C:term : tactic => `(tactic|
  (have e1 := Env.small $E; have e4 := Env.big $E; have e5 := Env.lits $E; have e6 := Env.len $E; have ⟨_, _, _, _⟩ := Env.top $E
   have ⟨r1, r2, r3, r4, r5, r6, r7⟩ := Core.room $C; have acc := Core.acc $C
   have f1 := Core.f1 $C; have f0 := Core.f0 $C; have f2 := Core.f2 $C; have f3 := Regs.tok (Core.G $C); have ax := Core.ax $C; have rp := Core.rep $C))
end Minlz.SimdEnc
