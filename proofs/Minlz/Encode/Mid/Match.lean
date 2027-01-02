import Minlz.Encode.Mid.Inv
/-! The middle level: what is written for a match. -/
namespace Minlz.Encode.Mid
open Minlz.Asm
set_option maxHeartbeats 2000000
variable {p : Par} {v : V} {a : Arch} {W : World} [NoBook W] {src : Bytes} {N B d e last : Nat}

/-! ### Repeats -/
/-- A repeat from `di` on, for at least the 5 bytes less one to `dx + 5`; the literals before it are written. -/
theorem repeat_ext (E : Env W src v.w N) (k : Next p v a W src N d) (s : St) (R : Reg (cap W src) (Shift W) W src s last)
    (H : Blk W src v.w N s.m B s.cx s.di last) (hB : B ≤ s.dx + 2) (hd : d ≤ s.dx) (hl : last ≤ s.di) (di : s.di ≤ s.dx + 1)
    (h5 : s.dx + 5 ≤ src.length) (q : Rpt src s.di last (s.dx + 5 - s.di)) (cx : s.cx ≤ s.f0 + 4) : Runs p v a W src .repeat_emit_lits_end s := by
  obtain ⟨ax, bx, f0, f1, f3, look⟩ := R
  have hc := cap_add E.big
  have := E.big
  facts E, H
  cases v <;> cases a <;> (try dsimp only [V.w, V.top, Fits] at *) <;>
  each_goal
    uc; xs
    refine .jmp (MatchLen.call e1 E (s.dx + 5) (s.dx + 5 - last) last (src.length - (s.dx + 5)) _ (by exact H) (by rn) (by rn) (by rn) (by omega) (by omega)
      fun u hu hm q' hq _ _ => ?_)
    renamed at hu
    dsimp only [St.get, rens] at q' hq
    have q := q.app (q'.to (by omega) rfl (Nat.le_refl _))
    dsimp only at hm
    rw [← hm] at H
    uc; xs
    refine .jmp (Rep.call e2 E (by decide) (D := u.cx) (n := s.dx + 5 - s.di + u.r11) (e := s.di) (last := last) _ rfl (by (try dsimp only); rw [show u.cx = s.cx by omega]; exact H) (.inl NoBook.bks) (by rn) (by om) (by om) (by om)
      (by om) q fun v hv H' cx' _ => ?_)
    renamed at hv
    dsimp only [St.get, rens] at H' cx'
    uc; xs
    refine .jmp (k.search _ _ last ⟨⟨by om, by om, by om, by om, by om, look.of (by om)⟩, rfl, ?_, ⟨by om, by om, by om⟩, by om⟩ (by om))
    dsimp only
    rw [show s.di + (s.dx + 5 - s.di + u.r11) = v.dx by omega] at H'
    exact H'.up (by omega)

/-! ### Copies -/
/-- The copy, with all before it written: `r11` bytes from `last` back. -/
theorem copy_ok (E : Env W src v.w N) (h64 : Fits v W src) (k : Next p v a W src N d) (s : St) (R : Reg (cap W src) (Shift W) W src s last) (f2 : s.f2 = s.dx)
    (o : s.get (v.off a) = last) {last' : Nat} (H : Blk W src v.w N s.m B s.cx e last') (hB : B ≤ s.dx) (hd : d < s.dx) (n4 : 4 ≤ s.r11) (hn : e + s.r11 = s.dx)
    (hl : s.dx ≤ src.length) (q : Rpt src e last s.r11) (o0 : 0 < last) (o1 : last ≤ e) (o2 : last < 2162688) (cx : s.cx ≤ s.f0 + 1) : Runs p v a W src (c6.to .start) s := by
  obtain ⟨ax, bx, f0, f1, f3, look⟩ := R
  have hc := cap_add E.big
  have := E.big
  facts E, H
  exact k.copy (e6 (p := p)) rfl (by cases v <;> cases a <;> rfl) (fun s u h => by cases v <;> cases a <;> renamed at h <;> simp only [Same, St.get, h, and_self]) (by cases v <;> cases a <;> exact ⟨rfl, rfl⟩) E V.w_pos s ⟨ax, bx, f0, f1, f3, look⟩ f2 H
    (by cases v <;> cases a <;> rfl) (by cases v <;> cases a <;> exact o) (by omega) (by omega) hn hl o0 o1 o2 (by cases v <;> first | exact .inl rfl | (dsimp only [Fits, V.top] at h64; omega)) q hB hd (by omega)

/-- What a block that writes a copy together with its `r8` literals starts from: the literals are in `di`, the match has `r11` bytes. -/
structure Fused (a : Arch) (v : V) (W : World) (src : Bytes) (N B d : Nat) (s : St) (e last last' : Nat) : Prop where
  reg : Reg (cap W src) (Shift W) W src s last
  f2 : s.f2 = s.dx
  dst : Blk W src v.w N s.m B s.cx e last'
  B : B ≤ s.dx
  d : d < s.dx
  n4 : 4 ≤ s.r11
  k1 : 1 ≤ s.r8 ∧ s.r8 ≤ 3
  n : e + s.r8 + s.r11 = s.dx
  l : s.dx ≤ src.length
  q : Rpt src (e + s.r8) last s.r11
  o1 : last ≤ e + s.r8
  o2 : last < 2162688
  o : s.get (v.off a) = last
  lits : s.di = le (at' src) e 4
  l4 : e + 4 ≤ src.length
  cx : s.cx < s.f0

/-- The listing whose blocks for that another one has too: the smallest encoders have them as a part of others. -/
@[reducible] def V.twin : V → V | .b => .b | _ => .l
/-- The same after the operation, for the end of a block of code. -/
theorem Fused.behind {s t : St} {last' : Nat} (E : Env W src v.w N) (F : Fused a v W src N B d s e last last') (k : Next p v a W src N d)
    (r : Same [.ax, .bx, .dx, .f0, .f1, .f2, .f3, .g 0] s t) (cx : t.cx ≤ s.f0 + 9) (H : Blk W src v.w N t.m B t.cx (e + s.r8 + s.r11) last) :
    Runs p v a W src .match_nolit_emitcopy_end t := by
  obtain ⟨⟨ax, bx, f0, f1, f3, look⟩, f2, _, hB, hd, n4, _, hn, hl, q, o1, _, _, _, _, _⟩ := F
  simp only [Same, St.get, and_true] at r
  rw [hn] at H
  refine k.behind _ last ⟨⟨by omega, by omega, by omega, by omega, by omega, look.of (by omega)⟩, by omega, ?_, by omega, by omega⟩ (by omega)
  rw [show t.dx = s.dx by omega]
  exact H.up hB

end Minlz.Encode.Mid
