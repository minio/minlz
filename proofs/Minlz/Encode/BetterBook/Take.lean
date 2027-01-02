import Minlz.Encode.BetterBook.Index
import Minlz.Encode.MidBook.Take
/-! The better level with a phrase book: what is written for an entry. From here on the block needs the phrase book. -/
namespace Minlz.Encode.BetterBook
open Minlz.Asm
open Better (Fits Looks)
set_option Elab.async false
set_option maxHeartbeats 4000000
variable {p : Par} {v : V} {a : Arch} {W : World} {src : Bytes} {N N0 N1 B d e last : Nat} {K : Nat → List Byte} {f : Bool}

/-- Entry `s.g 2`, of `s.g 3` bytes, is what the source has at `cx`, and behind it the main loop is further than it was. -/
structure Taken (src : Bytes) (K : Nat → List Byte) (B d last : Nat) (s : St) : Prop where
  ent : Ent src K s.cx (s.g 2) (s.g 3)
  B : B ≤ s.cx + s.g 3
  d : d < s.cx + s.g 3
  le : last ≤ s.cx
/-- The operation is written: the main loop goes on behind the entry. -/
theorem entry_done (c : Ctx p v a W src K N0 N1 d f) (s : St) (R : Reg v f W src s last) (H : Blk (W.booked K true) src v.w (N0 + N1) s.m B s.ax (s.cx + s.g 3) last)
    (t : Taken src K B d last s) (bx : s.bx = s.cx) (ax : s.ax ≤ s.f0 + 6) : Runs p v a W src K .dictb5_entry_done_38 s := by
  obtain ⟨dx, li, f1, f3, look, g1⟩ := R
  obtain ⟨h, hB, hd, hl⟩ := t
  have := c.E.small; have := H.le; have := h.six
  cases v <;> cases a <;>
  each_goal
    uc; xs
    exact .jmp (c.after _ ⟨Reg.at ⟨dx, li, f1, f3, look, rfl⟩, by om, Blk.up (B := B) (by exact H) (by om), ⟨by om, by om⟩, by om⟩ (by om))

/-- An entry with nothing before it. -/
theorem entry_op (c : Ctx p v a W src K N0 N1 d f) (s : St) (R : Reg v f W src s last) (H : Blk W src v.w (N0 + N1) s.m B s.ax s.cx last) (t : Taken src K B d last s)
    (bx : s.bx = s.cx) (ax : s.ax ≤ s.f0 + 3) : Runs p v a W src K .dictb5_entry_op_37 s := by
  have ⟨h, hB, hd, hl⟩ := t
  obtain ⟨dx, li, f1, f3, look, g1⟩ := R
  have E := c.E; have h64' := c.h64
  have := E.big; have := h.num; have := h.six; have := h.fit
  facts E, H
  have hb := MidBook.has_book c.hf
  each_v <;>
  each_goal
    uc; xs; xj c0
    · uc; xs
      refine .jmp (entry_done c _ ⟨by om, by om, by om, by om, look.of (by om), g1⟩ ?_ ⟨h, hB, hd, hl⟩ bx (by om))
      refine H.en E (by decide) hb (k := 0) (.inl rfl) h ⟨?_, by same_mem⟩ ?_
      · rw [enB_2 (by omega), List.take_zero, List.append_nil]; dsimp only; refine Has.app ?_ ?_ <;> has
      · rw [enB_2 (by omega)]; simp only [List.length_append, bytesOf_length]
    · xs
      refine .jmp (entry_done c _ ⟨by om, by om, by om, by om, look.of (by om), g1⟩ ?_ ⟨h, hB, hd, hl⟩ bx (by om))
      refine H.en E (by decide) hb (k := 0) (.inl rfl) h ⟨?_, by same_mem⟩ ?_
      · rw [enB_1 (by omega), List.take_zero, List.append_nil]; dsimp only; refine Has.app ?_ ?_ <;> has
      · rw [enB_1 (by omega)]; simp only [List.length_append, bytesOf_length]

/-- An entry behind `si` literals that are written on their own. -/
theorem entry_lits (c : Ctx p v a W src K N0 N1 d f) (s : St) (R : Reg v f W src s last) (f2 : s.f2 = e) (si : e + s.si = s.cx) (H : Blk W src v.w (N0 + N1) s.m B s.ax e last)
    (t : Taken src K B d last s) (bx : s.bx = s.cx) (l1 : s.cx + v.back ≤ src.length) (ax : s.ax + s.si + v.head < s.f0) : Runs p v a W src K .dictb5_entry_unfused_36 s := by
  have ⟨h, hB, hd, hl⟩ := t
  obtain ⟨dx, li, f1, f3, look, g1⟩ := R
  have E := c.E
  have := E.big
  facts E, H
  have h64' := c.h64
  obtain ⟨y, hy⟩ : ∃ y, y = v.pad := ⟨_, rfl⟩
  each_v <;>
  each_goal
    uc; xs; xj c0
    · obtain rfl : e = s.cx := by omega
      exact entry_op c _ ⟨by om, by om, by om, by om, look.of (by om), g1⟩ H ⟨h, hB, hd, hl⟩ bx (by om)
    · xs
      refine .jmp (Lit.call e15 E (by decide) (n := s.si) (D := s.ax) _ y (by subst hy; decide) _ rfl (by exact H) (by rn) (by rn) (by omega) (by head_fits) (by om) (by omega) (by omega)
        fun u hu H' cx' sl => ?_)
      renamed at hu
      dsimp only [St.get, rens] at H' cx'
      have g0 : u.g 0 = s.g 0 := sl 0
      have g1' : u.g 1 = s.g 1 := sl 1
      have g2 : u.g 2 = s.g 2 := sl 2
      have g3 : u.g 3 = s.g 3 := sl 3
      have cx : u.cx = s.cx := by omega
      exact entry_op c u (last := last) (B := B) ⟨by omega, by dsimp only [Better.V.free]; omega, by dsimp only [Better.V.back]; omega, by omega, look.of g0, g1'.trans g1⟩ (by rw [cx, ← si]; exact H') ⟨by rw [cx, g2, g3]; exact h, by omega, by omega, by omega⟩
        (by omega) (by om)

/-- **An entry of the phrase book is taken for the source at `cx`,** with all from `e` on before it as literals. -/
theorem take_ok (c : Ctx p v a W src K N0 N1 d f) (s : St) (R : Reg v f W src s last) (f2 : s.f2 = e) (H : Blk W src v.w (N0 + N1) s.m B s.ax e last) (t : Taken src K B d last s)
    (he : e ≤ s.cx) (l1 : s.cx + v.back ≤ src.length) (ax : s.ax ≤ s.f0 + 6) : Runs p v a W src K .dict_entry s := by
  have ⟨h, hB, hd, hl⟩ := t
  obtain ⟨dx, li, f1, f3, look, g1⟩ := R
  have E := c.E
  have := E.big; have := h.num; have := h.six; have := h.fit
  facts E, H
  have hb := MidBook.has_book c.hf
  have h' : Ent src K (e + (s.cx - e)) (s.g 2) (s.g 3) := by rw [Nat.add_sub_cancel' he]; exact h
  have h64' := c.h64
  each_v <;>
  each_goal
    uc; xs; xj c0
    · uc; xs; xj c1
      · exact entry_lits c _ ⟨by om, by om, by om, by om, look.of (by om), g1⟩ (by om) (by om) H ⟨h, hB, hd, hl⟩ (by om) (by om) (by om)
      xs; xj c2
      · exact entry_lits c _ ⟨by om, by om, by om, by om, look.of (by om), g1⟩ (by om) (by om) H ⟨h, hB, hd, hl⟩ (by om) (by om) (by om)
      xe; xj c3
      · uc; xs; rw [or_num (c := s.cx - e - 1) 14 (by omega) (by omega)]
        refine .jmp (entry_done c _ ⟨by om, by om, by om, by om, look.of (by om), g1⟩ ?_ ⟨h, hB, hd, hl⟩ (by om) (by om))
        rw [show s.cx + s.g 3 = e + (s.cx - e) + s.g 3 by omega]
        refine H.en E (by decide) hb (.inr ⟨by omega, by omega⟩) h' ⟨.app ?_ ?_, by same_mem⟩ ?_
        · rw [enB_4 (by omega) (by omega)]; dsimp only; refine Has.app ?_ ?_ <;> has
        · dsimp only; exact Has.lits (by rw [enB_4 (by omega) (by omega)]; simp only [List.length_append, bytesOf_length] <;> omega) (by omega) (by omega) (by omega)
        · rw [enB_4 (by omega) (by omega)]; simp only [List.length_append, bytesOf_length]; omega
      · xs; rw [or_num (c := s.cx - e - 1) 6 (by omega) (by omega)]
        refine .jmp (entry_done c _ ⟨by om, by om, by om, by om, look.of (by om), g1⟩ ?_ ⟨h, hB, hd, hl⟩ (by om) (by om))
        rw [show s.cx + s.g 3 = e + (s.cx - e) + s.g 3 by omega]
        refine H.en E (by decide) hb (.inr ⟨by omega, by omega⟩) h' ⟨.app ?_ ?_, by same_mem⟩ ?_
        · rw [enB_3 (by omega) (by omega)]; dsimp only; refine Has.app ?_ ?_ <;> has
        · dsimp only; exact Has.lits (by rw [enB_3 (by omega) (by omega)]; simp only [List.length_append, bytesOf_length] <;> omega) (by omega) (by omega) (by omega)
        · rw [enB_3 (by omega) (by omega)]; simp only [List.length_append, bytesOf_length]; omega
    · xs; exact .ret (.inl rfl)
end Minlz.Encode.BetterBook
