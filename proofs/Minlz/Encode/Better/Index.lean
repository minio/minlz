import Minlz.Encode.Better.Inv
/-! The better level: the loops that put the positions inside a match into the tables. -/
namespace Minlz.Encode.Better
open Minlz.Asm
set_option maxHeartbeats 8000000
variable {p : Par} {v : V} {a : Arch} {W : World} {src : Bytes} {N0 N1 B d last : Nat}

/-- Behind a copy or a repeat that started at `x`: all up to `cx` is written. -/
structure Behind (v : V) (a : Arch) (W : World) (src : Bytes) (N : Nat) (s : St) (x last : Nat) : Prop where
  reg : Reg v a W src s last
  f2 : s.f2 = s.cx
  dst : Blk W src v.w N s.m s.cx s.ax s.cx last
  le : last ≤ s.cx ∧ x + 4 ≤ s.cx
  ax : s.ax ≤ s.get (lim a) + 6
theorem Behind.go {N x : Nat} {s : St} (I : Behind v a W src N s x last) (k : Next p v a W src N d) (h : d < s.cx) : Runs p v a W src .search_loop s :=
  k s s.cx last ⟨I.reg, I.f2, I.dst, ⟨Nat.le_refl _, I.le.1, by have := I.dst.le; omega⟩, I.ax⟩ h

theorem index1 (E : Env W src v.w (N0 + N1)) (T : Tabs p v N0 N1) (k : Next p v a W src (N0 + N1) d) {x : Nat} (s : St)
    (I : Behind v a W src (N0 + N1) s x last) (hd : d < s.cx) (hf : s.cx < s.get (stop v a)) (si : s.si = W.tlo) (r9 : s.r9 + 2 ≤ s.cx) (bx : 1 ≤ s.bx) :
    Runs p v a W src .repeat_index_loop s := by
  generalize hj : s.r9 = j
  induction j using Nat.strongRecOn generalizing s with
  | _ j ih =>
  have I' := I
  obtain ⟨⟨dx, li, f1, f3, look⟩, f2, H, ⟨l1, l2⟩, ax⟩ := I
  obtain ⟨hN0, hN1, ht⟩ := T
  have := E.big
  facts E, H; have := E.tab
  each <;>
  each_goal
    uc; xs; xj c
    · exact Behind.go (x := x) ⟨⟨by om, by om, by om, by om, look.of (by om)⟩, by om, by exact H, ⟨by om, by om⟩, by om⟩ k (by om)
    xt s.cx
    refine .jmp (ih _ ?_ _ ⟨⟨by om, by om, by om, by om, look.of (by om)⟩, by om, H.up (by om), ⟨by om, by om⟩, by om⟩ (by om) (by om) (by om) (by om) (by om) rfl)
    om

theorem index2 (E : Env W src v.w (N0 + N1)) (T : Tabs p v N0 N1) (k : Next p v a W src (N0 + N1) d) {x : Nat} (s : St)
    (I : Behind v a W src (N0 + N1) s x last) (hd : d < s.cx) (hf : s.cx < s.get (stop v a)) (si : s.si = W.tlo) (r9 : s.r9 + 3 ≤ s.cx) (bx : s.bx ≤ s.r10) :
    Runs p v a W src .index_loop s := by
  generalize hj : s.r9 - s.r10 = j
  induction j using Nat.strongRecOn generalizing s with
  | _ j ih =>
  obtain ⟨⟨dx, li, f1, f3, look⟩, f2, H, ⟨l1, l2⟩, ax⟩ := I
  obtain ⟨hN0, hN1, ht⟩ := T
  have := E.big
  facts E, H; have := E.tab
  each <;>
  each_goal
    uc; xs; xj c
    · exact Behind.go (x := x) ⟨⟨by om, by om, by om, by om, look.of (by om)⟩, by om, by exact H, ⟨by om, by om⟩, by om⟩ k (by om)
    xt s.cx
    refine .jmp (ih _ ?_ _ ⟨⟨by om, by om, by om, by om, look.of (by om)⟩, by om, H.up (by om), ⟨by om, by om⟩, by om⟩ (by om) (by om) (by om) (by om) (by om) rfl)
    om

/-- Right after a copy that started at `bx`. -/
theorem behind (E : Env W src v.w (N0 + N1)) (h64 : Fits v W src) (T : Tabs p v N0 N1) (k : Next p v a W src (N0 + N1) d) (s : St)
    (I : Behind v a W src (N0 + N1) s s.bx last) (hd : d < s.cx) : Runs p v a W src .match_nolit_emitcopy_end s := by
  have T' := T
  obtain ⟨⟨dx, li, f1, f3, look⟩, f2, H, ⟨l1, l2⟩, ax⟩ := I
  obtain ⟨hN0, hN1, ht⟩ := T
  have := E.big
  facts E, H; have := E.tab
  each <;>
  each_goal
    uc; xs; xj c
    · exact remainder E h64 _ ⟨by om, by om, by om, by om, look.of (by om)⟩ rfl (by dsimp only; rw [f2]; exact H) (by om)
    xs; xj c1
    · uc; xt s.cx
      exact .jmp (index2 E T' k (x := s.bx) _ ⟨⟨by om, by om, by om, by om, look.of (by om)⟩, by om, H.up (by om), ⟨by om, by om⟩, by om⟩ (by om) (by om) (by om) (by om) (by om))
    · xs; exact .ret (.inl rfl)
/-- Right after a repeat that started at `bx`. -/
theorem behind_repeat (E : Env W src v.w (N0 + N1)) (h64 : Fits v W src) (T : Tabs p v N0 N1) (k : Next p v a W src (N0 + N1) d) (s : St)
    (R : Reg v a W src s last) (H : Blk W src v.w (N0 + N1) s.m s.cx s.ax s.cx last) (l1 : last ≤ s.cx) (l2 : s.bx + 4 ≤ s.cx) (ax : s.ax ≤ s.get (lim a) + 6)
    (hd : d < s.cx) : Runs p v a W src .repeat_end_emit s := by
  have T' := T
  obtain ⟨dx, li, f1, f3, look⟩ := R
  have := E.big
  facts E, H; have := E.tab
  each <;>
  each_goal
    uc; xs; xj c
    · exact remainder E h64 _ ⟨by om, by om, by om, by om, look.of (by om)⟩ rfl (by exact H) (by om)
    xs
    exact .jmp (index1 E T' k (x := s.bx) _ ⟨⟨by om, by om, by om, by om, look.of (by om)⟩, by om, by exact H, ⟨by om, by om⟩, by om⟩ (by om) (by om) (by om) (by om) (by om))
end Minlz.Encode.Better
