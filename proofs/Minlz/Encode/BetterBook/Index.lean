import Minlz.Encode.BetterBook.Inv
/-! The better level with a phrase book: the loops that put the positions inside a match into the tables. -/
namespace Minlz.Encode.BetterBook
open Minlz.Asm
open Better (Fits Looks)
set_option Elab.async false
set_option maxHeartbeats 8000000
variable {p : Par} {v : V} {a : Arch} {W : World} {src : Bytes} {N N0 N1 B d last : Nat} {K : Nat → List Byte} {f : Bool}

/-- Behind a copy, a repeat or an entry that started at `x`: all up to `cx` is written. -/
structure Behind (v : V) (f : Bool) (W : World) (src : Bytes) (N : Nat) (s : St) (x last : Nat) : Prop where
  reg : Reg v f W src s last
  f2 : s.f2 = s.cx
  dst : Blk W src v.w N s.m s.cx s.ax s.cx last
  le : last ≤ s.cx ∧ x + 4 ≤ s.cx
  ax : s.ax ≤ s.f0 + 6
theorem Behind.go {x : Nat} {s : St} (I : Behind v f W src N s x last) (k : Own p v a W src K N d f) (h : d < s.cx) : Runs p v a W src K .search_loop s :=
  k s s.cx last ⟨I.reg, I.f2, I.dst, ⟨Nat.le_refl _, I.le.1, by have := I.dst.le; omega⟩, I.ax⟩ h

/-- Where the first loop has the table, and its last position; and where the second loop has its last position and the one in the middle. -/
@[reducible] def tab : V → R | .b => .si | _ => .bx
@[reducible] def fin : V → R | .b => .r9 | _ => .di
@[reducible] def half : V → R | .b => .r10 | _ => .r9

theorem index1 (E : Env W src v.w (N0 + N1)) (T : Tabs p v N0 N1) (k : Own p v a W src K (N0 + N1) d f) {x : Nat} (s : St)
    (I : Behind v f W src (N0 + N1) s x last) (hd : d < s.cx) (hf : s.cx < s.f1) (si : s.get (tab v) = W.tlo) {j : Nat} (hj : s.get (fin v) = j) (r9 : j + 2 ≤ s.cx)
    (bx : 1 ≤ s.get (rs v)) : Runs p v a W src K .repeat_index_loop s := by
  induction j using Nat.strongRecOn generalizing s with
  | _ j ih =>
  obtain ⟨⟨dx, li, f1, f3, look, g1⟩, f2, H, ⟨l1, l2⟩, ax⟩ := I
  obtain ⟨hN0, hN1, ht⟩ := T
  have := E.big
  facts E, H; have := E.tab
  cases v <;> cases a <;> (try dsimp only [Better.V.w, Better.V.top, Better.V.back, Better.V.free, tab, fin, rs, St.get] at *) <;>
  each_goal
    uc; xs; xj c
    · exact Behind.go (x := x) ⟨⟨by om, by om, by om, by om, look.of (by om), by om⟩, by om, by exact H, ⟨by om, by om⟩, by om⟩ k (by om)
    xt s.cx
    refine .jmp (ih (j - 2) (by om) _ ⟨⟨by om, by om, by om, by om, look.of (by om), by om⟩, by om, H.up (by om), ⟨by om, by om⟩, by om⟩ (by om) (by om) (by om) (by om) (by om) (by om))

theorem index2 (E : Env W src v.w (N0 + N1)) (T : Tabs p v N0 N1) (k : Own p v a W src K (N0 + N1) d f) {x : Nat} (s : St)
    (I : Behind v f W src (N0 + N1) s x last) (hd : d < s.cx) (hf : s.cx < s.f1) (si : s.si = W.tlo) {i j : Nat} (hi : s.get (fin v) = i) (r9 : i + 3 ≤ s.cx)
    (hm : i ≤ s.get (half v) + j) (bx : s.bx ≤ s.get (half v)) : Runs p v a W src K .index_loop s := by
  induction j using Nat.strongRecOn generalizing s with
  | _ j ih =>
  obtain ⟨⟨dx, li, f1, f3, look, g1⟩, f2, H, ⟨l1, l2⟩, ax⟩ := I
  obtain ⟨hN0, hN1, ht⟩ := T
  have := E.big
  facts E, H; have := E.tab
  cases v <;> cases a <;> (try dsimp only [Better.V.w, Better.V.top, Better.V.back, Better.V.free, fin, half, St.get] at *) <;>
  each_goal
    uc; xs; xj c
    · exact Behind.go (x := x) ⟨⟨by om, by om, by om, by om, look.of (by om), by om⟩, by om, by exact H, ⟨by om, by om⟩, by om⟩ k (by om)
    xt s.cx
    refine .jmp (ih (j - 1) (by om) _ ⟨⟨by om, by om, by om, by om, look.of (by om), by om⟩, by om, H.up (by om), ⟨by om, by om⟩, by om⟩ (by om) (by om) (by om) (by om) (by om) (by om) (by om))

/-- Right after a copy or an entry that started at `bx`. -/
theorem behind (E : Env W src v.w (N0 + N1)) (h64 : Fits v W src) (hp : p.Flag) (hf : W.bks = books K f) (T : Tabs p v N0 N1) (k : Own p v a W src K (N0 + N1) d f) (s : St)
    (I : Behind v f W src (N0 + N1) s s.bx last) (hd : d < s.cx) : Runs p v a W src K .match_nolit_emitcopy_end s := by
  have T' := T
  obtain ⟨⟨dx, li, f1, f3, look, g1⟩, f2, H, ⟨l1, l2⟩, ax⟩ := I
  obtain ⟨hN0, hN1, ht⟩ := T
  have := E.big
  facts E, H; have := E.tab
  each_v <;>
  each_goal
    uc; xs; xj c
    · exact remainder E h64 hp hf _ ⟨by om, by om, by om, by om, look.of (by om), by om⟩ rfl (by dsimp only; rw [f2]; exact H) (by om)
    xs; xj c1
    · uc; xt s.cx
      exact .jmp (index2 E T' k (x := s.bx) (i := s.cx - 3) (j := s.cx) _ ⟨⟨by om, by om, by om, by om, look.of (by om), by om⟩, by om, H.up (by om), ⟨by om, by om⟩, by om⟩ (by om) (by om) (by om)
        (by dsimp only [fin, St.get] <;> om) (by om) (by dsimp only [half, St.get]; omega) (by dsimp only [half, St.get]; omega))
    · xs; exact .ret (.inl rfl)
/-- Right after a repeat that started at `bx` or `si`. -/
theorem behind_repeat (E : Env W src v.w (N0 + N1)) (h64 : Fits v W src) (hp : p.Flag) (hf : W.bks = books K f) (T : Tabs p v N0 N1) (k : Own p v a W src K (N0 + N1) d f) (s : St)
    (R : Reg v f W src s last) (H : Blk W src v.w (N0 + N1) s.m s.cx s.ax s.cx last) (l1 : last ≤ s.cx) (l2 : s.get (rs v) + 4 ≤ s.cx) (ax : s.ax ≤ s.f0 + 6)
    (hd : d < s.cx) : Runs p v a W src K .repeat_end_emit s := by
  have T' := T
  obtain ⟨dx, li, f1, f3, look, g1⟩ := R
  have := E.big
  facts E, H; have := E.tab
  cases v <;> cases a <;> (try dsimp only [Better.V.w, Better.V.top, Better.V.back, Better.V.free, rs, St.get] at *) <;>
  each_goal
    uc; xs; xj c
    · exact remainder E h64 hp hf _ ⟨by om, by om, by om, by om, look.of (by om), by om⟩ rfl (by exact H) (by om)
    xs
    exact .jmp (index1 E T' k (x := s.cx - 4) (j := s.cx - 2) _ ⟨⟨by om, by om, by om, by om, look.of (by om), by om⟩, by om, by exact H, ⟨by om, by om⟩, by om⟩ (by om) (by om)
      (by dsimp only [tab, St.get]) (by dsimp only [fin, St.get] <;> om) (by om) (by dsimp only [rs, St.get]; om))

/-- What all blocks of the main loop start from. -/
structure Ctx (p : Par) (v : V) (a : Arch) (W : World) (src : Bytes) (K : Nat → List Byte) (N0 N1 d : Nat) (f : Bool) : Prop where
  E : Env W src v.w (N0 + N1)
  h64 : Fits v W src
  hp : p.Flag
  hf : W.bks = books K f
  T : Tabs p v N0 N1
  gv : Given v W K N0 N1
  k : Next p v a W src K (N0 + N1) d
theorem Ctx.own (c : Ctx p v a W src K N0 N1 d f) : Own p v a W src K (N0 + N1) d f := c.k.own c.hf
theorem Ctx.behind (c : Ctx p v a W src K N0 N1 d f) (s : St) (I : Behind v f W src (N0 + N1) s s.bx last) (hd : d < s.cx) :
    Runs p v a W src K .match_nolit_emitcopy_end s :=
  BetterBook.behind c.E c.h64 c.hp c.hf c.T c.own s I hd
/-- The same once an entry was written, from where on the block needs the phrase book. -/
theorem Ctx.after (c : Ctx p v a W src K N0 N1 d f) (s : St) (I : Behind v true (W.booked K true) src (N0 + N1) s s.bx last) (hd : d < s.cx) :
    Runs p v a W src K .match_nolit_emitcopy_end s :=
  Run.ghost (x := books K true) (BetterBook.behind (W := W.booked K true) (c.E.bks _) c.h64 c.hp rfl c.T (c.k true) s I hd)
theorem Ctx.back (c : Ctx p v a W src K N0 N1 d f) (s : St) (R : Reg v f W src s last) (H : Blk W src v.w (N0 + N1) s.m s.cx s.ax s.cx last) (l1 : last ≤ s.cx)
    (l2 : s.get (rs v) + 4 ≤ s.cx) (ax : s.ax ≤ s.f0 + 6) (hd : d < s.cx) : Runs p v a W src K .repeat_end_emit s :=
  behind_repeat c.E c.h64 c.hp c.hf c.T c.own s R H l1 l2 ax hd
end Minlz.Encode.BetterBook
