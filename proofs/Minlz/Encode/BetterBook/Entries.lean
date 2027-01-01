import Minlz.Encode.BetterBook.Long
/-! The better level with a phrase book: no match and no repeat was found at a position. What the two tables for entries have for it may be entries. -/
namespace Minlz.Encode.BetterBook
open Minlz.Asm
open Better (Fits Looks)
set_option Elab.async false
set_option maxHeartbeats 8000000
variable {p : Par} {v : V} {a : Arch} {W : World} {src : Bytes} {N N0 N1 B d e last : Nat} {K : Nat → List Byte} {f : Bool}

/-- Nothing was found at `cx`, and the search would go on at `f4`. -/
structure Idle (v : V) (f : Bool) (W : World) (src : Bytes) (N B d : Nat) (s : St) (e last : Nat) : Prop where
  reg : Reg v f W src s last
  f2 : s.f2 = e
  dst : Blk W src v.w N s.m B s.ax e last
  B : B ≤ s.cx + 1
  d : d ≤ s.cx
  le : e ≤ s.cx ∧ last ≤ s.cx
  f4 : s.cx + 1 ≤ s.f4 ∧ s.f4 < s.f1
  ax : s.ax ≤ s.f0 + 6
theorem Idle.to {s t : St} (F : Idle v f W src N B d s e last) (h : Same [.ax, .cx, .dx, .f0, .f1, .f2, .f3, .f4, .g 0, .g 1] s t) (m : t.m = s.m) : Idle v f W src N B d t e last := by
  obtain ⟨⟨dx, li, f1, f3, look, g1⟩, f2, H, hB, hd, le, f4, ax⟩ := F
  simp only [Same, St.get, and_true] at h
  obtain ⟨r1, r2, r3, r4, r5, r6, r7, r8, r9, r10⟩ := h
  exact ⟨⟨by omega, by omega, by omega, by omega, look.of r9, by omega⟩, by omega, by rw [m, r1]; exact H, by omega, by omega, by omega, by omega, by omega⟩
theorem Idle.near {s : St} (F : Idle v f W src N B d s e last) : Near B d last s.cx := ⟨by have := F.B; omega, F.d, F.le.2⟩
theorem Idle.l1 {s : St} (F : Idle v f W src N B d s e last) : s.cx + v.back ≤ src.length := by have := F.f4; have := F.reg.f1; omega
theorem none_ok (c : Ctx p v a W src K N0 N1 d f) (s : St) (F : Idle v f W src (N0 + N1) B d s e last) : Runs p v a W src K .dict_search_none s := by
  obtain ⟨⟨dx, li, f1, f3, look, g1⟩, f2, H, hB, hd, le, f4, ax⟩ := F
  have := c.E.small
  cases v <;> cases a <;>
  each_goal
    uc; xs
    exact .jmp (c.own _ _ last ⟨⟨dx, li, f1, f3, look, g1⟩, f2, H.up (by om), ⟨by om, by om, by om⟩, ax⟩ (by om))
/-- The best entry for `cx`, if there is one: it is taken if that saves something. -/
theorem best_ok (c : Ctx p v a W src K N0 N1 d f) (s : St) (F : Idle v f W src (N0 + N1) B d s e last) (h : s.g 3 = 0 ∨ Good src K B d last s.cx (s.g 2) (s.g 3)) :
    Runs p v a W src K .dict_search_best s := by
  cases v <;> cases a <;>
  each_goal
    uc; xs; xj c0
    · exact none_ok c _ (F.to (by same) rfl)
    replace h := h.resolve_left c0
    xs; xj c1
    · exact none_ok c _ (F.to (by same) rfl)
    · have ⟨⟨dx, li, f1, f3, look, g1⟩, f2, H, _, _, le, _, ax⟩ := F
      exact .jmp (take_ok c _ ⟨dx, li, f1, f3, look, g1⟩ f2 H (Good.taken h) le.1 F.l1 ax)
/-- Where the length of the second entry is, and where the table for the shorter hash gave what may be one. -/
@[reducible] def len2 : V → R | .b => .r9 | _ => .di
@[reducible] def shrt : V → R | .b => .r11 | _ => .bx
theorem take15 (c : Ctx p v a W src K N0 N1 d f) (s : St) (F : Idle v f W src (N0 + N1) B d s e last) (h : Good src K B d last s.cx (s.get (no a)) (s.get (len2 v))) :
    Runs p v a W src K .dictb5_check_take_15 s := by
  cases v <;> cases a <;> dsimp only [no, len2, St.get] at h <;>
  each_goal
    uc; xs
    exact .jmp (best_ok c _ (F.to (by same) rfl) (.inr h))
theorem cost13 (c : Ctx p v a W src K N0 N1 d f) (s : St) (F : Idle v f W src (N0 + N1) B d s e last) (h : Good src K B d last s.cx (s.get (no a)) (s.get (len2 v)))
    (P : s.g 3 = 0 ∨ Good src K B d last s.cx (s.g 2) (s.g 3)) : Runs p v a W src K .dictb5_cost_13 s := by
  cases v <;> cases a <;>
  each_goal
    uc; xs; xj c0
    · exact take15 c _ (F.to (by same) rfl) h
    xs; xj c1
    · exact best_ok c _ (F.to (by same) rfl) P
    · exact .jmp (take15 c _ (F.to (by same) rfl) h)
theorem short_ok (c : Ctx p v a W src K N0 N1 d f) (s : St) (F : Idle v f W src (N0 + N1) B d s e last) (hs : s.get (shrt v) < W64)
    (P : s.g 3 = 0 ∨ Good src K B d last s.cx (s.g 2) (s.g 3)) : Runs p v a W src K .dict_search_short s := by
  have hk := c.gv.book
  have E := c.E
  have dx := F.reg.dx; have := F.l1; have := E.len; have := E.small; have ⟨_, _, _⟩ := E.top
  have n := F.near
  have go : ∀ {Q : Prop} (t : St), (Idle v f W src (N0 + N1) B d t e last → Q) → Idle v f W src (N0 + N1) B d t e last → Q := fun _ g h => g h
  cases v <;> cases a <;> (try dsimp only [Better.V.w, Better.V.back, shrt, St.get] at *) <;>
  each_goal
    uc; xs; xj c0
    · exact best_ok c _ (F.to (by same) rfl) P
    xs
    refine .jmp ?_
    refine go _ (fun G => Phrase.call e5 E _ G.dst hk (x := s.cx) (by rn) rfl (by omega) (by rn)
      (fun u hu hm => best_ok c u (G.to hu.sub hm) ?_) fun u hu hm h => Cost.call e6 u fun w hw hm' hn' => ?_) (F.to (by same) rfl)
    · have b := hu.mem (r := .cx) (by decide); have g2 := hu.mem (r := .g 2) (by decide); have g3 := hu.mem (r := .g 3) (by decide)
      exact P.imp (fun z => g3.trans z) fun z => z.to b g2 g3
    · have b : w.cx = s.cx := (hw.mem (r := .cx) (by decide)).trans (hu.mem (r := .cx) (by decide))
      have g2 : w.g 2 = s.g 2 := (hw.mem (r := .g 2) (by decide)).trans (hu.mem (r := .g 2) (by decide))
      have g3 : w.g 3 = s.g 3 := (hw.mem (r := .g 3) (by decide)).trans (hu.mem (r := .g 3) (by decide))
      exact cost13 c w ((G.to hu.sub hm).to hw.sub hm') ⟨h.to b hn' (hw.mem (r := len2 _) (by decide)), b ▸ n⟩
        (P.imp (fun z => g3.trans z) fun z => z.to b g2 g3)
theorem cost6 (c : Ctx p v a W src K N0 N1 d f) (s : St) (F : Idle v f W src (N0 + N1) B d s e last) (hs : s.get (shrt v) < W64)
    (h : Good src K B d last s.cx (s.get (no1 a)) s.r9) : Runs p v a W src K .dictb5_cost_6 s := by
  cases v <;> cases a <;> dsimp only [no1, St.get] at h <;>
  each_goal
    uc; xs
    exact .jmp (short_ok c _ (F.to (by same) rfl) hs (.inr h))
end Minlz.Encode.BetterBook
