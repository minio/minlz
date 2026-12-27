import Minlz.Encode.BetterBook.Cost
/-! The better level with a phrase book: the entries for the start of a match. -/
namespace Minlz.Encode.BetterBook
open Minlz.Asm
open Better (Fits Looks)
set_option Elab.async false
set_option maxHeartbeats 8000000
variable {p : Par} {v : V} {a : Arch} {W : World} {src : Bytes} {N N0 N1 B d e last o x : Nat} {K : Nat → List Byte} {f : Bool}

/-- Where the number of the entry is when its cost is known: for the first of the two, arm64 has it in the slot already. -/
@[reducible] def no : Arch → R | .amd64 => .si | .arm64 => .bp
@[reducible] def no1 : Arch → R | .amd64 => .si | .arm64 => .g 2
theorem take30 (c : Ctx p v a W src K N0 N1 d f) (s : St) (F : Met v f W src (N0 + N1) B d s e last o) (h : Good src K B d last s.bx (s.get (no a)) s.r12) :
    Runs p v a W src K .dictb5_check_take_30 s := by
  cases v <;> cases a <;> dsimp only [no, St.get] at h <;>
  · uc; xs
    exact .jmp (best c _ (F.to (by same) rfl) (.inr h))
theorem cost28 (c : Ctx p v a W src K N0 N1 d f) (s : St) (F : Met v f W src (N0 + N1) B d s e last o) (h : Good src K B d last s.bx (s.get (no a)) s.r12)
    (P : s.g 3 = 0 ∨ Good src K B d last s.bx (s.g 2) (s.g 3)) : Runs p v a W src K .dictb5_cost_28 s := by
  cases v <;> cases a <;>
  · uc; xs; xj c0
    · exact take30 c _ (F.to (by same) rfl) h
    xs; xj c1
    · exact best c _ (F.to (by same) rfl) P
    · exact .jmp (take30 c _ (F.to (by same) rfl) h)
/-- What the tables had, and for which position. -/
structure Marks (B d last : Nat) (s : St) : Prop where
  g7 : s.g 7 < W64
  g8 : Near B d last (s.g 8)
  g9 : s.g 10 < W32 → s.g 9 < W64
  g10 : Near B d last (s.g 10)
theorem Marks.to {s t : St} (M : Marks B d last s) (h : Same [.g 7, .g 8, .g 9, .g 10] s t) : Marks B d last t := by
  obtain ⟨g7, g8, g9, g10⟩ := M
  simp only [Same, St.get, and_true] at h
  obtain ⟨r1, r2, r3, r4⟩ := h
  exact ⟨by omega, r2 ▸ g8, by rw [r3, r4]; exact g9, r4 ▸ g10⟩

/-- The second entry, which the table for the shorter hash had. -/
theorem short (c : Ctx p v a W src K N0 N1 d f) (s : St) (F : Met v f W src (N0 + N1) B d s e last o) (M : Marks B d last s)
    (P : s.g 3 = 0 ∨ Good src K B d last s.bx (s.g 2) (s.g 3)) : Runs p v a W src K .dict_match_short s := by
  have hk := c.gv.book
  have E := c.E
  have dx := F.hit.reg.dx; have := F.hit.l1; have := E.len; have := E.small; have ⟨_, _, _⟩ := E.top
  have h9 : s.g 10 = s.bx → s.g 9 < W64 := fun h => M.g9 (by omega)
  have hn : s.g 10 = s.bx → Near B d last s.bx := fun h => h ▸ M.g10
  have go : ∀ {Q : Prop} (t : St), (Met v f W src (N0 + N1) B d t e last o → Q) → Met v f W src (N0 + N1) B d t e last o → Q := fun _ g h => g h
  cases v <;> cases a <;> (try dsimp only [Better.V.w, Better.V.back] at *) <;>
  · uc; xs; xj c0
    · exact best c _ (F.to (by same) rfl) P
    replace h9 := h9 c0; replace hn := hn c0
    xs; xj c1
    · exact best c _ (F.to (by same) rfl) P
    xs
    refine .jmp ?_
    refine go _ (fun G => Phrase.call e10 E _ G.hit.dst hk (x := s.bx) (by rn) rfl (by omega) (by rn)
      (fun u hu hm => best c u (G.to (hu.sub (by decide)) hm) ?_) fun u hu hm h => Cost.call e11 u fun w hw hm' hn' => ?_) (F.to (by same) rfl)
    · have b := hu.mem (r := .bx) (by decide); have g2 := hu.mem (r := .g 2) (by decide); have g3 := hu.mem (r := .g 3) (by decide)
      exact P.imp (fun z => g3.trans z) fun z => z.to b g2 g3
    · have b : w.bx = s.bx := (hw.mem (r := .bx) (by decide)).trans (hu.mem (r := .bx) (by decide))
      have g2 : w.g 2 = s.g 2 := (hw.mem (r := .g 2) (by decide)).trans (hu.mem (r := .g 2) (by decide))
      have g3 : w.g 3 = s.g 3 := (hw.mem (r := .g 3) (by decide)).trans (hu.mem (r := .g 3) (by decide))
      exact cost28 c w ((G.to (hu.sub (by decide)) hm).to (hw.sub (by decide)) hm') ⟨h.to b hn' (hw.mem (r := .r12) (by decide)), b ▸ hn⟩
        (P.imp (fun z => g3.trans z) fun z => z.to b g2 g3)
theorem cost21 (c : Ctx p v a W src K N0 N1 d f) (s : St) (F : Met v f W src (N0 + N1) B d s e last o) (M : Marks B d last s)
    (h : Good src K B d last s.bx (s.get (no1 a)) s.r12) : Runs p v a W src K .dictb5_cost_21 s := by
  cases v <;> cases a <;> dsimp only [no1, St.get] at h <;>
  · uc; xs
    exact .jmp (short c _ (F.to (by same) rfl) (M.to (by same)) (.inr h))
/-- The first entry, which the table for the longer hash had: the smallest encoders have this as a part of `match_nolit_end`. -/
def long (p : Par) : V → Arch → List (Ln Lab)
  | .s, a => (code p .s a .match_nolit_end).drop 2
  | v, a => code p v a .match_length_ok
theorem length_ok (c : Ctx p v a W src K N0 N1 d f) (s : St) (F : Met v f W src (N0 + N1) B d s e last o) (M : Marks B d last s) :
    Run (code p v a) W (Out W src K) (long p v a) s := by
  have hk := c.gv.book
  have E := c.E
  have dx := F.hit.reg.dx; have := F.hit.l1; have := E.len; have := E.small; have ⟨_, _, _⟩ := E.top
  have ⟨h7, h8, _, _⟩ := M
  have hn : s.g 8 = s.bx → Near B d last s.bx := fun h => h ▸ h8
  have go : ∀ {Q : Prop} (t : St), (Met v f W src (N0 + N1) B d t e last o → Marks B d last t → Q) → Met v f W src (N0 + N1) B d t e last o → Marks B d last t → Q := fun _ g h => g h
  cases v <;> cases a <;> (try dsimp only [Better.V.w, Better.V.back] at *) <;>
  · uc; xs; xj c0
    · exact short c _ (F.to (by same) rfl) (M.to (by same)) (.inl rfl)
    replace hn := hn c0
    xs; xj c1
    · exact short c _ (F.to (by same) rfl) (M.to (by same)) (.inl rfl)
    xs
    refine .jmp ?_
    refine go _ (fun G M' => Phrase.call e8 E _ G.hit.dst hk (x := s.bx) (by rn) rfl (by omega) (by rn)
      (fun u hu hm => short c u (G.to (hu.sub (by decide)) hm) (M'.to (hu.sub (by decide))) (.inl (hu.mem (r := .g 3) (by decide)))) fun u hu hm h => Cost.call e9 u fun w hw hm' hn' => ?_)
      (F.to (by same) rfl) (M.to (by same))
    have b : w.bx = s.bx := (hw.mem (r := .bx) (by decide)).trans (hu.mem (r := .bx) (by decide))
    exact cost21 c w ((G.to (hu.sub (by decide)) hm).to (hw.sub (by decide)) hm') ((M'.to (hu.sub (by decide))).to (hw.sub (by decide)))
      ⟨h.to b hn' (hw.mem (r := .r12) (by decide)), b ▸ hn⟩
end Minlz.Encode.BetterBook
