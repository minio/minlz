import Minlz.Encode.BetterBook.Take
import Minlz.Encode.BetterBook.Copies
import Minlz.Encode.Keep
/-! The better level with a phrase book: whether a match is copied, or an entry is taken for it. -/
namespace Minlz.Encode.BetterBook
open Minlz.Asm
open Better (Fits Looks)
set_option Elab.async false
set_option maxHeartbeats 8000000
variable {p : Par} {v : V} {a : Arch} {W : World} {src : Bytes} {N N0 N1 B d e last o x : Nat} {K : Nat → List Byte} {f : Bool}

/-- A match whose length and offset are known, with room for its literals. -/
structure Met (v : V) (f : Bool) (W : World) (src : Bytes) (N B d : Nat) (s : St) (e last o : Nat) : Prop where
  hit : Hit v f W src N B d s e last last o
  f2 : s.f2 = e
  ax : s.ax + (s.bx - e) + v.head < s.f0
theorem Met.to {s t : St} (F : Met v f W src N B d s e last o) (h : Same [.ax, .bx, .cx, .dx, .di, .r11, .f0, .f1, .f2, .f3, .g 0, .g 1] s t) (m : t.m = s.m) :
    Met v f W src N B d t e last o := by
  have f3 := F.hit.reg.f3; have f2 := F.f2; have ax := F.ax
  have h' := h
  simp only [Same, St.get, and_true] at h'
  obtain ⟨r1, r2, r3, r4, r5, r6, r7, r8, r9, r10, r11, r12⟩ := h'
  exact ⟨F.hit.to h.sub m (by omega), by omega, by rw [r1, r2, r7]; exact ax⟩

/-- Position `x` is not behind what is known of the block, so that an entry there gets the main loop further. -/
structure Near (B d last x : Nat) : Prop where
  B : B ≤ x + 4
  d : d ≤ x
  last : last ≤ x
/-- Entry `q` of `n` bytes is what the source has at `x`. -/
structure Good (src : Bytes) (K : Nat → List Byte) (B d last x q n : Nat) : Prop where
  ent : Ent src K x q n
  near : Near B d last x
theorem Good.to {q n x' q' n' : Nat} (h : Good src K B d last x q n) (h1 : x' = x) (h2 : q' = q) (h3 : n' = n) : Good src K B d last x' q' n' := by subst h1 h2 h3; exact h
theorem Good.taken {s : St} (h : Good src K B d last s.cx (s.g 2) (s.g 3)) : Taken src K B d last s := by
  have := h.ent.six; have := h.near.B; have := h.near.d; exact ⟨h.ent, by omega, by omega, h.near.last⟩

/-! ### Whether the entry costs less
Only which way the encoder goes depends on these numbers, and both ways are right. -/
/-- The code at `l` is right, wherever it goes for a match for which the entry in the slots would do as well. -/
def Go (p : Par) (v : V) (a : Arch) (W : World) (src : Bytes) (K : Nat → List Byte) (N B d : Nat) (f : Bool) (e last o : Nat) (l : Lab) : Prop :=
  ∀ s : St, Met v f W src N B d s e last o → Good src K B d last s.bx (s.g 2) (s.g 3) → Runs p v a W src K l s
theorem sized (c : Ctx p v a W src K N0 N1 d f) : Go p v a W src K (N0 + N1) B d f e last o .dictb5_copy_sized_32 := by
  intro s F h
  have ⟨⟨⟨dx, li, f1, f3, look, g1⟩, H, _, _, hx, he, hl, l1, _, _, _⟩, f2, ax⟩ := F
  have := h.ent.six; have := h.ent.fit; have := c.E.small; have := c.E.len; have ⟨_, _, _⟩ := c.E.top
  have := c.E.big
  each_v <;>
  each_goal
    uc; xs; xj c0
    · exact copy_ok c _ (F.hit.to (by same) rfl F.hit.reg.f3) f2 ax
    · xs
      exact .jmp (take_ok c _ ⟨dx, li, f1, f3, look, g1⟩ f2 H (Good.taken h) he l1 (by dsimp only; omega))
set_option hygiene false in
/-- The code goes on at `g`, with other numbers. The match is `F` and its entry `h`. -/
macro "on" g:term : tactic => `(tactic| exact $g _ (F.to (by same) rfl) h)
theorem two (g : Go p v a W src K N B d f e last o .dictb5_copy_sized_32) : Go p v a W src K N B d f e last o .dictb5_copy_two_35 := by
  intro s F h
  cases v <;> cases a <;>
  each_goal
    uc; xs; xj c0
    · on g
    · xs; refine .jmp ?_; on g
theorem near (g : Go p v a W src K N B d f e last o .dictb5_copy_sized_32) : Go p v a W src K N B d f e last o .dictb5_copy_near_34 := by
  intro s F h
  have t := two g
  cases v <;> cases a <;>
  each_goal
    uc; xs; xj c0
    · on t
    xs; xj c1
    · on g
    · xs; refine .jmp ?_; on g
theorem size_add (g : Go p v a W src K N B d f e last o .dictb5_copy_sized_32) : Go p v a W src K N B d f e last o .dictb5_copy_size_31_add := by
  intro s F h
  have t := near g
  cases v <;> cases a <;>
  each_goal
    uc; xs; xj c0
    · on t
    xs; xj c1
    · on g
    · xs; refine .jmp ?_; on g
theorem size (g : Go p v a W src K N B d f e last o .dictb5_copy_sized_32) : Go p v a W src K N B d f e last o .dictb5_copy_size_31 := by
  intro s F h
  have t := size_add g
  cases v <;> cases a <;>
  each_goal
    uc; xs; refine .jmp ?_; on t
theorem size_lits (g : Go p v a W src K N B d f e last o .dictb5_copy_sized_32) : Go p v a W src K N B d f e last o .dictb5_copy_lits_33 := by
  intro s F h
  have t := size_add g
  cases v <;> cases a <;>
  each_goal
    uc; xs; xj c0
    · on t
    xs; xj c1
    · on t
    xs; xj c2
    · on t
    xs; xj c3
    · on t
    · xs; refine .jmp ?_; on t
theorem size_copy3 (g : Go p v a W src K N B d f e last o .dictb5_copy_sized_32) : Go p v a W src K N B d f e last o .dictb5_copy_lits_33_copy3 := by
  intro s F h
  have t := size g; have t' := size_lits g
  cases v <;> cases a <;>
  each_goal
    uc; xs; xj c0
    · on t
    · refine .jmp ?_; on t'
/-- The best entry for the start of the match, if there is one: it is taken if the copy saves less. -/
theorem best (c : Ctx p v a W src K N0 N1 d f) (s : St) (F : Met v f W src (N0 + N1) B d s e last o) (h : s.g 3 = 0 ∨ Good src K B d last s.bx (s.g 2) (s.g 3)) :
    Runs p v a W src K .dict_match_best s := by
  have g := sized (B := B) (e := e) (last := last) (o := o) c
  have t := size g; have t1 := size_lits g; have t2 := size_copy3 g
  each_v <;>
  each_goal
    uc; xs; xj c0
    · exact copy_ok c _ (F.hit.to (by same) rfl F.hit.reg.f3) F.f2 F.ax
    replace h := h.resolve_left c0
    xs; xj c1
    · exact copy_ok c _ (F.hit.to (by same) rfl F.hit.reg.f3) F.f2 F.ax
    xs; xj c2
    · on t
    xs; xj c3
    · on t1
    xs; xj c4
    · on t1
    xs; xj c5
    · on t2
    xs; xj c6
    · on g
    xs; xj c7
    · on g
    · xs; refine .jmp ?_; on g
end Minlz.Encode.BetterBook
