import Minlz.Encode.MidBook.Take
import Minlz.Encode.Keep
/-! The middle level with a phrase book: a match that was found, and whether an entry costs less than it. -/
namespace Minlz.Encode.MidBook
open Minlz.Asm
open Mid (Fits cap cap_add)
-- Lean's own `omega`, which takes less time for the goals here.
attribute [-tactic] Minlz.Near.omega
set_option Elab.async false
set_option maxHeartbeats 4000000
variable {p : Par} {v : V} {a : Arch} {W : World} {src : Bytes} {N B d e last o x : Nat} {K : Nat → List Byte} {f : Bool} {z : Bool}

/-- A match of `r11` bytes at `r8`, up to `dx`, with the offset `o` in its slot; from `e` on nothing is written. -/
structure Hit (v : V) (f : Bool) (W : World) (src : Bytes) (N B d : Nat) (s : St) (e last o : Nat) : Prop where
  reg : Reg v f W src s last
  f2 : s.f2 = e
  dst : Blk W src v.w N s.m B s.cx e last
  B : B ≤ s.dx
  d : d < s.dx
  n4 : 4 ≤ s.r11
  n : s.r8 + s.r11 = s.dx
  le : e ≤ s.r8
  l : s.dx ≤ src.length
  h17 : s.r8 + 17 ≤ src.length
  q : Rpt src s.r8 o s.r11
  o0 : 0 < o
  o1 : o ≤ s.r8
  o2 : o < 2162688
  g5 : s.g 5 = o
  cx : s.cx < s.f0
@[reducible] def held : List R := [.ax, .bx, .cx, .dx, .r8, .r11, .f0, .f1, .f2, .f3, .g 0, .g 1, .g 5]
theorem Hit.to {s t : St} (F : Hit v f W src N B d s e last o) (h : Same held s t) (m : t.m = s.m) : Hit v f W src N B d t e last o := by
  obtain ⟨⟨ax, bx, f0, f1, f3, look⟩, f2, H, hB, hd, n4, hn, le, hl, h17, q, o0, o1, o2, g5, cx⟩ := F
  simp only [held, Same, St.get, and_true] at h
  obtain ⟨r1, r2, r3, r4, r5, r6, r7, r8, r9, r10, r11, r12, r13⟩ := h
  exact ⟨⟨by omega, by omega, by omega, by omega, by omega, look.of ⟨r11, r12⟩⟩, by omega, by rw [m, r3]; exact H, by omega, by omega, by omega, by omega, by omega, by omega, by omega,
    by rw [r5, r6]; exact q, o0, by omega, o2, by omega, by omega⟩

/-! ### Whether the entry costs less
Only which way the encoder goes depends on these numbers, and both ways are right. The code for this is there twice: for a match found by the search, and for one right behind
a copy, if `z`. -/
@[reducible] def lb (z : Bool) (x y : Lab) : Lab := match z with | false => x | true => y
/-- The code at `l` is right, wherever it goes for a match for which the entry in the slots would do as well. -/
def Go (p : Par) (v : V) (a : Arch) (W : World) (src : Bytes) (K : Nat → List Byte) (N B d : Nat) (f : Bool) (e last o x : Nat) (l : Lab) : Prop :=
  ∀ s : St, Hit v f W src N B d s e last o → Ent src K s.r8 (s.g 2) (s.g 3) → (B ≤ s.r8 + 4 ∧ d ≤ s.r8 ∧ last ≤ s.r8 ∧ s.r8 = x) → Runs p v a W src K l s
abbrev Way (p : Par) (v : V) (a : Arch) (W : World) (src : Bytes) (K : Nat → List Byte) (N B d : Nat) (f : Bool) (e last o x : Nat) (z : Bool) : Prop :=
  ∀ s : St, Hit v f W src N B d s e last o → s.r8 = x → Runs p v a W src K (lb z .dict_match_copy .dict_post_copy) s
theorem sized (E : Env W src v.w N) (h64 : Fits v W src) (hf : W.bks = books K f) (k : ∀ f, Next p v a W src K N d f) (copy : Way p v a W src K N B d f e last o x z) :
    Go p v a W src K N B d f e last o x (lb z .dictb5_copy_sized_16 .dictb5_copy_sized_28) := by
  intro s F h ⟨n1, n2, n3, n4⟩
  have ⟨⟨ax, bx, f0, f1, f3, look, g1⟩, f2, H, _, _, _, _, le, _, h17, _, _, _, _, _, cx⟩ := F
  have := h.six; have := h.fit; have := E.small
  cases z <;> cases v <;> cases a <;>
  each_goal
    uc; xs; xj c
    · exact copy _ (F.to (by same) rfl) n4
    · xs
      exact .jmp (take_ok E h64 hf k _ ⟨ax, bx, f0, f1, f3, look, g1⟩ f2 H h (by om) (by om) le n3 (by om) (by om))
set_option hygiene false in
/-- The code goes on at `g`, with other numbers. The match is `F`, its entry `h`, and what is known of its place `n`. -/
macro "on" g:term : tactic => `(tactic| exact $g _ (F.to (by same) rfl) h n)
theorem two (g : Go p v a W src K N B d f e last o x (lb z .dictb5_copy_sized_16 .dictb5_copy_sized_28)) : Go p v a W src K N B d f e last o x (lb z .dictb5_copy_two_19 .dictb5_copy_two_31) := by
  intro s F h n
  cases z <;> cases v <;> cases a <;>
  each_goal
    uc; xs; xj c
    · on g
    · xs; refine .jmp ?_; on g
theorem near (g : Go p v a W src K N B d f e last o x (lb z .dictb5_copy_sized_16 .dictb5_copy_sized_28)) : Go p v a W src K N B d f e last o x (lb z .dictb5_copy_near_18 .dictb5_copy_near_30) := by
  intro s F h n
  have t := two g
  cases z <;> cases v <;> cases a <;>
  each_goal
    uc; xs; xj c
    · on t
    xs; xj c
    · on g
    · xs; refine .jmp ?_; on g
theorem size_add (g : Go p v a W src K N B d f e last o x (lb z .dictb5_copy_sized_16 .dictb5_copy_sized_28)) : Go p v a W src K N B d f e last o x (lb z .dictb5_copy_size_15_add .dictb5_copy_size_27_add) := by
  intro s F h n
  have t := near g
  cases z <;> cases v <;> cases a <;>
  each_goal
    uc; xs; xj c
    · on t
    xs; xj c
    · on g
    · xs; refine .jmp ?_; on g
theorem size (g : Go p v a W src K N B d f e last o x (lb z .dictb5_copy_sized_16 .dictb5_copy_sized_28)) : Go p v a W src K N B d f e last o x (lb z .dictb5_copy_size_15 .dictb5_copy_size_27) := by
  intro s F h n
  have t := size_add g
  cases z <;> cases v <;> cases a <;>
  each_goal
    uc; xs; refine .jmp ?_; on t
theorem size_lits (g : Go p v a W src K N B d f e last o x (lb z .dictb5_copy_sized_16 .dictb5_copy_sized_28)) : Go p v a W src K N B d f e last o x (lb z .dictb5_copy_lits_17 .dictb5_copy_lits_29) := by
  intro s F h n
  have t := size_add g
  cases z <;> cases v <;> cases a <;>
  each_goal
    uc; xs; xj c
    · on t
    xs; xj c
    · on t
    xs; xj c
    · on t
    xs; xj c
    · on t
    · xs; refine .jmp ?_; on t
theorem size_copy3 (g : Go p v a W src K N B d f e last o x (lb z .dictb5_copy_sized_16 .dictb5_copy_sized_28)) :
    Go p v a W src K N B d f e last o x (lb z .dictb5_copy_lits_17_copy3 .dictb5_copy_lits_29_copy3) := by
  intro s F h n
  have t := size g; have t' := size_lits g
  cases z <;> cases v <;> cases a <;>
  each_goal
    uc; xs; xj c
    · on t
    · refine .jmp ?_; on t'
/-- Where the number of the entry is when its cost is known. -/
@[reducible] def no : Arch → R | .amd64 => .si | .arm64 => .bp
theorem cost_ok (E : Env W src v.w N) (h64 : Fits v W src) (hf : W.bks = books K f) (k : ∀ f, Next p v a W src K N d f) (copy : Way p v a W src K N B d f e last o x z) (s : St)
    (F : Hit v f W src N B d s e last o) (h : Ent src K s.r8 (s.get (no a)) s.r12) (n : B ≤ s.r8 + 4 ∧ d ≤ s.r8 ∧ last ≤ s.r8 ∧ s.r8 = x) :
    Runs p v a W src K (lb z .dictb5_cost_13 .dictb5_cost_25) s := by
  have g := sized E h64 hf k copy
  have t := size g; have t1 := size_lits g; have t2 := size_copy3 g
  cases z <;> cases v <;> cases a <;>
  each_goal
    uc; xs; xj c
    · exact copy _ (F.to (by same) rfl) n.2.2.2
    xs; xj c
    · on t
    xs; xj c
    · on t1
    xs; xj c
    · on t1
    xs; xj c
    · on t2
    xs; xj c
    · on g
    xs; xj c
    · on g
    · xs; refine .jmp ?_; on g

/-! ### For the search -/
/-- What the arguments with the phrase book give. -/
structure Given (v : V) (W : World) (K : Nat → List Byte) (N : Nat) : Prop where
  book : ∀ m, W.given m → Book W m K (W.args (c3.d v)) (W.args (c3.k v))
  pt : Pt W (match v with | .b => 10 | _ => 7) N

set_option hygiene false in
/-- One instruction of a search, with the loads from the table for entries. -/
macro "xw1" : tactic => `(tactic| first
  | (refine Run.pld gv.pt ?_ ?_ ?_; sd; od; intro v hv; ds)
  | (refine Run.clamp 2162685 s.dx (by decide) ?_ ?_ ?_ ?_; od; od; (dsimp only [St.get]; assumption); intro v z c l hv; ds; (try dsimp only [St.get] at hv); clamped s.dx)
  | xb1)
macro "xw" : tactic => `(tactic| repeat xw1)
end Minlz.Encode.MidBook
