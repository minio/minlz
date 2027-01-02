import Minlz.Embed
import Minlz.Encode.Entry
import Minlz.Encode.Mid.Inv
import Minlz.Encode.MidBook.Code
/-! The middle level with a phrase book. Its registers have the roles that they have in the middle level without one: here are the end of the block, and the loops that extend a
match backwards. -/
namespace Minlz.Encode.MidBook
open Minlz.Asm
open Mid (Fits cap cap_add)
set_option maxHeartbeats 2000000
variable {p : Par} {v : V} {a : Arch} {W : World} {src : Bytes} {N B d e last : Nat} {K : Nat → List Byte} {f : Bool}

/-- How far up the flag goes in the result. -/
def Par.Flag (p : Par) : V → Prop | .b => p.l2 = 32 | _ => p.l1 = 32
abbrev Runs (p : Par) (v : V) (a : Arch) (W : World) (src : Bytes) (K : Nat → List Byte) (l : Lab) (s : St) : Prop := Run (code p v a) W (Out W src K) (code p v a l) s
abbrev Reg (v : V) (f : Bool) (W : World) (src : Bytes) (s : St) (last : Nat) : Prop := Encode.Reg (cap W src) (Slot W (v = .b) f) W src s last
/-- The main loop, for a block that needs the phrase book if `f`. -/
abbrev Next (p : Par) (v : V) (a : Arch) (W : World) (src : Bytes) (K : Nat → List Byte) (N d : Nat) (f : Bool) : Prop :=
  Encode.Next (code p v a) .search_loop .match_nolit_emitcopy_end (cap W src) 9 v.w (Slot W (v = .b) f) (Out W src K) (W.booked K f) src N d
/-- The main loop, for a block in the state that it is in. -/
abbrev Own (p : Par) (v : V) (a : Arch) (W : World) (src : Bytes) (K : Nat → List Byte) (N d : Nat) (f : Bool) : Prop :=
  Encode.Next (code p v a) .search_loop .match_nolit_emitcopy_end (cap W src) 9 v.w (Slot W (v = .b) f) (Out W src K) W src N d
theorem Next.own (k : ∀ f, Next p v a W src K N d f) (h : W.bks = books K f) :
    Encode.Next (code p v a) .search_loop .match_nolit_emitcopy_end (cap W src) 9 v.w (Slot W (v = .b) f) (Out W src K) W src N d := by
  have := k f; unfold Next at this; rwa [World.booked_eq h] at this

theorem remainder (E : Env W src v.w N) (h64 : Fits v W src) (hp : p.Flag v) (hf : W.bks = books K f) (s : St) (R : Reg v f W src s last) (f2 : s.f2 = e)
    (H : Blk W src v.w N s.m B s.cx e last) (cx : s.cx ≤ s.f0 + 9) : Runs p v a W src K .emit_remainder s := by
  obtain ⟨ax, bx, f0, f1, f3, look, g1⟩ := R
  have hc := cap_add E.big
  have := E.big
  facts E, H
  have fin : ∀ t : St, t.g 1 = f.toNat → Blk W src v.w N t.m B t.cx src.length last → t.cx ≤ W.lo + blen W src → t.cx ≤ W.hi → Runs p v a W src K .emit_remainder_end t := by
    intro t g H h1 h2
    have := H.lo
    cases v <;> dsimp only [Par.Flag] at hp <;> cases a <;>
    each_goal
      uc; xs
      refine .ret (Blk.out E hf H h1 h2 ?_)
      simp only [hp, g, show (2 : Nat) ^ 32 = 4294967296 from rfl]
      exact or_flag (by omega)
  have h64' := h64; cases v <;> cases a <;> (try dsimp only [Mid.V.w, Mid.V.top, Fits] at *) <;>
  each_goal
    uc; xs; xj c
    · obtain rfl : e = src.length := by omega
      exact fin _ (by exact g1) (by exact H) (by om) (by om)
    xs; xj c1
    · refine LitEnd.at e17 rfl E (by decide) (src.length - e) _ _ (by exact H) (by rn) (by rn) (by omega) (by head_fits) (by om) (by om) fun u _ H' hu sl => ?_
      dsimp only at H' hu
      rw [show e + (src.length - e) = src.length by omega] at H'
      have := H'.lo
      exact fin u ((sl 1).trans g1) H' (by omega) (by omega)
    · xs; exact .ret (.inl rfl)

/-! ### Backwards -/
/-- Where the position is, and up to where it can go, in the loop that extends a repeat. -/
@[reducible] def pos : V → R | .b => .di | _ => .si
@[reducible] def low : V → Arch → R | _, .arm64 => .f2 | .b, _ => .si | _, _ => .di
/-- Where the candidate of a match is. -/
@[reducible] def cand : V → R | .b => .si | _ => .di
@[reducible] def low2 : V → Arch → R | _, .arm64 => .f2 | .b, _ => .di | _, _ => .si
abbrev kept : List R := [.ax, .bx, .cx, .dx, .f0, .f1, .f2, .f3, .f4, .g 0, .g 1, .g 7]
/-- A repeat is extended backwards, up to the first byte not yet written. -/
theorem back1 (E : Env W src v.w N) (s : St) (H : Blk W src v.w N s.m B D e last) (bx : s.bx = W.slo) {j : Nat} (hj : s.get (pos v) = j) (lo : s.get (low v a) = e)
    (r8 : s.r8 + last = j) (r0 : 0 < s.r8) (le : e ≤ j) {X : Nat} (hX : j ≤ X ∧ X ≤ src.length) (q : Rpt src j last (X - j))
    (k : ∀ t, Same kept s t → t.m = s.m → e ≤ t.get (pos v) → t.get (pos v) ≤ j → last ≤ t.get (pos v) → Rpt src (t.get (pos v)) last (X - t.get (pos v)) →
      Runs p v a W src K .repeat_extend_back_end t) : Runs p v a W src K .repeat_extend_back_loop s := by
  facts E, H
  induction j using Nat.strongRecOn generalizing s with
  | _ j ih =>
  cases v <;> cases a <;> (try dsimp only [Mid.V.w, Mid.V.top, Fits, pos, low, St.get] at *) <;>
  each_goal
    uc; xe; xj c
    · exact k _ (by same) rfl (by om) (by om) (by om) (q.to (by om) rfl (by om))
    xe; xj c1
    · exact k _ (by same) rfl (by om) (by om) (by om) (q.to (by om) rfl (by om))
    have q' := q.back (x' := j - 1) (by omega) ((byte_eq' c1 (by omega) (by omega)).symm) (by omega)
    xe; xj c2 <;>
    first
    | refine .jmp (k _ (by same) rfl (by om) (by om) (by om) (q'.to (by om) rfl (by om)))
    | exact k _ (by same) rfl (by om) (by om) (by om) (q'.to (by om) rfl (by om))
    | exact ih (j - 1) (by omega) _ (by exact H) (by om) (by om) (by om) (by om) (by om) (by omega) (by omega) (q'.to rfl rfl (by omega))
        fun t h1 h2 h3 h4 h5 h6 => k t (Same.trans (by same) h1) h2 h3 (by omega) h5 h6
/-- The same for a match at `dx`, which is `o` behind its candidate. -/
theorem back2 (E : Env W src v.w N) (s : St) (H : Blk W src v.w N s.m B D e last) (bx : s.bx = W.slo) {j : Nat} (hj : s.dx = j) (lo : s.get (low2 v a) = e) {o : Nat}
    (si : s.get (cand v) + o = j) (r0 : 0 < s.get (cand v)) (o0 : 0 < o) (le : e ≤ j) {X : Nat} (hX : j ≤ X ∧ X ≤ src.length) (q : Rpt src j o (X - j))
    (k : ∀ t, Same [.ax, .bx, .cx, .f0, .f1, .f2, .f3, .f4, .g 0, .g 1, .g 7, .g 8] s t → t.m = s.m → e ≤ t.dx → t.dx ≤ j → t.get (cand v) + o = t.dx → Rpt src t.dx o (X - t.dx) →
      Runs p v a W src K .match_extend_back_end t) : Runs p v a W src K .match_extend_back_loop s := by
  facts E, H
  induction j using Nat.strongRecOn generalizing s with
  | _ j ih =>
  cases v <;> cases a <;> (try dsimp only [Mid.V.w, Mid.V.top, Fits, cand, low2, St.get] at *) <;>
  each_goal
    uc; xe; xj c
    · exact k _ (by same) rfl (by om) (by om) (by om) (q.to (by om) rfl (by om))
    xe; xj c1
    · exact k _ (by same) rfl (by om) (by om) (by om) (q.to (by om) rfl (by om))
    have q' := q.back (x' := j - 1) (by omega) ((byte_eq' c1 (by omega) (by omega)).symm) (by omega)
    xe; xj c2 <;>
    first
    | exact k _ (by same) rfl (by om) (by om) (by om) (q'.to (by om) rfl (by om))
    | exact .jmp (ih (j - 1) (by omega) _ (by exact H) (by om) (by om) (by om) (by om) (by om) (by omega) (by omega) (q'.to rfl rfl (by omega))
        fun t h1 h2 h3 h4 h5 h6 => k t (Same.trans (by same) h1) h2 h3 (by omega) h5 h6)
end Minlz.Encode.MidBook
