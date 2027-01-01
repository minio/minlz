import Minlz.Embed
import Minlz.Encode.Entry
import Minlz.Encode.Better.Inv
import Minlz.Encode.BetterBook.Code
/-! The better level with a phrase book. Its registers have the roles that they have in the better level without one, and its slots those of the middle level with one: what the
main loop keeps, the end of the block, and the loops that extend a match backwards. -/
namespace Minlz.Encode.BetterBook
open Minlz.Asm
open Better (Fits Looks)
set_option Elab.async false
set_option maxHeartbeats 4000000
variable {p : Par} {v : V} {a : Arch} {W : World} {src : Bytes} {N N0 N1 B D d e last : Nat} {K : Nat → List Byte} {f g : Bool}

/-- How far up the flag goes in the result. -/
def Par.Flag (p : Par) : Prop := p.l1 = 32
/-- The two tables: how many entries each has, and that the second is behind the first. -/
structure Tabs (p : Par) (v : V) (N0 N1 : Nat) : Prop where
  h0 : W64 ≤ N0 * 2 ^ p.h0
  h1 : W64 ≤ N1 * 2 ^ p.h1
  t : p.t0 = v.w * N0
/-- The shift for the tables of the content, in the one encoder that has them. -/
def Shl (v : V) (W : World) (x : Nat) : Prop := v = .b → Looks W x
theorem Shl.of {x x' : Nat} (h : Shl v W x) (e : x' = x) : Shl v W x' := e ▸ h
/-- The registers that the main loop keeps, for a block that needs the phrase book if `f`. -/
structure Reg (v : V) (f : Bool) (W : World) (src : Bytes) (s : St) (last : Nat) : Prop where
  dx : s.dx = W.slo
  lim : s.f0 + v.free + blen W src / 32 = W.lo + blen W src
  f1 : s.f1 + v.back = src.length
  f3 : s.f3 = last
  look : Shl v W (s.g 0)
  g1 : s.g 1 = f.toNat
theorem Reg.at {s : St} (R : Reg v f W src s last) : Reg v f (W.booked K g) src s last := ⟨R.dx, R.lim, R.f1, R.f3, R.look, R.g1⟩
/-- Looking for a match at `cx`, with the bytes from `e` not yet written. -/
structure Srch (v : V) (f : Bool) (W : World) (src : Bytes) (N : Nat) (s : St) (e last : Nat) : Prop where
  reg : Reg v f W src s last
  f2 : s.f2 = e
  dst : Blk W src v.w N s.m s.cx s.ax e last
  le : e ≤ s.cx ∧ last ≤ s.cx ∧ s.cx ≤ src.length + 1
  ax : s.ax ≤ s.f0 + 6
abbrev Runs (p : Par) (v : V) (a : Arch) (W : World) (src : Bytes) (K : Nat → List Byte) (l : Lab) (s : St) : Prop := Run (code p v a) W (Out W src K) (code p v a l) s
/-- The main loop is right from every position behind `d`, for a block in the state that it is in. -/
abbrev Own (p : Par) (v : V) (a : Arch) (W : World) (src : Bytes) (K : Nat → List Byte) (N d : Nat) (f : Bool) : Prop :=
  ∀ s e last, Srch v f W src N s e last → d < s.cx → Runs p v a W src K .search_loop s
/-- The same for a block in either state. -/
abbrev Next (p : Par) (v : V) (a : Arch) (W : World) (src : Bytes) (K : Nat → List Byte) (N d : Nat) : Prop := ∀ f, Own p v a (W.booked K f) src K N d f
theorem Next.own (k : Next p v a W src K N d) (h : W.bks = books K f) : Own p v a W src K N d f := by
  have := k f; rwa [World.booked_eq h] at this
theorem Next.all (step : ∀ f s e last, Srch v f (W.booked K f) src N s e last → Next p v a W src K N s.cx → Runs p v a (W.booked K f) src K .search_loop s) (d : Nat) :
    Next p v a W src K N d := by
  suffices ∀ j d, src.length + 1 ≤ d + j → Next p v a W src K N d from this (src.length + 1) d (by omega)
  intro j
  induction j with
  | zero => exact fun d hd f s e last I h => by have := I.le; omega
  | succ j ih => exact fun d hd f s e last I h => step f s e last I (ih _ (by omega))

set_option hygiene false in
/-- One goal for each listing, with what depends on it written out. -/
macro "each_v" : tactic => `(tactic| (cases v <;> cases a <;> (try dsimp only [Better.V.w, Better.V.top, Fits, Better.V.head, Better.V.back, Better.V.free, Better.V.pad, St.get] at *)))

theorem remainder (E : Env W src v.w N) (h64 : Fits v W src) (hp : p.Flag) (hf : W.bks = books K f) (s : St) (R : Reg v f W src s last) (f2 : s.f2 = e)
    (H : Blk W src v.w N s.m B s.ax e last) (ax : s.ax ≤ s.f0 + 6) : Runs p v a W src K .emit_remainder s := by
  obtain ⟨dx, li, f1, f3, look, g1⟩ := R
  have := E.big
  facts E, H
  have fin : ∀ t : St, t.g 1 = f.toNat → Blk W src v.w N t.m B t.ax src.length last → t.ax ≤ W.lo + blen W src → t.ax ≤ W.hi → Runs p v a W src K .emit_literal_done_emit_remainder t := by
    intro t g H h1 h2
    have := H.lo
    unfold Par.Flag at hp
    cases v <;> cases a <;>
    each_goal
      uc; xs
      refine .ret (Blk.out E hf H h1 h2 ?_)
      simp only [hp, g, show (2 : Nat) ^ 32 = 4294967296 from rfl]
      exact or_flag (by omega)
  have h64' := h64
  each_v <;>
  each_goal
    uc; xs; xj c
    · uc; xs; xj c1
      · obtain rfl : e = src.length := by omega
        exact fin _ (by exact g1) (by exact H) (by om) (by om)
      xs
      refine .jmp (LitEnd.call e16 E (by decide) (n := src.length - e) (D := s.ax) _ _ rfl (by exact H) (by rn) (by rn) (by omega) (by head_fits) (by om) (by omega)
        fun u _ H' hu sl => ?_)
      dsimp only [St.get, rens] at H' hu
      rw [show e + (src.length - e) = src.length by omega] at H'
      have := H'.lo
      exact fin u ((sl 1).trans g1) H' (by omega) (by omega)
    · xs; exact .ret (.inl rfl)

/-! ### Backwards -/
/-- Where a repeat is, up to where it can go back, and where what it repeats is. -/
@[reducible] def rs : V → R | .b => .bx | _ => .si
@[reducible] def rl : V → Arch → R | _, .arm64 => .f2 | .b, _ => .si | _, _ => .bx
@[reducible] def rc : V → R | .b => .di | _ => .r11
/-- Where the candidate of a match is, and up to where the match can go back. -/
@[reducible] def cand : V → R | .b => .si | _ => .r8
@[reducible] def low : V → Arch → R | _, .arm64 => .f2 | .b, _ => .bx | _, _ => .si
/-- A repeat is extended backwards, up to the first byte not yet written. -/
theorem back1 (E : Env W src v.w N) (s : St) (H : Blk W src v.w N s.m B D e last) (dx : s.dx = W.slo) {j : Nat} (hj : s.get (rs v) = j) (lo : s.get (rl v a) = e)
    (di : s.get (rc v) + last = j) (r0 : 0 < s.get (rc v)) (le : e ≤ j) {X : Nat} (hX : j ≤ X ∧ X ≤ src.length) (q : Rpt src j last (X - j))
    (k : ∀ t, Same [.ax, .cx, .dx, .f0, .f1, .f2, .f3, .f4, .g 0, .g 1] s t → t.m = s.m → e ≤ t.get (rs v) → t.get (rs v) ≤ j → last ≤ t.get (rs v) →
      Rpt src (t.get (rs v)) last (X - t.get (rs v)) → Runs p v a W src K .repeat_extend_back_end t) : Runs p v a W src K .repeat_extend_back_loop s := by
  facts E, H
  induction j using Nat.strongRecOn generalizing s with
  | _ j ih =>
  cases v <;> cases a <;> (try dsimp only [Better.V.w, Better.V.top, rs, rl, rc, St.get] at *) <;>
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
/-- The same for a match at `cx`, which is `o` behind its candidate. -/
theorem back2 (E : Env W src v.w N) (s : St) (H : Blk W src v.w N s.m B D e last) (dx : s.dx = W.slo) {j : Nat} (hj : s.cx = j) (lo : s.get (low v a) = e) {o : Nat}
    (si : s.get (cand v) + o = j) (r0 : 0 < s.get (cand v)) (o0 : 0 < o) (le : e ≤ j) {X : Nat} (hX : j ≤ X ∧ X ≤ src.length) (q : Rpt src j o (X - j))
    (k : ∀ t, Same [.ax, .dx, .f0, .f1, .f2, .f3, .f4, .g 0, .g 1, .g 7, .g 8, .g 9, .g 10] s t → t.m = s.m → e ≤ t.cx → t.cx ≤ j → t.get (cand v) + o = t.cx →
      Rpt src t.cx o (X - t.cx) → Runs p v a W src K .match_extend_back_end t) : Runs p v a W src K .match_extend_back_loop s := by
  facts E, H
  induction j using Nat.strongRecOn generalizing s with
  | _ j ih =>
  cases v <;> cases a <;> (try dsimp only [Better.V.w, Better.V.top, cand, low, St.get] at *) <;>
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

/-! ### What the arguments with the phrase book give -/
/-- The arguments that point to what may be an entry for the first table's hash, and for the second's. -/
@[reducible] def tab0 : V → Nat | .b => 13 | _ => 7
@[reducible] def tab1 : V → Nat | .b => 16 | _ => 10
/-- The phrase book, and with each of the two tables one of the same length that has what may be an entry. -/
structure Given (v : V) (W : World) (K : Nat → List Byte) (N0 N1 : Nat) : Prop where
  book : ∀ m, W.given m → Book W m K (W.args (c3.d v)) (W.args (c3.k v))
  pt0 : Pt W (tab0 v) N0
  pt1 : Pt W (tab1 v) N1
theorem Given.at (h : Given v W K N0 N1) (f : Bool) : Given v (W.booked K f) K N0 N1 :=
  ⟨fun m hm => have b := h.book m hm; ⟨b.dir, b.top, b.ent⟩, ⟨h.pt0.top, h.pt0.ro⟩, ⟨h.pt1.top, h.pt1.ro⟩⟩
end Minlz.Encode.BetterBook
