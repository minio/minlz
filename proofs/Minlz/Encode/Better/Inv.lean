import Minlz.Encode.Level
import Minlz.Encode.Fused
import Minlz.Encode.Better.Code
/-! The better level: what the main loop keeps, the end of the block, and the loops that extend a match backwards. -/
namespace Minlz.Encode.Better
open Minlz.Asm
set_option maxHeartbeats 4000000
variable {p : Par} {v : V} {a : Arch} {W : World} {src : Bytes} {N0 N1 B D d e last : Nat}

/-- How many bytes an entry of the table has, how long a source can be, and how long the header of literals. -/
@[reducible] def V.w : V → Nat | .s => 2 | _ => 4
@[reducible] def V.top : V → Nat | .s => 65536 | .b => 196608 | .m => 524288 | .l => 2097152 | .x => 8519680
@[reducible, rens] def V.head : V → Nat | .s | .b => 3 | _ => 4
/-- How far before its end the search stops, and how much of `dst` is kept free. -/
@[reducible] def V.back : V → Nat | .s | .b | .m => 8 | _ => 17
@[reducible] def V.free : V → Nat | .s | .b | .m => 11 | _ => 17
/-- How many bytes a short copy of literals may take. -/
@[reducible] def V.pad : V → Nat | .s | .b | .m => 8 | _ => 16
/-- How many tables of a dictionary an encoder uses. The one that does is only for blocks with a dictionary. -/
@[reducible] def V.dict : V → Nat | .b => 2 | _ => 0
/-- What an encoder takes. With a dictionary, the block has a limit of its own. -/
@[reducible] def Fits (v : V) (W : World) (src : Bytes) : Prop := match v with
  | .b => src.length ≤ 196608 ∧ blen W src ≤ 65536 ∧ 1 ≤ W.args 8
  | _ => src.length ≤ v.top
/-- What the block of such an encoder can have at most. -/
@[reducible] def V.most : V → Nat | .b => 65536 | v => v.top
theorem Fits.of {W : World} {src : Bytes} (h : src.length ≤ v.top) (h' : blen W src ≤ v.most) (d : Tables W v.dict) : Fits v W src := by
  cases v
  case b => exact ⟨h, h', d.1.log.1⟩
  all_goals exact h
theorem V.w_pos : 0 < v.w := by cases v <;> decide

/-- Where the encoder gives up, how far it looks for matches, and the position it goes to if it finds nothing. -/
@[reducible] def lim : Arch → R | .amd64 => .f0 | .arm64 => .f4
@[reducible] def stop : V → Arch → R | .s, .arm64 => .f0 | _, _ => .f1
@[reducible] def nxt : V → Arch → R | _, .amd64 => .f4 | .s, .arm64 => .f1 | _, .arm64 => .f0
/-- The two tables: how many entries each has, and that the second is behind the first. -/
structure Tabs (p : Par) (v : V) (N0 N1 : Nat) : Prop where
  h0 : W64 ≤ N0 * 2 ^ p.h0
  h1 : W64 ≤ N1 * 2 ^ p.h1
  t : p.t0 = v.w * N0
/-- `Look` for both tables of a dictionary, which have the same length. -/
def Looks (W : World) (g : Nat) : Prop := Look W 7 8 g ∧ Look W 10 8 g
theorem Looks.of {g g' : Nat} (h : Looks W g) (e : g' = g) : Looks W g' := e ▸ h
/-- The registers that the main loop keeps. -/
structure Reg (v : V) (a : Arch) (W : World) (src : Bytes) (s : St) (last : Nat) : Prop where
  dx : s.dx = W.slo
  lim : s.get (lim a) + v.free + blen W src / 32 = W.lo + blen W src
  f1 : s.get (stop v a) + v.back = src.length
  f3 : s.f3 = last
  look : Looks W (s.g 0)
/-- Looking for a match at `cx`, with the bytes from `e` not yet written. -/
structure Srch (v : V) (a : Arch) (W : World) (src : Bytes) (N : Nat) (s : St) (e last : Nat) : Prop where
  reg : Reg v a W src s last
  f2 : s.f2 = e
  dst : Blk W src v.w N s.m s.cx s.ax e last
  le : e ≤ s.cx ∧ last ≤ s.cx ∧ s.cx ≤ src.length + 1
  ax : s.ax ≤ s.get (Better.lim a) + 6
abbrev Runs (p : Par) (v : V) (a : Arch) (W : World) (src : Bytes) (l : Lab) (s : St) : Prop := Run (code p v a) W (Fin W src) (code p v a l) s
/-- The main loop is right from every position behind `d`. -/
abbrev Next (p : Par) (v : V) (a : Arch) (W : World) (src : Bytes) (N d : Nat) : Prop :=
  ∀ s e last, Srch v a W src N s e last → d < s.cx → Runs p v a W src .search_loop s
theorem Next.all {N : Nat} (step : ∀ s e last, Srch v a W src N s e last → Next p v a W src N s.cx → Runs p v a W src .search_loop s) (d : Nat) : Next p v a W src N d := by
  suffices ∀ j d, src.length + 1 ≤ d + j → Next p v a W src N d from this (src.length + 1) d (by omega)
  intro j
  induction j with
  | zero => exact fun d hd s e last I h => by have := I.le; omega
  | succ j ih => exact fun d hd s e last I h => step s e last I (ih _ (by omega))

set_option hygiene false in
/-- One goal for each listing, with what depends on it written out. -/
macro "each" : tactic => `(tactic| (cases v <;> cases a <;> (try dsimp only [V.w, V.top, Fits, V.head, V.back, V.free, V.pad, lim, stop, nxt, St.get] at *)))

theorem remainder {N : Nat} (E : Env W src v.w N) (h64 : Fits v W src) (s : St) (R : Reg v a W src s last) (f2 : s.f2 = e)
    (H : Blk W src v.w N s.m B s.ax e last) (ax : s.ax ≤ s.get (lim a) + 6) : Runs p v a W src .emit_remainder s := by
  obtain ⟨dx, li, f1, f3, look⟩ := R
  have := E.big
  facts E, H
  each <;>
  · uc; xs; xj c
    · uc; xs; xj c1
      · obtain rfl : e = src.length := by omega
        uc; xs
        exact .ret (Blk.fin E H (by omega) (by omega) (by om))
      xs
      refine .jmp (LitEnd.call e7 E (by decide) (n := src.length - e) (D := s.ax) _ _ rfl (by exact H) (by rn) (by rn) (by omega) (by head_fits) (by om) (by omega)
        fun u _ H' hu _ => ?_)
      dsimp only [St.get, rens] at H' hu
      rw [show e + (src.length - e) = src.length by omega] at H'
      have := H'.lo
      uc; xs
      exact .ret (Blk.fin E H' (by omega) (by omega) (by om))
    · xs; exact .ret (.inl rfl)

/-! ### Backwards -/
abbrev kept : List R := [.ax, .bx, .cx, .dx, .f0, .f1, .f2, .f3, .f4, .g 0]
/-- A repeat is extended backwards at `bx`, up to the first byte not yet written. -/
theorem back1 {N : Nat} (E : Env W src v.w N) (s : St) (H : Blk W src v.w N s.m B D e last) (dx : s.dx = W.slo) (f2 : s.f2 = e) (si : a = .amd64 → s.si = e)
    (di : s.di + last = s.bx) (r0 : 0 < s.di) (le : e ≤ s.bx) {X : Nat} (hX : s.bx ≤ X ∧ X ≤ src.length) (q : Rpt src s.bx last (X - s.bx))
    (k : ∀ t, Same [.ax, .cx, .dx, .f0, .f1, .f2, .f3, .f4, .g 0] s t → t.m = s.m → e ≤ t.bx → t.bx ≤ s.bx → last ≤ t.bx → Rpt src t.bx last (X - t.bx) →
      Runs p v a W src .repeat_extend_back_end t) : Runs p v a W src .repeat_extend_back_loop s := by
  facts E, H
  generalize hj : s.bx = j
  induction j using Nat.strongRecOn generalizing s with
  | _ j ih =>
  cases v <;> cases a <;> (try dsimp only [V.w, V.top, Fits] at *) <;>
  · try have si := si rfl
    ext_back s.bx
/-- The same for a match at `cx`, which is `o` behind its candidate `si`. -/
theorem back2 {N : Nat} (E : Env W src v.w N) (s : St) (H : Blk W src v.w N s.m B D e last) (dx : s.dx = W.slo) (f2 : s.f2 = e) (bx : a = .amd64 → s.bx = e) {o : Nat}
    (si : s.si + o = s.cx) (r0 : 0 < s.si) (o0 : 0 < o) (le : e ≤ s.cx) {X : Nat} (hX : s.cx ≤ X ∧ X ≤ src.length) (q : Rpt src s.cx o (X - s.cx))
    (k : ∀ t, Same [.ax, .dx, .f0, .f1, .f2, .f3, .f4, .g 0] s t → t.m = s.m → e ≤ t.cx → t.cx ≤ s.cx → t.si + o = t.cx → Rpt src t.cx o (X - t.cx) →
      Runs p v a W src .match_extend_back_end t) : Runs p v a W src .match_extend_back_loop s := by
  facts E, H
  generalize hj : s.cx = j
  induction j using Nat.strongRecOn generalizing s with
  | _ j ih =>
  cases v <;> cases a <;> (try dsimp only [V.w, V.top, Fits] at *) <;>
  · try have bx := bx rfl
    ext_back s.cx
end Minlz.Encode.Better
