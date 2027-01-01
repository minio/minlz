import Minlz.Encode.MidBook.Take
import Minlz.Encode.BetterBook.Match
/-! The better level with a phrase book: what is written for a repeat. -/
namespace Minlz.Encode.BetterBook
open Minlz.Asm
open Better (Fits Looks)
set_option Elab.async false
set_option maxHeartbeats 8000000
variable {p : Par} {v : V} {a : Arch} {W : World} {src : Bytes} {N N0 N1 B d e last : Nat} {K : Nat → List Byte} {f : Bool}

/-- How many bytes more a repeat has. -/
@[reducible] def more : V → R | .b => .r10 | _ => .r9
/-- A repeat of `n` bytes from `x` on, all before it written. -/
theorem repeat_end (c : Ctx p v a W src K N0 N1 d f) (s : St) (R : Reg v f W src s last) {x j n : Nat} (hj : s.get (more v) = j) (hx : s.get (rs v) = x)
    (H : Blk W src v.w (N0 + N1) s.m B s.ax x last) (hn : x + n = s.cx + j) (n4 : 4 ≤ n) (hB : B ≤ s.cx + j) (hd : d < s.cx + j) (hl : last ≤ x) (hr : s.cx + j ≤ src.length)
    (q : Rpt src x last n) (ax : s.ax ≤ s.f0) : Runs p v a W src K .repeat_extend_forward_end s := by
  obtain ⟨dx, li, f1, f3, look, g1⟩ := R
  have E := c.E
  have := E.big
  facts E, H
  cases v <;> cases a <;> (try dsimp only [Better.V.w, Better.V.top, Better.V.back, Better.V.free, more, rs, St.get] at *) <;>
  each_goal
    uc; xs; xj c0
    · refine Rep.call e2 E (by decide) (D := s.ax) (n := n) (e := x) (last := last) (B := B) _ rfl (by exact H) (.inr (by omega)) (by rn) (by omega) (by om) (by omega) hl q
        fun u hu H' cx' sl => ?_
      renamed at hu
      dsimp only [St.get, rens] at H' cx'
      have cx : u.cx = s.cx + j := by omega
      refine c.back u (last := last) ⟨by omega, by og, by og, by omega, look.of (sl 0), (sl 1).trans g1⟩ ?_ (by omega) (by dsimp only [rs, St.get]; omega) (by og) (by omega)
      rw [hn, ← cx] at H'; exact H'.up (by omega)
    · xs; rw [or_num (c := n - 23) 3 (by omega) (by omega)]
      refine .jmp (c.back _ (last := last) ⟨by og, by og, by og, by og, look.of (by om), by om⟩ ?_ (by om) (by dsimp only [rs, St.get]; omega) (by og) (by om))
      refine Blk.up (B := B) ?_ (by og)
      refine H.two E (by decide) (n := n) ⟨by omega, by omega⟩ (by omega) hl q ⟨?_, by same_mem⟩ rfl (by om)
      rw [repB_1 (by omega), repB_1 (by omega)]; dsimp only; refine Has.app ?_ ?_ <;> has

/-- A repeat from `x` on, up to `cx + 5` at least; the literals before it are written. -/
theorem repeat_ext (c : Ctx p v a W src K N0 N1 d f) (s : St) (R : Reg v f W src s last) {x : Nat} (hx : s.get (rs v) = x) (H : Blk W src v.w (N0 + N1) s.m B s.ax x last)
    (hB : B ≤ s.cx + 2) (hd : d ≤ s.cx) (hl : last ≤ x) (bx : x ≤ s.cx + 1) (h5 : s.cx + 5 ≤ src.length) (q : Rpt src x last (s.cx + 5 - x)) (ax : s.ax < s.f0) :
    Runs p v a W src K .emit_literal_done_repeat_emit s := by
  obtain ⟨dx, li, f1, f3, look, g1⟩ := R
  have E := c.E
  have := E.big
  facts E, H
  have h64' := c.h64
  cases v <;> cases a <;> (try dsimp only [Better.V.w, Better.V.top, Fits, Better.V.back, Better.V.free, rs, St.get] at *) <;>
  each_goal
    uc; xs
    refine .jmp (MatchLen.call e1 E (s.cx + 5) (s.cx + 5 - last) last (src.length - (s.cx + 5)) _ (by exact H) (by rn) (by rn) (by rn) (by omega) (by omega)
      fun u hu hm q' hq _ sl => ?_)
    renamed at hu
    dsimp only [St.get, rens] at q' hq
    have q := q.app (q'.to (by omega) rfl (Nat.le_refl _))
    dsimp only at hm
    rw [← hm] at H
    exact repeat_end c u (last := last) (B := B) ⟨by omega, by og, by og, by omega, look.of (sl 0), (sl 1).trans g1⟩ rfl (x := x) (by dsimp only [rs, St.get]; omega)
      (by rw [show u.ax = s.ax by omega]; exact H) (by dsimp only [more, St.get]; omega) (by omega) (by dsimp only [more, St.get]; omega) (by dsimp only [more, St.get]; omega)
      hl (by dsimp only [more, St.get]; omega) q (by omega)

/-- A repeat, extended backwards to `x`: its literals are written, then the repeat. -/
theorem repeat_back (c : Ctx p v a W src K N0 N1 d f) (s : St) (R : Reg v f W src s last) (f2 : s.f2 = e) {x : Nat} (hx : s.get (rs v) = x)
    (H : Blk W src v.w (N0 + N1) s.m B s.ax e last) (hB : B ≤ s.cx + 2) (hd : d ≤ s.cx) (h1 : e ≤ x) (h2 : x ≤ s.cx + 1) (h3 : last ≤ x)
    (h17 : s.cx + 1 + v.back ≤ src.length) (q : Rpt src x last (s.cx + 5 - x)) (ax : s.ax ≤ s.f0 + 6) : Runs p v a W src K .repeat_extend_back_end s := by
  obtain ⟨dx, li, f1, f3, look, g1⟩ := R
  have E := c.E
  have := E.big
  facts E, H
  have h64' := c.h64
  obtain ⟨y, hy⟩ : ∃ y, y = v.pad := ⟨_, rfl⟩
  cases v <;> cases a <;> (try dsimp only [Better.V.w, Better.V.top, Fits, Better.V.back, Better.V.free, Better.V.pad, rs, St.get] at *) <;>
  each_goal
    uc; xs; xj c0
    · uc; xs; xj c1
      · obtain rfl : x = e := by omega
        exact repeat_ext c _ (last := last) ⟨by og, by og, by og, by og, look.of (by om), g1⟩ (B := B) (x := x) hx (by exact H) (by og) (by og) (by og) (by og) (by og) (by exact q) (by og)
      xs
      refine .jmp (Lit.call e0 E (by decide) (n := x - e) (D := s.ax) _ y (by subst hy; decide) _ rfl (by exact H) (by rn) (by rn) (by omega) (by head_fits) (by og) (by omega) (by omega)
        fun u hu H' cx' sl => ?_)
      renamed at hu
      dsimp only [St.get, rens] at H' cx'
      exact repeat_ext c u (last := last) ⟨by omega, by og, by og, by omega, look.of (sl 0), (sl 1).trans g1⟩ (B := B) (x := x) (by dsimp only [rs, St.get]; omega)
        (by rw [show x = e + (x - e) by omega]; exact H') (by omega) (by omega) (by omega) (by omega) (by omega) (q.to rfl rfl (by omega)) (by og)
    · xs; exact .ret (.inl rfl)
end Minlz.Encode.BetterBook
