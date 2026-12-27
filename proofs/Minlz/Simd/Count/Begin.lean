import Minlz.Simd.Count.Record
/-! How the amd64 functions that take a chunk's record begin, after the first one: with AVX2 and with AVX-512. -/
namespace Minlz.Simd.Count.Record
open Minlz.Asm Minlz.Simd
variable {Lab : Type} {code : Lab → List (Ln Lab)} {bad : Lab} {W : World} {m0 : Nat → Byte} {g : Part} {C B len : Nat}
/-- The block that says that nothing was counted. -/
theorem bad_ok {s : St} {r : Nat} (e : code bad = [.i (.stn ⟨.ax, none, 224, 0, .x1⟩ 0), .ret]) (hr : s.rt = r) (E : Env W m0 g C B len) (hg : ¬ goes m0 g C len) (ax : s.ax = C) (hm : s.m = m0) :
    Run code W (fun t => Final m0 g C B len t.m ∧ t.rt = r) (code bad) s := by
  have x1 := E.xlo; have x2 := E.xhi; have ct := E.ctop
  rw [e]
  xf ax
  exact .ret ⟨.no hg (by cases g <;> simp [Part.sets]) (by rw [hm]), hr⟩
/-- What the later three functions begin with: whether the function goes on, and then its stream and how many bytes to count. -/
theorem open_ok {s : St} {r : Nat} (e : code bad = [.i (.stn ⟨.ax, none, 224, 0, .x1⟩ 0), .ret]) (hr : s.rt = r) {c : List (Ln Lab)} (E : Env W m0 g C B len) (h : g ≠ .tok) (hm : s.m = m0)
    (k : ∀ t, goes m0 g C len → t.ax = C → t.m = m0 → t.cx = B → t.dx = num m0 g C → t.rt = r → Run code W (fun t => Final m0 g C B len t.m ∧ t.rt = r) c t) :
    Run code W (fun t => Final m0 g C B len t.m ∧ t.rt = r) (.i (.arg .ax (.p 0)) :: .i (.cmpmi ⟨.ax, none, 224, 0, .x1⟩ g.before) :: .jcc .ne bad :: .i (.ld 8 .dx ⟨.ax, none, g.need, 0, .x1⟩) ::
      .i (.cmpr8 .dx ⟨.ax, none, g.at + 8, 0, .x1⟩) :: .jcc .a bad :: .i (.ld 8 .cx ⟨.ax, none, g.at, 0, .x1⟩) :: c) s := by
  have x1 := E.xlo; have x2 := E.xhi; have ct := E.ctop; have arg := E.arg
  have a72 : g.at ≤ 72 := by cases g <;> decide
  have n184 : g.need ≤ 184 := by cases g <;> decide
  refine Run.i trivial ?_; run_next
  rw [arg]
  xf hm
  xj h1
  · exact bad_ok e hr E (fun a => h1 (a.1.resolve_left h)) rfl rfl
  xf hm
  xf hm
  rw [E.size]
  xj h2
  · exact bad_ok e hr E (fun a => by have := a.2; simp only [num] at this; omega) rfl rfl
  xf hm
  rw [E.base]
  exact k _ ⟨.inr h1, by simp only [num]; omega⟩ rfl rfl rfl rfl hr
end Minlz.Simd.Count.Record
