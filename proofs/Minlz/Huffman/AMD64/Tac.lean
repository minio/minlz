import Minlz.Tac
/-! Steps through the Huffman code for AVX2. -/
namespace Minlz.Huffman.AMD64
open Minlz.Asm

/-! ### Registers that are not known by name -/
theorem get_set {s : St} {d : R} {v : Nat} : (s.set d v).get d = v := by cases d <;> first | rfl | exact ite_eq_left rfl
theorem get_other {s : St} {d r : R} {v : Nat} (h : r ≠ d) : (s.set d v).get r = s.get r := by
  cases d <;> cases r <;> first | rfl | exact absurd rfl h | exact ite_eq_right fun e => h (congrArg R.g e)
theorem get_setx {s : St} {d : X} {r : R} {v : Nat → Byte} : (s.setx d v).get r = s.get r := by cases d <;> rfl
theorem getx_set {s : St} {d : R} {x : X} {v : Nat} : (s.set d v).getx x = s.getx x := by cases d <;> rfl
theorem getx_other {s : St} {d x : X} {v : Nat → Byte} (h : x ≠ d) : (s.setx d v).getx x = s.getx x := by
  cases d <;> cases x <;> first | rfl | exact absurd rfl h | exact ite_eq_right fun e => h (congrArg X.v e)
theorem m_set {s : St} {d : R} {v : Nat} : (s.set d v).m = s.m := by cases d <;> rfl
theorem m_setx {s : St} {d : X} {v : Nat → Byte} : (s.setx d v).m = s.m := by cases d <;> rfl
theorem get_fl {s : St} {z c l : Option Bool} {r : R} : ({ s with zf := z, cf := c, lf := l } : St).get r = s.get r := by cases r <;> rfl
theorem getx_fl {s : St} {z c l : Option Bool} {x : X} : ({ s with zf := z, cf := c, lf := l } : St).getx x = s.getx x := by cases x <;> rfl
theorem set_set {s : St} {d : R} {v w : Nat} : (s.set d v).set d w = s.set d w := by
  cases d <;> try rfl
  dsimp only [St.set]; congr 1; funext m; split <;> rfl
theorem getx_setx {s : St} {d : X} {v : Nat → Byte} : (s.setx d v).getx d = v := by cases d <;> first | rfl | exact ite_eq_left rfl
theorem setx_setx {s : St} {d : X} {v w : Nat → Byte} : (s.setx d v).setx d w = s.setx d w := by
  cases d <;> try rfl
  dsimp only [St.setx]; congr 1; funext m; split <;> rfl

/-- One instruction, whose bounds `omega` proves. -/
macro "y1" : tactic => `(tactic|
  (refine Run.i ?_ ?_
   · first | exact trivial | (dsimp only [ok, Y.ok, Wr, Rd, St.set, St.get, St.setx, St.getx, St.src, St.fl, St.idx, Sc.mul, St.ea]; nw; omega)
   dsimp only [next, Y.next, St.set, St.get, St.setx, St.getx, St.src, St.fl, St.idx, Sc.mul, St.ea, Sz.opd, Sz.res, World.arg]
   nw))
/-- One instruction, of which `h` says that it is allowed. -/
macro "yo" h:term : tactic => `(tactic|
  (refine Run.i ?_ ?_
   · dsimp only [ok, Y.ok, Wr, Rd, St.set, St.get, St.setx, St.getx, St.src, St.fl, St.idx, Sc.mul, St.ea]; nw; exact $h
   dsimp only [next, Y.next, St.set, St.get, St.setx, St.getx, St.src, St.fl, St.idx, Sc.mul, St.ea, Sz.opd, Sz.res, World.arg]
   nw))
/-- One load, from a buffer that is only read. -/
macro "yr" h:term : tactic => `(tactic| yo Or.inr (Or.inr $h))
end Minlz.Huffman.AMD64
