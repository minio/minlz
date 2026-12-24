import Minlz.Spec.Huffman
import Minlz.Tac
/-! What the proofs about the Huffman decoder share: memory after a step wrote its first values, and what holds between two steps. -/
namespace Minlz.Huffman
open Minlz.Asm

/-- One instruction, of which `h` says that it is allowed. -/
macro "xo" h:term : tactic => `(tactic|
  (refine Run.i ?_ ?_
   · run_ok; nw; exact $h
   run_next
   try dsimp only [N.next, St.ldm, St.set, St.get, St.setx, St.getx, List.length_cons, List.length_nil]
   nw))

/-- The byte that `tbl` picks: the registers `l` have the bytes of `T` from `t` on. -/
theorem picked {T : Nat → Byte} {l : List X} {t z : Nat} (u : St) (h : ∀ q (hq : q < l.length) j, j < 16 → u.getx l[q] j = T (t + (16 * q + j))) {e : Byte} :
    (if h : z / 16 < l.length then u.getx l[z / 16] (z % 16) else e) = if z < 16 * l.length then T (t + z) else e := by
  by_cases c : z / 16 < l.length
  · rw [dite_eq_left c, ite_eq_left (by omega), h _ c _ (by omega)]; congr 1; omega
  · rw [dite_eq_right c, ite_eq_right (by omega)]

/-! ### Memory -/
/-- More of the values `v`, stored after the first `j`. -/
theorem put_app {m : Nat → Byte} {a j w : Nat} {v f : Nat → Byte} (h : ∀ x, x < w → f x = v (j + x)) :
    put (put m a j v) (a + j) w f = put m a (j + w) v := by
  funext i; simp only [put]
  by_cases c : a + j ≤ i ∧ i < a + j + w
  · rw [ite_eq_left c, ite_eq_left (by omega), h _ (by omega)]; congr 1; omega
  · rw [ite_eq_right c]
    by_cases c' : a ≤ i ∧ i < a + j
    · rw [ite_eq_left c', ite_eq_left (by omega)]
    · rw [ite_eq_right c', ite_eq_right (by omega)]
theorem put_nil {m : Nat → Byte} {a : Nat} {v : Nat → Byte} : put m a 0 v = m := by
  funext i; simp only [put]; exact ite_eq_right (by omega)
theorem put_out {m : Nat → Byte} {a w i : Nat} {v : Nat → Byte} (h : i < a ∨ a + w ≤ i) : put m a w v i = m i := by
  simp only [put]; exact ite_eq_right (by omega)
theorem put_vals {m : Nat → Byte} {a w : Nat} {v v' : Nat → Byte} (h : ∀ x, x < w → v x = v' x) : put m a w v = put m a w v' := by
  funext i; simp only [put]; split
  · exact h _ (by omega)
  · rfl

/-- A store of one register. -/
theorem st1_ok {Lab : Type} {code : Lab → List (Ln Lab)} {W : World} {Q : St → Prop} {c : List (Ln Lab)} {s : St} {x : X} {b : R} {k : Nat} (o : Wr W (s.get b) 16)
    (g : Run code W Q c ({ s with m := put s.m (s.get b) 16 (s.getx x) }.set b ((s.get b + k) % W64))) : Run code W Q (.i (.neon (.stm [x] b k)) :: c) s := by
  refine .i o ?_
  dsimp only [next, N.next]
  rw [put_vals (v' := s.getx x) fun j hj => ?_]
  · exact g
  · have hj : j < 16 := hj
    rw [dite_eq_left (show j / 16 < [x].length by simp only [List.length_cons, List.length_nil]; omega)]
    simp only [show j / 16 = 0 by omega, Nat.mod_eq_of_lt hj, List.getElem_cons_zero]

/-! ### The buffers -/
/-- Where things are: Go's record of the arguments, the steps, the block, the scratch buffer, the output and the table of values. -/
structure Adrs where
  (args ops blk arena dst rank : Nat)
/-- Go's record of a step, at `x`. -/
structure Rec (m : Nat → Byte) (x : Nat) (o : Op) : Prop where
  kind : le m x 1 = o.kind
  flags : le m (x + 1) 1 = o.flags
  d : le m (x + 2) 1 = o.d
  p : le m (x + 3) 1 = o.p
  q : le m (x + 4) 1 = o.q
  k : le m (x + 8) 4 = o.k
  kr : le m (x + 12) 4 = o.kr
  bm : le m (x + 16) 4 = o.bm
  out : le m (x + 20) 4 = o.out
  l : le m (x + 24) 4 = o.l
  r : le m (x + 28) 4 = o.r
/-- What does not change while the code runs the steps `ops`. `m0` is the memory at the start. -/
structure Env (W : World) (A : Adrs) (P : Prog) (ops : List Op) (m0 : Nat → Byte) : Prop where
  dst : W.lo = A.dst ∧ W.hi = A.dst + P.dstLen
  arena : W.tlo = A.arena ∧ W.thi = A.arena + P.arenaLen
  /-- User addresses. -/
  top : W.hi < 281474976710656 ∧ W.thi < 281474976710656 ∧ A.ops + 32 * ops.length < 281474976710656 ∧ A.blk + P.blockLen < 281474976710656
  /-- What is written is apart from what is only read, and the two buffers are apart. -/
  apart : W.hi ≤ W.tlo ∨ W.thi ≤ W.lo
  sep : ∀ a w, W.ro a w → 0 < w → (a + w ≤ W.lo ∨ W.hi ≤ a) ∧ (a + w ≤ W.tlo ∨ W.thi ≤ a) ∧ a + w < 281474976710656
  blk : ∀ a w, A.blk ≤ a → a + w ≤ A.blk + P.blockLen → W.ro a w
  block : ∀ i, P.block i = m0 (A.blk + i)
  argsro : ∀ a w, A.args ≤ a → a + w ≤ A.args + 104 → W.ro a w
  arg : W.args 0 = A.args
  args : le m0 A.args 8 = A.ops ∧ le m0 (A.args + 8) 8 = ops.length ∧ le m0 (A.args + 24) 8 = A.blk ∧ le m0 (A.args + 32) 8 = P.blockLen ∧
    le m0 (A.args + 48) 8 = A.arena ∧ le m0 (A.args + 56) 8 = P.arenaLen ∧ le m0 (A.args + 72) 8 = A.dst ∧ le m0 (A.args + 80) 8 = P.dstLen ∧ le m0 (A.args + 96) 8 = A.rank
  opsro : ∀ a w, A.ops ≤ a → a + w ≤ A.ops + 32 * ops.length → W.ro a w
  recs : ∀ k (h : k < ops.length), Rec m0 (A.ops + 32 * k) ops[k]
  /-- The table of values has 320 of them. Its address is 0 if there is none. -/
  none : P.ranks = none ↔ A.rank = 0
  some : ∀ t, P.ranks = some t → (∀ a w, A.rank ≤ a → a + w ≤ A.rank + 320 → W.ro a w) ∧ ∀ i, i < 320 → t i = m0 (A.rank + i)

variable {W : World} {A : Adrs} {P : Prog} {ops : List Op} {m0 m : Nat → Byte}
/-- Nothing has changed but the two buffers. -/
def Kept (W : World) (m0 m : Nat → Byte) : Prop := ∀ i, ¬ (W.lo ≤ i ∧ i < W.hi) → ¬ (W.tlo ≤ i ∧ i < W.thi) → m i = m0 i
theorem Env.byte (E : Env W A P ops m0) (K : Kept W m0 m) {a w j : Nat} (h : W.ro a w) (hj : j < w) : m (a + j) = m0 (a + j) := by
  have := E.sep a w h (by omega); exact K _ (by omega) (by omega)
theorem Env.le (E : Env W A P ops m0) (K : Kept W m0 m) {a w : Nat} (h : W.ro a w) : le m a w = le m0 a w := le_congr fun _ hj => E.byte K h hj

/-- A place that a step writes: `k` bytes at `o`, in one of the two buffers. -/
def Out (W : World) (o k : Nat) : Prop := (W.lo ≤ o ∧ o + k ≤ W.hi) ∨ (W.tlo ≤ o ∧ o + k ≤ W.thi)
theorem Out.wr {o k a w : Nat} (h : Out W o k) (h1 : o ≤ a) (h2 : a + w ≤ o + k) (h3 : 0 < w) : Wr W a w := by
  rcases h with h | h
  · exact .inl (by omega)
  · exact .inr (.inl (by omega))
theorem Out.kept {o k : Nat} {v : Nat → Byte} (h : Out W o k) (K : Kept W m0 m) {j : Nat} (hj : j ≤ k) : Kept W m0 (put m o j v) := fun i h1 h2 => by
  rw [put_out (by rcases h with h | h <;> omega)]; exact K i h1 h2
/-- The registers that all steps leave alone. -/
structure Fixed (A : Adrs) (P : Prog) (n k : Nat) (s : St) : Prop where
  f1 : s.f1 = A.args
  f4 : s.f4 = A.ops + 32 * k
  g1 : s.g 1 = A.ops + 32 * n
  g2 : s.g 2 = A.arena
  t1 : s.t1 = P.room

/-! ### One step -/
/-- Where a step writes. -/
def Op.at (o : Op) (A : Adrs) : Nat := (if o.flags % 2 = 1 then A.dst else A.arena) + o.out
/-- The scratch buffer that is in memory. -/
abbrev inner (A : Adrs) (m : Nat → Byte) (i : Nat) : Byte := m (A.arena + i)
/-- The first test of a step: there is room for its values. -/
def Op.Fits (o : Op) (P : Prog) : Prop := o.out + o.k ≤ (if o.flags % 2 = 1 then P.dstLen else P.room)
theorem Env.out (E : Env W A P ops m0) {o : Op} (h : o.Fits P) : Out W (o.at A) o.k := by
  have := E.dst; have := E.arena
  unfold Op.Fits Prog.room at h; unfold Op.at Out
  split at h
  · next c => rw [ite_eq_left c]; exact .inl (by omega)
  · next c => rw [ite_eq_right c]; exact .inr (by omega)
theorem Env.outTop (E : Env W A P ops m0) {o : Op} (h : o.Fits P) : o.at A + o.k < 281474976710656 := by
  have := E.top; rcases E.out h with h | h <;> omega
end Minlz.Huffman
