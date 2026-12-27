import Minlz.Huffman.Env
import Minlz.Huffman.Merge
/-! What a list of steps leaves in memory, whichever CPU runs it. -/
namespace Minlz.Huffman
open Minlz.Asm
variable {W : World} {A : Adrs} {P : Prog} {ops : List Op} {m0 m : Nat → Byte} {o : Op}

/-- The two buffers are in memory. -/
structure Holds (A : Adrs) (P : Prog) (m : Nat → Byte) (b : Bufs) : Prop where
  arena : ∀ j, j < P.arenaLen → m (A.arena + j) = b.arena j
  dst : ∀ j, j < P.dstLen → m (A.dst + j) = b.dst j

/-- A step that is fine reads the scratch buffer only where it is. -/
theorem Op.Fine.val (h : o.Fine P) {a a' : Nat → Byte} (e : ∀ j, j < P.arenaLen → a j = a' j) {j : Nat} (hj : j < o.k) : o.val P a j = o.val P a' j := by
  have r : P.room ≤ P.arenaLen := Nat.sub_le ..
  have l := ones_le (f := o.region P) (n := j)
  have h := h.2
  unfold Op.val; dsimp only
  split at h <;> simp only [*]
  · rw [e _ (by omega), e _ (by omega)]
  · rw [e _ (by omega)]
/-- After a step. -/
theorem Holds.next {b : Bufs} (E : Env W A P ops m0) (h : o.Fine P) (H : Holds A P m b) {v : Nat → Byte} (hv : ∀ j, j < o.k → v j = o.val P (inner A m) j) :
    Holds A P (put m (o.at A) o.k v) (o.next P b) := by
  have d := E.dst; have a := E.arena; have ap := E.apart
  have r : P.room ≤ P.arenaLen := Nat.sub_le ..
  have w : ∀ j, j < o.k → v j = o.val P b.arena j := fun j hj => (hv j hj).trans (h.val H.arena hj)
  have f := h.1
  unfold Op.next Op.at
  by_cases c : o.flags % 2 = 1
  · simp only [c, ite_true] at f ⊢
    refine ⟨fun j hj => ?_, fun j hj => ?_⟩
    · rw [put_out (by omega)]; exact H.arena j hj
    · simp only [put, write]
      by_cases i : o.out ≤ j ∧ j < o.out + o.k
      · rw [ite_eq_left (by omega), ite_eq_left i, w _ (by omega)]; congr 1; omega
      · rw [ite_eq_right (by omega), ite_eq_right i]; exact H.dst j hj
  · simp only [c, ite_false] at f ⊢
    refine ⟨fun j hj => ?_, fun j hj => ?_⟩
    · simp only [put, write]
      by_cases i : o.out ≤ j ∧ j < o.out + o.k
      · rw [ite_eq_left (by omega), ite_eq_left i, w _ (by omega)]; congr 1; omega
      · rw [ite_eq_right (by omega), ite_eq_right i]; exact H.arena j hj
    · rw [put_out (by omega)]; exact H.dst j hj

/-- What holds when the steps from number `k` on, `l`, have run. If all are fine, the result is -1, and the buffers have what they should if
no merge has a child in its way. If not, the result is the number of the first bad one. -/
structure Final (W : World) (A : Adrs) (P : Prog) (m0 : Nat → Byte) (l : List Op) (k : Nat) (b : Bufs) (u : St) : Prop where
  kept : Kept W m0 u.m
  result : u.rt = match bad P l with | none => 18446744073709551615 | some i => k + i
  holds : bad P l = none → (∀ o ∈ l, o.Clear P) → Holds A P u.m (run P l b)
end Minlz.Huffman
