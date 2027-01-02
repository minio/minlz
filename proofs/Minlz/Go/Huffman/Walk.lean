import Minlz.Go.Huffman.Pop
import Minlz.Go.Huffman.Plan
/-! # The tree of a table of codes

`walkCopy` has the part of `Table.build` that makes the schedule and gives each symbol its rank. -/
open Go2Lean Std.WP Minlz.Huffman.Build
namespace internal.pivco.tree
theorem walking.before {t : Table} {f : Slice «open»} {sp r k : Int64} {d : UInt8} {l : Slice chunk} {j nc : Int64} (W : walking t f sp r k d l nc j) (h : j.toInt < nc.toInt) : ready t f sp r k d l j 0 ∧ sp.toInt ≤ l.data[j.toInt.toNat]!.depth.toNat := by
  obtain ⟨a, b, c, e, g, W⟩ := W
  obtain ⟨R, L⟩ := W.now (by omega)
  have := L _ (Nat.le_refl _) (by omega)
  exact ⟨⟨a, b, c, e, g, R⟩, by dsimp only at this; omega⟩
theorem walking.next {t : Table} {f : Slice «open»} {sp r k : Int64} {d : UInt8} {l : Slice chunk} {j nc : Int64} (P : planned l nc) (j0 : 0 ≤ j.toInt) (h : j.toInt < nc.toInt) (z : 0 ≤ sp.toInt) (L : sp.toInt ≤ l.data[j.toInt.toNat]!.depth.toNat)
    (A : 0 < sp.toInt → ready t f sp r k d l j 1) (B : sp.toInt = 0 → placed t f sp r k l j) : walking t f sp r k d l nc (j + 1) := by
  have N := P.2.2.1
  have m := succ_toInt (x := j) j0 (by omega)
  have o : j.toInt.toNat + (1 : Int64).toInt.toNat = j.toInt.toNat + 1 := rfl
  by_cases q : 0 < sp.toInt
  · obtain ⟨a, b, c, e, g, R⟩ := A q
    rw [o] at R
    refine ⟨a, b, c, e, by omega, ?_⟩
    rw [m, show (j.toInt + 1).toNat = j.toInt.toNat + 1 by omega]
    exact .more P.2.2.2 (by omega) R (by dsimp only; omega)
  · obtain ⟨a, b, c, e, g, C⟩ := B (by omega)
    refine ⟨a, b, c, e, by omega, ?_⟩
    rw [show sp.toInt.toNat = 0 by omega] at C ⊢
    rw [m, show (j.toInt + 1).toNat = j.toInt.toNat + 1 by omega]
    exact .stop P.2.2.2 (by omega) C
theorem walking.start {t : Table} {l : Slice chunk} {nc : Int64} (P : planned l nc) : walking t (Slice.ofList (List.replicate 11 {})) 0 0 0 0 l nc 0 :=
  ⟨⟨rfl, fun _ h => absurd h (Nat.not_lt_zero _)⟩, Int.le_refl 0, Int.le_refl 0, Int.le_refl 0, Int.le_refl 0, .start P.2.2.2⟩
theorem walking.whole {t : Table} {f : Slice «open»} {sp r k : Int64} {d : UInt8} {l : Slice chunk} {j nc : Int64} (W : walking t f sp r k d l nc j) (h : nc.toInt ≤ j.toInt) (R : ranked t k 0) :
    treed { t with nsched := conv r, nranks := conv k } ∧ 2 ≤ ((conv k : UInt16).toNat : Int) ∧ ((conv k : UInt16).toNat : Int) ≤ 256 := by
  obtain ⟨_, _, c, e, g, W⟩ := W
  have T := W.last (by have := W.le; omega)
  have G := T.1.grows
  have a := word_conv (x := r) c (by omega)
  have b := word_conv (x := k) e (by omega)
  refine ⟨⟨?_, fun i hi => ?_⟩, by omega, by omega⟩
  · show Tree _ 0 0 (conv k : UInt16).toNat (conv r : UInt16).toNat
    rw [a, b]; exact T.1
  · have := R.2.2 i hi
    show _ < (conv k : UInt16).toNat ∨ _
    have z : (0 : Int64).toInt = 0 := rfl
    dsimp only at this ⊢
    omega
set_option maxHeartbeats 2000000 in
theorem walkCopy.correct : walkCopy.spec := by
  intro t chunks nc items
  refine go_given fun p => ?_
  obtain ⟨⟨⟨T, I⟩, P⟩, R⟩ := p
  vcgen [walkCopy]
  all_goals go_norm
  all_goals go_split_ands
  all_goals first
    | with_reducible assumption
    | omega
    | assumption
    | exact walking.start P
    | exact (walking.whole (by assumption) (by assumption) (by assumption)).1
    | exact (walking.whole (by assumption) (by assumption) (by assumption)).2.1
    | exact (walking.whole (by assumption) (by assumption) (by assumption)).2.2
    | exact (walking.before (by assumption) (by assumption)).1
    | exact (walking.before (by assumption) (by assumption)).2
    | (have w := (by assumption : walking _ _ _ _ _ _ _ _ j); exact walking.next P w.2.2.2.2.1 (by assumption) (by assumption) (by assumption) (by assumption) (by assumption))
go_spec walkCopy.correct
end internal.pivco.tree
