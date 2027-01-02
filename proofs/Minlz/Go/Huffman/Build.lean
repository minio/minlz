import Minlz.Go.Huffman.Walk
/-! # A table of codes

`buildCopy` has the parts of `Table.build` that make the tree and give each symbol its rank. -/
open Go2Lean Std.WP Minlz.Huffman.Build
namespace internal.pivco.tree
theorem unset.next {r r' : Slice UInt8} {i : Int64} (U : unset r i) (a : 0 ≤ i.toInt) (b : i.toInt < 256) (s : r'.data.size = r.data.size) (w : ∀ k : Nat, r'.data[k]! = if k = i.toInt.toNat then 255 else r.data[k]!) : unset r' (i + 1) := by
  refine ⟨s.trans U.1, fun k hk h => ?_⟩
  rw [succ_toInt a (by omega)] at h
  rw [w]; split
  · rfl
  · exact U.2 k hk (by omega)
set_option maxRecDepth 20000 in
set_option maxHeartbeats 1000000 in
theorem unusedCopy.correct : unusedCopy.spec := by
  unfold unusedCopy.spec
  vcgen [unusedCopy]
  all_goals go_norm
  all_goals go_split_ands
  all_goals try have S := (by assumption : unset _ _).1
  all_goals first
    | with_reducible assumption
    | omega
    | assumption
    | exact ⟨rfl, fun _ _ h => absurd h (Nat.not_lt_zero _)⟩
    | exact unset.next (by assumption) (by assumption) (by assumption) (by assumption) (by assumption)
    | (rw [show (256 : Int64) = i from Int64.toInt_inj.1 (by show 256 = _; omega)]; assumption)
go_spec unusedCopy.correct
theorem unset.ranked {t : Table} {r : Slice UInt8} (U : unset r 256) (Z : t.sched.data.size = 255) : ranked { t with s2r := r } 0 0 := ⟨U.1, Z, fun i hi => .inr (U.2 i hi hi)⟩
/-- A code for one symbol. -/
theorem single {t : Table} {u r : Slice UInt8} {s : UInt8} {a : Slice kernel.Rec} (U : unset u 256) (w : ∀ k : Nat, r.data[k]! = if k = s.toNat then 0 else u.data[k]!) (v : ∀ k : Nat, a.data[k]! = if k = 0 then { Op := 2 } else t.sched.data[k]!) :
    treed { t with s2r := r, sched := a, nranks := 2, nsched := 1 } := by
  refine ⟨.both ?_ ?_, fun i hi => ?_⟩
  · simp only [v, ite_true]; rfl
  · simp only [v, ite_true]; rfl
  · show r.data[i]!.toNat < 2 ∨ r.data[i]!.toNat = 255
    rw [w]; split
    · exact .inl (by decide)
    · exact .inr (U.2 i hi hi)
theorem counted.whole {k : Slice UInt16} {n q : Int64} (S : counted k n q 12) (a : n.toInt ≤ 256) (b : q.toInt = 2048) : whole k := by
  obtain ⟨s, _, _, e, f⟩ := S
  refine ⟨s, ?_, ?_⟩
  · rw [b] at f; exact f.symm
  · exact Nat.le_trans (Nat.le_of_eq e.symm) (by omega)
theorem counted.few {k : Slice UInt16} {n q : Int64} {z : Int} (S : counted k n q 12) (a : 0 ≤ z ∧ z ≤ 2040) (e : (n.toInt + z).bmod (2 ^ 64) = 256) : n.toInt ≤ 256 := by
  have N := S.2.1
  rw [show (12 : Int64).toInt = 12 from rfl] at N
  rw [bmod_eq (by omega) (by omega)] at e
  omega
set_option maxHeartbeats 4000000 in
theorem Table.buildCopy.correct : Table.buildCopy.spec := by
  intro t h items
  refine go_given fun p => ?_
  obtain ⟨⟨⟨⟨T, Z⟩, H⟩, G⟩, I⟩ := p
  vcgen [Table.buildCopy]
  all_goals try (have S : 0 ≤ zeros.toInt ∧ zeros.toInt ≤ 2040 := sum_bytes _ _ _ _ _ _ _ _; clear_value zeros)
  all_goals go_norm
  all_goals go_split_ands
  all_goals first
    | with_reducible assumption
    | omega
    | assumption
    | (rw [G.1]; decide)
    | (rw [G.2 _ (by decide)]; decide)
    | (rw [show items.data.size = 256 from I]; decide)
    | (rw [Z.2]; decide)
    | (rw [(by assumption : unset _ _).1]; have := items.data[Int.toNat 0]!.toNat_lt; omega)
    | exact single (by assumption) (by assumption) (by assumption)
    | exact unset.ranked (by assumption) Z.2
    | (have C := (by assumption : counted _ _ _ 12); exact C.whole (C.few ⟨by assumption, by assumption⟩ (by assumption)) (by assumption))
go_spec Table.buildCopy.correct
end internal.pivco.tree
