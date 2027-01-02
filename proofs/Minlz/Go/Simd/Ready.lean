import Minlz.Go.Simd.Ents
/-! # A chunk whose streams have been counted

From what the four counts say follows all that the operation loops need of the chunk. -/
open Go2Lean Std.WP
namespace minlz
variable {d : simdChunk}
theorem sm_mono (f : Nat → Nat) {i j : Nat} (l : i ≤ j) : sm f i ≤ sm f j := mono (fun i => by rw [sm_succ]; omega) l
/-- The literals that the operations read: their lengths, and an escape after some of these. -/
theorem Rs_esc (i : Nat) : Rs d i ≤ sm (fun k => (d.ll.data[k]!).toNat) (Ls d i) + sm (fun k => (d.esc.data[k]!).toNat) (Gs d i) ∧ Rs d i ≤ sm (fun k => (d.ll.data[k]!).toNat) (Ls d i) + 255 * Es d (Ls d i) := by
  induction i with
  | zero => simp [Rs, sm]
  | succ i ih =>
    have r : Rs d (i + 1) = Rs d i + _ := sm_succ ..
    have l := Ls_succ (d := d) (i := i); have g := Gs_succ (d := d) (i := i)
    have g1 := sm_mono (fun k => (d.esc.data[k]!).toNat) (Gs_mono (d := d) (show i ≤ i + 1 by omega))
    have u := UInt8.toNat_lt (d.esc.data[Gs d i]!)
    by_cases h : (d.tok.data[i]!).toNat / 2 % 2 = 1
    · rw [ite_eq_left h] at r l; simp only [h, true_and] at g
      have a : sm (fun k => (d.ll.data[k]!).toNat) (Ls d (i + 1)) = sm (fun k => (d.ll.data[k]!).toNat) (Ls d i) + (d.ll.data[Ls d i]!).toNat := by rw [l]; exact sm_succ ..
      have e : Es d (Ls d (i + 1)) = Es d (Ls d i) + if 32 < (d.ll.data[Ls d i]!).toNat then 1 else 0 := by rw [l]; exact Es_succ
      by_cases q : 32 < (d.ll.data[Ls d i]!).toNat
      · rw [ite_eq_left q] at r e g
        have g2 : sm (fun k => (d.esc.data[k]!).toNat) (Gs d i + 1) ≤ sm (fun k => (d.esc.data[k]!).toNat) (Gs d (i + 1)) := sm_mono _ (by omega)
        rw [sm_succ] at g2
        omega
      · rw [ite_eq_right q] at r e; omega
    · simp only [h, ite_false, Nat.add_zero] at r l; rw [l, r]; omega
theorem ready {out nLit nOff nEsc nEnt eb sumLL nLLEsc sumEsc : Int64} (v : tokens d.tok) (t : tokCounts d.tok out nLit nOff nEsc) (e : entCounts d.tok nEnt eb)
    (l : lengths d.ll nLit) (l1 : sumLL.toInt = sumIn d.ll nLit) (l2 : nLLEsc.toInt = longIn d.ll nLit) (o : symbols d.offc nOff) (o1 : d.bits.toInt = symBitsIn d.offc nOff)
    (n1 : d.nLL = nLit) (n2 : d.nOff = nOff) (n3 : d.nEsc.toInt = nEsc.toInt + nLLEsc.toInt) (g : sumEsc.toInt = sumIn d.esc d.nEsc)
    (z1 : nLit.toInt + 8 ≤ d.ll.data.size) (z2 : nOff.toInt + 8 ≤ d.offc.data.size) (z3 : d.nEsc.toInt + 8 ≤ d.esc.data.size) (z4 : (d.bits.toInt + eb.toInt) / 8 + 8 ≤ d.raw.data.size) :
    (counted (some d) ∧ valid (some d) ∧ padded (some d)) ∧ lenAll (some d) = out.toInt + (sumLL.toInt + sumEsc.toInt) ∧ entsAll (some d) = nEnt.toInt ∧
      (0 ≤ readAll (some d) ∧ readAll (some d) ≤ sumLL.toInt + sumEsc.toInt ∧ readAll (some d) ≤ sumLL.toInt + 255 * nLLEsc.toInt) := by
  obtain ⟨t0, t1, t2, t3⟩ := t; obtain ⟨e1, e2⟩ := e
  have N := nat_len d.tok
  have a1 : nLit.toInt = (Ls d d.tok.data.size : Nat) := by rw [t1, litsIn, N]; rfl
  have a2 : nOff.toInt = (Os d d.tok.data.size : Nat) := by rw [t2, offsIn, N]; rfl
  have a3 : nLLEsc.toInt = (Es d (Ls d d.tok.data.size) : Nat) := by rw [l2, longIn, a1, Int.toNat_natCast]; rfl
  have a4 : d.nEsc.toInt = (Gs d d.tok.data.size : Nat) := by rw [n3, a3, t3, escsIn, N, Gs, Int.natCast_add]
  have a5 : eb.toInt = (Vs d d.tok.data.size : Nat) := by rw [e2, entBitsIn, N]; rfl
  have a6 : d.bits.toInt = Bs d d.tok.data.size - (Vs d d.tok.data.size : Nat) := by
    rw [o1, symBitsIn, a2, Int.toNat_natCast, Bs]; show _ = _ + (Vs d d.tok.data.size : Int) - _; omega
  have a7 : sumLL.toInt = (sm (fun k => (d.ll.data[k]!).toNat) (Ls d d.tok.data.size) : Nat) := by rw [l1, sumIn, a1, Int.toNat_natCast]; rfl
  have a8 : sumEsc.toInt = (sm (fun k => (d.esc.data[k]!).toNat) (Gs d d.tok.data.size) : Nat) := by rw [g, sumIn, a4, Int.toNat_natCast]; rfl
  have r := Rs_esc (d := d) d.tok.data.size
  refine ⟨⟨⟨d, rfl, ?_⟩, ⟨d, rfl, v, by rw [n1]; exact l, by rw [n2]; exact o⟩, ⟨d, rfl, by rw [n1]; exact z1, by rw [n2]; exact z2, z3, ?_⟩⟩, ?_, ?_, ?_⟩
  · simp only [litsTo_eq, offsTo_eq, escsTo_eq, bitsTo_eq, N]
    refine ⟨by rw [n1]; exact a1, by rw [n2]; exact a2, a4, ?_, by omega, by omega, by omega⟩
    rw [← e2, a5]; exact a6
  · rw [bitsTo_eq, N]; rw [show Bs d d.tok.data.size = d.bits.toInt + eb.toInt by omega]; exact z4
  · show lenTo (some d) _ = _
    rw [lenTo_eq, N, t0, a7, a8, matchIn, N, Ns]; simp only [sm]; omega
  · show entsTo (some d) _ = _
    rw [e1]; rfl
  · show 0 ≤ readTo (some d) _ ∧ readTo (some d) _ ≤ _ ∧ readTo (some d) _ ≤ _
    rw [readTo_eq, N]; omega
/-- A chunk whose first token has bit 1 begins with literals. -/
theorem first_lit (h : ¬ (d.tok.data[0]!).toNat / 2 % 2 = 0) : litsTo (some d) 1 = 1 := by
  rw [litsTo_eq, show (1 : Int64).toInt.toNat = 0 + 1 from rfl, Ls_succ, ite_eq_left (by omega)]; rfl
open Lean Elab Tactic in
/-- Clears the bounds that `go_norm` gave, which it gives again. -/
elab "drop_bounds" : tactic => liftMetaTactic1 fun g => g.withContext do
  let mut g := g
  for d in ← getLCtx do
    if d.userName.eraseMacroScopes == `hbound then g ← g.tryClear d.fvarId
  return some g
/-- The goals of a function that runs chunks: what is assumed, one fact at a time, with the loop still going and each call accepted. -/
macro "chunk_goals" : tactic => `(tactic| (
  go_norm
  all_goals (try simp only [Lean.Order.meet_apply, Lean.Order.CompleteLattice.ofProp_apply, Lean.Order.CompleteLattice.ofProp_prop_eq, Lean.Order.meet_prop_eq_and] at *)
  all_goals go_split_ands
  all_goals (try ((with_reducible rename _ = none => E); subst E))
  all_goals (try simp only [Bool.not_eq_eq_eq_not, Bool.not_false, Bool.not_true] at *)
  all_goals (try subst_vars)
  all_goals (try simp only [forall_const, true_implies, reduceCtorEq, false_implies, min_toInt, true_and, and_true] at *)
  all_goals go_split_ands
  all_goals (repeat ((with_reducible rename kept _ _ => K); injection (K : _ = _) with K; subst K))
  all_goals (repeat ((with_reducible rename same _ _ => K); replace K : _ = _ := K; first | subst K | clear K))
  all_goals (repeat ((with_reducible rename keptBook _ _ => K); replace K : _ = _ := K; first | subst K | clear K))
  all_goals drop_bounds
  all_goals go_norm
  all_goals go_split_ands
  all_goals try with_reducible assumption
  all_goals try exact at_zero
  all_goals try exact Option.some_ne_none _
  all_goals try omega))
end minlz
