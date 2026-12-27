import Minlz.Go.Simd.Ready
import Minlz.Go.Simd.Parts
/-! # `chunkCopy`, which reads a chunk and counts it -/
open Go2Lean Std.WP
namespace minlz
variable {d v : simdChunk} {s : Slice UInt8}
theorem recounted.eq {a : Option simdChunk} (h : recounted a (some d)) : ∃ b o l f e le sl se cb ct, a = Option.some { d with bits := b, cOut := o, cLit := l, cOff := f, cEsc := e, cLLEsc := le, cSumLL := sl, cSumEsc := se, cBits := cb, counted := ct } := by
  obtain ⟨_, _, e1, e2, h⟩ := h; cases e1; cases e2; exact ⟨_, _, _, _, _, _, _, _, _, _, congrArg Option.some h⟩
theorem recounted.some {a b : Option simdChunk} (h : recounted a b) : a ≠ none := by obtain ⟨_, _, rfl, _⟩ := h; exact fun h => nomatch h
/-! The counts stay right when a stream that they say nothing of is filled in. -/
theorem tallyTok.keep {b n} (h : tallyTok (some d)) : tallyTok (some { d with ll := b, nLL := n }) := by obtain ⟨_, e, h⟩ := h; cases e; exact ⟨_, rfl, h⟩
theorem tallyLL.keep {b n} (h : tallyLL (some d)) : tallyLL (some { d with offc := b, nOff := n }) := by obtain ⟨_, e, h⟩ := h; cases e; exact ⟨_, rfl, h⟩
theorem tallyOff.keep {b n} (h : tallyOff (some d)) : tallyOff (some { d with esc := b, nEsc := n }) := by obtain ⟨_, e, h⟩ := h; cases e; exact ⟨_, rfl, h⟩
theorem tallied.keep {b} (h : tallied (some d)) : tallied (some { d with raw := b }) := by obtain ⟨_, e, h⟩ := h; cases e; exact ⟨_, rfl, h⟩
theorem tallyTok.lit (h : tallyTok (some d)) {o l f e : Int64} (t : tokCounts d.tok o l f e) : d.cLit.toInt = l.toInt ∧ d.cOff.toInt = f.toInt := by
  obtain ⟨_, q, -, -, -, h1, h2, -⟩ := h; cases q; obtain ⟨-, t1, t2, -⟩ := t; exact ⟨h1.trans t1.symm, h2.trans t2.symm⟩
theorem tallyLL.off (h : tallyLL (some d)) {o l f e : Int64} (t : tokCounts d.tok o l f e) : d.cOff.toInt = f.toInt := by
  obtain ⟨_, q, -, -, -, -, h2, -⟩ := h; cases q; obtain ⟨-, -, t2, -⟩ := t; exact h2.trans t2.symm
theorem tallyOff.esc (h : tallyOff (some d)) {o l f e k : Int64} (t : tokCounts d.tok o l f e) (q : k.toInt = longIn d.ll l) : d.cEsc.toInt = e.toInt + k.toInt := by
  obtain ⟨_, q, -, -, -, h1, -, -, h3, -⟩ := h; cases q; obtain ⟨-, t1, -, t3⟩ := t
  rw [Int64.toInt_inj.1 (h1.trans t1.symm)] at h3; rw [h3, t3, q]
/-! What the counts can be at most. -/
theorem ents_zero {n b : Int64} (m : «matches» s) (e : entCounts s n b) : n.toInt = 0 := e.1.trans (ents_none m).1.symm
theorem tok_range {o l f e : Int64} (t : tokCounts s o l f e) (z : (s.data.size : Int) ≤ 65535) :
    (0 ≤ o.toInt ∧ o.toInt ≤ 2162655) ∧ (0 ≤ l.toInt ∧ l.toInt ≤ 65535) ∧ (0 ≤ f.toInt ∧ f.toInt ≤ 65535) ∧ 0 ≤ e.toInt ∧ e.toInt ≤ 65535 := by
  obtain ⟨t0, t1, t2, t3⟩ := t
  rw [t0, t1, t2, t3, matchIn, litsIn, offsIn, escsIn, nat_len]
  have a := sm_le (f := fun k => if (s.data[k]!).toNat < 136 then (s.data[k]!).toNat / 4 else 0) (b := 33) (fun k => by split <;> omega) s.data.size
  simp only [sm] at a
  refine ⟨⟨by omega, by omega⟩, ⟨by omega, ?_⟩, ⟨by omega, ?_⟩, by omega, ?_⟩ <;> exact Int.le_trans (Int.ofNat_le.2 (countP_range _ _)) z
theorem ent_range {n b : Int64} (t : entCounts s n b) (z : (s.data.size : Int) ≤ 65535) : (0 ≤ n.toInt ∧ n.toInt ≤ 65535) ∧ 0 ≤ b.toInt ∧ b.toInt ≤ 1966050 := by
  obtain ⟨t0, t1⟩ := t
  rw [t0, t1, entsIn, entBitsIn, nat_len]
  have a := sm_le (f := fun k => if 136 ≤ (s.data[k]!).toNat then (s.data[k]!).toNat / 4 - 34 else 0) (b := 30) (fun k => by have := UInt8.toNat_lt (s.data[k]!); split <;> omega) s.data.size
  simp only [sm] at a
  exact ⟨⟨by omega, Int.le_trans (Int.ofNat_le.2 (countP_range _ _)) z⟩, by omega, by omega⟩
theorem sum_range {x n : Int64} (h : x.toInt = sumIn s n) : 0 ≤ x.toInt ∧ x.toInt ≤ 255 * max n.toInt 0 := by
  have a := sm_le (f := fun k => (s.data[k]!).toNat) (b := 255) (fun k => by have := UInt8.toNat_lt (s.data[k]!); omega) n.toInt.toNat
  rw [h, sumIn]; simp only [sm] at a; omega
theorem sum_range2 {x n m : Int64} (h : x.toInt = sumIn s (n + m)) (a : 0 ≤ n.toInt ∧ n.toInt ≤ 65535) (b : 0 ≤ m.toInt ∧ m.toInt ≤ 65535) : 0 ≤ x.toInt ∧ x.toInt ≤ 33422850 := by
  have := sum_range h; rw [Int64.toInt_add, bm (by omega) (by omega)] at this; omega
theorem long_range {x n : Int64} (h : x.toInt = longIn s n) : 0 ≤ x.toInt ∧ x.toInt ≤ max n.toInt 0 := by
  have a := countP_range (fun k => 32 < (s.data[k]!).toNat) n.toInt.toNat
  rw [h, longIn]; omega
theorem bits_range {x n : Int64} (h : x.toInt = symBitsIn s n) : 0 ≤ x.toInt ∧ x.toInt ≤ 20 * max n.toInt 0 := by
  have a : ∀ m : Nat, 0 ≤ ((List.range m).map fun k => offBits (s.data[k]!)).sum ∧ ((List.range m).map fun k => offBits (s.data[k]!)).sum ≤ 20 * m := fun m => by
    induction m with
    | zero => simp
    | succ m ih => rw [List.range_succ, List.map_append, List.sum_append]; have := offBits_le (s.data[m]!); simp only [List.map_cons, List.map_nil, List.sum_cons, List.sum_nil]; omega
  have a := a n.toInt.toNat
  rw [h, symBitsIn]; omega
theorem tallied.of {r} {b : Bool} {w : Int64} (h : b = true → tallied (some d)) (z : b = false → w.toInt = 0) (e : w.toInt = 15) : tallied (some { d with raw := r }) := by
  cases b with
  | false => have := z rfl; omega
  | true => exact (h rfl).keep
theorem first_of (h : ¬ d.tok.data[0]! &&& 2 = 0) : litsTo (some d) 1 = 1 := first_lit fun q => h ((and2 _).2 q)
theorem dict_of {p : Prop} [Decidable p] {b : Bool} (h : (decide p && !b) = false) (q : p) : b = true := by cases b <;> simp_all
/-- `ready` for the chunk as `chunkCopy` makes it. -/
theorem made {out nLit nOff nEsc nEnt eb sumLL nLLEsc sumEsc b : Int64} (v : tokens d.tok) (t : tokCounts d.tok out nLit nOff nEsc) (e : entCounts d.tok nEnt eb)
    (l : lengths d.ll nLit) (l1 : sumLL.toInt = sumIn d.ll nLit) (l2 : nLLEsc.toInt = longIn d.ll nLit) (o : symbols d.offc nOff) (o1 : b.toInt = symBitsIn d.offc nOff) (g : sumEsc.toInt = sumIn d.esc (nEsc + nLLEsc))
    (o2 : d.bits.toInt = b.toInt) (n1 : d.nLL.toInt = nLit.toInt) (n2 : d.nOff.toInt = nOff.toInt) (n3 : d.nEsc.toInt = nEsc.toInt + nLLEsc.toInt)
    (z1 : nLit.toInt + 8 ≤ d.ll.data.size) (z2 : nOff.toInt + 8 ≤ d.offc.data.size) (z3 : d.nEsc.toInt + 8 ≤ d.esc.data.size) (z4 : (d.bits.toInt + eb.toInt) / 8 + 8 ≤ d.raw.data.size) :
    (counted (some d) ∧ valid (some d) ∧ padded (some d)) ∧ lenAll (some d) = out.toInt + (sumLL.toInt + sumEsc.toInt) ∧ entsAll (some d) = nEnt.toInt ∧
      (0 ≤ readAll (some d) ∧ readAll (some d) ≤ sumLL.toInt + sumEsc.toInt ∧ readAll (some d) ≤ sumLL.toInt + 255 * nLLEsc.toInt) := by
  have q : nEsc + nLLEsc = d.nEsc := Int64.toInt_inj.1 (by have := Int64.toInt_lt d.nEsc; have := Int64.le_toInt d.nEsc; rw [Int64.toInt_add, bm (by omega) (by omega), n3])
  rw [q] at g
  exact ready v t e l l1 l2 o (o2.trans o1) (Int64.toInt_inj.1 n1) (Int64.toInt_inj.1 n2) n3 g z1 z2 z3 z4
macro "chunk_made" : term => `(made (by with_reducible assumption) (by with_reducible assumption) (by with_reducible assumption) (by with_reducible assumption) (by with_reducible assumption) (by with_reducible assumption)
  (by with_reducible assumption) (by with_reducible assumption) (by with_reducible assumption) (by dsimp only; omega) (by dsimp only; omega) (by dsimp only; omega) (by dsimp only; omega) (by dsimp only; omega) (by dsimp only; omega) (by dsimp only; omega) (by dsimp only; omega))
/-- What the proof needs of the room behind a stream. `omega` would try both cases of each. -/
theorem room_in {P : Prop} {n s a b : Int} (k : b + 8 ≤ a) (g : n + 8 ≤ s → P) : n + 64 ≤ s ∨ n + a - b ≤ s → P := fun h => g (by omega)
theorem not_and {b : Bool} (h : (true && !b) = false) : b = true := by cases b <;> simp_all
theorem room8 {n s a b : Int} (h : n + 64 ≤ s ∨ n + a - b ≤ s) (k : b + 8 ≤ a) : n + 8 ≤ s := by omega
set_option hygiene false in
macro "chunk_close" : tactic => `(tactic| (
  all_goals try exact recounted.some (by with_reducible assumption)
  all_goals (try simp only [Bool.or_eq_false_iff, Bool.not_eq_eq_eq_not, Bool.not_false, Bool.not_true] at *)
  all_goals go_split_ands
  all_goals (try subst_vars)
  all_goals (try simp only [forall_const, true_implies, reduceCtorEq, false_implies] at *)
  all_goals go_split_ands
  all_goals (repeat ((with_reducible rename recounted _ _ => K); have Q := K.eq; clear K; obtain ⟨_, _, _, _, _, _, _, _, _, _, Q⟩ := Q; cases Q))
  all_goals (try dsimp only [Option.getD_some] at *)
  all_goals try with_reducible assumption
  all_goals (try ((with_reducible rename tokCounts _ _ _ _ _ => T); have T1 := tok_range T (by omega)))
  all_goals (try ((with_reducible rename entCounts _ _ _ => E); have E1 := ent_range E (by omega)))
  all_goals (try ((with_reducible rename Int64.toInt _ = longIn _ _ => L); have L1 := long_range L))
  all_goals (try ((with_reducible rename Int64.toInt _ = sumIn _ (_ + _) => S2); have S3 := sum_range2 S2 (by omega) (by omega); revert S2))
  all_goals (try ((with_reducible rename Int64.toInt _ = sumIn _ _ => S); have S1 := sum_range S))
  all_goals intros
  all_goals (try ((with_reducible rename Int64.toInt _ = symBitsIn _ _ => B); have B1 := bits_range B))
  all_goals try omega
  all_goals try exact tallyTok.keep (by first | with_reducible assumption | exact (by assumption : _ = true → _) (by assumption))
  all_goals try exact tallyLL.keep (by first | with_reducible assumption | exact (by assumption : _ = true → _) (by assumption))
  all_goals try exact tallyOff.keep (by first | with_reducible assumption | exact (by assumption : _ = true → _) (by assumption))
  all_goals try exact tallied.of (by with_reducible assumption) (by with_reducible assumption) (by with_reducible assumption)
  all_goals try exact ents_zero (by with_reducible assumption) (by with_reducible assumption)
  all_goals try exact dict_of (by with_reducible assumption) (by with_reducible assumption)
  all_goals try exact first_of (by assumption)
  all_goals try exact (tallyTok.lit (by with_reducible assumption) (by with_reducible assumption)).1
  all_goals try exact tallyLL.off (by with_reducible assumption) (by with_reducible assumption)
  all_goals (try simp (disch := omega) only [bm, Int.tdiv_eq_ediv_of_nonneg] at *)
  all_goals try with_reducible assumption
  all_goals try omega
  all_goals try exact tallyOff.esc (by with_reducible assumption) (by with_reducible assumption) (by with_reducible assumption)
  all_goals (repeat ((with_reducible rename ((_ : Int) + 64 ≤ _ ∨ _) => O); revert O))
  all_goals (repeat (refine room_in (by omega) ?_; intro _))
  all_goals intros
  all_goals try exact chunk_made.1.1
  all_goals try exact chunk_made.1.2.1
  all_goals try exact chunk_made.1.2.2
  all_goals try exact chunk_made.2.1.symm
  all_goals try exact chunk_made.2.2.1.symm
  all_goals try exact chunk_made.2.2.2.1
  all_goals try exact chunk_made.2.2.2.2.1
  all_goals try exact chunk_made.2.2.2.2.2))
set_option maxHeartbeats 8000000 in
theorem chunkCopy.correct : chunkCopy.spec := by
  intro c r i ent dict limit d e
  vcgen +jp [chunkCopy]
  each_goal
    clear_jp
    try with_reducible assumption
    all_goals chunk_goals
    all_goals chunk_close
    all_goals try (
      with_reducible rename _ ∨ ¬ _ = _ => O
      rcases O with ⟨-, _, rfl, _, O⟩ | O
      · exact first_of (of_decide_eq_false O.symm)
      · exact absurd (by assumption) O)
    all_goals (
      (try clear T1); (try clear E1); (try clear L1); (try clear S1); (try clear S3); (try clear B1)
      (try simp only [false_or, or_false, not_or, Int.not_lt, Int.not_le, Classical.not_not] at *)
      (repeat ((with_reducible rename _ ∧ (∃ (_ : simdChunk), _ ∧ _) => O); obtain ⟨O, _, rfl, O'⟩ := O))
      (repeat ((with_reducible rename _ ∧ _ ∨ _ => O); obtain O | O := O)) <;> (
      (repeat ((with_reducible rename _ ∧ (∃ (_ : simdChunk), _ ∧ _) => O); obtain ⟨O, _, rfl, O'⟩ := O))
      (repeat ((with_reducible rename (∃ (_ : simdChunk), _ ∧ _) => O); obtain ⟨_, rfl, O'⟩ := O))
      (repeat ((with_reducible rename (∃ _ : _, false = decide _) => O); obtain ⟨_, O⟩ := O))
      (repeat ((with_reducible rename (∃ _ : _, true = decide _) => O); obtain ⟨_, O⟩ := O))
      (try exact not_and (by assumption))
      (repeat ((with_reducible rename (false = decide _) => O); replace O := of_decide_eq_false O.symm))
      (repeat ((with_reducible rename (true = decide _) => O); replace O := of_decide_eq_true O.symm))
      all_goals chunk_goals
      all_goals chunk_close))
go_spec chunkCopy.correct
end minlz
