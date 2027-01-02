import Minlz.Go.Huffman.Build
/-! # The walk over a tree of codes

`nodeCopy` has the part of `encWalk.node` that decides which ranks are packed, and with how many bits: each fits. -/
open Go2Lean Std.WP Minlz.Huffman.Build
namespace internal.pivco.tree
set_option maxRecDepth 20000 in
theorem op_bits (o : UInt8) : (o &&& 3).toNat = o.toNat % 4 ∧ (o >>> 2).toNat = o.toNat / 4 := by
  have : ∀ n : Nat, n < 256 → (UInt8.ofNat n &&& 3).toNat = n % 4 ∧ (UInt8.ofNat n >>> 2).toNat = n / 4 := by decide
  simpa using this o.toNat o.toNat_lt
theorem kind_is {o k : UInt8} (h : o &&& 3 = k) : (o &&& 3).toNat = k.toNat := congrArg UInt8.toNat h
theorem kind_not {o k : UInt8} (h : ¬ o &&& 3 = k) : (o &&& 3).toNat ≠ k.toNat := fun e => h (UInt8.toNat_inj.1 e)
theorem within.at {t : Table} {q n : Int64} {l : Slice UInt8} (W : within t q l n) : 0 ≤ q.toInt ∧ q.toInt < 255 ∧ t.sched.data.size = 255 ∧ 0 ≤ n.toInt ∧ n.toInt ≤ l.data.size := by
  obtain ⟨a, b, c, d, e, lo, hi, f, _, g, T, _⟩ := W
  have := T.grows
  omega
theorem within.flat {t : Table} {q n : Int64} {l : Slice UInt8} (W : within t q l n) (k : (t.sched.data[q.toInt.toNat]!.Op &&& 3).toNat = 1) : fit l n (t.sched.data[q.toInt.toNat]!.Op >>> 2) t.sched.data[q.toInt.toNat]!.Param := by
  obtain ⟨a, b, c, d, e, lo, hi, f, h, g, T, R⟩ := W
  have o := op_bits t.sched.data[q.toInt.toNat]!.Op
  cases T with
  | @flat _ _ d k' p u =>
    dsimp only at k' p
    have u' : 2 ^ d ≤ 2 ^ 8 := by omega
    have := (Nat.pow_le_pow_iff_right (a := 2) (by decide)).1 u'
    have v : t.sched.data[q.toInt.toNat]!.Op.toNat / 4 = d := by omega
    refine ⟨by omega, by omega, b, c, fun i hi => ?_⟩
    rw [o.2, v, p]; exact R i hi
  | both k' => dsimp only at k'; omega
  | leafLeft k' => dsimp only at k'; omega
  | full k' => dsimp only at k'; omega
theorem within.leaf {t : Table} {q n m : Int64} {l r : Slice UInt8} (W : within t q l n) (k : (t.sched.data[q.toInt.toNat]!.Op &&& 3).toNat = 3) (A : above r m l n t.sched.data[q.toInt.toNat]!.Param) : within t (q + 1) r m := by
  have I := W.at
  obtain ⟨a, b, c, d, e, lo, hi, f, h, g, T, R⟩ := W
  have o := op_bits t.sched.data[q.toInt.toNat]!.Op
  have s := succ_toInt (x := q) a (by omega)
  obtain ⟨A1, A2, A⟩ := A
  cases T with
  | flat k' => dsimp only at k'; omega
  | both k' => dsimp only at k'; omega
  | full k' => dsimp only at k'; omega
  | leafLeft k' p T =>
    dsimp only at p
    refine ⟨by omega, A1, A2, d, e, lo + 1, hi, f, h, g, by rw [s, show (q.toInt + 1).toNat = q.toInt.toNat + 1 by omega]; exact T, fun i hi => ?_⟩
    obtain ⟨u, j, hj, v⟩ := A i hi
    have := R j hj
    rw [← v] at this; omega
theorem within.full {t : Table} {q n m : Int64} {l r l' : Slice UInt8} (W : within t q l n) (k : (t.sched.data[q.toInt.toNat]!.Op &&& 3).toNat ≠ 1) (k2 : (t.sched.data[q.toInt.toNat]!.Op &&& 3).toNat ≠ 2) (k3 : (t.sched.data[q.toInt.toNat]!.Op &&& 3).toNat ≠ 3)
    (A : above r m l n t.sched.data[q.toInt.toNat]!.Param) (B : below l' m l n t.sched.data[q.toInt.toNat]!.Param) :
    within t (q + 1) l' (n - m) ∧ within t (q + conv t.sched.data[q.toInt.toNat]!.Right) r m ∧ q.toInt < (q + (conv t.sched.data[q.toInt.toNat]!.Right : Int64)).toInt := by
  have I := W.at
  obtain ⟨a, b, c, d, e, lo, hi, f, h, g, T, R⟩ := W
  have o := op_bits t.sched.data[q.toInt.toNat]!.Op
  have s := succ_toInt (x := q) a (by omega)
  have y := byte_int t.sched.data[q.toInt.toNat]!.Right
  have w := t.sched.data[q.toInt.toNat]!.Right.toNat_lt
  have z := add_toInt (a := q) (b := conv t.sched.data[q.toInt.toNat]!.Right) (by omega) (by omega)
  obtain ⟨A1, A2, A⟩ := A
  obtain ⟨B1, B2, B⟩ := B
  have x : (n - m).toInt = n.toInt - m.toInt := by have := n.toInt_lt; rw [Int64.toInt_sub, bmod_eq (by omega) (by omega)]
  cases T with
  | flat k' => dsimp only at k'; omega
  | both k' => dsimp only at k'; omega
  | leafLeft k' => dsimp only at k'; omega
  | @full _ _ mid _ q' _ k' p u T U =>
    dsimp only at p u
    have G := T.grows; have G' := U.grows
    refine ⟨⟨by omega, by omega, by omega, d, e, lo, mid, q', by omega, by omega, by rw [s, show (q.toInt + 1).toNat = q.toInt.toNat + 1 by omega]; exact T, fun i hi => ?_⟩,
      ⟨by omega, A1, A2, d, e, mid, hi, f, h, g, by rw [z, show (q.toInt + (conv t.sched.data[q.toInt.toNat]!.Right : Int64).toInt).toNat = q' by omega]; exact U, fun i hi => ?_⟩, by omega⟩
    · rw [x] at hi
      obtain ⟨u, j, hj, v⟩ := B i hi
      have := R j hj
      rw [← v] at this; omega
    · obtain ⟨u, j, hj, v⟩ := A i hi
      have := R j hj
      rw [← v] at this; omega
set_option maxHeartbeats 4000000 in
theorem nodeCopy.below : ∀ b, nodeCopy.specBelow b := by
  intro b
  induction b with
  | zero => intro t q l n h; exact absurd h (Nat.not_lt_zero _)
  | succ b ih =>
    intro t q l n h
    refine go_given fun p => ?_
    rcases t with _ | t
    · exact absurd rfl p.1
    have W : within t q l n := p.2
    have I := W.at
    rw [nodeCopy]
    vcgen [kernel.Rec.Kind, kernel.Rec.FlatDepth, ih]
    all_goals go_norm
    all_goals go_split_ands
    all_goals first
      | with_reducible assumption
      | omega
      | assumption
      | exact W.flat (kind_is (by assumption))
      | exact W.leaf (kind_is (by assumption)) (by assumption)
      | (have F := W.full (kind_not (k := 1) (by assumption)) (kind_not (k := 2) (by assumption)) (kind_not (k := 3) (by assumption)) (by assumption) (by assumption)
         first
         | exact F.1
         | exact F.2.1
         | (have G := F.2.2; rw [Int64.toInt_add, byte_int] at G; omega))
theorem nodeCopy.correct : nodeCopy.spec := fun t q l n => nodeCopy.below _ t q l n (Nat.lt_succ_self _)
go_spec nodeCopy.correct
/-! ## A block -/
theorem built.within {t : Table} {l s : Slice UInt8} {mx : UInt8} {n : Int64} (B : built t) (T : treed t) (R : ranksOf l s t.s2r mx) (N : n.toInt = s.data.size) (h : mx.toNat = 255 → 256 ≤ t.nranks.toNat) : within t 0 l n := by
  obtain ⟨a, b⟩ := B
  obtain ⟨T, S⟩ := T
  obtain ⟨c, R⟩ := R
  have G := T.grows
  refine ⟨by decide, by omega, by omega, by omega, a, 0, t.nranks.toNat, t.nsched.toNat, b, Nat.le_refl _, T, fun i hi => ⟨Nat.zero_le _, ?_⟩⟩
  obtain ⟨u, v⟩ := R i (by omega)
  have w := S s.data[i]!.toNat s.data[i]!.toNat_lt
  have := l.data[i]!.toNat_lt; have := mx.toNat_lt
  rw [← u] at w
  rcases w with w | w
  · exact w
  · have := h (by omega); omega
set_option maxHeartbeats 1000000 in
theorem encodeCopy.correct : encodeCopy.spec := by
  intro s t
  refine go_given fun p => ?_
  rcases t with _ | t
  · exact absurd rfl p.1.1
  have B : built t := p.1.2
  have T : treed t := p.2
  vcgen [encodeCopy]
  all_goals go_norm
  all_goals go_split_ands
  all_goals first
    | with_reducible assumption
    | omega
    | assumption
    | exact B.within T (by assumption) (Slice.toInt_len _) (fun _ => by omega)
    | exact B.within T (by assumption) (Slice.toInt_len _) (fun e => absurd (UInt8.toNat_inj.1 e) (by assumption))
go_spec encodeCopy.correct
end internal.pivco.tree
