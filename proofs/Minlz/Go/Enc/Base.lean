import Minlz.Go.Simd.Ints
/-! # The fields of an encoder

What a proof about `asmEncoder` needs: numbers, bits, reads and writes of its fields, and the first small functions. -/
open Go2Lean Std.WP
namespace minlz
/-! ## Bits of words -/
theorem and_range (x m : Int64) (h : 0 ≤ m.toInt) : 0 ≤ (x &&& m).toInt ∧ (x &&& m).toInt ≤ m.toInt := by
  have hm : m.toBitVec.toNat < 2 ^ 63 := by
    have := BitVec.toInt_eq_toNat_cond m.toBitVec
    rw [show m.toBitVec.toInt = m.toInt from rfl] at this
    have := m.toBitVec.isLt; split at * <;> omega
  have hl : (x &&& m).toBitVec.toNat ≤ m.toBitVec.toNat := by
    rw [Int64.toBitVec_and, BitVec.toNat_and]; exact Nat.and_le_right
  have e1 : (x &&& m).toInt = (x &&& m).toBitVec.toNat := BitVec.toInt_eq_toNat_of_lt (by omega)
  have e2 : m.toInt = m.toBitVec.toNat := BitVec.toInt_eq_toNat_of_lt (by omega)
  omega
theorem small_shifts : ∀ k : Nat, k < 52 → let n := Int64.ofNat k; (n >>> 5).toInt = k / 32 ∧ ((n >>> 5) <<< 2).toInt = 4 * (k / 32) ∧ (n &&& 31).toInt = k % 32 ∧ (((n >>> 5) <<< 5) &&& 63).toInt = 32 * (k / 32) := by decide
theorem shifts {n : Int64} (a : 0 ≤ n.toInt) (b : n.toInt < 52) : ((n >>> 5) <<< 2).toInt = 4 * (n.toInt / 32) ∧ (n &&& 31).toInt = n.toInt % 32 ∧ (((n >>> 5) <<< 5) &&& 63).toInt = 32 * (n.toInt / 32) := by
  have e : n = Int64.ofNat n.toInt.toNat := Int64.toInt_inj.1 (by rw [Int64.toInt_ofNat_of_lt (by omega)]; omega)
  have := small_shifts n.toInt.toNat (by omega)
  rw [← e, Int.toNat_of_nonneg a] at this
  exact this.2
theorem small_mask : ∀ k : Nat, k < 32 → (Int64.ofNat k &&& 63).toInt = k := by decide
theorem mask {n : Int64} (a : 0 ≤ n.toInt) (b : n.toInt < 32) : (n &&& 63).toInt = n.toInt := by
  have e : n = Int64.ofNat n.toInt.toNat := Int64.toInt_inj.1 (by rw [Int64.toInt_ofNat_of_lt (by omega)]; omega)
  have := small_mask n.toInt.toNat (by omega)
  rw [← e, Int.toNat_of_nonneg a] at this
  exact this
/-- The bits after `n` more, and what is left when 32 of them go. -/
theorem acc_fits {a v : UInt64} {x n q : Nat} (ha : a.toNat < 2 ^ x) (hv : v.toNat < 2 ^ n) (hx : x < 32) (hn : n ≤ 20) (hq : q = (n + x) / 32) :
    (if 32 * q < 64 then (a ||| (if x < 64 then v <<< UInt64.ofNat x else 0)) >>> UInt64.ofNat (32 * q) else 0).toNat < 2 ^ ((n + x) % 32) := by
  have h1 : (a ||| v <<< UInt64.ofNat x).toNat < 2 ^ (n + x) := by
    rw [UInt64.toNat_or]
    refine Nat.or_lt_two_pow (Nat.lt_of_lt_of_le ha (Nat.pow_le_pow_right (by decide) (by omega))) ?_
    rw [UInt64.toNat_shiftLeft, UInt64.toNat_ofNat', Nat.mod_eq_of_lt (a := x) (by omega), Nat.mod_eq_of_lt (a := x) (by omega), Nat.shiftLeft_eq, Nat.pow_add]
    exact Nat.lt_of_le_of_lt (Nat.mod_le _ _) (Nat.mul_lt_mul_of_pos_right hv (Nat.two_pow_pos _))
  rw [ite_eq_left (by omega), ite_eq_left (by omega), UInt64.toNat_shiftRight, UInt64.toNat_ofNat', Nat.mod_eq_of_lt (a := 32 * q) (by omega), Nat.mod_eq_of_lt (a := 32 * q) (by omega), Nat.shiftRight_eq_div_pow]
  refine Nat.div_lt_of_lt_mul ?_
  rw [← Nat.pow_add, show 32 * q + (n + x) % 32 = n + x by omega]; exact h1
theorem low_fits {o : Int64} {b : Nat} (h : b ≤ 20) : (conv (o &&& ((if b < 64 then (1 : Int64) <<< Int64.ofNat b else 0) - 1)) : UInt64).toNat < 2 ^ b := by
  rw [ite_eq_left (by omega)]
  have k : ∀ b : Nat, b ≤ 20 → ((1 : Int64) <<< Int64.ofNat b - 1).toInt = 2 ^ b - 1 := by decide
  have p : 0 < 2 ^ b := Nat.two_pow_pos b
  have q : ((2 ^ b : Nat) : Int) = 2 ^ b := by simp
  have r : 2 ^ b ≤ 2 ^ 20 := Nat.pow_le_pow_right (by decide) h
  have := and_range o ((1 : Int64) <<< Int64.ofNat b - 1) (by rw [k b h]; omega)
  rw [k b h] at this
  generalize (o &&& ((1 : Int64) <<< Int64.ofNat b - 1)) = z at *
  show (UInt64.ofInt z.toInt).toNat < _
  simp [UInt64.ofInt]; omega
/-- What `bits.Len` gives. -/
theorem len8 : ∀ i : Nat, i < 256 → (8 ≤ i → 4 ≤ (Bits.len8tab.data[i]!).toNat) ∧ (Bits.len8tab.data[i]!).toNat ≤ 8 ∧ (0 < i → 1 ≤ (Bits.len8tab.data[i]!).toNat) := by decide +kernel
theorem len_offset (x : UInt64) : ⦃ 8 ≤ x.toNat ∧ x.toNat < 2 ^ 24 ⦄ Bits.Len x ⦃ fun n => 4 ≤ n.toInt ∧ n.toInt ≤ 24 ⦄ := by
  vcgen [Bits.Len, Bits.Len64]
  all_goals go_norm
  all_goals have L := fun e : Nat => len8 ((e % 256 : Nat) : Int).toNat (by omega)
  all_goals first
    | omega
    | (have := L (x.toNat / 2 ^ 16); omega)
    | (have := L (x.toNat / 2 ^ 8); omega)
    | (have := L x.toNat; omega)
theorem or8 {o : Int64} (a : 0 < o.toInt) (b : o.toInt ≤ 8388608) : 8 ≤ ((conv o : UInt64) ||| 8).toNat ∧ ((conv o : UInt64) ||| 8).toNat < 2 ^ 24 := by
  have e : (conv o : UInt64).toNat < 2 ^ 24 := by show (UInt64.ofInt o.toInt).toNat < _; simp [UInt64.ofInt]; omega
  rw [UInt64.toNat_or]
  exact ⟨Nat.right_le_or, Nat.or_lt_two_pow e (by decide)⟩

/-! ## The functions -/
theorem inside.correct : inside.spec := by
  intro lo hi n; go_verify [inside]
go_spec inside.correct
theorem asmEncoder.deltaLits.correct : asmEncoder.deltaLits.spec := by
  intro e lits rep; go_verify [asmEncoder.deltaLits]
go_spec asmEncoder.deltaLits.correct
theorem asmEncoder.oneLen.correct : asmEncoder.oneLen.spec := by
  intro e n
  vcgen [asmEncoder.oneLen]
  all_goals go_norm
  all_goals go_split_ands
  all_goals try unfold parted
  all_goals first | assumption | omega
go_spec asmEncoder.oneLen.correct

/-! ## Pointers
Each write of a field reads the struct again. These make one read of them, and one value. -/
theorem modify_eq {α : Type} (p : Option α) (f : α → GoM α) : Ptr.modify p f = Ptr.get p >>= fun s => f s >>= fun s => pure (some s) := by
  cases p <;> simp [Ptr.modify, Ptr.get]
theorem get_some {α : Type} (s : α) : Ptr.get (some s) = pure s := rfl
theorem and_if (c : Prop) [Decidable c] (b : Bool) : (if c then pure b else pure false : GoM Bool) = pure (decide c && b) := by by_cases h : c <;> simp [h]
theorem or_if (c : Prop) [Decidable c] (b : Bool) : (if c then pure true else pure b : GoM Bool) = pure (decide c || b) := by by_cases h : c <;> simp [h]
theorem add_toInt {a b : Int64} (h : -2 ^ 63 ≤ a.toInt + b.toInt) (k : a.toInt + b.toInt < 2 ^ 63) : (a + b).toInt = a.toInt + b.toInt := by
  rw [Int64.toInt_add]; exact bmod_of_range h k
theorem sub_toInt {a b : Int64} (h : -2 ^ 63 ≤ a.toInt - b.toInt) (k : a.toInt - b.toInt < 2 ^ 63) : (a - b).toInt = a.toInt - b.toInt := by
  rw [Int64.toInt_sub]; exact bmod_of_range h k
theorem sub4 {b : Int64} (h : 4 ≤ b.toInt) : (b - 4).toInt = b.toInt - 4 := by
  have := Int64.toInt_lt b
  exact sub_toInt (show _ ≤ b.toInt - 4 by omega) (show b.toInt - 4 < _ by omega)
/-- A pointer that is nil. -/
macro "enc_nil" "[" f:Lean.Parser.Tactic.simpLemma "]" : tactic => `(tactic| (vcgen [$f] <;> simp_all))
set_option maxHeartbeats 1000000 in
theorem asmEncoder.putOffset.correct : asmEncoder.putOffset.spec := by
  intro e offset
  rcases e with _ | d
  · enc_nil [asmEncoder.putOffset]
  vcgen [asmEncoder.putOffset, len_offset]
  all_goals have R := and_range d.simdStreams.nOffc 32767 (by decide)
  all_goals go_norm
  all_goals go_split_ands
  all_goals try exact ⟨_, _, rfl⟩
  all_goals unfold lenOffc Slice.size at *
  all_goals first
    | with_reducible assumption
    | omega
    | assumption
    | rfl
    | exact (or8 (by assumption) (by assumption)).1
    | exact (or8 (by assumption) (by assumption)).2
    | (dsimp only; omega)
    | (rename Int64 => b; unfold fits; rw [sub4 (by assumption)]; exact low_fits (by omega))
go_spec asmEncoder.putOffset.correct
set_option maxHeartbeats 1000000 in
theorem asmEncoder.putBits.correct : asmEncoder.putBits.spec := by
  intro e v n
  rcases e with _ | d
  · enc_nil [asmEncoder.putBits]
  vcgen [asmEncoder.putBits]
  all_goals have R := and_range d.simdStreams.nRaw 131071 (by decide)
  all_goals go_norm
  all_goals go_split_ands
  all_goals try exact ⟨_, _, _, _, rfl⟩
  all_goals unfold lenRaw fits Slice.size at *
  all_goals have N : (n + d.simdStreams.nacc).toInt = n.toInt + d.simdStreams.nacc.toInt := add_toInt (by omega) (by omega)
  all_goals have S := shifts (n := n + d.simdStreams.nacc) (by omega) (by omega)
  all_goals have K := mask (n := d.simdStreams.nacc) (by assumption) (by assumption)
  all_goals first
    | with_reducible assumption
    | omega
    | assumption
    | (rw [bmod_of_range (by omega) (by omega)]; omega)
    | (dsimp only; omega)
    | skip
  rw [S.2.2, S.2.1, K, N, show (32 * ((n.toInt + d.simdStreams.nacc.toInt) / 32)).toNat = 32 * ((n.toInt.toNat + d.simdStreams.nacc.toInt.toNat) / 32) by omega,
    show ((n.toInt + d.simdStreams.nacc.toInt) % 32).toNat = (n.toInt.toNat + d.simdStreams.nacc.toInt.toNat) % 32 by omega]
  exact acc_fits (by assumption) (by assumption) (by omega) (by omega) rfl
go_spec asmEncoder.putBits.correct
/-- The arithmetic of what is left. -/
macro "enc_ints" : tactic => `(tactic| (
  (try simp only [Int64.toInt_ofNat, Int64.toInt_ofNat', Int64.toInt_zero, Int64.toInt_add, Int64.toInt_sub, Int64.toInt_neg, Int64.size, Int.reducePow, Nat.reduceMod,
    Slice.toInt_len, Slice.size, Int.cast_ofNat_Int, Int.natCast_zero, Go2Lean.toNatClampNeg_eq, Int.ofNat_eq_natCast] at *) <;>
  (try simp (disch := omega) only [bmod_of_range, bmod_of_range'] at *)))

/-! ## Conditions -/
/-- The conditions of a function that changes an encoder: what a call has changed, what `options` and `counts` say, and then the arithmetic. -/
macro "enc_conds" : tactic => `(tactic| (
  all_goals go_norm
  all_goals go_split_ands
  all_goals try exact Option.some_ne_none _
  all_goals repeat (rename onlyBits _ _ => F; obtain ⟨_, _, _, _, F⟩ := F; subst F)
  all_goals repeat (rename onlyOffc _ _ => F; obtain ⟨_, _, F⟩ := F; subst F)
  all_goals simp only [options, counts, fits, lenRaw, lenOffc, Slice.size, Option.some_ne_none, not_false_eq_true, Option.getD_some] at *
  all_goals go_split_ands
  all_goals enc_ints
  all_goals try and_intros))
/-- What `conds` leaves. -/
macro "enc_done" : tactic => `(tactic| first
    | with_reducible assumption
    | omega
    | assumption
    | trivial
    | exact Nat.two_pow_pos _
    | (rw [bmod_of_range (by omega) (by omega)]; omega)
    | (intro K; have := (by assumption : _ = true → _) K; omega))
set_option maxHeartbeats 1000000 in
theorem asmEncoder.emitLiterals.correct : asmEncoder.emitLiterals.spec := by
  intro e lits
  rcases e with _ | d
  · enc_nil [asmEncoder.emitLiterals]
  simp only [asmEncoder.emitLiterals, modify_eq, get_some, bind_assoc, pure_bind]
  vcgen
  enc_conds
  all_goals enc_done
go_spec asmEncoder.emitLiterals.correct
theorem options_others {e e0 : asmEncoder} (h : options e0) (o : others e e0) (n : e0.simdStreams.nTok.toInt ≤ e.simdStreams.nTok.toInt) : options e := by
  obtain ⟨s, rfl⟩ := o
  unfold options at *; exact ⟨h.1, h.2.1, h.2.2.1, h.2.2.2.1, h.2.2.2.2.1, h.2.2.2.2.2.1, h.2.2.2.2.2.2.1, h.2.2.2.2.2.2.2.1, Int.le_trans h.2.2.2.2.2.2.2.2.1 n, h.2.2.2.2.2.2.2.2.2⟩
theorem counts.at {s : simdStreams} {m : Int64} (h : counts s m) : 0 ≤ s.pos.toInt ∧ s.nLits.toInt ≤ s.lits.data.size ∧ 0 ≤ s.nLits.toInt ∧ 0 < s.rep.toInt := by unfold counts at h; omega
theorem tabBefore.at {tab : Slice UInt8} {k p n q : Int64} (h : tabBefore tab k p n) (e : q.toInt = p.toInt + n.toInt) : tabBefore tab k q 0 := by
  intro i hi
  have := h i hi
  have z : (0 : Int64).toInt = 0 := rfl
  rw [z, e, Int.add_zero]; exact this
theorem counts.more {s : simdStreams} (h : counts s 0) : counts s 1 ∧ s.nLL.toInt ≤ s.nTok.toInt ∧ s.nEsc.toInt ≤ 2 * s.nTok.toInt := by
  have z : (0 : Int64).toInt = 0 := rfl
  have o : (1 : Int64).toInt = 1 := rfl
  unfold counts at *; rw [z] at h; rw [o]; omega
/-- What `putOffset` and `putBits` do for an operation that is not there yet. -/
theorem options_streams {e : asmEncoder} {s : simdStreams} (h : options e) (n : e.simdStreams.nTok.toInt ≤ s.nTok.toInt) : options { e with simdStreams := s } := options_others h ⟨s, rfl⟩ n
/-- A result that is not nil is an encoder. -/
theorem not_nil {e : Option asmEncoder} (h : ¬ e = none) : ∃ d, e = some d := Option.ne_none_iff_exists'.1 h
macro "enc_opens" : tactic => `(tactic| (
  all_goals go_norm
  all_goals go_split_ands
  all_goals try simp only [Option.some_ne_none, not_false_eq_true, reduceCtorEq] at *
  all_goals repeat (rename ¬ (_ : Option asmEncoder) = none => N; have M := not_nil N; clear N; obtain ⟨_, M⟩ := M; subst M)))
set_option maxHeartbeats 4000000 in
theorem asmEncoder.putOff.correct : asmEncoder.putOff.spec := by
  intro e offset
  rcases e with _ | d
  · enc_nil [asmEncoder.putOff]
  vcgen [asmEncoder.putOff]
  enc_opens
  enc_conds
  all_goals try enc_done
go_spec asmEncoder.putOff.correct
theorem twice {r : Int64} (a : 0 < r.toInt) (b : r.toInt ≤ 8388608) : (r * 2).toInt = 2 * r.toInt := by
  rw [Int64.toInt_mul, show (2 : Int64).toInt = 2 from rfl, bmod_of_range (by omega) (by omega)]; omega
/-- The first multiple of `r` from 32 is less than `r + 32`. -/
theorem multiple {r q : Int64} (a : 0 < r.toInt) (b : r.toInt ≤ 8388608) (e : q.toInt = (r.toInt + 31) / r.toInt) : r.toInt ≤ (r * q).toInt ∧ (r * q).toInt ≤ r.toInt + 31 := by
  have h1 : r.toInt * q.toInt ≤ r.toInt + 31 := by rw [e]; exact Int.mul_ediv_self_le (by omega)
  have h2 : 1 ≤ q.toInt := by rw [e]; exact Int.le_ediv_of_mul_le a (by omega)
  have h3 : r.toInt * 1 ≤ r.toInt * q.toInt := Int.mul_le_mul_of_nonneg_left h2 (by omega)
  rw [Int64.toInt_mul, bmod_of_range (by omega) (by omega)]; omega
theorem above {r : Int64} (a : 0 < r.toInt) (b : r.toInt ≤ 8388608) : ((32 + r - 1) / r).toInt = (r.toInt + 31) / r.toInt := by
  have e : (32 + r - 1).toInt = r.toInt + 31 := by
    have h : (32 + r).toInt = 32 + r.toInt := add_toInt (by rw [show (32 : Int64).toInt = 32 from rfl]; omega) (by rw [show (32 : Int64).toInt = 32 from rfl]; omega)
    rw [sub_toInt (by rw [h, show (1 : Int64).toInt = 1 from rfl]; omega) (by rw [h, show (1 : Int64).toInt = 1 from rfl]; omega), h, show (1 : Int64).toInt = 1 from rfl]; omega
  have p : 0 ≤ (r.toInt + 31) / r.toInt := Int.ediv_nonneg (by omega) (by omega)
  have q : (r.toInt + 31) / r.toInt ≤ r.toInt + 31 := Int.ediv_le_self _ (by omega)
  rw [Int64.toInt_div, e, Int.tdiv_eq_ediv_of_nonneg (by omega)]; exact bmod_of_range (by omega) (by omega)
theorem options.below {e : asmEncoder} (h : options e) : 0 ≤ e.splitBelow.toInt ∧ e.splitBelow.toInt ≤ 64 ∧ 64 ≤ e.maxOp.toInt ∧ e.maxOp.toInt ≤ 288 := by unfold options at h; omega
theorem options_goal {e : asmEncoder} {s : simdStreams} (h : options e) (n : e.simdStreams.nTok.toInt = s.nTok.toInt) : options { e with simdStreams := s } := options_streams h (by omega)
theorem cast_eq (n : Nat) : (NatCast.natCast n : Int) = (n : Int) := rfl
macro "enc_clean" : tactic => `(tactic| (
  all_goals simp only [Option.getD_some, Option.some.injEq, reduceCtorEq, not_false_eq_true, not_true_eq_false, true_and, and_true, false_and, and_false, Bool.false_eq_true, decide_false, decide_true, Bool.false_and, Bool.true_and,
    Bool.and_eq_true, Bool.or_eq_true, decide_eq_true_eq, false_implies, true_implies, Int64.lt_iff_toInt_lt, Int64.le_iff_toInt_le, ← Int64.toInt_inj, cast_eq,
    Lean.Order.meet_apply, Lean.Order.meet_prop_eq_and, Lean.Order.CompleteLattice.ofProp_apply, Lean.Order.CompleteLattice.ofProp_prop_eq,
    Std.WP.Variant.evalsTo_ofMeasure, Std.WP.Assertion.NondetFun.evalsTo_pure, Std.WP.Variant.evalsBelow_ofMeasure_nat] at *
  all_goals try subst_vars
  all_goals try simp only [Option.getD_some] at *
  all_goals go_split_ands
  all_goals try subst_vars
  all_goals try simp only [Int64.reduceToInt, Int64.toInt_zero, Int64.toInt_one, Bool.false_eq_true, false_implies, true_implies] at *
  all_goals go_split_ands))
theorem add_one {x : Int64} (a : 0 ≤ x.toInt) (b : x.toInt ≤ 1000000) : (x + 1).toInt = x.toInt + 1 := add_toInt (by rw [show (1 : Int64).toInt = 1 from rfl]; omega) (by rw [show (1 : Int64).toInt = 1 from rfl]; omega)
theorem minus {a b : Int64} (h : 0 ≤ b.toInt) (k : b.toInt ≤ a.toInt) : (a - b).toInt = a.toInt - b.toInt := by
  have := a.toInt_lt; exact sub_toInt (by omega) (by omega)
/-- What is left when the facts of the calls are not enough: open `counts`, and count. -/
macro "enc_count" : tactic => `(tactic| (
  (try simp only [counts, Slice.size, Int64.reduceToInt, Int64.toInt_zero, Int64.toInt_one] at *)
  (try simp (disch := omega) only [add_one] at *)
  omega))
macro "enc_close" : tactic => `(tactic| first
    | with_reducible assumption
    | omega
    | assumption
    | exact options_goal (by assumption) rfl
    | exact (counts.more (by assumption)).1
    | exact .inr trivial
    | exact absurd trivial (by assumption)
    | enc_count
    | (refine options_streams (by assumption) ?_; enc_count)
    | skip)
theorem options.all {e : asmEncoder} (h : options e) : e.splitLen.toNat < 2 ^ 63 ∧ 0 ≤ e.splitBelow.toInt ∧ e.splitBelow.toInt ≤ 64 ∧ 64 ≤ e.maxOp.toInt ∧ e.maxOp.toInt ≤ 288 := by unfold options at h; omega
theorem counts.all {s : simdStreams} {m : Int64} (h : counts s m) : 0 ≤ s.pos.toInt ∧ s.nLits.toInt ≤ s.lits.data.size ∧ 0 ≤ s.nLits.toInt ∧ 0 < s.rep.toInt ∧ 0 ≤ s.nTok.toInt ∧ s.nTok.toInt ≤ 32768 ∧ s.tok.data.size = 32768 := by unfold counts at h; simp only [Slice.size] at h; omega
/-- The numbers in what `options` and `counts` say, and the lengths. -/
macro "enc_know" : tactic => `(tactic| (
  try simp only [Slice.toInt_len, Slice.size, parted] at *
  repeat (rename options _ => O; have := options.all O; revert O)
  repeat (rename counts _ _ => C; have := counts.all C; revert C)
  intros))
macro "enc_finish" : tactic => `(tactic| first
    | with_reducible assumption
    | omega
    | assumption
    | (simp (disch := omega) only [add_toInt, minus] at *; omega)
    | (constructor <;> simp (disch := omega) only [add_toInt, minus] at * <;> omega)
    | (simp only [counts, options, Slice.size, Int64.reduceToInt, Int64.toInt_zero, Int64.toInt_one] at *; simp (disch := omega) only [add_one, add_toInt, minus] at *; omega)
    | skip)
/-- The repeat offset of the next operation. -/
theorem counts_rep {s : simdStreams} {m r : Int64} (h : counts s m) (p : 0 < r.toInt) : counts { s with rep := r } m := by
  unfold counts at *; dsimp only; omega
/-- Goals of `counts` for an operation that is not there yet, and what `oneLen` says. -/
macro "enc_bools" : tactic => `(tactic| first
    | exact (counts.more (by assumption)).2.1
    | exact counts_rep (by assumption) (by assumption)
    | exact (counts.more (by assumption)).2.2
    | (simp only [Bool.not_eq_eq_eq_not, Bool.not_true, Bool.not_false, Bool.not_eq_true] at *; simp_all only [true_implies, forall_const, reduceCtorEq, false_implies]; omega)
    | skip)
set_option maxHeartbeats 1000000 in
theorem asmEncoder.longSize.correct : asmEncoder.longSize.spec := by
  intro e length step
  rcases e with _ | d
  · enc_nil [asmEncoder.longSize]
  simp only [asmEncoder.longSize, modify_eq, get_some, bind_assoc, pure_bind]
  vcgen
  all_goals go_norm
  all_goals go_split_ands
  all_goals simp only [min_toInt, options] at *
  all_goals go_split_ands
  all_goals enc_ints
  all_goals omega
go_spec asmEncoder.longSize.correct
end minlz
