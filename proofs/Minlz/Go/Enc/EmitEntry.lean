import Minlz.Go.Enc.Long
/-! # `emitEntryLits`: an entry of a phrase book, with literals before it -/
open Go2Lean Std.WP
namespace minlz
set_option maxHeartbeats 4000000 in
theorem asmEncoder.putLL.correct : asmEncoder.putLL.spec := by
  intro e ll
  rcases e with _ | d
  · enc_nil [asmEncoder.putLL]
  simp only [asmEncoder.putLL, modify_eq, get_some, bind_assoc, pure_bind]
  vcgen
  each_goal
    all_goals have R := and_range d.simdStreams.nLL 32767 (by decide)
    all_goals have Q := and_range d.simdStreams.nEsc 65535 (by decide)
    all_goals have M : (min ll 1).toInt = min ll.toInt 1 := min_toInt ..
    enc_conds
    all_goals try enc_done
go_spec asmEncoder.putLL.correct
/-- An entry takes as many bits as its number plus 1 has after the first one, 16 at most. -/
theorem entry_bits {i : Int64} {n : Nat} (n16 : n < 16) (i0 : 0 ≤ i.toInt) (i1 : i.toInt < 65535) (l : ((2 ^ n : Nat) : Int) ≤ i.toInt + 1) (u : i.toInt + 1 < 2 * ((2 ^ n : Nat) : Int)) :
    (conv ((i + 1) - (if n < 64 then (1 : Int64) <<< Int64.ofNat n else 0)) : UInt64).toNat < 2 ^ n := by
  rw [ite_eq_left (by omega)]
  have K : ((1 : Int64) <<< Int64.ofNat n).toInt = ((2 ^ n : Nat) : Int) := (by decide : ∀ b : Nat, b < 16 → ((1 : Int64) <<< Int64.ofNat b).toInt = ((2 ^ b : Nat) : Int)) n n16
  have r : 2 ^ n ≤ 2 ^ 16 := Nat.pow_le_pow_right (by decide) (by omega)
  have a : (i + 1).toInt = i.toInt + 1 := add_one i0 (by omega)
  have s : ((i + 1) - (1 : Int64) <<< Int64.ofNat n).toInt = i.toInt + 1 - ((2 ^ n : Nat) : Int) := by rw [sub_toInt (by omega) (by omega), a, K]
  generalize (i + 1) - (1 : Int64) <<< Int64.ofNat n = z at *
  generalize 2 ^ n = w at *
  show (UInt64.ofInt z.toInt).toNat < _
  simp [UInt64.ofInt]; omega
theorem len8_pow : ∀ i : Nat, i < 256 → 0 < i → 2 ^ ((Bits.len8tab.data[i]!).toNat - 1) ≤ i ∧ i < 2 * 2 ^ ((Bits.len8tab.data[i]!).toNat - 1) ∧ 1 ≤ (Bits.len8tab.data[i]!).toNat ∧ (Bits.len8tab.data[i]!).toNat ≤ 8 := by decide +kernel
/-- `n` is one more than the number of the first bit of `x`, which has 16 at most. -/
def oneMore (n : Int64) (x : UInt64) : Prop := ∃ k : Nat, k < 16 ∧ n.toInt = (k : Int) + 1 ∧ 2 ^ k ≤ x.toNat ∧ x.toNat < 2 * 2 ^ k
theorem len_entry (x : UInt64) : ⦃ 1 ≤ x.toNat ∧ x.toNat < 2 ^ 16 ⦄ Bits.Len x ⦃ fun n => oneMore n x ⦄ := by
  vcgen [Bits.Len, Bits.Len64]
  each_goal
    all_goals try unfold oneMore
    all_goals go_norm
    all_goals have L := fun e : Nat => len8_pow ((e % 256 : Nat) : Int).toNat (by omega)
    all_goals first
      | omega
      | (have P := L (x.toNat / 2 ^ 8) (by omega)
         generalize (Bits.len8tab.data[((x.toNat / 2 ^ 8 % 256 : Nat) : Int).toNat]!).toNat = t at *
         refine ⟨8 + (t - 1), by omega, by omega, ?_⟩
         rw [Nat.pow_add]; omega)
      | (have P := L x.toNat (by omega)
         generalize (Bits.len8tab.data[((x.toNat % 256 : Nat) : Int).toNat]!).toNat = t at *
         exact ⟨t - 1, by omega, by omega, by omega⟩)
theorem oneMore.first {n : Int64} {x : UInt64} (h : oneMore n x) : ∃ k : Nat, k < 16 ∧ (n - 1).toInt = k ∧ 2 ^ k ≤ x.toNat ∧ x.toNat < 2 * 2 ^ k := by
  obtain ⟨k, k16, e, l, u⟩ := h
  have o : (1 : Int64).toInt = 1 := rfl
  exact ⟨k, k16, by rw [sub_toInt (by omega) (by omega), e, o]; omega, l, u⟩
theorem idx_toNat {i : Int64} (i0 : 0 ≤ i.toInt) (i1 : i.toInt < 65535) : ((conv (i + 1) : UInt64).toNat : Int) = i.toInt + 1 := by
  have a : (i + 1).toInt = i.toInt + 1 := add_one i0 (by omega)
  show ((UInt64.ofInt (i + 1).toInt).toNat : Int) = _
  rw [a]; simp [UInt64.ofInt]; omega
set_option maxHeartbeats 4000000 in
theorem asmEncoder.putEntry.correct : asmEncoder.putEntry.spec := by
  intro e t idx length
  rcases e with _ | d
  · vcgen [asmEncoder.putEntry, len_entry] <;> simp_all
  simp only [asmEncoder.putEntry, modify_eq, get_some, bind_assoc, pure_bind]
  vcgen [len_entry]
  each_goal
    all_goals have I := idx_toNat (i := idx) (by omega) (by omega)
    all_goals have R := and_range d.simdStreams.nTok 32767 (by decide)
    all_goals try (rename oneMore _ _ => O; obtain ⟨k, k16, B, kl, ku⟩ := O.first)
    all_goals first
      | omega
      | (unfold fits; rw [B, Int.toNat_natCast]; exact entry_bits k16 (by omega) (by omega) (by omega) (by omega))
      | skip
    enc_conds
    all_goals enc_done
go_spec asmEncoder.putEntry.correct
set_option maxHeartbeats 4000000 in
theorem asmEncoder.entryLits.correct : asmEncoder.entryLits.spec := by
  intro e lits
  rcases e with _ | d
  · enc_nil [asmEncoder.entryLits]
  simp only [asmEncoder.entryLits, modify_eq, get_some, bind_assoc, pure_bind]
  vcgen
  each_goal
    enc_opens
    enc_conds
    all_goals enc_done
go_spec asmEncoder.entryLits.correct
theorem counts.raw {s : simdStreams} (h : counts s 0) : 8 * s.nRaw.toInt + s.nacc.toInt ≤ 20 * s.nTok.toInt + 32 := by
  have z : (0 : Int64).toInt = 0 := rfl
  unfold counts at h; rw [z] at h; omega
set_option maxHeartbeats 16000000 in
theorem asmEncoder.emitEntryLits.correct : asmEncoder.emitEntryLits.spec := by
  intro e lits idx length
  rcases e with _ | d
  · enc_nil [asmEncoder.emitEntryLits]
  simp only [asmEncoder.emitEntryLits, modify_eq, get_some, bind_assoc, pure_bind]
  vcgen
  each_goal
    enc_clean
    enc_opens
    all_goals try enc_clean
    all_goals first
      | with_reducible assumption
      | omega
      | assumption
      | exact options_goal (by assumption) rfl
      | exact (counts.more (by assumption)).1
      | exact .inr trivial
      | exact absurd trivial (by assumption)
      | skip
    all_goals enc_know
    all_goals enc_finish
    all_goals enc_bools
    all_goals first
      | (simp only [Bool.not_eq_false', decide_eq_true_eq] at *; omega)
      | (repeat (rename counts _ 0 => C; have := C.raw; clear C)
         omega)
go_spec asmEncoder.emitEntryLits.correct
end minlz
