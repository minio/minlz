import Minlz.Bits
/-! The counts of zero bits and the reversal of `Minlz.Machine` are those of Lean's `BitVec`, which Verified Garbage's models use. -/
namespace Minlz.Asm
theorem tz_eq {k v c : Nat} (h : ∀ i, i < c → v.testBit i = false) (h' : c < k → v.testBit c = true) (hc : c ≤ k) : tz k v = c := by
  induction k generalizing v c with
  | zero => simp only [tz]; omega
  | succ k ih =>
    simp only [tz]; split
    · next o =>
      cases c with
      | zero => rfl
      | succ c => have := h 0 (by omega); rw [Nat.testBit_zero] at this; simp [o] at this
    · next o =>
      cases c with
      | zero => have := h' (by omega); rw [Nat.testBit_zero] at this; simp at this; omega
      | succ c =>
        rw [ih (c := c) (fun i hi => by have := h (i + 1) (by omega); rwa [Nat.testBit_succ] at this)
          (fun hi => by have := h' (by omega); rwa [Nat.testBit_succ] at this) (by omega)]; omega
theorem ctz_link (x : BitVec 64) : x.ctz.toNat = ctz x.toNat := by
  rw [ctz, shut_eq]
  by_cases c : x = 0
  · subst c; decide +kernel
  · exact (tz_eq (fun i hi => BitVec.getLsbD_false_of_lt_ctz hi) (fun _ => BitVec.getLsbD_true_ctz_of_ne_zero c)
      (Nat.le_of_lt (by have := (BitVec.ctz_lt_iff_ne_zero (x := x)).mpr c; simpa [BitVec.lt_def] using this))).symm
theorem rev_bit (k v i : Nat) : (rev k v).testBit i = (decide (i < k) && v.testBit (k - 1 - i)) := by
  induction k generalizing v i with
  | zero => simp [rev]
  | succ k ih =>
    have := rev_lt k (v / 2)
    rw [rev, Nat.mul_comm, Nat.testBit_two_pow_mul_add _ this]
    by_cases c : i < k
    · rw [ite_eq_left c, ih]
      simp only [c, show i < k + 1 by omega, decide_true, Bool.true_and]
      rw [show k + 1 - 1 - i = k - 1 - i + 1 by omega, Nat.testBit_succ]
    · rw [ite_eq_right c]
      by_cases d : i = k
      · subst d; simp [Nat.testBit_zero]
      · have : ¬ i < k + 1 := by omega
        obtain ⟨j, hj⟩ : ∃ j, i - k = j + 1 := ⟨i - k - 1, by omega⟩
        rw [hj, Nat.testBit_succ, show v % 2 / 2 = 0 by omega]; simp [this]
theorem rbit_link (x : BitVec 64) : x.reverse.toNat = rbit x.toNat := by
  rw [rbit, shut_eq]
  refine Nat.eq_of_testBit_eq fun i => ?_
  rw [rev_bit]
  show x.reverse.getLsbD i = _
  rw [BitVec.getLsbD_reverse, BitVec.getMsbD]; rfl
theorem clz_link (x : BitVec 64) : x.clz.toNat = clz x.toNat := by
  rw [BitVec.clz_eq_reverse_ctz, ctz_link, rbit_link, ctz, clz, rbit, shut_eq, shut_eq, shut_eq]
end Minlz.Asm
