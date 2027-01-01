import Minlz.Simd.AVX512.EntBatch
import Minlz.Simd.AVX512.Exec
import Minlz.LinkBits
/-! The loops for blocks with a phrase book, between a batch and its copies: for each token for an entry, where it is in the book and how long it is; and which of two loops copies the batch. -/
namespace Minlz.Simd.AVX512
open Minlz.Asm Minlz.AMD64
open Minlz.Simd.Ent (Book isE)
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {Q : St → Prop} {rel f d : Bool}

/-! ### The lowest bit of a mask -/
theorem ctz_spec {v : Nat} (h : v ≠ 0) (lt : v < W64) : ctz v < 64 ∧ v.testBit (ctz v) = true ∧ ∀ i, i < ctz v → v.testBit i = false := by
  have e : (BitVec.ofNat 64 v).toNat = v := by rw [BitVec.toNat_ofNat]; exact Nat.mod_eq_of_lt lt
  have nz : BitVec.ofNat 64 v ≠ 0#64 := fun x => h (by rw [← e, x]; rfl)
  have c := ctz_link (BitVec.ofNat 64 v)
  rw [e] at c
  have a := (BitVec.ctz_lt_iff_ne_zero (x := BitVec.ofNat 64 v)).mpr nz
  have b := BitVec.getLsbD_true_ctz_of_ne_zero nz
  refine ⟨?_, ?_, fun i hi => ?_⟩
  · rw [← c]; simpa [BitVec.lt_def] using a
  · rw [c, BitVec.getLsbD, e] at b; exact b
  · have := BitVec.getLsbD_false_of_lt_ctz (x := BitVec.ofNat 64 v) (i := i) (by rw [c]; exact hi)
    rwa [BitVec.getLsbD, e] at this
/-- Without its lowest bit. -/
theorem cut_low {v : Nat} (h : v ≠ 0) (lt : v < W64) (i : Nat) : (v &&& (v - 1)).testBit i = (v.testBit i && !decide (i = ctz v)) := by
  obtain ⟨-, b, z⟩ := ctz_spec h lt
  generalize ctz v = j at *
  have m : v % 2 ^ j = 0 := Nat.eq_of_testBit_eq fun k => by
    rw [Nat.testBit_mod_two_pow, Nat.zero_testBit]
    by_cases c : k < j
    · rw [z k c, Bool.and_false]
    · rw [decide_eq_false c, Bool.false_and]
  rw [Nat.testBit_eq_decide_div_mod_eq, decide_eq_true_eq] at b
  have pos : 0 < 2 ^ j := Nat.two_pow_pos j
  obtain ⟨q, hq⟩ : ∃ q, v = 2 ^ j * (2 * q + 1) := ⟨v / 2 ^ j / 2, by
    have := Nat.div_add_mod v (2 ^ j); rw [m, Nat.add_zero] at this
    rw [show 2 * (v / 2 ^ j / 2) + 1 = v / 2 ^ j by omega, this]⟩
  have e1 : v - 1 = 2 ^ j * (2 * q) + (2 ^ j - 1) := by rw [hq, Nat.mul_add, Nat.mul_one]; omega
  have d1 : (v - 1) / 2 ^ j = 2 * q := by rw [e1, Nat.mul_add_div pos, Nat.div_eq_of_lt (by omega), Nat.add_zero]
  have d2 : v / 2 ^ j = 2 * q + 1 := by rw [hq, Nat.mul_div_cancel_left _ pos]
  rw [Nat.testBit_and]
  by_cases c : i < j
  · rw [z i c, Bool.false_and, Bool.false_and]
  · obtain ⟨t, rfl⟩ : ∃ t, i = j + t := ⟨i - j, by omega⟩
    have s : ∀ x : Nat, x.testBit (j + t) = (x / 2 ^ j).testBit t := fun x => by rw [Nat.testBit_div_two_pow, Nat.add_comm]
    rw [s v, s (v - 1), d1, d2]
    cases t with
    | zero => rw [decide_eq_true (show j + 0 = j from rfl), Nat.testBit_zero, Nat.testBit_zero, decide_eq_false (show ¬ 2 * q % 2 = 1 by omega)]; simp
    | succ t =>
      rw [decide_eq_false (show ¬ j + (t + 1) = j by omega), Nat.testBit_succ, Nat.testBit_succ, show (2 * q + 1) / 2 = q by omega, show 2 * q / 2 = q by omega]; simp

/-! ### The descriptors -/
@[reducible] def dreg (d : Bool) (s : St) (v x t : Nat) (zf cf lf : Option Bool) (a : Nat → Byte) : St := match d with
  | false => { s with si := v, r8 := x, r9 := t, zf := zf, cf := cf, lf := lf, zs := { s.zs with a := a } }
  | true => { s with r9 := v, r8 := x, r10 := t, zf := zf, cf := cf, lf := lf, zs := { s.zs with a := a } }
/-- The register with where the directory is. -/
@[reducible] def dirR : Bool → R | false => .r10 | true => .r11
theorem descloop_ok {dir n : Nat} {K : Nat → Bool} {G : Nat → Nat} {a0 : Nat → Byte} {s : St} (harr : 1168 ≤ 8 * W.arr) (hK : ∀ i, n ≤ i → K i = false) (hd : s.get (dirR d) = dir)
    (ro : ∀ i, K i = true → W.ro (dir + 4 * G i) 4 ∧ dir + 4 * G i < 281474976710656) (num : ∀ i, K i = true → le a0 (832 + 4 * i) 4 = G i)
    (next : ∀ v x t zf cf lf a, (∀ i, i < n → le a (576 + 4 * i) 4 = if K i then le s.m (dir + 4 * G i) 4 else 0) → (∀ y, ¬ (576 ≤ y ∧ y < 832) → a y = a0 y) →
      Asm.Run (ent rel f d) W Q (ent rel f d .desc) (dreg d s v x t zf cf lf a)) :
    ∀ (z lo v x t : Nat) (zf cf lf : Option Bool) (a : Nat → Byte), 64 - lo ≤ z → v ≠ 0 → v < W64 → (∀ i, v.testBit i = (decide (lo ≤ i) && K i)) →
      (∀ i, i < n → le a (576 + 4 * i) 4 = if decide (i < lo) && K i then le s.m (dir + 4 * G i) 4 else 0) → (∀ y, ¬ (576 ≤ y ∧ y < 832) → a y = a0 y) →
      Asm.Run (ent rel f d) W Q (ent rel f d .descloop) (dreg d s v x t zf cf lf a) := by
  intro z
  induction z with
  | zero =>
    intro lo v x t zf cf lf a hz nz lt hv
    obtain ⟨c1, c2, -⟩ := ctz_spec nz lt
    rw [hv, Bool.and_eq_true, decide_eq_true_eq] at c2; omega
  | succ z ih =>
    intro lo v x t zf cf lf a hz nz lt hv ha ho
    obtain ⟨c1, c2, c3⟩ := ctz_spec nz lt
    have cut := cut_low nz lt
    generalize hj : ctz v = j at c1 c2 c3 cut
    rw [hv, Bool.and_eq_true, decide_eq_true_eq] at c2
    obtain ⟨lj, kj⟩ := c2
    obtain ⟨r1, r2⟩ := ro j kj
    have jn : j < n := by
      by_cases h : j < n
      · exact h
      · rw [hK j (by omega)] at kj; cases kj
    have nj : le a (832 + 4 * j) 4 = G j := (le_congr fun i hi => ho _ (by omega)).trans (num j kj)
    have lt' : v &&& (v - 1) < W64 := Nat.lt_of_le_of_lt Nat.and_le_left lt
    have l4 := le_lt s.m (dir + 4 * G j) 4
    have hv' : ∀ i, (v &&& (v - 1)).testBit i = (decide (j + 1 ≤ i) && K i) := fun i => by
      rw [cut, hv]
      by_cases h : i < j
      · have := c3 i h; rw [hv] at this; rw [this, Bool.false_and, decide_eq_false (by omega), Bool.false_and]
      · by_cases h' : i = j
        · rw [decide_eq_true h', Bool.not_true, Bool.and_false, decide_eq_false (by omega), Bool.false_and]
        · rw [decide_eq_false h', Bool.not_false, Bool.and_true, decide_eq_true (by omega), decide_eq_true (by omega)]
    -- After this entry.
    have ha' : ∀ i, i < n → le (put a (4 * j + 576) 4 (byteOf (le s.m (dir + 4 * G j) 4))) (576 + 4 * i) 4 = if decide (i < j + 1) && K i then le s.m (dir + 4 * G i) 4 else 0 := fun i hi => by
      by_cases h : i = j
      · subst h
        rw [decide_eq_true (by omega), kj, Nat.add_comm 576, le_put]; exact Nat.mod_eq_of_lt l4
      · rw [le_congr (m' := a) (y := 576 + 4 * i) fun x hx => by simp only [put]; exact ite_eq_right (by omega), ha i hi]
        by_cases h1 : i < lo
        · rw [decide_eq_true h1, decide_eq_true (by omega)]
        · rw [decide_eq_false h1, Bool.false_and]
          by_cases h2 : i < j
          · have := c3 i h2; rw [hv, decide_eq_true (by omega), Bool.true_and] at this; rw [this, Bool.and_false]
          · rw [decide_eq_false (by omega), Bool.false_and]
    have ho' : ∀ y, ¬ (576 ≤ y ∧ y < 832) → put a (4 * j + 576) 4 (byteOf (le s.m (dir + 4 * G j) 4)) y = a0 y := fun y hy => by
      simp only [put]; rw [ite_eq_right (by omega)]; exact ho y hy
    have fin : ∀ x t cf lf, Asm.Run (ent rel f d) W Q [.jcc .ne .descloop, .jmp .desc]
        (dreg d s (v &&& (v - 1)) x t (some (decide (v &&& (v - 1) = 0))) cf lf (put a (4 * j + 576) 4 (byteOf (le s.m (dir + 4 * G j) 4)))) := by
      intro x t cf lf
      by_cases h : v &&& (v - 1) = 0
      · refine .not (by cases d <;> simp [holds, h]) (.jmp (next _ _ _ _ _ _ _ (fun i hi => ?_) ho'))
        rw [ha' i hi]
        by_cases h1 : i < j + 1
        · rw [decide_eq_true h1, Bool.true_and]
        · have := hv' i; rw [h, Nat.zero_testBit, decide_eq_true (by omega), Bool.true_and] at this
          rw [← this, Bool.and_false]
      · exact .taken (by cases d <;> simp [holds, h]) (ih (j + 1) _ _ _ _ _ _ _ (by omega) h lt' hv' ha' ho')
    revert fin
    cases d <;>
    each_goal
      intro fin
      have hd : _ = dir := hd
      dsimp only [dirR, St.get] at hd
      uc
      refine .i (show v ≠ 0 from nz) ?_
      zr_next
      rw [hj]
      refine .i (by zr_ok; omega) ?_
      zr_next
      rw [show j * 4 + 832 = 832 + 4 * j by omega, nj]
      refine .i ?_ ?_
      · run_ok; nw; rw [hd, Nat.mul_comm (G j)]; exact .inr (.inr r1)
      run_next; nw
      rw [hd, Nat.mul_comm (G j)]
      refine .i (by zr_ok; omega) ?_
      zr_next
      rw [Nat.mul_comm j]
      x1
      x1
      dsimp only [Y.next, St.set, St.get, St.fl]
      subst hd; exact fin _ _ _ _
end Minlz.Simd.AVX512
