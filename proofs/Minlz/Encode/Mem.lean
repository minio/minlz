import Minlz.Encode.Spec
import Minlz.Encode.Routines
/-! What the routines that write operations leave in memory. -/
namespace Minlz.Encode
open Minlz.Asm
open Minlz.Decode (Bytes getD_app)
variable {W : World} {m m' m'' : Nat → Byte} {a b w x D : Nat} {v : Nat → Byte} {cs ds : Bytes}

/-- The bytes `cs` are at `a`. -/
def Has (m : Nat → Byte) (a : Nat) (cs : Bytes) : Prop := ∀ j, j < cs.length → m (a + j) = cs.getD j 0
theorem bytesOf_length (w x : Nat) : (bytesOf w x).length = w := by
  induction w generalizing x with
  | zero => rfl
  | succ w ih => simp [bytesOf, ih]
theorem bytesOf_getD {j : Nat} (h : j < w) : (bytesOf w x).getD j 0 = byteOf x j := by
  induction w generalizing j x with
  | zero => omega
  | succ w ih =>
    cases j with
    | zero => simp [bytesOf, byteOf]
    | succ j =>
      have := ih (x := x / 256) (j := j) (by omega)
      simp only [bytesOf, List.getD_cons_succ, this, byteOf, Nat.div_div_eq_div_mul, Nat.pow_succ, Nat.mul_comm]
theorem byteOf_congr {x y w j : Nat} (h : x % 256 ^ w = y % 256 ^ w) (hj : j < w) : byteOf x j = byteOf y j := by
  rw [← byte_low (v := x) hj, h, byte_low hj]
/-- A store of a register, of whose bytes the first `w` matter. -/
theorem Has.store {w' y : Nat} (h : w ≤ w') (e : x % 256 ^ w = y % 256 ^ w) : Has (put m a w' (byteOf x)) a (bytesOf w y) := by
  intro j hj
  rw [bytesOf_length] at hj
  simp only [put]; rw [ite_eq_left (by omega), bytesOf_getD hj, Nat.add_sub_cancel_left, byteOf_congr e hj]
theorem Has.skip (h : Has m b cs) (d : b + cs.length ≤ a ∨ a + w ≤ b) : Has (put m a w v) b cs := by
  intro j hj; simp only [put]; rw [ite_eq_right (by omega)]; exact h j hj
theorem Has.app (h : Has m a cs) (h' : Has m (a + cs.length) ds) : Has m a (cs ++ ds) := by
  intro j hj
  rw [getD_app]; split
  · next c => exact h j c
  · next c =>
    simp only [List.length_append] at hj
    rw [← h' (j - cs.length) (by omega)]; congr 1; omega
theorem Has.nil : Has m a [] := fun j hj => by simp at hj
theorem Has.of (h : Has m a cs) (e : ∀ i, a ≤ i → i < a + cs.length → m' i = m i) : Has m' a cs :=
  fun j hj => (e _ (by omega) (by omega)).trans (h j hj)

/-- `m'` is `m` but for the bytes `cs` at `D`, and what follows them in `dst`. -/
structure Wrote (W : World) (m m' : Nat → Byte) (D : Nat) (cs : Bytes) : Prop where
  new : Has m' D cs
  same : ∀ i, ¬ (D ≤ i ∧ i < W.hi) → m' i = m i
theorem Wrote.app (h : Wrote W m m' D cs) (h' : Wrote W m' m'' (D + cs.length) ds) (hd : D + cs.length ≤ W.hi) : Wrote W m m'' D (cs ++ ds) :=
  ⟨(h.new.of fun i _ h2 => h'.same i (by omega)).app h'.new, fun i hi => (h'.same i (by omega)).trans (h.same i hi)⟩

/-! ### The operations in numbers -/
theorem tag_bytes (v : Nat) (q : Bytes) : tag v :: q = bytesOf 1 v ++ q := rfl
macro "len_cases" : tactic => `(tactic|
  (simp only [litB, repB, c2B, lenV, lenX, width, tag_bytes]
   repeat first | rw [ite_eq_left (by omega)] | rw [ite_eq_right (by omega)]
   try simp only [List.append_nil]))
theorem litB_1 {n : Nat} (h : n < 30) : litB n = bytesOf 1 (8 * (n - 1)) := by len_cases
theorem litB_2 {n : Nat} (h : 30 ≤ n) (h' : n < 286) : litB n = bytesOf 1 232 ++ bytesOf 1 (n - 30) := by len_cases
theorem litB_3 {n : Nat} (h : 286 ≤ n) (h' : n < 65566) : litB n = bytesOf 1 240 ++ bytesOf 2 (n - 30) := by len_cases
theorem litB_4 {n : Nat} (h : 65566 ≤ n) : litB n = bytesOf 1 248 ++ bytesOf 3 (n - 30) := by len_cases
theorem bytesOf_3 (x : Nat) : bytesOf 3 x = bytesOf 2 x ++ bytesOf 1 (x / 65536) := by
  simp only [bytesOf, List.cons_append, List.nil_append, Nat.div_div_eq_div_mul]
/-- The same where the last byte is stored on its own. -/
theorem litB_4' {n : Nat} (h : 65566 ≤ n) : litB n = bytesOf 1 248 ++ (bytesOf 2 (n - 30) ++ bytesOf 1 ((n - 30) / 65536)) := by
  rw [litB_4 h, bytesOf_3]
theorem repB_1 {n : Nat} (h : n < 30) : repB n = bytesOf 1 (8 * (n - 1) + 4) := by len_cases
theorem repB_2 {n : Nat} (h : 30 ≤ n) (h' : n < 286) : repB n = bytesOf 1 236 ++ bytesOf 1 (n - 30) := by len_cases
theorem repB_3 {n : Nat} (h : 286 ≤ n) (h' : n < 65566) : repB n = bytesOf 1 244 ++ bytesOf 2 (n - 30) := by len_cases
theorem repB_4 {n : Nat} (h : 65566 ≤ n) : repB n = bytesOf 1 252 ++ bytesOf 3 (n - 30) := by len_cases
theorem c2B_1 {off n : Nat} (h : n < 65) : c2B off n = bytesOf 1 (4 * (n - 4) + 2) ++ bytesOf 2 (off - 64) := by len_cases
theorem c2B_2 {off n : Nat} (h : 65 ≤ n) (h' : n < 320) : c2B off n = bytesOf 1 246 ++ (bytesOf 2 (off - 64) ++ bytesOf 1 (n - 64)) := by len_cases
theorem c2B_3 {off n : Nat} (h : 320 ≤ n) (h' : n < 65600) : c2B off n = bytesOf 1 250 ++ (bytesOf 2 (off - 64) ++ bytesOf 2 (n - 64)) := by len_cases
theorem c2B_4 {off n : Nat} (h : 65600 ≤ n) : c2B off n = bytesOf 1 254 ++ (bytesOf 2 (off - 64) ++ bytesOf 3 (n - 64)) := by len_cases
theorem c1B_1 {off n : Nat} (o : 0 < off) (o' : off ≤ 1024) (h0 : 4 ≤ n) (h : n < 19) : c1B off n = bytesOf 2 ((off - 1) * 64 + 4 * (n - 4) + 1) := by
  simp only [c1B, h, ite_true, tag, bytesOf]
  congr 1
  · apply BitVec.eq_of_toNat_eq; simp only [BitVec.toNat_ofNat]; omega
  · congr 2; omega
theorem c1B_2 {off n : Nat} (o : 0 < off) (o' : off ≤ 1024) (h : 19 ≤ n) : c1B off n = bytesOf 2 ((off - 1) * 64 + 61) ++ bytesOf 1 (n - 18) := by
  have : ¬ n < 19 := by omega
  simp only [c1B, this, ite_false, tag, bytesOf, List.cons_append, List.nil_append]
  congr 1
  · apply BitVec.eq_of_toNat_eq; simp only [BitVec.toNat_ofNat]; omega
  · congr 2; omega

theorem lower1 {d v : Nat} : lower 1 d v % 256 = v % 256 := by unfold lower; omega

/-! ### Tactics -/
/-- The stores between two states: `Wrote`, where what is written is some `bytesOf` in order. -/
macro "same_mem" : tactic => `(tactic| (intro i hi; dsimp only; simp only [put]; (repeat rw [ite_eq_right (by omega)])))
/-- One of the stores left these bytes. -/
macro "has" : tactic => `(tactic|
  (try simp only [bytesOf_length]
   repeat' first
     | (refine Has.store (by decide) ?_; (try simp only [Nat.reducePow, lower1]) <;> omega)
     | (refine Has.skip ?_ (by simp only [bytesOf_length]; omega))))
end Minlz.Encode
