import Minlz.Bits
import Minlz.Huffman.Env
import Minlz.Spec.HuffmanEncode
/-! The Huffman encoder: the ranks of bytes, and the largest of them, for any architecture. -/
namespace Minlz.Huffman.Gather
open Minlz.Asm
variable {D S T n k : Nat} {m0 : Nat → Byte}

/-- What a function that ranks bytes is given: `n` bytes at `S` and a table of 256 at `T`, which are apart from the ranks at `D`. -/
structure In (W : World) (D S T n : Nat) : Prop where
  arg : W.args 0 = D ∧ W.args 1 = S ∧ W.args 2 = n ∧ W.args 3 = T
  dst : W.lo = D ∧ W.hi = D + n
  top : D + n < 281474976710656 ∧ S + n < 281474976710656 ∧ T + 256 < 281474976710656
  src : ∀ a w, S ≤ a → a + w ≤ S + n → W.ro a w
  tab : ∀ a w, T ≤ a → a + w ≤ T + 256 → W.ro a w
  apart : (S + n ≤ D ∨ D + n ≤ S) ∧ (T + 256 ≤ D ∨ D + n ≤ T)
  pos : 0 < n
/-- The rank of byte `i`. -/
def rank (m0 : Nat → Byte) (S T i : Nat) : Byte := m0 (T + (m0 (S + i)).toNat)
/-- What it leaves. -/
abbrev Left (D S T n : Nat) (m0 m : Nat → Byte) (rt : Nat) : Prop :=
  Ranked (fun i => m0 (T + i)) (fun i => m0 (S + i)) n (fun i => m (D + i)) (rt % 256)

/-- The largest of the `n` ranks `r` is in the first `w` places of `X`, and all that is in `X` is one of them, or 0. -/
structure Best (r : Nat → Byte) (n z : Nat) (X : Nat → Byte) (w : Nat) : Prop where
  up : ∀ i, i < n → ∃ j, j < w ∧ (r i).toNat ≤ (X j).toNat
  one : ∀ j, j < z → X j = 0 ∨ ∃ i, i < n ∧ r i = X j
/-- The larger one of each two, `w` places apart. -/
theorem Best.half {r X X' : Nat → Byte} {z w w2 : Nat} (h : Best r n z X w2) (e2 : w2 = 2 * w) (hw : w2 ≤ z) (e : ∀ j, j < w → X' j = if (X (j + w)).toNat < (X j).toNat then X j else X (j + w))
    (o : ∀ j, j < z → X' j = 0 ∨ ∃ i, i < z ∧ X' j = X i) : Best r n z X' w := by
  subst e2
  refine ⟨fun i hi => ?_, fun j hj => ?_⟩
  · obtain ⟨j, h1, h2⟩ := h.up i hi
    by_cases c : j < w
    · refine ⟨j, c, ?_⟩; rw [e j c]; split <;> omega
    · refine ⟨j - w, by omega, ?_⟩; rw [e _ (by omega), show j - w + w = j by omega]; split <;> omega
  · rcases o j hj with q | ⟨i, h1, q⟩
    · exact .inl q
    · rw [q]; exact h.one i h1
/-- `d` more ranks, of which each is at most one of the first `w` places. -/
theorem Best.more {r X Y : Nat → Byte} {c d z w : Nat} (h : Best r c z X w) (hw : w ≤ z) (up : ∀ i, c ≤ i → i < c + d → ∃ j, j < w ∧ (r i).toNat ≤ (Y j).toNat) (mono : ∀ j, j < w → (X j).toNat ≤ (Y j).toNat)
    (one : ∀ j, j < z → Y j = X j ∨ ∃ i, i < c + d ∧ r i = Y j) : Best r (c + d) z Y w := by
  refine ⟨fun i hi => ?_, fun j hj => ?_⟩
  · by_cases q : i < c
    · obtain ⟨j, h1, h2⟩ := h.up i q; exact ⟨j, h1, Nat.le_trans h2 (mono j h1)⟩
    · exact up i (by omega) hi
  · rcases one j hj with q | q
    · rw [q]; exact (h.one j hj).imp_right fun ⟨i, h1, h2⟩ => ⟨i, by omega, h2⟩
    · exact .inr q
theorem low_res {rt v : Nat} (h : v < 256) : lower 1 rt (v % 256) % 256 = v := by
  have := lower_mod (w := 1) (d := rt) (v := v % 256) (by omega); rw [show 256 ^ 1 = 256 from rfl] at this; omega
/-- The end: the ranks are at `D`, and the result is the largest of them. -/
theorem Best.left {m X : Nat → Byte} {z rt : Nat} (h : Best (rank m0 S T) n z X 1) (hz : 0 < z) (st : m = put m0 D n (rank m0 S T)) (e : rt % 256 = (X 0).toNat) : Left D S T n m0 m rt := by
  have a : ∀ i, i < n → m (D + i) = rank m0 S T i := fun i hi => by rw [st, put, ite_eq_left (by omega), Nat.add_sub_cancel_left]
  refine ⟨fun i hi => a i hi, fun i hi => ?_, ?_⟩
  · rw [a i hi, e]
    obtain ⟨j, h1, h2⟩ := h.up i hi
    obtain rfl : j = 0 := by omega
    exact h2
  · rw [e]
    rcases h.one 0 hz with q | ⟨i, h1, h2⟩
    · left; rw [q]; rfl
    · right; refine ⟨i, h1, ?_⟩; rw [a i h1, h2]
end Minlz.Huffman.Gather
