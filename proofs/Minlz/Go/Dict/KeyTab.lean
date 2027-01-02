import Minlz.Go.Simd.Ints
import Minlz.Go.Book
/-! # The tables of a phrase book

`keyTabCopy` has what `keyTab` does: each table that it makes, or finds, has `1 << bits` entries. -/
open Go2Lean Std.WP
namespace minlz
/-- Where the table for a hash of `hash` bytes and `bits` bits is. -/
theorem key_place {hash bits : UInt8} (h4 : 4 ≤ hash.toNat) (h8 : hash.toNat ≤ 8) (b8 : 8 ≤ bits.toNat) (b17 : bits.toNat ≤ 17) :
    ∃ i j : Nat, i < 5 ∧ j < 10 ∧ (conv (hash - 4) : Int64).toInt = (i : Int) ∧ (conv (bits - 8) : Int64).toInt = (j : Int) ∧ slots bits = 2 ^ (j + 8) := by
  refine ⟨hash.toNat - 4, bits.toNat - 8, by omega, by omega, ?_, ?_, ?_⟩
  · rw [conv8, UInt8.toNat_sub_of_le _ _ (UInt8.le_iff_toNat_le.2 (show (4 : UInt8).toNat ≤ _ from h4))]; rfl
  · rw [conv8, UInt8.toNat_sub_of_le _ _ (UInt8.le_iff_toNat_le.2 (show (8 : UInt8).toNat ≤ _ from b8))]; rfl
  · rw [Nat.sub_add_cancel b8]; rfl
/-- The tables, and that the one for `i` and `j` is there: `keyedOk` once it has been made. -/
def Tabs (k : Slice (Slice phraseKeyed)) : Prop :=
  k.data.size = 5 ∧ ∀ h : Nat, h < 5 → (k.data[h]!).data.size = 10 ∧ ∀ b : Nat, b < 10 → ((k.data[h]!).data[b]!).once.done = true → (((k.data[h]!).data[b]!).t.t.data.size : Int) = 2 ^ (b + 8)
theorem Tabs.put {k k' : Slice (Slice phraseKeyed)} {r : Slice phraseKeyed} {z : phraseKeyed} {i j : Nat} (K : Tabs k) (hi : i < 5)
    (h1 : r.data.size = (k.data[i]!).data.size ∧ ∀ b : Nat, r.data[b]! = if b = j then z else (k.data[i]!).data[b]!)
    (h2 : k'.data.size = k.data.size ∧ ∀ h : Nat, k'.data[h]! = if h = i then r else k.data[h]!) (n : (z.t.t.data.size : Int) = 2 ^ (j + 8)) :
    Tabs k' ∧ (k'.data[i]!).data[j]! = z ∧ (((k'.data[i]!).data[j]!).t.t.data.size : Int) = 2 ^ (j + 8) := by
  have e : (k'.data[i]!).data[j]! = z := by rw [h2.2, ite_eq_left rfl, h1.2, ite_eq_left rfl]
  refine ⟨⟨h2.1.trans K.1, fun h hh => ?_⟩, e, by rw [e]; exact n⟩
  rw [h2.2]; split
  · refine ⟨h1.1.trans (K.2 i hi).1, fun b hb => ?_⟩
    rw [h1.2]; split
    · rename_i e; rw [e]; exact fun _ => n
    · exact (K.2 i hi).2 b hb
  · exact K.2 h hh
/-- What `Tabs.put` gives closes the goal. -/
macro "tabs_ok" A:ident hi:ident : tactic => `(tactic| first
  | exact Int.ofNat_lt.2 (by rw [($A).1.1]; exact $hi)
  | exact Int.ofNat_lt.2 (by rw [(($A).1.2 _ $hi).1]; assumption)
  | exact ⟨_, rfl, ($A).1⟩
  | (go_norm; exact ($A).2.2))
theorem dictPhrases.keyTabCopy.correct : dictPhrases.keyTabCopy.spec := by
  intro p hash bits
  vcgen [dictPhrases.keyTabCopy]
  all_goals
    obtain ⟨⟨⟨⟨⟨⟨d, rfl, K⟩, B⟩, h4⟩, h8⟩, b8⟩, b17⟩ := ‹(((((keyedOk p) ∧ _) ∧ _) ∧ _) ∧ _) ∧ _›
    obtain ⟨i, j, hi, hj, I, J, S⟩ := key_place (Int.ofNat_le.1 h4) (Int.ofNat_le.1 h8) (Int.ofNat_le.1 b8) (Int.ofNat_le.1 b17)
    have K : Tabs d.keyed := K
    have L := K.2 i hi
    simp only [I, J, S, Int.toNat_natCast, Option.some.injEq] at *
    subst_vars
    first
    | omega
    | assumption
    | exact Option.some_ne_none _
    | exact Int.ofNat_lt.2 (by rw [K.1]; exact hi)
    | exact Int.ofNat_lt.2 (by rw [L.1]; exact hj)
    | exact .inr ⟨_, rfl⟩
    | skip
  all_goals simp (config := { zetaDelta := true }) only [Option.some.injEq] at *
  all_goals (subst_vars; try dsimp only at *)
  -- The table is new, or it was there and has the size already. Then only the flag changes.
  all_goals first
  | (have A := K.put (j := j) hi (by assumption) (by assumption) (by assumption)
     first
     | tabs_ok A hi
     | (have C := A.1.put (j := j) hi (by assumption) (by assumption) (by exact A.2.2); tabs_ok C hi))
  | (have N := L.2 j hj (by
       have f : ¬ fresh _ := fun f => ‹¬ _ = true› (Iff.mpr ‹_ = true ↔ fresh _› f)
       simpa [fresh] using f)
     have C := K.put (j := j) hi (by assumption) (by assumption) (by exact N)
     tabs_ok C hi)
end minlz
