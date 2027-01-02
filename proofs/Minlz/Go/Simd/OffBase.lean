import Minlz.Quiet
import minlz_gen
/-! # How many raw bits an offset symbol has

`simdOffTab` is filled when the program starts. -/
open Go2Lean Std.WP
namespace minlz
/-- The table of offset symbols: how many raw bits each has. -/
def Bits (r : Slice UInt32) : Prop := r.data.size = 256 ∧ (∀ i : Nat, 16 ≤ i → i ≤ 175 → (r.data[i]!).toNat / 16777216 = (i + 16) / 8 - 3) ∧ ∀ i : Nat, i < 256 → (i < 16 ∨ 175 < i) → (r.data[i]!).toNat < 16777216
/-- One more entry of the table. -/
theorem upd {r t : Slice UInt32} {s : Int64} {v : UInt32} (h : ∀ k : Nat, r.data[k]! = if k = s.toInt.toNat then v else t.data[k]!) (s0 : 0 ≤ s.toInt)
    (h1 : ∀ i : Int, ((0 ≤ i ∧ i < s.toInt) ∧ 16 ≤ i) ∧ i ≤ 175 → ((t.data[i.toNat]!).toNat : Int) / 16777216 = (i + 16).tdiv 8 - 3)
    (h2 : ∀ i : Int, (0 ≤ i ∧ i < s.toInt) ∧ (i < 16 ∨ 175 < i) → ((t.data[i.toNat]!).toNat : Int) < 16777216)
    (v1 : 16 ≤ s.toInt → s.toInt ≤ 175 → (v.toNat : Int) / 16777216 = (s.toInt + 16) / 8 - 3) (v2 : s.toInt < 16 ∨ 175 < s.toInt → (v.toNat : Int) < 16777216) :
    ∀ x : Int, 0 ≤ x → x < s.toInt + 1 → (16 ≤ x → x ≤ 175 → ((r.data[x.toNat]!).toNat : Int) / 16777216 = (x + 16) / 8 - 3) ∧ (x < 16 ∨ 175 < x → ((r.data[x.toNat]!).toNat : Int) < 16777216) := by
  intro x x0 x1; rw [h]; by_cases e : x = s.toInt
  · subst e; rw [ite_eq_left rfl]; exact ⟨v1, v2⟩
  · rw [ite_eq_right (by omega)]
    exact ⟨fun a b => (h1 x ⟨⟨⟨x0, by omega⟩, a⟩, b⟩).trans (by rw [Int.tdiv_eq_ediv_of_nonneg (by omega)]), fun a => h2 x ⟨⟨x0, by omega⟩, a⟩⟩
theorem small {s : Int64} (a : 0 ≤ s.toInt) (b : s.toInt < 16) : ((conv s : UInt32).toNat : Int) = s.toInt := by
  show ((UInt32.ofInt s.toInt).toNat : Int) = _; simp [UInt32.ofInt]; omega
set_option maxRecDepth 100000 in
theorem off_entry : ∀ k : Nat, k < 176 → 16 ≤ k → let s := Int64.ofNat k; let b := (((s + 16) >>> 3).toInt - 3).bmod (2 ^ 64); 0 ≤ b ∧
    ((((if b.toNat < 32 then (conv (8 + (s + 16 &&& 7)) : UInt32) <<< UInt32.ofNat b.toNat else 0) ||| (conv ((s + 16) >>> 3 - 3) : UInt32) <<< 24).toNat : Nat) : Int) / 16777216 = ((k : Int) + 16) / 8 - 3 := by decide
theorem off_entry' {s : Int64} (a : 16 ≤ s.toInt) (b : s.toInt ≤ 175) : let b := (((s + 16) >>> 3).toInt - 3).bmod (2 ^ 64); 0 ≤ b ∧
    ((((if b.toNat < 32 then (conv (8 + (s + 16 &&& 7)) : UInt32) <<< UInt32.ofNat b.toNat else 0) ||| (conv ((s + 16) >>> 3 - 3) : UInt32) <<< 24).toNat : Nat) : Int) / 16777216 = (s.toInt + 16) / 8 - 3 := by
  have e : s = Int64.ofNat s.toInt.toNat := Int64.toInt_inj.1 (by rw [Int64.toInt_ofNat_of_lt (by omega)]; omega)
  have := off_entry s.toInt.toNat (by omega) (by omega)
  rw [← e, Int.toNat_of_nonneg (by omega)] at this
  exact this
theorem one_lt : (((1 : UInt32).toNat : Nat) : Int) < 16777216 := by decide
set_option hygiene false in
/-- The goals of the loop that fills the table. -/
macro "off_table" : tactic => `(tactic| (
  all_goals go_norm
  all_goals go_split_ands
  all_goals try omega
  case vc7 h1 h2 _ =>
    refine ⟨by omega, fun i a b => ?_, fun i a b => ?_⟩
    · have := h1 i ⟨⟨⟨by omega, by omega⟩, by omega⟩, by omega⟩; rw [Int.tdiv_eq_ediv_of_nonneg (by omega), Int.toNat_natCast] at this; omega
    · have := h2 i ⟨⟨by omega, by omega⟩, by omega⟩; rw [Int.toNat_natCast] at this; omega
  case vc26 => exact (off_entry' (by omega) (by omega)).1
  all_goals rename_i h1 h2
  all_goals first
    | (have U := upd (by assumption) (by assumption) h1 h2 (fun a b => by first | omega | exact (off_entry' a b).2)
        (fun a => by first | (have := small ‹0 ≤ s.toInt› (by omega); omega) | exact one_lt)
       first
       | (refine (U _ ?_ ?_).1 ?_ ?_ <;> assumption)
       | (refine (U _ ?_ ?_).2 ?_ <;> assumption))
    | (refine (h1 _ ⟨⟨⟨by omega, by omega⟩, by omega⟩, by omega⟩).trans ?_; rw [Int.tdiv_eq_ediv_of_nonneg (by omega)])
    | exact h2 _ ⟨⟨by omega, by omega⟩, by omega⟩))
theorem zeros_size : (Slice.ofList (List.replicate 256 (0 : UInt32))).data.size = 256 := by
  show (List.replicate 256 (0 : UInt32)).toArray.size = 256; rw [List.size_toArray, List.length_replicate]
end minlz
