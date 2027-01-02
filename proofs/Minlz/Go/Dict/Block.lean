import Minlz.Go.Dict.Setup
/-! # The tables for one block with a dictionary

`dictSetupFor` says how a block gets its tables. `dictTable` makes those of setup A, which hold the content, and `dictBWords` those of setup B, which start empty. -/
open Go2Lean Std.WP
namespace minlz
go_spec dictClass.masterBytes.correct
go_spec dictClass.prepareBytes.correct
/-! ## Which tables -/
theorem atLevel_iff {level l : Int64} (h : 0 ≤ l.toInt) (k : l.toInt ≤ 9) : atLevel level l ↔ level = l ∨ level = l + 256 := by
  have e : (l + 256).toInt = l.toInt + 256 := by rw [Int64.toInt_add, show (256 : Int64).toInt = 256 from rfl, Int.bmod_eq_of_le (by omega) (by omega)]
  unfold atLevel; rw [← e, Int64.toInt_inj]
theorem dictBMaxFor.correct : dictBMaxFor.spec := by
  intro level
  vcgen [dictBMaxFor]
  all_goals first
    | rfl
    | (exfalso
       first | revert ‹level = _› | revert ‹level = _ ∨ level = _›
       rcases (atLevel_iff (l := 4) (by decide) (by decide)).1 ‹atLevel level 4› with h | h <;> (subst h; decide))
go_spec dictBMaxFor.correct
theorem dictSetupFor.correct : dictSetupFor.spec := by
  intro level n
  vcgen [dictSetupFor]
  all_goals go_split_ands
  all_goals simp only [atLevel_iff (l := 4) (by decide) (by decide), atLevel_iff (l := 5) (by decide) (by decide), atLevel_iff (l := 6) (by decide) (by decide)] at *
  all_goals first
    | decide
    | exact absurd rfl ‹¬dictSetup = 0›
    | exact absurd ‹(decide (dictSetup = 4) && _) = true› (by simp [dictSetup])
    | (exfalso
       have q := ‹_ → (_ : Int64).toInt = -1› ‹level = 4 ∨ level = 4 + 256›
       have w := ‹(hasB && decide _) = true›
       simp only [hasB, Bool.and_eq_true, decide_eq_true_eq, Int64.le_iff_toInt_le, q] at w
       exact absurd w.1.1 (by decide))
    | (exfalso
       first | revert ‹level = 8 ∨ level = 9› | revert ‹¬(¬level = 3 ∧ ¬level = 7)›
       rcases ‹((level = 4 ∨ _) ∨ _) ∨ _› with ((h | h) | h | h) | h | h <;> (subst h; decide))
go_spec dictSetupFor.correct
theorem dictBClassOf.correct : dictBClassOf.spec := by
  intro n
  vcgen [dictBClassOf]
  all_goals decide
go_spec dictBClassOf.correct
/-! ## Setup A -/
/-- The tables of a class are those of the parser that takes the class. -/
theorem loaded_of {c : Int64} {cl : Option dictClass} {t : Slice UInt8} {n : Int64} (C : classed c cl) (S : sized cl t) (P : placed cl t n) : loaded c t n := by
  obtain ⟨d, rfl, C⟩ := C
  intro k hk e
  obtain ⟨kd, sz⟩ := C k hk e
  obtain ⟨_, q, _, _, _, g⟩ := S; cases q
  refine ⟨g.trans sz, ?_⟩
  have w : wd d = if (Int64.ofNat k).toInt < 3 then 4 else 2 := by
    unfold wd; rw [kd]
    rcases (by omega : k = 0 ∨ k = 1 ∨ k = 2 ∨ k = 3 ∨ k = 4 ∨ k = 5) with rfl | rfl | rfl | rfl | rfl | rfl <;> decide
  unfold tabBefore
  simp only []
  rw [← w]
  intro i hi
  have := placed_iff.1 P i (by rw [Nat.mul_succ]; exact hi)
  rw [Int64.toInt_zero, Int.add_zero]; exact this
theorem whole_nonneg {c : Option dictClass} {n : Int64} (W : whole c n) : 0 ≤ n.toInt := by
  obtain ⟨d, rfl, h⟩ := W
  have p : ∀ k : Nat, (0 : Int) ≤ 2 ^ k := fun k => Int.le_of_lt (Int.pow_pos (by omega))
  rw [h]
  exact Int.mul_nonneg (by split <;> omega) (Int.add_nonneg (p _) (by split <;> first | exact p _ | omega))
theorem dictTable.correct : dictTable.spec := by
  intro c setup buf s0 content
  vcgen [dictTable]
  all_goals tidy
  all_goals try first
    | omega
    | assumption
    | exact whole_nonneg ‹_›
    | exact sized_whole ‹_› ‹_› ‹_›
    | exact ‹_ = true → sized _ _› (by simp_all)
    | exact loaded_of ‹_› ‹sized _ _› ‹placed _ _ s0›
    | exact placed_zero (sized_whole ‹_› ‹_› ‹_›) ‹_›
    | (exfalso; rcases ‹_ = true ∨ _› with h | h
       · simp_all
       · omega)
  all_goals
    have e := ‹∀ n : Int, n = _ → placed _ _ (Int64.ofInt n)› s0.toInt (by omega)
    rw [Int64.ofInt_toInt] at e; exact e
go_spec dictTable.correct
/-! ## Setup B -/
theorem shl32 : ∀ k : Nat, k < 32 → ((1 : Int64) <<< Int64.ofNat k).toInt = (2 : Int) ^ k := by decide
/-- The sum of the two tables that dictBWords makes. -/
theorem halves_sum {b : Slice UInt8} {l c : Int64} (H : halves b l c) : b.data.size = 2 ∧
    (0 < (b.data[1]!).toNat → (((if (b.data[0]!).toNat < 64 then (1 : Int64) <<< Int64.ofNat (b.data[0]!).toNat else 0).toInt +
      (if (b.data[1]!).toNat < 64 then (1 : Int64) <<< Int64.ofNat (b.data[1]!).toNat else 0).toInt).bmod (2 ^ 64) = wordsOf l c)) ∧
    (¬ 0 < (b.data[1]!).toNat → (if (b.data[0]!).toNat < 64 then (1 : Int64) <<< Int64.ofNat (b.data[0]!).toNat else 0).toInt = wordsOf l c) ∧ 0 ≤ wordsOf l c := by
  obtain ⟨n, h0, h1, e⟩ := H
  have h0 : (b.data[0]!).toNat < 32 := h0
  have h1 : (b.data[1]!).toNat < 32 := h1
  have e : ((2 ^ (b.data[0]!).toNat + if (b.data[1]!).toNat = 0 then 0 else 2 ^ (b.data[1]!).toNat : Nat) : Int) = wordsOf l c := e
  have p0 : 2 ^ (b.data[0]!).toNat ≤ 2 ^ 31 := Nat.pow_le_pow_right (by omega) (by omega)
  have p1 : 2 ^ (b.data[1]!).toNat ≤ 2 ^ 31 := Nat.pow_le_pow_right (by omega) (by omega)
  rw [ite_eq_left (by omega : (b.data[0]!).toNat < 64), ite_eq_left (by omega : (b.data[1]!).toNat < 64), shl32 _ h0, shl32 _ h1]
  have c0 : ((2 : Int) ^ (b.data[0]!).toNat) = ((2 ^ (b.data[0]!).toNat : Nat) : Int) := by rw [Int.natCast_pow]; rfl
  have c1 : ((2 : Int) ^ (b.data[1]!).toNat) = ((2 ^ (b.data[1]!).toNat : Nat) : Int) := by rw [Int.natCast_pow]; rfl
  rw [c0, c1, ← e]
  generalize 2 ^ (b.data[0]!).toNat = u at p0 ⊢
  generalize 2 ^ (b.data[1]!).toNat = v at p1 ⊢
  refine ⟨n, fun h => ?_, fun h => ?_, Int.natCast_nonneg _⟩
  · rw [ite_eq_right (by omega), Int.natCast_add]
    exact Int.bmod_eq_of_le (by omega) (by omega)
  · rw [ite_eq_left (by omega), Nat.add_zero]
theorem empty_words {t : Slice UInt32} (h : ∀ i : Nat, i < t.data.size → t.data[i]! = 0) : wordsBefore t 0 0 := fun i hi => by rw [h i hi]; decide
theorem got {b : Bool} {p : Prop} (h : (!b) = false) (f : b = true → p) : p := f (by cases b <;> simp_all)
theorem dictBWords.correct : dictBWords.spec := by
  intro l c
  vcgen [dictBWords]
  all_goals tidy
  all_goals try first
    | omega
    | exact empty_words fun i _ => (by assumption : ∀ k : Nat, _ = default) i
    | exact empty_words fun i hi => (by assumption : ∀ k : Nat, k < _ → (_ : UInt32) = 0) i (by omega)
    | (have w := got ‹(!_) = false› ‹_ = true → _›; omega)
  all_goals
    try simp only [show Int.toNat 0 = 0 from rfl, show Int.toNat 1 = 1 from rfl] at *
    obtain ⟨n, two, one, pos⟩ := halves_sum ‹halves _ l c›
    first
    | omega
    | exact Eq.trans ‹_› (two ‹_›)
    | exact Eq.trans ‹_› (one ‹_›)
    | (rw [two ‹_›]; exact pos)
    | (rw [one ‹_›]; exact pos)
go_spec dictBWords.correct
end minlz
