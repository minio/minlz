import Minlz.Go.Enc.RunDict
import Minlz.Go.Dict.Block
/-! # A block with a dictionary

`parseDict` and `parseDictB` call the assembly only with tables that it can use. -/
open Go2Lean Std.WP
namespace minlz
go_spec dictBBits.correct
go_spec dictBTable.correct
/-- `level` without the flag for delta literals. -/
theorem atLevel_of {level l : Int64} (h : level &&& ~~~256 = l) (k : l = 4 ∨ l = 5 ∨ l = 6) : atLevel level l := by
  have s : level = (level &&& ~~~256) ||| (level &&& 256) := by
    rw [← Int64.toBitVec_inj]
    simp only [Int64.toBitVec_or, Int64.toBitVec_and, Int64.toBitVec_not]
    ext i hi
    simp only [BitVec.getElem_or, BitVec.getElem_and, BitVec.getElem_not]
    cases level.toBitVec[i] <;> cases (256 : Int64).toBitVec[i] <;> rfl
  have a : level &&& 256 = 0 ∨ level &&& 256 = 256 := by
    rw [← Int64.toBitVec_inj, ← Int64.toBitVec_inj, Int64.toBitVec_and, show (256 : Int64).toBitVec = BitVec.twoPow 64 8 from rfl, BitVec.and_twoPow]
    split
    · exact .inr rfl
    · exact .inl rfl
  rw [h] at s
  rcases a with a | a <;> rw [a] at s
  · exact .inl (by rw [s]; rcases k with rfl | rfl | rfl <;> rfl)
  · exact .inr (by rw [s]; rcases k with rfl | rfl | rfl <;> rfl)
/-- A table of setup B holds only positions in the content, which the literals are not behind. -/
theorem held_of {t : Slice UInt32} {b : UInt8} {src : Slice UInt8} {s : simdStreams} (n : (t.size : Int) = slots b) (B : behind t s.pos) (l : 8 ≤ (b.toNat : Int)) (u : (b.toNat : Int) ≤ 16)
    (e : (s.lits.size : Int) = src.size - s.pos.toInt) : held t src s := by
  have n : (t.data.size : Int) = 2 ^ b.toNat := n
  refine ⟨⟨b.toNat, by omega, by omega, by exact_mod_cast n⟩, fun i hi => ?_⟩
  have := B i hi
  unfold Slice.size at e
  rw [show (src.data.size : Int) - s.lits.data.size = s.pos.toInt by omega]; exact this
theorem wordsBefore.later {t : Slice UInt32} {p : Int64} (h : wordsBefore t 0 0) : wordsBefore t p 0 := by
  intro i hi
  have := h i hi
  rw [Int64.toInt_zero] at this ⊢
  omega
set_option maxHeartbeats 4000000 in
theorem asmEncoder.parseDictB.correct : asmEncoder.parseDictB.spec := by
  intro e src k asm content
  rcases e with _ | d
  · enc_nil [asmEncoder.parseDictB]
  obtain ⟨b, hb, b0, b1⟩ := GoM.ok_of_triple (dictBBits.correct d.simdStreams.pos) trivial
  have hb : dictBBits d.simdStreams.pos = pure b := hb
  simp only [asmEncoder.parseDictB, get_some, pure_bind, hb, liftM_pure]
  vcgen
  each_goal
    all_goals go_norm
    all_goals go_split_ands
    all_goals try subst_vars
    all_goals try simp only [Option.some.injEq, Option.getD_some, forall_const, true_implies] at *
    all_goals go_split_ands
    all_goals first
      | with_reducible assumption
      | omega
      | assumption
      | exact absurd ‹true = false› (by decide)
      | contradiction
      | exact wordsBefore.later (by assumption)
      | exact held_of (by assumption) (by assumption) b0 b1 (by assumption)
      | (have e : k = 4 - 2 := Int64.toInt_inj.1 ‹k.toInt = 2›
         rw [e]; assumption)
      | (have e : k = 3 - 2 := Int64.toInt_inj.1 (show k.toInt = 1 by omega)
         rw [e]; assumption)
go_spec asmEncoder.parseDictB.correct
/-- The class that parser `j` takes in assembly. -/
theorem class_at : ∀ j : Nat, j < 6 → (dictSIMDClasses.data[1]!.data[j]!).toInt = [8, 14, 21, 31, 32, 33][j]! := by decide
theorem asmClass_at {i : Int} (h0 : 0 ≤ i) (h6 : i < 6) : asmClass (dictSIMDClasses.data[Int.toNat 1]!.data[i.toNat]!) := by
  have h : i.toNat < 6 := by omega
  show Int64.toInt _ ∈ _
  rw [show Int.toNat 1 = 1 from rfl, class_at _ h]
  revert h; generalize i.toNat = j; revert j; decide
theorem loaded_at {K : Int64} {i : Int} {t : Slice UInt8} {n : Int64} (e : K.toInt = i) (h0 : 0 ≤ i) (h6 : i < 6) (L : loaded (dictSIMDClasses.data[Int.toNat 1]!.data[i.toNat]!) t n) :
    (t.data.size : Int) = tabSize K ∧ tabBefore t K n 0 := by
  have := L i.toNat (by omega) (class_at _ (by omega))
  rw [show Int64.ofNat i.toNat = K from Int64.toInt_inj.1 (by rw [Int64.toInt_ofNat_of_lt (by omega)]; omega)] at this
  exact this
theorem add3 {k : Int64} (h0 : 0 ≤ k.toInt) (h2 : k.toInt ≤ 2) : (k + 3).toInt = k.toInt + 3 := by
  rw [Int64.toInt_add, show (3 : Int64).toInt = 3 from rfl]; exact Int.bmod_eq_of_le (by omega) (by omega)
set_option maxHeartbeats 4000000 in
theorem asmEncoder.parseDict.correct : asmEncoder.parseDict.spec := by
  intro e src level k asm content
  rcases e with _ | d
  · enc_nil [asmEncoder.parseDict]
  simp only [asmEncoder.parseDict, get_some, pure_bind]
  vcgen
  each_goal
    all_goals go_norm
    all_goals go_split_ands
    all_goals try subst_vars
    all_goals try simp only [Option.some.injEq, Option.getD_some, forall_const, true_implies] at *
    all_goals go_split_ands
    all_goals first
      | with_reducible assumption
      | omega
      | assumption
      | exact absurd ‹true = false› (by decide)
      | (rcases ‹(_ ∧ atLevel level 4 ∨ _) ∨ _› with (h | h) | h
         · exact .inl (.inl h.2)
         · exact .inl (.inr h.2)
         · exact .inr h.2)
      | (rcases ‹(_ ∧ atLevel level 4 ∨ _) ∨ _› with (h | h) | h
         · have := ‹atLevel level 4 → _› h.2; omega
         · omega
         · omega)
      | (show k.toInt + 3 < (6 : Int); omega)
      | (show k.toInt < (6 : Int); omega)
      | with_reducible exact asmClass_at (by omega) (by omega)
      | with_reducible exact (loaded_at (add3 (by omega) (by omega)) (by omega) (by omega) ‹loaded _ _ _›).1
      | with_reducible exact (loaded_at (add3 (by omega) (by omega)) (by omega) (by omega) ‹loaded _ _ _›).2
      | with_reducible exact (loaded_at rfl (by omega) (by omega) ‹loaded _ _ _›).1
      | with_reducible exact (loaded_at rfl (by omega) (by omega) ‹loaded _ _ _›).2
      | (rw [add3 ‹_› ‹_›]; omega)
go_spec asmEncoder.parseDict.correct
end minlz
