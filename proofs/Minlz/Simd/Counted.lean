import Minlz.Simd.Run
/-! The functions that count give what the loops assume. A loop that checks the room itself assumes that the counts are right if the record says that
all four streams are counted (`Counted`). Here that follows from what the theorem about the four functions says of each (`Tally`), when they are called
in their order and nothing else writes the numbers in between. That Go code does so is not proved. -/
namespace Minlz.Simd
/-- `r0` is the record before the first function, and `r1` to `r4` are what they leave. -/
theorem Counted.of {c : Chunk} {n : Nat} {r0 r1 r2 r3 r4 : Nat → Nat} (hn : n < 2 ^ 48)
    (tok : Tally c.tok n r0 r1 .tok) (ll : Tally c.ll (r1 168) r1 r2 .ll) (off : Tally c.sym (r2 176) r2 r3 .off) (esc : Tally c.esc (r3 184) r3 r4 .esc)
    (b1 : r1 224 = 1) (b2 : r2 224 = 3) (b3 : r3 224 = 7)
    (k2 : ∀ k, k ∉ Part.ll.sets → r2 k = r1 k) (k3 : ∀ k, k ∉ Part.off.sets → r3 k = r2 k) (k4 : ∀ k, k ∉ Part.esc.sets → r4 k = r3 k) : Counted c n r4 := by
  obtain ⟨t1, t2, t3, t4, t5⟩ := tok; obtain ⟨l1, l2, l3, l4⟩ := ll; obtain ⟨o1, o2⟩ := off; obtain ⟨e1, _⟩ := esc
  have v1 : TokOk c.tok n := by rw [b1] at t5; exact Decidable.byContradiction fun h => by rw [ite_eq_right h] at t5; cases t5
  have v2 : LLOk c.ll (r1 168) := by rw [b2] at l4; exact Decidable.byContradiction fun h => by rw [ite_eq_right h] at l4; cases l4
  have v3 : SymOk c.sym (r2 176) := by rw [b3] at o2; exact Decidable.byContradiction fun h => by rw [ite_eq_right h] at o2; cases o2
  have h2 : ∀ k, k = 160 ∨ k = 168 ∨ k = 176 → r2 k = r1 k := fun k h => k2 k (by rcases h with h | h | h <;> subst h <;> decide)
  have h3 : ∀ k, k = 160 ∨ k = 168 ∨ k = 176 ∨ k = 184 ∨ k = 192 ∨ k = 200 → r3 k = r2 k := fun k h => k3 k (by rcases h with h | h | h | h | h | h <;> subst h <;> decide)
  have h4 : ∀ k, k = 160 ∨ k = 168 ∨ k = 176 ∨ k = 184 ∨ k = 192 ∨ k = 200 ∨ k = 216 → r4 k = r3 k := fun k h => k4 k (by rcases h with h | h | h | h | h | h | h <;> subst h <;> decide)
  have a1 := Run.one_le (· / 4 = 33) c.tok n; have a2 := Run.one_le (· / 2 % 2 = 1) c.tok n; have a3 := Run.one_le (· = 33) c.ll (r1 168)
  have e168 : r4 168 = r1 168 := by rw [h4 _ (by simp), h3 _ (by simp), h2 _ (by simp)]
  have e176 : r4 176 = r2 176 := by rw [h4 _ (by simp), h3 _ (by simp)]
  have e184 : r4 184 = r3 184 := h4 _ (by simp)
  refine ⟨⟨v1, e168 ▸ v2, e176 ▸ v3⟩, ?_, e168.trans t2, ?_, ?_, ?_, ?_, ?_, ?_⟩
  · rw [h4 _ (by simp), h3 _ (by simp), h2 _ (by simp), t1]
  · rw [e176, h2 _ (by simp), t3]
  · rw [e184, h3 _ (by simp), l3, t4 v1, e168]; omega
  · rw [e168, h4 _ (by simp), h3 _ (by simp), l2]
  · rw [e168, h4 _ (by simp), h3 _ (by simp), l1]
  · rw [e184]; exact e1
  · rw [e176, h4 _ (by simp)]; exact o1
end Minlz.Simd
