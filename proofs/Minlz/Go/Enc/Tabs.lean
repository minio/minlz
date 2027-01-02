import Minlz.Go.Enc.Base
import Minlz.Go.Book
/-! # The tables of phrases that a parser reads -/
open Go2Lean Std.WP
namespace minlz
theorem dictPhrases.tabFor.correct : dictPhrases.tabFor.spec := by
  intro p hash bits
  rcases p with _ | d
  · enc_nil [dictPhrases.tabFor]
  simp only [dictPhrases.tabFor, modify_eq, get_some, pure_bind]
  vcgen
  all_goals go_norm
  all_goals go_split_ands
  all_goals try subst_vars
  all_goals have S := slot_count (b := bits) (by omega) (by omega)
  all_goals first
    | with_reducible assumption
    | omega
    | assumption
    | (intro z; obtain ⟨_, q, _⟩ : phrases d.buf d.dir d.count := ‹bookOk (some d)›; rw [z] at q; cases q)
    | (have B : phrases d.buf d.dir d.count := ‹bookOk (some d)›
       rw [‹d.dir = some _›] at B
       exact ⟨_, d.count, rfl, Eq.trans ‹_› S.1, B⟩)
go_spec dictPhrases.tabFor.correct
/-- A block with keys has a phrase book. -/
theorem opened.book {e : asmEncoder} (h : opened e) (k : ¬ e.keys = 0) : ¬ e.book = none ∧ bookOk e.book := by
  obtain ⟨b, q, B⟩ := h k
  rw [q]; exact ⟨Option.some_ne_none _, B⟩
theorem asmEncoder.tabsFor.correct : asmEncoder.tabsFor.spec := by
  intro e k
  rcases e with _ | d
  · enc_nil [asmEncoder.tabsFor]
  simp only [asmEncoder.tabsFor, get_some, pure_bind]
  vcgen
  all_goals go_norm
  all_goals go_split_ands
  all_goals try subst_vars
  all_goals first
    | assumption
    | exact .inl rfl
    | exact (opened.book ‹_› ‹_›).1
    | exact (opened.book ‹_› ‹_›).2
    | decide
    | omega
    | (rcases ‹_ ∨ _› with e | e <;> (unfold indexes; rw [e]; exact .inr ‹_›))
    | (unfold indexes; rw [‹k.toInt = _›]; first | exact .inr ‹_› | exact .inr ⟨‹_›, ‹_›⟩)
go_spec asmEncoder.tabsFor.correct
/-- The two numbers of bits of a class. -/
theorem keysB.at {cl : dictBClass} {l c : Int64} (h : keysB cl l c) (c0 : 0 ≤ c.toInt) (c3 : c.toInt ≤ 3) (l3 : 3 ≤ l.toInt) (l4 : l.toInt ≤ 4) : 8 ≤ (cl.bits.at! 0).toNat ∧ (cl.bits.at! 0).toNat ≤ 17 ∧
    (l.toInt = 4 → 8 ≤ (cl.bits.at! 1).toNat ∧ (cl.bits.at! 1).toNat ≤ 17) := by
  obtain ⟨_, _, h⟩ := h
  rcases (show l.toInt = 3 ∨ l.toInt = 4 by omega) with a | a <;> rcases (show c.toInt = 0 ∨ c.toInt = 1 ∨ c.toInt = 2 ∨ c.toInt = 3 by omega) with b | b | b | b <;>
    (rw [a, b] at h; simp only [List.cons.injEq, and_true] at h; omega)
theorem indexed.as {t : Option phraseTab} {b n : UInt8} (h : indexed t b) (e : b.toNat = n.toNat) : indexed t n := UInt8.toNat_inj.1 e ▸ h
/-- What the tables for the bits of a class are. -/
theorem keysB.one {cl : dictBClass} {c k : Int64} {pb pbs : Option phraseTab} (h : keysB cl 3 c) (c0 : 0 ≤ c.toInt) (c3 : c.toInt ≤ 3) (e : k.toInt = 1) (t : indexed pb (cl.bits.at! 0)) : indexesB pb pbs k c := by
  obtain ⟨_, _, h⟩ := h
  refine .inr ?_
  rcases (show c.toInt = 0 ∨ c.toInt = 1 ∨ c.toInt = 2 ∨ c.toInt = 3 by omega) with b | b | b | b <;>
    (rw [show (3 : Int64).toInt = 3 from rfl, b] at h; simp only [List.cons.injEq, and_true] at h; rw [e, b]; exact t.as h.1)
theorem keysB.two {cl : dictBClass} {c k : Int64} {pb pbs : Option phraseTab} (h : keysB cl 4 c) (c0 : 0 ≤ c.toInt) (c3 : c.toInt ≤ 3) (e : k.toInt = 2) (t : indexed pb (cl.bits.at! 0)) (u : indexed pbs (cl.bits.at! 1)) :
    indexesB pb pbs k c := by
  obtain ⟨_, _, h⟩ := h
  refine .inr ?_
  rcases (show c.toInt = 0 ∨ c.toInt = 1 ∨ c.toInt = 2 ∨ c.toInt = 3 by omega) with b | b | b | b <;>
    (rw [show (4 : Int64).toInt = 4 from rfl, b] at h; simp only [List.cons.injEq, and_true] at h; rw [e, b]; exact ⟨t.as h.1, u.as h.2⟩)
theorem asmEncoder.tabsForB.correct : asmEncoder.tabsForB.spec := by
  intro e k c
  rcases e with _ | d
  · enc_nil [asmEncoder.tabsForB]
  simp only [asmEncoder.tabsForB, get_some, pure_bind]
  vcgen
  all_goals go_norm
  all_goals go_split_ands
  all_goals try subst_vars
  all_goals try have A := keysB.at ‹keysB _ _ _› (by assumption) (by assumption) (by decide) (by decide)
  all_goals try have Z := (‹halves _ _ _›).1
  all_goals first
    | assumption
    | exact .inl rfl
    | exact (opened.book ‹_› ‹_›).1
    | exact (opened.book ‹_› ‹_›).2
    | decide
    | exact keysB.one ‹_› ‹_› ‹_› ‹_› ‹_›
    | exact keysB.two ‹_› ‹_› ‹_› (by omega) ‹_› ‹_›
    | exact Int.ofNat_le.2 A.1
    | exact Int.ofNat_le.2 A.2.1
    | exact Int.ofNat_le.2 (A.2.2 rfl).1
    | exact Int.ofNat_le.2 (A.2.2 rfl).2
    | (unfold Slice.size at *; omega)
go_spec asmEncoder.tabsForB.correct
end minlz
