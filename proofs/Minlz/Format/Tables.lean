import Minlz.Format.Pivco
/-! Huffman tables, and what is stored with one. -/
namespace Minlz.Fmt
open Minlz.Block (Byte)

theorem look_listed {t : Lens} (z : ∀ v, 256 ≤ v → t v = 0) : look (listed t) = t := by
  funext v
  simp only [look, listed, Array.getD_eq_getD_getElem?, List.getElem?_toArray, List.getElem?_map]
  by_cases h : v < 256
  · simp [h]
  · simp [h, z v (by omega)]
theorem isComplete_iff {n l} : isComplete n l = true ↔ Complete n l := by simp [isComplete, Complete]
theorem InRange.lt {ent k v} (h : Kind.InRange ent k v) : v < 256 := by cases k <;> simp only [Kind.InRange] at h <;> omega
theorem Good.zero {ent k t} (h : Good ent k t) : ∀ v, 256 ≤ v → t v = 0 := fun v l => by
  rcases Nat.eq_zero_or_pos (t v) with e | e
  · exact e
  · have := InRange.lt (h.range v (by omega)); omega
theorem isGood_iff {ent k t} (z : ∀ v, 256 ≤ v → t v = 0) : isGood ent k t = true ↔ Good ent k t := by
  simp only [isGood, Bool.and_eq_true, Bool.or_eq_true, isComplete_iff, isSingle_iff z, List.all_eq_true, List.mem_range, decide_eq_true_eq]
  constructor
  · rintro ⟨a, b⟩
    exact ⟨a, fun v n => (b v (by rcases Nat.lt_or_ge v 256 with l | l; exact l; exact absurd (z v l) n)).resolve_left n⟩
  · rintro ⟨a, b⟩
    exact ⟨a, fun v _ => by by_cases n : t v = 0; exact .inl n; exact .inr (b v n)⟩
theorem stores_iff {ent k m b t} : tableSize ent k m = some b.length ∧ tableOf ent b k m = some t ↔ Stores ent k m b t := by
  constructor
  · rintro ⟨h, g⟩
    unfold tableSize at h
    split at h
    · simp only [tableOf, Option.some.injEq] at h g; subst g
      exact .codes (by cases k <;> cases ent <;> simp_all [Kind.count] <;> omega)
    all_goals simp only [tableOf, Option.some.injEq, reduceCtorEq] at h g
    · rw [Option.ite_none_right_eq_some] at g
      obtain ⟨c, e⟩ := g; cases e
      simp only [Bool.and_eq_true, isComplete_iff, List.all_eq_true, List.mem_range, decide_eq_true_eq] at c
      exact .tokens h.symm c.1.1 c.2 c.1.2
    · split at g <;> cases g; exact .ll h.symm (by assumption)
    · cases g; exact .sym h.symm
    · cases g; exact .esc h.symm
    · split at g <;> cases g; exact .lit h.symm (by assumption)
    · split at g <;> cases g; exact .delta h.symm (by assumption)
  · intro h
    cases h with
    | codes h => exact ⟨by simp only [tableSize]; congr 1; omega, rfl⟩
    | tokens h a b z =>
      refine ⟨by simp [tableSize, h], ?_⟩
      simp only [tableOf]
      rw [ite_eq_left]
      simp only [Bool.and_eq_true, isComplete_iff, List.all_eq_true, List.mem_range, decide_eq_true_eq]; exact ⟨⟨a, z⟩, b⟩
    | ll h a => simp [tableSize, tableOf, h, a]
    | sym h => simp [tableSize, tableOf, h]
    | esc h => simp [tableSize, tableOf, h]
    | lit h a => simp [tableSize, tableOf, h, a]
    | delta h a => simp [tableSize, tableOf, h, a]
theorem Stores.zero {ent k m b t} (h : Stores ent k m b t) : ∀ v, 256 ≤ v → t v = 0 := fun v l => by
  cases h with
  | codes => dsimp only; rw [ite_eq_right]; cases k <;> cases ent <;> simp [Kind.count] <;> omega
  | tokens => simp only [tokLens]; rw [ite_eq_left]; cases ent <;> simp [groupLayout] <;> omega
  | ll => simp only [Layout.lens]; rw [ite_eq_left]; simp [llLayout]; omega
  | sym => simp only [Layout.lens]; rw [ite_eq_left]; simp [symLayout]; omega
  | esc => simp only [Layout.lens]; rw [ite_eq_left]; simp [escLayout]; omega
  | lit => simp only [Layout.lens]; rw [ite_eq_left]; simp [litLayout]; omega
  | delta => simp only [Layout.lens]; rw [ite_eq_left]; simp [deltaLayout]; omega
theorem readTable_of {ent k m b t} (h : Stores ent k m b t) (g : Good ent k t) (r) : readTable ent k m (b ++ r) = some (t, r) := by
  obtain ⟨a, c⟩ := stores_iff.2 h
  have e : (b ++ r).take b.length = b := by simp
  have f : (b ++ r).drop b.length = r := by simp
  simp only [readTable, keep, a, Option.bind_some, List.length_append, Nat.le_add_right, ite_true, e, f, c, look_listed h.zero, (isGood_iff h.zero).2 g]
theorem of_readTable {ent k m l t r} (h : readTable ent k m l = some (t, r)) : ∃ b, l = b ++ r ∧ Stores ent k m b t ∧ Good ent k t := by
  simp only [readTable, keep, Option.bind_eq_some_iff] at h
  obtain ⟨n, a, h⟩ := h
  split at h
  · simp only [Option.bind_eq_some_iff] at h
    obtain ⟨t', c, h⟩ := h
    have s := stores_iff.1 ⟨show tableSize ent k m = some (l.take n).length by rw [a]; simp; omega, c⟩
    rw [look_listed s.zero] at h
    split at h
    · cases h; exact ⟨l.take n, (List.take_append_drop n l).symm, s, (isGood_iff s.zero).1 (by assumption)⟩
    · cases h
  · cases h

/-! ### Entries -/
/-- For streams that say how many values they have, `n` doesn't matter. -/
def Kind.Says : Kind → Prop
  | tok | lit => True
  | _ => False
theorem coded_iff {k t n s xs} (g : Complete 11 ((List.range 256).map t) ∨ ∃ v, Single t v) : readCoded k t n s = some xs ↔ Coded k t xs s ∧ (¬ k.Says → xs.length = n) := by
  have two : (if s.length < 2 then none else readPivco t (number (s.take 2)) (s.drop 2)) = some xs ↔ ∃ p, Pivco t xs p ∧ s = le 2 xs.length ++ p := by
    constructor
    · intro h; split at h
      · cases h
      · obtain ⟨p, e⟩ := (readPivco_iff g).1 h
        refine ⟨_, p, ?_⟩
        have l : (s.take 2).length = 2 := by simp; omega
        have := le_number (s.take 2); rw [l] at this
        rw [e, this, List.take_append_drop]
    · rintro ⟨p, h, rfl⟩
      obtain ⟨a, b⟩ := le_take (k := 2) (n := xs.length) (by have := h.2.1; omega) p
      rw [ite_eq_right (by simp [le_length]), a, b]; exact (readPivco_iff g).2 ⟨h, rfl⟩
  cases k <;> simp only [readCoded, Coded, Kind.Says, not_true_eq_false, not_false_eq_true, false_implies, true_implies, and_true, List.nil_append, exists_eq_right'] <;>
    first | exact two | exact readPivco_iff g
end Minlz.Fmt
