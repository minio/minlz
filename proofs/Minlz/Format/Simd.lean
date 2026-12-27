import Minlz.Format.Tables
/-! What a SIMD block can be read as: `readSimd` finds it. -/
namespace Minlz.Fmt
open Minlz.Block (Byte Book)

theorem Coded.code {k t xs s} (h : Coded k t xs s) : Complete 11 ((List.range 256).map t) ∨ ∃ v, Single t v := by
  obtain ⟨p, ⟨_, _, _, tr, c, _⟩, _⟩ := h
  rcases c with ⟨c, _⟩ | ⟨v, c, _⟩
  · exact .inl c
  · exact .inr ⟨v, c⟩
theorem Coded.read {k t xs s n} (h : Coded k t xs s) (e : ¬ k.Says → xs.length = n) : readCoded k t n s = some xs := (coded_iff h.code).2 ⟨h, e⟩
theorem Stores.mode {ent k m b t} (h : Stores ent k m b t) : 2 ≤ m ∧ m < k.fromDict := by cases h <;> (try cases ‹Kind›) <;> simp [Kind.fromDict]
/-- An entry is read as what it says. -/
theorem Entry.read {ent ts k cur rec data xs cur' n} (h : Entry ent ts k cur rec data xs cur') (e : ¬ k.Says → xs.length = n) (r d) :
    readEntry ent ts k cur n (rec ++ r) (data ++ d) = some (xs, cur', r, d) := by
  have take : (data ++ d).take data.length = data := by simp
  have drop : (data ++ d).drop data.length = d := by simp
  have big : ¬ (data ++ d).length < data.length := by simp
  have div : ∀ m, m < 8 → (8 * data.length + m) / 8 = data.length := by omega
  have mod : ∀ m, m < 8 → (8 * data.length + m) % 8 = m := by omega
  cases h with
  | plain v =>
    rw [readEntry, varint_append v, Option.bind_some]; dsimp only
    rw [show 8 * data.length / 8 = data.length by omega, ite_eq_right big, ite_eq_left (by omega), take, drop]
  | current c v h =>
    rw [readEntry, varint_append v, Option.bind_some]; dsimp only
    rw [div 1 (by omega), mod 1 (by omega), ite_eq_right big, ite_eq_right (by omega), ite_eq_left rfl, take, drop, c, Option.bind_some, h.read e]; rfl
  | @new v m b t _ _ v' s g h =>
    have := s.mode
    have l : k.fromDict ≤ 5 := by cases k <;> simp [Kind.fromDict]
    rw [readEntry, List.append_assoc, varint_append v', Option.bind_some]; dsimp only
    rw [div m (by omega), mod m (by omega), ite_eq_right big, ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_right (by omega), take, drop, readTable_of s g, Option.bind_some, h.read e]; rfl
  | @dict v i t _ _ c l v' h =>
    have : 4 ≤ k.fromDict := by cases k <;> simp [Kind.fromDict]
    rw [readEntry, varint_append v', Option.bind_some]; dsimp only
    rw [div _ (by omega), mod _ (by omega), ite_eq_right big, ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_left (by omega), take, drop, Nat.add_sub_cancel_left, c, Option.bind_some, h.read e]; rfl
theorem Record.read {ent d limit cur rec data c cur'} (h : Record ent d limit cur rec data c cur') (r s) :
    readRecord ent d limit cur (rec ++ r) (data ++ s) = some (c, cur', r, s) := by
  cases h with
  | @mk _ r1 r2 r3 r4 r5 d1 d2 d3 d4 t1 t2 t3 t4 hf e1 e2 e3 e4 e5 h1 hl i1 i2 i3 n2 n3 n4 n5 =>
    have n2 : c.ll.length = nLit c.tok := n2
    have n3 : c.sym.length = nSym c.tok := n3
    have n4 : c.esc.length = nEsc c.tok c.ll := n4
    have n5 : c.raw.length = nRaw c.tok c.sym := n5
    simp only [List.cons_append, List.append_assoc, readRecord]
    rw [ite_eq_right (by omega), e1.read (by simp [Kind.Says]), Option.bind_some]; dsimp only
    rw [ite_eq_right (by simp only [not_or, Classical.not_not]; exact ⟨by omega, by omega, i1⟩), e2.read (fun _ => n2), Option.bind_some]; dsimp only
    rw [ite_eq_right (by simp only [not_or, Classical.not_not]; exact ⟨n2, i2⟩), e3.read (fun _ => n3), Option.bind_some]; dsimp only
    rw [ite_eq_right (by simp only [not_or, Classical.not_not]; exact ⟨n3, i3⟩), e4.read (fun _ => n4), Option.bind_some]; dsimp only
    rw [ite_eq_right (by simpa using n4), varint_append e5, Option.bind_some]; dsimp only
    rw [ite_eq_right (by simp [n5]), ← n5]; simp
    funext k; cases k <;> rfl
theorem Records.read {ent d limit cur recs data cs} (h : Records ent d limit cur recs data cs) : ∀ n, recs.length ≤ n → readRecords ent d limit n cur recs data = some cs := by
  induction h with
  | nil => intro n _; cases n <;> rfl
  | @cons cur r a c cur' rs as cs h _ ih =>
    intro n l
    obtain ⟨b, r', e⟩ : ∃ b r', r = b :: r' := by cases h; exact ⟨_, _, rfl⟩
    have := h.read rs as
    subst e
    simp only [List.cons_append, List.length_cons, List.length_append] at l this ⊢
    obtain ⟨n, rfl⟩ : ∃ m, n = m + 1 := ⟨n - 1, by omega⟩
    rw [readRecords, this, Option.bind_some]; dsimp only; rw [ih n (by omega)]; rfl
    exact List.cons_ne_nil _ _
theorem Entry.ne {ent ts k cur rec data xs cur'} (h : Entry ent ts k cur rec data xs cur') : rec ≠ [] := by
  cases h <;> have := Digits.ne (by first | exact (‹Varint _ _›).1) <;> simp [this]
theorem Literals.read {ent d cur recs data ls} (h : Literals ent d cur recs data ls) : ∀ n, recs.length ≤ n → readLiterals ent d n cur recs data = some ls := by
  induction h with
  | nil => intro n _; cases n <;> rfl
  | @cons cur r a c cur' rs as cs h h1 h2 _ ih =>
    intro n l
    obtain ⟨b, r', e⟩ := List.exists_cons_of_ne_nil h.ne
    have := h.read (n := 0) (by simp [Kind.Says]) rs as
    subst e
    simp only [List.cons_append, List.length_cons, List.length_append] at l this ⊢
    obtain ⟨n, rfl⟩ : ∃ m, n = m + 1 := ⟨n - 1, by omega⟩
    rw [readLiterals, this, Option.bind_some]; dsimp only; rw [ite_eq_right (by omega), ih n (by omega)]; rfl
    exact List.cons_ne_nil _ _
theorem runs_iff {book lits lit last out cs n fin} : runs book lits lit last out cs = some (n, fin) ↔ Runs book lits lit last out cs n fin := by
  constructor
  · intro h
    induction cs generalizing lit last out with
    | nil => cases h; exact .nil
    | cons c cs ih =>
      simp only [runs, Option.bind_eq_some_iff] at h
      obtain ⟨o, h, g⟩ := h
      split at g
      · cases g
      · exact .cons h (by omega) (ih g)
  · intro h
    induction h with
    | nil => rfl
    | cons h l _ ih => rw [runs, h, Option.bind_some, ite_eq_right (by omega)]; exact ih
theorem starts_iff {cs : List Chunk} : startsWithLits cs = true ↔ ∀ c ∈ cs.head?, ∀ t ∈ c.tok.head?, t.toNat / 2 % 2 = 1 := by
  cases cs with
  | nil => simp [startsWithLits]
  | cons c cs => cases h : c.tok <;> simp [startsWithLits, h]
theorem Simd.read {own ent d size b out} (h : Simd own ent d size b out) : readSimd own ent d size b = some out := by
  obtain ⟨flags, lz, lit, l, recs, data, cs, recs', data', ls, n, fin, rfl, f1, f2, hl, hs, hr, hc, hs', hr', hc', ho, run, hn, he, hz⟩ := h
  rw [readSimd, ite_eq_right (by omega), reverse_append hl, Option.bind_some]; dsimp only
  have take : (lz ++ lit).take lz.length = lz := by simp
  have drop : (lz ++ lit).drop lz.length = lit := by simp
  have first : (if lz.length = 0 then some ([], []) else readSection lz) = some (recs, data) := by
    rcases hs with ⟨rfl, rfl, rfl⟩ | hs
    · rfl
    · have : lz ≠ [] := by obtain ⟨s, v, rfl⟩ := hs; have := v.1.ne; simp_all
      rw [ite_eq_right (by simpa using this), readSection_of hs]
  rw [ite_eq_right (by simp), take, drop, first, Option.bind_some]; dsimp only
  rw [hr.read _ (Nat.le_refl _), Option.bind_some, ite_eq_right (by omega), readSection_of hs', Option.bind_some]; dsimp only
  rw [hr'.read _ (Nat.le_refl _), Option.bind_some, ite_eq_right (by
    rw [not_or]; refine ⟨by omega, fun ⟨a, b⟩ => ?_⟩
    obtain ⟨p, q⟩ := ho a
    rcases b with b | b
    · exact p b
    · exact b (starts_iff.2 q))]
  rw [runs_iff.2 run, Option.bind_some]; dsimp only
  rw [he, ite_eq_left ⟨hn, by simp [hz], by simp⟩]; simp
end Minlz.Fmt
