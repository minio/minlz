import Minlz.Format.Simd
import Minlz.Format.Ops
/-! No block can be read in two ways: `read` finds whatever it can be read as. -/
namespace Minlz.Fmt
open Minlz.Block (Byte)

theorem Header.parts {size type : Nat} (h : size ≤ maxSize) : (size + 2 ^ 24 * type) % 2 ^ 24 = size ∧ (size + 2 ^ 24 * type) / 2 ^ 24 = type := by
  unfold maxSize at h; omega
theorem Header.unique {h h' type type' size size' x y} (a : Header h type size) (b : Header h' type' size') (l : size ≤ maxSize) (l' : size' ≤ maxSize)
    (e : h ++ x = h' ++ y) : type = type' ∧ size = size' ∧ x = y := by
  obtain ⟨v, _, r⟩ := Varint.unique a b e
  have p := Header.parts (type := type) l
  have q := Header.parts (type := type') l'
  rw [v] at p
  exact ⟨p.2.symm.trans q.2, p.1.symm.trans q.1, r⟩
/-- What `readBody` does behind the header. -/
theorem readBody_of {dict h type size} (hh : Header h type size) (z : 1 ≤ size) (m : size ≤ maxSize) (r) : readBody dict (h ++ r) =
    if type = 0 then if size < r.length then none else Block.decode size r else
    if type = 1 then if size < (h ++ r).length + 64 then none else readSimd true false .none size r else
    dict.bind fun d =>
    if maxSize < d.content.length + size ∨ 5 < type ∨ 4 ≤ type ∧ d.book.isNone then none else
    if type % 2 = 1 then if size < r.length then none else Block.dictDecode (if type = 5 then d.book else none) d.content d.last size r else
    if size < (h ++ r).length + 64 then none else readSimd false (type = 4) d size r := by
  have q : Varint h (size + 2 ^ 24 * type) := hh
  obtain ⟨a, b⟩ := Header.parts (type := type) m
  clear hh
  generalize size + 2 ^ 24 * type = v at q a b
  subst a b
  rw [readBody, varint_append q, Option.bind_some]
  refine (ite_eq_right (by omega)).trans ?_
  cases dict <;> rfl
theorem Body.header {dict type b out} (h : Body dict type b out) : ∃ h r, b = h ++ r ∧ Header h type out.length ∧ 1 ≤ out.length ∧ out.length ≤ maxSize := by
  cases h with
  | plain h a b => exact ⟨_, _, rfl, h, a, b⟩
  | simd h a b => exact ⟨_, _, rfl, h, by omega, a⟩
  | plainDict _ _ h a b => exact ⟨_, _, rfl, h, a, by omega⟩
  | simdDict _ _ h a b => exact ⟨_, _, rfl, h, a, by omega⟩
theorem Body.read {dict type b out} (h : Body dict type b out) : readBody dict b = some out := by
  cases h with
  | plain h a b c o =>
    rw [readBody_of h a b, ite_eq_left rfl, ite_eq_right (by omega), ← Block.dictDecode_none]
    exact decode_iff.2 ⟨o, rfl⟩
  | simd h a b s =>
    rw [readBody_of h (by omega) a, ite_eq_right (by omega), ite_eq_left rfl, ite_eq_right (by omega)]
    exact s.read
  | @plainDict _ d book _ _ _ e t h a b c o =>
    subst e
    rw [readBody_of h a (by omega)]
    rcases t with ⟨rfl, rfl⟩ | ⟨rfl, i, rfl⟩
    · rw [ite_eq_right (by omega), ite_eq_right (by omega), Option.bind_some, ite_eq_right (by omega), ite_eq_left (by omega), ite_eq_right (by omega)]
      exact decode_iff.2 ⟨o, rfl⟩
    · have : ¬ d.book.isNone = true := by cases h : d.book <;> simp_all
      rw [ite_eq_right (by omega), ite_eq_right (by omega), Option.bind_some, ite_eq_right (by rintro (h | h | ⟨_, h⟩) <;> first | omega | exact this h), ite_eq_left (by omega), ite_eq_right (by omega)]
      exact decode_iff.2 ⟨o, rfl⟩
  | @simdDict _ d ent _ _ _ e t h a b c s =>
    subst e
    rw [readBody_of h a (by omega)]
    rcases t with ⟨rfl, rfl⟩ | ⟨rfl, rfl, i⟩
    · rw [ite_eq_right (by omega), ite_eq_right (by omega), Option.bind_some, ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_right (by omega)]
      exact s.read
    · have : ¬ d.book.isNone = true := by cases h : d.book <;> simp_all
      rw [ite_eq_right (by omega), ite_eq_right (by omega), Option.bind_some, ite_eq_right (by rintro (h | h | ⟨_, h⟩) <;> first | omega | exact this h), ite_eq_right (by omega), ite_eq_right (by omega)]
      exact s.read
/-- A block in a file has one type and one output. -/
theorem Body.unique {dict type type' b out out'} (h : Body dict type b out) (g : Body dict type' b out') : type = type' ∧ out = out' := by
  refine ⟨?_, Option.some.inj (h.read.symm.trans g.read)⟩
  obtain ⟨_, _, e, p, _, l⟩ := h.header
  obtain ⟨_, _, e', q, _, l'⟩ := g.header
  exact (p.unique q l l' (e.symm.trans e')).1

theorem read_cons {dict c l} : read dict (0 :: c :: l) = match varint (c :: l) with
    | some (0, r) => if r = [] ∨ maxSize < r.length then none else some r
    | _ => readBody dict (c :: l) := by
  simp [read]; rfl
theorem Block.read {dict b out} (h : Block dict b out) : Fmt.read dict b = some out := by
  cases h with
  | empty => rfl
  | @stored h _ v a b =>
    have v : Varint h 0 := v
    have e := varint_append v out
    obtain ⟨c, l, rfl⟩ := List.exists_cons_of_ne_nil v.1.ne
    rw [List.cons_append] at e ⊢
    rw [read_cons, e]
    exact ite_eq_right (by rintro (rfl | h); simp at a; omega)
  | body h =>
    have g := h.read
    obtain ⟨x, r, rfl, v, a, _⟩ := h.header
    have e := varint_append v r
    obtain ⟨c, l, rfl⟩ := List.exists_cons_of_ne_nil v.1.ne
    rw [List.cons_append] at e g ⊢
    rw [read_cons, e]
    split
    · rename_i q; simp only [Option.some.injEq, Prod.mk.injEq] at q; omega
    · exact g
/-- A block has one output. -/
theorem Block.unique {dict b out out'} (h : Block dict b out) (g : Block dict b out') : out = out' := Option.some.inj (h.read.symm.trans g.read)
end Minlz.Fmt
