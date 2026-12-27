import Minlz.Format.Read
/-! Numbers in bytes: what `Read.lean` reads is what the format has, and only that. -/
namespace Minlz.Fmt
open Minlz.Block (Byte Book num)

theorem byte_toNat {n} (h : n < 256) : (byte n).toNat = n := by simp only [byte, BitVec.toNat_ofNat]; omega
theorem byte_of (b : Byte) : byte b.toNat = b := by simp [byte]
theorem byte_eq {b : Byte} {n} (h : b.toNat = n) : b = byte n := by rw [← h, byte_of]
theorem le_length (k n) : (le k n).length = k := by induction k generalizing n with | zero => rfl | succ k ih => simp [le, ih]
theorem number_le {k n} (h : n < 256 ^ k) : number (le k n) = n := by
  induction k generalizing n with
  | zero => simp only [Nat.pow_zero] at h; simp only [le, number]; omega
  | succ k ih =>
    rw [Nat.pow_succ] at h
    have : n / 256 < 256 ^ k := Nat.div_lt_of_lt_mul (by rw [Nat.mul_comm]; exact h)
    simp only [le, number, ih this, byte, BitVec.toNat_ofNat]; omega
theorem number_lt (l : List Byte) : number l < 256 ^ l.length := by
  induction l with
  | nil => simp [number]
  | cons b l ih => have := b.isLt; simp only [number, List.length_cons, Nat.pow_succ]; omega
theorem le_number (l : List Byte) : le l.length (number l) = l := by
  induction l with
  | nil => rfl
  | cons b l ih =>
    have := b.isLt
    have e : (b.toNat + 256 * number l) / 256 = number l := by omega
    have f : byte (b.toNat + 256 * number l) = b := by apply BitVec.eq_of_toNat_eq; simp only [byte, BitVec.toNat_ofNat]; omega
    simp only [List.length_cons, le, number, e, f, ih]
theorem le_take {k n} (h : n < 256 ^ k) (r : List Byte) : number ((le k n ++ r).take k) = n ∧ (le k n ++ r).drop k = r := by
  have := le_length k n
  exact ⟨by rw [List.take_append_of_le_length (by omega), List.take_of_length_le (by omega), number_le h],
    by rw [List.drop_append_of_le_length (by omega), List.drop_of_length_le (by omega), List.nil_append]⟩

theorem num_append (x r : List Byte) : num x.length (x ++ r) = some (number x, r) := by
  induction x with
  | nil => rfl
  | cons b x ih => simp only [List.length_cons, List.cons_append, num, ih, Option.map_some, number]
theorem num_some {k s n r} (h : num k s = some (n, r)) : ∃ x, x.length = k ∧ s = x ++ r ∧ n = number x := by
  induction k generalizing s n with
  | zero => cases h; exact ⟨[], rfl, rfl, rfl⟩
  | succ k ih =>
    cases s with
    | nil => cases h
    | cons b s =>
      simp only [num, Option.map_eq_some_iff] at h
      obtain ⟨⟨m, r'⟩, h, e⟩ := h; cases e
      obtain ⟨x, l, e, q⟩ := ih h
      exact ⟨b :: x, by simp [l], by simp [e], by simp [number, q]⟩

/-! ### Varints -/
theorem digits_append {a v} (h : Digits a v) (r) : digits (a ++ r) = some (v, r) := by
  induction h with
  | last h => simp [digits, h]
  | more h _ ih => simp [digits, Nat.not_lt.2 h, ih]
theorem digits_some {l v r} (h : digits l = some (v, r)) : ∃ a, Digits a v ∧ l = a ++ r := by
  induction l generalizing v r with
  | nil => cases h
  | cons b l ih =>
    simp only [digits] at h; split at h
    · cases h; exact ⟨[b], .last ‹_›, rfl⟩
    · simp only [Option.map_eq_some_iff] at h
      obtain ⟨⟨v', r'⟩, h, e⟩ := h; cases e
      obtain ⟨a, d, e⟩ := ih h
      exact ⟨b :: a, .more (Nat.not_lt.1 ‹_›) d, by simp [e]⟩
theorem Digits.ne {a v} (h : Digits a v) : a ≠ [] := by cases h <;> simp
theorem varint_append {a v} (h : Varint a v) (r) : varint (a ++ r) = some (v, r) := by
  obtain ⟨d, l, v'⟩ := h
  simp [varint, digits_append d, l, v']
theorem varint_some {l v r} (h : varint l = some (v, r)) : ∃ a, Varint a v ∧ l = a ++ r := by
  simp only [varint, Option.bind_eq_some_iff] at h
  obtain ⟨⟨v', r'⟩, h, e⟩ := h
  obtain ⟨a, d, q⟩ := digits_some h
  dsimp only at e; split at e
  · cases e; exact ⟨a, ⟨d, by rename_i c; simp [q] at c; exact c.1, by rename_i c; exact c.2⟩, q⟩
  · cases e
theorem Varint.unique {a b v w x y} (h : Varint a v) (g : Varint b w) (e : a ++ x = b ++ y) : v = w ∧ a = b ∧ x = y := by
  have := varint_append h x; rw [e, varint_append g y] at this; cases this
  exact ⟨rfl, List.append_cancel_right e, rfl⟩
theorem reverse_append {a v} (h : Reverse a v) (r) : reverse (r ++ a) = some (v, r) := by
  simp [reverse, varint_append h]
theorem reverse_some {l v r} (h : reverse l = some (v, r)) : ∃ a, Reverse a v ∧ l = r ++ a := by
  simp only [reverse, Option.map_eq_some_iff] at h
  obtain ⟨⟨v', r'⟩, h, e⟩ := h; cases e
  obtain ⟨a, d, q⟩ := varint_some h
  exact ⟨a.reverse, by simpa [Reverse] using d, by rw [← List.reverse_reverse l, q]; simp⟩
theorem readSection_of {recs data out} (h : Section recs data out) : readSection out = some (recs, data) := by
  obtain ⟨s, h, rfl⟩ := h
  rw [readSection, reverse_append h]; simp
theorem section_of {recs data out} (h : readSection out = some (recs, data)) : Section recs data out := by
  simp only [readSection, Option.bind_eq_some_iff] at h
  obtain ⟨⟨n, r⟩, h, e⟩ := h
  obtain ⟨a, d, rfl⟩ := reverse_some h
  dsimp only at e; split at e
  · cases e; refine ⟨a, ?_, by rw [List.take_append_drop]⟩
    have : (r.drop (r.length - n)).length = n := by simp; omega
    rwa [this]
  · cases e
end Minlz.Fmt
