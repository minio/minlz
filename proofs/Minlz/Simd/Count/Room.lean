import Minlz.Spec.Count
import Minlz.Simd.Op
/-! What the counts of a chunk's streams say about its operations: how much of each stream they use, how many literals, and how long the
output is after them. So a loop that has the counts knows whether there is room for the operations before it runs one. -/
namespace Minlz.Simd
variable {c : Chunk} {p : Pos} {n i : Nat}

theorem total_mono (g : Nat → Nat) (f : Nat → Asm.Byte) {m n : Nat} (h : m ≤ n) : total g f m ≤ total g f n := by
  induction h with
  | refl => exact Nat.le_refl _
  | step _ ih => rw [total]; omega

/-- The operations with literals and those with a new offset, among the first `n`. -/
def lits (c : Chunk) (n : Nat) : Nat := total (one (· / 2 % 2 = 1)) c.tok n
def news (c : Chunk) (n : Nat) : Nat := total (one (· % 2 = 0)) c.tok n
/-- The escapes that the lengths of matches have, and those that the lengths of literals have, up to length `l`. -/
def escM (c : Chunk) (n : Nat) : Nat := total (one (· / 4 = 33)) c.tok n
def escL (c : Chunk) (l : Nat) : Nat := total (one (· = 33)) c.ll l
/-- Go code counts the operations that repeat an offset. -/
theorem news_eq (c : Chunk) (n : Nat) : news c n + total (one (· % 2 = 1)) c.tok n = n := by
  induction n with
  | zero => rfl
  | succ n ih => simp only [news, total, one, decide_eq_true_eq] at *; split <;> split <;> omega

/-- Where the operations are after `i` of them, `q`, by the counts of what they have read. They began at `p`, with all of the streams. -/
structure At (c : Chunk) (p : Pos) (i : Nat) (q : Pos) : Prop where
  ll : q.ll = lits c i
  sym : q.sym = news c i
  bit : q.bit = total symBits c.sym q.sym
  esc : q.esc = escM c i + escL c q.ll
  len : q.len = p.len + total (· / 4) c.tok i + total id c.ll q.ll + total id c.esc q.esc
  /-- The literals' escapes are among the escapes, and are at most 255 each. -/
  lit : p.lit ≤ q.lit ∧ q.lit ≤ p.lit + total id c.ll q.ll + total id c.esc q.esc ∧ q.lit ≤ p.lit + total id c.ll q.ll + 255 * escL c q.ll

/-- All values of the streams are valid, as far as `n` operations read them. -/
structure Valid (c : Chunk) (n : Nat) : Prop where
  tok : TokOk c.tok n
  ll : LLOk c.ll (lits c n)
  sym : SymOk c.sym (news c n)

theorem Valid.good (v : Valid c n) (h : i < n) {q : Pos} (a : At c p i q) : Good c i q := by
  have l := total_mono (one (· / 2 % 2 = 1)) c.tok (show i + 1 ≤ n from h)
  have s := total_mono (one (· % 2 = 0)) c.tok (show i + 1 ≤ n from h)
  simp only [total, one, decide_eq_true_eq] at l s
  refine ⟨v.tok i h, fun e => v.ll _ ?_, fun e => v.sym _ ?_⟩
  · rw [a.ll]; simp only [e, ite_true] at l; simp only [lits]; omega
  · rw [a.sym]; simp only [e, ite_true] at s; simp only [news]; omega

/-- A length, with the escapes that it has read. -/
theorem length_ok {code e : Nat} (h : code ≤ 33) : (length c code e).1 + total id c.esc e = code + total id c.esc (length c code e).2 ∧
    (length c code e).2 = e + one (· = 33) code ∧ code ≤ (length c code e).1 ∧ (length c code e).1 ≤ code + 255 * one (· = 33) code := by
  unfold length; split
  · next h' => have : one (· = 33) code = 0 := by simp only [one, decide_eq_true_eq]; rw [ite_eq_right (by omega)]
               dsimp only; omega
  · next h' =>
    obtain rfl : code = 33 := by omega
    have := (c.esc e).isLt
    have : one (· = 33) 33 = 1 := rfl
    dsimp only [total, id]; omega
theorem litLen_ok {i : Nat} {q : Pos} (g : Good c i q) : (litLen c (c.tok i).toNat q).1 + total id c.ll q.ll + total id c.esc q.esc =
      total id c.ll (q.ll + (c.tok i).toNat / 2 % 2) + total id c.esc (litLen c (c.tok i).toNat q).2 ∧
    (litLen c (c.tok i).toNat q).2 + escL c q.ll = q.esc + escL c (q.ll + (c.tok i).toNat / 2 % 2) ∧
    (litLen c (c.tok i).toNat q).1 + total id c.ll q.ll + 255 * escL c q.ll ≤ total id c.ll (q.ll + (c.tok i).toNat / 2 % 2) + 255 * escL c (q.ll + (c.tok i).toNat / 2 % 2) := by
  by_cases l : (c.tok i).toNat / 2 % 2 = 1
  · have := length_ok (c := c) (e := q.esc) (g.ll l).2
    rw [litLen, ite_eq_left l, l]; simp only [escL, total, id] at *; omega
  · rw [litLen, ite_eq_right l, show (c.tok i).toNat / 2 % 2 = 0 by omega, Nat.add_zero]; dsimp only; omega

theorem Valid.next (v : Valid c n) (h : i < n) {q : Pos} (a : At c p i q) : At c p (i + 1) (adv c (c.tok i).toNat q) := by
  have g := v.good h a
  obtain ⟨a1, a2, a3, a4, a5, a6, a7, a8⟩ := a
  have t := g.tok
  obtain ⟨m1, m2, m3, _⟩ := length_ok (c := c) (code := (c.tok i).toNat / 4) (e := (litLen c (c.tok i).toNat q).2) (by omega)
  obtain ⟨l1, l2, l3⟩ := litLen_ok g
  have e1 : lits c (i + 1) = lits c i + (c.tok i).toNat / 2 % 2 := by
    simp only [lits, total, one, decide_eq_true_eq]; split <;> omega
  have e2 : news c (i + 1) = if (c.tok i).toNat % 2 = 1 then news c i else news c i + 1 := by
    simp only [news, total, one, decide_eq_true_eq]; split <;> split <;> omega
  have e3 : escM c (i + 1) = escM c i + one (· = 33) ((c.tok i).toNat / 4) := rfl
  have e4 : total (· / 4) c.tok (i + 1) = total (· / 4) c.tok i + (c.tok i).toNat / 4 := rfl
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩ <;> dsimp only [adv, matchLen]
  · omega
  · rw [e2, a2]
  · split
    · exact a3
    · rw [total, a3]
  · omega
  · omega
  · omega
  · omega
  · omega

/-- **The counts say where the operations are**, after any number of them, if they begin at the start of the streams. -/
theorem Valid.at (v : Valid c n) (h0 : p.ll = 0 ∧ p.sym = 0 ∧ p.esc = 0 ∧ p.bit = 0) : ∀ i, i ≤ n → At c p i (go c 0 i p)
  | 0, _ => by
    obtain ⟨h1, h2, h3, h4⟩ := h0
    refine ⟨h1, h2, ?_, ?_, ?_, ?_⟩ <;> simp only [go, h1, h2, h3, h4, escM, escL, total] <;> omega
  | i + 1, h => by
    have := v.next (by omega) (v.at h0 i (by omega))
    rw [go_snoc, Nat.zero_add]; exact this
/-- And every value that they read is valid. -/
theorem Valid.goods (v : Valid c n) (h0 : p.ll = 0 ∧ p.sym = 0 ∧ p.esc = 0 ∧ p.bit = 0) (h : i < n) : Good c i (go c 0 i p) :=
  v.good h (v.at h0 i (by omega))
/-- What the loops compare with the room that there is: where the output ends, exactly, and the most literals that are read. -/
theorem Valid.end (v : Valid c n) (h0 : p.ll = 0 ∧ p.sym = 0 ∧ p.esc = 0 ∧ p.bit = 0) :
    let l := lits c n; let e := escM c n + escL c l; let q := go c 0 n p
    q.ll = l ∧ q.sym = news c n ∧ q.esc = e ∧ q.bit = total symBits c.sym (news c n) ∧
      q.len = p.len + total (· / 4) c.tok n + total id c.ll l + total id c.esc e ∧
      q.lit ≤ p.lit + total id c.ll l + min (total id c.esc e) (255 * escL c l) := by
  have a := v.at h0 n (Nat.le_refl _)
  obtain ⟨a1, a2, a3, a4, a5, a6, a7, a8⟩ := a
  rw [a1] at a4 a5 a7 a8; rw [a4] at a5 a7; rw [a2] at a3
  exact ⟨a1, a2, a4, a3, a5, by omega⟩
end Minlz.Simd
