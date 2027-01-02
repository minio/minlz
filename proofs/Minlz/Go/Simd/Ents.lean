import Minlz.Go.Simd.Moves
/-! # What the operations of a chunk with entries move

The same as Moves.lean says, for runs that copy entries of a phrase book: those have between 0 and 64 bytes each. -/
open Go2Lean Std.WP
namespace minlz
open Lean Elab Tactic in
/-- Clears what `vcgen +jp` leaves of the code after each branch. -/
macro "clear_jp" : tactic => `(tactic| run_tac liftMetaTactic fun g => g.withContext do
  let mut g := g
  for d in (← getLCtx).foldr (fun d l => l ++ [d]) [] do
    if (toString d.userName.eraseMacroScopes).startsWith "__do_jp" then g ← g.tryClear d.fvarId
  return [g])
variable {d : simdChunk} {st st0 : Option (Slice Int64)}
/-- How many of the first `i` operations copy an entry. -/
def Hs (d : simdChunk) (i : Nat) : Nat := (List.range i).countP fun k => 136 ≤ (d.tok.data[k]!).toNat
theorem entsTo_eq {k : Int64} : entsTo (some d) k = (Hs d k.toInt.toNat : Nat) := rfl
theorem Hs_mono {i j : Nat} (l : i ≤ j) : Hs d i ≤ Hs d j := mono (fun i => by simp only [Hs, countP_succ]; omega) l
theorem len_toInt : d.tok.len.toInt = d.tok.data.size := Int64.toInt_ofNat_of_lt d.tok.size_lt
theorem ents_all : lenTo (some d) d.tok.len = lenAll (some d) ∧ readTo (some d) d.tok.len = readAll (some d) ∧ entsTo (some d) d.tok.len = entsAll (some d) := ⟨rfl, rfl, rfl⟩
/-- Between operations `k` and `n`, all that counts grows. -/
theorem ents_le {k n : Int64} (l : k.toInt ≤ n.toInt) : lenTo (some d) k ≤ lenTo (some d) n ∧ readTo (some d) k ≤ readTo (some d) n ∧ entsTo (some d) k ≤ entsTo (some d) n := by
  have := read_le (c := some d) l
  have := Hs_mono (d := d) (show k.toInt.toNat ≤ n.toInt.toNat by omega)
  simp only [entsTo_eq]; omega
/-- Where operation `k` is among all of them. -/
theorem ents_at (k : Int64) : (k.toInt ≤ d.tok.data.size → lenTo (some d) k ≤ lenAll (some d) ∧ readTo (some d) k ≤ readAll (some d) ∧ entsTo (some d) k ≤ entsAll (some d)) ∧
    (d.tok.data.size ≤ k.toInt → lenAll (some d) ≤ lenTo (some d) k ∧ readAll (some d) ≤ readTo (some d) k ∧ entsAll (some d) ≤ entsTo (some d) k) ∧
    0 ≤ lenTo (some d) k ∧ 0 ≤ readTo (some d) k ∧ 0 ≤ entsTo (some d) k ∧ lenTo (some d) 0 = 0 ∧ readTo (some d) 0 = 0 ∧ entsTo (some d) 0 = 0 := by
  obtain ⟨a, b, c⟩ := ents_all (d := d); rw [← a, ← b, ← c, ← len_toInt]
  have := read_le (c := some d) (Int.le_refl k.toInt)
  exact ⟨ents_le, ents_le, this.2.2.1, this.1, Int.natCast_nonneg _, (to_zero _).1, (to_zero _).2, rfl⟩
theorem movedEnt.facts {k n : Int64} (h : movedEnt st st0 (some d) k n) :
    ((st0.getD default).data[0]!.toInt + lenTo (some d) n - lenTo (some d) k ≤ (st.getD default).data[0]!.toInt ∧
      (st.getD default).data[0]!.toInt ≤ (st0.getD default).data[0]!.toInt + lenTo (some d) n - lenTo (some d) k + 64 * (entsTo (some d) n - entsTo (some d) k) ∧
      (st.getD default).data[1]!.toInt = (st0.getD default).data[1]!.toInt + readTo (some d) n - readTo (some d) k) ∧
    (k.toInt ≤ n.toInt → lenTo (some d) k ≤ lenTo (some d) n ∧ readTo (some d) k ≤ readTo (some d) n ∧ entsTo (some d) k ≤ entsTo (some d) n) := by
  obtain ⟨s, s0, rfl, rfl, h1, h2, h3⟩ := h
  exact ⟨⟨h1, h2, h3⟩, ents_le⟩
theorem movedEntAll.of {c : Option simdChunk} (a : lastOk st) (b : lastOk st0) (h : (st0.getD default).data[0]!.toInt + lenAll c ≤ (st.getD default).data[0]!.toInt ∧
    (st.getD default).data[0]!.toInt ≤ (st0.getD default).data[0]!.toInt + lenAll c + 64 * entsAll c ∧ (st.getD default).data[1]!.toInt = (st0.getD default).data[1]!.toInt + readAll c) : movedEntAll st st0 c := by
  obtain ⟨s, rfl, _⟩ := a; obtain ⟨s0, rfl, _⟩ := b; exact ⟨s, s0, rfl, rfl, h⟩
/-- No operation reads more literals than it outputs bytes. -/
theorem all_le (c : simdChunk) : 0 ≤ readAll (some c) ∧ readAll (some c) ≤ lenAll (some c) ∧ 0 ≤ entsAll (some c) := by
  have := read_le (c := some c) (Int.le_refl c.tok.len.toInt); rw [len_all.1, len_all.2] at this
  have := (ents_all (d := c)).2.2; rw [entsTo_eq] at this; omega
theorem four.size {s : Slice Int64} (h : four (some s)) : s.data.size = 4 := by obtain ⟨_, e, h⟩ := h; cases e; exact h
theorem four.some (h : four st) : st ≠ none := by obtain ⟨_, rfl, _⟩ := h; exact fun h => nomatch h
/-- A chunk without entries is one whose operations all have matches. -/
theorem plain.of (v : valid (some d)) (h : entsAll (some d) = 0) : plain (some d) := by
  refine ⟨d, rfl, fun k hk => Nat.lt_of_not_le fun q => ?_⟩
  have h : Hs d d.tok.data.size = 0 := by
    have := (ents_all (d := d)).2.2; rw [entsTo_eq, len_toInt, Int.toNat_natCast] at this; omega
  have := List.countP_eq_zero.1 h k (List.mem_range.2 hk)
  exact this (decide_eq_true q)
end minlz
