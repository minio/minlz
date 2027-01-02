import Minlz.Go.Enc.ParsePhrases
import Minlz.Go.Enc.Reset
/-! # A block

`parse` calls the assembly only with an encoder that it can use. -/
open Go2Lean Std.WP
namespace minlz
theorem keys_ne {k : UInt8} (h : ¬ k = 0) : ¬ (k.toNat : Int) = 0 := fun e => h (UInt8.toNat_inj.1 (Int.ofNat.inj e))
/-- `parsePhrases` and `parseDict` get the number of a parser for its level, and `parsePhrases` only with the keys of the level. -/
macro "enc_level" : tactic => `(tactic| first
  | exact .inl (.inl ⟨trivial, ‹_›⟩)
  | exact .inl (.inr ⟨trivial, ‹_›⟩)
  | exact .inr ⟨trivial, ‹_›⟩
  | (have K := (by assumption : True ∧ _ → _) ⟨trivial, keys_ne (by assumption)⟩
     first
     | exact .inl (.inl ⟨trivial, K⟩)
     | exact .inl (.inr ⟨trivial, K⟩)
     | exact .inr ⟨trivial, K⟩))
macro "level_ok" : tactic => `(tactic| (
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
    | (simp only [Bool.true_and, decide_eq_false_iff_not] at *; omega)
    | enc_level))
set_option maxHeartbeats 4000000 in
theorem asmEncoder.superFast.correct : asmEncoder.superFast.spec := by
  intro e src level asm content
  vcgen [asmEncoder.superFast]
  each_goal
    level_ok
go_spec asmEncoder.superFast.correct
set_option maxHeartbeats 4000000 in
theorem asmEncoder.fastest.correct : asmEncoder.fastest.spec := by
  intro e src level asm content
  vcgen [asmEncoder.fastest]
  each_goal
    level_ok
go_spec asmEncoder.fastest.correct
set_option maxHeartbeats 4000000 in
theorem asmEncoder.balanced.correct : asmEncoder.balanced.spec := by
  intro e src level asm content
  vcgen [asmEncoder.balanced]
  each_goal
    level_ok
go_spec asmEncoder.balanced.correct
theorem level_at {level l : Int64} {n : Int} (h : (level &&& -257).toInt = n) (e : l.toInt = n) (k : l = 4 ∨ l = 5 ∨ l = 6) : atLevel level l :=
  atLevel_of ((show ~~~(256 : Int64) = -257 by decide) ▸ Int64.toInt_inj.1 (h.trans e.symm)) k
/-- What `reset` leaves of the keys and the phrase book. -/
theorem sameBook.opened {e e0 : asmEncoder} (S : sameBook e e0) (h : ¬ (e0.keys.toNat : Int) = 0 → ¬ e0.book = none ∧ bookOk e0.book) : opened e := by
  intro k
  rw [S.1] at k
  obtain ⟨n, B⟩ := h (keys_ne k)
  obtain ⟨b, q⟩ := Option.ne_none_iff_exists'.1 n
  rw [q] at B; exact ⟨b, S.2.trans q, B⟩
theorem sameBook.keyed {e e0 : asmEncoder} {n : Int} (S : sameBook e e0) (k : ¬ (e.keys.toNat : Int) = 0) (h : ¬ (e0.keys.toNat : Int) = 0 → (e0.keys.toNat : Int) = n) : (e.keys.toNat : Int) = n := by
  rw [S.1] at k ⊢; exact h k
/-- The contract that the function of level `l` has, whose keys are `n`. -/
abbrev levelSpec (F : Option asmEncoder → Slice UInt8 → Int64 → Bool → Slice UInt8 → GoIO (Option asmEncoder × Slice UInt8)) (l : Int64) (n : Int) : Prop :=
  ∀ (e : Option asmEncoder) (src : Slice UInt8) (level : Int64) (asm : Bool) (content : Slice UInt8),
    ⦃ fun _ => (((((((((e ≠ none) ∧ (opened (e.getD default))) ∧ (0 ≤ (((e.getD default).simdStreams).pos.toInt))) ∧ ((((e.getD default).simdStreams).pos.toInt) ≤ (src.size : Int))) ∧ (((asm = true) ∧ (((e.getD default).keys.toNat : Int) ≠ 0)) → (((e.getD default).keys.toNat : Int) = n))) ∧ (16 ≤ (src.size : Int))) ∧ ((src.size : Int) ≤ 8388608)) ∧ (atLevel level l)) ∧ ((asm = true) → ((((((((((e ≠ none) ∧ (options (e.getD default))) ∧ (counts ((e.getD default).simdStreams) (0 : Int64))) ∧ ((((e.getD default).simdStreams).nTok.toInt) < 32768)) ∧ (((((e.getD default).simdStreams).rep.toInt) ≤ (((e.getD default).simdStreams).pos.toInt)) ∨ ((((e.getD default).simdStreams).rep.toInt) ≤ 1))) ∧ (16 ≤ (src.size : Int))) ∧ ((src.size : Int) ≤ 8388608)) ∧ ((((e.getD default).simdStreams).pos.toInt) ≤ (src.size : Int))) ∧ (((((e.getD default).simdStreams).lits).size : Int) ≤ (src.size : Int))) ∧ (((((e.getD default).simdStreams).nLits.toInt) + (src.size : Int)) ≤ ((((e.getD default).simdStreams).pos.toInt) + ((((e.getD default).simdStreams).lits).size : Int)))))) ∧ (((((e.getD default).simdStreams).pos.toInt) > 0) → ((((0 ≤ (((e.getD default).simdStreams).pos.toInt)) ∧ (((((e.getD default).simdStreams).pos.toInt) + 8) ≤ (content.size : Int))) ∧ (((((e.getD default).simdStreams).pos.toInt) + 7) ≤ (src.size : Int))) ∧ (((((e.getD default).simdStreams).lits).size : Int) = ((src.size : Int) - (((e.getD default).simdStreams).pos.toInt))))) ⦄ F e src level asm content ⦃ fun (e', _) _ => (e' ≠ none) ∧ ((asm = true) → (((e' ≠ none) ∧ (options (e'.getD default))) ∧ (counts ((e'.getD default).simdStreams) (0 : Int64)))) ⦄
/-- `reset`, the function of a level, and `endChunk`: the part of `parse` that each level has. -/
theorem level_run {F} {l : Int64} {n : Int} (S : levelSpec F l n) {d : asmEncoder} {src content : Slice UInt8} {level D s0 rep : Int64} {o : encodeOpts} {asm : Bool}
    (A : asm = true → D.toInt = 0) (R : arrays d.simdStreams) (B : d.big = true ↔ o.bigChunks = true) (a0 : 0 ≤ s0.toInt) (a1 : s0.toInt ≤ (src.size : Int)) (a2 : 16 ≤ (src.size : Int)) (a3 : (src.size : Int) ≤ 8388608)
    (r1 : 1 ≤ rep.toInt) (r2 : rep.toInt ≤ s0.toInt ∨ rep.toInt = 1) (O : (((o.splitLong.toNat : Int) ≤ 2) ∧ ((o.maxLen.toNat : Int) ≤ 3)) ∧ ((o.noOverlap.toNat : Int) ≤ 3))
    (C : s0.toInt > 0 → s0.toInt + 8 ≤ (content.size : Int) ∧ s0.toInt + 7 ≤ (src.size : Int)) (L : atLevel level l)
    (K : ¬ (d.keys.toNat : Int) = 0 → (¬ d.book = none ∧ bookOk d.book) ∧ (d.keys.toNat : Int) = n) :
    ⦃ fun _ => True ⦄ (do
      let r ← liftM (asmEncoder.reset (some d) src D s0 rep o)
      let r_1 ← F r src level asm content
      if asm = true then do
        let x ← liftM (Ptr.get r_1.1)
        let x_1 ← liftM (Ptr.get r_1.1)
        if decide (x.simdStreams.nTok > x_1.tok0) = true then do
          let r_6 ← liftM (asmEncoder.endChunk r_1.1)
          pure (r_6, r_1.2)
        else pure (r_1.1, r_1.2)
      else pure (r_1.1, r_1.2) : GoIO (Option asmEncoder × Slice UInt8)) ⦃ fun r _ => ¬ r.1 = none ⦄ := by
  vcgen [S]
  each_goal
    all_goals go_split_ands
    all_goals first
      | with_reducible assumption
      | omega
      | assumption
      | exact Option.some_ne_none _
      | exact O.1.1
      | exact O.1.2
      | exact O.2
      | exact (‹sameBook _ _›).opened fun k => (K k).1
      | exact (‹sameBook _ _›).keyed (by assumption) fun k => (K k).2
      | exact And.left (‹D.toInt = 0 → _› (A (by assumption)))
      | exact And.right (‹D.toInt = 0 → _› (A (by assumption)))
      | (simp_all; done)
/-- The same without assembly, where `endChunk` is not called. -/
theorem level_off {F : Option asmEncoder → Slice UInt8 → Int64 → Bool → Slice UInt8 → GoIO (Option asmEncoder × Slice UInt8)} {d : asmEncoder} {src content : Slice UInt8} {level D s0 rep : Int64} {o : encodeOpts}
    (h : ⦃ fun _ => True ⦄ (do
      let r ← liftM (asmEncoder.reset (some d) src D s0 rep o)
      let r_1 ← F r src level false content
      if false = true then do
        let x ← liftM (Ptr.get r_1.1)
        let x_1 ← liftM (Ptr.get r_1.1)
        if decide (x.simdStreams.nTok > x_1.tok0) = true then do
          let r_6 ← liftM (asmEncoder.endChunk r_1.1)
          pure (r_6, r_1.2)
        else pure (r_1.1, r_1.2)
      else pure (r_1.1, r_1.2) : GoIO (Option asmEncoder × Slice UInt8)) ⦃ fun r _ => ¬ r.1 = none ⦄) :
    ⦃ fun _ => True ⦄ (do
      let r ← liftM (asmEncoder.reset (some d) src D s0 rep o)
      let r_1 ← F r src level false content
      pure (r_1.1, r_1.2) : GoIO (Option asmEncoder × Slice UInt8)) ⦃ fun r _ => ¬ r.1 = none ⦄ := by
  simpa only [Bool.false_eq_true, ite_false] using h
/-- Both ways of an `if`, but not of those under a binder, which `split` would take too. -/
theorem ite_given {α : Type} {c : Prop} [Decidable c] {x y : GoIO α} {Q : α → Prop} (h : c → ⦃ fun _ => True ⦄ x ⦃ fun r _ => Q r ⦄) (g : ¬ c → ⦃ fun _ => True ⦄ y ⦃ fun r _ => Q r ⦄) :
    ⦃ fun _ => True ⦄ (if c then x else y) ⦃ fun r _ => Q r ⦄ := by
  by_cases k : c
  · rw [ite_eq_left k]; exact h k
  · rw [ite_eq_right k]; exact g k
/-- The paths of `parse` for one level. -/
macro "parse_paths" level:ident h4:ident h5:ident hx:ident : tactic => `(tactic| (
  by_cases hd : ($level &&& 256) ≠ 0
  all_goals simp only [hd, $h4:ident, $h5:ident, $hx:ident, modify_eq, get_some, liftM_pure, bind_assoc, pure_bind, ite_true, ite_false, simdNoOverlap, simdEncAsm, simdLongRuns, show ¬ (-1 : Int64) = 0 by decide, show ¬ (5 : Int64) = 4 by decide, ne_eq, not_true_eq_false, not_false_eq_true, decide_true, decide_false, Bool.not_false, Bool.true_and, Bool.and_true, Bool.and_false, Bool.false_and, Bool.false_eq_true, false_and, true_and]
  all_goals repeat' (with_reducible refine ite_given (Q := fun r : Option asmEncoder × Slice UInt8 => ¬ r.1 = none) (fun _ => ?_) (fun _ => ?_))
  all_goals try exact Triple.pure _ (fun _ _ => Option.some_ne_none _)))
macro "level_leaf" S:term:max R:ident B:ident a0:ident a1:ident a2:ident a3:ident r1:ident r2:ident O:ident C:ident L:ident K:term : tactic => `(tactic| first
  | with_reducible_and_instances exact level_run (D := 0) $S (fun _ => rfl) $R $B $a0 $a1 $a2 $a3 $r1 $r2 $O $C $L $K
  | exact level_off (level_run (D := -1) $S (fun h => absurd h (by decide)) $R $B $a0 $a1 $a2 $a3 $r1 $r2 $O $C $L $K)
  | exact level_run (D := 0) $S (fun _ => rfl) $R $B $a0 $a1 $a2 $a3 $r1 $r2 $O $C $L $K
  )
set_option maxHeartbeats 4000000 in
theorem asmEncoder.parse.correct : asmEncoder.parse.spec := by
  intro e src level s0 rep keys sink o content
  refine io_given fun p => ?_
  rcases e with _ | d
  · exact absurd rfl p.1.1.1.1.1.1.1.1.1
  obtain ⟨x, hx⟩ : ∃ x, simdSplitBelow.get (conv o.noOverlap : Int64) = pure x := by
    have : o.noOverlap.toNat < 4 := by have := p.2.1.1.2; omega
    generalize o.noOverlap = v at *
    have h : v = 0 ∨ v = 1 ∨ v = 2 ∨ v = 3 := by
      simp only [← UInt8.toNat_inj]; show v.toNat = 0 ∨ v.toNat = 1 ∨ v.toNat = 2 ∨ v.toNat = 3; omega
    rcases h with rfl | rfl | rfl | rfl <;> exact ⟨_, rfl⟩
  have hl : (level &&& ~~~256 = 4 ∧ level &&& ~~~256 ≠ 5 ∧ level &&& ~~~256 ≠ 6) ∨ (level &&& ~~~256 ≠ 4 ∧ level &&& ~~~256 = 5 ∧ level &&& ~~~256 ≠ 6) ∨ (level &&& ~~~256 ≠ 4 ∧ level &&& ~~~256 ≠ 5) := by
    generalize level &&& ~~~256 = t
    by_cases a : t = 4
    · subst a; decide
    · by_cases b : t = 5
      · subst b; decide
      · exact .inr (.inr ⟨a, b⟩)
  unfold asmEncoder.parse
  obtain ⟨⟨⟨⟨⟨⟨⟨⟨⟨_, R⟩, B⟩, a0⟩, a1⟩, a2⟩, a3⟩, r1⟩, r2⟩, ⟨O, C⟩, K⟩ := p
  rcases hl with ⟨h4, h5, h6⟩ | ⟨h4, h5, h6⟩ | ⟨h4, h5⟩
  · have L := atLevel_of h4 (by decide)
    parse_paths level h4 h5 hx
    all_goals have K := fun k : ¬ (keys.toNat : Int) = 0 => And.intro (K k).1.1.1 ((K k).1.1.2 L)
    all_goals level_leaf asmEncoder.superFast.correct R B a0 a1 a2 a3 r1 r2 O C L K
  · have L := atLevel_of h5 (by decide)
    parse_paths level h4 h5 hx
    all_goals have K := fun k : ¬ (keys.toNat : Int) = 0 => And.intro (K k).1.1.1 ((K k).1.2 L)
    all_goals level_leaf asmEncoder.fastest.correct R B a0 a1 a2 a3 r1 r2 O C L K
  · parse_paths level h4 h5 hx
    all_goals have L := atLevel_of (l := 6) (by assumption) (by decide)
    all_goals have K := fun k : ¬ (keys.toNat : Int) = 0 => And.intro (K k).1.1.1 ((K k).2 L)
    all_goals level_leaf asmEncoder.balanced.correct R B a0 a1 a2 a3 r1 r2 O C L K
go_spec asmEncoder.parse.correct
end minlz
