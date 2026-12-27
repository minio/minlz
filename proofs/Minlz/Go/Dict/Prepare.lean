import Minlz.Go.Dict.Tables
/-! # Preparing the tables of an assembly encoder with a dictionary

What a dictionary keeps, `masterBytes`, and what a block starts with, `prepareBytes`, have only zeros and positions before the block. -/
open Go2Lean Std.WP
namespace minlz
go_spec dictClass.insertBytes.correct

theorem placed_iff {d : dictClass} {t : Slice UInt8} {n : Int64} : placed (some d) t n ↔ ∀ i : Nat, wd d * (i + 1) ≤ t.data.size → (ent (wd d) t i : Int) < max n.toInt 1 := by
  constructor
  · rintro ⟨_, h, k⟩; cases h; exact k
  · exact fun k => ⟨d, rfl, k⟩
/-- Tables whose entries are positions still have only positions after an insertion. -/
theorem placed_written {c : Option dictClass} {t t0 : Slice UInt8} {to n : Int64} (W : written c t t0 to) (P : placed c t0 n) (h : to.toInt ≤ n.toInt) : placed c t n := by
  have W' := W
  obtain ⟨d, rfl, _⟩ := W'
  obtain ⟨w0, w1⟩ := written_iff.1 W
  refine placed_iff.2 fun i hi => ?_
  have := placed_iff.1 P i (by rw [← w0]; exact hi)
  rcases w1 i hi with e | e
  · rw [e]; exact this
  · omega
theorem sized_eq {c : Option dictClass} {t t0 : Slice UInt8} (h : t.data.size = t0.data.size) (S : sized c t0) : sized c t := by
  obtain ⟨d, e, a, b, f, g⟩ := S
  exact ⟨d, e, a, b, f, by rw [show t.size = t0.size from h]; exact g⟩
theorem sized_written {c : Option dictClass} {t t0 : Slice UInt8} {to : Int64} (W : written c t t0 to) (S : sized c t0) : sized c t := by
  obtain ⟨d, rfl, h, _⟩ := W; exact sized_eq h S
theorem sized_whole {c : Option dictClass} {t : Slice UInt8} {n : Int64} (S : shaped c) (W : whole c n) (h : (t.data.size : Int) = n.toInt) : sized c t := by
  obtain ⟨d, rfl, a, b, f⟩ := S; obtain ⟨_, e, g⟩ := W; cases e
  exact ⟨d, rfl, a, b, f, h.trans g⟩
/-- Two tables of a class have the same size. -/
theorem sized_size {c : Option dictClass} {t t0 : Slice UInt8} (S : sized c t) (S0 : sized c t0) : t.data.size = t0.data.size := by
  obtain ⟨d, rfl, _, _, _, g⟩ := S; obtain ⟨_, e, _, _, _, g0⟩ := S0; cases e
  exact_mod_cast g.trans g0.symm
theorem ent_zero {w : Nat} {s : Slice UInt8} {i : Nat} (h : ∀ j : Nat, s.data[j]! = 0) : ent w s i = 0 := by
  unfold ent
  rw [show (List.range w).map (fun j => s.at! (w * i + j)) = List.replicate w 0 from List.ext_getElem (by simp) fun j _ _ => by simpa using h (w * i + j)]
  rw [Binary.leValue, List.reverse_replicate]
  clear h
  induction w with
  | zero => rfl
  | succ w ih => simpa [List.replicate_succ, Binary.beValue] using ih
theorem placed_zero {c : Option dictClass} {t : Slice UInt8} {n : Int64} (S : sized c t) (h : ∀ j : Nat, t.data[j]! = 0) : placed c t n := by
  obtain ⟨d, rfl, _⟩ := S
  exact placed_iff.2 fun i _ => by rw [ent_zero h]; omega

theorem shaped_two {d : dictClass} (S : shaped (some d)) : d.tabs.data.size = 2 := by obtain ⟨_, e, n, _⟩ := S; cases e; exact n
theorem whole_iff {d : dictClass} {n : Int64} : whole (some d) n ↔ n.toInt = (wd d : Int) * (2 ^ (d.tabs.at! 0).bits.toNat + if (d.tabs.at! 1).bits = 0 then 0 else 2 ^ (d.tabs.at! 1).bits.toNat) := by
  constructor
  · rintro ⟨_, h, k⟩; cases h; unfold wd; split at k <;> split <;> first | contradiction | exact k
  · intro k; refine ⟨d, rfl, ?_⟩; unfold wd at k; split at k <;> split <;> first | contradiction | exact k
theorem shaped_kind {d : dictClass} (S : shaped (some d)) : d.kind = 3 ∨ d.kind = 4 := by obtain ⟨_, e, _, k, _⟩ := S; cases e; exact k
theorem tab_bits {d : dictClass} {i : Int64} (S : shaped (some d)) (i0 : 0 ≤ i.toInt) (i1 : i.toInt < 2) (nz : ¬ (d.tabs.data[i.toInt.toNat]!).bits = 0) :
    8 ≤ (d.tabs.data[i.toInt.toNat]!).bits.toNat ∧ (d.tabs.data[i.toInt.toNat]!).bits.toNat ≤ 17 := by
  obtain ⟨_, e, _, _, t⟩ := S; cases e
  rcases (show i.toInt = 0 ∨ i.toInt = 1 by omega) with e | e <;> rw [e] at nz ⊢
  · exact (t _ (.inl rfl)).2.2
  · exact (t _ (.inr ⟨rfl, nz⟩)).2.2
/-- One table is all there is. -/
theorem whole_one {d : dictClass} {i n : Int64} (S : shaped (some d)) (B : i.toInt < 2 → before (some d) i n) (i0 : 0 ≤ i.toInt) (i1 : i.toInt < 2) (z : (d.tabs.data[i.toInt.toNat]!).bits = 0) : i.toInt = 1 ∧ whole (some d) n := by
  obtain ⟨b0, b1⟩ := before_iff.1 (B i1)
  obtain ⟨_, e, _, _, t⟩ := S; cases e
  rcases (show i.toInt = 0 ∨ i.toInt = 1 by omega) with e | e
  · rw [e] at z; have := (t _ (.inl rfl)).2.2.1
    rw [show (d.tabs.at! 0).bits = 0 from z] at this; exact absurd this (by decide)
  · rw [e] at z
    refine ⟨e, whole_iff.2 ?_⟩
    rw [(b1 e).2, ite_eq_left (show (d.tabs.at! 1).bits = 0 from z), Int.add_zero]
/-- What the bytes of one more table make of the size. -/
theorem size_next {d : dictClass} {i n y : Int64} (S : shaped (some d)) (B : i.toInt < 2 → before (some d) i n) (i0 : 0 ≤ i.toInt) (i1 : i.toInt < 2) (nz : ¬ (d.tabs.data[i.toInt.toNat]!).bits = 0)
    (hy : y.toInt = (wd d : Int) * 2 ^ (d.tabs.data[i.toInt.toNat]!).bits.toNat) :
    (i.toInt + 1 < 2 → before (some d) (i + 1) (n + y)) ∧ (i.toInt + 1 = 2 → whole (some d) (n + y)) := by
  refine ⟨fun h => before_next B i0 (by rw [succ_i i0 i1]; exact h) nz i1 hy, fun h => whole_iff.2 ?_⟩
  have e : i.toInt = 1 := by omega
  obtain ⟨_, b1⟩ := before_iff.1 (B i1)
  obtain ⟨_, q, _, _, t⟩ := S; cases q
  rw [e] at nz hy
  have nz : ¬ (d.tabs.at! 1).bits = 0 := nz
  have hy : y.toInt = (wd d : Int) * 2 ^ (d.tabs.at! 1).bits.toNat := hy
  have a := (t _ (.inl rfl)).2.2.2; have b := (t _ (.inr ⟨rfl, nz⟩)).2.2.2
  have a' : (2 : Int) ^ (d.tabs.at! 0).bits.toNat ≤ 2 ^ 17 := by exact_mod_cast Nat.pow_le_pow_right (by omega : 0 < 2) a
  have b' : (2 : Int) ^ (d.tabs.at! 1).bits.toNat ≤ 2 ^ 17 := by exact_mod_cast Nat.pow_le_pow_right (by omega : 0 < 2) b
  have a0 : 0 < (2 : Int) ^ (d.tabs.at! 0).bits.toNat := Int.pow_pos (by omega)
  have b0 : 0 < (2 : Int) ^ (d.tabs.at! 1).bits.toNat := Int.pow_pos (by omega)
  rw [Int64.toInt_add, (b1 e).2, hy, ite_eq_right nz]
  generalize (2 : Int) ^ (d.tabs.at! 0).bits.toNat = x at *
  generalize (2 : Int) ^ (d.tabs.at! 1).bits.toNat = z at *
  rcases (show wd d = 2 ∨ wd d = 4 by unfold wd; split <;> simp) with w | w <;> (rw [w, Int.bmod_eq_of_le (by omega) (by omega)]; omega)

theorem dictClass.size.correct : dictClass.size.spec := by
  intro c
  vcgen [dictClass.size]
  all_goals tidy
  all_goals try simp only [forall_const, true_implies, reduceCtorEq, false_implies] at *
  all_goals go_split_ands
  case vc1 => rintro rfl; obtain ⟨_, e, _⟩ := ‹shaped none›; cases e
  all_goals have S := ‹shaped (some _)›
  all_goals have n2 := shaped_two S
  all_goals try first
    | omega
    | assumption
  all_goals repeat' apply And.intro
  all_goals try intro _
  all_goals try first
    | omega
    | assumption
    | exact before_iff.2 ⟨fun _ => rfl, fun h => absurd h (by decide)⟩
    | (rw [Int.bmod_eq_of_le (by omega) (by omega)]; omega)
  all_goals first
    | exact absurd ‹(0 : Int) = 2› (by decide)
    | exact ‹Int64.toInt _ = 2 → _› (by omega)
    | (have z := ‹dictTab.bits _ = 0›
       obtain ⟨i1, w⟩ := whole_one S (by assumption) (by assumption) (by omega) z
       first | omega | exact w)
    | (have nz := ‹¬ dictTab.bits _ = 0›
       obtain ⟨l, u⟩ := tab_bits S (by assumption) (by omega) nz
       first
       | refine (size_next S (by assumption) (by assumption) (by omega) nz ?_).1 (by assumption)
       | refine (size_next S (by assumption) (by assumption) (by omega) nz ?_).2 (by assumption)
       rw [ite_eq_left (by omega)]
       first
       | (rw [show wd _ = 2 from ite_eq_left ‹_ = (3 : UInt8)›]; exact shl2 _ u l)
       | (rw [show wd _ = 4 from ite_eq_right ‹¬ _ = (3 : UInt8)›]; exact shl4 _ u l))
    | exact absurd (shaped_kind S) (by simp [*])
go_spec dictClass.size.correct
theorem dictClass.masterBytes.correct : dictClass.masterBytes.spec := by
  intro c content
  vcgen [dictClass.masterBytes]
  all_goals go_norm
  case vc1 => obtain ⟨d, rfl, _⟩ := ‹shaped c›; obtain ⟨_, e, h⟩ := ‹whole _ _›; rw [h]; (have p : ∀ k : Nat, (0 : Int) ≤ 2 ^ k := fun k => Int.le_of_lt (Int.pow_pos (by omega))); split <;> split <;> first | exact Int.mul_nonneg (by omega) (Int.add_nonneg (p _) (p _)) | exact Int.mul_nonneg (by omega) (Int.add_nonneg (p _) (by omega))
  case vc2 => omega
  case vc3 => omega
  case vc4 => exact sized_whole ‹_› ‹_› (‹_ ∧ _›).1
  all_goals obtain ⟨h0, h1⟩ := ‹(_ : Int) = Int64.toInt _ ∧ _›
  all_goals have W := (‹written _ _ _ _ ∧ _›).1
  case vc5 => exact sized_written W (sized_whole ‹_› ‹_› h0)
  case vc6 =>
    subst_vars
    refine placed_written W (placed_zero (sized_whole ‹_› ‹_› h0) h1) ?_
    rw [Int64.toInt_ofInt, show Int64.size = 2 ^ 64 from rfl, Int.bmod_eq_of_le (by omega) (by omega)]; go_norm; omega
theorem sub7 {s : Int64} (h : 0 ≤ s.toInt) : (s - 7).toInt ≤ s.toInt := by
  have := s.toInt_lt
  rw [Int64.toInt_sub, show (7 : Int64).toInt = 7 from rfl, Int.bmod_eq_of_le (by omega) (by omega)]; omega
/-- A cleared table has zeros. -/
theorem zeros {t s : Slice UInt8} (h0 : t.data.size = s.data.size) (h : ∀ k : Nat, k < s.data.size → t.data[k]! = 0) (k : Nat) : t.data[k]! = 0 := by
  by_cases l : k < s.data.size
  · exact h k l
  · rw [getElem!_neg t.data k (by omega)]; rfl
/-- A copy of a table has its entries. -/
theorem placed_copy {c : Option dictClass} {t t0 m : Slice UInt8} {n : Int64} (S : sized c t0) (S0 : sized c m) (P : placed c m n) (h0 : t.data.size = t0.data.size)
    (h : ∀ k : Nat, k < t0.data.size → t.data[k]! = if k < m.data.size then m.data[k]! else t0.data[k]!) : placed c t n := by
  have z := sized_size S S0
  obtain ⟨d, rfl, k⟩ := P
  refine placed_iff.2 fun i hi => ?_
  rw [h0, z] at hi
  have q := k i hi
  rw [show ent (wd d) t i = ent (wd d) m i from ent_congr fun j hj => ?_]
  · exact q
  · have : wd d * (i + 1) = wd d * i + wd d := Nat.mul_succ (wd d) i
    exact (h _ (by omega)).trans (ite_eq_left (by omega))
theorem dictClass.prepareBytes.correct : dictClass.prepareBytes.spec := by
  intro c setup tab zero master buf s0
  vcgen [dictClass.prepareBytes]
  all_goals tidy
  all_goals have s1 := sub7 ‹0 ≤ Int64.toInt s0›
  all_goals have F : zero = true ∨ (¬setup.toInt = 2 ∧ ¬setup.toInt = 4) ∧ ¬setup.toInt = 1 → placed c tab s0 := by assumption
  all_goals first
    | omega
    | rfl
    | assumption
    | exact sized_eq ‹_› ‹sized c tab›
    | exact sized_written ‹written c _ tab _› ‹sized c tab›
    | exact sized_written ‹written c _ _ s0› ‹sized c tab›
    | exact sized_written ‹written c _ _ s0› (sized_eq ‹_› ‹sized c tab›)
    | exact sized_written ‹written c _ _ (s0 - 7)› (sized_eq ‹_› ‹sized c tab›)
    | exact sized_written ‹written c _ _ s0› (sized_written ‹written c _ _ (s0 - 7)› (sized_eq ‹_› ‹sized c tab›))
    | exact sized_written ‹written c _ _ s0› (sized_written ‹written c _ _ (s0 - 7)› ‹sized c tab›)
    | (refine placed_written ‹written c _ _ s0› ?_ (Int.le_refl _)
       first
       | exact placed_copy ‹sized c tab› ‹sized c master› ‹placed c master s0› ‹_› ‹_›
       | exact placed_written ‹written c _ _ (s0 - 7)› (placed_zero (sized_eq ‹_› ‹sized c tab›) (zeros ‹_› ‹_›)) s1
       | exact placed_written ‹written c _ tab (s0 - 7)› (F (.inl (by simp_all))) s1
       | exact F (.inr ⟨by simp_all, by assumption⟩))
end minlz
