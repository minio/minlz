import Minlz.Huffman.Tree
/-! # The chunks of a complete code

`Table.build` in internal/pivco/table.go splits the codes of each length into chunks of 2^b codes, and sorts these by the depth of their root. Here is why the result is what the walk in `Tree.lean` asks for. -/
namespace Minlz.Huffman.Build
variable {k : Nat → Nat} {c c' : Nat → Chunk} {x x' : Nat → Nat} {n i j l r t : Nat}
theorem first_congr (h : ∀ i, i < n → c' i = c i) : first c' n = first c n := List.map_congr_left fun i hi => h i (List.mem_range.1 hi)
theorem mem_first {a : Chunk} : a ∈ first c n ↔ ∃ i, i < n ∧ c i = a := by simp [first]
theorem upTo_mono (f : Nat → Nat) {a : Nat} : ∀ {b : Nat}, a ≤ b → upTo f a ≤ upTo f b
  | 0, h => by rw [Nat.le_zero.1 h]; exact Nat.le_refl _
  | b + 1, h => by
    rcases Nat.lt_or_eq_of_le h with h | rfl
    · exact Nat.le_trans (upTo_mono f (Nat.le_of_lt_succ h)) (Nat.le_add_right _ _)
    · exact Nat.le_refl _
/-! ## Splitting -/
theorem Splitting.start : Splitting k c x 0 0 0 0 :=
  ⟨rfl, rfl, rfl, .inr ⟨0, by decide, by decide⟩, fun _ h => absurd h (Nat.not_lt_zero _), .nil⟩
/-- All codes of length `l` are done. -/
theorem Splitting.next (S : Splitting k c x n t l 0) (h : l < 11) (g : codes k ≤ 256) : Splitting k c x n t (l + 1) (k (l + 1)) where
  weight := by
    have := S.weight
    simp only [upTo, ← this, Nat.zero_mul, Nat.add_zero, show 11 - (l + 1) = 10 - l by omega]
  rank := S.rank
  count := by simp only [upTo, ← S.count, Nat.add_zero]
  room := by
    have a : k (l + 1) ≤ 256 := by
      have := upTo_mono (fun i => k (i + 1)) (show l + 1 ≤ 11 by omega)
      rw [upTo] at this
      have g : upTo (fun i => k (i + 1)) 11 ≤ 256 := g
      omega
    have b : n ≤ 8 * l := by rcases S.room with h | ⟨b, _, h⟩ <;> omega
    rcases Nat.lt_or_eq_of_le a with a | a
    · exact .inr ⟨8, a, by omega⟩
    · exact .inl ⟨a, by omega⟩
  each i hi := by have := S.each i hi; exact ⟨this.1, by omega, fun e => absurd e (by omega), this.2.2.2⟩
  stable := S.stable
/-- What the next chunk is, if there are codes left: `b` is the highest bit of their number. -/
theorem Splitting.bounds (S : Splitting k c x n t l r) (h : l ≤ 11) (K : kraft k = 2 ^ 11) (g : codes k ≤ 256) (z : r ≠ 0) :
    r ≤ 256 ∧ r.log2 ≤ l ∧ r.log2 ≤ 8 ∧ t + 2 ^ r.log2 ≤ 256 ∧ n + 1 ≤ 8 * l := by
  have p := Nat.log2_self_le z
  have a := upTo_mono (fun i => k (i + 1) * 2 ^ (10 - i)) h
  have b := upTo_mono (fun i => k (i + 1)) h
  have K : upTo (fun i => k (i + 1) * 2 ^ (10 - i)) 11 = 2 ^ 11 := K
  have g : upTo (fun i => k (i + 1)) 11 ≤ 256 := g
  have w := S.weight; have q := S.count
  have e : r * 2 ^ (11 - l) ≤ 2 ^ l * 2 ^ (11 - l) := by rw [← Nat.pow_add, show l + (11 - l) = 11 by omega]; omega
  have e := Nat.le_of_mul_le_mul_right e (Nat.two_pow_pos _)
  refine ⟨by omega, (Nat.pow_le_pow_iff_right (by decide)).1 (Nat.le_trans p e), (Nat.pow_le_pow_iff_right (a := 2) (by decide)).1 (Nat.le_trans p (show r ≤ 2 ^ 8 by omega)), by omega, ?_⟩
  rcases S.room with h | ⟨b, h, h'⟩
  · exact h.2
  · have : b ≠ 0 := by rintro rfl; omega
    omega
theorem Splitting.step (S : Splitting k c x n t l r) (h : l ≤ 11) (K : kraft k = 2 ^ 11) (g : codes k ≤ 256) (z : r ≠ 0) (o : 1 ≤ l)
    (e : c' n = ⟨l - r.log2, r.log2⟩) (f : x' n = t) (w : ∀ i, i < n → c' i = c i ∧ x' i = x i) : Splitting k c' x' (n + 1) (t + 2 ^ r.log2) l (r - 2 ^ r.log2) := by
  have B := S.bounds h K g z
  have p := Nat.log2_self_le z
  have u : r < 2 ^ (r.log2 + 1) := Nat.lt_log2_self
  rw [Nat.pow_succ] at u
  have F : first c' (n + 1) = first c n ++ [⟨l - r.log2, r.log2⟩] := by rw [first_succ, e, first_congr fun i hi => (w i hi).1]
  refine ⟨?_, by rw [F, ranks_append, S.rank]; simp [ranks], by have := S.count; omega, ?_, fun i hi => ?_, ?_⟩
  · rw [F, weights_snoc, ← S.weight, Chunk.weight, Nat.add_assoc]
    dsimp only
    rw [show 11 - (l - r.log2) = r.log2 + (11 - l) by omega, Nat.pow_add, ← Nat.add_mul]; congr 2; omega
  · rcases S.room with ⟨a, b⟩ | ⟨b, a, a'⟩
    · subst a; exact .inr ⟨0, by decide, b⟩
    · have := (Nat.log2_lt z).2 a
      exact .inr ⟨r.log2, by omega, by omega⟩
  · by_cases q : i = n
    · subst q; rw [e, f]; dsimp only; exact ⟨by omega, by omega, fun _ => by omega, B.2.2.1, B.2.2.2.1⟩
    · have a := S.each i (by omega)
      rw [(w i (by omega)).1, (w i (by omega)).2]
      exact ⟨a.1, a.2.1, fun b => Nat.lt_of_le_of_lt (Nat.sub_le _ _) (a.2.2.1 b), a.2.2.2⟩
  · rw [F, Stable, List.pairwise_append]
    refine ⟨S.stable, List.pairwise_singleton _ _, fun a ha b hb => ?_⟩
    rw [List.mem_singleton] at hb; subst hb
    obtain ⟨i, hi, rfl⟩ := mem_first.1 ha
    have a := S.each i hi
    dsimp only
    intro d v
    rw [v] at p u d
    have := a.2.2.1 (by omega)
    have : (c i).bit ≠ 0 := by intro y; rw [y] at this; omega
    omega
/-! ## Sorting -/
theorem Splitting.done (S : Splitting k c x n t 11 0) (K : kraft k = 2 ^ 11) (g : codes k ≤ 256) : Sorting c x n 1 ∧ n ≤ 88 where
  left := by
    have w := S.weight; have q := S.count
    have K : upTo (fun i => k (i + 1) * 2 ^ (10 - i)) 11 = 2 ^ 11 := K
    have g : upTo (fun i => k (i + 1)) 11 ≤ 256 := g
    refine ⟨by omega, by rw [S.rank]; omega, fun i hi => ?_, S.stable, by simp [Sorted, first], Nat.pos_of_ne_zero fun e => ?_⟩
    · have := S.each i hi; exact ⟨by omega, this.2.2.2.1, this.1, this.2.2.2.2⟩
    · subst e; simp [first, weights] at w; omega
  right := by rcases S.room with h | ⟨b, _, h⟩ <;> omega
theorem Sorting.planned (S : Sorting c x n n) : Planned c x n where
  whole := S.whole
  order := S.sorted.and S.stable
  few := S.few
  each := S.each
/-- Element `i` of `f` has moved down to `j`, and those between have moved up. -/
def moved {α : Type} (f : Nat → α) (j i a : Nat) : α := if a = j then f i else if j < a ∧ a ≤ i then f (a - 1) else f a
theorem first_moved (h : j ≤ i) (g : i < n) : first (moved c j i) n = first c j ++ (c i :: (first (fun a => c (j + a)) (i - j) ++ first (fun a => c (i + 1 + a)) (n - (i + 1)))) := by
  rw [show n = j + (1 + ((i - j) + (n - (i + 1)))) by omega, first_add, first_add, first_add]
  congr 1
  · exact first_congr fun a ha => by rw [moved, ite_eq_right (by omega), ite_eq_right (by omega)]
  · have e : first (fun a => moved c j i (j + a)) 1 = [c i] := by simp [first, moved]
    rw [e, List.singleton_append]
    congr 2
    · refine first_congr fun a ha => ?_
      rw [moved, ite_eq_right (by omega), ite_eq_left (by omega)]; congr 1; omega
    · rw [show j + (1 + (i - j + (n - (i + 1)))) - (i + 1) = n - (i + 1) by omega]
      refine first_congr fun a ha => ?_
      rw [moved, ite_eq_right (by omega), ite_eq_right (by omega)]; congr 1; omega
theorem first_split (h : j ≤ i) (g : i < n) : first c n = first c j ++ (first (fun a => c (j + a)) (i - j) ++ c i :: first (fun a => c (i + 1 + a)) (n - (i + 1))) := by
  have : n = j + ((i - j) + (1 + (n - (i + 1)))) := by omega
  conv => lhs; rw [this, first_add, first_add, first_add]
  congr 2
  have e : first (fun a => c (j + (i - j + a))) 1 = [c i] := by simp [first]; congr 1; omega
  rw [e, List.singleton_append]
  congr 1
  exact first_congr fun a ha => by congr 1; omega
/-- Chunk `i` goes to its place `j` among those before it. -/
theorem Sorting.insert (S : Sorting c x n i) (h : j ≤ i) (g : i < n) (lo : ∀ a, a + 1 = j → (c a).depth ≤ (c i).depth) (hi : ∀ a, j ≤ a → a < i → (c i).depth < (c a).depth) :
    Sorting (moved c j i) (moved x j i) n (i + 1) := by
  have P : (first (moved c j i) n).Perm (first c n) := by
    rw [first_moved h g, first_split h g]
    exact List.Perm.append_left _ List.perm_middle.symm
  have below : ∀ a ∈ first c j, a.depth ≤ (c i).depth := fun a ha => by
    obtain ⟨b, hb, rfl⟩ := mem_first.1 ha
    have s := S.sorted
    rw [Sorted, first, List.pairwise_map] at s
    have l := lo (j - 1) (by omega)
    rcases Nat.lt_or_ge b (j - 1) with q | q
    · have := List.pairwise_iff_getElem.1 s b (j - 1) (by simp; omega) (by simp; omega) q
      simp only [List.getElem_range] at this; omega
    · rw [show b = j - 1 by omega]; exact l
  have above : ∀ a ∈ first (fun a => c (j + a)) (i - j), (c i).depth < a.depth := fun a ha => by
    obtain ⟨b, hb, rfl⟩ := mem_first.1 ha
    exact hi _ (by omega) (by omega)
  refine ⟨?_, ?_, fun a ha => ?_, ?_, ?_, g⟩
  · rw [← S.whole]; exact (P.map _).sum_nat
  · rw [ranks, (P.map _).sum_nat]; exact S.few
  · unfold moved; split
    · exact S.each i g
    · split
      · exact S.each _ (by omega)
      · exact S.each a ha
  · have s := S.stable
    rw [first_split h g, Stable, List.pairwise_append, List.pairwise_append, List.pairwise_cons] at s
    obtain ⟨s1, ⟨s2, ⟨s3, s4⟩, s5⟩, s6⟩ := s
    rw [first_moved h g, Stable, List.pairwise_append, List.pairwise_cons, List.pairwise_append]
    refine ⟨s1, ⟨fun a ha => ?_, s2, s4, fun a ha b hb => s5 a ha b (List.mem_cons_of_mem _ hb)⟩, fun a ha b hb => s6 a ha b ?_⟩
    · rcases List.mem_append.1 ha with ha | ha
      · exact fun e => absurd (above a ha) (by omega)
      · exact s3 a ha
    · simp only [List.mem_append, List.mem_cons] at hb ⊢
      rcases hb with hb | hb | hb
      · exact .inr (.inl hb)
      · exact .inl hb
      · exact .inr (.inr hb)
  · have s := S.sorted
    rw [show i = j + (i - j) by omega, first_add, Sorted, List.pairwise_append] at s
    rw [first_moved h (Nat.lt_succ_self i), Nat.sub_self, show first (fun a => c (i + 1 + a)) 0 = [] from rfl, List.append_nil, Sorted, List.pairwise_append, List.pairwise_cons]
    refine ⟨s.1, ⟨fun a ha => Nat.le_of_lt (above a ha), s.2.1⟩, fun a ha b hb => ?_⟩
    rcases List.mem_cons.1 hb with rfl | hb
    · exact below a ha
    · exact s.2.2 a ha b hb
end Minlz.Huffman.Build
