import Minlz.Format.Bits
/-! A pivco block with its number of values has one reading, and `readPivco` finds it. -/
namespace Minlz.Fmt
open Minlz.Block (Byte)

/-! ### The tree -/
theorem weight_single {v} (h : v < 256) : weight 11 ((List.range 256).map fun u => if u = v then 1 else 0) = 1024 := by
  revert v; decide +kernel
theorem isSingle_iff {t : Lens} (z : ∀ v, 256 ≤ v → t v = 0) : isSingle t = true ↔ ∃ v, Single t v := by
  constructor
  · intro h; unfold isSingle at h; split at h
    · rename_i v e
      refine ⟨v, by have := List.mem_of_find?_eq_some e; simpa using this, funext fun u => ?_⟩
      by_cases l : u < 256
      · simpa using (List.all_eq_true.1 h) u (by simpa using l)
      · rw [z u (by omega)]; have := List.mem_of_find?_eq_some e; simp at this; rw [ite_eq_right (by omega)]
    · cases h
  · rintro ⟨v, l, rfl⟩
    have : single (fun u => if u = v then 1 else 0) = some v := by
      rw [single, List.find?_eq_some_iff_append]
      refine ⟨by simp, List.range v, (List.range (256 - v - 1)).map (v + 1 + ·), ?_, ?_⟩
      · rw [show List.range 256 = List.range (v + 1 + (256 - v - 1)) by congr 1; omega, List.range_add, List.range_succ]; simp
      · intro a h; simp at h; simp; omega
    unfold isSingle; rw [this]; simp
theorem single_eq {t : Lens} {v} (h : Single t v) : single t = some v := by
  obtain ⟨l, rfl⟩ := h
  rw [single, List.find?_eq_some_iff_append]
  refine ⟨by simp, List.range v, (List.range (256 - v - 1)).map (v + 1 + ·), ?_, ?_⟩
  · rw [show List.range 256 = List.range (v + 1 + (256 - v - 1)) by congr 1; omega, List.range_add, List.range_succ]; simp
  · intro a h; simp at h; simp; omega
theorem not_single {t : Lens} (h : Complete 11 ((List.range 256).map t)) {v} : ¬ Single t v := by
  rintro ⟨l, rfl⟩
  have := h.2; rw [weight_single l] at this; cases this
theorem Single.zero {t : Lens} {v} (h : Single t v) : ∀ u, 256 ≤ u → t u = 0 := by
  obtain ⟨l, rfl⟩ := h; intro u hu; show (if u = v then 1 else 0) = 0; rw [ite_eq_right (by omega)]

theorem groups_ne (d) (tr : Tree) : ∃ e vs gs, tr.groups d = (e, vs) :: gs ∧ d ≤ e := by
  induction tr generalizing d with
  | group vs => exact ⟨d, vs, [], rfl, Nat.le_refl _⟩
  | node l r ih _ => obtain ⟨e, vs, gs, h, k⟩ := ih (d + 1); exact ⟨e, vs, gs ++ r.groups (d + 1), by simp [Tree.groups, h], by omega⟩
theorem grow_groups (tr : Tree) {f d rest} (h : ∀ g ∈ tr.groups d, g.1 < d + f) : grow f d (tr.groups d ++ rest) = some (tr, rest) := by
  induction tr generalizing f d rest with
  | group vs =>
    have := h (d, vs) (by simp [Tree.groups])
    obtain ⟨f, rfl⟩ : ∃ g, f = g + 1 := ⟨f - 1, by dsimp only at this; omega⟩
    simp [Tree.groups, grow]
  | node l r il ir =>
    obtain ⟨e, vs, gs, k, le⟩ := groups_ne (d + 1) l
    have := h (e, vs) (by simp [Tree.groups, k])
    obtain ⟨f, rfl⟩ : ∃ g, f = g + 1 := ⟨f - 1, by dsimp only at this; omega⟩
    have a := il (f := f) (d := d + 1) (rest := r.groups (d + 1) ++ rest) fun g m => by have := h g (by simp [Tree.groups, m]); omega
    have b := ir (f := f) (d := d + 1) (rest := rest) fun g m => by have := h g (by simp [Tree.groups, m]); omega
    rw [Tree.groups, List.append_assoc]
    rw [k, List.cons_append] at a ⊢
    rw [grow, ite_eq_right (by omega), a, Option.bind_some]; dsimp only; rw [b]; rfl
theorem byDepth_mem {t g} : g ∈ byDepth t ↔ g ∈ byLength t ∧ g.1 < 12 := by
  simp only [byDepth, List.mem_flatMap, List.mem_range, List.mem_filter, decide_eq_true_eq]
  exact ⟨fun ⟨_, a, b, c⟩ => ⟨b, by omega⟩, fun ⟨a, b⟩ => ⟨g.1, b, a, rfl⟩⟩
theorem treeOf_codes {t tr} (h : Codes t tr) : treeOf t = some tr := by
  rcases h with ⟨c, h⟩ | ⟨v, h, rfl⟩
  · have n : isSingle t ≠ true := by
      intro s; unfold isSingle at s; split at s
      · rename_i v e
        have l : v < 256 := by have := List.mem_of_find?_eq_some e; simpa using this
        have q : (List.range 256).map t = (List.range 256).map fun u => if u = v then 1 else 0 := List.map_congr_left fun u m => by simpa using (List.all_eq_true.1 s) u m
        have := c.2; rw [q, weight_single l] at this; cases this
      · cases s
    have := grow_groups tr (f := 12) (d := 0) (rest := []) fun g m => by rw [h] at m; have := (byDepth_mem.1 m).2; omega
    rw [List.append_nil, h] at this
    simp [treeOf, n, this]
  · rw [treeOf, ite_eq_left ((isSingle_iff h.zero).2 ⟨v, h⟩), single_eq h]; rfl

theorem groups_grow {f d gs tr rest} (h : grow f d gs = some (tr, rest)) : gs = tr.groups d ++ rest := by
  induction f generalizing d gs tr rest with
  | zero => cases gs <;> cases h
  | succ f ih =>
    cases gs with
    | nil => cases h
    | cons g gs =>
      simp only [grow] at h; split at h
      · rename_i e; cases h; simp [Tree.groups, ← e]
      · simp only [Option.bind_eq_some_iff, Option.map_eq_some_iff] at h
        obtain ⟨⟨l, gs1⟩, h1, ⟨r, gs2⟩, h2, e⟩ := h; cases e
        dsimp only at h2 ⊢; rw [ih h1, ih h2, Tree.groups, List.append_assoc]
theorem codes_treeOf {t tr} (g : Complete 11 ((List.range 256).map t) ∨ ∃ v, Single t v) (h : treeOf t = some tr) : Codes t tr := by
  rcases g with c | ⟨v, s⟩
  · refine .inl ⟨c, ?_⟩
    have n : isSingle t ≠ true := by
      intro s; unfold isSingle at s; split at s
      · rename_i v e
        have l : v < 256 := by have := List.mem_of_find?_eq_some e; simpa using this
        have q : (List.range 256).map t = (List.range 256).map fun u => if u = v then 1 else 0 := List.map_congr_left fun u m => by simpa using (List.all_eq_true.1 s) u m
        have := c.2; rw [q, weight_single l] at this; cases this
      · cases s
    rw [treeOf, ite_eq_right n, Option.bind_eq_some_iff] at h
    obtain ⟨⟨tr', gs⟩, h, e⟩ := h
    dsimp only at e; split at e
    · rename_i z; cases e; rw [groups_grow h, z, List.append_nil]
    · cases e
  · rw [treeOf_codes (.inr ⟨v, s, rfl⟩)] at h; cases h; exact .inr ⟨v, s, rfl⟩

/-! ### Its groups -/
theorem split_groups {len b vs} (h : vs.length < 2 ^ b) : (∀ g ∈ split len b vs, ∃ k, k < b ∧ g.2.length = 2 ^ k) ∧ ((split len b vs).map (·.2)).flatten = vs := by
  induction b generalizing vs with
  | zero => simp at h; subst h; simp [split]
  | succ b ih =>
    rw [Nat.pow_succ] at h
    have p := Nat.two_pow_pos b
    rw [split]; split
    · rename_i c
      have q : vs.length / 2 ^ b < 2 := Nat.div_lt_of_lt_mul (by omega)
      have q : vs.length / 2 ^ b = 1 := by generalize vs.length / 2 ^ b = q at *; omega
      have q : 2 ^ b ≤ vs.length := by have := Nat.div_mul_le_self vs.length (2 ^ b); rw [q] at this; omega
      obtain ⟨i, j⟩ := ih (vs := vs.drop (2 ^ b)) (by simp; omega)
      refine ⟨fun g m => ?_, by simp [j]⟩
      rcases List.mem_cons.1 m with rfl | m
      · exact ⟨b, by omega, by simp; omega⟩
      · obtain ⟨k, l, e⟩ := i g m; exact ⟨k, by omega, e⟩
    · rename_i c
      have q : vs.length / 2 ^ b < 2 := Nat.div_lt_of_lt_mul (by omega)
      have q : vs.length < 2 ^ b := by
        rcases Nat.lt_or_ge vs.length (2 ^ b) with l | l
        · exact l
        · have := Nat.div_pos l p; generalize vs.length / 2 ^ b = q at *; omega
      obtain ⟨i, j⟩ := ih q
      exact ⟨fun g m => by obtain ⟨k, l, e⟩ := i g m; exact ⟨k, by omega, e⟩, j⟩
/-- The values whose codes have length `len`. -/
def having (t : Lens) (len : Nat) : List Byte := ((List.range 256).filter fun v => t v = len).map byte
theorem having_length (t len) : (having t len).length < 2 ^ 9 := by
  have := List.length_filter_le (fun v => decide (t v = len)) (List.range 256)
  simp only [having, List.length_map, List.length_range] at *; omega
theorem byLength_size {t g} (h : g ∈ byLength t) : ∃ k, k < 9 ∧ g.2.length = 2 ^ k := by
  simp only [byLength, List.mem_flatMap] at h
  obtain ⟨len, _, h⟩ := h
  exact (split_groups (having_length t len)).1 g h
theorem split_depth {len b vs g} (h : g ∈ split len b vs) : g.1 ≤ len := by
  induction b generalizing vs with
  | zero => cases h
  | succ b ih =>
    rw [split] at h; split at h
    · rcases List.mem_cons.1 h with rfl | h
      · dsimp only; omega
      · exact ih h
    · exact ih h
theorem coded_mem {t : Lens} {x : Byte} (c : ∀ n ∈ (List.range 256).map t, n ≤ 11) (h : t x.toNat ≠ 0) : ∃ g ∈ byDepth t, x ∈ g.2 := by
  have l : t x.toNat ≤ 11 := c _ (List.mem_map_of_mem (by simpa using x.isLt))
  have m : x ∈ having t (t x.toNat) := by
    rw [having, List.mem_map]; exact ⟨x.toNat, by simpa using x.isLt, byte_of x⟩
  rw [← (split_groups (len := t x.toNat) (having_length t _)).2] at m
  simp only [List.mem_flatten, List.mem_map] at m
  obtain ⟨_, ⟨g, m, rfl⟩, i⟩ := m
  refine ⟨g, byDepth_mem.2 ⟨?_, by have := split_depth m; omega⟩, i⟩
  simp only [byLength, List.mem_flatMap]
  exact ⟨t x.toNat, by simp [List.mem_range'_1]; omega, m⟩
theorem vals_groups (tr : Tree) (d) : tr.vals = ((tr.groups d).map (·.2)).flatten := by
  induction tr generalizing d with
  | group vs => simp [Tree.vals, Tree.groups]
  | node l r a b => simp [Tree.vals, Tree.groups, ← a, ← b]
/-- Every group has 1, 2, 4, ... or 256 values. -/
def Tree.Sized : Tree → Prop
  | group vs => ∃ k, k < 9 ∧ vs.length = 2 ^ k
  | node l r => l.Sized ∧ r.Sized
theorem sized_groups {tr : Tree} {d} (h : ∀ g ∈ tr.groups d, ∃ k, k < 9 ∧ g.2.length = 2 ^ k) : tr.Sized := by
  induction tr generalizing d with
  | group vs => exact h (d, vs) (by simp [Tree.groups])
  | node l r a b => exact ⟨a (d := d + 1) fun g m => h g (by simp [Tree.groups, m]), b (d := d + 1) fun g m => h g (by simp [Tree.groups, m])⟩
theorem codes_tree {t tr} (h : Codes t tr) : tr.Sized ∧ ∀ x : Byte, t x.toNat ≠ 0 → x ∈ tr.vals := by
  rcases h with ⟨c, h⟩ | ⟨v, h, rfl⟩
  · refine ⟨sized_groups (d := 0) fun g m => byLength_size (byDepth_mem.1 (h ▸ m)).1, fun x n => ?_⟩
    obtain ⟨g, m, i⟩ := coded_mem c.1 n
    rw [vals_groups tr 0, h]; simp only [List.mem_flatten, List.mem_map]
    exact ⟨_, ⟨g, m, rfl⟩, i⟩
  · refine ⟨⟨1, by omega, rfl⟩, fun x n => ?_⟩
    obtain ⟨_, rfl⟩ := h
    have : x.toNat = v := by simpa using n
    simp [Tree.vals, ← this, byte_of]

/-! ### What it stores -/
theorem merge_filter (p : Byte → Prop) [DecidablePred p] (xs : List Byte) : merge (xs.map fun x => decide (p x)) (xs.filter fun x => ¬ p x) (xs.filter fun x => p x) = xs := by
  induction xs with
  | nil => rfl
  | cons x xs ih => by_cases h : p x <;> simp [h, merge] <;> simpa using ih
theorem filter_length (p : Byte → Prop) [DecidablePred p] (xs : List Byte) : (xs.filter fun x => ¬ p x).length + (xs.filter fun x => p x).length = xs.length := by
  induction xs with
  | nil => rfl
  | cons x xs ih => by_cases h : p x <;> simp [h] at * <;> omega
theorem read_flat {vs xs : List Byte} {k} (hk : vs.length = 2 ^ k) (h : ∀ x ∈ xs, x ∈ vs) (rest) :
    (unflat vs.length.log2 xs.length (flat vs.length.log2 (xs.map (vs.idxOf ·)) ++ rest)).map (fun c => vs.getD c 0) = xs ∧
    (flat vs.length.log2 (xs.map (vs.idxOf ·)) ++ rest).drop ((xs.length * vs.length.log2 + 7) / 8) = rest := by
  rw [hk, Nat.log2_two_pow]
  have a := unflat_flat (d := k) (c := xs.map (vs.idxOf ·)) (fun c m => by
    obtain ⟨x, i, rfl⟩ := List.mem_map.1 m; rw [← hk]; exact List.idxOf_lt_length_iff.2 (h x i)) rest
  have b := flat_length k (xs.map (vs.idxOf ·))
  rw [List.length_map] at a b
  refine ⟨?_, by rw [← b, List.drop_append_of_le_length (Nat.le_refl _), List.drop_length, List.nil_append]⟩
  rw [a, List.map_map]
  conv => rhs; rw [← List.map_id xs]
  apply List.map_congr_left; intro x m
  have := List.idxOf_lt_length_iff.2 (h x m)
  simp [List.getD_eq_getElem?_getD, this]
theorem read_bits (l : List Bool) (r : List Byte) : (pack l ++ r).drop ((l.length + 7) / 8) = r := by
  rw [← pack_length, List.drop_append_of_le_length (Nat.le_refl _), List.drop_length, List.nil_append]
theorem read_store (tr : Tree) (z : tr.Sized) (xs rest : List Byte) (h : ∀ x ∈ xs, x ∈ tr.vals) (l : xs.length ≤ 65535) :
    tr.read xs.length (tr.store xs ++ rest) = some (xs, rest) := by
  induction tr generalizing xs rest with
  | group vs =>
    match vs, z, h with
    | [], ⟨k, _, z⟩, _ => have := Nat.two_pow_pos k; simp at z; omega
    | [a], _, h =>
      simp only [Tree.read, Tree.store, List.nil_append]
      rw [← List.eq_replicate_iff.2 ⟨rfl, fun b m => by simpa [Tree.vals] using h b m⟩]
    | [a, b], _, h =>
      simp only [Tree.read, Tree.store]
      have u := unpack_pack (xs.map (· ≠ a)) rest
      have v := read_bits (xs.map (· ≠ a)) rest
      rw [List.length_map] at u v
      rw [u, v, List.map_map]
      congr 2
      conv => rhs; rw [← List.map_id xs]
      apply List.map_congr_left; intro x m
      have := h x m; simp only [Tree.vals, List.mem_cons, List.not_mem_nil, or_false] at this
      by_cases e : x = a <;> simp_all
    | a :: b :: c :: vs, ⟨k, _, z⟩, h =>
      obtain ⟨u, v⟩ := read_flat z h rest
      simp only [Tree.read, Tree.store]; rw [u, v]
  | node a b ia ib =>
    by_cases e : xs = []
    · subst e; simp [Tree.read, Tree.store]
    have n0 : xs.length ≠ 0 := by simpa using e
    have f := filter_length (· ∈ b.vals) xs
    have m := merge_filter (· ∈ b.vals) xs
    have ra := fun r => ia z.1 (xs.filter fun x => ¬ x ∈ b.vals) r (fun x m => by
      simp only [List.mem_filter, decide_eq_true_eq] at m
      have := h x m.1; simp only [Tree.vals, List.mem_append] at this; exact this.resolve_right m.2) (by omega)
    have rb := fun r => ib z.2 (xs.filter fun x => x ∈ b.vals) r (fun x m => by simpa using (List.mem_filter.1 m).2) (by omega)
    have u := unpack_pack (xs.map (· ∈ b.vals)) rest
    have v := read_bits (xs.map (· ∈ b.vals)) rest
    rw [List.length_map] at u v
    simp only [Tree.read, Tree.store, e, n0, ite_false]
    generalize xs.filter (fun x => decide (¬ x ∈ b.vals)) = ls at *
    generalize xs.filter (fun x => decide (x ∈ b.vals)) = rs at *
    have t := fun r => le_take (k := 2) (n := rs.length) (by omega) r
    simp only [List.append_assoc]
    rw [(t _).1, (t _).2, ite_eq_right (by omega), show xs.length - rs.length = ls.length by omega]
    split
    · rw [List.append_assoc, rb, Option.bind_some, ra, Option.map_some, u, v, m]
    · rw [List.append_assoc, ra, Option.bind_some, rb, Option.map_some, u, v, m]
/-- `readPivco` finds what the block can be read as, given the number of values. -/
theorem readPivco_iff {t n s xs} (g : Complete 11 ((List.range 256).map t) ∨ ∃ v, Single t v) : readPivco t n s = some xs ↔ Pivco t xs s ∧ xs.length = n := by
  constructor
  · intro h
    unfold readPivco at h; split at h
    · cases h
    · simp only [Option.bind_eq_some_iff] at h
      obtain ⟨tr, h1, ⟨ys, r⟩, h2, h⟩ := h
      dsimp only at h; split at h
      · cases h; rename_i c
        exact ⟨⟨by omega, by omega, c.2.1, tr, codes_treeOf g h1, c.2.2⟩, c.1⟩
      · cases h
  · rintro ⟨⟨h1, h2, c, tr, ct, rfl⟩, rfl⟩
    obtain ⟨z, m⟩ := codes_tree ct
    have := read_store tr z xs [] (fun x i => m x (c x i)) h2
    rw [List.append_nil] at this
    rw [readPivco, ite_eq_right (by omega), treeOf_codes ct, Option.bind_some, this, Option.bind_some]; exact ite_eq_left ⟨rfl, c, rfl⟩
end Minlz.Fmt
