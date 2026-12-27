import Minlz.Format.Numbers
/-! The operations of a plain block: `Block.dictDecode` finds what they can be read as, and nothing else. -/
namespace Minlz.Fmt
open Minlz.Block (Byte Book copy num step dictStep dictSteps dictDecode isEntry entry copy_length)

theorem length_append {ext least more v x n} (h : Length ext least more v x n) (r) : Block.length v ext least more (x ++ r) = some (n, r) := by
  rcases h with ⟨h, rfl, rfl⟩ | ⟨rfl, h, rfl⟩
  · simp [Block.length, h]
  · have : 0 < x.length := List.length_pos_iff.2 h
    have e : ext + (x.length - 1) - ext + 1 = x.length := by omega
    rw [Block.length, ite_eq_right (by omega), e, num_append]; rfl
theorem length_some {ext least more v s n r} (h : Block.length v ext least more s = some (n, r)) : ∃ x, Length ext least more v x n ∧ s = x ++ r := by
  unfold Block.length at h; split at h
  · cases h; exact ⟨[], .inl ⟨‹_›, rfl, rfl⟩, rfl⟩
  · simp only [Option.map_eq_some_iff] at h
    obtain ⟨⟨m, r'⟩, h, e⟩ := h; cases e
    obtain ⟨x, l, e, q⟩ := num_some h
    exact ⟨x, .inr ⟨by omega, by intro c; simp [c] at l, by rw [q]⟩, e⟩

theorem num_of {k n} (h : n < 256 ^ k) (r : List Byte) : num k (le k n ++ r) = some (n, r) := by
  have := num_append (le k n) r; rwa [le_length, number_le h] at this

/-- What `op` reads for an operation that is not one of the entries, before `r`. -/
def Act.op (last : Nat) (r : List Byte) : Act → Block.Op × List Byte
  | .lits l => (⟨l.length, last, 0⟩, l ++ r)
  | .rep n => (⟨0, last, n⟩, r)
  | .copy l off n => (⟨l.length, off, n⟩, l ++ r)
  | .entry _ _ => (⟨0, 0, 0⟩, r)
theorem op_of {k s a} (h : Op k s a) (ne : ∀ l e, a ≠ .entry l e) (last r) : Block.op last (s ++ r) = some (a.op last r) := by
  cases h with
  | @lits v x l hv h =>
    have t : (byte (8 * v)).toNat = 8 * v := byte_toNat (by omega)
    have a : 8 * v % 4 = 0 := by omega
    have b : 8 * v / 4 / 2 = v := by omega
    have c : 8 * v / 4 % 2 = 0 := by omega
    simp only [List.cons_append, List.append_assoc, Block.op, t, a, b, c, length_append h]; rfl
  | @rep v x n hv _ h =>
    have t : (byte (4 + 8 * v)).toNat = 4 + 8 * v := byte_toNat (by omega)
    have a : (4 + 8 * v) % 4 = 0 := by omega
    have b : (4 + 8 * v) / 4 / 2 = v := by omega
    have c : (4 + 8 * v) / 4 % 2 = 1 := by omega
    simp only [List.cons_append, Block.op, t, a, b, c, length_append h]; rfl
  | @copy1 v o x n hv ho h =>
    have t : (byte (1 + 4 * v + 64 * (o % 4))).toNat = 1 + 4 * v + 64 * (o % 4) := byte_toNat (by omega)
    have a : (1 + 4 * v + 64 * (o % 4)) % 4 = 1 := by omega
    have b : (1 + 4 * v + 64 * (o % 4)) / 4 % 16 = v := by omega
    have c : 1 + (1 + 4 * v + 64 * (o % 4)) / 4 / 16 + 4 * (o / 4) = 1 + o := by omega
    have d : (byte (o / 4)).toNat = o / 4 := byte_toNat (by omega)
    simp only [List.cons_append, Block.op, t, a, b, num, d, Option.map_some, Option.bind_eq_bind, Option.bind_some, length_append h, Nat.mul_zero, Nat.add_zero, c]; rfl
  | @copy2 v o x n hv ho h =>
    have t : (byte (2 + 4 * v)).toNat = 2 + 4 * v := byte_toNat (by omega)
    have a : (2 + 4 * v) % 4 = 2 := by omega
    have b : (2 + 4 * v) / 4 = v := by omega
    simp only [List.cons_append, List.append_assoc, Block.op, t, a, b, num_of (k := 2) ho, Option.bind_eq_bind, Option.bind_some, length_append h]; rfl
  | @fused2 l o n h1 h4 hn ho =>
    have t : (byte (3 + 8 * (l.length - 1) + 32 * n)).toNat = 3 + 8 * (l.length - 1) + 32 * n := byte_toNat (n := 3 + 8 * (l.length - 1) + 32 * n) (by omega)
    have a : (3 + 8 * (l.length - 1) + 32 * n) % 4 = 3 := by omega
    have b : (3 + 8 * (l.length - 1) + 32 * n) / 4 % 2 = 0 := by omega
    have c : 1 + (3 + 8 * (l.length - 1) + 32 * n) / 4 / 2 % 4 = l.length := by omega
    have d : (3 + 8 * (l.length - 1) + 32 * n) / 4 / 8 = n := by omega
    simp only [List.cons_append, List.append_assoc, Block.op, t, a, b, num_of (k := 2) ho, Option.bind_eq_bind, Option.bind_some, c, d]; rfl
  | @copy3 l v o x n hl hv ho h =>
    generalize hw : 7 + 8 * l.length + 2 ^ 5 * v + 2 ^ 11 * o = w
    have t : (byte w).toNat = w % 256 := by simp [byte]
    have a : w % 256 % 4 = 3 := by omega
    have b : w % 256 / 4 % 2 = 1 := by omega
    have e : w % 256 / 4 + 64 * (w / 256) = w / 4 := by omega
    have c : w / 4 / 8 % 64 = v := by omega
    have d : w / 4 / 2 % 4 = l.length := by omega
    have f : w / 4 / 512 = o := by omega
    have g : le 4 w = byte w :: le 3 (w / 256) := rfl
    have q := num_of (k := 3) (n := w / 256) (by omega) (x ++ (l ++ r))
    simp only [g, List.cons_append, List.append_assoc, Block.op, t, a, b, q, Option.bind_eq_bind, Option.bind_some, e, c, length_append h, d, f]; rfl
  | entry25 h => exact absurd rfl (ne _ _)
  | entry26 h => exact absurd rfl (ne _ _)
  | entry27 h => exact absurd rfl (ne _ _)
  | entry28 h => exact absurd rfl (ne _ _)

/-- The tag of an entry, or of what is not one. -/
theorem entry_tag {v} (h : v < 32) : isEntry (byte (4 + 8 * v)) ↔ 25 ≤ v ∧ v ≤ 28 := by
  have t : (byte (4 + 8 * v)).toNat = 4 + 8 * v := byte_toNat (by omega)
  simp only [isEntry, t]; omega
theorem not_entry {b : Byte} (h : b.toNat % 8 ≠ 4) : ¬ isEntry b := fun c => h c.1
theorem dictStep_op {k size last s a out r} (h : Op k s a) (n : ∀ l e, a ≠ .entry l e) (book : Option Book) (hk : k = book.isSome) :
    dictStep book size last (s ++ r) out = step size last (s ++ r) out := by
  cases book with
  | none => cases s <;> cases r <;> rfl
  | some book =>
    have : ∀ (b : Byte) l, ¬ isEntry b → dictStep (some book) size last (b :: l) out = step size last (b :: l) out := fun b l h => by simp [dictStep, h]
    simp only [Option.isSome_some] at hk
    cases h with
    | lits hv _ => exact this _ _ (not_entry (by rw [byte_toNat (by omega)]; omega))
    | rep hv hb _ => exact this _ _ (by rw [entry_tag hv]; have := hb hk; omega)
    | copy1 hv ho _ => exact this _ _ (not_entry (by rw [byte_toNat (by omega)]; omega))
    | copy2 hv ho _ => exact this _ _ (not_entry (by rw [byte_toNat (by omega)]; omega))
    | @fused2 l _ m h1 h4 hn ho => exact this _ _ (not_entry (by rw [byte_toNat (n := 3 + 8 * (l.length - 1) + 32 * m) (by omega)]; omega))
    | copy3 hl hv ho _ => exact this _ _ (not_entry (by simp only [byte, BitVec.toNat_ofNat]; omega))
    | entry25 h => exact absurd rfl (n _ _)
    | entry26 h => exact absurd rfl (n _ _)
    | entry27 h => exact absurd rfl (n _ _)
    | entry28 h => exact absurd rfl (n _ _)

theorem step_does {k size last s a out r last' out'} {book : Book} (h : Op k s a) (n : ∀ l e, a ≠ .entry l e) (d : Does book last out a last' out')
    (z : out'.length ≤ size) : step size last (s ++ r) out = some (last', r, out') := by
  rw [step, op_of h n]
  cases d with
  | @lits l => simp only [List.length_append] at z; simp [Act.op, Block.copy]; omega
  | rep c => simp only [copy_length] at z; simp [Act.op]; omega
  | copy c => simp only [copy_length, List.length_append] at z c; simp [Act.op]; omega
  | entry => exact absurd rfl (n _ _)

theorem dictStep_does {book : Option Book} {size last s a out r last' out'} (h : Op book.isSome s a) (d : Does (book.getD fun _ => []) last out a last' out')
    (z : out'.length ≤ size) : dictStep book size last (s ++ r) out = some (last', r, out') := by
  by_cases n : ∀ l e, a ≠ .entry l e
  · rw [dictStep_op h n _ rfl, step_does h n d z]
  · simp only [ne_eq, Classical.not_forall, Classical.not_not] at n
    obtain ⟨l, e, rfl⟩ := n
    cases book with
    | none => cases h <;> simp_all
    | some book =>
    cases d
    simp only [List.length_append, Option.getD_some] at z
    have tag : ∀ v, v < 32 → (byte (4 + 8 * v)).toNat / 8 = v := fun v h => by rw [byte_toNat (by omega)]; omega
    cases h with
    | entry25 _ h1 h4 he =>
      have q := num_of (k := 1) (n := e + 2 ^ 6 * (l.length - 1)) (by omega) (l ++ r)
      have a : (e + 2 ^ 6 * (l.length - 1)) / 64 + 1 = l.length := by omega
      have b : (e + 2 ^ 6 * (l.length - 1)) % 64 = e := by omega
      simp only [List.cons_append, List.append_assoc, dictStep, (entry_tag (v := 25) (by omega)).2 (by omega), ite_true, tag 25 (by omega), entry, q, Option.map_some, Option.bind_eq_bind,
        Option.bind_some, a, b, List.length_append]
      rw [ite_eq_right (by omega)]; simp
    | entry26 _ he =>
      have q := num_of (k := 1) (n := e) he r
      simp only [List.cons_append, dictStep, (entry_tag (v := 26) (by omega)).2 (by omega), ite_true, tag 26 (by omega), entry, q, Option.map_some, Option.bind_eq_bind]
      simp only [List.length_nil] at z
      simp; omega
    | entry27 _ h1 h4 he =>
      have q := num_of (k := 2) (n := e + 2 ^ 14 * (l.length - 1)) (by omega) (l ++ r)
      have a : (e + 2 ^ 14 * (l.length - 1)) / 16384 + 1 = l.length := by omega
      have b : (e + 2 ^ 14 * (l.length - 1)) % 16384 = e := by omega
      simp only [List.cons_append, List.append_assoc, dictStep, (entry_tag (v := 27) (by omega)).2 (by omega), ite_true, tag 27 (by omega), entry, q, Option.map_some, Option.bind_eq_bind, a, b]
      rw [ite_eq_right (by omega), ite_eq_right (by omega)]; simp; omega
    | entry28 _ he =>
      have q := num_of (k := 2) (n := e) he r
      simp only [List.cons_append, dictStep, (entry_tag (v := 28) (by omega)).2 (by omega), ite_true, tag 28 (by omega), entry, q, Option.map_some, Option.bind_eq_bind]
      simp only [List.length_nil] at z
      simp; omega

theorem Does.le {book last out a last' out'} (h : Does book last out a last' out') : out.length ≤ out'.length := by
  cases h <;> simp [copy_length] <;> omega
theorem Ops.le {book last out src fin} (h : Ops book last out src fin) : out.length ≤ fin.length := by
  induction h with
  | nil => exact Nat.le_refl _
  | cons _ d _ ih => exact Nat.le_trans d.le ih
theorem Op.ne {k s a} (h : Op k s a) : s ≠ [] := by cases h <;> simp [le]
theorem steps_ops {book size last out src fin} (h : Ops book last out src fin) (z : fin.length ≤ size) : ∀ n, src.length ≤ n → dictSteps book size n last src out = some fin := by
  induction h with
  | nil => intro n _; cases n <;> rfl
  | @cons last out s a last' out' src fin o d t ih =>
    intro n l
    have := List.length_pos_iff.2 o.ne
    simp only [List.length_append] at l
    obtain ⟨m, rfl⟩ : ∃ m, n = m + 1 := ⟨n - 1, by omega⟩
    have q := dictStep_does (r := src) o d (Nat.le_trans t.le z)
    obtain ⟨b, s', e⟩ := List.exists_cons_of_ne_nil (l := s ++ src) (by simp [o.ne])
    rw [e] at q ⊢
    simp only [dictSteps, q, Option.bind_some, ih z m (by omega)]
/-- A decoder finds what the format allows. -/
theorem decode_ops {book content last src out} (h : Ops book last content src (content ++ out)) : dictDecode book content last out.length src = some out := by
  simp [dictDecode, steps_ops h (size := content.length + out.length) (by simp) _ (Nat.le_refl _)]

/-! ### Nothing else -/
theorem of_op {last t rest o r} (h : Block.op last (t :: rest) = some (o, r)) (e : o.lits ≤ r.length) :
    ∃ s a, t :: rest = s ++ r.drop o.lits ∧ Op false s a ∧ (o, r) = a.op last (r.drop o.lits) := by
  have tl := t.isLt
  simp only [Block.op] at h
  split at h
  · simp only [Option.bind_eq_bind, Option.bind_eq_some_iff] at h
    obtain ⟨⟨n, s⟩, h, q⟩ := h
    obtain ⟨x, l, rfl⟩ := length_some h
    dsimp only at q; split at q <;> cases q
    · refine ⟨byte (8 * (t.toNat / 4 / 2)) :: (x ++ r.take n), .lits (r.take n), ?_, .lits (by omega) (by simpa [Nat.min_eq_left e] using l), by simp [Act.op, Nat.min_eq_left e]⟩
      rw [← byte_eq (b := t) (by omega)]; simp
    · refine ⟨byte (4 + 8 * (t.toNat / 4 / 2)) :: x, .rep n, ?_, .rep (by omega) (by simp) l, by simp [Act.op]⟩
      rw [← byte_eq (b := t) (by omega)]; simp
  · simp only [Option.bind_eq_bind, Option.bind_eq_some_iff] at h
    obtain ⟨⟨o', s⟩, h, ⟨n, s'⟩, h', q⟩ := h
    obtain ⟨y, ly, rfl, rfl⟩ := num_some h
    obtain ⟨x, l, rfl⟩ := length_some h'
    cases q
    have hy := number_lt y; rw [ly] at hy
    refine ⟨byte (1 + 4 * (t.toNat / 4 % 16) + 64 * ((t.toNat / 4 / 16 + 4 * number y) % 4)) :: byte ((t.toNat / 4 / 16 + 4 * number y) / 4) :: x, .copy [] (1 + (t.toNat / 4 / 16 + 4 * number y)) n, ?_,
      .copy1 (by omega) (by omega) l, by simp [Act.op]; omega⟩
    have a : (t.toNat / 4 / 16 + 4 * number y) / 4 = number y := by omega
    have b : y = [byte (number y)] := by have := le_number y; rw [ly] at this; exact this.symm
    have c : ∀ z, y ++ z = byte (number y) :: z := fun z => by conv => lhs; rw [b]
                                                               rfl
    rw [a, ← byte_eq (b := t) (by omega), c]; simp
  · simp only [Option.bind_eq_bind, Option.bind_eq_some_iff] at h
    obtain ⟨⟨o', s⟩, h, ⟨n, s'⟩, h', q⟩ := h
    obtain ⟨y, ly, rfl, rfl⟩ := num_some h
    obtain ⟨x, l, rfl⟩ := length_some h'
    cases q
    have hy := number_lt y; rw [ly] at hy
    have b := le_number y; rw [ly] at b
    refine ⟨byte (2 + 4 * (t.toNat / 4)) :: (le 2 (number y) ++ x), .copy [] (64 + number y) n, ?_, .copy2 (by omega) (by omega) l, by simp [Act.op]⟩
    rw [b, ← byte_eq (b := t) (by omega)]; simp
  · rename_i n0 n1 n2
    have a0 : t.toNat % 4 ≠ 0 := n0
    have a1 : t.toNat % 4 ≠ 1 := n1
    have a2 : t.toNat % 4 ≠ 2 := n2
    split at h
    · simp only [Option.bind_eq_bind, Option.bind_eq_some_iff] at h
      obtain ⟨⟨o', s⟩, h, q⟩ := h
      obtain ⟨y, ly, rfl, rfl⟩ := num_some h
      cases q
      have hy := number_lt y; rw [ly] at hy
      have b := le_number y; rw [ly] at b
      dsimp only at e ⊢
      have lt : (s.take (1 + t.toNat / 4 / 2 % 4)).length = 1 + t.toNat / 4 / 2 % 4 := by simp; omega
      refine ⟨byte (3 + 8 * ((s.take (1 + t.toNat / 4 / 2 % 4)).length - 1) + 32 * (t.toNat / 4 / 8)) :: (le 2 (number y) ++ s.take (1 + t.toNat / 4 / 2 % 4)),
        .copy (s.take (1 + t.toNat / 4 / 2 % 4)) (64 + number y) (4 + t.toNat / 4 / 8), ?_, .fused2 (by omega) (by omega) (by omega) (by omega), by simp [Act.op, lt]⟩
      have d : t.toNat / 4 / 8 = t.toNat / 4 / 2 / 4 := by rw [Nat.div_div_eq_div_mul (t.toNat / 4)]
      rw [b, lt, ← byte_eq (b := t) (by omega)]; simp
    · simp only [Option.bind_eq_bind, Option.bind_eq_some_iff] at h
      obtain ⟨⟨o', s⟩, h, ⟨n, s'⟩, h', q⟩ := h
      obtain ⟨y, ly, rfl, rfl⟩ := num_some h
      obtain ⟨x, l, rfl⟩ := length_some h'
      cases q
      have hy := number_lt y; rw [ly] at hy
      have b := le_number y; rw [ly] at b
      dsimp only at e ⊢
      have w : ∀ z, z % 2 = 1 → z = 1 + 2 * (z / 2 % 4) + 2 ^ 3 * (z / 8 % 64) + 2 ^ 9 * (z / 512) := fun z h => by
        have a : z / 8 = z / 2 / 4 := by rw [Nat.div_div_eq_div_mul]
        have b : z / 512 = z / 8 / 64 := by rw [Nat.div_div_eq_div_mul]
        omega
      have w := w (t.toNat / 4 + 64 * number y) (by omega)
      have w : t.toNat + 256 * number y = 7 + 8 * ((t.toNat / 4 + 64 * number y) / 2 % 4) + 2 ^ 5 * ((t.toNat / 4 + 64 * number y) / 8 % 64) + 2 ^ 11 * ((t.toNat / 4 + 64 * number y) / 512) := by omega
      have ho : (t.toNat / 4 + 64 * number y) / 512 < 2 ^ 21 := by omega
      have hv : (t.toNat / 4 + 64 * number y) / 8 % 64 < 64 := by omega
      have hk : (t.toNat / 4 + 64 * number y) / 2 % 4 ≤ 3 := by omega
      generalize (t.toNat / 4 + 64 * number y) / 2 % 4 = k at *
      generalize (t.toNat / 4 + 64 * number y) / 8 % 64 = v at *
      generalize (t.toNat / 4 + 64 * number y) / 512 = u at *
      have lt : (s'.take k).length = k := by simp; omega
      have c : le 4 (t.toNat + 256 * number y) = t :: y := by have := le_number (t :: y); simpa only [number, ly, List.length_cons] using this
      refine ⟨le 4 (7 + 8 * (s'.take k).length + 2 ^ 5 * v + 2 ^ 11 * u) ++ (x ++ s'.take k), .copy (s'.take k) (65536 + u) n, ?_, .copy3 (by omega) hv ho l, by simp [Act.op, lt]⟩
      rw [lt, ← w, c]; simp

theorem does_step {book : Book} {size last s a r out last' r' out'} (h : Op false s a) (d : step size last (s ++ r) out = some (last', r', out')) :
    r' = r ∧ Does book last out a last' out' := by
  rw [step, op_of h (by rintro l e rfl; cases h <;> contradiction)] at d
  cases a <;> simp only [Act.op, Option.bind_eq_bind, Option.bind_some] at d
  · split at d
    · cases d
    · simp at d; obtain ⟨rfl, rfl, rfl⟩ := d
      exact ⟨rfl, by simpa [Block.copy] using .lits⟩
  · split at d
    · cases d
    · split at d
      · cases d
      · rename_i n _ c; simp at d; obtain ⟨rfl, rfl, rfl⟩ := d
        refine ⟨rfl, ?_⟩
        by_cases z : n = 0
        · subst z; rcases h with _ | ⟨_, _, h⟩
          rcases h with ⟨_, _, h⟩ | ⟨_, _, h⟩ <;> omega
        · simpa using .rep (by simp at c; omega)
  · split at d
    · cases d
    · split at d
      · cases d
      · rename_i l off n _ c; simp at d; obtain ⟨rfl, rfl, rfl⟩ := d
        refine ⟨rfl, .copy ?_⟩
        have z : 0 < n := by
          cases h with
          | copy1 _ _ h => rcases h with ⟨_, _, h⟩ | ⟨_, _, h⟩ <;> omega
          | copy2 _ _ h => rcases h with ⟨_, _, h⟩ | ⟨_, _, h⟩ <;> omega
          | fused2 => omega
          | copy3 _ _ _ h => rcases h with ⟨_, _, h⟩ | ⟨_, _, h⟩ <;> omega
        simp at c ⊢; omega
  · cases h <;> contradiction
/-- Outside the entries, an operation is the same in a block of type 5. -/
theorem Op.book {s a} (h : Op false s a) (n : ∀ t r, s = t :: r → ¬ isEntry t) : Op true s a := by
  cases h with
  | lits a b => exact .lits a b
  | rep a b c => exact .rep a (by have := n _ _ rfl; rw [entry_tag a] at this; omega) c
  | copy1 a b c => exact .copy1 a b c
  | copy2 a b c => exact .copy2 a b c
  | fused2 a b c d => exact .fused2 a b c d
  | copy3 a b c d => exact .copy3 a b c d
  | entry25 h => cases h
  | entry26 h => cases h
  | entry27 h => cases h
  | entry28 h => cases h
theorem of_step {book : Book} {size last t rest out last' r out'} (h : step size last (t :: rest) out = some (last', r, out')) :
    ∃ s a, t :: rest = s ++ r ∧ Op false s a ∧ Does book last out a last' out' := by
  have h0 := h
  simp only [step, Option.bind_eq_bind, Option.bind_eq_some_iff] at h
  obtain ⟨⟨o, r1⟩, h1, h⟩ := h
  dsimp only at h; split at h
  · cases h
  · obtain ⟨s, a, e, p, _⟩ := of_op h1 (by omega)
    rw [e] at h0
    obtain ⟨q, d⟩ := does_step (book := book) p h0
    exact ⟨s, a, by rw [e, q], p, d⟩
theorem of_entry {book : Book} {last : Nat} {out t rest l e r} (i : isEntry t) (h : entry (t.toNat / 8) rest = some (l, e, r)) (z : l ≤ r.length) :
    ∃ s a, t :: rest = s ++ r.drop l ∧ Op true s a ∧ Does book last out a last (out ++ r.take l ++ book e) := by
  have ht : ∀ v, t.toNat / 8 = v → t = byte (4 + 8 * v) := fun v q => byte_eq (by have := i.1; omega)
  have lt : (r.take l).length = l := by simp; omega
  have := i.2
  unfold entry at h
  split at h
  · simp only [Option.map_eq_some_iff] at h
    obtain ⟨⟨x, r'⟩, h, q⟩ := h; cases q
    obtain ⟨y, ly, rfl, rfl⟩ := num_some h
    have hy := number_lt y; rw [ly] at hy
    have b := le_number y; rw [ly] at b
    dsimp only at lt ⊢
    refine ⟨byte (4 + 8 * 25) :: (le 1 (number y % 64 + 2 ^ 6 * ((r'.take (number y / 64 + 1)).length - 1)) ++ r'.take (number y / 64 + 1)), _, ?_, .entry25 rfl (by omega) (by omega) (by omega), .entry⟩
    rw [lt, show number y % 64 + 2 ^ 6 * (number y / 64 + 1 - 1) = number y by omega, b, ← ht 25 (by assumption)]; simp
  · split at h
    · simp only [Option.map_eq_some_iff] at h
      obtain ⟨⟨x, r'⟩, h, q⟩ := h; cases q
      obtain ⟨y, ly, rfl, rfl⟩ := num_some h
      have hy := number_lt y; rw [ly] at hy
      have b := le_number y; rw [ly] at b
      refine ⟨byte (4 + 8 * 26) :: le 1 (number y), _, ?_, .entry26 rfl (by omega), by simpa using Does.entry (book := book) (last := last) (out := out) (l := []) (e := number y)⟩
      rw [b, ← ht 26 (by assumption)]; simp
    · split at h
      · simp only [Option.map_eq_some_iff] at h
        obtain ⟨⟨x, r'⟩, h, q⟩ := h; cases q
        obtain ⟨y, ly, rfl, rfl⟩ := num_some h
        have hy := number_lt y; rw [ly] at hy
        have b := le_number y; rw [ly] at b
        dsimp only at lt ⊢
        refine ⟨byte (4 + 8 * 27) :: (le 2 (number y % 16384 + 2 ^ 14 * ((r'.take (number y / 16384 + 1)).length - 1)) ++ r'.take (number y / 16384 + 1)), _, ?_, .entry27 rfl (by omega) (by omega) (by omega), .entry⟩
        rw [lt, show number y % 16384 + 2 ^ 14 * (number y / 16384 + 1 - 1) = number y by omega, b, ← ht 27 (by assumption)]; simp
      · simp only [Option.map_eq_some_iff] at h
        obtain ⟨⟨x, r'⟩, h, q⟩ := h; cases q
        obtain ⟨y, ly, rfl, rfl⟩ := num_some h
        have hy := number_lt y; rw [ly] at hy
        have b := le_number y; rw [ly] at b
        refine ⟨byte (4 + 8 * 28) :: le 2 (number y), _, ?_, .entry28 rfl (by omega), by simpa using Does.entry (book := book) (last := last) (out := out) (l := []) (e := number y)⟩
        rw [b, ← ht 28 (by omega)]; simp
theorem of_dictStep {book : Option Book} {size last t rest out last' r out'} (h : dictStep book size last (t :: rest) out = some (last', r, out')) :
    ∃ s a, t :: rest = s ++ r ∧ Op book.isSome s a ∧ Does (book.getD fun _ => []) last out a last' out' := by
  cases book with
  | none => exact of_step h
  | some book =>
    simp only [dictStep] at h
    split at h
    · simp only [Option.bind_eq_bind, Option.bind_eq_some_iff] at h
      obtain ⟨⟨l, e, r1⟩, h1, h⟩ := h
      dsimp only at h; split at h
      · cases h
      · cases h; exact of_entry (by assumption) h1 (by omega)
    · rename_i n
      obtain ⟨s, a, e, o, d⟩ := of_step (book := book) h
      exact ⟨s, a, e, o.book (fun t' r' q => by rw [q] at e; cases e; exact n), d⟩
theorem of_steps {book size n last src out fin} (h : dictSteps book size n last src out = some fin) : Ops book last out src fin := by
  induction n generalizing last src out with
  | zero => cases src with
    | nil => cases h; exact .nil
    | cons => cases h
  | succ n ih => cases src with
    | nil => cases h; exact .nil
    | cons t rest =>
      simp only [dictSteps, Option.bind_eq_some_iff] at h
      obtain ⟨⟨last', r, out'⟩, h, g⟩ := h
      obtain ⟨s, a, e, o, d⟩ := of_dictStep h
      rw [e]; exact .cons o d (ih g)
theorem Does.prefix {book last out a last' out'} (h : Does book last out a last' out') : out <+: out' := by
  have c : ∀ off n (o : List Byte), o <+: Block.copy off n o := fun off n => by
    induction n with
    | zero => exact fun o => List.prefix_rfl
    | succ n ih => exact fun o => (List.prefix_append _ _).trans (ih _)
  cases h with
  | lits => exact List.prefix_append _ _
  | rep => exact c _ _ _
  | copy => exact (List.prefix_append _ _).trans (c _ _ _)
  | entry => rw [List.append_assoc]; exact List.prefix_append _ _
theorem Ops.prefix {book last out src fin} (h : Ops book last out src fin) : out <+: fin := by
  induction h with
  | nil => exact List.prefix_rfl
  | cons _ d _ ih => exact d.prefix.trans ih
/-- What a decoder finds, the format allows. -/
theorem ops_decode {book content last size src out} (h : dictDecode book content last size src = some out) : Ops book last content src (content ++ out) ∧ out.length = size := by
  simp only [dictDecode, Option.bind_eq_some_iff] at h
  obtain ⟨fin, h, e⟩ := h
  have o := of_steps h
  split at e
  · cases e
    obtain ⟨x, rfl⟩ := o.prefix
    simp at *; exact ⟨o, by assumption⟩
  · cases e
/-- `Block.dictDecode` gives the only thing that the operations of a plain block can be read as. -/
theorem decode_iff {book content last size src out} : dictDecode book content last size src = some out ↔ Ops book last content src (content ++ out) ∧ out.length = size :=
  ⟨ops_decode, fun ⟨h, e⟩ => e ▸ decode_ops h⟩
end Minlz.Fmt
