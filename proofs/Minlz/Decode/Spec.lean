import Minlz.Copied
import Minlz.Spec.Dict
/-! The spec in the steps that the decoder takes: read a tag and its lengths, append literals, copy, go on. -/
namespace Minlz.Decode
open Minlz.Asm (getD_app copy_lt copy_ge)
open Minlz.Block (num length op step copy dictSteps dictStep isEntry entry Book)
export Minlz.Asm (Bytes)
/-- What a block can use besides itself: the phrase book, and the content of the dictionary if that is not at the start of the output. -/
structure Dict where
  book : Option Book
  cont : Bytes
/-- No phrase book, and no content of its own. -/
abbrev Dict.none : Dict := ⟨Option.none, []⟩
variable {dt : Dict} {size : Nat}

/-- The output after `n` bytes are copied from `off` back, where the content comes before it. -/
def grow (dt : Dict) (off n : Nat) (out : Bytes) : Bytes := (copy off n (dt.cont ++ out)).drop dt.cont.length
/-- The rest of the block `r`, after all of the output `o`, which starts with the content. -/
def rest (dt : Dict) (size last : Nat) (r o : Bytes) : Option Bytes :=
  (dictSteps dt.book (dt.cont.length + size) r.length last r o).bind fun o => if o.length = dt.cont.length + size then some (o.drop dt.cont.length) else none
/-- What is left to do: the offset for a repeat, the rest of the block, and the output so far. -/
def dec (dt : Dict) (size last : Nat) (r out : Bytes) : Option Bytes := rest dt size last r (dt.cont ++ out)

/-- Append `k` bytes of the block, and go on with `F`. -/
def lits (size k : Nat) (r out : Bytes) (F : Bytes → Bytes → Option Bytes) : Option Bytes :=
  if k > r.length ∨ out.length + k > size then none else F (r.drop k) (out ++ r.take k)
/-- Copy `n` bytes from `off` back, and go on. -/
def cpy (dt : Dict) (size n off : Nat) (r out : Bytes) : Option Bytes :=
  if out.length + n > size ∨ off > dt.cont.length + out.length then none else dec dt size off r (grow dt off n out)

theorem copy_app (off n : Nat) (x : Bytes) : ∃ y, y.length = n ∧ copy off n x = x ++ y := by
  induction n generalizing x with
  | zero => exact ⟨[], rfl, (List.append_nil x).symm⟩
  | succ n ih =>
    obtain ⟨y, h, e⟩ := ih (x ++ [x.getD (x.length - off) 0])
    exact ⟨[x.getD (x.length - off) 0] ++ y, by simp [h], by rw [copy, e, List.append_assoc]⟩
theorem grow_app (dt : Dict) (off n : Nat) (out : Bytes) : dt.cont ++ grow dt off n out = copy off n (dt.cont ++ out) := by
  obtain ⟨y, _, e⟩ := copy_app off n (dt.cont ++ out)
  rw [grow, e, List.append_assoc, List.drop_left]
theorem grow_length {off n : Nat} {out : Bytes} : (grow dt off n out).length = out.length + n := by
  have := congrArg List.length (grow_app dt off n out)
  rw [Block.copy_length, List.length_append, List.length_append] at this; omega
theorem grow_getD {off n i : Nat} {out : Bytes} : (grow dt off n out).getD i 0 = (copy off n (dt.cont ++ out)).getD (dt.cont.length + i) 0 := by
  rw [← grow_app, getD_app, ite_eq_right (by omega), Nat.add_sub_cancel_left]
/-- What was there stays. -/
theorem grow_lt {off n i : Nat} {out : Bytes} (h : i < out.length) : (grow dt off n out).getD i 0 = out.getD i 0 := by
  rw [grow_getD, copy_lt _ _ (by rw [List.length_append]; omega), getD_app, ite_eq_right (by omega), Nat.add_sub_cancel_left]
/-- A byte that comes from the content. -/
theorem grow_cont {off n j : Nat} {out : Bytes} (h1 : off ≤ dt.cont.length + out.length) (h2 : out.length + j < off) (h3 : j < n) :
    (grow dt off n out).getD (out.length + j) 0 = dt.cont.getD (dt.cont.length + out.length + j - off) 0 := by
  rw [grow_getD, copy_ge _ _ (by omega) (by rw [List.length_append]; exact h1) (by rw [List.length_append]; omega) (by rw [List.length_append]; omega),
    copy_lt _ _ (by rw [List.length_append]; omega), getD_app, ite_eq_left (by omega)]; congr 1; omega
/-- A byte that comes from the output. -/
theorem grow_ge {off n i : Nat} {out : Bytes} (h0 : 0 < off) (h1 : off ≤ dt.cont.length + out.length) (h2 : out.length ≤ i) (h3 : off ≤ i) (h4 : i < out.length + n) :
    (grow dt off n out).getD i 0 = (grow dt off n out).getD (i - off) 0 := by
  rw [grow_getD, grow_getD, copy_ge _ _ h0 (by rw [List.length_append]; exact h1) (by rw [List.length_append]; omega) (by rw [List.length_append]; omega)]; congr 1; omega
/-- A copy that does not reach back to the content is one of the output alone. -/
theorem grow_near {off n : Nat} {out : Bytes} (h0 : 0 < off) (h : off ≤ out.length) : ∀ i, i < out.length + n → (grow dt off n out).getD i 0 = (copy off n out).getD i 0 := by
  intro i
  induction i using Nat.strongRecOn with
  | _ i ih =>
    intro hi
    by_cases c : i < out.length
    · rw [grow_lt c, copy_lt _ _ c]
    · rw [grow_ge h0 (by omega) (by omega) (by omega) hi, copy_ge _ _ h0 h (by omega) hi]; exact ih _ (by omega) (by omega)

theorem steps_fuel {bk : Option Book} {size : Nat} : ∀ n last r out, r.length ≤ n → dictSteps bk size n last r out = dictSteps bk size r.length last r out := by
  intro n
  induction n using Nat.strongRecOn with
  | _ n ih =>
  intro last r out h
  match r, n, h with
  | [], 0, _ => rfl
  | [], n + 1, _ => rfl
  | b :: r, n + 1, h =>
    simp only [List.length_cons, dictSteps]
    simp only [List.length_cons] at h
    cases e : dictStep bk size last (b :: r) out with
    | none => rfl
    | some x =>
      obtain ⟨l, r', o⟩ := x
      have := Block.dictStep_lt e; simp only [List.length_cons] at this
      simp only [Option.bind_some]
      rw [ih n (by omega) _ _ _ (by omega)]
      by_cases c : r.length < n + 1
      · rw [ih r.length c _ _ _ (by omega)]
      · omega

theorem dec_nil {last out} : dec dt size last [] out = if out.length = size then some out else none := by
  simp only [dec, rest, List.length_nil, dictSteps, Option.bind_some, List.length_append, List.drop_left, Nat.add_left_cancel_iff]
theorem dec_cons {last b r out} : dec dt size last (b :: r) out =
    (dictStep dt.book (dt.cont.length + size) last (b :: r) (dt.cont ++ out)).bind fun (l, r, o) => rest dt size l r o := by
  simp only [dec, rest, List.length_cons, dictSteps, Option.bind_assoc]
  cases e : dictStep dt.book (dt.cont.length + size) last (b :: r) (dt.cont ++ out) with
  | none => rfl
  | some x =>
    obtain ⟨l, r', o⟩ := x
    have := Block.dictStep_lt e; simp only [List.length_cons] at this
    simp only [Option.bind_some]; rw [steps_fuel r.length _ _ _ (by omega)]
/-- The operations that are not those of an entry. -/
theorem step_of {bk : Option Book} {size last b r out} (h : bk = none ∨ ¬ isEntry b) : dictStep bk size last (b :: r) out = step size last (b :: r) out := by
  cases bk with
  | none => rfl
  | some k => simp only [dictStep]; rw [ite_eq_right (h.resolve_left (by simp))]
/-- The tags of the others, for omega. -/
theorem not_entry {bk : Option Book} {b : BitVec 8} (h : b.toNat % 8 ≠ 4 ∨ b.toNat / 8 < 25 ∨ 28 < b.toNat / 8) : bk = none ∨ ¬ isEntry b := .inr fun ⟨h1, h2, h3⟩ => by omega

/-- One operation, from what `op` reads. -/
theorem dec_op {last b r out k off n r'} (hb : dt.book = none ∨ ¬ isEntry b) (h : op last (b :: r) = some (⟨k, off, n⟩, r')) :
    dec dt size last (b :: r) out = lits size k r' out fun r out => if n = 0 then dec dt size off r out else cpy dt size n off r out := by
  rw [dec_cons, step_of hb, step, h]; simp only [Option.bind_eq_bind, Option.bind_some, lits, cpy, List.length_append]
  have e : k ≤ r'.length → (out ++ r'.take k).length = out.length + k := fun h => by simp; omega
  by_cases c1 : k > r'.length
  · simp [c1]
  have e := e (by omega)
  by_cases c2 : out.length + k > size
  · rw [ite_eq_left (.inr (by omega)), ite_eq_left (.inr c2)]; rfl
  rw [ite_eq_right (by omega : ¬ (k > r'.length ∨ out.length + k > size))]
  by_cases c3 : n = 0
  · subst c3; rw [ite_eq_right (by omega)]; simp [copy, dec, List.append_assoc]
  have e' : (r'.take k).length = k := by simp; omega
  rw [ite_eq_right c3, e']
  by_cases c4 : out.length + k + n > size
  · rw [ite_eq_left (.inr (by omega)), ite_eq_left (.inl c4)]; rfl
  rw [ite_eq_right (by omega : ¬ (k > r'.length ∨ dt.cont.length + out.length + k + n > dt.cont.length + size))]
  by_cases c5 : off > dt.cont.length + (out.length + k)
  · rw [ite_eq_left ⟨by omega, by omega⟩, ite_eq_left (.inr c5)]; rfl
  · rw [ite_eq_right (by omega), ite_eq_right (by omega)]; simp only [Option.bind_some, dec, grow_app, List.append_assoc]
theorem dec_none {last b r out} (hb : dt.book = none ∨ ¬ isEntry b) (h : op last (b :: r) = none) : dec dt size last (b :: r) out = none := by
  rw [dec_cons, step_of hb, step, h]; rfl

theorem lits_zero {r out F} (h : out.length ≤ size) : lits size 0 r out F = F r out := by
  rw [lits, ite_eq_right (by omega)]; simp

/-! ### The kinds of operations, by the tag -/
section
variable {last : Nat} {t : BitVec 8} {r out : Bytes}
theorem dec_lits (h : t.toNat % 8 = 0) : dec dt size last (t :: r) out =
    (length (t.toNat / 8) 29 1 30 r).bind fun (n, r) => lits size n r out (dec dt size last) := by
  have N : dt.book = none ∨ ¬ isEntry t := not_entry (.inl (by omega))
  have e1 : t.toNat % 4 = 0 := by omega
  have e2 : t.toNat / 4 % 2 = 0 := by omega
  have e3 : t.toNat / 4 / 2 = t.toNat / 8 := by omega
  cases e : length (t.toNat / 8) 29 1 30 r with
  | none => exact dec_none N (by simp [op, e1, e3, e])
  | some x => obtain ⟨n, r'⟩ := x; rw [dec_op N (k := n) (off := last) (n := 0) (r' := r') (by simp [op, e1, e2, e3, e])]; rfl

theorem length_pos {v e a b s n r'} (h : length v e a b s = some (n, r')) (ha : 0 < a) (hb : 0 < b) : 0 < n := by
  unfold length at h; split at h
  · cases h; omega
  · simp only [Option.map_eq_some_iff] at h; obtain ⟨⟨n', r'⟩, h, e⟩ := h; cases e; omega

theorem dec_cpy {x : Option (Nat × Bytes)} {off} (hx : ∀ n r', x = some (n, r') → 0 < n)
    (hb : dt.book = none ∨ ¬ isEntry t) (e : op last (t :: r) = x.bind fun (n, r) => some (⟨0, off, n⟩, r)) (ho : out.length ≤ size) :
    dec dt size last (t :: r) out = x.bind fun (n, r) => cpy dt size n off r out := by
  cases x with
  | none => exact dec_none hb e
  | some x =>
    obtain ⟨n, r'⟩ := x
    have := hx _ _ rfl
    rw [dec_op hb e, lits_zero ho, ite_eq_right (by omega)]; rfl

theorem dec_rep (h : t.toNat % 8 = 4) (hb : dt.book = none ∨ ¬ isEntry t) (ho : out.length ≤ size) : dec dt size last (t :: r) out =
    (length (t.toNat / 8) 29 1 30 r).bind fun (n, r) => cpy dt size n last r out := by
  have N : dt.book = none ∨ ¬ isEntry t := hb
  have e1 : t.toNat % 4 = 0 := by omega
  have e2 : t.toNat / 4 % 2 = 1 := by omega
  have e3 : t.toNat / 4 / 2 = t.toNat / 8 := by omega
  exact dec_cpy (fun _ _ h => length_pos h (by decide) (by decide)) N (by simp [op, e1, e2, e3]) ho

theorem dec_copy1 (h : t.toNat % 4 = 1) (ho : out.length ≤ size) : dec dt size last (t :: r) out =
    (num 1 r).bind fun (o, r) => (length (t.toNat / 4 % 16) 15 4 18 r).bind fun (n, r) =>
      cpy dt size n (1 + t.toNat / 64 + 4 * o) r out := by
  have N : dt.book = none ∨ ¬ isEntry t := not_entry (.inl (by omega))
  have e3 : t.toNat / 4 / 16 = t.toNat / 64 := by omega
  cases e : num 1 r with
  | none => exact dec_none N (by simp [op, h, e])
  | some x => exact dec_cpy (fun _ _ h => length_pos h (by decide) (by decide)) N (by simp [op, h, e, e3]) ho

theorem dec_copy2 (h : t.toNat % 4 = 2) (ho : out.length ≤ size) : dec dt size last (t :: r) out =
    (num 2 r).bind fun (o, r) => (length (t.toNat / 4) 61 4 64 r).bind fun (n, r) => cpy dt size n (64 + o) r out := by
  have N : dt.book = none ∨ ¬ isEntry t := not_entry (.inl (by omega))
  cases e : num 2 r with
  | none => exact dec_none N (by simp [op, h, e])
  | some x => exact dec_cpy (fun _ _ h => length_pos h (by decide) (by decide)) N (by simp [op, h, e]) ho

theorem dec_fused (h : t.toNat % 8 = 3) : dec dt size last (t :: r) out =
    (num 2 r).bind fun (o, r) => lits size (1 + t.toNat / 8 % 4) r out (cpy dt size (4 + t.toNat / 32) (64 + o)) := by
  have N : dt.book = none ∨ ¬ isEntry t := not_entry (.inl (by omega))
  have e1 : t.toNat % 4 = 3 := by omega
  have e2 : t.toNat / 4 % 2 = 0 := by omega
  have e3 : t.toNat / 4 / 2 = t.toNat / 8 := by omega
  have e4 : t.toNat / 4 / 8 = t.toNat / 32 := by omega
  cases e : num 2 r with
  | none => exact dec_none N (by simp [op, e1, e2, e])
  | some x =>
    obtain ⟨o, r'⟩ := x
    rw [dec_op N (k := 1 + t.toNat / 8 % 4) (off := 64 + o) (n := 4 + t.toNat / 32) (r' := r') (by simp [op, e1, e2, e3, e4, e])]
    simp

theorem dec_copy3 (h : t.toNat % 8 = 7) : dec dt size last (t :: r) out =
    (num 3 r).bind fun (x, r) => (length ((t.toNat / 4 + 64 * x) / 8 % 64) 61 4 64 r).bind fun (n, r) =>
      lits size (t.toNat / 8 % 4) r out (cpy dt size n (65536 + (t.toNat / 4 + 64 * x) / 512)) := by
  have N : dt.book = none ∨ ¬ isEntry t := not_entry (.inl (by omega))
  have e1 : t.toNat % 4 = 3 := by omega
  have e2 : t.toNat / 4 % 2 = 1 := by omega
  cases e : num 3 r with
  | none => exact dec_none N (by simp [op, e1, e2, e])
  | some x =>
    obtain ⟨x, r'⟩ := x
    have e3 : (t.toNat / 4 + 64 * x) / 2 % 4 = t.toNat / 8 % 4 := by omega
    simp only [Option.bind_some]
    cases e' : length ((t.toNat / 4 + 64 * x) / 8 % 64) 61 4 64 r' with
    | none => exact dec_none N (by simp [op, e1, e2, e, e'])
    | some y =>
      obtain ⟨n, r''⟩ := y
      have := length_pos e' (by decide) (by decide)
      rw [dec_op N (k := t.toNat / 8 % 4) (off := 65536 + (t.toNat / 4 + 64 * x) / 512) (n := n) (r' := r'')
        (by simp [op, e1, e2, e, e', e3])]
      simp [show n ≠ 0 by omega]
end
end Minlz.Decode
