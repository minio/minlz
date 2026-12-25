import Minlz.Copied
import Minlz.Spec.Dict
/-! The spec in the steps that the decoder takes: read a tag and its lengths, append literals, copy, go on. -/
namespace Minlz.Decode
open Minlz.Block (num length op step copy dictSteps dictStep isEntry entry Book)
export Minlz.Asm (Bytes)
variable {bk : Option Book} {size : Nat}

/-- What is left to do: the offset for a repeat, the rest of the block, and the output so far. -/
def dec (bk : Option Book) (size last : Nat) (r out : Bytes) : Option Bytes :=
  (dictSteps bk size r.length last r out).bind fun out => if out.length = size then some out else none

/-- Append `k` bytes of the block, and go on with `F`. -/
def lits (size k : Nat) (r out : Bytes) (F : Bytes → Bytes → Option Bytes) : Option Bytes :=
  if k > r.length ∨ out.length + k > size then none else F (r.drop k) (out ++ r.take k)
/-- Copy `n` bytes from `off` back, and go on. -/
def cpy (bk : Option Book) (size n off : Nat) (r out : Bytes) : Option Bytes :=
  if out.length + n > size ∨ off > out.length then none else dec bk size off r (copy off n out)

theorem steps_fuel : ∀ n last r out, r.length ≤ n → dictSteps bk size n last r out = dictSteps bk size r.length last r out := by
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

theorem dec_nil {last out} : dec bk size last [] out = if out.length = size then some out else none := rfl
theorem dec_cons {last b r out} : dec bk size last (b :: r) out =
    (dictStep bk size last (b :: r) out).bind fun (l, r, o) => dec bk size l r o := by
  simp only [dec, List.length_cons, dictSteps, Option.bind_assoc]
  cases e : dictStep bk size last (b :: r) out with
  | none => rfl
  | some x =>
    obtain ⟨l, r', o⟩ := x
    have := Block.dictStep_lt e; simp only [List.length_cons] at this
    simp only [Option.bind_some]; rw [steps_fuel r.length _ _ _ (by omega)]
/-- The operations that are not those of an entry. -/
theorem step_of {last b r out} (h : bk = none ∨ ¬ isEntry b) : dictStep bk size last (b :: r) out = step size last (b :: r) out := by
  cases bk with
  | none => rfl
  | some k => simp only [dictStep]; rw [ite_eq_right (h.resolve_left (by simp))]
/-- The tags of the others, for omega. -/
theorem not_entry {b : BitVec 8} (h : b.toNat % 8 ≠ 4 ∨ b.toNat / 8 < 25 ∨ 28 < b.toNat / 8) : bk = none ∨ ¬ isEntry b := .inr fun ⟨h1, h2, h3⟩ => by omega

/-- One operation, from what `op` reads. -/
theorem dec_op {last b r out k off n r'} (hb : bk = none ∨ ¬ isEntry b) (h : op last (b :: r) = some (⟨k, off, n⟩, r')) :
    dec bk size last (b :: r) out = lits size k r' out fun r out => if n = 0 then dec bk size off r out else cpy bk size n off r out := by
  rw [dec_cons, step_of hb, step, h]; simp only [Option.bind_eq_bind, Option.bind_some, lits, cpy]
  have e : k ≤ r'.length → (out ++ r'.take k).length = out.length + k := fun h => by simp; omega
  by_cases c1 : k > r'.length
  · simp [c1]
  have e := e (by omega)
  by_cases c2 : out.length + k > size
  · rw [ite_eq_left (.inr (by omega)), ite_eq_left (.inr c2)]; rfl
  rw [ite_eq_right (by omega : ¬ (k > r'.length ∨ out.length + k > size))]
  by_cases c3 : n = 0
  · subst c3; rw [ite_eq_right (by omega)]; simp [copy]
  rw [ite_eq_right c3, e]
  by_cases c4 : out.length + k + n > size
  · rw [ite_eq_left (.inr c4), ite_eq_left (.inl c4)]; rfl
  rw [ite_eq_right (by omega : ¬ (k > r'.length ∨ out.length + k + n > size))]
  by_cases c5 : off > out.length + k
  · rw [ite_eq_left ⟨by omega, c5⟩, ite_eq_left (.inr c5)]; rfl
  · rw [ite_eq_right (by omega), ite_eq_right (by omega)]; rfl
theorem dec_none {last b r out} (hb : bk = none ∨ ¬ isEntry b) (h : op last (b :: r) = none) : dec bk size last (b :: r) out = none := by
  rw [dec_cons, step_of hb, step, h]; rfl

theorem lits_zero {r out F} (h : out.length ≤ size) : lits size 0 r out F = F r out := by
  rw [lits, ite_eq_right (by omega)]; simp

/-! ### The kinds of operations, by the tag -/
section
variable {last : Nat} {t : BitVec 8} {r out : Bytes}
theorem dec_lits (h : t.toNat % 8 = 0) : dec bk size last (t :: r) out =
    (length (t.toNat / 8) 29 1 30 r).bind fun (n, r) => lits size n r out (dec bk size last) := by
  have N : bk = none ∨ ¬ isEntry t := not_entry (.inl (by omega))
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
    (hb : bk = none ∨ ¬ isEntry t) (e : op last (t :: r) = x.bind fun (n, r) => some (⟨0, off, n⟩, r)) (ho : out.length ≤ size) :
    dec bk size last (t :: r) out = x.bind fun (n, r) => cpy bk size n off r out := by
  cases x with
  | none => exact dec_none hb e
  | some x =>
    obtain ⟨n, r'⟩ := x
    have := hx _ _ rfl
    rw [dec_op hb e, lits_zero ho, ite_eq_right (by omega)]; rfl

theorem dec_rep (h : t.toNat % 8 = 4) (hb : bk = none ∨ ¬ isEntry t) (ho : out.length ≤ size) : dec bk size last (t :: r) out =
    (length (t.toNat / 8) 29 1 30 r).bind fun (n, r) => cpy bk size n last r out := by
  have N : bk = none ∨ ¬ isEntry t := hb
  have e1 : t.toNat % 4 = 0 := by omega
  have e2 : t.toNat / 4 % 2 = 1 := by omega
  have e3 : t.toNat / 4 / 2 = t.toNat / 8 := by omega
  exact dec_cpy (fun _ _ h => length_pos h (by decide) (by decide)) N (by simp [op, e1, e2, e3]) ho

theorem dec_copy1 (h : t.toNat % 4 = 1) (ho : out.length ≤ size) : dec bk size last (t :: r) out =
    (num 1 r).bind fun (o, r) => (length (t.toNat / 4 % 16) 15 4 18 r).bind fun (n, r) =>
      cpy bk size n (1 + t.toNat / 64 + 4 * o) r out := by
  have N : bk = none ∨ ¬ isEntry t := not_entry (.inl (by omega))
  have e3 : t.toNat / 4 / 16 = t.toNat / 64 := by omega
  cases e : num 1 r with
  | none => exact dec_none N (by simp [op, h, e])
  | some x => exact dec_cpy (fun _ _ h => length_pos h (by decide) (by decide)) N (by simp [op, h, e, e3]) ho

theorem dec_copy2 (h : t.toNat % 4 = 2) (ho : out.length ≤ size) : dec bk size last (t :: r) out =
    (num 2 r).bind fun (o, r) => (length (t.toNat / 4) 61 4 64 r).bind fun (n, r) => cpy bk size n (64 + o) r out := by
  have N : bk = none ∨ ¬ isEntry t := not_entry (.inl (by omega))
  cases e : num 2 r with
  | none => exact dec_none N (by simp [op, h, e])
  | some x => exact dec_cpy (fun _ _ h => length_pos h (by decide) (by decide)) N (by simp [op, h, e]) ho

theorem dec_fused (h : t.toNat % 8 = 3) : dec bk size last (t :: r) out =
    (num 2 r).bind fun (o, r) => lits size (1 + t.toNat / 8 % 4) r out (cpy bk size (4 + t.toNat / 32) (64 + o)) := by
  have N : bk = none ∨ ¬ isEntry t := not_entry (.inl (by omega))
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

theorem dec_copy3 (h : t.toNat % 8 = 7) : dec bk size last (t :: r) out =
    (num 3 r).bind fun (x, r) => (length ((t.toNat / 4 + 64 * x) / 8 % 64) 61 4 64 r).bind fun (n, r) =>
      lits size (t.toNat / 8 % 4) r out (cpy bk size n (65536 + (t.toNat / 4 + 64 * x) / 512)) := by
  have N : bk = none ∨ ¬ isEntry t := not_entry (.inl (by omega))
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
