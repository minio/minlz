import Minlz.Spec.Block
/-! The spec in the steps that the decoder takes: read a tag and its lengths, append literals, copy, go on. -/
namespace Minlz.Decode
open Minlz.Block (num length op step steps copy decode)
abbrev Bytes := List (BitVec 8)
variable {size : Nat}

/-- What is left to do: the offset for a repeat, the rest of the block, and the output so far. -/
def dec (size last : Nat) (r out : Bytes) : Option Bytes :=
  (steps size r.length last r out).bind fun out => if out.length = size then some out else none

/-- Append `k` bytes of the block, and go on with `F`. -/
def lits (size k : Nat) (r out : Bytes) (F : Bytes → Bytes → Option Bytes) : Option Bytes :=
  if k > r.length ∨ out.length + k > size then none else F (r.drop k) (out ++ r.take k)
/-- Copy `n` bytes from `off` back, and go on. -/
def cpy (size n off : Nat) (r out : Bytes) : Option Bytes :=
  if out.length + n > size ∨ off > out.length then none else dec size off r (copy off n out)

theorem steps_fuel : ∀ n last r out, r.length ≤ n → steps size n last r out = steps size r.length last r out := by
  intro n
  induction n using Nat.strongRecOn with
  | _ n ih =>
  intro last r out h
  match r, n, h with
  | [], 0, _ => rfl
  | [], n + 1, _ => rfl
  | b :: r, n + 1, h =>
    simp only [List.length_cons, steps]
    simp only [List.length_cons] at h
    cases e : step size last (b :: r) out with
    | none => rfl
    | some x =>
      obtain ⟨l, r', o⟩ := x
      have := Block.step_lt e; simp only [List.length_cons] at this
      simp only [Option.bind_some]
      rw [ih n (by omega) _ _ _ (by omega)]
      by_cases c : r.length < n + 1
      · rw [ih r.length c _ _ _ (by omega)]
      · omega

theorem dec_nil {last out} : dec size last [] out = if out.length = size then some out else none := rfl
theorem dec_cons {last b r out} : dec size last (b :: r) out =
    (step size last (b :: r) out).bind fun (l, r, o) => dec size l r o := by
  simp only [dec, List.length_cons, steps, Option.bind_assoc]
  cases e : step size last (b :: r) out with
  | none => rfl
  | some x =>
    obtain ⟨l, r', o⟩ := x
    have := Block.step_lt e; simp only [List.length_cons] at this
    simp only [Option.bind_some]; rw [steps_fuel r.length _ _ _ (by omega)]
theorem dec_decode {r} : dec size 1 r [] = decode size r := rfl

/-- One operation, from what `op` reads. -/
theorem dec_op {last b r out k off n r'} (h : op last (b :: r) = some (⟨k, off, n⟩, r')) :
    dec size last (b :: r) out = lits size k r' out fun r out => if n = 0 then dec size off r out else cpy size n off r out := by
  rw [dec_cons, step, h]; simp only [Option.bind_eq_bind, Option.bind_some, lits, cpy]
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
theorem dec_none {last b r out} (h : op last (b :: r) = none) : dec size last (b :: r) out = none := by
  rw [dec_cons, step, h]; rfl

theorem lits_zero {r out F} (h : out.length ≤ size) : lits size 0 r out F = F r out := by
  rw [lits, ite_eq_right (by omega)]; simp

/-! ### The kinds of operations, by the tag -/
section
variable {last : Nat} {t : BitVec 8} {r out : Bytes}
theorem dec_lits (h : t.toNat % 8 = 0) : dec size last (t :: r) out =
    (length (t.toNat / 8) 29 1 30 r).bind fun (n, r) => lits size n r out (dec size last) := by
  have e1 : t.toNat % 4 = 0 := by omega
  have e2 : t.toNat / 4 % 2 = 0 := by omega
  have e3 : t.toNat / 4 / 2 = t.toNat / 8 := by omega
  cases e : length (t.toNat / 8) 29 1 30 r with
  | none => exact dec_none (by simp [op, e1, e3, e])
  | some x => obtain ⟨n, r'⟩ := x; rw [dec_op (k := n) (off := last) (n := 0) (r' := r') (by simp [op, e1, e2, e3, e])]; rfl

theorem length_pos {v e a b s n r'} (h : length v e a b s = some (n, r')) (ha : 0 < a) (hb : 0 < b) : 0 < n := by
  unfold length at h; split at h
  · cases h; omega
  · simp only [Option.map_eq_some_iff] at h; obtain ⟨⟨n', r'⟩, h, e⟩ := h; cases e; omega

theorem dec_cpy {x : Option (Nat × Bytes)} {off} (hx : ∀ n r', x = some (n, r') → 0 < n)
    (e : op last (t :: r) = x.bind fun (n, r) => some (⟨0, off, n⟩, r)) (ho : out.length ≤ size) :
    dec size last (t :: r) out = x.bind fun (n, r) => cpy size n off r out := by
  cases x with
  | none => exact dec_none e
  | some x =>
    obtain ⟨n, r'⟩ := x
    have := hx _ _ rfl
    rw [dec_op e, lits_zero ho, ite_eq_right (by omega)]; rfl

theorem dec_rep (h : t.toNat % 8 = 4) (ho : out.length ≤ size) : dec size last (t :: r) out =
    (length (t.toNat / 8) 29 1 30 r).bind fun (n, r) => cpy size n last r out := by
  have e1 : t.toNat % 4 = 0 := by omega
  have e2 : t.toNat / 4 % 2 = 1 := by omega
  have e3 : t.toNat / 4 / 2 = t.toNat / 8 := by omega
  exact dec_cpy (fun _ _ h => length_pos h (by decide) (by decide)) (by simp [op, e1, e2, e3]) ho

theorem dec_copy1 (h : t.toNat % 4 = 1) (ho : out.length ≤ size) : dec size last (t :: r) out =
    (num 1 r).bind fun (o, r) => (length (t.toNat / 4 % 16) 15 4 18 r).bind fun (n, r) =>
      cpy size n (1 + t.toNat / 64 + 4 * o) r out := by
  have e3 : t.toNat / 4 / 16 = t.toNat / 64 := by omega
  cases e : num 1 r with
  | none => exact dec_none (by simp [op, h, e])
  | some x => exact dec_cpy (fun _ _ h => length_pos h (by decide) (by decide)) (by simp [op, h, e, e3]) ho

theorem dec_copy2 (h : t.toNat % 4 = 2) (ho : out.length ≤ size) : dec size last (t :: r) out =
    (num 2 r).bind fun (o, r) => (length (t.toNat / 4) 61 4 64 r).bind fun (n, r) => cpy size n (64 + o) r out := by
  cases e : num 2 r with
  | none => exact dec_none (by simp [op, h, e])
  | some x => exact dec_cpy (fun _ _ h => length_pos h (by decide) (by decide)) (by simp [op, h, e]) ho

theorem dec_fused (h : t.toNat % 8 = 3) : dec size last (t :: r) out =
    (num 2 r).bind fun (o, r) => lits size (1 + t.toNat / 8 % 4) r out (cpy size (4 + t.toNat / 32) (64 + o)) := by
  have e1 : t.toNat % 4 = 3 := by omega
  have e2 : t.toNat / 4 % 2 = 0 := by omega
  have e3 : t.toNat / 4 / 2 = t.toNat / 8 := by omega
  have e4 : t.toNat / 4 / 8 = t.toNat / 32 := by omega
  cases e : num 2 r with
  | none => exact dec_none (by simp [op, e1, e2, e])
  | some x =>
    obtain ⟨o, r'⟩ := x
    rw [dec_op (k := 1 + t.toNat / 8 % 4) (off := 64 + o) (n := 4 + t.toNat / 32) (r' := r') (by simp [op, e1, e2, e3, e4, e])]
    simp

theorem dec_copy3 (h : t.toNat % 8 = 7) : dec size last (t :: r) out =
    (num 3 r).bind fun (x, r) => (length ((t.toNat / 4 + 64 * x) / 8 % 64) 61 4 64 r).bind fun (n, r) =>
      lits size (t.toNat / 8 % 4) r out (cpy size n (65536 + (t.toNat / 4 + 64 * x) / 512)) := by
  have e1 : t.toNat % 4 = 3 := by omega
  have e2 : t.toNat / 4 % 2 = 1 := by omega
  cases e : num 3 r with
  | none => exact dec_none (by simp [op, e1, e2, e])
  | some x =>
    obtain ⟨x, r'⟩ := x
    have e3 : (t.toNat / 4 + 64 * x) / 2 % 4 = t.toNat / 8 % 4 := by omega
    simp only [Option.bind_some]
    cases e' : length ((t.toNat / 4 + 64 * x) / 8 % 64) 61 4 64 r' with
    | none => exact dec_none (by simp [op, e1, e2, e, e'])
    | some y =>
      obtain ⟨n, r''⟩ := y
      have := length_pos e' (by decide) (by decide)
      rw [dec_op (k := t.toNat / 8 % 4) (off := 65536 + (t.toNat / 4 + 64 * x) / 512) (n := n) (r' := r'')
        (by simp [op, e1, e2, e, e', e3])]
      simp [show n ≠ 0 by omega]
end

/-! ### Copies, byte by byte -/
theorem getD_app (x y : Bytes) (i : Nat) :
    (x ++ y).getD i 0 = if i < x.length then x.getD i 0 else y.getD (i - x.length) 0 := by
  simp only [List.getD_eq_getElem?_getD]; split
  · next h => rw [List.getElem?_append_left h]
  · next h => rw [List.getElem?_append_right (by omega)]
/-- What was there stays. -/
theorem copy_lt {off : Nat} (n : Nat) (out : Bytes) {i : Nat} (h : i < out.length) :
    (copy off n out).getD i 0 = out.getD i 0 := by
  induction n generalizing out with
  | zero => rfl
  | succ n ih => rw [copy, ih _ (by simp; omega), getD_app, ite_eq_left h]
/-- Each new byte is the one `off` before it. -/
theorem copy_ge {off : Nat} (n : Nat) (out : Bytes) (h0 : 0 < off) (h1 : off ≤ out.length) {i : Nat}
    (a : out.length ≤ i) (b : i < out.length + n) : (copy off n out).getD i 0 = (copy off n out).getD (i - off) 0 := by
  induction n generalizing out with
  | zero => omega
  | succ n ih =>
    rw [copy]
    by_cases c : i = out.length
    · subst c
      rw [copy_lt _ _ (by simp), getD_app, ite_eq_right (by omega), Nat.sub_self, List.getD_cons_zero,
        copy_lt _ _ (by simp; omega), getD_app, ite_eq_left (by omega)]
    · exact ih _ (by simp; omega) (by simp; omega) (by simp; omega)
end Minlz.Decode
