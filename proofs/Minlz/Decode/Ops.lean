import Minlz.Decode.Spec
/-! Each kind of operation, byte by byte: what follows its tag and its length, or that it is cut short. -/
namespace Minlz.Decode
open Minlz.Block (num length)
variable {size last n off k : Nat} {t b1 b2 b3 b4 b5 b6 : BitVec 8} {r out : Bytes}

theorem len_lt {v e x y s} (h : v < e) : length v e x y s = some (x + v, s) := by unfold length; rw [ite_eq_left h]
theorem len_ge {v e x y s} (k : Nat) (h : v + 1 = e + k) (hk : 0 < k) :
    length v e x y s = (num k s).map fun (n, src) => (y + n, src) := by
  unfold length; rw [ite_eq_right (by omega), show v - e + 1 = k by omega]
macro "nums" : tactic => `(tactic| simp only [num, Option.map_some, Option.map_none, Option.bind_some, Option.bind_none])

/-! ### Literals and repeats: `t.toNat / 8` is the length, less 1, or 29 and up for 1 to 3 more bytes -/
theorem lit_0 (h : t.toNat % 8 = 0) (h1 : t.toNat / 8 < 29) (hn : n = t.toNat / 8 + 1) :
    dec size last (t :: r) out = lits size n r out (dec size last) := by
  rw [dec_lits h, len_lt h1]; nums; congr 1; omega
theorem lit_x (w : Nat) (h : t.toNat % 8 = 0) (h1 : t.toNat / 8 = 28 + w) (h0 : 0 < w) :
    dec size last (t :: r) out = (num w r).bind fun (n, r) => lits size (30 + n) r out (dec size last) := by
  rw [dec_lits h, len_ge w (by omega) h0, Option.bind_map]; rfl
theorem rep_0 (h : t.toNat % 8 = 4) (ho : out.length ≤ size) (h1 : t.toNat / 8 < 29) (hn : n = t.toNat / 8 + 1) :
    dec size last (t :: r) out = cpy size n last r out := by
  rw [dec_rep h ho, len_lt h1]; nums; congr 1; omega
theorem rep_x (w : Nat) (h : t.toNat % 8 = 4) (ho : out.length ≤ size) (h1 : t.toNat / 8 = 28 + w) (h0 : 0 < w) :
    dec size last (t :: r) out = (num w r).bind fun (n, r) => cpy size (30 + n) last r out := by
  rw [dec_rep h ho, len_ge w (by omega) h0, Option.bind_map]; rfl

/-! ### Copy1 -/
theorem c1_0 (h : t.toNat % 4 = 1) (ho : out.length ≤ size) (h1 : t.toNat / 4 % 16 < 15) (hn : n = 4 + t.toNat / 4 % 16)
    (hf : off = 1 + t.toNat / 64 + 4 * b1.toNat) : dec size last (t :: b1 :: r) out = cpy size n off r out := by
  rw [dec_copy1 h ho]; nums; rw [len_lt h1]; nums; congr 1 <;> omega
theorem c1_x (h : t.toNat % 4 = 1) (ho : out.length ≤ size) (h1 : t.toNat / 4 % 16 = 15) :
    dec size last (t :: b1 :: r) out = (num 1 r).bind fun (n, r) => cpy size (18 + n) (1 + t.toNat / 64 + 4 * b1.toNat) r out := by
  rw [dec_copy1 h ho]; nums; rw [len_ge 1 (by omega) (by decide), Option.bind_map]; rfl
theorem c1_nil (h : t.toNat % 4 = 1) (ho : out.length ≤ size) : dec size last [t] out = none := by rw [dec_copy1 h ho]; nums

/-! ### Copy2 -/
theorem c2_0 (h : t.toNat % 4 = 2) (ho : out.length ≤ size) (h1 : t.toNat / 4 < 61) (hn : n = 4 + t.toNat / 4)
    (hf : off = 64 + b1.toNat + 256 * b2.toNat) : dec size last (t :: b1 :: b2 :: r) out = cpy size n off r out := by
  rw [dec_copy2 h ho]; nums; rw [len_lt h1]; nums; congr 1 <;> omega
theorem c2_x (w : Nat) (h : t.toNat % 4 = 2) (ho : out.length ≤ size) (h1 : t.toNat / 4 = 60 + w) (h0 : 0 < w)
    (hf : off = 64 + b1.toNat + 256 * b2.toNat) :
    dec size last (t :: b1 :: b2 :: r) out = (num w r).bind fun (n, r) => cpy size (64 + n) off r out := by
  rw [dec_copy2 h ho]; nums; rw [len_ge w (by omega) h0, Option.bind_map, hf]; simp only [Function.comp_def, Nat.mul_zero, Nat.add_zero, Nat.add_assoc]
theorem c2_nil (h : t.toNat % 4 = 2) (ho : out.length ≤ size) (hr : r.length < 2) : dec size last (t :: r) out = none := by
  rw [dec_copy2 h ho]; match r, hr with | [], _ => nums | [_], _ => nums

/-! ### Fused Copy2 -/
theorem fu (h : t.toNat % 8 = 3) (hk : k = 1 + t.toNat / 8 % 4) (hn : n = 4 + t.toNat / 32) (hf : off = 64 + b1.toNat + 256 * b2.toNat) :
    dec size last (t :: b1 :: b2 :: r) out = lits size k r out (cpy size n off) := by
  rw [dec_fused h]; nums; subst hk hn hf; simp only [Nat.mul_zero, Nat.add_zero, Nat.add_assoc]
theorem fu_nil (h : t.toNat % 8 = 3) (hr : r.length < 2) : dec size last (t :: r) out = none := by
  rw [dec_fused h]; match r, hr with | [], _ => nums | [_], _ => nums

/-! ### Copy3 -/
theorem c3_0 (h : t.toNat % 8 = 7) (h1 : (t.toNat + 256 * b1.toNat) / 32 % 64 < 61) (hk : k = t.toNat / 8 % 4)
    (hn : n = 4 + (t.toNat + 256 * b1.toNat) / 32 % 64)
    (hf : off = 65536 + (t.toNat + 256 * b1.toNat + 65536 * b2.toNat + 16777216 * b3.toNat) / 2048) :
    dec size last (t :: b1 :: b2 :: b3 :: r) out = lits size k r out (cpy size n off) := by
  rw [dec_copy3 h]; nums; rw [len_lt (by omega)]; nums; subst hk hn hf; congr 2 <;> omega
theorem c3_x (w : Nat) (h : t.toNat % 8 = 7) (h1 : (t.toNat + 256 * b1.toNat) / 32 % 64 = 60 + w) (h0 : 0 < w) (hk : k = t.toNat / 8 % 4)
    (hf : off = 65536 + (t.toNat + 256 * b1.toNat + 65536 * b2.toNat + 16777216 * b3.toNat) / 2048) :
    dec size last (t :: b1 :: b2 :: b3 :: r) out = (num w r).bind fun (n, r) => lits size k r out (cpy size (64 + n) off) := by
  rw [dec_copy3 h]; nums; rw [len_ge w (by omega) h0, Option.bind_map]; subst hk
  have e : off = 65536 + (t.toNat / 4 + 64 * (b1.toNat + 256 * (b2.toNat + 256 * (b3.toNat + 256 * 0)))) / 512 := by omega
  rw [e]; rfl
theorem c3_nil (h : t.toNat % 8 = 7) (hr : r.length < 3) : dec size last (t :: r) out = none := by
  rw [dec_copy3 h]; match r, hr with | [], _ => nums | [_], _ => nums | [_, _], _ => nums

theorem num_cut {w : Nat} {r : Bytes} (h : r.length < w) : num w r = none := by
  induction w generalizing r with
  | zero => omega
  | succ w ih =>
    cases r with
    | nil => rfl
    | cons b r => simp only [List.length_cons] at h; simp only [num, ih (by omega : r.length < w), Option.map_none]
end Minlz.Decode
