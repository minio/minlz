import Minlz.Huffman.AMD64.Tac
import Minlz.Huffman.Unpack
/-! Huffman blocks on amd64: the code for flat codes has other vector registers for each number of bits, so that they are numbered here; and shifts of 2 bytes at a time, bit by bit. -/
namespace Minlz.Huffman.AMD64
open Minlz.Asm
set_option linter.unusedSimpArgs false
variable {Lab : Type} {W : World} {m : Nat → Byte} {Q : St → Prop} {code : Lab → List (Ln Lab)} {c' : List (Ln Lab)} {s : St} {V : Nat → Nat → Byte}

/-! ### Numbered registers -/
def yx : Nat → X | 0 => .x0 | 1 => .x1 | 2 => .x2 | 3 => .x3 | 4 => .x4 | 5 => .x5 | n + 6 => .v (Fin.ofNat 26 n)
/-- `s` with the vectors `V` and the memory `m`. -/
abbrev vst (s : St) (V : Nat → Nat → Byte) (m : Nat → Byte) : St := { s with x0 := V 0, x1 := V 1, x2 := V 2, x3 := V 3, x4 := V 4, x5 := V 5, v := fun i => V (i.val + 6), m := m }
def upd (V : Nat → Nat → Byte) (d : Nat) (f : Nat → Byte) (i : Nat) : Nat → Byte := if i = d then f else V i
theorem upd_eq {d : Nat} {f : Nat → Byte} : upd V d f d = f := ite_eq_left rfl
theorem upd_ne {d i : Nat} {f : Nat → Byte} (h : i ≠ d) : upd V d f i = V i := ite_eq_right h
theorem vst_get : ∀ {i : Nat}, i < 32 → (vst s V m).getx (yx i) = V i
  | 0, _ | 1, _ | 2, _ | 3, _ | 4, _ | 5, _ => rfl
  | n + 6, h => by simp only [yx, St.getx, Fin.ofNat, Nat.mod_eq_of_lt (show n < 26 by omega)]
theorem vst_set {f : Nat → Byte} : ∀ {d : Nat}, d < 32 → (vst s V m).setx (yx d) f = vst s (upd V d f) m
  | 0, _ | 1, _ | 2, _ | 3, _ | 4, _ | 5, _ => by simp [vst, yx, St.setx, upd]
  | n + 6, h => by
    simp only [vst, yx, St.setx, upd, St.mk.injEq, true_and, and_true]
    refine ⟨rfl, rfl, rfl, rfl, rfl, rfl, funext fun i => ?_⟩
    simp only [Fin.ext_iff, Fin.ofNat, Nat.mod_eq_of_lt (show n < 26 by omega), Nat.add_right_cancel_iff]
def regsOf (s : St) (i : Nat) : Nat → Byte := s.getx (yx i)
theorem vst_self : vst s (regsOf s) s.m = s := by
  have : (fun i : Fin 26 => regsOf s (i.val + 6)) = s.v := funext fun i => by simp only [regsOf, yx, St.getx, Fin.ofNat, Nat.mod_eq_of_lt i.isLt]
  simp only [vst, this]; rfl

def bin (f : Yf) (z d a b : Nat) : Ln Lab := .i (.avx2 (.bin f z (yx d) (yx a) (yx b)))
def shi (l : Bool) (z k d a : Nat) : Ln Lab := .i (.avx2 (.shi l z k (yx d) (yx a)))
theorem bin_ok {f : Yf} {z d a b : Nat} (hd : d < 32) (ha : a < 32) (hb : b < 32) (g : Run code W Q c' (vst s (upd V d fun j => if j < z then f.op (V a) (V b) j else 0) m)) : Run code W Q (bin f z d a b :: c') (vst s V m) := by
  refine .i trivial ?_
  dsimp only [next, Y.next]; rw [vst_get ha, vst_get hb, vst_set hd]; exact g
theorem shi_ok {l : Bool} {z k d a : Nat} (hd : d < 32) (ha : a < 32) (g : Run code W Q c' (vst s (upd V d fun j => if j < z then lanes 2 (fun i => if l then lane 2 (V a) i * 2 ^ k else lane 2 (V a) i / 2 ^ k) j else 0) m)) :
    Run code W Q (shi l z k d a :: c') (vst s V m) := by
  refine .i trivial ?_
  dsimp only [next, Y.next]; rw [vst_get ha, vst_set hd]; exact g

/-! ### Shifts of 2 bytes at a time -/
theorem lane_bit {x : Nat → Byte} {j i : Nat} (h : i < 8) : (lane 2 x (j / 2)).testBit (8 * (j % 2) + i) = (x j).getLsbD i := by
  have e := byte_le x (2 * (j / 2)) (show j % 2 < 2 by omega)
  rw [show 2 * (j / 2) + j % 2 = j by omega] at e
  rw [← e]
  simp only [lane, byteOf, BitVec.getLsbD_ofNat, h, decide_true, Bool.true_and, show 256 ^ (j % 2) = 2 ^ (8 * (j % 2)) by rw [Nat.pow_mul], Nat.testBit_div_two_pow]
  rw [Nat.add_comm]
theorem shr_bit {x : Nat → Byte} {k j i : Nat} (h : i + k < 8) : (lanes 2 (fun i => lane 2 x i / 2 ^ k) j).getLsbD i = (x j).getLsbD (i + k) := by
  rw [← lane_bit h]
  simp only [lanes, byteOf, BitVec.getLsbD_ofNat, show i < 8 by omega, decide_true, Bool.true_and, show 256 ^ (j % 2) = 2 ^ (8 * (j % 2)) by rw [Nat.pow_mul], Nat.testBit_div_two_pow]
  exact congrArg _ (by omega)
theorem shl_bit {x : Nat → Byte} {k j i : Nat} (h : k ≤ i) (h8 : i < 8) : (lanes 2 (fun i => lane 2 x i * 2 ^ k) j).getLsbD i = (x j).getLsbD (i - k) := by
  rw [← lane_bit (show i - k < 8 by omega)]
  simp only [lanes, byteOf, BitVec.getLsbD_ofNat, h8, decide_true, Bool.true_and, show 256 ^ (j % 2) = 2 ^ (8 * (j % 2)) by rw [Nat.pow_mul], Nat.testBit_div_two_pow, Nat.testBit_mul_two_pow]
  rw [show decide (k ≤ i + 8 * (j % 2)) = true from decide_eq_true (by omega), Bool.true_and]
  exact congrArg _ (by omega)
theorem top_bit : ∀ b : Byte, b.toNat < 128 ↔ b.getLsbD 7 = false := by decide +kernel
theorem get_bit {b : Byte} {i : Nat} : b.getLsbD i = decide (b.toNat / 2 ^ i % 2 = 1) := by
  rw [BitVec.getLsbD, Nat.testBit_eq_decide_div_mod_eq]
end Minlz.Huffman.AMD64
