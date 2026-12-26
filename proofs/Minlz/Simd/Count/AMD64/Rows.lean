import Minlz.Simd.Count.Sums
/-! What AVX2 code does with one row of 32 bytes of a stream, wherever the row comes from: a loop, or the bytes that are left over. -/
namespace Minlz.Simd.Count.AMD64
open Minlz.Asm Minlz.Simd
set_option linter.unusedSimpArgs false

/-- All bytes of a register are `c`. -/
def All (x : Nat → Byte) (c : Byte) : Prop := ∀ j, j < 32 → x j = c
theorem zeros {x : Nat → Byte} : All (fun j => if j < 32 then Vop.op x x .eor j else 0) 0 := fun j hj => by dsimp only; rw [ite_eq_left hj]; exact BitVec.xor_self
theorem ones {x : Nat → Byte} : All (fun j => if j < 32 then Vop.op x x .eq j else 0) 255 := fun j hj => by dsimp only; rw [ite_eq_left hj]; simp only [Vop.op, ite_true]
theorem tot_zero {x : Nat → Byte} (h : All x 0) : tot 8 4 x = 0 := by
  have : ∀ i, i < 4 → lane 8 x i = 0 := fun i hi => (lane_congr (y := fun _ => 0) (i' := 0) fun j hj => h _ (by omega)).trans (by decide +kernel)
  simp only [tot, sum, this 0 (by decide), this 1 (by decide), this 2 (by decide), this 3 (by decide)]
theorem flag_zero {P : Nat → Prop} {y : Nat → Byte} (h : All y 255) : Flag P y 0 := fun j hj => .inl ⟨h j hj, fun r hr => absurd hr (by omega)⟩

/-- A constant in all bytes, as the entry blocks make it. -/
theorem const {n : Nat} : All (fun _ => (if 0 < 4 then byteOf n 0 else 0)) (BitVec.ofNat 8 n) := fun j _ => by
  apply BitVec.eq_of_toNat_eq; rw [ite_eq_left (by decide), byteOf_zero, BitVec.toNat_ofNat]
/-- What the functions count of a byte: 4 if bits 7 and 2 of a token are set. -/
def escBits (t : Nat) : Nat := if t / 128 % 2 = 1 ∧ t / 4 % 2 = 1 then 4 else 0
theorem escBits_byte (x : Nat → Byte) (j : Nat) : (srlw 5 x j &&& x j &&& 4#8).toNat = escBits (x j).toNat := by
  have a := srlw_byte (k := 5) (.inr (.inr rfl)) x j
  have e : srlw 5 x j &&& x j &&& 4#8 = (srlw 5 x j &&& 7#8) &&& x j &&& 4#8 := by
    apply BitVec.eq_of_getLsbD_eq; intro i hi
    simp only [BitVec.getLsbD_and]
    have : ∀ i : Fin 8, (4#8).getLsbD i = ((7#8).getLsbD i && (4#8).getLsbD i) := by decide
    have := this ⟨i, hi⟩; dsimp only at this
    rw [this]; cases (srlw 5 x j).getLsbD i <;> cases (x j).getLsbD i <;> cases (7#8).getLsbD i <;> cases (4#8).getLsbD i <;> rfl
  have q : srlw 5 x j &&& 7#8 = BitVec.ofNat 8 ((x j).toNat / 32) := by
    apply BitVec.eq_of_toNat_eq
    rw [show (7#8) = BitVec.ofNat 8 7 from rfl, and_low (n := 3) rfl (by decide), BitVec.toNat_ofNat]
    have := (x j).isLt; simp only [show 8 - 5 = 3 from rfl, show 2 ^ 5 = 32 from rfl] at a; omega
  rw [e, q]
  generalize x j = b; revert b; decide +kernel
/-- Up to 135 both are set only in the tokens with length code 33. -/
theorem escBits_ok {f : Nat → Byte} : ∀ {n : Nat}, TokOk f n → total escBits f n = 4 * total (one (· / 4 = 33)) f n
  | 0, _ => rfl
  | n + 1, h => by
    have a : ∀ b : Byte, b.toNat ≤ 135 → escBits b.toNat = 4 * one (· / 4 = 33) b.toNat := by decide +kernel
    rw [total, total, escBits_ok fun i hi => h i (by omega), a _ (h n (by omega))]; omega

/-- The next 32 bytes in a sum: `x` is what the code adds to `y`, and `g` what it is to count. -/
theorem more {y x z : Nat → Byte} {g : Nat → Nat} {f : Nat → Byte} {i : Nat} (h : tot 8 4 y = total g f (32 * i)) (hz : All z 0)
    (e : ∀ j, j < 32 → (x j).toNat = g (f (32 * i + j)).toNat) (hg : ∀ b : Byte, g b.toNat ≤ 255) (hi : 32 * i ≤ 281474976710656) :
    tot 8 4 (fun j => if j < 32 then Vop.op y (fun j => if j < 32 then Vop.op x z .sad j else 0) .addq j else 0) = total g f (32 * (i + 1)) := by
  rw [Nat.mul_succ, total_more]; have := room g f hg (32 * i); exact acc h hz e (by omega)

/-- What a compare of the mask of `y` with 2^32 - 1 says. -/
theorem _root_.Minlz.Simd.Flag.mask {P : Nat → Prop} {y : Nat → Byte} {N : Nat} {A : Prop} (h : Flag P y N) (hA : A ↔ ∀ k, k < 32 * N → P k) :
    sum (fun j => (y j).toNat / 128 * 2 ^ j) 32 % 4294967296 = 4294967295 % 4294967296 ↔ A := by
  have q := h.all; have lt := h.lt; rw [hA, ← q]; omega
/-- The instructions that add up the four lanes of `x`, to `r`, by way of `t`. -/
def sumI (t : X) (r : R) (x : X) : List I := [.high .x0 x, .vop .addq 16 .x0 x .x0, .swap t .x0, .vop .addq 16 .x0 .x0 t, .movrx r .x0]
theorem sum_ok {Lab : Type} {code : Lab → List (Ln Lab)} {c : List (Ln Lab)} {W : World} {Q : St → Prop} (x t : X) (r : R) (hx : x ≠ .x0) (ht : t = .x1 ∨ t = .x2) {s : St} {S : Nat} (h : tot 8 4 (s.getx x) = S) (hS : S < W64)
    (k : ∀ a b, Run code W Q c (((s.setx .x0 a).setx t b).set r S)) : Run code W Q ((sumI t r x).map .i ++ c) s := by
  subst h
  have f := four hS
  dsimp only at f
  simp only [sumI, List.map_cons, List.map_nil, List.cons_append, List.nil_append]
  rcases ht with rfl | rfl <;> cases x
  case inl.x0 => exact absurd rfl hx
  case inr.x0 => exact absurd rfl hx
  all_goals
    dsimp only [St.getx, St.setx] at f k
    iterate 4 xv
    refine Run.i trivial ?_; dsimp only [next, St.getx]
    rw [f]; exact k _ _

/-! Rows of tokens, literal lengths, offset symbols and escapes. `f` has the bytes of the rows, of which `i` have been counted. -/
section
variable {Lab : Type} {code : Lab → List (Ln Lab)} {W : World} {Q : St → Prop} {c : List (Ln Lab)} {f : Nat → Byte} {i : Nat} {s : St}
/-- The mask of the bytes from `l` to `h`. -/
theorem in_range {x : Nat → Byte} {l h j : Nat} {lo hi : Nat → Byte} (hj : j < 32) (hl : lo j = BitVec.ofNat 8 l) (hh : hi j = BitVec.ofNat 8 h) (l8 : l ≤ h ∧ h < 256) :
    let m := fun j => if j < 32 then Vop.op (fun j => if j < 32 then Vop.op (fun j => if j < 32 then Vop.op x lo .maxu j else 0) hi .minu j else 0) x .eq j else 0
    (l ≤ (x j).toNat ∧ (x j).toNat ≤ h → m j = 255) ∧ (¬ (l ≤ (x j).toNat ∧ (x j).toNat ≤ h) → m j = 0) := by
  have b := (x j).isLt
  simp only [hj, ite_true, Vop.op, hl, hh]
  refine ⟨fun a => ite_eq_left (BitVec.eq_of_toNat_eq ?_), fun a => ite_eq_right fun e => a ?_⟩
  · split <;> split <;> simp only [BitVec.toNat_ofNat] at * <;> omega
  · have := congrArg BitVec.toNat e; revert this; split <;> split <;> simp only [BitVec.toNat_ofNat] at * <;> omega

structure TokV (f : Nat → Byte) (i : Nat) (s : St) : Prop where
  x0 : All s.x0 0
  v0 : All (s.v 0) 63
  v1 : All (s.v 1) 4
  v2 : All (s.v 2) 2
  v3 : All (s.v 3) 1
  v4 : All (s.v 4) 135
  x1 : Flag (fun k => (f k).toNat ≤ 135) s.x1 i
  x2 : tot 8 4 s.x2 = total (· / 4) f (32 * i)
  x3 : tot 8 4 s.x3 = total (· / 2 % 2 * 2) f (32 * i)
  x4 : tot 8 4 s.x4 = total (· % 2) f (32 * i)
  x5 : tot 8 4 s.x5 = total escBits f (32 * i)
def tokI : List I := [.vop .minu 32 (.v 6) (.v 5) (.v 4), .vop .eq 32 (.v 6) (.v 6) (.v 5), .vop .and 32 .x1 .x1 (.v 6), .vsr 2 2 (.v 6) (.v 5), .vop .and 32 (.v 6) (.v 6) (.v 0),
  .vop .sad 32 (.v 6) (.v 6) .x0, .vop .addq 32 .x2 .x2 (.v 6), .vop .and 32 (.v 6) (.v 5) (.v 2), .vop .sad 32 (.v 6) (.v 6) .x0, .vop .addq 32 .x3 .x3 (.v 6),
  .vop .and 32 (.v 6) (.v 5) (.v 3), .vop .sad 32 (.v 6) (.v 6) .x0, .vop .addq 32 .x4 .x4 (.v 6), .vsr 2 5 (.v 6) (.v 5), .vop .and 32 (.v 6) (.v 6) (.v 5), .vop .and 32 (.v 6) (.v 6) (.v 1),
  .vop .sad 32 (.v 6) (.v 6) .x0, .vop .addq 32 .x5 .x5 (.v 6)]
theorem TokV.row (H : TokV f i s) (hi : 32 * i ≤ 281474976710656) (ld : ∀ j, j < 32 → s.v 5 j = f (32 * i + j)) (k : ∀ t, TokV f (i + 1) t → Same s t → Run code W Q c t) :
    Run code W Q (tokI.map .i ++ c) s := by
  obtain ⟨x0, v0, v1, v2, v3, v4, x1, x2, x3, x4, x5⟩ := H
  simp only [tokI, List.map_cons, List.map_nil, List.cons_append, List.nil_append]
  iterate 18 xv
  have n1 := x1.step (x := fun j => if j < 32 then Vop.op (fun j => if j < 32 then Vop.op (s.v 5) (s.v 4) .minu j else 0) (s.v 5) .eq j else 0) fun j hj => by
    simp only [hj, ite_true, Vop.op, v4 j hj, ld j hj]
    generalize f (32 * i + j) = b
    revert b; decide +kernel
  have n2 := more (x := fun j => if j < 32 then Vop.op (srlw 2 (s.v 5)) (s.v 0) .and j else 0) x2 x0 (fun j hj => by
    simp only [hj, ite_true, Vop.op, v0 j hj, ← ld j hj]; exact quarter_byte (s.v 5) j) (by decide +kernel) hi
  have n3 := more (x := fun j => if j < 32 then Vop.op (s.v 5) (s.v 2) .and j else 0) x3 x0 (fun j hj => by
    simp only [hj, ite_true, Vop.op, v2 j hj, ← ld j hj]; exact lit_byte (s.v 5 j)) (by decide +kernel) hi
  have n4 := more (x := fun j => if j < 32 then Vop.op (s.v 5) (s.v 3) .and j else 0) x4 x0 (fun j hj => by
    simp only [hj, ite_true, Vop.op, v3 j hj, ← ld j hj]; exact rep_byte (s.v 5 j)) (by decide +kernel) hi
  have n5 := more (x := fun j => if j < 32 then Vop.op (fun j => if j < 32 then Vop.op (srlw 5 (s.v 5)) (s.v 5) .and j else 0) (s.v 1) .and j else 0) x5 x0 (fun j hj => by
    simp only [hj, ite_true, Vop.op, v1 j hj, ← ld j hj]; exact escBits_byte (s.v 5) j) (by decide +kernel) hi
  exact k _ ⟨x0, v0, v1, v2, v3, v4, n1, n2, n3, n4, n5⟩ ⟨fun r => by cases r <;> rfl, rfl, rfl⟩

/-- What `simdEntStatsTab` has: 32 times each of six numbers. -/
structure EntTab (W : World) (m : Nat → Byte) : Prop where
  rd : ∀ k, k + 32 ≤ 192 → W.ro (W.glob 0 + k) 32
  c0 : ∀ j, j < 32 → m (W.glob 0 + 0 + j) = 63#8
  c1 : ∀ j, j < 32 → m (W.glob 0 + 32 + j) = 2#8
  c2 : ∀ j, j < 32 → m (W.glob 0 + 64 + j) = 1#8
  c3 : ∀ j, j < 32 → m (W.glob 0 + 96 + j) = 33#8
  c4 : ∀ j, j < 32 → m (W.glob 0 + 128 + j) = 136#8
  c5 : ∀ j, j < 32 → m (W.glob 0 + 160 + j) = 199#8
/-- With a phrase book. -/
structure EntV (f : Nat → Byte) (i : Nat) (s : St) : Prop where
  x0 : All s.x0 0
  x1 : Flag (fun k => (f k).toNat ≤ 199 ∧ (136 ≤ (f k).toNat → (f k).toNat % 2 = 0)) s.x1 i
  x2 : tot 8 4 s.x2 = total (· / 4) f (32 * i)
  x3 : tot 8 4 s.x3 = total (· / 2 % 2 * 2) f (32 * i)
  x4 : tot 8 4 s.x4 = total (· % 2) f (32 * i)
  x5 : tot 8 4 s.x5 = total (one (· / 4 = 33)) f (32 * i)
  v0 : tot 8 4 (s.v 0) = total (one (136 ≤ ·)) f (32 * i)
  v1 : tot 8 4 (s.v 1) = total entCode f (32 * i)
def entI : List I := [.vopg .minu (.v 3) (.v 2) 0 160, .vop .eq 32 (.v 3) (.v 3) (.v 2), .vop .and 32 .x1 .x1 (.v 3), .vopg .maxu (.v 4) (.v 2) 0 128, .vop .eq 32 (.v 4) (.v 4) (.v 2),
  .vopg .and (.v 3) (.v 2) 0 64, .vop .and 32 (.v 5) (.v 3) (.v 4), .vop .eq 32 (.v 5) (.v 5) .x0, .vop .and 32 .x1 .x1 (.v 5), .vop .sad 32 (.v 3) (.v 3) .x0, .vop .addq 32 .x4 .x4 (.v 3),
  .vopg .and (.v 3) (.v 2) 0 32, .vop .sad 32 (.v 3) (.v 3) .x0, .vop .addq 32 .x3 .x3 (.v 3), .vopg .and (.v 3) (.v 4) 0 64, .vop .sad 32 (.v 3) (.v 3) .x0, .vop .addq 32 (.v 0) (.v 0) (.v 3),
  .vsr 2 2 (.v 3) (.v 2), .vopg .and (.v 3) (.v 3) 0 0, .vop .and 32 (.v 5) (.v 4) (.v 3), .vop .sad 32 (.v 5) (.v 5) .x0, .vop .addq 32 (.v 1) (.v 1) (.v 5),
  .vopg .eq (.v 5) (.v 3) 0 96, .vopg .and (.v 5) (.v 5) 0 64, .vop .sad 32 (.v 5) (.v 5) .x0, .vop .addq 32 .x5 .x5 (.v 5), .vop .sad 32 (.v 3) (.v 3) .x0, .vop .addq 32 .x2 .x2 (.v 3)]
macro "xg" T:ident : tactic => `(tactic| (refine Run.i (.inr (.inr (($T).rd _ (by decide)))) ?_; run_next; try simp only [Fin.isValue, Fin.reduceEq, ite_true, ite_false]))
theorem EntV.row (T : EntTab W s.m) (H : EntV f i s) (hi : 32 * i ≤ 281474976710656) (ld : ∀ j, j < 32 → s.v 2 j = f (32 * i + j)) (k : ∀ t, EntV f (i + 1) t → Same s t → Run code W Q c t) :
    Run code W Q (entI.map .i ++ c) s := by
  obtain ⟨x0, x1, x2, x3, x4, x5, v0, v1⟩ := H
  simp only [entI, List.map_cons, List.map_nil, List.cons_append, List.nil_append]
  xg T; xw; xw; xg T; xw; xg T; xw; xw; xw; xw; xw; xg T; xw; xw; xg T; xw; xw; xw; xg T; xw; xw; xw; xg T; xg T; xw; xw; xw; xw
  -- The bytes that are at least 136, and the length codes.
  have ge : ∀ j, j < 32 → (if (if (s.m (W.glob 0 + 128 + j)).toNat < (s.v 2 j).toNat then s.v 2 j else s.m (W.glob 0 + 128 + j)) = s.v 2 j then (255 : Byte) else 0) = if 136 ≤ (s.v 2 j).toNat then 255 else 0 := fun j hj => by
    rw [T.c4 j hj]; generalize s.v 2 j = b; revert b; decide +kernel
  have q : ∀ j, j < 32 → (srlw 2 (s.v 2) j &&& s.m (W.glob 0 + 0 + j)).toNat = (f (32 * i + j)).toNat / 4 := fun j hj => by rw [T.c0 j hj, ← ld j hj]; exact quarter_byte (s.v 2) j
  have n1 := x1.step (x := fun j => (if (if (s.v 2 j).toNat < (s.m (W.glob 0 + 160 + j)).toNat then s.v 2 j else s.m (W.glob 0 + 160 + j)) = s.v 2 j then (255 : Byte) else 0) &&&
      if s.v 2 j &&& s.m (W.glob 0 + 64 + j) &&& (if 136 ≤ (s.v 2 j).toNat then 255 else 0) = 0 then (255 : Byte) else 0) fun j hj => by
    rw [T.c5 j hj, T.c2 j hj, ← ld j hj]
    generalize s.v 2 j = b
    revert b; decide +kernel
  have n2 := more (x := fun j => if j < 32 then Yf.op (srlw 2 (s.v 2)) (fun i => s.m (W.glob 0 + 0 + i)) .and j else 0) x2 x0 (fun j hj => by
    simp only [hj, ite_true, Yf.op]; exact q j hj) (by decide +kernel) hi
  have n3 := more (x := fun j => if j < 32 then Yf.op (s.v 2) (fun i => s.m (W.glob 0 + 32 + i)) .and j else 0) x3 x0 (fun j hj => by
    simp only [hj, ite_true, Yf.op, T.c1 j hj, ← ld j hj]; exact lit_byte (s.v 2 j)) (by decide +kernel) hi
  have n4 := more (x := fun j => if j < 32 then Yf.op (s.v 2) (fun i => s.m (W.glob 0 + 64 + i)) .and j else 0) x4 x0 (fun j hj => by
    simp only [hj, ite_true, Yf.op, T.c2 j hj, ← ld j hj]; exact rep_byte (s.v 2 j)) (by decide +kernel) hi
  have n5 := more (x := fun j => if j < 32 then Yf.op (fun j => if j < 32 then Yf.op (fun j => if j < 32 then Yf.op (srlw 2 (s.v 2)) (fun i => s.m (W.glob 0 + 0 + i)) .and j else 0)
      (fun i => s.m (W.glob 0 + 96 + i)) .eq j else 0) (fun i => s.m (W.glob 0 + 64 + i)) .and j else 0) x5 x0 (fun j hj => by
    have q := q j hj
    simp only [hj, ite_true, Yf.op, T.c3 j hj, T.c2 j hj]
    generalize srlw 2 (s.v 2) j &&& s.m (W.glob 0 + 0 + j) = u at q ⊢
    rw [one, ← q]; clear q; revert u; decide +kernel) (by decide +kernel) hi
  have n6 := more (x := fun j => if j < 32 then Yf.op (fun j => if j < 32 then Vop.op (fun j => if j < 32 then Yf.op (s.v 2) (fun i => s.m (W.glob 0 + 128 + i)) .maxu j else 0) (s.v 2) .eq j else 0)
      (fun i => s.m (W.glob 0 + 64 + i)) .and j else 0) v0 x0 (fun j hj => by
    simp only [hj, ite_true, Yf.op, Vop.op, ge j hj, T.c2 j hj, ← ld j hj]
    generalize s.v 2 j = b
    revert b; decide +kernel) (by decide +kernel) hi
  have n7 := more (x := fun j => if j < 32 then Vop.op (fun j => if j < 32 then Vop.op (fun j => if j < 32 then Yf.op (s.v 2) (fun i => s.m (W.glob 0 + 128 + i)) .maxu j else 0) (s.v 2) .eq j else 0)
      (fun j => if j < 32 then Yf.op (srlw 2 (s.v 2)) (fun i => s.m (W.glob 0 + 0 + i)) .and j else 0) .and j else 0) v1 x0 (fun j hj => by
    have q := q j hj
    simp only [hj, ite_true, Yf.op, Vop.op, ge j hj]
    rw [ld j hj, entCode]
    split
    · rw [show (255 : Byte) = BitVec.allOnes 8 from rfl, BitVec.allOnes_and]; exact q
    · rw [show (0 : Byte) = 0#8 from rfl, BitVec.zero_and]; rfl) (by decide +kernel) hi
  refine k _ ⟨x0, n1.congr fun j hj => ?_, n2, n3, n4, n5, n6, n7⟩ ⟨fun r => by cases r <;> rfl, rfl, rfl⟩
  simp only [hj, ite_true, Yf.op, Vop.op, ge j hj, x0 j hj, BitVec.and_assoc]

structure LLV (f : Nat → Byte) (i : Nat) (s : St) : Prop where
  x0 : All s.x0 0
  x4 : All s.x4 1
  x5 : All s.x5 33
  x1 : Flag (fun k => 1 ≤ (f k).toNat ∧ (f k).toNat ≤ 33) s.x1 i
  x2 : tot 8 4 s.x2 = total id f (32 * i)
  x3 : tot 8 4 s.x3 = total (one (· = 33)) f (32 * i)
def llI : List I := [.vop .maxu 32 (.v 1) (.v 0) .x4, .vop .minu 32 (.v 1) (.v 1) .x5, .vop .eq 32 (.v 1) (.v 1) (.v 0), .vop .and 32 .x1 .x1 (.v 1), .vop .eq 32 (.v 1) (.v 0) .x5,
  .vop .and 32 (.v 1) (.v 1) .x4, .vop .sad 32 (.v 1) (.v 1) .x0, .vop .addq 32 .x3 .x3 (.v 1), .vop .sad 32 (.v 0) (.v 0) .x0, .vop .addq 32 .x2 .x2 (.v 0)]
theorem LLV.row (H : LLV f i s) (hi : 32 * i ≤ 281474976710656) (ld : ∀ j, j < 32 → s.v 0 j = f (32 * i + j)) (k : ∀ t, LLV f (i + 1) t → Same s t → Run code W Q c t) :
    Run code W Q (llI.map .i ++ c) s := by
  obtain ⟨x0, x4, x5, x1, x2, x3⟩ := H
  simp only [llI, List.map_cons, List.map_nil, List.cons_append, List.nil_append]
  iterate 10 xv
  have n1 := x1.step fun j hj => by have := in_range (x := s.v 0) hj (x4 j hj) (x5 j hj) (by decide); rwa [ld j hj] at this
  have n2 := more (x := s.v 0) x2 x0 (fun j hj => by rw [ld j hj]; rfl) (by decide +kernel) hi
  have n3 := more (x := fun j => if j < 32 then Vop.op (fun j => if j < 32 then Vop.op (s.v 0) s.x5 .eq j else 0) s.x4 .and j else 0) x3 x0 (fun j hj => by
    simp only [hj, ite_true, Vop.op, x4 j hj, x5 j hj, ld j hj]
    generalize f (32 * i + j) = b
    revert b; decide +kernel) (by decide +kernel) hi
  exact k _ ⟨x0, x4, x5, n1, n2, n3⟩ ⟨fun r => by cases r <;> rfl, rfl, rfl⟩

/-- `simdOffStatsAVX2` adds up `s / 8`, and counts the symbols below 8. -/
structure OffV (f : Nat → Byte) (i : Nat) (s : St) : Prop where
  x0 : All s.x0 0
  x4 : All s.x4 1
  x5 : All s.x5 175
  v0 : All (s.v 0) 31
  x1 : Flag (fun k => 1 ≤ (f k).toNat ∧ (f k).toNat ≤ 175) s.x1 i
  x2 : tot 8 4 s.x2 = total (· / 8) f (32 * i)
  x3 : tot 8 4 s.x3 = total (one (· / 8 = 0)) f (32 * i)
def offI : List I := [.vop .maxu 32 (.v 2) (.v 1) .x4, .vop .minu 32 (.v 2) (.v 2) .x5, .vop .eq 32 (.v 2) (.v 2) (.v 1), .vop .and 32 .x1 .x1 (.v 2), .vsr 2 3 (.v 1) (.v 1), .vop .and 32 (.v 1) (.v 1) (.v 0),
  .vop .eq 32 (.v 2) (.v 1) .x0, .vop .and 32 (.v 2) (.v 2) .x4, .vop .sad 32 (.v 2) (.v 2) .x0, .vop .addq 32 .x3 .x3 (.v 2), .vop .sad 32 (.v 1) (.v 1) .x0, .vop .addq 32 .x2 .x2 (.v 1)]
theorem OffV.row (H : OffV f i s) (hi : 32 * i ≤ 281474976710656) (ld : ∀ j, j < 32 → s.v 1 j = f (32 * i + j)) (k : ∀ t, OffV f (i + 1) t → Same s t → Run code W Q c t) :
    Run code W Q (offI.map .i ++ c) s := by
  obtain ⟨x0, x4, x5, v0, x1, x2, x3⟩ := H
  simp only [offI, List.map_cons, List.map_nil, List.cons_append, List.nil_append]
  iterate 12 xv
  have n1 := x1.step fun j hj => by have := in_range (x := s.v 1) hj (x4 j hj) (x5 j hj) (by decide); rwa [ld j hj] at this
  have q : ∀ j, j < 32 → (srlw 3 (s.v 1) j &&& s.v 0 j).toNat = (f (32 * i + j)).toNat / 8 := fun j hj => by rw [v0 j hj, ← ld j hj]; exact eighth_byte (s.v 1) j
  have n2 := more (x := fun j => if j < 32 then Vop.op (srlw 3 (s.v 1)) (s.v 0) .and j else 0) x2 x0 (fun j hj => by
    simp only [hj, ite_true, Vop.op]; exact q j hj) (by decide +kernel) hi
  have n3 := more (x := fun j => if j < 32 then Vop.op (fun j => if j < 32 then Vop.op (fun j => if j < 32 then Vop.op (srlw 3 (s.v 1)) (s.v 0) .and j else 0) s.x0 .eq j else 0) s.x4 .and j else 0) x3 x0 (fun j hj => by
    have q := q j hj
    simp only [hj, ite_true, Vop.op, x4 j hj, x0 j hj]
    change ((if srlw 3 (s.v 1) j &&& s.v 0 j = 0 then (255 : Byte) else 0) &&& 1).toNat = _
    generalize srlw 3 (s.v 1) j &&& s.v 0 j = u at q ⊢
    generalize (f (32 * i + j)).toNat = b at q ⊢
    have e : u = 0 ↔ b / 8 = 0 := ⟨fun h => by rw [← q, h]; rfl, fun h => BitVec.eq_of_toNat_eq (q.trans h)⟩
    by_cases h : b / 8 = 0
    · rw [ite_eq_left (e.2 h), one, ite_eq_left (by simpa using h)]; rfl
    · rw [ite_eq_right fun x => h (e.1 x), one, ite_eq_right (by simpa using h)]; rfl) (by decide +kernel) hi
  exact k _ ⟨x0, x4, x5, v0, n1, n2, n3⟩ ⟨fun r => by cases r <;> rfl, rfl, rfl⟩

/-- `simdCountOffcAVX2` adds up the larger of `s / 8` and 1. -/
structure OffcV (f : Nat → Byte) (i : Nat) (s : St) : Prop where
  x0 : All s.x0 0
  x3 : All s.x3 1
  x4 : All s.x4 175
  x5 : All s.x5 31
  x1 : Flag (fun k => 1 ≤ (f k).toNat ∧ (f k).toNat ≤ 175) s.x1 i
  x2 : tot 8 4 s.x2 = total (fun s => max (s / 8) 1) f (32 * i)
def offcI : List I := [.vop .maxu 32 (.v 1) (.v 0) .x3, .vop .minu 32 (.v 1) (.v 1) .x4, .vop .eq 32 (.v 1) (.v 1) (.v 0), .vop .and 32 .x1 .x1 (.v 1), .vsr 2 3 (.v 1) (.v 0), .vop .and 32 (.v 1) (.v 1) .x5,
  .vop .maxu 32 (.v 1) (.v 1) .x3, .vop .sad 32 (.v 1) (.v 1) .x0, .vop .addq 32 .x2 .x2 (.v 1)]
theorem OffcV.row (H : OffcV f i s) (hi : 32 * i ≤ 281474976710656) (ld : ∀ j, j < 32 → s.v 0 j = f (32 * i + j)) (k : ∀ t, OffcV f (i + 1) t → Same s t → Run code W Q c t) :
    Run code W Q (offcI.map .i ++ c) s := by
  obtain ⟨x0, x3, x4, x5, x1, x2⟩ := H
  simp only [offcI, List.map_cons, List.map_nil, List.cons_append, List.nil_append]
  iterate 9 xv
  have n1 := x1.step fun j hj => by have := in_range (x := s.v 0) hj (x3 j hj) (x4 j hj) (by decide); rwa [ld j hj] at this
  have n2 := more (x := fun j => if j < 32 then Vop.op (fun j => if j < 32 then Vop.op (srlw 3 (s.v 0)) s.x5 .and j else 0) s.x3 .maxu j else 0) x2 x0 (fun j hj => by
    have q := eighth_byte (s.v 0) j
    rw [ld j hj] at q
    simp only [hj, ite_true, Vop.op, x3 j hj, x5 j hj]
    change (if (1 : Byte).toNat < (srlw 3 (s.v 0) j &&& 0x1f#8).toNat then srlw 3 (s.v 0) j &&& 0x1f#8 else (1 : Byte)).toNat = _
    rw [show (1 : Byte).toNat = 1 from rfl]
    split <;> (try rw [show (1 : Byte).toNat = 1 from rfl]) <;> omega) (by decide +kernel) hi
  exact k _ ⟨x0, x3, x4, x5, n1, n2⟩ ⟨fun r => by cases r <;> rfl, rfl, rfl⟩

/-- Escapes are only added up. -/
structure EscV (f : Nat → Byte) (i : Nat) (s : St) : Prop where
  x0 : All s.x0 0
  x1 : tot 8 4 s.x1 = total id f (32 * i)
def escI : List I := [.vop .sad 32 .x2 .x2 .x0, .vop .addq 32 .x1 .x1 .x2]
theorem EscV.row (H : EscV f i s) (hi : 32 * i ≤ 281474976710656) (ld : ∀ j, j < 32 → s.x2 j = f (32 * i + j)) (k : ∀ t, EscV f (i + 1) t → Same s t → Run code W Q c t) :
    Run code W Q (escI.map .i ++ c) s := by
  simp only [escI, List.map_cons, List.map_nil, List.cons_append, List.nil_append]
  iterate 2 xv
  exact k _ ⟨H.x0, more (x := s.x2) H.x1 H.x0 (fun j hj => by rw [ld j hj]; rfl) (by decide +kernel) hi⟩ ⟨fun r => by cases r <;> rfl, rfl, rfl⟩
end
end Minlz.Simd.Count.AMD64
