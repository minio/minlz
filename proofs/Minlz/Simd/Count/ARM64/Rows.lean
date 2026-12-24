import Minlz.Simd.Count.Sums
/-! What NEON code does with one row of 16 bytes of a stream, wherever the row comes from: a loop, or the bytes that are left over. -/
namespace Minlz.Simd.Count.ARM64
open Minlz.Asm Minlz.Simd
set_option linter.unusedSimpArgs false
variable {W : World}

/-- `xv`, after which what is known of the vector registers is found by their numbers. -/
macro "xw" : tactic => `(tactic| (xv; try simp only [Fin.isValue, Fin.reduceEq, ite_true, ite_false]))
/-- The first 16 bytes of a register are `c`. -/
def All (x : Nat → Byte) (c : Byte) : Prop := ∀ j, j < 16 → x j = c
theorem zeros {x : Nat → Byte} : All (fun j => if j < 16 then Vop.op x x .eor j else 0) 0 := fun j hj => by dsimp only; rw [ite_eq_left hj]; exact BitVec.xor_self
theorem const {n : Nat} : All (fun _ => BitVec.ofNat 8 n) (BitVec.ofNat 8 n) := fun _ _ => rfl
theorem shr_byte {x : Nat → Byte} {k j : Nat} : (lanes 1 (fun i => lane 1 x i / 2 ^ k) j).toNat = (x j).toNat / 2 ^ k := by
  rw [lanes, Nat.div_one, Nat.mod_one, lane_one, byteOf_zero]; exact Nat.mod_eq_of_lt (Nat.lt_of_le_of_lt (Nat.div_le_self ..) (BitVec.isLt _))

/-- What only the vector registers have changed of. -/
structure Same (s t : St) : Prop where
  r : ∀ r, t.get r = s.get r
  m : t.m = s.m
  rt : t.rt = s.rt

/-- What the code has at the start of a block, `t`, when it clears the lanes in `s`. -/
structure Cleared (s t : St) : Prop where
  z : ∀ j, j < 16 → t.v 2 j = 0 ∧ t.v 3 j = 0 ∧ t.v 4 j = 0 ∧ t.v 5 j = 0
  v1 : t.v 1 = s.v 1
  v7 : t.v 7 = s.v 7
  v8 : t.v 8 = s.v 8
  v9 : t.v 9 = s.v 9

/-! Rows of tokens, literal lengths, offset symbols and escapes. `f` is the stream, and `a` rows of it come before the block. -/
section
variable {Lab : Type} {code : Lab → List (Ln Lab)} {Q : St → Prop} {c : List (Ln Lab)} {f : Nat → Byte} {a i : Nat} {s : St}
/-- The byte less 1, where 0 becomes 255. -/
abbrev less (f : Nat → Byte) (k : Nat) : Byte := f k - 1

structure Tok (f : Nat → Byte) (a i : Nat) (s : St) : Prop where
  v1 : Max f (a + i) (s.v 1)
  v2 : Wide (· / 4) f a i (s.v 2)
  v3 : Narrow (· / 2 % 2 * 2) 2 f a i (s.v 3)
  v4 : Narrow (· % 2) 1 f a i (s.v 4)
  v5 : Narrow (one (· / 4 = 33)) 1 f a i (s.v 5)
  v7 : All (s.v 7) 33
  v8 : All (s.v 8) 1
  v9 : All (s.v 9) 2
theorem Tok.zero {t : St} (c : Cleared s t) (v1 : Max f a (s.v 1)) (v7 : All (s.v 7) 33) (v8 : All (s.v 8) 1) (v9 : All (s.v 9) 2) : Tok f a 0 t :=
  ⟨c.v1 ▸ v1, .zero fun j hj => (c.z j hj).1, .zero fun j hj => (c.z j hj).2.1, .zero fun j hj => (c.z j hj).2.2.1, .zero fun j hj => (c.z j hj).2.2.2, c.v7 ▸ v7, c.v8 ▸ v8, c.v9 ▸ v9⟩
def tokI : List I := [.vop .maxu 16 (.v 1) (.v 1) .x0, .vsr 1 2 .x1 .x0, .vop .addwl 16 (.v 2) (.v 2) .x1, .vop .addwh 16 (.v 2) (.v 2) .x1, .vop .eq 16 .x2 .x1 (.v 7),
  .vop .sub 16 (.v 5) (.v 5) .x2, .vop .and 16 .x3 .x0 (.v 9), .vadd (.v 3) (.v 3) .x3, .vop .and 16 .x4 .x0 (.v 8), .vadd (.v 4) (.v 4) .x4]
theorem Tok.row (H : Tok f a i s) (hi : i < 127) (ld : ∀ j, j < 16 → s.x0 j = f (16 * (a + i) + j)) (k : ∀ t, Tok f a (i + 1) t → Same s t → Run code W Q c t) :
    Run code W Q (tokI.map .i ++ c) s := by
  obtain ⟨v1, v2, v3, v4, v5, v7, v8, v9⟩ := H
  simp only [tokI, List.map_cons, List.map_nil, List.cons_append, List.nil_append]
  iterate 10 xw
  have sh : ∀ j, j < 16 → (lanes 1 (fun i => lane 1 s.x0 i / 2 ^ 2) j).toNat = (f (16 * (a + i) + j)).toNat / 4 := fun j hj => by rw [shr_byte, ld j hj]
  refine k _ ⟨v1.step ld, v2.step (x := lanes 1 fun i => lane 1 s.x0 i / 2 ^ 2) sh hi, v3.step (fun j hj => ?_) (by decide +kernel), v4.step (fun j hj => ?_) (by decide +kernel),
    v5.step (fun j hj => ?_) (by decide +kernel), v7, v8, v9⟩ ⟨fun r => by cases r <;> rfl, rfl, rfl⟩
  · have := v3.2 j hj; have e := lit_byte (s.x0 j)
    rw [← ld j hj]; simp only [Fin.isValue, Fin.reduceEq, hj, ite_true, ite_false, Vop.op, v9 j hj]
    rw [add_byte (by rw [show (2 : Byte) = 2#8 from rfl, e]; omega)]; congr 1
  · have := v4.2 j hj; have e := rep_byte (s.x0 j)
    rw [← ld j hj]; simp only [Fin.isValue, Fin.reduceEq, hj, ite_true, ite_false, Vop.op, v8 j hj]
    rw [add_byte (by rw [show (1 : Byte) = 1#8 from rfl, e]; omega)]; congr 1
  · have := v5.2 j hj
    simp only [Fin.isValue, Fin.reduceEq, hj, ite_true, ite_false, Vop.op, v7 j hj]; rw [sub_mask (by omega), one]; congr 1
    refine ite_congr (propext ?_) (fun _ => rfl) fun _ => rfl
    rw [decide_eq_true_eq, ← sh j hj]; exact ⟨fun h => by rw [h]; rfl, fun h => BitVec.eq_of_toNat_eq h⟩

structure LL (f : Nat → Byte) (a i : Nat) (s : St) : Prop where
  v1 : Max (less f) (a + i) (s.v 1)
  v2 : Wide id f a i (s.v 2)
  v3 : Narrow (one (· = 33)) 1 f a i (s.v 3)
  v8 : All (s.v 8) 1
  v9 : All (s.v 9) 33
theorem LL.zero {t : St} (c : Cleared s t) (v1 : Max (less f) a (s.v 1)) (v8 : All (s.v 8) 1) (v9 : All (s.v 9) 33) : LL f a 0 t :=
  ⟨c.v1 ▸ v1, .zero fun j hj => (c.z j hj).1, .zero fun j hj => (c.z j hj).2.1, c.v8 ▸ v8, c.v9 ▸ v9⟩
def llI : List I := [.vop .sub 16 .x1 .x0 (.v 8), .vop .maxu 16 (.v 1) (.v 1) .x1, .vop .eq 16 .x2 .x0 (.v 9), .vop .sub 16 (.v 3) (.v 3) .x2,
  .vop .addwl 16 (.v 2) (.v 2) .x0, .vop .addwh 16 (.v 2) (.v 2) .x0]
theorem LL.row (H : LL f a i s) (hi : i < 127) (ld : ∀ j, j < 16 → s.x0 j = f (16 * (a + i) + j)) (k : ∀ t, LL f a (i + 1) t → Same s t → Run code W Q c t) :
    Run code W Q (llI.map .i ++ c) s := by
  obtain ⟨v1, v2, v3, v8, v9⟩ := H
  simp only [llI, List.map_cons, List.map_nil, List.cons_append, List.nil_append]
  iterate 6 xw
  refine k _ ⟨v1.step fun j hj => ?_, v2.step (fun j hj => by rw [ld j hj]; rfl) hi, v3.step (fun j hj => ?_) (by decide +kernel), v8, v9⟩ ⟨fun r => by cases r <;> rfl, rfl, rfl⟩
  · simp only [Fin.isValue, Fin.reduceEq, hj, ite_true, ite_false, Vop.op, v8 j hj, ld j hj, less]
  · have := v3.2 j hj
    simp only [Fin.isValue, Fin.reduceEq, hj, ite_true, ite_false, Vop.op, v9 j hj, ld j hj]; rw [sub_mask (by omega), one]; congr 1
    generalize f (16 * (a + i) + j) = b
    revert b; decide +kernel

structure Off (f : Nat → Byte) (a i : Nat) (s : St) : Prop where
  v1 : Max (less f) (a + i) (s.v 1)
  v2 : Wide (fun s => max (s / 8) 1) f a i (s.v 2)
  v8 : All (s.v 8) 1
theorem Off.zero {t : St} (c : Cleared s t) (v1 : Max (less f) a (s.v 1)) (v8 : All (s.v 8) 1) : Off f a 0 t :=
  ⟨c.v1 ▸ v1, .zero fun j hj => (c.z j hj).1, c.v8 ▸ v8⟩
def offI : List I := [.vop .sub 16 .x1 .x0 (.v 8), .vop .maxu 16 (.v 1) (.v 1) .x1, .vsr 1 3 .x2 .x0, .vop .maxu 16 .x2 .x2 (.v 8), .vop .addwl 16 (.v 2) (.v 2) .x2, .vop .addwh 16 (.v 2) (.v 2) .x2]
theorem Off.row (H : Off f a i s) (hi : i < 127) (ld : ∀ j, j < 16 → s.x0 j = f (16 * (a + i) + j)) (k : ∀ t, Off f a (i + 1) t → Same s t → Run code W Q c t) :
    Run code W Q (offI.map .i ++ c) s := by
  obtain ⟨v1, v2, v8⟩ := H
  simp only [offI, List.map_cons, List.map_nil, List.cons_append, List.nil_append]
  iterate 6 xw
  refine k _ ⟨v1.step fun j hj => ?_, v2.step (x := fun j => if j < 16 then Vop.op (lanes 1 fun i => lane 1 s.x0 i / 2 ^ 3) (s.v 8) .maxu j else 0) (fun j hj => ?_) hi, v8⟩
    ⟨fun r => by cases r <;> rfl, rfl, rfl⟩
  · simp only [Fin.isValue, Fin.reduceEq, hj, ite_true, ite_false, Vop.op, v8 j hj, ld j hj, less]
  · have := shr_byte (x := s.x0) (k := 3) (j := j)
    rw [ld j hj] at this
    simp only [Fin.isValue, Fin.reduceEq, hj, ite_true, ite_false, Vop.op, v8 j hj]
    split <;> (simp only [show (1 : Byte).toNat = 1 from rfl] at *; omega)

/-- Escapes are only added up. -/
def escI : List I := [.vop .addwl 16 (.v 2) (.v 2) .x0, .vop .addwh 16 (.v 2) (.v 2) .x0]
theorem esc_row (v2 : Wide id f a i (s.v 2)) (hi : i < 127) (ld : ∀ j, j < 16 → s.x0 j = f (16 * (a + i) + j)) (k : ∀ t, Wide id f a (i + 1) (t.v 2) → Same s t → Run code W Q c t) :
    Run code W Q (escI.map .i ++ c) s := by
  simp only [escI, List.map_cons, List.map_nil, List.cons_append, List.nil_append]
  iterate 2 xw
  exact k _ (v2.step (fun j hj => by rw [ld j hj]; rfl) hi) ⟨fun r => by cases r <;> rfl, rfl, rfl⟩
end
end Minlz.Simd.Count.ARM64
