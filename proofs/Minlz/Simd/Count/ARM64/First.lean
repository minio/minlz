import Minlz.Simd.Count.ARM64.Rows
import Minlz.Simd.Count.ARM64.RecordCode
/-! The first row of a stream, of the bytes that are left over after the last whole row: two loads that overlap, put together in two
registers of 8 bytes, with the byte 1 in the other places if the function wants that. -/
namespace Minlz.Simd.Count.ARM64.Record
open Minlz.Asm Minlz.Simd
set_option linter.unusedSimpArgs false

/-! ### Bytes of numbers -/
theorem byteOf_or {x y j : Nat} : byteOf (x ||| y) j = byteOf x j ||| byteOf y j := by
  apply BitVec.eq_of_getLsbD_eq; intro i hi
  simp only [byteOf, show 256 = 2 ^ 8 from rfl, ← Nat.pow_mul, BitVec.getLsbD_or, BitVec.getLsbD_ofNat, Nat.testBit_div_two_pow, Nat.testBit_or, hi, decide_true, Bool.true_and]
theorem byteOf_shl {v k j : Nat} (hj : j < 8) : byteOf (v * 2 ^ (8 * k) % W64) j = if j < k then 0 else byteOf v (j - k) := by
  apply BitVec.eq_of_getLsbD_eq; intro i hi
  rw [show W64 = 2 ^ 64 from rfl, apply_ite (fun b : Byte => b.getLsbD i)]
  simp only [byteOf, show 256 = 2 ^ 8 from rfl, ← Nat.pow_mul, BitVec.getLsbD_ofNat, Nat.testBit_div_two_pow, Nat.testBit_mod_two_pow, Nat.testBit_mul_two_pow, hi, decide_true, Bool.true_and,
    BitVec.getLsbD_zero]
  split
  · rw [decide_eq_false (show ¬ 8 * k ≤ i + 8 * j by omega)]; simp
  · rw [decide_eq_true (show i + 8 * j < 64 by omega), decide_eq_true (show 8 * k ≤ i + 8 * j by omega)]; simp only [Bool.true_and]; congr 1; omega
theorem byteOf_shr {v k j : Nat} : byteOf (v / 2 ^ (8 * k)) j = byteOf v (j + k) := by
  rw [byteOf, byteOf, show 256 = 2 ^ 8 from rfl, ← Nat.pow_mul, ← Nat.pow_mul, Nat.div_div_eq_div_mul, ← Nat.pow_add]; congr 3; omega
theorem byteOf_le {m : Nat → Byte} {a w j : Nat} : byteOf (le m a w) j = if j < w then m (a + j) else 0 := by
  split
  · exact byte_le m a (by assumption)
  · have := le_lt m a w
    rw [byteOf, Nat.div_eq_of_lt (Nat.lt_of_lt_of_le this (Nat.pow_le_pow_right (by decide) (by omega)))]; rfl
theorem byteOf_nil {j : Nat} : byteOf 0 j = 0 := by rw [byteOf, Nat.zero_div]; rfl
theorem byteOf_ones {j : Nat} (h : j < 8) : byteOf 72340172838076673 j = 1 := by
  have : ∀ j : Fin 8, byteOf 72340172838076673 j = 1 := by decide +kernel
  exact this ⟨j, h⟩

/-! ### The loads -/
/-- The two registers have the `r` bytes at `a`, and `c` after them. -/
def Loaded (m : Nat → Byte) (a r : Nat) (c : Byte) (x y : Nat) : Prop :=
  ∀ j, j < 8 → byteOf x j = (if j < r then m (a + j) else c) ∧ byteOf y j = if 8 + j < r then m (a + (8 + j)) else c
/-- What loading changes. -/
structure Tmp (s t : St) : Prop where
  ax : t.ax = s.ax
  cx : t.cx = s.cx
  si : t.si = s.si
  di : t.di = s.di
  r8 : t.r8 = s.r8
  r9 : t.r9 = s.r9
  f2 : t.f2 = s.f2
  g : t.g = s.g
  v : t.v = s.v
  m : t.m = s.m
  rt : t.rt = s.rt
theorem Tmp.trans {s t u : St} (h : Tmp s t) (k : Tmp t u) : Tmp s u :=
  ⟨k.ax.trans h.ax, k.cx.trans h.cx, k.si.trans h.si, k.di.trans h.di, k.r8.trans h.r8, k.r9.trans h.r9, k.f2.trans h.f2, k.g.trans h.g, k.v.trans h.v, k.m.trans h.m, k.rt.trans h.rt⟩
def load1 : List I := [.ld 1 .r11 ⟨.bx, none, 0, 0, .x1⟩, .shr .q .r13 (.g 0) 1, .ld 1 .r14 ⟨.bx, some .r13, 0, 0, .x1⟩, .shl .q .r13 .r13 3, .shlv .r14 .r14 .r13, .orq .r11 .r11 (.r .r14),
  .sub .r13 (.g 0) (.i 1), .ld 1 .r14 ⟨.bx, some .r13, 0, 0, .x1⟩, .shl .q .r13 .r13 3, .shlv .r14 .r14 .r13, .orq .r11 .r11 (.r .r14), .mov .q .r12 (.i 0)]
def load4 : List I := [.ld 4 .r11 ⟨.bx, none, 0, 0, .x1⟩, .sub .r13 (.g 0) (.i 4), .ld 4 .r14 ⟨.bx, some .r13, 0, 0, .x1⟩, .shl .q .r13 .r13 3, .shlv .r14 .r14 .r13, .orq .r11 .r11 (.r .r14), .mov .q .r12 (.i 0)]
def load8 : List I := [.ld 8 .r11 ⟨.bx, none, 0, 0, .x1⟩, .sub .r13 (.g 0) (.i 8), .ld 8 .r12 ⟨.bx, some .r13, 0, 0, .x1⟩, .mov .q .r14 (.i 7), .sub .r14 .r14 (.r .r13), .shl .q .r14 .r14 3, .shrv .r12 .r12 .r14, .shr .q .r12 .r12 8]
/-- The byte 1 in the places that are left, of the lower register and of the higher one. -/
def fillL : List I := [.mov .q .r12 (.i 72340172838076673), .shl .q .r13 (.g 0) 3, .shlv .r13 .r12 .r13, .orq .r11 .r11 (.r .r13)]
def fillH : List I := [.mov .q .r14 (.i 72340172838076673), .shl .q .r13 (.g 0) 3, .shlv .r13 .r14 .r13, .orq .r12 .r12 (.r .r13)]

variable {W : World} {Q : St → Prop} {code : Lab → List (Ln Lab)} {c : List (Ln Lab)} {s : St} {a r : Nat}
theorem load1_ok (bx : s.bx = a) (g0 : s.g 0 = r) (lo : W.slo ≤ a) (hi : a + r ≤ W.shi) (top : a + r < 281474976710656) (h : 1 ≤ r) (h' : r < 4)
    (k : ∀ t, Tmp s t → Loaded s.m a r 0 t.r11 t.r12 → Run code W Q c t) : Run code W Q (load1.map .i ++ c) s := by
  simp only [load1, List.map_cons, List.map_nil, List.cons_append, List.nil_append]
  xs
  refine k _ (by constructor <;> rfl) fun j hj => ?_
  simp only [bx, g0]
  rw [show (r - 1) * 8 % 64 = 8 * (r - 1) by omega, show r / 2 * 8 % 64 = 8 * (r / 2) by omega]
  simp only [byteOf_or, byteOf_shl hj, byteOf_le, byteOf_nil]
  refine ⟨?_, (ite_eq_right (by omega)).symm⟩
  rcases (show r = 1 ∨ r = 2 ∨ r = 3 by omega) with rfl | rfl | rfl <;>
    rcases (show j = 0 ∨ j = 1 ∨ j = 2 ∨ j = 3 ∨ j = 4 ∨ j = 5 ∨ j = 6 ∨ j = 7 by omega) with rfl | rfl | rfl | rfl | rfl | rfl | rfl | rfl <;> simp
theorem load4_ok (bx : s.bx = a) (g0 : s.g 0 = r) (lo : W.slo ≤ a) (hi : a + r ≤ W.shi) (top : a + r < 281474976710656) (h : 4 ≤ r) (h' : r < 8)
    (k : ∀ t, Tmp s t → Loaded s.m a r 0 t.r11 t.r12 → Run code W Q c t) : Run code W Q (load4.map .i ++ c) s := by
  simp only [load4, List.map_cons, List.map_nil, List.cons_append, List.nil_append]
  xs
  refine k _ (by constructor <;> rfl) fun j hj => ?_
  dsimp only
  rw [bx, g0, show (r - 4) * 8 % 64 = 8 * (r - 4) by omega]
  simp only [byteOf_or, byteOf_shl hj, byteOf_le, byteOf_nil]
  refine ⟨?_, (ite_eq_right (by omega)).symm⟩
  by_cases h1 : j < r - 4
  · rw [ite_eq_left (by omega), ite_eq_left h1, ite_eq_left (by omega)]; exact BitVec.or_zero
  · rw [ite_eq_right h1, show a + (r - 4) + (j - (r - 4)) = a + j by omega]
    by_cases h2 : j < r
    · rw [ite_eq_left h2, ite_eq_left (show j - (r - 4) < 4 by omega)]; split
      · exact BitVec.or_self
      · exact BitVec.zero_or
    · rw [ite_eq_right h2, ite_eq_right (by omega), ite_eq_right (by omega)]; rfl
theorem load8_ok (bx : s.bx = a) (g0 : s.g 0 = r) (lo : W.slo ≤ a) (hi : a + r ≤ W.shi) (top : a + r < 281474976710656) (h : 8 ≤ r) (h' : r < 16)
    (k : ∀ t, Tmp s t → Loaded s.m a r 0 t.r11 t.r12 → Run code W Q c t) : Run code W Q (load8.map .i ++ c) s := by
  simp only [load8, List.map_cons, List.map_nil, List.cons_append, List.nil_append]
  xs
  refine k _ (by constructor <;> rfl) fun j hj => ?_
  dsimp only
  rw [bx, g0, show (7 - (r - 8)) * 8 % 64 = 8 * (7 - (r - 8)) by omega, Nat.div_div_eq_div_mul, show 256 = 2 ^ 8 from rfl, ← Nat.pow_add,
    show 8 * (7 - (r - 8)) + 8 = 8 * (16 - r) by omega, byteOf_shr, byteOf_le, byteOf_le, ite_eq_left hj, ite_eq_left (by omega)]
  refine ⟨rfl, ?_⟩
  by_cases h1 : 8 + j < r
  · rw [ite_eq_left h1, ite_eq_left (by omega)]; congr 1; omega
  · rw [ite_eq_right h1, ite_eq_right (by omega)]
theorem ones {k j : Nat} (hj : j < 8) : byteOf (72340172838076673 * 2 ^ (8 * k) % W64) j = if j < k then 0 else 1 := by
  rw [byteOf_shl hj]; split
  · rfl
  · exact byteOf_ones (by omega)
theorem fillL_ok (g0 : s.g 0 = r) (h : r < 8) {m : Nat → Byte} (l : Loaded m a r 0 s.r11 s.r12)
    (k : ∀ t, Tmp s t → Loaded m a r 1 t.r11 t.r12 → Run code W Q c t) : Run code W Q (fillL.map .i ++ c) s := by
  simp only [fillL, List.map_cons, List.map_nil, List.cons_append, List.nil_append]
  xs
  refine k _ (by constructor <;> rfl) fun j hj => ?_
  dsimp only
  rw [g0, show r * 8 % 64 = 8 * r by omega, byteOf_or, ones hj, (l j hj).1, byteOf_ones hj]
  refine ⟨?_, (ite_eq_right (by omega)).symm⟩
  split
  · exact BitVec.or_zero
  · exact BitVec.zero_or
theorem fillH_ok (g0 : s.g 0 = r) (h : 8 ≤ r) (h' : r < 16) {m : Nat → Byte} (l : Loaded m a r 0 s.r11 s.r12)
    (k : ∀ t, Tmp s t → Loaded m a r 1 t.r11 t.r12 → Run code W Q c t) : Run code W Q (fillH.map .i ++ c) s := by
  simp only [fillH, List.map_cons, List.map_nil, List.cons_append, List.nil_append]
  xs
  refine k _ (by constructor <;> rfl) fun j hj => ?_
  dsimp only
  rw [g0, show r * 8 % 64 = 8 * (r - 8) by omega, byteOf_or, ones hj, (l j hj).1, (l j hj).2, ite_eq_left (by omega), ite_eq_left (by omega)]
  refine ⟨rfl, ?_⟩
  by_cases e : 8 + j < r
  · rw [ite_eq_left e, ite_eq_left e, ite_eq_left (by omega)]; exact BitVec.or_zero
  · rw [ite_eq_right e, ite_eq_right e, ite_eq_right (by omega)]; exact BitVec.zero_or
end Minlz.Simd.Count.ARM64.Record
