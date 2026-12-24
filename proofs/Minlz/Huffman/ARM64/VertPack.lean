import Minlz.Huffman.ARM64.EncodeCode
import Minlz.Huffman.Pack
import Minlz.Link
/-! The Huffman encoder: `vertPackNEONAsm`, which packs vertical codes of 2 to 7 bits. -/
namespace Minlz.Huffman.ARM64.VertPack
open Minlz.Asm
set_option linter.unusedSimpArgs false
variable {W : World} {Q : St → Prop} {m0 : Nat → Byte} {D S n w d base : Nat}

/-! ### Shifts, bit by bit -/
/-- For each register and bit of a lane, the row and the bit that it is a copy of. Row 8 has zeros, and of row 9 nothing is known. -/
abbrev Tags := X → Nat → Nat × Nat
def Rep (C : Nat → Nat → Byte) (T : Tags) (s : St) : Prop := ∀ x j t, j < 16 → t < 8 → (T x t).1 < 9 → bt (s.getx x j) t = bt (C (T x t).1 j) (T x t).2
inductive Op | sli (d n : X) (k : Nat) | vsr (k : Nat) (d n : X)
def Op.ln : Op → Ln Lab | .sli d n k => .i (.neon (.sli d n k)) | .vsr k d n => .i (.vsr 1 k d n)
def Op.tag (T : Tags) : Op → Tags
  | .sli d n k => fun x t => if x = d then (if t < k then T d t else T n (t - k)) else T x t
  | .vsr k d n => fun x t => if x = d then (if t + k < 8 then T n (t + k) else (8, 0)) else T x t
def Op.fine : Op → Bool | .sli d _ k => d ≠ .v 25 && k < 8 | .vsr k d _ => d ≠ .v 25 && k < 8
theorem setx_form (s : St) (d : X) (v : Nat → Byte) (h : d ≠ .v 25) : ∃ X0 X1 X2 X3 X4 X5 V, s.setx d v = { s with x0 := X0, x1 := X1, x2 := X2, x3 := X3, x4 := X4, x5 := X5, v := V } ∧ V 25 = s.v 25 := by
  cases d
  case v i => exact ⟨_, _, _, _, _, _, _, rfl, ite_eq_right fun e => h (congrArg X.v e.symm)⟩
  all_goals exact ⟨_, _, _, _, _, _, _, rfl, rfl⟩
theorem bt_sli {a b : Byte} {k t : Nat} (hk : k < 8) (ht : t < 8) : bt (BitVec.ofNat 8 (b.toNat * 2 ^ k % 256 + a.toNat % 2 ^ k)) t = if t < k then bt a t else bt b (t - k) := by
  have p : (2 : Nat) ^ 8 = 2 ^ k * 2 ^ (8 - k) := by rw [← Nat.pow_add]; congr 1; omega
  have e : b.toNat * 2 ^ k % 256 + a.toNat % 2 ^ k = 2 ^ k * (b.toNat % 2 ^ (8 - k)) + a.toNat % 2 ^ k := by rw [show 256 = 2 ^ 8 from rfl, p, Nat.mul_comm, Nat.mul_mod_mul_left]
  rw [bt_test, bt_test, bt_test, BitVec.toNat_ofNat, Nat.testBit_mod_two_pow, e, Nat.testBit_two_pow_mul_add _ (Nat.mod_lt _ (Nat.pow_pos (by decide))), Nat.testBit_mod_two_pow, Nat.testBit_mod_two_pow]
  split
  · simp [*]
  · simp [ht, show t - k < 8 - k by omega]
theorem bt_vsr {b : Byte} {k t : Nat} (ht : t < 8) : bt (BitVec.ofNat 8 (b.toNat / 2 ^ k)) t = if t + k < 8 then bt b (t + k) else 0 := by
  have e : bt (BitVec.ofNat 8 (b.toNat / 2 ^ k)) t = bt b (t + k) := by
    rw [bt_test, bt_test, BitVec.toNat_ofNat, Nat.testBit_mod_two_pow, Nat.testBit_div_two_pow]; simp [ht]
  rw [e]; split
  · rfl
  · exact bt_high (by omega)
theorem ops_ok {C : Nat → Nat → Byte} (C8 : ∀ j, C 8 j = 0) {c' : List (Ln Lab)} : ∀ {l : List Op} {T : Tags} {s : St}, Rep C T s → l.all Op.fine = true →
    (∀ X0 X1 X2 X3 X4 X5 V, V 25 = s.v 25 → Rep C (l.foldl Op.tag T) { s with x0 := X0, x1 := X1, x2 := X2, x3 := X3, x4 := X4, x5 := X5, v := V } →
      Run code W Q c' { s with x0 := X0, x1 := X1, x2 := X2, x3 := X3, x4 := X4, x5 := X5, v := V }) → Run code W Q (l.map Op.ln ++ c') s
  | [], T, s, R, _, g => g s.x0 s.x1 s.x2 s.x3 s.x4 s.x5 s.v rfl R
  | o :: l, T, s, R, h, g => by
    rw [List.all_cons, Bool.and_eq_true] at h
    have step : ∀ d v, d ≠ X.v 25 → Rep C (o.tag T) (s.setx d v) → Run code W Q (l.map Op.ln ++ c') (s.setx d v) := fun d v hd R' => by
      obtain ⟨X0, X1, X2, X3, X4, X5, V, e, e25⟩ := setx_form s d v hd
      rw [e] at R' ⊢
      exact ops_ok C8 R' h.2 fun Y0 Y1 Y2 Y3 Y4 Y5 V' h25 R2 => g Y0 Y1 Y2 Y3 Y4 Y5 V' (h25.trans e25) R2
    cases o with
    | sli d n k =>
      have f := h.1; simp only [Op.fine, Bool.and_eq_true, decide_eq_true_eq] at f
      refine .i trivial (step d _ f.1 fun x j t hj ht hr => ?_)
      rw [getx_setx]; unfold Op.tag at hr ⊢; dsimp only at hr ⊢
      by_cases c : x = d
      · simp only [ite_eq_left c] at hr ⊢; rw [bt_sli f.2 ht]
        split at hr <;> rename_i q
        · simp only [ite_eq_left q]; exact R d j t hj ht hr
        · simp only [ite_eq_right q]; exact R n j _ hj (by omega) hr
      · simp only [ite_eq_right c] at hr ⊢; exact R x j t hj ht hr
    | vsr k d n =>
      have f := h.1; simp only [Op.fine, Bool.and_eq_true, decide_eq_true_eq] at f
      refine .i trivial (step d _ f.1 fun x j t hj ht hr => ?_)
      rw [getx_setx]; unfold Op.tag at hr ⊢; dsimp only at hr ⊢
      by_cases c : x = d
      · simp only [ite_eq_left c] at hr ⊢
        rw [show lanes 1 (fun i => lane 1 (s.getx n) i / 2 ^ k) j = BitVec.ofNat 8 ((s.getx n j).toNat / 2 ^ k) by simp [lanes, lane, le, byteOf, Nat.mod_one], bt_vsr ht]
        split at hr <;> rename_i q
        · simp only [ite_eq_left q]; exact R n j _ hj q hr
        · simp only [ite_eq_right q]; rw [C8, bt_zero]
      · simp only [ite_eq_right c] at hr ⊢; exact R x j t hj ht hr

/-! ### The code -/
def lab : Nat → Lab | 2 => .vpack2 | 3 => .vpack3 | 4 => .vpack4 | 5 => .vpack5 | 6 => .vpack6 | _ => .vpack7
/-- 16 lanes of the 8 rows, less the lowest rank. -/
def loadI : List (Ln Lab) := [.i (.add .q .r8 .cx (.r .di)), .i (.add .q .r9 .ax (.r .di)), .i (.neon (.ldr .x0 .r8 .si)), .i (.neon (.ldr .x1 .r8 .si)), .i (.neon (.ldr .x2 .r8 .si)), .i (.neon (.ldr .x3 .r8 .si)),
  .i (.neon (.ldr .x4 .r8 .si)), .i (.neon (.ldr .x5 .r8 .si)), .i (.neon (.ldr (.v 0) .r8 .si)), .i (.neon (.ldr (.v 1) .r8 .si)), .i (.vop .sub 16 .x0 .x0 (.v 25)), .i (.vop .sub 16 .x1 .x1 (.v 25)),
  .i (.vop .sub 16 .x2 .x2 (.v 25)), .i (.vop .sub 16 .x3 .x3 (.v 25)), .i (.vop .sub 16 .x4 .x4 (.v 25)), .i (.vop .sub 16 .x5 .x5 (.v 25)), .i (.vop .sub 16 (.v 0) (.v 0) (.v 25)), .i (.vop .sub 16 (.v 1) (.v 1) (.v 25))]
def loaded : Tags
  | .x0, t => (0, t) | .x1, t => (1, t) | .x2, t => (2, t) | .x3, t => (3, t) | .x4, t => (4, t) | .x5, t => (5, t)
  | .v n, t => if n = 0 then (6, t) else if n = 1 then (7, t) else (9, 0)
/-- How `d` bits of each are put together, and the registers with the `d` rows. -/
def ops : Nat → List Op
  | 2 => [.sli .x0 .x1 2, .sli .x0 .x2 4, .sli .x0 .x3 6, .sli .x4 .x5 2, .sli .x4 (.v 0) 4, .sli .x4 (.v 1) 6]
  | 3 => [.vsr 2 (.v 10) .x2, .sli (.v 10) .x3 1, .sli (.v 10) .x4 4, .sli (.v 10) .x5 7, .vsr 1 (.v 11) .x5, .sli (.v 11) (.v 0) 2, .sli (.v 11) (.v 1) 5, .sli .x0 .x1 3, .sli .x0 .x2 6]
  | 4 => [.sli .x0 .x1 4, .sli .x2 .x3 4, .sli .x4 .x5 4, .sli (.v 0) (.v 1) 4]
  | 5 => [.vsr 3 (.v 10) .x1, .sli (.v 10) .x2 2, .sli (.v 10) .x3 7, .vsr 1 (.v 11) .x3, .sli (.v 11) .x4 4, .vsr 4 (.v 12) .x4, .sli (.v 12) .x5 1, .sli (.v 12) (.v 0) 6, .vsr 2 (.v 13) (.v 0), .sli (.v 13) (.v 1) 3,
    .sli .x0 .x1 5]
  | 6 => [.vsr 2 (.v 10) .x1, .sli (.v 10) .x2 4, .vsr 4 (.v 11) .x2, .sli (.v 11) .x3 2, .vsr 2 (.v 12) .x5, .sli (.v 12) (.v 0) 4, .vsr 4 (.v 13) (.v 0), .sli (.v 13) (.v 1) 2, .sli .x0 .x1 6, .sli .x4 .x5 6]
  | _ => [.vsr 1 (.v 10) .x1, .sli (.v 10) .x2 6, .vsr 2 (.v 11) .x2, .sli (.v 11) .x3 5, .vsr 3 (.v 12) .x3, .sli (.v 12) .x4 4, .vsr 4 (.v 13) .x4, .sli (.v 13) .x5 3, .vsr 5 (.v 14) .x5, .sli (.v 14) (.v 0) 2,
    .vsr 6 (.v 15) (.v 0), .sli (.v 15) (.v 1) 1, .sli .x0 .x1 7]
def outs : Nat → List X
  | 2 => [.x0, .x4] | 3 => [.x0, .v 10, .v 11] | 4 => [.x0, .x2, .x4, .v 0] | 5 => [.x0, .v 10, .v 11, .v 12, .v 13] | 6 => [.x0, .v 10, .v 11, .x4, .v 12, .v 13] | _ => [.x0, .v 10, .v 11, .v 12, .v 13, .v 14, .v 15]
def endI (L : Lab) : List (Ln Lab) := [.i (.add .q .di .di (.i 16)), .i (.cmp .q .di (.r .si)), .jcc .lt L, .i (.mov .q .di (.i 0)), .i (.add .q .ax .ax (.r .r10)), .i (.adds .cx .cx .si 3), .i (.neon (.subsl .bx .bx .si 3)), .jcc .ne L, .ret]
def strs (l : List X) : List (Ln Lab) := l.map fun x => .i (.neon (.str x .r9 .si))
theorem code_eq (h2 : 2 ≤ d) (h7 : d ≤ 7) : code (lab d) = loadI ++ ((ops d).map Op.ln ++ (strs (outs d) ++ endI (lab d))) := by
  obtain rfl | rfl | rfl | rfl | rfl | rfl : d = 2 ∨ d = 3 ∨ d = 4 ∨ d = 5 ∨ d = 6 ∨ d = 7 := by omega
  all_goals rfl
/-- Every bit of the output is the right one. This is all that is special about a number of bits. -/
theorem tags_ok : ∀ d, d < 8 → 2 ≤ d → (ops d).all Op.fine = true ∧ (outs d).length = d ∧ ∀ q, q < d → ∀ t, t < 8 → (ops d).foldl Op.tag loaded ((outs d).getD q .x0) t = ((8 * q + t) / d, (8 * q + t) % d) := by decide

/-- What the rows are. -/
def rowsAt (m : Nat → Byte) (a w base r j : Nat) : Byte := if r < 8 then m (a + r * w + j) - BitVec.ofNat 8 base else 0
theorem load_ok {s : St} (h25 : ∀ j, s.v 25 j = BitVec.ofNat 8 base) (ro : ∀ r, r < 8 → W.ro (s.cx + s.di + r * s.si) 16) (top : s.cx + s.di + 8 * s.si + 16 < W64 ∧ s.ax + s.di < W64) {c' : List (Ln Lab)}
    (g : ∀ a z cf l X0 X1 X2 X3 X4 X5 V, V 25 = s.v 25 → Rep (rowsAt s.m (s.cx + s.di) s.si base) loaded { s with r8 := a, r9 := s.ax + s.di, zf := z, cf := cf, lf := l, x0 := X0, x1 := X1, x2 := X2, x3 := X3, x4 := X4, x5 := X5, v := V } →
      Run code W Q c' { s with r8 := a, r9 := s.ax + s.di, zf := z, cf := cf, lf := l, x0 := X0, x1 := X1, x2 := X2, x3 := X3, x4 := X4, x5 := X5, v := V }) : Run code W Q (loadI ++ c') s := by
  have r := fun r h a (e : a = s.cx + s.di + r * s.si) => e ▸ ro r h
  unfold loadI; simp only [List.cons_append, List.nil_append]
  x1; x1
  xo (.inr (.inr (r 0 (by decide) _ (by dsimp only [St.get]; omega))))
  xo (.inr (.inr (r 1 (by decide) _ (by dsimp only [St.get]; omega))))
  xo (.inr (.inr (r 2 (by decide) _ (by dsimp only [St.get]; omega))))
  xo (.inr (.inr (r 3 (by decide) _ (by dsimp only [St.get]; omega))))
  xo (.inr (.inr (r 4 (by decide) _ (by dsimp only [St.get]; omega))))
  xo (.inr (.inr (r 5 (by decide) _ (by dsimp only [St.get]; omega))))
  xo (.inr (.inr (r 6 (by decide) _ (by dsimp only [St.get]; omega))))
  xo (.inr (.inr (r 7 (by decide) _ (by dsimp only [St.get]; omega))))
  iterate 8 refine .i trivial ?_
  dsimp only [next, St.setx, St.getx]
  have q : ∀ r (X : Nat → Byte) a j, r < 8 → a = s.cx + s.di + r * s.si → j < 16 → (∀ j, X j = s.m (a + j)) → (if j < 16 then Vop.op X (s.v 25) .sub j else 0) = rowsAt s.m (s.cx + s.di) s.si base r j := fun r X a j hr ha hj hX => by
    rw [ite_eq_left hj]; unfold rowsAt; rw [ite_eq_left hr, ← ha, ← hX, ← h25 j]; rfl
  refine g _ _ _ _ _ _ _ _ _ _ _ (by simp only [Fin.isValue, Fin.reduceEq, ite_false]) fun x j t hj ht hr => ?_
  cases x
  case v n =>
    unfold loaded at hr ⊢; dsimp only [St.getx] at hr ⊢
    by_cases c0 : n = 0
    · subst c0; simp only [Fin.isValue, Fin.reduceEq, ite_true, ite_false]; exact congrArg (bt · t) (q 6 _ _ j (by decide) (by omega) hj fun _ => rfl)
    by_cases c1 : n = 1
    · subst c1; simp only [Fin.isValue, Fin.reduceEq, ite_true, ite_false]; exact congrArg (bt · t) (q 7 _ _ j (by decide) (by omega) hj fun _ => rfl)
    rw [ite_eq_right c0, ite_eq_right c1] at hr; exact absurd hr (by decide)
  · exact congrArg (bt · t) (q 0 _ _ j (by decide) (by omega) hj fun _ => rfl)
  · exact congrArg (bt · t) (q 1 _ _ j (by decide) (by omega) hj fun _ => rfl)
  · exact congrArg (bt · t) (q 2 _ _ j (by decide) (by omega) hj fun _ => rfl)
  · exact congrArg (bt · t) (q 3 _ _ j (by decide) (by omega) hj fun _ => rfl)
  · exact congrArg (bt · t) (q 4 _ _ j (by decide) (by omega) hj fun _ => rfl)
  · exact congrArg (bt · t) (q 5 _ _ j (by decide) (by omega) hj fun _ => rfl)

/-! ### Which bytes are done -/
/-- Byte `i`, after `b` blocks, `di` lanes of the next one, and `q` rows of 16 more. -/
def Dom (w d b di q i : Nat) : Prop := i / (w * d) < b ∨ i / (w * d) = b ∧ (i % w < di ∨ i % w < di + 16 ∧ i % (w * d) / w < q)
set_option hygiene false in
/-- One goal for each number of bits and of lanes, so that everything is linear. -/
macro "conc" : tactic => `(tactic| (
  obtain rfl | rfl | rfl | rfl | rfl | rfl : d = 2 ∨ d = 3 ∨ d = 4 ∨ d = 5 ∨ d = 6 ∨ d = 7 := by omega
  all_goals rcases hw with rfl | rfl))
theorem at_row {b di q j : Nat} (hw : w = 16 ∨ w = 64) (h2 : 2 ≤ d) (h7 : d ≤ 7) (d16 : di % 16 = 0) (lt : di < w) (hq : q < d) (hj : j < 16) :
    (b * (w * d) + di + q * w + j) / (w * d) = b ∧ (b * (w * d) + di + q * w + j) % (w * d) / w = q ∧ (b * (w * d) + di + q * w + j) % w = di + j := by
  conc <;> refine ⟨?_, ?_, ?_⟩ <;> omega
theorem Dom.store {b di q i : Nat} (hw : w = 16 ∨ w = 64) (h2 : 2 ≤ d) (h7 : d ≤ 7) (d16 : di % 16 = 0) (lt : di < w) (hq : q < d) (h : Dom w d b di (q + 1) i) :
    Dom w d b di q i ∨ b * (w * d) + di + q * w ≤ i ∧ i < b * (w * d) + di + q * w + 16 := by
  unfold Dom at *; conc <;> omega
theorem Dom.lanes {b di i : Nat} (hw : w = 16 ∨ w = 64) (h2 : 2 ≤ d) (h7 : d ≤ 7) (h : Dom w d b (di + 16) 0 i) : Dom w d b di d i := by
  unfold Dom at *; conc <;> omega
theorem Dom.block {b i : Nat} (hw : w = 16 ∨ w = 64) (h : Dom w d (b + 1) 0 0 i) : Dom w d b w 0 i := by
  have : i % w < w := Nat.mod_lt _ (by omega)
  unfold Dom at h ⊢
  rcases h with h | ⟨_, h | ⟨_, h⟩⟩
  · by_cases c : i / (w * d) < b
    · exact .inl c
    · exact .inr ⟨by omega, .inl this⟩
  · exact absurd h (Nat.not_lt_zero _)
  · exact absurd h (Nat.not_lt_zero _)
set_option maxRecDepth 4000 in
theorem in_out {b di q : Nat} (hw : w = 16 ∨ w = 64) (h2 : 2 ≤ d) (h7 : d ≤ 7) (d16 : di % 16 = 0) (lt : di < w) (hq : q < d) (hb : b * (8 * w) + 8 * w ≤ n) : b * (w * d) + di + q * w + 16 ≤ n * d / 8 := by
  conc <;> omega
/-- The `d` rows are stored. `E` is what the output should be. -/
theorem strs_ok {b di : Nat} {E : Nat → Byte} {Z : Nat} (hw : w = 16 ∨ w = 64) (h2 : 2 ≤ d) (h7 : d ≤ 7) (d16 : di % 16 = 0) (lt : di < w) (buf : W.lo = D ∧ W.hi = D + Z) (top : D + Z < 281474976710656)
    (room : ∀ q, q < d → b * (w * d) + di + q * w + 16 ≤ Z) {c' : List (Ln Lab)} : ∀ {l : List X} {q : Nat} {s : St}, q + l.length = d → s.si = w → (l = [] ∨ s.r9 = D + (b * (w * d) + di + q * w)) →
      (∀ i (h : i < l.length) j, j < 16 → s.getx l[i] j = E (b * (w * d) + di + (q + i) * w + j)) → (∀ i, Dom w d b di q i → s.m (D + i) = E i) →
      (∀ a m, (∀ i, Dom w d b di d i → m (D + i) = E i) → (∀ i, i < D ∨ D + Z ≤ i → m i = s.m i) → Run code W Q c' { s with r9 := a, m := m }) → Run code W Q (strs l ++ c') s
  | [], q, s, e, _, _, _, dn, g => g s.r9 s.m (fun i h => dn i (by rw [show q = d from e]; exact h)) fun _ _ => rfl
  | x :: l, q, s, e, si, r9, hx, dn, g => by
    rw [List.length_cons] at e
    have r9 := r9.resolve_left (by simp)
    have rm := room q (by omega)
    have z : q * w + w = (q + 1) * w := (Nat.succ_mul q w).symm
    refine .i (.inl (by dsimp only [St.get]; omega)) ?_
    dsimp only [next, N.next, St.set, St.get]
    refine strs_ok (E := E) hw h2 h7 d16 lt buf top room (l := l) (q := q + 1) (by omega) si ?_ (fun i h j hj => ?_) (fun i h => ?_) fun a m h k => ?_
    · by_cases c : l = []
      · exact .inl c
      · refine .inr ?_
        have : 0 < l.length := List.length_pos_iff.2 c
        have := room (q + 1) (by omega)
        dsimp only; omega
    · have := hx (i + 1) (by simp only [List.length_cons]; omega) j hj
      rw [show q + 1 + i = q + (i + 1) by omega]; exact (show _ = s.getx l[i] j by cases l[i] <;> rfl).trans this
    · dsimp only
      by_cases c : b * (w * d) + di + q * w ≤ i ∧ i < b * (w * d) + di + q * w + 16
      · unfold put; rw [ite_eq_left (by omega), show D + i - s.r9 = i - (b * (w * d) + di + q * w) by omega]
        exact (hx 0 (by simp) _ (by omega)).trans (congrArg E (by rw [Nat.add_zero]; omega))
      · rw [put_out (by omega)]; exact dn i ((h.store hw h2 h7 d16 lt (by omega)).resolve_right c)
    · exact g a m h fun i hi => (k i hi).trans (put_out (by omega))

/-! ### The loop -/
/-- What it is given: `n` ranks at `S`, from `base` on and `2^d` of them, and room for their codes at `D`. -/
structure In (W : World) (m0 : Nat → Byte) (D S n w d base : Nat) : Prop where
  arg : W.args 0 = D ∧ W.args 1 = S ∧ W.args 2 = n ∧ W.args 3 = w ∧ W.args 4 % 256 = d ∧ W.args 4 / 256 % 256 = base
  buf : W.lo = D ∧ W.hi = D + n * d / 8
  top : S + n < 281474976710656 ∧ D + n * d / 8 < 281474976710656
  hw : w = 16 ∨ w = 64
  hd : 2 ≤ d ∧ d ≤ 7
  hn : n % (8 * w) = 0 ∧ 0 < n
  ro : ∀ a l, S ≤ a → a + l ≤ S + n → W.ro a l
  apart : S + n ≤ D ∨ D + n * d / 8 ≤ S
  codes : ∀ j, j < n → base ≤ (m0 (S + j)).toNat ∧ (m0 (S + j)).toNat < base + 2 ^ d
abbrev cod (m0 : Nat → Byte) (S base j : Nat) : Byte := m0 (S + j) - BitVec.ofNat 8 base
/-- `b` blocks are done, and `di` lanes of the next one. -/
structure Loop (m0 : Nat → Byte) (D S n w d base b di : Nat) (s : St) : Prop where
  ax : s.ax = D + b * (w * d)
  cx : s.cx = S + b * (8 * w)
  bx : s.bx + b * (8 * w) = n ∧ 0 < s.bx
  si : s.si = w
  dii : s.di = di
  r10 : s.r10 = w * d
  d16 : di % 16 = 0 ∧ di < w
  v25 : ∀ j, s.v 25 j = BitVec.ofNat 8 base
  out : ∀ i, Dom w d b di 0 i → s.m (D + i) = vbyte w d (cod m0 S base) i
  src : ∀ j, j < n → s.m (S + j) = m0 (S + j)
theorem hx_ok {b di : Nat} {s : St} (hw : w = 16 ∨ w = 64) (h2 : 2 ≤ d) (h7 : d ≤ 7) (d16 : di % 16 = 0) (lt : di < w) (hb : b * (8 * w) + 8 * w ≤ n) {m : Nat → Byte} (src : ∀ j, j < n → m (S + j) = m0 (S + j))
    (R : Rep (rowsAt m (S + b * (8 * w) + di) w base) ((ops d).foldl Op.tag loaded) s) (i : Nat) (h : i < (outs d).length) (j : Nat) (hj : j < 16) :
    s.getx (outs d)[i] j = vbyte w d (cod m0 S base) (b * (w * d) + di + (0 + i) * w + j) := by
  obtain ⟨-, len, tg⟩ := tags_ok d (by omega) h2
  have hi : i < d := by omega
  have r := at_row (b := b) hw h2 h7 d16 lt hi hj
  refine bt_ext fun t ht => ?_
  have tg := tg i hi t ht
  rw [List.getD_eq_getElem?_getD, List.getElem?_eq_getElem h, Option.getD_some] at tg
  have l : (8 * i + t) / d < 8 := by rw [Nat.div_lt_iff_lt_mul (by omega)]; omega
  have q := R (outs d)[i] j t hj ht (by rw [tg]; dsimp only; omega)
  rw [q, tg, vbyte, bt_by ht (by exact bt_lt), Nat.zero_add, vcode, r.1, r.2.1, r.2.2, rowsAt]
  dsimp only; rw [ite_eq_left l]
  have a : (8 * i + t) / d * w ≤ 7 * w := Nat.mul_le_mul_right w (by omega)
  rw [show S + b * (8 * w) + di + (8 * i + t) / d * w + j = S + (b * (8 * w) + (8 * i + t) / d * w + (di + j)) by omega, src _ (by omega)]
theorem loop_ok (I : In W m0 D S n w d base) : ∀ (μ : Nat) {b di : Nat} {s : St}, s.bx * 64 + (w - di) = μ → Loop m0 D S n w d base b di s →
    Run code W (fun t => Packed (fun i => t.m (D + i)) (vert w d) d base n fun j => m0 (S + j)) (code (lab d)) s := by
  intro μ
  induction μ using Nat.strongRecOn with
  | _ μ ih =>
  intro b di s hμ L
  obtain ⟨-, buf, top, hw, ⟨h2, h7⟩, ⟨hn, -⟩, ro, ap, codes⟩ := I
  obtain ⟨ax, cx, ⟨bx, pos⟩, si, dii, r10, ⟨d16, lt⟩, v25, out, src⟩ := L
  have hb : b * (8 * w) + 8 * w ≤ n := by rcases hw with rfl | rfl <;> omega
  have io := fun q hq => in_out (b := b) (di := di) (q := q) hw h2 h7 d16 lt hq hb
  have io0 := io 0 (by omega)
  obtain ⟨fine, len, -⟩ := tags_ok d (by omega) h2
  rw [code_eq h2 h7]
  refine load_ok (base := base) v25 (fun r hr => ?_) ⟨by omega, by omega⟩ fun a z cf l X0 X1 X2 X3 X4 X5 V hV R => ?_
  · have : r * s.si ≤ 7 * s.si := Nat.mul_le_mul_right _ (by omega)
    exact ro _ _ (by omega) (by omega)
  refine ops_ok (fun j => rfl) R fine fun X0 X1 X2 X3 X4 X5 V' hV' R => ?_
  rw [show rowsAt s.m (s.cx + s.di) s.si base = rowsAt s.m (S + b * (8 * w) + di) w base by rw [cx, dii, si]] at R
  refine strs_ok (E := vbyte w d (cod m0 S base)) hw h2 h7 d16 lt buf top.2 io (l := outs d) (q := 0) (by omega) (by exact si) (.inr (by dsimp only; omega)) (hx_ok hw h2 h7 d16 lt hb src R) (by exact out) fun a m dn k => ?_
  have k' : ∀ j, j < n → m (S + j) = m0 (S + j) := fun j hj => (k _ (by omega)).trans (src j hj)
  have v25' : ∀ j, V' 25 j = BitVec.ofNat 8 base := fun j => (congrFun (hV'.trans hV) j).trans (v25 j)
  unfold endI
  iterate 2 refine .i trivial ?_
  dsimp only [next, St.set, St.get, St.src, St.fl, Sz.opd, Sz.res]
  rw [mod64 (show s.di + 16 < W64 by omega)]
  have wd : 16 * d ≤ w * d := Nat.mul_le_mul_right d (by omega)
  xj c
  · exact ih (s.bx * 64 + (w - (di + 16))) (by omega) (b := b) (di := di + 16) rfl ⟨ax, cx, ⟨bx, pos⟩, si, by dsimp only; omega, r10, ⟨by omega, by omega⟩, v25', fun i h => dn i (h.lanes hw h2 h7), k'⟩
  have dw : di + 16 = w := by omega
  have dn' : ∀ i, Dom w d (b + 1) 0 0 i → m (D + i) = vbyte w d (cod m0 S base) i := fun i h => dn i (Dom.lanes hw h2 h7 (by rw [dw]; exact h.block hw))
  have e1 : (b + 1) * (w * d) = b * (w * d) + w * d := Nat.succ_mul ..
  have e2 : (b + 1) * (8 * w) = b * (8 * w) + 8 * w := Nat.succ_mul ..
  have dd : (d - 1) * w + w = w * d := by rw [← Nat.succ_mul, Nat.succ_eq_add_one, Nat.sub_add_cancel (by omega), Nat.mul_comm]
  have zb : b * (w * d) + w * d ≤ n * d / 8 := by
    have := in_out (b := b) (di := di) (q := d - 1) hw h2 h7 d16 lt (by omega) hb
    omega
  iterate 4 refine .i trivial ?_
  dsimp only [next, N.next, St.set, St.get, St.src, St.fl, Sz.opd, Sz.res]
  have q1 : s.si * 2 ^ 3 % W64 = 8 * w := by omega
  rw [q1, sub_nw (by omega) (by omega)]
  xj c'
  · exact ih ((s.bx - 8 * w) * 64 + (w - 0)) (by omega) (b := b + 1) (di := 0) rfl ⟨by dsimp only; omega, by dsimp only; omega, ⟨by dsimp only; omega, by dsimp only; omega⟩, si, rfl, r10, ⟨rfl, by omega⟩, v25', dn', k'⟩
  · refine .ret (vert_packed hw h2 h7 hn (c := cod m0 S base) (fun i hi => dn' i (.inl ?_)) fun j hj => ?_)
    · have en : n = (b + 1) * (8 * w) := by omega
      rw [Nat.div_lt_iff_lt_mul (Nat.mul_pos (by omega) (by omega))]
      have : n * d / 8 = (b + 1) * (w * d) := by rw [en, show (b + 1) * (8 * w) * d = (b + 1) * (w * d) * 8 by simp only [Nat.mul_assoc, Nat.mul_comm, Nat.mul_left_comm], Nat.mul_div_cancel _ (by decide)]
      omega
    · have c := codes j hj; have b := (m0 (S + j)).isLt
      dsimp only [cod]; rw [BitVec.toNat_sub, BitVec.toNat_ofNat]; omega
/-- The loop is chosen by the number of bits. -/
theorem pick_ok (I : In W m0 D S n w d base) {s : St} (hg : s.get (.g 0) = d) (L : ∀ z c l, Loop m0 D S n w d base 0 0 { s with zf := z, cf := c, lf := l }) :
    Run code W (fun t => Packed (fun i => t.m (D + i)) (vert w d) d base n fun j => m0 (S + j))
      [.i (.cmp .q (.g 0) (.i 2)), .jcc .e .vpack2, .i (.cmp .q (.g 0) (.i 3)), .jcc .e .vpack3, .i (.cmp .q (.g 0) (.i 4)), .jcc .e .vpack4, .i (.cmp .q (.g 0) (.i 5)), .jcc .e .vpack5,
        .i (.cmp .q (.g 0) (.i 6)), .jcc .e .vpack6, .jmp .vpack7] s := by
  have go : ∀ z c l, Run code W (fun t => Packed (fun i => t.m (D + i)) (vert w d) d base n fun j => m0 (S + j)) (code (lab d)) { s with zf := z, cf := c, lf := l } := fun z c l => loop_ok I _ rfl (L z c l)
  have h2 := I.hd
  have e : ∀ k, k < 8 → (Sz.q.opd (s.g 0) = Sz.q.opd k ↔ d = k) := fun k hk => by have hg : s.g 0 = d := hg; rw [hg]
  refine .i trivial ?_
  xj c
  · obtain rfl := (e 2 (by decide)).1 c; exact go _ _ _
  refine .i trivial ?_
  xj c3
  · obtain rfl := (e 3 (by decide)).1 c3; exact go _ _ _
  refine .i trivial ?_
  xj c4
  · obtain rfl := (e 4 (by decide)).1 c4; exact go _ _ _
  refine .i trivial ?_
  xj c5
  · obtain rfl := (e 5 (by decide)).1 c5; exact go _ _ _
  refine .i trivial ?_
  xj c6
  · obtain rfl := (e 6 (by decide)).1 c6; exact go _ _ _
  have c := mt (e 2 (by decide)).2 c; have c3 := mt (e 3 (by decide)).2 c3; have c4 := mt (e 4 (by decide)).2 c4; have c5 := mt (e 5 (by decide)).2 c5; have c6 := mt (e 6 (by decide)).2 c6
  obtain rfl : d = 7 := by omega
  exact .jmp (go _ _ _)
theorem vert_ok (I : In W m0 D S n w d base) {s : St} (hs : s.m = m0) : Run code W (fun t => Packed (fun i => t.m (D + i)) (vert w d) d base n fun j => m0 (S + j)) (code .entry) s := by
  have I' := I
  obtain ⟨⟨a0, a1, a2, a3, a4, a5⟩, -, top, hw, ⟨h2, h7⟩, hn, -, -, -⟩ := I
  subst hs
  have a4' : W.args 4 / 256 ^ 0 % 256 = d := by rw [Nat.pow_zero, Nat.div_one]; exact a4
  uc
  iterate 9 refine .i trivial ?_
  refine pick_ok I' (by exact a4') fun z c l => ⟨?_, ?_, ?_, a3, rfl, ?_, ⟨rfl, by omega⟩, fun j => dup_arg (by rw [Nat.pow_one]; exact a5), fun i h => ?_, fun _ _ => rfl⟩
  · show W.args 0 = _; omega
  · show W.args 1 = _; omega
  · show W.args 2 + 0 * (8 * w) = n ∧ 0 < W.args 2; omega
  · show W.args 3 * (W.args 4 / 256 ^ 0 % 256) % W64 = w * d
    rw [a3, a4']; refine Nat.mod_eq_of_lt (Nat.lt_of_le_of_lt (Nat.mul_le_mul (show w ≤ 64 by omega) h7) (by decide))
  · rcases h with h | ⟨_, h | ⟨_, h⟩⟩ <;> exact absurd h (Nat.not_lt_zero _)
end Minlz.Huffman.ARM64.VertPack
