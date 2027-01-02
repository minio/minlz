import Minlz.Embed
import Minlz.Huffman.ARM64.EncodeCode
import Minlz.Huffman.Pack
import Minlz.Link
/-! The Huffman encoder: `natPackNEONAsm`, which packs codes one after the other, 16 at a time. -/
namespace Minlz.Huffman.ARM64.NatPack
open Minlz.Asm
set_option linter.unusedSimpArgs false
variable {W : World} {m0 : Nat → Byte} {D S n z d base : Nat}

/-- What it is given: `n` ranks at `S`, from `base` on and `2^d` of them, and room for `z` bytes at `D`. For 8 bits it does not look at `z`. -/
structure In (W : World) (m0 : Nat → Byte) (D S n z d base : Nat) : Prop where
  arg : W.args 0 = D ∧ W.args 1 = S ∧ W.args 2 = n ∧ W.args 3 = z ∧ W.args 4 % 256 = d ∧ W.args 4 / 256 % 256 = base
  buf : W.lo = D ∧ W.hi = D + z
  top : S + n < 281474976710656 ∧ D + z < 281474976710656
  hd : 2 ≤ d ∧ d ≤ 8
  room : d = 8 → n ≤ z
  ro : ∀ a l, S ≤ a → a + l ≤ S + n → W.ro a l
  apart : S + n ≤ D ∨ D + z ≤ S
  codes : ∀ j, j < n → base ≤ (m0 (S + j)).toNat ∧ (m0 (S + j)).toNat < base + 2 ^ d
  tro : ∀ a l, W.glob 0 ≤ a → a + l ≤ W.glob 0 + 640 → W.ro a l
  gtop : W.glob 0 + 640 < 281474976710656
  tab : ∀ d q i, 2 ≤ d → d < 8 → q < 5 → i < 16 → m0 (W.glob 0 + 80 * d + (16 * q + i)) = packTab d q i
/-- What it leaves: the codes of the first `r` ranks, 16 at a time. -/
def Left (m0 m : Nat → Byte) (D S n d base r : Nat) : Prop := r ≤ n ∧ r % 16 = 0 ∧ Packed (fun i => m (D + i)) (natural d) d base r fun j => m0 (S + j)
abbrev cod (m0 : Nat → Byte) (S base j : Nat) : Byte := m0 (S + j) - BitVec.ofNat 8 base
theorem cod_ok (I : In W m0 D S n z d base) {j : Nat} (h : j < n) : (cod m0 S base j).toNat = (m0 (S + j)).toNat - base ∧ (cod m0 S base j).toNat < 2 ^ d := by
  have c := I.codes j h; have b := (m0 (S + j)).isLt
  dsimp only [cod]; rw [BitVec.toNat_sub, BitVec.toNat_ofNat]; omega

/-- `16 q` codes are done. -/
structure Loop (m0 : Nat → Byte) (D S n d base q : Nat) (s : St) : Prop where
  ax : s.ax = D + 2 * (q * d)
  cx : s.cx = S + 16 * q
  bx : s.bx + 16 * q = n
  r11 : s.r11 = n
  v25 : ∀ j, s.v 25 j = BitVec.ofNat 8 base
  out : ∀ i, i < 2 * (q * d) → s.m (D + i) = nbyte d (cod m0 S base) i
  src : ∀ j, j < n → s.m (S + j) = m0 (S + j)
theorem done_ok (I : In W m0 D S n z d base) {q : Nat} {s : St} (L : Loop m0 D S n d base q s) : Run code W (fun t => Left m0 t.m D S n d base t.rt) (code .packdone) s := by
  have top := I.top; have bx := L.bx; have r11 := L.r11
  uc; x1; x1
  refine .ret ?_
  dsimp only
  rw [show s.r11 - s.bx = 16 * q by omega]
  exact ⟨by omega, by omega, natural_packed I.hd.1 L.out fun j hj => cod_ok I (by omega)⟩

/-! ### 2 to 7 bits -/
/-- The rows of `natPackTab` for `d` bits. -/
structure Rows (d : Nat) (V : Fin 26 → Nat → Byte) : Prop where
  v23 : ∀ i, i < 16 → V 23 i = packTab d 0 i
  v7 : ∀ i, i < 16 → V 7 i = packTab d 1 i
  v24 : ∀ i, i < 16 → V 24 i = packTab d 2 i
  v8 : ∀ i, i < 16 → V 8 i = packTab d 3 i
  v9 : ∀ i, i < 16 → V 9 i = packTab d 4 i
/-- The four moves make the pyramid. -/
theorem moves_ok {V : Fin 26 → Nat → Byte} (R : Rows d V) {C : Nat → Byte} (h : ∀ j, j < 16 → (C j).toNat < 2 ^ d) {X1 X2 X4 X8 : Nat → Byte}
    (e1 : X1 = lanes 1 fun i => shs 1 (lane 1 C i) (V 7 (1 * i)).toNat) (e2 : X2 = lanes 2 fun i => shs 2 (lane 2 X1 i) (V 24 (2 * i)).toNat)
    (e4 : X4 = lanes 4 fun i => shs 4 (lane 4 X2 i) (V 8 (4 * i)).toNat) (e8 : X8 = lanes 8 fun i => shs 8 (lane 8 X4 i) (V 9 (8 * i)).toNat) : From C (pyramid d) X8 := by
  have F0 : From C (fun p => if p % 8 < d then p else 128) C := fun p hp => by
    by_cases c : p % 8 < d
    · simp only [ite_eq_left c, ite_eq_left hp]
    · simp only [ite_eq_right c, Nat.lt_irrefl, ite_false]
      rw [bit, Nat.div_eq_of_lt (Nat.lt_of_lt_of_le (h (p / 8) (by omega)) (Nat.pow_le_pow_right (by decide) (by omega)))]
  subst e1 e2 e4 e8
  exact ((((F0.ushl (.inl rfl)).congr fun p => moved_congr (.inl rfl) R.v7).ushl (.inr (.inl rfl))).congr fun p => moved_congr (.inr (.inl rfl)) R.v24).ushl (.inr (.inr (.inl rfl))) |>.congr
    (fun p => moved_congr (.inr (.inr (.inl rfl))) R.v8) |>.ushl (.inr (.inr (.inr rfl))) |>.congr fun p => moved_congr (.inr (.inr (.inr rfl))) R.v9
theorem pack_ok (I : In W m0 D S n z d base) (d7 : d < 8) : ∀ (r : Nat) {q : Nat} {s : St}, s.bx = r → Loop m0 D S n d base q s → s.g 0 + 2 * (q * d) = z → s.di = 2 * d → Rows d s.v →
    Run code W (fun t => Left m0 t.m D S n d base t.rt) (code .packloop) s := by
  intro r
  induction r using Nat.strongRecOn with
  | _ r ih =>
  intro q s hr L g0 di R
  have top := I.top; have buf := I.buf; have ap := I.apart; have h2 := I.hd.1
  have ax := L.ax; have cx := L.cx; have bx := L.bx
  have s1 : (q + 1) * d = q * d + d := Nat.succ_mul q d
  uc; x1; xj c
  · exact done_ok I (q := q) ⟨L.ax, L.cx, L.bx, L.r11, L.v25, L.out, L.src⟩
  x1; xj c'
  · exact done_ok I (q := q) ⟨L.ax, L.cx, L.bx, L.r11, L.v25, L.out, L.src⟩
  have d2 : 2 * d ≤ 16 := by omega
  xo (.inr (.inr (I.ro s.cx 16 (by omega) (by omega))))
  iterate 6 refine .i trivial ?_
  dsimp only [next, N.next, St.setx, St.getx]
  have hC : ∀ j, j < 16 → (if j < 16 then Vop.op (fun j => s.m (s.cx + j)) (s.v 25) .sub j else 0) = cod m0 S base (16 * q + j) := fun j hj => by
    rw [ite_eq_left hj]; show s.m (s.cx + j) - s.v 25 j = _; rw [L.v25, cx, Nat.add_assoc, L.src _ (by omega)]
  have F := moves_ok R (fun j hj => Eq.mpr (congrArg (fun b : Byte => b.toNat < 2 ^ d) (hC j hj)) (cod_ok I (by omega)).2) rfl rfl rfl rfl
  have P := fun i hi => pyramid_packed h2 d7 F hC (i := i) hi
  generalize (lanes 8 fun i => shs 8 _ _) = X8 at P ⊢
  refine st1_ok (.inl (by dsimp only [St.get]; omega)) ?_
  dsimp only [St.get, St.set, St.getx]
  x1; x1; x1
  refine .jmp (ih (r - 16) (by omega) (q := q + 1) (by dsimp only; omega) ⟨by dsimp only; omega, by dsimp only; omega, by dsimp only; omega, L.r11, L.v25, fun i hi => ?_, fun j hj => ?_⟩ (by simp only [ite_true]; omega) di R)
  · dsimp only
    by_cases c : i < 2 * (q * d)
    · rw [put_out (by omega)]; exact L.out i c
    · obtain ⟨k, rfl⟩ : ∃ k, i = 2 * (q * d) + k := ⟨i - 2 * (q * d), by omega⟩
      have k2 : k < 2 * d := by omega
      have l := (pyramid_ok d d7 h2 k k2).1
      unfold put; rw [ite_eq_left (by omega), show D + (2 * (q * d) + k) - s.ax = k by omega, ← P k k2, ← R.v23 k (by omega)]
      rw [← R.v23 k (by omega)] at l
      simp only [List.length_cons, List.length_nil, show (s.v 23 k).toNat / 16 < 0 + 1 by omega, dite_true, show (s.v 23 k).toNat / 16 = 0 by omega, List.getElem_cons_zero, Nat.mod_eq_of_lt l]
      exact dite_eq_left (show 0 < 0 + 1 by decide)
  · dsimp only; rw [put_out (by omega)]; exact L.src j hj

/-! ### 8 bits -/
theorem loop16_ok (I : In W m0 D S n z 8 base) : ∀ (r : Nat) {q : Nat} {s : St}, s.bx = r → Loop m0 D S n 8 base q s → Run code W (fun t => Left m0 t.m D S n 8 base t.rt) (code .pack8loop16) s := by
  intro r
  induction r using Nat.strongRecOn with
  | _ r ih =>
  intro q s hr L
  have top := I.top; have buf := I.buf; have ap := I.apart; have room := I.room rfl
  have ax := L.ax; have cx := L.cx; have bx := L.bx
  uc; x1; xj c
  · exact done_ok I (q := q) ⟨L.ax, L.cx, L.bx, L.r11, L.v25, L.out, L.src⟩
  xo (.inr (.inr (I.ro s.cx 16 (by omega) (by omega))))
  refine .i trivial ?_
  dsimp only [next, N.next, St.setx, St.getx]
  refine st1_ok (.inl (by dsimp only [St.get]; omega)) ?_
  dsimp only [St.get, St.set, St.getx]
  nw; x1
  refine .jmp (ih (r - 16) (by omega) (q := q + 1) (by dsimp only; omega) ⟨by dsimp only; omega, by dsimp only; omega, by dsimp only; omega, L.r11, L.v25, fun i hi => ?_, fun j hj => ?_⟩)
  · dsimp only
    by_cases c : i < 2 * (q * 8)
    · rw [put_out (by omega)]; exact L.out i c
    · unfold put; rw [ite_eq_left (by omega), ite_eq_left (by omega), nbyte8, cod, ← L.src i (by omega)]; show s.m _ - s.v 25 _ = _; rw [L.v25]; exact congrArg (fun a => s.m a - _) (by omega)
  · dsimp only; rw [put_out (by omega)]; exact L.src j hj
theorem loop64_ok (I : In W m0 D S n z 8 base) : ∀ (r : Nat) {q : Nat} {s : St}, s.bx = r → Loop m0 D S n 8 base q s → Run code W (fun t => Left m0 t.m D S n 8 base t.rt) (code .pack8loop64) s := by
  intro r
  induction r using Nat.strongRecOn with
  | _ r ih =>
  intro q s hr L
  have top := I.top; have buf := I.buf; have ap := I.apart; have room := I.room rfl
  have ax := L.ax; have cx := L.cx; have bx := L.bx
  uc; x1; xj c
  · exact loop16_ok I _ (q := q) rfl ⟨L.ax, L.cx, L.bx, L.r11, L.v25, L.out, L.src⟩
  xo (.inr (.inr (I.ro s.cx 64 (by omega) (by omega))))
  iterate 4 refine .i trivial ?_
  dsimp only [next, St.setx, St.getx]
  refine .i (.inl (by dsimp only [St.get, List.length_cons, List.length_nil]; omega)) ?_
  dsimp only [next, N.next, St.get, St.set, List.length_cons, List.length_nil]
  nw; x1
  refine .jmp (ih (r - 64) (by omega) (q := q + 4) (by dsimp only; omega) ⟨by dsimp only; omega, by dsimp only; omega, by dsimp only; omega, L.r11, L.v25, fun i hi => ?_, fun j hj => ?_⟩)
  · dsimp only
    by_cases c : i < 2 * (q * 8)
    · rw [put_out (by omega)]; exact L.out i c
    · obtain ⟨k, rfl⟩ : ∃ k, i = 2 * (q * 8) + k := ⟨i - 2 * (q * 8), by omega⟩
      have k4 : k < 64 := by omega
      unfold put; rw [ite_eq_left (by omega), show D + (2 * (q * 8) + k) - s.ax = k by omega, nbyte8, cod, ← L.src _ (by omega)]
      have e : k / 16 = 0 ∨ k / 16 = 1 ∨ k / 16 = 2 ∨ k / 16 = 3 := by omega
      rcases e with e | e | e | e <;>
        (simp only [e, Nat.reduceLT, dite_true, List.getElem_cons_zero, List.getElem_cons_succ, St.getx, Nat.mod_lt k (show 0 < 16 by decide), ite_true, Vop.op, L.v25]; exact congrArg (fun a => s.m a - _) (by omega))
  · dsimp only; rw [put_out (by omega)]; exact L.src j hj

theorem nat_ok (I : In W m0 D S n z d base) {s : St} (hs : s.m = m0) : Run code W (fun t => Left m0 t.m D S n d base t.rt) (code .entry) s := by
  obtain ⟨a0, a1, a2, a3, a4, a5⟩ := I.arg
  have top := I.top; have h2 := I.hd
  subst hs
  have a4' : W.args 4 / 256 ^ 0 % 256 = d := by rw [Nat.pow_zero, Nat.div_one]; exact a4
  uc
  iterate 9 refine .i trivial ?_
  dsimp only [next, N.next, St.set, St.get, St.setx, St.src, St.fl, World.arg]
  rw [a4']
  xj c
  · have c : d = 8 := c
    subst c
    exact loop64_ok I _ (q := 0) rfl ⟨by dsimp only; omega, by dsimp only; omega, by dsimp only; omega, a2, fun j => dup_arg (by rw [Nat.pow_one]; exact a5), fun i hi => by omega, fun _ _ => rfl⟩
  have d7 : d < 8 := by have c : ¬ d = 8 := c; omega
  have gt := I.gtop
  have tab := fun q i => I.tab d q i h2.1 d7
  iterate 3 refine .i trivial ?_
  dsimp only [next, St.set, St.get, St.fl]
  rw [show ((W.glob 0 + d * 2 ^ 6) % W64 + d * 2 ^ 4) % W64 = W.glob 0 + 80 * d by omega]
  xo (.inr (.inr (I.tro _ 64 (by dsimp only [St.get]; omega) (by dsimp only [St.get]; omega))))
  xo (.inr (.inr (I.tro _ 16 (by dsimp only [St.get]; omega) (by dsimp only [St.get]; omega))))
  x1
  refine .jmp (pack_ok I d7 _ (q := 0) rfl ⟨by dsimp only; omega, by dsimp only; omega, by dsimp only; omega, a2, fun j => dup_arg (a := W.args 4) (k := 1) (by rw [Nat.pow_one]; exact a5), fun i hi => by omega, fun _ _ => rfl⟩
    (by simp only [ite_true]; omega) (by dsimp only; omega) ?_)
  have t : ∀ q a, q < 5 → a = W.glob 0 + 80 * d + 16 * q → ∀ i, i < 16 → s.m (a + i) = packTab d q i := fun q a hq ha i h => by rw [ha, Nat.add_assoc]; exact tab q i hq h
  exact ⟨t 0 _ (by decide) rfl, t 1 _ (by decide) rfl, t 2 _ (by decide) rfl, t 3 _ (by decide) rfl, t 4 _ (by decide) rfl⟩
end Minlz.Huffman.ARM64.NatPack
