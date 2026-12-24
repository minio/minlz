import Minlz.Huffman.ARM64.Verticals
/-! The Huffman decoder: natural flat codes. -/
namespace Minlz.Huffman.ARM64
open Minlz.Asm
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {P : Prog} {ops : List Op} {n k : Nat} {m0 m : Nat → Byte} {Q : St → Prop} {o : Op} {q : Nat} {v T : Nat → Byte}

/-! ### The codes -/
/-- The rows of `natUnpackTab` for `d` bits. -/
structure Rows (d : Nat) (V : Fin 26 → Nat → Byte) : Prop where
  v21 : ∀ i, i < 16 → V 21 i = natTab d 0 i
  v22 : ∀ i, i < 16 → V 22 i = natTab d 1 i
  v23 : ∀ i, i < 16 → V 23 i = natTab d 2 i
  v7 : ∀ i, i < 16 → V 7 i = natTab d 3 i
/-- The codes of 16 values, from the bytes in `x0`. -/
def natI : List (Ln Lab) := [.i (.neon (.tbl false .x1 (.v 21) [.x0])), .i (.neon (.tbl false .x2 (.v 22) [.x0])), .i (.neon (.ushl 2 .x1 .x1 (.v 23))), .i (.neon (.ushl 2 .x2 .x2 (.v 23))),
  .i (.neon (.uzp .x3 .x1 .x2)), .i (.vop .and 16 .x3 .x3 (.v 7))]
theorem shs_down {x r : Nat} (h : r < 8) (hx : x < 65536) : shs 2 x (BitVec.ofNat 8 (256 - r)).toNat = x / 2 ^ r := by
  rw [BitVec.toNat_ofNat, shs]
  by_cases c : r = 0
  · subst c; simp only [Nat.sub_zero, Nat.reducePow, Nat.mod_self, Nat.reduceLT, ite_true, Nat.pow_zero, Nat.mul_one, Nat.div_one]; exact Nat.mod_eq_of_lt hx
  · rw [ite_eq_right (by omega), show 256 - (256 - r) % 2 ^ 8 = r by omega]
/-- Bytes of `x0`, picked by a row whose numbers are below 16. -/
theorem gather_ok {d : X} (hd : d = .x1 ∨ d = .x2) {a : Fin 26} {s : St} (lt : ∀ i, i < 16 → (s.v a i).toNat < 16) {c' : List (Ln Lab)}
    (g : ∀ Y, (∀ i, i < 16 → Y i = s.x0 (s.v a i).toNat) → Run code W Q c' (s.setx d Y)) : Run code W Q (.i (.neon (.tbl false d (.v a) [.x0])) :: c') s := by
  rcases hd with rfl | rfl
  all_goals
    refine Run.i trivial ?_
    refine g _ fun i hi => ?_
    have l := lt i hi
    simp only [List.length_cons, List.length_nil, show (s.v a i).toNat / 16 < 0 + 1 by omega, dite_true, show (s.v a i).toNat / 16 = 0 by omega, List.getElem_cons_zero, Nat.mod_eq_of_lt l]
    exact dite_eq_left (show 0 < 0 + 1 by decide)
/-- The two bytes of a code, and the move down. -/
theorem pair {X V V' Y : Nat → Byte} {b r i : Nat} (hi : i < 8) (hb : b + 1 < 16) (hY : ∀ i, i < 16 → Y i = X (V i).toNat) (h0 : V (2 * i) = BitVec.ofNat 8 b) (h1 : V (2 * i + 1) = BitVec.ofNat 8 (b + 1)) (hr : r < 8)
    (h2 : V' (2 * i) = BitVec.ofNat 8 (256 - r)) :
    (lanes 2 (fun i => shs 2 (lane 2 Y i) (V' (2 * i)).toNat) (2 * i)).toNat = ((X b).toNat + 256 * (X (b + 1)).toNat) / 2 ^ r % 256 := by
  have t0 : (V (2 * i)).toNat = b := by rw [h0, BitVec.toNat_ofNat]; omega
  have t1 : (V (2 * i + 1)).toNat = b + 1 := by rw [h1, BitVec.toNat_ofNat]; omega
  have l0 := (X b).isLt; have l1 := (X (b + 1)).isLt
  have e : lane 2 Y i = (X b).toNat + 256 * (X (b + 1)).toNat := by
    simp only [lane, le, Nat.mul_zero, Nat.add_zero]; rw [hY _ (by omega), hY _ (by omega), t0, t1]
  simp only [lanes, show 2 * i / 2 = i by omega, show 2 * i % 2 = 0 by omega, byteOf_zero]
  rw [e, h2, shs_down hr (by omega)]
theorem natI_ok {d : Nat} (d7 : d ≤ 7) {s : St} (R : Rows d s.v) {c' : List (Ln Lab)}
    (g : ∀ Y Z C, (∀ j, j < 16 → (C j).toNat = lane16 s.x0 d j) → Run code W Q c' { s with x1 := Y, x2 := Z, x3 := C }) : Run code W Q (natI ++ c') s := by
  have b7 : ∀ j, j < 16 → j * d ≤ 15 * 7 := fun j h => Nat.mul_le_mul (by omega) d7
  have e0 : ∀ i, i < 8 → s.v 21 (2 * i) = BitVec.ofNat 8 (i * d / 8) ∧ s.v 21 (2 * i + 1) = BitVec.ofNat 8 (i * d / 8 + 1) := fun i h => by
    rw [R.v21 _ (by omega), R.v21 _ (by omega)]; simp only [natTab, show 2 * i / 2 = i by omega, show 2 * i % 2 = 0 by omega, show (2 * i + 1) / 2 = i by omega, show (2 * i + 1) % 2 = 1 by omega, Nat.add_zero, and_self]
  have e1 : ∀ i, i < 8 → s.v 22 (2 * i) = BitVec.ofNat 8 ((8 + i) * d / 8) ∧ s.v 22 (2 * i + 1) = BitVec.ofNat 8 ((8 + i) * d / 8 + 1) := fun i h => by
    rw [R.v22 _ (by omega), R.v22 _ (by omega)]; simp only [natTab, show 2 * i / 2 = i by omega, show 2 * i % 2 = 0 by omega, show (2 * i + 1) / 2 = i by omega, show (2 * i + 1) % 2 = 1 by omega, Nat.add_zero, and_self]
  have e2 : ∀ i, i < 8 → s.v 23 (2 * i) = BitVec.ofNat 8 (256 - i * d % 8) := fun i h => by
    rw [R.v23 _ (by omega)]; simp only [natTab, show 2 * i / 2 = i by omega, show 2 * i % 2 = 0 by omega, ite_true]
  have lt : ∀ a : Fin 26, a = 21 ∨ a = 22 → ∀ i, i < 16 → (s.v a i).toNat < 16 := fun a ha i h => by
    have x := b7 (i / 2) (by omega); have y := b7 (8 + i / 2) (by omega)
    rcases ha with rfl | rfl
    · rw [R.v21 _ h, natTab, BitVec.toNat_ofNat]; omega
    · rw [R.v22 _ h, natTab, BitVec.toNat_ofNat]; omega
  unfold natI; simp only [List.cons_append, List.nil_append]
  refine gather_ok (.inl rfl) (lt 21 (.inl rfl)) fun Y hY => ?_
  refine gather_ok (.inr rfl) ?_ fun Z hZ => ?_
  · exact lt 22 (.inr rfl)
  dsimp only at hZ ⊢
  iterate 4 refine Run.i trivial ?_
  run_next
  refine g _ _ _ fun j hj => ?_
  have q8 : 2 ^ d ≤ 256 := show 2 ^ d ≤ 2 ^ 8 from Nat.pow_le_pow_right (by decide) (by omega)
  rw [ite_eq_left hj, Vop.op, masked (d := d) (by rw [R.v7 j hj]; rfl) (by omega)]
  have dvd : 2 ^ d ∣ 256 := show 2 ^ d ∣ 2 ^ 8 from Nat.pow_dvd_pow 2 (by omega)
  have bj := b7 j hj
  by_cases c : j < 8
  · rw [ite_eq_left c]
    have := pair (X := s.x0) c (by omega) hY (e0 j c).1 (e0 j c).2 (Nat.mod_lt (j * d) (by decide)) (e2 j c)
    exact (congrArg (· % 2 ^ d) this).trans (Nat.mod_mod_of_dvd _ dvd)
  · obtain ⟨i, rfl⟩ : ∃ i, j = 8 + i := ⟨j - 8, by omega⟩
    rw [ite_eq_right c, Nat.add_sub_cancel_left]
    have := pair (X := s.x0) (show i < 8 by omega) (by omega) hZ (e1 i (by omega)).1 (e1 i (by omega)).2 (Nat.mod_lt (i * d) (by decide)) (e2 i (by omega))
    rw [lane16, show (8 + i) * d % 8 = i * d % 8 by rw [Nat.add_mul]; omega]
    exact (congrArg (· % 2 ^ d) this).trans (Nat.mod_mod_of_dvd _ dvd)
/-- Their values. -/
def nlook : Nat → List (Ln Lab)
  | 7 => [.i (.vop .sub 16 (.v 24) .x3 (.v 8)), .i (.neon (.tbl false (.v 24) (.v 24) hi)), .i (.neon (.tbl false .x3 .x3 lo)), .i (.neon (.orr .x3 .x3 (.v 24)))]
  | 6 => [.i (.neon (.tbl false .x3 .x3 [.v 2, .v 3, .v 4, .v 5]))]
  | 5 => [.i (.neon (.tbl false .x3 .x3 [.v 2, .v 3]))]
  | _ => [.i (.neon (.tbl false .x3 .x3 [.v 2]))]
theorem nlook1 {l : List X} (L : ∀ q (hq : q < l.length), ∃ h : q < lo.length, l[q] = lo[q]) {d : Nat} {s : St} (H : Table d T s.v) {c' : List (Ln Lab)}
    (g : ∀ V C, (∀ x, x ≠ 24 → V x = s.v x) → (∀ j, (s.x3 j).toNat < 16 * l.length → C j = T (s.x3 j).toNat) → Run code W Q c' { s with v := V, x3 := C }) :
    Run code W Q (.i (.neon (.tbl false .x3 .x3 l)) :: c') s := by
  refine Run.i trivial ?_
  refine g s.v _ (fun _ _ => rfl) fun j hj => ?_
  refine (lookup (T := T) (t := 0) s fun q hq j hj => ?_).trans (by rw [Nat.zero_add]; exact ite_eq_left hj)
  obtain ⟨h, e⟩ := L q hq
  rw [e]; exact H.lo q h j hj
theorem nlook_ok {d : Nat} (d2 : 2 ≤ d) (d7 : d ≤ 7) {s : St} (H : Table d T s.v) {c' : List (Ln Lab)}
    (g : ∀ V C, (∀ x, x ≠ 24 → V x = s.v x) → (∀ j, j < 16 → (s.x3 j).toNat < 2 ^ d → C j = T (s.x3 j).toNat) → Run code W Q c' { s with v := V, x3 := C }) : Run code W Q (nlook d ++ c') s := by
  have c : d = 2 ∨ d = 3 ∨ d = 4 ∨ d = 5 ∨ d = 6 ∨ d = 7 := by omega
  rcases c with rfl | rfl | rfl | rfl | rfl | rfl
  · exact nlook1 (l := [.v 2]) (by decide) H fun V C h1 h2 => g V C h1 fun j _ h => h2 j (Nat.lt_of_lt_of_le h (by decide))
  · exact nlook1 (l := [.v 2]) (by decide) H fun V C h1 h2 => g V C h1 fun j _ h => h2 j (Nat.lt_of_lt_of_le h (by decide))
  · exact nlook1 (l := [.v 2]) (by decide) H fun V C h1 h2 => g V C h1 fun j _ h => h2 j (Nat.lt_of_lt_of_le h (by decide))
  · exact nlook1 (l := [.v 2, .v 3]) (by decide) H fun V C h1 h2 => g V C h1 fun j _ h => h2 j (Nat.lt_of_lt_of_le h (by decide))
  · exact nlook1 (l := [.v 2, .v 3, .v 4, .v 5]) (by decide) H fun V C h1 h2 => g V C h1 fun j _ h => h2 j (Nat.lt_of_lt_of_le h (by decide))
  · simp only [nlook, List.cons_append, List.nil_append]
    let u1 : St := { s with v := fun m => if m = 24 then (fun j => if j < 16 then s.x3 j - s.v 8 j else 0) else s.v m }
    let u2 : St := u1.setx (.v 24) fun j => if h : (u1.v 24 j).toNat / 16 < hi.length then u1.getx hi[(u1.v 24 j).toNat / 16] ((u1.v 24 j).toNat % 16) else if false = true then u1.v 24 j else 0
    let C : Nat → Byte := fun j => if h : (s.x3 j).toNat / 16 < lo.length then u2.getx lo[(s.x3 j).toNat / 16] ((s.x3 j).toNat % 16) else if false = true then s.x3 j else 0
    refine Run.i trivial (Run.i trivial (Run.i trivial (Run.i trivial ?_)))
    have H1 : Table 7 T u1.v := H.of' fun x _ h => ite_eq_right h
    have H2 : Table 7 T u2.v := H1.of' fun x _ h => ite_eq_right h
    refine g u2.v (fun j => C j ||| u2.v 24 j) (fun x h => (ite_eq_right h).trans (ite_eq_right h)) fun j hj c2 => ?_
    have b0 : u1.v 24 = fun j => if j < 16 then s.x3 j - s.v 8 j else 0 := by dsimp only [u1]; exact ite_eq_left rfl
    have b : u1.v 24 j = s.x3 j - 64 := by rw [b0]; dsimp only; rw [ite_eq_left hj, (H.hi rfl).1]
    have a' : C j = _ := lookup (T := T) (t := 0) u2 H2.lo
    have b2 : u2.v 24 = fun j => if h : (u1.v 24 j).toNat / 16 < hi.length then u1.getx hi[(u1.v 24 j).toNat / 16] ((u1.v 24 j).toNat % 16) else if false = true then u1.v 24 j else 0 := by dsimp only [u2]; exact ite_eq_left rfl
    have b' : u2.v 24 j = _ := (congrFun b2 j).trans (lookup (T := T) (t := 64) u1 (H1.up rfl))
    rw [a', b', b, BitVec.toNat_sub, show (64 : Byte).toNat = 64 from rfl, show 16 * lo.length = 64 from rfl, show 16 * hi.length = 64 from rfl]
    rw [show 2 ^ 7 = 128 from rfl] at c2
    by_cases c : (s.x3 j).toNat < 64
    · rw [ite_eq_left c, ite_eq_right (by omega), Nat.zero_add]; exact BitVec.or_zero
    · rw [ite_eq_right c, ite_eq_left (by omega), show 64 + (2 ^ 8 - 64 + (s.x3 j).toNat) % 2 ^ 8 = (s.x3 j).toNat by omega]; exact BitVec.zero_or

/-! ### Fewer than 16 bytes -/
theorem le_nil {m : Nat → Byte} {a : Nat} : le m a 0 = 0 := by simp only [le]
theorem le_app {m : Nat → Byte} : ∀ {t a w : Nat}, le m a (t + w) = le m a t + 256 ^ t * le m (a + t) w
  | 0, a, w => by rw [Nat.zero_add, Nat.pow_zero, Nat.one_mul, Nat.add_zero, le_nil, Nat.zero_add]
  | t + 1, a, w => by
    rw [show t + 1 + w = (t + w) + 1 by omega, le_succ, le_app, le_succ, show a + 1 + t = a + (t + 1) by omega, Nat.pow_succ', Nat.mul_add, Nat.mul_assoc, Nat.add_assoc]
/-- `w` more bytes, put above the `t` that are there. -/
theorem le_or {m : Nat → Byte} {t a w : Nat} (h : t + w < 8) : le m a t ||| le m (a + t) w * 2 ^ (8 * t % 64) % 18446744073709551616 = le m a (t + w) := by
  have l1 := le_lt m a t; have l2 := le_lt m a (t + w); have p := Nat.pow_le_pow_right (n := 256) (by decide) (show t + w ≤ 8 by omega)
  have e : 256 ^ t = 2 ^ (8 * t) := by rw [Nat.pow_mul]
  rw [le_app] at l2
  rw [Nat.mod_eq_of_lt (show 8 * t < 64 by omega), ← e, Nat.mul_comm (le m (a + t) w), Nat.mod_eq_of_lt (by omega), le_app, Nat.or_comm]
  rw [e] at l1 ⊢
  rw [← Nat.two_pow_add_eq_or_of_lt l1, Nat.add_comm (2 ^ (8 * t) * _)]
/-- The registers in which the last bytes are put together. -/
abbrev ldst (s : St) (a b c d : Nat) (z cf l : Option Bool) : St := { s with r9 := a, r11 := b, r12 := c, r15 := d, zf := z, cf := cf, lf := l }
theorem natld1_ok {s : St} {a t : Nat} (r11 : s.r11 = le s.m a t) (r12 : s.r12 = 8 * t) (r9 : s.r9 = a + t) (h : t + s.r8 % 2 = s.r8 % 8) (ro : ∀ x w, a ≤ x → x + w ≤ a + s.r8 % 8 → W.ro x w) (top : a + 8 < 18446744073709551616)
    (g : ∀ a' c d z cf l, Run code W Q (code .natld0) (ldst s a' (le s.m a (s.r8 % 8)) c d z cf l)) : Run code W Q (code .natld1) s := by
  uc; xj c
  · have := g s.r9 s.r12 s.r15 s.zf s.cf s.lf
    rw [← h, show t + s.r8 % 2 = t by omega, ← r11] at this; exact this
  · xr ro s.r9 1 (by omega) (by omega)
    x1
    have e := le_or (m := s.m) (t := t) (a := a) (w := 1) (by omega)
    rw [← r9, ← r11, ← r12] at e
    x1; rw [e, show t + 1 = s.r8 % 8 by omega]
    exact .jmp (g _ _ _ _ _ _)
theorem natld2_ok {s : St} {a t : Nat} (r11 : s.r11 = le s.m a t) (r12 : s.r12 = 8 * t) (r9 : s.r9 = a + t) (h : t + s.r8 % 4 = s.r8 % 8) (ro : ∀ x w, a ≤ x → x + w ≤ a + s.r8 % 8 → W.ro x w) (top : a + 8 < 18446744073709551616)
    (g : ∀ a' c d z cf l, Run code W Q (code .natld0) (ldst s a' (le s.m a (s.r8 % 8)) c d z cf l)) : Run code W Q (code .natld2) s := by
  uc; xb c
  · exact natld1_ok r11 r12 r9 (by omega) ro top g
  · refine Run.i ?_ ?_
    · run_ok; nw; exact Or.inr (Or.inr (ro s.r9 2 (by omega) (by omega)))
    run_next; nw
    x1
    have e := le_or (m := s.m) (t := t) (a := a) (w := 2) (by omega)
    rw [← r9, ← r11, ← r12] at e
    x1; rw [e]
    x1
    exact .jmp (natld1_ok (t := t + 2) rfl (by dsimp only; omega) (by dsimp only; omega) (by dsimp only; omega) ro top fun a' c d z cf l => g a' c d z cf l)
theorem natld4_ok {s : St} (ro : ∀ x w, s.r9 ≤ x → x + w ≤ s.r9 + s.r8 % 8 → W.ro x w) (top : s.r9 + 8 < 18446744073709551616)
    (g : ∀ a' c d z cf l, Run code W Q (code .natld0) (ldst s a' (le s.m s.r9 (s.r8 % 8)) c d z cf l)) : Run code W Q (code .natld4) s := by
  uc; x1; x1; xb c
  · exact natld2_ok (a := s.r9) (t := 0) le_nil.symm rfl rfl (by dsimp only; omega) ro top fun a' c d z cf l => g a' c d z cf l
  · refine Run.i ?_ ?_
    · run_ok; nw; exact Or.inr (Or.inr (ro s.r9 4 (by omega) (by omega)))
    run_next; nw
    x1
    exact .jmp (natld2_ok (a := s.r9) (t := 4) rfl rfl rfl (by dsimp only; omega) ro top fun a' c d z cf l => g a' c d z cf l)
/-- How many bytes the next values' codes take, for up to 16 values. -/
def need (d z : Nat) : Nat := (min z 16 * d + 7) / 8
theorem need_le {d z : Nat} (d7 : d ≤ 7) : need d z ≤ 14 := by
  have : min z 16 * d ≤ 16 * 7 := Nat.mul_le_mul (Nat.min_le_right _ _) d7
  unfold need; omega
/-- The registers in which the last bytes are loaded. -/
abbrev ldex (s : St) (X : Nat → Byte) (a b c d e f : Nat) (z cf l : Option Bool) : St := { s with x0 := X, r8 := a, r9 := b, r10 := c, r11 := d, r12 := e, r15 := f, zf := z, cf := cf, lf := l }
theorem and8 : ∀ {N : Nat}, N < 16 → (N &&& 8 = 0 ↔ N < 8) := by decide
theorem natld0_ok {s : St} {a : Nat} (r8 : s.r8 < 16) (r10 : 8 ≤ s.r8 → s.r10 = le s.m a 8) (r11 : s.r11 = le s.m (if s.r8 < 8 then a else a + 8) (s.r8 % 8))
    (g : ∀ X b c z cf l, (∀ i, i < s.r8 → X i = s.m (a + i)) → Run code W Q (code .natcodes) { s with x0 := X, r10 := b, r11 := c, zf := z, cf := cf, lf := l }) : Run code W Q (code .natld0) s := by
  have e := and8 r8
  uc; x1; x1
  xo (Option.some_ne_none _)
  x1; x1
  refine .jmp (g _ _ _ _ _ _ fun i hi => ?_)
  by_cases c : s.r8 < 8
  · rw [ite_eq_left c] at r11
    have h : decide (s.r8 &&& 8 = 0) = true := decide_eq_true (e.mpr c)
    simp only [show ¬ i / 8 = 1 by omega, show i / 8 = 0 by omega, ite_true, show i % 8 = i by omega, holds, h, Nat.reduceEqDiff, ite_false]
    rw [r11, byte_le _ _ (by omega)]
  · rw [ite_eq_right c] at r11
    have h : decide (s.r8 &&& 8 = 0) = false := decide_eq_false fun h => c (e.mp h)
    simp only [holds, h, Option.some.injEq, Bool.false_eq_true, ite_false]
    by_cases c' : i < 8
    · rw [ite_eq_right (by omega), ite_eq_left (by omega), r10 (by omega), show i % 8 = i by omega, byte_le _ _ c']
    · rw [ite_eq_left (by omega), r11, byte_le _ _ (by omega)]; congr 1; omega
theorem natexact_ok {s : St} {d : Nat} (d7 : d ≤ 7) (r13 : s.r13 = d) (lt : s.g 0 < 4294967296) (ro : ∀ x w, s.cx ≤ x → x + w ≤ s.cx + need d (s.g 0) → W.ro x w) (top : s.cx + 16 < 18446744073709551616)
    (g : ∀ X a b c d' e f z cf l, (∀ i, i < need d (s.g 0) → X i = s.m (s.cx + i)) → Run code W Q (code .natcodes) (ldex s X a b c d' e f z cf l)) : Run code W Q (code .natexact) s := by
  have nl := need_le (z := s.g 0) d7
  have md : min (s.g 0) 16 * d ≤ 16 * 7 := Nat.mul_le_mul (Nat.min_le_right _ _) d7
  uc; x1; x1
  refine Run.i (Option.some_ne_none _) ?_
  run_next; nw
  have h : (if holds (({ s with r8 := 16 } : St).fl (some (decide (s.g 0 = 16))) (some (decide (s.g 0 < 16))) (Sz.q.slt (s.g 0) 16)) .lt = some true then s.g 0 else 16) = min (s.g 0) 16 := by
    simp only [holds, Sz.slt, Option.some.injEq, decide_eq_true_eq]
    split <;> omega
  dsimp only [St.fl] at h
  rw [h]; rw [← r13] at md
  x1; x1; x1
  rw [show (min (s.g 0) 16 * s.r13 + 7) / 8 = need d (s.g 0) by rw [r13]; rfl]
  generalize need d (s.g 0) = N at *
  x1; x1; xb c
  · refine natld4_ok (fun x w h1 h2 => ?_) (by dsimp only; omega) fun a' c1 d1 z cf l => ?_
    · exact ro x w h1 (by dsimp only at h2; omega)
    · refine natld0_ok (a := s.cx) (by dsimp only; omega) (fun h => ?_) ?_ fun X b' c' z cf l hX => ?_
      · dsimp only at h; omega
      · dsimp only; rw [ite_eq_left (by omega)]
      · exact g X _ _ _ _ _ _ _ _ _ hX
  · refine Run.i ?_ ?_
    · run_ok; nw; exact Or.inr (Or.inr (ro s.cx 8 (by omega) (by omega)))
    run_next; nw
    refine .jmp (natld4_ok (fun x w h1 h2 => ?_) (by dsimp only; omega) fun a' c1 d1 z cf l => ?_)
    · exact ro x w (by dsimp only at h1; omega) (by dsimp only at h2; omega)
    · refine natld0_ok (a := s.cx) (by dsimp only; omega) (fun _ => rfl) ?_ fun X b' c' z cf l hX => ?_
      · dsimp only; rw [ite_eq_right (by omega)]
      · exact g X _ _ _ _ _ _ _ _ _ hX

/-! ### 16 values, or the last ones -/
/-- The value of code `j`. -/
def vnat (P : Prog) (o : Op) (T : Nat → Byte) (j : Nat) : Byte := T (Huffman.code (o.region P) (natural o.d j) o.d)
/-- What a natural step has throughout. -/
structure Nat' (W : World) (A : Adrs) (P : Prog) (ops : List Op) (m0 m : Nat → Byte) (o : Op) : Prop where
  E : Env W A P ops m0
  kp : Kept W m0 m
  fits : o.Fits P
  lt : o.k < 4294967296 ∧ o.bm < 4294967296
  d2 : 2 ≤ o.d
  d7 : o.d ≤ 7
  bm : o.bm + (o.k * o.d + 7) / 8 ≤ P.blockLen
/-- After `16 q` values. -/
structure Nt (A : Adrs) (P : Prog) (n k : Nat) (m : Nat → Byte) (o : Op) (T : Nat → Byte) (q : Nat) (s : St) : Prop where
  F : Fixed A P n k s
  ax : s.ax = o.at A + 16 * q
  cx : s.cx = A.blk + o.bm + 2 * (q * o.d)
  g0 : 16 * q + s.g 0 = o.k
  r13 : s.r13 = o.d
  di : s.di = 2 * o.d
  r14 : o.bm + 2 * (q * o.d) + s.r14 = P.blockLen
  R : Rows o.d s.v
  tb : Table o.d T s.v
  m : s.m = put m (o.at A) (16 * q) (vnat P o T)
macro "nt" V:ident : term => `(⟨⟨($V).F.f1, ($V).F.f4, ($V).F.g1, ($V).F.g2, ($V).F.t1⟩, ($V).ax, ($V).cx, ($V).g0, ($V).r13, ($V).di, ($V).r14, ($V).R, ($V).tb, ($V).m⟩)
/-- The next codes' bytes are in the block. -/
theorem Nat'.next (H : Nat' W A P ops m0 m o) {s : St} (V : Nt A P n k m o T q s) (h : 0 < s.g 0) : need o.d (s.g 0) ≤ s.r14 ∧ (16 ≤ s.g 0 → 2 * o.d ≤ s.r14) ∧ A.blk + P.blockLen < 281474976710656 ∧
    (∀ x w, s.cx ≤ x → x + w ≤ s.cx + s.r14 → W.ro x w) ∧ ∀ i, i < s.r14 → s.m (s.cx + i) = o.region P (2 * (q * o.d) + i) := by
  have g0 := V.g0; have r14 := V.r14; have cx := V.cx; have bm := H.bm
  have z : (16 * q + min (s.g 0) 16) * o.d ≤ o.k * o.d := Nat.mul_le_mul_right _ (by omega)
  rw [Nat.add_mul, Nat.mul_assoc] at z
  have ro : ∀ x w, s.cx ≤ x → x + w ≤ s.cx + s.r14 → W.ro x w := fun x w h1 h2 => H.E.blk x w (by omega) (by omega)
  refine ⟨by unfold need; omega, fun h => ?_, H.E.top.2.2.2, ro, fun i hi => ?_⟩
  · rw [Nat.min_eq_right h] at z; omega
  · have K : Kept W m0 s.m := by rw [V.m]; exact (H.E.out H.fits).kept H.kp (by omega)
    rw [H.E.byte K (ro (s.cx + i) 1 (by omega) (by omega)) (j := 0) (by decide) |> fun e => (show s.m (s.cx + i) = m0 (s.cx + i) from e), cx, Op.region, H.E.block]
    congr 1; omega
/-- The codes and their values. -/
theorem natgrp_ok (H : Nat' W A P ops m0 m o) {s : St} (V : Nt A P n k m o T q s) {N : Nat} (hN : N ≤ 16) (hX : ∀ i, i < (N * o.d + 7) / 8 → s.x0 i = o.region P (2 * (q * o.d) + i)) {c' : List (Ln Lab)}
    (g : ∀ u, Nt A P n k m o T q u → u.m = s.m → u.r14 = s.r14 → u.g 0 = s.g 0 → (∀ j, j < N → u.x3 j = vnat P o T (16 * q + j)) → Run code W Q c' u) : Run code W Q (natI ++ (nlook o.d ++ c')) s := by
  refine natI_ok H.d7 V.R fun Y Z C hC => ?_
  refine nlook_ok H.d2 H.d7 (T := T) ?_ fun V' C' h1 h2 => ?_
  · exact V.tb
  have T' : Table o.d T V' := V.tb.of' fun x _ h => h1 x h
  have R' : Rows o.d V' := ⟨by rw [h1 21 (by decide)]; exact V.R.v21, by rw [h1 22 (by decide)]; exact V.R.v22, by rw [h1 23 (by decide)]; exact V.R.v23, by rw [h1 7 (by decide)]; exact V.R.v7⟩
  refine g _ ⟨⟨V.F.f1, V.F.f4, V.F.g1, V.F.g2, V.F.t1⟩, V.ax, V.cx, V.g0, V.r13, V.di, V.r14, R', T', V.m⟩ rfl rfl rfl fun j hj => ?_
  have jd : j * o.d + o.d ≤ N * o.d := by rw [← Nat.succ_mul]; exact Nat.mul_le_mul_right _ hj
  have e := natural_code (f := o.region P) (q := q) (j := j) hX (by omega) (by have := H.d7; omega)
  have c := hC j (by omega)
  refine (h2 j (by omega) ?_).trans ?_
  · exact Nat.lt_of_le_of_lt (Nat.le_of_eq c) (Nat.mod_lt _ (Nat.pow_pos (by decide)))
  · exact (congrArg T c).trans (by rw [vnat, e])
def advI : List (Ln Lab) := [.i (.neon (.stm [.x3] .ax 16)), .i (.add .q .cx .cx (.r .di)), .i (.sub .r14 .r14 (.r .di)), .i (.sub (.g 0) (.g 0) (.i 16))]
/-- 16 values are stored. -/
theorem natadv_ok (H : Nat' W A P ops m0 m o) {s : St} (V : Nt A P n k m o T q s) (h : 16 ≤ s.g 0) (x3 : ∀ j, j < 16 → s.x3 j = vnat P o T (16 * q + j)) {c' : List (Ln Lab)}
    (g : ∀ u, Nt A P n k m o T (q + 1) u → u.g 0 = s.g 0 - 16 → Run code W Q c' u) : Run code W Q (advI ++ c') s := by
  have out := H.E.out H.fits; have top := H.E.outTop H.fits; have ⟨_, n2, t1, _, _⟩ := H.next V (by omega)
  have ax := V.ax; have g0 := V.g0; have cx := V.cx; have r14 := V.r14; have di := V.di; have n2 := n2 h; have d7 := H.d7; have lt := H.lt; have s1 : (q + 1) * o.d = q * o.d + o.d := Nat.succ_mul q o.d
  unfold advI; simp only [List.cons_append, List.nil_append]
  xo (out.wr (a := s.ax) (w := 16) (by omega) (by omega) (by decide))
  x1; x1; x1
  refine g _ ⟨⟨V.F.f1, V.F.f4, V.F.g1, V.F.g2, V.F.t1⟩, by dsimp only; omega, by dsimp only; omega, by simp only [ite_true]; omega, V.r13, V.di, by dsimp only; omega, V.R, V.tb, ?_⟩ rfl
  dsimp only
  rw [V.m, ax, show 16 * (q + 1) = 16 * q + 16 by omega]
  refine put_app fun x hx => ?_
  rw [dite_eq_left (show x / 16 < 1 by omega)]
  simp only [show x / 16 = 0 by omega, List.getElem_cons_zero, Nat.mod_eq_of_lt hx]
  exact x3 x hx
theorem natcodes_ok {d : Nat} (d2 : 2 ≤ d) (d7 : d ≤ 7) {s : St} (r13 : s.r13 = d) (g : ∀ z cf l, Run code W Q (natI ++ (nlook d ++ [.jmp .natstore])) (s.fl z cf l)) : Run code W Q (code .natcodes) s := by
  uc; x1; xj c
  · have : d = 2 ∨ d = 3 ∨ d = 4 := by omega
    rcases this with rfl | rfl | rfl <;> exact g _ _ _
  · x1; xj c
    · obtain rfl : d = 5 := by omega
      exact g _ _ _
    · x1; xj c
      · obtain rfl : d = 6 := by omega
        exact g _ _ _
      · obtain rfl : d = 7 := by omega
        exact g _ _ _
theorem nattail_ok (H : Nat' W A P ops m0 m o) (g : Goes W Q A P n k (put m (o.at A) o.k (vnat P o T))) : ∀ (r : Nat) {q : Nat} {s : St}, s.g 0 = r → Nt A P n k m o T q s → Run code W Q (code .nattail) s := by
  intro r
  induction r using Nat.strongRecOn with
  | _ r ih =>
  intro q s hr V
  have g0 := V.g0; have lt := H.lt; have r14 := V.r14
  uc; xj z
  · exact g _ V.F (by rw [V.m, show 16 * q = o.k by omega])
  · have ⟨n1, _, t1, ro, val⟩ := H.next V (by omega)
    have nl := need_le (z := s.g 0) H.d7; have cx := V.cx
    /- What follows once the bytes are in `x0`. -/
    have S : ∀ u, Nt A P n k m o T q u → u.g 0 = s.g 0 → (∀ i, i < need o.d (s.g 0) → u.x0 i = o.region P (2 * (q * o.d) + i)) → Run code W Q (code .natcodes) u := fun u U ug hX => by
      refine natcodes_ok H.d2 H.d7 U.r13 fun z cf l => ?_
      refine natgrp_ok H (n := n) (k := k) (T := T) (q := q) (N := min (s.g 0) 16) ?_ (Nat.min_le_right _ _) ?_ fun u' U' _ _ ug' x3 => .jmp ?_
      · exact nt U
      · exact hX
      have e : u'.g 0 = s.g 0 := ug'.trans ug
      uc; x1; xj h
      · refine tailstore_ok (c := 16 * q) (z := o.k) (f := vnat P o T) (m := m) (a := o.at A) (H.E.out H.fits) (H.E.outTop H.fits) g ?_ U'.ax U'.g0 (by dsimp only; omega) (fun j hj => ?_) U'.m
        · exact ⟨U'.F.f1, U'.F.f4, U'.F.g1, U'.F.g2, U'.F.t1⟩
        · exact x3 j (by dsimp only at hj; omega)
      · refine natadv_ok H (q := q) (c' := [.jmp .nattail]) (n := n) (k := k) (T := T) ?_ ?_ (fun j hj => ?_) fun u2 U2 e2 => .jmp (ih (r - 16) (by omega) ?_ U2)
        · exact nt U'
        · dsimp only; omega
        · exact x3 j (by omega)
        · rw [e2]; dsimp only; omega
    x1; xj h
    · refine natexact_ok H.d7 V.r13 (by dsimp only; omega) (fun x w h1 h2 => ?_) (by dsimp only; omega) fun X a b c d e f z cf l hX => ?_
      · exact ro x w h1 (by dsimp only at h2; omega)
      · refine S _ (nt V) rfl fun i hi => ?_
        exact (hX i hi).trans (val i (by omega))
    · xo (Or.inr (Or.inr (ro s.cx 16 (by omega) (by omega))))
      exact .jmp (S _ (nt V) rfl fun i hi => val i (by omega))
/-- One of the four loops for 16 values at a time, while enough bytes are left. -/
theorem natloop_ok (H : Nat' W A P ops m0 m o) (g : Goes W Q A P n k (put m (o.at A) o.k (vnat P o T))) {L : Lab} {z : Nat} {ld : Ln Lab}
    (hL : code L = .i (.cmp .q (.g 0) (.i 16)) :: .jcc .lt .nattail :: .i (.cmp .q .r14 (.i z)) :: .jcc .lt .nattail :: ld :: (natI ++ (nlook o.d ++ (advI ++ [.jmp L]))))
    (hl : z = 16 ∧ ld = .i (.neon (.ldm [.x0] .cx 0)) ∨ z = 8 ∧ ld = .i (.ldd .x0 ⟨.cx, none, 0, 0, .x1⟩) ∧ o.d ≤ 4) :
    ∀ (r : Nat) {q : Nat} {s : St}, s.g 0 = r → Nt A P n k m o T q s → Run code W Q (code L) s := by
  intro r
  induction r using Nat.strongRecOn with
  | _ r ih =>
  intro q s hr V
  have g0 := V.g0; have lt := H.lt; have r14 := V.r14; have cx := V.cx; have bm := H.bm
  rw [hL]; x1; xj h
  · exact nattail_ok H g _ rfl (nt V)
  · have ⟨n1, n2, t1, ro, val⟩ := H.next V (by omega)
    have S : ∀ u, Nt A P n k m o T q u → u.g 0 = s.g 0 → (∀ i, i < (16 * o.d + 7) / 8 → u.x0 i = o.region P (2 * (q * o.d) + i)) → Run code W Q (natI ++ (nlook o.d ++ (advI ++ [.jmp L]))) u := fun u U ug hX => by
      refine natgrp_ok H (q := q) (N := 16) U (Nat.le_refl 16) hX fun u' U' _ _ ug' x3 => ?_
      refine natadv_ok H (q := q) (c' := [.jmp L]) U' (by omega) x3 fun u2 U2 e2 => .jmp (ih (r - 16) (by omega) (by omega) U2)
    have b16 : s.r14 < 9223372036854775808 := by omega
    rcases hl with ⟨rfl, rfl⟩ | ⟨rfl, rfl, d4⟩
    · x1; xj h2
      · exact nattail_ok H g _ rfl (nt V)
      · xo (Or.inr (Or.inr (ro s.cx 16 (by omega) (by omega))))
        exact S _ (nt V) rfl fun i hi => val i (by have := H.d7; omega)
    · x1; xj h2
      · exact nattail_ok H g _ rfl (nt V)
      · xo (Or.inr (Or.inr (ro s.cx 8 (by omega) (by omega))))
        exact S _ (nt V) rfl fun i hi => by dsimp only; rw [ite_eq_left (by omega)]; exact val i (by omega)

/-! ### The beginning -/
/-- The table `natUnpackTab`, which Go fills when a program starts. -/
structure NatTab (W : World) (m0 : Nat → Byte) : Prop where
  ro : ∀ d, d < 8 → W.ro (W.glob 1 + d * 64) 64
  val : ∀ d q i, 2 ≤ d → d < 8 → q < 4 → i < 16 → m0 (W.glob 1 + d * 64 + 16 * q + i) = natTab d q i
/-- 8 bits: one value after the other. -/
theorem natd8_ok (E : Env W A P ops m0) (K : Kept W m0 m) (fits : o.Fits P) (d8 : o.d = 8) (bm : o.bm + o.k ≤ P.blockLen) (tr : ∀ a w, A.rank ≤ a → a + w ≤ A.rank + 320 → W.ro a w)
    (tt : A.rank + 320 < 281474976710656) (p : o.p + 256 ≤ 320) (g : Goes W Q A P n k (put m (o.at A) o.k (vnat P o (tabOf A o m0)))) :
    ∀ (r : Nat) {c : Nat} {s : St}, s.g 0 = r → Fixed A P n k s → s.ax = o.at A + c → s.cx = A.blk + o.bm + c → c + s.g 0 = o.k → s.dx = A.rank + o.p → s.m = put m (o.at A) c (vnat P o (tabOf A o m0)) → Run code W Q (code .natd8) s := by
  have out := E.out fits; have top := E.outTop fits; have bt := E.top
  intro r
  induction r using Nat.strongRecOn with
  | _ r ih =>
  intro c s hr F ax cx g0 dx hm
  have K' : Kept W m0 s.m := by rw [hm]; exact out.kept K (by omega)
  uc; xj z
  · exact g _ F (by rw [hm, show c = o.k by omega])
  · have ro := E.blk s.cx 1 (by omega) (by omega)
    have b0 : le s.m s.cx 1 = (o.region P c).toNat := by
      rw [E.le K' ro, Op.region, E.block, show A.blk + (o.bm + c) = s.cx by omega]; simp only [le, Nat.mul_zero, Nat.add_zero]
    have l0 := (o.region P c).isLt
    refine Run.i ?_ ?_
    · run_ok; nw; exact Or.inr (Or.inr ro)
    run_next; nw; rw [b0]
    have ro2 := tr (s.dx + (o.region P c).toNat) 1 (by omega) (by omega)
    xr ro2
    xo (out.wr (a := s.ax) (w := 1) (by omega) (by omega) (by decide))
    x1
    refine .jmp (ih (r - 1) (by omega) (c := c + 1) (by simp only [ite_true]; omega) ⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩ (by dsimp only; omega) (by dsimp only; omega) (by simp only [ite_true]; omega) dx ?_)
    dsimp only
    rw [hm, ax]
    refine put_app fun x hx => ?_
    obtain rfl : x = 0 := by omega
    rw [byte_le _ _ (by decide), Nat.add_zero, Nat.add_zero, ← hm, E.byte K' ro2 (j := 0) (by decide) |> fun e => (show s.m (s.dx + (o.region P c).toNat) = m0 (s.dx + (o.region P c).toNat) from e), dx, vnat, d8]
    have cd : Huffman.code (o.region P) (natural 8 c) 8 = (o.region P c).toNat := by
      rw [code_of (X := (o.region P c).toNat) (a := 0) fun m hm => ?_, Nat.pow_zero, Nat.div_one]
      · exact Nat.mod_eq_of_lt l0
      · unfold bit natural; rw [show (c * 8 + m) / 8 = c by omega, show (c * 8 + m) % 8 = m by omega, Nat.zero_add]
    rw [cd]
theorem nat_ok (E : Env W A P ops m0) (N : NatTab W m0) (K : Kept W m0 m) (hk : k < ops.length) (R : Rec m0 (A.ops + 32 * k) o) (fits : o.Fits P) (kd : o.kind = 5)
    (g : Did W Q A P ops.length k m o) (b : Fails W Q A P ops.length k m0 o) {s : St} (B : Begun A P ops.length k m o s) : Run code W Q (code .nat) s := by
  obtain ⟨F, ax, g0, cx, r11, r12, hm⟩ := B
  have lt := R.lt; have top := E.top; have f4 := F.f4; have f1 := F.f1
  have ar := E.sep _ _ (E.argsro A.args 104 (by omega) (by omega)) (by decide)
  have fine : o.Fine P ↔ 2 ≤ o.d ∧ o.d ≤ 8 ∧ o.bm + (o.k * o.d + 7) / 8 ≤ P.blockLen ∧ o.table P := by
    unfold Op.Fine; rw [kd]; exact ⟨fun h => h.2, fun h => ⟨fits, h⟩⟩
  subst hm
  have mm : o.d * o.k < 256 * 4294967296 := Nat.mul_lt_mul'' lt.2.2.1 lt.2.2.2.2.2.1
  rw [Nat.mul_comm o.k] at fine
  have g0' : s.g 0 = o.k := g0
  have mm' : o.d * s.g 0 < 256 * 4294967296 := by rw [g0]; exact mm
  have d1 := fld E K hk F R.d (by decide) rfl; have d2 := argf E K F E.args.2.2.2.2.2.2.2.2 (by decide) rfl; have d3 := fld E K hk F R.p (by decide) rfl
  have rk : ¬ A.rank = 0 → ∃ t, P.ranks = some t ∧ (∀ a w, A.rank ≤ a → a + w ≤ A.rank + 320 → W.ro a w) ∧ A.rank + 320 < 281474976710656 := fun h => by
    cases e : P.ranks with
    | none => exact absurd (E.none.mp e) h
    | some t => exact ⟨t, rfl, (E.some t e).1, (E.sep _ _ ((E.some t e).1 A.rank 320 (by omega) (by omega)) (by decide)).2.2⟩
  uc; xr d1.1; rw [d1.2]
  x1; x1; xj h1
  · exact b (by rw [fine]; omega) _ ⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩ K
  have d2' : 2 ≤ o.d ∧ o.d ≤ 8 := by omega
  x1; x1; x1; x1; x1; xj h2
  · exact b (by rw [fine]; rw [g0'] at h2; omega) _ ⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩ K
  rw [g0'] at h2
  x1; xr d2.1; rw [d2.2]
  xj h3
  · refine b (fun f => ?_) _ ⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩ K
    have := (fine.mp f).2.2.2.1; rw [E.none.mpr h3] at this; exact absurd this (by decide)
  obtain ⟨t, ht, ro, rt⟩ := rk h3
  have p8 : 2 ^ o.d ≤ 256 := show 2 ^ o.d ≤ 2 ^ 8 from Nat.pow_le_pow_right (by decide) d2'.2
  xr d3.1; rw [d3.2]
  x1; x1; x1
  rw [Nat.mod_eq_of_lt (show o.d < 64 by omega), Nat.one_mul, Nat.mod_eq_of_lt (show 2 ^ o.d < 18446744073709551616 by omega)]
  x1; x1
  xj h4
  · exact b (by rw [fine]; unfold Op.table; omega) _ ⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩ K
  have tab : o.table P := ⟨by rw [ht]; rfl, by omega⟩
  have g := g (fine.mpr ⟨d2'.1, d2'.2, by omega, tab⟩)
  have g1 : Goes W Q A P ops.length k (put s.m (o.at A) o.k (vnat P o (tabOf A o m0))) := g _ fun _ j _ => by
    rw [vnat, value_eq E tab code_lt]; simp only [Op.val, kd]
  x1; x1; xj h5
  · refine natd8_ok E K fits h5 (by rw [h5] at h2; omega) ro rt (by rw [h5] at h4; omega) g1 _ (c := 0) rfl ⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩ ax ?_ ?_ rfl put_nil.symm
    · dsimp only; omega
    · dsimp only; omega
  have d7 : o.d ≤ 7 := by omega
  have H : Nat' W A P ops m0 s.m o := ⟨E, K, fits, by omega, d2'.1, d7, by rw [Nat.mul_comm]; omega⟩
  have val : ∀ c, A.rank + o.p + c < A.rank + 320 → s.m (A.rank + o.p + c) = tabOf A o m0 c := fun c h =>
    E.byte K (ro (A.rank + o.p + c) 1 (by omega) (by omega)) (j := 0) (by decide)
  have nr := N.ro o.d (by omega); have ns := E.sep _ _ nr (by decide)
  have nv : ∀ q i, q < 4 → i < 16 → s.m (W.glob 1 + o.d * 64 + 16 * q + i) = natTab o.d q i := fun q i hq hi => by
    rw [← N.val o.d q i d2'.1 (by omega) hq hi, Nat.add_assoc _ (16 * q)]; exact E.byte K nr (by omega)
  /- What the state has to be when a loop begins. -/
  have mk : ∀ u : St, Fixed A P ops.length k u → u.ax = s.ax → u.cx = s.cx + s.r12 → u.g 0 = s.g 0 → u.r13 = o.d → u.di = o.d * 2 → u.r14 = s.r11 - s.r12 → u.m = s.m → Rows o.d u.v → Table o.d (tabOf A o m0) u.v →
      Nt A P ops.length k s.m o (tabOf A o m0) 0 u := fun u F e1 e2 e3 e4 e5 e6 e7 r T =>
    ⟨F, by omega, by rw [Nat.zero_mul]; omega, by omega, e4, by omega, by rw [Nat.zero_mul]; omega, r, T, by rw [e7]; exact put_nil.symm⟩
  have v2 : ∀ j, j < 16 → s.m (A.rank + o.p + j) = tabOf A o m0 j := fun j hj => val _ (by omega)
  have v3 : ∀ j, j < 16 → s.m (A.rank + o.p + 16 + j) = tabOf A o m0 (16 + j) := fun j hj => by rw [Nat.add_assoc _ 16]; exact val _ (by omega)
  have v4 : ∀ j, j < 16 → s.m (A.rank + o.p + 16 + 16 + j) = tabOf A o m0 (32 + j) := fun j hj => by rw [show A.rank + o.p + 16 + 16 + j = A.rank + o.p + (32 + j) by omega]; exact val _ (by omega)
  have v5 : ∀ j, j < 16 → s.m (A.rank + o.p + 16 + 16 + 16 + j) = tabOf A o m0 (48 + j) := fun j hj => by rw [show A.rank + o.p + 16 + 16 + 16 + j = A.rank + o.p + (48 + j) by omega]; exact val _ (by omega)
  x1; x1
  xo (Or.inr (Or.inr nr))
  xo (Or.inr (Or.inr (ro (A.rank + o.p) 64 (by omega) (by omega))))
  have rows : ∀ V : Fin 26 → Nat → Byte, V 21 = (fun j => s.m (W.glob 1 + o.d * 64 + j)) → V 22 = (fun j => s.m (W.glob 1 + o.d * 64 + 16 + j)) → V 23 = (fun j => s.m (W.glob 1 + o.d * 64 + 16 + 16 + j)) →
      V 7 = (fun j => s.m (W.glob 1 + o.d * 64 + 16 + 16 + 16 + j)) → Rows o.d V := fun V e1 e2 e3 e4 =>
    ⟨fun i h => by rw [e1]; exact nv 0 i (by decide) h, fun i h => by rw [e2]; exact nv 1 i (by decide) h, fun i h => by rw [e3]; exact nv 2 i (by decide) h, fun i h => by rw [e4]; exact nv 3 i (by decide) h⟩
  x1; x1; xj c
  · refine natloop_ok H g1 (L := .natloop4) (z := 8) (by have e : o.d = 2 ∨ o.d = 3 ∨ o.d = 4 := by omega
                                                         rcases e with e | e | e <;> (rw [e]; rfl)) (.inr ⟨rfl, rfl, by omega⟩) _ rfl (mk _ ⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩ rfl rfl rfl rfl rfl rfl rfl ?_ ?_)
    · exact rows _ rfl rfl rfl rfl
    · exact ⟨v2, v3, v4, v5, fun h => by omega⟩
  x1; xj c
  · refine natloop_ok H g1 (L := .natloop5) (z := 16) (by rw [c]; rfl) (.inl ⟨rfl, rfl⟩) _ rfl (mk _ ⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩ rfl rfl rfl rfl rfl rfl rfl ?_ ?_)
    · exact rows _ rfl rfl rfl rfl
    · exact ⟨v2, v3, v4, v5, fun h => by omega⟩
  x1; xj c
  · refine natloop_ok H g1 (L := .natloop6) (z := 16) (by rw [c]; rfl) (.inl ⟨rfl, rfl⟩) _ rfl (mk _ ⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩ rfl rfl rfl rfl rfl rfl rfl ?_ ?_)
    · exact rows _ rfl rfl rfl rfl
    · exact ⟨v2, v3, v4, v5, fun h => by omega⟩
  have e7 : o.d = 7 := by omega
  have q7 : 2 ^ o.d = 128 := by rw [e7]
  xo (Or.inr (Or.inr (ro (A.rank + o.p + 64) 64 (by omega) (by omega))))
  x1
  have w : ∀ a j, j < 16 → a ≤ 48 → s.m (A.rank + o.p + 64 + a + j) = tabOf A o m0 (64 + a + j) := fun a j hj ha => by
    rw [show A.rank + o.p + 64 + a + j = A.rank + o.p + (64 + a + j) by omega]; exact val _ (by omega)
  refine .jmp (natloop_ok H g1 (L := .natloop7) (z := 16) (by rw [e7]; rfl) (.inl ⟨rfl, rfl⟩) _ rfl (mk _ ⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩ rfl rfl rfl rfl rfl rfl rfl ?_ ?_))
  · exact rows _ rfl rfl rfl rfl
  · exact ⟨v2, v3, v4, v5, fun _ => ⟨fun _ => rfl, fun j hj => w 0 j hj (by decide), fun j hj => w 16 j hj (by decide), fun j hj => w 32 j hj (by decide), fun j hj => w 48 j hj (by decide)⟩⟩
end Minlz.Huffman.ARM64
