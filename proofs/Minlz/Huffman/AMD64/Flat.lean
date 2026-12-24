import Minlz.Huffman.AMD64.Merged
import Minlz.Huffman.AMD64.Numbered
/-! The Huffman decoder on amd64: what the loops for flat codes share. -/
namespace Minlz.Huffman.AMD64
open Minlz.Asm
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {P : Prog} {ops : List Op} {m0 m : Nat → Byte} {Q : St → Prop} {code : Lab → List (Ln Lab)} {c' : List (Ln Lab)} {s : St} {V : Nat → Nat → Byte} {T : Nat → Byte}

/-! ### Instructions -/
def bl (z d m a b : Nat) : Ln Lab := .i (.avx2 (.blend z (yx d) (yx m) (yx a) (yx b)))
def ldv (z d D : Nat) : Ln Lab := if z = 32 then .i (.ldy (yx d) ⟨.si, none, D, 0, .x1⟩) else .i (.ldz (yx d) ⟨.si, none, D, 0, .x1⟩)
def stv (z D : Nat) : Ln Lab := if z = 32 then .i (.sty ⟨.dx, none, D, 0, .x1⟩ .x0) else .i (.avx2 (.sto 16 ⟨.dx, none, D, 0, .x1⟩ .x0))
theorem bl_ok {z d x a b : Nat} (hd : d < 32) (hx : x < 32) (ha : a < 32) (hb : b < 32) (g : Run code W Q c' (vst s (upd V d fun j => if j < z then (if (V x j).toNat < 128 then V a j else V b j) else 0) m)) :
    Run code W Q (bl z d x a b :: c') (vst s V m) := by
  refine .i trivial ?_
  dsimp only [next, Y.next]; rw [vst_get ha, vst_get hb, vst_get hx, vst_set hd]; exact g
theorem ldv_ok {z d D : Nat} (hz : z = 32 ∨ z = 16) (hd : d < 32) (ro : W.ro (s.si + D) z) (lt : s.si + D < 18446744073709551616)
    (g : ∀ f, (∀ j, j < z → f j = m (s.si + D + j)) → Run code W Q c' (vst s (upd V d f) m)) : Run code W Q (ldv z d D :: c') (vst s V m) := by
  rcases hz with rfl | rfl <;> refine .i ?_ ?_ <;> first
    | (dsimp only [ok, Rd, St.get, St.idx, Sc.mul, St.ea]; nw; exact .inr (.inr ro))
    | (dsimp only [next]; rw [vst_set hd]; refine g _ fun j hj => ?_; try rw [ite_eq_left hj]
       dsimp only [St.get, St.idx, Sc.mul, St.ea]; nw)
theorem stv_ok {z D : Nat} (hz : z = 32 ∨ z = 16) (wr : Wr W (s.dx + D) z) (lt : s.dx + D < 18446744073709551616)
    (g : Run code W Q c' (vst s V (put m (s.dx + D) z (V 0)))) : Run code W Q (stv z D :: c') (vst s V m) := by
  rcases hz with rfl | rfl
  · yo wr
    exact g
  · yo wr
    exact g

/-! ### Shifts of 2 bytes at a time -/
/-- The selector for bit `7 - k` of the codes. -/
theorem sel_bit {x : Nat → Byte} {k j : Nat} (hk : k ≤ 7) : (lanes 2 (fun i => lane 2 x i * 2 ^ k) j).toNat < 128 ↔ (x j).toNat / 2 ^ (7 - k) % 2 = 0 := by
  rw [top_bit, shl_bit hk (by decide), get_bit, decide_eq_false_iff_not]; omega

/-! ### The lookup -/
/-- How many registers, from the first one on, the code for `d` bits may change. -/
def tmp (d : Nat) : Nat := if d < 5 then 2 else 2 * d - 6
/-- The first register with a part of the table. -/
def tab (d : Nat) : Nat := 16 - 2 ^ (d - 4)
/-- For the codes in register 0 their values. -/
def lookI (d z : Nat) : List (Ln Lab) := match d with
  | 5 => [shi true z 3 1 0, bin .shuf z 2 14 0, bin .shuf z 3 15 0, bl z 0 1 2 3]
  | 6 => [shi true z 3 1 0, shi true z 2 2 0, bin .shuf z 3 12 0, bin .shuf z 4 13 0, bl z 3 1 3 4, bin .shuf z 4 14 0, bin .shuf z 5 15 0, bl z 4 1 4 5, bl z 0 2 3 4]
  | 7 => [shi true z 3 1 0, shi true z 2 2 0, shi true z 1 3 0, bin .shuf z 4 8 0, bin .shuf z 5 9 0, bl z 4 1 4 5, bin .shuf z 5 10 0, bin .shuf z 6 11 0, bl z 5 1 5 6, bl z 4 2 4 5,
    bin .shuf z 5 12 0, bin .shuf z 6 13 0, bl z 5 1 5 6, bin .shuf z 6 14 0, bin .shuf z 7 15 0, bl z 6 1 6 7, bl z 5 2 5 6, bl z 0 3 4 5]
  | _ => [bin .shuf z 0 15 0]
/-- The values are in these registers, 16 in both halves of each. -/
def Table (d : Nat) (T : Nat → Byte) (V : Nat → Nat → Byte) : Prop := ∀ q, q < 2 ^ (d - 4) → ∀ j, j < 32 → V (tab d + q) j = T (16 * q + j % 16)
theorem shuf_tab {x y : Nat → Byte} {q j z : Nat} (hx : ∀ j, j < 32 → x j = T (16 * q + j % 16)) (hj : j < z) (hz : z ≤ 32) (h : (y j).toNat < 128) :
    (if j < z then Yf.op x y .shuf j else 0) = T (16 * q + (y j).toNat % 16) := by
  rw [ite_eq_left hj]; simp only [Yf.op, h, ite_true]; rw [hx _ (by omega)]; exact congrArg T (by omega)
theorem look_ok {d z : Nat} (d2 : 2 ≤ d) (d7 : d ≤ 7) (hz : z ≤ 32) (H : Table d T V) (hc : ∀ j, j < z → (V 0 j).toNat < 2 ^ d)
    (g : ∀ V', (∀ i, tmp d ≤ i → V' i = V i) → (∀ j, j < z → V' 0 j = T (V 0 j).toNat) → Run code W Q c' (vst s V' m)) : Run code W Q (lookI d z ++ c') (vst s V m) := by
  obtain rfl | rfl | rfl | rfl | rfl | rfl : d = 2 ∨ d = 3 ∨ d = 4 ∨ d = 5 ∨ d = 6 ∨ d = 7 := by omega
  all_goals simp only [lookI, List.cons_append, List.nil_append]
  iterate 3
    · have t0 : ∀ j, j < 32 → V 15 j = T (16 * 0 + j % 16) := H 0 (by decide)
      refine bin_ok (by decide) (by decide) (by decide) (g _ (fun i hi => upd_ne (Nat.ne_of_gt (Nat.lt_of_lt_of_le (by decide) hi))) fun j hj => ?_)
      have := hc j hj
      rw [upd_eq, shuf_tab t0 hj hz (by omega)]
      exact congrArg T (by omega)
  · have t0 : ∀ j, j < 32 → V 14 j = T (16 * 0 + j % 16) := H 0 (by decide); have t1 : ∀ j, j < 32 → V 15 j = T (16 * 1 + j % 16) := H 1 (by decide)
    refine shi_ok (by decide) (by decide) (bin_ok (by decide) (by decide) (by decide) (bin_ok (by decide) (by decide) (by decide) (bl_ok (by decide) (by decide) (by decide) (by decide) (g _ (fun i hi => ?_) fun j hj => ?_))))
    · replace hi : 4 ≤ i := hi
      simp only [upd, show i ≠ 0 by omega, show i ≠ 1 by omega, show i ≠ 2 by omega, show i ≠ 3 by omega, ite_false]
    · have c := hc j hj
      rw [upd_eq, ite_eq_left hj]
      simp (decide := true) only [upd, ite_false, ite_true]
      simp only [shuf_tab t0 hj hz (show (V 0 j).toNat < 128 by omega), shuf_tab t1 hj hz (show (V 0 j).toNat < 128 by omega)]
      simp only [ite_eq_left hj, sel_bit (show 1 ≤ 7 by decide), sel_bit (show 2 ≤ 7 by decide), sel_bit (show 3 ≤ 7 by decide)]
      split <;> exact congrArg T (by omega)
  · have t0 : ∀ j, j < 32 → V 12 j = T (16 * 0 + j % 16) := H 0 (by decide); have t1 : ∀ j, j < 32 → V 13 j = T (16 * 1 + j % 16) := H 1 (by decide)
    have t2 : ∀ j, j < 32 → V 14 j = T (16 * 2 + j % 16) := H 2 (by decide); have t3 : ∀ j, j < 32 → V 15 j = T (16 * 3 + j % 16) := H 3 (by decide)
    iterate 2 refine shi_ok (by decide) (by decide) ?_
    iterate 2 refine bin_ok (by decide) (by decide) (by decide) ?_
    refine bl_ok (by decide) (by decide) (by decide) (by decide) ?_
    iterate 2 refine bin_ok (by decide) (by decide) (by decide) ?_
    iterate 2 refine bl_ok (by decide) (by decide) (by decide) (by decide) ?_
    refine g _ (fun i hi => ?_) fun j hj => ?_
    · replace hi : 6 ≤ i := hi
      simp only [upd, show i ≠ 0 by omega, show i ≠ 1 by omega, show i ≠ 2 by omega, show i ≠ 3 by omega, show i ≠ 4 by omega, show i ≠ 5 by omega, ite_false]
    · have c := hc j hj; have c7 : (V 0 j).toNat < 128 := by omega
      rw [upd_eq, ite_eq_left hj]
      simp (decide := true) only [upd, ite_false, ite_true]
      simp only [shuf_tab t0 hj hz c7, shuf_tab t1 hj hz c7, shuf_tab t2 hj hz c7, shuf_tab t3 hj hz c7]
      simp only [ite_eq_left hj, sel_bit (show 1 ≤ 7 by decide), sel_bit (show 2 ≤ 7 by decide), sel_bit (show 3 ≤ 7 by decide)]
      split <;> split <;> exact congrArg T (by omega)
  · have t0 : ∀ j, j < 32 → V 8 j = T (16 * 0 + j % 16) := H 0 (by decide); have t1 : ∀ j, j < 32 → V 9 j = T (16 * 1 + j % 16) := H 1 (by decide)
    have t2 : ∀ j, j < 32 → V 10 j = T (16 * 2 + j % 16) := H 2 (by decide); have t3 : ∀ j, j < 32 → V 11 j = T (16 * 3 + j % 16) := H 3 (by decide)
    have t4 : ∀ j, j < 32 → V 12 j = T (16 * 4 + j % 16) := H 4 (by decide); have t5 : ∀ j, j < 32 → V 13 j = T (16 * 5 + j % 16) := H 5 (by decide)
    have t6 : ∀ j, j < 32 → V 14 j = T (16 * 6 + j % 16) := H 6 (by decide); have t7 : ∀ j, j < 32 → V 15 j = T (16 * 7 + j % 16) := H 7 (by decide)
    iterate 3 refine shi_ok (by decide) (by decide) ?_
    iterate 2 refine bin_ok (by decide) (by decide) (by decide) ?_
    refine bl_ok (by decide) (by decide) (by decide) (by decide) ?_
    iterate 2 refine bin_ok (by decide) (by decide) (by decide) ?_
    iterate 2 refine bl_ok (by decide) (by decide) (by decide) (by decide) ?_
    iterate 2 refine bin_ok (by decide) (by decide) (by decide) ?_
    refine bl_ok (by decide) (by decide) (by decide) (by decide) ?_
    iterate 2 refine bin_ok (by decide) (by decide) (by decide) ?_
    iterate 3 refine bl_ok (by decide) (by decide) (by decide) (by decide) ?_
    refine g _ (fun i hi => ?_) fun j hj => ?_
    · replace hi : 8 ≤ i := hi
      simp only [upd, show i ≠ 0 by omega, show i ≠ 1 by omega, show i ≠ 2 by omega, show i ≠ 3 by omega, show i ≠ 4 by omega, show i ≠ 5 by omega, show i ≠ 6 by omega, show i ≠ 7 by omega, ite_false]
    · have c := hc j hj; have c7 : (V 0 j).toNat < 128 := by omega
      rw [upd_eq, ite_eq_left hj]
      simp (decide := true) only [upd, ite_false, ite_true]
      simp only [shuf_tab t0 hj hz c7, shuf_tab t1 hj hz c7, shuf_tab t2 hj hz c7, shuf_tab t3 hj hz c7, shuf_tab t4 hj hz c7, shuf_tab t5 hj hz c7, shuf_tab t6 hj hz c7, shuf_tab t7 hj hz c7]
      simp only [ite_eq_left hj, sel_bit (show 1 ≤ 7 by decide), sel_bit (show 2 ≤ 7 by decide), sel_bit (show 3 ≤ 7 by decide)]
      split <;> split <;> split <;> exact congrArg T (by omega)

/-! ### Before the loops -/
/-- One jump for each number of bits. -/
def dispI (f : Nat → Lab) (l : List Nat) : List (Ln Lab) := l.flatMap fun d => [.i (.cmp .d .r11 (.i d)), .jcc .e (f d)]
theorem disp_ok {f : Nat → Lab} : ∀ (l : List Nat) {s : St}, s.r11 < 256 → (∀ d, d ∈ l → d < 256) → (∀ d, d ∈ l → s.r11 = d → ∀ z cf lf, Run code W Q (code (f d)) { s with zf := z, cf := cf, lf := lf }) →
    ((∀ d, d ∈ l → s.r11 ≠ d) → ∀ z cf lf, Run code W Q c' { s with zf := z, cf := cf, lf := lf }) → Run code W Q (dispI f l ++ c') s
  | [], s, _, _, _, h => h (fun _ h => by cases h) s.zf s.cf s.lf
  | d :: l, s, lt, sm, g, h => by
    have := sm d (List.mem_cons_self ..)
    unfold dispI; simp only [List.flatMap_cons, List.cons_append, List.nil_append, List.append_assoc]
    x1; xj c
    · exact g d (List.mem_cons_self ..) c _ _ _
    · refine disp_ok l (by exact lt) (fun x hx => sm x (List.mem_cons_of_mem _ hx)) (fun x hx => g x (List.mem_cons_of_mem _ hx)) fun hn => h fun x hx => ?_
      rcases List.mem_cons.mp hx with rfl | hx
      · exact c
      · exact hn x hx
end Minlz.Huffman.AMD64
