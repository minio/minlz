import Minlz.Huffman.AMD64.VertPack
import Minlz.Huffman.AMD64.Exact
/-! The Huffman encoder: how `packAVX2Asm` puts 16 or 32 codes together that follow each other. It adds neighbours, three times, as numbers of 2, 4 and
8 codes, and then moves the bytes that are used together. -/
namespace Minlz.Huffman.AMD64.Pack
open Minlz.Asm
variable {d z : Nat} {c : Nat → Byte}
/-- The five rows of the table for `d` bits, each of 32 bytes. -/
def natTab (d r j : Nat) : Byte := match r with
  | 0 => if j % 2 = 0 then 1 else BitVec.ofNat 8 (2 ^ d)
  | 1 => lanes 2 (fun i => if i % 2 = 0 then 1 else 2 ^ (2 * d)) j
  | 2 => lanes 8 (fun _ => 2 ^ (4 * d) - 1) j
  | 3 => lanes 8 (fun _ => 2 ^ 64 - 2 ^ (4 * d)) j
  | _ => if j % 16 < d then BitVec.ofNat 8 (j % 16) else if j % 16 < 2 * d then BitVec.ofNat 8 (8 + (j % 16 - d)) else 128
theorem natTab_low : ∀ d, d < 8 → 2 ≤ d → ∀ j, j < 32 → ∀ t, t < 8 → bt (natTab d 2 j) t = (if 8 * (j % 8) + t < 4 * d then 1 else 0) ∧ bt (natTab d 3 j) t = if 8 * (j % 8) + t < 4 * d then 0 else 1 := by decide +kernel
/-- 2 codes, and 4. -/
theorem two_ok (h2 : 2 ≤ d) (h7 : d ≤ 7) {x y A : Nat → Byte} (hx : ∀ j, j < z → x j = natTab d 0 j) (hy : ∀ j, j < z → y j = c j) (hc : ∀ j, j < z → (c j).toNat < 2 ^ d)
    (hA : ∀ j, j < z → A j = Yf.op x y .mad1 j) {i : Nat} (hi : 2 * i + 2 ≤ z) : lane 2 A i = codes d c (2 * i) 2 := by
  simp only [Yf.op] at hA
  have t0 : natTab d 0 (2 * i) = 1 := ite_eq_left (by omega)
  have t1 : natTab d 0 (2 * i + 1) = BitVec.ofNat 8 (2 ^ d) := ite_eq_right (by omega)
  rw [lane_of hA hi, hx _ (by omega), hx _ (by omega), hy _ (by omega), hy _ (by omega), t0, t1]
  have a := hc (2 * i) (by omega); have b := hc (2 * i + 1) (by omega)
  simp only [codes, sat16, sgn]
  obtain rfl | rfl | rfl | rfl | rfl | rfl : d = 2 ∨ d = 3 ∨ d = 4 ∨ d = 5 ∨ d = 6 ∨ d = 7 := by omega
  all_goals
    simp only [Nat.reducePow, Nat.reduceMul, Nat.reduceSub, BitVec.toNat_ofNat, Nat.reduceMod, show (1 : Byte).toNat = 1 from rfl] at a b ⊢
    rw [ite_eq_left (show (c (2 * i)).toNat < 128 by omega), ite_eq_left (show (c (2 * i + 1)).toNat < 128 by omega), ite_eq_right (by omega), ite_eq_right (by omega)]
    omega
theorem codes_four {a : Nat} : codes d c a 4 = codes d c a 2 + 2 ^ (2 * d) * codes d c (a + 2) 2 := by
  simp only [codes, Nat.two_mul d, Nat.pow_add, Nat.mul_add, Nat.mul_assoc, Nat.mul_zero, Nat.zero_add, show a + 1 + 1 = a + 2 from rfl, show a + 2 + 1 = a + 3 from rfl]; omega
theorem two_lt (h7 : d ≤ 7) {a : Nat} (h0 : (c a).toNat < 2 ^ d) (h1 : (c (a + 1)).toNat < 2 ^ d) : codes d c a 2 < 2 ^ (2 * d) := by
  have := Nat.mul_le_mul_left (2 ^ d) (show (c (a + 1)).toNat + 1 ≤ 2 ^ d from h1)
  simp only [codes, Nat.two_mul d, Nat.pow_add, Nat.mul_add, Nat.mul_zero, Nat.zero_add] at this ⊢; omega
theorem four_ok (h2 : 2 ≤ d) (h7 : d ≤ 7) {A y B : Nat → Byte} (hA : ∀ i, 2 * i + 2 ≤ z → lane 2 A i = codes d c (2 * i) 2) (hc : ∀ j, j < z → (c j).toNat < 2 ^ d) (hy : ∀ j, j < z → y j = natTab d 1 j)
    (hB : ∀ j, j < z → B j = Yf.op A y .mad2 j) {i : Nat} (hi : 4 * i + 4 ≤ z) : lane 4 B i = codes d c (4 * i) 4 ∧ lane 4 B i < 2 ^ (4 * d) := by
  simp only [Yf.op] at hB
  have hy : ∀ j, j < z → y j = lanes 2 (fun i => if i % 2 = 0 then 1 else 2 ^ (2 * d)) j := hy
  rw [lane_of hB hi, hA (2 * i) (by omega), hA (2 * i + 1) (by omega), lane_of (i := 2 * i) hy (by omega), lane_of (i := 2 * i + 1) hy (by omega), codes_four, show 2 * (2 * i) = 4 * i by omega, show 2 * (2 * i + 1) = 4 * i + 2 by omega]
  have a := two_lt h7 (hc (4 * i) (by omega)) (hc (4 * i + 1) (by omega)); have b := two_lt h7 (hc (4 * i + 2) (by omega)) (hc (4 * i + 3) (by omega))
  generalize codes d c (4 * i) 2 = p at *; generalize codes d c (4 * i + 2) 2 = q at *
  simp only [sgn, show 2 * i % 2 = 0 by omega, show (2 * i + 1) % 2 = 1 by omega, ite_true, show ¬ (1 : Nat) = 0 by decide, ite_false]
  obtain rfl | rfl | rfl | rfl | rfl | rfl : d = 2 ∨ d = 3 ∨ d = 4 ∨ d = 5 ∨ d = 6 ∨ d = 7 := by omega
  all_goals
    simp only [Nat.reducePow, Nat.reduceMul, Nat.reduceSub, Nat.reduceMod, Nat.reduceLT, ite_true] at a b ⊢
    rw [ite_eq_left (show p < 32768 by omega), ite_eq_left (show q < 32768 by omega)]
    omega
/-- 8 codes, in the low `d` bytes of 8. -/
theorem eight_ok (h2 : 2 ≤ d) (h7 : d ≤ 7) (z32 : z ≤ 32) {B y2 y3 C F : Nat → Byte} (hB : ∀ i, 4 * i + 4 ≤ z → lane 4 B i = codes d c (4 * i) 4 ∧ lane 4 B i < 2 ^ (4 * d)) (hc : ∀ j, j < z → (c j).toNat < 2 ^ d)
    (hy2 : ∀ j, j < z → y2 j = natTab d 2 j) (hy3 : ∀ j, j < z → y3 j = natTab d 3 j) (hC : ∀ j, j < z → C j = lanes 8 (fun i => lane 8 B i / 2 ^ (32 - 4 * d)) j)
    (hF : ∀ j, j < z → F j = (B j &&& y2 j) ||| (C j &&& y3 j)) {i b : Nat} (hi : 8 * i + 8 ≤ z) (hb : b < d) : F (8 * i + b) = nbyte d c (d * i + b) := by
  refine bt_ext fun t ht => ?_
  have p8 : 8 * b + t < 8 * d := by omega
  obtain ⟨m2, m3⟩ := natTab_low d (by omega) h2 (8 * i + b) (by omega) t ht
  rw [show (8 * i + b) % 8 = b by omega] at m2 m3
  have e1 : (8 * (d * i + b) + t) / d = 8 * i + (8 * b + t) / d := by rw [show 8 * (d * i + b) + t = 8 * b + t + d * (8 * i) by rw [Nat.mul_add, ← Nat.mul_assoc, ← Nat.mul_assoc, Nat.mul_comm d]; omega, Nat.add_mul_div_left _ _ (by omega)]; omega
  have e2 : (8 * (d * i + b) + t) % d = (8 * b + t) % d := by rw [show 8 * (d * i + b) + t = 8 * b + t + d * (8 * i) by rw [Nat.mul_add, ← Nat.mul_assoc, ← Nat.mul_assoc, Nat.mul_comm d]; omega, Nat.add_mul_mod_self_left]
  rw [hF _ (by omega), bt_or, bt_and, bt_and, hy2 _ (by omega), hy3 _ (by omega), m2, m3, nbyte, bt_by ht (by exact bt_lt), e1, e2]
  have bits : ∀ k, k < 2 → ∀ s, s < 4 * d → lane 4 B (2 * i + k) / 2 ^ s % 2 = bt (c (8 * i + 4 * k + s / d)) (s % d) := fun k hk s hs => by
    rw [(hB _ (by omega)).1, codes_bit (fun j hj => hc _ (by omega)) hs, show 4 * (2 * i + k) = 8 * i + 4 * k by omega]
  by_cases q : 8 * b + t < 4 * d
  · simp only [ite_eq_left q, ite_true, show ¬ (0 : Nat) = 1 by decide, ite_false]
    have := bits 0 (by decide) _ q
    rw [bt_lane (by omega), show 4 * (2 * i + 0) + (8 * b + t) / 8 = 8 * i + b by omega, show (8 * b + t) % 8 = t by omega] at this
    rw [this, show 8 * i + 4 * 0 = 8 * i by omega]
    have := bt_lt (b := c (8 * i + (8 * b + t) / d)) (t := (8 * b + t) % d); split <;> omega
  · simp only [ite_eq_right q, ite_true, show ¬ (0 : Nat) = 1 by decide, ite_false]
    have r := bits 1 (by decide) (8 * b + t - 4 * d) (by omega)
    have s1 : 4 + (8 * b + t - 4 * d) / d = (8 * b + t) / d := by
      have := Nat.sub_mul_div (8 * b + t) d 4; rw [Nat.mul_comm d 4] at this; have := (Nat.le_div_iff_mul_le (show 0 < d by omega)).2 (show 4 * d ≤ 8 * b + t by omega); omega
    have s2 : (8 * b + t - 4 * d) % d = (8 * b + t) % d := by have := Nat.sub_mul_mod (x := 8 * b + t) (k := 4) (n := d) (by rw [Nat.mul_comm]; omega); rwa [Nat.mul_comm d 4] at this
    rw [s2, show 8 * i + 4 * 1 + (8 * b + t - 4 * d) / d = 8 * i + (8 * b + t) / d by omega] at r
    rw [← r, hC _ (by omega), lanes, bt, byteOf_bit ht, show (8 * i + b) / 8 = i by omega, show (8 * i + b) % 8 = b by omega, Nat.div_div_eq_div_mul, ← Nat.pow_add, bt_lane (x := B) (by omega), bt_lane (by omega),
      show 8 * i + (32 - 4 * d + (8 * b + t)) / 8 = 4 * (2 * i + 1) + (8 * b + t - 4 * d) / 8 by omega, show (32 - 4 * d + (8 * b + t)) % 8 = (8 * b + t - 4 * d) % 8 by omega]
/-- 16 codes, in the low `2 d` bytes of 16. -/
theorem sixteen_ok (h2 : 2 ≤ d) (h7 : d ≤ 7) (z32 : z ≤ 32) {F y G : Nat → Byte} (hF : ∀ i b, 8 * i + 8 ≤ z → b < d → F (8 * i + b) = nbyte d c (d * i + b)) (hy : ∀ j, j < z → y j = natTab d 4 j)
    (hG : ∀ j, j < z → G j = Yf.op F y .shuf j) {g i : Nat} (hg : 16 * g + 16 ≤ z) (hi : i < 2 * d) : G (16 * g + i) = nbyte d c (2 * d * g + i) := by
  have v := hy (16 * g + i) (by omega)
  unfold natTab at v; try dsimp only at v
  rw [show (16 * g + i) % 16 = i by omega] at v
  rw [hG _ (by omega)]
  by_cases q : i < d
  · rw [ite_eq_left q] at v
    rw [shuf_at v (by omega), ite_eq_left (by omega), show (16 * g + i) / 16 * 16 + i % 16 = 8 * (2 * g) + i by omega, hF _ _ (by omega) q]
    exact congrArg (nbyte d c) (by rw [Nat.mul_comm 2 d, Nat.mul_assoc])
  · rw [ite_eq_right q, ite_eq_left hi] at v
    rw [shuf_at v (by omega), ite_eq_left (by omega), show (16 * g + i) / 16 * 16 + (8 + (i - d)) % 16 = 8 * (2 * g + 1) + (i - d) by omega, hF _ _ (by omega) (by omega)]
    exact congrArg (nbyte d c) (by rw [Nat.mul_add, ← Nat.mul_assoc, Nat.mul_comm d 2]; omega)
/-- 2 codes of 4 bits are a byte. -/
theorem nibbles {A : Nat → Byte} (hA : ∀ i, 2 * i + 2 ≤ z → lane 2 A i = codes 4 c (2 * i) 2) (hc : ∀ j, j < z → (c j).toNat < 2 ^ 4) {i : Nat} (hi : 2 * i + 2 ≤ z) : sat8 (lane 2 A i) = nbyte 4 c i := by
  have l := two_lt (d := 4) (by decide) (hc (2 * i) (by omega)) (hc (2 * i + 1) (by omega))
  rw [show 2 ^ (2 * 4) = 256 from rfl] at l
  rw [sat8, hA _ hi, ite_eq_left (by omega), ite_eq_left l]
  refine bt_ext fun t ht => ?_
  rw [bt, BitVec.toNat_ofNat, Nat.mod_eq_of_lt l, codes_bit (fun j hj => hc _ (by omega)) (by omega), nbyte, bt_by ht (by exact bt_lt), show (8 * i + t) / 4 = 2 * i + t / 4 by omega, show (8 * i + t) % 4 = t % 4 by omega]

/-! ### The code for 16 or 32 codes -/
/-- Where the rows for `d` bits are. -/
def natOff : Nat → Nat | 2 => 53408 | 3 => 53760 | 4 => 53920 | 5 => 54144 | 6 => 54304 | _ => 54528
theorem natOff_le : ∀ d, d < 8 → natOff d + 160 ≤ 54688 := by decide
/-- The table has them. 4 bits need only the first. -/
def NatRows (d : Nat) (t : Nat → Byte) : Prop := ∀ r, r < 5 → (d = 4 → r = 0) → ∀ j, j < 32 → t (natOff d + 32 * r + j) = natTab d r j
def coreI (d z : Nat) (t : X) : List (Ln Lab) :=
  if d = 8 then [] else .i (.avx2 (.bin .mad1 z .x2 .x1 .x2)) ::
  if d = 4 then .i (.avx2 (.bin .pack z .x2 .x2 .x2)) :: if z = 32 then [.i (.avx2 (.perm 8 .x2 .x2))] else []
  else [.i (.avx2 (.binm .mad2 z .x2 .x2 ⟨.di, none, natOff d + 32 * 1, 0, .x1⟩)), .i (.avx2 (.shq z (32 - 4 * d) t .x2)), .i (.avx2 (.binm .and z .x2 .x2 ⟨.di, none, natOff d + 32 * 2, 0, .x1⟩)),
    .i (.avx2 (.binm .and z t t ⟨.di, none, natOff d + 32 * 3, 0, .x1⟩)), .i (.avx2 (.bin .or z .x2 .x2 t)), .i (.avx2 (.binm .shuf z .x2 .x2 ⟨.di, none, natOff d + 32 * 4, 0, .x1⟩))]
/-- What it needs. -/
structure Core (W : World) (d z : Nat) (c : Nat → Byte) (s : St) : Prop where
  hd : 2 ≤ d ∧ d ≤ 7
  hz : z = 32 ∨ z = 16
  ro : ∀ i w, i + w ≤ 54688 → W.ro (s.di + i) w
  top : s.di + 54688 < W64
  rows : NatRows d fun i => s.m (s.di + i)
  x1 : ∀ j, j < z → s.x1 j = natTab d 0 j
  x2 : ∀ j, j < z → s.x2 j = c j
  lt : ∀ j, j < z → (c j).toNat < 2 ^ d
/-- The bytes that are to be stored. -/
def Made (d z : Nat) (c R : Nat → Byte) : Prop := if d = 4 then ∀ i, i < z / 2 → R i = nbyte 4 c i else ∀ g i, 16 * g + 16 ≤ z → i < 2 * d → R (16 * g + i) = nbyte d c (2 * d * g + i)
variable {W : World} {Q : St → Prop} {c' : List (Ln Lab)}
/-- One instruction, of whose result only the lanes are known. -/
theorem bin_ok {f : Yf} {e a b : X} {s : St} (g : ∀ F, (∀ j, j < z → F j = Yf.op (s.getx a) (s.getx b) f j) → Run code W Q c' (s.setx e F)) : Run code W Q (.i (.avx2 (.bin f z e a b)) :: c') s :=
  .i trivial (g _ fun _ hj => ite_eq_left hj)
theorem shq_ok {k : Nat} {e a : X} {s : St} (g : ∀ F, (∀ j, j < z → F j = lanes 8 (fun i => lane 8 (s.getx a) i / 2 ^ k) j) → Run code W Q c' (s.setx e F)) : Run code W Q (.i (.avx2 (.shq z k e a)) :: c') s :=
  .i trivial (g _ fun _ hj => ite_eq_left hj)
theorem row_ok {f : Yf} {e a : X} {o : Nat} {s : St} (ro : W.ro (s.di + o) z) (top : s.di + o < W64) (g : ∀ F, (∀ j, j < z → F j = Yf.op (s.getx a) (fun i => s.m (s.di + (o + i))) f j) → Run code W Q c' (s.setx e F)) :
    Run code W Q (.i (.avx2 (.binm f z e a ⟨.di, none, o, 0, .x1⟩)) :: c') s := by
  have ea : s.ea ⟨.di, none, o, 0, .x1⟩ = s.di + o := by dsimp only [St.ea, St.get, St.idx, Sc.mul]; omega
  refine .i (by dsimp only [ok, Y.ok]; rw [ea]; exact .inr (.inr ro)) ?_
  dsimp only [next, Y.next]; rw [ea]
  refine g _ fun j hj => ?_
  rw [ite_eq_left hj]; simp only [Nat.add_assoc]
theorem core_ok {t : X} (ht : t = .x3 ∨ t = .x0) {s : St} (H : Core W d z c s) (g : ∀ F R, Made d z c R → Run code W Q c' ((s.setx t F).setx .x2 R)) : Run code W Q (coreI d z t ++ c') s := by
  obtain ⟨⟨h2, h7⟩, hz, ro, top, rows, x1, x2, lt⟩ := H
  have z32 : z ≤ 32 := by omega
  have A := fun A hA i hi => two_ok (z := z) (A := A) h2 h7 x1 x2 lt hA (i := i) hi
  unfold coreI; rw [ite_eq_right (by omega)]
  refine .i trivial ?_
  dsimp only [next, Y.next, St.getx, St.setx]
  generalize hA' : (fun j => if j < z then Yf.op s.x1 s.x2 .mad1 j else 0) = X1
  replace A := A X1 (fun j hj => by subst hA'; exact ite_eq_left hj)
  clear hA'
  by_cases d4 : d = 4
  · subst d4
    rw [ite_eq_left rfl]
    have g' : ∀ R, Made 4 z c R → Run code W Q c' (s.setx .x2 R) := fun R h => by
      have := g (s.getx t) R h; rwa [show s.setx t (s.getx t) = s by rcases ht with rfl | rfl <;> rfl] at this
    refine .i trivial ?_
    dsimp only [next, Y.next, St.getx, St.setx]
    rcases hz with rfl | rfl
    · refine .i trivial ?_
      dsimp only [next, Y.next, St.getx, St.setx]
      refine g' _ ?_
      unfold Made; rw [ite_eq_left rfl]; intro i hi; dsimp only
      have hi : i < 16 := hi
      have e : 8 * (8 / 4 ^ (i / 8) % 4) + i % 8 = if i < 8 then i else i + 8 := by
        obtain q | q : i / 8 = 0 ∨ i / 8 = 1 := by omega
        all_goals rw [q]; split <;> omega
      rw [e, ite_eq_left (by split <;> omega)]; dsimp only [Yf.op]
      rw [ite_eq_left (by split <;> omega), show (if i < 8 then i else i + 8) / 16 * 8 + (if i < 8 then i else i + 8) % 8 = i by split <;> omega]
      exact nibbles A lt (by omega)
    · refine g' _ ?_
      unfold Made; rw [ite_eq_left rfl]; intro i hi; dsimp only
      have hi : i < 8 := hi
      rw [ite_eq_left (by omega)]; dsimp only [Yf.op]
      rw [ite_eq_left (by omega), show i / 16 * 8 + i % 8 = i by omega]
      exact nibbles A lt (by omega)
  · rw [ite_eq_right d4]
    have le := natOff_le d (by omega)
    have rw' := fun r hr j hj => rows r hr (fun e => absurd e d4) j hj
    have rd : ∀ r, r < 5 → W.ro (s.di + (natOff d + 32 * r)) z := fun r hr => ro _ _ (by omega)
    have tp : ∀ r, r < 5 → s.di + (natOff d + 32 * r) < W64 := fun r hr => by omega
    rcases ht with rfl | rfl
    all_goals
      refine row_ok (rd 1 (by decide)) (tp 1 (by decide)) fun B hB => ?_
      have hB := fun i hi => four_ok (z := z) (B := B) h2 h7 A lt (fun j hj => rw' 1 (by decide) j (by omega)) hB (i := i) hi
      refine shq_ok fun C hC => ?_
      refine row_ok (rd 2 (by decide)) (tp 2 (by decide)) fun D hD => ?_
      refine row_ok (rd 3 (by decide)) (tp 3 (by decide)) fun E hE => ?_
      refine bin_ok fun F hF => ?_
      refine row_ok (rd 4 (by decide)) (tp 4 (by decide)) fun G hG => ?_
      refine g E G ?_
      unfold Made; rw [ite_eq_right d4]
      intro g i hg hi
      refine sixteen_ok h2 h7 z32 (fun i b hi hb => ?_) (fun j hj => rw' 4 (by decide) j (by omega)) hG hg hi
      refine eight_ok h2 h7 z32 hB lt (fun j hj => rw' 2 (by decide) j (by omega)) (fun j hj => rw' 3 (by decide) j (by omega)) hC (fun j hj => ?_) hi hb
      have a : F j = D j ||| E j := hF j hj
      have b : D j = B j &&& s.m (s.di + (natOff d + 32 * 2 + j)) := hD j hj
      have e : E j = C j &&& s.m (s.di + (natOff d + 32 * 3 + j)) := hE j hj
      exact a.trans (by rw [b, e])
end Minlz.Huffman.AMD64.Pack
