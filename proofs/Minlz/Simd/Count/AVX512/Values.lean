import Minlz.Simd.Count.Begin
import Minlz.Simd.Count.AVX512.Loop
/-! What the AVX-512 functions that count know of the vectors, the masks and one count after `i` rows, for each kind of stream, and what a row does to it. The
functions that take a chunk's record and the older ones do the same with other registers, and some of it in another order. -/
namespace Minlz.Simd.Count.AVX512
open Minlz.Asm Minlz.Simd
open _root_.Minlz.AMD64 (el els el_els el_vec bin shi sadbw)
open _root_.Minlz.Simd.Count.AMD64 (escBits escBits_ok)
set_option linter.unusedSimpArgs false
variable {Lab : Type} {co : Lab → List (Ln Lab)} {W : World} {Q : St → Prop} {n i : Nat} {f F : Nat → Byte} {s u : St} {c' : List (Ln Lab)}

/-- What a row leaves alone, besides the vectors: all registers but `l`. -/
structure Kept (l : List R) (u t : St) : Prop where
  r : ∀ r, r ∉ l → t.get r = u.get r
  m : t.m = u.m
  rt : t.rt = u.rt
macro "kept" : tactic => `(tactic| exact ⟨fun r h => by cases r <;> first | rfl | exact absurd (by decide) h, rfl, rfl⟩)
/-! ### Bytes -/
def Const (x : BitVec 512) (b : Nat) : Prop := ∀ j, j < 64 → (el 8 x j).toNat = b
theorem and_const {x y : BitVec 512} {b k : Nat} (h : Const y b) (hb : b = 2 ^ k - 1) (hk : k ≤ 8) {j : Nat} (hj : j < 64) : (el 8 (bin .andd 512 x y) j).toNat = (el 8 x j).toNat % 2 ^ k := by
  rw [andd_at hj, show el 8 y j = BitVec.ofNat 8 b from BitVec.eq_of_toNat_eq (by rw [h j hj, BitVec.toNat_ofNat]; have := (el 8 y j).isLt; rw [h j hj] at this; omega)]; exact and_low hb hk
/-- Bits 7 and 2 of a token, from its value and a number whose low 3 bits are the token's high ones. -/
theorem esc_bits {a x : Byte} (h : a.toNat % 8 = x.toNat / 32) : (a &&& x &&& 4#8).toNat = escBits x.toNat := by
  have e : a &&& x &&& 4#8 = (a &&& 7#8) &&& x &&& 4#8 := by
    apply BitVec.eq_of_getLsbD_eq; intro i hi
    have b : ∀ i : Fin 8, (4#8).getLsbD i = ((7#8).getLsbD i && (4#8).getLsbD i) := by decide
    have b := b ⟨i, hi⟩; dsimp only at b
    simp only [BitVec.getLsbD_and]
    rw [b]; cases a.getLsbD i <;> cases x.getLsbD i <;> cases (7#8).getLsbD i <;> cases (4#8).getLsbD i <;> rfl
  have q : a &&& 7#8 = BitVec.ofNat 8 (x.toNat / 32) := by
    apply BitVec.eq_of_toNat_eq
    rw [show (7#8) = BitVec.ofNat 8 7 from rfl, and_low (n := 3) rfl (by decide), BitVec.toNat_ofNat]
    have := x.isLt; omega
  rw [e, q]; clear q e h; revert x; decide +kernel

theorem gtu_bit {x y : BitVec 512} {b : Nat} (h : Const y b) {j : Nat} (hj : j < 64) : (AMD64.cmpb .gtu (BitVec.allOnes 64) x y).getLsbD j = false ↔ (el 8 x j).toNat ≤ b := by
  rw [cmp_bit hj, BitVec.getLsbD_allOnes, decide_eq_true hj, Bool.and_true, AMD64.Cmp.op, h j hj, decide_eq_false_iff_not]; omega
/-- Whether a byte in the stream is 0. -/
theorem zero_bit {x : BitVec 512} {k : BitVec 64} (hx : ∀ j, j < 64 → el 8 x j = ext f n (64 * i + j)) (hk : ∀ j, j < 64 → k.getLsbD j = decide (64 * i + j < n)) {j : Nat} (hj : j < 64) :
    (AMD64.cmpb .testnm k x x).getLsbD j = false ↔ (64 * i + j < n → 1 ≤ (ext f n (64 * i + j)).toNat) := by
  rw [cmp_bit hj, hx j hj, hk j hj, AMD64.Cmp.op, BitVec.and_self]
  generalize ext f n (64 * i + j) = b
  by_cases q : 64 * i + j < n
  · rw [decide_eq_true q, Bool.and_true]
    have : (b == 0) = false ↔ 1 ≤ b.toNat := by revert b; decide +kernel
    exact this.trans ⟨fun h _ => h, fun h => h q⟩
  · rw [decide_eq_false q, Bool.and_false]; exact ⟨fun _ h => absurd h q, fun _ => rfl⟩
/-- The bytes of the stream are from 1 to `h`. -/
def In (f : Nat → Byte) (n h k : Nat) : Prop := (ext f n k).toNat ≤ h ∧ (k < n → 1 ≤ (ext f n k).toNat)
theorem in_step {b a c : BitVec 64} {h : Nat} {x : BitVec 512} {k : BitVec 64} (H : Clean (In f n h) b i) (hx : ∀ j, j < 64 → el 8 x j = ext f n (64 * i + j)) (hk : ∀ j, j < 64 → k.getLsbD j = decide (64 * i + j < n))
    (ha : ∀ j, j < 64 → (a.getLsbD j = false ↔ (el 8 x j).toNat ≤ h)) (hc : c = AMD64.cmpb .testnm k x x) : Clean (In f n h) (b ||| a ||| c) (i + 1) := by
  rw [BitVec.or_assoc]
  refine H.step fun j hj => ?_
  rw [BitVec.getLsbD_or, Bool.or_eq_false_iff, hc, ha j hj, zero_bit hx hk hj, hx j hj]; exact Iff.rfl
/-- A compare of the stream's bytes only: the others are 0, and so not too large. -/
theorem gtu_mask {x y : BitVec 512} {h : Nat} {k : BitVec 64} (hy : Const y h) (hx : ∀ j, j < 64 → el 8 x j = ext f n (64 * i + j)) (hk : ∀ j, j < 64 → k.getLsbD j = decide (64 * i + j < n)) {j : Nat} (hj : j < 64) :
    (AMD64.cmpb .gtu k x y).getLsbD j = false ↔ (el 8 x j).toNat ≤ h := by
  rw [cmp_bit hj, hk j hj, AMD64.Cmp.op, hy j hj]
  by_cases q : 64 * i + j < n
  · rw [decide_eq_true q, Bool.and_true, decide_eq_false_iff_not]; omega
  · rw [decide_eq_false q, Bool.and_false, hx j hj, ext, ite_eq_right q]; exact ⟨fun _ => Nat.zero_le _, fun _ => rfl⟩

/-! ### Tokens -/
/-- `q`, `l`, `p` and `e` have the masks for the length code, the literals, the repeats and the escapes. -/
structure TokV (q l p e : Fin 32) (F : Nat → Byte) (i : Nat) (z : Zs) : Prop where
  z0 : z.z 0 = 0
  q : Const (z.z q) 63
  l : Const (z.z l) 2
  p : Const (z.z p) 1
  e : Const (z.z e) 4
  c9 : Const (z.z 9) 135
  k1 : Clean (fun k => (F k).toNat ≤ 135) (z.k 1) i
  z1 : quads (z.z 1) = total (· / 4) F (64 * i)
  z2 : quads (z.z 2) = total (· / 2 % 2 * 2) F (64 * i)
  z3 : quads (z.z 3) = total (· % 2) F (64 * i)
  z4 : quads (z.z 4) = total escBits F (64 * i)
def tokI (q l p e : Fin 32) : List (Ln Lab) := [.i (.avx (.cmp .gtu 2 none 10 9)), .i (.avx (.kor 1 1 2)), .i (.avx (.reg (.shi .srlw 2) 11 10 0 0)), .i (.avx (.reg (.bin .andd 512) 11 11 q 0)), .i (.avx (.reg .sadbw 11 11 0 0)),
  .i (.avx (.reg (.bin .addq 512) 1 1 11 0)), .i (.avx (.reg (.bin .andd 512) 11 10 l 0)), .i (.avx (.reg .sadbw 11 11 0 0)), .i (.avx (.reg (.bin .addq 512) 2 2 11 0)), .i (.avx (.reg (.bin .andd 512) 11 10 p 0)),
  .i (.avx (.reg .sadbw 11 11 0 0)), .i (.avx (.reg (.bin .addq 512) 3 3 11 0)), .i (.avx (.reg (.shi .srlw 5) 11 10 0 0)), .i (.avx (.reg (.bin .andd 512) 11 11 10 0)), .i (.avx (.reg (.bin .andd 512) 11 11 e 0)),
  .i (.avx (.reg .sadbw 11 11 0 0)), .i (.avx (.reg (.bin .addq 512) 4 4 11 0))]
theorem TokV.row {q l p e : Fin 32} (R : (q = 8 ∧ l = 5 ∧ p = 6 ∧ e = 7) ∨ (q = 5 ∧ l = 7 ∧ p = 8 ∧ e = 6)) (lt : 64 * i < n) (top : n < 281474976710656) (H : TokV q l p e F i s.zs) (uz : ∀ r, r ≠ 10 → u.zs.z r = s.zs.z r) (uk : u.zs.k 1 = s.zs.k 1)
    (ld : ∀ j, j < 64 → el 8 (u.zs.z 10) j = F (64 * i + j)) (k : ∀ t, TokV q l p e F (i + 1) t.zs → Kept [] u t → Run co W Q c' t) : Run co W Q (tokI q l p e ++ c') u := by
  obtain ⟨z0, cq, cl, cp, ce, c9, k1, z1, z2, z3, z4⟩ := H
  rw [← uk] at k1
  rcases R with ⟨rfl, rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl, rfl⟩ <;>
  each_goal
    rw [← uz _ (by decide)] at z0 cq cl cp ce c9 z1 z2 z3 z4
    simp only [tokI, List.cons_append, List.nil_append]
    z1; z1
    zg a1 h1; zg a2 h2; zg a3 h3; zg a4 h4; zg a5 h5; zg a6 h6; zg a7 h7; zg a8 h8; zg a9 h9; zg a10 h10; zg a11 h11; zg a12 h12; zg a13 h13; zg a14 h14; zg a15 h15
    have n1 := k1.step (m := AMD64.cmpb .gtu (BitVec.allOnes 64) (u.zs.z 10) (u.zs.z 9)) fun j hj => by rw [gtu_bit c9 hj, ld j hj]
    have n2 := more (x := a2) z1 z0 (fun j hj => by
      rw [h2, and_const (k := 6) cq rfl (by decide) hj, h1]; exact (srlw_low (k := 2) (by decide) hj).trans (by rw [ld j hj])) (by decide +kernel) (by omega)
    have n3 := more (x := a5) z2 z0 (fun j hj => by
      rw [h5, andd_at hj, show el 8 (u.zs.z _) j = 2#8 from BitVec.eq_of_toNat_eq (cl j hj), ld j hj]; exact lit_byte _) (by decide +kernel) (by omega)
    have n4 := more (x := a8) z3 z0 (fun j hj => by rw [h8, and_const (k := 1) cp rfl (by decide) hj, ld j hj]) (by decide +kernel) (by omega)
    have n5 := more (x := a13) z4 z0 (fun j hj => by
      rw [h13, andd_at hj, h12, andd_at hj, show el 8 (u.zs.z _) j = 4#8 from BitVec.eq_of_toNat_eq (ce j hj), ← ld j hj, h11]
      exact esc_bits (srlw_low (k := 5) (by decide) hj)) (by decide +kernel) (by omega)
    rw [← h3, ← h4] at n2; rw [← h6, ← h7] at n3; rw [← h9, ← h10] at n4; rw [← h14, ← h15] at n5
    exact k _ ⟨by zv; exact z0, by zv; exact cq, by zv; exact cl, by zv; exact cp, by zv; exact ce, by zv; exact c9, by zv; exact n1, by zv; exact n2, by zv; exact n3, by zv; exact n4, by zv; exact n5⟩ (by kept)

/-! ### Literal lengths -/
/-- `v` is how many are 33. -/
structure LLV (f : Nat → Byte) (n i : Nat) (z : Zs) (v : Nat) : Prop where
  v : v = total (one (· = 33)) (ext f n) (64 * i)
  z0 : z.z 0 = 0
  c2 : Const (z.z 2) 33
  k1 : Clean (In f n 33) (z.k 1) i
  z1 : quads (z.z 1) = total id (ext f n) (64 * i)
theorem ones_33 {x y : BitVec 512} (hy : Const y 33) (hx : ∀ j, j < 64 → el 8 x j = ext f n (64 * i + j)) :
    _root_.Minlz.AMD64.ones (BitVec.ofNat 64 (AMD64.cmpb .eq (BitVec.allOnes 64) x y).toNat) 64 = sum (fun j => one (· = 33) (ext f n (64 * i + j)).toNat) 64 := by
  rw [BitVec.ofNat_toNat, BitVec.setWidth_eq]
  refine ones_sum (p := fun j => decide ((ext f n (64 * i + j)).toNat = 33)) (fun j hj => ?_) fun j _ => rfl
  rw [cmp_bit hj, BitVec.getLsbD_allOnes, decide_eq_true hj, Bool.and_true, hx j hj, AMD64.Cmp.op, show el 8 y j = 33#8 from BitVec.eq_of_toNat_eq (hy j hj)]
  generalize ext f n (64 * i + j) = b
  revert b; decide +kernel
/-- The two orders in which the row is written. -/
def llI : Bool → List (Ln Lab)
  | true => [.i (.avx (.cmp .gtu 3 none 3 2)), .i (.avx (.kor 1 1 3)), .i (.avx (.cmp .testnm 2 (some 2) 3 3)), .i (.avx (.kor 1 1 2)), .i (.avx (.cmp .eq 2 none 3 2)), .i (.avx (.kget .si 2)),
    .i (.avx (.popcnt .si .si)), .i (.add .q .bx .bx (.r .si)), .i (.avx (.reg .sadbw 3 3 0 0)), .i (.avx (.reg (.bin .addq 512) 1 1 3 0))]
  | false => [.i (.avx (.cmp .gtu 3 (some 2) 3 2)), .i (.avx (.cmp .testnm 2 (some 2) 3 3)), .i (.avx (.kor 1 1 3)), .i (.avx (.kor 1 1 2)), .i (.avx (.cmp .eq 3 none 3 2)), .i (.avx (.kget .bx 3)),
    .i (.avx (.popcnt .bx .bx)), .i (.add .q .dx .dx (.r .bx)), .i (.avx (.reg .sadbw 3 3 0 0)), .i (.avx (.reg (.bin .addq 512) 1 1 3 0))]
/-- The register with the count, and the one it is added from. -/
def cnt (r : Bool) : R := if r then .bx else .dx
def tmp (r : Bool) : R := if r then .si else .bx
theorem LLV.row {r : Bool} (lt : 64 * i < n) (top : n < 281474976710656) (H : LLV f n i s.zs (s.get (cnt r))) (ub : u.get (cnt r) = s.get (cnt r)) (uz : ∀ r, r ≠ 3 → u.zs.z r = s.zs.z r) (uk : u.zs.k 1 = s.zs.k 1)
    (mk : ∀ j, j < 64 → (u.zs.k 2).getLsbD j = decide (64 * i + j < n)) (ld : ∀ j, j < 64 → el 8 (u.zs.z 3) j = ext f n (64 * i + j))
    (k : ∀ t, LLV f n (i + 1) t.zs (t.get (cnt r)) → Kept [cnt r, tmp r] u t → Run co W Q c' t) : Run co W Q (llI r ++ c') u := by
  obtain ⟨v, z0, c2, k1, z1⟩ := H
  rw [← ub] at v; rw [← uk] at k1
  rw [← uz _ (by decide)] at z0 c2 z1
  have ct := ones_33 c2 ld
  have tm := total_more (one (· = 33)) (ext f n) (64 * i) 64
  have rm := room (one (· = 33)) (ext f n) (by decide +kernel) (64 * i + 64)
  have n2 := more (x := u.zs.z 3) z1 z0 (fun j hj => by rw [ld j hj]; rfl) (by decide +kernel) (by omega)
  cases r <;> simp only [llI, List.cons_append, List.nil_append]
  · replace v : u.dx = _ := v
    have n1 := in_step k1 ld mk (fun j hj => gtu_mask c2 ld mk hj) rfl
    z1; z1; z1; z1; z1; z1; z1
    zv; z1
    rw [ct]
    zg a1 h1; zg a2 h2
    rw [← h1, ← h2] at n2
    exact k _ ⟨by simp only [cnt, Bool.false_eq_true, ite_false, St.get]; rw [Nat.mul_succ]; omega, by zv; exact z0, by zv; exact c2, by zv; exact n1, by zv; exact n2⟩ (by kept)
  · replace v : u.bx = _ := v
    have n1 := in_step k1 ld mk (fun j hj => gtu_bit c2 hj) rfl
    z1; z1; z1; z1; z1; z1; z1
    zv; z1
    rw [ct]
    zg a1 h1; zg a2 h2
    rw [← h1, ← h2] at n2
    exact k _ ⟨by simp only [cnt, ite_true, St.get]; rw [Nat.mul_succ]; omega, by zv; exact z0, by zv; exact c2, by zv; exact n1, by zv; exact n2⟩ (by kept)

/-! ### Offset symbols -/
/-- 1 for each byte of the stream that is below 8. -/
def small (f : Nat → Byte) (n k : Nat) : Nat := if k < n then one (· / 8 = 0) (f k).toNat else 0
theorem small_le {f : Nat → Byte} {n k : Nat} : small f n k ≤ 1 := by unfold small one; split <;> (try split) <;> omega
theorem small_total {N : Nat} (h : n ≤ N) : sum (small f n) N = total (one (· / 8 = 0)) f n := by
  obtain ⟨d, rfl⟩ := Nat.exists_eq_add_of_le h
  rw [sum_add, sum_zero (h := fun j => small f n (n + j)) fun j _ => ite_eq_right (by omega), Nat.add_zero, total_eq]
  exact sum_congr fun i hi => ite_eq_left hi
/-- `v` is how many are below 8, `lo` has the mask 31, and `hi` the largest symbol. -/
structure OffV (lo hi : Fin 32) (f : Nat → Byte) (n i : Nat) (z : Zs) (v : Nat) : Prop where
  v : v = sum (small f n) (64 * i)
  z0 : z.z 0 = 0
  lo : Const (z.z lo) 31
  hi : Const (z.z hi) 175
  k1 : Clean (In f n 175) (z.k 1) i
  z1 : quads (z.z 1) = total (· / 8) (ext f n) (64 * i)
theorem ones_small {a : BitVec 512} {k : BitVec 64} (hk : ∀ j, j < 64 → k.getLsbD j = decide (64 * i + j < n)) (ha : ∀ j, j < 64 → (el 8 a j).toNat = (ext f n (64 * i + j)).toNat / 8) :
    _root_.Minlz.AMD64.ones (BitVec.ofNat 64 (AMD64.cmpb .testnm k a a).toNat) 64 = sum (fun j => small f n (64 * i + j)) 64 := by
  rw [BitVec.ofNat_toNat, BitVec.setWidth_eq]
  refine ones_sum (p := fun j => decide (64 * i + j < n ∧ (f (64 * i + j)).toNat / 8 = 0)) (fun j hj => ?_) fun j _ => ?_
  · have v := ha j hj
    rw [cmp_bit hj, hk j hj, AMD64.Cmp.op, BitVec.and_self]
    by_cases q : 64 * i + j < n
    · rw [ext, ite_eq_left q] at v
      rw [decide_eq_true q, Bool.and_true, ← v]
      generalize el 8 a j = b
      simp only [q, true_and]; revert b; decide +kernel
    · rw [decide_eq_false q, Bool.and_false]; simp [q]
  · unfold small one; by_cases q : 64 * i + j < n <;> simp [q]
def offI : Bool → List (Ln Lab)
  | true => [.i (.avx (.cmp .gtu 3 none 4 3)), .i (.avx (.kor 1 1 3)), .i (.avx (.cmp .testnm 3 (some 2) 4 4)), .i (.avx (.kor 1 1 3)), .i (.avx (.reg (.shi .srlw 3) 4 4 0 0)), .i (.avx (.reg (.bin .andd 512) 4 4 2 0)),
    .i (.avx (.cmp .testnm 2 (some 2) 4 4)), .i (.avx (.kget .si 2)), .i (.avx (.popcnt .si .si)), .i (.add .q .bx .bx (.r .si)), .i (.avx (.reg .sadbw 4 4 0 0)), .i (.avx (.reg (.bin .addq 512) 1 1 4 0))]
  | false => [.i (.avx (.cmp .gtu 3 (some 2) 4 2)), .i (.avx (.cmp .testnm 4 (some 2) 4 4)), .i (.avx (.kor 1 1 3)), .i (.avx (.kor 1 1 4)), .i (.avx (.reg (.shi .srlw 3) 4 4 0 0)), .i (.avx (.reg (.bin .andd 512) 4 4 3 0)),
    .i (.avx (.cmp .testnm 3 (some 2) 4 4)), .i (.avx (.kget .bx 3)), .i (.avx (.popcnt .bx .bx)), .i (.add .q .dx .dx (.r .bx)), .i (.avx (.reg .sadbw 4 4 0 0)), .i (.avx (.reg (.bin .addq 512) 1 1 4 0))]
def rLo (r : Bool) : Fin 32 := if r then 2 else 3
def rHi (r : Bool) : Fin 32 := if r then 3 else 2
theorem OffV.row {r : Bool} (lt : 64 * i < n) (top : n < 281474976710656) (H : OffV (rLo r) (rHi r) f n i s.zs (s.get (cnt r))) (ub : u.get (cnt r) = s.get (cnt r)) (uz : ∀ r, r ≠ 4 → u.zs.z r = s.zs.z r) (uk : u.zs.k 1 = s.zs.k 1)
    (mk : ∀ j, j < 64 → (u.zs.k 2).getLsbD j = decide (64 * i + j < n)) (ld : ∀ j, j < 64 → el 8 (u.zs.z 4) j = ext f n (64 * i + j))
    (k : ∀ t, OffV (rLo r) (rHi r) f n (i + 1) t.zs (t.get (cnt r)) → Kept [cnt r, tmp r] u t → Run co W Q c' t) : Run co W Q (offI r ++ c') u := by
  obtain ⟨v, z0, cl, ch, k1, z1⟩ := H
  rw [← ub] at v; rw [← uk] at k1
  rw [← uz _ (by decide)] at z0 z1
  rw [← uz _ (by cases r <;> decide)] at cl ch
  have tm := sum_add (small f n) (64 * i) 64
  have rm := sum_le (h := small f n) (b := 1) (n := 64 * i + 64) fun _ _ => small_le
  have eighth : ∀ {a1 a2 y : BitVec 512}, Const y 31 → a1 = shi .srlw (u.zs.z 4) 3 → a2 = bin .andd 512 a1 y → ∀ j, j < 64 → (el 8 a2 j).toNat = (ext f n (64 * i + j)).toNat / 8 := fun hy h1 h2 j hj => by
    rw [h2, and_const (k := 5) hy rfl (by decide) hj, h1]; exact (srlw_low (k := 3) (by decide) hj).trans (by rw [ld j hj])
  cases r <;> dsimp only [rLo, rHi, Bool.false_eq_true, ite_false, ite_true] at cl ch <;> simp only [offI, List.cons_append, List.nil_append]
  · replace v : u.dx = _ := v
    have n1 := in_step k1 ld mk (fun j hj => gtu_mask ch ld mk hj) rfl
    z1; z1; z1; z1
    zg a1 h1; zg a2 h2
    have a2v := eighth cl h1 h2
    z1; z1; z1
    zv; z1
    rw [ones_small mk a2v]
    zg a3 h3; zg a4 h4
    have n2 := more (x := a2) z1 z0 a2v (by decide +kernel) (by omega)
    rw [← h3, ← h4] at n2
    exact k _ ⟨by simp only [cnt, Bool.false_eq_true, ite_false, St.get]; rw [Nat.mul_succ]; omega, by zv; exact z0, by simp only [rLo, Bool.false_eq_true, ite_false]; zv; exact cl, by simp only [rHi, Bool.false_eq_true, ite_false]; zv; exact ch, by zv; exact n1, by zv; exact n2⟩ (by kept)
  · replace v : u.bx = _ := v
    have n1 := in_step k1 ld mk (fun j hj => gtu_bit ch hj) rfl
    z1; z1; z1; z1
    zg a1 h1; zg a2 h2
    have a2v := eighth cl h1 h2
    z1; z1; z1
    zv; z1
    rw [ones_small mk a2v]
    zg a3 h3; zg a4 h4
    have n2 := more (x := a2) z1 z0 a2v (by decide +kernel) (by omega)
    rw [← h3, ← h4] at n2
    exact k _ ⟨by simp only [cnt, ite_true, St.get]; rw [Nat.mul_succ]; omega, by zv; exact z0, by simp only [rLo, ite_true]; zv; exact cl, by simp only [rHi, ite_true]; zv; exact ch, by zv; exact n1, by zv; exact n2⟩ (by kept)

/-! ### Tokens of a block with a phrase book -/
/-- `v` is how many have the code 33, and `w` how many copy an entry. -/
structure EntV (F : Nat → Byte) (i : Nat) (z : Zs) (v w : Nat) : Prop where
  v : v = total (one (· / 4 = 33)) F (64 * i)
  w : w = total (one (136 ≤ ·)) F (64 * i)
  z0 : z.z 0 = 0
  c5 : Const (z.z 5) 63
  c6 : Const (z.z 6) 2
  c7 : Const (z.z 7) 1
  c8 : Const (z.z 8) 33
  c9 : Const (z.z 9) 136
  c10 : Const (z.z 10) 199
  k1 : Clean (fun k => (F k).toNat ≤ 199 ∧ (136 ≤ (F k).toNat → (F k).toNat % 2 = 0)) (z.k 1) i
  z1 : quads (z.z 1) = total (· / 4) F (64 * i)
  z2 : quads (z.z 2) = total (· / 2 % 2 * 2) F (64 * i)
  z3 : quads (z.z 3) = total (· % 2) F (64 * i)
  z4 : quads (z.z 4) = total entCode F (64 * i)
/-- How many bytes a compare picks. -/
theorem ones_mask {m : BitVec 64} {F : Nat → Byte} {p : Nat → Bool} (h : ∀ j, j < 64 → m.getLsbD j = p (F (64 * i + j)).toNat) :
    _root_.Minlz.AMD64.ones (BitVec.ofNat 64 m.toNat) 64 = sum (fun j => one p (F (64 * i + j)).toNat) 64 := by
  rw [BitVec.ofNat_toNat, BitVec.setWidth_eq]; exact ones_sum h fun _ _ => rfl
def entI : List (Ln Lab) := [.i (.avx (.cmp .gtu 2 none 11 10)), .i (.avx (.kor 1 1 2)), .i (.avx (.cmp .geu 3 none 11 9)), .i (.avx (.cmp .testm 2 (some 3) 11 7)), .i (.avx (.kor 1 1 2)), .i (.avx (.kget .si 3)),
  .i (.avx (.popcnt .si .si)), .i (.add .q .bx .bx (.r .si)), .i (.avx (.reg (.shi .srlw 2) 12 11 0 0)), .i (.avx (.reg (.bin .andd 512) 12 12 5 0)), .i (.avx (.cmp .eq 2 none 12 8)), .i (.avx (.kget .si 2)),
  .i (.avx (.popcnt .si .si)), .i (.add .q .dx .dx (.r .si)), .i (.avx (.reg (.movb true) 13 12 0 3)), .i (.avx (.reg .sadbw 13 13 0 0)), .i (.avx (.reg (.bin .addq 512) 4 4 13 0)), .i (.avx (.reg .sadbw 12 12 0 0)),
  .i (.avx (.reg (.bin .addq 512) 1 1 12 0)), .i (.avx (.reg (.bin .andd 512) 12 11 6 0)), .i (.avx (.reg .sadbw 12 12 0 0)), .i (.avx (.reg (.bin .addq 512) 2 2 12 0)), .i (.avx (.reg (.bin .andd 512) 12 11 7 0)),
  .i (.avx (.reg .sadbw 12 12 0 0)), .i (.avx (.reg (.bin .addq 512) 3 3 12 0))]
theorem EntV.row (lt : 64 * i < n) (top : n < 281474976710656) (H : EntV F i s.zs s.dx s.bx) (ud : u.dx = s.dx) (ub : u.bx = s.bx) (uz : ∀ r, r ≠ 11 → u.zs.z r = s.zs.z r) (uk : u.zs.k 1 = s.zs.k 1)
    (ld : ∀ j, j < 64 → el 8 (u.zs.z 11) j = F (64 * i + j)) (k : ∀ t, EntV F (i + 1) t.zs t.dx t.bx → Kept [.dx, .bx, .si] u t → Run co W Q c' t) : Run co W Q (entI ++ c') u := by
  obtain ⟨v, w, z0, c5, c6, c7, c8, c9, c10, k1, z1, z2, z3, z4⟩ := H
  rw [← ud] at v; rw [← ub] at w; rw [← uk] at k1
  rw [← uz _ (by decide)] at z0 c5 c6 c7 c8 c9 c10 z1 z2 z3 z4
  have t33 := total_more (one (· / 4 = 33)) F (64 * i) 64; have r33 := room (one (· / 4 = 33)) F (by decide +kernel) (64 * i + 64)
  have t136 := total_more (one (136 ≤ ·)) F (64 * i) 64; have r136 := room (one (136 ≤ ·)) F (by decide +kernel) (64 * i + 64)
  have ge : ∀ j, j < 64 → (AMD64.cmpb .geu (BitVec.allOnes 64) (u.zs.z 11) (u.zs.z 9)).getLsbD j = decide (136 ≤ (F (64 * i + j)).toNat) := fun j hj => by
    rw [cmp_bit hj, BitVec.getLsbD_allOnes, decide_eq_true hj, Bool.and_true, AMD64.Cmp.op, c9 j hj, ld j hj]
  have n1 := k1.step (m := AMD64.cmpb .gtu (BitVec.allOnes 64) (u.zs.z 11) (u.zs.z 10) |||
      AMD64.cmpb .testm (AMD64.cmpb .geu (BitVec.allOnes 64) (u.zs.z 11) (u.zs.z 9)) (u.zs.z 11) (u.zs.z 7)) fun j hj => by
    rw [BitVec.getLsbD_or, Bool.or_eq_false_iff, gtu_bit c10 hj, cmp_bit hj, ge j hj, ld j hj, AMD64.Cmp.op, show el 8 (u.zs.z 7) j = 1#8 from BitVec.eq_of_toNat_eq (c7 j hj)]
    generalize F (64 * i + j) = b
    revert b; decide +kernel
  rw [← BitVec.or_assoc] at n1
  simp only [entI, List.cons_append, List.nil_append]
  z1; z1; z1; z1; z1; z1; z1
  zv; z1
  rw [ones_mask (F := F) (p := (136 ≤ ·)) ge]
  zg a1 h1; zg a2 h2
  have q : ∀ j, j < 64 → (el 8 a2 j).toNat = (F (64 * i + j)).toNat / 4 := fun j hj => by
    rw [h2, and_const (k := 6) c5 rfl (by decide) hj, h1]; exact (srlw_low (k := 2) (by decide) hj).trans (by rw [ld j hj])
  z1; z1; z1
  zv; z1
  rw [ones_mask (F := F) (p := (· / 4 = 33)) fun j hj => by
    rw [cmp_bit hj, BitVec.getLsbD_allOnes, decide_eq_true hj, Bool.and_true, AMD64.Cmp.op, show el 8 (u.zs.z 8) j = 33#8 from BitVec.eq_of_toNat_eq (c8 j hj), ← q j hj]
    generalize el 8 a2 j = b
    revert b; decide +kernel]
  zg a3 h3; zg a4 h4; zg a5 h5; zg a6 h6; zg a7 h7; zg a8 h8; zg a9 h9; zg a10 h10; zg a11 h11; zg a12 h12; zg a13 h13
  have n2 := more (x := a2) z1 z0 q (by decide +kernel) (by omega)
  have n3 := more (x := a8) z2 z0 (fun j hj => by
    rw [h8, andd_at hj, show el 8 (u.zs.z 6) j = 2#8 from BitVec.eq_of_toNat_eq (c6 j hj), ld j hj]; exact lit_byte _) (by decide +kernel) (by omega)
  have n4 := more (x := a11) z3 z0 (fun j hj => by rw [h11, and_const (k := 1) c7 rfl (by decide) hj, ld j hj]) (by decide +kernel) (by omega)
  have n5 := more (x := a3) (g := entCode) z4 z0 (fun j hj => by
    rw [h3, AMD64.pick, el_els (by decide) (by decide) hj, ge j hj, entCode]
    by_cases c : 136 ≤ (F (64 * i + j)).toNat
    · rw [ite_eq_left c, ite_eq_left (decide_eq_true c)]; exact q j hj
    · rw [ite_eq_right c, ite_eq_right (by simpa using c)]; simp only [ite_true, zero_el]; rfl) (by decide +kernel) (by omega)
  rw [← h6, ← h7] at n2; rw [← h9, ← h10] at n3; rw [← h12, ← h13] at n4; rw [← h4, ← h5] at n5
  exact k _ ⟨by dsimp only; rw [Nat.mul_succ]; omega, by dsimp only; rw [Nat.mul_succ]; omega, by zv; exact z0, by zv; exact c5, by zv; exact c6, by zv; exact c7, by zv; exact c8, by zv; exact c9, by zv; exact c10,
    by zv; exact n1, by zv; exact n2, by zv; exact n3, by zv; exact n4, by zv; exact n5⟩ (by kept)

/-! ### Escapes -/
structure EscV (F : Nat → Byte) (i : Nat) (z : Zs) : Prop where
  z0 : z.z 0 = 0
  k1 : z.k 1 = 0
  z1 : quads (z.z 1) = total id F (64 * i)
def escI : List (Ln Lab) := [.i (.avx (.reg .sadbw 2 2 0 0)), .i (.avx (.reg (.bin .addq 512) 1 1 2 0))]
theorem EscV.row (lt : 64 * i < n) (top : n < 281474976710656) (H : EscV F i s.zs) (uz : ∀ r, r ≠ 2 → u.zs.z r = s.zs.z r) (uk : u.zs.k 1 = s.zs.k 1) (ld : ∀ j, j < 64 → el 8 (u.zs.z 2) j = F (64 * i + j))
    (k : ∀ t, EscV F (i + 1) t.zs → Kept [] u t → Run co W Q c' t) : Run co W Q (escI ++ c') u := by
  obtain ⟨z0, k1, z1⟩ := H
  rw [← uk] at k1
  rw [← uz _ (by decide)] at z0 z1
  simp only [escI, List.cons_append, List.nil_append]
  zg a1 h1; zg a2 h2
  have n1 := more (x := u.zs.z 2) z1 z0 (fun j hj => by rw [ld j hj]; rfl) (by decide +kernel) (by omega)
  rw [← h1, ← h2] at n1
  exact k _ ⟨by zv; exact z0, k1, by zv; exact n1⟩ (by kept)

/-! ### After the last row -/
/-- All bytes of the stream, and the zeros after it. -/
theorem ext_all {P : Byte → Prop} (h0 : P 0) {N : Nat} (h : n ≤ 64 * N) : (∀ k, k < 64 * N → P (ext f n k)) ↔ ∀ k, k < n → P (f k) := by
  refine ⟨fun a k hk => ?_, fun a k _ => ?_⟩
  · have := a k (by omega); rwa [ext, ite_eq_left hk] at this
  · unfold ext; split
    · exact a k (by assumption)
    · exact h0
theorem in_all {h N : Nat} (hN : n ≤ 64 * N) : (∀ k, k < 64 * N → In f n h k) ↔ ∀ k, k < n → 1 ≤ (f k).toNat ∧ (f k).toNat ≤ h := by
  refine ⟨fun a k hk => ?_, fun a k _ => ?_⟩
  · have := a k (by omega); rw [In, ext, ite_eq_left hk] at this; exact ⟨this.2 hk, this.1⟩
  · unfold In ext; split
    · next q => exact ⟨(a k q).2, fun _ => (a k q).1⟩
    · next q => exact ⟨Nat.zero_le _, fun x => absurd x q⟩
/-- What the first block leaves in a register. -/
macro "z0" : tactic => `(tactic| (zv; exact xord_self))
macro "c4" : tactic => `(tactic| (zv; exact fun j hj => all_at4 hj (by decide)))
macro "q0" : tactic => `(tactic| (zv; simp only [AMD64.Zf.op]; rw [xord_self]; exact quads_zero))
macro "k0" : tactic => `(tactic| (zv; rw [BitVec.xor_self]; exact Clean.zero))
end Minlz.Simd.Count.AVX512
