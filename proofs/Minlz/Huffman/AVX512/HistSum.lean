import Minlz.Huffman.AVX512.HistBits
import Minlz.Huffman.AVX512.HistCode
/-! `histAsm`: how it counts the numbers in one bin, in rows of 64. It adds their bits up in planes of weight 1, 2 and 4, what comes out of these in 64 bytes, and
the bytes, after at most 31 rows, in 64 numbers of 2 bytes, those of the even numbers and then those of the odd ones. -/
namespace Minlz.Huffman.AVX512.Hist
open Minlz.Asm
open _root_.Minlz.AMD64 (el els el_els els_bit el_vec)
set_option linter.unusedSimpArgs false

/-! ### Elements -/
theorem low_all {x : BitVec 512} : AMD64.low 512 x = x := by simp [AMD64.low]
theorem addb_at {x y : BitVec 512} {j : Nat} (h : j < 64) : el 8 (AMD64.bin .addb 512 x y) j = el 8 x j + el 8 y j := by
  rw [AMD64.bin, low_all]; exact el_els (w := 8) (n := 64) (f := fun i => el 8 x i + el 8 y i) (by decide) (by decide) h
theorem addw_at {x y : BitVec 512} {j : Nat} (h : j < 32) : el 16 (AMD64.bin .addw 512 x y) j = el 16 x j + el 16 y j := by
  rw [AMD64.bin, low_all]; exact el_els (w := 16) (n := 32) (f := fun i => el 16 x i + el 16 y i) (by decide) (by decide) h
theorem andq_at {x y : BitVec 512} {j : Nat} (h : j < 32) : el 16 (AMD64.bin .andq 512 x y) j = el 16 x j &&& el 16 y j := by
  have e : el 64 (AMD64.bin .andq 512 x y) (j / 4) = el 64 x (j / 4) &&& el 64 y (j / 4) := by
    rw [AMD64.bin, low_all]; exact el_els (w := 64) (n := 8) (f := fun i => el 64 x i &&& el 64 y i) (by decide) (by decide) (by omega)
  have a : ∀ z : BitVec 512, el 16 z j = (el 64 z (j / 4)).extractLsb' (16 * (j % 4)) 16 := fun z => by rw [AMD64.el_el (by omega), el]; congr 1; omega
  rw [a, a x, a y, e]; exact BitVec.extractLsb'_and ..
theorem srlw_at {x : BitVec 512} {n j : Nat} (h : j < 32) : el 16 (AMD64.shi .srlw x n) j = el 16 x j >>> n :=
  el_els (w := 16) (n := 32) (f := fun i => el 16 x i >>> n) (by decide) (by decide) h
theorem sllw_at {x : BitVec 512} {n j : Nat} (h : j < 32) : el 16 (AMD64.shi .sllw x n) j = el 16 x j <<< n :=
  el_els (w := 16) (n := 32) (f := fun i => el 16 x i <<< n) (by decide) (by decide) h
/-- A number of 2 bytes. -/
theorem two_at {x : BitVec 512} {j : Nat} : (el 16 x j).toNat = (el 8 x (2 * j)).toNat + 256 * (el 8 x (2 * j + 1)).toNat := by
  simp only [el, BitVec.extractLsb'_toNat, Nat.shiftRight_eq_div_pow]
  rw [show 8 * (2 * j + 1) = 16 * j + 8 by omega, show 8 * (2 * j) = 16 * j by omega, Nat.pow_add, ← Nat.div_div_eq_div_mul]
  omega
theorem all16 {v : BitVec 16} {j : Nat} (h : j < 32) : el 16 (AMD64.all 16 v) j = v := el_els (w := 16) (n := 32) (by decide) (by decide) h
/-- The byte with an even number, or with an odd one, as a number of 2 bytes. -/
theorem even_at {x : BitVec 512} {j : Nat} (h : j < 32) : (el 16 (AMD64.bin .andq 512 x (AMD64.all 16 255#16)) j).toNat = (el 8 x (2 * j)).toNat := by
  rw [andq_at h, all16 h, BitVec.toNat_and, show (255#16).toNat = 2 ^ 8 - 1 from rfl, Nat.and_two_pow_sub_one_eq_mod, two_at]
  have := (el 8 x (2 * j)).isLt; omega
theorem odd_at {x : BitVec 512} {j : Nat} (h : j < 32) : (el 16 (AMD64.shi .srlw x 8) j).toNat = (el 8 x (2 * j + 1)).toNat := by
  rw [srlw_at h, BitVec.toNat_ushiftRight, Nat.shiftRight_eq_div_pow, two_at]; have := (el 8 x (2 * j)).isLt; omega
/-- Bytes times 4, if they are small enough. -/
theorem four_at {x : BitVec 512} {j : Nat} (h : j < 64) (s : ∀ i, i < 64 → (el 8 x i).toNat < 64) : (el 8 (AMD64.shi .sllq x 2) j).toNat = 4 * (el 8 x j).toNat := by
  have e : el 64 (AMD64.shi .sllq x 2) (j / 8) = el 64 x (j / 8) <<< 2 := el_els (w := 64) (n := 8) (f := fun i => el 64 x i <<< 2) (by decide) (by decide) (by omega)
  have a : ∀ z : BitVec 512, el 8 z j = (el 64 z (j / 8)).extractLsb' (8 * (j % 8)) 8 := fun z => by rw [AMD64.el_el (by omega), el]; congr 1; omega
  have sj := s j h
  rw [show (el 8 (AMD64.shi .sllq x 2) j) = el 8 x j <<< 2 from ?_, BitVec.toNat_shiftLeft, Nat.shiftLeft_eq]
  · omega
  · refine BitVec.eq_of_getLsbD_eq fun b hb => ?_
    rw [a, e, BitVec.getLsbD_extractLsb', decide_eq_true hb, Bool.true_and, BitVec.getLsbD_shiftLeft, BitVec.getLsbD_shiftLeft, decide_eq_true hb, decide_eq_true (show 8 * (j % 8) + b < 64 by omega)]
    by_cases c : b < 2
    · rw [decide_eq_true c]
      by_cases d : 8 * (j % 8) + b < 2
      · simp [d]
      · have q := s (j - 1) (by omega)
        have : (el 64 x (j / 8)).getLsbD (8 * (j % 8) + b - 2) = (el 8 x (j - 1)).getLsbD (b + 6) := by
          rw [el, el, BitVec.getLsbD_extractLsb', BitVec.getLsbD_extractLsb', decide_eq_true (by omega), decide_eq_true (by omega)]; congr 2; omega
        rw [this, BitVec.getLsbD, Nat.testBit_lt_two_pow (Nat.lt_of_lt_of_le q (show 2 ^ 6 ≤ 2 ^ (b + 6) from Nat.pow_le_pow_right (by decide) (by omega)))]; simp
    · have : (el 64 x (j / 8)).getLsbD (8 * (j % 8) + b - 2) = (el 8 x j).getLsbD (b - 2) := by
        rw [el, el, BitVec.getLsbD_extractLsb', BitVec.getLsbD_extractLsb', decide_eq_true (by omega), decide_eq_true (by omega)]; congr 2; omega
      rw [this, decide_eq_false c, decide_eq_false (show ¬ 8 * (j % 8) + b < 2 by omega)]

/-! ### What the registers hold -/
/-- What stays: the matrix that makes the numbers, the top bits of the bytes of each bin, 1 in each quadword, the matrix and the table for turning, and 255 in
every 2 bytes. -/
structure Const (z : Fin 32 → BitVec 512) : Prop where
  num : z 0 = AMD64.all 64 0x2010010204080000#64
  ones : z 1 = AMD64.ternlog 255 (z 1) (z 1) (z 1)
  b3 : z 2 = AMD64.all 32 0xC0C0C0C0#32
  b1 : z 3 = AMD64.all 32 0x40404040#32
  b2 : z 4 = AMD64.all 32 0x80808080#32
  one : z 5 = AMD64.all 64 1#64
  gf : z 6 = AMD64.all 64 0x8040201008040201#64
  tp : ∀ i, i < 64 → el 8 (z 7) i = turn i
  ff : z 8 = AMD64.all 16 255#16
theorem Const.of {z z' : Fin 32 → BitVec 512} (C : Const z) (h : ∀ r : Fin 32, r.val < 9 → z' r = z r) : Const z' := by
  have h0 := h 0 (by decide); have h1 := h 1 (by decide); have h2 := h 2 (by decide); have h3 := h 3 (by decide); have h4 := h 4 (by decide)
  have h5 := h 5 (by decide); have h6 := h 6 (by decide); have h7 := h 7 (by decide); have h8 := h 8 (by decide)
  exact ⟨h0.trans C.num, by rw [h1]; exact C.ones, h2.trans C.b3, h3.trans C.b1, h4.trans C.b2, h5.trans C.one, h6.trans C.gf, by rw [h7]; exact C.tp, h8.trans C.ff⟩
/-- The number of 2 bytes for `q`: those of the even numbers are in `x`, and the others in `y`. -/
def word (x y : BitVec 512) (q : Nat) : Nat := (el 16 (if q % 2 = 0 then x else y) (q / 2)).toNat
/-- How often `q` was there, but for the bytes and the words. -/
def part (z : Fin 32 → BitVec 512) (q : Nat) : Nat := lanes (z 14) q + 2 * lanes (z 15) q + 4 * lanes (z 16) q
theorem part_le {z : Fin 32 → BitVec 512} {q : Nat} : part z q ≤ 56 := by
  have := lanes_le (x := z 14) (j := q); have := lanes_le (x := z 15) (j := q); have := lanes_le (x := z 16) (j := q); unfold part; omega
/-- After `k` rows at `A`, with nothing in the bytes that counts. -/
def Words (A k : Nat) (m : Nat → Byte) (z : Fin 32 → BitVec 512) : Prop := ∀ q, q < 64 → part z q + 8 * word (z 12) (z 13) q = times (fun i => m (A + i)) (64 * k) q
/-- After `k` rows at `A`, of which the last `a` are in the bytes and not yet in the words. -/
structure Sum (A k a : Nat) (m : Nat → Byte) (z : Fin 32 → BitVec 512) : Prop where
  all : ∀ q, q < 64 → part z q + 8 * (el 8 (z 17) q).toNat + 8 * word (z 12) (z 13) q = times (fun i => m (A + i)) (64 * k) q
  few : ∀ q, q < 64 → (el 8 (z 17) q).toNat ≤ 8 * a
variable {A k a : Nat} {m : Nat → Byte} {z z' : Fin 32 → BitVec 512}
theorem times_add {f : Nat → Byte} {x y q : Nat} : times f (x + y) q = times f x q + times (fun i => f (x + i)) y q := cnt_add
theorem Sum.row (C : Const z) (S : Sum A k a m z) (ha : a < 31) (h12 : z' 12 = z 12) (h13 : z' 13 = z 13) {e : BitVec 512}
    (t : ∀ q, q < 64 → part z' q + 8 * lanes e q = part z q + times (fun i => m (A + 64 * k + i)) 64 q)
    (h17 : z' 17 = AMD64.bin .addb 512 (z 17) (AMD64.popb (AMD64.affine (z 6) (AMD64.perm 8 64 (z 7) e)))) : Sum A (k + 1) (a + 1) m z' := by
  have b : ∀ q, q < 64 → (el 8 (z' 17) q).toNat = (el 8 (z 17) q).toNat + lanes e q := fun q hq => by
    have := S.few q hq; have := lanes_le (x := e) (j := q)
    rw [h17, addb_at hq, C.gf, pops_ok C.tp hq, BitVec.toNat_add, BitVec.toNat_ofNat]; omega
  refine ⟨fun q hq => ?_, fun q hq => ?_⟩
  · have h := S.all q hq; have t := t q hq
    rw [b q hq, h12, h13, show 64 * (k + 1) = 64 * k + 64 by omega, times_add]; simp only [← Nat.add_assoc]; omega
  · have := S.few q hq; have := lanes_le (x := e) (j := q); rw [b q hq]; omega

/-! ### The rows -/
variable {W : World} {Q : St → Prop} {c' : List (Ln Lab)}
/-- One instruction on registers, whose result gets a name. -/
theorem reg_ok {f : AMD64.Zf} {d x y : Fin 32} {k : Fin 8} {s : St} (g : ∀ v, v = f.op (s.zs.z d) (s.zs.z x) (s.zs.z y) (s.zs.k k) → Run code W Q c' { s with zs := s.zs.setz d v }) :
    Run code W Q (.i (.avx (.reg f d x y k)) :: c') s := .i trivial (g _ rfl)
macro "zg" v:ident h:ident : tactic => `(tactic| (refine reg_ok fun $v $h => ?_; simp only [AMD64.Zf.op, z_setz, k_setk, z_setk, k_setz, Fin.isValue, Fin.reduceEq, reduceIte] at $h:ident))
/-- 8 bytes, each as a bit of a quadword. -/
theorem flagI {d : Fin 32} {o : Nat} {s : St} (hd : (5 : Fin 32) ≠ d) (h5 : s.zs.z 5 = AMD64.all 64 1#64) (h : Rd W (s.r11 + o) 8) (lt : s.r11 + o < W64)
    (g : ∀ v, (∀ q, q < 64 → lanes v q = times (fun i => s.m (s.r11 + o + i)) 8 q) → Run code W Q c' { s with zs := s.zs.setz d v }) :
    Run code W Q (.i (.avx (.zxq d ⟨.r11, none, o, 0, .x1⟩)) :: .i (.avx (.reg (.bin .sllvq 512) d 5 d 0)) :: c') s := by
  have ea : s.ea ⟨.r11, none, o, 0, .x1⟩ = s.r11 + o := by dsimp only [St.ea, St.get, St.idx, Sc.mul]; omega
  refine .i (by dsimp only [ok, Z.ok]; rw [ea]; exact h) (.i trivial ?_)
  dsimp only [next, Z.next, St.setz, AMD64.Zf.op]
  simp only [z_setz, hd, ite_true, ite_false]
  rw [h5, ea, show ∀ x y : BitVec 512, (s.zs.setz d x).setz d y = s.zs.setz d y from fun x y => by simp only [Zs.setz]; congr 1; funext r; split <;> rfl]
  exact g _ fun q hq => flags_ok hq
theorem low9 : ∀ r : Fin 32, r.val < 9 → r ≠ 10 ∧ r ≠ 11 ∧ r ≠ 12 ∧ r ≠ 13 ∧ r ≠ 14 ∧ r ≠ 15 ∧ r ≠ 16 ∧ r ≠ 17 ∧ r ≠ 18 ∧ r ≠ 19 ∧ r ≠ 20 ∧ r ≠ 21 ∧ r ≠ 22 ∧ r ≠ 23 := by decide
/-- Nothing that stays has changed. -/
macro "cz" C:term:max : tactic => `(tactic| exact ($C).of fun r h => by have := low9 r h; simp only [z_setz, z_setk, this, ne_eq, ite_false])
theorem same_trans {s t u : St} : ∀ {l : List R}, Same l s t → Same l t u → Same l s u
  | [], _, _ => trivial
  | _ :: _, ⟨a, b⟩, ⟨c, d⟩ => ⟨c.trans a, same_trans b d⟩
/-- What the rows leave alone. -/
def Keeps (s t : St) : Prop := Same [.ax, .bx, .dx, .si, .di, .r8, .r9, .r10, .r12, .r13, .r14, .t2] s t ∧ t.m = s.m
theorem inner_ok {N : Nat} (rd : ∀ i, i + 8 ≤ 64 * N → Rd W (A + i) 8) (top : A + 64 * N < 281474976710656) : ∀ (c : Nat) {k a : Nat} {s : St}, 0 < c → s.cx = c → s.r11 = A + 64 * k → k + c ≤ N → a + c ≤ 31 →
    Const s.zs.z → Sum A k a s.m s.zs.z → (∀ u, Keeps s u → u.r11 = A + 64 * (k + c) → Const u.zs.z → Sum A (k + c) (a + c) u.m u.zs.z → Run code W Q ((code .histcinner).drop 37) u) →
    Run code W Q (code .histcinner) s := by
  intro c
  induction c with
  | zero => intro _ _ _ h; omega
  | succ c ih =>
  intro k a s _ cx r11 kn ac C S g
  uc
  have r : ∀ o, o + 8 ≤ 64 → Rd W (s.r11 + o) 8 := fun o h => by rw [r11, Nat.add_assoc]; exact rd _ (by omega)
  have l : ∀ o, o ≤ 64 → s.r11 + o < W64 := fun o h => by omega
  refine flagI (by decide) C.one (r 0 (by decide)) (l 0 (by decide)) fun f0 t0 => ?_
  refine flagI (by decide) (by dsimp only; zv; exact C.one) (r 8 (by decide)) (l 8 (by decide)) fun f1 t1 => ?_
  refine flagI (by decide) (by dsimp only; zv; exact C.one) (r 16 (by decide)) (l 16 (by decide)) fun f2 t2 => ?_
  refine flagI (by decide) (by dsimp only; zv; exact C.one) (r 24 (by decide)) (l 24 (by decide)) fun f3 t3 => ?_
  refine flagI (by decide) (by dsimp only; zv; exact C.one) (r 32 (by decide)) (l 32 (by decide)) fun f4 t4 => ?_
  refine flagI (by decide) (by dsimp only; zv; exact C.one) (r 40 (by decide)) (l 40 (by decide)) fun f5 t5 => ?_
  refine flagI (by decide) (by dsimp only; zv; exact C.one) (r 48 (by decide)) (l 48 (by decide)) fun f6 t6 => ?_
  refine flagI (by decide) (by dsimp only; zv; exact C.one) (r 56 (by decide)) (l 56 (by decide)) fun f7 t7 => ?_
  dsimp only at *
  x1
  zg s1 h1; zg c1 h2; zg s2 h3; zg c2 h4; zg o1 h5; zg c3 h6; zg o2 h7; zg c4 h8; zg s5 h9; zg c5 h10; zg t h11; zg c6 h12; zg f h13; zg e h14
  zg p h15; zg p' h16; zg p2 h17; zg b h18
  have T := fun q (hq : q < 64) => tree h1 h2 h3 h4 h5 h6 h7 h8 h9 h10 h11 h12 h13 h14 hq
  subst h17; subst h16; subst h15
  have R : ∀ z' : Fin 32 → BitVec 512, z' 12 = s.zs.z 12 → z' 13 = s.zs.z 13 → z' 14 = o2 → z' 15 = t → z' 16 = f → z' 17 = b → Sum A (k + 1) (a + 1) s.m z' := fun z' e12 e13 e14 e15 e16 e17 =>
    S.row C (by omega) e12 e13 (e := e) (fun q hq => by
      have T := T q hq; rw [t0 q hq, t1 q hq, t2 q hq, t3 q hq, t4 q hq, t5 q hq, t6 q hq, t7 q hq] at T
      unfold part; rw [e14, e15, e16, times8, T, r11]; simp only [Nat.add_assoc, Nat.zero_add]) (e17.trans h18)
  z1
  xj q
  · refine ih (k := k + 1) (a := a + 1) (by omega) (by dsimp only; omega) (by dsimp only; omega) (by omega) (by omega) (by cz C) (R _ (by zv) (by zv) (by zv) (by zv) (by zv) (by zv)) fun u K' h1 h2 h3 => ?_
    rw [show k + 1 + c = k + (c + 1) by omega] at h1 h3; rw [show a + 1 + c = a + (c + 1) by omega] at h3
    exact g u ⟨same_trans (by same) K'.1, K'.2⟩ h1 h2 h3
  · obtain rfl : c = 0 := by omega
    exact g _ ⟨by same, rfl⟩ (by dsimp only; omega) (by cz C) (R _ (by zv) (by zv) (by zv) (by zv) (by zv) (by zv))

/-- The words, once the bytes are in them. -/
theorem Sum.fold (C : Const z) (S : Sum A k a m z) (hk : k ≤ 256) (h : ∀ r : Fin 32, r = 14 ∨ r = 15 ∨ r = 16 → z' r = z r)
    (h12 : z' 12 = AMD64.bin .addw 512 (z 12) (AMD64.bin .andq 512 (z 17) (z 8))) (h13 : z' 13 = AMD64.bin .addw 512 (z 13) (AMD64.shi .srlw (z 17) 8)) : Words A k m z' := fun q hq => by
  have a := S.all q hq; have l : times (fun i => m (A + i)) (64 * k) q ≤ 64 * k := cnt_le
  have e : word (z' 12) (z' 13) q = word (z 12) (z 13) q + (el 8 (z 17) q).toNat := by
    unfold word at a ⊢
    by_cases c : q % 2 = 0
    · simp only [c, ite_true] at a ⊢
      rw [h12, addw_at (by omega), BitVec.toNat_add, C.ff, even_at (by omega), show 2 * (q / 2) = q by omega]; omega
    · simp only [c, ite_false] at a ⊢
      rw [h13, addw_at (by omega), BitVec.toNat_add, odd_at (by omega), show 2 * (q / 2) + 1 = q by omega]; omega
  unfold part at a ⊢; rw [e, h 14 (by simp), h 15 (by simp), h 16 (by simp)]; omega
theorem zero_bit {p : Nat} : (0 : BitVec 512).getLsbD p = false := BitVec.getLsbD_zero
theorem xor_self {x : BitVec 512} : AMD64.bin .xorq 512 x x = 0 := by
  rw [AMD64.bin, low_all]
  refine AMD64.ext_el (w := 64) (n := 8) (by decide) (by decide) fun i hi => ?_
  refine (el_els (w := 64) (n := 8) (f := fun i => el 64 x i ^^^ el 64 x i) (by decide) (by decide) hi).trans (BitVec.xor_self.trans ?_)
  apply BitVec.eq_of_getLsbD_eq; intro j hj
  rw [BitVec.getLsbD_zero, el, BitVec.getLsbD_extractLsb', zero_bit, Bool.and_false]
theorem zero_at {j : Nat} : el 8 (0 : BitVec 512) j = 0 := by
  apply BitVec.eq_of_getLsbD_eq; intro i hi; rw [el, BitVec.getLsbD_extractLsb', zero_bit, Bool.and_false]; exact BitVec.getLsbD_zero.symm
theorem Words.start (S : Words A k m z) (h : ∀ r : Fin 32, r ≠ 17 → z' r = z r) (h17 : z' 17 = 0) : Sum A k 0 m z' := by
  have e : ∀ q, (el 8 (z' 17) q).toNat = 0 := fun q => by rw [h17, zero_at]; rfl
  refine ⟨fun q hq => ?_, fun q hq => by rw [e]; exact Nat.zero_le _⟩
  have := S q hq; unfold part at *
  rw [e, h 12 (by decide), h 13 (by decide), h 14 (by decide), h 15 (by decide), h 16 (by decide)]; omega
/-- The smaller one of two, as `CMOVLT` picks it. -/
theorem slt_min {a b : Nat} (ha : a < 9223372036854775808) (hb : b < 9223372036854775808) : (if (a + 9223372036854775808) % W64 < (b + 9223372036854775808) % W64 then a else b) = min a b := by split <;> omega
theorem outer_ok {N : Nat} (rd : ∀ i, i + 8 ≤ 64 * N → Rd W (A + i) 8) (top : A + 64 * N < 281474976710656) (hN : N ≤ 256) : ∀ (n : Nat) {k : Nat} {s : St}, N - k = n → 0 < n → k ≤ N → s.r10 = n → s.r11 = A + 64 * k →
    Const s.zs.z → Words A k s.m s.zs.z → (∀ u, Same [.ax, .bx, .dx, .si, .di, .r8, .r9, .r12, .r13, .r14, .t2] s u → u.m = s.m → Const u.zs.z → Words A N u.m u.zs.z → Run code W Q ((code .histcinner).drop 43) u) →
    Run code W Q (code .histcouter) s := by
  intro n
  induction n using Nat.strongRecOn with
  | _ n ih =>
  intro k s hn n0 kn r10 r11 C S g
  uc; x1; x1; x1
  simp only [holds, Option.some.injEq, decide_eq_true_eq]
  rw [slt_min (by omega) (by omega), r10]
  obtain ⟨c, hc⟩ : ∃ c, c = min n 31 := ⟨_, rfl⟩
  rw [← hc]
  x1
  zg z0 h0
  rw [xor_self] at h0
  refine .jmp (inner_ok rd top c (k := k) (a := 0) (by omega) rfl (by dsimp only; omega) (by omega) (by omega) (by cz C) (S.start (fun r hr => by simp only [z_setz, hr, ite_false]) (by zv; exact h0)) fun u K h1 h2 h3 => ?_)
  obtain ⟨⟨ka, kb, kd, ks, ki, k8, k9, k10, k12, k13, k14, kt, _⟩, km⟩ := K
  have r10' : u.r10 = n - c := k10
  have km : u.m = s.m := km
  have l := fun z' => h3.fold (z' := z') h2 (by omega)
  uc
  zg a1 e1; zg a2 e2; zg a3 e3; zg a4 e4
  subst e1; subst e3
  x1; xj e
  · refine ih (n - c) (by omega) (k := k + c) (by omega) (by omega) (by omega) r10' h1 (by cz h2) (l _ (fun r hr => by rcases hr with rfl | rfl | rfl <;> zv) (by zv; exact e2) (by zv; exact e4)) fun v K' m' C' S' => ?_
    exact g v (same_trans (t := u) ⟨ka, kb, kd, ks, ki, k8, k9, k12, k13, k14, kt, trivial⟩ K') (m'.trans km) C' S'
  · refine g _ ⟨ka, kb, kd, ks, ki, k8, k9, k12, k13, k14, kt, trivial⟩ km (by cz h2) ?_
    rw [show N = k + c by omega]
    exact l _ (fun r hr => by rcases hr with rfl | rfl | rfl <;> zv) (by zv; exact e2) (by zv; exact e4)

/-! ### The counters -/
/-- Counter `q` of a bin, whose 64 counters of 2 bytes are at `P`: first those of the even numbers. -/
def ctr (m : Nat → Byte) (P q : Nat) : Nat := le m (P + 64 * (q % 2) + 2 * (q / 2)) 2
theorem le_two {m : Nat → Byte} {a : Nat} : le m a 2 = (m a).toNat + 256 * (m (a + 1)).toNat := by simp only [le]; omega
theorem ctr_of {m : Nat → Byte} {P q : Nat} {x : BitVec 512} (hq : q < 64) (h : ∀ i, i < 64 → m (P + 64 * (q % 2) + i) = el 8 x i) : ctr m P q = (el 16 x (q / 2)).toNat := by
  rw [ctr, le_two, h _ (by omega), Nat.add_assoc, h _ (by omega), two_at]
/-- The bytes for a quadword of bits, as the code makes them. -/
abbrev pops (z : Fin 32 → BitVec 512) (x : BitVec 512) : BitVec 512 := AMD64.popb (AMD64.affine (z 6) (AMD64.perm 8 64 (z 7) x))
theorem pops_at (C : Const z) {x : BitVec 512} {q : Nat} (hq : q < 64) : (el 8 (pops z x) q).toNat = lanes x q := by
  rw [pops, C.gf, pops_ok C.tp hq, BitVec.toNat_ofNat]; have := lanes_le (x := x) (j := q); omega
theorem part_at (C : Const z) {q : Nat} (hq : q < 64) :
    (el 8 (AMD64.bin .addb 512 (AMD64.bin .addb 512 (AMD64.bin .addb 512 (pops z (z 14)) (pops z (z 15))) (pops z (z 15))) (AMD64.shi .sllq (pops z (z 16)) 2)) q).toNat = part z q := by
  have a := lanes_le (x := z 14) (j := q); have b := lanes_le (x := z 15) (j := q); have c := lanes_le (x := z 16) (j := q)
  rw [addb_at hq, addb_at hq, addb_at hq, BitVec.toNat_add, BitVec.toNat_add, BitVec.toNat_add, four_at hq fun i hi => by rw [pops_at C hi]; have := lanes_le (x := z 16) (j := i); omega,
    pops_at C hq, pops_at C hq, pops_at C hq]
  unfold part; omega
theorem eight_at {x : BitVec 512} {j : Nat} (h : j < 32) : (el 16 (AMD64.shi .sllw x 3) j).toNat = (el 16 x j).toNat * 8 % 65536 := by
  rw [sllw_at h, BitVec.toNat_shiftLeft, Nat.shiftLeft_eq]
/-- **How often each number was there.** `t` has what the three adders still hold. -/
theorem Words.total (C : Const z) (S : Words A k m z) (hk : k ≤ 256) {t x y : BitVec 512} (ht : ∀ q, q < 64 → (el 8 t q).toNat = part z q)
    (hx : x = AMD64.bin .addw 512 (AMD64.shi .sllw (z 12) 3) (AMD64.bin .andq 512 t (z 8))) (hy : y = AMD64.bin .addw 512 (AMD64.shi .sllw (z 13) 3) (AMD64.shi .srlw t 8)) {q : Nat} (hq : q < 64) :
    word x y q = times (fun i => m (A + i)) (64 * k) q := by
  have a := S q hq; have l : times (fun i => m (A + i)) (64 * k) q ≤ 64 * k := cnt_le
  have p := ht q hq
  unfold word at a ⊢
  by_cases c : q % 2 = 0
  · simp only [c, ite_true] at a ⊢
    rw [hx, addw_at (by omega), BitVec.toNat_add, eight_at (by omega), C.ff, even_at (by omega), show 2 * (q / 2) = q by omega]; omega
  · simp only [c, ite_false] at a ⊢
    rw [hy, addw_at (by omega), BitVec.toNat_add, eight_at (by omega), odd_at (by omega), show 2 * (q / 2) + 1 = q by omega]; omega
theorem el_mem {m : Nat → Byte} {a j : Nat} (h : j < 32) : (el 16 (vec 64 fun i => m (a + i)) j).toNat = le m (a + 2 * j) 2 := by
  rw [two_at, AMD64.el_vec (by omega), AMD64.el_vec (by omega), ite_eq_left (by omega), ite_eq_left (by omega), le_two]; rfl
/-- The counters of a bin grow by how often each number was there, and nothing else changes. -/
def Grown (P : Nat) (f : Nat → Nat) (m m' : Nat → Byte) : Prop := (∀ q, q < 64 → ctr m' P q = (ctr m P q + f q) % 65536) ∧ ∀ i, ¬ (P ≤ i ∧ i < P + 128) → m' i = m i
theorem grown_ok {P : Nat} {x y : BitVec 512} : Grown P (word x y) m
    (put (put m P 64 (el 8 (AMD64.bin .addw 512 x (vec 64 fun i => m (P + i))))) (P + 64) 64 (el 8 (AMD64.bin .addw 512 y (vec 64 fun i => put m P 64 (el 8 (AMD64.bin .addw 512 x (vec 64 fun i => m (P + i)))) (P + 64 + i))))) := by
  refine ⟨fun q hq => ?_, fun i hi => by rw [put_out (by omega), put_out (by omega)]⟩
  unfold word
  by_cases c : q % 2 = 0
  · simp only [c, ite_true]
    rw [ctr_of (x := AMD64.bin .addw 512 x (vec 64 fun i => m (P + i))) hq fun i hi => by
        rw [put_out (by omega)]; unfold put; rw [ite_eq_left (by omega)]; exact congrArg _ (by omega), addw_at (by omega), BitVec.toNat_add, el_mem (by omega), ctr, c, Nat.mul_zero, Nat.add_zero, Nat.add_comm]
  · have c1 : q % 2 = 1 := by omega
    simp only [c, ite_false]
    rw [ctr_of (x := AMD64.bin .addw 512 y (vec 64 fun i => put m P 64 (el 8 (AMD64.bin .addw 512 x (vec 64 fun i => m (P + i)))) (P + 64 + i))) hq fun i hi => by
        rw [c1]; conv => lhs; unfold put
        rw [ite_eq_left (by omega)]; exact congrArg _ (by omega), addw_at (by omega), BitVec.toNat_add, el_mem (by omega), ctr, c1, Nat.mul_one, Nat.add_comm]
    rw [le_congr (m' := m) (y := P + 64 + 2 * (q / 2)) fun j hj => by rw [put_out (by omega)]]
end Minlz.Huffman.AVX512.Hist
