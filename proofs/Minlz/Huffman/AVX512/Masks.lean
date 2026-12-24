import Minlz.Huffman.AVX512.Step
import Minlz.Huffman.Merging
/-! The Huffman decoder with AVX-512: masks, the last bits of a map, and stores of a part of a vector. -/
namespace Minlz.Huffman.AVX512
open Minlz.Asm
open _root_.Minlz.AMD64 (el els el_els els_bit el_vec)
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {P : Prog} {ops : List Op} {k : Nat} {m0 m : Nat → Byte} {Q : St → Prop} {o : Op}

/-! ### Masks -/
theorem mask_bit {w i : Nat} : (BitVec.ofNat 64 w).getLsbD i = true ↔ i < 64 ∧ w / 2 ^ i % 2 = 1 := by
  rw [BitVec.getLsbD_ofNat, ← Nat.toNat_testBit]; cases w.testBit i <;> simp
theorem kset8 {v : Nat} : BitVec.ofNat 64 (v % 256 ^ 8) = BitVec.ofNat 64 v := by
  apply BitVec.eq_of_toNat_eq; rw [BitVec.toNat_ofNat, BitVec.toNat_ofNat]; omega
theorem ones_succ (k : BitVec 64) (i : Nat) : AMD64.ones k (i + 1) = AMD64.ones k i + if k.getLsbD i = true then 1 else 0 := by
  unfold AMD64.ones; rw [List.range_succ, List.countP_append]; rfl
theorem ones_pop {w : Nat} : ∀ {i : Nat}, i ≤ 64 → AMD64.ones (BitVec.ofNat 64 w) i = pop i w
  | 0, _ => rfl
  | i + 1, h => by
    have := Nat.mod_lt (w / 2 ^ i) (show 0 < 2 by decide)
    rw [ones_succ, ones_pop (by omega), pop_top]; refine congrArg _ ?_
    by_cases c : w / 2 ^ i % 2 = 1
    · rw [ite_eq_left (mask_bit.mpr ⟨by omega, c⟩), c]
    · rw [ite_eq_right fun x => c (mask_bit.mp x).2]; omega
theorem ones_not {a b : BitVec 64} : ∀ {n : Nat}, (∀ i, i < n → a.getLsbD i = !b.getLsbD i) → AMD64.ones a n + AMD64.ones b n = n
  | 0, _ => rfl
  | n + 1, h => by
    have := ones_not (n := n) fun i hi => h i (by omega)
    rw [ones_succ, ones_succ, h n (by omega)]; cases b.getLsbD n <;> simp <;> omega
theorem pop_all {w z n : Nat} (h : w < 2 ^ z) (hz : z ≤ n) : pop n w = pop z w := by
  obtain ⟨i, rfl⟩ := Nat.le.dest hz
  rw [pop_split, Nat.div_eq_of_lt h, pop_zero, Nat.add_zero]
/-- A mask with the low `z` bits. -/
def Low (k : BitVec 64) (z : Nat) : Prop := ∀ i, i < 64 → k.getLsbD i = decide (i < z)
theorem low_ok {z : Nat} : Low (BitVec.ofNat 64 (18446744073709551615 % 2 ^ z)) z := fun i hi => by
  rw [BitVec.getLsbD_ofNat, show 18446744073709551615 = 2 ^ 64 - 1 from rfl, Nat.testBit_mod_two_pow, Nat.testBit_two_pow_sub_one]; simp [hi]
/-- A store by such a mask. -/
theorem putk_low {m : Nat → Byte} {a z : Nat} {k : BitVec 64} {v f : Nat → Byte} (h : Low k z) (hz : z ≤ 64) (e : ∀ i, i < z → v i = f i) : putk m a 64 k.getLsbD v = put m a z f := by
  funext i; simp only [putk, put]
  by_cases c : a ≤ i ∧ i < a + z
  · rw [ite_eq_left c, ite_eq_left ⟨c.1, by omega, by rw [h _ (by omega)]; exact decide_eq_true (by omega)⟩]; exact e _ (by omega)
  · rw [ite_eq_right c, ite_eq_right]; rintro ⟨h1, h2, h3⟩
    rw [h _ (by omega)] at h3; have := of_decide_eq_true h3; omega
theorem Out.low {a z : Nat} {k : BitVec 64} (O : Out W a z) (h : Low k z) : ∀ i, i < 64 → k.getLsbD i = true → Wr W (a + i) 1 := fun i hi hb => by
  rw [h i hi] at hb; have := of_decide_eq_true hb; exact O.wr (by omega) (by omega) (by decide)

/-! ### The last bits -/
/-- The last bits, fewer than 64, whose number is in `cx`: in `k1`, with their count in `ax`, and as many ones in `k3`. -/
def restI : List (Ln Lab) := [.i (.lea .d .ax ⟨.cx, none, 7, 0, .x1⟩), .i (.shr .d .ax .ax 3), .i (.mov .q .r9 (.i 18446744073709551615)), .i (.bzhi .ax .r9 .ax), .i (.avx (.kset 8 3 .ax)),
  .i (.avx (.ldkx 1 3 ⟨.si, none, 0, 0, .x1⟩)), .i (.avx (.low 8 .ax 1)), .i (.bzhi .r9 .r9 .cx), .i (.and .q .ax .ax .r9), .i (.avx (.kset 8 1 .ax)), .i (.avx (.kset 8 3 .r9)), .i (.avx (.popcnt .ax .ax))]
theorem rest_bits {f : Nat → Byte} {c z : Nat} {x : BitVec 512} (c8 : c % 8 = 0) (z64 : z < 64) (h : ∀ i, i < (z + 7) / 8 → el 8 x i = f (c / 8 + i)) :
    Bits f c z (x.toNat % 256 ^ 8 &&& 18446744073709551615 % 2 ^ z) := fun j hj => by
  have t : ∀ x i, x / 2 ^ i % 2 = (x.testBit i).toNat := fun x i => (Nat.toNat_testBit x i).symm
  have e := congrArg (fun b => b.getLsbD (j % 8)) (h (j / 8) (by omega))
  simp only [el, BitVec.getLsbD_extractLsb', Nat.mod_lt _ (show 0 < 8 by decide), decide_true, Bool.true_and, show 8 * (j / 8) + j % 8 = j by omega] at e
  rw [bit_at c8, t, t, Nat.testBit_and, show 256 ^ 8 = 2 ^ 64 from rfl, show 18446744073709551615 = 2 ^ 64 - 1 from rfl, Nat.testBit_mod_two_pow, Nat.testBit_mod_two_pow, Nat.testBit_two_pow_sub_one]
  simp only [show j < 64 by omega, hj, decide_true, Bool.true_and, Bool.and_true]
  exact congrArg Bool.toNat e
theorem rest_num {f : Nat → Byte} {c z : Nat} {x : BitVec 512} (c8 : c % 8 = 0) (z64 : z < 64) (h : ∀ i, i < (z + 7) / 8 → el 8 x i = f (c / 8 + i)) {a : Nat} (e : a = x.toNat % 256 ^ 8 &&& 18446744073709551615 % 2 ^ z) :
    a < 18446744073709551616 ∧ Bits f c z a ∧ pop 64 a = pop z a := by
  subst e
  exact ⟨Nat.lt_of_le_of_lt Nat.and_le_left (Nat.mod_lt _ (by decide)), rest_bits c8 z64 h, pop_all (Nat.lt_of_le_of_lt Nat.and_le_right (Nat.mod_lt _ (Nat.two_pow_pos _))) (by omega)⟩
theorem rest_ok (E : Env W A P ops m0) {s : St} {S n c : Nat} {f : Nat → Byte} (K : Kept W m0 s.m) (M : Map W S n m0 f) (si : s.si = S + c / 8) (c8 : c % 8 = 0) (cx : c + s.cx = n) (z64 : s.cx < 64) {c' : List (Ln Lab)}
    (g : ∀ a b zs z cf l, a < 18446744073709551616 → Bits f c s.cx a → zs.k 1 = BitVec.ofNat 64 a → Low (zs.k 3) s.cx → (∀ r, 16 ≤ r.val → zs.z r = s.zs.z r) → pop 64 a = pop s.cx a →
      Run code W Q c' { s with ax := pop 64 a, r9 := b, zs := zs, zf := z, cf := cf, lf := l }) : Run code W Q (restI ++ c') s := by
  have mt := M.top
  have g' : ∀ a b zs z cf l, a < 18446744073709551616 → Bits f c s.cx a → zs.k 1 = BitVec.ofNat 64 a → Low (zs.k 3) s.cx → (∀ r, 16 ≤ r.val → zs.z r = s.zs.z r) → pop 64 a = pop s.cx a →
      Run code W Q c' { s with ax := AMD64.ones (BitVec.ofNat 64 a) 64, r9 := b, zs := zs, zf := z, cf := cf, lf := l } := fun a b zs z cf l h1 h2 h3 h4 h5 h6 => by
    rw [ones_pop (by decide)]; exact g a b zs z cf l h1 h2 h3 h4 h5 h6
  clear g
  unfold restI; simp only [List.cons_append, List.nil_append]
  z1; z1; z1; z1; z1
  rw [Nat.mod_eq_of_lt (show (s.cx + 7) / 8 < 256 by omega), kset8]
  have lo : Low (BitVec.ofNat 64 (18446744073709551615 % 2 ^ ((s.cx + 7) / 8))) ((s.cx + 7) / 8) := low_ok
  zo fun i hi hb => .inr (.inr (M.ro _ 1 (by omega) (by
    have := (lo i (by omega)).symm.trans hb; have := of_decide_eq_true this; omega)))
  z1; z1
  rw [Nat.mod_eq_of_lt (show s.cx < 256 by omega)]
  z1; z1; z1; z1
  obtain ⟨h1, h2, h3⟩ := rest_num (f := f) (c := c) (z := s.cx) (x := els 8 (fun i => if (BitVec.ofNat 64 (18446744073709551615 % 2 ^ ((s.cx + 7) / 8))).getLsbD i = true then s.m (s.si + i) else 0) 16) c8 z64 (fun i hi => by
    rw [el_els (by decide) (by decide) (by omega), lo i (by omega), ite_eq_left (decide_eq_true hi), si, Nat.add_assoc]; exact M.byte E K (by omega)) rfl
  refine g' _ _ _ _ _ _ h1 h2 ?_ ?_ (fun r hr => ?_) h3
  · exact kset8
  · intro i hi; exact (congrArg (·.getLsbD i) kset8).trans (low_ok i hi)
  · exact ite_eq_right fun e => by rw [e] at hr; exact absurd hr (by decide)
end Minlz.Huffman.AVX512
