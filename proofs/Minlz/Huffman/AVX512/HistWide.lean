import Minlz.Huffman.AVX512.HistRound
import Minlz.Simd.AVX512.Offsets
import Minlz.Simd.AVX512.Sixteen
/-! `histAsm`: the end of a round, which adds the counters of 2 bytes to those of 4 bytes in `h`. Vector `v` of the 8 has the counters of 32 bytes, those of the
first 16 in the low halves of its elements of 4 bytes, and the others in the high halves. -/
namespace Minlz.Huffman.AVX512.Hist
open Minlz.Asm
open _root_.Minlz.AMD64 (el els el_els els_bit el_vec el_andd el_srld el_addd)
open Simd.AVX512 (el_nat le_el le_sta le_sta_off)
set_option linter.unusedSimpArgs false
variable {W : World} {Q : St → Prop} {T P D : Nat} {m m' m1 : Nat → Byte}

/-! ### Elements of 4 bytes -/
theorem el32_mem {a j : Nat} (h : j < 16) : (el 32 (vec 64 fun i => m (a + i)) j).toNat = le m (a + 4 * j) 4 := by
  rw [el_nat, show 32 * j = 8 * (4 * j) by omega, show (2 : Nat) ^ 32 = 256 ^ 4 from rfl, ← le_el]
  exact le_congr fun i hi => by rw [el_vec (by omega), ite_eq_left (by omega), Nat.add_assoc]
theorem el32_out {a j : Nat} {x : BitVec 512} (h : j < 16) : le (put m a 64 (el 8 x)) (a + 4 * j) 4 = (el 32 x j).toNat := by
  rw [le_sta (by omega) (by omega), el_nat, show 8 * (a + 4 * j - a) = 32 * j by omega]
theorem le_four {a : Nat} : le m a 4 = le m a 2 + 65536 * le m (a + 2) 2 := by simp only [le, Nat.add_assoc, Nat.reduceAdd]; omega
theorem low_half {a j : Nat} (h : j < 16) : (el 32 (AMD64.bin .andd 512 (vec 64 fun i => m (a + i)) (AMD64.all 32 (BitVec.ofNat 32 65535))) j).toNat = le m (a + 4 * j) 2 := by
  rw [el_andd h, Simd.AVX512.el_all (n := 16) (by decide) rfl h, BitVec.toNat_and, show (BitVec.ofNat 32 65535).toNat = 2 ^ 16 - 1 from rfl, Nat.and_two_pow_sub_one_eq_mod, el32_mem h, le_four]
  have := le_lt m (a + 4 * j) 2; omega
theorem high_half {a j : Nat} (h : j < 16) : (el 32 (AMD64.shi .srld (vec 64 fun i => m (a + i)) 16) j).toNat = le m (a + 4 * j + 2) 2 := by
  rw [el_srld h, BitVec.toNat_ushiftRight, Nat.shiftRight_eq_div_pow, el32_mem h, le_four]
  have := le_lt m (a + 4 * j) 2; omega

/-! ### One vector -/
/-- Vector `v` is added: 32 counters of 4 bytes have grown, and nothing else has changed. -/
def Wide (D P v : Nat) (m m' : Nat → Byte) : Prop :=
  (∀ d, d < 32 → le m' (D + 128 * v + 4 * d) 4 = (le m (D + 128 * v + 4 * d) 4 + le m (P + 64 * v + 4 * (d % 16) + 2 * (d / 16)) 2) % W32) ∧ ∀ i, ¬ (D + 128 * v ≤ i ∧ i < D + 128 * v + 128) → m' i = m i
theorem wide_mem {v : Nat} {x y : BitVec 512} {f : Nat → Byte} (hx : ∀ j, j < 16 → (el 32 x j).toNat = le m (P + 64 * v + 4 * j) 2) (hy : ∀ j, j < 16 → (el 32 y j).toNat = le m (P + 64 * v + 4 * j + 2) 2)
    (hf : ∀ i, i < 64 → f i = m (D + 128 * v + 64 + i)) :
    Wide D P v m (put (put m (D + 128 * v) 64 (el 8 (AMD64.bin .addd 512 x (vec 64 fun i => m (D + 128 * v + i))))) (D + 128 * v + 64) 64 (el 8 (AMD64.bin .addd 512 y (vec 64 f)))) := by
  refine ⟨fun d hd => ?_, fun i hi => by rw [put_out (by omega), put_out (by omega)]⟩
  by_cases c : d < 16
  · rw [le_sta_off (by omega), el32_out c, el_addd c, BitVec.toNat_add, hx d c, el32_mem c, Nat.mod_eq_of_lt c, Nat.div_eq_of_lt c]
    show _ = (_ + _) % 2 ^ 32; rw [Nat.mul_zero, Nat.add_zero, Nat.add_comm]
  · obtain ⟨j, rfl⟩ : ∃ j, d = 16 + j := ⟨d - 16, by omega⟩
    have hj : j < 16 := by omega
    have e : vec 64 f = vec 64 fun i => m (D + 128 * v + 64 + i) := AMD64.ext_el (w := 8) (n := 64) (by decide) (by decide) fun i hi => by rw [el_vec hi, el_vec hi, ite_eq_left hi, ite_eq_left hi, hf i hi]
    rw [show D + 128 * v + 4 * (16 + j) = D + 128 * v + 64 + 4 * j by omega, el32_out hj, el_addd hj, BitVec.toNat_add, hy j hj, e, el32_mem hj, show (16 + j) % 16 = j by omega, show (16 + j) / 16 = 1 by omega]
    show _ = (_ + _) % 2 ^ 32; rw [Nat.mul_one, Nat.add_comm]
/-- The code for vector `v`. The last one puts the low halves where the mask was. -/
def wideI (v : Nat) (e : Fin 32) : List (Ln Lab) :=
  [.i (.avx (.ld 64 11 ⟨.t2, none, 64 * v, 0, .x1⟩)), .i (.avx (.reg (.bin .andd 512) e 11 10 0)), .i (.avx (.reg (.shi .srld 16) 11 11 0 0)),
   .i (.avx (.binm .addd 64 e e ⟨.di, none, 128 * v, 0, .x1⟩)), .i (.avx (.st 64 ⟨.di, none, 128 * v, 0, .x1⟩ e)),
   .i (.avx (.binm .addd 64 11 11 ⟨.di, none, 128 * v + 64, 0, .x1⟩)), .i (.avx (.st 64 ⟨.di, none, 128 * v + 64, 0, .x1⟩ 11))]
/-- `h`, which is written too. -/
structure Heads (W : World) (T P D : Nat) : Prop where
  wr : ∀ a w, D ≤ a → a + w ≤ D + 1024 → 0 < w → Wr W a w
  scr : D + 1024 ≤ T ∨ T + 65536 ≤ D
  frm : D + 1024 ≤ P ∨ P + 584 ≤ D
  top : D + 1024 < 281474976710656
theorem wide1 (I : Own W T P) (H : Heads W T P D) {v : Nat} (hv : v < 8) {e : Fin 32} (he : e = 18 ∨ e = 10) {c : List (Ln Lab)} {s : St} (t2 : s.t2 = P) (di : s.di = D) (z10 : s.zs.z 10 = AMD64.all 32 (BitVec.ofNat 32 65535))
    (g : ∀ u, Same [.ax, .bx, .dx, .si, .di, .t2] s u → (∀ r : Fin 32, r ≠ 11 → r ≠ e → u.zs.z r = s.zs.z r) → Wide D P v s.m u.m → Run code W Q c u) : Run code W Q (wideI v e ++ c) s := by
  have top := I.top; have topD := H.top; have ap := H.frm
  have R : ∀ a w, D ≤ a → a + w ≤ D + 1024 → 0 < w → Rd W a w := fun a w h1 h2 h3 => .inl (H.wr a w h1 h2 h3)
  rcases he with rfl | rfl <;>
  each_goal
    simp only [wideI, List.cons_append, List.nil_append]
    zo .inl (I.frm _ 64 (by omega) (by omega) (by decide))
    z1; z1
    zo R _ 64 (by omega) (by omega) (by decide)
    zo H.wr _ 64 (by omega) (by omega) (by decide)
    zo R _ 64 (by omega) (by omega) (by decide)
    zo H.wr _ 64 (by omega) (by omega) (by decide)
    refine g _ (by same) (fun r h1 h2 => by simp only [z_setz, h1, h2, ite_false]) ?_
    dsimp only [AMD64.Zf.op]; zv
    rw [z10, t2, di, show D + (128 * v + 64) = D + 128 * v + 64 by omega]
    exact wide_mem (fun j hj => low_half hj) (fun j hj => high_half hj) fun i hi => put_out (by omega)

/-! ### All of them -/
/-- Where the counter of 2 bytes for byte `c` is. -/
def place (P c : Nat) : Nat := P + 64 * (c / 32) + 4 * (c % 16) + 2 * (c / 16 % 2)
theorem ctr_place {b q : Nat} (hq : q < 64) : ctr m (P + 128 * b) q = le m (place P (byte6 b q)) 2 := by
  have a : byte6 b q / 32 = 2 * b + q % 2 := by unfold byte6; omega
  have c : byte6 b q % 16 = q / 4 := by unfold byte6; omega
  have d : byte6 b q / 16 % 2 = q / 2 % 2 := by rw [show byte6 b q / 16 = 2 * (2 * b + q % 2) + q / 2 % 2 by unfold byte6; omega]; omega
  unfold ctr place; rw [a, c, d]; congr 1; omega
/-- The counters of the bytes below `k` have grown, and nothing else has changed. -/
def Widened (D P k : Nat) (m m' : Nat → Byte) : Prop :=
  (∀ c, c < k → le m' (D + 4 * c) 4 = (le m (D + 4 * c) 4 + le m (place P c) 2) % W32) ∧ ∀ i, ¬ (D ≤ i ∧ i < D + 4 * k) → m' i = m i
theorem Widened.step (ap : D + 1024 ≤ P ∨ P + 584 ≤ D) {v : Nat} (hv : v < 8) (h : Widened D P (32 * v) m m1) (g : Wide D P v m1 m') : Widened D P (32 * (v + 1)) m m' := by
  refine ⟨fun c hc => ?_, fun i hi => by rw [g.2 i (by omega), h.2 i (by omega)]⟩
  by_cases l : c < 32 * v
  · rw [← h.1 c l]; exact le_congr fun j hj => g.2 _ (by omega)
  · obtain ⟨d, rfl⟩ : ∃ d, c = 32 * v + d := ⟨c - 32 * v, by omega⟩
    have hd : d < 32 := by omega
    rw [show D + 4 * (32 * v + d) = D + 128 * v + 4 * d by omega, g.1 d hd, show place P (32 * v + d) = P + 64 * v + 4 * (d % 16) + 2 * (d / 16) by unfold place; omega]
    rw [le_congr (m := m1) (m' := m) (y := D + 128 * v + 4 * d) fun j hj => h.2 _ (by omega), le_congr (m := m1) (m' := m) (y := P + 64 * v + 4 * (d % 16) + 2 * (d / 16)) fun j hj => h.2 _ (by omega)]
/-- **The end of a round**, up to where it is asked whether there is another one. -/
theorem wide_ok (I : Own W T P) (H : Heads W T P D) (hD : W.args 0 = D) {s : St} (t2 : s.t2 = P) (C : Const s.zs.z)
    (g : ∀ u, Same [.ax, .bx, .dx, .si, .t2] s u → Const u.zs.z → Widened D P 256 s.m u.m → Run code W Q ((code .histflushnext).drop 68) u) : Run code W Q ((code .histflushnext).drop 9) s := by
  have ap := H.frm
  uc; x1; x1; z1; rw [hD]
  have go : ∀ {v : Nat} {e : Fin 32} {c : List (Ln Lab)} {u : St}, v < 8 → e = 18 ∨ e = 10 → u.di = D → u.zs.z 10 = AMD64.all 32 (BitVec.ofNat 32 65535) → Same [.ax, .bx, .dx, .si, .t2] s u → Const u.zs.z → Widened D P (32 * v) s.m u.m →
      (∀ w, w.di = D → (e = 18 → w.zs.z 10 = AMD64.all 32 (BitVec.ofNat 32 65535)) → Same [.ax, .bx, .dx, .si, .t2] s w → Const w.zs.z → Widened D P (32 * (v + 1)) s.m w.m → Run code W Q c w) → Run code W Q (wideI v e ++ c) u :=
    fun {v e c u} hv he di z10 K C' M k => by
      have ut : u.t2 = P := K.2.2.2.2.1.trans t2
      refine wide1 I H hv he ut di z10 fun w ⟨a1, a2, a3, a4, a5, a6, _⟩ hz M' => k w (a5.trans di) (fun h => (hz 10 (by decide) (by rw [h]; decide)).trans z10) (same_trans K ⟨a1, a2, a3, a4, a6, trivial⟩) (C'.of fun r hr => ?_) (M.step ap hv M')
      have := low9 r hr
      exact hz r this.2.1 (by rcases he with h | h <;> rw [h] <;> simp only [this, ne_eq, not_false_eq_true])
  refine go (v := 0) (by decide) (.inl rfl) rfl (by dsimp only; zv) (by same) (by cz C) ⟨fun c hc => absurd hc (by omega), fun _ _ => rfl⟩ fun s1 d1 z1 K1 C1 M1 => ?_
  refine go (v := 1) (by decide) (.inl rfl) d1 (z1 rfl) K1 C1 M1 fun s2 d2 z2 K2 C2 M2 => ?_
  refine go (v := 2) (by decide) (.inl rfl) d2 (z2 rfl) K2 C2 M2 fun s3 d3 z3 K3 C3 M3 => ?_
  refine go (v := 3) (by decide) (.inl rfl) d3 (z3 rfl) K3 C3 M3 fun s4 d4 z4 K4 C4 M4 => ?_
  refine go (v := 4) (by decide) (.inl rfl) d4 (z4 rfl) K4 C4 M4 fun s5 d5 z5 K5 C5 M5 => ?_
  refine go (v := 5) (by decide) (.inl rfl) d5 (z5 rfl) K5 C5 M5 fun s6 d6 z6 K6 C6 M6 => ?_
  refine go (v := 6) (by decide) (.inl rfl) d6 (z6 rfl) K6 C6 M6 fun s7 d7 z7 K7 C7 M7 => ?_
  exact go (v := 7) (by decide) (.inr rfl) d7 (z7 rfl) K7 C7 M7 fun s8 _ _ K8 C8 M8 => g s8 K8 C8 M8
end Minlz.Huffman.AVX512.Hist
