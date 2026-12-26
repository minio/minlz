import Minlz.Huffman.AVX512.HistSum
/-! `histAsm`: how it empties a bin. It fills the last row up with 255, which is no number, counts what is in all rows, and adds that to the bin's counters of
2 bytes. -/
namespace Minlz.Huffman.AVX512.Hist
open Minlz.Asm
open _root_.Minlz.AMD64 (el els el_els els_bit el_vec)
set_option linter.unusedSimpArgs false
variable {W : World} {Q : St → Prop} {T P b : Nat} {m m' : Nat → Byte}

/-! ### The last row -/
theorem and_top {x : Nat} (h : x < W64) : x &&& 18446744073709551552 = 64 * (x / 64) := by
  have a := Nat.and_div_two_pow (a := x) (b := 18446744073709551552) (n := 6)
  have b := Nat.and_mod_two_pow (a := x) (b := 18446744073709551552) (n := 6)
  rw [show 18446744073709551552 / 2 ^ 6 = 2 ^ 58 - 1 from rfl, Nat.and_two_pow_sub_one_eq_mod] at a
  rw [show 18446744073709551552 % 2 ^ 6 = 0 from rfl, Nat.and_zero] at b
  omega
/-- All bits from `r` up. -/
theorem high_ok {r i : Nat} (hi : i < 64) : (BitVec.ofNat 64 (18446744073709551615 * 2 ^ r)).getLsbD i = decide (r ≤ i) := by
  have e : BitVec.ofNat 64 (18446744073709551615 * 2 ^ r) = BitVec.allOnes 64 <<< r := by
    apply BitVec.eq_of_toNat_eq; rw [BitVec.toNat_shiftLeft, Nat.shiftLeft_eq, BitVec.toNat_ofNat, BitVec.toNat_allOnes]
  rw [e, BitVec.getLsbD_shiftLeft, BitVec.getLsbD_allOnes, decide_eq_true hi]
  by_cases c : i < r
  · rw [decide_eq_true c, decide_eq_false (show ¬ r ≤ i by omega)]; rfl
  · rw [decide_eq_false c, decide_eq_true (show i - r < 64 by omega), decide_eq_true (show r ≤ i by omega)]; rfl
theorem Const.ones_at {z : Fin 32 → BitVec 512} (C : Const z) {j : Nat} (hj : j < 64) : el 8 (z 1) j = 255 := by
  apply BitVec.eq_of_getLsbD_eq; intro i hi
  rw [el_bit hi, C.ones, logic_bit (by omega)]
  have : ∀ a : Bool, ∀ i, i < 8 → (255#8).getLsbD (4 * a.toNat + 2 * a.toNat + a.toNat) = (255 : BitVec 8).getLsbD i := by decide
  exact this _ i hi
theorem padded {A n q : Nat} (hq : q < 64) (h1 : ∀ i, i < n → m' (A + i) = m (A + i)) (h2 : ∀ i, n ≤ i → i < 64 * ((n + 63) / 64) → m' (A + i) = 255) :
    times (fun i => m' (A + i)) (64 * ((n + 63) / 64)) q = times (fun i => m (A + i)) n q := by
  obtain ⟨d, hd⟩ : ∃ d, 64 * ((n + 63) / 64) = n + d := ⟨64 * ((n + 63) / 64) - n, by omega⟩
  rw [hd, times_add]
  have a : times (fun i => m' (A + i)) n q = times (fun i => m (A + i)) n q := cnt_congr fun i hi => by dsimp only; rw [h1 i hi]
  have b : times (fun i => m' (A + (n + i))) d q = 0 := cnt_none fun i hi => by
    dsimp only; rw [h2 (n + i) (by omega) (by omega)]; exact beq_eq_false_iff_ne.mpr (by show 255 ≠ q; omega)
  omega

/-! ### One bin -/
/-- What it may write: the scratch buffer at `T`, and its frame at `P`. -/
structure Own (W : World) (T P : Nat) : Prop where
  scr : ∀ a w, T ≤ a → a + w ≤ T + 65536 → 0 < w → Wr W a w
  frm : ∀ a w, P ≤ a → a + w ≤ P + 584 → 0 < w → Wr W a w
  apart : T + 65536 ≤ P ∨ P + 584 ≤ T
  top : T + 65536 < 281474976710656 ∧ P + 584 < 281474976710656
theorem lanes_zero {q : Nat} : lanes 0 q = 0 := cnt_none fun _ _ => zero_bit
theorem word_zero {q : Nat} : word 0 0 q = 0 := by
  have : ∀ j, (el 16 (0 : BitVec 512) j).toNat = 0 := fun j => by
    rw [show el 16 (0 : BitVec 512) j = 0 from BitVec.eq_of_getLsbD_eq fun i hi => by rw [el, BitVec.getLsbD_extractLsb', zero_bit, Bool.and_false]; exact BitVec.getLsbD_zero.symm]; rfl
  unfold word; split <;> exact this _
theorem Words.zero {z : Fin 32 → BitVec 512} {A : Nat} (h12 : z 12 = 0) (h13 : z 13 = 0) (h14 : z 14 = 0) (h15 : z 15 = 0) (h16 : z 16 = 0) : Words A 0 m z := fun q hq => by
  unfold part; rw [h12, h13, h14, h15, h16, lanes_zero, word_zero]; rfl
/-- The rows of a bin with `n` bytes are counted, and nothing is in it any more. -/
theorem count_ok (I : Own W T P) (hb : b < 4) {n : Nat} (hn : 0 < n ∧ n ≤ 16384) {s : St} (r11 : s.r11 = T + 16384 * b) (r12 : s.r12 = P + 128 * b) (r10 : s.r10 = n) (r9 : s.r9 = b) (t2 : s.t2 = P) (C : Const s.zs.z)
    (g : ∀ u, Same [.ax, .bx, .dx, .si, .di, .r8, .r9, .t2] s u → Const u.zs.z →
      (∃ m1, Grown (P + 128 * b) (times (fun i => s.m (T + 16384 * b + i)) (64 * ((n + 63) / 64))) s.m m1 ∧ u.m = put m1 (P + 512 + 8 * b) 8 (byteOf 0)) → Run code W Q (code .histflushnext) u) :
    Run code W Q (code .histcnopad) s := by
  have top := I.top
  have kN : (n + 63) / 64 ≤ 256 := by omega
  uc; x1; z1
  rw [r10]
  zg a0 e0; zg a1 e1; zg a2 e2; zg a3 e3; zg a4 e4
  rw [xor_self] at e0 e1 e2 e3 e4
  refine .jmp (outer_ok (A := T + 16384 * b) (N := (n + 63) / 64) (fun i hi => .inl (I.scr _ 8 (by omega) (by omega) (by decide))) (by omega) (by omega) ((n + 63) / 64) (k := 0) (by omega) (by omega) (by omega) rfl r11 (by cz C)
    (Words.zero (by zv; exact e0) (by zv; exact e1) (by zv; exact e2) (by zv; exact e3) (by zv; exact e4)) fun u K km0 C' S => ?_)
  obtain ⟨ka, kb, kd, ks, ki, k8, k9, k12, k13, k14, kt, _⟩ := K
  have km : u.m = s.m := km0
  clear km0
  have u12 : u.r12 = P + 128 * b := k12.trans r12
  have u9 : u.r9 = b := k9.trans r9
  have ut : u.t2 = P := kt.trans t2
  have K : Same [.ax, .bx, .dx, .si, .di, .r8, .r9, .t2] s u := ⟨ka, kb, kd, ks, ki, k8, k9, kt, trivial⟩
  clear ka kb kd ks ki k8 k9 k12 k13 k14 kt
  uc
  zg p1 h1; zg p2 h2; zg p3 h3; zg q1 h4; zg q2 h5; zg q3 h6; zg o1 h7; zg o2 h8; zg o3 h9
  zg c1 f1; zg c2 f2; zg c3 f3; zg c4 f4
  zg x1 d1; zg y1 d2; zg v1 d3; zg x d4; zg v2 d5; zg y d6
  have et : c4 = AMD64.bin .addb 512 (AMD64.bin .addb 512 (AMD64.bin .addb 512 (pops u.zs.z (u.zs.z 14)) (pops u.zs.z (u.zs.z 15))) (pops u.zs.z (u.zs.z 15))) (AMD64.shi .sllq (pops u.zs.z (u.zs.z 16)) 2) := by
    rw [f4, f3, f2, f1, h9, h8, h7, h6, h5, h4, h3, h2, h1]
  have ex : x = AMD64.bin .addw 512 (AMD64.shi .sllw (u.zs.z 12) 3) (AMD64.bin .andq 512 c4 (u.zs.z 8)) := by rw [d4, d3, d1]
  have ey : y = AMD64.bin .addw 512 (AMD64.shi .sllw (u.zs.z 13) 3) (AMD64.shi .srlw c4 8) := by rw [d6, d5, d2]
  have pt : ∀ q, q < 64 → (el 8 c4 q).toNat = part u.zs.z q := fun q hq => by rw [et]; exact part_at C' hq
  have tot : ∀ q, q < 64 → word x y q = times (fun i => u.m (T + 16384 * b + i)) (64 * ((n + 63) / 64)) q := fun q hq =>
    Words.total (k := (n + 63) / 64) (z := u.zs.z) (t := c4) C' S kN pt ex ey hq
  clear pt et ex ey S h1 h2 h3 h4 h5 h6 h7 h8 h9 f1 f2 f3 f4 d1 d2 d3 d4 d5 d6
  zo .inl (I.frm _ 64 (by omega) (by omega) (by decide))
  zo I.frm _ 64 (by omega) (by omega) (by decide)
  zo .inl (I.frm _ 64 (by omega) (by omega) (by decide))
  zo I.frm _ 64 (by omega) (by omega) (by decide)
  zv
  zo I.frm _ 8 (by omega) (by omega) (by decide)
  have G := grown_ok (P := P + 128 * b) (x := x) (y := y) (m := s.m)
  refine .jmp (g _ (same_trans K (by same)) (by cz C') ⟨_, ⟨fun q hq => ?_, G.2⟩, ?_⟩)
  · rw [G.1 q hq, tot q hq, km]
  · dsimp only; rw [u12, km, ut, u9, show P + b * 8 + 512 = P + 512 + 8 * b by omega]

/-! ### All bins -/
/-- Bin `b` has `n b` bytes, and with its counters they are what was put into it: `U b q` times the number `q`. -/
def Bins (T P : Nat) (n : Nat → Nat) (U : Nat → Nat → Nat) (m : Nat → Byte) : Prop :=
  ∀ b, b < 4 → n b ≤ 16384 ∧ ∀ q, q < 64 → ctr m (P + 128 * b) q + times (fun i => m (T + 16384 * b + i)) (n b) q = U b q
/-- The sizes of the bins, as the frame has them during a flush. -/
def Slots (P : Nat) (n : Nat → Nat) (m : Nat → Byte) : Prop := ∀ b, b < 4 → le m (P + 512 + 8 * b) 8 = n b
/-- Nothing has changed but what a flush writes. -/
def Kept (T P : Nat) (m m' : Nat → Byte) : Prop := ∀ i, ¬ (P ≤ i ∧ i < P + 544) → ¬ (T ≤ i ∧ i < T + 65536) → m' i = m i
/-- The sizes after the bins below `k` are flushed, if they have at least `t` bytes. -/
def after (t k : Nat) (n : Nat → Nat) (b : Nat) : Nat := if b < k ∧ t ≤ n b then 0 else n b
theorem ctr_congr {A q : Nat} (hq : q < 64) (h : ∀ i, A ≤ i → i < A + 128 → m' i = m i) : ctr m' A q = ctr m A q := le_congr fun j hj => h _ (by omega) (by omega)
theorem times_congr {f g : Nat → Byte} {n q : Nat} (h : ∀ i, i < n → f i = g i) : times f n q = times g n q := cnt_congr fun i hi => by rw [h i hi]
/-- One bin is empty now, and only what belongs to it has changed. -/
theorem Bins.empty (I : Own W T P) {n : Nat → Nat} {U : Nat → Nat → Nat} (B : Bins T P n U m) (hb : b < 4) (hU : ∀ q, q < 64 → U b q < 65536)
    (h : ∀ q, q < 64 → ctr m' (P + 128 * b) q = (ctr m (P + 128 * b) q + times (fun i => m (T + 16384 * b + i)) (n b) q) % 65536)
    (k : ∀ i, ¬ (P + 128 * b ≤ i ∧ i < P + 128 * b + 128) → ¬ (P + 512 + 8 * b ≤ i ∧ i < P + 512 + 8 * b + 8) → ¬ (T + 16384 * b ≤ i ∧ i < T + 16384 * b + 16384) → m' i = m i) :
    Bins T P (fun x => if x = b then 0 else n x) U m' := fun x hx => by
  have ap := I.apart
  by_cases c : x = b
  · subst c; dsimp only; rw [ite_eq_left rfl]
    exact ⟨Nat.zero_le _, fun q hq => by rw [h q hq, (B x hx).2 q hq, Nat.mod_eq_of_lt (hU q hq)]; rfl⟩
  · obtain ⟨l, e⟩ := B x hx
    dsimp only; rw [ite_eq_right c]
    refine ⟨l, fun q hq => ?_⟩
    rw [← e q hq, ctr_congr hq fun i h1 h2 => k i (by omega) (by omega) (by omega), times_congr fun i hi => k _ (by omega) (by omega) (by omega)]
theorem bin_ok (I : Own W T P) (hb : b < 4) {n : Nat → Nat} {U : Nat → Nat → Nat} {t : Nat} (ht : 0 < t ∧ t < W64) {s : St} (r9 : s.r9 = b) (r8 : s.r8 = t) (dx : s.dx = T) (t2 : s.t2 = P) (C : Const s.zs.z) (S : Slots P n s.m)
    (B : Bins T P n U s.m) (hU : ∀ q, q < 64 → U b q < 65536)
    (g : ∀ u, Same [.ax, .bx, .dx, .si, .di, .r8, .r9, .t2] s u → Const u.zs.z → Slots P (fun x => if x = b ∧ t ≤ n b then 0 else n x) u.m → Bins T P (fun x => if x = b ∧ t ≤ n b then 0 else n x) U u.m → Kept T P s.m u.m →
      Run code W Q (code .histflushnext) u) : Run code W Q (code .histflushbin) s := by
  have top := I.top; have ap := I.apart; have nb := (B b hb).1
  uc
  zo .inl (I.frm _ 8 (by omega) (by omega) (by decide))
  rw [show s.t2 + s.r9 * 8 + 512 = P + 512 + 8 * b by omega, S b hb]
  x1; xj c
  · have e : (fun x => if x = b ∧ t ≤ n b then 0 else n x) = n := funext fun x => ite_eq_right (by omega)
    rw [e] at g
    exact g _ (by same) C S B fun _ _ _ => rfl
  · have e : (fun x => if x = b ∧ t ≤ n b then 0 else n x) = fun x => if x = b then 0 else n x := funext fun x => by simp only [show t ≤ n b by omega, and_true]
    rw [e] at g
    have fin : ∀ (m1 m2 : Nat → Byte), (∀ i, ¬ (T + 16384 * b ≤ i ∧ i < T + 16384 * b + 16384) → m1 i = s.m i) →
        (∀ q, q < 64 → times (fun i => m1 (T + 16384 * b + i)) (64 * ((n b + 63) / 64)) q = times (fun i => s.m (T + 16384 * b + i)) (n b) q) →
        (∃ m3, Grown (P + 128 * b) (times (fun i => m1 (T + 16384 * b + i)) (64 * ((n b + 63) / 64))) m1 m3 ∧ m2 = put m3 (P + 512 + 8 * b) 8 (byteOf 0)) →
        Slots P (fun x => if x = b then 0 else n x) m2 ∧ Bins T P (fun x => if x = b then 0 else n x) U m2 ∧ Kept T P s.m m2 := fun m1 m2 k1 pd ⟨m3, ⟨G, k3⟩, e2⟩ => by
      have k : ∀ i, ¬ (P + 128 * b ≤ i ∧ i < P + 128 * b + 128) → ¬ (P + 512 + 8 * b ≤ i ∧ i < P + 512 + 8 * b + 8) → ¬ (T + 16384 * b ≤ i ∧ i < T + 16384 * b + 16384) → m2 i = s.m i := fun i h1 h2 h3 => by
        rw [e2, put_out (by omega), k3 i h1, k1 i h3]
      refine ⟨fun x hx => ?_, B.empty I hb hU (fun q hq => ?_) k, fun i h1 h2 => k i (by omega) (by omega) (by omega)⟩
      · by_cases c : x = b
        · subst c; dsimp only; rw [ite_eq_left rfl, e2]
          rw [le_of (v := 0) fun j hj => by unfold put; rw [ite_eq_left (by omega)]; exact congrArg _ (by omega)]
        · dsimp only; rw [ite_eq_right c, ← S x hx]; exact le_congr fun j hj => k _ (by omega) (by omega) (by omega)
      · rw [ctr_congr (m := m3) hq fun i h1 h2 => by rw [e2, put_out (by omega)], G q hq, pd q hq, ctr_congr (m := s.m) hq fun i h1 h2 => k1 i (by omega)]
    x1; x1; x1; x1; x1; x1; x1; x1; x1; xj d
    · refine count_ok I hb (n := n b) (by omega) (by dsimp only; omega) (by dsimp only; omega) rfl r9 t2 C fun u K C' M => ?_
      obtain ⟨a1, a2, a3⟩ := fin s.m u.m (fun _ _ => rfl) (fun q hq => padded hq (fun _ _ => rfl) fun i h1 h2 => by omega) M
      exact g u (same_trans (by same) K) C' a1 a2 a3
    · x1; x1
      rw [and_top (by omega)]
      x1; x1; x1; z1
      rw [kset8]
      have mk : ∀ i, i < 64 → (BitVec.ofNat 64 (18446744073709551615 * 2 ^ (n b % 64 % 64))).getLsbD i = decide (n b % 64 ≤ i) := fun i hi => by rw [high_ok hi, Nat.mod_mod]
      zo fun i hi h => I.scr _ 1 (by omega) (by omega) (by decide)
      zv
      generalize BitVec.ofNat 64 (18446744073709551615 * 2 ^ (n b % 64 % 64)) = M at *
      have pk : ∀ i, putk s.m (64 * (n b / 64) + (s.r9 * 16384 + s.dx)) 64 M.getLsbD (el 8 (s.zs.z 1)) i = if T + 16384 * b + n b ≤ i ∧ i < T + 16384 * b + 64 * ((n b + 63) / 64) then 255 else s.m i := fun i => by
        unfold putk
        by_cases h : 64 * (n b / 64) + (s.r9 * 16384 + s.dx) ≤ i ∧ i < 64 * (n b / 64) + (s.r9 * 16384 + s.dx) + 64
        · rw [mk _ (by omega)]
          by_cases l : T + 16384 * b + n b ≤ i
          · rw [ite_eq_left ⟨h.1, h.2, decide_eq_true (by omega)⟩, ite_eq_left (by omega)]; exact C.ones_at (by omega)
          · rw [ite_eq_right fun x => absurd (of_decide_eq_true x.2.2) (by omega), ite_eq_right (by omega)]
        · rw [ite_eq_right fun x => h ⟨x.1, x.2.1⟩, ite_eq_right (by omega)]
      refine .jmp (count_ok I hb (n := n b) (by omega) (by dsimp only; omega) (by dsimp only; omega) rfl r9 t2 C fun u K C' M' => ?_)
      obtain ⟨a1, a2, a3⟩ := fin _ u.m (fun i hi => (pk i).trans (ite_eq_right (by omega))) (fun q hq => padded hq (fun i hi => (pk _).trans (ite_eq_right (by omega))) fun i h1 h2 => (pk _).trans (ite_eq_left (by omega))) M'
      exact g u (same_trans (by same) K) C' a1 a2 a3
/-- **A flush empties the bins that have at least `t` bytes**, and goes on where the row loops begin, or, with `t` = 1, at the end of the round. -/
theorem bins_ok (I : Own W T P) {U : Nat → Nat → Nat} {t : Nat} (ht : 0 < t ∧ t < W64) (hU : ∀ b, b < 4 → ∀ q, q < 64 → U b q < 65536) : ∀ (r : Nat) {b : Nat} {n : Nat → Nat} {s : St}, 4 - b = r → b < 4 → s.r9 = b → s.r8 = t → s.dx = T → s.t2 = P →
    Const s.zs.z → Slots P n s.m → Bins T P n U s.m →
    (∀ u n', Same [.ax, .bx, .dx, .si, .di, .r8, .t2] s u → Const u.zs.z → Slots P n' u.m → Bins T P n' U u.m → (∀ x, x < 4 → n' x = if b ≤ x ∧ t ≤ n x then 0 else n x) → Kept T P s.m u.m →
      Run code W Q ((code .histflushnext).drop 3) u) → Run code W Q (code .histflushbin) s := by
  intro r
  induction r with
  | zero => omega
  | succ r ih =>
  intro b n s hr hb r9 r8 dx t2 C S B g
  refine bin_ok I hb ht r9 r8 dx t2 C S B (hU b hb) fun u K C' S' B' k => ?_
  obtain ⟨ka, kb, kd, ks, ki, k8, k9, kt, _⟩ := K
  have u9 : u.r9 = b := k9.trans r9
  uc; x1; rw [u9]; x1; xj c
  · refine ih (b := b + 1) (n := fun x => if x = b ∧ t ≤ n b then 0 else n x) (by omega) (by omega) rfl (k8.trans r8) (kd.trans dx) (kt.trans t2) C' S' B' fun v n' K' C'' S'' B'' h' k' => ?_
    refine g v n' (same_trans (t := u) ⟨ka, kb, kd, ks, ki, k8, kt, trivial⟩ (same_trans (by same) K')) C'' S'' B'' (fun x hx => ?_) fun i h1 h2 => (k' i h1 h2).trans (k i h1 h2)
    rw [h' x hx]
    by_cases e : x = b
    · subst e; simp only [true_and, Nat.le_refl]; split <;> split <;> omega
    · simp only [e, false_and, ite_false]; split <;> split <;> omega
  · obtain rfl : b = 3 := by omega
    refine g _ (fun x => if x = 3 ∧ t ≤ n 3 then 0 else n x) ⟨ka, kb, kd, ks, ki, k8, kt, trivial⟩ C' S' B' (fun x hx => ?_) k
    by_cases e : x = 3
    · subst e; simp only [true_and, Nat.le_refl]
    · rw [ite_eq_right (by omega), ite_eq_right (by omega)]
end Minlz.Huffman.AVX512.Hist
