import Minlz.Huffman.AVX512.HistWide
/-! `histAsm`: the rows of which only some bytes are of the source, and with them a whole round. The code keeps the address and a mask of each such row, of which
there are at most two, in its frame. -/
namespace Minlz.Huffman.AVX512.Hist
open Minlz.Asm
open _root_.Minlz.AMD64 (el els el_els els_bit el_vec)
set_option linter.unusedSimpArgs false
variable {W : World} {Q : St → Prop} {T P B N p : Nat} {m m' : Nat → Byte} {a : Nat → Nat} {K : Nat → BitVec 64}

/-- How often a byte is among those that `K` picks of the 64 bytes at `a`. -/
def masked (m : Nat → Byte) (a : Nat) (K : BitVec 64) (v : Nat) : Nat := cnt (fun j => K.getLsbD j && (m (a + j)).toNat == v) 64
/-- The rows that are kept in the frame. The bytes that their masks pick can be read, and are not in what the code writes. -/
structure Ents (W : World) (T P p : Nat) (a : Nat → Nat) (K : Nat → BitVec 64) (m : Nat → Byte) : Prop where
  few : p ≤ 2
  row : ∀ i, i < p → le m (P + 544 + 16 * i) 8 = a i ∧ le m (P + 552 + 16 * i) 8 = (K i).toNat ∧ a i + 64 ≤ 281474976710656
  rd : ∀ i, i < p → ∀ j, j < 64 → (K i).getLsbD j = true → Rd W (a i + j) 1 ∧ ¬ (T ≤ a i + j ∧ a i + j < T + 65536) ∧ ¬ (P ≤ a i + j ∧ a i + j < P + 584)
/-- And with them how many there are. -/
structure Parts (W : World) (T P p : Nat) (a : Nat → Nat) (K : Nat → BitVec 64) (m : Nat → Byte) : Prop extends Ents W T P p a K m where
  num : le m (P + 576) 8 = p
theorem masked_congr {A : Nat} {k : BitVec 64} {v : Nat} (h : ∀ j, j < 64 → k.getLsbD j = true → m' (A + j) = m (A + j)) : masked m' A k v = masked m A k v := cnt_congr fun j hj => by
  cases b : k.getLsbD j with | false => rfl | true => rw [h j hj b]
/-- The bytes that a masked load leaves. -/
theorem load_at {k : BitVec 64} {f : Nat → Byte} {j : Nat} (hj : j < 64) : el 8 (AMD64.els 8 (fun i => if k.getLsbD i = true then f i else 0) 64) j = if k.getLsbD j = true then f j else 0 := el_els (by decide) (by decide) hj
theorem load_among {k : BitVec 64} {f : Nat → Byte} {v : Nat} : among k (AMD64.els 8 (fun i => if k.getLsbD i = true then f i else 0) 64) v = cnt (fun j => k.getLsbD j && (f j).toNat == v) 64 := cnt_congr fun j hj => by
  rw [load_at hj]; cases k.getLsbD j <;> rfl
theorem sum_succ {h : Nat → Nat} {n : Nat} : sum h (n + 1) = sum h n + h n := rfl
/-- What the loop over these rows leaves alone. -/
abbrev PartRegs : List R := [.dx, .t2, .si, .bx, .ax, .di]
theorem part_ok (I : Own W T P) {m0 : Nat → Byte} (S : Parts W T P p a K m0) : ∀ (r : Nat) {j : Nat} {s : St}, p - j = r → j ≤ p → s.r8 = j → s.dx = T → s.t2 = P → Const s.zs.z →
    Bins T P (cnts s) (fun b q => sum (fun i => masked m0 (a i) (K i) (byte6 b q)) j) s.m → (∀ b, b < 4 → cnts s b ≤ 64 * j) → Kept T P m0 s.m →
    (∀ u, Same PartRegs s u → Const u.zs.z → Bins T P (cnts u) (fun b q => sum (fun i => masked m0 (a i) (K i) (byte6 b q)) p) u.m → (∀ b, b < 4 → cnts u b ≤ 128) → Kept T P m0 u.m → Run code W Q (code .histpartdone) u) →
    Run code W Q (code .histpart) s := by
  have top := I.top; have ap := I.apart; have few := S.few
  intro r
  induction r with
  | zero =>
    intro j s hr hj r8 dx t2 C BB le' k g
    obtain rfl : j = p := by omega
    have num : le s.m (P + 576) 8 = j := (le_congr fun i hi => k _ (by omega) (by omega)).trans S.num
    uc
    zo .inl (I.frm _ 8 (by omega) (by omega) (by decide))
    rw [t2, num]
    xj c
    · exact g _ (by same) C BB (fun b hb => by have := le' b hb; show cnts s b ≤ _; omega) k
    · omega
  | succ r ih =>
    intro j s hr hj r8 dx t2 C BB le' k g
    have hp : j < p := by omega
    have num : le s.m (P + 576) 8 = p := (le_congr fun i hi => k _ (by omega) (by omega)).trans S.num
    obtain ⟨n1, n2, n3⟩ := S.row j hp
    have n1 : le s.m (P + 544 + 16 * j) 8 = a j := (le_congr fun i hi => k _ (by omega) (by omega)).trans n1
    have n2 : le s.m (P + 552 + 16 * j) 8 = (K j).toNat := (le_congr fun i hi => k _ (by omega) (by omega)).trans n2
    have rd := S.rd j hp
    have rm0 : s.cx ≤ 64 * j := le' 0 (by decide)
    have rm1 : s.r9 ≤ 64 * j := le' 1 (by decide)
    have rm2 : s.r10 ≤ 64 * j := le' 2 (by decide)
    have rm3 : s.r11 ≤ 64 * j := le' 3 (by decide)
    uc
    zo .inl (I.frm _ 8 (by omega) (by omega) (by decide))
    rw [t2, num]
    xj c
    · omega
    · x1; x1
      zo .inl (I.frm _ 8 (by omega) (by omega) (by decide))
      rw [show P + s.r8 * 16 + 544 = P + 544 + 16 * j by omega, n1]
      zo .inl (I.frm _ 8 (by omega) (by omega) (by decide))
      rw [show P + s.r8 * 16 + 552 = P + 552 + 16 * j by omega, n2, BitVec.ofNat_toNat, BitVec.setWidth_eq]
      zo fun i hi h => by simp only [k_setk, Fin.isValue, reduceIte] at h; exact (rd i hi h).1
      zv
      have hx : ∀ v, among (K j) (AMD64.els 8 (fun i => if (K j).getLsbD i = true then s.m (a j + i) else 0) 64) v = masked m0 (a j) (K j) v := fun v =>
        load_among.trans (masked_congr fun i hi h => k _ (by have := (rd i hi h).2.2; omega) (rd i hi h).2.1)
      have h0 : ∀ i, i < 64 → (K j).getLsbD i = false → el 8 (AMD64.els 8 (fun i => if (K j).getLsbD i = true then s.m (a j + i) else 0) 64) i = 0 := fun i hi h => by rw [load_at hi, h]; rfl
      generalize AMD64.els 8 (fun i => if (K j).getLsbD i = true then s.m (a j + i) else 0) 64 = x at *
      zg t ht
      z1; z1; z1; z1; zv
      obtain ⟨p1, p2, p3, p4⟩ := masks4 C h0 ht
      generalize AMD64.cmpb .testnm (K j) t t = K1 at *
      generalize AMD64.cmpb .eq (BitVec.allOnes 64) t (s.zs.z 3) = K2 at *
      generalize AMD64.cmpb .eq (BitVec.allOnes 64) t (s.zs.z 4) = K3 at *
      generalize AMD64.cmpb .eq (BitVec.allOnes 64) t (s.zs.z 2) = K4 at *
      have PK : ∀ b, b < 4 → Picks (K j) x b (match b with | 0 => K1 | 1 => K2 | 2 => K3 | _ => K4) := four p1 p2 p3 p4
      have o1 := ones_max (k := K1) (j := 64); have o2 := ones_max (k := K2) (j := 64); have o3 := ones_max (k := K3) (j := 64); have o4 := ones_max (k := K4) (j := 64)
      zg y hy
      zg a1 ha1; zg b1 hb1
      zo I.scr _ 64 (by omega) (by omega) (by decide)
      z1; z1; zv; rw [BitVec.ofNat_toNat, BitVec.setWidth_eq]; x1
      zg a2 ha2; zg b2 hb2
      zo I.scr _ 64 (by omega) (by omega) (by decide)
      z1; z1; zv; rw [BitVec.ofNat_toNat, BitVec.setWidth_eq]; x1
      zg a3 ha3; zg b3 hb3
      zo I.scr _ 64 (by omega) (by omega) (by decide)
      z1; z1; zv; rw [BitVec.ofNat_toNat, BitVec.setWidth_eq]; x1
      zg a4 ha4; zg b4 hb4
      zo I.scr _ 64 (by omega) (by omega) (by decide)
      z1; z1; zv; rw [BitVec.ofNat_toNat, BitVec.setWidth_eq]; x1; x1
      have H := fun e => pushed4 (T := T) (m := s.m) (m' := put (put (put (put s.m (s.dx + s.cx) 64 (el 8 b1)) (s.dx + s.r9 + 16384) 64 (el 8 b2)) (s.dx + s.r10 + 32768) 64 (el 8 b3)) (s.dx + s.r11 + 49152) 64 (el 8 b4)) (n := cnts s)
        (f := fun b => el 8 (AMD64.squeeze (match b with | 0 => K1 | 1 => K2 | 2 => K3 | _ => K4) (nums s.zs.z x) (nums s.zs.z x))) (fun b hb => by have := le' b hb; omega) e
      have H := H (by
        rw [dx, show T + s.r9 + 16384 = T + 16384 * 1 + s.r9 by omega, show T + s.r10 + 32768 = T + 16384 * 2 + s.r10 by omega, show T + s.r11 + 49152 = T + 16384 * 3 + s.r11 by omega, hb1, hb2, hb3, hb4, ha1, ha2, ha3, ha4, hy]; rfl)
      refine .jmp (ih (j := j + 1) (by omega) (by omega) (by dsimp only; omega) dx rfl (by cz C) ?_ ?_ ?_ fun u K' => g u (same_trans (by same) K'))
      · refine BB.more I (c := fun b => AMD64.ones (match b with | 0 => K1 | 1 => K2 | 2 => K3 | _ => K4) 64) (four ⟨rfl, ?_⟩ ⟨rfl, ?_⟩ ⟨rfl, ?_⟩ ⟨rfl, ?_⟩) H.1 (fun b hb i hi => H.2.1 b hb i (Nat.lt_of_lt_of_le hi ones_max)) H.2.2 fun b hb q hq => ?_
        · show s.cx + AMD64.ones K1 64 ≤ 16384; omega
        · show s.r9 + AMD64.ones K2 64 ≤ 16384; omega
        · show s.r10 + AMD64.ones K3 64 ≤ 16384; omega
        · show s.r11 + AMD64.ones K4 64 ≤ 16384; omega
        · rw [sum_succ, picked C (PK b hb) hq, hx]
      · exact four (by show s.cx + AMD64.ones K1 64 ≤ _; omega) (by show s.r9 + AMD64.ones K2 64 ≤ _; omega) (by show s.r10 + AMD64.ones K3 64 ≤ _; omega) (by show s.r11 + AMD64.ones K4 64 ≤ _; omega)
      · exact fun i h1 h2 => (H.2.2 i h2).trans (k i h1 h2)

/-! ### A round -/
/-- Memory that the code of a round writes, besides `h`. -/
def Out (T P i : Nat) : Prop := (T ≤ i ∧ i < T + 65536) ∨ (P ≤ i ∧ i < P + 584)
theorem zero_mem {P : Nat} {z : BitVec 512} (hz : z = 0) :
    (∀ i, P ≤ i → i < P + 512 → put (put (put (put (put (put (put (put m P 64 (el 8 z)) (P + 64) 64 (el 8 z)) (P + 128) 64 (el 8 z)) (P + 192) 64 (el 8 z)) (P + 256) 64 (el 8 z)) (P + 320) 64 (el 8 z)) (P + 384) 64 (el 8 z)) (P + 448) 64 (el 8 z) i = 0) ∧
    ∀ i, ¬ (P ≤ i ∧ i < P + 512) → put (put (put (put (put (put (put (put m P 64 (el 8 z)) (P + 64) 64 (el 8 z)) (P + 128) 64 (el 8 z)) (P + 192) 64 (el 8 z)) (P + 256) 64 (el 8 z)) (P + 320) 64 (el 8 z)) (P + 384) 64 (el 8 z)) (P + 448) 64 (el 8 z) i = m i := by
  have e : ∀ j, el 8 z j = 0 := fun j => by rw [hz, zero_at]
  refine ⟨fun i h1 h2 => ?_, fun i h => ?_⟩
  · simp only [put, e]; repeat' split
    all_goals first | rfl | omega
  · repeat rw [put_out (by omega)]
/-- **A round, but for its end**: it counts the rows that are kept in the frame, and then as many of the others as it may, and leaves 64 counters of 2 bytes for
each bin. -/
theorem round_ok (I : Own W T P) (S : Parts W T P p a K m) (R : Rows W T P B N) {s : St} (hm : s.m = m) (dx : s.dx = T) (t2 : s.t2 = P) (si : s.si = N) (bx : s.bx = B) (ax : 0 < N → s.ax + 64 = B + 64 * N) (C : Const s.zs.z)
    (g : ∀ (n : Nat) (u : St), n ≤ N → (0 < N → 0 < n) → u.dx = T → u.t2 = P → u.si = N - n → u.bx = B + 64 * n → (0 < N → u.ax + 64 = B + 64 * N) → Const u.zs.z → le u.m (P + 576) 8 = 0 → (∀ i, ¬ Out T P i → u.m i = m i) →
      (∀ b, b < 4 → ∀ q, q < 64 → ctr u.m (P + 128 * b) q = sum (fun i => masked m (a i) (K i) (byte6 b q)) p + times (fun i => m (B + i)) (64 * n) (byte6 b q)) → Run code W Q ((code .histflushnext).drop 9) u) :
    Run code W Q (code .histround) s := by
  have top := I.top; have ap := I.apart; have few := S.few; have topR := R.top
  uc
  zg z hz
  rw [xor_self] at hz
  iterate 8 zo I.frm _ 64 (by omega) (by omega) (by decide)
  zv; rw [t2, hm]
  obtain ⟨m1, e1⟩ : ∃ m1, m1 = put (put (put (put (put (put (put (put m P 64 (el 8 z)) (P + 64) 64 (el 8 z)) (P + 128) 64 (el 8 z)) (P + 192) 64 (el 8 z)) (P + 256) 64 (el 8 z)) (P + 320) 64 (el 8 z)) (P + 384) 64 (el 8 z)) (P + 448) 64 (el 8 z) := ⟨_, rfl⟩
  rw [← e1]
  obtain ⟨z1', k1⟩ := zero_mem (m := m) (P := P) hz
  rw [← e1] at z1' k1
  clear e1 hz
  have num : le m1 (P + 576) 8 = p := (le_congr fun i hi => k1 _ (by omega)).trans S.num
  x1; x1; x1; x1; x1
  zo .inl (I.frm _ 8 (by omega) (by omega) (by decide))
  rw [num]; nw
  x1; x1
  simp only [holds, Option.some.injEq, decide_eq_true_eq]
  rw [slt_min (by omega) (by omega), si]
  obtain ⟨n, hn⟩ : ∃ n, n = min N (1023 - p) := ⟨_, rfl⟩
  rw [← hn]
  x1; x1
  have S1 : Parts W T P p a K m1 := ⟨⟨few, fun i hi => by
    obtain ⟨a1, a2, a3⟩ := S.row i hi
    exact ⟨(le_congr fun j hj => k1 _ (by omega)).trans a1, (le_congr fun j hj => k1 _ (by omega)).trans a2, a3⟩, S.rd⟩, num⟩
  have tz : ∀ f q, times f 0 q = 0 := fun _ _ => rfl
  refine .jmp (part_ok I S1 p (j := 0) (by omega) (Nat.zero_le _) rfl dx rfl (C.of fun r h => by dsimp only; rw [z_setz, ite_eq_right (by rintro rfl; exact absurd h (by decide))]) (four ?_ ?_ ?_ ?_) (four (Nat.le_refl 0) (Nat.le_refl 0) (Nat.le_refl 0) (Nat.le_refl 0)) (fun _ _ _ => rfl) fun u K' C' BB le' k => ?_)
  iterate 4
    · refine ⟨Nat.zero_le _, fun q hq => ?_⟩
      show ctr m1 _ q + times _ 0 q = 0
      rw [tz, ctr, le_two, z1' _ (by omega) (by omega), z1' _ (by omega) (by omega)]; rfl
  obtain ⟨kd, kt, ks, kb, ka, ki, _⟩ := K'
  have ut : u.t2 = P := kt
  have ui : u.di = n := ki
  uc
  zo I.frm _ 8 (by omega) (by omega) (by decide)
  rw [ut]
  obtain ⟨m2, e2⟩ : ∃ m2, m2 = put u.m (P + 576) 8 (byteOf 0) := ⟨_, rfl⟩
  rw [← e2]
  have k2 : ∀ i, ¬ (P + 576 ≤ i ∧ i < P + 584) → m2 i = u.m i := fun i hi => by rw [e2, put_out (by omega)]
  have n2 : le m2 (P + 576) 8 = 0 := by rw [e2]; exact le_put (by decide)
  clear e2
  have km : ∀ i, ¬ Out T P i → m2 i = m i := fun i hi => by
    unfold Out at hi; rw [k2 i (by omega), k i (by omega) (by omega), k1 i (by omega)]
  have nN : n ≤ N ∧ n + p ≤ 1023 ∧ (0 < N → 0 < n) := by omega
  have ms : ∀ i, i < p → ∀ v, masked m1 (a i) (K i) v = masked m (a i) (K i) v := fun i hi v => masked_congr fun j hj h => k1 _ (by have := (S.rd i hi j hj h).2.2; omega)
  have sm : ∀ v, sum (fun i => masked m1 (a i) (K i) v) p = sum (fun i => masked m (a i) (K i) v) p := fun v => by
    obtain h | h | h : p = 0 ∨ p = 1 ∨ p = 2 := by omega
    · rw [h]; rfl
    · rw [h]; simp only [sum]; rw [ms 0 (by omega)]
    · rw [h]; simp only [sum]; rw [ms 0 (by omega), ms 1 (by omega)]
  have small : ∀ v, sum (fun i => masked m (a i) (K i) v) p ≤ 64 * p := fun v => by
    have c : ∀ i, masked m (a i) (K i) v ≤ 64 := fun i => cnt_le
    obtain h | h | h : p = 0 ∨ p = 1 ∨ p = 2 := by omega
    · rw [h]; exact Nat.le_refl 0
    · rw [h]; simp only [sum]; have := c 0; omega
    · rw [h]; simp only [sum]; have := c 0; have := c 1; omega
  refine .jmp (rows_ok (K := n) (X := N - n) (m0 := m2) (U0 := fun b q => sum (fun i => masked m (a i) (K i) (byte6 b q)) p) I R nN.1 (fun b q => by have := small (byte6 b q); omega) (fun v M e => ?_) n (k := 0) rfl
    ⟨kd.trans dx, rfl, ks, kb.trans bx, by dsimp only; rw [show u.ax = s.ax from ka]; exact ax, ui, C', fun b hb => ?_, fun b hb => ?_, fun _ _ _ => rfl⟩)
  · refine g n v nN.1 nN.2.2 M.dx M.t2 M.si M.bx M.ax M.C ?_ ?_ fun b hb q hq => ?_
    · exact (le_congr fun j hj => M.kept _ (by omega) (by omega)).trans n2
    · exact fun i hi => (M.kept i (by unfold Out at hi; omega) (by unfold Out at hi; omega)).trans (km i hi)
    · have := (M.bins b hb).2 q hq
      rw [e b hb, tz, Nat.add_zero] at this
      rw [this]; refine congrArg (_ + ·) (times_congr fun i hi => km _ ?_)
      have := R.scr (by omega); have := R.frm (by omega); unfold Out; omega
  · obtain ⟨h1, h2⟩ := BB b hb
    refine ⟨h1, fun q hq => ?_⟩
    have h2 := h2 q hq
    dsimp only at h2; rw [sm] at h2
    show ctr m2 _ q + times (fun i => m2 _) (cnts u b) q = _ + times _ 0 _
    rw [tz, Nat.add_zero, ← h2, ctr_congr (m := u.m) hq fun i a1 a2 => k2 i (by omega), times_congr (g := fun i => u.m (T + 16384 * b + i)) fun i hi => k2 _ (by omega)]
  · have := le' b hb; show cnts u b + 64 * 0 ≤ _; omega
end Minlz.Huffman.AVX512.Hist
