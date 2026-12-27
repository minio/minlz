import Minlz.Huffman.AVX512.Verticals
import Minlz.Huffman.Natural
/-! The Huffman decoder with AVX-512: natural flat codes, 64 at a time, and the last ones by a mask. -/
namespace Minlz.Huffman.AVX512
open Minlz.Asm
open _root_.Minlz.AMD64 (el els el_els els_bit el_vec)
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {P : Prog} {ops : List Op} {n k : Nat} {m0 m : Nat → Byte} {Q : St → Prop} {o : Op} {c' : List (Ln Lab)} {s : St} {T : Nat → Byte} {d q : Nat}

/-! ### The codes of 64 values -/
/-- 8 bytes of memory in all places. -/
theorem all8 {m : Nat → Byte} {a j : Nat} (hj : j < 64) : el 8 (AMD64.all (8 * 8) (BitVec.ofNat (8 * 8) (le m a 8))) j = m (a + j % 8) := by
  apply BitVec.eq_of_getLsbD_eq; intro i hi
  rw [el_bit hi, ← byte_le m a (show j % 8 < 8 by omega)]
  refine (els_bit 64 _ (by decide) (512 / 64) _ (by decide)).trans ?_
  rw [decide_eq_true (show 8 * j + i < 64 * (512 / 64) by omega), Bool.true_and, byteOf, BitVec.getLsbD_ofNat, BitVec.getLsbD_ofNat, show 256 ^ (j % 8) = 2 ^ (8 * (j % 8)) by rw [Nat.pow_mul], Nat.testBit_div_two_pow]
  rw [decide_eq_true (show (8 * j + i) % 64 < 8 * 8 by omega), decide_eq_true hi]; simp only [Bool.true_and]; congr 1; omega
/-- 8 bits of a quadword that does not go around at its end. -/
theorem shift_bit {c x : BitVec 512} {j r i : Nat} (hj : j < 64) (hr : (el 8 c j).toNat = r) (h : r + i < 64) (hi : i < 8) : (el 8 (AMD64.multishift c x) j).getLsbD i = (el 8 x (j / 8 * 8 + (r + i) / 8)).getLsbD ((r + i) % 8) := by
  rw [AMD64.multishift, el_els (by decide) (by decide) hj]; dsimp only
  rw [hr, Nat.mod_eq_of_lt (show r < 64 by omega), BitVec.getLsbD_setWidth, BitVec.getLsbD_rotateRight, el_bit (by omega), decide_eq_true hi, Bool.true_and]
  rw [Nat.mod_eq_of_lt (show r < 64 by omega), ite_eq_left (show i < 64 - r by omega)]
  simp only [el, BitVec.getLsbD_extractLsb', show r + i < 64 from h, decide_true, Bool.true_and]
  congr 1; omega
/-- What `z14` and `z15` have for `d` bits. -/
structure Moves (d : Nat) (z : Fin 32 → BitVec 512) : Prop where
  shuf : ∀ i, i < 64 → el 8 (z 14) i = natShuf (64 * (d - 2) + i)
  ctrl : ∀ i, i < 64 → el 8 (z 15) i = natCtrl (8 * (d - 2) + i % 8)
theorem codes_ok {f : Nat → Byte} {x S C : BitVec 512} {need j : Nat} (d2 : 2 ≤ d) (d7 : d ≤ 7) (hS : ∀ i, i < 64 → el 8 S i = natShuf (64 * (d - 2) + i)) (hC : ∀ i, i < 64 → el 8 C i = natCtrl (8 * (d - 2) + i % 8))
    (hX : ∀ i, i < need → el 8 x i = f (8 * (q * d) + i)) (hj : j < 64) (h : j * d + d ≤ 8 * need) : (el 8 (AMD64.multishift C (AMD64.perm 8 64 S x)) j).toNat % 2 ^ d = Huffman.code f (natural d (64 * q + j)) d := by
  have jd : j * d = 8 * (j / 8 * d) + j % 8 * d := by
    rw [← Nat.mul_assoc, ← Nat.add_mul, Nat.mul_comm 8, Nat.div_add_mod']
  have l1 : j / 8 * d ≤ 7 * 7 := Nat.mul_le_mul (by omega) d7
  have l2 : j % 8 * d ≤ 7 * 7 := Nat.mul_le_mul (by omega) d7
  have r : (el 8 C j).toNat = j % 8 * d := by
    rw [hC j hj, natCtrl, show (8 * (d - 2) + j % 8) / 8 + 2 = d by omega, show (8 * (d - 2) + j % 8) % 8 = j % 8 by omega, BitVec.toNat_ofNat, Nat.mul_comm]; omega
  rw [code_of (X := (el 8 (AMD64.multishift C (AMD64.perm 8 64 S x)) j).toNat) (a := 0) fun i hi => ?_, Nat.pow_zero, Nat.div_one]
  rw [Nat.zero_add, ← Nat.toNat_testBit]
  have b := shift_bit (x := AMD64.perm 8 64 S x) (i := i) hj r (by omega) (by omega)
  have e : (el 8 S (j / 8 * 8 + (j % 8 * d + i) / 8)).toNat % 64 = j / 8 * d + (j % 8 * d + i) / 8 := by
    rw [hS _ (by omega), natShuf, show (64 * (d - 2) + (j / 8 * 8 + (j % 8 * d + i) / 8)) / 64 + 2 = d by omega, show (64 * (d - 2) + (j / 8 * 8 + (j % 8 * d + i) / 8)) % 64 / 8 = j / 8 by omega,
      show (64 * (d - 2) + (j / 8 * 8 + (j % 8 * d + i) / 8)) % 8 = (j % 8 * d + i) / 8 by omega, BitVec.toNat_ofNat, Nat.mul_comm d]; omega
  rw [perm_at (by decide) (by omega), e, hX _ (by omega)] at b
  refine Eq.trans ?_ (congrArg Bool.toNat b).symm
  unfold bit natural
  rw [BitVec.getLsbD, Nat.toNat_testBit, show ((64 * q + j) * d + i) = 64 * (q * d) + (j * d + i) by rw [Nat.add_mul, Nat.mul_assoc, Nat.add_assoc], jd]
  rw [show (64 * (q * d) + (8 * (j / 8 * d) + j % 8 * d + i)) / 8 = 8 * (q * d) + (j / 8 * d + (j % 8 * d + i) / 8) by omega, show (64 * (q * d) + (8 * (j / 8 * d) + j % 8 * d + i)) % 8 = (j % 8 * d + i) % 8 by omega]

/-! ### The values -/
/-- From the bytes in `z0` to the values of the codes, in `z0`. -/
def valsI (d : Nat) : List (Ln Lab) :=
  if d = 8 then [.i (.avx (.b2m 4 0)), .i (.avx (.reg .mov 1 0 0 0)), .i (.avx (.reg .permi2b 0 10 11 0)), .i (.avx (.reg .permi2b 1 12 13 0)), .i (.avx (.reg .blendb 0 0 1 4))]
  else [.i (.avx (.reg .permb 0 14 0 0)), .i (.avx (.reg .multishift 0 15 0 0)), .i (.avx (.reg (if d = 7 then .permi2b else .permb) 0 (if d = 7 then 10 else 0) (if d = 7 then 11 else 10) 0))]
/-- What the registers have throughout: for 8 bits, four parts of the table. -/
def Ready (d : Nat) (T : Nat → Byte) (z : Fin 32 → BitVec 512) : Prop :=
  if d = 8 then ∀ j, j < 64 → el 8 (z 10) j = T j ∧ el 8 (z 11) j = T (64 + j) ∧ el 8 (z 12) j = T (128 + j) ∧ el 8 (z 13) j = T (192 + j) else Held d T z ∧ Moves d z
theorem Ready.of {z z' : Fin 32 → BitVec 512} (H : Ready d T z) (h : ∀ r : Fin 32, 10 ≤ r.val → z' r = z r) : Ready d T z' := by
  unfold Ready at *; split
  · next c => rw [ite_eq_left c] at H; rw [h 10 (by decide), h 11 (by decide), h 12 (by decide), h 13 (by decide)]; exact H
  · next c => rw [ite_eq_right c] at H; exact ⟨H.1.of fun r a _ => h r a, ⟨by rw [h 14 (by decide)]; exact H.2.shuf, by rw [h 15 (by decide)]; exact H.2.ctrl⟩⟩
theorem perm2_at {X a b : BitVec 512} {U : Nat → Byte} {j : Nat} (ha : ∀ j, j < 64 → el 8 a j = U j) (hb : ∀ j, j < 64 → el 8 b j = U (64 + j)) (hj : j < 64) : el 8 (AMD64.permi2b X a b) j = U ((el 8 X j).toNat % 128) :=
  look7_at (T := U) (fun j hj => ⟨ha j hj, hb j hj⟩) hj
theorem tops_bit {x : BitVec 512} {j : Nat} (hj : j < 64) : (AMD64.tops x).getLsbD j = decide (128 ≤ (el 8 x j).toNat) := by
  rw [AMD64.tops, AMD64.bits, BitVec.getLsbD_setWidth, els_bit 1 _ (by decide) 64 _ (by decide), Nat.div_one, Nat.mod_one, decide_eq_true hj, Bool.true_and, Bool.true_and]
  have lt := (el 8 x j).isLt
  refine Eq.trans (b := (el 8 x j).getLsbD 7) (by cases (el 8 x j).getLsbD 7 <;> rfl) ?_
  rw [BitVec.getLsbD, Nat.testBit_eq_decide_div_mod_eq]; exact decide_eq_decide.mpr (by omega)
/-- A lookup of whole bytes: the four parts of the table, two of them at a time. -/
theorem look8_at {X a b c d : BitVec 512} {T : Nat → Byte} {j : Nat} (R : ∀ j, j < 64 → el 8 a j = T j ∧ el 8 b j = T (64 + j) ∧ el 8 c j = T (128 + j) ∧ el 8 d j = T (192 + j)) (hj : j < 64) :
    el 8 (AMD64.pick 8 (AMD64.tops X) (AMD64.permi2b X c d) (AMD64.permi2b X a b)) j = T (el 8 X j).toNat := by
  have lt := (el 8 X j).isLt
  refine (el_els (n := 64) (by decide) (by decide) hj).trans ?_
  refine Eq.trans (b := if (AMD64.tops X).getLsbD j = true then el 8 (AMD64.permi2b X c d) j else el 8 (AMD64.permi2b X a b) j) rfl ?_
  rw [tops_bit hj, perm2_at (U := T) (fun j h => (R j h).1) (fun j h => (R j h).2.1) hj, perm2_at (U := fun i => T (128 + i)) (fun j h => (R j h).2.2.1) (fun j h => (R j h).2.2.2.trans (congrArg T (by omega))) hj]
  by_cases t : 128 ≤ (el 8 X j).toNat
  · rw [ite_eq_left (decide_eq_true t)]; exact congrArg T (by omega)
  · rw [ite_eq_right (by rw [decide_eq_false t]; decide)]; exact congrArg T (by omega)
theorem vals_ok {f : Nat → Byte} {need : Nat} (d2 : 2 ≤ d) (d8 : d ≤ 8) (H : Ready d T s.zs.z) (hX : ∀ i, i < need → el 8 (s.zs.z 0) i = f (8 * (q * d) + i))
    (g : ∀ zs, Ready d T zs.z → (∀ r : Fin 8, r.val < 4 → zs.k r = s.zs.k r) → (∀ j, j < 64 → j * d + d ≤ 8 * need → el 8 (zs.z 0) j = T (Huffman.code f (natural d (64 * q + j)) d)) → Run code W Q c' { s with zs := zs }) :
    Run code W Q (valsI d ++ c') s := by
  unfold valsI
  by_cases c : d = 8
  · subst c
    rw [ite_eq_left rfl]; simp only [List.cons_append, List.nil_append]
    have R := H; unfold Ready at R; rw [ite_eq_left rfl] at R
    z1; z1; z1; z1; z1
    refine g _ (H.of fun r hr => ?_) (fun r hr => ?_) fun j hj h => ?_
    · have h0 : r ≠ 0 := Fin.ne_of_val_ne (by omega); have h1 : r ≠ 1 := Fin.ne_of_val_ne (by omega)
      simp only [Zs.setz, Zs.setk, h0, h1, ite_false]
    · have h4 : r ≠ 4 := Fin.ne_of_val_ne (by omega)
      simp only [Zs.setz, Zs.setk, h4, ite_false]
    · have x := hX j (by omega)
      rw [show 8 * (q * 8) + j = 64 * q + j by omega] at x
      rw [code8, ← x]; exact look8_at R hj
  · have d7 : d ≤ 7 := by omega
    rw [ite_eq_right c]; simp only [List.cons_append, List.nil_append]
    have R := H; unfold Ready at R; rw [ite_eq_right c] at R
    obtain ⟨R1, R2⟩ := R
    z1; z1; z1
    have cd := fun j hj h => codes_ok (f := f) (x := s.zs.z 0) (q := q) (j := j) d2 d7 R2.shuf R2.ctrl hX hj h
    refine g _ (H.of fun r hr => ?_) (fun r hr => rfl) fun j hj h => ?_
    · have h0 : r ≠ 0 := Fin.ne_of_val_ne (by omega)
      simp only [Zs.setz, h0, ite_false]
    · rw [← cd j hj h, setz_same]
      unfold Held at R1
      by_cases c7 : d = 7
      · subst c7
        rw [ite_eq_left rfl] at R1; exact look7_at R1 hj
      · rw [ite_eq_right c7] at R1
        simp only [c7, ite_false]
        refine (perm_at (n := 64) (by decide) hj).trans ((R1 _ (Nat.mod_lt _ (by decide))).trans (congrArg T ?_))
        exact Nat.mod_mod_of_dvd _ (show 2 ^ d ∣ 2 ^ 6 from Nat.pow_dvd_pow 2 (by omega))

/-! ### The loops -/
/-- What a natural step has throughout. -/
structure Nats (W : World) (A : Adrs) (P : Prog) (ops : List Op) (m0 m : Nat → Byte) (o : Op) : Prop where
  E : Env W A P ops m0
  kp : Kept W m0 m
  fits : o.Fits P
  lt : o.k < 4294967296 ∧ o.bm < 4294967296
  d2 : 2 ≤ o.d
  d8 : o.d ≤ 8
  bm : o.bm + (o.k * o.d + 7) / 8 ≤ P.blockLen
/-- After `64 q` values. -/
structure Nt (A : Adrs) (P : Prog) (n k : Nat) (m : Nat → Byte) (o : Op) (T : Nat → Byte) (q : Nat) (s : St) : Prop where
  F : Fixed A P n k s
  dx : s.dx = o.at A + 64 * q
  si : s.si = A.blk + o.bm + 8 * (q * o.d)
  cx : 64 * q + s.cx = o.k
  R : Ready o.d T s.zs.z
  k1 : o.d ≠ 8 → Low (s.zs.k 1) (8 * o.d)
  m : s.m = put m (o.at A) (64 * q) (vnat P o T)
theorem Nt.kept (H : Nats W A P ops m0 m o) (V : Nt A P n k m o T q s) : Kept W m0 s.m := by
  rw [V.m]; exact (H.E.out H.fits).kept H.kp (by have := V.cx; omega)
/-- The bytes of the codes that are left can be read. -/
theorem Nt.rd (H : Nats W A P ops m0 m o) (V : Nt A P n k m o T q s) {i z : Nat} (z0 : 0 < z) (h : i + z ≤ (s.cx * o.d + 7) / 8) :
    W.ro (s.si + i) z ∧ (∀ j, j < z → s.m (s.si + i + j) = o.region P (8 * (q * o.d) + (i + j))) ∧ s.si + i + z < 281474976710656 := by
  have bm := H.bm; have si := V.si; have bt := H.E.top
  rw [← V.cx, Nat.add_mul, Nat.mul_assoc] at bm
  have ro := H.E.blk (s.si + i) z (by omega) (by omega)
  refine ⟨ro, fun j hj => ?_, by omega⟩
  rw [H.E.byte (V.kept H) ro hj, Op.region, H.E.block]; exact congrArg m0 (by omega)
structure NNames (d : Nat) (l t : Lab) : Prop where
  loop : code l = .i (.avx (if d = 8 then .ld 64 0 ⟨.si, none, 0, 0, .x1⟩ else .ldk 0 1 ⟨.si, none, 0, 0, .x1⟩)) :: (valsI d ++ [.i (.avx (.st 64 ⟨.dx, none, 0, 0, .x1⟩ 0)), .i (.add .q .si .si (.i (8 * d))), .i (.add .q .dx .dx (.i 64)),
    .i (.avx2 (.subs .cx 64)), .i (.cmp .q .cx (.i 64)), .jcc .ae l, .jmp t])
  tail : code t = .i (.tst .q .cx) :: .jcc .e .advance :: .i (.mov .q .r9 (.i 18446744073709551615)) :: ((if d = 8 then [.i (.bzhi .r9 .r9 .cx), .i (.avx (.kset 8 3 .r9)), .i (.avx (.ldk 0 3 ⟨.si, none, 0, 0, .x1⟩))]
    else [.i (.avx2 (.muli .ax .cx d)), .i (.add .q .ax .ax (.i 7)), .i (.avx2 (.shr .ax 3)), .i (.bzhi .ax .r9 .ax), .i (.avx (.kset 8 2 .ax)), .i (.bzhi .r9 .r9 .cx), .i (.avx (.kset 8 3 .r9)), .i (.avx (.ldk 0 2 ⟨.si, none, 0, 0, .x1⟩))]) ++
    (valsI d ++ [.i (.avx (.stk ⟨.dx, none, 0, 0, .x1⟩ 3 0)), .jmp .advance]))
variable {l t : Lab}
theorem nloop_ok (N : NNames o.d l t) (H : Nats W A P ops m0 m o) (g : ∀ {q : Nat} {u : St}, u.cx < 64 → Nt A P n k m o T q u → Run code W Q (code t) u) :
    ∀ (r : Nat) {q : Nat} {s : St}, s.cx = r → 64 ≤ r → Nt A P n k m o T q s → Run code W Q (code l) s := by
  intro r
  induction r using Nat.strongRecOn with
  | _ r ih =>
  intro q s hr r64 V
  have cx := V.cx; have dx := V.dx; have out := H.E.out H.fits; have top := H.E.outTop H.fits; have lt := H.lt; have d2 := H.d2; have d8 := H.d8
  have md : 64 * o.d ≤ s.cx * o.d := Nat.mul_le_mul_right _ (by omega)
  obtain ⟨ro, val, tp⟩ := V.rd H (i := 0) (z := 8 * o.d) (by omega) (by omega)
  simp only [Nat.add_zero, Nat.zero_add] at ro val tp
  -- the bytes are in `z0`
  have go : ∀ zs : Zs, (∀ i, i < 8 * o.d → el 8 (zs.z 0) i = o.region P (8 * (q * o.d) + i)) → (∀ r : Fin 32, 10 ≤ r.val → zs.z r = s.zs.z r) → zs.k 1 = s.zs.k 1 →
      Run code W Q (valsI o.d ++ [.i (.avx (.st 64 ⟨.dx, none, 0, 0, .x1⟩ 0)), .i (.add .q .si .si (.i (8 * o.d))), .i (.add .q .dx .dx (.i 64)), .i (.avx2 (.subs .cx 64)), .i (.cmp .q .cx (.i 64)), .jcc .ae l, .jmp t]) { s with zs := zs } := fun zs h1 h2 h3 => by
    refine vals_ok (need := 8 * o.d) d2 d8 (V.R.of h2) h1 fun zs' R kk hv => ?_
    dsimp only
    zo (out.wr (a := s.dx) (w := 64) (by omega) (by omega) (by decide))
    x1; x1; z1; x1
    have next : ∀ u : St, Fixed A P n k u → u.dx = s.dx + 64 → u.si = s.si + 8 * o.d → u.cx = s.cx - 64 → u.zs = zs' → u.m = put s.m s.dx 64 (el 8 (zs'.z 0)) → Nt A P n k m o T (q + 1) u := fun u F e1 e2 e3 e4 e5 => by
      refine ⟨F, by omega, ?_, by omega, by rw [e4]; exact R, fun c => ?_, ?_⟩
      · rw [e2, V.si, Nat.add_mul, Nat.mul_add, Nat.one_mul]; omega
      · rw [e4, kk 1 (by decide)]; dsimp only; rw [h3]; exact V.k1 c
      · rw [e5, put_more V.m dx fun x hx => hv x hx ?_, Nat.mul_add]
        have : x * o.d + o.d ≤ 64 * o.d := by rw [← Nat.succ_mul]; exact Nat.mul_le_mul_right _ hx
        omega
    xj c
    · exact ih (s.cx - 64) (by omega) rfl (by omega) (next _ (fixed V.F) rfl rfl rfl rfl rfl)
    · exact .jmp (g (by dsimp only; omega) (next _ (fixed V.F) rfl rfl rfl rfl rfl))
  rw [N.loop]
  by_cases c : o.d = 8
  · rw [ite_eq_left c]
    zr (by rw [c] at ro; exact ro)
    refine go _ (fun i hi => ?_) (fun r hr => setz_ne (Fin.ne_of_val_ne (by omega))) rfl
    exact (el_vec (by omega)).trans ((ite_eq_left (by omega)).trans (val i hi))
  · rw [ite_eq_right c]
    have lo := V.k1 c
    zo fun i hi hb => .inr (.inr (by
      have := of_decide_eq_true ((lo i hi).symm.trans hb)
      exact (V.rd H (i := i) (z := 1) (by decide) (by omega)).1))
    refine go _ (fun i hi => ?_) (fun r hr => setz_ne (Fin.ne_of_val_ne (by omega))) rfl
    exact (el_els (by decide) (by decide) (by omega)).trans ((ite_eq_left ((lo i (by omega)).trans (decide_eq_true hi))).trans (val i hi))
theorem ntail_ok (N : NNames o.d l t) (H : Nats W A P ops m0 m o) (g : Goes W Q A P n k (put m (o.at A) o.k (vnat P o T))) (c64 : s.cx < 64) (V : Nt A P n k m o T q s) : Run code W Q (code t) s := by
  have cx := V.cx; have dx := V.dx; have out := H.E.out H.fits; have top := H.E.outTop H.fits; have lt := H.lt; have d2 := H.d2; have d8 := H.d8
  have md : s.cx * o.d ≤ 63 * 8 := Nat.mul_le_mul (by omega) d8
  rw [N.tail]; x1; xj h
  · exact g _ (fixed V.F) (by dsimp only; rw [V.m, show 64 * q = o.k by omega])
  · have cd : s.cx * 1 ≤ s.cx * o.d := Nat.mul_le_mul_left _ (by omega)
    have O : Out W s.dx s.cx := out.sub (by omega) (by omega)
    x1
    have go : ∀ (zs : Zs) (u : St), (∀ i, i < (s.cx * o.d + 7) / 8 → el 8 (zs.z 0) i = o.region P (8 * (q * o.d) + i)) → (∀ r : Fin 32, 10 ≤ r.val → zs.z r = s.zs.z r) → Low (zs.k 3) s.cx → u.zs = zs → Fixed A P n k u → u.dx = s.dx → u.m = s.m →
        Run code W Q (valsI o.d ++ [.i (.avx (.stk ⟨.dx, none, 0, 0, .x1⟩ 3 0)), .jmp .advance]) u := fun zs u h1 h2 h3 e1 F e2 e3 => by
      subst e1
      refine vals_ok (need := (s.cx * o.d + 7) / 8) d2 d8 (V.R.of h2) h1 fun zs' R kk hv => ?_
      have lo : Low (zs'.k 3) s.cx := by rw [kk 3 (by decide)]; exact h3
      zo Out.low (by rw [e2]; exact O) lo
      refine .jmp (g _ (fixed F) ?_)
      rw [e2, e3, putk_low (f := fun j => vnat P o T (64 * q + j)) lo (by omega) fun j hj => hv j (by omega) ?_, put_more V.m dx fun _ _ => rfl, cx]
      have : j * o.d + o.d ≤ s.cx * o.d := by rw [← Nat.succ_mul]; exact Nat.mul_le_mul_right _ hj
      omega
    have sb := (V.rd H (i := 0) (z := 1) (by decide) (by omega)).2.2
    have ld : ∀ (K2 _ : BitVec 64), Low K2 ((s.cx * o.d + 7) / 8) → ∀ i, i < (s.cx * o.d + 7) / 8 → el 8 (els 8 (fun i => if K2.getLsbD i = true then s.m (s.si + i) else 0) 64) i = o.region P (8 * (q * o.d) + i) := fun K2 _ lo i hi =>
      (el_els (by decide) (by decide) (by omega)).trans ((ite_eq_left ((lo i (by omega)).trans (decide_eq_true hi))).trans ((V.rd H (i := i) (z := 1) (by decide) (by omega)).2.1 0 (by decide)))
    have rk : ∀ {K2 : BitVec 64}, Low K2 ((s.cx * o.d + 7) / 8) → ∀ i, i < 64 → K2.getLsbD i = true → W.ro (s.si + i) 1 := fun lo i hi hb => by
      have := of_decide_eq_true ((lo i hi).symm.trans hb)
      exact (V.rd H (i := i) (z := 1) (by decide) (by omega)).1
    by_cases c : o.d = 8
    · have nb : (s.cx * o.d + 7) / 8 = s.cx := by rw [c]; omega
      rw [ite_eq_left c]; simp only [List.cons_append, List.nil_append]
      z1; z1; rw [Nat.mod_eq_of_lt (show s.cx < 256 by omega), kset8]
      have lo : Low (BitVec.ofNat 64 (18446744073709551615 % 2 ^ s.cx)) ((s.cx * o.d + 7) / 8) := by rw [nb]; exact low_ok
      zo fun i hi hb => .inr (.inr (rk lo i hi hb))
      refine go _ _ ?_ (fun r hr => ?_) ?_ rfl (fixed V.F) rfl rfl
      · exact ld _ 0 lo
      · exact setz_ne (Fin.ne_of_val_ne (by omega))
      · rw [nb] at lo; exact lo
    · rw [ite_eq_right c]; simp only [List.cons_append, List.nil_append]
      z1; x1; z1; z1; z1; rw [Nat.mod_eq_of_lt (show (s.cx * o.d + 7) / 8 < 256 by omega), kset8]
      have lo : Low (BitVec.ofNat 64 (18446744073709551615 % 2 ^ ((s.cx * o.d + 7) / 8))) ((s.cx * o.d + 7) / 8) := low_ok
      z1; z1; rw [Nat.mod_eq_of_lt (show s.cx < 256 by omega), kset8]
      zo fun i hi hb => .inr (.inr (rk lo i hi hb))
      refine go _ _ ?_ (fun r hr => ?_) ?_ rfl (fixed V.F) rfl rfl
      · exact ld _ 0 lo
      · exact setz_ne (Fin.ne_of_val_ne (by omega))
      · exact (low_ok : Low (BitVec.ofNat 64 (18446744073709551615 % 2 ^ s.cx)) s.cx)

/-! ### The beginning -/
def nlab : Nat → Lab × Lab × Lab | 2 => (.natd2, .natd2loop, .natd2tail) | 3 => (.natd3, .natd3loop, .natd3tail) | 4 => (.natd4, .natd4loop, .natd4tail) | 5 => (.natd5, .natd5loop, .natd5tail) | 6 => (.natd6, .natd6loop, .natd6tail) | 7 => (.natd7, .natd7loop, .natd7tail) | _ => (.nat, .natd8loop, .natd8tail)
set_option maxRecDepth 20000 in
theorem nnames (d2 : 2 ≤ d) (d8 : d ≤ 8) : NNames d (nlab d).2.1 (nlab d).2.2 := by
  obtain rfl | rfl | rfl | rfl | rfl | rfl | rfl : d = 2 ∨ d = 3 ∨ d = 4 ∨ d = 5 ∨ d = 6 ∨ d = 7 ∨ d = 8 := by omega
  all_goals exact ⟨rfl, rfl⟩
def firstI (l t : Lab) : List (Ln Lab) := [.i (.cmp .q .cx (.i 64)), .jcc .b t, .jmp l]
set_option maxRecDepth 20000 in
theorem code_head (d2 : 2 ≤ d) (d7 : d ≤ 7) : code (nlab d).1 = tabI d ++ (.i (.avx (.ldgo 64 14 2 (64 * (d - 2)))) :: .i (.avx (.bcgo 8 15 3 (8 * (d - 2)))) :: .i (.mov .q .ax (.i (2 ^ (8 * d) - 1))) :: .i (.avx (.kset 8 1 .ax)) ::
    firstI (nlab d).2.1 (nlab d).2.2) := by
  obtain rfl | rfl | rfl | rfl | rfl | rfl : d = 2 ∨ d = 3 ∨ d = 4 ∨ d = 5 ∨ d = 6 ∨ d = 7 := by omega
  all_goals rfl
set_option maxRecDepth 20000 in
theorem code_nat : code .nat = [.i (.ld 1 .r11 ⟨.bx, none, 2, 0, .x1⟩), .i (.lea .d .ax ⟨.r11, none, 0, 2, .x1⟩), .i (.cmp .d .ax (.i 6)), .jcc .a .fail,
  .i (.mov .q .ax (.r .cx)), .i (.mul .ax .ax .r11), .i (.add .q .ax .ax (.i 7)), .i (.avx2 (.shr .ax 3))] ++ (AMD64.rankI .fail ++ (AMD64.dispI (fun d => (nlab d).1) [2, 3, 4, 5, 6, 7] ++
    ([.i (.avx (.ld 64 10 ⟨.r12, none, 0, 0, .x1⟩)), .i (.avx (.ld 64 11 ⟨.r12, none, 64, 0, .x1⟩)), .i (.avx (.ld 64 12 ⟨.r12, none, 128, 0, .x1⟩)), .i (.avx (.ld 64 13 ⟨.r12, none, 192, 0, .x1⟩))] ++ firstI .natd8loop .natd8tail))) := rfl
theorem first_ok (N : NNames o.d l t) (H : Nats W A P ops m0 m o) (g : Goes W Q A P n k (put m (o.at A) o.k (vnat P o T))) (F : Fixed A P n k s) (dx : s.dx = o.at A) (si : s.si = A.blk + o.bm) (cx : s.cx = o.k) (R : Ready o.d T s.zs.z)
    (k1 : o.d ≠ 8 → Low (s.zs.k 1) (8 * o.d)) (hm : s.m = m) : Run code W Q (firstI l t) s := by
  have V : ∀ z cf lf, Nt A P n k m o T 0 { s with zf := z, cf := cf, lf := lf } := fun z cf lf => ⟨fixed F, by dsimp only; omega, by dsimp only; omega, by dsimp only; omega, R, k1, by dsimp only; rw [hm, Nat.mul_zero, put_nil]⟩
  unfold firstI
  x1; xj c
  · exact ntail_ok N H g (by exact c) (V _ _ _)
  · exact .jmp (nloop_ok N H (fun c V => ntail_ok N H g c V) _ rfl (by dsimp only; omega) (V _ _ _))
theorem nat_ok (E : Env W A P ops m0) (TB : Tab W m0) (K : Kept W m0 m) (hk : k < ops.length) (R : Rec m0 (A.ops + 32 * k) o) (fits : o.Fits P) (kd : o.kind = 5)
    (g : Did W Q A P ops.length k m o) (b : Fails W Q A P ops.length k m0 o) (B : Begun A P ops.length k m o s) : Run code W Q (code .nat) s := by
  obtain ⟨F, dx, cx, si, r9, r14, hm⟩ := B
  have lt := R.lt; have top := E.top; have bx := F.bx
  have fine : o.Fine P ↔ 2 ≤ o.d ∧ o.d ≤ 8 ∧ o.bm + (o.k * o.d + 7) / 8 ≤ P.blockLen ∧ o.table P := by
    unfold Op.Fine; rw [kd]; exact ⟨fun h => h.2, fun h => ⟨fits, h⟩⟩
  subst hm
  have d1 := E.fld K hk R.d (y := s.bx + 2) (by decide) (by omega)
  rw [code_nat]; simp only [List.cons_append, List.nil_append]
  xr d1.1; rw [d1.2]
  x1; x1; xj h1
  · exact b (by rw [fine]; omega) _ (fixed F) K
  · have d2' : 2 ≤ o.d ∧ o.d ≤ 8 := by omega
    have mm : s.cx * o.d ≤ 4294967296 * 8 := Nat.mul_le_mul (by omega) d2'.2
    x1; x1; x1; z1
    refine AMD64.rank_ok E hk R (by exact K) (by exact F.di) (by exact F.bx) (need := (o.k * o.d + 7) / 8) (by rw [cx] at mm; omega) (by dsimp only; rw [cx]) (by exact si) (by exact r9) (by exact r14) rfl d2'.2
      (fun f u S => b (by rw [fine]; exact fun h => f h.2.2) u (F.same ⟨S.di, S.bx, S.r13, S.r8, S.r10, S.f0, S.f1⟩)) fun h3 tb p1 q1 z1 cf1 l1 => ?_
    have g1 : Goes W Q A P ops.length k (put s.m (o.at A) o.k (vnat P o (tabOf A o m0))) := g (fine.mpr ⟨d2'.1, d2'.2, h3, tb⟩) _ fun _ j _ => by
      rw [vnat, value_eq E tb code_lt]; simp only [Op.val, kd]
    have H : Nats W A P ops m0 s.m o := ⟨E, K, fits, by omega, d2'.1, d2'.2, h3⟩
    dsimp only
    refine AMD64.disp_ok _ (by dsimp only; omega) (by decide) (fun d hd e z cf lf => ?_) fun hn z cf lf => ?_
    · dsimp only at e; subst e
      have d7 : o.d ≤ 7 := by simp only [List.mem_cons, List.not_mem_nil, or_false] at hd; omega
      have p2 := TB.shuf.top E (by decide); have p3 := TB.ctrl.top E (by decide)
      rw [code_head d2'.1 d7]
      refine tab_ok E TB (by exact K) d2'.1 d7 (T := tabOf A o m0) (by exact values_ok E (s := { s with r12 := A.rank + o.p }) K tb rfl) fun a zs h => ?_
      zo .inr (.inr (TB.shuf.ro _ _ (by omega)))
      zo .inr (.inr (TB.ctrl.ro _ _ (by omega)))
      x1; z1
      refine first_ok (nnames d2'.1 d2'.2) H g1 (fixed F) dx rfl cx ?_ (fun _ => ?_) rfl
      · unfold Ready; rw [ite_eq_right (by omega)]
        refine ⟨h.of fun r a b => (setz_ne (Fin.ne_of_val_ne (by omega))).trans (setz_ne (Fin.ne_of_val_ne (by omega))), ⟨fun i hi => ?_, fun i hi => ?_⟩⟩
        · refine (el_vec hi).trans ((ite_eq_left hi).trans ?_)
          rw [Nat.add_assoc]; exact TB.shuf.at E K (by omega)
        · refine (all8 hi).trans ?_
          rw [Nat.add_assoc]; exact TB.ctrl.at E K (by omega)
      · dsimp only [Zs.setk]; rw [ite_eq_left rfl, kset8]; exact low_all
    · have e : o.d = 8 := by dsimp only at hn; simp only [List.mem_cons, List.not_mem_nil, or_false, forall_eq_or_imp, forall_eq] at hn; omega
      have V := values_ok E (s := { s with r12 := A.rank + o.p }) K tb rfl
      have p8 : 2 ^ o.d = 256 := by rw [e]
      have v0 := V 0 64 (by decide) (by omega); have v1 := V 64 64 (by decide) (by omega); have v2 := V 128 64 (by decide) (by omega); have v3 := V 192 64 (by decide) (by omega)
      dsimp only at v0 v1 v2 v3; simp only [Nat.add_zero, Nat.zero_add] at v0
      zr v0.1; zr v1.1; zr v2.1; zr v3.1
      have N := nnames (d := o.d) d2'.1 d2'.2
      have eN : nlab o.d = (.nat, .natd8loop, .natd8tail) := by rw [e]; rfl
      rw [eN] at N
      refine first_ok N H g1 (fixed F) dx rfl cx ?_ (fun c => absurd e c) rfl
      unfold Ready; rw [ite_eq_left e]; intro j hj
      exact ⟨(el_vec hj).trans ((ite_eq_left hj).trans (v0.2.1 j hj)), (el_vec hj).trans ((ite_eq_left hj).trans (v1.2.1 j hj)), (el_vec hj).trans ((ite_eq_left hj).trans (v2.2.1 j hj)), (el_vec hj).trans ((ite_eq_left hj).trans (v3.2.1 j hj))⟩
end Minlz.Huffman.AVX512
