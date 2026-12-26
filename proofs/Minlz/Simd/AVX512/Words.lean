import Minlz.Simd.AVX512.Pairs
/-! The lengths themselves: codes and escapes added in words of 16 bits, and stored. Then all of a batch, for the loops for many escapes. -/
namespace Minlz.Simd.AVX512
open Minlz.Asm Minlz.AMD64
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {m0 : Nat → Byte} {Q : St → Prop} {code : Lab → List (Ln Lab)} {c' : List (Ln Lab)} {fl en : Bool} {dl : Rs} {c : Chunk} {k n : Nat} {p : Pos}

theorem el_addw {x y : BitVec 512} {i : Nat} (hi : i < 32) : el 16 (bin .addw 512 x y) i = el 16 x i + el 16 y i := el_bin (w := 16) (n := 32) rfl rfl (by decide) hi
theorem el_srlw {x : BitVec 512} {i j : Nat} (hi : i < 32) : (el 16 (shi .srlw x j) i).toNat = (el 16 x i).toNat / 2 ^ j := by
  rw [show el 16 (shi .srlw x j) i = el 16 x i >>> j from el_shi (w := 16) (n := 32) rfl rfl (by decide) hi, BitVec.toNat_ushiftRight, Nat.shiftRight_eq_div_pow]
/-- A code and its escape, for the literals and for the match. -/
theorem lit_word {L E K : BitVec 512} (hK : K = all 32 (BitVec.ofNat 32 16711935)) {i : Nat} (hi : i < 32) :
    (el 16 (bin .addw 512 (zx 16 L) (bin .andd 512 E K)) i).toNat = (el 8 L i).toNat + (el 8 E (2 * i)).toNat := by
  have a := (el 8 L i).isLt; have b := (el 8 E (2 * i)).isLt
  have f : ∀ x : BitVec 8, x &&& 255 = x ∧ x &&& 0 = 0 := by decide
  rw [el_addw hi, BitVec.toNat_add, el_zxbw hi, el16_two, el8_and (by omega), el8_and (by omega), hK, all_low (by omega), all_low (by omega), ite_eq_left (by omega), ite_eq_right (by omega), (f _).1, (f _).2]
  show ((el 8 L i).toNat + ((el 8 E (2 * i)).toNat + 256 * 0)) % 2 ^ 16 = _
  omega
theorem mat_word {T E : BitVec 512} {i : Nat} (hi : i < 32) :
    (el 16 (bin .addw 512 (shi .srlw (zx 16 T) 2) (shi .srlw E 8)) i).toNat = (el 8 T i).toNat / 4 + (el 8 E (2 * i + 1)).toNat := by
  have a := (el 8 T i).isLt; have b := (el 8 E (2 * i)).isLt; have b' := (el 8 E (2 * i + 1)).isLt
  rw [el_addw hi, BitVec.toNat_add, el_srlw hi, el_zxbw hi, el_srlw hi, el16_two]
  omega

@[reducible] def vo (fl en : Bool) : Fin 32 := if fl then 18 else if en then 19 else 18
@[reducible] def vd (fl en h : Bool) : Fin 32 := if h then vl fl else vo fl en
def litsI (fl en h : Bool) : List V :=
  if h then [⟨.extract 256 1, vl fl, vl fl, 0, 0⟩, ⟨.extract 256 1, if fl then 18 else 13, 13, 0, 0⟩, ⟨.zxbw, vl fl, vl fl, 0, 0⟩, ⟨.bin .andd 512, vk fl, vx fl en, vk fl, 0⟩, ⟨.bin .addw 512, vl fl, vl fl, vk fl, 0⟩]
  else [⟨.zxbw, vo fl en, vl fl, 0, 0⟩, ⟨.bin .andd 512, vt fl en, vx fl en, vk fl, 0⟩, ⟨.bin .addw 512, vo fl en, vo fl en, vt fl en, 0⟩]
def matsI (fl en h : Bool) : List V :=
  if h then [⟨.zxbw, vl fl, if fl then 18 else 13, 0, 0⟩, ⟨.shi .srlw 2, vl fl, vl fl, 0, 0⟩, ⟨.shi .srlw 8, vk fl, vx fl en, 0, 0⟩, ⟨.bin .addw 512, vl fl, vl fl, vk fl, 0⟩]
  else [⟨.zxbw, vo fl en, 13, 0, 0⟩, ⟨.shi .srlw 2, vo fl en, vo fl en, 0, 0⟩, ⟨.shi .srlw 8, vt fl en, vx fl en, 0, 0⟩, ⟨.bin .addw 512, vo fl en, vo fl en, vt fl en, 0⟩]
/-- The first of the operations that this half is for. -/
@[reducible] def hf (h : Bool) : Nat := if h then 32 else 0
def lensI (fl en h : Bool) : List (Ln Lab) :=
  (litsI fl en h).map V.ln ++ (.i (.avx (.sta (320 + 2 * hf h) (vd fl en h))) :: ((matsI fl en h).map V.ln ++ [.i (.avx (.sta (448 + 2 * hf h) (vd fl en h)))]))
theorem sta_ok {s : St} {o : Nat} {r : Fin 32} (h : o + 64 ≤ 8 * W.arr) (g : Asm.Run code W Q c' { s with zs := { s.zs with a := put s.zs.a o 64 (el 8 (s.zs.z r)) } }) :
    Asm.Run code W Q (.i (.avx (.sta o r)) :: c') s := .i h g
/-- Which registers the first half has to leave alone, and which the second. -/
def stay (fl en h : Bool) (r : Fin 32) : Bool := if h then !(decide (r = vl fl) || decide (r = vk fl) || decide (r = if fl then 18 else 13)) else !(decide (r = vo fl en) || decide (r = vt fl en))
theorem lens_ok {h : Bool} {s : St} (harr : 576 ≤ 8 * W.arr) (hK : s.zs.z (vk fl) = all 32 (BitVec.ofNat 32 16711935))
    (next : ∀ zs a1, (∀ r, stay fl en h r = true → zs.z r = s.zs.z r) → zs.k = s.zs.k →
      (∀ i, i < 32 → le a1 (320 + 2 * (hf h + i)) 2 = (el 8 (s.zs.z (vl fl)) (hf h + i)).toNat + (el 8 (s.zs.z (vx fl en)) (2 * i)).toNat) →
      (∀ i, i < 32 → le a1 (448 + 2 * (hf h + i)) 2 = (el 8 (s.zs.z 13) (hf h + i)).toNat / 4 + (el 8 (s.zs.z (vx fl en)) (2 * i + 1)).toNat) →
      (∀ y, ¬ (320 + 2 * hf h ≤ y ∧ y < 384 + 2 * hf h) → ¬ (448 + 2 * hf h ≤ y ∧ y < 512 + 2 * hf h) → a1 y = s.zs.a y) → zs.a = a1 →
      Asm.Run code W Q c' { s with zs := zs }) : Asm.Run code W Q (lensI fl en h ++ c') s := by
  have h32 : hf h ≤ 32 := by cases h <;> decide
  simp only [lensI, List.append_assoc, List.cons_append, List.nil_append]
  refine vs_ok _ (sta_ok (by omega) (vs_ok _ (sta_ok (by omega) ?_)))
  dsimp only
  have key : ∀ O : Ops, let z1 := runsO O (litsI fl en h) s.zs; let hs := fun v => if h then O.extract 256 1 v else v
      z1.z (vd fl en h) = O.bin .addw 512 (O.zxbw (hs (s.zs.z (vl fl)))) (O.bin .andd 512 (s.zs.z (vx fl en)) (s.zs.z (vk fl))) ∧
      ∀ a, (runsO O (matsI fl en h) { z1 with a := a }).z (vd fl en h) = O.bin .addw 512 (O.shi .srlw (O.zxbw (hs (s.zs.z 13))) 2) (O.shi .srlw (s.zs.z (vx fl en)) 8) := by
    intro O; cases fl <;> cases en <;> cases h <;> exact ⟨rfl, fun _ => rfl⟩
  have key := key std
  have keep : ∀ r, stay fl en h r = true → (runs (litsI fl en h) s.zs).z r = s.zs.z r ∧ ∀ z : Zs, (runs (matsI fl en h) z).z r = z.z r := fun r hr => by
    have a : keeps (stay fl en h) (litsI fl en h) = true := by cases fl <;> cases en <;> cases h <;> rfl
    have b : keeps (stay fl en h) (matsI fl en h) = true := by cases fl <;> cases en <;> cases h <;> rfl
    exact ⟨runs_keep a hr, fun z => runs_keep b hr⟩
  have ⟨k1, a1⟩ := runs_ka (litsI fl en h) s.zs
  dsimp only at key
  names at key
  obtain ⟨d1, d2⟩ := key
  rw [show runsO std (litsI fl en h) s.zs = runs (litsI fl en h) s.zs from rfl] at d1 d2
  generalize runs (litsI fl en h) s.zs = z1 at *
  have d2 := d2 (put z1.a (320 + 2 * hf h) 64 (el 8 (z1.z (vd fl en h))))
  have ⟨k2, a2⟩ := runs_ka (matsI fl en h) { z1 with a := put z1.a (320 + 2 * hf h) 64 (el 8 (z1.z (vd fl en h))) }
  have keep := fun r hr => ((keep r hr).2 { z1 with a := put z1.a (320 + 2 * hf h) 64 (el 8 (z1.z (vd fl en h))) }).trans (keep r hr).1
  rw [show runsO std (matsI fl en h) { z1 with a := put z1.a (320 + 2 * hf h) 64 (el 8 (z1.z (vd fl en h))) } = runs (matsI fl en h) { z1 with a := put z1.a (320 + 2 * hf h) 64 (el 8 (z1.z (vd fl en h))) } from rfl] at d2
  generalize runs (matsI fl en h) { z1 with a := put z1.a (320 + 2 * hf h) 64 (el 8 (z1.z (vd fl en h))) } = z2 at *
  have half : ∀ (v : BitVec 512) i, i < 32 → el 8 (if h then (el 256 v 1).setWidth 512 else v) i = el 8 v (hf h + i) := fun v i hi => by
    cases h
    · rw [ite_eq_right (by decide), hf, ite_eq_right (by decide), Nat.zero_add]
    · rw [ite_eq_left rfl, hf, ite_eq_left rfl]; exact el_half hi
  have w1 : ∀ i, i < 32 → (el 16 (z1.z (vd fl en h)) i).toNat = (el 8 (s.zs.z (vl fl)) (hf h + i)).toNat + (el 8 (s.zs.z (vx fl en)) (2 * i)).toNat := fun i hi => by rw [d1, lit_word hK hi, half _ i hi]
  have w2 : ∀ i, i < 32 → (el 16 (z2.z (vd fl en h)) i).toNat = (el 8 (s.zs.z 13) (hf h + i)).toNat / 4 + (el 8 (s.zs.z (vx fl en)) (2 * i + 1)).toNat := fun i hi => by rw [d2, mat_word hi, half _ i hi]
  generalize z1.z (vd fl en h) = X at *; generalize z2.z (vd fl en h) = Y at *
  refine next { z2 with a := put z2.a (448 + 2 * hf h) 64 (el 8 Y) } _ keep (k2.trans k1) (fun i hi => ?_) (fun i hi => ?_) (fun y h1 h2 => ?_) rfl
  · rw [← w1 i hi, el_nat, le_sta_off (by omega), a2]
    show le (put z1.a (320 + 2 * hf h) 64 (el 8 X)) _ 2 = _
    rw [le_sta (by omega) (by omega)]; congr 2; congr 1; omega
  · rw [← w2 i hi, el_nat, le_sta (by omega) (by omega)]; congr 2; congr 1; omega
  · simp only [put]; rw [ite_eq_right (by omega), a2]; simp only [put]; rw [ite_eq_right (by omega), a1]

/-! ### All of a batch -/
theorem ofNat_nat8 {x : BitVec 8} : (BitVec.ofNat 8 x.toNat).toNat = x.toNat := by simp
theorem cnt_far {f : Nat → Bool} {m n : Nat} (h : m ≤ n) (z : ∀ j, m ≤ j → f j = false) : cnt f n = cnt f m := by
  obtain ⟨d, rfl⟩ := Nat.exists_eq_add_of_le h
  rw [cnt_add, show cnt (fun i => f (m + i)) d = 0 from ?_, Nat.add_zero]
  induction d with
  | zero => rfl
  | succ d ih => rw [cnt, sum, ← cnt, ih (by omega), z _ (by omega)]; rfl
/-- The loops for blocks with a phrase book put in the arrays where the escapes of the batch begin. -/
def savI (dl : Rs) (en : Bool) : List (Ln Lab) := if en then [.i (.mov .q (rg dl 1) (.r .f0)), .i (.avx (.sts 8 1152 (rg dl 1)))] else []
@[reducible] def sava (en : Bool) (a : Nat → Byte) (e : Nat) : Nat → Byte := if en then put a 1152 8 (byteOf e) else a
theorem sav_ok {s : St} {a b c1 : Nat} {zf cf lf : Option Bool} {zs : Zs} (h : en = true → 1160 ≤ 8 * W.arr)
    (next : ∀ a b c1 zf cf lf, Asm.Run code W Q c' (scr dl s a b c1 zf cf lf { zs with a := sava en zs.a s.f0 })) : Asm.Run code W Q (savI dl en ++ c') (scr dl s a b c1 zf cf lf zs) := by
  cases en with
  | false => exact next ..
  | true =>
    have h := h rfl
    cases dl <;>
    · simp only [savI, rg, ite_true, List.cons_append, List.nil_append]
      z1; z1; exact next ..
def manyI (dl : Rs) (fl en : Bool) : List (Ln Lab) :=
  takeI dl (vl fl) 1 2 ++ (savI dl en ++ (marksI dl fl en ++ (pairI dl fl en false ++ (lensI fl en false ++ (pairI dl fl en true ++ (lensI fl en true ++ [.i (if en then .mov .q .f0 (.r (rs dl)) else .result (.r (rs dl)))]))))))
def batchM (dl : Rs) (fl : Bool) : List (Ln Lab) := tokI dl fl ++ (manyI dl fl false ++ offsI dl fl)
theorem scr_wid {s : St} {a b c1 a' b' c2 x y : Nat} {zf cf lf zf' cf' lf' : Option Bool} {zs zs' : Zs} :
    scr dl (wid dl (scr dl s a b c1 zf cf lf zs) x y) a' b' c2 zf' cf' lf' zs' = scr dl (wid dl s x y) a' b' c2 zf' cf' lf' zs' := by cases dl <;> rfl
theorem scr_rt {s : St} {a b c1 : Nat} {zf cf lf : Option Bool} {zs : Zs} : escv en (scr dl s a b c1 zf cf lf zs) = escv en s := by cases en <;> cases dl <;> rfl
/-- Where the next escapes are read. -/
@[reducible] def sete (en : Bool) (s : St) (x : Nat) : St := if en then { s with f0 := x } else { s with rt := x }
theorem many_ok {s : St} {F : Pos} {N : Nat} (E : Env W A N F) (Hl : ∀ i, m0 (A.ll + i) = c.ll i) (He : ∀ i, m0 (A.esc + i) = c.esc i) (K : Kept W m0 s.m) (n64 : n ≤ 64) (harr : 576 ≤ 8 * W.arr) (har2 : en = true → 1160 ≤ 8 * W.arr) (hg : ∀ i, i < n → Good c (k + i) (go c k i p))
    (l1 : (go c k n p).ll ≤ F.ll) (l2 : (go c k n p).esc ≤ F.esc) (g2 : s.g 2 = A.ll + p.ll) (hrt : escv en s = A.esc + p.esc) {a b c1 zf cf lf zs} (C : Const fl zs.z)
    (tk : ∀ i, i < 64 → (el 8 (zs.z 13) i).toNat / 4 = toks c k n i / 4) (m1 : ∀ i, i < 64 → (zs.k 1).getLsbD i = (decide (i < n) && hasLit c k i))
    (next : ∀ x y a b c1 zf cf lf zs', Const fl zs'.z → zs'.z 0 = zs.z 0 → zs'.z (v fl 17) = zs.z (v fl 17) → (zs'.k 2 = zs.k 2 ∧ (en = true → zs'.k 3 = zs.k 3)) → (fl = true → zs'.z 13 = zs.z 13) → (fl = false → en = true → zs'.z 16 = zs.z 16) → Lens true c k n p zs'.a → (∀ x, ¬ (320 ≤ x ∧ x < 576) → zs'.a x = sava en zs.a s.f0 x) →
      Asm.Run code W Q c' (scr dl (wid dl (sete en (setg s 2 (A.ll + (go c k n p).ll)) (A.esc + (go c k n p).esc)) x y) a b c1 zf cf lf zs')) :
    Asm.Run code W Q (manyI dl fl en ++ c') (scr dl s a b c1 zf cf lf zs) := by
  obtain ⟨e1, -, -, -⟩ := go_batch c k p n
  rw [e1] at l1 next
  have r2 : ∀ i, i < F.ll → W.ro (A.ll + i) 1 := fun i hi => E.ll _ _ (by omega) (by omega)
  have r4 : ∀ i, i < F.esc → W.ro (A.esc + i) 1 := fun i hi => E.esc _ _ (by omega) (by omega)
  have b2 := E.bnd (E.ll (A.ll + F.ll) 8 (by omega) (by omega)) (by decide)
  have b4 := E.bnd (E.esc (A.esc + F.esc) 8 (by omega) (by omega)) (by decide)
  have dv : vl fl ≠ 13 ∧ vl fl ≠ vk fl ∧ vl fl ≠ vx fl en ∧ (13 : Fin 32) ≠ vk fl ∧ (13 : Fin 32) ≠ vx fl en ∧ vk fl ≠ vx fl en ∧ vx fl en ≠ vk fl ∧ stay fl en false (vl fl) = true ∧ stay fl en false 13 = true ∧ stay fl en false (vk fl) = true := by
    cases fl <;> cases en <;> decide
  obtain ⟨d1, d2, d3, d4, d5, d6, d7, d8, d9, d10⟩ := dv
  -- The number of escapes.
  have E1 := (esc_ok hg (Nat.le_refl n)).1
  have E2 : cnt (hasE c k n p) 128 = cnt (hasE c k n p) (2 * n) := cnt_far (by omega) fun j hj => by rw [hasE, decide_eq_false (by omega), Bool.false_and]
  have E3 : cnt (hasE c k n p) 128 = cnt (hasE c k n p) 64 + cnt (fun j => hasE c k n p (64 + j)) 64 := cnt_add _ 64 64
  rw [E1] at l2 next
  rw [← E2] at l2 next
  simp only [manyI, List.append_assoc]
  refine take_ok (B := A.ll) (q := p.ll) (f := c.ll) (h := hasLit c k) n64 (by rw [scr_g]; exact g2) (by rw [scr_zs]; exact m1) (by omega) (fun i hi => r2 _ (by omega))
    (fun i hi => by rw [scr_m]; exact (E.byte (i := 0) K (r2 _ (by omega)) (by decide)).trans (Hl _)) fun a b c1 zf cf lf L hL => ?_
  rw [scr_setg, scr_zs]
  refine sav_ok har2 fun a b c1 zf cf lf => ?_
  rw [show ({ zs.setz (vl fl) L with a := sava en (zs.setz (vl fl) L).a (setg s 2 (A.ll + (p.ll + cnt (hasLit c k) n))).f0 } : Zs) = ({ zs with a := sava en zs.a s.f0 } : Zs).setz (vl fl) L from rfl]
  refine marks_ok (fl := fl) (en := en) fun y a b c1 zf cf lf zs1 u w ha hb hu hw z1 zk za z2 => ?_
  rw [scr_zs] at hu hw z1 za z2
  rw [setz_same] at hu; rw [setz_ne d1.symm] at hw
  dsimp only at hw
  rw [scr_wid, scr_rt, show escv en (setg s 2 (A.ll + (p.ll + cnt (hasLit c k) n))) = A.esc + p.esc from by cases en <;> exact hrt]
  -- The two masks, in turn.
  have lo : ∀ i, i < 64 → el 8 L i = BitVec.ofNat 8 (if i < n then llc c (c.tok (k + i)).toNat (go c k i p) else 0) := fun i hi => by
    rw [hL i hi, llc_batch]
    by_cases h : i < n
    · by_cases h' : hasLit c k i = true
      · simp [h, h']
      · simp [h, h']
    · simp [h]
  have t33 : ∀ i, i < n → llc c (c.tok (k + i)).toNat (go c k i p) ≤ 33 := fun i hi => by
    unfold llc; split
    · next q => exact ((hg i hi).ll q).2
    · decide
  have hu : ∀ i, i < 64 → u.getLsbD i = (decide (i < n) && litE c k p i) := fun i hi => by
    rw [hu i hi, lo i hi, litE]
    by_cases h : i < n
    · have := t33 i h
      rw [ite_eq_left h, decide_eq_true h, Bool.true_and, Bool.eq_iff_iff, beq_iff_eq, decide_eq_true_eq]
      generalize llc c (c.tok (k + i)).toNat (go c k i p) = v at *; bv_omega
    · rw [ite_eq_right h, decide_eq_false h]; rfl
  have hw : ∀ i, i < 64 → w.getLsbD i = (decide (i < n) && matE c k i) := fun i hi => by
    have t := tk i hi
    rw [hw i hi, matE]
    by_cases h : i < n
    · rw [toks, ite_eq_left h] at t
      rw [decide_eq_true h, Bool.true_and, decide_eq_decide]; omega
    · rw [toks, ite_eq_right h] at t
      rw [decide_eq_false h, Bool.false_and, decide_eq_false_iff_not]; omega
  subst ha; subst hb
  refine pair_ok (h := false) (e := hasE c k n p) (f := fun i => c.esc (p.esc + i)) (fun j hj => ?_) (by omega) (fun i hi => by rw [Nat.add_assoc]; exact r4 _ (by omega))
    (fun i hi => by rw [Nat.add_assoc]; exact (E.byte (i := 0) K (r4 _ (by omega)) (by decide)).trans (He _)) fun y a b c1 zf cf lf zs2 hab x2 y1 ya y2 => ?_
  · rw [hasE, hu _ (by omega), hw _ (by omega)]; split <;> rfl
  obtain ⟨rfl, rfl⟩ := hab rfl
  refine lens_ok (h := false) harr (by rw [scr_zs, y1 _ d6, zk]) fun zs3 a3 r1 rk L1 M1 o1 ea => ?_
  rw [scr_set]
  rw [scr_zs] at r1 rk L1 M1 o1
  refine pair_ok (h := true) (e := fun j => hasE c k n p (64 + j)) (f := fun i => c.esc (p.esc + cnt (hasE c k n p) 64 + i)) (fun j hj => ?_) (by omega)
    (fun i hi => by rw [show A.esc + p.esc + cnt (hasE c k n p) 64 + i = A.esc + (p.esc + cnt (hasE c k n p) 64 + i) by omega]; exact r4 _ (by omega))
    (fun i hi => by rw [show A.esc + p.esc + cnt (hasE c k n p) 64 + i = A.esc + (p.esc + cnt (hasE c k n p) 64 + i) by omega]; exact (E.byte (i := 0) K (r4 _ (by omega)) (by decide)).trans (He _))
    fun y' a b c1 zf cf lf zs4 _ x4 v1 va v2 => ?_
  · rw [hasE, BitVec.getLsbD_ushiftRight, BitVec.getLsbD_ushiftRight, hu _ (by omega), hw _ (by omega), show (64 + j) / 2 = 32 + j / 2 by omega, show (64 + j) % 2 = j % 2 by omega]; split <;> rfl
  refine lens_ok (h := true) harr (by rw [scr_zs, v1 _ d6, r1 _ d10, y1 _ d6, zk]) fun zs5 a5 r5 rk5 L5 M5 o5 ea5 => ?_
  rw [scr_set]
  rw [scr_zs] at r5 rk5 L5 M5 o5
  have eB : A.esc + p.esc + cnt (hasE c k n p) 64 + cnt (fun j => hasE c k n p (64 + j)) 64 = A.esc + (p.esc + cnt (hasE c k n p) 128) := by omega
  rw [eB]
  generalize A.esc + (p.esc + cnt (hasE c k n p) 128) = B at *
  refine Run.i (by cases en <;> trivial) ?_
  rw [show ∀ S : St, Asm.next W (scr dl (wid dl S B y') a b c1 zf cf lf zs5) (if en then .mov .q .f0 (.r (rs dl)) else .result (.r (rs dl))) = scr dl (wid dl (sete en S B) B y') a b c1 zf cf lf zs5 from fun S => by cases en <;> cases dl <;> rfl]
  -- What the registers and the arrays have at the end.
  have all : ∀ r, (stay fl en true r && stay fl en false r && !decide (r = vx fl en) && !decide (r = vk fl) && !decide (r = vl fl)) = true → zs5.z r = zs.z r := fun r h => by
    simp only [Bool.and_eq_true, Bool.not_eq_true', decide_eq_false_iff_not] at h
    obtain ⟨⟨⟨⟨h1, h2⟩, h3⟩, h4⟩, h5⟩ := h
    rw [r5 _ h1, v1 _ h3, r1 _ h2, y1 _ h3, z1 _ h4, setz_ne h5]
  have L2 : zs2.z (vl fl) = L := by rw [y1 _ d3, z1 _ d2, setz_same]
  have T2 : zs2.z 13 = zs.z 13 := by rw [y1 _ d5, z1 _ d4, setz_ne d1.symm]
  have L4 : zs4.z (vl fl) = L := by rw [v1 _ d3, r1 _ d8, L2]
  have T4 : zs4.z 13 = zs.z 13 := by rw [v1 _ d5, r1 _ d9, T2]
  rw [L2] at L1; rw [T2] at M1; rw [L4] at L5; rw [T4] at M5
  have bL : ∀ i, i < n → (el 8 L i).toNat = llc c (c.tok (k + i)).toNat (go c k i p) := fun i hi => by
    rw [lo i (by omega), ite_eq_left hi, BitVec.toNat_ofNat]; have := t33 i hi; omega
  have bT : ∀ i, i < n → (el 8 (zs.z 13) i).toNat / 4 = (c.tok (k + i)).toNat / 4 := fun i hi => by rw [tk i (by omega), toks, ite_eq_left hi]
  have esc4 : ∀ j, j < 64 → el 8 (zs4.z (vx fl en)) j = if hasE c k n p (64 + j) then c.esc (p.esc + cnt (hasE c k n p) (64 + j)) else 0 := fun j hj => by rw [x4 j hj, cnt_add]; simp only [Nat.add_assoc]
  have lens : ∀ i, i < n → (litLen c (c.tok (k + i)).toNat (go c k i p)).1 = llc c (c.tok (k + i)).toNat (go c k i p) + (if hasE c k n p (2 * i) then c.esc (p.esc + cnt (hasE c k n p) (2 * i)) else 0 : Byte).toNat ∧
      (matchLen c (c.tok (k + i)).toNat (go c k i p)).1 = (c.tok (k + i)).toNat / 4 + (if hasE c k n p (2 * i + 1) then c.esc (p.esc + cnt (hasE c k n p) (2 * i + 1)) else 0 : Byte).toNat := fun i hi => by
    obtain ⟨a, b⟩ := (esc_ok hg (Nat.le_of_lt hi)).2 hi
    have t := (hg i hi).tok
    have q0 : hasE c k n p (2 * i) = true → llc c (c.tok (k + i)).toNat (go c k i p) = 33 := by
      rw [hasE, show 2 * i / 2 = i by omega, ite_eq_left (by omega), litE]; simp
    have q1 : hasE c k n p (2 * i + 1) = true → 132 ≤ (c.tok (k + i)).toNat := by
      rw [hasE, show (2 * i + 1) / 2 = i by omega, ite_eq_right (by omega), matE]; simp
    rw [a, b]
    constructor
    · by_cases h : hasE c k n p (2 * i) = true
      · rw [ite_eq_left h, ite_eq_left h, q0 h]
      · rw [ite_eq_right h, ite_eq_right h]; rfl
    · by_cases h : hasE c k n p (2 * i + 1) = true
      · have := q1 h; rw [ite_eq_left h, ite_eq_left h]; omega
      · rw [ite_eq_right h, ite_eq_right h]; rfl
  have old : ∀ y, ¬ (384 ≤ y ∧ y < 448) → ¬ (512 ≤ y ∧ y < 576) → a5 y = a3 y := fun y h1 h2 => by rw [o5 y h1 h2, va, ea]
  refine next _ _ _ _ _ _ _ _ _ (C.of fun r h1 h2 => all r ?_) (all 0 (by cases fl <;> cases en <;> decide)) (all (v fl 17) (by cases fl <;> cases en <;> decide))
    ⟨by rw [rk5, v2 2 (by decide), rk, y2 2 (by decide), z2.1, setz_k], fun h => by rw [rk5, v2 3 (by decide), rk, y2 3 (by decide), z2.2 h, setz_k]⟩ (fun h => all 13 (by subst h; cases en <;> decide))
    (fun h h' => all 16 (by subst h; subst h'; decide)) ?_ fun x hx => ?_
  · have := List.all_eq_true.1 (show ((List.finRange 32).all fun r => !(decide (1 ≤ r.val) && (decide (r.val < 13) || (fl && decide (r.val = 14)))) ||
      (stay fl en true r && stay fl en false r && !decide (r = vx fl en) && !decide (r = vk fl) && !decide (r = vl fl))) = true by cases fl <;> cases en <;> decide) r (List.mem_finRange r)
    rwa [show (decide (1 ≤ r.val) && (decide (r.val < 13) || (fl && decide (r.val = 14)))) = true by simpa using ⟨h1, h2⟩, Bool.not_true, Bool.false_or] at this
  · rw [ea5]
    refine ⟨fun h => absurd h (by decide), fun _ i hi => ?_, fun _ i hi => ?_⟩
    · rw [(lens i hi).1]
      by_cases h : i < 32
      · have := L1 i h
        simp only [hf, Bool.false_eq_true, ite_false, Nat.zero_add] at this
        rw [le_congr fun j hj => old _ (by omega) (by omega), this, bL i hi, x2 _ (by omega)]
      · have := L5 (i - 32) (by omega)
        simp only [hf, ite_true, show 32 + (i - 32) = i by omega] at this
        rw [this, bL i hi, esc4 _ (by omega), show 64 + 2 * (i - 32) = 2 * i by omega]
    · rw [(lens i hi).2]
      by_cases h : i < 32
      · have := M1 i h
        simp only [hf, Bool.false_eq_true, ite_false, Nat.zero_add] at this
        rw [le_congr fun j hj => old _ (by omega) (by omega), this, bT i hi, x2 _ (by omega)]
      · have := M5 (i - 32) (by omega)
        simp only [hf, ite_true, show 32 + (i - 32) = i by omega] at this
        rw [this, bT i hi, esc4 _ (by omega), show 64 + (2 * (i - 32) + 1) = 2 * i + 1 by omega]
  · rw [ea5, o5 x (by simp only [hf, ite_true]; omega) (by simp only [hf, ite_true]; omega), va, ea, o1 x (by simp only [hf, Bool.false_eq_true, ite_false]; omega) (by simp only [hf, Bool.false_eq_true, ite_false]; omega), ya, za, setz_a]
end Minlz.Simd.AVX512
