import Minlz.AMD64.Evex
/-! The instructions of `Minlz.AMD64.Avx512` are Verified Garbage's: `VI.op_ok`, in `OwnMem.lean`. Here, those that only have vector registers. -/
set_option linter.unusedSimpArgs false
namespace Minlz.AMD64
open VG hiding Byte
open VG.X86_64 hiding Src Cond
variable {s : State}

/-! ### Registers -/
theorem vz_zmm (s : State) (r : VReg) {i : Nat} (hi : i < 4) : s.vz r i = el 128 (zmm s r) i := by
  rw [zmm]; obtain h | h | h | h : i = 0 ∨ i = 1 ∨ i = 2 ∨ i = 3 := by omega
  all_goals
    subst h; symm; simp only [el]
    repeat rw [BitVec.extractLsb'_append_eq_of_le (by decide)]
    try rw [BitVec.extractLsb'_append_eq_of_add_le (by decide)]
    exact BitVec.extractLsb'_eq_self
theorem setVz_eq {d : VReg} {x : BitVec 512} (f : Nat → BitVec 128) (h : ∀ i, i < 4 → f i = el 128 x i) : s.setVz d (f 0) (f 1) (f 2) (f 3) = setZmm s d x := by
  rw [h 0 (by decide), h 1 (by decide), h 2 (by decide), h 3 (by decide)]; rfl
theorem halves (v : BitVec 256) : v.extractLsb' 128 128 ++ v.extractLsb' 0 128 = v := by
  apply BitVec.eq_of_getLsbD_eq; intro i hi
  simp only [BitVec.getLsbD_append, BitVec.getLsbD_extractLsb']
  by_cases a : i < 128
  · simp only [a, ite_true, decide_true, Bool.true_and, Nat.zero_add]
  · simp only [a, show i - 128 < 128 by omega, ite_false, decide_true, Bool.true_and]; exact congrArg v.getLsbD (by omega)
theorem setVy_eq {d : VReg} {x : BitVec 512} {v : BitVec 256} (h : ∀ i, i < 2 → v.extractLsb' (128 * i) 128 = el 128 x i) (z : ∀ i, i < 4 → 2 ≤ i → el 128 x i = 0) :
    s.setVy d v = setZmm s d x := by
  have a := h 0 (by decide); have b := h 1 (by decide)
  rw [Nat.mul_zero] at a; rw [Nat.mul_one] at b
  rw [setZmm, z 2 (by decide) (by decide), z 3 (by decide) (by decide), ← a, ← b]
  cases d with
  | lo r => simp only [State.setVy, State.setVz, State.setV, State.setZ]; rfl
  | hi r => simp only [State.setVy, State.setVz, State.setZH, halves]; rfl
theorem vy_vz (r : VReg) {i : Nat} (hi : i < 2) : lane256 (s.vy r) i = s.vz r i := by
  cases r with
  | lo r =>
    simp only [lane256, State.vy, State.vz, State.zlane, State.lane, State.ymm, hi, ite_true]
    obtain h | h : i = 0 ∨ i = 1 := by omega
    · subst h; exact BitVec.extractLsb'_append_eq_right
    · subst h; exact BitVec.extractLsb'_append_eq_left
  | hi r => simp only [lane256, State.vy, State.vz, State.zlaneH, hi, ite_true]
theorem two {a b : BitVec 128} {x : BitVec 512} (ha : a = el 128 x 0) (hb : b = el 128 x 1) : ∀ i, i < 2 → (b ++ a).extractLsb' (128 * i) 128 = el 128 x i := fun i hi => by
  obtain h | h : i = 0 ∨ i = 1 := by omega
  · subst h; exact BitVec.extractLsb'_append_eq_right.trans ha
  · subst h; exact BitVec.extractLsb'_append_eq_left.trans hb
/-- What an instruction of 256 bits writes, and one of 128. -/
theorem setVy_low {d : VReg} {x : BitVec 512} {a b : BitVec 128} (ha : a = el 128 x 0) (hb : b = el 128 x 1) : s.setVy d (b ++ a) = setZmm s d (low 256 x) :=
  setVy_eq (two (ha.trans (low_lane (k := 2) (i := 0) (by decide)).symm) (hb.trans (low_lane (k := 2) (i := 1) (by decide)).symm)) fun i hi c =>
    (low_lane (k := 2) hi).trans (ite_eq_right (by omega))
theorem setVy_low1 {d : VReg} {x : BitVec 512} {a : BitVec 128} (ha : a = el 128 x 0) : s.setVy d ((0 : BitVec 128) ++ a) = setZmm s d (low 128 x) :=
  setVy_eq (two (ha.trans (low_lane (k := 1) (i := 0) (by decide)).symm) (low_lane (k := 1) (i := 1) (by decide)).symm) fun i hi c =>
    (low_lane (k := 1) hi).trans (ite_eq_right (by omega))
theorem setV_low1 {r : XReg} {x : BitVec 512} {a b : BitVec 128} (ha : a = el 128 x 0) (z : ∀ i, i < 4 → 1 ≤ i → el 128 x i = 0) : s.setV .l128 r a b = setZmm s (.lo r) x := by
  rw [setZmm, z 1 (by decide) (by decide), z 2 (by decide) (by decide), z 3 (by decide) (by decide), ← ha]; rfl
theorem lo_eq {r : VReg} {q : XReg} (h : lo r = some q) : r = .lo q := by cases r <;> cases h; rfl
theorem nz_eq {k q : KReg} (h : nz k = some q) : q = k ∧ k ≠ .k0 := by unfold nz at h; split at h <;> cases h; exact ⟨rfl, by assumption⟩

/-! ### Registers only -/
theorem ebin_sse {op : Bin} {o : EBinOp} (h : op.ebin = some o) : op.sse = some o.sse := by cases op <;> cases h <;> rfl
theorem edbin_sse {op : Bin} {o : E5DOp} (h : op.edbin = some o) : op.sse = some o.zbin.sse := by cases op <;> cases h <;> rfl
theorem imm {n k : Nat} (h : n < k) (hk : k ≤ 256) : (BitVec.ofNat 8 n).toNat = n := by rw [BitVec.toNat_ofNat]; exact Nat.mod_eq_of_lt (by omega)
theorem ops_le (op : Shi) : op.op.1 ≤ 256 := by cases op <;> decide
theorem ekop_eq {op : EKOp} {d : VReg} {k : KReg} {z : Bool} {w : Nat} (hk : k ≠ .k0) (hw : op.elt = some w) (w0 : 0 < w) (w64 : 64 % w = 0) {x y : BitVec 512}
    (on : ∀ i, i < 4 → op.on s i = el 128 x i) (off : ∀ i, i < 4 → op.off s d i = el 128 y i) :
    exec (.ekop op d k z) s = some (setZmm s d (pick (8 * w) (s.kreg k) x (if z then 0 else y))) := by
  have e : exec (.ekop op d k z) s = op.elt.map fun w => let f (i : Nat) := maskLane w (s.kreg k) (op.on s i) (if z then 0 else op.off s d i) i; s.setVz d (f 0) (f 1) (f 2) (f 3) := by
    cases k <;> first | rfl | exact absurd rfl hk
  rw [e, hw]
  refine congrArg some (setVz_eq (fun i => maskLane w (s.kreg k) (op.on s i) (if z then 0 else op.off s d i) i) fun i hi => ?_)
  rw [on i hi, off i hi, ← mask_lane w0 w64 hi]
  cases z
  · rfl
  · have o : el 128 (0 : BitVec 512) i = 0 := by
      apply BitVec.eq_of_getLsbD_eq; intro j hj
      rw [el, BitVec.getLsbD_extractLsb', show (0 : BitVec 512).getLsbD (128 * i + j) = false from BitVec.getLsbD_zero, show (0 : BitVec 128).getLsbD j = false from BitVec.getLsbD_zero, Bool.and_false]
    show maskLane w (s.kreg k) (el 128 x i) 0 i = maskLane w (s.kreg k) (el 128 x i) (el 128 0 i) i
    rw [o]
theorem ebin_elt {op : Bin} {o : EBinOp} (h : op.ebin = some o) : ∃ w, o.elt = some w ∧ 0 < w ∧ 64 % w = 0 ∧ op.op.1 = 8 * w := by
  cases op <;> cases h <;> exact ⟨_, rfl, by decide, by decide, rfl⟩
theorem zf_ok {f : Zf} {d a b : VReg} {k : KReg} {j : Instr} (h : f.vg d a b k = some j) : exec j s = some (setZmm s d (f.op (zmm s d) (zmm s a) (zmm s b) (s.kreg k))) := by
  have V := fun r i (hi : i < 4) => vz_zmm s r hi
  have Y := fun r i (hi : i < 2) => (vy_vz (s := s) r hi).trans (vz_zmm s r (by omega))
  have Z : ∀ r j, j < 16 → s.vzdword r j = el 32 (zmm s r) j := fun r j hj => by rw [State.vzdword, V r _ (by omega), dword_el (Nat.mod_lt _ (by decide)), Nat.div_add_mod]
  have Q : ∀ r j, j < 8 → zqwordOf (s.vz r) j = el 64 (zmm s r) j := fun r j hj => by rw [zqwordOf, V r _ (by omega), qword_el (Nat.mod_lt _ (by decide)), Nat.div_add_mod]
  cases f
  case bin op len =>
    unfold Zf.vg at h; split at h <;> try contradiction
    · next e =>
      cases e; split at h
      · next o e => cases h; exact congrArg some (setVz_eq (fun i => o.sse.eval (s.vz a i) (s.vz b i)) fun i hi => by rw [V a i hi, V b i hi]; exact bin_lane (ebin_sse e) hi)
      · next o e _ => cases h; exact congrArg some (setVz_eq (fun i => o.zbin.sse.eval (s.vz a i) (s.vz b i)) fun i hi => by rw [V a i hi, V b i hi]; exact bin_lane (edbin_sse e) hi)
      · next o e _ _ =>
        cases h; refine congrArg some (setVz_eq (fun i => o.eval (s.vz a i) (s.vz b i)) fun i hi => ?_)
        rw [V a i hi, V b i hi]
        cases op <;> cases e
        · exact (var_lane hi).1
        · exact (var_lane hi).2.1
        · exact (var_lane hi).2.2
      · split at h
        · next e =>
          subst e; cases h; refine congrArg some (setVz_eq (fun i => EPubOp.lane (.vpmaxsd a b) s d i) fun i hi => ?_)
          simp only [EPubOp.lane, V a i hi, V b i hi]
          exact (of32 (f := fun j => if (el 32 (zmm s b) j).toInt < (el 32 (zmm s a) j).toInt then el 32 (zmm s a) j else el 32 (zmm s b) j)
            (fun j => if (dword (el 128 (zmm s b) i) j).toInt < (dword (el 128 (zmm s a) i) j).toInt then dword (el 128 (zmm s a) i) j else dword (el 128 (zmm s b) i) j) hi fun j hj => by
              simp only [dword_el hj]).trans (congrArg (el 128 · i) low512.symm)
        · cases h
    · next e =>
      cases e; obtain ⟨o, e, rfl⟩ := Option.map_eq_some_iff.mp h
      refine congrArg some ?_
      simp only [EOp.exec, lanes256, Zf.op]
      rw [show bin op 256 (zmm s a) (zmm s b) = low 256 (bin op 512 (zmm s a) (zmm s b)) by rw [bin, bin, low512]]
      exact setVy_low (by rw [Y a 0 (by decide), Y b 0 (by decide)]; exact bin_lane (ebin_sse e) (by decide)) (by rw [Y a 1 (by decide), Y b 1 (by decide)]; exact bin_lane (ebin_sse e) (by decide))
    · next e =>
      cases e; obtain ⟨o, e, rfl⟩ := Option.map_eq_some_iff.mp h
      refine congrArg some ?_
      simp only [EOp.exec, Zf.op]
      rw [show bin op 128 (zmm s a) (zmm s b) = low 128 (bin op 512 (zmm s a) (zmm s b)) by rw [bin, bin, low512]]
      exact setVy_low1 (by rw [Y a 0 (by decide), Y b 0 (by decide)]; exact bin_lane (ebin_sse e) (by decide))
  case shi op n =>
    simp only [Zf.vg] at h; split at h <;> cases h
    next c =>
      have e := imm c (ops_le op)
      refine congrArg some (setVz_eq (fun i => op.eshi.sse.eval (s.vz a i) (BitVec.ofNat 8 n)) fun i hi => ?_)
      rw [V a i hi, show op.eshi.sse = op.sse by cases op <;> rfl, shi_lane (by rw [e]; exact c) hi, e]; rfl
  case shil op len n =>
    have key : n < op.op.1 → ∀ i, i < 4 → op.eshi.sse.eval (el 128 (zmm s a) i) (BitVec.ofNat 8 n) = el 128 (shi op (zmm s a) n) i := fun c i hi => by
      have e := imm c (ops_le op)
      rw [show op.eshi.sse = op.sse by cases op <;> rfl, shi_lane (by rw [e]; exact c) hi, e]
    unfold Zf.vg at h; split at h <;> try contradiction
    · next e =>
      cases e; split at h <;> cases h
      next c =>
        exact congrArg some ((setVz_eq (fun i => op.eshi.sse.eval (s.vz a i) (BitVec.ofNat 8 n)) fun i hi => by rw [V a i hi]; exact key c i hi).trans (by simp only [Zf.op, low512]))
    · next e =>
      cases e; split at h <;> cases h
      next c =>
        refine congrArg some ?_; simp only [EOp.exec, lanes256, Zf.op]
        exact setVy_low (by rw [Y a 0 (by decide)]; exact key c 0 (by decide)) (by rw [Y a 1 (by decide)]; exact key c 1 (by decide))
    · next e =>
      cases e; split at h <;> cases h
      next c =>
        refine congrArg some ?_; simp only [EOp.exec, Zf.op]
        exact setVy_low1 (by rw [Y a 0 (by decide)]; exact key c 0 (by decide))
  case shrb n =>
    have t := h; by_cases c : n < 16
    · simp only [Zf.vg, c, ite_true] at t; untr ⟨q, hq, p, hp, rfl⟩
      have e : (BitVec.ofNat 8 n).toNat = n := imm c (by decide)
      rw [lo_eq hq, lo_eq hp]
      have v0 : s.lane p 0 = el 128 (zmm s (.lo p)) 0 := vz_zmm s (.lo p) (i := 0) (by decide)
      have sh : low 128 (zmm s (.lo p)) >>> (8 * n) = low 128 (low 128 (zmm s (.lo p)) >>> (8 * n)) := by
        apply BitVec.eq_of_getLsbD_eq; intro i hi
        simp only [low, BitVec.getLsbD_setWidth, BitVec.getLsbD_ushiftRight, hi, decide_true, Bool.true_and]
        by_cases a : i < 128
        · simp [a]
        · simp [a, show ¬ 8 * n + i < 128 by omega]
      refine congrArg some (setV_low1 (x := low 128 (zmm s (.lo p)) >>> (8 * n)) (b := XShiftOp.eval .psrldq (s.lane p 1) (BitVec.ofNat 8 n)) ?_ fun i hi c => by rw [sh, low_lane (k := 1) hi, ite_eq_right (by omega)])
      simp only [v0, XShiftOp.eval, e, show min n 16 = n by omega]
      apply BitVec.eq_of_getLsbD_eq; intro i hi
      simp only [low, el, BitVec.getLsbD_extractLsb', BitVec.getLsbD_setWidth, BitVec.getLsbD_ushiftRight, hi, decide_true, Bool.true_and, Nat.mul_zero, Nat.zero_add, show i < 512 by omega]
      rw [Nat.mul_comm n 8]; by_cases a : 8 * n + i < 128
      · simp [a, show 8 * n + i < 512 by omega]
      · simp [a]
    · simp only [Zf.vg, c, ite_false] at t; cases t
  case shufd n =>
    have t := h; simp only [Zf.vg] at t; untr ⟨q, hq, p, hp, rfl⟩
    rw [lo_eq hq, lo_eq hp]
    have v0 : s.lane p 0 = el 128 (zmm s (.lo p)) 0 := vz_zmm s (.lo p) (i := 0) (by decide)
    refine congrArg some (setV_low1 (x := shufd n (zmm s (.lo p))) (b := shufDwords (s.lane p 1) n) ?_ fun i hi c => (of_few (w := 32) (m := 4) (k := 1) (by decide) rfl (by decide) hi).trans (ite_eq_right (by omega)))
    rw [v0]; exact shufd_lane
  case mov => cases h; exact congrArg some (setVz_eq _ fun i hi => V a i hi)
  case movk z =>
    have t := h; simp only [Zf.vg] at t; untr ⟨q, hq, rfl⟩
    obtain ⟨rfl, k0⟩ := nz_eq hq
    exact ekop_eq (w := 4) k0 rfl (by decide) rfl (V a) (V d)
  case movb z =>
    have t := h; simp only [Zf.vg] at t; untr ⟨q, hq, rfl⟩
    obtain ⟨rfl, k0⟩ := nz_eq hq
    exact ekop_eq (w := 1) k0 rfl (by decide) rfl (V a) (V d)
  case blendb =>
    have t := h; simp only [Zf.vg] at t; untr ⟨q, hq, rfl⟩
    obtain ⟨rfl, k0⟩ := nz_eq hq
    exact ekop_eq (op := .vpblendmb a b) (w := 1) (z := false) k0 rfl (by decide) rfl (V b) (V a)
  case bink op z =>
    have t := h; simp only [Zf.vg] at t; untr ⟨o, ho, q, hq, rfl⟩
    obtain ⟨rfl, k0⟩ := nz_eq hq
    obtain ⟨w, e1, e2, e3, e4⟩ := ebin_elt ho
    simp only [Zf.op, e4]
    exact ekop_eq (op := .bin o a b) k0 e1 e2 e3 (fun i hi => by simp only [EKOp.on, V a i hi, V b i hi]; exact bin_lane (ebin_sse ho) hi) (V d)
  case shufb => cases h; exact congrArg some (setVz_eq (fun i => XBinOp.eval .pshufb (s.vz a i) (s.vz b i)) fun i hi => by rw [V a i hi, V b i hi]; exact shufb_lane hi)
  case sadbw => cases h; exact congrArg some (setVz_eq (fun i => XBinOp.eval .psadbw (s.vz a i) (s.vz b i)) fun i hi => by rw [V a i hi, V b i hi]; exact sad_lane hi)
  case permb =>
    cases h; refine congrArg some (setVz_eq (fun i => EPubOp.lane (.vpermb a b) s d i) fun i hi => ?_)
    simp only [EPubOp.lane, V a i hi]; exact perm_lane (V b) hi (by decide) (by decide)
  case permbl n =>
    unfold Zf.vg at h; split at h <;> try contradiction
    · next e =>
      cases e; cases h; refine congrArg some (setVz_eq (fun i => EPubOp.lane (.vpermb a b) s d i) fun i hi => ?_)
      simp only [EPubOp.lane, V a i hi]; exact perm_lane (V b) hi (by decide) (by decide)
    · next e =>
      cases e; cases h; refine congrArg some (setVz_eq (fun i => EPubOp.lane (.ypermb a b) s d i) fun i hi => ?_)
      simp only [EPubOp.lane, V a i hi, Zf.op, perm]
      refine Eq.trans ?_ (of_few (w := 8) (m := 16) (k := 2) (by decide) rfl (by decide) hi).symm
      split
      · exact perm_lane (V b) hi (by decide) (by decide)
      · rfl
    · next e =>
      cases e; cases h; refine congrArg some (setVz_eq (fun i => EPubOp.lane (.xpermb a b) s d i) fun i hi => ?_)
      simp only [EPubOp.lane, V a i hi, Zf.op, perm]
      refine Eq.trans ?_ (of_few (w := 8) (m := 16) (k := 1) (by decide) rfl (by decide) hi).symm
      split
      · exact perm_lane (V b) hi (by decide) (by decide)
      · rfl
  case permd =>
    cases h; refine congrArg some (setVz_eq _ fun i hi => permd_lane hi _ fun j hj => ?_)
    rw [Z a j hj, Z b _ (Nat.mod_lt _ (by decide))]
  case permi2d =>
    cases h; refine congrArg some (setVz_eq _ fun i hi => permi2d_lane hi _ fun j hj => ?_)
    simp only [State.vperm2Dword, Z d j hj]; split
    · next c => rw [Z a _ c]
    · next c => rw [Z b _ (by have := Nat.mod_lt (el 32 (zmm s d) j).toNat (show 32 > 0 by decide); omega)]
  case permi2b =>
    cases h; refine congrArg some (setVz_eq (fun i => EPubOp.lane (.vpermi2b a b) s d i) fun i hi => ?_)
    simp only [EPubOp.lane, V d i hi]; exact permi2b_lane (V a) (V b) hi
  case ternlog n => cases h; exact congrArg some (setVz_eq (fun i => X86_64.ternlog (s.vz d i) (s.vz a i) (s.vz b i) n) fun i hi => by rw [V a i hi, V b i hi, V d i hi]; exact tern_lane hi)
  case ternlogq n => cases h; exact congrArg some (setVz_eq (fun i => X86_64.ternlog (s.vz d i) (s.vz a i) (s.vz b i) n) fun i hi => by rw [V a i hi, V b i hi, V d i hi]; exact tern_lane hi)
  case ternlogl len n =>
    unfold Zf.vg at h; split at h <;> try contradiction
    · next e => cases e; cases h; exact congrArg some ((setVz_eq (fun i => X86_64.ternlog (s.vz d i) (s.vz a i) (s.vz b i) n) fun i hi => by rw [V a i hi, V b i hi, V d i hi]; exact tern_lane hi).trans (by simp only [Zf.op, low512]))
    · next e => cases e; cases h; exact congrArg some (setVy_low1 (by rw [Y a 0 (by decide), Y b 0 (by decide), Y d 0 (by decide)]; exact tern_lane (by decide)))
  case align w n =>
    unfold Zf.vg at h; split at h <;> try contradiction
    · next e =>
      cases e; split at h <;> cases h
      next c =>
        have e := imm c (by decide)
        refine congrArg some (setVz_eq _ fun i hi => ?_)
        rw [alignd_lane (by rw [e]; exact c) hi _ _ (Z a) (Z b), e]; rfl
    · next e =>
      cases e; split at h <;> cases h
      next c =>
        have e := imm c (by decide)
        have k := fun i hi => alignq_lane (n := BitVec.ofNat 8 n) (by rw [e]; exact c) (i := i) hi _ _ (Q a) (Q b)
        rw [e] at k
        exact congrArg some (setVz_eq (fun i => alignElts 8 (zqwordOf (s.vz a)) (zqwordOf (s.vz b)) (BitVec.ofNat 8 n) (2 * i + 1) ++
          alignElts 8 (zqwordOf (s.vz a)) (zqwordOf (s.vz b)) (BitVec.ofNat 8 n) (2 * i)) k)
  case zxbd => cases h; exact congrArg some (setVz_eq _ fun i hi => zxbd_lane (V a 0 (by decide)) hi)
  case zxbw => cases h; exact congrArg some (setVz_eq _ fun i hi => zxbw_lane (V a) hi)
  case extract len n =>
    unfold Zf.vg at h; split at h <;> try contradiction
    · next e =>
      cases e; split at h <;> cases h
      next c =>
        have e := imm c (by decide)
        have l : ∀ i, i < 4 → el 128 ((el 128 (zmm s a) n).setWidth 512) i = if i < 1 then el 128 (zmm s a) n else 0 := fun i hi => by
          have := low_lane (x := (el 128 (zmm s a) n).setWidth 512) (k := 1) hi
          rw [show low (128 * 1) ((el 128 (zmm s a) n).setWidth 512) = (el 128 (zmm s a) n).setWidth 512 by simp [low]] at this
          rw [this]; split
          · next c =>
            rw [show i = 0 by omega]; apply BitVec.eq_of_getLsbD_eq; intro j hj
            rw [el, BitVec.getLsbD_extractLsb', BitVec.getLsbD_setWidth]; simp [hj, show j < 512 by omega]
          · rfl
        refine congrArg some (setVz_eq (fun i => if i = 0 then s.vz a ((BitVec.ofNat 8 n).toNat % 4) else 0) fun i hi => ?_)
        simp only [Zf.op]
        rw [l i hi, e, Nat.mod_eq_of_lt c, V a n c]; exact ite_congr (by simp) (fun _ => rfl) fun _ => rfl
    · next e =>
      cases e; split at h <;> cases h
      next c =>
        have e := imm c (by decide)
        have l : ∀ i, i < 4 → el 128 ((el 256 (zmm s a) n).setWidth 512) i = if i < 2 then el 128 (zmm s a) (2 * n + i) else 0 := fun i hi => by
          have := low_lane (x := (el 256 (zmm s a) n).setWidth 512) (k := 2) hi
          rw [show low (128 * 2) ((el 256 (zmm s a) n).setWidth 512) = (el 256 (zmm s a) n).setWidth 512 by simp [low]] at this
          rw [this]; split
          · next c =>
            apply BitVec.eq_of_getLsbD_eq; intro j hj
            simp only [el, BitVec.getLsbD_extractLsb', BitVec.getLsbD_setWidth, hj, show 128 * i + j < 512 by omega, show 128 * i + j < 256 by omega, decide_true, Bool.true_and]
            congr 1; omega
          · rfl
        refine congrArg some (setVz_eq (fun i => if i = 0 then s.vz a (2 * ((BitVec.ofNat 8 n).toNat % 2)) else if i = 1 then s.vz a (2 * ((BitVec.ofNat 8 n).toNat % 2) + 1) else 0) fun i hi => ?_)
        simp only [Zf.op]
        rw [l i hi, e, Nat.mod_eq_of_lt c, V a _ (by omega), V a _ (by omega)]
        obtain h | h | h | h : i = 0 ∨ i = 1 ∨ i = 2 ∨ i = 3 := by omega
        all_goals subst h; rfl
  case multishift =>
    cases h; refine congrArg some (setVz_eq (fun i => EPubOp.lane (.vpmultishiftqb a b) s d i) fun i hi => ?_)
    simp only [EPubOp.lane, V a i hi, V b i hi]; exact multi_lane hi
  case popb =>
    cases h; refine congrArg some (setVz_eq (fun i => EPubOp.lane (.vpopcntb a) s d i) fun i hi => ?_)
    simp only [EPubOp.lane, V a i hi]; exact popb_lane hi
  case spread =>
    have t := h; simp only [Zf.vg] at t; untr ⟨q, hq, rfl⟩
    obtain ⟨rfl, k0⟩ := nz_eq hq
    refine (show exec (.epub (.vpexpandb q a) d) s = _ from ite_eq_right (by simpa [EPubOp.mask] using k0)).trans (congrArg some (setVz_eq (fun i => EPubOp.lane (.vpexpandb q a) s d i) fun i hi => ?_))
    simp only [EPubOp.lane, V d i hi]; exact spread_lane (V a) hi
  case squeeze =>
    have t := h; simp only [Zf.vg] at t; untr ⟨q, hq, rfl⟩
    obtain ⟨rfl, k0⟩ := nz_eq hq
    refine (show exec (.epub (.vpcompressb q a) d) s = _ from ite_eq_right (by simpa [EPubOp.mask] using k0)).trans (congrArg some (setVz_eq (fun i => EPubOp.lane (.vpcompressb q a) s d i) fun i hi => ?_))
    simp only [EPubOp.lane, V d i hi]; exact squeeze_lane (V a) hi
  case affine => cases h; exact congrArg some (setVz_eq (fun i => affineBytes (s.vz a i) (s.vz b i) 0) fun i hi => by rw [V a i hi, V b i hi]; exact affine_lane hi)
end Minlz.AMD64
