import Minlz.AMD64.SimZ
import Minlz.AMD64.OwnMem
import Minlz.AMD64.SimY
/-! Each step of the proof's machine is one of Verified Garbage's x86-64 machine, so that a run of the one is a run of the other:
`run_vg`, at the end. -/
set_option linter.unusedSimpArgs false
namespace Minlz.AMD64
open Minlz.Asm
open VG hiding Byte
open VG.X86_64 hiding Src Cond
variable {W : World} {L : Lay} {P : Nat} {v0 v : State} {s : St}

/-- **The link.** What `next` says of an allowed instruction is what Verified Garbage's machine does, without a fault. -/
theorem sim (X : Fixed W L P v0.rd v0.wr) (gl : ∀ k n, L.sym k = some n → (v0.syms n).toNat = W.glob k) (h : Rel W L P v0 v s) {i : I} (hL : L.slots + L.ups ≤ L.arr + 31) (o : ok W s i) {j} (t : trans L i = some j) :
    ∃ v', vexec j v = some v' ∧ Rel W L P v0 v' (next W s i) := by
  have hw := h.k.1; have hw' := h.k.2.1
  have X' : Fixed W L P v.rd v.wr := by rw [hw, hw']; exact X
  cases i with
  | mov z d x =>
    cases z
    · simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t
      obtain ⟨q, hq, y, hy, rfl⟩ := t
      obtain ⟨w, e1, e2⟩ := src32_eq h X hy
      exact ⟨_, by simp only [vexec, exec, e1, Option.map_some], h.set32 hq e2⟩
    · cases x with
      | r n =>
        simp only [trans] at t; split at t
        · next k hk =>
          simp only [bind] at t; split at t
          · next hs =>
            simp only [Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨q, hq, rfl⟩ := t
            obtain ⟨p, r⟩ := h.slot X' hk hs hL (h.g hq) (a := v.ea (spOp (L.at (L.arr + k)))) (sp_ea h X (by have := X.at_le hs; omega))
            refine ⟨_, by simp only [vexec, exec, State.store64, p, ite_true]; rfl, ?_⟩
            simp only [Mem.writeW, BitVec.setWidth_eq]; exact r
          · cases t
        · untr ⟨q, hq, y, hy, rfl⟩
          obtain ⟨w, e1, e2⟩ := src_eq h X hy
          exact ⟨_, by simp only [vexec, exec, e1, Option.map_some], h.set hq e2⟩
      | i n =>
        simp only [trans] at t; split at t
        · next k hk =>
          split at t
          · next hs =>
            cases t
            obtain ⟨p, r⟩ := h.slot X' hk hs.1 hL (imm_fits hs.2) (a := v.ea (spOp (L.at (L.arr + k)))) (sp_ea h X (by have := X.at_le hs.1; omega))
            refine ⟨_, by simp only [vexec, exec, State.store64, p, ite_true]; rfl, ?_⟩
            simp only [Mem.writeW, BitVec.setWidth_eq]; exact r
          · cases t
        · split at t
          · next hn =>
            simp only [bind, Option.bind_eq_some_iff, Option.some.injEq] at t
            obtain ⟨q, hq, rfl⟩ := t; exact ⟨_, rfl, h.set hq (by rw [BitVec.toNat_ofNat]; exact Nat.mod_eq_of_lt hn)⟩
          · cases t
  | zero z d =>
    cases z <;> simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t <;> obtain ⟨q, hq, p, hp, rfl⟩ := t <;>
      cases hq.symm.trans hp
    · refine ⟨_, by simp only [vexec, exec, execAlu32, readSrc32, Option.bind_some]; rfl, ?_⟩
      simp only [next]; rw [set_fl]
      exact (h.fl no no).set32 hq (by rw [BitVec.xor_self]; rfl)
    · refine ⟨_, by simp only [vexec, exec, execAlu, readSrc, Option.bind_some]; rfl, ?_⟩
      simp only [next]; rw [set_fl]
      exact (h.fl no no).set hq (by rw [BitVec.xor_self]; rfl)
  | lea z d a =>
    cases z <;> simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t <;> obtain ⟨q, hq, m, hm, rfl⟩ := t
    · exact ⟨_, rfl, h.set32 hq (by rw [BitVec.toNat_setWidth, ea_eq h hm])⟩
    · exact ⟨_, rfl, h.set hq (ea_eq h hm)⟩
  | add z d n x =>
    cases z <;> simp only [trans] at t <;> split at t <;> first | cases t; done | skip
    · rename_i e
      subst e
      untr ⟨q, hq, y, hy, rfl⟩
      simp only [next]; rw [set_fl]
      obtain ⟨w, e1, e2⟩ := src_eq32 h X hy
      refine ⟨_, by simp only [vexec, exec, execAlu32, e1, Option.bind_some]; rfl, (h.fl no no).set32 hq ?_⟩
      rw [BitVec.toNat_add, g32 h hq, e2]; simp only [Sz.res]; omega
    rename_i e
    subst e
    split at t
    · next k m hk =>
      split at t
      · next hs =>
        untr ⟨q, hq, rfl⟩
        exact slot_ch h X hL hk hs fun w hw => by rw [BitVec.toNat_add, hw, h.g hq]
      · cases t
    · cases t
    · untr ⟨q, hq, y, hy, rfl⟩
      simp only [next]; rw [set_fl]
      obtain ⟨w, e1, e2⟩ := src_eq h X hy
      refine ⟨_, by simp only [vexec, exec, execAlu, e1, Option.bind_some]; rfl, (h.fl no no).set hq ?_⟩
      rw [BitVec.toNat_add, h.g hq, e2]
  | sub d n x =>
    simp only [trans] at t; split at t
    · next e =>
      subst e
      split at t
      · next k m hk =>
        split at t
        · next hs =>
          untr ⟨q, hq, rfl⟩
          exact slot_ch h X hL hk hs fun w hw => by
            have := w.isLt; have := (v.gpr q).isLt
            rw [BitVec.toNat_sub, hw, h.g hq]; simp only [St.src]; have := h.g hq; omega
        · cases t
      · cases t
    · cases t
  | bfi w d n =>
    match w, t with
    | 0, t | 1, t | 2, t | 3, t | _ + 5, t => cases t
    | 4, t =>
      simp only [trans] at t; split at t
      · next k hk =>
        split at t
        · next hs =>
          untr ⟨q, hq, rfl⟩
          obtain ⟨p, r⟩ := slot_st4 h X hL hk hs (u := (v.gpr q).setWidth 32) (n := s.get n) (by rw [BitVec.toNat_setWidth, h.g hq])
          exact ⟨_, by simp only [vexec, exec, State.store32, p, ite_true]; rfl, r⟩
        · cases t
      · cases t
  | cset | sub32 | adds | low | clz | rbit | bic | orl | bfx | addr | addrs | cmpr | ccmp | ldp | ldxp | ld2p | st2p | ld2 | st2 | ldd | tbl8 | tbl | vimm | addv | movl | subr | insd | neon => cases t
  | mul d n m =>
    simp only [trans] at t; split at t
    · next e =>
      subst e
      untr ⟨q, hq, p, hp, rfl⟩
      refine ⟨_, rfl, ?_⟩
      simp only [next]; rw [set_fl]
      refine (h.fl no no).set hq ?_
      rw [BitVec.ofInt_mul, BitVec.ofInt_toInt, BitVec.ofInt_toInt, BitVec.toNat_mul, h.g hq, h.g hp]
    · cases t
  | shl z d n k =>
    cases z <;> simp only [trans] at t <;> split at t <;> first | cases t | skip
    all_goals
      rename_i e
      obtain ⟨e, e'⟩ := e
      subst e
      untr ⟨q, hq, rfl⟩
      simp only [next]; rw [set_fl]
    · refine ⟨_, by simp only [vexec, exec, execShift32, e', and_self, ite_true]; rfl, (h.fl no no).set32 hq ?_⟩
      rw [BitVec.toNat_shiftLeft, g32 h hq, Nat.shiftLeft_eq, Nat.mod_mul_mod]
    · refine ⟨_, by simp only [vexec, exec, execShift, e', and_self, ite_true]; rfl, (h.fl no no).set hq ?_⟩
      rw [BitVec.toNat_shiftLeft, h.g hq, Nat.shiftLeft_eq]
  | shlb d k =>
    simp only [trans] at t; split at t
    · next c =>
      untr ⟨q, hq, rfl⟩
      refine ⟨_, by simp only [vexec, exec, execShl8, c, and_self, ite_true]; rfl, ?_⟩
      simp only [next]; rw [set_fl]
      refine (h.fl no no).set hq ?_
      refine (congrArg BitVec.toNat (low_or (w := 8) (by decide) (v.gpr q) _)).trans ?_
      rw [BitVec.toNat_setWidth, Nat.mod_eq_of_lt (BitVec.isLt _), low_append 1 rfl (by decide), h.g hq, BitVec.toNat_shiftLeft, BitVec.toNat_setWidth, h.g hq, Nat.shiftLeft_eq, Nat.mod_mul_mod]
    · cases t
  | sar d n k =>
    simp only [trans] at t; split at t
    · next c =>
      obtain ⟨c0, c⟩ := c
      subst c0
      untr ⟨q, hq, rfl⟩
      refine ⟨_, by simp only [vexec, exec, execShift, c, and_self, ite_true]; rfl, ?_⟩
      simp only [next]; rw [set_fl]
      refine (h.fl no no).set hq ?_
      have g := h.g hq
      have o : s.get d < 9223372036854775808 := o
      have m : (v.gpr q).msb = false := by rw [BitVec.msb_eq_decide]; simp only [decide_eq_false_iff_not]; omega
      rw [BitVec.sshiftRight_eq_of_msb_false m, BitVec.toNat_ushiftRight, g, Nat.shiftRight_eq_div_pow]
    · cases t
  | ctz d n =>
    simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨q, hq, p, hp, rfl⟩ := t
    refine ⟨_, rfl, ?_⟩
    simp only [next]; rw [set_fl]
    exact (h.fl no no).set hq (by rw [ctz_link, h.g hp])
  | subs d n x =>
    simp only [trans] at t; split at t
    · next e =>
      subst e
      untr ⟨p, hq, y, hy, rfl⟩
      obtain ⟨w, e1, e2⟩ := src_eq h X hy
      refine ⟨_, by simp only [vexec, exec, execAlu, e1, Option.bind_some]; rfl, ?_⟩
      have g := h.g hq
      have b1 := (v.gpr p).isLt; have b2 := w.isLt
      have q : (v.gpr p - w).toNat = (((s.get d : Int) - s.src x) % W64).toNat := by rw [BitVec.toNat_sub, ← g, ← e2]; omega
      simp only [next]; rw [set_fl]
      refine (h.fl (yes ?_) (yes ?_)).set hq q
      · rw [beq_zero, q, ← g, ← e2]; congr 1; apply propext; omega
      · rw [g, e2]
    · cases t
  | subs32 d n x =>
    simp only [trans] at t; split at t
    · next e =>
      subst e
      untr ⟨p, hq, y, hy, rfl⟩
      obtain ⟨w, e1, e2⟩ := src_eq32 h X hy
      refine ⟨_, by simp only [vexec, exec, execAlu32, e1, Option.bind_some]; rfl, ?_⟩
      have g := g32 h hq
      have b1 := ((v.gpr p).setWidth 32).isLt; have b2 := w.isLt
      have q : ((v.gpr p).setWidth 32 - w).toNat = (((s.get d : Int) - s.src x) % W32).toNat := by rw [BitVec.toNat_sub]; omega
      simp only [next]; rw [set_fl]
      refine (h.fl (yes ?_) (yes ?_)).set32 hq q
      · rw [beq_zero, BitVec.toNat_sub, g, e2]; congr 1; apply propext; omega
      · rw [g, e2]
    · cases t
  | inc z d =>
    cases z <;> simp only [trans] at t
    · untr ⟨q, hq, rfl⟩
      refine ⟨_, rfl, ?_⟩
      simp only [next]; rw [set_fl]
      exact (h.fl no no).set32 hq (by rw [BitVec.toNat_add, g32 h hq]; simp only [Sz.res]; simp)
    split at t
    · next k hk =>
      split at t
      · next hs => cases t; exact slot_ch h X hL hk hs fun w hw => by rw [BitVec.toNat_add, hw]; rfl
      · cases t
    · untr ⟨q, hq, rfl⟩
      refine ⟨_, rfl, ?_⟩
      simp only [next]; rw [set_fl]
      exact (h.fl no no).set hq (by rw [BitVec.toNat_add, h.g hq]; rfl)
  | dec z d =>
    cases z <;> simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t <;> obtain ⟨p, hq, rfl⟩ := t
    · have g := g32 h hq
      have b1 := ((v.gpr p).setWidth 32).isLt
      have q : ((v.gpr p).setWidth 32 - 1).toNat = (((s.get d : Int) - 1) % W32).toNat := by
        rw [BitVec.toNat_sub, g, show (1 : BitVec 32).toNat = 1 from rfl]; omega
      refine ⟨_, rfl, ?_⟩
      simp only [next]; rw [set_fl]
      refine (h.fl (yes ?_) h.cf).set32 hq q
      rw [beq_zero, q]; congr 1; apply propext; omega
    · have g := h.g hq
      have b1 := (v.gpr p).isLt
      have q : (v.gpr p - 1).toNat = (((s.get d : Int) - 1) % W64).toNat := by
        rw [BitVec.toNat_sub, ← g, show (1 : BitVec 64).toNat = 1 from rfl]; omega
      refine ⟨_, rfl, ?_⟩
      simp only [next]; rw [set_fl]
      refine (h.fl (yes ?_) h.cf).set hq q
      rw [beq_zero, q, ← g]; congr 1; apply propext; omega
  | xor d n m =>
    simp only [trans] at t; split at t
    · next e =>
      subst e
      untr ⟨q, hq, p, hp, rfl⟩
      refine ⟨_, by simp only [vexec, exec, execAlu, readSrc, Option.bind_some]; rfl, ?_⟩
      simp only [next]; rw [set_fl]
      exact (h.fl no no).set hq (by rw [BitVec.toNat_xor, h.g hq, h.g hp])
    · cases t
  | or d n m =>
    simp only [trans] at t; split at t
    · next e =>
      subst e
      untr ⟨q, hq, p, hp, rfl⟩
      refine ⟨_, by simp only [vexec, exec, execAlu32, readSrc32, Option.bind_some]; rfl, ?_⟩
      simp only [next]; rw [set_fl]
      exact (h.fl no no).set32 hq (by rw [BitVec.toNat_or, g32 h hq, g32 h hp]; exact Nat.or_mod_two_pow (n := 32).symm)
    · cases t
  | cmpb a b =>
    simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨p, hp, q, hq, rfl⟩ := t
    refine ⟨_, rfl, ?_⟩
    have r := cmp_rel h (a := (v.gpr p).setWidth 8) (b := (v.gpr q).setWidth 8) (y := s.get a % 256) (x := s.get b % 256)
      (by rw [BitVec.toNat_setWidth, h.g hp]) (by rw [BitVec.toNat_setWidth, h.g hq])
    rwa [show decide (s.get b % 256 = s.get a % 256) = decide (s.get a % 256 = s.get b % 256) from decide_eq_decide.mpr eq_comm] at r
  | tsts a b =>
    simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨p, hp, q, hq, rfl⟩ := t
    refine ⟨_, by simp only [vexec, exec, execAlu, readSrc, Option.bind_some]; rfl, h.fl (yes ?_) no⟩
    rw [beq_zero, BitVec.toNat_and, h.g hp, h.g hq]
  | tsti a k =>
    simp only [trans] at t; split at t
    · next hk =>
      untr ⟨p, hp, rfl⟩
      refine ⟨_, by simp only [vexec, exec, execAlu, readSrc, Option.bind_some]; rfl, h.fl (yes ?_) no⟩
      rw [beq_zero, BitVec.toNat_and, h.g hp, imm_eq hk]
    · cases t
  | cmpr8 r a =>
    simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨p, hq, m, hm, rfl⟩ := t
    have ha := ea_eq h hm
    have pr := (h.mr.ld X' ha o (by decide)).1
    have q := h.mr.le X' ha o (by decide)
    have e2 : (v.mem.readW (v.ea m) 64).toNat = le s.m (s.ea a) 8 := by rw [← q]; simp only [Mem.readW, BitVec.setWidth_eq]
    refine ⟨_, by simp only [vexec, exec, execAlu, readSrc, State.load64, pr, ite_true, Option.bind_some]; rfl, ?_⟩
    have g := h.g hq
    have b1 := (v.gpr p).isLt; have b2 := (v.mem.readW (v.ea m) 64).isLt
    refine h.fls (yes ?_) (yes ?_) fun b hb => ⟨_, _, rfl, rfl, ?_⟩
    · rw [beq_zero, BitVec.toNat_sub, ← g, ← e2]; congr 1; apply propext; omega
    · rw [← g, ← e2]
    · refine (slt_eq64 _ _).trans (Eq.trans ?_ (Option.some.inj hb)); rw [g, e2]
  | shr z d n k =>
    cases z <;> simp only [trans] at t <;> split at t <;> first | cases t | skip
    all_goals
      rename_i e
      obtain ⟨e, e'⟩ := e
      subst e
      untr ⟨q, hq, rfl⟩
      simp only [next]; rw [set_fl]
    · refine ⟨_, by simp only [vexec, exec, execShift32, e', and_self, ite_true]; rfl, (h.fl no no).set32 hq ?_⟩
      rw [BitVec.toNat_ushiftRight, g32 h hq, Nat.shiftRight_eq_div_pow]
    · refine ⟨_, by simp only [vexec, exec, execShift, e', and_self, ite_true]; rfl, (h.fl no no).set hq ?_⟩
      rw [BitVec.toNat_ushiftRight, h.g hq, Nat.shiftRight_eq_div_pow]
  | lows z d n k =>
    cases z <;> simp only [trans] at t <;> split at t <;> first | cases t | skip
    all_goals
      rename_i e
      obtain ⟨e, e'⟩ := e
      subst e
      have ml := mask_lt e'
      untr ⟨p, hq, rfl⟩
      simp only [next]; rw [set_fl]
    · have q : ((v.gpr p).setWidth 32 &&& BitVec.ofNat 32 (2 ^ k - 1)).toNat = s.get d % 2 ^ k := by
        rw [BitVec.toNat_and, g32 h hq, BitVec.toNat_ofNat, Nat.mod_eq_of_lt (show 2 ^ k - 1 < 2 ^ 32 by omega), Nat.and_two_pow_sub_one_eq_mod]
        exact Nat.mod_mod_of_dvd _ (Nat.pow_dvd_pow 2 (show k ≤ 32 by omega))
      refine ⟨_, by simp only [vexec, exec, execAlu32, readSrc32, Option.bind_some]; rfl, (h.fl (yes ?_) no).set32 hq q⟩
      rw [beq_zero, q]
    · have q : (v.gpr p &&& (BitVec.ofNat 32 (2 ^ k - 1)).signExtend 64).toNat = s.get d % 2 ^ k := by
        rw [BitVec.toNat_and, h.g hq, imm_eq ml, Nat.and_two_pow_sub_one_eq_mod]
      refine ⟨_, by simp only [vexec, exec, execAlu, readSrc, Option.bind_some]; rfl, (h.fl (yes ?_) no).set hq q⟩
      rw [beq_zero, q]
  | ext d n k =>
    match k, t with
    | 8, t | 16, t =>
      simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨q, hq, p, hp, rfl⟩ := t
      exact ⟨_, rfl, h.set hq (by simp only [BitVec.toNat_setWidth, h.g hp]; omega)⟩
  | cmp z a x =>
    cases z
    · simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨p, hq, y, hy, rfl⟩ := t
      obtain ⟨w, e1, e2⟩ := src32_eq h X hy
      refine ⟨_, by simp only [vexec, exec, execAlu32, e1, Option.bind_some]; rfl, ?_⟩
      have g := g32 h hq
      have b1 := ((v.gpr p).setWidth 32).isLt; have b2 := w.isLt
      refine h.fls (yes ?_) (yes ?_) fun b hb => ⟨_, _, rfl, rfl, ?_⟩
      · rw [beq_zero, BitVec.toNat_sub]; simp only [Sz.opd, ← g, ← e2]; congr 1; apply propext; omega
      · simp only [Sz.opd, ← g, ← e2]
      · refine (slt_eq _ _).trans (Eq.trans ?_ (Option.some.inj hb))
        rw [g, e2]; exact decide_eq_decide.mpr (by omega)
    · -- What the compare of two numbers of 64 bits leaves, wherever they were.
      have go : ∀ u w : BitVec 64, u.toNat = s.get a → w.toNat = s.src x → Rel W L P v0 (cmpFlags v u w) (next W s (.cmp .q a x)) := fun u w g e2 => by
        have b1 := u.isLt; have b2 := w.isLt
        refine h.fls (yes ?_) (yes ?_) fun b hb => ⟨_, _, rfl, rfl, ?_⟩
        · rw [beq_zero, BitVec.toNat_sub]; simp only [Sz.opd, ← g, ← e2]; congr 1; apply propext; omega
        · simp only [Sz.opd, ← g, ← e2]
        · refine (slt_eq64 _ _).trans (Eq.trans ?_ (Option.some.inj hb)); rw [g, e2]
      simp only [trans] at t; split at t
      · next k hk =>
        split at t
        · next hs =>
          obtain ⟨p, g⟩ := slot_ld h X hs
          rw [(slot_eq hk).1] at g
          cases x with
          | i n =>
            dsimp only at t; split at t
            · next hf => cases t; exact ⟨_, by simp only [vexec, exec, State.load64, p, ite_true, Mem.readW, BitVec.setWidth_eq, Option.map_some], go _ _ g (imm_fits hf)⟩
            · cases t
          | r r =>
            simp only [bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨q, hq, rfl⟩ := t
            exact ⟨_, by simp only [vexec, exec, State.load64, p, ite_true, Mem.readW, BitVec.setWidth_eq, Option.map_some], go _ _ g (h.g hq)⟩
        · cases t
      · simp only [bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨p, hq, y, hy, rfl⟩ := t
        obtain ⟨w, e1, e2⟩ := src_eq h X hy
        exact ⟨_, by simp only [vexec, exec, execAlu, e1, Option.bind_some]; rfl, go _ _ (h.g hq) e2⟩
  | tst z a =>
    cases z <;> simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t <;> obtain ⟨p, hq, q, hp, rfl⟩ := t <;>
      cases hq.symm.trans hp
    · refine ⟨_, by simp only [vexec, exec, execAlu32, readSrc32, Option.bind_some]; rfl, h.fls (yes ?_) no fun b hb => ⟨_, _, rfl, rfl, ?_⟩⟩
      · rw [beq_zero, BitVec.and_self, g32 h hq]
      · rw [BitVec.and_self, ← Option.some.inj hb, BitVec.msb_eq_decide, g32 h hq, Bool.bne_false]; exact decide_eq_decide.mpr (by omega)
    · refine ⟨_, by simp only [vexec, exec, execAlu, readSrc, Option.bind_some]; rfl, h.fls (yes ?_) no fun b hb => ⟨_, _, rfl, rfl, ?_⟩⟩
      · rw [beq_zero, BitVec.and_self, h.g hq]
      · have := (v.gpr p).isLt; rw [h.g hq] at this
        rw [BitVec.and_self, ← Option.some.inj hb, BitVec.msb_eq_decide, h.g hq, Bool.bne_false]; exact decide_eq_decide.mpr (by omega)
  | bt n =>
    simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨q, hq, rfl⟩ := t
    refine ⟨_, rfl, h.fl no (yes ?_)⟩
    rw [← h.g hq, BitVec.getLsbD, Nat.testBit_zero]
  | csel c z d n m =>
    obtain ⟨b, hb⟩ : ∃ b, holds s c = some b := Option.ne_none_iff_exists'.mp o
    cases z
    · simp only [trans] at t; split at t
      · next e =>
        subst e
        untr ⟨k, hk, q, hq, p, hp, rfl⟩
        refine ⟨_, by simp only [vexec, exec, execCmov32, csim h hb hk, Option.map_some]; rfl, h.set32 hq ?_⟩
        cases b <;> simp only [hb, Sz.opd, BitVec.toNat_setWidth] <;> simp [h.g hq, h.g hp]
      · cases t
    · simp only [trans] at t; split at t
      · next e =>
        subst e
        untr ⟨k, hk, q, hq, p, hp, rfl⟩
        have hb' := csim h hb hk
        refine ⟨_, by simp only [vexec, exec, execCmov, readSrc, hb', Option.map_some, Option.bind_some]; rfl, ?_⟩
        cases b
        · have : next W s (.csel c .q d n d) = s := by simp only [next, hb, Sz.opd, Option.some.injEq, Bool.false_eq_true, ite_false, set_get]
          rw [this]; exact h
        · have : next W s (.csel c .q d n d) = s.set d (s.get n) := by simp only [next, hb, Sz.opd]; simp
          rw [this]; exact h.set hq (h.g hp)
      · cases t
  | ld w d a =>
    match w, t, o with
    | 1, t, o | 2, t, o | 4, t, o | 8, t, o =>
      simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨q, hq, m, hm, rfl⟩ := t
      have ha := ea_eq h hm
      have p := (h.mr.ld X' ha o (by decide)).1
      have r := h.mr.le X' ha o (by decide)
      first
        | (refine ⟨_, by simp only [vexec, exec, State.load8, p, ite_true]; rfl, h.set hq ?_⟩
           rw [BitVec.toNat_setWidth, ← r]; simp [Mem.read]; omega)
        | (refine ⟨_, by simp only [vexec, exec, readSrc, readSrc32, State.load16, State.load32, State.load64, p, ite_true]; rfl, h.set hq ?_⟩
           have l := le_lt s.m (s.ea a) 8
           have l4 := le_lt s.m (s.ea a) 4
           have l2 := le_lt s.m (s.ea a) 2
           simp only [Mem.readW, BitVec.toNat_setWidth]; rw [r]; omega)
  | ldlo w d a =>
    match w, t, o with
    | 1, t, o =>
      simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨q, hq, m, hm, rfl⟩ := t
      have ha := ea_eq h hm
      have p := (h.mr.ld X' ha o (by decide)).1
      have r := h.mr.le X' ha o (by decide)
      refine ⟨_, by simp only [vexec, exec, State.load8, p, ite_true]; rfl, h.set hq ?_⟩
      rw [low_or (by decide), BitVec.toNat_setWidth, Nat.mod_eq_of_lt (BitVec.isLt _), low_append 1 rfl (by decide), h.g hq, ← r]; simp [Mem.read]
    | 2, t, o =>
      simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨q, hq, m, hm, rfl⟩ := t
      have ha := ea_eq h hm
      have p := (h.mr.ld X' ha o (by decide)).1
      have r := h.mr.le X' ha o (by decide)
      refine ⟨_, by simp only [vexec, exec, State.load16, p, ite_true]; rfl, h.set hq ?_⟩
      rw [low_or (by decide), BitVec.toNat_setWidth, Nat.mod_eq_of_lt (BitVec.isLt _), low_append 2 rfl (by decide), h.g hq, ← r]; simp only [Mem.readW, BitVec.setWidth_eq]
  | st w a n =>
    match w, t, o with
    | 1, t, o | 2, t, o | 4, t, o | 8, t, o =>
      simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨m, hm, q, hq, rfl⟩ := t
      have ha := ea_eq h hm
      obtain ⟨p, r⟩ := h.mr.st X' ha o (by decide)
      refine ⟨_, by simp only [vexec, exec, State.store8, State.store16, State.store32, State.store64, p, ite_true]; rfl,
        h.mem (r _ _ fun j hj => byteOf_low ?_ hj)⟩
      simp only [BitVec.toNat_setWidth, h.g hq] <;> omega
  | ldx d a =>
    simp only [trans] at t; split at t
    · next l =>
      untr ⟨q, hd, m, hm, rfl⟩
      have ha := ea_eq h hm
      obtain ⟨p, r⟩ := h.mr.ld X' ha o (by decide)
      refine ⟨_, by simp only [vexec, exec, State.load128, p, ite_true]; rfl, h.setx l hd fun j hj => ?_⟩
      rw [r j hj, ← read_byte v.mem _ hj]; simp only [Mem.readW, BitVec.setWidth_eq]
    · cases t
  | stx a n =>
    simp only [trans] at t; split at t
    case isFalse => cases t
    rename_i l0
    untr ⟨m, hm, q, hn, rfl⟩
    obtain ⟨p, r⟩ := h.mr.st X' (ea_eq h hm) o (by decide)
    refine ⟨_, by simp only [vexec, exec, State.store128, p, ite_true]; rfl, h.mem (r _ _ fun j hj => ?_)⟩
    rw [h.x hn j (by have := X.lay.vec; omega)]; simp only [vb, hj, ite_true, byte, BitVec.setWidth_eq]
  | stxa a n =>
    simp only [trans] at t; split at t
    case isFalse => cases t
    rename_i l0
    untr ⟨m, hm, q, hn, rfl⟩
    have ha := ea_eq h hm
    obtain ⟨p, r⟩ := h.mr.st X' ha o.1 (by decide)
    refine ⟨_, by simp only [vexec, exec, State.store128, ha, o.2, p, ite_true]; rfl, h.mem (r _ _ fun j hj => ?_)⟩
    rw [h.x hn j (by have := X.lay.vec; omega)]; simp only [vb, hj, ite_true, byte, BitVec.setWidth_eq]
  | sti a n =>
    simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨m, hm, rfl⟩ := t
    have ha := ea_eq h hm
    obtain ⟨p, r⟩ := h.mr.st X' ha o (by decide)
    refine ⟨_, by simp only [vexec, exec, State.store8, p, ite_true]; rfl, h.mem (r _ _ fun j hj => byteOf_low ?_ hj)⟩
    simp only [BitVec.toNat_setWidth, BitVec.toNat_ofNat]; omega
  | cmpm w n a =>
    match w, t, o with
    | 1, t, o =>
      simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨m, hm, q, hq, rfl⟩ := t
      have ha := ea_eq h hm
      have p := (h.mr.ld X' ha o (by decide)).1
      have r := h.mr.le X' ha o (by decide)
      refine ⟨_, by simp only [vexec, exec, State.load8, p, ite_true, Option.map_some]; rfl, cmp_rel h ?_ ?_⟩
      · rw [← r]; simp [Mem.read]
      · rw [BitVec.toNat_setWidth, h.g hq]
    | 2, t, o | 4, t, o | 8, t, o =>
      simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨m, hm, q, hq, rfl⟩ := t
      have ha := ea_eq h hm
      have p := (h.mr.ld X' ha o (by decide)).1
      have r := h.mr.le X' ha o (by decide)
      refine ⟨_, by simp only [vexec, exec, State.load16, State.load32, State.load64, p, ite_true, Option.map_some]; rfl, cmp_rel h ?_ ?_⟩
      · rw [← r]; simp only [Mem.readW, BitVec.setWidth_eq]
      · first
          | (rw [BitVec.toNat_setWidth, h.g hq])
          | (rw [h.g hq]; exact (Nat.mod_eq_of_lt (h.g hq ▸ (v.gpr q).isLt)).symm)
  | xorm d a =>
    simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨q, hq, m, hm, rfl⟩ := t
    have ha := ea_eq h hm
    have p := (h.mr.ld X' ha o (by decide)).1
    have r := h.mr.le X' ha o (by decide)
    have e : (v.gpr q ^^^ v.mem.readW (v.ea m) 64).toNat = s.get d ^^^ le s.m (s.ea a) 8 := by
      rw [BitVec.toNat_xor, h.g hq, ← r]; simp only [Mem.readW, BitVec.setWidth_eq]
    refine ⟨_, by simp only [vexec, exec, execAlu, readSrc, State.load64, p, ite_true, Option.bind_some]; rfl, ?_⟩
    simp only [next]; rw [set_fl]
    refine (h.fl (yes ?_) no).set hq e
    rw [beq_zero, e]; congr 1; exact xor_eq.symm
  | addm d a =>
    simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨q, hq, m, hm, rfl⟩ := t
    have ha := ea_eq h hm
    have p := (h.mr.ld X' ha o (by decide)).1
    have r := h.mr.le X' ha o (by decide)
    have e : (v.gpr q + v.mem.readW (v.ea m) 64).toNat = (s.get d + le s.m (s.ea a) 8) % W64 := by
      rw [BitVec.toNat_add, h.g hq, ← r]; simp only [Mem.readW, BitVec.setWidth_eq]
    refine ⟨_, by simp only [vexec, exec, execAlu, readSrc, State.load64, p, ite_true, Option.bind_some]; rfl, ?_⟩
    simp only [next]; rw [set_fl]
    exact (h.fl no no).set hq e
  | arg d a =>
    simp only [trans] at t; split at t
    · next c =>
      untr ⟨q, hq, rfl⟩
      have l := X.lay; have l1 := l.args; have l2 := l.sp; have l3 := l.ret; have := h.sp; have c1 := c.1
      obtain ⟨p, r⟩ := h.mr.get X' a c (a := v.ea (spOp (L.sp + a.off))) (by rw [sp_ea h X (by omega)]; omega)
      refine ⟨_, by simp only [vexec, exec, readSrc, State.load64, p, ite_true]; rfl, h.set hq ?_⟩
      simp only [Mem.readW, BitVec.setWidth_eq]; exact r
    · cases t
  | argb d a k =>
    simp only [trans] at t; split at t
    · next c =>
      obtain ⟨c, hk⟩ := c
      untr ⟨q, hq, rfl⟩
      have l := X.lay; have l1 := l.args; have l2 := l.sp; have l3 := l.ret; have := h.sp; have c1 := c.1
      simp only [Arg.off] at c1
      obtain ⟨p, r⟩ := h.mr.getb X' _ c hk (a := v.ea (spOp (L.sp + 8 * a + k))) (by rw [sp_ea h X (by omega)]; show _ = P + 8 * a + k; omega)
      refine ⟨_, by simp only [vexec, exec, State.load8, p, ite_true]; rfl, h.set hq ?_⟩
      rw [BitVec.toNat_setWidth, r]; exact Nat.mod_eq_of_lt (Nat.lt_of_lt_of_le (Nat.mod_lt _ (by decide)) (by decide))
    · cases t
  | resb r =>
    simp only [trans] at t; split at t
    · next c =>
      untr ⟨q, hq, rfl⟩
      have l := X.lay; have l2 := l.sp; have l3 := l.ret; have := h.sp
      obtain ⟨p, r'⟩ := h.mr.retb X' c (a := v.ea (spOp (L.sp + L.ret))) (by rw [sp_ea h X (by omega)]; omega) ((v.gpr q).setWidth 8)
      refine ⟨_, by simp only [vexec, exec, State.store8, p, ite_true]; rfl, ?_⟩
      have e : ((v.gpr q).setWidth 8).toNat = s.get r % 256 := by simp only [BitVec.toNat_setWidth, h.g hq]
      rw [e] at r'; exact h.mem r'
    · cases t
  | result x =>
    have l := X.lay; have l2 := l.sp; have l3 := l.ret; have := h.sp
    have ea := sp_ea h X (k := L.sp + L.ret) (by omega)
    cases x with
    | r n =>
      simp only [trans] at t; split at t
      · next c =>
        untr ⟨q, hq, rfl⟩
        obtain ⟨p, r⟩ := h.mr.ret X' c (a := v.ea (spOp (L.sp + L.ret))) (by rw [ea]; omega) (v.gpr q)
        rw [h.g hq] at r
        refine ⟨_, by simp only [vexec, exec, State.store64, p, ite_true]; rfl, ?_⟩
        simp only [Mem.writeW, BitVec.setWidth_eq]
        exact h.mem r
      · cases t
    | i n =>
      simp only [trans] at t; split at t
      · next hn =>
        cases t
        obtain ⟨p, r⟩ := h.mr.ret X' hn.2 (a := v.ea (spOp (L.sp + L.ret))) (by rw [ea]; omega) ((BitVec.ofNat 32 n).signExtend 64)
        rw [show ((BitVec.ofNat 32 n).signExtend 64).toNat = n from hn.1.elim imm_eq fun e => by subst e; rfl] at r
        refine ⟨_, by simp only [vexec, exec, State.store64, p, ite_true]; rfl, ?_⟩
        simp only [Mem.writeW, BitVec.setWidth_eq]
        exact h.mem r
      · cases t
  | saved d =>
    simp only [trans] at t; split at t
    · next c =>
      untr ⟨q, hq, rfl⟩
      have l := X.lay; have l2 := l.sp; have l3 := l.ret; have := h.sp
      obtain ⟨p, r⟩ := h.mr.sav X' c (a := v.ea (spOp (L.sp + L.ret))) (by rw [sp_ea h X (by omega)]; omega)
      refine ⟨_, by simp only [vexec, exec, readSrc, State.load64, p, ite_true]; rfl, h.set hq ?_⟩
      simp only [Mem.readW, BitVec.setWidth_eq]; exact r
    · cases t
  | neg d n =>
    simp only [trans] at t; split at t
    · next e =>
      subst e
      untr ⟨q, hq, rfl⟩
      refine ⟨_, rfl, ?_⟩
      simp only [next]; rw [set_fl]
      refine (h.fl no no).set hq ?_
      rw [BitVec.toNat_sub, h.g hq]; have := (v.gpr q).isLt; rw [h.g hq] at this
      simp only [BitVec.ofNat_eq_ofNat, BitVec.toNat_ofNat]; omega
    · cases t
  | and z d n m =>
    cases z <;> simp only [trans] at t <;> first | cases t; done | skip
    split at t
    · next e =>
      subst e
      untr ⟨q, hq, p, hp, rfl⟩
      refine ⟨_, by simp only [vexec, exec, execAlu, readSrc, Option.bind_some]; rfl, ?_⟩
      simp only [next]; rw [set_fl]
      exact (h.fl no no).set hq (by rw [BitVec.toNat_and, h.g hq, h.g hp])
    · cases t
  | xori d n k =>
    simp only [trans] at t; split at t
    · next e =>
      obtain ⟨e, hk⟩ := e
      subst e
      untr ⟨q, hq, rfl⟩
      refine ⟨_, by simp only [vexec, exec, execAlu, readSrc, Option.bind_some]; rfl, ?_⟩
      simp only [next]; rw [set_fl]
      exact (h.fl no no).set hq (by rw [BitVec.toNat_xor, h.g hq, imm_eq hk])
    · cases t
  | shrv d n m =>
    simp only [trans] at t; split at t
    · untr ⟨q, hq, p, hp, r, hr, rfl⟩
      refine ⟨_, rfl, ?_⟩
      simp only [next]; rw [set_fl]
      refine (h.fl (z' := v.zf) (c' := v.cf) (o := v.of) (g := v.sf) no no).set hq ?_
      simp only [ShiftxOp.var, VarShiftOp.eval, BitVec.toNat_ushiftRight, h.g hp, h.g hr, Nat.shiftRight_eq_div_pow]
    · split at t
      · next c =>
        obtain ⟨rfl, rfl⟩ := c
        untr ⟨q, hq, rfl⟩
        refine ⟨_, rfl, ?_⟩
        simp only [next]; rw [set_fl]
        refine (h.fl no no).set hq ?_
        simp only [VarShiftOp.eval, BitVec.toNat_ushiftRight, h.g hq, h.g (show reg .cx = some .rcx from rfl), Nat.shiftRight_eq_div_pow]
      · cases t
  | shlv d n m =>
    simp only [trans] at t; split at t
    · untr ⟨q, hq, p, hp, r, hr, rfl⟩
      refine ⟨_, rfl, ?_⟩
      simp only [next]; rw [set_fl]
      refine (h.fl (z' := v.zf) (c' := v.cf) (o := v.of) (g := v.sf) no no).set hq ?_
      simp only [ShiftxOp.var, VarShiftOp.eval, BitVec.toNat_shiftLeft, h.g hp, h.g hr, Nat.shiftLeft_eq]
    · split at t
      · next c =>
        obtain ⟨rfl, rfl⟩ := c
        untr ⟨q, hq, rfl⟩
        refine ⟨_, rfl, ?_⟩
        simp only [next]; rw [set_fl]
        refine (h.fl no no).set hq ?_
        simp only [VarShiftOp.eval, BitVec.toNat_shiftLeft, h.g hq, h.g (show reg .cx = some .rcx from rfl), Nat.shiftLeft_eq]
      · cases t
  | bsr d n =>
    simp only [trans] at t; untr ⟨q, hq, p, hp, rfl⟩
    have nz : v.gpr p ≠ 0 := fun e => o (by rw [← h.g hp, e]; rfl)
    refine ⟨_, by simp only [vexec, exec, execBitScan, nz, ite_false]; rfl, ?_⟩
    simp only [next]; rw [set_fl]
    exact (h.fl no no).set hq (by rw [bsr_link nz, h.g hp])
  | setb c d =>
    obtain ⟨b, hb⟩ : ∃ b, holds s c = some b := Option.ne_none_iff_exists'.mp o
    simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨k, hk, q, hq, rfl⟩ := t
    refine ⟨_, by simp only [vexec, exec, csim h hb hk, Option.map_some]; rfl, h.set hq ?_⟩
    rw [low_or (by decide), BitVec.toNat_setWidth, Nat.mod_eq_of_lt (BitVec.isLt _), low_append 1 rfl (by decide), h.g hq, hb]; cases b <;> rfl
  | orq d n x =>
    simp only [trans] at t; split at t
    · next e =>
      subst e
      split at t
      · next k m hk =>
        split at t
        · next hs =>
          untr ⟨q, hq, rfl⟩
          exact slot_ch h X hL hk hs fun w hw => by rw [BitVec.toNat_or, hw, h.g hq]
        · cases t
      · next k i hk =>
        split at t
        · next hs => cases t; exact slot_ch h X hL hk hs.1 fun w hw => by rw [BitVec.toNat_or, hw, imm_eq hs.2]
        · cases t
      · untr ⟨q, hq, y, hy, rfl⟩
        obtain ⟨w, e1, e2⟩ := src_eq h X hy
        simp only [next]; rw [set_fl]
        refine ⟨_, by simp only [vexec, exec, execAlu, e1, Option.bind_some]; rfl, (h.fl no no).set hq ?_⟩
        rw [BitVec.toNat_or, h.g hq, e2]
    · cases t
  | andi d n k =>
    simp only [trans] at t; split at t
    · next e =>
      obtain ⟨e, hk⟩ := e
      subst e
      untr ⟨q, hq, rfl⟩
      refine ⟨_, by simp only [vexec, exec, execAlu, readSrc, Option.bind_some]; rfl, ?_⟩
      simp only [next]; rw [set_fl]
      exact (h.fl no no).set hq (by rw [BitVec.toNat_and, h.g hq, imm_fits hk])
    · cases t
  | ori d n k =>
    simp only [trans] at t; split at t
    · next e =>
      obtain ⟨e, hk⟩ := e
      subst e
      untr ⟨q, hq, rfl⟩
      refine ⟨_, by simp only [vexec, exec, execAlu32, readSrc32, Option.bind_some]; rfl, ?_⟩
      simp only [next]; rw [set_fl]
      refine (h.fl no no).set32 hq ?_
      rw [BitVec.toNat_or, g32 h hq, BitVec.toNat_ofNat]; exact Nat.or_mod_two_pow (n := 32).symm
    · cases t
  | subm d a =>
    simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨p, hq, m, hm, rfl⟩ := t
    have ha := ea_eq h hm
    have pr := (h.mr.ld X' ha o (by decide)).1
    have r := h.mr.le X' ha o (by decide)
    refine ⟨_, by simp only [vexec, exec, execAlu, readSrc, State.load64, pr, ite_true, Option.bind_some]; rfl, ?_⟩
    have g := h.g hq
    have e2 : (v.mem.readW (v.ea m) 64).toNat = le s.m (s.ea a) 8 := by rw [← r]; simp only [Mem.readW, BitVec.setWidth_eq]
    have b1 := (v.gpr p).isLt; have b2 := (v.mem.readW (v.ea m) 64).isLt
    have q : (v.gpr p - v.mem.readW (v.ea m) 64).toNat = (((s.get d : Int) - le s.m (s.ea a) 8) % W64).toNat := by rw [BitVec.toNat_sub, ← g, ← e2]; omega
    simp only [next]; rw [set_fl]
    refine (h.fl (yes ?_) (yes ?_)).set hq q
    · rw [beq_zero, q, ← g, ← e2]; congr 1; apply propext; omega
    · rw [g, e2]
  | cmpmi a n =>
    simp only [trans] at t; split at t
    · next hn =>
      untr ⟨m, hm, rfl⟩
      have ha := ea_eq h hm
      have pr := (h.mr.ld X' ha o (by decide)).1
      have r := h.mr.le X' ha o (by decide)
      have q := cmp_rel h (a := v.mem.readW (v.ea m) 64) (b := (BitVec.ofNat 32 n).signExtend 64) (y := le s.m (s.ea a) 8) (x := n)
        (by rw [← r]; simp only [Mem.readW, BitVec.setWidth_eq]) (imm_eq hn)
      refine ⟨_, by simp only [vexec, exec, State.load64, pr, ite_true, Option.map_some]; rfl, ?_⟩
      rwa [show decide (n = le s.m (s.ea a) 8) = decide (le s.m (s.ea a) 8 = n) from decide_eq_decide.mpr eq_comm] at q
    · cases t
  | bzhi d n m =>
    simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨q, hq, p, hp, r, hr, rfl⟩ := t
    refine ⟨_, rfl, ?_⟩
    simp only [next]; rw [set_fl]
    refine (h.fl no no).set hq ?_
    have b := (v.gpr p).isLt
    rw [h.g hr]; split
    · next c => rw [and_low _ c, h.g hp]
    · next c => rw [h.g hp] at *; exact (Nat.mod_eq_of_lt (Nat.lt_of_lt_of_le b (Nat.pow_le_pow_right (by decide) (by omega)))).symm
  | glob d k =>
    simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨q, hq, n, hn, rfl⟩ := t
    exact ⟨_, rfl, h.set hq (by rw [h.sy]; exact gl _ _ hn)⟩
  | stn a n =>
    simp only [trans] at t; split at t
    · next hn =>
      untr ⟨m, hm, rfl⟩
      have ha := ea_eq h hm
      obtain ⟨p, r⟩ := h.mr.st X' ha o (by decide)
      refine ⟨_, by simp only [vexec, exec, State.store64, p, ite_true]; rfl, h.mem (r _ _ fun j hj => byteOf_low ?_ hj)⟩
      simp only [BitVec.setWidth_eq, imm_eq hn]; omega
    · cases t
  | ldy d a =>
    simp only [trans] at t; split at t
    · next l =>
      untr ⟨q, hd, m, hm, rfl⟩
      have ha := ea_eq h hm
      obtain ⟨p, r⟩ := h.mr.ld X' ha o (by decide)
      refine ⟨_, by simp only [vexec, exec, State.load256, p, ite_true]; rfl, h.sety l hd fun j hj => ⟨?_, ?_⟩⟩
      · rw [r j (by omega), ← read_byte v.mem (n := 32) _ (by omega)]
        rw [byte_ex hj, Nat.zero_add]; simp only [Mem.readW, BitVec.setWidth_eq]
      · rw [r (16 + j) (by omega), ← read_byte v.mem (n := 32) _ (by omega)]
        rw [byte_ex hj, show 128 + 8 * j = 8 * (16 + j) by omega]; simp only [Mem.readW, BitVec.setWidth_eq]
    · cases t
  | sty a n =>
    simp only [trans] at t; split at t
    · next l =>
      untr ⟨m, hm, q, hn, rfl⟩
      obtain ⟨p, r⟩ := h.mr.st X' (ea_eq h hm) o (by decide)
      refine ⟨_, by simp only [vexec, exec, State.store256, p, ite_true]; rfl, h.mem (r _ _ fun j hj => ?_)⟩
      rw [h.x hn j (by omega)]; simp only [vb, State.ymm, byte, BitVec.setWidth_eq]
      split
      · next c => rw [BitVec.extractLsb'_append_eq_of_add_le (by omega)]
      · next c => rw [BitVec.extractLsb'_append_eq_of_le (by omega), show 8 * j - 128 = 8 * (j - 16) by omega]
    · cases t
  | bcast d a =>
    simp only [trans] at t; split at t
    · next l =>
      untr ⟨q', hd, m, hm, rfl⟩
      have ha := ea_eq h hm
      obtain ⟨p, r⟩ := h.mr.ld X' ha o (by decide)
      have q : ∀ j, j < 16 → s.m (s.ea a + j) = byte (v.mem.readW (v.ea m) 128) j := fun j hj => by
        rw [r j hj, ← read_byte v.mem _ hj]; simp only [Mem.readW, BitVec.setWidth_eq, byte]
      refine ⟨_, by simp only [vexec, exec, State.load128, p, ite_true]; rfl, h.sety l hd fun j hj => ⟨?_, ?_⟩⟩
      · rw [Nat.mod_eq_of_lt hj]; exact q j hj
      · rw [show (16 + j) % 16 = j by omega]; exact q j hj
    · cases t
  | vadd d n m =>
    simp only [trans] at t; split at t
    · next l =>
      untr ⟨p, hd, q, hn, r, hm, rfl⟩
      refine ⟨_, rfl, h.sety l hd fun j hj => ?_⟩
      simp only [VBinOp.sse, XBinOp.eval, byte_ofBytes hj, h.x hn _ (show j < L.vec by omega), h.x hm _ (show j < L.vec by omega), h.x hn _ (show 16 + j < L.vec by omega), h.x hm _ (show 16 + j < L.vec by omega), vb_lo hj, vb_hi, and_self]
    · cases t
  | movrx d n =>
    simp only [trans] at t; split at t
    · next l =>
      untr ⟨q, hq, p, hn, rfl⟩
      refine ⟨_, rfl, h.set hq ?_⟩
      exact (le_bits (v := v.xmm p) (f := s.getx n) (w := 8) (a := 0) (k := 0) fun j hj => by rw [h.x hn _ (by omega), Nat.zero_add, vb_lo (by omega)]; rfl).symm
    · cases t
  | movxr d n =>
    simp only [trans] at t; split at t
    · next l =>
      untr ⟨p, hd, q, hq, rfl⟩
      refine ⟨_, rfl, h.setl (b := 0) l hd fun j hj => ⟨?_, by rw [ite_eq_right (by omega)]⟩⟩
      rw [byte_two hj]; split
      · next c => exact byteOf_ext (h.g hq)
      · next c => simp
    · cases t
  | ldz d a =>
    simp only [trans] at t; split at t
    · next l =>
      untr ⟨q, hd, m, hm, rfl⟩
      have ha := ea_eq h hm
      obtain ⟨p, r⟩ := h.mr.ld X' ha o (by decide)
      refine ⟨_, by simp only [vexec, exec, State.load128, p, ite_true, Option.map_some]; rfl, h.setl (b := 0) l hd fun j hj => ⟨?_, by rw [ite_eq_right (by omega)]⟩⟩
      rw [ite_eq_left hj, r j hj, ← read_byte v.mem _ hj]; simp only [Mem.readW, BitVec.setWidth_eq, byte]
    · cases t
  | movd d n =>
    simp only [trans] at t; split at t
    · next l =>
      untr ⟨p, hd, q, hq, rfl⟩
      refine ⟨_, rfl, h.setl (b := 0) l hd fun j hj => ⟨?_, by rw [ite_eq_right (by omega)]⟩⟩
      split
      · next c =>
        rw [byteOf_ext (h.g hq)]
        apply BitVec.eq_of_getLsbD_eq; intro i hi
        simp only [byte, BitVec.getLsbD_extractLsb', BitVec.getLsbD_setWidth, hi, decide_true, Bool.true_and, show 8 * j + i < 32 by omega, show 8 * j + i < 128 by omega]
      · next c =>
        apply BitVec.eq_of_getLsbD_eq; intro i hi
        simp only [byte, BitVec.getLsbD_extractLsb', BitVec.getLsbD_setWidth, hi, decide_true, Bool.true_and, show ¬ 8 * j + i < 32 by omega, decide_false, Bool.false_and, Bool.and_false]; simp
    · cases t
  | dupb d n =>
    simp only [trans] at t; split at t
    · next l =>
      untr ⟨p, hd, q, hn, rfl⟩
      have e : s.getx n 0 = byte (v.lane q 0) 0 := by rw [h.x hn 0 (by omega), vb_lo (by omega)]
      exact ⟨_, rfl, h.sety l hd fun j hj => by rw [byte_ofBytes hj]; exact ⟨e, e⟩⟩
    · cases t
  | high d n =>
    simp only [trans] at t; split at t
    · next l =>
      untr ⟨p, hd, q, hn, rfl⟩
      refine ⟨_, rfl, h.setl (b := 0) l hd fun j hj => ⟨?_, by rw [ite_eq_right (by omega)]⟩⟩
      rw [ite_eq_left hj, h.x hn _ (by omega), vb_hi]; rfl
    · cases t
  | swap d n =>
    simp only [trans] at t; split at t
    · next l =>
      untr ⟨p, hd, q, hn, rfl⟩
      refine ⟨_, rfl, h.setl (b := shufDwords (v.lane q 1) 0x4e) l hd fun j hj => ⟨?_, by rw [ite_eq_right (by omega)]⟩⟩
      have e := shuf_swap
      rw [ite_eq_left hj, e, byte_two hj, h.x hn _ (by omega), vb_lo (by omega)]; split
      · next c => rw [show (j + 8) % 16 = 8 * 1 + j by omega]; exact (byte_q (by omega)).symm
      · next c => rw [show (j + 8) % 16 = j - 8 by omega]; exact ((byte_q (by omega)).trans (by rw [Nat.mul_zero, Nat.zero_add])).symm
    · cases t
  | mask d n =>
    simp only [trans] at t; split at t
    · next l =>
      untr ⟨q, hq, p, hn, rfl⟩
      refine ⟨_, rfl, h.set hq ?_⟩
      exact (mask_eq (Nat.le_refl 32) fun i hi => by
        rw [h.x hn i (by omega), show (vb v p i) = (v.ymm p).extractLsb' (8 * i) 8 from ?_]
        simp only [vb, State.ymm, byte]; split
        · next c => rw [BitVec.extractLsb'_append_eq_of_add_le (by omega)]
        · next c => rw [BitVec.extractLsb'_append_eq_of_le (by omega), show 8 * i - 128 = 8 * (i - 16) by omega]).1
    · cases t
  | vsr w k d n =>
    simp only [trans] at t; split at t
    · next c =>
      obtain ⟨c1, rfl, c3⟩ := c
      untr ⟨p, hd, q, hn, rfl⟩
      exact ⟨_, rfl, h.sety c1 hd fun j hj => ⟨by have := Hf.srlw (.inl rfl) c3 (h.hf c1 hn).1 j hj; rwa [Nat.zero_add] at this, Hf.srlw (.inr rfl) c3 (h.hf c1 hn).2 j hj⟩⟩
    · cases t
  | res w k r =>
    have sto : L.res = true → k ≤ 64 → 0 < w → (v.ea (spOp (L.sp + L.ret + 8 + k))).toNat = W.xlo + k := fun c hk _ => by
      have l := X.lay; have l2 := l.sp; have l3 := l.ret; have := h.sp; have x := X.res c
      rw [sp_ea h X (by omega), x]; omega
    simp only [trans] at t; split at t
    · next c =>
      obtain ⟨c, hk, rfl⟩ := c
      untr ⟨q, hq, rfl⟩
      obtain ⟨p, r⟩ := h.mr.st X' (sto c hk (by decide)) (.inr (.inr o)) (by decide)
      refine ⟨_, by simp only [vexec, exec, State.store8, p, ite_true]; rfl, h.mem (r _ _ fun j hj => byteOf_low ?_ hj)⟩
      simp only [BitVec.toNat_setWidth, h.g hq]; exact Nat.mod_mod ..
    · split at t
      · next c =>
        obtain ⟨c, hk, rfl⟩ := c
        untr ⟨q, hq, rfl⟩
        obtain ⟨p, r⟩ := h.mr.st X' (sto c hk (by decide)) (.inr (.inr o)) (by decide)
        refine ⟨_, by simp only [vexec, exec, State.store64, p, ite_true]; rfl, h.mem (r _ _ fun j hj => byteOf_low ?_ hj)⟩
        have := (v.gpr q).isLt; rw [BitVec.toNat_setWidth, ← h.g hq]
      · cases t
  | vop p z d n m =>
    simp only [trans] at t; split at t
    · cases t
    next l =>
    have l : L.vec = 32 := Decidable.not_not.mp l
    have x0 : ∀ {x q}, xreg x = some q → ∀ j, j < 16 → s.getx x j = byte (v.lane q 0) j := fun hx j hj => by rw [h.x hx _ (by omega), vb_lo hj]
    have x1 : ∀ {x q}, xreg x = some q → ∀ j, j < 16 → s.getx x (16 + j) = byte (v.lane q 1) j := fun hx j hj => by rw [h.x hx _ (by omega), vb_hi]
    have y0 : ∀ {x q}, xreg x = some q → ∀ j, j < 16 → s.getx x (0 + j) = byte (v.lane q 0) j := fun hx j hj => by rw [Nat.zero_add]; exact x0 hx j hj
    split at t
    · next c =>
      obtain ⟨rfl, rfl⟩ := c
      untr ⟨q, hd, qn, hn, qm, hm, rfl⟩
      refine ⟨_, rfl, h.setl (b := (qword (v.lane qn 1) 1 + qword (v.lane qm 1) 1) ++ (qword (v.lane qn 1) 0 + qword (v.lane qm 1) 0)) l hd fun j hj => ⟨?_, by rw [ite_eq_right (by omega)]⟩⟩
      have := addq_half (o := 0) rfl (y0 hn) (y0 hm) hj
      rw [Nat.zero_add] at this
      rw [ite_eq_left hj]; exact this
    split at t
    · next c =>
      obtain ⟨rfl, rfl⟩ := c
      untr ⟨q, hd, qn, hn, qm, hm, rfl⟩
      refine ⟨_, rfl, h.setl (b := qword (v.lane qm 1) 0 ++ qword (v.lane qn 1) 0) l hd fun j hj => ⟨?_, by rw [ite_eq_right (by omega)]⟩⟩
      rw [ite_eq_left hj, Vop.op]; refine Eq.trans ?_ (byte_two hj).symm
      dsimp only; split
      · next c => rw [x0 hn j hj, byte_q c, Nat.mul_zero, Nat.zero_add]
      · next c => rw [x0 hm (j - 8) (by omega), byte_q (by omega), Nat.mul_zero, Nat.zero_add]
    split at t
    · subst_vars
      have fin : ∀ {q} (_ : xreg d = some q) {a b : BitVec 128}, (∀ j, j < 16 → p.op (s.getx n) (s.getx m) j = byte a j ∧ p.op (s.getx n) (s.getx m) (16 + j) = byte b j) →
          Rel W L P v0 (v.setV .l256 q a b) (next W s (.vop p 32 d n m)) := fun hd _ _ e =>
        h.sety l hd fun j hj => by rw [ite_eq_left (by omega), ite_eq_left (by omega)]; exact e j hj
      cases p <;> first | (cases t; done) | skip
      all_goals (untr ⟨q, hd, qn, hn, qm, hm, rfl⟩; refine ⟨_, rfl, fin hd fun j hj => ?_⟩)
      · simp only [Vop.op, x0 hn _ hj, x0 hm _ hj, x1 hn _ hj, x1 hm _ hj, VBinOp.sse, XBinOp.eval, byte, BitVec.extractLsb'_and, and_self]
      · simp only [Vop.op, x0 hn _ hj, x0 hm _ hj, x1 hn _ hj, x1 hm _ hj, VBinOp.sse, XBinOp.eval, byte, BitVec.extractLsb'_xor, and_self]
      · refine ⟨?_, ?_⟩ <;> rw [VBinOp.sse, ev_eq, byte_ofBytes hj, Vop.op]
        · dsimp only; rw [x0 hn _ hj, x0 hm _ hj]
        · dsimp only; rw [x1 hn _ hj, x1 hm _ hj]
      · simp only [Vop.op, x0 hn _ hj, x0 hm _ hj, x1 hn _ hj, x1 hm _ hj, VBinOp.sse, ev_min, ev_max, byte_ofBytes hj, and_self]
      · simp only [Vop.op, x0 hn _ hj, x0 hm _ hj, x1 hn _ hj, x1 hm _ hj, VBinOp.sse, ev_min, ev_max, byte_ofBytes hj, and_self]
      · have := addq_half (o := 0) rfl (y0 hn) (y0 hm) hj
        rw [Nat.zero_add] at this
        exact ⟨this, addq_half rfl (x1 hn) (x1 hm) hj⟩
      · have := sad_half (o := 0) rfl (y0 hn) (y0 hm) hj
        rw [Nat.zero_add] at this
        exact ⟨this, sad_half rfl (x1 hn) (x1 hm) hj⟩
      · refine ⟨by dsimp only [Vop.op]; rw [ite_eq_left hj]; exact x0 hn j hj, ?_⟩
        dsimp only [Vop.op]; rw [ite_eq_right (by omega), Nat.add_sub_cancel_left]; exact x0 hm j hj
    · cases t
  | vopg f d n g k =>
    simp only [trans] at t; split at t
    · next l =>
      untr ⟨q, hd, qn, hn, m, hm, rfl⟩
      have b := rd_lt X' o (by decide); have g := gl _ _ hm
      obtain ⟨x, p, r⟩ := h.binm32 X' l hd hn (e := v.syms m + BitVec.ofNat 64 k) (by simp only [h.sy, BitVec.toNat_add, BitVec.toNat_ofNat, g]; omega) o f
      exact ⟨_, by simp only [vexec, p, Option.map_some], r⟩
    · cases t
  | shuf d t' i =>
    simp only [trans] at t; split at t
    · next l =>
      untr ⟨p, hd, q, ht, r, hi, rfl⟩
      refine ⟨_, rfl, h.sety l hd fun j hj => ?_⟩
      have lt : ∀ c : BitVec 8, (c.extractLsb' 0 4).toNat = c.toNat % 16 := fun c => by simp
      simp only [VBinOp.sse, XBinOp.eval, byte_ofBytes hj, h.x hi _ (show j < L.vec by omega), h.x hi _ (show 16 + j < L.vec by omega), vb_lo hj, vb_hi, msb8, lt]
      have h1 := fun c : BitVec 8 => h.x ht (j / 16 * 16 + c.toNat % 16) (by omega)
      have h2 := fun c : BitVec 8 => h.x ht ((16 + j) / 16 * 16 + c.toNat % 16) (by omega)
      have k1 := fun c : BitVec 8 => vb_lo (v := v) (x := q) (j := c.toNat % 16) (by omega)
      have k2 := fun c : BitVec 8 => vb_hi (v := v) (x := q) (j := c.toNat % 16)
      simp only [show j / 16 = 0 by omega, show (16 + j) / 16 = 1 by omega, Nat.zero_mul, Nat.zero_add, Nat.one_mul] at *
      simp only [h1, h2, k1, k2]
      constructor <;> (try split) <;> (try split) <;> first | rfl | omega | simp_all
    · cases t
  | blend d m a b =>
    simp only [trans] at t; split at t
    · next l =>
      untr ⟨p, hd, qa, ha, qb, hb, q, hm, rfl⟩
      refine ⟨_, rfl, h.sety l hd fun j hj => ?_⟩
      simp only [blendvBytes, byte_ofBytes hj, h.x ha _ (show j < L.vec by omega), h.x ha _ (show 16 + j < L.vec by omega), h.x hb _ (show j < L.vec by omega), h.x hb _ (show 16 + j < L.vec by omega), h.x hm _ (show j < L.vec by omega), h.x hm _ (show 16 + j < L.vec by omega), vb_lo hj, vb_hi, msb8]
      constructor <;> (try split) <;> (try split) <;> first | rfl | omega | simp_all
    · cases t
  | vzero =>
    simp only [trans] at t; split at t
    case isFalse => cases t
    rename_i l0
    cases t
    have vz : ∀ x j, vb { v with ymmHi := fun _ => 0, zmmHi := fun _ => 0 } x j = if j < 16 then vb v x j else 0 := by
      intro x j; simp only [vb]; split
      · rfl
      · simp [byte]
    refine ⟨_, rfl, ⟨fun {r q} hr => (h.g hr).trans (by cases r <;> rfl), fun {x q} hx j hj => ?_, h.mr.slots fun k _ => slv_congr (fun k => by cases slotR L.up k <;> rfl) rfl k,
      h.zf, h.cf, h.lf, h.sp, h.k, h.sy, fun e => absurd e l0⟩⟩
    refine Eq.trans ?_ (vz _ _).symm
    rw [← h.x hx j hj]; cases x <;> rfl
  | avx o' =>
    by_cases e : ∃ d, o' = .negl d
    · obtain ⟨d, rfl⟩ := e
      simp only [trans] at t; untr ⟨q, hq, rfl⟩
      refine ⟨_, rfl, ?_⟩
      simp only [next, Z.next]; rw [set_fl]
      refine (h.fl no no).set32 hq ?_
      rw [show ∀ x : BitVec 32, 0 - x = -x from fun x => BitVec.zero_sub x, BitVec.toNat_neg, g32 h hq]
    · have t' : (if L.vec = 0 then ztrans L o' else none) = some j := by rw [← t]; cases o' <;> first | rfl | exact absurd ⟨_, rfl⟩ e
      split at t'
      · next l0 => exact zsim X gl h l0 o t'
      · cases t'
  | avx2 o' =>
    simp only [trans] at t; split at t
    · next l => exact ysim X h l o t
    · split at t
      · next d n =>
        split at t
        · next l =>
          untr ⟨q, hq, p, hn, rfl⟩
          refine ⟨_, rfl, h.set hq ?_⟩
          exact (mask_eq (n := 16) (by decide) fun i hi => by
            rw [h.x hn i (by omega), vb_lo hi]; simp only [State.ymm, byte, State.lane]; rw [BitVec.extractLsb'_append_eq_of_add_le (by omega)]; rfl).1
        · cases t
      · cases t

/-- A machine of the proof's model that describes `v`, whose slots hold `sl`. -/
def absSt (L : Lay) (v : State) (rt : Nat) (sl : Nat → Nat) : St where
  ax := (v.gpr .rax).toNat
  bx := (v.gpr .rbx).toNat
  cx := (v.gpr .rcx).toNat
  dx := (v.gpr .rdx).toNat
  si := (v.gpr .rsi).toNat
  di := (v.gpr .rdi).toNat
  r8 := (v.gpr .r8).toNat
  r9 := (v.gpr .r9).toNat
  r10 := (v.gpr .r10).toNat
  r11 := (v.gpr .r11).toNat
  r12 := (v.gpr .r12).toNat
  r13 := (v.gpr .r13).toNat
  r14 := (v.gpr .r14).toNat
  r15 := (v.gpr .r15).toNat
  bp := (v.gpr .rbp).toNat
  t1 := 0
  t2 := (v.gpr .rsp).toNat
  f0 := sl (L.arr + (slot L.up .f0).getD 0)
  f1 := sl (L.arr + (slot L.up .f1).getD 0)
  f2 := sl (L.arr + (slot L.up .f2).getD 0)
  f3 := sl (L.arr + (slot L.up .f3).getD 0)
  f4 := sl (L.arr + (slot L.up .f4).getD 0)
  g := fun n => sl (L.arr + (slot L.up (.g n)).getD 0)
  v := fun n => (xreg (.v n)).elim (fun _ => 0) (vb v)
  x0 := vb v .xmm0
  x1 := vb v .xmm1
  x2 := vb v .xmm2
  x3 := vb v .xmm3
  x4 := vb v .xmm4
  x5 := vb v .xmm5
  zf := v.zf
  cf := v.cf
  lf := none
  m := flat v.mem
  rt := rt
  zs := ⟨fun r => zmm v (zreg r), fun k => v.kreg (kreg k), fun j => byteOf (sl (j / 8)) (j % 8)⟩

/-- **A run of the proof's machine is one of Verified Garbage's.** Both start with what `X` and `mr` say of the memory. -/
theorem run_vg {Lab : Type} {code : Lab → List (Ln Lab)} (all : Whole L code) {l : Lab} {Q : St → Prop} {v : State} {rt : Nat} {sl : Nat → Nat}
    (hL : L.slots + L.ups ≤ L.arr + 31) (hP : (v.gpr .rsp).toNat + L.sp = P) (X : Fixed W L P v.rd v.wr) (mr : MRel W L P v.mem (flat v.mem) rt sl)
    (gl : ∀ k n, L.sym k = some n → (v.syms n).toNat = W.glob k)
    (r : Run code W Q (code l) (absSt L v rt sl)) :
    VRun oexec eval (vcode L code) (fun t => ∃ u sl, Q u ∧ MRel W L P t.mem u.m u.rt sl ∧ t.gpr .rsp = v.gpr .rsp ∧ sl = slv L u) (vcode L code l) v := by
  have h : Rel W L P v v (absSt L v rt sl) :=
    ⟨fun {r q} hr => by cases r <;> cases hr <;> rfl, fun {x q} hx j _ => by cases x <;> first | (cases hx; rfl) | (simp only [St.getx, absSt, hx, Option.elim_some]),
      mr.slots fun k hk => by
        simp only [slv]; split
        · next c =>
          have b : sl k < W64 := by rw [← mr.slot k (by have := X.lay.arr; omega)]; exact BitVec.isLt _
          exact ((le_of fun j hj => by dsimp only [absSt]; rw [show (8 * k + j) / 8 = k by omega, show (8 * k + j) % 8 = j by omega]).trans (Nat.mod_eq_of_lt b)).symm
        · next c =>
          obtain ⟨j, rfl⟩ : ∃ j, k = L.arr + j := ⟨k - L.arr, by omega⟩
          have : j < 31 := by omega
          rw [Nat.add_sub_cancel_left]
          obtain h | h | h | h | h | h | h | h | h | h | h | h | h | h | h | h | h | h | h | h | h | h | h | h | h | h | h | h | h | h | h : j = 0 ∨ j = 1 ∨ j = 2 ∨ j = 3 ∨ j = 4 ∨ j = 5 ∨ j = 6 ∨ j = 7 ∨ j = 8 ∨ j = 9 ∨ j = 10 ∨ j = 11 ∨ j = 12 ∨ j = 13 ∨ j = 14 ∨ j = 15 ∨ j = 16 ∨ j = 17 ∨ j = 18 ∨ j = 19 ∨ j = 20 ∨ j = 21 ∨ j = 22 ∨ j = 23 ∨ j = 24 ∨ j = 25 ∨ j = 26 ∨ j = 27 ∨ j = 28 ∨ j = 29 ∨ j = 30 := by omega
          all_goals (subst h; simp only [absSt]; generalize L.up = u; cases u <;> rfl),
      fun _ q => q, fun _ q => q, fun _ q => (by cases q), ⟨hP, rfl⟩, ⟨rfl, rfl, rfl⟩, rfl, fun _ => ⟨fun _ => rfl, fun _ => rfl⟩⟩
  exact (Run.link (R := Rel W L P v) (fun h o t => by
      obtain ⟨k, t', rfl⟩ := Option.map_eq_some_iff.mp t
      obtain ⟨j, t', q⟩ := Option.bind_eq_some_iff.mp t'
      obtain ⟨v', e, r⟩ := sim X gl h hL o t'
      exact ⟨v', by simp only [many, VI.op_ok q e, Option.bind_some], r⟩) (fun h e t => csim h e t) all r h (all _)).mono
    fun t ⟨u, q, g⟩ => ⟨u, _, q, g.mr, g.k.2.2, rfl⟩
end Minlz.AMD64
