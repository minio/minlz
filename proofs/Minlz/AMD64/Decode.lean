import Minlz.AMD64.Vg
/-! `decodeBlockAsm`, proved on Verified Garbage's x86-64 state and instructions: each step of the proof's machine is one of
theirs. What is proved is `decodeBlock_vg`, at the end. -/
set_option linter.unusedSimpArgs false
namespace Minlz.AMD64
open Minlz.Decode
open VG hiding Byte
open VG.X86_64 hiding Src Cond

/-- `s` describes the machine `v`, which began as `v0`. Go's arguments are at `P`. -/
structure Rel (W : World) (P : Nat) (v0 v : State) (s : St) : Prop where
  g : ∀ {r q}, reg r = some q → (v.gpr q).toNat = s.get r
  x : ∀ x j, j < 16 → s.getx x j = (v.xmm (xreg x)).extractLsb' (8 * j) 8
  mr : MRel W P v.mem s.m s.rt
  zf : ∀ b, s.zf = some b → v.zf = some b
  cf : ∀ b, s.cf = some b → v.cf = some b
  sp : (v.gpr .rsp + 24).toNat = P
  k : v.rd = v0.rd ∧ v.wr = v0.wr ∧ v.gpr .rsp = v0.gpr .rsp

variable {W : World} {P : Nat} {v0 v : State} {s : St}

theorem reg_inj {a b : R} {p q : Reg} (h : reg a = some p) (h' : reg b = some q) : p = q ↔ a = b := by
  refine ⟨fun e => ?_, fun e => by subst e; exact Option.some.inj (h.symm.trans h')⟩
  subst e; cases a <;> cases h <;> cases b <;> first | rfl | cases h'
theorem reg_sp {a : R} {q : Reg} (h : reg a = some q) : ¬ Reg.rsp = q := by
  intro e; subst e; cases a <;> cases h
theorem xreg_inj {a b : X} : xreg a = xreg b ↔ a = b := by cases a <;> cases b <;> simp [xreg]

theorem Rel.set (h : Rel W P v0 v s) {d : R} {q : Reg} (hd : reg d = some q) {w : BitVec 64} {n : Nat} (e : w.toNat = n) :
    Rel W P v0 (v.setReg q w) (s.set d n) := by
  have c : (∀ x, (s.set d n).getx x = s.getx x) ∧ (s.set d n).m = s.m ∧ (s.set d n).rt = s.rt ∧ (s.set d n).zf = s.zf ∧ (s.set d n).cf = s.cf := by
    cases d <;> exact ⟨fun x => by cases x <;> rfl, rfl, rfl, rfl, rfl⟩
  obtain ⟨c0, c1, c2, c3, c4⟩ := c
  refine ⟨fun {r p} hr => ?_, fun x j hj => c0 x ▸ h.x x j hj, by rw [c1, c2]; exact h.mr, c3 ▸ h.zf, c4 ▸ h.cf, ?_, ?_⟩
  · rw [get_set]; simp only [State.setReg, reg_inj hr hd]; split
    · exact e
    · exact h.g hr
  · simp only [State.setReg, reg_sp hd, ite_false]; exact h.sp
  · simp only [State.setReg, reg_sp hd, ite_false]; exact h.k
theorem Rel.set32 (h : Rel W P v0 v s) {d : R} {q : Reg} (hd : reg d = some q) {w : BitVec 32} {n : Nat} (e : w.toNat = n) :
    Rel W P v0 (v.setReg32 q w) (s.set d n) := h.set hd (by rw [BitVec.toNat_setWidth, e]; have := w.isLt; omega)

theorem Rel.fl (h : Rel W P v0 v s) {z c z' c' o g : Option Bool} (hz : ∀ b, z = some b → z' = some b)
    (hc : ∀ b, c = some b → c' = some b) : Rel W P v0 (v.setFlags c' o z' g) (s.fl z c) :=
  ⟨fun {r q} hr => (h.g hr).trans (by cases r <;> rfl), fun x j hj => Eq.trans (by cases x <;> rfl) (h.x x j hj), h.mr, hz, hc, h.sp, h.k⟩
theorem set_fl {d n z c} : (s.set d n).fl z c = (s.fl z c).set d n := by cases d <;> rfl
theorem no {c' : Option Bool} : ∀ b, none = some b → c' = some b := fun _ q => by cases q
theorem yes {a b : Bool} (h : a = b) : ∀ c, some a = some c → some b = some c := by subst h; exact fun _ h => h

theorem Rel.setx (h : Rel W P v0 v s) (d : X) {w : BitVec 128} {f : Nat → Decode.Byte} (e : ∀ j, j < 16 → f j = w.extractLsb' (8 * j) 8) :
    Rel W P v0 (v.setXmm (xreg d) w) (s.setx d f) := by
  have c : (∀ r, (s.setx d f).get r = s.get r) ∧ (s.setx d f).m = s.m ∧ (s.setx d f).rt = s.rt ∧ (s.setx d f).zf = s.zf ∧ (s.setx d f).cf = s.cf := by
    cases d <;> exact ⟨fun r => by cases r <;> rfl, rfl, rfl, rfl, rfl⟩
  obtain ⟨c0, c1, c2, c3, c4⟩ := c
  refine ⟨fun {r q} hr => (h.g hr).trans (c0 r).symm, fun x j hj => ?_, by rw [c1, c2]; exact h.mr, c3 ▸ h.zf, c4 ▸ h.cf, h.sp, h.k⟩
  rw [getx_setx]; simp only [State.setXmm, xreg_inj]; split
  · exact e j hj
  · exact h.x x j hj

theorem Rel.mem (h : Rel W P v0 v s) {mem : Mem} {m : Nat → Decode.Byte} {rt : Nat} (mr : MRel W P mem m rt) :
    Rel W P v0 { v with mem := mem } { s with m := m, rt := rt } :=
  ⟨fun {r q} hr => (h.g hr).trans (by cases r <;> rfl), fun x j hj => Eq.trans (by cases x <;> rfl) (h.x x j hj), mr, h.zf, h.cf, h.sp, h.k⟩

theorem ea_eq (h : Rel W P v0 v s) {a : Adr} {m : MemOp} (e : adr a = some m) : (v.ea m).toNat = s.ea a := by
  obtain ⟨b, x, d, n⟩ := a
  cases x with
  | none =>
    simp only [adr, bind, Option.bind_some, Option.bind_eq_some_iff, Option.some.injEq] at e
    obtain ⟨p, hp, rfl⟩ := e
    have hb := h.g hp
    simp only [State.ea, St.ea, St.idx, BitVec.toNat_add, BitVec.toNat_ofInt, hb]; omega
  | some x =>
    simp only [adr, bind, Option.bind_eq_some_iff, Option.map_eq_some_iff, Option.some.injEq] at e
    obtain ⟨_, ⟨q, hq, rfl⟩, p, hp, rfl⟩ := e
    have hb := h.g hp; have hx := h.g hq
    simp only [State.ea, St.ea, St.idx, BitVec.toNat_add, BitVec.toNat_ofInt, BitVec.toNat_mul, hb, hx, BitVec.toNat_ofNat]
    omega

theorem imm_eq {n : Nat} (hn : n < 2147483648) : ((BitVec.ofNat 32 n).signExtend 64).toNat = n := by
  rw [BitVec.toNat_signExtend, BitVec.toNat_setWidth, BitVec.toNat_ofNat, BitVec.msb_eq_decide]
  simp only [BitVec.toNat_ofNat]
  rw [ite_eq_right (by simp; omega)]; omega
theorem src_eq (h : Rel W P v0 v s) {x : Src} {y} (e : src x = some y) : ∃ w, readSrc v y = some w ∧ w.toNat = s.src x := by
  cases x with
  | r r => simp only [src, Option.map_eq_some_iff] at e; obtain ⟨q, hq, rfl⟩ := e; exact ⟨_, rfl, h.g hq⟩
  | i n =>
    simp only [src] at e; split at e
    · next hn => cases e; exact ⟨_, rfl, imm_eq hn⟩
    · cases e
theorem src_eq32 (h : Rel W P v0 v s) {x : Src} {y} (e : src x = some y) : ∃ w, readSrc32 v y = some w ∧ w.toNat = s.src x % W32 := by
  cases x with
  | r r =>
    simp only [src, Option.map_eq_some_iff] at e; obtain ⟨q, hq, rfl⟩ := e
    exact ⟨_, rfl, by rw [BitVec.toNat_setWidth, h.g hq]⟩
  | i n =>
    simp only [src] at e; split at e
    · next hn => cases e; exact ⟨_, rfl, by rw [BitVec.toNat_ofNat]⟩
    · cases e
theorem g32 (h : Rel W P v0 v s) {r : R} {q : Reg} (hr : reg r = some q) : ((v.gpr q).setWidth 32).toNat = s.get r % W32 := by
  rw [BitVec.toNat_setWidth, h.g hr]

theorem beq_zero {n : Nat} (r : BitVec n) : (r == 0) = decide (r.toNat = 0) := by
  by_cases h : r = 0
  · subst h; simp
  · rw [beq_eq_false_iff_ne.mpr h, eq_comm, decide_eq_false_iff_not]
    exact fun e => h (BitVec.eq_of_toNat_eq (by simpa using e))
theorem mask_lt {k : Nat} (h : k < 32) : 2 ^ k - 1 < 2147483648 := by
  have := Nat.pow_le_pow_right (show 0 < 2 by decide) (show k ≤ 31 by omega); omega

theorem sp_ea (h : Rel W P v0 v s) (X : Fixed W P v0.rd v0.wr) {k : Nat} (h1 : 24 ≤ k) (h2 : k ≤ 72) : (v.ea (spOp k)).toNat = P + (k - 24) := by
  have := h.sp; have := X.top
  simp only [State.ea, spOp, BitVec.toNat_add, BitVec.toNat_ofInt] at *
  simp at *; omega

/-- **The link.** What `next` says of an allowed instruction is what Verified Garbage's machine does, without a fault. -/
theorem sim (X : Fixed W P v0.rd v0.wr) (h : Rel W P v0 v s) {i : I} (o : ok W s i) {j} (t : trans i = some j) :
    ∃ v', vexec j v = some v' ∧ Rel W P v0 v' (next W s i) := by
  have hw := h.k.1; have hw' := h.k.2.1
  have X' : Fixed W P v.rd v.wr := by rw [hw, hw']; exact X
  cases i with
  | mov z d x =>
    cases z <;> cases x <;> simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t
    · obtain ⟨q, hq, p, hp, rfl⟩ := t; exact ⟨_, rfl, h.set32 hq (g32 h hp)⟩
    · cases t
    · obtain ⟨q, hq, p, hp, rfl⟩ := t; exact ⟨_, rfl, h.set hq (h.g hp)⟩
    · split at t
      · next hn =>
        simp only [Option.bind_eq_some_iff, Option.some.injEq] at t
        obtain ⟨q, hq, rfl⟩ := t; exact ⟨_, rfl, h.set hq (by rw [BitVec.toNat_ofNat]; exact Nat.mod_eq_of_lt hn)⟩
      · cases t
  | zero d =>
    simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t
    obtain ⟨q, hq, p, hp, rfl⟩ := t
    cases hq.symm.trans hp
    refine ⟨_, by simp only [vexec, exec, execAlu, readSrc, Option.bind_some]; rfl, ?_⟩
    simp only [next]; rw [set_fl]
    exact (h.fl no no).set hq (by rw [BitVec.xor_self]; rfl)
  | lea z d a =>
    cases z <;> simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t <;> obtain ⟨q, hq, m, hm, rfl⟩ := t
    · exact ⟨_, rfl, h.set32 hq (by rw [BitVec.toNat_setWidth, ea_eq h hm])⟩
    · exact ⟨_, rfl, h.set hq (ea_eq h hm)⟩
  | add z d n x =>
    cases z <;> simp only [trans] at t <;> split at t <;> first | cases t | skip
    all_goals
      rename_i e
      subst e
      simp only [bind, Option.bind_eq_some_iff, Option.some.injEq] at t
      obtain ⟨q, hq, y, hy, rfl⟩ := t
      simp only [next]; rw [set_fl]
    · obtain ⟨w, e1, e2⟩ := src_eq32 h hy
      refine ⟨_, by simp only [vexec, exec, execAlu32, e1, Option.bind_some]; rfl, (h.fl no no).set32 hq ?_⟩
      rw [BitVec.toNat_add, g32 h hq, e2]; simp only [Sz.res]; omega
    · obtain ⟨w, e1, e2⟩ := src_eq h hy
      refine ⟨_, by simp only [vexec, exec, execAlu, e1, Option.bind_some]; rfl, (h.fl no no).set hq ?_⟩
      rw [BitVec.toNat_add, h.g hq, e2]
  | sub | low | bfi => cases t
  | subs d n x =>
    simp only [trans] at t; split at t
    · next e =>
      subst e
      simp only [bind, Option.bind_eq_some_iff, Option.some.injEq] at t
      obtain ⟨p, hq, y, hy, rfl⟩ := t
      obtain ⟨w, e1, e2⟩ := src_eq h hy
      refine ⟨_, by simp only [vexec, exec, execAlu, e1, Option.bind_some]; rfl, ?_⟩
      have g := h.g hq
      have b1 := (v.gpr p).isLt; have b2 := w.isLt
      have q : (v.gpr p - w).toNat = (((s.get d : Int) - s.src x) % W64).toNat := by rw [BitVec.toNat_sub, ← g, ← e2]; omega
      simp only [next]; rw [set_fl]
      refine (h.fl (yes ?_) (yes ?_)).set hq q
      · rw [beq_zero, q, ← g, ← e2]; congr 1; apply propext; omega
      · rw [g, e2]
    · cases t
  | inc z d =>
    cases z <;> simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t <;> obtain ⟨q, hq, rfl⟩ := t
    · refine ⟨_, rfl, ?_⟩
      simp only [next]; rw [set_fl]
      exact (h.fl no no).set32 hq (by rw [BitVec.toNat_add, g32 h hq]; simp only [Sz.res]; simp)
    · refine ⟨_, rfl, ?_⟩
      simp only [next]; rw [set_fl]
      exact (h.fl no no).set hq (by rw [BitVec.toNat_add, h.g hq]; rfl)
  | dec d =>
    simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨p, hq, rfl⟩ := t
    have g := h.g hq
    have b1 := (v.gpr p).isLt
    have q : (v.gpr p - 1).toNat = (((s.get d : Int) - 1) % W64).toNat := by
      rw [BitVec.toNat_sub, ← g, show (1 : BitVec 64).toNat = 1 from rfl]; omega
    refine ⟨_, rfl, ?_⟩
    simp only [next]; rw [set_fl]
    refine (h.fl (yes ?_) h.cf).set hq q
    rw [beq_zero, q, ← g]; congr 1; apply propext; omega
  | shr z d n k =>
    cases z <;> simp only [trans] at t <;> split at t <;> first | cases t | skip
    all_goals
      rename_i e
      obtain ⟨e, e'⟩ := e
      subst e
      simp only [bind, Option.bind_eq_some_iff, Option.some.injEq] at t
      obtain ⟨q, hq, rfl⟩ := t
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
      simp only [bind, Option.bind_eq_some_iff, Option.some.injEq] at t
      obtain ⟨p, hq, rfl⟩ := t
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
      exact ⟨_, rfl, h.set32 hq (by simp only [BitVec.toNat_setWidth, h.g hp]; omega)⟩
  | cmp z a x =>
    cases z <;> simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t <;> obtain ⟨p, hq, y, hy, rfl⟩ := t
    · obtain ⟨w, e1, e2⟩ := src_eq32 h hy
      refine ⟨_, by simp only [vexec, exec, execAlu32, e1, Option.bind_some]; rfl, ?_⟩
      have g := g32 h hq
      have b1 := ((v.gpr p).setWidth 32).isLt; have b2 := w.isLt
      refine h.fl (yes ?_) (yes ?_)
      · rw [beq_zero, BitVec.toNat_sub]; simp only [Sz.opd, ← g, ← e2]; congr 1; apply propext; omega
      · simp only [Sz.opd, ← g, ← e2]
    · obtain ⟨w, e1, e2⟩ := src_eq h hy
      refine ⟨_, by simp only [vexec, exec, execAlu, e1, Option.bind_some]; rfl, ?_⟩
      have g := h.g hq
      have b1 := (v.gpr p).isLt; have b2 := w.isLt
      refine h.fl (yes ?_) (yes ?_)
      · rw [beq_zero, BitVec.toNat_sub]; simp only [Sz.opd, ← g, ← e2]; congr 1; apply propext; omega
      · simp only [Sz.opd, ← g, ← e2]
  | tst z a =>
    cases z <;> simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t <;> obtain ⟨p, hq, q, hp, rfl⟩ := t <;>
      cases hq.symm.trans hp
    · refine ⟨_, by simp only [vexec, exec, execAlu32, readSrc32, Option.bind_some]; rfl, h.fl (yes ?_) no⟩
      rw [beq_zero, BitVec.and_self, g32 h hq]
    · refine ⟨_, by simp only [vexec, exec, execAlu, readSrc, Option.bind_some]; rfl, h.fl (yes ?_) no⟩
      rw [beq_zero, BitVec.and_self, h.g hq]
  | bt n =>
    simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨q, hq, rfl⟩ := t
    refine ⟨_, rfl, h.fl no (yes ?_)⟩
    rw [← h.g hq, BitVec.getLsbD, Nat.testBit_zero]
  | csel z d n m =>
    obtain ⟨b, hb⟩ : ∃ b, s.zf = some b := Option.ne_none_iff_exists'.mp o
    have hb' := h.zf b hb
    cases z <;> simp only [trans] at t <;> split at t <;> first | cases t | skip
    all_goals
      rename_i e
      subst e
      simp only [bind, Option.bind_eq_some_iff, Option.some.injEq] at t
      obtain ⟨q, hq, p, hp, rfl⟩ := t
    · refine ⟨_, by simp only [vexec, hb', Option.map_some]; rfl, h.set32 hq ?_⟩
      cases b <;> simp only [hb, Sz.opd, BitVec.toNat_setWidth] <;> simp [h.g hq, h.g hp]
    · refine ⟨_, by simp only [vexec, exec, execCmov, readSrc, eval, hb', Option.map_some, Option.bind_some]; rfl, ?_⟩
      cases b
      · have : next W s (.csel .q d n d) = s := by simp only [next, hb, Sz.opd]; cases d <;> simp
        rw [this]; exact h
      · have : next W s (.csel .q d n d) = s.set d (s.get n) := by simp only [next, hb, Sz.opd]; simp
        rw [this]; exact h.set hq (h.g hp)
  | ld w d a =>
    match w, t, o with
    | 1, t, o | 2, t, o | 4, t, o | 8, t, o =>
      simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨q, hq, m, hm, rfl⟩ := t
      have ha := ea_eq h hm
      have p := (h.mr.ld X' ha o).1
      have r := h.mr.le X' ha o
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
      have p := (h.mr.ld X' ha o).1
      have r := h.mr.le X' ha o
      refine ⟨_, by simp only [vexec, State.load8, p, ite_true]; rfl, h.set hq ?_⟩
      rw [low_append 1 rfl (by decide), h.g hq, ← r]; simp [Mem.read]
    | 2, t, o =>
      simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨q, hq, m, hm, rfl⟩ := t
      have ha := ea_eq h hm
      have p := (h.mr.ld X' ha o).1
      have r := h.mr.le X' ha o
      refine ⟨_, by simp only [vexec, State.load16, p, ite_true]; rfl, h.set hq ?_⟩
      rw [low_append 2 rfl (by decide), h.g hq, ← r]; simp only [Mem.readW, BitVec.setWidth_eq]
  | st w a n =>
    match w, t, o with
    | 1, t, o | 2, t, o | 4, t, o | 8, t, o =>
      simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨m, hm, q, hq, rfl⟩ := t
      have ha := ea_eq h hm
      obtain ⟨p, r⟩ := h.mr.st X' ha o
      refine ⟨_, by simp only [vexec, exec, State.store8, State.store16, State.store32, State.store64, p, ite_true]; rfl,
        h.mem (r _ _ fun j hj => byteOf_low ?_ hj)⟩
      simp only [BitVec.toNat_setWidth, h.g hq] <;> omega
  | ldx d a =>
    simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨m, hm, rfl⟩ := t
    have ha := ea_eq h hm
    obtain ⟨p, r⟩ := h.mr.ld X' ha o
    refine ⟨_, by simp only [vexec, exec, State.load128, p, ite_true]; rfl, h.setx d fun j hj => ?_⟩
    rw [r j hj, ← read_byte v.mem _ hj]; simp only [Mem.readW, BitVec.setWidth_eq]
  | stx a n =>
    simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨m, hm, rfl⟩ := t
    obtain ⟨p, r⟩ := h.mr.st X' (ea_eq h hm) o
    refine ⟨_, by simp only [vexec, exec, State.store128, p, ite_true]; rfl, h.mem (r _ _ fun j hj => ?_)⟩
    rw [h.x n j hj]; simp only [BitVec.setWidth_eq]
  | stxa a n =>
    simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨m, hm, rfl⟩ := t
    have ha := ea_eq h hm
    obtain ⟨p, r⟩ := h.mr.st X' ha o.1
    refine ⟨_, by simp only [vexec, State.store128, ha, o.2, p, ite_true]; rfl, h.mem (r _ _ fun j hj => ?_)⟩
    rw [h.x n j hj]; simp only [BitVec.setWidth_eq]
  | arg d a =>
    simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨q, hq, rfl⟩ := t
    have ho : a.off ≤ 32 := by cases a <;> decide
    obtain ⟨p, r⟩ := h.mr.get X' a (a := v.ea (spOp (24 + a.off))) (by rw [sp_ea h X (by omega) (by omega)]; omega)
    refine ⟨_, by simp only [vexec, exec, readSrc, State.load64, p, ite_true]; rfl, h.set hq ?_⟩
    simp only [Mem.readW, BitVec.setWidth_eq]; exact r
  | result x =>
    cases x with
    | r => cases t
    | i n =>
      simp only [trans] at t; split at t
      · next hn =>
        cases t
        obtain ⟨p, r⟩ := h.mr.ret X' (a := v.ea (spOp 72)) (sp_ea h X (by omega) (by omega)) ((BitVec.ofNat 32 n).signExtend 64)
        rw [imm_eq hn] at r
        refine ⟨_, by simp only [vexec, exec, State.store64, p, ite_true]; rfl, ?_⟩
        simp only [Mem.writeW, BitVec.setWidth_eq]
        exact h.mem r
      · cases t

theorem csim (h : Rel W P v0 v s) {k : Decode.Cond} {c b} (e : holds s k = some b) (t : ctrans k = some c) : eval c v = some b := by
  have hz := h.zf; have hc := h.cf
  cases k <;> cases t <;> simp only [holds, Option.map_eq_some_iff, Option.bind_eq_some_iff] at e
  · exact hz _ e
  · obtain ⟨z, e, rfl⟩ := e; simp [eval, hz _ e]
  · exact hc _ e
  · obtain ⟨z, e, rfl⟩ := e; simp [eval, hc _ e]
  · obtain ⟨c, e, z, e', rfl⟩ := e; simp [eval, hc _ e, hz _ e']
  · obtain ⟨c, e, z, e', rfl⟩ := e; simp [eval, hc _ e, hz _ e']

/-- A machine of the proof's model that describes `v`. -/
def absSt (v : State) (rt : Nat) : St where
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
  t2 := 0
  x0 := fun j => (v.xmm .xmm0).extractLsb' (8 * j) 8
  x1 := fun j => (v.xmm .xmm1).extractLsb' (8 * j) 8
  x2 := fun j => (v.xmm .xmm2).extractLsb' (8 * j) 8
  x3 := fun j => (v.xmm .xmm3).extractLsb' (8 * j) 8
  x4 := fun j => (v.xmm .xmm4).extractLsb' (8 * j) 8
  x5 := fun j => (v.xmm .xmm5).extractLsb' (8 * j) 8
  zf := v.zf
  cf := v.cf
  m := flat v.mem
  rt := rt

/-- **minlz's amd64 block decoder is right on Verified Garbage's machine.** From any state that `Pre` allows it returns, no
instruction having faulted, and there `Done` holds. Go's prologue leaves the arguments at 24(SP). -/
theorem decodeBlock_vg (v : State) (dst src : Addr) (dlen slen : Nat) (p : Pre v.mem v.rd v.wr (v.gpr .rsp + 24) dst src dlen slen) :
    VRun vexec eval vcode (fun t => Done v.mem t.mem (v.gpr .rsp + 24) dst src dlen slen ∧ t.gpr .rsp = v.gpr .rsp) (vcode .entry) v := by
  have X := p.fixed
  have h : Rel (world dst src dlen slen) (v.gpr .rsp + 24).toNat v v (absSt v _) :=
    ⟨fun {r q} hr => by cases r <;> cases hr <;> rfl, fun x j _ => by cases x <;> rfl, p.mrel, fun _ q => q, fun _ q => q, rfl, rfl, rfl, rfl⟩
  exact (Run.link (R := Rel (world dst src dlen slen) (v.gpr .rsp + 24).toNat v) (fun h o t => sim X h o t) (fun h e t => csim h e t) trans_all
    (p.run .amd64 _ rfl) h (trans_all _)).mono fun t ⟨u, q, g⟩ => ⟨p.done q g.mr, g.k.2.2⟩

/-- No line is lost in translation. -/
theorem vcode_length (l : Lab) : (vcode l).length = (code .amd64 l).length := tr_length (trans_all l)
#print axioms decodeBlock_vg
end Minlz.AMD64
