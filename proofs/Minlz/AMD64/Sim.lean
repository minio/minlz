import Minlz.AMD64.Vg
import Minlz.LinkBits
/-! Each step of the proof's machine is one of Verified Garbage's x86-64 machine, so that a run of the one is a run of the other:
`run_vg`, at the end. -/
set_option linter.unusedSimpArgs false
namespace Minlz.AMD64
open Minlz.Asm
open VG hiding Byte
open VG.X86_64 hiding Src Cond eval

/-- The register of the proof's machine that slot `k` is. -/
def slotR : Nat → R | 0 => .f0 | 1 => .f1 | 2 => .f2 | 3 => .f3 | _ => .f4
/-- `s` describes the machine `v`, which began as `v0`. Go's arguments are at `P`. -/
structure Rel (W : World) (L : Lay) (P : Nat) (v0 v : State) (s : St) : Prop where
  g : ∀ {r q}, reg r = some q → (v.gpr q).toNat = s.get r
  x : ∀ x j, j < 16 → s.getx x j = (v.xmm (xreg x)).extractLsb' (8 * j) 8
  mr : MRel W L P v.mem s.m s.rt fun k => s.get (slotR k)
  zf : ∀ b, s.zf = some b → v.zf = some b
  cf : ∀ b, s.cf = some b → v.cf = some b
  lf : ∀ b, s.lf = some b → ∃ g o, v.sf = some g ∧ v.of = some o ∧ (g != o) = b
  sp : (v.gpr .rsp).toNat + L.sp = P
  k : v.rd = v0.rd ∧ v.wr = v0.wr ∧ v.gpr .rsp = v0.gpr .rsp

variable {W : World} {L : Lay} {P : Nat} {v0 v : State} {s : St}

theorem reg_inj {a b : R} {p q : Reg} (h : reg a = some p) (h' : reg b = some q) : p = q ↔ a = b := by
  refine ⟨fun e => ?_, fun e => by subst e; exact Option.some.inj (h.symm.trans h')⟩
  subst e; cases a <;> cases h <;> cases b <;> first | rfl | cases h'
theorem reg_sp {a : R} {q : Reg} (h : reg a = some q) : ¬ Reg.rsp = q := by
  intro e; subst e; cases a <;> cases h
theorem slot_reg {a : R} {q : Reg} (h : reg a = some q) (k : Nat) : slotR k ≠ a := by
  intro e; subst e; revert h; unfold slotR; split <;> intro h <;> cases h
theorem slot_eq {a : R} {k : Nat} (h : slot a = some k) : slotR k = a ∧ k < 5 := by cases a <;> cases h <;> exact ⟨rfl, by decide⟩
theorem slot_inj {j k : Nat} (hj : j < 5) (hk : k < 5) : slotR j = slotR k ↔ j = k := by
  have : ∀ a < 5, ∀ b < 5, (slotR a = slotR b ↔ a = b) := by decide
  exact this j hj k hk
theorem xreg_inj {a b : X} : xreg a = xreg b ↔ a = b := by cases a <;> cases b <;> simp [xreg]

theorem Rel.set (h : Rel W L P v0 v s) {d : R} {q : Reg} (hd : reg d = some q) {w : BitVec 64} {n : Nat} (e : w.toNat = n) :
    Rel W L P v0 (v.setReg q w) (s.set d n) := by
  have c : (∀ x, (s.set d n).getx x = s.getx x) ∧ (s.set d n).m = s.m ∧ (s.set d n).rt = s.rt ∧ (s.set d n).zf = s.zf ∧ (s.set d n).cf = s.cf ∧ (s.set d n).lf = s.lf := by
    cases d <;> exact ⟨fun x => by cases x <;> rfl, rfl, rfl, rfl, rfl, rfl⟩
  obtain ⟨c0, c1, c2, c3, c4, c5⟩ := c
  refine ⟨fun {r p} hr => ?_, fun x j hj => c0 x ▸ h.x x j hj, by rw [c1, c2]; exact h.mr.slots fun k _ => by rw [get_set, ite_eq_right (slot_reg hd k)], c3 ▸ h.zf, c4 ▸ h.cf, c5 ▸ h.lf, ?_, ?_⟩
  · rw [get_set]; simp only [State.setReg, reg_inj hr hd]; split
    · exact e
    · exact h.g hr
  · simp only [State.setReg, reg_sp hd, ite_false]; exact h.sp
  · simp only [State.setReg, reg_sp hd, ite_false]; exact h.k
theorem Rel.set32 (h : Rel W L P v0 v s) {d : R} {q : Reg} (hd : reg d = some q) {w : BitVec 32} {n : Nat} (e : w.toNat = n) :
    Rel W L P v0 (v.setReg32 q w) (s.set d n) := h.set hd (by rw [BitVec.toNat_setWidth, e]; have := w.isLt; omega)

theorem Rel.fls (h : Rel W L P v0 v s) {z c l z' c' o g : Option Bool} (hz : ∀ b, z = some b → z' = some b)
    (hc : ∀ b, c = some b → c' = some b) (hl : ∀ b, l = some b → ∃ g1 o1, g = some g1 ∧ o = some o1 ∧ (g1 != o1) = b) :
    Rel W L P v0 (v.setFlags c' o z' g) (s.fl z c l) :=
  ⟨fun {r q} hr => (h.g hr).trans (by cases r <;> rfl), fun x j hj => Eq.trans (by cases x <;> rfl) (h.x x j hj), h.mr.slots fun k _ => by cases slotR k <;> rfl, hz, hc, hl, h.sp, h.k⟩
theorem Rel.fl (h : Rel W L P v0 v s) {z c z' c' o g : Option Bool} (hz : ∀ b, z = some b → z' = some b)
    (hc : ∀ b, c = some b → c' = some b) : Rel W L P v0 (v.setFlags c' o z' g) (s.fl z c) := h.fls hz hc fun _ q => by cases q
theorem set_fl {d n z c} : (s.set d n).fl z c = (s.fl z c).set d n := by cases d <;> rfl
theorem no {c' : Option Bool} : ∀ b, none = some b → c' = some b := fun _ q => by cases q
theorem yes {a b : Bool} (h : a = b) : ∀ c, some a = some c → some b = some c := by subst h; exact fun _ h => h

theorem Rel.setx (h : Rel W L P v0 v s) (d : X) {w : BitVec 128} {f : Nat → Asm.Byte} (e : ∀ j, j < 16 → f j = w.extractLsb' (8 * j) 8) :
    Rel W L P v0 (v.setXmm (xreg d) w) (s.setx d f) := by
  have c : (∀ r, (s.setx d f).get r = s.get r) ∧ (s.setx d f).m = s.m ∧ (s.setx d f).rt = s.rt ∧ (s.setx d f).zf = s.zf ∧ (s.setx d f).cf = s.cf ∧ (s.setx d f).lf = s.lf := by
    cases d <;> exact ⟨fun r => by cases r <;> rfl, rfl, rfl, rfl, rfl, rfl⟩
  obtain ⟨c0, c1, c2, c3, c4, c5⟩ := c
  refine ⟨fun {r q} hr => (h.g hr).trans (c0 r).symm, fun x j hj => ?_, by rw [c1, c2]; exact h.mr.slots fun k _ => (c0 _).symm, c3 ▸ h.zf, c4 ▸ h.cf, c5 ▸ h.lf, h.sp, h.k⟩
  rw [getx_setx]; simp only [State.setXmm, xreg_inj]; split
  · exact e j hj
  · exact h.x x j hj

theorem Rel.mem (h : Rel W L P v0 v s) {mem : Mem} {m : Nat → Asm.Byte} {rt : Nat} (mr : MRel W L P mem m rt fun k => s.get (slotR k)) :
    Rel W L P v0 { v with mem := mem } { s with m := m, rt := rt } :=
  ⟨fun {r q} hr => (h.g hr).trans (by cases r <;> rfl), fun x j hj => Eq.trans (by cases x <;> rfl) (h.x x j hj), mr.slots fun k _ => by cases slotR k <;> rfl, h.zf, h.cf, h.lf, h.sp, h.k⟩
/-- A store to a slot. -/
theorem Rel.slot (h : Rel W L P v0 v s) (X : Fixed W L P v.rd v.wr) {d : R} {k : Nat} (hd : slot d = some k) (hk : k < L.slots) (hL : L.slots ≤ 5) {w : BitVec 64} {n : Nat}
    (e : w.toNat = n) {a : Addr} (ha : a.toNat = P - L.low + 8 * k) :
    InRegions v.wr a 8 ∧ Rel W L P v0 { v with mem := v.mem.write a 8 w } (s.set d n) := by
  obtain ⟨e1, k5⟩ := slot_eq hd
  subst e1
  have nr : ∀ {r q}, reg r = some q → ¬ r = slotR k := fun hr e => slot_reg hr k e.symm
  obtain ⟨c0, c3, c4, c1, c2, c5⟩ := set_same s (slotR k) n
  obtain ⟨p, r⟩ := h.mr.sst X hk ha w
  refine ⟨p, fun {r q} hr => ?_, fun x j hj => (congrFun (c0 x) j).trans (h.x x j hj), ?_, c3 ▸ h.zf, c4 ▸ h.cf, c5 ▸ h.lf, h.sp, h.k⟩
  · rw [get_set, ite_eq_right (nr hr)]; exact h.g hr
  · rw [c1, c2]
    refine r.slots fun j hj => ?_
    rw [get_set, e]; simp only [slot_inj (show j < 5 by omega) k5]

theorem ea_eq (h : Rel W L P v0 v s) {a : Adr} {m : MemOp} (e : adr a = some m) : (v.ea m).toNat = s.ea a := by
  obtain ⟨b, x, d, n, c⟩ := a
  cases x with
  | none =>
    simp only [adr, bind, Option.bind_some, Option.bind_eq_some_iff, Option.some.injEq] at e
    obtain ⟨p, hp, rfl⟩ := e
    have hb := h.g hp
    simp only [State.ea, St.ea, St.idx, BitVec.toNat_add, BitVec.toNat_ofInt, hb]; cases c <;> simp only [Sc.mul] <;> omega
  | some x =>
    simp only [adr, bind, Option.bind_eq_some_iff, Option.map_eq_some_iff, Option.some.injEq] at e
    obtain ⟨_, ⟨q, hq, rfl⟩, p, hp, rfl⟩ := e
    have hb := h.g hp; have hx := h.g hq
    simp only [State.ea, St.ea, St.idx, BitVec.toNat_add, BitVec.toNat_ofInt, BitVec.toNat_mul, hb, hx, BitVec.toNat_ofNat]
    cases c <;> simp only [Sc.mul] <;> omega

theorem imm_eq {n : Nat} (hn : n < 2147483648) : ((BitVec.ofNat 32 n).signExtend 64).toNat = n := by
  rw [BitVec.toNat_signExtend, BitVec.toNat_setWidth, BitVec.toNat_ofNat, BitVec.msb_eq_decide]
  simp only [BitVec.toNat_ofNat]
  rw [ite_eq_right (by simp; omega)]; omega
theorem sp_ea (h : Rel W L P v0 v s) (X : Fixed W L P v0.rd v0.wr) {k : Nat} (h2 : k ≤ 5000) : (v.ea (spOp k)).toNat = P - L.sp + k := by
  have := h.sp; have := X.top; have := X.lay.sp
  simp only [State.ea, spOp, BitVec.toNat_add, BitVec.toNat_ofInt] at *
  simp at *; omega
/-- A slot that an operand reads. -/
theorem slot_ld (h : Rel W L P v0 v s) (X : Fixed W L P v0.rd v0.wr) {k : Nat} (hk : k < L.slots) :
    InRegions (v.rd ++ v.wr) (v.ea (spOp (8 * k))) 8 ∧ (v.mem.read (v.ea (spOp (8 * k))) 8).toNat = s.get (slotR k) := by
  have l := X.lay; have l1 := l.slots; have l2 := l.sp; have lo : L.low = L.sp := ite_eq_right (by omega)
  have X' : Fixed W L P v.rd v.wr := by rw [h.k.1, h.k.2.1]; exact X
  exact h.mr.sld X' hk (by rw [sp_ea h X (by omega), lo])
theorem src_eq (h : Rel W L P v0 v s) (X : Fixed W L P v0.rd v0.wr) {x : Src} {y} (e : src L x = some y) : ∃ w, readSrc v y = some w ∧ w.toNat = s.src x := by
  cases x with
  | r r =>
    simp only [src] at e; split at e
    · next k hk =>
      split at e
      · next hs =>
        cases e
        obtain ⟨p, q⟩ := slot_ld h X hs
        refine ⟨_, by simp only [readSrc, State.load64, p, ite_true]; rfl, ?_⟩
        rw [← (slot_eq hk).1]; simp only [Mem.readW, BitVec.setWidth_eq]; exact q
      · cases e
    · simp only [Option.map_eq_some_iff] at e; obtain ⟨q, hq, rfl⟩ := e; exact ⟨_, rfl, h.g hq⟩
  | i n =>
    simp only [src] at e; split at e
    · next hn => cases e; exact ⟨_, rfl, imm_eq hn⟩
    · cases e
theorem region4 {R : List Region} {a : Addr} (h : InRegions R a 8) (ha : a.toNat + 8 < 2 ^ 64) : InRegions R a 4 := by
  obtain ⟨r, h1, h2⟩ := h; exact ⟨r, h1, by simp only [Region.Contains] at *; omega⟩
theorem src_eq32 (h : Rel W L P v0 v s) (X : Fixed W L P v0.rd v0.wr) {x : Src} {y} (e : src L x = some y) : ∃ w, readSrc32 v y = some w ∧ w.toNat = s.src x % W32 := by
  cases x with
  | r r =>
    simp only [src] at e; split at e
    · next k hk =>
      split at e
      · next hs =>
        cases e
        obtain ⟨p, q⟩ := slot_ld h X hs
        have l := X.lay; have l1 := l.slots; have l2 := l.sp; have lo : L.low = L.sp := ite_eq_right (by omega)
        have := sp_ea h X (k := 8 * k) (by omega); have := X.top
        refine ⟨_, by simp only [readSrc32, State.load32, region4 p (by omega), ite_true]; rfl, ?_⟩
        rw [← (slot_eq hk).1]; simp only [Mem.readW, BitVec.setWidth_eq]; exact read4.trans (congrArg (· % W32) q)
      · cases e
    · simp only [Option.map_eq_some_iff] at e; obtain ⟨q, hq, rfl⟩ := e
      exact ⟨_, rfl, by rw [BitVec.toNat_setWidth, h.g hq]⟩
  | i n =>
    simp only [src] at e; split at e
    · next hn => cases e; exact ⟨_, rfl, by rw [BitVec.toNat_ofNat]⟩
    · cases e
theorem g32 (h : Rel W L P v0 v s) {r : R} {q : Reg} (hr : reg r = some q) : ((v.gpr q).setWidth 32).toNat = s.get r % W32 := by
  rw [BitVec.toNat_setWidth, h.g hr]

theorem beq_zero {n : Nat} (r : BitVec n) : (r == 0) = decide (r.toNat = 0) := by
  by_cases h : r = 0
  · subst h; simp
  · rw [beq_eq_false_iff_ne.mpr h, eq_comm, decide_eq_false_iff_not]
    exact fun e => h (BitVec.eq_of_toNat_eq (by simpa using e))
theorem mask_lt {k : Nat} (h : k < 32) : 2 ^ k - 1 < 2147483648 := by
  have := Nat.pow_le_pow_right (show 0 < 2 by decide) (show k ≤ 31 by omega); omega

/-- The flags of a compare with memory. -/
theorem cmp_rel (h : Rel W L P v0 v s) {n : Nat} {a b : BitVec n} {x y : Nat} (ha : a.toNat = y) (hb : b.toNat = x) :
    Rel W L P v0 (cmpFlags v a b) (s.fl (some (decide (x = y))) (some (decide (y < x)))) := by
  subst ha hb
  refine h.fl (yes ?_) (yes rfl)
  have h1 := a.isLt; have h2 := b.isLt
  rw [beq_zero, BitVec.toNat_sub]; congr 1; apply propext
  constructor
  · intro e; rw [e, Nat.sub_add_cancel (Nat.le_of_lt h1)]; exact Nat.mod_self _
  · intro e
    by_cases c : a.toNat < b.toNat
    · rw [Nat.mod_eq_of_lt (by omega)] at e; omega
    · rw [show 2 ^ n - b.toNat + a.toNat = a.toNat - b.toNat + 2 ^ n by omega, Nat.add_mod_right, Nat.mod_eq_of_lt (by omega)] at e; omega
/-- The signed conditions after a compare of 32 bits. -/
theorem slt_eq (a b : BitVec 32) : ((a - b).msb != subOverflow a b (a - b)) =
    decide ((a.toNat + 2147483648) % W32 < (b.toNat + 2147483648) % W32) := by
  have h1 := a.isLt; have h2 := b.isLt
  simp only [subOverflow, BitVec.msb_eq_decide, BitVec.toNat_sub]
  by_cases c1 : 2 ^ (32 - 1) ≤ a.toNat <;> by_cases c2 : 2 ^ (32 - 1) ≤ b.toNat <;>
    by_cases c3 : 2 ^ (32 - 1) ≤ (2 ^ 32 - b.toNat + a.toNat) % 2 ^ 32 <;> simp only [c1, c2, c3, decide_true, decide_false] <;> simp <;> omega

theorem csim (h : Rel W L P v0 v s) {k : Asm.Cond} {c b} (e : holds s k = some b) (t : ctrans k = some c) : eval c v = some b := by
  have hz := h.zf; have hc := h.cf
  cases k <;> cases t <;> simp only [holds, Option.map_eq_some_iff, Option.bind_eq_some_iff] at e
  · exact hz _ e
  · obtain ⟨z, e, rfl⟩ := e; simp [eval, X86_64.eval, hz _ e]
  · exact hc _ e
  · obtain ⟨z, e, rfl⟩ := e; simp [eval, X86_64.eval, hc _ e]
  · obtain ⟨c, e, z, e', rfl⟩ := e; simp [eval, X86_64.eval, hc _ e, hz _ e']
  · obtain ⟨c, e, z, e', rfl⟩ := e; simp [eval, X86_64.eval, hc _ e, hz _ e']
  · obtain ⟨g, o, e1, e2, rfl⟩ := h.lf _ e; simp [eval, e1, e2]
  · obtain ⟨l, e, rfl⟩ := e; obtain ⟨g, o, e1, e2, rfl⟩ := h.lf _ e; simp only [eval, e1, e2]; cases g <;> cases o <;> rfl
  · obtain ⟨l, e, z, e', rfl⟩ := e; obtain ⟨g, o, e1, e2, rfl⟩ := h.lf _ e; simp only [eval, e1, e2, hz _ e']; cases g <;> cases o <;> cases z <;> rfl
  · obtain ⟨l, e, z, e', rfl⟩ := e; obtain ⟨g, o, e1, e2, rfl⟩ := h.lf _ e; simp only [eval, e1, e2, hz _ e']; cases g <;> cases o <;> cases z <;> rfl

/-- **The link.** What `next` says of an allowed instruction is what Verified Garbage's machine does, without a fault. -/
theorem sim (X : Fixed W L P v0.rd v0.wr) (h : Rel W L P v0 v s) {i : I} (hL : L.slots ≤ 5) (o : ok W s i) {j} (t : trans L i = some j) :
    ∃ v', vexec j v = some v' ∧ Rel W L P v0 v' (next W s i) := by
  have hw := h.k.1; have hw' := h.k.2.1
  have X' : Fixed W L P v.rd v.wr := by rw [hw, hw']; exact X
  cases i with
  | mov z d x =>
    cases z
    · simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t
      obtain ⟨q, hq, y, hy, rfl⟩ := t
      obtain ⟨w, e1, e2⟩ := src_eq32 h X hy
      exact ⟨_, by simp only [vexec, exec, e1, Option.map_some], h.set32 hq e2⟩
    · cases x with
      | r n =>
        simp only [trans] at t; split at t
        · next k hk =>
          simp only [bind] at t; split at t
          · next hs =>
            simp only [Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨q, hq, rfl⟩ := t
            have l := X.lay; have l1 := l.slots; have l2 := l.sp; have lo : L.low = L.sp := ite_eq_right (by omega)
            obtain ⟨p, r⟩ := h.slot X' hk hs hL (h.g hq) (a := v.ea (spOp (8 * k))) (by rw [sp_ea h X (by omega), lo])
            refine ⟨_, by simp only [vexec, exec, State.store64, p, ite_true]; rfl, ?_⟩
            simp only [Mem.writeW, BitVec.setWidth_eq]; exact r
          · cases t
        · simp only [bind, Option.bind_eq_some_iff, Option.some.injEq] at t
          obtain ⟨q, hq, y, hy, rfl⟩ := t
          obtain ⟨w, e1, e2⟩ := src_eq h X hy
          exact ⟨_, by simp only [vexec, exec, e1, Option.map_some], h.set hq e2⟩
      | i n =>
        simp only [trans] at t; split at t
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
    cases z <;> simp only [trans] at t <;> split at t <;> first | cases t | skip
    all_goals
      rename_i e
      subst e
      simp only [bind, Option.bind_eq_some_iff, Option.some.injEq] at t
      obtain ⟨q, hq, y, hy, rfl⟩ := t
      simp only [next]; rw [set_fl]
    · obtain ⟨w, e1, e2⟩ := src_eq32 h X hy
      refine ⟨_, by simp only [vexec, exec, execAlu32, e1, Option.bind_some]; rfl, (h.fl no no).set32 hq ?_⟩
      rw [BitVec.toNat_add, g32 h hq, e2]; simp only [Sz.res]; omega
    · obtain ⟨w, e1, e2⟩ := src_eq h X hy
      refine ⟨_, by simp only [vexec, exec, execAlu, e1, Option.bind_some]; rfl, (h.fl no no).set hq ?_⟩
      rw [BitVec.toNat_add, h.g hq, e2]
  | sub | sub32 | adds | low | clz | rbit | bfi => cases t
  | mul d n m =>
    simp only [trans] at t; split at t
    · next e =>
      subst e
      simp only [bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨q, hq, p, hp, rfl⟩ := t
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
      simp only [bind, Option.bind_eq_some_iff, Option.some.injEq] at t
      obtain ⟨q, hq, rfl⟩ := t
      simp only [next]; rw [set_fl]
    · refine ⟨_, by simp only [vexec, exec, execShift32, e', and_self, ite_true]; rfl, (h.fl no no).set32 hq ?_⟩
      rw [BitVec.toNat_shiftLeft, g32 h hq, Nat.shiftLeft_eq, Nat.mod_mul_mod]
    · refine ⟨_, by simp only [vexec, exec, execShift, e', and_self, ite_true]; rfl, (h.fl no no).set hq ?_⟩
      rw [BitVec.toNat_shiftLeft, h.g hq, Nat.shiftLeft_eq]
  | shlb d k =>
    simp only [trans] at t; split at t
    · next c =>
      simp only [bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨q, hq, rfl⟩ := t
      refine ⟨_, by simp only [vexec, c, and_self, ite_true]; rfl, ?_⟩
      simp only [next]; rw [set_fl]
      refine (h.fl no no).set hq ?_
      rw [low_append 1 rfl (by decide), h.g hq, BitVec.toNat_shiftLeft, BitVec.toNat_setWidth, h.g hq, Nat.shiftLeft_eq, Nat.mod_mul_mod]
    · cases t
  | sar d n k =>
    simp only [trans] at t; split at t
    · next c =>
      obtain ⟨c0, c⟩ := c
      subst c0
      simp only [bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨q, hq, rfl⟩ := t
      refine ⟨_, by simp only [vexec, c, and_self, ite_true]; rfl, ?_⟩
      simp only [next]; rw [set_fl]
      refine (h.fl no no).set hq ?_
      have g := h.g hq
      have o : s.get d < 9223372036854775808 := o
      have m : (v.gpr q).msb = false := by rw [BitVec.msb_eq_decide]; simp only [decide_eq_false_iff_not]; omega
      rw [BitVec.sshiftRight_eq_of_msb_false m, BitVec.toNat_ushiftRight, g, Nat.shiftRight_eq_div_pow]
    · cases t
  | ctz d n =>
    simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨q, hq, p, hp, rfl⟩ := t
    have nz : v.gpr p ≠ 0 := fun e => o (by rw [← h.g hp, e]; rfl)
    refine ⟨_, by simp only [vexec, nz, ne_eq, not_false_eq_true, ite_true]; rfl, ?_⟩
    simp only [next]; rw [set_fl]
    exact (h.fl no no).set hq (by rw [ctz_link, h.g hp])
  | subs d n x =>
    simp only [trans] at t; split at t
    · next e =>
      subst e
      simp only [bind, Option.bind_eq_some_iff, Option.some.injEq] at t
      obtain ⟨p, hq, y, hy, rfl⟩ := t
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
      simp only [bind, Option.bind_eq_some_iff, Option.some.injEq] at t
      obtain ⟨p, hq, y, hy, rfl⟩ := t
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
    cases z <;> simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t <;> obtain ⟨q, hq, rfl⟩ := t
    · refine ⟨_, rfl, ?_⟩
      simp only [next]; rw [set_fl]
      exact (h.fl no no).set32 hq (by rw [BitVec.toNat_add, g32 h hq]; simp only [Sz.res]; simp)
    · refine ⟨_, rfl, ?_⟩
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
      simp only [bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨q, hq, p, hp, rfl⟩ := t
      refine ⟨_, by simp only [vexec, exec, execAlu, readSrc, Option.bind_some]; rfl, ?_⟩
      simp only [next]; rw [set_fl]
      exact (h.fl no no).set hq (by rw [BitVec.toNat_xor, h.g hq, h.g hp])
    · cases t
  | or d n m =>
    simp only [trans] at t; split at t
    · next e =>
      subst e
      simp only [bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨q, hq, p, hp, rfl⟩ := t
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
    · obtain ⟨w, e1, e2⟩ := src_eq32 h X hy
      refine ⟨_, by simp only [vexec, exec, execAlu32, e1, Option.bind_some]; rfl, ?_⟩
      have g := g32 h hq
      have b1 := ((v.gpr p).setWidth 32).isLt; have b2 := w.isLt
      refine h.fls (yes ?_) (yes ?_) fun b hb => ⟨_, _, rfl, rfl, ?_⟩
      · rw [beq_zero, BitVec.toNat_sub]; simp only [Sz.opd, ← g, ← e2]; congr 1; apply propext; omega
      · simp only [Sz.opd, ← g, ← e2]
      · refine (slt_eq _ _).trans (Eq.trans ?_ (Option.some.inj hb))
        rw [g, e2]; exact decide_eq_decide.mpr (by omega)
    · obtain ⟨w, e1, e2⟩ := src_eq h X hy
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
  | csel c z d n m =>
    obtain ⟨b, hb⟩ : ∃ b, holds s c = some b := Option.ne_none_iff_exists'.mp o
    cases z
    · simp only [trans] at t; split at t
      · next e =>
        subst e
        simp only [bind, Option.bind_eq_some_iff, Option.some.injEq] at t
        obtain ⟨k, hk, q, hq, p, hp, rfl⟩ := t
        refine ⟨_, by simp only [vexec, csim h hb hk, Option.map_some]; rfl, h.set32 hq ?_⟩
        cases b <;> simp only [hb, Sz.opd, BitVec.toNat_setWidth] <;> simp [h.g hq, h.g hp]
      · cases t
    · cases c <;> simp only [trans] at t <;> first | cases t; done | skip
      split at t
      · next e =>
        subst e
        simp only [bind, Option.bind_eq_some_iff, Option.some.injEq] at t
        obtain ⟨q, hq, p, hp, rfl⟩ := t
        have hb' := h.zf b hb
        refine ⟨_, by simp only [vexec, exec, execCmov, readSrc, X86_64.eval, hb', Option.map_some, Option.bind_some]; rfl, ?_⟩
        cases b
        · have : next W s (.csel .e .q d n d) = s := by simp only [next, hb, Sz.opd]; cases d <;> simp
          rw [this]; exact h
        · have : next W s (.csel .e .q d n d) = s.set d (s.get n) := by simp only [next, hb, Sz.opd]; simp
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
      refine ⟨_, by simp only [vexec, State.load8, p, ite_true]; rfl, h.set hq ?_⟩
      rw [low_append 1 rfl (by decide), h.g hq, ← r]; simp [Mem.read]
    | 2, t, o =>
      simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨q, hq, m, hm, rfl⟩ := t
      have ha := ea_eq h hm
      have p := (h.mr.ld X' ha o (by decide)).1
      have r := h.mr.le X' ha o (by decide)
      refine ⟨_, by simp only [vexec, State.load16, p, ite_true]; rfl, h.set hq ?_⟩
      rw [low_append 2 rfl (by decide), h.g hq, ← r]; simp only [Mem.readW, BitVec.setWidth_eq]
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
    simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨m, hm, rfl⟩ := t
    have ha := ea_eq h hm
    obtain ⟨p, r⟩ := h.mr.ld X' ha o (by decide)
    refine ⟨_, by simp only [vexec, exec, State.load128, p, ite_true]; rfl, h.setx d fun j hj => ?_⟩
    rw [r j hj, ← read_byte v.mem _ hj]; simp only [Mem.readW, BitVec.setWidth_eq]
  | stx a n =>
    simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨m, hm, rfl⟩ := t
    obtain ⟨p, r⟩ := h.mr.st X' (ea_eq h hm) o (by decide)
    refine ⟨_, by simp only [vexec, exec, State.store128, p, ite_true]; rfl, h.mem (r _ _ fun j hj => ?_)⟩
    rw [h.x n j hj]; simp only [BitVec.setWidth_eq]
  | stxa a n =>
    simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨m, hm, rfl⟩ := t
    have ha := ea_eq h hm
    obtain ⟨p, r⟩ := h.mr.st X' ha o.1 (by decide)
    refine ⟨_, by simp only [vexec, State.store128, ha, o.2, p, ite_true]; rfl, h.mem (r _ _ fun j hj => ?_)⟩
    rw [h.x n j hj]; simp only [BitVec.setWidth_eq]
  | sti a n =>
    simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨m, hm, rfl⟩ := t
    have ha := ea_eq h hm
    obtain ⟨p, r⟩ := h.mr.st X' ha o (by decide)
    refine ⟨_, by simp only [vexec, State.store8, p, ite_true]; rfl, h.mem (r _ _ fun j hj => byteOf_low ?_ hj)⟩
    simp only [BitVec.toNat_setWidth, BitVec.toNat_ofNat]; omega
  | cmpm w n a =>
    match w, t, o with
    | 1, t, o =>
      simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨m, hm, q, hq, rfl⟩ := t
      have ha := ea_eq h hm
      have p := (h.mr.ld X' ha o (by decide)).1
      have r := h.mr.le X' ha o (by decide)
      refine ⟨_, by simp only [vexec, State.load8, p, ite_true, Option.map_some]; rfl, cmp_rel h ?_ ?_⟩
      · rw [← r]; simp [Mem.read]
      · rw [BitVec.toNat_setWidth, h.g hq]
    | 2, t, o | 4, t, o | 8, t, o =>
      simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨m, hm, q, hq, rfl⟩ := t
      have ha := ea_eq h hm
      have p := (h.mr.ld X' ha o (by decide)).1
      have r := h.mr.le X' ha o (by decide)
      refine ⟨_, by simp only [vexec, State.load16, State.load32, State.load64, p, ite_true, Option.map_some]; rfl, cmp_rel h ?_ ?_⟩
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
  | arg d a =>
    simp only [trans] at t; split at t
    · next c =>
      simp only [bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨q, hq, rfl⟩ := t
      have l := X.lay; have l1 := l.args; have l2 := l.sp; have l3 := l.ret; have := h.sp
      obtain ⟨p, r⟩ := h.mr.get X' a c (a := v.ea (spOp (L.sp + a.off))) (by rw [sp_ea h X (by omega)]; omega)
      refine ⟨_, by simp only [vexec, exec, readSrc, State.load64, p, ite_true]; rfl, h.set hq ?_⟩
      simp only [Mem.readW, BitVec.setWidth_eq]; exact r
    · cases t
  | result x =>
    have l := X.lay; have l2 := l.sp; have l3 := l.ret; have := h.sp
    have ea := sp_ea h X (k := L.sp + L.ret) (by omega)
    cases x with
    | r n =>
      simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨q, hq, rfl⟩ := t
      obtain ⟨p, r⟩ := h.mr.ret X' (a := v.ea (spOp (L.sp + L.ret))) (by rw [ea]; omega) (v.gpr q)
      rw [h.g hq] at r
      refine ⟨_, by simp only [vexec, exec, State.store64, p, ite_true]; rfl, ?_⟩
      simp only [Mem.writeW, BitVec.setWidth_eq]
      exact h.mem r
    | i n =>
      simp only [trans] at t; split at t
      · next hn =>
        cases t
        obtain ⟨p, r⟩ := h.mr.ret X' (a := v.ea (spOp (L.sp + L.ret))) (by rw [ea]; omega) ((BitVec.ofNat 32 n).signExtend 64)
        rw [imm_eq hn] at r
        refine ⟨_, by simp only [vexec, exec, State.store64, p, ite_true]; rfl, ?_⟩
        simp only [Mem.writeW, BitVec.setWidth_eq]
        exact h.mem r
      · cases t

/-- A machine of the proof's model that describes `v`, whose slots hold `sl`. -/
def absSt (v : State) (rt : Nat) (sl : Nat → Nat) : St where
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
  f0 := sl 0
  f1 := sl 1
  f2 := sl 2
  f3 := sl 3
  f4 := sl 4
  x0 := fun j => (v.xmm .xmm0).extractLsb' (8 * j) 8
  x1 := fun j => (v.xmm .xmm1).extractLsb' (8 * j) 8
  x2 := fun j => (v.xmm .xmm2).extractLsb' (8 * j) 8
  x3 := fun j => (v.xmm .xmm3).extractLsb' (8 * j) 8
  x4 := fun j => (v.xmm .xmm4).extractLsb' (8 * j) 8
  x5 := fun j => (v.xmm .xmm5).extractLsb' (8 * j) 8
  zf := v.zf
  cf := v.cf
  lf := none
  m := flat v.mem
  rt := rt

/-- **A run of the proof's machine is one of Verified Garbage's.** Both start with what `X` and `mr` say of the memory. -/
theorem run_vg {Lab : Type} {code : Lab → List (Ln Lab)} (all : Whole L code) {l : Lab} {Q : St → Prop} {v : State} {rt : Nat} {sl : Nat → Nat}
    (hL : L.slots ≤ 5) (hP : (v.gpr .rsp).toNat + L.sp = P) (X : Fixed W L P v.rd v.wr) (mr : MRel W L P v.mem (flat v.mem) rt sl)
    (r : Run code W Q (code l) (absSt v rt sl)) :
    VRun vexec eval (vcode L code) (fun t => ∃ u sl, Q u ∧ MRel W L P t.mem u.m u.rt sl ∧ t.gpr .rsp = v.gpr .rsp) (vcode L code l) v := by
  have h : Rel W L P v v (absSt v rt sl) :=
    ⟨fun {r q} hr => by cases r <;> cases hr <;> rfl, fun x j _ => by cases x <;> rfl,
      mr.slots fun k hk => by obtain h | h | h | h | h : k = 0 ∨ k = 1 ∨ k = 2 ∨ k = 3 ∨ k = 4 := by omega
                              all_goals subst h; rfl,
      fun _ q => q, fun _ q => q, fun _ q => (by cases q), hP, rfl, rfl, rfl⟩
  exact (Run.link (R := Rel W L P v) (fun h o t => by
      obtain ⟨j, t', rfl⟩ := Option.map_eq_some_iff.mp t
      obtain ⟨v', e, r⟩ := sim X h hL o t'
      exact ⟨v', by simp only [many, e, Option.bind_some], r⟩) (fun h e t => csim h e t) all r h (all _)).mono
    fun t ⟨u, q, g⟩ => ⟨u, _, q, g.mr, g.k.2.2⟩
end Minlz.AMD64
