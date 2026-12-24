import Minlz.AMD64.Vg
import Minlz.LinkBits
/-! Each step of the proof's machine is one of Verified Garbage's x86-64 machine, so that a run of the one is a run of the other:
`run_vg`, at the end. -/
set_option linter.unusedSimpArgs false
namespace Minlz.AMD64
open Minlz.Asm
open VG hiding Byte
open VG.X86_64 hiding Src Cond

/-- The register of the proof's machine that slot `k` is. -/
def slotR : Nat → R
  | 0 => .f0 | 1 => .f1 | 2 => .f2 | 3 => .f3 | 4 => .f4 | 5 => .g 0 | 6 => .g 1 | 7 => .g 2 | 8 => .g 3 | 9 => .g 4 | _ => .g 5
/-- Byte `j` of a vector register, of the low 32. -/
def vb (v : State) (x : XReg) (j : Nat) : Asm.Byte := if j < 16 then byte (v.xmm x) j else byte (v.ymmHi x) (j - 16)
/-- `s` describes the machine `v`, which began as `v0`. Go's arguments are at `P`. -/
structure Rel (W : World) (L : Lay) (P : Nat) (v0 v : State) (s : St) : Prop where
  g : ∀ {r q}, reg r = some q → (v.gpr q).toNat = s.get r
  x : ∀ x j, j < L.vec → s.getx x j = vb v (xreg x) j
  mr : MRel W L P v.mem s.m s.rt fun k => s.get (slotR k)
  zf : ∀ b, s.zf = some b → v.zf = some b
  cf : ∀ b, s.cf = some b → v.cf = some b
  lf : ∀ b, s.lf = some b → ∃ g o, v.sf = some g ∧ v.of = some o ∧ (g != o) = b
  sp : (v.gpr .rsp).toNat + L.sp = P
  k : v.rd = v0.rd ∧ v.wr = v0.wr ∧ v.gpr .rsp = v0.gpr .rsp
  sy : v.syms = v0.syms

variable {W : World} {L : Lay} {P : Nat} {v0 v : State} {s : St}

theorem reg_inj {a b : R} {p q : Reg} (h : reg a = some p) (h' : reg b = some q) : p = q ↔ a = b := by
  refine ⟨fun e => ?_, fun e => by subst e; exact Option.some.inj (h.symm.trans h')⟩
  subst e; cases a <;> cases h <;> cases b <;> first | rfl | cases h'
theorem reg_sp {a : R} {q : Reg} (h : reg a = some q) : ¬ Reg.rsp = q := by
  intro e; subst e; cases a <;> cases h
theorem slot_reg {a : R} {q : Reg} (h : reg a = some q) (k : Nat) : slotR k ≠ a := by
  intro e; subst e; revert h; unfold slotR; split <;> intro h <;> cases h
theorem slot_eq {a : R} {k : Nat} (h : slot a = some k) : slotR k = a ∧ k < 11 := by
  cases a
  case g n => cases h; revert n; decide
  all_goals cases h <;> exact ⟨rfl, by decide⟩
theorem slot_inj {j k : Nat} (hj : j < 11) (hk : k < 11) : slotR j = slotR k ↔ j = k := by
  have : ∀ a < 11, ∀ b < 11, (slotR a = slotR b ↔ a = b) := by decide
  exact this j hj k hk
def unx : XReg → X
  | .xmm0 => .x0 | .xmm1 => .x1 | .xmm2 => .x2 | .xmm3 => .x3 | .xmm4 => .x4 | .xmm5 => .x5 | .xmm6 => .v 0 | .xmm7 => .v 1 | .xmm8 => .v 2
  | .xmm9 => .v 3 | .xmm10 => .v 4 | .xmm11 => .v 5 | .xmm12 => .v 6 | .xmm13 => .v 7 | .xmm14 => .v 8 | .xmm15 => .v 9
theorem unx_xreg (a : X) : unx (xreg a) = a := by cases a <;> first | rfl | (rename_i n; revert n; decide)
theorem xreg_inj {a b : X} : xreg a = xreg b ↔ a = b := ⟨fun h => by rw [← unx_xreg a, h, unx_xreg], fun h => by rw [h]⟩

theorem Rel.set (h : Rel W L P v0 v s) {d : R} {q : Reg} (hd : reg d = some q) {w : BitVec 64} {n : Nat} (e : w.toNat = n) :
    Rel W L P v0 (v.setReg q w) (s.set d n) := by
  have c : (∀ x, (s.set d n).getx x = s.getx x) ∧ (s.set d n).m = s.m ∧ (s.set d n).rt = s.rt ∧ (s.set d n).zf = s.zf ∧ (s.set d n).cf = s.cf ∧ (s.set d n).lf = s.lf := by
    cases d <;> exact ⟨fun x => by cases x <;> rfl, rfl, rfl, rfl, rfl, rfl⟩
  obtain ⟨c0, c1, c2, c3, c4, c5⟩ := c
  refine ⟨fun {r p} hr => ?_, fun x j hj => c0 x ▸ h.x x j hj, by rw [c1, c2]; exact h.mr.slots fun k _ => by rw [get_set, ite_eq_right (slot_reg hd k)], c3 ▸ h.zf, c4 ▸ h.cf, c5 ▸ h.lf, ?_, ?_, h.sy⟩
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
  ⟨fun {r q} hr => (h.g hr).trans (by cases r <;> rfl), fun x j hj => Eq.trans (by cases x <;> rfl) (h.x x j hj), h.mr.slots fun k _ => by cases slotR k <;> rfl, hz, hc, hl, h.sp, h.k, h.sy⟩
theorem Rel.fl (h : Rel W L P v0 v s) {z c z' c' o g : Option Bool} (hz : ∀ b, z = some b → z' = some b)
    (hc : ∀ b, c = some b → c' = some b) : Rel W L P v0 (v.setFlags c' o z' g) (s.fl z c) := h.fls hz hc fun _ q => by cases q
theorem set_fl {d n z c} : (s.set d n).fl z c = (s.fl z c).set d n := by cases d <;> rfl
theorem no {c' : Option Bool} : ∀ b, none = some b → c' = some b := fun _ q => by cases q
theorem yes {a b : Bool} (h : a = b) : ∀ c, some a = some c → some b = some c := by subst h; exact fun _ h => h

/-- A new vector register: `v'` is `v` but for the bytes of `d`. -/
theorem Rel.setv (h : Rel W L P v0 v s) (d : X) {v' : State} {f : Nat → Asm.Byte} (e : ∀ j, j < L.vec → f j = vb v' (xreg d) j)
    (o : ∀ x j, x ≠ xreg d → vb v' x j = vb v x j) (e1 : v'.gpr = v.gpr) (e2 : v'.mem = v.mem) (e3 : v'.zf = v.zf ∧ v'.cf = v.cf ∧ v'.sf = v.sf ∧ v'.of = v.of)
    (e4 : v'.rd = v.rd ∧ v'.wr = v.wr ∧ v'.syms = v.syms) : Rel W L P v0 v' (s.setx d f) := by
  have c : (∀ r, (s.setx d f).get r = s.get r) ∧ (s.setx d f).m = s.m ∧ (s.setx d f).rt = s.rt ∧ (s.setx d f).zf = s.zf ∧ (s.setx d f).cf = s.cf ∧ (s.setx d f).lf = s.lf := by
    cases d <;> exact ⟨fun r => by cases r <;> rfl, rfl, rfl, rfl, rfl, rfl⟩
  obtain ⟨c0, c1, c2, c3, c4, c5⟩ := c
  obtain ⟨z1, z2, z3, z4⟩ := e3
  refine ⟨fun {r q} hr => by rw [e1]; exact (h.g hr).trans (c0 r).symm, fun x j hj => ?_, by rw [c1, c2, e2]; exact h.mr.slots fun k _ => (c0 _).symm,
    by rw [c3, z1]; exact h.zf, by rw [c4, z2]; exact h.cf, by rw [c5, z3, z4]; exact h.lf, by rw [e1]; exact h.sp, by rw [e4.1, e4.2.1, e1]; exact h.k, by rw [e4.2.2]; exact h.sy⟩
  rw [getx_setx]; split
  · next q => subst q; exact e j hj
  · next q => rw [o _ _ fun q' => q (xreg_inj.mp q')]; exact h.x x j hj
theorem Rel.setx (h : Rel W L P v0 v s) (l : L.vec = 16) (d : X) {w : BitVec 128} {f : Nat → Asm.Byte} (e : ∀ j, j < 16 → f j = w.extractLsb' (8 * j) 8) :
    Rel W L P v0 (v.setXmm (xreg d) w) (s.setx d f) :=
  h.setv d (fun j hj => by rw [l] at hj; simp only [vb, hj, State.setXmm, ite_true, byte]; exact e j hj)
    (fun x j q => by simp only [vb, State.setXmm, q, ite_false]) rfl rfl ⟨rfl, rfl, rfl, rfl⟩ ⟨rfl, rfl, rfl⟩
/-- 32 bytes, as two halves. -/
theorem Rel.sety (h : Rel W L P v0 v s) (l : L.vec = 32) (d : X) {a b : BitVec 128} {f : Nat → Asm.Byte}
    (e : ∀ j, j < 16 → f j = byte a j ∧ f (16 + j) = byte b j) : Rel W L P v0 (v.setV .l256 (xreg d) a b) (s.setx d f) :=
  h.setv d (fun j hj => by
      simp only [vb, State.setV, ite_true]; split
      · next c => exact (e j c).1
      · next c => rw [l] at hj; have := (e (j - 16) (by omega)).2; rwa [show 16 + (j - 16) = j by omega] at this)
    (fun x j q => by simp only [vb, State.setV, q, ite_false]) rfl rfl ⟨rfl, rfl, rfl, rfl⟩ ⟨rfl, rfl, rfl⟩

theorem Rel.mem (h : Rel W L P v0 v s) {mem : Mem} {m : Nat → Asm.Byte} {rt : Nat} (mr : MRel W L P mem m rt fun k => s.get (slotR k)) :
    Rel W L P v0 { v with mem := mem } { s with m := m, rt := rt } :=
  ⟨fun {r q} hr => (h.g hr).trans (by cases r <;> rfl), fun x j hj => Eq.trans (by cases x <;> rfl) (h.x x j hj), mr.slots fun k _ => by cases slotR k <;> rfl, h.zf, h.cf, h.lf, h.sp, h.k, h.sy⟩
/-- A store to a slot. -/
theorem Rel.slot (h : Rel W L P v0 v s) (X : Fixed W L P v.rd v.wr) {d : R} {k : Nat} (hd : slot d = some k) (hk : k < L.slots) (hL : L.slots ≤ 11) {w : BitVec 64} {n : Nat}
    (e : w.toNat = n) {a : Addr} (ha : a.toNat = P - L.low + 8 * k) :
    InRegions v.wr a 8 ∧ Rel W L P v0 { v with mem := v.mem.write a 8 w } (s.set d n) := by
  obtain ⟨e1, k5⟩ := slot_eq hd
  subst e1
  have nr : ∀ {r q}, reg r = some q → ¬ r = slotR k := fun hr e => slot_reg hr k e.symm
  obtain ⟨c0, c3, c4, c1, c2, c5⟩ := set_same s (slotR k) n
  obtain ⟨p, r⟩ := h.mr.sst X hk ha w
  refine ⟨p, fun {r q} hr => ?_, fun x j hj => (congrFun (c0 x) j).trans (h.x x j hj), ?_, c3 ▸ h.zf, c4 ▸ h.cf, c5 ▸ h.lf, h.sp, h.k, h.sy⟩
  · rw [get_set, ite_eq_right (nr hr)]; exact h.g hr
  · rw [c1, c2]
    refine r.slots fun j hj => ?_
    rw [get_set, e]; simp only [slot_inj (show j < 11 by omega) k5]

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
    InRegions (v.rd ++ v.wr) (v.ea (spOp (L.base + 8 * k))) 8 ∧ (v.mem.read (v.ea (spOp (L.base + 8 * k))) 8).toNat = s.get (slotR k) := by
  have l := X.lay; have l1 := l.slots; have l2 := l.sp; have lo : L.low = L.sp - L.base := ite_eq_right (by omega); have := h.sp
  have X' : Fixed W L P v.rd v.wr := by rw [h.k.1, h.k.2.1]; exact X
  exact h.mr.sld X' hk (by rw [sp_ea h X (by omega), lo]; omega)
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
/-- An instruction that changes a slot. -/
theorem slot_ch (h : Rel W L P v0 v s) (X : Fixed W L P v0.rd v0.wr) (hL : L.slots ≤ 11) {d : R} {k : Nat} (hd : slot d = some k) (hk : k < L.slots) {f : BitVec 64 → BitVec 64} {n : Nat}
    (hf : ∀ w, w.toNat = s.get d → (f w).toNat = n) :
    ∃ v', change v (spOp (L.base + 8 * k)) f = some v' ∧ Rel W L P v0 v' ((s.set d n).fl none none) := by
  have l := X.lay; have l1 := l.slots; have l2 := l.sp; have lo : L.low = L.sp - L.base := ite_eq_right (by omega); have := h.sp
  have X' : Fixed W L P v.rd v.wr := by rw [h.k.1, h.k.2.1]; exact X
  obtain ⟨p, q⟩ := slot_ld h X hk
  rw [(slot_eq hd).1] at q
  have h' := h.fl (z := none) (c := none) (z' := none) (c' := none) (o := none) (g := none) no no
  obtain ⟨p', r⟩ := h'.slot (n := n) X' hd hk hL (hf _ q) (a := v.ea (spOp (L.base + 8 * k))) (by rw [sp_ea h X (by omega), lo]; omega)
  refine ⟨_, by simp only [change, State.load64, p, ite_true, Option.bind_some, State.store64, Mem.readW, BitVec.setWidth_eq]; exact ite_eq_left p', ?_⟩
  rw [set_fl]; simp only [Mem.writeW, BitVec.setWidth_eq]; exact r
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
        have l := X.lay; have l1 := l.slots; have l2 := l.sp; have lo : L.low = L.sp - L.base := ite_eq_right (by omega)
        have := sp_ea h X (k := L.base + 8 * k) (by omega); have := X.top; have := h.sp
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

/-- The same of 64 bits. -/
theorem slt_eq64 (a b : BitVec 64) : ((a - b).msb != subOverflow a b (a - b)) =
    decide ((a.toNat + 9223372036854775808) % W64 < (b.toNat + 9223372036854775808) % W64) := by
  have h1 := a.isLt; have h2 := b.isLt
  simp only [subOverflow, BitVec.msb_eq_decide, BitVec.toNat_sub]
  by_cases c1 : 2 ^ (64 - 1) ≤ a.toNat <;> by_cases c2 : 2 ^ (64 - 1) ≤ b.toNat <;>
    by_cases c3 : 2 ^ (64 - 1) ≤ (2 ^ 64 - b.toNat + a.toNat) % 2 ^ 64 <;> simp only [c1, c2, c3, decide_true, decide_false] <;> simp <;> omega

theorem csim (h : Rel W L P v0 v s) {k : Asm.Cond} {c b} (e : holds s k = some b) (t : ctrans k = some c) : eval c v = some b := by
  have hz := h.zf; have hc := h.cf
  cases k <;> cases t <;> simp only [holds, Option.map_eq_some_iff, Option.bind_eq_some_iff] at e
  · exact hz _ e
  · obtain ⟨z, e, rfl⟩ := e; simp [eval, hz _ e]
  · exact hc _ e
  · obtain ⟨z, e, rfl⟩ := e; simp [eval, hc _ e]
  · obtain ⟨c, e, z, e', rfl⟩ := e; simp [eval, hc _ e, hz _ e']
  · obtain ⟨c, e, z, e', rfl⟩ := e; simp [eval, hc _ e, hz _ e']
  · obtain ⟨g, o, e1, e2, rfl⟩ := h.lf _ e; simp [eval, e1, e2]
  · obtain ⟨l, e, rfl⟩ := e; obtain ⟨g, o, e1, e2, rfl⟩ := h.lf _ e; simp only [eval, e1, e2]; cases g <;> cases o <;> rfl
  · obtain ⟨l, e, z, e', rfl⟩ := e; obtain ⟨g, o, e1, e2, rfl⟩ := h.lf _ e; simp only [eval, e1, e2, hz _ e']; cases g <;> cases o <;> cases z <;> rfl
  · obtain ⟨l, e, z, e', rfl⟩ := e; obtain ⟨g, o, e1, e2, rfl⟩ := h.lf _ e; simp only [eval, e1, e2, hz _ e']; cases g <;> cases o <;> cases z <;> rfl

theorem byte_ofBytes {f : Nat → BitVec 8} {j : Nat} (hj : j < 16) : byte (ofBytes f) j = f j := by
  obtain h | h | h | h | h | h | h | h | h | h | h | h | h | h | h | h : j = 0 ∨ j = 1 ∨ j = 2 ∨ j = 3 ∨ j = 4 ∨ j = 5 ∨ j = 6 ∨ j = 7 ∨ j = 8 ∨
    j = 9 ∨ j = 10 ∨ j = 11 ∨ j = 12 ∨ j = 13 ∨ j = 14 ∨ j = 15 := by omega
  all_goals
    subst h
    simp only [byte, ofBytes]
    repeat rw [BitVec.extractLsb'_append_eq_of_le (by decide)]
    try rw [BitVec.extractLsb'_append_eq_of_add_le (by decide)]
    exact BitVec.extractLsb'_eq_self
theorem byte_ex {w k j : Nat} {x : BitVec w} (hj : j < 16) : byte (x.extractLsb' k 128) j = x.extractLsb' (k + 8 * j) 8 := by
  apply BitVec.eq_of_getLsbD_eq; intro i hi
  simp only [byte, BitVec.getLsbD_extractLsb', hi, show 8 * j + i < 128 by omega, decide_true, Bool.true_and, Nat.add_assoc]
theorem vb_lo {x : XReg} {j : Nat} (hj : j < 16) : vb v x j = byte (v.lane x 0) j := by simp only [vb, hj, ite_true]; rfl
theorem vb_hi {x : XReg} {j : Nat} : vb v x (16 + j) = byte (v.lane x 1) j := by
  simp only [vb, show ¬ 16 + j < 16 by omega, ite_false, Nat.add_sub_cancel_left]; rfl
/-- 16 bytes, and zeros above. -/
theorem Rel.setl (h : Rel W L P v0 v s) (l : L.vec = 32) (d : X) {a b : BitVec 128} {f : Nat → Asm.Byte}
    (e : ∀ j, j < 16 → f j = byte a j ∧ f (16 + j) = 0) : Rel W L P v0 (v.setV .l128 (xreg d) a b) (s.setx d f) :=
  h.setv d (fun j hj => by
      simp only [vb, State.setV, ite_true]; split
      · next c => exact (e j c).1
      · next c => rw [l] at hj; have := (e (j - 16) (by omega)).2; rw [show 16 + (j - 16) = j by omega] at this; rw [this]; simp [byte])
    (fun x j q => by simp only [vb, State.setV, q, ite_false]) rfl rfl ⟨rfl, rfl, rfl, rfl⟩ ⟨rfl, rfl, rfl⟩
/-- A byte of two numbers of 64 bits. -/
theorem byte_two {a b : BitVec 64} {j : Nat} (hj : j < 16) : byte (b ++ a) j = if j < 8 then a.extractLsb' (8 * j) 8 else b.extractLsb' (8 * (j - 8)) 8 := by
  apply BitVec.eq_of_getLsbD_eq; intro i hi
  simp only [byte, BitVec.getLsbD_extractLsb', BitVec.getLsbD_append, hi, decide_true, Bool.true_and]
  split
  · next c => rw [ite_eq_left (by omega)]; simp [hi]
  · next c => rw [ite_eq_right (by omega)]; simp only [BitVec.getLsbD_extractLsb', hi, decide_true, Bool.true_and]; congr 1; omega
/-- 8 bytes of a half. -/
theorem lane_q {f : Nat → Asm.Byte} {a : BitVec 128} {i k : Nat} (h : ∀ j, j < 8 → f (8 * i + j) = byte a (8 * k + j)) : lane 8 f i = (qword a k).toNat := by
  rw [lane, le_bits (v := a) (k := 8 * k) h, qword, show 8 * (8 * k) = 64 * k by omega]
theorem lane_w {f : Nat → Asm.Byte} {a : BitVec 128} {i k : Nat} (h : ∀ j, j < 2 → f (2 * i + j) = byte a (2 * k + j)) : lane 2 f i = (a.extractLsb' (16 * k) 16).toNat := by
  rw [lane, le_bits (v := a) (k := 2 * k) h, show 8 * (2 * k) = 16 * k by omega]
/-- A vector of numbers of 64 bits, by halves: `o` is 0 or 16. -/
theorem lanes_q {g : Nat → Nat} {a b : BitVec 64} {o : Nat} (o0 : o % 16 = 0) (h0 : a.toNat = g (o / 8) % 2 ^ 64) (h1 : b.toNat = g (o / 8 + 1) % 2 ^ 64) {j : Nat} (hj : j < 16) :
    lanes 8 g (o + j) = byte (b ++ a) j := by
  rw [byte_two hj, lanes]; split
  · next c => rw [show (o + j) / 8 = o / 8 by omega, show (o + j) % 8 = j by omega]; exact byteOf_low (w := 8) h0 c
  · next c => rw [show (o + j) / 8 = o / 8 + 1 by omega, show (o + j) % 8 = j - 8 by omega]; exact byteOf_low (w := 8) h1 (by omega)
/-- The top bits of bytes, as a number. -/
theorem mask_eq {x : BitVec 256} {f : Nat → Asm.Byte} : ∀ {n : Nat}, n ≤ 32 → (∀ i, i < n → f i = x.extractLsb' (8 * i) 8) →
    (byteMask x n).toNat = sum (fun i => (f i).toNat / 128 * 2 ^ i) n ∧ (byteMask x n).toNat < 2 ^ n
  | 0, _, _ => ⟨rfl, show 0 < 1 by decide⟩
  | n + 1, hn, h => by
    obtain ⟨a, b⟩ := mask_eq (x := x) (n := n) (by omega) fun i hi => h i (by omega)
    have e : byteMask x (n + 1) = if x.getLsbD (8 * n + 7) then byteMask x n ||| BitVec.twoPow 64 n else byteMask x n := by
      simp only [byteMask, List.range_succ, List.foldl_append, List.foldl_cons, List.foldl_nil]
    have q : x.getLsbD (8 * n + 7) = decide ((f n).toNat / 128 = 1) := by
      have := (f n).isLt
      have r : (f n).getLsbD 7 = x.getLsbD (8 * n + 7) := by rw [h n (by omega), BitVec.getLsbD_extractLsb']; rfl
      rw [← r, BitVec.getLsbD, Nat.testBit_eq_decide_div_mod_eq]; exact decide_eq_decide.mpr (by omega)
    have p : 2 ^ n < 2 ^ 64 := Nat.pow_lt_pow_right (by decide) (by omega)
    have := (f n).isLt
    rw [e, sum, ← a, q]
    by_cases c : (f n).toNat / 128 = 1
    · rw [ite_eq_left (by simp [c]), BitVec.toNat_or, BitVec.toNat_twoPow, Nat.mod_eq_of_lt p, Nat.or_comm, show 2 ^ n = 2 ^ n * 1 by omega, ← Nat.two_pow_add_eq_or_of_lt b, c, Nat.pow_succ]; omega
    · rw [ite_eq_right (by simp [c]), show (f n).toNat / 128 = 0 by omega, Nat.pow_succ]; omega
theorem shuf_swap (x : BitVec 128) : shufDwords x 0x4e = qword x 0 ++ qword x 1 := by
  have e : shufDwords x 0x4e = ofDwords (dword x 2) (dword x 3) (dword x 0) (dword x 1) := rfl
  rw [e]; apply BitVec.eq_of_getLsbD_eq; intro i hi
  simp only [ofDwords, dword, qword, BitVec.getLsbD_append, BitVec.getLsbD_extractLsb']
  by_cases a : i < 32
  · simp only [a, show i < 64 by omega, ite_true, decide_true, Bool.true_and]
  by_cases b : i < 64
  · simp only [a, b, show i - 32 < 32 by omega, ite_true, ite_false, decide_true, Bool.true_and]; congr 1 <;> omega
  by_cases c : i < 96
  · simp only [a, b, show ¬ i - 32 < 32 by omega, show i - 32 - 32 < 32 by omega, show i - 64 < 64 by omega, ite_true, ite_false, decide_true, Bool.true_and]; congr 1 <;> omega
  · simp only [a, b, show ¬ i - 32 < 32 by omega, show ¬ i - 32 - 32 < 32 by omega, show i - 32 - 32 - 32 < 32 by omega, show i - 64 < 64 by omega, ite_false, decide_true, Bool.true_and]; congr 1 <;> omega
theorem byte_q {x : BitVec 128} {k j : Nat} (hj : j < 8) : (qword x k).extractLsb' (8 * j) 8 = byte x (8 * k + j) := by
  apply BitVec.eq_of_getLsbD_eq; intro i hi
  simp only [qword, byte, BitVec.getLsbD_extractLsb', hi, show 8 * j + i < 64 by omega, decide_true, Bool.true_and]; congr 1; omega
/-- `VPADDQ` and `VPSADBW` on a half, whose bytes are those from `o` on, which is 0 or 16. -/
theorem addq_half {f g : Nat → Asm.Byte} {x y : BitVec 128} {o j : Nat} (o0 : o % 16 = 0) (hf : ∀ i, i < 16 → f (o + i) = byte x i) (hg : ∀ i, i < 16 → g (o + i) = byte y i) (hj : j < 16) :
    lanes 8 (fun i => lane 8 f i + lane 8 g i) (o + j) = byte ((qword x 1 + qword y 1) ++ (qword x 0 + qword y 0)) j := by
  have e : ∀ {f : Nat → Asm.Byte} {x : BitVec 128}, (∀ i, i < 16 → f (o + i) = byte x i) → ∀ k, k < 2 → lane 8 f (o / 8 + k) = (qword x k).toNat := fun hf k hk =>
    lane_q fun i hi => by rw [show 8 * (o / 8 + k) + i = o + (8 * k + i) by omega]; exact hf _ (by omega)
  refine lanes_q o0 ?_ ?_ hj
  · rw [BitVec.toNat_add, ← e hf 0 (by decide), ← e hg 0 (by decide)]; rfl
  · rw [BitVec.toNat_add, ← e hf 1 (by decide), ← e hg 1 (by decide)]
theorem sad_half {f g : Nat → Asm.Byte} {x y : BitVec 128} {o j : Nat} (o0 : o % 16 = 0) (hf : ∀ i, i < 16 → f (o + i) = byte x i) (hg : ∀ i, i < 16 → g (o + i) = byte y i) (hj : j < 16) :
    lanes 8 (fun i => sum (fun j => ((f (8 * i + j)).toNat - (g (8 * i + j)).toNat) + ((g (8 * i + j)).toNat - (f (8 * i + j)).toNat)) 8) (o + j) = byte (Vb.half x y .sadbw) j := by
  have e : ∀ k, k < 2 → sum (fun j => ((f (8 * (o / 8 + k) + j)).toNat - (g (8 * (o / 8 + k) + j)).toNat) + ((g (8 * (o / 8 + k) + j)).toNat - (f (8 * (o / 8 + k) + j)).toNat)) 8 =
      sum (fun j => ((byte x (8 * k + j)).toNat - (byte y (8 * k + j)).toNat) + ((byte y (8 * k + j)).toNat - (byte x (8 * k + j)).toNat)) 8 := fun k hk => by
    have c : ∀ {n : Nat} {u v : Nat → Nat}, (∀ i, i < n → u i = v i) → sum u n = sum v n := by
      intro n; induction n with
      | zero => intros; rfl
      | succ n ih => intro u v h; rw [sum, sum, ih fun i hi => h i (by omega), h n (by omega)]
    refine c fun i hi => ?_
    rw [show 8 * (o / 8 + k) + i = o + (8 * k + i) by omega, hf _ (by omega), hg _ (by omega)]
  refine lanes_q o0 ?_ ?_ hj
  · rw [← Nat.add_zero (o / 8), e 0 (by decide), BitVec.toNat_ofNat]; simp only [sum, Nat.mul_zero, Nat.zero_add, Nat.add_zero]
  · rw [e 1 (by decide), BitVec.toNat_ofNat]; simp only [sum, Nat.mul_one, Nat.zero_add, Nat.add_zero]
theorem msb8 (b : BitVec 8) : (b.msb = true) = ¬ b.toNat < 128 := by rw [BitVec.msb_eq_decide]; simp

/-- **The link.** What `next` says of an allowed instruction is what Verified Garbage's machine does, without a fault. -/
theorem sim (X : Fixed W L P v0.rd v0.wr) (gl : ∀ k n, L.sym k = some n → (v0.syms n).toNat = W.glob k) (h : Rel W L P v0 v s) {i : I} (hL : L.slots ≤ 11) (o : ok W s i) {j} (t : trans L i = some j) :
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
            have l := X.lay; have l1 := l.slots; have l2 := l.sp; have lo : L.low = L.sp - L.base := ite_eq_right (by omega); have := h.sp
            obtain ⟨p, r⟩ := h.slot X' hk hs hL (h.g hq) (a := v.ea (spOp (L.base + 8 * k))) (by rw [sp_ea h X (by omega), lo]; omega)
            refine ⟨_, by simp only [vexec, exec, State.store64, p, ite_true]; rfl, ?_⟩
            simp only [Mem.writeW, BitVec.setWidth_eq]; exact r
          · cases t
        · untr ⟨q, hq, y, hy, rfl⟩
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
  | cset | sub | sub32 | adds | low | clz | rbit | bfi | bic | orl | bfx | addr | addrs | cmpr | ccmp | ldp | ldxp | ld2p | st2p | ld2 | st2 | ldd | tbl8 | tbl | vimm | addv | movl | subr | insd => cases t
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
    cases z <;> simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t <;> obtain ⟨p, hq, y, hy, rfl⟩ := t
    · obtain ⟨w, e1, e2⟩ : ∃ w, readSrc32 v y = some w ∧ w.toNat = s.src x % W32 := by
        cases x with
        | r r => exact src_eq32 h X hy
        | i n =>
          simp only [src32] at hy; split at hy
          · next c => cases hy; exact ⟨_, rfl, by simp only [St.src, c]; rfl⟩
          · exact src_eq32 h X hy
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
      refine h.fls (yes ?_) (yes ?_) fun b hb => ⟨_, _, rfl, rfl, ?_⟩
      · rw [beq_zero, BitVec.toNat_sub]; simp only [Sz.opd, ← g, ← e2]; congr 1; apply propext; omega
      · simp only [Sz.opd, ← g, ← e2]
      · refine (slt_eq64 _ _).trans (Eq.trans ?_ (Option.some.inj hb)); rw [g, e2]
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
      untr ⟨m, hm, rfl⟩
      have ha := ea_eq h hm
      obtain ⟨p, r⟩ := h.mr.ld X' ha o (by decide)
      refine ⟨_, by simp only [vexec, exec, State.load128, p, ite_true]; rfl, h.setx l d fun j hj => ?_⟩
      rw [r j hj, ← read_byte v.mem _ hj]; simp only [Mem.readW, BitVec.setWidth_eq]
    · cases t
  | stx a n =>
    simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨m, hm, rfl⟩ := t
    obtain ⟨p, r⟩ := h.mr.st X' (ea_eq h hm) o (by decide)
    refine ⟨_, by simp only [vexec, exec, State.store128, p, ite_true]; rfl, h.mem (r _ _ fun j hj => ?_)⟩
    rw [h.x n j (by have := X.lay.vec; omega)]; simp only [vb, hj, ite_true, byte, BitVec.setWidth_eq]
  | stxa a n =>
    simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨m, hm, rfl⟩ := t
    have ha := ea_eq h hm
    obtain ⟨p, r⟩ := h.mr.st X' ha o.1 (by decide)
    refine ⟨_, by simp only [vexec, exec, State.store128, ha, o.2, p, ite_true]; rfl, h.mem (r _ _ fun j hj => ?_)⟩
    rw [h.x n j (by have := X.lay.vec; omega)]; simp only [vb, hj, ite_true, byte, BitVec.setWidth_eq]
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
    refine ⟨_, by simp only [vexec, csim h hb hk, Option.map_some]; rfl, h.set hq ?_⟩
    rw [low_append 1 rfl (by decide), h.g hq, hb]; cases b <;> rfl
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
      exact (h.fl no no).set hq (by rw [BitVec.toNat_and, h.g hq, imm_eq hk])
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
      refine ⟨_, by simp only [vexec, State.load64, pr, ite_true, Option.map_some]; rfl, ?_⟩
      rwa [show decide (n = le s.m (s.ea a) 8) = decide (le s.m (s.ea a) 8 = n) from decide_eq_decide.mpr eq_comm] at q
    · cases t
  | bzhi d n m =>
    simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨q, hq, p, hp, r, hr, rfl⟩ := t
    refine ⟨_, rfl, ?_⟩
    simp only [next]; rw [set_fl]
    refine (h.fl no no).set hq ?_
    have b := (v.gpr p).isLt
    split
    · next c =>
      rw [BitVec.toNat_setWidth, BitVec.toNat_setWidth, h.g hp, h.g hr]; rw [h.g hr] at c
      exact Nat.mod_eq_of_lt (Nat.lt_of_lt_of_le (Nat.mod_lt _ (Nat.two_pow_pos _)) (Nat.pow_le_pow_right (by decide) (Nat.le_of_lt c)))
    · next c =>
      rw [h.g hp] at *; rw [h.g hr] at c
      exact (Nat.mod_eq_of_lt (Nat.lt_of_lt_of_le b (Nat.pow_le_pow_right (by decide) (by omega)))).symm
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
      untr ⟨m, hm, rfl⟩
      have ha := ea_eq h hm
      obtain ⟨p, r⟩ := h.mr.ld X' ha o (by decide)
      refine ⟨_, by simp only [vexec, exec, State.load256, p, ite_true]; rfl, h.sety l d fun j hj => ⟨?_, ?_⟩⟩
      · rw [r j (by omega), ← read_byte v.mem (n := 32) _ (by omega)]
        rw [byte_ex hj, Nat.zero_add]; simp only [Mem.readW, BitVec.setWidth_eq]
      · rw [r (16 + j) (by omega), ← read_byte v.mem (n := 32) _ (by omega)]
        rw [byte_ex hj, show 128 + 8 * j = 8 * (16 + j) by omega]; simp only [Mem.readW, BitVec.setWidth_eq]
    · cases t
  | sty a n =>
    simp only [trans] at t; split at t
    · next l =>
      untr ⟨m, hm, rfl⟩
      obtain ⟨p, r⟩ := h.mr.st X' (ea_eq h hm) o (by decide)
      refine ⟨_, by simp only [vexec, exec, State.store256, p, ite_true]; rfl, h.mem (r _ _ fun j hj => ?_)⟩
      rw [h.x n j (by omega)]; simp only [vb, State.ymm, byte, BitVec.setWidth_eq]
      split
      · next c => rw [BitVec.extractLsb'_append_eq_of_add_le (by omega)]
      · next c => rw [BitVec.extractLsb'_append_eq_of_le (by omega), show 8 * j - 128 = 8 * (j - 16) by omega]
    · cases t
  | bcast d a =>
    simp only [trans] at t; split at t
    · next l =>
      untr ⟨m, hm, rfl⟩
      have ha := ea_eq h hm
      obtain ⟨p, r⟩ := h.mr.ld X' ha o (by decide)
      have q : ∀ j, j < 16 → s.m (s.ea a + j) = byte (v.mem.readW (v.ea m) 128) j := fun j hj => by
        rw [r j hj, ← read_byte v.mem _ hj]; simp only [Mem.readW, BitVec.setWidth_eq, byte]
      refine ⟨_, by simp only [vexec, exec, State.load128, p, ite_true]; rfl, h.sety l d fun j hj => ⟨?_, ?_⟩⟩
      · rw [Nat.mod_eq_of_lt hj]; exact q j hj
      · rw [show (16 + j) % 16 = j by omega]; exact q j hj
    · cases t
  | vadd d n m =>
    simp only [trans] at t; split at t
    · next l =>
      cases t
      refine ⟨_, rfl, h.sety l d fun j hj => ?_⟩
      simp only [VBinOp.sse, XBinOp.eval, byte_ofBytes hj, h.x _ _ (show j < L.vec by omega), h.x _ _ (show 16 + j < L.vec by omega), vb_lo hj, vb_hi, and_self]
    · cases t
  | movrx d n =>
    simp only [trans] at t; split at t
    · next l =>
      untr ⟨q, hq, rfl⟩
      refine ⟨_, rfl, h.set hq ?_⟩
      exact (le_bits (v := v.xmm (xreg n)) (f := s.getx n) (w := 8) (a := 0) (k := 0) fun j hj => by rw [h.x n _ (by omega), Nat.zero_add, vb_lo (by omega)]; rfl).symm
    · cases t
  | movxr d n =>
    simp only [trans] at t; split at t
    · next l =>
      untr ⟨q, hq, rfl⟩
      refine ⟨_, rfl, h.setl (b := 0) l d fun j hj => ⟨?_, by rw [ite_eq_right (by omega)]⟩⟩
      rw [byte_two hj]; split
      · next c => exact byteOf_ext (h.g hq)
      · next c => simp
    · cases t
  | ldz d a =>
    simp only [trans] at t; split at t
    · next l =>
      untr ⟨m, hm, rfl⟩
      have ha := ea_eq h hm
      obtain ⟨p, r⟩ := h.mr.ld X' ha o (by decide)
      refine ⟨_, by simp only [vexec, exec, State.load128, p, ite_true, Option.map_some]; rfl, h.setl (b := 0) l d fun j hj => ⟨?_, by rw [ite_eq_right (by omega)]⟩⟩
      rw [ite_eq_left hj, r j hj, ← read_byte v.mem _ hj]; simp only [Mem.readW, BitVec.setWidth_eq, byte]
    · cases t
  | movd d n =>
    simp only [trans] at t; split at t
    · next l =>
      untr ⟨q, hq, rfl⟩
      refine ⟨_, rfl, h.setl l d fun j hj => ⟨?_, by rw [ite_eq_right (by omega)]⟩⟩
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
      cases t
      have e : s.getx n 0 = byte (v.lane (xreg n) 0) 0 := by rw [h.x n 0 (by omega), vb_lo (by omega)]
      exact ⟨_, rfl, h.sety l d fun j hj => by rw [byte_ofBytes hj]; exact ⟨e, e⟩⟩
    · cases t
  | high d n =>
    simp only [trans] at t; split at t
    · next l =>
      cases t
      refine ⟨_, rfl, h.setl (b := 0) l d fun j hj => ⟨?_, by rw [ite_eq_right (by omega)]⟩⟩
      rw [ite_eq_left hj, h.x n _ (by omega), vb_hi]; rfl
    · cases t
  | swap d n =>
    simp only [trans] at t; split at t
    · next l =>
      cases t
      refine ⟨_, rfl, h.setl (b := shufDwords (v.lane (xreg n) 1) 0x4e) l d fun j hj => ⟨?_, by rw [ite_eq_right (by omega)]⟩⟩
      have e := shuf_swap
      rw [ite_eq_left hj, e, byte_two hj, h.x n _ (by omega), vb_lo (by omega)]; split
      · next c => rw [show (j + 8) % 16 = 8 * 1 + j by omega]; exact (byte_q (by omega)).symm
      · next c => rw [show (j + 8) % 16 = j - 8 by omega]; exact ((byte_q (by omega)).trans (by rw [Nat.mul_zero, Nat.zero_add])).symm
    · cases t
  | mask d n =>
    simp only [trans] at t; split at t
    · next l =>
      untr ⟨q, hq, rfl⟩
      refine ⟨_, rfl, h.set hq ?_⟩
      exact (mask_eq (Nat.le_refl 32) fun i hi => by
        rw [h.x n i (by omega), show (vb v (xreg n) i) = (v.ymm (xreg n)).extractLsb' (8 * i) 8 from ?_]
        simp only [vb, State.ymm, byte]; split
        · next c => rw [BitVec.extractLsb'_append_eq_of_add_le (by omega)]
        · next c => rw [BitVec.extractLsb'_append_eq_of_le (by omega), show 8 * i - 128 = 8 * (i - 16) by omega]).1
    · cases t
  | vsr w k d n =>
    simp only [trans] at t; split at t
    · next c =>
      cases t
      obtain ⟨c1, rfl, c3⟩ := c
      refine ⟨_, rfl, h.sety c1 d fun j hj => ?_⟩
      have hx := h.x n
      rw [c1] at hx
      constructor
      · rw [Vb.half, byte_ofBytes hj, lanes, lane_w (a := v.lane (xreg n) 0) (k := j / 2) fun i hi => by rw [hx _ (by omega), vb_lo (by omega)], ← Nat.shiftRight_eq_div_pow, ← BitVec.toNat_ushiftRight]
        exact byteOf_ext rfl
      · rw [Vb.half, byte_ofBytes hj, lanes, show (16 + j) / 2 = 8 + j / 2 by omega, show (16 + j) % 2 = j % 2 by omega,
          lane_w (a := v.lane (xreg n) 1) (k := j / 2) fun i hi => by rw [hx _ (by omega), show 2 * (8 + j / 2) + i = 16 + (2 * (j / 2) + i) by omega, vb_hi], ← Nat.shiftRight_eq_div_pow, ← BitVec.toNat_ushiftRight]
        exact byteOf_ext rfl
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
    have x0 : ∀ x j, j < 16 → s.getx x j = byte (v.lane (xreg x) 0) j := fun x j hj => by rw [h.x x _ (by omega), vb_lo hj]
    have x1 : ∀ x j, j < 16 → s.getx x (16 + j) = byte (v.lane (xreg x) 1) j := fun x j hj => by rw [h.x x _ (by omega), vb_hi]
    have y0 : ∀ x j, j < 16 → s.getx x (0 + j) = byte (v.lane (xreg x) 0) j := fun x j hj => by rw [Nat.zero_add]; exact x0 x j hj
    split at t
    · next c =>
      obtain ⟨rfl, rfl⟩ := c
      cases t
      refine ⟨_, rfl, h.setl (b := (qword (v.lane (xreg n) 1) 1 + qword (v.lane (xreg m) 1) 1) ++ (qword (v.lane (xreg n) 1) 0 + qword (v.lane (xreg m) 1) 0)) l d fun j hj => ⟨?_, by rw [ite_eq_right (by omega)]⟩⟩
      have := addq_half (o := 0) rfl (y0 n) (y0 m) hj
      rw [Nat.zero_add] at this
      rw [ite_eq_left hj]; exact this
    split at t
    · next c =>
      obtain ⟨rfl, rfl⟩ := c
      cases t
      refine ⟨_, rfl, h.setl (b := qword (v.lane (xreg m) 1) 0 ++ qword (v.lane (xreg n) 1) 0) l d fun j hj => ⟨?_, by rw [ite_eq_right (by omega)]⟩⟩
      rw [ite_eq_left hj, Vop.op]; refine Eq.trans ?_ (byte_two hj).symm
      dsimp only; split
      · next c => rw [x0 n j hj, byte_q c, Nat.mul_zero, Nat.zero_add]
      · next c => rw [x0 m (j - 8) (by omega), byte_q (by omega), Nat.mul_zero, Nat.zero_add]
    split at t
    · subst_vars
      have fin : ∀ {a b : BitVec 128}, (∀ j, j < 16 → p.op (s.getx n) (s.getx m) j = byte a j ∧ p.op (s.getx n) (s.getx m) (16 + j) = byte b j) →
          Rel W L P v0 (v.setV .l256 (xreg d) a b) (next W s (.vop p 32 d n m)) := fun e =>
        h.sety l d fun j hj => by rw [ite_eq_left (by omega), ite_eq_left (by omega)]; exact e j hj
      cases p <;> first | (cases t; done) | skip
      all_goals (cases t; refine ⟨_, rfl, fin fun j hj => ?_⟩)
      · simp only [Vop.op, x0 _ _ hj, x1 _ _ hj, VBinOp.sse, XBinOp.eval, byte, BitVec.extractLsb'_and, and_self]
      · simp only [Vop.op, x0 _ _ hj, x1 _ _ hj, VBinOp.sse, XBinOp.eval, byte, BitVec.extractLsb'_xor, and_self]
      · refine ⟨?_, ?_⟩ <;> rw [Vb.half, byte_ofBytes hj, Vop.op]
        · dsimp only; rw [x0 _ _ hj, x0 _ _ hj]
        · dsimp only; rw [x1 _ _ hj, x1 _ _ hj]
      · simp only [Vop.op, x0 _ _ hj, x1 _ _ hj, Vb.half, byte_ofBytes hj, and_self]
      · simp only [Vop.op, x0 _ _ hj, x1 _ _ hj, Vb.half, byte_ofBytes hj, and_self]
      · have := addq_half (o := 0) rfl (y0 n) (y0 m) hj
        rw [Nat.zero_add] at this
        exact ⟨this, addq_half rfl (x1 n) (x1 m) hj⟩
      · have := sad_half (o := 0) rfl (y0 n) (y0 m) hj
        rw [Nat.zero_add] at this
        exact ⟨this, sad_half rfl (x1 n) (x1 m) hj⟩
      · refine ⟨by dsimp only [Vop.op]; rw [ite_eq_left hj]; exact x0 n j hj, ?_⟩
        dsimp only [Vop.op]; rw [ite_eq_right (by omega), Nat.add_sub_cancel_left]; exact x0 m j hj
    · cases t
  | shuf d t' i =>
    simp only [trans] at t; split at t
    · next l =>
      cases t
      refine ⟨_, rfl, h.sety l d fun j hj => ?_⟩
      have lt : ∀ c : BitVec 8, (c.extractLsb' 0 4).toNat = c.toNat % 16 := fun c => by simp
      simp only [VBinOp.sse, XBinOp.eval, byte_ofBytes hj, h.x _ _ (show j < L.vec by omega), h.x _ _ (show 16 + j < L.vec by omega), vb_lo hj, vb_hi, msb8, lt]
      have h1 := fun c : BitVec 8 => h.x t' (j / 16 * 16 + c.toNat % 16) (by omega)
      have h2 := fun c : BitVec 8 => h.x t' ((16 + j) / 16 * 16 + c.toNat % 16) (by omega)
      have k1 := fun c : BitVec 8 => vb_lo (v := v) (x := xreg t') (j := c.toNat % 16) (by omega)
      have k2 := fun c : BitVec 8 => vb_hi (v := v) (x := xreg t') (j := c.toNat % 16)
      simp only [show j / 16 = 0 by omega, show (16 + j) / 16 = 1 by omega, Nat.zero_mul, Nat.zero_add, Nat.one_mul] at *
      simp only [h1, h2, k1, k2]
      constructor <;> (try split) <;> (try split) <;> first | rfl | omega | simp_all
    · cases t
  | blend d m a b =>
    simp only [trans] at t; split at t
    · next l =>
      cases t
      refine ⟨_, rfl, h.sety l d fun j hj => ?_⟩
      simp only [blendvBytes, byte_ofBytes hj, h.x _ _ (show j < L.vec by omega), h.x _ _ (show 16 + j < L.vec by omega), vb_lo hj, vb_hi, msb8]
      constructor <;> (try split) <;> (try split) <;> first | rfl | omega | simp_all
    · cases t
  | vzero =>
    cases t
    have vz : ∀ x j, vb { v with ymmHi := fun _ => 0, zmmHi := fun _ => 0 } x j = if j < 16 then vb v x j else 0 := by
      intro x j; simp only [vb]; split
      · rfl
      · simp [byte]
    have hx := h.x
    refine ⟨_, rfl, ⟨fun {r q} hr => (h.g hr).trans (by cases r <;> rfl), fun x j hj => ?_, h.mr.slots fun k _ => by cases slotR k <;> rfl,
      h.zf, h.cf, h.lf, h.sp, h.k, h.sy⟩⟩
    refine Eq.trans ?_ (vz _ _).symm
    rw [← hx x j hj]; cases x <;> rfl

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
  g := fun n => sl (5 + n)
  v := fun n => vb v (xreg (.v n))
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

/-- **A run of the proof's machine is one of Verified Garbage's.** Both start with what `X` and `mr` say of the memory. -/
theorem run_vg {Lab : Type} {code : Lab → List (Ln Lab)} (all : Whole L code) {l : Lab} {Q : St → Prop} {v : State} {rt : Nat} {sl : Nat → Nat}
    (hL : L.slots ≤ 11) (hP : (v.gpr .rsp).toNat + L.sp = P) (X : Fixed W L P v.rd v.wr) (mr : MRel W L P v.mem (flat v.mem) rt sl)
    (gl : ∀ k n, L.sym k = some n → (v.syms n).toNat = W.glob k)
    (r : Run code W Q (code l) (absSt v rt sl)) :
    VRun vexec eval (vcode L code) (fun t => ∃ u sl, Q u ∧ MRel W L P t.mem u.m u.rt sl ∧ t.gpr .rsp = v.gpr .rsp) (vcode L code l) v := by
  have h : Rel W L P v v (absSt v rt sl) :=
    ⟨fun {r q} hr => by cases r <;> cases hr <;> rfl, fun x j _ => by cases x <;> rfl,
      mr.slots fun k hk => by obtain h | h | h | h | h | h | h | h | h | h | h : k = 0 ∨ k = 1 ∨ k = 2 ∨ k = 3 ∨ k = 4 ∨ k = 5 ∨ k = 6 ∨ k = 7 ∨ k = 8 ∨ k = 9 ∨ k = 10 := by omega
                              all_goals subst h; rfl,
      fun _ q => q, fun _ q => q, fun _ q => (by cases q), hP, ⟨rfl, rfl, rfl⟩, rfl⟩
  exact (Run.link (R := Rel W L P v) (fun h o t => by
      obtain ⟨j, t', rfl⟩ := Option.map_eq_some_iff.mp t
      obtain ⟨v', e, r⟩ := sim X gl h hL o t'
      exact ⟨v', by simp only [many, e, Option.bind_some], r⟩) (fun h e t => csim h e t) all r h (all _)).mono
    fun t ⟨u, q, g⟩ => ⟨u, _, q, g.mr, g.k.2.2⟩
end Minlz.AMD64
