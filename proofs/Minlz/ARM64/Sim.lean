import Minlz.ARM64.Vg
import Minlz.LinkBits
/-! Each step of the proof's machine is one or several of Verified Garbage's arm64 machine, so that a run of the one is a run of the
other: `run_vg`, at the end. -/
set_option linter.unusedSimpArgs false
namespace Minlz.ARM64
open Minlz.Asm
open VG hiding Byte
open VG.AArch64 hiding Cond eval

/-- What the slots hold: two of the registers of the proof's machine, and what they held at the start. -/
def sls (L : Lay) (P : Nat) (v0 : State) (s : St) (k : Nat) : Nat :=
  if k = 0 then s.bp else if k = L.slots - 1 then s.g 5 else (v0.mem.read (BitVec.ofNat 64 (P - L.low + 8 * k)) 8).toNat
/-- `s` describes the machine `v`, which began as `v0`. Go's arguments are at `P`. -/
structure Rel (W : World) (L : Lay) (P : Nat) (v0 v : State) (s : St) : Prop where
  g : ∀ {r q}, reg r = some q → (v.gpr q).toNat = s.get r
  x : ∀ x j, j < 16 → s.getx x j = (v.v (xreg x)).extractLsb' (8 * j) 8
  mr : MRel W L P v.mem s.m s.rt (sls L P v0 s)
  zf : ∀ b, s.zf = some b → v.zf = b
  cf : ∀ b, s.cf = some b → v.c = !b
  lf : ∀ b, s.lf = some b → (v.nf != v.vf) = b
  sp : v.sp.toNat + L.sp = P
  k : v.rd = v0.rd ∧ v.wr = v0.wr ∧ v.sp = v0.sp ∧ ∀ q, (∀ r, reg r ≠ some q) → q ≠ tmp → v.gpr q = v0.gpr q
  sy : v.syms = v0.syms

variable {W : World} {L : Lay} {P : Nat} {v0 v : State} {s : St}

def un : Reg → R
  | .x0 => .ax | .x1 => .cx | .x2 => .dx | .x3 => .bx | .x5 => .si | .x6 => .di | .x7 => .r8 | .x8 => .r9 | .x9 => .r10 | .x10 => .r11 | .x11 => .r12
  | .x12 => .r13 | .x13 => .r14 | .x14 => .r15 | .x15 => .t1 | .x16 => .t2 | .x21 => .f0 | .x22 => .f1 | .x19 => .f2 | .x20 => .f3 | .x23 => .f4
  | .x4 => .g 0 | .x24 => .g 1 | .x25 => .g 2 | .x26 => .g 3 | .x17 => .g 4 | _ => .bp
/-- Which registers the model has. -/
theorem un_reg {a : R} {q : Reg} (h : reg a = some q) : un q = a ∧ q ≠ tmp ∧ q ≠ .x28 ∧ q ≠ .x29 ∧ q ≠ .x30 := by
  cases a
  case g n => revert n; have : ∀ n : Fin 8, ∀ q, reg (.g n) = some q → un q = .g n ∧ q ≠ tmp ∧ q ≠ .x28 ∧ q ≠ .x29 ∧ q ≠ .x30 := by
                intro n q; cases q <;> revert n <;> decide
              intro n h; exact this n q h
  all_goals cases h <;> decide
theorem reg_inj {a b : R} {p q : Reg} (h : reg a = some p) (h' : reg b = some q) : p = q ↔ a = b := by
  refine ⟨fun e => ?_, fun e => by subst e; exact Option.some.inj (h.symm.trans h')⟩
  subst e; rw [← (un_reg h).1, (un_reg h').1]
def unx : VReg → X
  | .v0 => .x0 | .v1 => .x1 | .v2 => .x2 | .v3 => .x3 | .v4 => .x4 | .v5 => .x5 | .v6 => .v 0 | .v7 => .v 1 | .v16 => .v 2 | .v17 => .v 3
  | .v18 => .v 4 | .v19 => .v 5 | .v20 => .v 6 | .v27 => .v 7 | .v29 => .v 8 | .v30 => .v 9 | _ => .x0
theorem unx_xreg (a : X) : unx (xreg a) = a := by cases a <;> first | rfl | (rename_i n; revert n; decide)
theorem xreg_inj {a b : X} : xreg a = xreg b ↔ a = b := ⟨fun h => by rw [← unx_xreg a, h, unx_xreg], fun h => by rw [h]⟩
theorem succ_xreg {a b : X} (h : succ a = some b) : (xreg a).succ = xreg b := by
  cases a
  case v n => revert n; have : ∀ n : Fin 10, ∀ b, succ (.v n) = some b → n = 0 ∧ b = .v 1 := by
                intro n b h; match n, h with | 0, h => cases h; exact ⟨rfl, rfl⟩
              intro n h; obtain ⟨rfl, rfl⟩ := this n b h; rfl
  all_goals cases h; rfl
theorem reg_tmp {a : R} {q : Reg} (h : reg a = some q) : ¬ q = tmp := (un_reg h).2.1
/-- The assembler's own register says nothing. -/
theorem Rel.tmp (h : Rel W L P v0 v s) {z : Size} {w : BitVec z.bits} : Rel W L P v0 (v.write z tmp w) s :=
  ⟨fun {r q} hr => by simp only [State.write, reg_tmp hr, ite_false]; exact h.g hr, h.x, h.mr, h.zf, h.cf, h.lf, h.sp, ⟨h.k.1, h.k.2.1, h.k.2.2.1,
    fun q hq ht => by simp only [State.write, ht, ite_false]; exact h.k.2.2.2 q hq ht⟩, h.sy⟩
/-- A result in a register, of 32 or 64 bits. -/
theorem Rel.set (h : Rel W L P v0 v s) {d : R} {q : Reg} (hd : reg d = some q) {z : Size} {w : BitVec z.bits} {n : Nat} (e : w.toNat = n) :
    Rel W L P v0 (v.write z q w) (s.set d n) := by
  have c : (∀ x, (s.set d n).getx x = s.getx x) ∧ (s.set d n).m = s.m ∧ (s.set d n).rt = s.rt ∧ (s.set d n).zf = s.zf ∧ (s.set d n).cf = s.cf ∧ (s.set d n).lf = s.lf := by
    cases d <;> exact ⟨fun x => by cases x <;> rfl, rfl, rfl, rfl, rfl, rfl⟩
  obtain ⟨c0, c1, c2, c3, c4, c5⟩ := c
  have c6 : sls L P v0 (s.set d n) = sls L P v0 s := by
    have e1 : (s.set d n).bp = s.bp := by cases d <;> first | rfl | cases hd
    have e2 : (s.set d n).g 5 = s.g 5 := by
      cases d
      case g m => exact ite_eq_right fun e => by subst e; cases hd
      all_goals rfl
    funext k; unfold sls; rw [e1, e2]
  refine ⟨fun {r p} hr => ?_, fun x j hj => c0 x ▸ h.x x j hj, by rw [c1, c2, c6]; exact h.mr, c3 ▸ h.zf, c4 ▸ h.cf, c5 ▸ h.lf, h.sp,
    ⟨h.k.1, h.k.2.1, h.k.2.2.1, fun p hp hq => ?_⟩, h.sy⟩
  · rw [get_set]; simp only [State.write, reg_inj hr hd]; split
    · have := w.isLt
      rw [BitVec.toNat_setWidth, e, Nat.mod_eq_of_lt]
      cases z <;> simp only [Size.bits] at this <;> omega
    · exact h.g hr
  · have : ¬ p = q := fun e => hp d (e ▸ hd)
    simp only [State.write, this, ite_false]; exact h.k.2.2.2 p hp hq

theorem Rel.fls (h : Rel W L P v0 v s) {z c l : Option Bool} {n z' c' o : Bool} (hz : ∀ b, z = some b → z' = b)
    (hc : ∀ b, c = some b → c' = !b) (hl : ∀ b, l = some b → (n != o) = b) : Rel W L P v0 { v with c := c', nf := n, zf := z', vf := o } (s.fl z c l) :=
  ⟨fun {r q} hr => (h.g hr).trans (by cases r <;> rfl), fun x j hj => Eq.trans (by cases x <;> rfl) (h.x x j hj), h.mr, hz, hc, hl, h.sp, h.k, h.sy⟩
theorem Rel.fl (h : Rel W L P v0 v s) {z c : Option Bool} {n z' c' o : Bool} (hz : ∀ b, z = some b → z' = b)
    (hc : ∀ b, c = some b → c' = !b) : Rel W L P v0 { v with c := c', nf := n, zf := z', vf := o } (s.fl z c) := h.fls hz hc fun _ q => by cases q
theorem no {p : Bool → Prop} : ∀ b, none = some b → p b := fun _ q => by cases q
theorem yes {a b : Bool} (h : b = a) : ∀ c, some a = some c → b = c := fun _ e => h.trans (Option.some.inj e)
theorem yes' {a b : Bool} (h : b = !a) : ∀ c, some a = some c → b = !c := fun _ e => h.trans (by rw [Option.some.inj e])
/-- Flags left undefined say nothing. -/
theorem Rel.nofl (h : Rel W L P v0 v s) : Rel W L P v0 v (s.fl none none) := h.fl no no

theorem Rel.setx (h : Rel W L P v0 v s) (d : X) {w : BitVec 128} {f : Nat → Asm.Byte} (e : ∀ j, j < 16 → f j = w.extractLsb' (8 * j) 8) :
    Rel W L P v0 (v.setV (xreg d) w) (s.setx d f) := by
  have c : (∀ r, (s.setx d f).get r = s.get r) ∧ (s.setx d f).m = s.m ∧ (s.setx d f).rt = s.rt ∧ (s.setx d f).zf = s.zf ∧ (s.setx d f).cf = s.cf ∧ (s.setx d f).lf = s.lf ∧ sls L P v0 (s.setx d f) = sls L P v0 s := by
    cases d <;> exact ⟨fun r => by cases r <;> rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩
  obtain ⟨c0, c1, c2, c3, c4, c5, c6⟩ := c
  refine ⟨fun {r q} hr => (h.g hr).trans (c0 r).symm, fun x j hj => ?_, by rw [c1, c2, c6]; exact h.mr, c3 ▸ h.zf, c4 ▸ h.cf, c5 ▸ h.lf, h.sp, h.k, h.sy⟩
  rw [getx_setx]; simp only [State.setV, xreg_inj]; split
  · exact e j hj
  · exact h.x x j hj

theorem Rel.mem (h : Rel W L P v0 v s) {mem : Mem} {m : Nat → Asm.Byte} {rt : Nat} (mr : MRel W L P mem m rt (sls L P v0 s)) :
    Rel W L P v0 { v with mem := mem } { s with m := m, rt := rt } :=
  ⟨fun {r q} hr => (h.g hr).trans (by cases r <;> rfl), fun x j hj => Eq.trans (by cases x <;> rfl) (h.x x j hj), mr, h.zf, h.cf, h.lf, h.sp, h.k, h.sy⟩

/-- The two slots that the machine names. -/
theorem slot_eq {a : R} {k : Nat} (h : slot L a = some k) (hL : 2 ≤ L.slots) : sls L P v0 s k = s.get a ∧ k < L.slots ∧ reg a = none := by
  cases a
  case bp => cases h; exact ⟨by simp [sls], by omega, rfl⟩
  case g n =>
    revert h; revert n
    have : ∀ n : Fin 8, n ≠ 5 → slot L (.g n) = none := fun n hn => by
      match n, hn with | 0, _ => rfl | 1, _ => rfl | 2, _ => rfl | 3, _ => rfl | 4, _ => rfl | 5, h => exact absurd rfl h | 6, _ => rfl | 7, _ => rfl
    intro n h
    by_cases e : n = 5
    · subst e; cases h
      exact ⟨by unfold sls; rw [ite_eq_right (by omega), ite_eq_left rfl], by omega, rfl⟩
    · rw [this n e] at h; cases h
  all_goals cases h
/-- A store to a slot. -/
theorem Rel.slt (h : Rel W L P v0 v s) (X : Fixed W L P v.rd v.wr) (hL : 2 ≤ L.slots) {d : R} {k : Nat} (hd : slot L d = some k) {w : BitVec 64} {n : Nat}
    (e : w.toNat = n) {a : Addr} (ha : a.toNat = P - L.low + 8 * k) :
    InRegions v.wr a 8 ∧ Rel W L P v0 { v with mem := v.mem.write a 8 w } (s.set d n) := by
  obtain ⟨_, k1, dn⟩ := slot_eq (s := s) (P := P) (v0 := v0) hd hL
  obtain ⟨p, r⟩ := h.mr.sst X k1 ha w
  have c : (∀ x, (s.set d n).getx x = s.getx x) ∧ (s.set d n).m = s.m ∧ (s.set d n).rt = s.rt ∧ (s.set d n).zf = s.zf ∧ (s.set d n).cf = s.cf ∧ (s.set d n).lf = s.lf := by
    cases d <;> exact ⟨fun x => by cases x <;> rfl, rfl, rfl, rfl, rfl, rfl⟩
  obtain ⟨c0, c1, c2, c3, c4, c5⟩ := c
  refine ⟨p, ⟨fun {r q} hr => ?_, fun x j hj => c0 x ▸ h.x x j hj, ?_, c3 ▸ h.zf, c4 ▸ h.cf, c5 ▸ h.lf, h.sp, h.k, h.sy⟩⟩
  · rw [get_set, ite_eq_right (fun q => by subst q; rw [dn] at hr; cases hr)]; exact h.g hr
  · rw [c1, c2]
    refine r.slots fun j hj => ?_
    rw [e]
    have g5 : ∀ m : Fin 8, slot L (.g m) = some k → m = 5 := fun m hm => by
      match m, hm with | 0, h => cases h | 1, h => cases h | 2, h => cases h | 3, h => cases h | 4, h => cases h | 5, _ => rfl | 6, h => cases h | 7, h => cases h
    cases d
    case bp => cases hd; simp only [sls]; by_cases c : j = 0 <;> simp only [c, ite_true, ite_false]
    case g =>
      obtain rfl := g5 _ hd; cases hd
      simp only [sls, ite_true]
      by_cases c : j = L.slots - 1
      · rw [ite_eq_left c, ite_eq_right (by omega), ite_eq_left c]
      · rw [ite_eq_right c]; by_cases c' : j = 0 <;> simp only [c, c', ite_true, ite_false]
    all_goals cases hd
/-- Where a slot is. -/
theorem slot_at (h : Rel W L P v0 v s) (X : Fixed W L P v0.rd v0.wr) (hL : 2 ≤ L.slots) {k : Nat} (hk : k < L.slots) (hb : L.base % 8 = 0) :
    (v.sp + BitVec.ofNat 64 (L.base + 8 * k)).toNat = P - L.low + 8 * k ∧ (L.base + 8 * k) % 8 = 0 ∧ L.base + 8 * k < 32768 := by
  have l := X.lay; have := l.slots; have := l.sp; have lo : L.low = L.sp - L.base := ite_eq_right (by omega); have := h.sp; have := X.top
  refine ⟨?_, by omega, by omega⟩
  rw [BitVec.toNat_add, BitVec.toNat_ofNat, lo]; omega

/-! ### Addresses -/
/-- The address that `Acc` names from the register `b`. -/
def Acc.at (v : State) (b : Reg) : Acc → Addr
  | .u o => v.gpr b + BitVec.ofNat 64 o | .s i => v.gpr b + i.signExtend 64 | .r m k => v.gpr b + v.gpr m <<< k
theorem sx9 {d n : Nat} (hd : d < 256) (hn : n ≤ 256) : (BitVec.ofInt 9 ((d : Int) - n)).signExtend 64 = BitVec.ofInt 64 ((d : Int) - n) := by
  apply BitVec.eq_of_toInt_eq
  rw [BitVec.toInt_signExtend_of_le (by decide), BitVec.toInt_ofInt, BitVec.toInt_ofInt,
    Int.bmod_eq_of_le (by omega) (by omega), Int.bmod_eq_of_le (by omega) (by omega)]
theorem acc_eq (h : Rel W L P v0 v s) {a : Adr} {k : Nat} {b : Reg} {c : Acc} (hb : reg a.b = some b) (e : acc k a = some c) :
    (c.at v b).toNat = s.ea a ∧ ∀ o, c = .u o → addr v k b o = some (c.at v b) := by
  obtain ⟨b', x, d, n, z⟩ := a
  have g := h.g hb
  cases x with
  | some x =>
    simp only [acc] at e; split at e
    · next q =>
      obtain ⟨rfl, rfl⟩ := q
      simp only [Option.map_eq_some_iff] at e; obtain ⟨m, hm, rfl⟩ := e
      refine ⟨?_, fun o q => by cases q⟩
      have := h.g hm
      simp only [Acc.at, St.ea, St.idx, BitVec.toNat_add, BitVec.toNat_shiftLeft, Nat.shiftLeft_eq, g, this]
      cases z <;> simp only [Sc.log, Asm.Sc.mul] <;> omega
    · cases e
  | none =>
    simp only [acc] at e; split at e
    · next q =>
      obtain ⟨rfl, q⟩ := q
      cases e
      refine ⟨?_, fun o e => ?_⟩
      · simp only [Acc.at, St.ea, St.idx, BitVec.toNat_add, BitVec.toNat_ofNat, g]; cases z <;> simp only [Asm.Sc.mul] <;> omega
      · cases e; simp only [addr, Acc.at]; rw [ite_eq_left q]
    · split at e
      · next q =>
        cases e
        refine ⟨?_, fun o q => by cases q⟩
        simp only [Acc.at, sx9 q.1 q.2, St.ea, St.idx, BitVec.toNat_add, BitVec.toNat_ofInt, g]; cases z <;> simp only [Asm.Sc.mul] <;> omega
      · cases e

/-! ### Numbers -/
theorem rx (v : State) (r : Reg) : v.read .x r = v.gpr r := by simp only [State.read, Size.bits, BitVec.setWidth_eq]
/-- A register read with the size of the instruction. -/
theorem gz (h : Rel W L P v0 v s) (z : Sz) {r : R} {q : Reg} (hr : reg r = some q) : (v.read (size z) q).toNat = z.opd (s.get r) := by
  cases z <;> simp only [State.read, size, Size.bits, Sz.opd, BitVec.toNat_setWidth, h.g hr]
  have := (v.gpr q).isLt; rw [h.g hr] at this; exact Nat.mod_eq_of_lt this
theorem of_lt {w n : Nat} (hn : n < 4096) (hw : 32 ≤ w) : (BitVec.ofNat w n).toNat = n := by
  rw [BitVec.toNat_ofNat]; have := Nat.pow_le_pow_right (show 0 < 2 by decide) hw; exact Nat.mod_eq_of_lt (by omega)
theorem dec_zero {w : Nat} (r : BitVec w) : decide (r = 0) = decide (r.toNat = 0) := by
  congr 1; exact propext ⟨fun h => by rw [h]; simp, fun h => BitVec.eq_of_toNat_eq (by simpa using h)⟩
/-- The flags of `a - b`. -/
theorem sub_fl {z : Size} {a b : BitVec z.bits} : decide (a + ~~~b + BitVec.ofNat z.bits true.toNat = 0) = decide (a.toNat = b.toNat) ∧
    decide (2 ^ z.bits ≤ a.toNat + (~~~b).toNat + true.toNat) = !decide (a.toNat < b.toNat) ∧ a + ~~~b + BitVec.ofNat z.bits true.toNat = a - b := by
  have e : a + ~~~b + BitVec.ofNat z.bits true.toNat = a - b := by
    rw [BitVec.sub_eq_add_neg, BitVec.neg_eq_not_add, BitVec.add_assoc]; rfl
  have h1 := a.isLt; have h2 := b.isLt
  refine ⟨?_, ?_, e⟩
  · rw [e, dec_zero, BitVec.toNat_sub]; congr 1; apply propext; cases z <;> simp only [Size.bits] at * <;> omega
  · rw [BitVec.toNat_not, ← decide_not]; congr 1; apply propext; simp only [Bool.toNat_true]; omega
theorem sub_toNat {a b : BitVec 64} : (a - b).toNat = (((a.toNat : Int) - b.toNat) % W64).toNat := by
  rw [BitVec.toNat_sub]; have := a.isLt; have := b.isLt; omega
theorem cmp_rel (h : Rel W L P v0 v s) {z : Size} {a b : BitVec z.bits} {x y : Nat} (ha : a.toNat = x) (hb : b.toNat = y) :
    Rel W L P v0 (v.flagsAdd a (~~~b) true) (s.fl (some (decide (x = y))) (some (decide (x < y)))) := by
  subst ha hb; exact h.fl (yes sub_fl.1) (yes' sub_fl.2.1)
/-- The signed conditions after a compare of 32 bits. -/
theorem slt_eq (a b : BitVec 32) : ((a + ~~~b + BitVec.ofNat 32 true.toNat).msb !=
      decide ((a + ~~~b + BitVec.ofNat 32 true.toNat).toInt ≠ a.toInt + (~~~b).toInt + true.toNat)) =
    decide ((a.toNat + 2147483648) % W32 < (b.toNat + 2147483648) % W32) := by
  have h1 := a.isLt; have h2 := b.isLt
  have e : (a + ~~~b + BitVec.ofNat 32 true.toNat).toNat = (2 ^ 32 - b.toNat + a.toNat) % 2 ^ 32 := by
    rw [(sub_fl (z := .w)).2.2, BitVec.toNat_sub]
  have i : ∀ x : BitVec 32, (x.toNat < 2147483648 ∧ x.toInt = x.toNat) ∨ (2147483648 ≤ x.toNat ∧ x.toInt = (x.toNat : Int) - 4294967296) := by
    intro x; rw [BitVec.toInt_eq_toNat_cond]; split <;> omega
  have i1 := i a; have i2 := i (~~~b); have i3 := i (a + ~~~b + BitVec.ofNat 32 true.toNat)
  rw [BitVec.toNat_not] at i2; rw [e] at i3
  rw [BitVec.msb_eq_decide, e]
  generalize (a + ~~~b + BitVec.ofNat 32 true.toNat).toInt = u at *
  generalize a.toInt = x at *; generalize (~~~b).toInt = y at *
  have m : ∀ x : Nat, x < 4294967296 → (x < 2147483648 ∧ (x + 2147483648) % W32 = x + 2147483648) ∨
      (2147483648 ≤ x ∧ (x + 2147483648) % W32 = x - 2147483648) := by omega
  have m1 := m _ h1; have m2 := m _ h2
  have m3 : (b.toNat ≤ a.toNat ∧ (2 ^ 32 - b.toNat + a.toNat) % 2 ^ 32 = a.toNat - b.toNat) ∨
    (a.toNat < b.toNat ∧ (2 ^ 32 - b.toNat + a.toNat) % 2 ^ 32 = 4294967296 - b.toNat + a.toNat) := by omega
  generalize (2 ^ 32 - b.toNat + a.toNat) % 2 ^ 32 = z at *
  generalize (a.toNat + 2147483648) % W32 = z1 at *; generalize (b.toNat + 2147483648) % W32 = z2 at *
  simp only [Bool.toNat_true, ne_eq, decide_not]
  by_cases p : 2 ^ (32 - 1) ≤ z <;> by_cases q : u = x + y + (1 : Nat) <;>
    by_cases r : z1 < z2 <;> simp only [p, q, r, decide_true, decide_false] <;>
    first | rfl | (exfalso; omega)
theorem cmp_rel32 (h : Rel W L P v0 v s) {a b : BitVec 32} {x y : Nat} (ha : a.toNat = x % W32) (hb : b.toNat = y % W32) :
    Rel W L P v0 (v.flagsAdd a (~~~b) true) (s.fl (some (decide (x % W32 = y % W32))) (some (decide (x % W32 < y % W32))) (Sz.slt .d x y)) := by
  have f := sub_fl (z := .w) (a := a) (b := b)
  rw [ha, hb] at f
  refine h.fls (yes f.1) (yes' (by rw [ha]; exact f.2.1)) fun c hc => (slt_eq _ _).trans (Eq.trans ?_ (Option.some.inj hc))
  rw [ha, hb]; exact decide_eq_decide.mpr (by omega)
/-- The same of 64 bits. -/
theorem slt_eq64 (a b : BitVec 64) : ((a + ~~~b + BitVec.ofNat 64 true.toNat).msb !=
      decide ((a + ~~~b + BitVec.ofNat 64 true.toNat).toInt ≠ a.toInt + (~~~b).toInt + true.toNat)) =
    decide ((a.toNat + 9223372036854775808) % W64 < (b.toNat + 9223372036854775808) % W64) := by
  have h1 := a.isLt; have h2 := b.isLt
  have e : (a + ~~~b + BitVec.ofNat 64 true.toNat).toNat = (2 ^ 64 - b.toNat + a.toNat) % 2 ^ 64 := by
    rw [(sub_fl (z := .x)).2.2, BitVec.toNat_sub]
  have i : ∀ x : BitVec 64, (x.toNat < 9223372036854775808 ∧ x.toInt = x.toNat) ∨ (9223372036854775808 ≤ x.toNat ∧ x.toInt = (x.toNat : Int) - 18446744073709551616) := by
    intro x; rw [BitVec.toInt_eq_toNat_cond]; split <;> omega
  have i1 := i a; have i2 := i (~~~b); have i3 := i (a + ~~~b + BitVec.ofNat 64 true.toNat)
  rw [BitVec.toNat_not] at i2; rw [e] at i3
  rw [BitVec.msb_eq_decide, e]
  generalize (a + ~~~b + BitVec.ofNat 64 true.toNat).toInt = u at *
  generalize a.toInt = x at *; generalize (~~~b).toInt = y at *
  have m : ∀ x : Nat, x < 18446744073709551616 → (x < 9223372036854775808 ∧ (x + 9223372036854775808) % W64 = x + 9223372036854775808) ∨
      (9223372036854775808 ≤ x ∧ (x + 9223372036854775808) % W64 = x - 9223372036854775808) := by omega
  have m1 := m _ h1; have m2 := m _ h2
  have m3 : (b.toNat ≤ a.toNat ∧ (2 ^ 64 - b.toNat + a.toNat) % 2 ^ 64 = a.toNat - b.toNat) ∨
    (a.toNat < b.toNat ∧ (2 ^ 64 - b.toNat + a.toNat) % 2 ^ 64 = 18446744073709551616 - b.toNat + a.toNat) := by omega
  generalize (2 ^ 64 - b.toNat + a.toNat) % 2 ^ 64 = z at *
  generalize (a.toNat + 9223372036854775808) % W64 = z1 at *; generalize (b.toNat + 9223372036854775808) % W64 = z2 at *
  simp only [Bool.toNat_true, ne_eq, decide_not]
  by_cases p : 2 ^ (64 - 1) ≤ z <;> by_cases q : u = x + y + (1 : Nat) <;>
    by_cases r : z1 < z2 <;> simp only [p, q, r, decide_true, decide_false] <;>
    first | rfl | (exfalso; omega)
/-- `CMN` of 1 sets the flags of a compare with -1. -/
theorem cmn_eq (v : State) (a : BitVec 64) : v.flagsAdd (w := 64) a (~~~(18446744073709551615#64)) true = v.flagsAdd (w := 64) a (BitVec.ofNat 64 1) false := by
  have e : a + ~~~(18446744073709551615#64) + BitVec.ofNat 64 true.toNat = a + BitVec.ofNat 64 1 + BitVec.ofNat 64 false.toNat := by
    simp only [Bool.toNat_true, Bool.toNat_false]; bv_omega
  simp only [State.flagsAdd, e]
  rw [show (~~~(18446744073709551615#64)).toNat = 0 from by decide, show (~~~(18446744073709551615#64)).toInt = 0 from by decide, show (BitVec.ofNat 64 1).toNat = 1 from by decide,
    show (BitVec.ofNat 64 1).toInt = 1 from by decide]
  simp
theorem cmp_rel64 (h : Rel W L P v0 v s) {a b : BitVec 64} {x y : Nat} (ha : a.toNat = x) (hb : b.toNat = y) :
    Rel W L P v0 (v.flagsAdd (w := 64) a (~~~b) true) (s.fl (some (decide (x = y))) (some (decide (x < y))) (Sz.slt .q x y)) := by
  subst ha hb
  exact h.fls (yes (sub_fl (z := .x)).1) (yes' (sub_fl (z := .x)).2.1) fun c hc => (slt_eq64 _ _).trans (Option.some.inj hc)
theorem subs_rel (h : Rel W L P v0 v s) {d : R} {q : Reg} (hd : reg d = some q) {a b : BitVec 64} {x y : Nat} (ha : a.toNat = x) (hb : b.toNat = y) :
    Rel W L P v0 (v.addWithCarry .x q a (~~~b) true)
      ((s.set d ((((x : Int) - y) % W64).toNat)).fl (some (decide (x = y))) (some (decide (x < y)))) := by
  subst ha hb
  exact (h.set hd (z := .x) ((congrArg BitVec.toNat (sub_fl (z := .x)).2.2).trans sub_toNat)).fl (yes (sub_fl (z := .x)).1) (yes' (sub_fl (z := .x)).2.1)
theorem sub_toNat32 {a b : BitVec 32} {x y : Nat} (ha : a.toNat = x % W32) (hb : b.toNat = y % W32) : (a - b).toNat = (((x : Int) - y) % W32).toNat := by
  rw [BitVec.toNat_sub, ha, hb]; omega
theorem subs_rel32 (h : Rel W L P v0 v s) {d : R} {q : Reg} (hd : reg d = some q) {a b : BitVec 32} {x y : Nat} (ha : a.toNat = x % W32)
    (hb : b.toNat = y % W32) : Rel W L P v0 (v.addWithCarry .w q a (~~~b) true)
      ((s.set d ((((x : Int) - y) % W32).toNat)).fl (some (decide (x % W32 = y % W32))) (some (decide (x % W32 < y % W32)))) := by
  have f := sub_fl (z := .w) (a := a) (b := b)
  rw [ha, hb] at f
  exact (h.set hd (z := .w) ((congrArg BitVec.toNat f.2.2).trans (sub_toNat32 ha hb))).fl (yes f.1) (yes' (by rw [ha]; exact f.2.1))
theorem andmask {w k : Nat} (hk : k < 32) (hw : 32 ≤ w) (a : BitVec w) : (a &&& BitVec.ofNat w (2 ^ k - 1)).toNat = a.toNat % 2 ^ k := by
  have := Nat.pow_le_pow_right (show 0 < 2 by decide) (show k ≤ w by omega)
  have := Nat.pow_pos (n := k) (show 0 < 2 by decide)
  rw [BitVec.toNat_and, BitVec.toNat_ofNat, Nat.mod_eq_of_lt (by omega), Nat.and_two_pow_sub_one_eq_mod]
theorem bm : ∀ k, k < 32 → 1 ≤ k → decodeBitMaskValid 1 0 (k - 1) = true ∧ decodeBitMask 1 0 (k - 1) = BitVec.ofNat 64 (2 ^ k - 1) := by
  decide +kernel
theorem bm32 : ∀ k, k < 32 → 1 ≤ k → decodeBitMaskValid 0 0 (k - 1) = true ∧ (decodeBitMask 0 0 (k - 1)).setWidth 32 = BitVec.ofNat 32 (2 ^ k - 1) := by
  decide +kernel
/-- How many bytes an access of a size is. -/
theorem msize_eq {w : Nat} {z : MemSize} (h : msize w = some z) : w = z.bytes ∧ z.bytes ≤ 8 := by
  unfold msize at h; split at h <;> cases h <;> exact ⟨rfl, by decide⟩
theorem mod32 {n k : Nat} (hk : k ≤ 32) : n % W32 % 2 ^ k = n % 2 ^ k := Nat.mod_mod_of_dvd _ (Nat.pow_dvd_pow 2 hk)

/-- A condition of the flags. -/
theorem flsim (h : Rel W L P v0 v s) {k : Asm.Cond} {c b} (e : holds s k = some b) (t : code k = some c) : c.holds v = b := by
  have hz := h.zf; have hc := h.cf
  cases k <;> cases t <;> simp only [holds, Option.map_eq_some_iff, Option.bind_eq_some_iff] at e
  · simp [CondCode.holds, hz _ e]
  · obtain ⟨z, e, rfl⟩ := e; simp [CondCode.holds, hz _ e]
  · simp [CondCode.holds, hc _ e]
  · obtain ⟨z, e, rfl⟩ := e; simp [CondCode.holds, hc _ e]
  · obtain ⟨c, e, z, e', rfl⟩ := e; simp [CondCode.holds, hc _ e, hz _ e']
  · obtain ⟨c, e, z, e', rfl⟩ := e; simp [CondCode.holds, hc _ e, hz _ e']
  · have l := h.lf _ e; subst l; rfl
  · obtain ⟨l, e, rfl⟩ := e; have l := h.lf _ e; subst l; simp only [CondCode.holds]; cases v.nf <;> cases v.vf <;> rfl
  · obtain ⟨l, e, z, e', rfl⟩ := e; have l := h.lf _ e; subst l; simp only [CondCode.holds, hz _ e']; cases v.nf <;> cases v.vf <;> cases z <;> rfl
  · obtain ⟨l, e, z, e', rfl⟩ := e; have l := h.lf _ e; subst l; simp only [CondCode.holds, hz _ e']; cases v.nf <;> cases v.vf <;> cases z <;> rfl
theorem csim (h : Rel W L P v0 v s) {k : Asm.Cond} {c b} (e : holds s k = some b) (t : ctrans k = some c) : eval c v = some b := by
  cases k
  case z r | nz r =>
    simp only [ctrans, Option.map_eq_some_iff] at t; simp only [holds, Option.some.injEq] at e
    obtain ⟨q, hq, rfl⟩ := t; subst e; simp only [eval, dec_zero, h.g hq]
  case odd | even =>
    simp only [ctrans, Option.map_eq_some_iff] at t; simp only [holds, Option.some.injEq] at e
    obtain ⟨q, hq, rfl⟩ := t; subst e; simp only [eval, BitVec.getLsbD, Nat.testBit_zero, h.g hq]; simp
  case bit b k r =>
    simp only [ctrans] at t; split at t
    · obtain ⟨q, hq, rfl⟩ := Option.map_eq_some_iff.mp t; simp only [holds, Option.some.injEq] at e
      subst e; simp only [eval, BitVec.getLsbD, Nat.testBit_eq_decide_div_mod_eq, h.g hq]
    · cases t
  all_goals
    simp only [ctrans, Option.map_eq_some_iff] at t
    obtain ⟨q, hq, rfl⟩ := t
    exact congrArg some (flsim h e hq)


theorem sub_region {rs : List Region} {a : Addr} (h : InRegions rs a 32) (l : a.toNat + 32 < 2 ^ 64) : InRegions rs a 16 ∧ InRegions rs (a + 16) 16 := by
  obtain ⟨r, h1, h2⟩ := h
  simp only [Region.Contains] at h2
  by_cases c : a.toNat < r.base.toNat
  · exact ⟨⟨r, h1, by simp only [Region.Contains]; omega⟩, ⟨r, h1, by simp only [Region.Contains]; bv_omega⟩⟩
  · exact ⟨⟨r, h1, by simp only [Region.Contains]; omega⟩, ⟨r, h1, by simp only [Region.Contains]; bv_omega⟩⟩
theorem Wr.half {n : Nat} (o : Wr W n 32) : Wr W n 16 ∧ Wr W (n + 16) 16 := by
  rcases o with o | o | ⟨a, b, c⟩
  · exact ⟨.inl (by omega), .inl (by omega)⟩
  · exact ⟨.inr (.inl (by omega)), .inr (.inl (by omega))⟩
  · exact ⟨.inr (.inr ⟨by omega, by omega, by omega⟩), .inr (.inr ⟨by omega, by omega, by omega⟩)⟩
/-- Two loads of 16 bytes. -/
theorem ld32 (h : Rel W L P v0 v s) (X : Fixed W L P v.rd v.wr) {a : Addr} {n : Nat} (e : a.toNat = n) (o : Rd W n 32) (l : n + 32 < 2 ^ 64) :
    v.load a 16 = some (v.mem.read a 16) ∧ v.load (a + 16) 16 = some (v.mem.read (a + 16) 16) ∧
    (∀ j, j < 16 → s.m (n + j) = (v.mem.read a 16).extractLsb' (8 * j) 8) ∧ ∀ j, j < 16 → s.m (n + 16 + j) = (v.mem.read (a + 16) 16).extractLsb' (8 * j) 8 := by
  obtain ⟨p, r⟩ := h.mr.ld X e o (by decide)
  obtain ⟨p1, p2⟩ := sub_region p (by omega)
  refine ⟨by simp only [State.load, p1, ite_true], by simp only [State.load, p2, ite_true], fun j hj => ?_, fun j hj => ?_⟩
  · rw [r j (by omega)]; exact (read_byte v.mem _ hj).symm
  · rw [Nat.add_assoc, r (16 + j) (by omega), BitVec.ofNat_add, ← BitVec.add_assoc]; exact (read_byte v.mem _ hj).symm
/-- Two stores of 16 bytes. -/
theorem st32 (h : Rel W L P v0 v s) (X : Fixed W L P v.rd v.wr) {a : Addr} {n : Nat} (e : a.toNat = n) (o : Wr W n 32) (l : n + 32 < 2 ^ 64) (x y : Asm.X) :
    ∃ v', (v.store a 16 (v.v (xreg x))).bind (fun v' => v'.store (a + 16) 16 (v.v (xreg y))) = some v' ∧
      v'.gpr = v.gpr ∧ Rel W L P v0 v' { s with m := put s.m n 32 fun j => if j < 16 then s.getx x j else s.getx y (j - 16) } := by
  obtain ⟨p1, r1⟩ := h.mr.st X e (w := 16) (Wr.half o).1 (by decide)
  have h1 := h.mem (r1 _ _ fun j hj => h.x x j hj)
  have X1 : Fixed W L P ({ v with mem := v.mem.write a 16 (v.v (xreg x)) } : State).rd ({ v with mem := v.mem.write a 16 (v.v (xreg x)) } : State).wr := X
  obtain ⟨p2, r2⟩ := h1.mr.st X1 (a := a + 16) (n := n + 16) (w := 16) (by bv_omega) (Wr.half o).2 (by decide)
  have h2 := h1.mem (r2 _ _ fun j hj => h.x y j hj)
  refine ⟨{ v with mem := (v.mem.write a 16 (v.v (xreg x))).write (a + 16) 16 (v.v (xreg y)) },
    by simp only [State.store, p1, ite_true, Option.bind_some, show InRegions v.wr (a + 16) 16 from p2], rfl, ?_⟩
  have q : put (put s.m n 16 (s.getx x)) (n + 16) 16 (s.getx y) = put s.m n 32 fun j => if j < 16 then s.getx x j else s.getx y (j - 16) := by
    funext i; simp only [put]
    by_cases c1 : n + 16 ≤ i ∧ i < n + 16 + 16
    · rw [ite_eq_left c1, ite_eq_left (by omega), ite_eq_right (by omega)]; first | rfl | (congr 1; omega)
    · rw [ite_eq_right c1]
      by_cases c2 : n ≤ i ∧ i < n + 16
      · rw [ite_eq_left c2, ite_eq_left (by omega), ite_eq_left (by omega)]
      · rw [ite_eq_right c2, ite_eq_right (by omega)]
  rw [← q]; exact h2
theorem byte_ofVBytes {f : Nat → BitVec 8} {j : Nat} (hj : j < 16) : (ofVBytes f).extractLsb' (8 * j) 8 = f j := by
  obtain h | h | h | h | h | h | h | h | h | h | h | h | h | h | h | h : j = 0 ∨ j = 1 ∨ j = 2 ∨ j = 3 ∨ j = 4 ∨ j = 5 ∨ j = 6 ∨ j = 7 ∨ j = 8 ∨
    j = 9 ∨ j = 10 ∨ j = 11 ∨ j = 12 ∨ j = 13 ∨ j = 14 ∨ j = 15 := by omega
  all_goals
    subst h
    simp only [ofVBytes]
    repeat rw [BitVec.extractLsb'_append_eq_of_le (by decide)]
    try rw [BitVec.extractLsb'_append_eq_of_add_le (by decide)]
    exact BitVec.extractLsb'_eq_self
/-- A byte of 8, widened to 16. -/
theorem wide8 {x : BitVec 64} {j : Nat} : (x.setWidth 128).extractLsb' (8 * j) 8 = if j < 8 then x.extractLsb' (8 * j) 8 else 0 := by
  apply BitVec.eq_of_getLsbD_eq; intro i hi
  split
  · simp only [BitVec.getLsbD_extractLsb', hi, BitVec.getLsbD_setWidth, show 8 * j + i < 128 by omega, decide_true, Bool.true_and]
  · simp only [BitVec.getLsbD_extractLsb', hi, BitVec.getLsbD_setWidth, BitVec.getLsbD_of_ge x (8 * j + i) (by omega), Bool.and_false]; simp
/-- A byte of a vector of which 8 bytes are replaced. -/
theorem byte_setLane {x : BitVec 128} {y : BitVec 64} {i j : Nat} (hi : i < 2) (hj : j < 16) :
    (setLane x 64 i y).extractLsb' (8 * j) 8 = if j / 8 = i then y.extractLsb' (8 * (j % 8)) 8 else x.extractLsb' (8 * j) 8 := by
  apply BitVec.eq_of_getLsbD_eq; intro b hb
  have e : (setLane x 64 i y).getLsbD (8 * j + b) = if j / 8 = i then y.getLsbD (8 * (j % 8) + b) else x.getLsbD (8 * j + b) := by
    simp only [setLane, BitVec.getLsbD_or, BitVec.getLsbD_and, BitVec.getLsbD_not, BitVec.getLsbD_shiftLeft, BitVec.getLsbD_setWidth, BitVec.getLsbD_allOnes,
      show 8 * j + b < 128 by omega, show 8 * j + b - 64 * i < 128 by omega, decide_true, Bool.true_and]
    split
    · next c =>
      have h1 : ¬ 8 * j + b < 64 * i := by omega
      have h2 : 8 * j + b - 64 * i < 64 := by omega
      have h3 : 8 * j + b - 64 * i = 8 * (j % 8) + b := by omega
      simp [h1, h3, show 8 * (j % 8) + b < 64 by omega]
    · next c =>
      by_cases h1 : 8 * j + b < 64 * i
      · simp [h1]
      · have h2 : ¬ 8 * j + b - 64 * i < 64 := by omega
        simp [h1, h2, BitVec.getLsbD_of_ge y _ (Nat.le_of_not_lt h2)]
  simp only [BitVec.getLsbD_extractLsb', hb, decide_true, Bool.true_and, e]
  split <;> simp only [BitVec.getLsbD_extractLsb', hb, decide_true, Bool.true_and]
/-- A byte of a vector of numbers of 16 bits. -/
theorem byte_ofVHalves {f : Nat → BitVec 16} {j : Nat} (hj : j < 16) : (ofVHalves f).extractLsb' (8 * j) 8 = (f (j / 2)).extractLsb' (8 * (j % 2)) 8 := by
  have e : ∀ k, k < 8 → (ofVHalves f).extractLsb' (16 * k) 16 = f k := by
    intro k hk
    obtain h | h | h | h | h | h | h | h : k = 0 ∨ k = 1 ∨ k = 2 ∨ k = 3 ∨ k = 4 ∨ k = 5 ∨ k = 6 ∨ k = 7 := by omega
    all_goals
      subst h
      simp only [ofVHalves]
      repeat rw [BitVec.extractLsb'_append_eq_of_le (by decide)]
      try rw [BitVec.extractLsb'_append_eq_of_add_le (by decide)]
      exact BitVec.extractLsb'_eq_self
  rw [← e _ (by omega)]; apply BitVec.eq_of_getLsbD_eq; intro i hi
  simp only [BitVec.getLsbD_extractLsb', hi, show 8 * (j % 2) + i < 16 by omega, decide_true, Bool.true_and]; congr 1; omega
/-- 2 bytes of a register. -/
theorem lane_half {f : Nat → Asm.Byte} {a : BitVec 128} {i : Nat} (h : ∀ j, j < 16 → f j = a.extractLsb' (8 * j) 8) (hi : i < 8) : lane 2 f i = (vhalf a i).toNat := by
  rw [lane, le_bits (v := a) (k := 2 * i) fun j hj => h _ (by omega), vhalf, show 8 * (2 * i) = 16 * i by omega]
theorem lane_byte {f : Nat → Asm.Byte} {i : Nat} : lane 1 f i = (f i).toNat := by simp [lane, le]
/-- A number of `UADDLV`, with zeros above. -/
theorem byte_ofNat {n k j : Nat} (hk : 8 * k ≤ 128) (hj : j < 16) : (BitVec.ofNat 128 (n % 2 ^ (8 * k))).extractLsb' (8 * j) 8 = if j < k then byteOf n j else 0 := by
  apply BitVec.eq_of_getLsbD_eq; intro i hi
  rw [BitVec.getLsbD_extractLsb', BitVec.getLsbD_ofNat, Nat.testBit_mod_two_pow]
  split
  · next c => rw [byteOf, BitVec.getLsbD_ofNat, show 256 ^ j = 2 ^ (8 * j) by rw [Nat.pow_mul], Nat.testBit_div_two_pow]
              simp only [hi, show 8 * j + i < 128 by omega, show 8 * j + i < 8 * k by omega, decide_true, Bool.true_and, Nat.add_comm i]
  · next c => simp [show ¬ 8 * j + i < 8 * k by omega]
theorem sum_congr' {g h : Nat → Nat} : ∀ {n : Nat}, (∀ i, i < n → g i = h i) → sum g n = sum h n
  | 0, _ => rfl
  | n + 1, e => by rw [sum, sum, sum_congr' fun i hi => e i (by omega), e n (by omega)]
theorem sum8 (g : Nat → Nat) : ((List.range 8).map g).sum = sum g 8 := by simp [List.range, List.range.loop, sum]; omega
theorem sum16 (g : Nat → Nat) : ((List.range 16).map g).sum = sum g 16 := by simp [List.range, List.range.loop, sum]; omega
theorem not_zero64 : (18446744073709551615 : Nat) = (BitVec.allOnes 64).toNat := by decide
/-- An address with an offset that is a multiple of 16. -/
theorem ea16 (h : Rel W L P v0 v s) {a : Adr} {b : Reg} (hb : reg a.b = some b) (c1 : a.x.isNone = true) (c2 : a.n = 0) :
    (v.gpr b + BitVec.ofNat 64 a.d).toNat = s.ea a := by
  obtain ⟨b', x, d, n, z⟩ := a
  cases x with
  | some => cases c1
  | none => dsimp only at *; subst c2; simp only [St.ea, St.idx, BitVec.toNat_add, BitVec.toNat_ofNat, h.g hb]; cases z <;> simp only [Asm.Sc.mul] <;> omega
theorem Rd.top (X : Fixed W L P v.rd v.wr) {n w : Nat} (o : Rd W n w) (hw : 0 < w) : n + w < 2 ^ 48 := by
  have := X.hi; rcases o with (o | o | ⟨o1, o2, o3⟩) | o | o
  · omega
  · omega
  · have := (X.more (by omega)).2.1; omega
  · omega
  · exact (X.ro _ _ o hw).2.1
local macro "nm" t:ident : tactic => `(tactic| simp only [trans, bind, Option.bind_eq_some_iff, Option.some.injEq] at $t:ident)

/-! ### The vector instructions of the functions that count -/
theorem sim_vop (h : Rel W L P v0 v s) {p : Vop} {z : Nat} {d n m : Asm.X} {j : VI} (t : trans L (.vop p z d n m) = some j) :
    ∃ v', vexec j v = some v' ∧ Rel W L P v0 v' (next W s (.vop p z d n m)) := by
  have fin : ∀ {w : BitVec 128}, z = 16 → (∀ j, j < 16 → p.op (s.getx n) (s.getx m) j = w.extractLsb' (8 * j) 8) → Rel W L P v0 (v.setV (xreg d) w) (next W s (.vop p z d n m)) :=
    fun hz e => h.setx d fun j hj => by rw [hz, ite_eq_left hj]; exact e j hj
  have hn := h.x n; have hm := h.x m
  have key : ∀ q, z ≠ 16 → trans L (.vop q z d n m) = none := fun q hz => by cases q <;> simp [trans, hz]
  by_cases hz : z = 16
  · subst hz
    cases p <;> first | (cases t; done) | skip
    all_goals (cases t; refine ⟨_, rfl, fin rfl fun j hj => ?_⟩)
    · simp only [Vop.op, hn j hj, hm j hj, BitVec.extractLsb'_and]
    · simp only [Vop.op, hn j hj, hm j hj, BitVec.extractLsb'_xor]
    · simp only [Vop.op, VArr.map2]; rw [byte_ofVBytes hj, hn j hj, hm j hj]; rfl
    · simp only [Vop.op, VArr.map2]; rw [byte_ofVBytes hj, hn j hj, hm j hj]; rfl
    · simp only [Vop.op]; rw [byte_ofVBytes hj, hn j hj, hm j hj]; rfl
    · simp only [Vop.op]; rw [byte_ofVBytes hj, hn j hj, hm j hj]; rfl
    · rw [byte_ofVHalves hj]; refine byteOf_low (w := 2) ?_ (by omega)
      dsimp only; rw [lane_half hn (show j / 2 < 8 by omega), hm _ (by omega), BitVec.toNat_add, BitVec.toNat_setWidth]; simp only [vbyte, Bool.false_eq_true, ite_false]
      have := ((v.v (xreg m)).extractLsb' (8 * (j / 2)) 8).isLt; omega
    · rw [byte_ofVHalves hj]; refine byteOf_low (w := 2) ?_ (by omega)
      dsimp only; rw [lane_half hn (show j / 2 < 8 by omega), hm _ (by omega), BitVec.toNat_add, BitVec.toNat_setWidth]; simp only [vbyte, ite_true]
      have := ((v.v (xreg m)).extractLsb' (8 * (8 + j / 2)) 8).isLt; omega
  · rw [key p hz] at t; cases t

theorem sim_vsr (h : Rel W L P v0 v s) {w k : Nat} {d n : Asm.X} {j : VI} (t : trans L (.vsr w k d n) = some j) :
    ∃ v', vexec j v = some v' ∧ Rel W L P v0 v' (next W s (.vsr w k d n)) := by
  by_cases hw : w = 1
  · subst hw
    simp only [trans] at t; split at t
    · next c =>
      cases t
      refine ⟨_, by simp only [vexec, exec, VOp.eval, VShiftOp.ok, show (decide (1 ≤ k) && decide (k ≤ 8)) = true by simp [c], ite_true, Option.map_some]; rfl, h.setx d fun j hj => ?_⟩
      simp only [VArr.map2]
      rw [byte_ofVBytes hj, lanes, Nat.div_one, Nat.mod_one, lane_byte, h.x n j hj, VShiftOp.eval]
      apply BitVec.eq_of_toNat_eq
      rw [byteOf_zero, BitVec.toNat_ushiftRight, Nat.shiftRight_eq_div_pow]
      exact Nat.mod_eq_of_lt (Nat.lt_of_le_of_lt (Nat.div_le_self ..) (BitVec.isLt _))
    · cases t
  · have : trans L (.vsr w k d n) = none := by unfold trans; split <;> first | rfl | (injections; omega) | (simp_all; done)
    rw [this] at t; cases t

theorem sim_vimm (h : Rel W L P v0 v s) {d : Asm.X} {b : Nat} {j : VI} (t : trans L (.vimm d b) = some j) :
    ∃ v', vexec j v = some v' ∧ Rel W L P v0 v' (next W s (.vimm d b)) := by
  simp only [trans] at t; split at t
  · next c => cases t; exact ⟨_, by simp only [vexec, c, ite_true], h.setx d fun j hj => (byte_ofVBytes (f := fun _ => BitVec.ofNat 8 b) hj).symm⟩
  · cases t

theorem sim_addv (h : Rel W L P v0 v s) {w : Nat} {d n : Asm.X} {j : VI} (t : trans L (.addv w d n) = some j) :
    ∃ v', vexec j v = some v' ∧ Rel W L P v0 v' (next W s (.addv w d n)) := by
  match w, t with
  | 1, t =>
    cases t
    refine ⟨_, rfl, h.setx d fun j hj => ?_⟩
    have e : VArr.b16.laneSum (v.v (xreg n)) = sum (lane 1 (s.getx n)) (16 / 1) := by
      rw [VArr.laneSum, VArr.lanes, List.map_map, sum16]
      refine sum_congr' fun i hi => ?_
      rw [lane_byte, h.x n i hi]; simp only [Function.comp, BitVec.toNat_setWidth]; exact Nat.mod_eq_of_lt (Nat.lt_of_lt_of_le (BitVec.isLt _) (by decide))
    rw [e]; exact (byte_ofNat (k := 2) (by decide) hj).symm
  | 2, t =>
    cases t
    refine ⟨_, rfl, h.setx d fun j hj => ?_⟩
    have e : VArr.h8.laneSum (v.v (xreg n)) = sum (lane 2 (s.getx n)) (16 / 2) := by
      rw [VArr.laneSum, VArr.lanes, List.map_map, sum8]
      refine sum_congr' fun i hi => ?_
      rw [lane_half (h.x n) hi]; simp only [Function.comp, BitVec.toNat_setWidth]; exact Nat.mod_eq_of_lt (Nat.lt_of_lt_of_le (BitVec.isLt _) (by decide))
    rw [e]; exact (byte_ofNat (k := 4) (by decide) hj).symm

theorem sim_movl (h : Rel W L P v0 v s) {w i : Nat} {d : R} {n : Asm.X} {j : VI} (t : trans L (.movl w i d n) = some j) :
    ∃ v', vexec j v = some v' ∧ Rel W L P v0 v' (next W s (.movl w i d n)) := by
  match w, t with
  | 2, t =>
    simp only [trans] at t; split at t
    · next c =>
      untr ⟨q, hq, rfl⟩
      refine ⟨_, by simp only [vexec, c, ite_true]; rfl, h.set (z := .w) hq ?_⟩
      rw [lane_half (h.x n) c, BitVec.toNat_setWidth]; exact Nat.mod_eq_of_lt (Nat.lt_of_lt_of_le (BitVec.isLt _) (by decide))
    · cases t
  | 4, t =>
    simp only [trans] at t; split at t
    · next c =>
      untr ⟨q, hq, rfl⟩
      refine ⟨_, by simp only [vexec, exec, Size.bits, show i * 32 < 128 by omega, ite_true]; rfl, h.set (z := .w) hq ?_⟩
      rw [lane, le_bits (v := v.v (xreg n)) (k := 4 * i) fun j hj => h.x n _ (by omega), show 8 * (4 * i) = 32 * i by omega]
    · cases t
  | 8, t =>
    simp only [trans] at t; split at t
    · next c =>
      untr ⟨q, hq, rfl⟩
      refine ⟨_, by simp only [vexec, exec, Size.bits, show i * 64 < 128 by omega, ite_true]; rfl, h.set (z := .x) hq ?_⟩
      rw [lane, le_bits (v := v.v (xreg n)) (k := 8 * i) fun j hj => h.x n _ (by omega), show 8 * (8 * i) = 64 * i by omega]
    · cases t

theorem sim_res (h : Rel W L P v0 v s) (X : Fixed W L P v.rd v.wr) {w k : Nat} {r : R} {j : VI} (o : ok W s (.res w k r)) (t : trans L (.res w k r) = some j) :
    ∃ v', vexec j v = some v' ∧ Rel W L P v0 v' (next W s (.res w k r)) := by
  have sto : L.res = true → k ≤ 64 → (v.sp + BitVec.ofNat 64 (L.sp + L.ret + 8 + k)).toNat = W.xlo + k := fun c hk => by
    have l := X.lay; have l2 := l.sp; have l3 := l.ret; have := h.sp; have x := X.res c; have := X.top
    rw [BitVec.toNat_add, BitVec.toNat_ofNat, x]; omega
  match w, t, o with
  | 8, t, o =>
    simp only [trans] at t; split at t
    · next c =>
      obtain ⟨c, hk, hr⟩ := c
      untr ⟨q, hq, rfl⟩
      obtain ⟨p, r⟩ := h.mr.st X (sto c hk) (w := 8) (.inr (.inr o)) (by decide)
      have l := X.lay; have l2 := l.sp; have l3 := l.ret
      have ho : (L.sp + L.ret + 8 + k) % 8 = 0 ∧ L.sp + L.ret + 8 + k < 32768 := by omega
      refine ⟨_, by simp only [vexec, exec, ho, and_self, State.store, p, ite_true]; rfl, h.mem (r _ _ fun j hj => byteOf_low ?_ hj)⟩
      have := (v.gpr q).isLt; rw [rx, BitVec.toNat_setWidth, ← h.g hq]
    · cases t
  | 1, t, o =>
    simp only [trans] at t; split at t
    · next c =>
      obtain ⟨c, hk, hr⟩ := c
      untr ⟨q, hq, rfl⟩
      obtain ⟨p, r⟩ := h.mr.st X (sto c hk) (w := 1) (.inr (.inr o)) (by decide)
      refine ⟨_, by simp only [vexec, hr, State.store, p, ite_true]; rfl, h.mem (r _ _ fun j hj => byteOf_low ?_ hj)⟩
      simp only [State.read, Size.bits, BitVec.toNat_setWidth, h.g hq]; omega
    · cases t

/-- **The link.** What `next` says of an allowed instruction is what Verified Garbage's machine does, without a fault. -/
theorem sim (X : Fixed W L P v0.rd v0.wr) (gl : ∀ k n, L.sym k = some n → (v0.syms n).toNat = W.glob k) (h : Rel W L P v0 v s) {i : I} (o : ok W s i) {j} (t : trans L i = some j) :
    ∃ v', vexec j v = some v' ∧ Rel W L P v0 v' (next W s i) := by
  have X' : Fixed W L P v.rd v.wr := by rw [h.k.1, h.k.2.1]; exact X
  have l := X.lay; have l1 := l.args; have l2 := l.sp; have l3 := l.ret
  cases i with
  | mov z d x =>
    cases x with
    | r n =>
      cases z <;> simp only [trans] at t
      · nm t; obtain ⟨q, hq, p, hp, rfl⟩ := t; exact ⟨_, rfl, h.set hq (gz h .d hp)⟩
      split at t
      · next k hk =>
        split at t
        · next c =>
          nm t; obtain ⟨q, hq, rfl⟩ := t
          obtain ⟨_, k1, _⟩ := slot_eq (s := s) (P := P) (v0 := v0) hk c.1
          obtain ⟨e, o1, o2⟩ := slot_at h X c.1 k1 c.2
          obtain ⟨p, r⟩ := h.slt X' c.1 hk (h.g hq) e
          refine ⟨_, by simp only [vexec, exec, o1, o2, and_self, State.store, p, ite_true]; rfl, ?_⟩
          simp only [rx, BitVec.setWidth_eq]; exact r
        · cases t
      · next k _ hk =>
        split at t
        · next c =>
          nm t; obtain ⟨q, hq, rfl⟩ := t
          obtain ⟨e1, k1, _⟩ := slot_eq (s := s) (P := P) (v0 := v0) hk c.1
          obtain ⟨e, o1, o2⟩ := slot_at h X c.1 k1 c.2
          obtain ⟨p, r⟩ := h.mr.sld X' k1 e
          refine ⟨_, by simp only [vexec, exec, o1, o2, and_self, State.load, p, ite_true, Option.map_some]; rfl, h.set (z := .x) hq ?_⟩
          rw [BitVec.toNat_setWidth, r, e1]; exact Nat.mod_eq_of_lt (e1 ▸ r ▸ BitVec.isLt _)
        · cases t
      · nm t; obtain ⟨q, hq, p, hp, rfl⟩ := t; exact ⟨_, rfl, h.set hq (gz h .q hp)⟩
    | i n => cases z <;> cases t
  | add z d n x =>
    cases x with
    | r m =>
      nm t; obtain ⟨q, hq, p, hp, r, hr, rfl⟩ := t
      refine ⟨_, rfl, (h.set hq ?_).nofl⟩
      rw [BitVec.toNat_add, gz h z hp, gz h z hr]; cases z <;> simp only [size, Size.bits, Sz.opd, Sz.res, St.src] <;> omega
    | i k =>
      simp only [trans] at t; split at t
      · next c =>
        untr ⟨q, hq, p, hp, rfl⟩
        refine ⟨_, by simp only [vexec, exec, c, ite_true]; rfl, (h.set hq ?_).nofl⟩
        rw [BitVec.toNat_add, gz h z hp, of_lt c (by cases z <;> decide)]; cases z <;> simp only [size, Size.bits, Sz.opd, Sz.res, St.src] <;> omega
      · split at t
        · next c =>
          untr ⟨q, hq, p, hp, rfl⟩
          refine ⟨_, by simp only [vexec, exec, RegShift.eval, c.2, ite_true]; rfl, (h.set hq ?_).nofl⟩
          rw [BitVec.toNat_add, gz h z hp, BitVec.toNat_ofNat]; cases z <;> simp only [size, Size.bits, Sz.opd, Sz.res, St.src] <;> omega
        · cases t
  | lea z d a =>
    obtain ⟨b, x, e, n, k⟩ := a
    cases x with
    | none => cases z <;> cases t
    | some x =>
      rcases e with _ | e <;> rcases n with _ | n <;> cases z <;> cases k <;> first | (cases t; done) | skip
      nm t; obtain ⟨q, hq, p, hp, r, hr, rfl⟩ := t
      refine ⟨_, rfl, h.set (z := .x) hq ?_⟩
      rw [BitVec.toNat_add, rx, rx, h.g hp, h.g hr]; simp only [Sz.opd, St.ea, St.idx, Asm.Sc.mul, Size.bits]; omega
  | adds d n m k =>
    simp only [trans] at t; split at t
    · next c =>
      untr ⟨q, hq, p, hp, r, hr, rfl⟩
      refine ⟨_, by simp only [vexec, exec, RegShift.eval, Size.bits, c, ite_true]; rfl, (h.set (z := .x) hq ?_).nofl⟩
      rw [BitVec.toNat_add, BitVec.toNat_shiftLeft, rx, rx, h.g hp, h.g hr, Nat.shiftLeft_eq]; simp only [Size.bits]; omega
    · cases t
  | sub d n x =>
    cases x with
    | r m =>
      nm t; obtain ⟨q, hq, p, hp, r, hr, rfl⟩ := t
      refine ⟨_, rfl, (h.set (z := .x) hq ?_).nofl⟩
      rw [rx, rx, sub_toNat, h.g hp, h.g hr]
    | i k =>
      simp only [trans] at t; split at t
      · next c =>
        untr ⟨q, hq, p, hp, rfl⟩
        refine ⟨_, by simp only [vexec, exec, c, ite_true]; rfl, (h.set (z := .x) hq ?_).nofl⟩
        rw [rx, sub_toNat, h.g hp, of_lt c (by decide)]
      · split at t
        · next c =>
          untr ⟨q, hq, p, hp, rfl⟩
          refine ⟨_, by simp only [vexec, exec, RegShift.eval, c.2, ite_true]; rfl, (h.set (z := .x) hq ?_).nofl⟩
          rw [rx, sub_toNat, h.g hp, BitVec.toNat_ofNat, show k / 4096 * 4096 % 2 ^ 64 = k by omega]
        · cases t
  | sub32 d n x =>
    cases x with
    | r m =>
      nm t; obtain ⟨q, hq, p, hp, r, hr, rfl⟩ := t
      exact ⟨_, rfl, (h.set (z := .w) hq (sub_toNat32 (gz h .d hp) (gz h .d hr))).nofl⟩
    | i k =>
      simp only [trans] at t; split at t
      · next c =>
        untr ⟨q, hq, p, hp, rfl⟩
        exact ⟨_, by simp only [vexec, exec, c, ite_true]; rfl,
          (h.set (z := .w) hq (sub_toNat32 (gz h .d hp) ((of_lt c (by decide)).trans (by simp only [St.src]; omega)))).nofl⟩
      · cases t
  | subs32 d n x =>
    cases x with
    | r m =>
      nm t; obtain ⟨q, hq, p, hp, r, hr, rfl⟩ := t
      exact ⟨_, rfl, subs_rel32 h hq (gz h .d hp) (gz h .d hr)⟩
    | i k =>
      simp only [trans] at t; split at t
      · next c =>
        untr ⟨q, hq, p, hp, rfl⟩
        exact ⟨_, by simp only [vexec, exec, RegShift.eval, Size.bits, c, ite_true]; rfl, subs_rel32 h hq (gz h .d hp) ((of_lt c (by decide)).trans (by simp only [St.src]; omega))⟩
      · cases t
  | mul d n m =>
    nm t; obtain ⟨q, hq, p, hp, r, hr, rfl⟩ := t
    refine ⟨_, rfl, (h.set (z := .x) hq ?_).nofl⟩
    rw [BitVec.toNat_mul, rx, rx, h.g hp, h.g hr]; rfl
  | xor d n m =>
    nm t; obtain ⟨q, hq, p, hp, r, hr, rfl⟩ := t
    refine ⟨_, rfl, (h.set (z := .x) hq ?_).nofl⟩
    simp only [BitVec.toNat_xor, rx, h.g hp, h.g hr]
  | clz d n =>
    nm t; obtain ⟨q, hq, p, hp, rfl⟩ := t
    exact ⟨_, rfl, h.set (z := .x) hq (by rw [rx, clz_link, h.g hp])⟩
  | rbit d n =>
    nm t; obtain ⟨q, hq, p, hp, rfl⟩ := t
    exact ⟨_, rfl, h.set (z := .x) hq (by rw [rx, rbit_link, h.g hp])⟩
  | sar d n k =>
    simp only [trans] at t; split at t
    · next c =>
      untr ⟨q, hq, p, hp, rfl⟩
      refine ⟨_, by simp only [vexec, exec, RegShift.eval, Size.bits, c, ite_true]; rfl, (h.set (z := .x) hq ?_).nofl⟩
      have g := h.g hp
      have o : s.get n < 9223372036854775808 := o
      have m : (v.gpr p).msb = false := by rw [BitVec.msb_eq_decide]; simp only [decide_eq_false_iff_not]; omega
      rw [rx, BitVec.sshiftRight_eq_of_msb_false m, BitVec.toNat_ushiftRight, g, Nat.shiftRight_eq_div_pow]
    · cases t
  | shl z d n k =>
    simp only [trans] at t; split at t
    · next c =>
      untr ⟨q, hq, p, hp, rfl⟩
      refine ⟨_, by simp only [vexec, exec, c, ite_true]; rfl, (h.set hq ?_).nofl⟩
      rw [BitVec.toNat_shiftLeft, gz h z hp, Nat.shiftLeft_eq]
      cases z
      · exact Nat.mod_mul_mod ..
      · rfl
    · cases t
  | subs d n x =>
    cases x with
    | r m =>
      nm t; obtain ⟨q, hq, p, hp, r, hr, rfl⟩ := t
      exact ⟨_, rfl, subs_rel h hq (gz h .q hp) (gz h .q hr)⟩
    | i k =>
      simp only [trans] at t; split at t
      · next c =>
        untr ⟨q, hq, p, hp, rfl⟩
        exact ⟨_, by simp only [vexec, exec, c, ite_true]; rfl, subs_rel h hq (gz h .q hp) (of_lt c (by decide))⟩
      · cases t
  | movd | dupb | high | swap | mask | zero | inc | dec | cmpb | bt | ldlo | stxa | shlb | ctz | sti | cmpm | xorm | addm | bzhi | bsr | setb | subm | cmpmi | stn | ldy | sty | bcast | shuf | blend | vzero | tsti | cmpr8 | ldz | avx => cases t
  | shr z d n k =>
    simp only [trans] at t; split at t
    · next c =>
      untr ⟨q, hq, p, hp, rfl⟩
      refine ⟨_, by simp only [vexec, exec, c, ite_true]; rfl, (h.set hq ?_).nofl⟩
      rw [BitVec.toNat_ushiftRight, gz h z hp, Nat.shiftRight_eq_div_pow]
    · cases t
  | low z d n k =>
    cases z <;> simp only [trans] at t <;> split at t <;> first | cases t; done | skip
    · next c =>
      untr ⟨q, hq, p, hp, rfl⟩
      have ⟨b1, b2⟩ := bm32 k c.2 c.1
      refine ⟨_, by simp only [vexec, exec, b1, b2, ite_true]; rfl, (h.set (z := .w) hq ?_).nofl⟩
      exact (andmask c.2 (by decide) _).trans ((congrArg (· % 2 ^ k) (gz h .d hp)).trans (mod32 (by omega)))
    · next c =>
      untr ⟨q, hq, p, hp, rfl⟩
      have ⟨b1, b2⟩ := bm k c.2 c.1
      refine ⟨_, by simp only [vexec, exec, b1, b2, ite_true]; rfl, (h.set (z := .x) hq ?_).nofl⟩
      exact (andmask c.2 (by decide) _).trans (congrArg (· % 2 ^ k) (gz h .q hp))
  | lows z d n k =>
    cases z <;> simp only [trans] at t
    · cases t
    split at t
    · next c =>
      untr ⟨q, hq, p, hp, rfl⟩
      have e : (v.read .x p &&& BitVec.ofNat 64 (2 ^ k - 1)).toNat = s.get n % 2 ^ k :=
        (andmask c.2 (by decide) _).trans (congrArg (· % 2 ^ k) (gz h .q hp))
      have ⟨b1, b2⟩ := bm k c.2 c.1
      exact ⟨_, by simp only [vexec, exec, b1, b2, ite_true]; rfl, (h.set (z := .x) hq e).fl (yes ((dec_zero _).trans (by rw [e]))) no⟩
    · cases t
  | ext d n k =>
    simp only [trans] at t; split at t
    · next c =>
      untr ⟨q, hq, p, hp, rfl⟩
      refine ⟨_, by simp only [vexec, exec, RegShift.eval]; rw [ite_eq_left (by omega)], h.set (z := .x) hq ?_⟩
      have := Nat.mod_lt (s.get n) (Nat.pow_pos (n := k) (show 0 < 2 by decide))
      have := Nat.pow_lt_pow_right (show 1 < 2 by decide) (show k < 64 by omega)
      rw [BitVec.toNat_setWidth, BitVec.extractLsb'_toNat, rx, h.g hp, Nat.shiftRight_zero]; exact Nat.mod_eq_of_lt (show _ < 2 ^ 64 by omega)
    · cases t
  | cmp z a x =>
    cases x with
    | r b => cases z <;> nm t <;> obtain ⟨p, hp, q, hq, rfl⟩ := t
             · exact ⟨_, rfl, cmp_rel32 h (gz h .d hp) (gz h .d hq)⟩
             · exact ⟨_, rfl, cmp_rel64 h (gz h .q hp) (gz h .q hq)⟩
    | i k =>
      cases z <;> simp only [trans] at t <;> split at t
      · next c =>
        untr ⟨p, hp, rfl⟩
        exact ⟨_, by simp only [vexec, exec, RegShift.eval, Size.bits, c, ite_true]; rfl, cmp_rel32 h (gz h .d hp)
          ((of_lt c (by decide)).trans (by simp only [Sz.opd, St.src]; omega))⟩
      · split at t
        · next c =>
          untr ⟨p, hp, rfl⟩
          exact ⟨_, by simp only [vexec, exec, RegShift.eval, c.2, ite_true]; rfl, cmp_rel32 h (gz h .d hp)
            (by rw [BitVec.toNat_ofNat]; simp only [Size.bits, Sz.opd, St.src]; omega)⟩
        · cases t
      · next c =>
        untr ⟨p, hp, rfl⟩
        exact ⟨_, by simp only [vexec, exec, c, ite_true]; rfl, cmp_rel64 h (gz h .q hp) (of_lt c (by decide))⟩
      split at t
      · next c =>
        untr ⟨p, hp, rfl⟩
        subst c
        refine ⟨_, by simp only [vexec, show (1 : Nat) < 4096 by decide, ite_true]; rfl, ?_⟩
        have := cmp_rel64 h (gz h .q hp) (b := 18446744073709551615#64) rfl
        exact (cmn_eq v (v.read .x p)) ▸ this
      · split at t
        · next c =>
          untr ⟨p, hp, rfl⟩
          exact ⟨_, by simp only [vexec, exec, RegShift.eval, c.2, ite_true]; rfl, cmp_rel64 h (gz h .q hp)
            (by rw [BitVec.toNat_ofNat]; simp only [Size.bits, Sz.opd, St.src]; omega)⟩
        · cases t
  | tst z a =>
    nm t; obtain ⟨p, hp, q, hq, rfl⟩ := t; cases hp.symm.trans hq
    refine ⟨_, rfl, h.fls (yes ?_) no fun b hb => ?_⟩
    · rw [dec_zero, BitVec.and_self, gz h z hp]
    · have := (v.read (size z) p).isLt
      rw [Bool.bne_false, BitVec.and_self, BitVec.msb_eq_decide]
      cases z <;> rw [← Option.some.inj hb] <;> refine decide_eq_decide.mpr ?_
      · rw [gz h .d hp] at *; simp only [size, Size.bits, Sz.opd] at *; omega
      · rw [gz h .q hp] at *; simp only [size, Size.bits, Sz.opd] at *; omega
  | csel c z d n m =>
    obtain ⟨b, hb⟩ : ∃ b, holds s c = some b := Option.ne_none_iff_exists'.mp o
    nm t; obtain ⟨q, hq, p, hp, r, hr, k, hk, rfl⟩ := t
    refine ⟨_, rfl, h.set hq ?_⟩
    rw [flsim h hb hk, hb]
    cases b
    · simpa using gz h z hr
    · simpa using gz h z hp
  | or d n m =>
    nm t; obtain ⟨q, hq, p, hp, r, hr, rfl⟩ := t
    refine ⟨_, rfl, (h.set (z := .w) hq ?_).nofl⟩
    refine (BitVec.toNat_or ..).trans ?_
    rw [show (v.read .w p).toNat = _ from gz h .d hp, show (v.read .w r).toNat = _ from gz h .d hr]; exact Nat.or_mod_two_pow (n := 32).symm
  | tsts a b =>
    nm t; obtain ⟨p, hp, q, hq, rfl⟩ := t
    refine ⟨_, rfl, h.fl (yes ?_) no⟩
    rw [dec_zero, BitVec.toNat_and, show (v.read .x p).toNat = _ from gz h .q hp, show (v.read .x q).toNat = _ from gz h .q hq]
  | bfi w d n =>
    simp only [trans] at t; split at t
    · next c =>
      untr ⟨q, hq, p, hp, rfl⟩
      refine ⟨_, by simp only [vexec, exec, show 1 ≤ 8 * w ∧ 0 + 8 * w ≤ 64 by omega, and_self, ite_true]; rfl, h.set (z := .x) hq ?_⟩
      have e := low_append (k := 8 * w) w rfl (by omega) (v.gpr q) ((v.gpr p).extractLsb' 0 (8 * w))
      rw [h.g hq, BitVec.extractLsb'_toNat, h.g hp, Nat.shiftRight_zero, Nat.pow_mul, show 2 ^ 8 = 256 from rfl] at e
      have l := ((v.gpr q).extractLsb' (8 * w) (64 - 8 * w) ++ (v.gpr p).extractLsb' 0 (8 * w)).isLt
      rw [e, Nat.sub_add_cancel (by omega)] at l
      rw [rx, rx, low_or (by omega), BitVec.toNat_setWidth, e]; exact Nat.mod_eq_of_lt l
    · cases t
  | ld w d a =>
    nm t; obtain ⟨q, hq, p, hp, c, hc, t⟩ := t
    have ⟨ha, hu⟩ := acc_eq h hp hc
    have hw : 0 < w := by cases w with
      | zero => cases c <;> simp [ldI, msize] at t
      | succ => omega
    have pr := (h.mr.ld X' ha o hw).1
    have r := h.mr.le X' ha o hw
    have l := le_lt s.m (s.ea a) w
    cases c with
    | r m k =>
      simp only [ldI, Option.bind_eq_some_iff] at t; obtain ⟨z, hz, t⟩ := t
      obtain ⟨rfl, z8⟩ := msize_eq hz
      have e : ∃ b, VI.vg (.ldrR z q p m b) = j ∧ (if b = true then z.log else 0) = k := by
        split at t
        · next c => exact ⟨false, Option.some.inj t, c.symm⟩
        · split at t
          · next c => exact ⟨true, Option.some.inj t, c.symm⟩
          · cases t
      obtain ⟨b, rfl, e⟩ := e
      simp only [Acc.at] at pr r
      refine ⟨_, by simp only [vexec, exec, addrR, e, State.load, pr, ite_true, Option.map_some]; rfl, h.set (z := .x) hq ?_⟩
      rw [BitVec.toNat_setWidth, r]
      exact Nat.mod_eq_of_lt (Nat.lt_of_lt_of_le l (show 256 ^ z.bytes ≤ 256 ^ 8 from Nat.pow_le_pow_right (by decide) z8))
    | s i =>
      simp only [ldI, Option.map_eq_some_iff] at t; obtain ⟨z, hz, rfl⟩ := t
      obtain ⟨rfl, z8⟩ := msize_eq hz
      simp only [Acc.at] at pr r
      refine ⟨_, by simp only [vexec, exec, State.load, pr, ite_true, Option.map_some]; rfl, h.set (z := .x) hq ?_⟩
      rw [BitVec.toNat_setWidth, r]
      exact Nat.mod_eq_of_lt (Nat.lt_of_lt_of_le l (show 256 ^ z.bytes ≤ 256 ^ 8 from Nat.pow_le_pow_right (by decide) z8))
    | u _ =>
    match w, t with
    | 1, t | 2, t | 4, t | 8, t =>
      cases t
      first
        | (refine ⟨_, by simp only [vexec, exec, Size.bytes, hu _ rfl, State.load, pr, ite_true, Option.bind_some, Option.map_some]; rfl, h.set hq ?_⟩
           rw [BitVec.toNat_setWidth]; (first | rw [r] | (simp only [Size.bytes, r])); exact Nat.mod_eq_of_lt (Nat.lt_of_lt_of_le l (by decide)))
        | (simp only [Acc.at] at pr r
           refine ⟨_, by simp only [vexec, exec, Size.bytes, State.load, pr, ite_true, Option.map_some]; rfl, h.set hq ?_⟩
           rw [BitVec.toNat_setWidth]; (first | rw [r] | (simp only [Size.bytes, r])); exact Nat.mod_eq_of_lt (Nat.lt_of_lt_of_le l (by decide)))
  | st w a n =>
    nm t; obtain ⟨q, hq, p, hp, c, hc, t⟩ := t
    have ⟨ha, hu⟩ := acc_eq h hp hc
    have hw : 0 < w := by cases w with
      | zero => cases c <;> simp [stI, msize] at t
      | succ => omega
    obtain ⟨pr, r⟩ := h.mr.st X' ha o hw
    have g := h.g hq
    cases c with
    | r m k =>
      simp only [stI, Option.bind_eq_some_iff] at t; obtain ⟨z, hz, t⟩ := t
      obtain ⟨rfl, _⟩ := msize_eq hz
      have e : ∃ b, VI.vg (.strR z q p m b) = j ∧ (if b = true then z.log else 0) = k := by
        split at t
        · next c => exact ⟨false, Option.some.inj t, c.symm⟩
        · split at t
          · next c => exact ⟨true, Option.some.inj t, c.symm⟩
          · cases t
      obtain ⟨b, rfl, e⟩ := e
      simp only [Acc.at] at pr
      refine ⟨_, by simp only [vexec, exec, addrR, e, State.store, pr, ite_true]; rfl, h.mem (r _ _ fun j hj => byteOf_low ?_ hj)⟩
      simp only [BitVec.toNat_setWidth, rx, g]
    | s i =>
      simp only [stI, Option.map_eq_some_iff] at t; obtain ⟨z, hz, rfl⟩ := t
      obtain ⟨rfl, _⟩ := msize_eq hz
      simp only [Acc.at] at pr
      refine ⟨_, by simp only [vexec, exec, State.store, pr, ite_true]; rfl, h.mem (r _ _ fun j hj => byteOf_low ?_ hj)⟩
      simp only [BitVec.toNat_setWidth, rx, g]
    | u _ =>
    match w, t with
    | 1, t | 2, t | 4, t | 8, t =>
      cases t
      first
        | (refine ⟨_, by simp only [vexec, exec, Size.bytes, hu _ rfl, State.store, pr, ite_true, Option.bind_some]; rfl,
             h.mem (r _ _ fun j hj => byteOf_low ?_ hj)⟩
           simp only [State.read, Size.bits, Size.bytes, BitVec.toNat_setWidth, g] <;> omega)
        | (simp only [Acc.at] at pr
           refine ⟨_, by simp only [vexec, exec, RegShift.eval, Size.bytes, State.store, pr, ite_true]; rfl, h.mem (r _ _ fun j hj => byteOf_low ?_ hj)⟩
           simp only [State.read, Size.bits, Size.bytes, BitVec.toNat_setWidth, g] <;> omega)
  | ldx d a =>
    nm t; obtain ⟨c, hc, t⟩ := t
    match c, t with
    | .u _, t =>
      simp only [Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨p, hp, rfl⟩ := t
      have ⟨ha, hu⟩ := acc_eq h hp hc
      obtain ⟨pr, r⟩ := h.mr.ld X' ha o (by decide)
      refine ⟨_, by simp only [vexec, exec, hu _ rfl, State.load, pr, ite_true, Option.bind_some, Option.map_some]; rfl, h.setx d fun j hj => ?_⟩
      rw [r j hj]; exact (read_byte v.mem _ hj).symm
    | .s _, t =>
      simp only [Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨p, hp, rfl⟩ := t
      have ⟨ha, hu⟩ := acc_eq h hp hc
      obtain ⟨pr, r⟩ := h.mr.ld X' ha o (by decide)
      simp only [Acc.at] at pr
      refine ⟨_, by simp only [vexec, exec, State.load, pr, ite_true, Option.map_some]; rfl, h.setx d fun j hj => ?_⟩
      rw [r j hj]; exact (read_byte v.mem _ hj).symm
  | stx a n =>
    nm t; obtain ⟨c, hc, t⟩ := t
    match c, t with
    | .u _, t =>
      simp only [Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨p, hp, rfl⟩ := t
      have ⟨ha, hu⟩ := acc_eq h hp hc
      obtain ⟨pr, r⟩ := h.mr.st X' ha o (by decide)
      exact ⟨_, by simp only [vexec, exec, hu _ rfl, State.store, pr, ite_true, Option.bind_some], h.mem (r _ _ fun j hj => h.x n j hj)⟩
    | .s _, t =>
      simp only [Option.bind_eq_some_iff, Option.some.injEq] at t; obtain ⟨p, hp, rfl⟩ := t
      have ⟨ha, hu⟩ := acc_eq h hp hc
      obtain ⟨pr, r⟩ := h.mr.st X' ha o (by decide)
      simp only [Acc.at] at pr
      exact ⟨_, by simp only [vexec, exec, RegShift.eval, State.store, pr, ite_true]; rfl, h.mem (r _ _ fun j hj => h.x n j hj)⟩
  | arg d a =>
    simp only [trans] at t; split at t
    · next c =>
      untr ⟨q, hq, rfl⟩
      have ho : (L.sp + a.off) % 8 = 0 ∧ L.sp + a.off < 32768 := by
        have : a.off % 8 = 0 := by cases a <;> simp [Arg.off]
        have := c.1; have := X.lay.args; have := X.lay.sp; omega
      have := h.sp; have := X.top
      obtain ⟨p, r⟩ := h.mr.get X' a c (a := v.sp + BitVec.ofNat 64 (L.sp + a.off)) (by
        rw [BitVec.toNat_add, BitVec.toNat_ofNat]; omega)
      refine ⟨_, by simp only [vexec, exec, ho, and_self, State.load, p, ite_true, Option.map_some]; rfl, h.set (z := .x) hq ?_⟩
      rw [BitVec.toNat_setWidth, r]; exact Nat.mod_eq_of_lt (r ▸ BitVec.isLt _)
    · cases t
  | result x =>
    cases x with
    | i => cases t
    | r n =>
      simp only [trans] at t; split at t
      · next c =>
        untr ⟨q, hq, rfl⟩
        have := h.sp; have := X.top
        obtain ⟨p, r⟩ := h.mr.ret X' c.2 (a := v.sp + BitVec.ofNat 64 (L.sp + L.ret)) (by rw [BitVec.toNat_add, BitVec.toNat_ofNat]; omega) (v.gpr q)
        rw [h.g hq] at r
        have ho : (L.sp + L.ret) % 8 = 0 ∧ L.sp + L.ret < 32768 := by omega
        refine ⟨_, by simp only [vexec, exec, ho, and_self, State.store, p, ite_true]; rfl, ?_⟩
        simp only [rx, BitVec.setWidth_eq]
        exact h.mem r
      · cases t

  | saved d =>
    simp only [trans] at t; split at t
    · next c =>
      untr ⟨q, hq, rfl⟩
      have := h.sp; have := X.top
      obtain ⟨p, r⟩ := h.mr.sav X' c.2 (a := v.sp + BitVec.ofNat 64 (L.sp + L.ret)) (by rw [BitVec.toNat_add, BitVec.toNat_ofNat]; omega)
      have ho : (L.sp + L.ret) % 8 = 0 ∧ L.sp + L.ret < 32768 := by omega
      refine ⟨_, by simp only [vexec, exec, ho, and_self, State.load, p, ite_true, Option.map_some]; rfl, h.set (z := .x) hq ?_⟩
      rw [BitVec.toNat_setWidth, r]; exact Nat.mod_eq_of_lt (r ▸ BitVec.isLt _)
    · cases t
  | and z d n m =>
    nm t; obtain ⟨q, hq, p, hp, r, hr, rfl⟩ := t
    refine ⟨_, rfl, (h.set hq ?_).nofl⟩
    rw [BitVec.toNat_and, gz h z hp, gz h z hr]
    cases z
    · exact (Nat.and_mod_two_pow (n := 32)).symm
    · rfl
  | bic d n m =>
    nm t; obtain ⟨q, hq, p, hp, r, hr, rfl⟩ := t
    refine ⟨_, rfl, (h.set (z := .x) hq ?_).nofl⟩
    rw [rx, rx, BitVec.toNat_and, ← BitVec.allOnes_xor, BitVec.toNat_xor, h.g hp, h.g hr, not_zero64, Nat.xor_comm]
  | orl d n m k =>
    simp only [trans] at t; split at t
    · next c =>
      untr ⟨q, hq, p, hp, r, hr, rfl⟩
      refine ⟨_, by simp only [vexec, exec, RegShift.eval, Size.bits, c, ite_true]; rfl, (h.set (z := .x) hq ?_).nofl⟩
      have b := (v.gpr p).isLt; rw [h.g hp] at b
      rw [rx, rx, BitVec.toNat_or, BitVec.toNat_shiftLeft, h.g hp, h.g hr, Nat.shiftLeft_eq, Nat.or_mod_two_pow (n := 64), Nat.mod_eq_of_lt b]
    · cases t
  | shrv d n m =>
    nm t; obtain ⟨q, hq, p, hp, r, hr, rfl⟩ := t
    refine ⟨_, by simp only [vexec, exec, RegShift.eval]; rfl, (h.set (z := .x) hq ?_).nofl⟩
    rw [rx, rx, BitVec.toNat_ushiftRight, h.g hp, h.g hr, Nat.shiftRight_eq_div_pow]
  | bfx d n l w =>
    simp only [trans] at t; split at t
    · next c =>
      untr ⟨q, hq, p, hp, rfl⟩
      refine ⟨_, by simp only [vexec, exec, RegShift.eval, c, and_self, ite_true]; rfl, (h.set (z := .x) hq ?_).nofl⟩
      have := Nat.mod_lt (s.get n / 2 ^ l) (Nat.two_pow_pos w)
      have := Nat.pow_le_pow_right (show 0 < 2 by decide) (show w ≤ 64 by omega)
      rw [BitVec.toNat_setWidth, BitVec.extractLsb'_toNat, rx, h.g hp, Nat.shiftRight_eq_div_pow]; exact Nat.mod_eq_of_lt (show _ < 2 ^ 64 by omega)
    · cases t
  | addr d n m k =>
    simp only [trans] at t; split at t
    · next c =>
      untr ⟨q, hq, p, hp, r, hr, rfl⟩
      refine ⟨_, by simp only [vexec, exec, RegShift.eval, Size.bits, c, ite_true]; rfl, (h.set (z := .x) hq ?_).nofl⟩
      rw [rx, rx, BitVec.toNat_add, BitVec.toNat_ushiftRight, h.g hp, h.g hr, Nat.shiftRight_eq_div_pow]; rfl
    · cases t
  | addrs d n m k =>
    simp only [trans] at t; split at t
    · next c =>
      untr ⟨q, hq, p, hp, r, hr, rfl⟩
      have e : (v.read .x p + v.read .x r >>> k + BitVec.ofNat (Size.x).bits false.toNat).toNat = (s.get n + s.get m / 2 ^ k) % W64 := by
        rw [rx, rx, show BitVec.ofNat (Size.x).bits false.toNat = 0#64 from rfl, BitVec.add_zero, BitVec.toNat_add, BitVec.toNat_ushiftRight, h.g hp, h.g hr,
          Nat.shiftRight_eq_div_pow]; rfl
      refine ⟨_, by simp only [vexec, exec, RegShift.eval, Size.bits, c, ite_true]; rfl, (h.set (z := .x) hq e).fl (yes ?_) no⟩
      rw [dec_zero, e]
    · cases t
  | cmpr a m k =>
    simp only [trans] at t; split at t
    · next c =>
      untr ⟨p, hp, r, hr, rfl⟩
      exact ⟨_, by simp only [vexec, exec, RegShift.eval, Size.bits, c, ite_true]; rfl, cmp_rel (z := .x) h (gz h .q hp)
        (by rw [rx, BitVec.toNat_ushiftRight, h.g hr, Nat.shiftRight_eq_div_pow])⟩
    · cases t
  | ccmp a b =>
    nm t; obtain ⟨p, hp, r, hr, rfl⟩ := t
    obtain ⟨c, hc⟩ : ∃ c, s.cf = some c := Option.ne_none_iff_exists'.mp o
    have vc := h.cf _ hc
    refine ⟨_, by simp only [vexec, exec, CondCode.holds, vc, show 0 < 16 by decide, ite_true]; rfl, ?_⟩
    cases c <;> simp only [next, hc]
    · simp only [Bool.not_false, ite_true]
      have g := sub_fl (z := .x) (a := v.read .x p) (b := v.read .x r)
      rw [show (v.read .x p).toNat = _ from gz h .q hp, show (v.read .x r).toNat = _ from gz h .q hr] at g
      exact h.fl no (yes' (by rw [show (v.read .x p).toNat = _ from gz h .q hp]; exact g.2.1))
    · simp only [Bool.not_true, Bool.false_eq_true, ite_false, Option.some.injEq]
      exact h.fl no (yes' rfl)
  | glob d k =>
    nm t; obtain ⟨q, hq, n, hn, rfl⟩ := t
    exact ⟨_, rfl, h.set (z := .x) hq (by rw [h.sy]; exact gl _ _ hn)⟩
  | ldp w d b k =>
    match w, t, o with
    | 1, t, o | 8, t, o =>
      simp only [trans] at t; split at t
      · next c =>
        untr ⟨q, hq, p, hp, rfl⟩
        have c1 : ¬ q = p := fun e => c.2 ((reg_inj hq hp).mp e)
        have pr := (h.mr.ld X' (h.g hp) o (by decide)).1
        have r := h.mr.le X' (h.g hp) o (by decide)
        have k1 : (v.gpr p + BitVec.ofNat 64 k).toNat = (s.get b + k) % W64 := by rw [BitVec.toNat_add, BitVec.toNat_ofNat, h.g hp]; omega
        refine ⟨_, by simp only [vexec, exec, RegShift.eval, c.1, c1, ne_eq, not_false_eq_true, and_self, MemSize.bytes, State.load, pr, ite_true, Option.map_some]; rfl, Rel.set (z := .x) (h.set hq ?_) hp k1⟩
        rw [BitVec.toNat_setWidth, r]; exact Nat.mod_eq_of_lt (Nat.lt_of_lt_of_le (le_lt ..) (by decide))
      · cases t
  | ld2p x y b k =>
    simp only [trans] at t; split at t
    · next c =>
      untr ⟨p, hp, rfl⟩
      have c1 : ¬ xreg x = xreg y := fun e => c.1 (xreg_inj.mp e)
      obtain ⟨r1, r2, r3, r4⟩ := ld32 h X' (h.g hp) o (by have := Rd.top X' o (by decide); omega)
      have k1 : (v.gpr p + BitVec.ofNat 64 k).toNat = (s.get b + k) % W64 := by rw [BitVec.toNat_add, BitVec.toNat_ofNat, h.g hp]; omega
      exact ⟨_, by simp only [vexec, exec, RegShift.eval, c1, c.2, ne_eq, not_false_eq_true, and_self, r1, r2, ite_true, Option.bind_some, Option.map_some],
        Rel.set (z := .x) ((h.setx x r3).setx y r4) hp k1⟩
    · cases t
  | st2p x y b k =>
    simp only [trans] at t; split at t
    · next c =>
      untr ⟨p, hp, rfl⟩
      obtain ⟨v', r1, r2, r3⟩ := st32 h X' (h.g hp) o (by have := Rd.top X' (.inl o) (by decide); omega) x y
      have k1 : (v.gpr p + BitVec.ofNat 64 k).toNat = (s.get b + k) % W64 := by rw [BitVec.toNat_add, BitVec.toNat_ofNat, h.g hp]; omega
      obtain ⟨v1, r4, r5⟩ := Option.bind_eq_some_iff.mp r1
      exact ⟨_, by simp only [vexec, exec, RegShift.eval, c, and_self, r4, r5, ite_true, Option.bind_some, Option.map_some], Rel.set (z := .x) r3 hp k1⟩
    · cases t
  | ld2 x y a =>
    simp only [trans] at t; split at t
    · next c =>
      obtain ⟨c0, c1, c2, c3⟩ := c
      untr ⟨p, hp, rfl⟩
      have c0 : ¬ xreg x = xreg y := fun e => c0 (xreg_inj.mp e)
      obtain ⟨r1, r2, r3, r4⟩ := ld32 h X' (ea16 h hp c1 c2) o (by have := Rd.top X' o (by decide); omega)
      exact ⟨_, by simp only [vexec, exec, c0, c3, ne_eq, not_false_eq_true, and_self, r1, r2, ite_true, Option.bind_some, Option.map_some], (h.setx x r3).setx y r4⟩
    · cases t
  | st2 a x y =>
    simp only [trans] at t; split at t
    · next c =>
      obtain ⟨c1, c2, c3⟩ := c
      untr ⟨p, hp, rfl⟩
      obtain ⟨v', r1, _, r3⟩ := st32 h X' (ea16 h hp c1 c2) o (by have := Rd.top X' (.inl o) (by decide); omega) x y
      exact ⟨v', by simp only [vexec, exec, c3, and_self, ite_true]; exact r1, r3⟩
    · cases t
  | movxr d n =>
    nm t; obtain ⟨p, hp, rfl⟩ := t
    refine ⟨_, rfl, h.setx d fun j hj => ?_⟩
    rw [wide8, byteOf_ext (h.g hp)]
  | movrx d n =>
    nm t; obtain ⟨p, hp, rfl⟩ := t
    refine ⟨_, rfl, h.set (z := .x) hp ?_⟩
    let f : Mem := fun a => (v.v (xreg n)).extractLsb' (8 * a.toNat) 8
    have e : ∀ j, j < 8 → s.getx n (0 + j) = f (0 + BitVec.ofNat 64 j) := fun j hj => by
      have : (0 + BitVec.ofNat 64 j).toNat = j := by simp; omega
      simp only [f, this]; rw [Nat.zero_add]; exact h.x n j (by omega)
    rw [← read_le (s.getx n) f 8 0 0 e]; congr 1
    apply BitVec.eq_of_getLsbD_eq; intro i hi
    have q := congrArg (·.getLsbD (i % 8)) (read_byte f 0 (show i / 8 < 8 by omega))
    have : (0 + BitVec.ofNat 64 (i / 8)).toNat = i / 8 := by simp; omega
    simp only [f, this, BitVec.getLsbD_extractLsb', show i % 8 < 8 by omega, decide_true, Bool.true_and, show 8 * (i / 8) + i % 8 = i by omega] at q
    rw [BitVec.getLsbD_extractLsb']; simp only [hi, decide_true, Bool.true_and, Nat.zero_add]; exact q.symm
  | ldd d a =>
    simp only [trans] at t; split at t
    · next c =>
      obtain ⟨c1, c2, c3⟩ := c
      untr ⟨p, hp, rfl⟩
      have ha := ea16 h hp c1 c2
      rw [c3] at ha
      obtain ⟨pr, r⟩ := h.mr.ld X' ha o (by decide)
      refine ⟨_, by simp only [vexec, exec, addr, show 0 % 8 = 0 ∧ 0 < 4096 * 8 by decide, and_self, State.load, pr, ite_true, Option.bind_some, Option.map_some]; rfl, h.setx d fun j hj => ?_⟩
      rw [wide8]; split
      · next c => rw [r j c]; exact (read_byte v.mem _ c).symm
      · rfl
    · cases t
  | tbl8 d t' i =>
    cases t
    refine ⟨_, rfl, h.setx d fun j hj => ?_⟩
    rw [byte_ofVBytes hj]; simp only [vbyte, ← h.x i j hj]; split
    · next c => rw [h.x t' _ c.2]
    · rfl
  | tbl d t' u i =>
    simp only [trans] at t; split at t
    · next c =>
      cases t
      refine ⟨_, by simp only [vexec, exec, VOp.eval, show 1 ≤ 2 ∧ 2 ≤ 4 by decide, and_self, ite_true, Option.map_some]; rfl, h.setx d fun j hj => ?_⟩
      rw [byte_ofVBytes hj]; simp only [tableByte, vbyte, ← h.x i j hj]
      by_cases c1 : (s.getx i j).toNat < 16
      · simp only [c1, ite_true, show (s.getx i j).toNat < 16 * 2 by omega, show (s.getx i j).toNat / 16 = 0 by omega, Nat.repeat, Nat.mod_eq_of_lt c1]
        exact h.x t' _ c1
      · by_cases c2 : (s.getx i j).toNat < 32
        · simp only [c1, c2, ite_true, ite_false, show (s.getx i j).toNat < 16 * 2 by omega, show (s.getx i j).toNat / 16 = 1 by omega, Nat.repeat, succ_xreg c,
            show (s.getx i j).toNat % 16 = (s.getx i j).toNat - 16 by omega]
          exact h.x u _ (by omega)
        · simp only [c1, c2, ite_false, show ¬ (s.getx i j).toNat < 16 * 2 by omega, Bool.false_eq_true]
    · cases t
  | orq d n x =>
    cases x with
    | r m =>
      nm t; obtain ⟨q, hq, p, hp, r, hr, rfl⟩ := t
      refine ⟨_, rfl, (h.set (z := .x) hq ?_).nofl⟩
      exact (BitVec.toNat_or ..).trans (by rw [rx, rx, h.g hp, h.g hr])
    | i k =>
      simp only [trans] at t; split at t
      · next c =>
        nm t; obtain ⟨q, hq, p, hp, rfl⟩ := t
        obtain ⟨c0, c1, c2⟩ := of_decide_eq_true c
        refine ⟨_, by simp only [vexec, exec, RegShift.eval, c1, ite_true]; rfl, (h.set (z := .x) hq ?_).nofl⟩
        refine (BitVec.toNat_or ..).trans ?_; rw [c2, rx, h.g hp, show (BitVec.ofNat 64 k).toNat = k from Nat.mod_eq_of_lt c0]
      · cases t
  | xori d n k =>
    simp only [trans] at t; split at t
    · next c =>
      nm t; obtain ⟨q, hq, p, hp, rfl⟩ := t
      obtain ⟨c0, c1, c2⟩ := of_decide_eq_true c
      refine ⟨_, by simp only [vexec, exec, RegShift.eval, c1, ite_true]; rfl, (h.set (z := .x) hq ?_).nofl⟩
      refine (BitVec.toNat_xor ..).trans ?_; rw [c2, rx, h.g hp, show (BitVec.ofNat 64 k).toNat = k from Nat.mod_eq_of_lt c0]
    · cases t
  | andi d n k =>
    simp only [trans] at t; split at t
    · next c =>
      nm t; obtain ⟨q, hq, p, hp, rfl⟩ := t
      obtain ⟨c0, c1, c2⟩ := of_decide_eq_true c
      refine ⟨_, by simp only [vexec, exec, c1, ite_true]; rfl, (h.set (z := .x) hq ?_).nofl⟩
      refine (BitVec.toNat_and ..).trans ?_; rw [c2, rx, h.g hp, show (BitVec.ofNat 64 k).toNat = k from Nat.mod_eq_of_lt c0]
    · cases t
  | shlv d n m =>
    nm t; obtain ⟨q, hq, p, hp, r, hr, rfl⟩ := t
    refine ⟨_, by simp only [vexec, exec, RegShift.eval]; rfl, (h.set (z := .x) hq ?_).nofl⟩
    rw [rx, rx, BitVec.toNat_shiftLeft, h.g hp, h.g hr, Nat.shiftLeft_eq]; rfl
  | cset c d =>
    obtain ⟨b, hb⟩ : ∃ b, holds s c = some b := Option.ne_none_iff_exists'.mp o
    nm t; obtain ⟨q, hq, k, hk, rfl⟩ := t
    refine ⟨_, rfl, h.set (z := .x) hq ?_⟩
    rw [flsim h hb hk, hb]; cases b <;> rfl
  | vadd d n m =>
    cases t
    refine ⟨_, rfl, h.setx d fun j hj => ?_⟩
    simp only [VArr.map2]; rw [byte_ofVBytes hj, h.x n j hj, h.x m j hj]; rfl
  | ldxp x b k =>
    simp only [trans] at t; split at t
    · next c =>
      untr ⟨p, hp, rfl⟩; subst c
      obtain ⟨pr, r⟩ := h.mr.ld X' (h.g hp) o (by decide)
      refine ⟨_, by simp only [vexec, State.load, pr, ite_true, Option.map_some]; rfl, Rel.set (z := .x) (h.setx x fun j hj => ?_) hp ?_⟩
      · rw [r j hj]; exact (read_byte v.mem _ hj).symm
      · rw [BitVec.toNat_add, h.g hp]; rfl
    · cases t
  | subr d n m k =>
    simp only [trans] at t; split at t
    · next c =>
      untr ⟨q, hq, p, hp, r, hr, rfl⟩
      refine ⟨_, by simp only [vexec, c, ite_true]; rfl, (h.set (z := .x) hq ?_).nofl⟩
      rw [rx, rx, sub_toNat, BitVec.toNat_ushiftRight, h.g hp, h.g hr, Nat.shiftRight_eq_div_pow]
    · cases t
  | neg d n =>
    nm t; obtain ⟨q, hq, p, hp, rfl⟩ := t
    refine ⟨_, rfl, (h.set (z := .x) hq ?_).nofl⟩
    rw [rx, sub_toNat, h.g hp]; rfl
  | insd i d n =>
    simp only [trans] at t; split at t
    · next c =>
      untr ⟨p, hp, rfl⟩
      refine ⟨_, by simp only [vexec, exec, VOp.eval, c, ite_true, Option.map_some]; rfl, h.setx d fun j hj => ?_⟩
      rw [byte_setLane c hj, byteOf_ext (h.g hp), h.x d j hj]
    · cases t
  | vop => exact sim_vop h t
  | vsr => exact sim_vsr h t
  | vimm => exact sim_vimm h t
  | addv => exact sim_addv h t
  | movl => exact sim_movl h t
  | res => exact sim_res h X' o t

/-! ### Constants -/
/-- `MOVK` over a number that has nothing there yet. -/
theorem movk_eq {n i : Nat} (hi : 16 * i + 16 ≤ n) (x : BitVec n) (w : BitVec 16) (hx : x.toNat < 2 ^ (16 * i)) :
    ((x &&& ~~~((0xFFFF : BitVec n) <<< (16 * i))) ||| (w.setWidth n <<< (16 * i))).toNat = x.toNat + w.toNat * 2 ^ (16 * i) := by
  have e : x &&& ~~~((0xFFFF : BitVec n) <<< (16 * i)) = x := by
    apply BitVec.eq_of_getLsbD_eq
    intro j hj
    simp only [BitVec.getLsbD_and, BitVec.getLsbD_not, BitVec.getLsbD_shiftLeft, hj, decide_true, Bool.true_and]
    by_cases c : j < 16 * i
    · simp [c]
    · have : x.getLsbD j = false := by
        rw [BitVec.getLsbD]; exact Nat.testBit_lt_two_pow (Nat.lt_of_lt_of_le hx (Nat.pow_le_pow_right (by decide) (by omega)))
      simp [this]
  have hw := w.isLt
  have p1 := Nat.pow_le_pow_right (show 0 < 2 by decide) hi
  rw [Nat.pow_add] at p1
  have p2 := Nat.mul_lt_mul_of_pos_left hw (Nat.pow_pos (n := 16 * i) (show 0 < 2 by decide))
  have p3 : w.toNat < 2 ^ n := Nat.lt_of_lt_of_le hw (Nat.pow_le_pow_right (by decide) (by omega))
  rw [e, BitVec.toNat_or, BitVec.toNat_shiftLeft, BitVec.toNat_setWidth, Nat.mod_eq_of_lt p3, Nat.shiftLeft_eq, Nat.mul_comm w.toNat,
    Nat.mod_eq_of_lt (Nat.lt_of_lt_of_le p2 p1), Nat.or_comm, ← Nat.two_pow_add_eq_or_of_lt hx, Nat.add_comm]

/-- `x` is in `d` after the parts of `n` below part `i`. -/
theorem parts (h : Rel W L P v0 v s) {d : R} {q : Reg} (hq : reg d = some q) {n i : Nat} (hi : 1 ≤ i ∧ i ≤ 3) (hx : (v.gpr q).toNat = n % 65536 ^ i)
    (js : List VI) {r : St} (k : ∀ v', Rel W L P v0 v' (s.set d (n % 65536 ^ (i + 1))) → (v'.gpr q).toNat = n % 65536 ^ (i + 1) →
      ∃ v'', many vexec js v' = some v'' ∧ Rel W L P v0 v'' r) :
    ∃ v'', many vexec ((if n / 65536 ^ i % 65536 ≠ 0 then [.vg (.movk .x q (BitVec.ofNat 16 (n / 65536 ^ i % 65536)) i)] else []) ++ js) v = some v'' ∧
      Rel W L P v0 v'' r := by
  have e : n % 65536 ^ (i + 1) = n % 65536 ^ i + n / 65536 ^ i % 65536 * 65536 ^ i := by rw [Nat.pow_succ, Nat.mod_mul, Nat.mul_comm]
  split
  · next c =>
    have m := movk_eq (n := 64) (i := i) (by omega) (v.gpr q) (BitVec.ofNat 16 (n / 65536 ^ i % 65536)) (by
      rw [hx, Nat.pow_mul]; exact Nat.mod_lt _ (Nat.pow_pos (by decide)))
    rw [hx, BitVec.toNat_ofNat, Nat.mod_mod_of_dvd _ (Nat.dvd_refl _), Nat.pow_mul, show 2 ^ 16 = 65536 from rfl, ← e] at m
    obtain ⟨v'', a, b⟩ := k _ (h.set (z := .x) hq m) (by simp only [State.write, ite_true, BitVec.setWidth_eq]; exact m)
    refine ⟨v'', ?_, b⟩
    simp only [List.cons_append, List.nil_append, many, vexec, exec, Size.bits, show 16 * i < 64 by omega, ite_true, rx, Option.bind_some]
    exact a
  · next c =>
    have c : n / 65536 ^ i % 65536 = 0 := by simpa using c
    have hs : s.set d (n % 65536 ^ (i + 1)) = s := by
      have := h.g hq
      rw [e, c, Nat.zero_mul, Nat.add_zero, ← hx, this]; exact set_get
    exact k v (hs.symm ▸ h) (by rw [e, c, Nat.zero_mul, Nat.add_zero, hx])

theorem const_ok (h : Rel W L P v0 v s) {d : R} {q : Reg} (hq : reg d = some q) {n : Nat} {js} (t : const q n = some js) :
    ∃ v', many vexec js v = some v' ∧ Rel W L P v0 v' (s.set d n) := by
  simp only [const] at t
  split at t
  · next c => cases t; subst c; exact ⟨_, rfl, h.set (z := .x) hq rfl⟩
  · split at t
    · next c =>
      cases t
      refine ⟨_, by simp only [many, vexec, exec, c.2.1, ite_true, Option.bind_some]; rfl, h.set (z := .x) hq ?_⟩
      rw [c.2.2, BitVec.toNat_ofNat]; exact Nat.mod_eq_of_lt c.1
    · split at t
      · next c =>
        cases t; obtain ⟨rfl, c1, c2⟩ := c
        refine ⟨_, by simp only [many, vexec, exec, c1, ite_true, Option.bind_some]; rfl, h.set (z := .x) hq ?_⟩
        rw [c2]; rfl
      split at t
      · next c => cases t; subst c; exact ⟨_, rfl, h.set (z := .x) hq rfl⟩
      split at t
      · next c =>
        cases t
        have p0 : ((BitVec.ofNat 16 (n / 65536 ^ 0 % 65536)).setWidth 64 <<< (16 * 0)).toNat = n % 65536 ^ 1 := by
          simp only [Nat.mul_zero, BitVec.shiftLeft_zero, BitVec.toNat_setWidth, BitVec.toNat_ofNat]; omega
        have h1 := h.set (z := .x) hq p0
        have g1 : ((v.write .x q ((BitVec.ofNat 16 (n / 65536 ^ 0 % 65536)).setWidth 64 <<< (16 * 0))).gpr q).toNat = n % 65536 ^ 1 := by
          simp only [State.write, ite_true, BitVec.setWidth_eq]; exact p0
        have := parts h1 hq (n := n) (i := 1) (by omega) g1
          ((if n / 65536 ^ 2 % 65536 ≠ 0 then [.vg (.movk .x q (BitVec.ofNat 16 (n / 65536 ^ 2 % 65536)) 2)] else []) ++
            ((if n / 65536 ^ 3 % 65536 ≠ 0 then [.vg (.movk .x q (BitVec.ofNat 16 (n / 65536 ^ 3 % 65536)) 3)] else []) ++ [])) (r := s.set d n)
          fun v2 h2 g2 => parts h2 hq (by omega) g2 _ fun v3 h3 g3 => parts h3 hq (by omega) g3 _ fun v4 h4 _ => ⟨v4, rfl, by
            rw [set_set, set_set, set_set, Nat.mod_eq_of_lt (by omega)] at h4; exact h4⟩
        obtain ⟨v', a, b⟩ := this
        refine ⟨v', ?_, b⟩
        simp only [many, vexec, exec, Size.bits, show 16 * 0 < 64 by omega, ite_true, Option.bind_some]
        rw [← a]
        congr 1
        by_cases c1 : n / 65536 ^ 1 % 65536 = 0 <;> by_cases c2 : n / 65536 ^ 2 % 65536 = 0 <;> by_cases c3 : n / 65536 ^ 3 % 65536 = 0 <;>
          simp only [List.filter, List.map, c1, c2, c3, ne_eq, not_true_eq_false, not_false_eq_true, decide_true, decide_false, ite_true, ite_false,
            List.nil_append, List.cons_append]
      · cases t

/-- A load at an offset that the instruction holds, from any register, and a store. -/
theorem ldI_ok {v : State} {b q : Reg} {w o : Nat} {j} (hj : ldI w q b (.u o) = some j) (c : o % w = 0 ∧ o < 4096 * w)
    (pr : InRegions (v.rd ++ v.wr) (v.gpr b + BitVec.ofNat 64 o) w) :
    ∃ (z : Size) (u : BitVec z.bits), vexec j v = some (v.write z q u) ∧ u.toNat = (v.mem.read (v.gpr b + BitVec.ofNat 64 o) w).toNat := by
  match w, hj with
  | 1, hj =>
    cases hj
    refine ⟨.w, (v.mem.read (v.gpr b + BitVec.ofNat 64 o) 1).setWidth 32, by simp only [vexec, exec, addr, c, and_self, ite_true, Option.bind_some, State.load, pr, Option.map_some], ?_⟩
    rw [BitVec.toNat_setWidth]; exact Nat.mod_eq_of_lt (Nat.lt_of_lt_of_le (BitVec.isLt _) (by decide))
  | 2, hj =>
    cases hj
    refine ⟨.w, (v.mem.read (v.gpr b + BitVec.ofNat 64 o) 2).setWidth 32, by simp only [vexec, exec, addr, c, and_self, ite_true, Option.bind_some, State.load, pr, Option.map_some], ?_⟩
    rw [BitVec.toNat_setWidth]; exact Nat.mod_eq_of_lt (Nat.lt_of_lt_of_le (BitVec.isLt _) (by decide))
  | 4, hj => cases hj; exact ⟨.w, _, by simp only [vexec, exec, Size.bytes, addr, c, and_self, ite_true, Option.bind_some, State.load, pr, Option.map_some]; rfl, rfl⟩
  | 8, hj => cases hj; exact ⟨.x, _, by simp only [vexec, exec, Size.bytes, addr, c, and_self, ite_true, Option.bind_some, State.load, pr, Option.map_some]; rfl, rfl⟩
theorem stI_ok {v : State} {b q : Reg} {w o : Nat} {j} (hj : stI w q b (.u o) = some j) (c : o % w = 0 ∧ o < 4096 * w)
    (pr : InRegions v.wr (v.gpr b + BitVec.ofNat 64 o) w) :
    ∃ u : BitVec (8 * w), vexec j v = some { v with mem := v.mem.write (v.gpr b + BitVec.ofNat 64 o) w u } ∧ u.toNat = (v.gpr q).toNat % 2 ^ (8 * w) := by
  match w, hj with
  | 1, hj | 2, hj | 4, hj | 8, hj =>
    cases hj
    refine ⟨_, by simp only [vexec, exec, Size.bytes, addr, c, and_self, ite_true, Option.bind_some, State.store, pr]; rfl, ?_⟩
    simp only [State.read, Size.bits, Size.bytes, BitVec.toNat_setWidth] <;> omega
/-- The address of a load or a store whose offset is added in two parts, `x` first. -/
theorem two_at (h : Rel W L P v0 v s) {a : Adr} {b : Reg} (hb : reg a.b = some b) (c1 : a.x.isNone = true) (c2 : a.n = 0) {x y : Nat} (e : a.d = x + y) :
    (v.gpr b + BitVec.ofNat 64 x + BitVec.ofNat 64 y).toNat = s.ea a := by
  obtain ⟨b', x', d, n, z⟩ := a
  cases x' with
  | some => cases c1
  | none =>
    dsimp only at *; subst c2 e
    simp only [St.ea, St.idx, BitVec.toNat_add, BitVec.toNat_ofNat, h.g hb]; cases z <;> simp only [Asm.Sc.mul] <;> omega
/-- With a number of 16 bits in the register that Go's assembler keeps for itself. -/
theorem Rel.small (h : Rel W L P v0 v s) {k : Nat} (hk : k < 65536) : let v' := v.write .x ARM64.tmp ((BitVec.ofNat 16 k).setWidth 64 <<< (16 * 0))
    Rel W L P v0 v' s ∧ (v'.read .x ARM64.tmp).toNat = k ∧ ∀ {n : R} {p : Reg}, reg n = some p → (v'.read .x p).toNat = s.get n := by
  refine ⟨h.tmp (z := .x), ?_, fun hp => ?_⟩
  · rw [rx]; simp only [State.write, ite_true, BitVec.setWidth_eq, Nat.mul_zero, BitVec.shiftLeft_zero, BitVec.toNat_setWidth, BitVec.toNat_ofNat, Size.bits]; omega
  · rw [rx]; simp only [State.write, reg_tmp hp, ite_false, h.g hp]
/-- Such a load, and such a store. -/
theorem ld_two (X : Fixed W L P v.rd v.wr) (h : Rel W L P v0 v s) {w : Nat} {d : R} {a : Adr} {p q : Reg} (hp : reg a.b = some p) (hq : reg d = some q)
    (o : Rd W (s.ea a) w) (hw : 0 < w) (c1 : a.x.isNone = true) (c2 : a.n = 0) {x y : Nat} (e : a.d = x + y) (cy : y % w = 0 ∧ y < 4096 * w) {i j : VI}
    (hi : vexec i v = some (v.write .x tmp (v.gpr p + BitVec.ofNat 64 x))) (hj : ldI w q tmp (.u y) = some j) :
    ∃ v', many vexec [i, j] v = some v' ∧ Rel W L P v0 v' (s.set d (le s.m (s.ea a) w)) := by
  have ha := two_at h hp c1 c2 e
  have g : (v.write .x tmp (v.gpr p + BitVec.ofNat 64 x)).gpr tmp = v.gpr p + BitVec.ofNat 64 x := by simp only [State.write, ite_true, BitVec.setWidth_eq]
  have pr := (h.mr.ld X ha o hw).1
  have r := h.mr.le X ha o hw
  obtain ⟨z, u, e1, e2⟩ := ldI_ok (v := v.write .x tmp (v.gpr p + BitVec.ofNat 64 x)) hj cy (by rw [g]; exact pr)
  refine ⟨_, by simp only [many, hi, Option.bind_some, e1]; rfl, (h.tmp (z := .x)).set hq ?_⟩
  rw [e2, g]; exact r
theorem st_two (X : Fixed W L P v.rd v.wr) (h : Rel W L P v0 v s) {w : Nat} {n : R} {a : Adr} {p q : Reg} (hp : reg a.b = some p) (hq : reg n = some q)
    (o : Wr W (s.ea a) w) (hw : 0 < w) (c1 : a.x.isNone = true) (c2 : a.n = 0) {x y : Nat} (e : a.d = x + y) (cy : y % w = 0 ∧ y < 4096 * w) {i j : VI}
    (hi : vexec i v = some (v.write .x tmp (v.gpr p + BitVec.ofNat 64 x))) (hj : stI w q tmp (.u y) = some j) :
    ∃ v', many vexec [i, j] v = some v' ∧ Rel W L P v0 v' { s with m := put s.m (s.ea a) w (byteOf (s.get n)) } := by
  have ha := two_at h hp c1 c2 e
  have g : (v.write .x tmp (v.gpr p + BitVec.ofNat 64 x)).gpr tmp = v.gpr p + BitVec.ofNat 64 x := by simp only [State.write, ite_true, BitVec.setWidth_eq]
  obtain ⟨pr, r⟩ := h.mr.st X ha o hw
  obtain ⟨u, e1, e2⟩ := stI_ok (v := v.write .x tmp (v.gpr p + BitVec.ofNat 64 x)) hj cy (by rw [g]; exact pr)
  refine ⟨_, by simp only [many, hi, Option.bind_some, e1]; rfl, ?_⟩
  rw [g]
  refine (h.tmp (z := .x)).mem (r u _ fun j hj => byteOf_low ?_ hj)
  rw [e2]; simp only [State.write, reg_tmp hq, ite_false, h.g hq]
/-- The same of a step that may be several instructions. -/
theorem sims (X : Fixed W L P v0.rd v0.wr) (gl : ∀ k n, L.sym k = some n → (v0.syms n).toNat = W.glob k) (h : Rel W L P v0 v s) {i : I} (o : ok W s i) {js} (t : multi L i = some js) :
    ∃ v', many vexec js v = some v' ∧ Rel W L P v0 v' (next W s i) := by
  have X' : Fixed W L P v.rd v.wr := by rw [h.k.1, h.k.2.1]; exact X
  have single : ∀ {i : I}, ok W s i → (trans L i).map ([·]) = some js → ∃ v', many vexec js v = some v' ∧ Rel W L P v0 v' (next W s i) := by
    intro i o t
    obtain ⟨j, t', rfl⟩ := Option.map_eq_some_iff.mp t
    obtain ⟨v', e, r⟩ := sim X gl h o t'
    exact ⟨v', by simp only [many, e, Option.bind_some], r⟩
  unfold multi at t
  split at t
  · simp only [bind, Option.bind_eq_some_iff] at t; obtain ⟨q, hq, t⟩ := t; exact const_ok h hq t
  · split at t
    · next c =>
      untr ⟨q, hq, rfl⟩
      rename_i a k
      have p0 : ((BitVec.ofNat 16 (k % 65536)).setWidth 32 <<< (16 * 0)).toNat = k % 65536 := by
        simp only [Nat.mul_zero, BitVec.shiftLeft_zero, BitVec.toNat_setWidth, BitVec.toNat_ofNat]; omega
      have m := movk_eq (n := 32) (i := 1) (by omega) ((BitVec.ofNat 16 (k % 65536)).setWidth 32 <<< (16 * 0)) (BitVec.ofNat 16 (k / 65536)) (by rw [p0]; omega)
      rw [p0, BitVec.toNat_ofNat, show k % 65536 + k / 65536 % 2 ^ 16 * 2 ^ (16 * 1) = k by omega] at m
      have h1 := (h.tmp (z := .w) (w := (BitVec.ofNat 16 (k % 65536)).setWidth 32 <<< (16 * 0))).tmp (z := .w)
        (w := ((BitVec.ofNat 16 (k % 65536)).setWidth 32 <<< (16 * 0) &&& ~~~((0xFFFF : BitVec 32) <<< (16 * 1))) |||
          ((BitVec.ofNat 16 (k / 65536)).setWidth 32 <<< (16 * 1)))
      refine ⟨_, ?_, cmp_rel32 h1 (gz h1 .d hq) (b := ((BitVec.ofNat 16 (k % 65536)).setWidth 32 <<< (16 * 0) &&& ~~~((0xFFFF : BitVec 32) <<< (16 * 1))) |||
          ((BitVec.ofNat 16 (k / 65536)).setWidth 32 <<< (16 * 1))) (by rw [m]; simp only [Sz.opd, St.src]; omega)⟩
      simp only [many, vexec, exec, Size.bits, show 16 * 0 < 32 by omega, show 16 * 1 < 32 by omega, ite_true, Option.bind_some]
      simp only [State.read, State.write, ite_true, Size.bits, BitVec.setWidth_setWidth_of_le, BitVec.setWidth_eq, Nat.reduceLeDiff, size]
    · exact single o t
  · split at t
    · next c =>
      untr ⟨q, hq, p, hp, rfl⟩
      rename_i d n k
      obtain ⟨h1, gk, gp⟩ := h.small (k := k) (by omega)
      refine ⟨_, by simp only [many, vexec, exec, Size.bits, show 16 * 0 < 64 by omega, ite_true, Option.bind_some]; rfl, (h1.set (z := .x) hq ?_).nofl⟩
      rw [BitVec.toNat_add, gk, gp hp]; rfl
    split at t
    · next c =>
      untr ⟨q, hq, p, hp, q', hq', q'', hq'', rfl⟩
      cases hq.symm.trans hq'; cases hq.symm.trans hq''
      rename_i d n k _
      have hi : k / 4096 < 4096 := by omega
      have lo : k % 4096 < 4096 := by omega
      refine ⟨_, by simp only [many, vexec, exec, hi, lo, ite_true, Option.bind_some]; rfl, ?_⟩
      have e1 : (v.read .x p + BitVec.ofNat _ (k % 4096)).toNat = (s.get n + k % 4096) % W64 := by
        rw [rx, BitVec.toNat_add, h.g hp, of_lt lo (by decide)]; rfl
      have h1 := h.set (z := .x) hq e1
      have h2 := (h1.set (z := .x) (w := (v.write .x q (v.read .x p + BitVec.ofNat _ (k % 4096))).read .x q + BitVec.ofNat _ (k / 4096 * 4096)) hq rfl).nofl
      rw [set_set] at h2
      have e3 : ((v.write .x q (v.read .x p + BitVec.ofNat _ (k % 4096))).read .x q + BitVec.ofNat _ (k / 4096 * 4096)).toNat =
          (s.get n + k) % W64 := by
        rw [rx, BitVec.toNat_add, h1.g hq, get_set, ite_eq_left rfl, BitVec.toNat_ofNat, show k / 4096 * 4096 % 2 ^ 64 = k / 4096 * 4096 by omega]; show _ % 18446744073709551616 = _; omega
      rw [e3] at h2; exact h2
    · exact single o t
  · split at t
    · next c =>
      untr ⟨q, hq, p, hp, rfl⟩
      rename_i d n k
      obtain ⟨h1, gk, gp⟩ := h.small (k := k) (by omega)
      refine ⟨_, by simp only [many, vexec, exec, Size.bits, show 16 * 0 < 64 by omega, ite_true, Option.bind_some]; rfl, (h1.set (z := .x) hq ?_).nofl⟩
      exact (BitVec.toNat_or ..).trans (by rw [gk, gp hp])
    · exact single o t
  · split at t
    · next c =>
      untr ⟨q, hq, p, hp, rfl⟩
      rename_i d n k
      obtain ⟨h1, gk, gp⟩ := h.small (k := k) (by omega)
      refine ⟨_, by simp only [many, vexec, exec, Size.bits, show 16 * 0 < 64 by omega, ite_true, Option.bind_some]; rfl, (h1.set (z := .x) hq ?_).nofl⟩
      rw [sub_toNat, gk, gp hp]
    split at t
    · next c =>
      untr ⟨q, hq, p, hp, q', hq', q'', hq'', rfl⟩
      cases hq.symm.trans hq'; cases hq.symm.trans hq''
      rename_i d n k _
      have hi : k / 4096 < 4096 := by omega
      have lo : k % 4096 < 4096 := by omega
      refine ⟨_, by simp only [many, vexec, exec, hi, lo, ite_true, Option.bind_some]; rfl, ?_⟩
      have e1 : (v.read .x p - BitVec.ofNat _ (k % 4096)).toNat = (((s.get n : Int) - (k % 4096 : Nat)) % W64).toNat := by
        rw [rx, sub_toNat, h.g hp, of_lt lo (by decide)]
      have h1 := h.set (z := .x) hq e1
      have e2 := gz h1 .q hq
      have h2 := (h1.set (z := .x) (w := (v.write .x q (v.read .x p - BitVec.ofNat _ (k % 4096))).read .x q - BitVec.ofNat _ (k / 4096 * 4096)) hq rfl).nofl
      rw [set_set] at h2
      have e3 : ((v.write .x q (v.read .x p - BitVec.ofNat _ (k % 4096))).read .x q - BitVec.ofNat _ (k / 4096 * 4096)).toNat =
          (((s.get n : Int) - k) % W64).toNat := by
        rw [rx, sub_toNat, h1.g hq, get_set, ite_eq_left rfl, BitVec.toNat_ofNat, show k / 4096 * 4096 % 2 ^ 64 = k / 4096 * 4096 by omega]; omega
      rw [e3] at h2; exact h2
    · exact single o t
  · split at t
    · next c =>
      untr ⟨p, hp, q, hq, j, hj, rfl⟩
      rename_i w d a
      simp only [near, decide_eq_true_eq] at c; obtain ⟨c0, c1, c2, c3, c4⟩ := c
      exact ld_two X' h hp hq o (show 0 < w by omega) c1 c2 (Nat.sub_add_cancel (by omega)).symm ⟨Nat.mul_mod_left .., by omega⟩
        (by simp only [vexec, exec, rx, show a.d - 4095 * w < 4096 by omega, ite_true]) hj
    split at t
    · next c =>
      untr ⟨p, hp, q, hq, j, hj, rfl⟩
      rename_i w d a _
      simp only [far, decide_eq_true_eq] at c; obtain ⟨c0, c1, c2, c3, c4, c5⟩ := c
      exact ld_two X' h hp hq o (show 0 < w by omega) c1 c2 (Nat.div_add_mod' ..).symm ⟨c4, by omega⟩
        (by simp only [vexec, exec, RegShift.eval, rx, show a.d / 4096 < 4096 by omega, ite_true]) hj
    · exact single o t
  · split at t
    · next c =>
      untr ⟨p, hp, q, hq, j, hj, rfl⟩
      rename_i w a n
      simp only [near, decide_eq_true_eq] at c; obtain ⟨c0, c1, c2, c3, c4⟩ := c
      exact st_two X' h hp hq o (show 0 < w by omega) c1 c2 (Nat.sub_add_cancel (by omega)).symm ⟨Nat.mul_mod_left .., by omega⟩
        (by simp only [vexec, exec, rx, show a.d - 4095 * w < 4096 by omega, ite_true]) hj
    split at t
    · next c =>
      untr ⟨p, hp, q, hq, j, hj, rfl⟩
      rename_i w a n _
      simp only [far, decide_eq_true_eq] at c; obtain ⟨c0, c1, c2, c3, c4, c5⟩ := c
      exact st_two X' h hp hq o (show 0 < w by omega) c1 c2 (Nat.div_add_mod' ..).symm ⟨c4, by omega⟩
        (by simp only [vexec, exec, RegShift.eval, rx, show a.d / 4096 < 4096 by omega, ite_true]) hj
    · exact single o t
  · exact single o t

/-- A machine of the proof's model that describes `v`. -/
def absSt (v : State) (rt : Nat) (first : Nat := 0) (last : Nat := 0) : St where
  ax := (v.gpr .x0).toNat
  cx := (v.gpr .x1).toNat
  dx := (v.gpr .x2).toNat
  bx := (v.gpr .x3).toNat
  si := (v.gpr .x5).toNat
  di := (v.gpr .x6).toNat
  r8 := (v.gpr .x7).toNat
  r9 := (v.gpr .x8).toNat
  r10 := (v.gpr .x9).toNat
  r11 := (v.gpr .x10).toNat
  r12 := (v.gpr .x11).toNat
  r13 := (v.gpr .x12).toNat
  r14 := (v.gpr .x13).toNat
  r15 := (v.gpr .x14).toNat
  t1 := (v.gpr .x15).toNat
  t2 := (v.gpr .x16).toNat
  bp := first
  f0 := (v.gpr .x21).toNat
  f1 := (v.gpr .x22).toNat
  f2 := (v.gpr .x19).toNat
  f3 := (v.gpr .x20).toNat
  f4 := (v.gpr .x23).toNat
  g := fun n => if n = 5 then last else ((reg (.g n)).elim 0 fun q => (v.gpr q).toNat)
  v := fun n j => (v.v (xreg (.v n))).extractLsb' (8 * j) 8
  x0 := fun j => (v.v .v0).extractLsb' (8 * j) 8
  x1 := fun j => (v.v .v1).extractLsb' (8 * j) 8
  x2 := fun j => (v.v .v2).extractLsb' (8 * j) 8
  x3 := fun j => (v.v .v3).extractLsb' (8 * j) 8
  x4 := fun j => (v.v .v4).extractLsb' (8 * j) 8
  x5 := fun j => (v.v .v5).extractLsb' (8 * j) 8
  zf := some v.zf
  cf := some !v.c
  lf := none
  m := flat v.mem
  rt := rt
  zs := ⟨fun _ => 0, fun _ => 0, fun _ => 0⟩

/-- What Go's code keeps in registers across an assembly function: the stack pointer, `g`, the frame pointer and the return address. -/
def Kept (v t : State) : Prop := t.sp = v.sp ∧ t.gpr .x28 = v.gpr .x28 ∧ t.gpr .x29 = v.gpr .x29 ∧ t.gpr .x30 = v.gpr .x30

/-- **A run of the proof's machine is one of Verified Garbage's.** Both start with what `X` and `mr` say of the memory. -/
theorem run_vg {Lab : Type} {code : Lab → List (Ln Lab)} (all : Whole L code) {l : Lab} {Q : St → Prop} {v : State} {rt : Nat} {sl : Nat → Nat}
    (hP : v.sp.toNat + L.sp = P) (X : Fixed W L P v.rd v.wr) (mr : MRel W L P v.mem (flat v.mem) rt sl)
    (gl : ∀ k n, L.sym k = some n → (v.syms n).toNat = W.glob k)
    (r : Run code W Q (code l) (absSt v rt (sl 0) (sl (L.slots - 1)))) :
    VRun vexec eval (vcode L code) (fun t => ∃ u sl, Q u ∧ MRel W L P t.mem u.m u.rt sl ∧ Kept v t) (vcode L code l) v := by
  have h : Rel W L P v v (absSt v rt (sl 0) (sl (L.slots - 1))) :=
    ⟨fun {r q} hr => by
        cases r
        case g n => simp only [St.get, absSt, hr, Option.elim]; exact (ite_eq_right (fun e => by subst e; cases hr)).symm
        all_goals cases hr <;> rfl, fun x j _ => by cases x <;> rfl, mr.slots fun k hk => by
        simp only [sls, absSt, ite_true]; split
        · next e => rw [e]
        · split
          · next e => rw [e]
          · exact (mr.slot k hk).symm, yes rfl, yes' (by simp [absSt]), fun _ q => (by cases q),
      hP, ⟨rfl, rfl, rfl, fun _ _ _ => rfl⟩, rfl⟩
  exact (Run.link (R := Rel W L P v) (fun h o t => sims X gl h o t) (fun h e t => csim h e t) all r h (all _)).mono
    fun t ⟨u, q, g⟩ => ⟨u, _, q, g.mr, g.k.2.2.1, g.k.2.2.2 _ (fun r hr => by have := un_reg hr; simp at this) (by decide),
      g.k.2.2.2 _ (fun r hr => by have := un_reg hr; simp at this) (by decide), g.k.2.2.2 _ (fun r hr => by have := un_reg hr; simp at this) (by decide)⟩
end Minlz.ARM64
