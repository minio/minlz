import Minlz.ARM64.Vg
import Minlz.LinkBits
/-! `Rel` says when a state of the proof's machine describes one of Verified Garbage's arm64 machine, and the lemmas here that it still does
after the parts of an instruction. -/
set_option linter.unusedSimpArgs false
namespace Minlz.ARM64
open Minlz.Asm
open VG hiding Byte
open VG.AArch64 hiding Cond

/-- What the slots hold: registers of the proof's machine, and what they held at the start. -/
def sls (L : Lay) (P : Nat) (v0 : State) (s : St) (k : Nat) : Nat :=
  if k = 0 then s.bp else if k = last L then s.g 5 else if k = 11 ∧ L.slots = 12 then s.g 6
  else if h : k < last L ∧ last L ≤ k + 10 ∧ ¬ (L.slots = 12 ∧ k + 1 = last L) then s.g ⟨last L + 5 - k, by omega⟩ else (v0.mem.read (BitVec.ofNat 64 (P - L.low + 8 * k)) 8).toNat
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
  case g n => revert n; have : ∀ n : Fin 16, ∀ q, reg (.g n) = some q → un q = .g n ∧ q ≠ tmp ∧ q ≠ .x28 ∧ q ≠ .x29 ∧ q ≠ .x30 := by
                intro n q; cases q <;> revert n <;> decide
              intro n h; exact this n q h
  all_goals cases h <;> decide
theorem reg_none : ∀ {n : Fin 16}, 5 ≤ n.val → reg (.g n) = none := by decide
theorem reg_inj {a b : R} {p q : Reg} (h : reg a = some p) (h' : reg b = some q) : p = q ↔ a = b := by
  refine ⟨fun e => ?_, fun e => by subst e; exact Option.some.inj (h.symm.trans h')⟩
  subst e; rw [← (un_reg h).1, (un_reg h').1]
theorem unx_xreg (a : X) : unx (xreg a) = a := by cases a <;> first | rfl | (rename_i n; revert n; decide)
theorem xreg_inj {a b : X} : xreg a = xreg b ↔ a = b := ⟨fun h => by rw [← unx_xreg a, h, unx_xreg], fun h => by rw [h]⟩
theorem succ_xreg {a b : X} (h : succ a = some b) : (xreg a).succ = xreg b := by
  have e : ∀ q : VReg, xreg (unx q) = q := fun q => by cases q <;> rfl
  unfold succ at h; split at h
  · cases h
  · cases h; exact (e _).symm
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
    have e2 : ∀ m : Fin 16, 5 ≤ m.val → (s.set d n).g m = s.g m := fun m hm => by
      cases d
      case g j => exact ite_eq_right (fun e => (by subst e; rw [reg_none hm] at hd; cases hd))
      all_goals rfl
    funext k; unfold sls; rw [e1, e2 5 (by decide), e2 6 (by decide)]
    split; · rfl
    split; · rfl
    split; · rfl
    split
    · exact e2 _ (by show 5 ≤ last L + 5 - k; omega)
    · rfl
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

/-- The slots that the machine names. -/
theorem slot_g {k : Nat} {n : Fin 16} (h : slot L (.g n) = some k) : (n = 5 ∧ k = last L) ∨ (n = 6 ∧ k = 11 ∧ L.slots = 12) ∨
    (6 ≤ n.val ∧ ¬ (n.val = 6 ∧ L.slots = 12) ∧ n.val ≤ last L + 4 ∧ k = last L + 5 - n.val) := by
  simp only [slot] at h; split at h
  · cases h
  split at h
  · next c => cases h; exact .inl ⟨Fin.ext c, rfl⟩
  split at h
  · next c => cases h; exact .inr (.inl ⟨Fin.ext c.1, rfl, c.2⟩)
  split at h
  · next c => cases h; exact .inr (.inr ⟨by omega, by assumption, c, rfl⟩)
  · cases h
theorem last_eq (hL : 2 ≤ L.slots) : 1 ≤ last L ∧ last L < L.slots ∧ (L.slots = 12 → last L = 10) := by unfold last; split <;> omega
theorem slot_eq {a : R} {k : Nat} (h : slot L a = some k) (hL : 2 ≤ L.slots) : sls L P v0 s k = s.get a ∧ k < L.slots ∧ reg a = none := by
  have l0 := last_eq hL
  cases a
  case bp => cases h; exact ⟨by simp [sls], by omega, rfl⟩
  case g n =>
    have := n.isLt
    rcases slot_g h with ⟨rfl, rfl⟩ | ⟨rfl, rfl, c⟩ | ⟨c1, c2, c3, rfl⟩
    · exact ⟨by unfold sls; rw [ite_eq_right (by omega), ite_eq_left rfl], by omega, rfl⟩
    · exact ⟨by unfold sls; rw [ite_eq_right (by decide), ite_eq_right (by omega), ite_eq_left ⟨rfl, c⟩], by omega, rfl⟩
    · refine ⟨?_, by omega, reg_none (by omega)⟩
      unfold sls; rw [ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_right (by omega), dite_eq_left (by omega)]
      exact congrArg s.g (Fin.ext (show last L + 5 - (last L + 5 - n.val) = n.val by omega))
  all_goals cases h
/-- A store to a slot. -/
theorem Rel.slt (h : Rel W L P v0 v s) (X : Fixed W L P v.rd v.wr) (hL : 2 ≤ L.slots) {d : R} {k : Nat} (hd : slot L d = some k) {w : BitVec 64} {n : Nat}
    (e : w.toNat = n) {a : Addr} (ha : a.toNat = P - L.low + 8 * k) :
    InRegions v.wr a 8 ∧ Rel W L P v0 { v with mem := v.mem.write a 8 w } (s.set d n) := by
  obtain ⟨_, k1, dn⟩ := slot_eq (s := s) (P := P) (v0 := v0) hd hL
  have l0 := last_eq hL
  obtain ⟨p, r⟩ := h.mr.sst X k1 ha w
  have c : (∀ x, (s.set d n).getx x = s.getx x) ∧ (s.set d n).m = s.m ∧ (s.set d n).rt = s.rt ∧ (s.set d n).zf = s.zf ∧ (s.set d n).cf = s.cf ∧ (s.set d n).lf = s.lf := by
    cases d <;> exact ⟨fun x => by cases x <;> rfl, rfl, rfl, rfl, rfl, rfl⟩
  obtain ⟨c0, c1, c2, c3, c4, c5⟩ := c
  refine ⟨p, ⟨fun {r q} hr => ?_, fun x j hj => c0 x ▸ h.x x j hj, ?_, c3 ▸ h.zf, c4 ▸ h.cf, c5 ▸ h.lf, h.sp, h.k, h.sy⟩⟩
  · rw [get_set, ite_eq_right (fun q => by subst q; rw [dn] at hr; cases hr)]; exact h.g hr
  · rw [c1, c2]
    refine r.slots fun j hj => ?_
    rw [e]
    cases d
    case bp => cases hd; simp only [sls]; by_cases c : j = 0 <;> simp only [c, ite_true, ite_false]
    case g m _ =>
      have := m.isLt; have f5 : ((5 : Fin 16) : Nat) = 5 := rfl; have f6 : ((6 : Fin 16) : Nat) = 6 := rfl
      rcases slot_g hd with ⟨rfl, rfl⟩ | ⟨rfl, rfl, c⟩ | ⟨c1, c2, c3, rfl⟩ <;>
      · simp only [sls, Fin.ext_iff, Fin.isValue]
        repeat' split
        all_goals first | rfl | omega | exact absurd trivial (by assumption)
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
    obtain ⟨q, hq, rfl⟩ := t; subst e; simp only [eval, rx, bne, beq_zero, dec_zero, h.g hq]
  case odd | even =>
    simp only [ctrans, Option.map_eq_some_iff] at t; simp only [holds, Option.some.injEq] at e
    obtain ⟨q, hq, rfl⟩ := t; subst e; simp only [eval, rx, show 0 < 64 by decide, ite_true, BitVec.getLsbD, Nat.testBit_zero, h.g hq]; try simp
  case bit b k r =>
    simp only [ctrans] at t; split at t
    · next c =>
      obtain ⟨q, hq, rfl⟩ := Option.map_eq_some_iff.mp t; simp only [holds, Option.some.injEq] at e
      subst e; cases b <;> simp [eval, rx, c, BitVec.getLsbD, Nat.testBit_eq_decide_div_mod_eq, h.g hq]
    · cases t
  all_goals first | (cases t; done) | (cases t; exact congrArg some (flsim h e rfl))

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
end Minlz.ARM64
