import Minlz.Link
import Minlz.AMD64.Vg
import Minlz.LinkBits
import Minlz.Elements
/-! How a state of the proof's machine describes one of Verified Garbage's x86-64 machine. -/
set_option linter.unusedSimpArgs false
namespace Minlz.AMD64
open Minlz.Asm
open VG hiding Byte
open VG.X86_64 hiding Src Cond

/-- The register of the proof's machine that slot `k` is. -/
def slotR (u : Bool) (k : Nat) : R := if u then match k with
  | 0 => .f4 | 1 => .g 0 | 2 => .g 2 | 3 => .g 3 | 4 => .g 4 | 5 => .g 5 | 6 => .f0 | 7 => .f1 | 8 => .f2 | 9 => .f3 | 10 => .g 1
  | 11 => .g 6 | 12 => .g 7 | 13 => .g 8 | 14 => .g 9 | 15 => .g 10 | 16 => .g 11 | 17 => .g 12 | 18 => .g 13 | 19 => .g 14 | 20 => .g 15 | 21 => .g 16 | 22 => .g 17 | 23 => .g 18 | 24 => .g 19 | 25 => .g 20 | 26 => .g 21 | 27 => .g 22 | 28 => .g 23 | 29 => .g 24 | _ => .g 25
  else match k with
  | 0 => .f0 | 1 => .f1 | 2 => .f2 | 3 => .f3 | 4 => .f4
  | 5 => .g 0 | 6 => .g 1 | 7 => .g 2 | 8 => .g 3 | 9 => .g 4 | 10 => .g 5 | 11 => .g 6 | 12 => .g 7 | 13 => .g 8 | 14 => .g 9 | 15 => .g 10 | 16 => .g 11 | 17 => .g 12 | 18 => .g 13 | 19 => .g 14 | 20 => .g 15 | 21 => .g 16 | 22 => .g 17 | 23 => .g 18 | 24 => .g 19 | 25 => .g 20 | 26 => .g 21 | 27 => .g 22 | 28 => .g 23 | 29 => .g 24 | _ => .g 25
/-- What is in slot `k`: first come the arrays. -/
def slv (L : Lay) (s : St) (k : Nat) : Nat := if k < L.arr then le s.zs.a (8 * k) 8 else s.get (slotR L.up (k - L.arr))
theorem slv_congr {L : Lay} {s t : St} (g : ∀ k, s.get (slotR L.up k) = t.get (slotR L.up k)) (z : s.zs = t.zs) (k : Nat) : slv L s k = slv L t k := by simp only [slv, g, z]
theorem slv_at {L : Lay} {s : St} {k : Nat} : slv L s (L.arr + k) = s.get (slotR L.up k) := by rw [slv, ite_eq_right (by omega), Nat.add_sub_cancel_left]
/-- Byte `j` of a vector register, of the low 32. -/
def vb (v : State) (x : XReg) (j : Nat) : Asm.Byte := if j < 16 then byte (v.xmm x) j else byte (v.ymmHi x) (j - 16)
/-- `s` describes the machine `v`, which began as `v0`. Go's arguments are at `P`. -/
structure Rel (W : World) (L : Lay) (P : Nat) (v0 v : State) (s : St) : Prop where
  g : ∀ {r q}, reg r = some q → (v.gpr q).toNat = s.get r
  x : ∀ {x q}, xreg x = some q → ∀ j, j < L.vec → s.getx x j = vb v q j
  mr : MRel W L P v.mem s.m s.rt (slv L s)
  zf : ∀ b, s.zf = some b → v.zf = some b
  cf : ∀ b, s.cf = some b → v.cf = some b
  lf : ∀ b, s.lf = some b → ∃ g o, v.sf = some g ∧ v.of = some o ∧ (g != o) = b
  sp : (v.gpr .rsp).toNat + L.sp = P ∧ (v.gpr .rsp).toNat = s.t2
  k : v.rd = v0.rd ∧ v.wr = v0.wr ∧ v.gpr .rsp = v0.gpr .rsp
  sy : v.syms = v0.syms
  zr : L.vec = 0 → (∀ r, zmm v (zreg r) = s.zs.z r) ∧ ∀ k, v.kreg (kreg k) = s.zs.k k

variable {W : World} {L : Lay} {P : Nat} {v0 v : State} {s : St}

theorem reg_inj {a b : R} {p q : Reg} (h : reg a = some p) (h' : reg b = some q) : p = q ↔ a = b := by
  refine ⟨fun e => ?_, fun e => by subst e; exact Option.some.inj (h.symm.trans h')⟩
  subst e; cases a <;> cases h <;> cases b <;> first | rfl | cases h'
theorem reg_sp {a : R} {q : Reg} (h : reg a = some q) : ¬ Reg.rsp = q := by
  intro e; subst e; cases a <;> cases h
theorem slot_reg {u : Bool} {a : R} {q : Reg} (h : reg a = some q) (k : Nat) : slotR u k ≠ a := by
  intro e; subst e; revert h; unfold slotR; split <;> split <;> intro h <;> cases h
theorem slot_eq {u : Bool} {a : R} {k : Nat} (h : slot u a = some k) : slotR u k = a ∧ k < 31 := by
  cases a
  case g n => cases h; revert n; cases u <;> decide
  all_goals cases h <;> cases u <;> exact ⟨rfl, by decide⟩
theorem slot_inj {u : Bool} {j k : Nat} (hj : j < 31) (hk : k < 31) : slotR u j = slotR u k ↔ j = k := by
  have : ∀ a < 31, ∀ b < 31, (slotR u a = slotR u b ↔ a = b) := by cases u <;> decide +kernel
  exact this j hj k hk
def unx : XReg → X
  | .xmm0 => .x0 | .xmm1 => .x1 | .xmm2 => .x2 | .xmm3 => .x3 | .xmm4 => .x4 | .xmm5 => .x5 | .xmm6 => .v 0 | .xmm7 => .v 1 | .xmm8 => .v 2
  | .xmm9 => .v 3 | .xmm10 => .v 4 | .xmm11 => .v 5 | .xmm12 => .v 6 | .xmm13 => .v 7 | .xmm14 => .v 8 | .xmm15 => .v 9
theorem unx_xreg {a : X} {q : XReg} (h : xreg a = some q) : unx q = a := by
  cases a
  case v n => revert h; revert n; cases q <;> decide
  all_goals cases h; rfl
theorem xreg_inj {a b : X} {p q : XReg} (h : xreg a = some p) (h' : xreg b = some q) : p = q ↔ a = b :=
  ⟨fun e => by rw [← unx_xreg h, e, unx_xreg h'], fun e => by subst e; exact Option.some.inj (h.symm.trans h')⟩

theorem Rel.set (h : Rel W L P v0 v s) {d : R} {q : Reg} (hd : reg d = some q) {w : BitVec 64} {n : Nat} (e : w.toNat = n) :
    Rel W L P v0 (v.setReg q w) (s.set d n) := by
  have c : (∀ x, (s.set d n).getx x = s.getx x) ∧ (s.set d n).m = s.m ∧ (s.set d n).rt = s.rt ∧ (s.set d n).zf = s.zf ∧ (s.set d n).cf = s.cf ∧ (s.set d n).lf = s.lf := by
    cases d <;> exact ⟨fun x => by cases x <;> rfl, rfl, rfl, rfl, rfl, rfl⟩
  obtain ⟨c0, c1, c2, c3, c4, c5⟩ := c
  refine ⟨fun {r p} hr => ?_, fun {x q} hx j hj => c0 x ▸ h.x hx j hj, by rw [c1, c2]; exact h.mr.slots fun k _ => slv_congr (fun k => by rw [get_set, ite_eq_right (slot_reg hd k)]) (set_zs ..).symm k, c3 ▸ h.zf, c4 ▸ h.cf, c5 ▸ h.lf, ?_, ?_, h.sy, fun e => by rw [set_zs]; exact h.zr e⟩
  · rw [get_set]; simp only [State.setReg, reg_inj hr hd]; split
    · exact e
    · exact h.g hr
  · simp only [State.setReg, reg_sp hd, ite_false]; exact ⟨h.sp.1, h.sp.2.trans (by cases d <;> first | rfl | cases hd)⟩
  · simp only [State.setReg, reg_sp hd, ite_false]; exact h.k
theorem Rel.set32 (h : Rel W L P v0 v s) {d : R} {q : Reg} (hd : reg d = some q) {w : BitVec 32} {n : Nat} (e : w.toNat = n) :
    Rel W L P v0 (v.setReg32 q w) (s.set d n) := h.set hd (by rw [BitVec.toNat_setWidth, e]; have := w.isLt; omega)

theorem Rel.fls (h : Rel W L P v0 v s) {z c l z' c' o g : Option Bool} (hz : ∀ b, z = some b → z' = some b)
    (hc : ∀ b, c = some b → c' = some b) (hl : ∀ b, l = some b → ∃ g1 o1, g = some g1 ∧ o = some o1 ∧ (g1 != o1) = b) :
    Rel W L P v0 (v.setFlags c' o z' g) (s.fl z c l) :=
  ⟨fun {r q} hr => (h.g hr).trans (by cases r <;> rfl), fun {x q} hx j hj => Eq.trans (by cases x <;> rfl) (h.x hx j hj), h.mr.slots fun k _ => slv_congr (fun k => by cases slotR L.up k <;> rfl) rfl k, hz, hc, hl, h.sp, h.k, h.sy, h.zr⟩
theorem Rel.fl (h : Rel W L P v0 v s) {z c z' c' o g : Option Bool} (hz : ∀ b, z = some b → z' = some b)
    (hc : ∀ b, c = some b → c' = some b) : Rel W L P v0 (v.setFlags c' o z' g) (s.fl z c) := h.fls hz hc fun _ q => by cases q
theorem set_fl {d n z c} : (s.set d n).fl z c = (s.fl z c).set d n := by cases d <;> rfl
theorem no {c' : Option Bool} : ∀ b, none = some b → c' = some b := fun _ q => by cases q
theorem yes {a b : Bool} (h : a = b) : ∀ c, some a = some c → some b = some c := by subst h; exact fun _ h => h

/-- A new vector register: `v'` is `v` but for the bytes of `d`. -/
theorem Rel.setv (h : Rel W L P v0 v s) (l0 : L.vec ≠ 0) {d : X} {r : XReg} (hd : xreg d = some r) {v' : State} {f : Nat → Asm.Byte} (e : ∀ j, j < L.vec → f j = vb v' r j)
    (o : ∀ x j, x ≠ r → vb v' x j = vb v x j) (e1 : v'.gpr = v.gpr) (e2 : v'.mem = v.mem) (e3 : v'.zf = v.zf ∧ v'.cf = v.cf ∧ v'.sf = v.sf ∧ v'.of = v.of)
    (e4 : v'.rd = v.rd ∧ v'.wr = v.wr ∧ v'.syms = v.syms) : Rel W L P v0 v' (s.setx d f) := by
  have c : (∀ r, (s.setx d f).get r = s.get r) ∧ (s.setx d f).m = s.m ∧ (s.setx d f).rt = s.rt ∧ (s.setx d f).zf = s.zf ∧ (s.setx d f).cf = s.cf ∧ (s.setx d f).lf = s.lf := by
    cases d <;> exact ⟨fun r => by cases r <;> rfl, rfl, rfl, rfl, rfl, rfl⟩
  obtain ⟨c0, c1, c2, c3, c4, c5⟩ := c
  obtain ⟨z1, z2, z3, z4⟩ := e3
  refine ⟨fun {r q} hr => by rw [e1]; exact (h.g hr).trans (c0 r).symm, fun {x q} hx j hj => ?_, by rw [c1, c2, e2]; exact h.mr.slots fun k _ => slv_congr (fun k => (c0 _).symm) (setx_zs ..).symm k,
    by rw [c3, z1]; exact h.zf, by rw [c4, z2]; exact h.cf, by rw [c5, z3, z4]; exact h.lf, by rw [e1]; exact ⟨h.sp.1, h.sp.2.trans (c0 .t2).symm⟩, by rw [e4.1, e4.2.1, e1]; exact h.k, by rw [e4.2.2]; exact h.sy, fun e => absurd e l0⟩
  rw [getx_setx]; split
  · next e' => subst e'; rw [Option.some.inj (hx.symm.trans hd)]; exact e j hj
  · next e' => rw [o _ _ fun q' => e' ((xreg_inj hx hd).mp q')]; exact h.x hx j hj
theorem Rel.setx (h : Rel W L P v0 v s) (l : L.vec = 16) {d : X} {r : XReg} (hd : xreg d = some r) {w : BitVec 128} {f : Nat → Asm.Byte} (e : ∀ j, j < 16 → f j = w.extractLsb' (8 * j) 8) :
    Rel W L P v0 (v.setXmm r w) (s.setx d f) :=
  h.setv (by omega) hd (fun j hj => by rw [l] at hj; simp only [vb, hj, State.setXmm, ite_true, byte]; exact e j hj)
    (fun x j q => by simp only [vb, State.setXmm, q, ite_false]) rfl rfl ⟨rfl, rfl, rfl, rfl⟩ ⟨rfl, rfl, rfl⟩
/-- 32 bytes, as two halves. -/
theorem Rel.sety (h : Rel W L P v0 v s) (l : L.vec = 32) {d : X} {r : XReg} (hd : xreg d = some r) {a b : BitVec 128} {f : Nat → Asm.Byte}
    (e : ∀ j, j < 16 → f j = byte a j ∧ f (16 + j) = byte b j) : Rel W L P v0 (v.setV .l256 r a b) (s.setx d f) :=
  h.setv (by omega) hd (fun j hj => by
      simp only [vb, State.setV, ite_true]; split
      · next c => exact (e j c).1
      · next c => rw [l] at hj; have := (e (j - 16) (by omega)).2; rwa [show 16 + (j - 16) = j by omega] at this)
    (fun x j q => by simp only [vb, State.setV, q, ite_false]) rfl rfl ⟨rfl, rfl, rfl, rfl⟩ ⟨rfl, rfl, rfl⟩

theorem Rel.mem (h : Rel W L P v0 v s) {mem : Mem} {m : Nat → Asm.Byte} {rt : Nat} (mr : MRel W L P mem m rt (slv L s)) :
    Rel W L P v0 { v with mem := mem } { s with m := m, rt := rt } :=
  ⟨fun {r q} hr => (h.g hr).trans (by cases r <;> rfl), fun {x q} hx j hj => Eq.trans (by cases x <;> rfl) (h.x hx j hj), mr.slots fun k _ => slv_congr (fun k => by cases slotR L.up k <;> rfl) rfl k, h.zf, h.cf, h.lf, h.sp, h.k, h.sy, h.zr⟩
/-- A store to a slot. -/
theorem Rel.slot (h : Rel W L P v0 v s) (X : Fixed W L P v.rd v.wr) {d : R} {k : Nat} (hd : slot L.up d = some k) (hk : L.arr + k < L.slots + L.ups) (hL : L.slots + L.ups ≤ L.arr + 31) {w : BitVec 64} {n : Nat}
    (e : w.toNat = n) {a : Addr} (ha : a.toNat = P - L.sp + L.at (L.arr + k)) :
    InRegions v.wr a 8 ∧ Rel W L P v0 { v with mem := v.mem.write a 8 w } (s.set d n) := by
  obtain ⟨e1, k5⟩ := slot_eq hd
  subst e1
  have nr : ∀ {r q}, reg r = some q → ¬ r = slotR L.up k := fun hr e => slot_reg hr k e.symm
  obtain ⟨c0, c3, c4, c1, c2, c5⟩ := set_same s (slotR L.up k) n
  obtain ⟨p, r⟩ := h.mr.st8 X (by have := h.sp; omega) hk ha w
  refine ⟨p, fun {r q} hr => ?_, fun {x q} hx j hj => (congrFun (c0 x) j).trans (h.x hx j hj), ?_, c3 ▸ h.zf, c4 ▸ h.cf, c5 ▸ h.lf, ⟨h.sp.1, h.sp.2.trans (by unfold slotR; split <;> split <;> rfl)⟩, h.k, h.sy, fun e => by rw [set_zs]; exact h.zr e⟩
  · rw [get_set, ite_eq_right (nr hr)]; exact h.g hr
  · rw [c1, c2]
    refine r.slots fun j hj => ?_
    simp only [slv, set_zs, get_set, e]
    by_cases c : j < L.arr
    · rw [ite_eq_right (by omega), ite_eq_left c, ite_eq_left c]
    · rw [ite_eq_right c, ite_eq_right c]; simp only [slot_inj (show j - L.arr < 31 by omega) k5, show (j - L.arr = k) = (j = L.arr + k) by apply propext; omega]

theorem Rel.base (h : Rel W L P v0 v s) {r : R} {q : Reg} (e : AMD64.base r = some q) : (v.gpr q).toNat = s.get r := by
  unfold AMD64.base at e; split at e
  · next c => cases e; subst c; exact h.sp.2
  · exact h.g e
theorem ea_eq (h : Rel W L P v0 v s) {a : Adr} {m : MemOp} (e : adr a = some m) : (v.ea m).toNat = s.ea a := by
  obtain ⟨b, x, d, n, c⟩ := a
  cases x with
  | none =>
    simp only [adr, bind, Option.bind_some, Option.bind_eq_some_iff, Option.some.injEq] at e
    obtain ⟨p, hp, rfl⟩ := e
    have hb := h.base hp
    simp only [State.ea, St.ea, St.idx, BitVec.toNat_add, BitVec.toNat_ofInt, hb]; cases c <;> simp only [Sc.mul] <;> omega
  | some x =>
    simp only [adr, bind, Option.bind_eq_some_iff, Option.map_eq_some_iff, Option.some.injEq] at e
    obtain ⟨_, ⟨q, hq, rfl⟩, p, hp, rfl⟩ := e
    have hb := h.base hp; have hx := h.g hq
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
theorem slot_ld (h : Rel W L P v0 v s) (X : Fixed W L P v0.rd v0.wr) {k : Nat} (hk : L.arr + k < L.slots + L.ups) :
    InRegions (v.rd ++ v.wr) (v.ea (spOp (L.at (L.arr + k)))) 8 ∧ (v.mem.read (v.ea (spOp (L.at (L.arr + k)))) 8).toNat = s.get (slotR L.up k) := by
  have X' : Fixed W L P v.rd v.wr := by rw [h.k.1, h.k.2.1]; exact X
  rw [← slv_at (L := L) (s := s)]
  exact h.mr.ld8 X' (by have := h.sp; omega) hk (sp_ea h X (by have := X.at_le hk; omega))
theorem imm_fits {n : Nat} (h : Fits n) : ((BitVec.ofNat 32 n).signExtend 64).toNat = n := by
  rcases h with h | ⟨h1, h2⟩
  · exact imm_eq h
  · rw [BitVec.toNat_signExtend, BitVec.toNat_setWidth, BitVec.toNat_ofNat, BitVec.msb_eq_decide]
    simp only [BitVec.toNat_ofNat]
    rw [ite_eq_left (by simp; omega)]; omega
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
    · next hn => cases e; exact ⟨_, rfl, imm_fits hn⟩
    · cases e
/-- A store to the low half of a slot. -/
theorem slot_st4 (h : Rel W L P v0 v s) (X : Fixed W L P v0.rd v0.wr) (hL : L.slots + L.ups ≤ L.arr + 31) {d : R} {k : Nat} (hd : slot L.up d = some k) (hk : L.arr + k < L.slots + L.ups)
    {u : BitVec 32} {n : Nat} (e : u.toNat = n % W32) :
    InRegions v.wr (v.ea (spOp (L.at (L.arr + k)))) 4 ∧
      Rel W L P v0 { v with mem := v.mem.write (v.ea (spOp (L.at (L.arr + k)))) 4 u } (s.set d (lower 4 (s.get d) (n % 256 ^ 4))) := by
  have X' : Fixed W L P v.rd v.wr := by rw [h.k.1, h.k.2.1]; exact X
  obtain ⟨_, q⟩ := slot_ld h X hk
  rw [(slot_eq hd).1] at q
  obtain ⟨w, e1, e2⟩ := write4 v.mem (v.ea (spOp (L.at (L.arr + k)))) u
  have sa := sp_ea h X (k := L.at (L.arr + k)) (by have := X.at_le hk; omega)
  obtain ⟨p, r⟩ := h.slot (n := lower 4 (s.get d) (n % 256 ^ 4)) X' hd hk hL (w := w) (by rw [e2, q, e]; congr 1; omega) sa
  have := X.at_le hk; have := X.top; have := h.sp.1; have := X.lay.sp
  exact ⟨region4 p (by omega), by rw [e1]; exact r⟩
/-- An instruction that changes a slot, and the flags. -/
theorem slot_ch (h : Rel W L P v0 v s) (X : Fixed W L P v0.rd v0.wr) (hL : L.slots + L.ups ≤ L.arr + 31) {d : R} {k : Nat} (hd : slot L.up d = some k) (hk : L.arr + k < L.slots + L.ups) {f : BitVec 64 → BitVec 64} {n : Nat}
    {c o z g : BitVec 64 → Option Bool} (hf : ∀ w, w.toNat = s.get d → (f w).toNat = n) :
    ∃ v', ((v.load64 (v.ea (spOp (L.at (L.arr + k))))).bind fun a => (v.setFlags (c a) (o a) (z a) (g a)).store64 (v.ea (spOp (L.at (L.arr + k)))) (f a)) = some v' ∧
      Rel W L P v0 v' ((s.set d n).fl none none) := by
  have X' : Fixed W L P v.rd v.wr := by rw [h.k.1, h.k.2.1]; exact X
  obtain ⟨p, q⟩ := slot_ld h X hk
  rw [(slot_eq hd).1] at q
  generalize hu : v.mem.read (v.ea (spOp (L.at (L.arr + k)))) 8 = u at q
  have h' := h.fl (z := none) (c := none) (z' := z u) (c' := c u) (o := o u) (g := g u) no no
  obtain ⟨p', r⟩ := h'.slot (n := n) X' hd hk hL (hf _ q) (a := v.ea (spOp (L.at (L.arr + k)))) (sp_ea h X (by have := X.at_le hk; omega))
  refine ⟨_, by simp only [State.load64, p, ite_true, Option.bind_some, State.store64, Mem.readW, BitVec.setWidth_eq, hu]; exact ite_eq_left p', ?_⟩
  rw [set_fl]; simp only [Mem.writeW, BitVec.setWidth_eq]; exact r
theorem src_eq32 (h : Rel W L P v0 v s) (X : Fixed W L P v0.rd v0.wr) {x : Src} {y} (e : src L x = some y) : ∃ w, readSrc32 v y = some w ∧ w.toNat = s.src x % W32 := by
  cases x with
  | r r =>
    simp only [src] at e; split at e
    · next k hk =>
      split at e
      · next hs =>
        cases e
        obtain ⟨p, q⟩ := slot_ld h X hs
        have := X.at_le hs; have := X.lay.sp
        have := sp_ea h X (k := L.at (L.arr + k)) (by omega); have := X.top; have := h.sp
        refine ⟨_, by simp only [readSrc32, State.load32, region4 p (by omega), ite_true]; rfl, ?_⟩
        rw [← (slot_eq hk).1]; simp only [Mem.readW, BitVec.setWidth_eq]; exact read4.trans (congrArg (· % W32) q)
      · cases e
    · simp only [Option.map_eq_some_iff] at e; obtain ⟨q, hq, rfl⟩ := e
      exact ⟨_, rfl, by rw [BitVec.toNat_setWidth, h.g hq]⟩
  | i n =>
    simp only [src] at e; split at e
    · next hn => cases e; exact ⟨_, rfl, by rw [BitVec.toNat_ofNat]⟩
    · cases e
theorem src32_eq (h : Rel W L P v0 v s) (X : Fixed W L P v0.rd v0.wr) {x : Src} {y} (e : src32 L x = some y) : ∃ w, readSrc32 v y = some w ∧ w.toNat = s.src x % W32 := by
  cases x with
  | r r => exact src_eq32 h X e
  | i n =>
    simp only [src32] at e; split at e
    · cases e; exact ⟨_, rfl, by rw [BitVec.toNat_ofNat]⟩
    · cases e
theorem g32 (h : Rel W L P v0 v s) {r : R} {q : Reg} (hr : reg r = some q) : ((v.gpr q).setWidth 32).toNat = s.get r % W32 := by
  rw [BitVec.toNat_setWidth, h.g hr]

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
theorem Rel.setl (h : Rel W L P v0 v s) (l : L.vec = 32) {d : X} {r : XReg} (hd : xreg d = some r) {a b : BitVec 128} {f : Nat → Asm.Byte}
    (e : ∀ j, j < 16 → f j = byte a j ∧ f (16 + j) = 0) : Rel W L P v0 (v.setV .l128 r a b) (s.setx d f) :=
  h.setv (by omega) hd (fun j hj => by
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
/-- The bits of a number below `n`, as `BZHI` leaves them. -/
theorem and_low {w n : Nat} (x : BitVec w) (h : n < w) : (x &&& ((1 : BitVec w) <<< n - 1)).toNat = x.toNat % 2 ^ n := by
  have p : 2 ^ n < 2 ^ w := Nat.pow_lt_pow_right (by decide) h
  have p0 : 0 < 2 ^ n := Nat.two_pow_pos n
  have o : (1 : BitVec w).toNat = 1 := by rw [show (1 : BitVec w) = BitVec.ofNat w 1 from rfl, BitVec.toNat_ofNat]; exact Nat.mod_eq_of_lt (by omega)
  have e : ((1 : BitVec w) <<< n - 1).toNat = 2 ^ n - 1 := by
    rw [BitVec.toNat_sub, BitVec.toNat_shiftLeft, o, Nat.shiftLeft_eq, Nat.one_mul, Nat.mod_eq_of_lt p, show 2 ^ w - 1 + 2 ^ n = 2 ^ n - 1 + 2 ^ w by omega, Nat.add_mod_right, Nat.mod_eq_of_lt (by omega)]
  rw [BitVec.toNat_and, e, Nat.and_two_pow_sub_one_eq_mod]
/-! What the operations on bytes do, with numbers for the bytes. -/
theorem ev_min (a b : BitVec 128) : XBinOp.eval .pminub a b = ofBytes fun j => if (byte a j).toNat < (byte b j).toNat then byte a j else byte b j := by
  simp only [XBinOp.eval, BitVec.ult, decide_eq_true_eq]
theorem ev_max (a b : BitVec 128) : XBinOp.eval .pmaxub a b = ofBytes fun j => if (byte b j).toNat < (byte a j).toNat then byte a j else byte b j := by
  simp only [XBinOp.eval, BitVec.ult, decide_eq_true_eq]
theorem ev_eq (a b : BitVec 128) : XBinOp.eval .pcmpeqb a b = ofBytes fun j => if byte a j = byte b j then 0xff else 0 := rfl
theorem ev_subs (a b : BitVec 128) : XBinOp.eval .psubusb a b = ofBytes fun j => BitVec.ofNat 8 ((byte a j).toNat - (byte b j).toNat) := by
  simp only [XBinOp.eval]
  refine congrArg ofBytes (funext fun j => ?_)
  apply BitVec.eq_of_toNat_eq
  have := (byte a j).isLt; have := (byte b j).isLt
  simp only [BitVec.ult, decide_eq_true_eq]; split
  · next c => rw [BitVec.toNat_ofNat, Nat.sub_eq_zero_of_le (Nat.le_of_lt c)]; rfl
  · next c => rw [BitVec.toNat_sub, BitVec.toNat_ofNat]; omega
theorem low_int {n m : Nat} (h : m ≤ n) {x : BitVec n} : x.setWidth m = BitVec.ofInt m x.toInt := by
  exact (BitVec.signExtend_eq_setWidth_of_le x h).symm
theorem ofBytes_congr {f g : Nat → BitVec 8} (h : ∀ j, j < 16 → f j = g j) : ofBytes f = ofBytes g := by
  simp only [ofBytes, h 0 (by decide), h 1 (by decide), h 2 (by decide), h 3 (by decide), h 4 (by decide), h 5 (by decide), h 6 (by decide), h 7 (by decide), h 8 (by decide),
    h 9 (by decide), h 10 (by decide), h 11 (by decide), h 12 (by decide), h 13 (by decide), h 14 (by decide), h 15 (by decide)]
theorem ev_pack (a b : BitVec 128) : XBinOp.eval .packuswb a b = ofBytes fun j => satUnsignedByte (word (if j < 8 then a else b) (j % 8)) := by
  simp only [XBinOp.eval]
  refine ofBytes_congr fun j hj => ?_
  by_cases c : j < 8
  · rw [ite_eq_left c, ite_eq_left c, Nat.mod_eq_of_lt c]
  · rw [ite_eq_right c, ite_eq_right c, show j % 8 = j - 8 by omega]
theorem ev_sad (a b : BitVec 128) : XBinOp.eval .psadbw a b =
    let dist j := ((byte a j).toNat - (byte b j).toNat) + ((byte b j).toNat - (byte a j).toNat)
    let word i := BitVec.ofNat 64 (dist i + dist (i + 1) + dist (i + 2) + dist (i + 3) + dist (i + 4) + dist (i + 5) + dist (i + 6) + dist (i + 7))
    word 8 ++ word 0 := by
  have d : ∀ x y : BitVec 8, (if x.ult y then y - x else x - y).setWidth 64 = BitVec.ofNat 64 ((x.toNat - y.toNat) + (y.toNat - x.toNat)) := fun x y => by
    have := x.isLt; have := y.isLt
    apply BitVec.eq_of_toNat_eq
    simp only [BitVec.ult, decide_eq_true_eq]; split <;> simp only [BitVec.toNat_setWidth, BitVec.toNat_sub, BitVec.toNat_ofNat] <;> omega
  simp only [XBinOp.eval, sadBytes, d, ← BitVec.ofNat_add, Nat.mul_zero, Nat.mul_one, Nat.zero_add, Nat.add_zero]
/-- `VPADDQ` and `VPSADBW` on a half, whose bytes are those from `o` on, which is 0 or 16. -/
theorem addq_half {f g : Nat → Asm.Byte} {x y : BitVec 128} {o j : Nat} (o0 : o % 16 = 0) (hf : ∀ i, i < 16 → f (o + i) = byte x i) (hg : ∀ i, i < 16 → g (o + i) = byte y i) (hj : j < 16) :
    lanes 8 (fun i => lane 8 f i + lane 8 g i) (o + j) = byte ((qword x 1 + qword y 1) ++ (qword x 0 + qword y 0)) j := by
  have e : ∀ {f : Nat → Asm.Byte} {x : BitVec 128}, (∀ i, i < 16 → f (o + i) = byte x i) → ∀ k, k < 2 → lane 8 f (o / 8 + k) = (qword x k).toNat := fun hf k hk =>
    lane_q fun i hi => by rw [show 8 * (o / 8 + k) + i = o + (8 * k + i) by omega]; exact hf _ (by omega)
  refine lanes_q o0 ?_ ?_ hj
  · rw [BitVec.toNat_add, ← e hf 0 (by decide), ← e hg 0 (by decide)]; rfl
  · rw [BitVec.toNat_add, ← e hf 1 (by decide), ← e hg 1 (by decide)]
theorem sad_half {f g : Nat → Asm.Byte} {x y : BitVec 128} {o j : Nat} (o0 : o % 16 = 0) (hf : ∀ i, i < 16 → f (o + i) = byte x i) (hg : ∀ i, i < 16 → g (o + i) = byte y i) (hj : j < 16) :
    lanes 8 (fun i => sum (fun j => ((f (8 * i + j)).toNat - (g (8 * i + j)).toNat) + ((g (8 * i + j)).toNat - (f (8 * i + j)).toNat)) 8) (o + j) = byte (XBinOp.eval .psadbw x y) j := by
  rw [ev_sad]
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

/-! ### The arrays in the frame -/
/-- The bytes of the arrays. -/
theorem Rel.arr (h : Rel W L P v0 v s) (X : Fixed W L P v0.rd v0.wr) {i : Nat} (hi : i < 8 * L.arr) : v.mem (BitVec.ofNat 64 (P - L.low + i)) = s.zs.a i := by
  have l := X.lay.arr
  have e := h.mr.slot (i / 8) (by omega)
  simp only [slv, show i / 8 < L.arr by omega, ite_true] at e
  have a := read_byte v.mem (BitVec.ofNat 64 (P - L.low + 8 * (i / 8))) (show i % 8 < 8 by omega)
  have b := byte_le s.zs.a (8 * (i / 8)) (show i % 8 < 8 by omega)
  rw [← BitVec.ofNat_add, show P - L.low + 8 * (i / 8) + i % 8 = P - L.low + i by omega] at a
  rw [show 8 * (i / 8) + i % 8 = i by omega] at b
  rw [← a, ← b, byteOf_ext e]
/-- A load from them. -/
theorem Rel.lda (h : Rel W L P v0 v s) (X : Fixed W L P v0.rd v0.wr) {i w : Nat} (hi : i + w ≤ 8 * L.arr) (hw : 0 < w) {a : Addr} (e : a.toNat = P - L.low + i) :
    InRegions (v.rd ++ v.wr) a w ∧ (v.mem.read a w).toNat = le s.zs.a i w := by
  have l := X.lay.arr; have := X.top; have := X.low; have := X.lay.slots
  refine ⟨⟨_, List.mem_append_right _ (by rw [h.k.2.1]; exact X.slots (by omega)), by simp only [Region.Contains]; bv_omega⟩, read_le _ _ _ _ _ fun j hj => ?_⟩
  rw [← h.arr X (by omega : i + j < 8 * L.arr)]; congr 1; bv_omega
/-- A store to them. -/
theorem Rel.sta (h : Rel W L P v0 v s) (X : Fixed W L P v0.rd v0.wr) {o w : Nat} (w0 : 0 < w) (w8 : w ≤ 64) (hi : o + w ≤ 8 * L.arr) {a : Addr} (e : a.toNat = P - L.low + o)
    {u : BitVec (8 * w)} {f : Nat → Asm.Byte} (hu : ∀ j, j < w → f j = u.extractLsb' (8 * j) 8) :
    InRegions v.wr a w ∧ Rel W L P v0 { v with mem := v.mem.write a w u } { s with zs := { s.zs with a := put s.zs.a o w f } } := by
  have l := X.lay.arr; have := X.top; have := X.low; have := X.lay.slots
  have g : ∀ r, ({ s with zs := { s.zs with a := put s.zs.a o w f } } : St).get r = s.get r := fun r => by cases r <;> rfl
  refine ⟨⟨_, by rw [h.k.2.1]; exact X.slots (by omega), by simp only [Region.Contains]; bv_omega⟩,
    fun {r q} hr => by rw [g]; exact h.g hr, fun {x q} hx j hj => Eq.trans (by cases x <;> rfl) (h.x hx j hj), ⟨fun x hx hx' hx2 => ?_, h.mr.arg, ?_, fun k hk => ?_, fun k hk => ?_⟩, h.zf, h.cf, h.lf, h.sp, h.k, h.sy, h.zr⟩
  · simp only [Mem.write]; rw [ite_eq_right (by bv_omega)]; exact h.mr.byte x hx hx' hx2
  · rw [← h.mr.rt, read_other (by omega) (by omega) (by omega)]
  · by_cases c : k < L.arr
    · simp only [slv, c, ite_true]
      refine read_le _ _ _ _ _ fun j hj => ?_
      rw [← BitVec.ofNat_add]
      by_cases d : o ≤ 8 * k + j ∧ 8 * k + j < o + w
      · simp only [put, Mem.write, d, and_self, ite_true]
        rw [show (BitVec.ofNat 64 (P - L.low + 8 * k + j) - a).toNat = 8 * k + j - o by bv_omega, ite_eq_left (by omega), hu _ (by omega)]
      · simp only [put, Mem.write, d, ite_false]
        rw [ite_eq_right (by bv_omega), ← h.arr X (by omega : 8 * k + j < 8 * L.arr), Nat.add_assoc]
    · rw [show slv L { s with zs := { s.zs with a := put s.zs.a o w f } } k = slv L s k by simp only [slv, c, ite_false, g], ← h.mr.slot k hk,
        read_other (by omega) (by omega) (by omega)]
  · rw [show slv L { s with zs := { s.zs with a := put s.zs.a o w f } } (L.slots + k) = slv L s (L.slots + k) by simp only [slv, show ¬ L.slots + k < L.arr by omega, ite_false, g], ← h.mr.up k hk,
      read_other (by have := X.upa; omega) (by have := X.upa; have := X.lay.args; omega) (by omega)]
end Minlz.AMD64
