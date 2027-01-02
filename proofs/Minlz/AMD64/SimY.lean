import Minlz.AMD64.Rel
/-! The steps of the Huffman code with AVX2: each is one of Verified Garbage's machine. -/
set_option linter.unusedSimpArgs false
namespace Minlz.AMD64
open Minlz.Asm
open VG hiding Byte
open VG.X86_64 hiding Src Cond

variable {W : World} {L : Lay} {P : Nat} {v0 v : State} {s : St}

theorem pop_link : ∀ {n v : Nat}, (List.range n).countP v.testBit = Asm.pop n v
  | 0, _ => rfl
  | n + 1, v => by
    have e : (v.testBit ∘ Nat.succ) = (v / 2).testBit := funext fun i => Nat.testBit_succ ..
    rw [List.range_succ_eq_map, List.countP_cons, List.countP_map, e, pop_link (n := n), Asm.pop, Nat.testBit_zero, Nat.add_comm]
    by_cases c : v % 2 = 1
    · simp [c]
    · simp [c, show v % 2 = 0 by omega]
theorem pop32_lt {n v : Nat} : Asm.pop n v ≤ n := by rw [← pop_link]; exact Nat.le_trans List.countP_le_length (by simp)
theorem toInt16 (w : BitVec 16) : satUnsignedByte w = sat8 w.toNat := by
  have := w.isLt
  rw [satUnsignedByte, BitVec.toInt_eq_toNat_cond, sat8]
  by_cases c : w.toNat < 32768
  · rw [ite_eq_left (show 2 * w.toNat < 2 ^ 16 by omega), ite_eq_left c]
    by_cases d : w.toNat < 256
    · rw [ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_left d]; exact (BitVec.ofNat_toNat ..).symm
    · rw [ite_eq_left (by omega), ite_eq_right d]
  · rw [ite_eq_right (show ¬ 2 * w.toNat < 2 ^ 16 by omega), ite_eq_right c, ite_eq_right (by omega), ite_eq_left (by omega)]

theorem and_mod {n x k : Nat} (h : k < 2 ^ n) : x % 2 ^ n &&& k = x &&& k := by
  have e : x &&& k = (x &&& k) % 2 ^ n := (Nat.mod_eq_of_lt (Nat.lt_of_le_of_lt Nat.and_le_right h)).symm
  rw [e, Nat.and_mod_two_pow, Nat.mod_eq_of_lt h]

/-! ### Halves -/
theorem byte_ofWords {f : Nat → BitVec 16} {j : Nat} (hj : j < 16) : byte (ofWords f) j = (f (j / 2)).extractLsb' (8 * (j % 2)) 8 := by
  obtain h | h | h | h | h | h | h | h | h | h | h | h | h | h | h | h : j = 0 ∨ j = 1 ∨ j = 2 ∨ j = 3 ∨ j = 4 ∨ j = 5 ∨ j = 6 ∨ j = 7 ∨ j = 8 ∨
    j = 9 ∨ j = 10 ∨ j = 11 ∨ j = 12 ∨ j = 13 ∨ j = 14 ∨ j = 15 := by omega
  all_goals
    subst h
    apply BitVec.eq_of_getLsbD_eq; intro i hi
    simp only [byte, ofWords, BitVec.getLsbD_extractLsb', BitVec.getLsbD_append, hi, decide_true, Bool.true_and]
    repeat' first
      | (rw [ite_eq_left (by omega)])
      | (rw [ite_eq_right (by omega)])
    all_goals (congr 1 <;> omega)
/-- What an operation does to a half. -/
@[reducible] def _root_.Minlz.Asm.Yf.half (a b : BitVec 128) (f : Yf) : BitVec 128 := (Yf.vg f).sse.eval a b
/-- The bytes of a vector from `o` on, which is 0 or 16, are those of `a`. -/
def Hf (o : Nat) (f : Nat → Asm.Byte) (a : BitVec 128) : Prop := ∀ j, j < 16 → f (o + j) = byte a j
theorem Hf.lane {o : Nat} {f : Nat → Asm.Byte} {a : BitVec 128} (h : Hf o f a) (o0 : o % 16 = 0) {i : Nat} (hi : i < 8) : lane 2 f (o / 2 + i) = (word a i).toNat :=
  lane_w fun j hj => by rw [show 2 * (o / 2 + i) + j = o + (2 * i + j) by omega]; exact h _ (by omega)
theorem Hf.lanes {o : Nat} (o0 : o % 16 = 0) {g : Nat → Nat} {f : Nat → BitVec 16} (h : ∀ i, i < 8 → (f i).toNat = g (o / 2 + i) % 65536) : Hf o (lanes 2 g) (ofWords f) := fun j hj => by
  rw [byte_ofWords hj, Asm.lanes, show (o + j) / 2 = o / 2 + j / 2 by omega, show (o + j) % 2 = j % 2 by omega]
  exact byteOf_low (w := 2) (h _ (by omega)) (by omega)
theorem mul16 (a b : BitVec 16) : ((mulWordsSigned a b).extractLsb' 0 16).toNat = a.toNat * b.toNat % 65536 := by
  have e : (mulWordsSigned a b).extractLsb' 0 16 = a * b := by
    have z : ∀ x : BitVec 32, x.extractLsb' 0 16 = x.setWidth 16 := fun x => by apply BitVec.eq_of_getLsbD_eq; intro i hi; simp [hi]
    have x : ∀ x : BitVec 16, (x.signExtend 32).setWidth 16 = x := fun x => by
      apply BitVec.eq_of_getLsbD_eq; intro i hi; simp only [BitVec.getLsbD_setWidth, BitVec.getLsbD_signExtend, hi, show i < 32 by omega, decide_true, Bool.true_and, ite_true]
    rw [mulWordsSigned, z, BitVec.setWidth_mul _ _ (by decide), x, x]
  rw [e, BitVec.toNat_mul]
theorem Hf.dwords {o : Nat} (o0 : o = 0 ∨ o = 16) {g : Nat → Nat} {f : Nat → BitVec 32} (h : ∀ i, i < 4 → (f i).toNat = g (o / 4 + i) % W32) :
    Hf o (Asm.lanes 4 g) (ofDwords (f 0) (f 1) (f 2) (f 3)) := fun j hj => by
  have e : byte (ofDwords (f 0) (f 1) (f 2) (f 3)) j = (f (j / 4)).extractLsb' (8 * (j % 4)) 8 := by
    obtain h | h | h | h : j / 4 = 0 ∨ j / 4 = 1 ∨ j / 4 = 2 ∨ j / 4 = 3 := by omega
    all_goals
      rw [h]; apply BitVec.eq_of_getLsbD_eq; intro i hi
      simp only [byte, ofDwords, BitVec.getLsbD_extractLsb', BitVec.getLsbD_append, hi, decide_true, Bool.true_and]
      repeat' first
        | (rw [ite_eq_left (by omega)])
        | (rw [ite_eq_right (by omega)])
      all_goals (congr 1; omega)
  rw [e, Asm.lanes, show (o + j) / 4 = o / 4 + j / 4 by omega, show (o + j) % 4 = j % 4 by omega]
  exact byteOf_low (w := 4) (h _ (by omega)) (by omega)
theorem sgn_int {w : Nat} (hw : 0 < w) (b : BitVec w) : sgn w b.toNat = b.toInt := by
  have p : 2 ^ w = 2 * 2 ^ (w - 1) := by rw [← Nat.pow_succ']; congr 1; omega
  rw [BitVec.toInt_eq_toNat_cond, sgn]
  by_cases c : b.toNat < 2 ^ (w - 1)
  · rw [ite_eq_left c, ite_eq_left (by omega)]
  · rw [ite_eq_right c, ite_eq_right (by omega)]; push_cast; rfl
theorem sat16_toNat (w : Int) : (BitVec.ofInt 16 (if w < -32768 then -32768 else if 32767 < w then 32767 else w)).toNat = sat16 w % 65536 := by
  rw [BitVec.toNat_ofInt, sat16]
  split
  · rfl
  split
  · rfl
  · omega
theorem satw (x : BitVec 32) : satSignedWord x = BitVec.ofInt 16 (if x.toInt < -32768 then -32768 else if 32767 < x.toInt then 32767 else x.toInt) := by
  rw [satSignedWord]
  by_cases a : x.toInt < -32768
  · rw [ite_eq_right (by omega), ite_eq_left a, ite_eq_left a]; rfl
  by_cases b : 32767 < x.toInt
  · rw [ite_eq_left b, ite_eq_right a, ite_eq_left b]; rfl
  · rw [ite_eq_right b, ite_eq_right a, ite_eq_right a, ite_eq_right b, low_int (by decide)]
/-- `VPMADDUBSW`, with numbers: no sum of two products leaves 32 bits. -/
theorem ev_mad (a b : BitVec 128) : XBinOp.eval .pmaddubsw a b = ofWords fun i =>
    let w := (byte a (2 * i)).toNat * (byte b (2 * i)).toInt + (byte a (2 * i + 1)).toNat * (byte b (2 * i + 1)).toInt
    BitVec.ofInt 16 (if w < -32768 then -32768 else if 32767 < w then 32767 else w) := by
  simp only [XBinOp.eval]
  refine congrArg ofWords (funext fun i => ?_)
  have p : ∀ x y : BitVec 8, x.setWidth 32 * y.signExtend 32 = BitVec.ofInt 32 (x.toNat * y.toInt) := fun x y => by
    rw [BitVec.ofInt_mul, BitVec.ofInt_natCast]; congr 1; exact (BitVec.ofNat_toNat ..).symm
  have q : ∀ x y : BitVec 8, -32640 ≤ (x.toNat : Int) * y.toInt ∧ (x.toNat : Int) * y.toInt ≤ 32385 := fun x y => by
    have := x.isLt; have h1 := BitVec.toInt_lt (x := y); have h2 := BitVec.le_toInt (x := y)
    simp only [Nat.reduceSub, Nat.reducePow] at h1 h2
    have a1 : (x.toNat : Int) * y.toInt ≤ x.toNat * 127 := Int.mul_le_mul_of_nonneg_left (by omega) (by omega)
    have a2 : (x.toNat : Int) * (-128) ≤ x.toNat * y.toInt := Int.mul_le_mul_of_nonneg_left (by omega) (by omega)
    omega
  have q1 := q (byte a (2 * i)) (byte b (2 * i)); have q2 := q (byte a (2 * i + 1)) (byte b (2 * i + 1))
  simp only [satw, p, ← BitVec.ofInt_add]
  generalize ((byte a (2 * i)).toNat : Int) * (byte b (2 * i)).toInt = u at *
  generalize ((byte a (2 * i + 1)).toNat : Int) * (byte b (2 * i + 1)).toInt = w at *
  rw [BitVec.toInt_ofInt, Int.bmod_eq_of_le (by omega) (by omega)]
theorem mad32 (a b c d : BitVec 16) : (mulWordsSigned a b + mulWordsSigned c d).toNat = ((a.toInt * b.toInt + c.toInt * d.toInt) % W32).toNat := by
  have e : ∀ x y : BitVec 16, mulWordsSigned x y = BitVec.ofInt 32 (x.toInt * y.toInt) := fun x y => by rw [mulWordsSigned, BitVec.ofInt_mul]; rfl
  rw [e, e, ← BitVec.ofInt_add, BitVec.toNat_ofInt]; rfl
theorem Yf.hf {o : Nat} (o0 : o = 0 ∨ o = 16) {x y : Nat → Asm.Byte} {a b : BitVec 128} (hx : Hf o x a) (hy : Hf o y b) (f : Yf) : Hf o (f.op x y) (f.half a b) := by
  have m0 : o % 16 = 0 := by omega
  cases f
  case mul =>
    show Hf o (lanes 2 fun i => lane 2 x i * lane 2 y i) (ofWords fun i => (mulWordsSigned (word a i) (word b i)).extractLsb' 0 16)
    exact Hf.lanes m0 (g := fun i => lane 2 x i * lane 2 y i) (f := fun i => (mulWordsSigned (word a i) (word b i)).extractLsb' 0 16) fun i hi => by rw [mul16, hx.lane m0 hi, hy.lane m0 hi]
  case mad1 =>
    simp only [Yf.op, Yf.half, Yf.vg, VBinOp.sse, ev_mad]
    refine Hf.lanes m0 fun i hi => ?_
    have e : ∀ {f : Nat → Asm.Byte} {c}, Hf o f c → f (2 * (o / 2 + i)) = byte c (2 * i) ∧ f (2 * (o / 2 + i) + 1) = byte c (2 * i + 1) := fun h => by
      rw [show 2 * (o / 2 + i) = o + 2 * i by omega, Nat.add_assoc]; exact ⟨h _ (by omega), h _ (by omega)⟩
    rw [sat16_toNat]
    rw [(e hx).1, (e hx).2, (e hy).1, (e hy).2, sgn_int (by decide), sgn_int (by decide)]
  case mad2 =>
    simp only [Yf.op, Yf.half, Yf.vg, VBinOp.sse, XBinOp.eval]
    refine Hf.dwords o0 (f := fun i => mulWordsSigned (word a (2 * i)) (word b (2 * i)) + mulWordsSigned (word a (2 * i + 1)) (word b (2 * i + 1))) fun i hi => ?_
    rw [mad32, show 2 * (o / 4 + i) = o / 2 + 2 * i by omega, Nat.add_assoc, hx.lane m0 (by omega), hx.lane m0 (by omega), hy.lane m0 (by omega), hy.lane m0 (by omega),
      sgn_int (by decide), sgn_int (by decide), sgn_int (by decide), sgn_int (by decide)]
    omega
  all_goals
    intro j hj
    simp only [Yf.op, Yf.half, Yf.vg, VBinOp.sse, ev_min, ev_max, ev_eq, ev_subs, ev_pack]
    simp only [XBinOp.eval, byte_ofBytes hj, hx j hj, hy j hj]
  · simp only [byte, BitVec.extractLsb'_and]
  · simp only [byte, BitVec.extractLsb'_or]
  · simp only [byte, BitVec.extractLsb'_xor]
  · have lt : ∀ c : BitVec 8, (c.extractLsb' 0 4).toNat = c.toNat % 16 := fun c => by simp
    simp only [show (o + j) / 16 * 16 = o by omega, hx _ (show (byte b j).toNat % 16 < 16 by omega), msb8, lt]
    by_cases c : (byte b j).toNat < 128 <;> simp [c]
  · rw [show (o + j) % 16 = j by omega, show (o + j) / 16 * 8 = o / 2 by omega, toInt16]
    rw [show (o + j) % 8 = j % 8 by omega]
    split
    · exact congrArg sat8 (hx.lane m0 (i := j % 8) (by omega))
    · exact congrArg sat8 (hy.lane m0 (i := j % 8) (by omega))
theorem Hf.srlw {o k : Nat} {x : Nat → Asm.Byte} {y : BitVec 128} (o0 : o = 0 ∨ o = 16) (hk : k < 16) (hx : Hf o x y) :
    Hf o (Asm.lanes 2 fun i => Asm.lane 2 x i / 2 ^ k) (XShiftOp.eval .psrlw y (BitVec.ofNat 8 k)) := by
  have nk : (BitVec.ofNat 8 k).toNat = k := by rw [BitVec.toNat_ofNat]; omega
  simp only [XShiftOp.eval, nk, show ¬ 15 < k by omega, ite_false]
  refine Hf.lanes (by omega) fun i hi => ?_
  rw [BitVec.toNat_ushiftRight, hx.lane (by omega) hi, Nat.shiftRight_eq_div_pow]
  exact (Nat.mod_eq_of_lt (Nat.lt_of_le_of_lt (Nat.div_le_self ..) (BitVec.isLt _))).symm
/-- A new vector of 16 or 32 bytes, with zeros above. -/
theorem Rel.setn (h : Rel W L P v0 v s) (l : L.vec = 32) {d : X} {r : XReg} (hd : xreg d = some r) {z : Nat} {len : VLen} (hz : vlen z = some len) {a b : BitVec 128} {f : Nat → Asm.Byte}
    (h0 : Hf 0 f a) (h1 : z = 32 → Hf 16 f b) : Rel W L P v0 (v.setV len r a b) (s.setx d fun j => if j < z then f j else 0) := by
  have h0 : ∀ j, j < 16 → f j = byte a j := fun j hj => by have := h0 j hj; rwa [Nat.zero_add] at this
  unfold vlen at hz; split at hz
  · cases hz; exact h.setl l hd fun j hj => ⟨by rw [ite_eq_left hj]; exact h0 j hj, by rw [ite_eq_right (by omega)]⟩
  · cases hz; exact h.sety l hd fun j hj => ⟨by rw [ite_eq_left (by omega)]; exact h0 j hj, by rw [ite_eq_left (by omega)]; exact h1 rfl j hj⟩
  · cases hz
theorem Rel.hf (h : Rel W L P v0 v s) (l : L.vec = 32) {x : X} {q : XReg} (hx : xreg x = some q) : Hf 0 (s.getx x) (v.lane q 0) ∧ Hf 16 (s.getx x) (v.lane q 1) :=
  ⟨fun j hj => by rw [Nat.zero_add, h.x hx _ (by omega), vb_lo hj], fun j hj => by rw [h.x hx _ (by omega), vb_hi]⟩

/-- An operation whose second operand is 32 bytes of memory. -/
theorem Rel.binm32 (h : Rel W L P v0 v s) (X' : Fixed W L P v.rd v.wr) (l : L.vec = 32) {d a : X} {q qa : XReg} (hd : xreg d = some q) (ha : xreg a = some qa) {e : Addr} {A : Nat} (ea : e.toNat = A) (o : Rd W A 32) (f : Yf) :
    ∃ x, v.load256 e = some x ∧ Rel W L P v0 (v.setV .l256 q (f.half (v.lane qa 0) (x.extractLsb' 0 128)) (f.half (v.lane qa 1) (x.extractLsb' 128 128)))
      (s.setx d fun j => if j < 32 then f.op (s.getx a) (fun i => s.m (A + i)) j else 0) := by
  obtain ⟨p, r⟩ := h.mr.ld X' ea o (by decide)
  refine ⟨_, ite_eq_left p, ?_⟩
  refine h.setn (z := 32) l hd rfl (Yf.hf (.inl rfl) (h.hf l ha).1 (fun j hj => ?_) f) fun _ => Yf.hf (.inr rfl) (h.hf l ha).2 (fun j hj => ?_) f
  · rw [Nat.zero_add, r j (by omega), ← read_byte v.mem (n := 32) _ (by omega), byte_ex hj, Nat.zero_add]; simp only [Mem.readW, BitVec.setWidth_eq]
  · rw [r (16 + j) (by omega), ← read_byte v.mem (n := 32) _ (by omega), byte_ex hj, show 128 + 8 * j = 8 * (16 + j) by omega]; simp only [Mem.readW, BitVec.setWidth_eq]

theorem ysim (X : Fixed W L P v0.rd v0.wr) (h : Rel W L P v0 v s) {i : Y} (l : L.vec = 32 ∨ i.plain = true) (o : i.ok W s) {j} (t : ytrans L i = some j) :
    ∃ v', vexec j v = some v' ∧ Rel W L P v0 v' (i.next s) := by
  have X' : Fixed W L P v.rd v.wr := by rw [h.k.1, h.k.2.1]; exact X
  cases i with
  | bin f z d a b =>
    replace l := l.resolve_right Bool.false_ne_true
    have go : ∀ {len q qa qb}, vlen z = some len → xreg d = some q → xreg a = some qa → xreg b = some qb →
        Rel W L P v0 (v.setV len q (f.half (v.lane qa 0) (v.lane qb 0)) (f.half (v.lane qa 1) (v.lane qb 1))) (Y.next s (.bin f z d a b)) := fun hz hd ha hb =>
      h.setn l hd hz (Yf.hf (.inl rfl) (h.hf l ha).1 (h.hf l hb).1 f) fun _ => Yf.hf (.inr rfl) (h.hf l ha).2 (h.hf l hb).2 f
    simp only [ytrans] at t
    untr ⟨len, hz, q, hd, qa, ha, qb, hb, rfl⟩; exact ⟨_, rfl, go hz hd ha hb⟩
  | binm f z d a m =>
    replace l := l.resolve_right Bool.false_ne_true
    have mem : ∀ {z len q qa mo}, vlen z = some len → xreg d = some q → xreg a = some qa → adr m = some mo → Rd W (s.ea m) z →
        (∃ x, s.ea m = (v.ea mo).toNat ∧ len = .l128 ∧ v.load128 (v.ea mo) = some x ∧ Rel W L P v0 (v.setV .l128 q (f.half (v.lane qa 0) x) 0) (Y.next s (.binm f z d a m))) ∨
        ∃ x, len = .l256 ∧ v.load256 (v.ea mo) = some x ∧
          Rel W L P v0 (v.setV .l256 q (f.half (v.lane qa 0) (x.extractLsb' 0 128)) (f.half (v.lane qa 1) (x.extractLsb' 128 128))) (Y.next s (.binm f z d a m)) := by
      intro z len q qa mo hz hd ha hm o
      have ea := ea_eq h hm
      unfold vlen at hz; split at hz
      · cases hz
        obtain ⟨p, r⟩ := h.mr.ld X' ea o (by decide)
        have hy : Hf 0 (fun i => s.m (s.ea m + i)) (v.mem.readW (v.ea mo) 128) := fun j hj => by
          dsimp only; rw [Nat.zero_add, r j hj, ← read_byte v.mem _ hj]; simp only [Mem.readW, BitVec.setWidth_eq, byte]
        exact .inl ⟨_, ea.symm, rfl, ite_eq_left p, h.setn (z := 16) l hd rfl (Yf.hf (.inl rfl) (h.hf l ha).1 hy f) fun c => absurd c (by decide)⟩
      · cases hz
        obtain ⟨x, p, r⟩ := h.binm32 X' l hd ha ea o f
        exact .inr ⟨x, rfl, p, r⟩
      · cases hz
    simp only [ytrans] at t
    untr ⟨len, hz, q, hd, qa, ha, mo, hm, rfl⟩
    obtain ⟨x, _, rfl, p, r⟩ | ⟨x, rfl, p, r⟩ := mem hz hd ha hm o <;> exact ⟨_, by simp only [vexec, exec, p, Option.map_some], r⟩
  | shi left z k d a =>
    replace l := l.resolve_right Bool.false_ne_true
    simp only [ytrans] at t; split at t
    · next hk =>
      untr ⟨len, hz, q, hd, qa, ha, rfl⟩
      have nk : (BitVec.ofNat 8 k).toNat = k := by rw [BitVec.toNat_ofNat]; omega
      have go : ∀ {o x y}, (o = 0 ∨ o = 16) → Hf o x y → Hf o (lanes 2 fun i => if left then lane 2 x i * 2 ^ k else lane 2 x i / 2 ^ k)
          (XShiftOp.eval (if left then .psllw else .psrlw) y (BitVec.ofNat 8 k)) := by
        intro o x y o0 hx
        cases left
        · exact hx.srlw o0 hk
        · simp only [ite_true, XShiftOp.eval, nk, show ¬ 15 < k by omega, ite_false]
          refine Hf.lanes (by omega) fun i hi => ?_
          rw [BitVec.toNat_shiftLeft, hx.lane (by omega) hi, Nat.shiftLeft_eq]
      exact ⟨_, rfl, h.setn l hd hz (go (.inl rfl) (h.hf l ha).1) fun _ => go (.inr rfl) (h.hf l ha).2⟩
    · cases t
  | blend z d m a b =>
    replace l := l.resolve_right Bool.false_ne_true
    simp only [ytrans] at t
    untr ⟨len, hz, q, hd, qa, ha, qb, hb, qm, hm, rfl⟩
    have go : ∀ {o x y w x' y' w'}, Hf o x x' → Hf o y y' → Hf o w w' → Hf o (fun j => if (w j).toNat < 128 then x j else y j) (blendvBytes x' y' w') := by
      intro o x y w x' y' w' hx hy hw j hj
      simp only [blendvBytes, byte_ofBytes hj, hx j hj, hy j hj, hw j hj, msb8]
      by_cases c : (byte w' j).toNat < 128 <;> simp [c]
    exact ⟨_, rfl, h.setn l hd hz (go (h.hf l ha).1 (h.hf l hb).1 (h.hf l hm).1) fun _ => go (h.hf l ha).2 (h.hf l hb).2 (h.hf l hm).2⟩
  | ldq d a =>
    replace l := l.resolve_right Bool.false_ne_true
    simp only [ytrans] at t; untr ⟨q, hd, m, hm, rfl⟩
    obtain ⟨p, r⟩ := h.mr.ld X' (ea_eq h hm) o (by decide)
    refine ⟨_, by simp only [vexec, exec, State.load64, p, ite_true, Option.map_some]; rfl, h.setl (b := 0) l hd fun j hj => ⟨?_, by rw [ite_eq_right (by omega)]⟩⟩
    rw [byte_two hj]; split
    · next c => rw [r j c, ← read_byte v.mem _ c]; simp only [Mem.readW, BitVec.setWidth_eq]
    · simp
  | sto w a n =>
    replace l := l.resolve_right Bool.false_ne_true
    match w, t, o with
    | 8, t, o =>
      simp only [ytrans] at t; untr ⟨m, hm, q, hn, rfl⟩
      obtain ⟨p, r⟩ := h.mr.st X' (ea_eq h hm) o (by decide)
      refine ⟨_, by simp only [vexec, exec, State.store64, p, ite_true]; rfl, h.mem (r _ _ fun j hj => ?_)⟩
      rw [h.x hn j (by omega), vb_lo (by omega)]; simp only [BitVec.setWidth_eq]
      rw [byte_q hj, Nat.mul_zero, Nat.zero_add]; rfl
    | 16, t, o =>
      simp only [ytrans] at t; untr ⟨m, hm, q, hn, rfl⟩
      obtain ⟨p, r⟩ := h.mr.st X' (ea_eq h hm) o (by decide)
      refine ⟨_, by simp only [vexec, exec, State.store128, p, ite_true]; rfl, h.mem (r _ _ fun j hj => ?_)⟩
      rw [h.x hn j (by omega)]; simp only [vb, hj, ite_true, byte, BitVec.setWidth_eq]
    | 4, t, o =>
      simp only [ytrans] at t; untr ⟨m, hm, q, hn, rfl⟩
      obtain ⟨p, r⟩ := h.mr.st X' (ea_eq h hm) o (by decide)
      refine ⟨_, by simp only [vexec, exec, State.store32, p, ite_true]; rfl, h.mem (r _ _ fun j hj => ?_)⟩
      rw [h.x hn j (by omega), vb_lo (by omega)]; simp only [BitVec.setWidth_eq, dword]
      apply BitVec.eq_of_getLsbD_eq; intro i hi
      simp only [byte, BitVec.getLsbD_extractLsb', hi, show 8 * j + i < 32 by omega, decide_true, Bool.true_and, State.lane, Nat.mul_zero, Nat.zero_add, ite_true]
  | ins d a m =>
    replace l := l.resolve_right Bool.false_ne_true
    simp only [ytrans] at t; untr ⟨q, hd, qa, ha, mo, hm, rfl⟩
    obtain ⟨p, r⟩ := h.mr.ld X' (ea_eq h hm) o (by decide)
    refine ⟨_, by simp only [vexec, exec, State.load128, p, ite_true, Option.map_some]; rfl, h.sety l hd fun j hj => ⟨?_, ?_⟩⟩
    · rw [ite_eq_left hj]; have := (h.hf l ha).1 j hj; rwa [Nat.zero_add] at this
    · rw [ite_eq_right (by omega), Nat.add_sub_cancel_left, r j hj, ← read_byte v.mem _ hj]; simp only [Mem.readW, BitVec.setWidth_eq, byte, show (1 : BitVec 8).getLsbD 0 = true from rfl, ite_true]
  | bcd d a =>
    replace l := l.resolve_right Bool.false_ne_true
    simp only [ytrans] at t; untr ⟨q, hd, m, hm, rfl⟩
    obtain ⟨p, r⟩ := h.mr.ld X' (ea_eq h hm) o (by decide)
    have e : ∀ {x : BitVec 32} {j}, j < 16 → byte (ofDwords x x x x) j = x.extractLsb' (8 * (j % 4)) 8 := by
      intro x j hj
      apply BitVec.eq_of_getLsbD_eq; intro i hi
      simp only [byte, ofDwords, BitVec.getLsbD_extractLsb', BitVec.getLsbD_append, hi, decide_true, Bool.true_and]
      split
      · congr 1; omega
      split
      · congr 1; omega
      split <;> (congr 1; omega)
    have g : ∀ j, j < 16 → s.m (s.ea a + j % 4) = byte (ofDwords (v.mem.readW (v.ea m) 32) (v.mem.readW (v.ea m) 32) (v.mem.readW (v.ea m) 32) (v.mem.readW (v.ea m) 32)) j := fun j hj => by
      rw [e hj, r _ (by omega), ← read_byte v.mem (n := 4) _ (by omega)]; simp only [Mem.readW, BitVec.setWidth_eq]
    refine ⟨_, by simp only [vexec, exec, State.load32, p, ite_true, Option.map_some]; rfl, h.sety l hd fun j hj => ⟨g j hj, ?_⟩⟩
    rw [show (16 + j) % 4 = j % 4 by omega]; exact g j hj
  | getq d n =>
    replace l := l.resolve_right Bool.false_ne_true
    simp only [ytrans] at t; untr ⟨q, hq, p, hn, rfl⟩
    refine ⟨_, rfl, h.set hq ?_⟩
    exact (le_bits (v := v.xmm p) (f := s.getx n) (w := 8) (a := 0) (k := 0) fun j hj => by rw [h.x hn _ (by omega), Nat.zero_add, vb_lo (by omega)]; rfl).symm
  | ror d n k =>
    simp only [ytrans] at t; split at t
    · next hk =>
      untr ⟨q, hq, p, hp, rfl⟩
      refine ⟨_, by simp only [vexec, exec, execRorx32, hk, and_self, ite_true]; rfl, h.set32 hq ?_⟩
      have g := g32 h hp
      have b := ((v.gpr p).setWidth 32).isLt
      rw [BitVec.toNat_rotateRight, Nat.mod_eq_of_lt (show k < 32 by omega), g, Nat.shiftRight_eq_div_pow, Nat.shiftLeft_eq, Nat.mod_mul_mod]
      rw [g] at b
      have c1 : s.get n % W32 / 2 ^ k < 2 ^ (32 - k) := by
        rw [Nat.div_lt_iff_lt_mul (Nat.pow_pos (by decide)), ← Nat.pow_add, show 32 - k + k = 32 by omega]; exact b
      obtain ⟨u, hu⟩ : ∃ u, s.get n * 2 ^ (32 - k) % 2 ^ 32 = 2 ^ (32 - k) * u :=
        ⟨s.get n % 2 ^ k, by rw [show 2 ^ 32 = 2 ^ k * 2 ^ (32 - k) by rw [← Nat.pow_add]; congr 1; omega, Nat.mul_mod_mul_right, Nat.mul_comm]⟩
      have lt := Nat.mod_lt (s.get n * 2 ^ (32 - k)) (show 0 < 2 ^ 32 by decide)
      have c2 : 2 ^ (32 - k) * u + s.get n % W32 / 2 ^ k < 2 ^ 32 := by
        rw [hu] at lt
        have pk : 2 ^ 32 = 2 ^ (32 - k) * 2 ^ k := by rw [← Nat.pow_add]; congr 1; omega
        rw [pk] at lt ⊢
        have := Nat.lt_of_mul_lt_mul_left lt
        have := Nat.mul_le_mul_left (2 ^ (32 - k)) (show u + 1 ≤ 2 ^ k from this)
        rw [Nat.mul_add] at this; omega
      rw [Nat.or_comm, hu, ← Nat.two_pow_add_eq_or_of_lt c1]
      generalize s.get n * 2 ^ (32 - k) = A at *; generalize 2 ^ (32 - k) * u = B at *; generalize s.get n % W32 / 2 ^ k = C at *
      omega
    · cases t
  | popc d n =>
    simp only [ytrans] at t; untr ⟨q, hq, p, hp, rfl⟩
    refine ⟨_, rfl, ?_⟩
    simp only [Y.next]; rw [set_fl]
    refine (h.fl no no).set32 hq ?_
    have := pop32_lt (n := 32) (v := s.get n)
    rw [show (fun i => (v.gpr p).getLsbD i) = (s.get n).testBit from funext fun i => by rw [← h.g hp]; rfl, pop_link, BitVec.toNat_ofNat]; omega
  | bzl d n m =>
    simp only [ytrans] at t; untr ⟨q, hq, p, hp, r, hr, rfl⟩
    refine ⟨_, rfl, ?_⟩
    simp only [Y.next]; rw [set_fl]
    refine (h.fl no no).set32 hq ?_
    have g := g32 h hp
    rw [h.g hr]; split
    · next c => rw [and_low _ c, g]
    · next c =>
      rw [g]; exact (Nat.mod_eq_of_lt (Nat.lt_of_lt_of_le (Nat.mod_lt _ (by decide)) (Nat.pow_le_pow_right (n := 2) (by decide) (show 32 ≤ s.get m % 256 by omega)))).symm
  | andl d k =>
    simp only [ytrans] at t; split at t
    · next hk =>
      untr ⟨q, hq, rfl⟩
      refine ⟨_, by simp only [vexec, exec, execAlu32, readSrc32, Option.bind_some]; rfl, ?_⟩
      simp only [Y.next]; rw [set_fl]
      refine (h.fl no no).set32 hq ?_
      rw [BitVec.toNat_and, g32 h hq, BitVec.toNat_ofNat, Nat.mod_eq_of_lt hk]
      exact and_mod (n := 32) hk
    · cases t
  | bit n k =>
    simp only [ytrans] at t; split at t
    · next hk =>
      untr ⟨q, hq, rfl⟩
      refine ⟨_, by simp only [vexec, exec, execBt32, hk, ite_true]; rfl, h.fl no (yes ?_)⟩
      rw [← h.g hq, BitVec.getLsbD, Nat.testBit_eq_decide_div_mod_eq]
    · cases t
  | tst w a k =>
    match w, t with
    | 1, t =>
      simp only [ytrans] at t; split at t
      · next hk =>
        untr ⟨q, hq, rfl⟩
        refine ⟨_, rfl, h.fl (yes ?_) no⟩
        rw [beq_zero, BitVec.toNat_and, BitVec.toNat_setWidth, h.g hq, BitVec.toNat_ofNat, Nat.mod_eq_of_lt (show k < 2 ^ 8 from hk), and_mod (n := 8) hk]
      · cases t
    | 4, t =>
      simp only [ytrans] at t; split at t
      · next hk =>
        untr ⟨q, hq, rfl⟩
        refine ⟨_, by simp only [vexec, exec, execAlu32, readSrc32, Option.bind_some]; rfl, h.fl (yes ?_) no⟩
        rw [beq_zero, BitVec.toNat_and, g32 h hq, BitVec.toNat_ofNat, Nat.mod_eq_of_lt (show k < 2 ^ 32 from hk), and_mod (n := 32) hk]
      · cases t
  | cmov c d a =>
    obtain ⟨o, o'⟩ := o
    obtain ⟨b, hb⟩ : ∃ b, holds s c = some b := Option.ne_none_iff_exists'.mp o'
    simp only [ytrans] at t; untr ⟨k, hk, q, hq, m, hm, rfl⟩
    have ha := ea_eq h hm
    have p := (h.mr.ld X' ha o (by decide)).1
    have r := h.mr.le X' ha o (by decide)
    have hb' := csim h hb hk
    refine ⟨_, by simp only [vexec, exec, execCmov, readSrc, State.load64, p, ite_true, hb', Option.map_some, Option.bind_some]; rfl, ?_⟩
    cases b
    · have : Y.next s (.cmov c d a) = s := by simp only [Y.next, hb, Option.some.injEq, Bool.false_eq_true, ite_false, set_get]
      rw [this]; exact h
    · have : Y.next s (.cmov c d a) = s.set d (le s.m (s.ea a) 8) := by simp only [Y.next, hb]; simp
      rw [this]; exact h.set hq (by rw [← r]; simp only [Mem.readW, BitVec.setWidth_eq])
  | subs d k =>
    simp only [ytrans] at t; split at t
    · next hk =>
      untr ⟨p, hq, rfl⟩
      refine ⟨_, by simp only [vexec, exec, execAlu, readSrc, Option.bind_some]; rfl, ?_⟩
      have g := h.g hq; have e2 := hk
      have b1 := (v.gpr p).isLt; have b2 := ((BitVec.ofNat 32 k).signExtend 64).isLt
      have q : (v.gpr p - (BitVec.ofNat 32 k).signExtend 64).toNat = (((s.get d : Int) - k) % W64).toNat := by rw [BitVec.toNat_sub, ← g, e2]; omega
      simp only [Y.next]
      rw [show ∀ {n z c l}, (s.set d n).fl z c l = (s.fl z c l).set d n from fun {_ _ _ _} => by cases d <;> rfl]
      refine (h.fls (yes ?_) (yes ?_) fun b hb => ⟨_, _, rfl, rfl, ?_⟩).set hq q
      · rw [beq_zero, q, ← g]; congr 1; apply propext; omega
      · rw [g, e2]
      · refine (slt_eq64 _ _).trans (Eq.trans ?_ (Option.some.inj hb)); rw [g, e2]
    · cases t
  | orz d n =>
    simp only [ytrans] at t
    untr ⟨q, hq, p, hp, rfl⟩
    have e : (v.gpr q ||| v.gpr p).toNat = s.get d ||| s.get n := by rw [BitVec.toNat_or, h.g hq, h.g hp]
    refine ⟨_, by simp only [vexec, exec, execAlu, readSrc, Option.bind_some]; rfl, ?_⟩
    simp only [Y.next]; rw [set_fl]
    exact (h.fl (yes (by rw [beq_zero, e])) no).set hq e
  | andz d n =>
    simp only [ytrans] at t
    untr ⟨q, hq, p, hp, rfl⟩
    have e : (v.gpr q &&& v.gpr p).toNat = s.get d &&& s.get n := by rw [BitVec.toNat_and, h.g hq, h.g hp]
    refine ⟨_, by simp only [vexec, exec, execAlu, readSrc, Option.bind_some]; rfl, ?_⟩
    simp only [Y.next]; rw [set_fl]
    exact (h.fl (yes (by rw [beq_zero, e])) no).set hq e
  | addz d k =>
    simp only [ytrans] at t; split at t
    · next hk =>
      untr ⟨q, hq, rfl⟩
      have e : (v.gpr q + (BitVec.ofNat 32 k).signExtend 64).toNat = (s.get d + k) % W64 := by rw [BitVec.toNat_add, h.g hq, imm_eq hk]
      refine ⟨_, by simp only [vexec, exec, execAlu, readSrc, Option.bind_some]; rfl, ?_⟩
      simp only [Y.next]; rw [set_fl]
      exact (h.fl (yes (by rw [beq_zero, e])) no).set hq e
    · cases t
  | muli d n k =>
    simp only [ytrans] at t; split at t
    · next hk =>
      untr ⟨q, hq, p, hp, rfl⟩
      refine ⟨_, rfl, ?_⟩
      simp only [Y.next]; rw [set_fl]
      refine (h.fl no no).set hq ?_
      rw [BitVec.ofInt_mul, BitVec.ofInt_toInt, BitVec.ofInt_toInt, BitVec.toNat_mul, h.g hp, imm_eq hk]
    · cases t
  | shr d k =>
    simp only [ytrans] at t; split at t
    · next hk =>
      untr ⟨q, hq, rfl⟩
      have e : (v.gpr q >>> k).toNat = s.get d / 2 ^ k := by rw [BitVec.toNat_ushiftRight, h.g hq, Nat.shiftRight_eq_div_pow]
      refine ⟨_, by simp only [vexec, exec, execShift, hk, and_self, ite_true]; rfl, ?_⟩
      simp only [Y.next]; rw [set_fl]
      exact (h.fl (yes (by rw [beq_zero, e])) no).set hq e
    · cases t
  | shq z k d a =>
    replace l := l.resolve_right Bool.false_ne_true
    simp only [ytrans] at t; split at t
    · next hk =>
      untr ⟨len, hz, q, hd, qa, ha, rfl⟩
      have nk : (BitVec.ofNat 8 k).toNat = k := by rw [BitVec.toNat_ofNat]; omega
      have go : ∀ {o x y}, (o = 0 ∨ o = 16) → Hf o x y → Hf o (lanes 8 fun i => lane 8 x i / 2 ^ k) (XShiftOp.eval .psrlq y (BitVec.ofNat 8 k)) := by
        intro o x y o0 hx j hj
        simp only [XShiftOp.eval, nk, show ¬ 63 < k by omega, ite_false]
        have e : ∀ i, i < 2 → (qword y i >>> k).toNat = lane 8 x (o / 8 + i) / 2 ^ k % 2 ^ 64 := fun i hi => by
          rw [BitVec.toNat_ushiftRight, Nat.shiftRight_eq_div_pow, lane_q (a := y) (k := i) fun j hj => by rw [show 8 * (o / 8 + i) + j = o + (8 * i + j) by omega]; exact hx _ (by omega)]
          exact (Nat.mod_eq_of_lt (Nat.lt_of_le_of_lt (Nat.div_le_self ..) (BitVec.isLt _))).symm
        exact lanes_q (g := fun i => lane 8 x i / 2 ^ k) (by omega) (e 0 (by decide)) (e 1 (by decide)) hj
      exact ⟨_, rfl, h.setn l hd hz (go (.inl rfl) (h.hf l ha).1) fun _ => go (.inr rfl) (h.hf l ha).2⟩
    · cases t
  | shb k d a =>
    replace l := l.resolve_right Bool.false_ne_true
    simp only [ytrans] at t; split at t
    · next hk =>
      untr ⟨q, hd, qa, ha, rfl⟩
      refine ⟨_, rfl, h.setl (b := 0) l hd fun j hj => ⟨?_, by rw [ite_eq_right (by omega)]⟩⟩
      have nk : (BitVec.ofNat 8 k).toNat = k := by rw [BitVec.toNat_ofNat]; omega
      simp only [VOp.exec, XShiftOp.eval, nk, show min k 16 = k by omega]
      split
      · next c =>
        rw [h.x ha _ (by omega), vb_lo c]
        apply BitVec.eq_of_getLsbD_eq; intro i hi
        simp only [byte, BitVec.getLsbD_extractLsb', BitVec.getLsbD_ushiftRight, hi, decide_true, Bool.true_and]; congr 1; omega
      · next c =>
        apply BitVec.eq_of_getLsbD_eq; intro i hi
        simp only [byte, BitVec.getLsbD_extractLsb', BitVec.getLsbD_ushiftRight, hi, decide_true, Bool.true_and]
        rw [show (v.lane qa 0).getLsbD (k * 8 + (8 * j + i)) = false from BitVec.getLsbD_of_ge _ _ (by omega)]; exact BitVec.getLsbD_zero
    · cases t
  | perm k d a =>
    replace l := l.resolve_right Bool.false_ne_true
    simp only [ytrans] at t; split at t
    · next hk =>
      untr ⟨q, hd, qa, ha, rfl⟩
      have q0 : ∀ i, i < 4 → ((BitVec.ofNat 8 k).extractLsb' (2 * i) 2).toNat = k / 4 ^ i % 4 := fun i hi => by
        rw [BitVec.extractLsb'_toNat, BitVec.toNat_ofNat, Nat.mod_eq_of_lt (show k < 2 ^ 8 from hk), Nat.shiftRight_eq_div_pow, Nat.pow_mul]
      have q1 : ∀ i j, i < 4 → j < 8 → (qword256 (v.ymm qa) ((BitVec.ofNat 8 k).extractLsb' (2 * i) 2).toNat).extractLsb' (8 * j) 8 = s.getx a (8 * (k / 4 ^ i % 4) + j) := fun i j hi hj => by
        rw [q0 i hi]
        have : k / 4 ^ i % 4 < 4 := Nat.mod_lt _ (by decide)
        generalize k / 4 ^ i % 4 = u at *
        rw [h.x ha _ (by omega)]; simp only [vb, qword256, State.ymm, byte]
        apply BitVec.eq_of_getLsbD_eq; intro b hb
        split <;> simp only [BitVec.getLsbD_extractLsb', BitVec.getLsbD_append, hb, show 8 * j + b < 64 by omega, decide_true, Bool.true_and]
        · rw [ite_eq_left (by omega)]; exact congrArg (BitVec.getLsbD _) (by omega)
        · rw [ite_eq_right (by omega)]; exact congrArg (BitVec.getLsbD _) (by omega)
      refine ⟨_, rfl, h.sety l hd fun j hj => ⟨?_, ?_⟩⟩
      · have := q1 (j / 8) (j % 8) (by omega) (by omega)
        rw [← this]
        apply BitVec.eq_of_getLsbD_eq; intro b hb
        simp only [permQwords, byte, BitVec.getLsbD_extractLsb', BitVec.getLsbD_append, hb, show 8 * j + b < 128 by omega, show 8 * (j % 8) + b < 64 by omega, decide_true, Bool.true_and]
        obtain c | c : j / 8 = 0 ∨ j / 8 = 1 := by omega
        · rw [c, ite_eq_left (by omega)]; exact congrArg (BitVec.getLsbD _) (by omega)
        · rw [c, ite_eq_right (by omega), ite_eq_left (by omega)]; exact congrArg (BitVec.getLsbD _) (by omega)
      · have := q1 (2 + j / 8) (j % 8) (by omega) (by omega)
        rw [show (16 + j) / 8 = 2 + j / 8 by omega, show (16 + j) % 8 = j % 8 by omega, ← this]
        apply BitVec.eq_of_getLsbD_eq; intro b hb
        simp only [permQwords, byte, BitVec.getLsbD_extractLsb', BitVec.getLsbD_append, hb, show 8 * j + b < 128 by omega, show 8 * (j % 8) + b < 64 by omega, decide_true, Bool.true_and]
        obtain c | c : j / 8 = 0 ∨ j / 8 = 1 := by omega
        · rw [c, ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_left (by omega)]; exact congrArg (BitVec.getLsbD _) (by omega)
        · rw [c, ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_right (by omega)]; exact congrArg (BitVec.getLsbD _) (by omega)
    · cases t
  | wide d m =>
    replace l := l.resolve_right Bool.false_ne_true
    simp only [ytrans] at t; untr ⟨q, hd, mo, hm, rfl⟩
    obtain ⟨p, r⟩ := h.mr.ld X' (ea_eq h hm) o (by decide)
    have e : ∀ {f : Nat → BitVec 8} {j}, j < 16 → byte (ofWords fun i => (f i).setWidth 16) j = if j % 2 = 0 then f (j / 2) else 0 := by
      intro f j hj
      rw [byte_ofWords hj]; apply BitVec.eq_of_getLsbD_eq; intro i hi
      split
      · next c => rw [c]; simp [hi]; omega
      · next c => rw [show j % 2 = 1 by omega]; simp [hi]
    have g : ∀ i, i < 16 → s.m (s.ea m + i) = byte (v.mem.readW (v.ea mo) 128) i := fun i hi => by
      rw [r i hi, ← read_byte v.mem _ hi]; simp only [Mem.readW, BitVec.setWidth_eq, byte]
    refine ⟨_, by simp only [vexec, exec, State.load128, p, ite_true, Option.map_some]; rfl, h.sety l hd fun j hj => ⟨?_, ?_⟩⟩
    · rw [e hj]; split
      · exact g _ (by omega)
      · rfl
    · rw [e (f := fun i => byte _ (8 + i)) hj, show (16 + j) % 2 = j % 2 by omega, show (16 + j) / 2 = 8 + j / 2 by omega]; split
      · exact g _ (by omega)
      · rfl
  | sth a n =>
    replace l := l.resolve_right Bool.false_ne_true
    simp only [ytrans] at t; untr ⟨m, hm, q, hn, rfl⟩
    obtain ⟨p, r⟩ := h.mr.st X' (ea_eq h hm) o (by decide)
    refine ⟨_, by simp only [vexec, exec, State.store128, p, ite_true]; rfl, h.mem (r _ _ fun j hj => ?_)⟩
    rw [h.x hn _ (by omega), vb_hi]; simp only [byte, BitVec.setWidth_eq, show (1 : BitVec 8).getLsbD 0 = true from rfl, ite_true]
  | getd d n =>
    replace l := l.resolve_right Bool.false_ne_true
    simp only [ytrans] at t; untr ⟨q, hq, p, hn, rfl⟩
    refine ⟨_, rfl, h.set32 hq ?_⟩
    exact (le_bits (v := v.xmm p) (f := s.getx n) (w := 4) (a := 0) (k := 0) fun j hj => by rw [h.x hn _ (by omega), Nat.zero_add, vb_lo (by omega)]; rfl).symm
  | mask d n =>
    replace l := l.resolve_right Bool.false_ne_true
    simp only [ytrans] at t; untr ⟨q, hq, p, hn, rfl⟩
    refine ⟨_, rfl, h.set hq ?_⟩
    exact (mask_eq (n := 16) (by decide) fun i hi => by
      rw [h.x hn i (by omega), vb_lo hi]; simp only [State.ymm, byte, State.lane]; rw [BitVec.extractLsb'_append_eq_of_add_le (by omega)]; rfl).1
  | hi d n =>
    simp only [ytrans] at t; untr ⟨q, hq, t⟩; split at t
    · next c =>
      have e : ∀ {a : BitVec 64}, (a >>> 8 &&& 0xFF).toNat = a.toNat / 256 % 256 := fun {a} => by
        rw [BitVec.toNat_and, BitVec.toNat_ushiftRight, Nat.shiftRight_eq_div_pow]; exact Nat.and_two_pow_sub_one_eq_mod _ 8
      split at t <;> cases t
      · exact ⟨_, ite_eq_left c, h.set hq (by rw [e, h.g (show reg .ax = some .rax from rfl)])⟩
      · exact ⟨_, ite_eq_left c, h.set hq (by rw [e, h.g (show reg .bx = some .rbx from rfl)])⟩
    · cases t
  | notl d =>
    simp only [ytrans] at t; untr ⟨q, hq, rfl⟩
    refine ⟨_, rfl, h.set32 hq ?_⟩
    rw [BitVec.toNat_not, g32 h hq]
  | xorl d k =>
    simp only [ytrans] at t; split at t
    · next hk =>
      untr ⟨q, hq, rfl⟩
      refine ⟨_, by simp only [vexec, exec, execAlu32, readSrc32, Option.bind_some]; rfl, ?_⟩
      simp only [Y.next]; rw [set_fl]
      refine (h.fl no no).set32 hq ?_
      rw [BitVec.toNat_xor, g32 h hq, BitVec.toNat_ofNat, Nat.mod_eq_of_lt hk]
    · cases t
  | addw d x k o' =>
    replace l := l.resolve_right Bool.false_ne_true
    simp only [ytrans] at t; untr ⟨p, hp, t⟩; split at t
    · next c =>
      untr ⟨q, hq, rfl⟩
      have o : k.mul (s.get x) + o' + 2 ≤ 8 * W.arr := o
      have lo : L.low = L.sp - L.base := ite_eq_right (by have := X.arr; have := X.lay.arr; omega)
      rw [X.arr] at o
      have hx := h.g hp
      have ea : (v.ea ⟨.rsp, some p, k.mul 1, ((L.base + o' : Nat) : Int)⟩).toNat = P - L.low + (k.mul (s.get x) + o') := by
        have l2 := X.lay.arr; have l3 := X.lay.slots; have l4 := X.lay.sp; have l5 := X.low; have l6 := X.top; have l7 := h.sp
        simp only [State.ea, BitVec.toNat_add, BitVec.toNat_mul, BitVec.toNat_ofInt, BitVec.toNat_ofNat, hx]
        cases k <;> simp only [Sc.mul] at o ⊢ <;> omega
      obtain ⟨p', r⟩ := h.lda X o (by decide) ea
      refine ⟨_, by simp only [vexec, exec, State.load16, p', ite_true, Option.map_some]; rfl, ?_⟩
      simp only [Y.next]; rw [set_fl]
      refine (h.fl no no).set hq ?_
      have g := h.g hq
      have r : (v.mem.readW (v.ea ⟨.rsp, some p, k.mul 1, ((L.base + o' : Nat) : Int)⟩) 16).toNat = le s.zs.a (k.mul (s.get x) + o') 2 := by rw [← r]; simp only [Mem.readW, BitVec.setWidth_eq]
      rw [low_or (by decide), BitVec.toNat_setWidth, Nat.mod_eq_of_lt (BitVec.isLt _), show ∀ r c o, (arithFlags (w := 16) v r c o).gpr q = v.gpr q from fun _ _ _ => rfl]
      rw [BitVec.toNat_append, BitVec.toNat_add, r, BitVec.toNat_setWidth, g, BitVec.extractLsb'_toNat, g, Nat.shiftRight_eq_div_pow, ← Nat.shiftLeft_add_eq_or_of_lt (Nat.mod_lt _ (by decide)), Nat.shiftLeft_eq]
      have := (v.gpr q).isLt; rw [g] at this; omega
    · cases t
  | sta o' n =>
    replace l := l.resolve_right Bool.false_ne_true
    simp only [ytrans] at t; split at t
    · next c =>
      untr ⟨q, hn, rfl⟩
      have o : o' + 32 ≤ 8 * W.arr := o
      rw [X.arr] at o
      have lo : L.low = L.sp - L.base := ite_eq_right (by have := X.lay.arr; omega)
      have l2 := X.lay.arr; have l3 := X.lay.slots; have l4 := X.lay.sp; have l5 := X.low; have l6 := X.top; have l7 := h.sp
      obtain ⟨p, r⟩ := h.sta X (w := 32) (by decide) (by decide) o (a := v.ea (spOp (L.base + o'))) (u := v.ymm q) (f := s.getx n) (by rw [sp_ea h X (by omega), lo]; omega) fun j hj => by
        rw [h.x hn j (by omega)]; simp only [vb, State.ymm, byte, State.lane]
        split
        · next c => rw [BitVec.extractLsb'_append_eq_of_add_le (by omega)]
        · next c => rw [BitVec.extractLsb'_append_eq_of_le (by omega), show 8 * j - 128 = 8 * (j - 16) by omega]
      exact ⟨_, by simp only [vexec, exec, State.store256, p, ite_true]; rfl, r⟩
    · cases t
end Minlz.AMD64
