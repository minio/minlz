import Minlz.AMD64.Rel
/-! The steps of the Huffman decoder with AVX2: each is one of Verified Garbage's machine. -/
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
theorem toInt16 (w : BitVec 16) : (if w.toInt < 0 then (0 : BitVec 8) else if 255 < w.toInt then 255 else BitVec.ofInt 8 w.toInt) = sat8 w.toNat := by
  have := w.isLt
  rw [BitVec.toInt_eq_toNat_cond, sat8]
  by_cases c : w.toNat < 32768
  · rw [ite_eq_left (show 2 * w.toNat < 2 ^ 16 by omega), ite_eq_left c, ite_eq_right (by omega)]
    by_cases d : w.toNat < 256
    · rw [ite_eq_right (by omega), ite_eq_left d, BitVec.ofInt_natCast]
    · rw [ite_eq_left (by omega), ite_eq_right d]
  · rw [ite_eq_right (show ¬ 2 * w.toNat < 2 ^ 16 by omega), ite_eq_right c, ite_eq_left (by omega)]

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
def _root_.Minlz.Asm.Yf.half (a b : BitVec 128) : Yf → BitVec 128
  | .and => a &&& b | .or => a ||| b | .xor => a ^^^ b | .add => XBinOp.eval .paddb a b | .eq => Vb.half a b .cmpeqb | .shuf => XBinOp.eval .pshufb a b
  | .mul => XBinOp.eval .pmullw a b | .pack => Vb.half a b .packuswb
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
theorem Yf.hf {o : Nat} (o0 : o = 0 ∨ o = 16) {x y : Nat → Asm.Byte} {a b : BitVec 128} (hx : Hf o x a) (hy : Hf o y b) (f : Yf) : Hf o (f.op x y) (f.half a b) := by
  have m0 : o % 16 = 0 := by omega
  cases f
  case mul =>
    show Hf o (lanes 2 fun i => lane 2 x i * lane 2 y i) (ofWords fun i => (mulWordsSigned (word a i) (word b i)).extractLsb' 0 16)
    exact Hf.lanes m0 (g := fun i => lane 2 x i * lane 2 y i) (f := fun i => (mulWordsSigned (word a i) (word b i)).extractLsb' 0 16) fun i hi => by rw [mul16, hx.lane m0 hi, hy.lane m0 hi]
  all_goals
    intro j hj
    simp only [Yf.op, Yf.half, Vb.half, XBinOp.eval, byte_ofBytes hj, hx j hj, hy j hj]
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

theorem ysim (X : Fixed W L P v0.rd v0.wr) (h : Rel W L P v0 v s) (l : L.vec = 32) {i : Y} (o : i.ok W s) {j} (t : ytrans i = some j) :
    ∃ v', vexec j v = some v' ∧ Rel W L P v0 v' (i.next s) := by
  have X' : Fixed W L P v.rd v.wr := by rw [h.k.1, h.k.2.1]; exact X
  cases i with
  | bin f z d a b =>
    have go : ∀ {len q qa qb}, vlen z = some len → xreg d = some q → xreg a = some qa → xreg b = some qb →
        Rel W L P v0 (v.setV len q (f.half (v.lane qa 0) (v.lane qb 0)) (f.half (v.lane qa 1) (v.lane qb 1))) (Y.next s (.bin f z d a b)) := fun hz hd ha hb =>
      h.setn l hd hz (Yf.hf (.inl rfl) (h.hf l ha).1 (h.hf l hb).1 f) fun _ => Yf.hf (.inr rfl) (h.hf l ha).2 (h.hf l hb).2 f
    cases f <;> simp only [ytrans, Yf.vg] at t
    case eq => untr ⟨len, hz, q, hd, qa, ha, qb, hb, rfl⟩; exact ⟨_, rfl, go hz hd ha hb⟩
    case pack => untr ⟨len, hz, q, hd, qa, ha, qb, hb, rfl⟩; exact ⟨_, rfl, go hz hd ha hb⟩
    all_goals untr ⟨_, rfl, len, hz, q, hd, qa, ha, qb, hb, rfl⟩; exact ⟨_, rfl, go hz hd ha hb⟩
  | binm f z d a m =>
    have go : ∀ {op len q qa mo}, Yf.vg f = some op → vlen z = some len → xreg d = some q → xreg a = some qa → adr m = some mo →
        ∃ v', exec (.vbinLoad op len q qa mo) v = some v' ∧ Rel W L P v0 v' (Y.next s (.binm f z d a m)) := by
      intro op len q qa mo hf hz hd ha hm
      have e : ∀ x y, op.sse.eval x y = f.half x y := fun x y => by cases f <;> cases hf <;> rfl
      have ea := ea_eq h hm
      unfold vlen at hz; split at hz
      · cases hz
        obtain ⟨p, r⟩ := h.mr.ld X' ea o (by decide)
        have hy : Hf 0 (fun i => s.m (s.ea m + i)) (v.mem.readW (v.ea mo) 128) := fun j hj => by
          dsimp only; rw [Nat.zero_add, r j hj, ← read_byte v.mem _ hj]; simp only [Mem.readW, BitVec.setWidth_eq, byte]
        refine ⟨_, by simp only [exec, State.load128, p, ite_true, Option.map_some]; rfl, ?_⟩
        rw [e]; exact h.setn (z := 16) l hd rfl (Yf.hf (.inl rfl) (h.hf l ha).1 hy f) fun c => absurd c (by decide)
      · cases hz
        obtain ⟨p, r⟩ := h.mr.ld X' ea o (by decide)
        refine ⟨_, by simp only [exec, State.load256, p, ite_true, Option.map_some]; rfl, ?_⟩
        rw [e, e]
        refine h.setn (z := 32) l hd rfl (Yf.hf (.inl rfl) (h.hf l ha).1 (fun j hj => ?_) f) fun _ => Yf.hf (.inr rfl) (h.hf l ha).2 (fun j hj => ?_) f
        · rw [Nat.zero_add, r j (by omega), ← read_byte v.mem (n := 32) _ (by omega), byte_ex hj, Nat.zero_add]; simp only [Mem.readW, BitVec.setWidth_eq]
        · rw [r (16 + j) (by omega), ← read_byte v.mem (n := 32) _ (by omega), byte_ex hj, show 128 + 8 * j = 8 * (16 + j) by omega]; simp only [Mem.readW, BitVec.setWidth_eq]
      · cases hz
    simp only [ytrans] at t
    untr ⟨op, hf, len, hz, q, hd, qa, ha, mo, hm, rfl⟩
    exact go hf hz hd ha hm
  | shi left z k d a =>
    simp only [ytrans] at t; split at t
    · next hk =>
      untr ⟨len, hz, q, hd, qa, ha, rfl⟩
      have nk : (BitVec.ofNat 8 k).toNat = k := by rw [BitVec.toNat_ofNat]; omega
      have go : ∀ {o x y}, (o = 0 ∨ o = 16) → Hf o x y → Hf o (lanes 2 fun i => if left then lane 2 x i * 2 ^ k else lane 2 x i / 2 ^ k)
          (XShiftOp.eval (if left then .psllw else .psrlw) y (BitVec.ofNat 8 k)) := by
        intro o x y o0 hx
        cases left <;> simp only [Bool.false_eq_true, ite_true, ite_false, XShiftOp.eval, nk, show ¬ 15 < k by omega] <;> refine Hf.lanes (by omega) fun i hi => ?_
        · rw [BitVec.toNat_ushiftRight, hx.lane (by omega) hi, Nat.shiftRight_eq_div_pow]
          exact (Nat.mod_eq_of_lt (Nat.lt_of_le_of_lt (Nat.div_le_self ..) (BitVec.isLt _))).symm
        · rw [BitVec.toNat_shiftLeft, hx.lane (by omega) hi, Nat.shiftLeft_eq]
      exact ⟨_, rfl, h.setn l hd hz (go (.inl rfl) (h.hf l ha).1) fun _ => go (.inr rfl) (h.hf l ha).2⟩
    · cases t
  | blend z d m a b =>
    simp only [ytrans] at t
    untr ⟨len, hz, q, hd, qa, ha, qb, hb, qm, hm, rfl⟩
    have go : ∀ {o x y w x' y' w'}, Hf o x x' → Hf o y y' → Hf o w w' → Hf o (fun j => if (w j).toNat < 128 then x j else y j) (blendvBytes x' y' w') := by
      intro o x y w x' y' w' hx hy hw j hj
      simp only [blendvBytes, byte_ofBytes hj, hx j hj, hy j hj, hw j hj, msb8]
      by_cases c : (byte w' j).toNat < 128 <;> simp [c]
    exact ⟨_, rfl, h.setn l hd hz (go (h.hf l ha).1 (h.hf l hb).1 (h.hf l hm).1) fun _ => go (h.hf l ha).2 (h.hf l hb).2 (h.hf l hm).2⟩
  | ldq d a =>
    simp only [ytrans] at t; untr ⟨q, hd, m, hm, rfl⟩
    obtain ⟨p, r⟩ := h.mr.ld X' (ea_eq h hm) o (by decide)
    refine ⟨_, by simp only [vexec, exec, State.load64, p, ite_true, Option.map_some]; rfl, h.setl (b := 0) l hd fun j hj => ⟨?_, by rw [ite_eq_right (by omega)]⟩⟩
    rw [byte_two hj]; split
    · next c => rw [r j c, ← read_byte v.mem _ c]; simp only [Mem.readW, BitVec.setWidth_eq]
    · simp
  | sto w a n =>
    match w, t, o with
    | 8, t, o =>
      simp only [ytrans] at t; untr ⟨m, hm, q, hn, rfl⟩
      obtain ⟨p, r⟩ := h.mr.st X' (ea_eq h hm) o (by decide)
      refine ⟨_, by simp only [vexec, State.store64, p, ite_true]; rfl, h.mem (r _ _ fun j hj => ?_)⟩
      rw [h.x hn j (by omega), vb_lo (by omega)]; simp only [BitVec.setWidth_eq]
      rw [byte_q hj, Nat.mul_zero, Nat.zero_add]; rfl
    | 16, t, o =>
      simp only [ytrans] at t; untr ⟨m, hm, q, hn, rfl⟩
      obtain ⟨p, r⟩ := h.mr.st X' (ea_eq h hm) o (by decide)
      refine ⟨_, by simp only [vexec, exec, State.store128, p, ite_true]; rfl, h.mem (r _ _ fun j hj => ?_)⟩
      rw [h.x hn j (by omega)]; simp only [vb, hj, ite_true, byte, BitVec.setWidth_eq]
  | ins d a m =>
    simp only [ytrans] at t; untr ⟨q, hd, qa, ha, mo, hm, rfl⟩
    obtain ⟨p, r⟩ := h.mr.ld X' (ea_eq h hm) o (by decide)
    refine ⟨_, by simp only [vexec, State.load128, p, ite_true, Option.map_some]; rfl, h.sety l hd fun j hj => ⟨?_, ?_⟩⟩
    · rw [ite_eq_left hj]; have := (h.hf l ha).1 j hj; rwa [Nat.zero_add] at this
    · rw [ite_eq_right (by omega), Nat.add_sub_cancel_left, r j hj, ← read_byte v.mem _ hj]; simp only [Mem.readW, BitVec.setWidth_eq, byte]
  | bcd d a =>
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
    refine ⟨_, by simp only [vexec, State.load32, p, ite_true, Option.map_some]; rfl, h.sety l hd fun j hj => ⟨g j hj, ?_⟩⟩
    rw [show (16 + j) % 4 = j % 4 by omega]; exact g j hj
  | getq d n =>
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
    refine (h.fl no no).set hq ?_
    have := pop32_lt (n := 32) (v := s.get n)
    rw [show (fun i => (v.gpr p).getLsbD i) = (s.get n).testBit from funext fun i => by rw [← h.g hp]; rfl, pop_link, BitVec.toNat_ofNat]; omega
  | bzl d n m =>
    simp only [ytrans] at t; untr ⟨q, hq, p, hp, r, hr, rfl⟩
    refine ⟨_, rfl, ?_⟩
    simp only [Y.next]; rw [set_fl]
    refine (h.fl no no).set32 hq ?_
    have g := g32 h hp
    rw [h.g hr]; split
    · next c =>
      rw [BitVec.toNat_setWidth, BitVec.toNat_setWidth, g]
      exact Nat.mod_eq_of_lt (Nat.lt_of_lt_of_le (Nat.mod_lt _ (Nat.two_pow_pos _)) (Nat.pow_le_pow_right (by decide) (Nat.le_of_lt c)))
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
      have g := h.g hq; have e2 := imm_eq hk
      have b1 := (v.gpr p).isLt; have b2 := ((BitVec.ofNat 32 k).signExtend 64).isLt
      have q : (v.gpr p - (BitVec.ofNat 32 k).signExtend 64).toNat = (((s.get d : Int) - k) % W64).toNat := by rw [BitVec.toNat_sub, ← g, e2]; omega
      simp only [Y.next]
      rw [show ∀ {n z c l}, (s.set d n).fl z c l = (s.fl z c l).set d n from fun {_ _ _ _} => by cases d <;> rfl]
      refine (h.fls (yes ?_) (yes ?_) fun b hb => ⟨_, _, rfl, rfl, ?_⟩).set hq q
      · rw [beq_zero, q, ← g]; congr 1; apply propext; omega
      · rw [g, e2]
      · refine (slt_eq64 _ _).trans (Eq.trans ?_ (Option.some.inj hb)); rw [g, e2]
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
end Minlz.AMD64
