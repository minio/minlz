import Minlz.ARM64.Rel
import Minlz.Embed
/-! The steps that only the Huffman decoder has do what their instructions do: `nsim`. -/
set_option linter.unusedSimpArgs false
namespace Minlz.ARM64
open Minlz.Asm
open VG hiding Byte
open VG.AArch64 hiding Cond
variable {W : World} {L : Lay} {P : Nat} {v0 v : State} {s : St}
local macro "nm" t:ident : tactic => `(tactic| simp only [trans, ntrans, bind, Option.bind_eq_some_iff, Option.some.injEq] at $t:ident)

theorem row_next {a : X} : ∀ {l : List X} {k : Nat}, row (a :: l) = true → (h : k < (a :: l).length) → xreg ((a :: l)[k]) = Nat.repeat VReg.succ k (xreg a)
  | _, 0, _, _ => rfl
  | [], k + 1, _, h => absurd h (by simp)
  | b :: l, k + 1, r, h => by
    simp only [row, Bool.and_eq_true, decide_eq_true_eq] at r
    have e := row_next (a := b) (l := l) (k := k) r.2 (by simpa using h)
    rw [List.getElem_cons_succ, e, ← succ_xreg r.1]
    clear e h r; induction k with
    | zero => rfl
    | succ k ih => simp only [Nat.repeat, ih]

/-- Loads and stores of `len` registers in a row, the first one at `a`. -/
def ldN (s : State) (t : VReg) (a : Addr) : Nat → Option State
  | 0 => some s
  | k + 1 => (s.load a 16).bind fun x => ldN (s.setV t x) t.succ (a + 16) k
def stN (s : State) (t : VReg) (a : Addr) : Nat → Option State
  | 0 => some s
  | k + 1 => (s.store a 16 (s.v t)).bind fun s' => stN s' t.succ (a + 16) k
theorem ldm_exec {len : Nat} {post : Bool} {t : VReg} {n : Reg} {j : Instr} (e : ldm len post t n = some j) (s : State) :
    exec j s = (ldN s t (s.gpr n) len).map fun s' => if post then s'.write .x n (s.gpr n + BitVec.ofNat 64 (16 * len)) else s' := by
  have a2 : s.gpr n + 16 + 16 = s.gpr n + 32 := by rw [BitVec.add_assoc]; rfl
  have a3 : s.gpr n + 32 + 16 = s.gpr n + 48 := by rw [BitVec.add_assoc]; rfl
  have l : ∀ (s : State) (t : VReg) (x : BitVec 128) (a : Addr), (s.setV t x).load a 16 = s.load a 16 := fun _ _ _ _ => rfl
  unfold ldm at e; split at e <;> cases e <;> simp only [exec, ldN, l, a2, a3]
  · cases s.load (s.gpr n) 16 <;> rfl
  · cases s.load (s.gpr n) 16 <;> rfl
  all_goals
    cases s.load (s.gpr n) 16 <;> first | rfl | skip
    cases s.load (s.gpr n + 16) 16 <;> first | rfl | skip
    cases s.load (s.gpr n + 32) 16 <;> first | rfl | skip
    cases s.load (s.gpr n + 48) 16 <;> rfl
theorem stm_exec {len : Nat} {post : Bool} {t : VReg} {n : Reg} {j : Instr} (e : stm len post t n = some j) (s : State) :
    exec j s = (stN s t (s.gpr n) len).map fun s' => if post then s'.write .x n (s.gpr n + BitVec.ofNat 64 (16 * len)) else s' := by
  have a2 : s.gpr n + 16 + 16 = s.gpr n + 32 := by rw [BitVec.add_assoc]; rfl
  have a3 : s.gpr n + 32 + 16 = s.gpr n + 48 := by rw [BitVec.add_assoc]; rfl
  unfold stm at e; split at e <;> cases e <;> simp only [exec, stN, State.store, a2, a3]
  · by_cases c : InRegions s.wr (s.gpr n) 16 <;> simp only [c, ite_true, ite_false] <;> rfl
  · by_cases c : InRegions s.wr (s.gpr n) 16 <;> simp only [c, ite_true, ite_false] <;> rfl
  all_goals
    by_cases c0 : InRegions s.wr (s.gpr n) 16 <;> simp only [c0, ite_true, ite_false, Option.bind_some, Option.bind_none] <;> first | rfl | skip
    by_cases c1 : InRegions s.wr (s.gpr n + 16) 16 <;> simp only [c1, ite_true, ite_false, Option.bind_some, Option.bind_none] <;> first | rfl | skip
    by_cases c2 : InRegions s.wr (s.gpr n + 32) 16 <;> simp only [c2, ite_true, ite_false, Option.bind_some, Option.bind_none] <;> first | rfl | skip
    by_cases c3 : InRegions s.wr (s.gpr n + 48) 16 <;> simp only [c3, ite_true, ite_false, Option.bind_some, Option.bind_none] <;> rfl

/-- Loads of registers in a row. -/
theorem ldN_ok : ∀ {l : List X} {x : X} {v : State} {s : St} {a : Addr} {n : Nat}, Rel W L P v0 v s → row (x :: l) = true →
    (∀ i, i < l.length + 1 → InRegions (v.rd ++ v.wr) (a + BitVec.ofNat 64 (16 * i)) 16) → ∀ {m : Nat → Asm.Byte},
    (∀ j, j < 16 * (l.length + 1) → m (n + j) = v.mem (a + BitVec.ofNat 64 j)) →
    ∃ v', ldN v (xreg x) a (l.length + 1) = some v' ∧ v'.gpr = v.gpr ∧ Rel W L P v0 v' (s.ldm m (x :: l) n) := by
  intro l
  induction l with
  | nil =>
    intro x v s a n h _ p m r
    have p0 := p 0 (by decide)
    simp only [Nat.mul_zero, BitVec.ofNat_eq_ofNat, BitVec.add_zero] at p0
    refine ⟨v.setV (xreg x) (v.mem.read a 16), by simp only [ldN, List.length_nil, State.load, p0, ite_true, Option.bind_some], rfl, h.setx x fun j hj => ?_⟩
    rw [r j (by simpa using hj)]; exact (read_byte v.mem _ hj).symm
  | cons y l ih =>
    intro x v s a n h rw' p m r
    simp only [row, Bool.and_eq_true, decide_eq_true_eq] at rw'
    have p0 := p 0 (by omega)
    simp only [Nat.mul_zero, BitVec.ofNat_eq_ofNat, BitVec.add_zero] at p0
    have h1 := h.setx x (w := v.mem.read a 16) (f := fun j => m (n + j)) fun j hj => by
      rw [r j (by simp only [List.length_cons]; omega)]; exact (read_byte v.mem _ hj).symm
    have sh : ∀ k, a + 16 + BitVec.ofNat 64 k = a + BitVec.ofNat 64 (16 + k) := fun k => by rw [BitVec.add_assoc, BitVec.ofNat_add]; rfl
    obtain ⟨v', e1, e2, e3⟩ := ih (x := y) (a := a + 16) (n := n + 16) h1 rw'.2
      (fun i hi => by rw [sh, show 16 + 16 * i = 16 * (i + 1) by omega]; exact p (i + 1) (by simp only [List.length_cons]; omega)) (m := m)
      fun j hj => by rw [sh, Nat.add_assoc]; exact r (16 + j) (by simp only [List.length_cons]; omega)
    refine ⟨v', ?_, e2, e3⟩
    rw [show (y :: l).length + 1 = (l.length + 1) + 1 from rfl, ldN]
    simp only [State.load, p0, ite_true, Option.bind_some, succ_xreg rw'.1]; exact e1
/-- The first of several rows of 16 bytes, and the others. -/
theorem Wr.head {n k : Nat} (o : Wr W n (16 * (k + 1 + 1))) : Wr W n 16 ∧ Wr W (n + 16) (16 * (k + 1)) := by
  rcases o with o | o | ⟨a, b, c⟩
  · exact ⟨.inl (by omega), .inl (by omega)⟩
  · exact ⟨.inr (.inl (by omega)), .inr (.inl (by omega))⟩
  · exact ⟨.inr (.inr ⟨by omega, by omega, by omega⟩), .inr (.inr ⟨by omega, by omega, by omega⟩)⟩
/-- What a store of registers in a row writes. -/
abbrev rowOf (s : St) (x : List X) (j : Nat) : Asm.Byte := if h : j / 16 < x.length then s.getx x[j / 16] (j % 16) else 0
theorem stN_ok : ∀ {l : List X} {x : X} {v : State} {s : St} {a : Addr} {n : Nat}, Fixed W L P v.rd v.wr → Rel W L P v0 v s → row (x :: l) = true →
    a.toNat = n → Wr W n (16 * (l.length + 1)) → n + 16 * (l.length + 1) < 2 ^ 64 →
    ∃ v', stN v (xreg x) a (l.length + 1) = some v' ∧ v'.gpr = v.gpr ∧ Rel W L P v0 v' { s with m := put s.m n (16 * (l.length + 1)) (rowOf s (x :: l)) } := by
  intro l
  induction l with
  | nil =>
    intro x v s a n F h _ e o _
    obtain ⟨p, r⟩ := h.mr.st F e (w := 16) (by simpa using o) (by decide)
    refine ⟨{ v with mem := v.mem.write a 16 (v.v (xreg x)) }, by simp only [stN, List.length_nil, State.store, p, ite_true, Option.bind_some], rfl, ?_⟩
    refine h.mem (r _ _ fun j hj => ?_)
    simp only [rowOf, List.length_cons, List.length_nil, show j / 16 = 0 by omega, show 0 < 0 + 1 by decide, dite_true, List.getElem_cons_zero, Nat.mod_eq_of_lt hj]
    exact h.x x j hj
  | cons y l ih =>
    intro x v s a n F h rw' e o top
    simp only [row, Bool.and_eq_true, decide_eq_true_eq] at rw'
    simp only [List.length_cons] at o top ⊢
    have o' := Wr.head o
    obtain ⟨p, r⟩ := h.mr.st F e (w := 16) o'.1 (by decide)
    have h1 := h.mem (r _ _ fun j hj => h.x x j hj)
    obtain ⟨v', e1, e2, e3⟩ := ih (x := y) (a := a + 16) (n := n + 16) (v := { v with mem := v.mem.write a 16 (v.v (xreg x)) }) F h1 rw'.2 (by bv_omega) o'.2 (by omega)
    refine ⟨v', ?_, e2, ?_⟩
    · rw [stN]; simp only [State.store, p, ite_true, Option.bind_some, succ_xreg rw'.1]; exact e1
    · have g : ∀ (x : X) (m), ({ s with m := m } : St).getx x = s.getx x := fun x m => by cases x <;> rfl
      have q : put (put s.m n 16 (s.getx x)) (n + 16) (16 * (l.length + 1)) (rowOf { s with m := put s.m n 16 (s.getx x) } (y :: l)) = put s.m n (16 * (l.length + 1 + 1)) (rowOf s (x :: y :: l)) := by
        funext i; simp only [put]
        by_cases c1 : n + 16 ≤ i ∧ i < n + 16 + 16 * (l.length + 1)
        · rw [ite_eq_left c1, ite_eq_left (by omega)]
          obtain ⟨k, hk⟩ : ∃ k, (i - n) / 16 = k + 1 := ⟨(i - n) / 16 - 1, by omega⟩
          simp only [rowOf, hk, show (i - (n + 16)) / 16 = k by omega, show (i - (n + 16)) % 16 = (i - n) % 16 by omega, List.length_cons, show k < l.length + 1 by omega,
            show k + 1 < l.length + 1 + 1 by omega, dite_true, List.getElem_cons_succ, g]
        · rw [ite_eq_right c1]
          by_cases c2 : n ≤ i ∧ i < n + 16
          · rw [ite_eq_left c2, ite_eq_left (by omega)]
            simp only [rowOf, show (i - n) / 16 = 0 by omega, List.length_cons, show 0 < l.length + 1 + 1 by omega, dite_true, List.getElem_cons_zero, show (i - n) % 16 = i - n by omega]
          · rw [ite_eq_right c2, ite_eq_right (by omega)]
      rw [← q]; exact e3

theorem st_same (v : State) (a : Addr) {n : Nat} {x : BitVec (8 * n)} {v' : State} (h : v.store a n x = some v') : v'.gpr = v.gpr := by
  simp only [State.store] at h; split at h <;> cases h; rfl
theorem pop_eq (x : BitVec 8) : BitVec.ofNat 8 (pop 8 x.toNat) = x.cpop := by
  revert x; decide +kernel
theorem sli_eq (n d : BitVec 8) {k : Nat} (hk : k < 8) : BitVec.ofNat 8 (n.toNat * 2 ^ k % 256 + d.toNat % 2 ^ k) = VShiftOp.sli.eval k 8 d n := by
  simp only [VShiftOp.eval]; apply BitVec.eq_of_getLsbD_eq; intro i hi
  have e : n.toNat * 2 ^ k % 256 + d.toNat % 2 ^ k = (n.toNat * 2 ^ k + d.toNat % 2 ^ k) % 256 := by
    have h1 : 2 ^ k ∣ 256 := ⟨2 ^ (8 - k), by rw [← Nat.pow_add, show k + (8 - k) = 8 by omega]⟩
    obtain ⟨c, hc⟩ := h1
    have p : 0 < 2 ^ k := Nat.pow_pos (by decide)
    have m : n.toNat * 2 ^ k % 256 = 2 ^ k * (n.toNat % c) := by rw [hc, Nat.mul_comm n.toNat, Nat.mul_mod_mul_left]
    have q : 0 < c := by rcases Nat.eq_zero_or_pos c with q | q; · subst q; omega
                         · exact q
    have l1 := Nat.mod_lt n.toNat q; have l2 := Nat.mod_lt d.toNat p
    have l3 : 2 ^ k * (n.toNat % c) + 2 ^ k ≤ 2 ^ k * c := by rw [← Nat.mul_succ]; exact Nat.mul_le_mul_left _ l1
    rw [← Nat.mod_eq_of_lt (show n.toNat * 2 ^ k % 256 + d.toNat % 2 ^ k < 256 by rw [m, hc]; omega), Nat.mod_add_mod]
  rw [e, BitVec.getLsbD_ofNat, show 256 = 2 ^ 8 from rfl, Nat.testBit_mod_two_pow, Nat.mul_comm, Nat.testBit_two_pow_mul_add _ (Nat.mod_lt _ (Nat.pow_pos (by decide)))]
  simp only [BitVec.getLsbD_or, BitVec.getLsbD_and, BitVec.getLsbD_not, BitVec.getLsbD_shiftLeft, BitVec.getLsbD_allOnes, hi, decide_true, Bool.true_and]
  by_cases c : i < k
  · simp [c, Nat.testBit_mod_two_pow, BitVec.getLsbD]
  · simp [c, BitVec.getLsbD, show i - k < 8 by omega]
theorem shs_eq {w : Nat} (n : BitVec (8 * w)) (m : BitVec 8) : (if 0 ≤ m.toInt then n <<< m.toInt.toNat else n >>> (-m.toInt).toNat).toNat = shs w n.toNat m.toNat := by
  have hm := m.isLt
  rw [BitVec.toInt_eq_toNat_cond, shs]
  by_cases c : m.toNat < 128
  · rw [ite_eq_left (show 2 * m.toNat < 2 ^ 8 by omega), ite_eq_left (by omega), ite_eq_left c, BitVec.toNat_shiftLeft, Nat.shiftLeft_eq, Nat.pow_mul]; rfl
  · rw [ite_eq_right (show ¬ 2 * m.toNat < 2 ^ 8 by omega), ite_eq_right (by omega), ite_eq_right c, BitVec.toNat_ushiftRight, Nat.shiftRight_eq_div_pow,
      show (-((m.toNat : Int) - (2 ^ 8 : Nat))).toNat = 256 - m.toNat by omega]
/-- A byte of a vector of numbers of 32 bits, and of 64. -/
theorem byte_ofVWords {f : Nat → BitVec 32} {j : Nat} (hj : j < 16) : (ofVWords (f 0) (f 1) (f 2) (f 3)).extractLsb' (8 * j) 8 = (f (j / 4)).extractLsb' (8 * (j % 4)) 8 := by
  apply BitVec.eq_of_getLsbD_eq; intro i hi
  obtain ⟨a, b, rfl, ha, hb⟩ : ∃ a b, j = 4 * a + b ∧ a < 4 ∧ b < 4 := ⟨j / 4, j % 4, by omega, by omega, by omega⟩
  rw [show (4 * a + b) / 4 = a by omega, show (4 * a + b) % 4 = b by omega]
  simp only [ofVWords, BitVec.getLsbD_extractLsb', BitVec.getLsbD_append, hi, decide_true, Bool.true_and]
  obtain rfl | rfl | rfl | rfl : a = 0 ∨ a = 1 ∨ a = 2 ∨ a = 3 := by omega
  all_goals (repeat first | rw [ite_eq_left (by omega)] | rw [ite_eq_right (by omega)]) <;> congr 1 <;> omega
theorem byte_ofVDwords {f : Nat → BitVec 64} {j : Nat} (hj : j < 16) : (ofVDwords (f 0) (f 1)).extractLsb' (8 * j) 8 = (f (j / 8)).extractLsb' (8 * (j % 8)) 8 := by
  apply BitVec.eq_of_getLsbD_eq; intro i hi
  obtain ⟨a, b, rfl, ha, hb⟩ : ∃ a b, j = 8 * a + b ∧ a < 2 ∧ b < 8 := ⟨j / 8, j % 8, by omega, by omega, by omega⟩
  rw [show (8 * a + b) / 8 = a by omega, show (8 * a + b) % 8 = b by omega]
  simp only [ofVDwords, BitVec.getLsbD_extractLsb', BitVec.getLsbD_append, hi, decide_true, Bool.true_and]
  obtain rfl | rfl : a = 0 ∨ a = 1 := by omega
  all_goals (repeat first | rw [ite_eq_left (by omega)] | rw [ite_eq_right (by omega)]) <;> congr 1 <;> omega
/-- What `ushl` does to one number of `w` bytes. -/
theorem ushl_byte {w : Nat} (hw : 1 ≤ w) {X M : Nat → Asm.Byte} {x m : BitVec 128} (hx : ∀ j, j < 16 → X j = x.extractLsb' (8 * j) 8) (hm : ∀ j, j < 16 → M j = m.extractLsb' (8 * j) 8)
    {i k : Nat} (hi : w * i + w ≤ 16) (hk : k < w) {u v : BitVec (8 * w)} (hu : u = x.extractLsb' (8 * (w * i)) (8 * w)) (hv : v = m.extractLsb' (8 * (w * i)) (8 * w)) :
    byteOf (shs w (lane w X i) (M (w * i)).toNat) k = (if 0 ≤ (v.setWidth 8).toInt then u <<< (v.setWidth 8).toInt.toNat else u >>> (-(v.setWidth 8).toInt).toNat).extractLsb' (8 * k) 8 := by
  have e : v.setWidth 8 = M (w * i) := by
    rw [hm _ (by omega), hv]; apply BitVec.eq_of_getLsbD_eq; intro b hb
    simp only [BitVec.getLsbD_setWidth, BitVec.getLsbD_extractLsb', hb, show b < 8 * w by omega, decide_true, Bool.true_and]
  have l : lane w X i = u.toNat := by rw [lane, le_bits (v := x) (k := w * i) fun j hj => hx _ (by omega), hu]
  refine byteOf_low ?_ hk
  rw [e, shs_eq, l]; refine (Nat.mod_eq_of_lt ?_).symm; rw [← shs_eq]; exact BitVec.isLt _
theorem ldm_get (m : Nat → Asm.Byte) (b : R) : ∀ (x : List X) (s : St) (a : Nat), (s.ldm m x a).get b = s.get b
  | [], _, _ => rfl
  | x :: l, s, a => (ldm_get m b l _ _).trans (by cases x <;> cases b <;> rfl)
theorem m_get (s : St) (m) (b : R) : ({ s with m := m } : St).get b = s.get b := by cases b <;> rfl
/-- The base after an access of registers in a row, which moves only if the instruction says so. -/
theorem post_ok {v v' : State} {s s' : St} (h : Rel W L P v0 v s) (h' : Rel W L P v0 v' s') {b : R} {p : Reg} (hp : reg b = some p) (g : s'.get b = s.get b) {k len : Nat}
    (c : k = 0 ∨ k = 16 * len) (hl : 1 ≤ len) :
    Rel W L P v0 (if (decide (k ≠ 0)) = true then v'.write .x p (v.gpr p + BitVec.ofNat 64 (16 * len)) else v') (s'.set b ((s.get b + k) % W64)) := by
  have lt := (v.gpr p).isLt; rw [h.g hp] at lt
  rcases c with rfl | rfl
  · rw [ite_eq_right (by simp), Nat.add_zero, Nat.mod_eq_of_lt lt, ← g, set_get]; exact h'
  · rw [ite_eq_left (by simp; omega)]
    have e : (v.gpr p + BitVec.ofNat 64 (16 * len)).toNat = (s.get b + 16 * len) % W64 := by rw [BitVec.toNat_add, BitVec.toNat_ofNat, h.g hp]; omega
    exact Rel.set (z := .x) h' hp e

theorem uzp_eq {x y : BitVec 128} {j : Nat} (hj : j < 16) : (VPermOp.uzp1.eval .b16 x y).extractLsb' (8 * j) 8 =
    if j < 8 then x.extractLsb' (8 * (2 * j)) 8 else y.extractLsb' (8 * (2 * (j - 8))) 8 := by
  rw [VPermOp.eval, VArr.ofLanes, byte_ofVBytes hj]
  obtain h | h | h | h | h | h | h | h | h | h | h | h | h | h | h | h : j = 0 ∨ j = 1 ∨ j = 2 ∨ j = 3 ∨ j = 4 ∨ j = 5 ∨ j = 6 ∨ j = 7 ∨ j = 8 ∨
    j = 9 ∨ j = 10 ∨ j = 11 ∨ j = 12 ∨ j = 13 ∨ j = 14 ∨ j = 15 := by omega
  all_goals subst h; simp [VArr.lanes, List.range, List.range.loop, vbyte]
theorem lit_eq {l h j : Nat} (c : l < 2 ^ 64 ∧ h < 2 ^ 64) (hj : j < 16) : (BitVec.ofNat 64 h ++ BitVec.ofNat 64 l).extractLsb' (8 * j) 8 =
    if j < 8 then byteOf l j else byteOf h (j - 8) := by
  rw [show BitVec.ofNat 64 h ++ BitVec.ofNat 64 l = BitVec.ofNat 128 (l + h * 2 ^ 64) by
    apply BitVec.eq_of_toNat_eq; rw [BitVec.toNat_append, ← Nat.shiftLeft_add_eq_or_of_lt (BitVec.isLt _), Nat.shiftLeft_eq, BitVec.toNat_ofNat, BitVec.toNat_ofNat, BitVec.toNat_ofNat]; omega]
  have e := byte_ofNat (n := l + h * 2 ^ 64) (k := 16) (by decide) hj
  rw [Nat.mod_eq_of_lt (by omega), ite_eq_left hj] at e
  rw [e]; apply BitVec.eq_of_toNat_eq
  obtain h | h | h | h | h | h | h | h | h | h | h | h | h | h | h | h : j = 0 ∨ j = 1 ∨ j = 2 ∨ j = 3 ∨ j = 4 ∨ j = 5 ∨ j = 6 ∨ j = 7 ∨ j = 8 ∨
    j = 9 ∨ j = 10 ∨ j = 11 ∨ j = 12 ∨ j = 13 ∨ j = 14 ∨ j = 15 := by omega
  all_goals subst h; simp [byteOf]; try omega

/-- What only the Huffman decoder has: each step is what its instruction does. -/
theorem nsim (F : Fixed W L P v.rd v.wr) (h : Rel W L P v0 v s) {o' : N} (o : o'.ok W s) {j : Instr} (t : ntrans o' = some j) :
    ∃ v', exec j v = some v' ∧ Rel W L P v0 v' (o'.next s) := by
  have k1 : ∀ {b p} (k : Nat), reg b = some p → (v.gpr p + BitVec.ofNat 64 k).toNat = (s.get b + k) % W64 := fun k hp => by
    rw [BitVec.toNat_add, BitVec.toNat_ofNat, h.g hp]; omega
  cases o' with
  | tbl k d i l =>
    cases l with
    | nil => cases t
    | cons x l =>
      simp only [ntrans] at t; split at t
      · next c =>
        cases t
        refine ⟨_, by simp only [exec, VOp.eval, show 1 ≤ l.length + 1 ∧ l.length + 1 ≤ 4 by omega, and_self, ite_true, Option.map_some]; rfl, h.setx d fun j hj => ?_⟩
        rw [byte_ofVBytes hj]; simp only [tableByte, vbyte, ← h.x i j hj]
        by_cases c1 : (s.getx i j).toNat / 16 < (x :: l).length
        · rw [dite_eq_left c1, ite_eq_left (show (s.getx i j).toNat < 16 * (l.length + 1) by simp only [List.length_cons] at c1; omega), ← row_next c.2 c1]; exact h.x _ _ (by omega)
        · rw [dite_eq_right c1, ite_eq_right (show ¬ (s.getx i j).toNat < 16 * (l.length + 1) by simp only [List.length_cons] at c1; omega)]; cases k
          · rfl
          · exact h.x d j hj
      · cases t
  | cnt d n =>
    cases t
    refine ⟨_, rfl, h.setx d fun j hj => ?_⟩
    rw [byte_ofVBytes hj]; split
    · rw [h.x n j hj, pop_eq]; rfl
    · rfl
  | sum8 d n =>
    cases t
    refine ⟨_, rfl, h.setx d fun j hj => ?_⟩
    rw [byteSum8, ARM64.sum8, sum_congr' (g := fun i => (s.getx n i).toNat) (h := fun e => (vbyte (v.v (xreg n)) e).toNat) fun i hi => congrArg BitVec.toNat (h.x n i (by omega))]
    exact (byte_ofNat (k := 2) (by decide) hj).symm
  | sli d n k =>
    simp only [ntrans] at t; split at t
    · next c =>
      cases t
      refine ⟨_, by simp only [exec, VOp.eval, VShiftOp.ok, VArr.esize, c, decide_true, ite_true, Option.map_some]; rfl, h.setx d fun j hj => ?_⟩
      simp only [VArr.map2]; rw [byte_ofVBytes hj, h.x n j hj, h.x d j hj]; exact sli_eq _ _ c
    · cases t
  | ushl w d n m =>
    match w, t with
    | 1, t =>
      cases t; refine ⟨_, rfl, h.setx d fun j hj => ?_⟩
      simp only [VArr.map2]; rw [byte_ofVBytes hj]
      have q := ushl_byte (w := 1) (by decide) (h.x n) (h.x m) (i := j) (k := 0) (by omega) (by decide) (u := vbyte (v.v (xreg n)) j) (v := vbyte (v.v (xreg m)) j)
        (by rw [Nat.one_mul]; rfl) (by rw [Nat.one_mul]; rfl)
      rw [lanes, Nat.div_one, Nat.mod_one, q]; exact BitVec.extractLsb'_eq_self
    | 2, t =>
      cases t; refine ⟨_, rfl, h.setx d fun j hj => ?_⟩
      simp only [VArr.map2]; rw [byte_ofVHalves hj]
      exact ushl_byte (w := 2) (by decide) (h.x n) (h.x m) (by omega) (by omega) (by rw [vhalf, show 8 * (2 * (j / 2)) = 16 * (j / 2) by omega]) (by rw [vhalf, show 8 * (2 * (j / 2)) = 16 * (j / 2) by omega])
    | 4, t =>
      cases t; refine ⟨_, rfl, h.setx d fun j hj => ?_⟩
      simp only [VArr.map2]; rw [byte_ofVWords (f := fun i => ushlLane (vword (v.v (xreg n)) i) (vword (v.v (xreg m)) i)) hj]
      exact ushl_byte (w := 4) (by decide) (h.x n) (h.x m) (by omega) (by omega) (by rw [vword, show 8 * (4 * (j / 4)) = 32 * (j / 4) by omega]) (by rw [vword, show 8 * (4 * (j / 4)) = 32 * (j / 4) by omega])
    | 8, t =>
      cases t; refine ⟨_, rfl, h.setx d fun j hj => ?_⟩
      simp only [VArr.map2]; rw [byte_ofVDwords (f := fun i => ushlLane (vdword (v.v (xreg n)) i) (vdword (v.v (xreg m)) i)) hj]
      exact ushl_byte (w := 8) (by decide) (h.x n) (h.x m) (by omega) (by omega) (by rw [vdword, show 8 * (8 * (j / 8)) = 64 * (j / 8) by omega]) (by rw [vdword, show 8 * (8 * (j / 8)) = 64 * (j / 8) by omega])
  | tst d n m =>
    cases t
    refine ⟨_, rfl, h.setx d fun j hj => ?_⟩
    simp only [VArr.map2]; rw [byte_ofVBytes hj, h.x n j hj, h.x m j hj]; rfl
  | orr d n m => cases t; exact ⟨_, rfl, h.setx d fun j hj => by rw [h.x n j hj, h.x m j hj, ← BitVec.extractLsb'_or]⟩
  | sel d n m =>
    cases t
    refine ⟨_, rfl, h.setx d fun j hj => ?_⟩
    rw [h.x n j hj, h.x m j hj, h.x d j hj]
    apply BitVec.eq_of_getLsbD_eq; intro i hi
    simp only [VSelOp.eval, BitVec.getLsbD_extractLsb', BitVec.getLsbD_or, BitVec.getLsbD_and, BitVec.getLsbD_xor, BitVec.getLsbD_not, hi, show 8 * j + i < 128 by omega, decide_true, Bool.true_and]
    cases (v.v (xreg n)).getLsbD (8 * j + i) <;> cases (v.v (xreg m)).getLsbD (8 * j + i) <;> cases (v.v (xreg d)).getLsbD (8 * j + i) <;> rfl
  | uzp d n m =>
    cases t
    exact ⟨_, rfl, h.setx d fun j hj => by
      rw [uzp_eq hj]; split
      · exact h.x n _ (by omega)
      · exact h.x m _ (by omega)⟩
  | mov d n => cases t; exact ⟨_, rfl, h.setx d fun j hj => h.x n j hj⟩
  | dup w d n =>
    match w, t with
    | 1, t =>
      nm t; obtain ⟨p, hp, rfl⟩ := t
      refine ⟨_, rfl, h.setx d fun j hj => ?_⟩
      rw [byte_ofVBytes hj, Nat.mod_one, ← h.g hp]
      apply BitVec.eq_of_toNat_eq; rw [BitVec.toNat_setWidth, byteOf_zero]
    | 2, t =>
      nm t; obtain ⟨p, hp, rfl⟩ := t
      refine ⟨_, rfl, h.setx d fun j hj => ?_⟩
      rw [byte_ofVHalves hj]; exact byteOf_low (w := 2) (by rw [BitVec.toNat_setWidth, h.g hp]) (by omega)
    | 8, t =>
      nm t; obtain ⟨p, hp, rfl⟩ := t
      refine ⟨_, rfl, h.setx d fun j hj => ?_⟩
      rw [byte_ofVDwords (f := fun _ => v.gpr p) hj]; exact byteOf_low (w := 8) (by rw [← h.g hp]; exact (Nat.mod_eq_of_lt (BitVec.isLt _)).symm) (by omega)
  | lit d l h' => cases t
  | low d n =>
    nm t; obtain ⟨p, hp, rfl⟩ := t
    refine ⟨_, rfl, h.set (z := .w) hp ?_⟩
    rw [le_bits (v := v.v (xreg n)) (k := 0) fun j hj => by rw [Nat.zero_add]; exact h.x n _ (by omega)]
  | ldm l b k =>
    cases l with
    | nil => cases t
    | cons x l =>
      simp only [ntrans] at t; split at t
      · next c =>
        obtain ⟨c0, c1, c2⟩ := c
        untr ⟨p, hp, t⟩
        obtain ⟨p1, r⟩ := h.mr.ld F (h.g hp) o (by simp only [List.length_cons]; omega)
        have tp := Rd.top F o (by simp only [List.length_cons]; omega)
        simp only [List.length_cons] at p1 r tp
        have sub : ∀ i, i < l.length + 1 → InRegions (v.rd ++ v.wr) (v.gpr p + BitVec.ofNat 64 (16 * i)) 16 := fun i hi => by
          obtain ⟨g, g1, g2⟩ := p1
          refine ⟨g, g1, ?_⟩
          have := h.g hp
          simp only [Region.Contains] at g2 ⊢; bv_omega
        obtain ⟨v', e1, e2, e3⟩ := ldN_ok h c1 sub r
        exact ⟨_, by rw [ldm_exec t, e1]; rfl, post_ok h e3 hp (ldm_get ..) c2 (by omega)⟩
      · cases t
  | stm l b k =>
    cases l with
    | nil => cases t
    | cons x l =>
      simp only [ntrans] at t; split at t
      · next c =>
        obtain ⟨c0, c1, c2⟩ := c
        untr ⟨p, hp, t⟩
        have tp := Rd.top F (.inl o) (by simp only [List.length_cons]; omega)
        simp only [List.length_cons] at tp
        obtain ⟨v', e1, e2, e3⟩ := stN_ok F h c1 (h.g hp) o (by omega)
        exact ⟨_, by rw [stm_exec t, e1]; rfl, post_ok h e3 hp (m_get ..) c2 (by omega)⟩
      · cases t
  | ldr d b k =>
    nm t; obtain ⟨p, hp, q, hq, rfl⟩ := t
    obtain ⟨p1, r⟩ := h.mr.ld F (h.g hp) o (by decide)
    refine ⟨_, by simp only [exec, State.load, p1, ite_true, Option.map_some]; rfl,
      Rel.set (z := .x) (h.setx d fun j hj => ?_) hp (by rw [BitVec.toNat_add, h.g hp, h.g hq]; rfl)⟩
    rw [r j hj]; exact (read_byte v.mem _ hj).symm
  | str n b k =>
    nm t; obtain ⟨p, hp, q, hq, rfl⟩ := t
    obtain ⟨p1, r⟩ := h.mr.st F (h.g hp) (w := 16) o (by decide)
    exact ⟨_, by simp only [exec, State.store, p1, ite_true, Option.map_some]; rfl,
      Rel.set (z := .x) (h.mem (r _ _ fun j hj => h.x n j hj)) hp (by rw [BitVec.toNat_add, h.g hp, h.g hq]; rfl)⟩
  | ldd d b k =>
    simp only [ntrans] at t; split at t
    · next c =>
      untr ⟨p, hp, rfl⟩
      obtain ⟨p1, r⟩ := h.mr.ld F (h.g hp) o (by decide)
      refine ⟨_, by simp only [exec, c, State.load, p1, ite_true, Option.map_some]; rfl, Rel.set (z := .x) (h.setx d fun j hj => ?_) hp (k1 k hp)⟩
      rw [wide8]; split
      · next c => rw [r j c]; exact (read_byte v.mem _ c).symm
      · rfl
    · cases t
  | ldh d b k =>
    simp only [ntrans] at t; split at t
    · next c =>
      subst c
      untr ⟨p, hp, rfl⟩
      obtain ⟨p1, r⟩ := h.mr.ld F (h.g hp) o (by decide)
      refine ⟨_, by simp only [exec, State.load, p1, ite_true, Option.map_some]; rfl, Rel.set (z := .x) (h.setx d fun j hj => ?_) hp (k1 2 hp)⟩
      rw [byte_ofVHalves hj, r _ (by omega)]; exact (read_byte v.mem _ (by omega)).symm
    · cases t
  | st w n b k =>
    simp only [ntrans] at t; split at t
    · next c =>
      untr ⟨z, hz, q, hq, p, hp, rfl⟩
      obtain ⟨e, e8⟩ := msize_eq hz; subst e
      have c1 : ¬ q = p := fun e => c.2 ((reg_inj hq hp).mp e)
      obtain ⟨p1, r⟩ := h.mr.st F (h.g hp) o (by cases z <;> decide)
      refine ⟨_, by simp only [exec, c.1, c1, ne_eq, not_false_eq_true, and_self, State.store, p1, ite_true, Option.map_some]; rfl,
        Rel.set (z := .x) (h.mem (r _ _ fun j hj => byteOf_low ?_ hj)) hp (k1 k hp)⟩
      rw [BitVec.toNat_setWidth, rx, h.g hq]
    · cases t
  | csinc c d n m =>
    obtain ⟨b, hb⟩ : ∃ b, holds s c = some b := Option.ne_none_iff_exists'.mp o
    nm t; obtain ⟨q, hq, p, hp, r, hr, k, hk, rfl⟩ := t
    refine ⟨_, rfl, h.set (z := .x) hq ?_⟩
    rw [flsim h hb hk, hb, rx, rx]
    cases b
    · simp [BitVec.toNat_add, h.g hr]; rfl
    · simp [h.g hp]
  | czero c d m =>
    obtain ⟨b, hb⟩ : ∃ b, holds s c = some b := Option.ne_none_iff_exists'.mp o
    nm t; obtain ⟨q, hq, r, hr, k, hk, rfl⟩ := t
    refine ⟨_, rfl, h.set (z := .x) hq ?_⟩
    rw [flsim h hb hk, hb, rx]
    cases b
    · simp [h.g hr]
    · simp
  | madd d n m a =>
    nm t; obtain ⟨q, hq, p, hp, r, hr, u, hu, rfl⟩ := t
    refine ⟨_, rfl, (h.set (z := .x) hq ?_).nofl⟩
    rw [rx, rx, rx, BitVec.toNat_add, BitVec.toNat_mul, h.g hp, h.g hr, h.g hu, show Size.x.bits = 64 from rfl]; omega
  | subsl d n m k =>
    simp only [ntrans] at t; split at t
    · next c =>
      untr ⟨q, hq, p, hp, r, hr, rfl⟩
      exact ⟨_, by simp only [exec, RegShift.eval, Size.bits, c, ite_true]; rfl, subs_rel h hq (gz h .q hp) (by rw [rx, BitVec.toNat_shiftLeft, h.g hr, Nat.shiftLeft_eq])⟩
    · cases t
  | orsr d n m k =>
    simp only [ntrans] at t; split at t
    · next c =>
      untr ⟨q, hq, p, hp, r, hr, rfl⟩
      refine ⟨_, by simp only [exec, RegShift.eval, Size.bits, c, ite_true]; rfl, (h.set (z := .x) hq ?_).nofl⟩
      rw [rx, rx, BitVec.toNat_or, BitVec.toNat_ushiftRight, h.g hp, h.g hr, Nat.shiftRight_eq_div_pow]
    · cases t
  | subsi d n k =>
    simp only [ntrans] at t; split at t
    · next c =>
      untr ⟨q, hq, p, hp, rfl⟩
      have a := gz h .q hp
      have b : (BitVec.ofNat 64 k).toNat = k := of_lt c (by decide)
      refine ⟨_, by simp only [exec, c, ite_true]; rfl, ?_⟩
      have f := cmp_rel64 h a b
      have q := (h.set hq (z := .x) (n := (((s.get n : Int) - k) % W64).toNat) ((congrArg BitVec.toNat (sub_fl (z := .x) (a := v.read .x p) (b := BitVec.ofNat 64 k)).2.2).trans (sub_toNat.trans (by rw [show (v.read .x p).toNat = s.get n from a, b]))))
      exact q.fls f.zf f.cf f.lf
    · cases t
  | add0 b d n =>
    nm t; obtain ⟨q, hq, p, hp, rfl⟩ := t
    cases b <;> exact ⟨_, rfl, h.set (z := .x) hq (by simp [rx, h.g hp])⟩
  | gtu d n m =>
    cases t
    refine ⟨_, rfl, h.setx d fun j hj => ?_⟩
    simp only [VArr.map2]; rw [byte_ofVBytes hj, h.x n j hj, h.x m j hj]; simp only [VCmpOp.test, decide_eq_true_eq]; rfl
  | addp d n m =>
    cases t
    refine ⟨_, rfl, h.setx d fun j hj => ?_⟩
    rw [byte_ofVBytes hj]
    by_cases c : j < 8
    · simp only [c, ite_true, Nat.mod_eq_of_lt c]; rw [h.x n _ (by omega), h.x n _ (by omega)]; rfl
    · simp only [c, ite_false, show j % 8 = j - 8 by omega]; rw [h.x m _ (by omega), h.x m _ (by omega)]; rfl
  | sumb d n =>
    cases t
    refine ⟨_, rfl, h.setx d fun j hj => ?_⟩
    rw [byteSum8, ARM64.sum8, sum_congr' (g := fun i => (s.getx n i).toNat) (h := fun e => (vbyte (v.v (xreg n)) e).toNat) fun i hi => congrArg BitVec.toNat (h.x n i (by omega))]
    exact (byte_ofNat (k := 1) (by decide) hj).symm
  | extr d n m k =>
    simp only [ntrans] at t; split at t
    · next c =>
      cases t
      refine ⟨_, by simp only [exec, VOp.eval, c, ite_true, Option.map_some]; rfl, h.setx d fun j hj => ?_⟩
      apply BitVec.eq_of_getLsbD_eq; intro i hi
      simp only [BitVec.getLsbD_extractLsb', BitVec.getLsbD_ushiftRight, BitVec.getLsbD_append, hi, show 0 + (8 * j + i) < 128 by omega, show 8 * j + i < 128 by omega, decide_true, Bool.true_and]
      split
      · next c1 => rw [h.x n _ c1, ite_eq_left (by omega), BitVec.getLsbD_extractLsb', decide_eq_true hi, Bool.true_and]; exact congrArg (BitVec.getLsbD _) (by omega)
      · next c1 => rw [h.x m _ (by omega), ite_eq_right (by omega), BitVec.getLsbD_extractLsb', decide_eq_true hi, Bool.true_and]; exact congrArg (BitVec.getLsbD _) (by omega)
    · cases t
  | getb d n =>
    nm t; obtain ⟨p, hp, rfl⟩ := t
    refine ⟨_, rfl, h.set (z := .w) hp ?_⟩
    rw [BitVec.toNat_setWidth, h.x n 0 (by decide)]
    exact Nat.mod_eq_of_lt (Nat.lt_of_lt_of_le (BitVec.isLt _) (by decide))
  | std a n =>
    have fin : ∀ {a' : Addr}, a'.toNat = s.ea a → ∃ v', v.store a' 8 ((v.v (xreg n)).setWidth 64) = some v' ∧ Rel W L P v0 v' ((N.std a n).next s) := fun e => by
      obtain ⟨p, r⟩ := h.mr.st F e (w := 8) o (by decide)
      refine ⟨_, by simp only [State.store, p, ite_true]; rfl, h.mem (r _ _ fun j hj => ?_)⟩
      rw [h.x n j (by omega)]; apply BitVec.eq_of_getLsbD_eq; intro i hi
      simp only [BitVec.getLsbD_extractLsb', BitVec.getLsbD_setWidth, hi, show 8 * j + i < 64 by omega, decide_true, Bool.true_and]
    simp only [ntrans] at t; split at t
    all_goals first | (cases t; done) | (rename_i e; cases e; done) | skip
    · rename_i e; cases e; untr ⟨p, hp, q, hq, rfl⟩
      exact fin (by have := h.g hp; have := h.g hq; simp only [addrR, Bool.false_eq_true, ite_false, BitVec.shiftLeft_zero, St.ea, St.idx, Asm.Sc.mul, BitVec.toNat_add, *]; omega)
    · rename_i e; cases e; untr ⟨p, hp, rfl⟩
      exact fin (by have g := h.g hp; have l := (v.gpr p).isLt; rw [g] at l; rw [g]; simp only [St.ea, St.idx, Asm.Sc.mul]; omega)
end Minlz.ARM64
