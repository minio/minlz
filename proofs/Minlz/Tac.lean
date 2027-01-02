import Minlz.Machine
/-! What the proofs about blocks of code share: arithmetic, the tactics that run the code, and copies of a fixed size. -/
namespace Minlz.Asm

/-! ### Arithmetic -/
theorem sub_nw {a b : Nat} (h : a < W64) (h' : b ≤ a) : (((a : Int) - (b : Int)) % W64).toNat = a - b := by omega
theorem dec_nw {a : Nat} (h : a < W64) (h' : 1 ≤ a) : (((a : Int) - 1) % W64).toNat = a - 1 := by omega
theorem sub_nw32 {a b : Nat} (h : a < W32) (h' : b ≤ a) : (((a : Int) - (b : Int)) % W32).toNat = a - b := by omega
theorem mod64 {a : Nat} (h : a < W64) : a % W64 = a := Nat.mod_eq_of_lt h
theorem mod32 {a : Nat} (h : a < W32) : a % W32 = a := Nat.mod_eq_of_lt h
/-! ### Bytes -/
theorem byteOf_zero (v : Nat) : (byteOf v 0).toNat = v % 256 := by simp [byteOf]
theorem byte_le (m : Nat → Byte) (a : Nat) {w j : Nat} (h : j < w) : byteOf (le m a w) j = m (a + j) := by
  induction w generalizing a j with
  | zero => omega
  | succ w ih =>
    have b := (m a).isLt
    cases j with
    | zero => apply BitVec.eq_of_toNat_eq; simp only [byteOf, le, BitVec.toNat_ofNat, Nat.pow_zero, Nat.div_one, Nat.add_zero]; omega
    | succ j =>
      have := ih (a + 1) (by omega : j < w)
      rw [show a + (j + 1) = a + 1 + j by omega, ← this]
      simp only [byteOf, le, Nat.pow_succ, Nat.mul_comm (256 ^ j), ← Nat.div_div_eq_div_mul]
      congr 2; omega
theorem le_lt (m : Nat → Byte) (a w : Nat) : le m a w < 256 ^ w := by
  induction w generalizing a with
  | zero => simp [le]
  | succ w ih => have := ih (a + 1); have := (m a).isLt; rw [Nat.pow_succ]; simp only [le]; omega
/-- The same bytes make the same number. -/
theorem le_congr {m m' : Nat → Byte} {x y w : Nat} (h : ∀ j, j < w → m (x + j) = m' (y + j)) : le m x w = le m' y w := by
  induction w generalizing x y with
  | zero => simp only [le]
  | succ w ih =>
    simp only [le]
    rw [show m x = m' y from h 0 (by omega), ih fun j hj => by
      have := h (j + 1) (by omega); rwa [show x + (j + 1) = x + 1 + j by omega, show y + (j + 1) = y + 1 + j by omega] at this]
/-- The number that given bytes make. -/
theorem le_of {m : Nat → Byte} {a w v : Nat} (h : ∀ j, j < w → m (a + j) = byteOf v j) : le m a w = v % 256 ^ w := by
  induction w generalizing a v with
  | zero => simp [le, Nat.mod_one]
  | succ w ih =>
    have h0 := h 0 (by omega)
    rw [le, ih (a := a + 1) (v := v / 256) fun j hj => by
      rw [show a + 1 + j = a + (j + 1) by omega, h _ (by omega)]; simp only [byteOf]; rw [Nat.pow_succ, Nat.mul_comm, Nat.div_div_eq_div_mul]]
    simp only [Nat.add_zero] at h0
    rw [h0, byteOf_zero, Nat.pow_succ, Nat.mul_comm (256 ^ w), Nat.mod_mul]
theorem byteOf_or {a b j : Nat} : byteOf (a ||| b) j = byteOf a j ||| byteOf b j := by
  apply BitVec.eq_of_getLsbD_eq; intro i hi
  simp only [byteOf, BitVec.getLsbD_or, BitVec.getLsbD_ofNat, hi, show 256 ^ j = 2 ^ (8 * j) by rw [Nat.pow_mul], Nat.testBit_div_two_pow, Nat.testBit_or, decide_true, Bool.true_and]
theorem byteOf_le {m : Nat → Byte} {a w j : Nat} : byteOf (le m a w) j = if j < w then m (a + j) else 0 := by
  split
  · exact byte_le m a ‹_›
  · have := Nat.lt_of_lt_of_le (le_lt m a w) (Nat.pow_le_pow_right (n := 256) (by decide) (show w ≤ j by omega))
    rw [byteOf, Nat.div_eq_of_lt this]; rfl
theorem byteOf_bit {a i t : Nat} (h : t < 8) : (byteOf a i).toNat / 2 ^ t % 2 = a / 2 ^ (8 * i + t) % 2 := by
  have e : ∀ x i, x / 2 ^ i % 2 = (x.testBit i).toNat := fun x i => (Nat.toNat_testBit x i).symm
  rw [e, e, byteOf, BitVec.toNat_ofNat, Nat.testBit_mod_two_pow, show 256 ^ i = 2 ^ (8 * i) by rw [Nat.pow_mul], Nat.testBit_div_two_pow, Nat.add_comm t]
  simp [h]
theorem put_out {m : Nat → Byte} {a w i : Nat} {v : Nat → Byte} (h : i < a ∨ a + w ≤ i) : put m a w v i = m i := by
  simp only [put]; exact ite_eq_right (by omega)
theorem le_off {m : Nat → Byte} {a w k n : Nat} {v : Nat → Byte} (h : k + n ≤ a ∨ a + w ≤ k) : le (put m a w v) k n = le m k n :=
  le_congr fun j hj => put_out (by omega)
theorem lane_one (x : Nat → Byte) (i : Nat) : lane 1 x i = (x i).toNat := by simp [lane, le]
theorem sum_congr {g h : Nat → Nat} : ∀ {n : Nat}, (∀ i, i < n → g i = h i) → sum g n = sum h n
  | 0, _ => rfl
  | n + 1, e => by rw [sum, sum, sum_congr fun i hi => e i (by omega), e n (by omega)]
theorem set_set {s : St} {d : R} {a b : Nat} : (s.set d a).set d b = s.set d b := by
  cases d <;> first | rfl | (simp only [St.set]; congr; funext m; split <;> rfl)
theorem m_setx {s : St} {d : X} {v : Nat → Byte} : (s.setx d v).m = s.m := by cases d <;> rfl
theorem if_min {a b : Nat} : (if some (!(decide (a < b) || decide (a = b))) = some true then b else a) = min a b := by
  simp only [Option.some.injEq, Bool.not_eq_true', Bool.or_eq_false_iff, decide_eq_false_iff_not]; split <;> omega
theorem le_mod1 {m : Nat → Byte} {a} : le m a 1 % 256 = le m a 1 := Nat.mod_eq_of_lt (le_lt m a 1)
theorem le_mod2 {m : Nat → Byte} {a} : le m a 2 % 65536 = le m a 2 := Nat.mod_eq_of_lt (le_lt m a 2)
/-- Drops each `% 2^64` and `% 2^32` that omega shows does nothing. -/
macro "nw" : tactic => `(tactic| try simp (disch := omega) only [sub_nw, sub_nw32, dec_nw, mod64, mod32, le_mod1, le_mod2, Nat.add_zero, Nat.sub_zero, Nat.reducePow])

/-! ### Running the code -/
/-- Shows the code of a block. -/
macro "uc" : tactic => `(tactic| conv => arg 4; whnf)
/-- What an instruction needs, and the state after it, in terms of the state before. -/
macro "run_ok" : tactic => `(tactic| dsimp only [ok, Wr, Rd, St.set, St.get, St.setx, St.getx, St.src, St.fl, St.idx, Sc.mul, St.ea])
macro "run_next" : tactic => `(tactic| dsimp only [next, St.set, St.get, St.setx, St.getx, St.src, St.fl, St.idx, Sc.mul, St.ea, Sz.opd, Sz.res, World.arg])
/-- One instruction, whose bounds omega proves from the context. Like every rule for an instruction, it is matched with the code before
anything about it is proved: `refine Run.i (by …) ?_` would run the proof first, and take most of a second to fail at a jump. -/
macro "x1" : tactic => `(tactic|
  (refine Run.i ?_ ?_
   · first | exact trivial | exact Option.some_ne_none _ | (run_ok; nw; omega)
   run_next
   nw))
/-- One load, from another buffer than `dst`. -/
macro "xr" h:term : tactic => `(tactic|
  (refine Run.i ?_ ?_
   · run_ok; nw; exact Or.inr (Or.inr $h)
   run_next
   nw))
/-- All instructions up to a jump. -/
macro "xs" : tactic => `(tactic| repeat x1)
theorem Run.br {Lab} {code : Lab → List (Ln Lab)} {W Q s k l c} (b : Bool) (h : holds s k = some b)
    (t : b = true → Run code W Q (code l) s) (f : b = false → Run code W Q c s) : Run code W Q (.jcc k l :: c) s := by
  cases b
  · exact .not h (f rfl)
  · exact .taken h (t rfl)
theorem Run.mono {L : Type} {code : L → List (Ln L)} {W : World} {P Q : St → Prop} {c t} (h : Run code W P c t) (k : ∀ u, P u → Q u) : Run code W Q c t := by
  induction h with
  | ret h => exact .ret (k _ h) | i o _ ih => exact .i o ih | jmp _ ih => exact .jmp ih | taken o _ ih => exact .taken o ih | not o _ ih => exact .not o ih
/-- A conditional jump, as two goals with the condition or its negation. -/
macro "xj" h:ident : tactic => `(tactic|
  (refine Run.br _ rfl ?_ ?_ <;> intro $h:ident <;>
   try simp only [Option.map_some, Option.bind_some, Bool.not_eq_true', Bool.not_eq_false', Bool.or_eq_true, Bool.or_eq_false_iff,
     decide_eq_true_eq, decide_eq_false_iff_not, Bool.not_true, Bool.not_false, St.get] at $h:ident <;>
   try dsimp only))

/-- `omega`, for a goal about the registers of a later state. -/
macro "om" : tactic => `(tactic| first | omega | (dsimp only; done) | (dsimp only; omega) | ((try dsimp only); simp only [Fin.isValue, Fin.reduceEq, ↓reduceIte] <;> omega))

/-! ### Registers in part -/
/-- The low bytes of a register after a load that keeps the rest. -/
theorem byte_lower {w d v j : Nat} (h : j < w) : byteOf (lower w d v) j = byteOf v j := by
  obtain ⟨k, rfl⟩ : ∃ k, w = j + 1 + k := ⟨w - j - 1, by omega⟩
  apply BitVec.eq_of_toNat_eq
  simp only [byteOf, lower, BitVec.toNat_ofNat, Nat.pow_add, Nat.pow_one]
  generalize d / (256 ^ j * 256 * 256 ^ k) = q
  rw [show q * (256 ^ j * 256 * 256 ^ k) + v = v + 256 ^ j * (256 * (256 ^ k * q)) by
    rw [Nat.add_comm, Nat.mul_comm q, Nat.mul_assoc, Nat.mul_assoc]]
  rw [Nat.add_mul_div_left _ _ (Nat.pow_pos (by decide))]; omega
theorem byte_low {w v j : Nat} (h : j < w) : byteOf (v % 256 ^ w) j = byteOf v j := by
  have := byte_lower (w := w) (d := v) (v := v % 256 ^ w) h
  rw [← this, lower, Nat.mul_comm, Nat.div_add_mod]

/-! ### Copies -/
/-- `m'` has `n` bytes copied from `S` to `D`, where nothing overlaps, and differs from `m` only at `D` and up to `W.hi`. -/
structure Cpd (W : World) (m m' : Nat → Byte) (D S n : Nat) : Prop where
  new : ∀ i, i < n → m' (D + i) = m (S + i)
  old : ∀ i, W.lo ≤ i → i < D → m' i = m i
  keep : ∀ i, ¬ (W.lo ≤ i ∧ i < W.hi) → m' i = m i
/-- The registers in `rs` are the same. -/
def Same : List R → St → St → Prop
  | [], _, _ => True
  | r :: rs, s, t => t.get r = s.get r ∧ Same rs s t
/-- `Same`, register by register. A plain `rfl` comes last, as it may try to compute the numbers in the registers, which takes seconds. -/
macro "same" : tactic => `(tactic| (repeat' first
  | exact trivial | (refine And.intro ?_ ?_) | with_reducible rfl | (dsimp only [St.get]; omega) | rfl))

/-- Memory in the middle of a copy that began with `m0`: only `D` to `e` has changed, and where `A` holds is what should be
there in the end, `G`. -/
structure Pt (m0 m G : Nat → Byte) (D e : Nat) (A : Nat → Prop) : Prop where
  new : ∀ i, A i → m i = G i
  same : ∀ i, ¬ (D ≤ i ∧ i < e) → m i = m0 i
theorem Pt.start {m0 G D e} : Pt m0 m0 G D e (fun _ => False) := ⟨fun _ h => h.elim, fun _ _ => rfl⟩
theorem Pt.st {m0 m G D e A a w v} (h : Pt m0 m G D e A) (h1 : D ≤ a) (h2 : a + w ≤ e) (hv : ∀ j, j < w → v j = G (a + j)) :
    Pt m0 (put m a w v) G D e (fun i => (a ≤ i ∧ i < a + w) ∨ A i) := by
  refine ⟨fun i hi => ?_, fun i hi => ?_⟩ <;> simp only [put]
  · split
    · next c => rw [hv _ (by omega)]; congr 1; omega
    · next c => exact h.new i (hi.resolve_left c)
  · rw [ite_eq_right (by omega)]; exact h.same i hi
/-- From here on only this much is known of the memory. -/
theorem Run.cut {Lab} {code : Lab → List (Ln Lab)} {W Q c} {s : St} {m0 G D e A} (h : Pt m0 s.m G D e A)
    (k : ∀ m, Pt m0 m G D e A → Run code W Q c { s with m := m }) : Run code W Q c s := k s.m h

set_option hygiene false in
/-- Bytes that were loaded from the source of a copy, as `G` has them. `v0` to `v3` are what is known of `x0` to `x3`. -/
macro "src_eq" : tactic => `(tactic|
  (intro j hj
   (try rw [byte_lower (by omega)]); (try rw [byte_low (by omega)]); (try rw [byte_le _ _ (by omega)])
   try dsimp only
   first
     | (congr 1; omega)
     | (refine (Pt.same (by assumption) _ (by omega)).trans ?_; congr 1; omega)
     | (rw [v0 j hj]; congr 1; omega) | (rw [v1 j hj]; congr 1; omega) | (rw [v2 j hj]; congr 1; omega) | (rw [v3 j hj]; congr 1; omega)))
set_option hygiene false in
/-- `x1`, where `rd`, if it is there, says that the source of a copy may be read. -/
macro "x1s" : tactic => `(tactic|
  (refine Run.i ?_ ?_
   · first | exact trivial | exact Option.some_ne_none _ | (run_ok; nw; first | exact rd _ _ (by omega) (by omega) | omega)
   run_next
   nw))
set_option hygiene false in
/-- Runs to the next jump, and after each store keeps only what `hP` says of the memory. -/
macro "xm" : tactic => `(tactic|
  repeat (x1s; try (refine Run.cut (Pt.st hP ?_ ?_ ?_) ?_
                    · omega
                    · omega
                    · src_eq
                    intro m hP; dsimp only)))

/-! ### Copies of a fixed size -/
/-- The `w` bytes at `S` may be read. -/
def Rds (W : World) (S w : Nat) : Prop := ∀ x k, S ≤ x → x + k ≤ S + w → Rd W x k
/-- `n` bytes, from `S` to `D`, and `w` bytes from each can be used. Up to 16 bytes are all loaded before the first store,
so only a longer copy must not overlap. -/
structure Cp (W : World) (D S n w : Nat) : Prop where
  lo : W.lo ≤ D
  hi : D + w ≤ W.hi
  pos : 0 < n
  le : n ≤ w
  src : (W.lo ≤ S ∧ S + w ≤ W.hi) ∨ (W.slo ≤ S ∧ S + w ≤ W.shi) ∨ Rds W S w
  off : n ≤ 16 ∨ S + w ≤ D ∨ D + w ≤ S
  top : D + w < 281474976710656 ∧ S + w < 281474976710656
theorem Cpd.of {W m m' D S n e A} (h : Pt m m' (fun i => m (i - D + S)) D e A) (l : W.lo ≤ D) (l' : e ≤ W.hi)
    (c : ∀ i, D ≤ i → i < D + n → A i) : Cpd W m m' D S n :=
  ⟨fun i hi => (h.new _ (c _ (by omega) (by omega))).trans (congrArg m (by omega)), fun i _ h2 => h.same i (by omega), fun i h1 => h.same i (by omega)⟩
theorem Cp.rds {W D S n w} (c : Cp W D S n w) : Rds W S w := by
  intro x k h1 h2
  rcases c.src with h | h | h
  · exact .inl (.inl (by omega))
  · exact .inr (.inl (by omega))
  · exact h x k h1 h2
/-- Nothing is copied yet. -/
theorem Cp.start {W D S n w} (_ : Cp W D S n w) (m : Nat → Byte) :
    Pt m m (fun i => m (i - D + S)) D (D + w) (fun _ => False) := .start
theorem Same.trans {keep : List R} {s t u : St} (h : Same keep s t) (h' : Same keep t u) : Same keep s u := by
  induction keep with
  | nil => trivial
  | cons r rs ih => exact ⟨h'.1.trans h.1, ih h.2 h'.2⟩
/-- The code from `l` copies `n` bytes, between `x` and `y`, from `S` to `D`, and goes on at `l'`. `keep` are the registers that it
leaves alone. -/
abbrev CopiesTo {Lab : Type} (code : Lab → List (Ln Lab)) (keep : List R) (D S n w : St → Nat) (x y : Nat) (l l' : Lab) : Prop :=
  ∀ {W : World} {Q : St → Prop} (s : St), Cp W (D s) (S s) (n s) (w s) → x ≤ n s → n s ≤ y →
    (∀ t, Same keep s t → Cpd W s.m t.m (D s) (S s) (n s) → Run code W Q (code l') t) → Run code W Q (code l) s
set_option hygiene false in
macro "copies" : tactic => `(tactic|
  (intro W Q s c h1 h2 k
   have hP := c.start s.m
   have rd := c.rds
   obtain ⟨lo, hi, n0, nw, _, off, top⟩ := c
   dsimp only at *
   cases a <;>
   · uc; xm
     refine .jmp (k _ (by same) (Cpd.of hP lo hi fun i a b => ?_))
     omega))
end Minlz.Asm
