import Minlz.Huffman.AMD64.Table
import Minlz.Huffman.AMD64.Code
/-! The Huffman decoder on amd64: loads and stores of exactly `n` bytes, up to 16. Each kind of step has its own copy of this code, with other registers. -/
namespace Minlz.Huffman.AMD64
open Minlz.Asm
set_option linter.unusedSimpArgs false

/-- One instruction, whose bounds `omega` proves. -/
macro "y1" : tactic => `(tactic|
  (refine Run.i ?_ ?_
   · first | exact trivial | (dsimp only [ok, Y.ok, Wr, Rd, St.set, St.get, St.setx, St.getx, St.src, St.fl, St.idx, Sc.mul, St.ea]; nw; omega)
   dsimp only [next, Y.next, St.set, St.get, St.setx, St.getx, St.src, St.fl, St.idx, Sc.mul, St.ea, Sz.opd, Sz.res, World.arg]
   nw))
/-- One instruction, of which `h` says that it is allowed. -/
macro "yo" h:term : tactic => `(tactic|
  (refine Run.i ?_ ?_
   · dsimp only [ok, Y.ok, Wr, Rd, St.set, St.get, St.setx, St.getx, St.src, St.fl, St.idx, Sc.mul, St.ea]; nw; exact $h
   dsimp only [next, Y.next, St.set, St.get, St.setx, St.getx, St.src, St.fl, St.idx, Sc.mul, St.ea, Sz.opd, Sz.res, World.arg]
   nw))
/-- One load, from a buffer that is only read. -/
macro "yr" h:term : tactic => `(tactic| yo Or.inr (Or.inr $h))

variable {W : World} {A : Adrs} {P : Prog} {ops : List Op} {m0 m : Nat → Byte} {Q : St → Prop} {code : Lab → List (Ln Lab)}

/-! ### Bytes of numbers -/
theorem byteOf_or {a b j : Nat} : byteOf (a ||| b) j = byteOf a j ||| byteOf b j := by
  apply BitVec.eq_of_getLsbD_eq; intro i hi
  simp only [byteOf, BitVec.getLsbD_or, BitVec.getLsbD_ofNat, hi, show 256 ^ j = 2 ^ (8 * j) by rw [Nat.pow_mul], Nat.testBit_div_two_pow, Nat.testBit_or, decide_true, Bool.true_and]
theorem byteOf_shl {v i j : Nat} (h : i ≤ 7) (hj : j < 8) : byteOf (v * 2 ^ (8 * i % 64) % 18446744073709551616) j = if j < i then 0 else byteOf v (j - i) := by
  apply BitVec.eq_of_getLsbD_eq; intro x hx
  rw [Nat.mod_eq_of_lt (show 8 * i < 64 by omega)]
  split
  · simp only [byteOf, BitVec.getLsbD_ofNat, hx, show 256 ^ j = 2 ^ (8 * j) by rw [Nat.pow_mul], Nat.testBit_div_two_pow, show 18446744073709551616 = 2 ^ 64 from rfl, Nat.testBit_mod_two_pow, Nat.testBit_mul_two_pow]
    simp [show ¬ 8 * i ≤ x + 8 * j by omega]
  · simp only [byteOf, BitVec.getLsbD_ofNat, hx, show 256 ^ j = 2 ^ (8 * j) by rw [Nat.pow_mul], show 256 ^ (j - i) = 2 ^ (8 * (j - i)) by rw [Nat.pow_mul], Nat.testBit_div_two_pow, show 18446744073709551616 = 2 ^ 64 from rfl, Nat.testBit_mod_two_pow, Nat.testBit_mul_two_pow]
    simp [show 8 * i ≤ x + 8 * j by omega, show x + 8 * j < 64 by omega, show x + 8 * j - 8 * i = x + 8 * (j - i) by omega]
theorem byteOf_le {m : Nat → Byte} {a w j : Nat} : byteOf (le m a w) j = if j < w then m (a + j) else 0 := by
  split
  · exact byte_le m a ‹_›
  · have := Nat.lt_of_lt_of_le (le_lt m a w) (Nat.pow_le_pow_right (n := 256) (by decide) (show w ≤ j by omega))
    rw [byteOf, Nat.div_eq_of_lt this]; rfl
/-- Two stores that overlap, or meet, are one. -/
theorem put_two {a K w : Nat} {f g v : Nat → Byte} (h1 : w ≤ K) (h2 : K ≤ 2 * w) (hf : ∀ x, x < w → f x = v x) (hg : ∀ x, x < w → g x = v (K - w + x)) {b : Nat} (hb : b = a + K - w) :
    put (put m a w f) b w g = put m a K v := by
  subst hb; funext i; simp only [put]
  by_cases c : a + K - w ≤ i ∧ i < a + K - w + w
  · rw [ite_eq_left c, ite_eq_left (by omega), hg _ (by omega)]; congr 1; omega
  · rw [ite_eq_right c]
    by_cases d : a ≤ i ∧ i < a + w
    · rw [ite_eq_left d, ite_eq_left (by omega), hf _ (by omega)]
    · rw [ite_eq_right d, ite_eq_right (by omega)]

/-! ### The store -/
/-- The bytes are in `x` and their number in `n`. `t` and `q` are free. -/
def stI (n : R) (x t : X) (l8 ld : Lab) : List (Ln Lab) := [.i (.cmp .q n (.i 8)), .jcc .b l8, .i (.avx2 (.sto 8 ⟨.dx, none, 0, 0, .x1⟩ x)),
  .i (.avx2 (.binm .shuf 16 t x ⟨.r8, some n, 8264, 0, .x1⟩)), .i (.avx2 (.sto 8 ⟨.dx, some n, 0, 8, .x1⟩ t)), .jmp ld]
structure Store (code : Lab → List (Ln Lab)) (n q : R) (x : X) (l8 l4 l2 ld : Lab) : Prop where
  c8 : code l8 = [.i (.avx2 (.getq .r9 x)), .i (.cmp .q n (.i 4)), .jcc .b l4, .i (.st 4 ⟨.dx, none, 0, 0, .x1⟩ .r9), .i (.lea .d q ⟨n, none, 0, 4, .x1⟩), .i (.shl .d q q 3),
    .i (.shrv .r9 .r9 q), .i (.st 4 ⟨.dx, some n, 0, 4, .x1⟩ .r9), .jmp ld]
  c4 : code l4 = [.i (.cmp .q n (.i 2)), .jcc .b l2, .i (.st 2 ⟨.dx, none, 0, 0, .x1⟩ .r9), .i (.lea .d q ⟨n, none, 0, 2, .x1⟩), .i (.shl .d q q 3),
    .i (.shrv .r9 .r9 q), .i (.st 2 ⟨.dx, some n, 0, 2, .x1⟩ .r9), .jmp ld]
  c2 : code l2 = [.i (.tst .q n), .jcc .e ld, .i (.st 1 ⟨.dx, none, 0, 0, .x1⟩ .r9), .jmp ld]
/-- The state after it. -/
abbrev stored (s : St) (q : R) (t : X) (a b : Nat) (Y : Nat → Byte) (z c l : Option Bool) (m : Nat → Byte) : St :=
  { (s.setx t Y).set q b with r9 := a, zf := z, cf := c, lf := l, m := m }

theorem shr_byte {f : Nat → Byte} {K w j : Nat} (h1 : w ≤ K) (h2 : K < 8) (hj : j + (K - w) < 8) : byteOf (le f 0 8 / 2 ^ ((K - w) * 8 % 64)) j = f (K - w + j) := by
  rw [Nat.mod_eq_of_lt (show (K - w) * 8 < 64 by omega), Nat.mul_comm, Nat.pow_mul, show 2 ^ 8 = 256 from rfl, byteOf_shr, byte_le _ _ (by omega), Nat.zero_add]
theorem decTab_shift {i : Nat} (h1 : 8256 ≤ i) (h2 : i < 8304) : decTab i = BitVec.ofNat 8 (if 8272 ≤ i ∧ i < 8288 then i - 8272 else 128) := by
  unfold decTab; rw [ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_left h2]
theorem shuf_at {f y : Nat → Byte} {j v : Nat} (h : y j = BitVec.ofNat 8 v) (hv : v < 256) : Yf.op f y .shuf j = if v < 128 then f (j / 16 * 16 + v % 16) else 0 := by
  simp only [Yf.op, h, BitVec.toNat_ofNat, Nat.reducePow, Nat.mod_eq_of_lt hv]
/-- The bytes from `n - 8` on. -/
theorem shift_down (E : Env W A P ops m0) (T : Tab W m0) (K : Kept W m0 m) {a n : Nat} (n8 : 8 ≤ n) (n16 : n ≤ 16) (e : a = W.glob 0 + (8264 + n)) {f : Nat → Byte} {j : Nat} (hj : j < 8) :
    Yf.op f (fun i => m (a + i)) .shuf j = f (n - 8 + j) := by
  rw [shuf_at (v := n + j - 8) (by rw [T.at E K _ e (by omega), decTab_shift (by omega) (by omega), ite_eq_left (by omega)]; exact congrArg _ (by omega)) (by omega), ite_eq_left (by omega)]
  exact congrArg f (by omega)
/-- The same bytes from place `n - 8` on, and zeros elsewhere. -/
theorem shift_up (E : Env W A P ops m0) (T : Tab W m0) (K : Kept W m0 m) {a n : Nat} (n8 : 8 ≤ n) (n16 : n ≤ 16) (e : a = W.glob 0 + (8280 - n)) {f : Nat → Byte} {j : Nat} (hj : j < 16) :
    Yf.op f (fun i => m (a + i)) .shuf j = if n - 8 ≤ j then f (j - (n - 8)) else 0 := by
  have h := (T.at E K _ e (j := j) (by omega)).trans (decTab_shift (by omega) (by omega))
  by_cases c : n - 8 ≤ j
  · rw [ite_eq_left (by omega)] at h
    rw [shuf_at (y := fun i => m (a + i)) h (by omega), ite_eq_left (by omega), ite_eq_left c]
    exact congrArg f (by omega)
  · rw [ite_eq_right (by omega)] at h
    rw [shuf_at (y := fun i => m (a + i)) h (by decide), ite_eq_right c, ite_eq_right (by decide)]
theorem store_ok (E : Env W A P ops m0) (T : Tab W m0) {n q : R} {x t : X} {l8 l4 l2 ld : Lab} (S : Store code n q x l8 l4 l2 ld)
    (h : (n = .cx ∧ q = .r10 ∧ (x = .x0 ∧ (t = .x1 ∨ t = .x5) ∨ x = .x1 ∧ t = .x2)) ∨ (n = .ax ∧ q = .r14 ∧ x = .x0 ∧ t = .x1)) {s : St} (K : Kept W m0 s.m) (r8 : s.r8 = W.glob 0) (O : Out W s.dx (s.get n))
    (top : s.dx < 281474976710656) (lt : s.get n ≤ 16)
    (g : ∀ a b Y z c l m, m = put s.m s.dx (s.get n) (s.getx x) → Run code W Q (code ld) (stored s q t a b Y z c l m)) : Run code W Q (stI n x t l8 ld) s := by
  have tt := T.top E
  unfold stI
  rcases h with ⟨rfl, rfl, ⟨rfl, rfl | rfl⟩ | ⟨rfl, rfl⟩⟩ | ⟨rfl, rfl, rfl, rfl⟩
  all_goals
    dsimp only [St.get, St.getx, stored, St.set, St.setx] at O lt g
    x1; xj h8
    · rw [S.c8]; y1; x1; xj h4
      · rw [S.c4]; x1; xj h2
        · rw [S.c2]; x1; xj h1
          · refine g _ _ _ _ _ _ _ ?_
            rw [h1, put_nil]
          · yo (O.wr (a := s.dx) (w := 1) (by omega) (by omega) (by decide))
            refine .jmp (g _ _ _ _ _ _ _ ?_)
            first | rw [show s.cx = 1 by omega] | rw [show s.ax = 1 by omega]
            exact put_vals fun j hj => (byte_le _ _ (by omega)).trans (by rw [Nat.zero_add])
        · yo (O.wr (a := s.dx) (w := 2) (by omega) (by omega) (by decide))
          x1; x1; x1
          yo (O.wr (w := 2) (by omega) (by omega) (by decide))
          refine .jmp (g _ _ _ _ _ _ _ (put_two (by omega) (by omega) (fun j hj => ?_) (fun j hj => ?_) (by omega)))
          · exact (byte_le _ _ (by omega)).trans (by rw [Nat.zero_add])
          · exact shr_byte (by omega) (by omega) (by omega)
      · yo (O.wr (a := s.dx) (w := 4) (by omega) (by omega) (by decide))
        x1; x1; x1
        yo (O.wr (w := 4) (by omega) (by omega) (by decide))
        refine .jmp (g _ _ _ _ _ _ _ (put_two (by omega) (by omega) (fun j hj => ?_) (fun j hj => ?_) (by omega)))
        · exact (byte_le _ _ (by omega)).trans (by rw [Nat.zero_add])
        · exact shr_byte (by omega) (by omega) (by omega)
    · yo (O.wr (a := s.dx) (w := 8) (by omega) (by omega) (by decide))
      first | yr (T.rd (8264 + s.cx) (by omega) (by omega)) | yr (T.rd (8264 + s.ax) (by omega) (by omega))
      yo (O.wr (w := 8) (by omega) (by omega) (by decide))
      refine .jmp (g _ _ _ _ _ _ _ (put_two (by omega) (by omega) (fun j hj => rfl) (fun j hj => ?_) (by omega)))
      exact (ite_eq_left (by omega)).trans (shift_down E T (O.kept K (by omega)) (by omega) (by omega) (by omega) hj)

/-! ### The load -/
/-- `n` bytes, which `si` points at, go to `x0`, and zeros above. `u` and `w` are free. -/
def ldI (n u : R) (l8 ld : Lab) : List (Ln Lab) := [.i (.cmp .q n (.i 8)), .jcc .b l8, .i (.avx2 (.ldq .x0 ⟨.si, none, 0, 0, .x1⟩)), .i (.avx2 (.ldq .x1 ⟨.si, some n, 0, 8, .x1⟩)), .i (.mov .q u (.r n)), .i (.neg u u),
  .i (.avx2 (.binm .shuf 16 .x1 .x1 ⟨.r8, some u, 8280, 0, .x1⟩)), .i (.avx2 (.bin .or 16 .x0 .x0 .x1)), .jmp ld]
structure Load (code : Lab → List (Ln Lab)) (n u w : R) (l8 l4 l2 l1 ld : Lab) : Prop where
  c8 : code l8 = [.i (.cmp .q n (.i 4)), .jcc .b l4, .i (.ld 4 w ⟨.si, some n, 0, 4, .x1⟩), .i (.lea .d u ⟨n, none, 0, 4, .x1⟩), .i (.shl .d u u 3), .i (.shlv w w u),
    .i (.ld 4 u ⟨.si, none, 0, 0, .x1⟩), .i (.orq u u (.r w)), .i (.movxr .x0 u), .jmp ld]
  c4 : code l4 = [.i (.cmp .q n (.i 2)), .jcc .b l2, .i (.ld 2 w ⟨.si, some n, 0, 2, .x1⟩), .i (.lea .d u ⟨n, none, 0, 2, .x1⟩), .i (.shl .d u u 3), .i (.shlv w w u),
    .i (.ld 2 u ⟨.si, none, 0, 0, .x1⟩), .i (.orq u u (.r w)), .i (.movxr .x0 u), .jmp ld]
  c2 : code l2 = [.i (.zero .d u), .i (.tst .q n), .jcc .e l1, .i (.ld 1 u ⟨.si, none, 0, 0, .x1⟩), .jmp l1]
  c1 : code l1 = [.i (.movxr .x0 u), .jmp ld]
/-- The state after it. -/
abbrev loaded (s : St) (u w : R) (a b : Nat) (X Y : Nat → Byte) (z c l : Option Bool) : St := { (s.set w b).set u a with x0 := X, x1 := Y, zf := z, cf := c, lf := l }

/-- The first `w` bytes and the last `w` ones, together. -/
theorem both {m : Nat → Byte} {a b K w j : Nat} (h1 : w ≤ K) (h2 : K ≤ 2 * w) (h3 : K < 8) (hb : b = a + K - w) (w4 : w ≤ 4) :
    (if j < 8 then byteOf (le m a w ||| le m b w * 2 ^ ((K - w) * 8 % 64) % 18446744073709551616) j else 0) = if j < K then m (a + j) else 0 := by
  subst hb
  by_cases j8 : j < 8
  · rw [ite_eq_left j8, byteOf_or, Nat.mul_comm (K - w), byteOf_shl (by omega) j8, byteOf_le, byteOf_le]
    by_cases c : j < K - w
    · rw [ite_eq_left c, ite_eq_left (by omega), ite_eq_left (by omega)]; exact BitVec.or_zero
    · rw [ite_eq_right c]
      by_cases d : j < K
      · rw [ite_eq_left (show j - (K - w) < w by omega), ite_eq_left d, show a + K - w + (j - (K - w)) = a + j by omega]
        split
        · exact BitVec.or_self
        · exact BitVec.zero_or
      · rw [ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_right d]; exact BitVec.or_zero
  · rw [ite_eq_right j8, ite_eq_right (by omega)]
theorem both8 {m : Nat → Byte} {a b K j : Nat} (h1 : 8 ≤ K) (h2 : K ≤ 16) (hb : b = a + K - 8) :
    ((if j < 8 then m (a + j) else 0) ||| if K - 8 ≤ j then (if j - (K - 8) < 8 then m (b + (j - (K - 8))) else 0) else 0) = if j < K then m (a + j) else 0 := by
  subst hb
  by_cases c : K - 8 ≤ j
  · rw [ite_eq_left c]
    by_cases d : j < K
    · rw [ite_eq_left (show j - (K - 8) < 8 by omega), ite_eq_left d, show a + K - 8 + (j - (K - 8)) = a + j by omega]
      split
      · exact BitVec.or_self
      · exact BitVec.zero_or
    · rw [ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_right d]; exact BitVec.or_zero
  · rw [ite_eq_right c, ite_eq_left (by omega), ite_eq_left (by omega)]; exact BitVec.or_zero
theorem load_ok (E : Env W A P ops m0) (T : Tab W m0) {n u w : R} {l8 l4 l2 l1 ld : Lab} (S : Load code n u w l8 l4 l2 l1 ld)
    (h : (n = .cx ∧ u = .r9 ∧ w = .r10) ∨ (n = .r9 ∧ u = .r14 ∧ w = .r11)) {s : St} (K : Kept W m0 s.m) (r8 : s.r8 = W.glob 0) (ro : ∀ a w, s.si ≤ a → a + w ≤ s.si + s.get n → W.ro a w)
    (top : s.si < 281474976710656) (lt : s.get n ≤ 16)
    (g : ∀ a b X Y z c l, (∀ j, j < 16 → X j = if j < s.get n then s.m (s.si + j) else 0) → Run code W Q (code ld) (loaded s u w a b X Y z c l)) : Run code W Q (ldI n u l8 ld) s := by
  have tt := T.top E
  unfold ldI
  rcases h with ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩
  all_goals
    dsimp only [St.get, St.getx, loaded, St.set, St.setx] at ro lt g
    x1; xj h8
    · rw [S.c8]; x1; xj h4
      · rw [S.c4]; x1; xj h2
        · rw [S.c2]; x1; x1; xj h1
          · rw [S.c1]; x1
            refine .jmp (g _ _ _ _ _ _ _ fun j hj => ?_)
            refine Eq.trans ?_ (ite_eq_right (by omega)).symm; split
            · simp [byteOf]
            · rfl
          · yr (ro s.si 1 (by omega) (by omega))
            refine .jmp ?_
            rw [S.c1]; x1
            refine .jmp (g _ _ _ _ _ _ _ fun j hj => ?_)
            rw [byteOf_le]; by_cases c : j < 1
            · rw [ite_eq_left (by omega), ite_eq_left c]; exact (ite_eq_left (by omega)).symm
            · rw [ite_eq_right c]; refine Eq.trans ?_ (ite_eq_right (by omega)).symm; split <;> rfl
        · yr (ro _ 2 (by omega) (by omega))
          x1; x1; x1
          yr (ro s.si 2 (by omega) (by omega))
          x1; x1
          exact .jmp (g _ _ _ _ _ _ _ fun j hj => both (by omega) (by omega) (by omega) rfl (by decide))
      · yr (ro _ 4 (by omega) (by omega))
        x1; x1; x1
        yr (ro s.si 4 (by omega) (by omega))
        x1; x1
        exact .jmp (g _ _ _ _ _ _ _ fun j hj => both (by omega) (by omega) (by omega) rfl (by decide))
    · yr (ro s.si 8 (by omega) (by omega))
      yr (ro _ 8 (by omega) (by omega))
      x1; x1
      first | yr (T.rd (8280 - s.cx) (by omega) (by omega)) | yr (T.rd (8280 - s.r9) (by omega) (by omega))
      y1
      refine .jmp (g _ _ _ _ _ _ _ fun j hj => ?_)
      rw [ite_eq_left hj, Yf.op]; dsimp only; rw [ite_eq_left hj]
      first | rw [shift_up E T K (n := s.cx) (by omega) (by omega) (by omega) hj] | rw [shift_up E T K (n := s.r9) (by omega) (by omega) (by omega) hj]
      exact both8 (by omega) (by omega) (by omega)
end Minlz.Huffman.AMD64
