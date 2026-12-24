import Minlz.Huffman.AMD64.Table
import Minlz.Huffman.AMD64.Tac
/-! Huffman blocks on amd64: loads and stores of exactly `n` bytes, up to 16. The decoder and the encoder have many copies of this code, with other registers. -/
namespace Minlz.Huffman.AMD64
open Minlz.Asm
set_option linter.unusedSimpArgs false

variable {W : World} {A : Adrs} {P : Prog} {ops : List Op} {m0 m : Nat → Byte} {Q : St → Prop} {Lab : Type} {code : Lab → List (Ln Lab)}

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

/-! ### The table that moves bytes -/
/-- 48 bytes in both architectures' tables: the numbers from 0 to 15, and 16 times 128 on each side. -/
def shiftTab (i : Nat) : Byte := BitVec.ofNat 8 (if 16 ≤ i ∧ i < 32 then i - 16 else 128)
/-- It is in memory at `G`. -/
structure Shift (W : World) (m : Nat → Byte) (G : Nat) : Prop where
  ro : ∀ i w, i + w ≤ 48 → W.ro (G + i) w
  val : ∀ i, i < 48 → m (G + i) = shiftTab i
  top : G + 48 < 281474976710656
theorem Shift.keep {G a w : Nat} {v : Nat → Byte} (T : Shift W m G) (h : G + 48 ≤ a ∨ a + w ≤ G) : Shift W (put m a w v) G :=
  ⟨T.ro, fun i hi => by rw [put_out (by omega)]; exact T.val i hi, T.top⟩
theorem Shift.rd {G a w : Nat} (T : Shift W m G) (i : Nat) (e : a = G + i) (h : i + w ≤ 48) : W.ro a w := e ▸ T.ro i w h
/-- The decoder's table has it. -/
theorem Tab.shift (T : Tab W m0) (E : Env W A P ops m0) (K : Kept W m0 m) {G : Nat} (e : G = W.glob 0 + 8256) : Shift W m G := by
  subst e
  refine ⟨fun i w h => T.rd (8256 + i) (by omega) (by omega), fun i hi => ?_, by have := T.top E; omega⟩
  rw [T.at E K _ rfl (by omega)]; unfold decTab shiftTab
  rw [ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_left (by omega)]
  by_cases c : 16 ≤ i ∧ i < 32
  · rw [ite_eq_left c, ite_eq_left (by omega)]; exact congrArg _ (by omega)
  · rw [ite_eq_right c, ite_eq_right (by omega)]
theorem Out.sep (E : Env W A P ops m0) (T : Tab W m0) {p n : Nat} (O : Out W p n) : W.glob 0 + 9568 ≤ p ∨ p + n ≤ W.glob 0 := by
  have := E.sep _ _ (T.ro 0 9568 (by decide)) (by decide); rcases O with h | h <;> omega

/-! ### The store -/
/-- The registers: the base of the tables, where to store, how many bytes, two that are free, the bytes and a free vector; and where `shiftTab` is. -/
structure StR where
  (tb p n q r : R) (x t : X) (o : Nat)
  deriving DecidableEq
/-- The decoder's. -/
abbrev decSt (n q : R) (x t : X) : StR := ⟨.r8, .dx, n, q, .r9, x, t, 8256⟩
/-- All that the code has. -/
def StR.all : List StR := [decSt .cx .r10 .x0 .x1, decSt .cx .r10 .x0 .x5, decSt .cx .r10 .x1 .x2, decSt .ax .r14 .x0 .x1, ⟨.di, .cx, .bx, .di, .si, .x0, .x2, 53248⟩,
  ⟨.di, .ax, .cx, .si, .bx, .x2, .x0, 53248⟩, ⟨.di, .ax, .cx, .si, .bx, .x1, .x0, 53248⟩]
def stI (g : StR) (l8 ld : Lab) : List (Ln Lab) := [.i (.cmp .q g.n (.i 8)), .jcc .b l8, .i (.avx2 (.sto 8 ⟨g.p, none, 0, 0, .x1⟩ g.x)),
  .i (.avx2 (.binm .shuf 16 g.t g.x ⟨g.tb, some g.n, g.o + 8, 0, .x1⟩)), .i (.avx2 (.sto 8 ⟨g.p, some g.n, 0, 8, .x1⟩ g.t)), .jmp ld]
structure Store (code : Lab → List (Ln Lab)) (g : StR) (l8 l4 l2 ld : Lab) : Prop where
  c8 : code l8 = [.i (.avx2 (.getq g.r g.x)), .i (.cmp .q g.n (.i 4)), .jcc .b l4, .i (.st 4 ⟨g.p, none, 0, 0, .x1⟩ g.r), .i (.lea .d g.q ⟨g.n, none, 0, 4, .x1⟩), .i (.shl .d g.q g.q 3),
    .i (.shrv g.r g.r g.q), .i (.st 4 ⟨g.p, some g.n, 0, 4, .x1⟩ g.r), .jmp ld]
  c4 : code l4 = [.i (.cmp .q g.n (.i 2)), .jcc .b l2, .i (.st 2 ⟨g.p, none, 0, 0, .x1⟩ g.r), .i (.lea .d g.q ⟨g.n, none, 0, 2, .x1⟩), .i (.shl .d g.q g.q 3),
    .i (.shrv g.r g.r g.q), .i (.st 2 ⟨g.p, some g.n, 0, 2, .x1⟩ g.r), .jmp ld]
  c2 : code l2 = [.i (.tst .q g.n), .jcc .e ld, .i (.st 1 ⟨g.p, none, 0, 0, .x1⟩ g.r), .jmp ld]
/-- The state after it. -/
abbrev stored (g : StR) (s : St) (a b : Nat) (Y : Nat → Byte) (z c l : Option Bool) (m : Nat → Byte) : St :=
  { ((s.setx g.t Y).set g.q b).set g.r a with zf := z, cf := c, lf := l, m := m }

theorem shr_byte {f : Nat → Byte} {K w j : Nat} (_ : w ≤ K) (_ : K < 8) (hj : j + (K - w) < 8) : byteOf (le f 0 8 / 2 ^ ((K - w) * 8 % 64)) j = f (K - w + j) := by
  rw [Nat.mod_eq_of_lt (show (K - w) * 8 < 64 by omega), Nat.mul_comm, Nat.pow_mul, show 2 ^ 8 = 256 from rfl, byteOf_shr, byte_le _ _ (by omega), Nat.zero_add]
theorem shuf_at {f y : Nat → Byte} {j v : Nat} (h : y j = BitVec.ofNat 8 v) (hv : v < 256) : Yf.op f y .shuf j = if v < 128 then f (j / 16 * 16 + v % 16) else 0 := by
  simp only [Yf.op, h, BitVec.toNat_ofNat, Nat.reducePow, Nat.mod_eq_of_lt hv]
/-- The bytes from `n - 8` on. -/
theorem shift_down {G a n : Nat} (T : Shift W m G) (n8 : 8 ≤ n) (n16 : n ≤ 16) (e : a = G + (8 + n)) {f : Nat → Byte} {j : Nat} (hj : j < 8) :
    Yf.op f (fun i => m (a + i)) .shuf j = f (n - 8 + j) := by
  rw [shuf_at (v := n + j - 8) (by rw [e, Nat.add_assoc, T.val _ (by omega), shiftTab, ite_eq_left (by omega)]; exact congrArg _ (by omega)) (by omega), ite_eq_left (by omega)]
  exact congrArg f (by omega)
/-- The same bytes from place `16 - k` on, where the table is read from `k` on, and zeros elsewhere. -/
theorem shift_up {G a k : Nat} (T : Shift W m G) (hk : k ≤ 32) (e : a = G + k) {f : Nat → Byte} {j : Nat} (hj : j < 16) :
    Yf.op f (fun i => m (a + i)) .shuf j = if 16 ≤ k + j ∧ k + j < 32 then f (k + j - 16) else 0 := by
  have h : m (a + j) = shiftTab (k + j) := by rw [e, Nat.add_assoc, T.val _ (by omega)]
  unfold shiftTab at h
  by_cases c : 16 ≤ k + j ∧ k + j < 32
  · rw [ite_eq_left c] at h
    rw [shuf_at (y := fun i => m (a + i)) h (by omega), ite_eq_left (by omega), ite_eq_left c]
    exact congrArg f (by omega)
  · rw [ite_eq_right c] at h
    rw [shuf_at (y := fun i => m (a + i)) h (by decide), ite_eq_right c, ite_eq_right (by decide)]
theorem store_ok {g : StR} (hg : g ∈ StR.all) {l8 l4 l2 ld : Lab} (S : Store code g l8 l4 l2 ld) {s : St} (T : Shift W s.m (s.get g.tb + g.o)) (O : Out W (s.get g.p) (s.get g.n))
    (ap : s.get g.tb + g.o + 48 ≤ s.get g.p ∨ s.get g.p + s.get g.n ≤ s.get g.tb + g.o) (top : s.get g.p < 281474976710656) (lt : s.get g.n ≤ 16)
    (h : ∀ a b Y z c l m, m = put s.m (s.get g.p) (s.get g.n) (s.getx g.x) → Run code W Q (code ld) (stored g s a b Y z c l m)) : Run code W Q (stI g l8 ld) s := by
  have tt := T.top
  unfold stI
  simp only [StR.all, List.mem_cons, List.not_mem_nil, or_false] at hg
  rcases hg with rfl | rfl | rfl | rfl | rfl | rfl | rfl
  all_goals
    dsimp only [St.get, St.getx, stored, St.set, St.setx, decSt] at T O ap top lt tt h ⊢
    x1; xj h8
    · rw [S.c8]; y1; x1; xj h4
      · rw [S.c4]; x1; xj h2
        · rw [S.c2]; x1; xj h1
          · refine h _ _ _ _ _ _ _ ?_
            rw [h1, put_nil]
          · yo (O.wr (w := 1) (by omega) (by omega) (by decide))
            refine .jmp (h _ _ _ _ _ _ _ ?_)
            first | rw [show s.cx = 1 by omega] | rw [show s.ax = 1 by omega] | rw [show s.bx = 1 by omega]
            exact put_vals fun j hj => (byte_le _ _ (by omega)).trans (by rw [Nat.zero_add])
        · yo (O.wr (w := 2) (by omega) (by omega) (by decide))
          x1; x1; x1
          yo (O.wr (w := 2) (by omega) (by omega) (by decide))
          refine .jmp (h _ _ _ _ _ _ _ (put_two (by omega) (by omega) (fun j hj => ?_) (fun j hj => ?_) (by omega)))
          · exact (byte_le _ _ (by omega)).trans (by rw [Nat.zero_add])
          · exact shr_byte (by omega) (by omega) (by omega)
      · yo (O.wr (w := 4) (by omega) (by omega) (by decide))
        x1; x1; x1
        yo (O.wr (w := 4) (by omega) (by omega) (by decide))
        refine .jmp (h _ _ _ _ _ _ _ (put_two (by omega) (by omega) (fun j hj => ?_) (fun j hj => ?_) (by omega)))
        · exact (byte_le _ _ (by omega)).trans (by rw [Nat.zero_add])
        · exact shr_byte (by omega) (by omega) (by omega)
    · yo (O.wr (w := 8) (by omega) (by omega) (by decide))
      first | yr (T.rd (8 + s.cx) (by omega) (by omega)) | yr (T.rd (8 + s.ax) (by omega) (by omega)) | yr (T.rd (8 + s.bx) (by omega) (by omega))
      yo (O.wr (w := 8) (by omega) (by omega) (by decide))
      refine .jmp (h _ _ _ _ _ _ _ (put_two (by omega) (by omega) (fun j hj => rfl) (fun j hj => ?_) (by omega)))
      exact (ite_eq_left (by omega)).trans (shift_down (T.keep (by omega)) (by omega) (by omega) (by omega) hj)

/-- The same in the decoder. -/
theorem dec_store (E : Env W A P ops m0) (T : Tab W m0) {n q : R} {x t : X} (hg : decSt n q x t ∈ StR.all) {l8 l4 l2 ld : Lab} (S : Store code (decSt n q x t) l8 l4 l2 ld) {s : St} (K : Kept W m0 s.m) (r8 : s.r8 = W.glob 0)
    (O : Out W s.dx (s.get n)) (top : s.dx < 281474976710656) (lt : s.get n ≤ 16)
    (h : ∀ a b Y z c l m, m = put s.m s.dx (s.get n) (s.getx x) → Run code W Q (code ld) (stored (decSt n q x t) s a b Y z c l m)) : Run code W Q (stI (decSt n q x t) l8 ld) s :=
  store_ok hg S (T.shift E K (congrArg (· + 8256) r8)) O (by have := Out.sep E T O; show s.r8 + 8256 + 48 ≤ s.dx ∨ s.dx + s.get n ≤ s.r8 + 8256; omega) top lt h

/-! ### The load -/
/-- The registers: the base of the tables, what points at the bytes, how many there are, two that are free, where they go, with zeros above, and a free
vector; and where `shiftTab` is. -/
structure LdR where
  (tb p n u w : R) (x t : X) (o : Nat)
  deriving DecidableEq
abbrev decLd (n u w : R) : LdR := ⟨.r8, .si, n, u, w, .x0, .x1, 8256⟩
def LdR.all : List LdR := [decLd .cx .r9 .r10, decLd .r9 .r14 .r11, ⟨.si, .ax, .bx, .cx, .si, .x1, .x2, 53248⟩, ⟨.di, .ax, .si, .cx, .r9, .x1, .x2, 53248⟩,
  ⟨.di, .ax, .si, .r10, .r11, .x2, .x3, 53248⟩, ⟨.di, .cx, .dx, .bx, .si, .x2, .x3, 53248⟩, ⟨.di, .cx, .dx, .bx, .si, .x1, .x2, 53248⟩]
def ldI (g : LdR) (l8 ld : Lab) : List (Ln Lab) := [.i (.cmp .q g.n (.i 8)), .jcc .b l8, .i (.avx2 (.ldq g.x ⟨g.p, none, 0, 0, .x1⟩)), .i (.avx2 (.ldq g.t ⟨g.p, some g.n, 0, 8, .x1⟩)), .i (.mov .q g.u (.r g.n)), .i (.neg g.u g.u),
  .i (.avx2 (.binm .shuf 16 g.t g.t ⟨g.tb, some g.u, g.o + 24, 0, .x1⟩)), .i (.avx2 (.bin .or 16 g.x g.x g.t)), .jmp ld]
structure Load (code : Lab → List (Ln Lab)) (g : LdR) (l8 l4 l2 l1 ld : Lab) : Prop where
  c8 : code l8 = [.i (.cmp .q g.n (.i 4)), .jcc .b l4, .i (.ld 4 g.w ⟨g.p, some g.n, 0, 4, .x1⟩), .i (.lea .d g.u ⟨g.n, none, 0, 4, .x1⟩), .i (.shl .d g.u g.u 3), .i (.shlv g.w g.w g.u),
    .i (.ld 4 g.u ⟨g.p, none, 0, 0, .x1⟩), .i (.orq g.u g.u (.r g.w)), .i (.movxr g.x g.u), .jmp ld]
  c4 : code l4 = [.i (.cmp .q g.n (.i 2)), .jcc .b l2, .i (.ld 2 g.w ⟨g.p, some g.n, 0, 2, .x1⟩), .i (.lea .d g.u ⟨g.n, none, 0, 2, .x1⟩), .i (.shl .d g.u g.u 3), .i (.shlv g.w g.w g.u),
    .i (.ld 2 g.u ⟨g.p, none, 0, 0, .x1⟩), .i (.orq g.u g.u (.r g.w)), .i (.movxr g.x g.u), .jmp ld]
  c2 : code l2 = [.i (.zero .d g.u), .i (.tst .q g.n), .jcc .e l1, .i (.ld 1 g.u ⟨g.p, none, 0, 0, .x1⟩), .jmp l1]
  c1 : code l1 = [.i (.movxr g.x g.u), .jmp ld]
/-- The state after it. -/
abbrev loaded (g : LdR) (s : St) (a b : Nat) (X Y : Nat → Byte) (z c l : Option Bool) : St := { ((((s.set g.w b).set g.u a).setx g.x X).setx g.t Y) with zf := z, cf := c, lf := l }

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
theorem shift_up8 {G a K : Nat} (T : Shift W m G) (h1 : 8 ≤ K) (h2 : K ≤ 16) (e : a = G + (24 - K)) {f : Nat → Byte} {j : Nat} (hj : j < 16) :
    Yf.op f (fun i => m (a + i)) .shuf j = if K - 8 ≤ j then f (j - (K - 8)) else 0 := by
  rw [shift_up T (by omega) e hj]
  by_cases c : K - 8 ≤ j
  · rw [ite_eq_left (by omega), ite_eq_left c]; exact congrArg f (by omega)
  · rw [ite_eq_right (by omega), ite_eq_right c]
theorem load_ok {g : LdR} (hg : g ∈ LdR.all) {l8 l4 l2 l1 ld : Lab} (S : Load code g l8 l4 l2 l1 ld) {s : St} (T : Shift W s.m (s.get g.tb + g.o)) (rd : ∀ a w, s.get g.p ≤ a → a + w ≤ s.get g.p + s.get g.n → Rd W a w)
    (top : s.get g.p < 281474976710656) (lt : s.get g.n ≤ 16)
    (h : ∀ a b X Y z c l, (∀ j, j < 16 → X j = if j < s.get g.n then s.m (s.get g.p + j) else 0) → Run code W Q (code ld) (loaded g s a b X Y z c l)) : Run code W Q (ldI g l8 ld) s := by
  have tt := T.top
  unfold ldI
  simp only [LdR.all, List.mem_cons, List.not_mem_nil, or_false] at hg
  rcases hg with rfl | rfl | rfl | rfl | rfl | rfl | rfl
  all_goals
    dsimp only [St.get, St.getx, loaded, St.set, St.setx, decLd] at T rd top lt tt h ⊢
    x1; xj h8
    · rw [S.c8]; x1; xj h4
      · rw [S.c4]; x1; xj h2
        · rw [S.c2]; x1; x1; xj h1
          · rw [S.c1]; x1
            refine .jmp (h _ _ _ _ _ _ _ fun j hj => ?_)
            refine Eq.trans ?_ (ite_eq_right (by omega)).symm; split
            · simp [byteOf]
            · rfl
          · yo (rd _ 1 (by omega) (by omega))
            refine .jmp ?_
            rw [S.c1]; x1
            refine .jmp (h _ _ _ _ _ _ _ fun j hj => ?_)
            rw [byteOf_le]; by_cases c : j < 1
            · rw [ite_eq_left (by omega), ite_eq_left c]; exact (ite_eq_left (by omega)).symm
            · rw [ite_eq_right c]; refine Eq.trans ?_ (ite_eq_right (by omega)).symm; split <;> rfl
        · yo (rd _ 2 (by omega) (by omega))
          x1; x1; x1
          yo (rd _ 2 (by omega) (by omega))
          x1; x1
          exact .jmp (h _ _ _ _ _ _ _ fun j hj => both (by omega) (by omega) (by omega) rfl (by decide))
      · yo (rd _ 4 (by omega) (by omega))
        x1; x1; x1
        yo (rd _ 4 (by omega) (by omega))
        x1; x1
        exact .jmp (h _ _ _ _ _ _ _ fun j hj => both (by omega) (by omega) (by omega) rfl (by decide))
    · yo (rd _ 8 (by omega) (by omega))
      yo (rd _ 8 (by omega) (by omega))
      x1; x1
      first
        | yr (T.rd (24 - s.cx) (by omega) (by omega)) | yr (T.rd (24 - s.r9) (by omega) (by omega)) | yr (T.rd (24 - s.bx) (by omega) (by omega)) | yr (T.rd (24 - s.si) (by omega) (by omega))
        | yr (T.rd (24 - s.dx) (by omega) (by omega))
      y1
      refine .jmp (h _ _ _ _ _ _ _ fun j hj => ?_)
      rw [ite_eq_left hj, Yf.op]; dsimp only; rw [ite_eq_left hj]
      first
        | rw [shift_up8 T (K := s.cx) (by omega) (by omega) (by omega) hj] | rw [shift_up8 T (K := s.r9) (by omega) (by omega) (by omega) hj] | rw [shift_up8 T (K := s.bx) (by omega) (by omega) (by omega) hj]
        | rw [shift_up8 T (K := s.si) (by omega) (by omega) (by omega) hj] | rw [shift_up8 T (K := s.dx) (by omega) (by omega) (by omega) hj]
      exact both8 (by omega) (by omega) (by omega)
/-- The same in the decoder. -/
theorem dec_load (E : Env W A P ops m0) (T : Tab W m0) {n u w : R} (hg : decLd n u w ∈ LdR.all) {l8 l4 l2 l1 ld : Lab} (S : Load code (decLd n u w) l8 l4 l2 l1 ld) {s : St} (K : Kept W m0 s.m) (r8 : s.r8 = W.glob 0)
    (ro : ∀ a w, s.si ≤ a → a + w ≤ s.si + s.get n → W.ro a w) (top : s.si < 281474976710656) (lt : s.get n ≤ 16)
    (h : ∀ a b X Y z c l, (∀ j, j < 16 → X j = if j < s.get n then s.m (s.si + j) else 0) → Run code W Q (code ld) (loaded (decLd n u w) s a b X Y z c l)) : Run code W Q (ldI (decLd n u w) l8 ld) s :=
  load_ok hg S (T.shift E K (congrArg (· + 8256) r8)) (fun a w h1 h2 => .inr (.inr (ro a w h1 h2))) top lt h
end Minlz.Huffman.AMD64
