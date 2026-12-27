import Minlz.Simd.Virt
import Minlz.Simd.ARM64.Expand
/-! The NEON loops of SIMD blocks: the parts that all of them have, and the registers. -/
namespace Minlz.Simd.ARM64
open Minlz.Asm
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false

/-- The registers between two parts of an operation, and how far the streams are read: `p`. The other registers are those of `b`. -/
structure Regs (W : World) (A : Adrs) (b : St) (p : Pos) (s : St) : Prop where
  ax : s.ax = W.lo
  cx : s.cx = A.lit + p.lit
  si : s.si = A.raw
  di : s.di = A.esc + p.esc
  r10 : s.r10 = W.lo + p.len
  r11 : s.r11 = p.last
  r12 : s.r12 = p.bit
  f2 : s.f2 = W.glob 0
  f3 : s.f3 = b.f3
  dx : s.dx = b.dx
  bx : s.bx = b.bx
  r8 : s.r8 = b.r8
  r9 : s.r9 = b.r9
  f0 : s.f0 = b.f0
  f1 : s.f1 = b.f1
  f4 : s.f4 = b.f4
  g : s.g = b.g

/-- How many lengths and symbols have been read is not in these registers. -/
theorem Regs.pos {W : World} {A : Adrs} {b s : St} {p q : Pos} (R : Regs W A b p s) (h : q.lit = p.lit ∧ q.esc = p.esc ∧ q.len = p.len ∧ q.last = p.last ∧ q.bit = p.bit) :
    Regs W A b q s := by
  obtain ⟨h1, h2, h3, h4, h5⟩ := h
  exact ⟨R.ax, h1 ▸ R.cx, R.si, h2 ▸ R.di, h3 ▸ R.r10, h4 ▸ R.r11, h5 ▸ R.r12, R.f2, R.f3, R.dx, R.bx, R.r8, R.r9, R.f0, R.f1, R.f4, R.g⟩

/-- What the loops keep in registers: where the second table is, and 32. Those for blocks with a phrase book (`e`) load both each time. -/
structure Cst (e f d : Bool) (W : World) (b : St) : Prop where
  f3 : e = false → b.f3 = W.glob 1
  g4 : e = false → f = true → d = true → b.g 4 = 32
theorem Cst.to {e f d : Bool} {W : World} {b b' : St} (h : Cst e f d W b) (h3 : b'.f3 = b.f3) (g : b'.g = b.g) : Cst e f d W b' := ⟨fun x => h3.trans (h.f3 x), fun x y z => (congrFun g 4).trans (h.g4 x y z)⟩

/-- The two tables: `simdOffTabNEON` and `simdPermTabNEON`, whose rows have for each of 32 bytes the byte that it copies. -/
structure Tabs (W : World) (m0 : Nat → Byte) : Prop where
  off : ∀ s, s < 256 → W.ro (W.glob 0 + 8 * s) 8
  off0 : le m0 (W.glob 0) 8 = 0
  offv : ∀ s, 1 ≤ s → s ≤ 175 → le m0 (W.glob 0 + 8 * s) 8 = 2 ^ symBits s - 1 + symBits s * 4294967296 + symBase s * 1099511627776
  pat : ∀ r, r ≤ 32 → W.ro (W.glob 1 + 32 * r) 32
  patv : ∀ r j, r ≤ 32 → j < 32 → (m0 (W.glob 1 + 32 * r + j)).toNat = ix r j

/-! ### The bytes that are read together -/
/-- Which byte is of the operation. -/
def O.num : O → Nat | .e i => 2 * i.val | .o i => 2 * i.val + 1 | .t => 0
/-- Whether the byte of operation `k + j` is there. -/
def In (N : Nat) (o : O) (k j : Nat) : Prop := match o with | .t => k + j < N | o => o.num + j < 8
/-- The bytes from operation `k` on, which is `o`: they have the numbers `t`, `l` and `y`. -/
structure Byts (N : Nat) (o : O) (k : Nat) (t l y : Nat → Nat) (s : St) : Prop where
  tok : ∀ j, In N o k j → bt s.f0 (o.num + j) = t j
  ll : ∀ j, In N o k j → bt s.f1 (o.num + j) = l j
  sym : ∀ j, In N o k j → bt s.f4 (o.num + j) = y j
/-- What there is from operation `k` on, which is `o`. -/
@[reducible] def Win (c : Chunk) (N : Nat) (o : O) (k : Nat) (p : Pos) (s : St) : Prop :=
  Byts N o k (fun j => (c.tok (k + j)).toNat) (fun j => llc c (c.tok (k + j)).toNat (go c k j p)) (fun j => esy c (c.tok (k + j)).toNat (go c k j p)) s
/-- One of these numbers after its byte is read. -/
def O.sh (o : O) (x : Nat) : Nat := match o with | .t => x / 256 | _ => x
theorem bt_sh {o : O} {x j : Nat} : bt x (o.num + (j + 1)) = bt (o.sh x) (if o = .t then j else o.num + 1 + j) := by
  cases o with
  | t => simp only [O.num, O.sh, bt, ite_true, Nat.zero_add, Nat.pow_succ, Nat.mul_comm _ 256, Nat.div_div_eq_div_mul]
  | e i | o i => simp only [O.sh, reduceCtorEq, ite_false]; congr 1; omega

variable {W : World} {A : Adrs} {N : Nat} {F : Pos} {m0 : Nat → Byte} {Q : St → Prop} {c' : L} {ρ f d : Bool} {c : Chunk} {o : O} {b : St} {κ : Lab → L}

/-- One byte, to a register. -/
def tokI (o : O) : L := match o with
  | .e i => [.i (.bfx .r13 .f0 (0 + 16 * i.val) 8)] | .o i => [.i (.bfx .r13 .f0 (8 + 16 * i.val) 8)] | .t => [.i (.low .q .r13 .f0 8), .i (.shr .q .f0 .f0 8)]
def lenI (o : O) : L := match o with
  | .e i => [.i (.bfx .r14 .f1 (0 + 16 * i.val) 8)] | .o i => [.i (.bfx .r14 .f1 (8 + 16 * i.val) 8)] | .t => [.i (.low .q .r14 .f1 8), .i (.shr .q .f1 .f1 8)]
def symI (o : O) : L := match o with
  | .e i => [.i (.bfx .r15 .f4 (0 + 16 * i.val) 8)] | .o i => [.i (.bfx .r15 .f4 (8 + 16 * i.val) 8)] | .t => [.i (.low .q .r15 .f4 8), .i (.shr .q .f4 .f4 8)]
theorem p256 (n : Nat) : 256 ^ n = 2 ^ (8 * n) := by rw [Nat.pow_mul]
set_option hygiene false in
macro "one_byte" h:ident : tactic => `(tactic|
  (cases o with
   | t => x1; x1; simp only [O.num, bt, Nat.pow_zero, Nat.div_one] at $h:ident; exact g _ _ _ _ _ $h:ident rfl
   | e i | o i =>
     x1; simp only [O.num, bt, p256] at $h:ident
     refine g _ _ _ _ _ (Eq.trans ?_ $h:ident) rfl
     congr 3; omega))
theorem tok_ok {v : Nat} {s : St} (h : bt s.f0 o.num = v) (g : ∀ a x z cf l, a = v → x = o.sh s.f0 → Run κ W Q c' { s with r13 := a, f0 := x, zf := z, cf := cf, lf := l }) :
    Run κ W Q (tokI o ++ c') s := by one_byte h
theorem len_ok {v : Nat} {s : St} (h : bt s.f1 o.num = v) (g : ∀ a x z cf l, a = v → x = o.sh s.f1 → Run κ W Q c' { s with r14 := a, f1 := x, zf := z, cf := cf, lf := l }) :
    Run κ W Q (lenI o ++ c') s := by one_byte h
theorem sym_ok {v : Nat} {s : St} (h : bt s.f4 o.num = v) (g : ∀ a x z cf l, a = v → x = o.sh s.f4 → Run κ W Q c' { s with r15 := a, f4 := x, zf := z, cf := cf, lf := l }) :
    Run κ W Q (symI o ++ c') s := by one_byte h

/-! ### The offset -/
/-- Later raw bits of the same load. -/
theorem bits_le' (m : Nat → Byte) (a i b n : Nat) (h : i % 8 + b + n ≤ 64) : bits (fun j => m (a + j)) (i + b) n = le m (a + i / 8) 8 / 2 ^ (i % 8) / 2 ^ b % 2 ^ n := by
  apply Nat.eq_of_testBit_eq; intro k
  rw [bits_testBit, Nat.testBit_mod_two_pow, Nat.testBit_div_two_pow, Nat.testBit_div_two_pow, le_testBit]
  by_cases c : k < n
  · rw [show a + i / 8 + (k + b + i % 8) / 8 = a + (i + b + k) / 8 by omega, show (k + b + i % 8) % 8 = (i + b + k) % 8 by omega,
      show decide (k + b + i % 8 < 8 * 8) = true from decide_eq_true (by omega), Bool.true_and]
  · simp [c]
theorem and_mask {x v n : Nat} (h : v % W32 = 2 ^ n - 1) (hn : n ≤ 32) : (x &&& v) % W32 = x % 2 ^ n := by
  rw [show W32 = 2 ^ 32 from rfl] at *
  rw [Nat.and_mod_two_pow, h, Nat.and_two_pow_sub_one_eq_mod, Nat.mod_mod_of_dvd _ (Nat.pow_dvd_pow 2 hn)]

/-- The raw bits: `r15` is what the table has for the symbol. -/
def rawI (o : O) : L := match o with
  | .e _ => [.i (.shr .q .t1 .r12 3), .i (.ld 8 .t1 ⟨.si, some .t1, 0, 0, .x1⟩), .i (.low .q .t2 .r12 3), .i (.shrv .r9 .t1 .t2), .i (.and .d .t1 .r9 .r15),
    .i (.bfx .t2 .r15 32 8), .i (.shrv .r9 .r9 .t2)]
  | .o _ => [.i (.and .d .t1 .r9 .r15), .i (.bfx .t2 .r15 32 8)]
  | .t => [.i (.shr .q .t1 .r12 3), .i (.ld 8 .t1 ⟨.si, some .t1, 0, 0, .x1⟩), .i (.low .q .t2 .r12 3), .i (.shrv .t1 .t1 .t2), .i (.and .d .t1 .t1 .r15),
    .i (.bfx .t2 .r15 32 8)]
/-- The odd operations of eight find their raw bits in `r9`. -/
def Rw (c : Chunk) (o : O) (bit r9 : Nat) : Prop := ∀ i, o = .o i → ∀ n, n ≤ 20 → r9 % 2 ^ n = bits c.raw bit n
def Rw' (c : Chunk) (o : O) (bit r9 : Nat) : Prop := ∀ i, o = .e i → ∀ n, n ≤ 20 → r9 % 2 ^ n = bits c.raw bit n
theorem raw_ok {p : Pos} {s : St} {n v : Nat} (E : Env W A N F) (H : A.Has m0 c) (K : Still W m0 s.m) (hb : p.bit ≤ F.bit) (si : s.si = A.raw) (r12 : s.r12 = p.bit) (hr : Rw c o p.bit s.r9)
    (r15 : s.r15 = v) (h1 : v % W32 = 2 ^ n - 1) (h2 : v / 2 ^ 32 % 2 ^ 8 = n) (hn : n ≤ 20)
    (g : ∀ a e x z cf l, a = bits c.raw p.bit n → e = n → Rw' c o (p.bit + n) x → Run κ W Q c' { s with t1 := a, t2 := e, r9 := x, zf := z, cf := cf, lf := l }) :
    Run κ W Q (rawI o ++ c') s := by
  have rr : W.ro (A.raw + p.bit / 8) 8 := E.raw _ _ (by omega) (by omega)
  have b2 := E.bnd rr (by decide)
  have vr := K.le rr
  have v64 : le m0 (A.raw + p.bit / 8) 8 < W64 := le_lt ..
  subst r15
  have ea : s.si + s.r12 / 2 ^ 3 = A.raw + p.bit / 8 := by rw [si, r12]
  have em : s.r12 % 2 ^ 3 % 64 = p.bit % 8 := by omega
  cases o with
  | o i =>
    unfold rawI; simp only [List.cons_append, List.nil_append]
    x1; x1
    exact g _ _ _ _ _ _ (by rw [and_mask h1 (by omega)]; exact hr i rfl n hn) h2 (fun i h => by cases h)
  | t =>
    unfold rawI; simp only [List.cons_append, List.nil_append]
    x1
    xr (by rw [ea]; exact rr)
    rw [ea, vr]
    iterate 4 x1
    rw [em, h2, and_mask h1 (by omega)]
    exact g _ _ _ _ _ _ (by rw [H.raw, bits_le _ _ _ _ (by omega)]) rfl (fun i h => by cases h)
  | e i =>
    unfold rawI; simp only [List.cons_append, List.nil_append]
    x1
    xr (by rw [ea]; exact rr)
    rw [ea, vr]
    iterate 5 x1
    rw [em, h2, and_mask h1 (by omega), show n % 64 = n by omega]
    exact g _ _ _ _ _ _ (by rw [H.raw, bits_le _ _ _ _ (by omega)]) rfl (fun i _ q hq => by rw [H.raw, bits_le' _ _ _ _ _ (by omega)])

/-- To the end of the literals. -/
def addI : L := [.i (.add .q .r10 .r10 (.r .r14)), .i (.add .q .cx .cx (.r .r14))]
def offI (o : O) : L := symI o ++ (.i (.ld 8 .r15 ⟨.f2, some .r15, 0, 0, .x8⟩) :: (rawI o ++
  [.i (.addrs .r15 .t1 .r15 40), .i (.lea .q .r12 ⟨.r12, some .t2, 0, 0, .x1⟩), .i (.csel .ne .q .r11 .r15 .r11)]))
/-- To the match, with the offset in `r11`. -/
def endI (f : Bool) (o : O) : L := if f then [.i (.cmpr .r11 .r13 2), .jcc .b (.raise o), .jmp (.clampcheck o)]
  else [.i (.subs .r15 .r10 (.r .r11)), .i (.ccmp .r15 .ax), .jcc .b (.clamp o), .i (.cmpr .r11 .r13 2), .jcc .b (.pattern o),
    .i (.ld2 .x2 .x3 ⟨.r15, none, 0, 0, .x1⟩), .i (.st2 ⟨.r10, none, 0, 0, .x1⟩ .x2 .x3), .jmp (.check o)]
theorem litback_eq (f d) (o) : code ρ f d (.litback o) = addI ++ (offI o ++ endI f o) := by cases f <;> cases d <;> cases o <;> rfl

/-- What does not change between an operation's beginning and its match. -/
structure Fix (o : O) (b b' : St) : Prop where
  dx : b'.dx = b.dx
  bx : b'.bx = b.bx
  r8 : b'.r8 = b.r8
  f0 : b'.f0 = b.f0
  f1 : b'.f1 = b.f1
  f4 : b'.f4 = o.sh b.f4
  f3 : b'.f3 = b.f3
  g : b'.g = b.g

theorem add_ok {n B : Nat} {p q : Pos} {s : St} (E : Env W A N F) (h1 : p.lit + n ≤ F.lit) (h2 : B + p.len + n ≤ W.hi) (hq : q.lit = p.lit + n ∧ q.len = p.len + n)
    (R : Regs (W.at B) A b { q with lit := p.lit, len := p.len } s) (h14 : s.r14 = n) (g : ∀ u, Regs (W.at B) A b q u → u.r13 = s.r13 → u.m = s.m → Run κ W Q c' u) : Run κ W Q (addI ++ c') s := by
  obtain ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R
  have top := E.top; have room := E.room
  have b3 := E.bnd (E.lit (A.lit + F.lit) 1 (by omega) (by omega)) (by decide)
  obtain ⟨q1, q2⟩ := hq
  dsimp only at cx r10 di r11 r12
  unfold addI; simp only [List.cons_append, List.nil_append]
  x1; x1
  exact g _ ⟨ax, by dsimp only; omega, si, di, by dsimp only; omega, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ rfl rfl
theorem _root_.Minlz.Simd.Cur.offd {k t : Nat} {p : Pos} (C : Cur c N F k p) (ht : (c.tok k).toNat = t) : Le (offd c t p) F := by
  have l := C.le; rw [ht] at l
  exact ⟨l.ll, l.sym, Nat.le_trans (length_le ..) l.esc, l.bit, l.lit, Nat.le_trans (Nat.le_add_right ..) l.len⟩

/-- The offset, from the position after the literals. -/
theorem off_ok {F' : Pos} {k t n B : Nat} {p : Pos} {s : St} (E : Env W A N F) (H : A.Has m0 c) (T : Tabs W m0) (C : Cur c N F' k p) (hle : Le (offd c t p) { F with len := n }) (ht : (c.tok k).toNat = t) (h13 : s.r13 = t)
    (R : Regs (W.at B) A b (litd c t p) s) (K : Still W m0 s.m)
    (hs : bt s.f4 o.num = esy c t p) (hr : Rw c o p.bit s.r9)
    (g : ∀ (b' : St) (u : St), Fix o b b' → Rw' c o (offd c t p).bit b'.r9 → Regs (W.at B) A b' (offd c t p) u → u.r13 = t → u.m = s.m → Run κ W Q c' u) :
    Run κ W Q (offI o ++ c') s := by
  obtain ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R
  have f2 : s.f2 = W.glob 0 := f2
  dsimp only [litd] at cx di r10 r11 r12
  have t256 : t < 256 := ht ▸ (c.tok k).isLt
  have l2 := hle.bit
  simp only [offd, adv] at l2
  have top := E.top; have room := E.room
  have b5 := E.bnd (E.raw (A.raw + F.bit / 8) 1 (by omega) (by omega)) (by decide)
  have vb : esy c t p < 256 := by
    unfold esy; split
    · omega
    · exact (c.sym p.sym).isLt
  have ro := T.off _ vb
  have b4 := E.bnd ro (by decide)
  have vo := K.le ro
  unfold offI
  simp only [List.cons_append, List.nil_append, List.append_assoc]
  refine sym_ok (by exact hs) fun a x z cf l ha hx => ?_
  subst ha
  xr (by rw [f2, Nat.mul_comm]; exact ro)
  rw [f2, Nat.mul_comm _ 8, vo]
  -- The table's number, and what it stands for.
  obtain ⟨n, B, e1, e2, e3, hn, hB, he⟩ : ∃ n B, le m0 (W.glob 0 + 8 * esy c t p) 8 % W32 = 2 ^ n - 1 ∧ le m0 (W.glob 0 + 8 * esy c t p) 8 / 2 ^ 32 % 2 ^ 8 = n ∧
      le m0 (W.glob 0 + 8 * esy c t p) 8 / 2 ^ 40 = B ∧ n ≤ 20 ∧ B < 16777216 ∧
      (t % 2 = 1 ∧ n = 0 ∧ B = 0 ∨ t % 2 = 0 ∧ 0 < B ∧ n = symBits (c.sym p.sym).toNat ∧ B = symBase (c.sym p.sym).toNat) := by
    by_cases h : t % 2 = 1
    · refine ⟨0, 0, ?_, ?_, ?_, by omega, by omega, .inl ⟨h, rfl, rfl⟩⟩ <;> rw [show esy c t p = 0 from ite_eq_left h, Nat.mul_zero, Nat.add_zero, T.off0] <;> rfl
    · have q := C.good.sym (by rw [ht]; omega)
      have q1 := symBase_lt q.2; have q0 := symBase_pos q.1 q.2
      have q2 := Nat.pow_le_pow_right (show 2 > 0 by decide) q1.2
      have q3 := Nat.pow_pos (n := symBits (c.sym p.sym).toNat) (show 0 < 2 by decide)
      refine ⟨_, _, ?_, ?_, ?_, q1.2, q1.1, .inr ⟨by omega, q0, rfl, rfl⟩⟩ <;> rw [show esy c t p = (c.sym p.sym).toNat from ite_eq_right h, T.offv _ q.1 q.2] <;> omega
  generalize le m0 (W.glob 0 + 8 * esy c t p) 8 = v at *
  have hbit : (offd c t p).bit = p.bit + n := by
    dsimp only [offd, adv]
    rcases he with ⟨h, h', _⟩ | ⟨h, _, h', _⟩
    · rw [ite_eq_left h, h']; rfl
    · rw [ite_eq_right (by omega), h']
  have ln : p.bit + n ≤ F.bit := by
    rcases he with ⟨h, h', _⟩ | ⟨h, _, h', _⟩
    · rw [ite_eq_left h] at l2; omega
    · rw [ite_eq_right (by omega)] at l2; omega
  have hoff : offset c t p = if t % 2 = 1 then p.last else bits c.raw p.bit n + B := by
    unfold offset; split
    · rfl
    · next h =>
      rcases he with ⟨h', _⟩ | ⟨_, _, h1, h2⟩
      · omega
      · rw [h1, h2, Nat.add_comm]
  refine raw_ok (p := p) (n := n) (v := v) E H (by exact K) (by omega) (by exact si) (by exact r12) (by exact hr) rfl e1 e2 hn fun a e y z cf l ha he' hy => ?_
  have hlt := bits_lt c.raw p.bit n
  have hp := Nat.pow_le_pow_right (show 2 > 0 by decide) hn
  subst ha; subst he'
  generalize hB' : bits c.raw p.bit e = w at *
  x1; rw [e3]
  x1; x1
  refine g { b with r9 := y, f4 := x } _ ⟨rfl, rfl, rfl, rfl, rfl, by rw [hx, f4], rfl, rfl⟩ (by rw [hbit]; exact hy)
    ⟨ax, ?_, si, di, ?_, ?_, ?_, rfl, f3, dx, bx, r8, rfl, f0, f1, rfl, hg⟩ h13 rfl
  · dsimp only [offd, litd]; omega
  · dsimp only [offd, litd]; omega
  · dsimp only [offd]; rw [hoff]
    simp only [holds, Option.map_some, Option.some.injEq, Bool.not_eq_true', decide_eq_false_iff_not]
    rcases he with ⟨h, h1, h2⟩ | ⟨h, h1, _⟩
    · subst h1; subst h2
      have : w = 0 := by omega
      rw [ite_eq_right (by omega), ite_eq_left h]; exact r11
    · rw [ite_eq_left (by omega), ite_eq_right (by omega)]
  · rw [hbit]; dsimp only; omega
end Minlz.Simd.ARM64
