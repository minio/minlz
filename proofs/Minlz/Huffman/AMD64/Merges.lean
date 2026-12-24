import Minlz.Huffman.AMD64.Both
/-! The Huffman decoder on amd64: 32 or 16 values of a merge of two children, or of a child and a value. -/
namespace Minlz.Huffman.AMD64
open Minlz.Asm
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {P : Prog} {ops : List Op} {n k : Nat} {m0 m : Nat → Byte} {Q : St → Prop} {o : Op} {c : Nat}

/-! ### The index -/
/-- What the two rows of the table add up to: for a value of the right child, which of its next ones it is, and for one of the left child, 255 less that. -/
def pick (w j : Nat) : Nat := if w / 2 ^ j % 2 = 1 then pop j w else 255 + pop j w - j
theorem rows {w j : Nat} (h : j < 16) : (sum0 (w % 256) j + sum1 (w / 256 % 256) j).toNat = pick w j := by
  have p8 := pop_le (n := 8) (v := w); have pj := pop_le (n := j) (v := w)
  have t : ∀ x i, x / 2 ^ i % 2 = (x.testBit i).toNat := fun x i => (Nat.toNat_testBit x i).symm
  rw [BitVec.toNat_add, sum0, sum1, BitVec.toNat_ofNat, BitVec.toNat_ofNat]; unfold pick
  by_cases c : j < 8
  · have b0 : w % 256 / 2 ^ j % 2 = w / 2 ^ j % 2 := by rw [t, t, show 256 = 2 ^ 8 from rfl, Nat.testBit_mod_two_pow]; simp [c]
    rw [ite_eq_left c, ite_eq_left c, b0, show 256 = 2 ^ 8 from rfl, pop_mod (by omega)]
    split <;> omega
  · obtain ⟨i, rfl⟩ : ∃ i, j = 8 + i := ⟨j - 8, by omega⟩
    have b1 : w / 256 % 256 / 2 ^ i % 2 = w / 2 ^ (8 + i) % 2 := by
      rw [t, t, show 256 = 2 ^ 8 from rfl, Nat.testBit_mod_two_pow, Nat.testBit_div_two_pow, Nat.add_comm]; simp [show i < 8 by omega]
    have e : pop (8 + i) w = pop 8 w + pop i (w / 2 ^ 8) := pop_split
    have pi := pop_le (n := i) (v := w / 2 ^ 8)
    rw [ite_eq_right c, ite_eq_right c, Nat.add_sub_cancel_left, b1, show 256 = 2 ^ 8 from rfl, pop_mod (by omega), pop_mod (by omega)]
    split <;> omega
theorem decTab_row {b j : Nat} (hb : b < 256) (hj : j < 16) : decTab (b * 16 + j) = sum0 b j ∧ decTab (4096 + b * 16 + j) = sum1 b j := by
  unfold decTab
  rw [ite_eq_left (by omega), ite_eq_right (by omega), ite_eq_left (by omega), show (b * 16 + j) / 16 = b by omega, show (b * 16 + j) % 16 = j by omega,
    show (4096 + b * 16 + j - 4096) / 16 = b by omega, show (4096 + b * 16 + j) % 16 = j by omega]
  exact ⟨rfl, rfl⟩
/-- The index for the 16 values whose bits begin at bit `i` of `ax`. -/
def ixI (x : X) (a b : Nat) : List (Ln Lab) := [.i (.avx2 (.ror .r10 .ax a)), .i (.avx2 (.andl .r10 4080)), .i (.avx2 (.ror .r14 .ax b)), .i (.avx2 (.andl .r14 4080)),
  .i (.ldz x ⟨.r8, some .r10, 0, 0, .x1⟩), .i (.avx2 (.binm .add 16 x x ⟨.r8, some .r14, 4096, 0, .x1⟩))]
theorem and_row {x : Nat} : x &&& 4080 = x / 16 % 256 * 16 := by
  apply Nat.eq_of_testBit_eq; intro i
  rw [Nat.testBit_and, show 256 = 2 ^ 8 from rfl, show ∀ y, y * 16 = y * 2 ^ 4 from fun _ => rfl, Nat.testBit_mul_two_pow, Nat.testBit_mod_two_pow, show x / 16 = x / 2 ^ 4 from rfl, Nat.testBit_div_two_pow,
    show 4080 = (2 ^ 8 - 1) * 2 ^ 4 from rfl, Nat.testBit_mul_two_pow, Nat.testBit_two_pow_sub_one]
  by_cases c : 4 ≤ i
  · rw [show i - 4 + 4 = i by omega]; simp [c, Bool.and_comm]
  · simp [c]
theorem andl_next {s : St} {d : R} : next W s (.avx2 (.andl d 4080)) = (s.set d (s.get d / 16 % 256 * 16)).fl none none := by rw [← and_row]
/-- Eight bits of `n`, times 16. -/
theorem bits8_ok {code : Lab → List (Ln Lab)} {s : St} {d n : R} (hd : d = .r10 ∨ d = .r14) {k v : Nat} {c' : List (Ln Lab)} (h : (s.get n % 4294967296 / 2 ^ k + s.get n * 2 ^ (32 - k)) % 4294967296 / 16 % 256 * 16 = v)
    (g : Run code W Q c' ((s.set d v).fl none none)) : Run code W Q (.i (.avx2 (.ror d n k)) :: .i (.avx2 (.andl d 4080)) :: c') s := by
  refine .i trivial (.i trivial ?_)
  rw [andl_next]; subst h
  rcases hd with rfl | rfl <;> exact g
theorem ror_row {a : Nat} (h : a < 4294967296) : (a / 268435456 + a * 16) % 4294967296 / 16 % 256 = a % 256 ∧ (a / 16 + a * 268435456) % 4294967296 / 16 % 256 = a / 256 % 256 ∧
    (a / 4096 + a * 1048576) % 4294967296 / 16 % 256 = a / 65536 % 256 ∧ (a / 1048576 + a * 4096) % 4294967296 / 16 % 256 = a / 65536 / 256 % 256 := by
  refine ⟨?_, ?_, ?_, ?_⟩
  · have e : (a / 268435456 + a * 16) % 4294967296 = a / 268435456 + a % 268435456 * 16 := by omega
    have e' : (a / 268435456 + a % 268435456 * 16) / 16 = a % 268435456 := by omega
    rw [e, e']; omega
  · have e : (a / 16 + a * 268435456) % 4294967296 = a / 16 + a % 16 * 268435456 := by omega
    have e' : (a / 16 + a % 16 * 268435456) / 16 = a / 256 + a % 16 * 16777216 := by omega
    rw [e, e']; omega
  · have e : (a / 4096 + a * 1048576) % 4294967296 = a / 4096 + a % 4096 * 1048576 := by omega
    have e' : (a / 4096 + a % 4096 * 1048576) / 16 = a / 65536 + a % 4096 * 65536 := by omega
    rw [e, e']; omega
  · have e : (a / 1048576 + a * 4096) % 4294967296 = a / 1048576 + a % 1048576 * 4096 := by omega
    have e' : (a / 1048576 + a % 1048576 * 4096) / 16 = a / 65536 / 256 + a % 1048576 * 256 := by omega
    rw [e, e']; omega
theorem ix_ok (E : Env W A P ops m0) (T : Tab W m0) {s : St} (K : Kept W m0 s.m) (r8 : s.r8 = W.glob 0) {x : X} {a b i : Nat} (hx : x = .x0 ∧ a = 28 ∧ b = 4 ∧ i = 0 ∨ x = .x1 ∧ a = 12 ∧ b = 20 ∧ i = 16)
    (lt : s.ax < 4294967296) {c' : List (Ln Lab)}
    (g : ∀ p q X z cf l, (∀ j, j < 16 → (X j).toNat = pick (s.ax / 2 ^ i) j) → Run code W Q c' { s.setx x X with r10 := p, r14 := q, zf := z, cf := cf, lf := l }) : Run code W Q (ixI x a b ++ c') s := by
  have tt := T.top E
  have l0 := Nat.mod_lt (s.ax / 2 ^ i) (show 256 > 0 by decide); have l1 := Nat.mod_lt (s.ax / 2 ^ i / 256) (show 256 > 0 by decide)
  have v0 := fun j (hj : j < 16) => (T.at E K (s.ax / 2 ^ i % 256 * 16) (a := s.r8 + s.ax / 2 ^ i % 256 * 16) (by omega) (j := j) (by omega)).trans (decTab_row l0 hj).1
  have v1 := fun j (hj : j < 16) => (T.at E K (4096 + s.ax / 2 ^ i / 256 % 256 * 16) (a := s.r8 + s.ax / 2 ^ i / 256 % 256 * 16 + 4096) (by omega) (j := j) (by omega)).trans (decTab_row l1 hj).2
  unfold ixI; simp only [List.cons_append, List.nil_append]
  rcases hx with ⟨rfl, rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl, rfl⟩
  · simp only [Nat.reducePow, Nat.div_one] at v0 v1 l0 l1 g
    refine bits8_ok (v := s.ax % 256 * 16) (.inl rfl) (by simp only [Nat.reduceSub, Nat.reducePow, Nat.mod_eq_of_lt lt, ror_row lt]) ?_
    refine bits8_ok (v := s.ax / 256 % 256 * 16) (.inr rfl) (by simp only [Nat.reduceSub, Nat.reducePow, Nat.mod_eq_of_lt lt, ror_row lt]) ?_
    dsimp only [St.set, St.get, St.fl]
    yr (T.rd (s.ax % 256 * 16) (by omega) (by omega))
    yr (T.rd (4096 + s.ax / 256 % 256 * 16) (by omega) (by omega))
    exact g _ _ _ _ _ _ fun j hj => by
      rw [ite_eq_left hj, Yf.op]; dsimp only; rw [ite_eq_left hj, v0 j hj, v1 j hj]; exact rows hj
  · simp only [Nat.reducePow] at v0 v1 l0 l1 g
    refine bits8_ok (v := s.ax / 65536 % 256 * 16) (.inl rfl) (by simp only [Nat.reduceSub, Nat.reducePow, Nat.mod_eq_of_lt lt, ror_row lt]) ?_
    refine bits8_ok (v := s.ax / 65536 / 256 % 256 * 16) (.inr rfl) (by simp only [Nat.reduceSub, Nat.reducePow, Nat.mod_eq_of_lt lt, ror_row lt]) ?_
    dsimp only [St.set, St.get, St.fl]
    yr (T.rd (s.ax / 65536 % 256 * 16) (by omega) (by omega))
    yr (T.rd (4096 + s.ax / 65536 / 256 % 256 * 16) (by omega) (by omega))
    exact g _ _ _ _ _ _ fun j hj => by
      rw [ite_eq_left hj, Yf.op]; dsimp only; rw [ite_eq_left hj, v0 j hj, v1 j hj]; exact rows hj

/-! ### The values -/
theorem pick_lt {w j : Nat} (h : j < 16) : pick w j < 256 := by have := pop_le (n := j) (v := w); unfold pick; split <;> omega
/-- A value from the right child, and none from the left one, or the other way round. -/
theorem from_two {R L X Y : Nat → Byte} {w j : Nat} (hX : (X j).toNat = pick w (j % 16)) (hY : Y j = X j ^^^ 255) :
    Yf.op R X .shuf j ||| Yf.op L Y .shuf j = two (fun i => R (j / 16 * 16 + i)) (fun i => L (j / 16 * 16 + i)) w (j % 16) := by
  have p := pop_le (n := j % 16) (v := w)
  have q : (Y j).toNat = 255 - pick w (j % 16) := by
    have : ∀ b : BitVec 8, (b ^^^ 255).toNat = 255 - b.toNat := by decide +kernel
    rw [hY, this, hX]
  dsimp only [Yf.op]
  simp only [hX, q]
  unfold two; unfold pick
  by_cases c : w / 2 ^ (j % 16) % 2 = 1
  · simp only [c, ite_true]
    rw [ite_eq_left (by omega), ite_eq_right (by omega), Nat.mod_eq_of_lt (show pop (j % 16) w < 16 by omega)]; exact BitVec.or_zero
  · simp only [c, ite_false]
    rw [ite_eq_right (by omega), ite_eq_left (by omega), show (255 - (255 + pop (j % 16) w - j % 16)) % 16 = j % 16 - pop (j % 16) w by omega]; exact BitVec.zero_or
/-- A value from the right child, or the other one. -/
theorem from_one {R X : Nat → Byte} {b : Byte} {w j : Nat} (hX : (X j).toNat = pick w (j % 16)) :
    (if (X j).toNat < 128 then Yf.op R X .shuf j else b) = two (fun i => R (j / 16 * 16 + i)) (fun _ => b) w (j % 16) := by
  have p := pop_le (n := j % 16) (v := w)
  dsimp only [Yf.op]
  simp only [hX]
  unfold two; unfold pick
  by_cases c : w / 2 ^ (j % 16) % 2 = 1
  · simp only [c, ite_true]
    rw [ite_eq_left (by omega), ite_eq_left (by omega), Nat.mod_eq_of_lt (show pop (j % 16) w < 16 by omega)]
  · simp only [c, ite_false]
    rw [ite_eq_right (by omega)]

theorem pop_low {w : Nat} : pop 32 (w % 65536) = pop 16 w := by
  have e := @pop_split (w % 65536) 16 16
  have z : w % 65536 / 2 ^ 16 = 0 := Nat.div_eq_of_lt (Nat.mod_lt _ (by decide))
  rw [z, pop_zero, show (65536 : Nat) = 2 ^ 16 from rfl, pop_mod (Nat.le_refl 16)] at e
  exact e
/-! ### What the registers have -/
/-- The registers that a merge does not change. -/
structure Const (W : World) (A : Adrs) (P : Prog) (n k : Nat) (o : Op) (s : St) : Prop where
  F : Fixed W A P n k s
  cx : s.cx = o.k
  v9 : o.kind = 0 → ∀ j, j < 32 → s.v 9 j = 255
  x3 : o.kind = 1 → ∀ j, s.x3 j = BitVec.ofNat 8 o.p
macro "const" C:ident : term => `(⟨fixed ($C).F, ($C).cx, ($C).v9, ($C).x3⟩)
/-- After `c` values, the last `d` of which the pointers do not count yet. `r` is in `r9`. -/
structure Loop (W : World) (A : Adrs) (P : Prog) (n k : Nat) (m : Nat → Byte) (o : Op) (r c d : Nat) (s : St) : Prop where
  C : Const W A P n k o s
  dx : s.dx + d = o.at A + c
  si : s.si + d / 8 = A.blk + o.bm + c / 8
  r9 : s.r9 = r
  r12 : s.r12 = rt A P o c
  r11 : o.kind = 0 → s.r11 < 18446744073709551616 ∧ (s.r11 + d) % 18446744073709551616 = lf A P o c
  st : Stored A P m o c s.m

/-- 32 values. -/
def grp (l : Bool) (d : Nat) : List (Ln Lab) := .i (.ld 4 .ax ⟨.si, none, d / 8, 0, .x1⟩) :: (ixI .x0 28 4 ++ (ixI .x1 12 20 ++ ([.i (.vop .join 32 .x0 .x0 .x1), .i (.ext .r10 .ax 16), .i (.avx2 (.popc .r10 .r10)),
  .i (.avx2 (.popc .ax .ax)), .i (.ldz .x1 ⟨.r12, none, 0, 0, .x1⟩), .i (.avx2 (.ins .x1 .x1 ⟨.r12, some .r10, 0, 0, .x1⟩))] ++
  if l then [.i (.neg .r10 .r10), .i (.ldz .x2 ⟨.r11, none, d, 0, .x1⟩), .i (.avx2 (.ins .x2 .x2 ⟨.r11, some .r10, 16 + d, 0, .x1⟩)), .i (.avx2 (.bin .shuf 32 .x1 .x1 .x0)),
    .i (.avx2 (.bin .xor 32 .x0 .x0 (.v 9))), .i (.avx2 (.bin .shuf 32 .x2 .x2 .x0)), .i (.avx2 (.bin .or 32 .x1 .x1 .x2)), .i (.sty ⟨.dx, none, d, 0, .x1⟩ .x1), .i (.add .q .r12 .r12 (.r .ax)), .i (.subs .r11 .r11 (.r .ax))]
  else [.i (.avx2 (.bin .shuf 32 .x1 .x1 .x0)), .i (.avx2 (.blend 32 .x1 .x0 .x1 .x3)), .i (.sty ⟨.dx, none, d, 0, .x1⟩ .x1), .i (.add .q .r12 .r12 (.r .ax))])))
theorem grp_ok (T : Tab W m0) (H : Merge W A P ops m0 m o) {l : Bool} (hl : if l then o.kind = 0 else o.kind = 1) {r c d : Nat} (hc : c + 32 ≤ o.k) (c16 : c % 16 = 0) (hd : d = 0 ∨ d = 32) {s : St}
    (L : Loop W A P ops.length k m o r c d s) {c' : List (Ln Lab)} (g : ∀ u, Loop W A P ops.length k m o r (c + 32) (d + 32) u → Run code W Q c' u) : Run code W Q (grp l d ++ c') s := by
  obtain ⟨C, dx, si, r9, r12, r11, st⟩ := L
  have K := H.kept st (by omega); have M := H.mapE; have mt := M.top; have F := C.F
  have out := H.E.out H.fits; have top := H.E.outTop H.fits
  have b : Bits (o.region P) c 32 (le s.m (s.si + d / 8) 4) := bits_le (n := 4) (by omega) fun i hi => by rw [si, Nat.add_assoc]; exact M.byte H.E K (by omega)
  have lt : le s.m (s.si + d / 8) 4 < 4294967296 := le_lt ..
  have ro := M.ro (s.si + d / 8) 4 (by omega) (by omega)
  unfold grp; simp only [List.append_assoc, List.cons_append]
  xr ro
  generalize le s.m (s.si + d / 8) 4 = w at *
  refine ix_ok H.E T (by exact K) (by exact F.r8) (.inl ⟨rfl, rfl, rfl, rfl⟩) (by exact lt) fun p1 q1 X z1 cf1 l1 hX => ?_
  refine ix_ok H.E T (by exact K) (by exact F.r8) (.inr ⟨rfl, rfl, rfl, rfl⟩) (by exact lt) fun p2 q2 Y z2 cf2 l2 hY => ?_
  dsimp only [St.set, St.setx] at hX hY ⊢
  simp only [List.nil_append, List.cons_append]
  x1; x1; y1; y1
  rw [pop_low]
  have q := b.part 16 (l := 16) (by decide)
  have mv := moves (a := A.arena + o.r) (l := A.arena + o.l) b (show 16 ≤ 32 by decide); have mv2 := moves (a := A.arena + o.r) (l := A.arena + o.l) b (Nat.le_refl 32)
  have p16 := pop_le (n := 16) (v := w); have p32 := pop_le (n := 32) (v := w)
  have rR := H.rdR (c := c) (by omega); have rR2 := H.rdR (c := c + 16) (by omega)
  have a1 : s.r12 + pop 16 w = rt A P o (c + 16) := by rw [r12]; exact mv.1.symm
  have a2 : s.r12 + pop 32 w = rt A P o (c + 32) := by rw [r12]; exact mv2.1.symm
  rw [← r12] at rR; rw [← a1] at rR2
  yo rR.1
  yo rR2.1
  /- Which of a child's values each place takes, and that it is the right one. -/
  have ix : ∀ j, j < 32 → (if j < 32 then Vop.op X Y .join j else 0).toNat = pick (w / 2 ^ (j / 16 * 16)) (j % 16) := fun j hj => by
    rw [ite_eq_left hj, Vop.op]; dsimp only
    by_cases h : j < 16
    · rw [ite_eq_left h, hX j h, show j / 16 * 16 = 0 by omega, Nat.mod_eq_of_lt h]
    · rw [ite_eq_right h, hY _ (by omega), show j / 16 * 16 = 16 by omega, show j % 16 = j - 16 by omega]
  have val : ∀ v, s.m = put m (o.at A) c v → o.Clear P → ∀ R L : Nat → Byte, (∀ i, i < 16 → R i = s.m (s.r12 + i)) → (∀ i, i < 16 → R (16 + i) = s.m (s.r12 + pop 16 w + i)) →
      (o.kind = 0 → (∀ i, i < 16 → L i = s.m (lf A P o c + i)) ∧ ∀ i, i < 16 → L (16 + i) = s.m (lf A P o (c + 16) + i)) → (o.kind = 1 → ∀ i, L i = BitVec.ofNat 8 o.p) →
      ∀ x, x < 32 → two (fun i => R (x / 16 * 16 + i)) (fun i => L (x / 16 * 16 + i)) (w / 2 ^ (x / 16 * 16)) (x % 16) = o.val P (inner A m) (c + x) := fun v e C' R L h1 h2 h3 h4 x hx => by
    by_cases h : x < 16
    · rw [show x / 16 * 16 = 0 by omega, Nat.mod_eq_of_lt h]
      exact H.value C' (b.part 0 (l := 16) (by decide)) (Nat.le_refl 16) (fun i hi => by rw [Nat.zero_add, h1 i hi, r12, e]; rfl) (fun k0 i hi => by rw [Nat.zero_add, (h3 k0).1 i hi, e]; rfl)
        (fun k1 i => h4 k1 _) h (by omega)
    · rw [show x / 16 * 16 = 16 by omega, show c + x = c + 16 + x % 16 by omega]
      exact H.value C' q (Nat.le_refl 16) (fun i hi => by rw [h2 i hi, a1, e]) (fun k0 i hi => by rw [(h3 k0).2 i hi, e])
        (fun k1 i => h4 k1 _) (Nat.mod_lt _ (by decide)) (by omega) (by omega)
  cases l
  · replace hl : o.kind = 1 := hl
    simp only [Bool.false_eq_true, ite_false, List.nil_append, List.cons_append]
    y1; y1
    yo (out.wr (a := s.dx + d) (w := 32) (by omega) (by omega) (by decide))
    x1
    refine g _ ⟨const C, ?_, ?_, r9, a2, fun k0 => by omega, ?_⟩
    · dsimp only; omega
    · dsimp only; omega
    · dsimp only; rw [dx]
      refine st.more fun v e C' x hx => ?_
      simp only [ite_eq_left hx]
      rw [← val v e C' (fun j => if j < 16 then (if j < 16 then s.m (s.r12 + j) else 0) else s.m (s.r12 + pop 16 w + (j - 16))) (fun _ => BitVec.ofNat 8 o.p) (fun i hi => (ite_eq_left hi).trans (ite_eq_left hi)) (fun i hi => (ite_eq_right (by omega)).trans (by rw [Nat.add_sub_cancel_left])) (fun k0 => by omega) (fun _ _ => rfl) x hx, C.x3 hl]
      have := from_one (X := fun j => if j < 32 then Vop.op X Y .join j else 0) (b := BitVec.ofNat 8 o.p) (ix x hx) (R := fun j => if j < 16 then (if j < 16 then s.m (s.r12 + j) else 0) else s.m (s.r12 + pop 16 w + (j - 16)))
      simp only [ite_eq_left hx] at this
      exact this
  · replace hl : o.kind = 0 := hl
    simp only [ite_true, List.nil_append, List.cons_append]
    have rl := r11 hl
    have rL := H.rdL (c := c) hl (by omega); have rL2 := H.rdL (c := c + 16) hl (by omega)
    have b1 : lf A P o (c + 16) + pop 16 w = lf A P o c + 16 := mv.2
    have b2 : lf A P o (c + 32) + pop 32 w = lf A P o c + 32 := mv2.2
    have e1 : ((((s.r11 + 0 + d : Nat) : Int) - ((0 : Nat) : Int)) % 18446744073709551616).toNat = lf A P o c := by omega
    have e2 : ((((s.r11 + ((((0 : Nat) : Int) - (pop 16 w : Nat)) % 18446744073709551616).toNat + (16 + d) : Nat) : Int) - ((0 : Nat) : Int)) % 18446744073709551616).toNat = lf A P o (c + 16) := by omega
    refine Run.i trivial ?_
    refine Run.i ?_ ?_
    · dsimp only [ok, St.ea, St.get, St.idx, Sc.mul]; rw [e1]; exact rL.1
    refine Run.i ?_ ?_
    · dsimp only [next, ok, Asm.Y.ok, St.set, St.fl, St.setx, St.ea, St.get, St.idx, Sc.mul]; rw [e2]; exact rL2.1
    dsimp only [next, Asm.Y.next, St.set, St.get, St.setx, St.getx, St.src, St.fl, St.idx, Sc.mul, St.ea]
    rw [e1, e2]
    iterate 4 y1
    yo (out.wr (a := s.dx + d) (w := 32) (by omega) (by omega) (by decide))
    x1; x1
    refine g _ ⟨const C, ?_, ?_, r9, a2, fun _ => ?_, ?_⟩
    · dsimp only; omega
    · dsimp only; omega
    · dsimp only; omega
    · dsimp only; rw [dx]
      refine st.more fun v e C' x hx => ?_
      simp only [ite_eq_left hx]
      rw [← val v e C' (fun j => if j < 16 then (if j < 16 then s.m (s.r12 + j) else 0) else s.m (s.r12 + pop 16 w + (j - 16))) (fun j => if j < 16 then (if j < 16 then s.m (lf A P o c + j) else 0) else s.m (lf A P o (c + 16) + (j - 16))) (fun i hi => (ite_eq_left hi).trans (ite_eq_left hi))
        (fun i hi => (ite_eq_right (by omega)).trans (by rw [Nat.add_sub_cancel_left])) (fun _ => ⟨fun i hi => (ite_eq_left hi).trans (ite_eq_left hi), fun i hi => (ite_eq_right (by omega)).trans (by rw [Nat.add_sub_cancel_left])⟩) (fun k1 => by omega) x hx]
      have := from_two (X := fun j => if j < 32 then Vop.op X Y .join j else 0) (Y := fun j => if j < 32 then Yf.op (fun j => if j < 32 then Vop.op X Y .join j else 0) (s.v 9) .xor j else 0)
        (R := fun j => if j < 16 then (if j < 16 then s.m (s.r12 + j) else 0) else s.m (s.r12 + pop 16 w + (j - 16)))
        (L := fun j => if j < 16 then (if j < 16 then s.m (lf A P o c + j) else 0) else s.m (lf A P o (c + 16) + (j - 16))) (ix x hx)
        (by rw [ite_eq_left hx, Yf.op]; dsimp only; rw [C.v9 hl x hx])
      refine Eq.trans ?_ this
      rw [Yf.op]; dsimp only; rw [ite_eq_left hx, ite_eq_left hx]
end Minlz.Huffman.AMD64
