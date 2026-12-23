import Minlz.Simd.Env
import Minlz.Simd.ARM64.Code
/-! The NEON loops of SIMD blocks read the tokens of 8 operations at once, and set out the codes of their lengths and offsets in 8 bytes each. -/
namespace Minlz.Simd.ARM64
open Minlz.Asm
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false

/-- Byte `j` of a number. -/
abbrev bt (x j : Nat) : Nat := x / 256 ^ j % 256
theorem bt_le {m : Nat → Byte} {a w j : Nat} (h : j < w) : bt (le m a w) j = (m (a + j)).toNat := by
  rw [← byte_le m a h, byteOf, BitVec.toNat_ofNat]
/-- How many of the first `j` are 1. -/
def cnt (b : Nat → Nat) : Nat → Nat | 0 => 0 | j + 1 => cnt b j + b j
/-- A byte for each. -/
def pk (b : Nat → Nat) : Nat → Nat | 0 => 0 | n + 1 => b 0 + 256 * pk (fun j => b (j + 1)) n
theorem pk_congr {b b' : Nat → Nat} (n : Nat) (h : ∀ j, j < n → b j = b' j) : pk b n = pk b' n := by
  induction n generalizing b b' with
  | zero => rfl
  | succ n ih => rw [pk, pk, h 0 (by omega), ih fun j hj => h (j + 1) (by omega)]
theorem cnt_congr {b b' : Nat → Nat} (n : Nat) (h : ∀ j, j < n → b j = b' j) : cnt b n = cnt b' n := by
  induction n with
  | zero => rfl
  | succ n ih => rw [cnt, cnt, h n (by omega), ih fun j hj => h j (by omega)]
abbrev ones : Nat := 72340172838076673
theorem and_pk (x : Nat) : x &&& ones = pk (fun j => x / 256 ^ j % 2) 8 := by
  have h : ∀ n y, y &&& pk (fun _ => 1) n = pk (fun j => y / 256 ^ j % 2) n := by
    intro n
    induction n with
    | zero => intro y; simp [pk]
    | succ n ih =>
      intro y
      have a := Nat.and_mod_two_pow (a := y) (b := 1 + 256 * pk (fun _ => 1) n) (n := 8)
      have b := Nat.and_div_two_pow (a := y) (b := 1 + 256 * pk (fun _ => 1) n) (n := 8)
      rw [show (1 + 256 * pk (fun _ => 1) n) % 2 ^ 8 = 2 ^ 1 - 1 by omega, Nat.and_two_pow_sub_one_eq_mod] at a
      rw [show (1 + 256 * pk (fun _ => 1) n) / 2 ^ 8 = pk (fun _ => 1) n by omega, ih] at b
      simp only [pk]
      rw [show (fun j => y / 256 ^ (j + 1) % 2) = fun j => y / 2 ^ 8 / 256 ^ j % 2 from funext fun j => by rw [Nat.div_div_eq_div_mul, Nat.pow_succ, Nat.mul_comm]]
      rw [← b]; simp only [Nat.pow_zero, Nat.div_one]; omega
  exact h 8 x
theorem not_bit {x : Nat} (j : Nat) (hj : j < 8) : (18446744073709551615 ^^^ x) / 256 ^ j % 2 = 1 - x / 256 ^ j % 2 := by
  have e : ∀ y : Nat, y / 256 ^ j % 2 = (y.testBit (8 * j)).toNat := fun y => by rw [Nat.toNat_testBit, Nat.pow_mul]
  rw [e, e, Nat.testBit_xor, show (18446744073709551615 : Nat) = 2 ^ 64 - 1 from rfl, Nat.testBit_two_pow_sub_one, decide_eq_true (show 8 * j < 64 by omega)]
  cases x.testBit (8 * j) <;> rfl

/-- What the instructions leave of 8 flags. -/
theorem exp_ok (b : Nat → Nat) (hb : ∀ j, j < 8 → b j ≤ 1) : let t := pk b 8; let u := t * ones % W64; let r := ((u - t) ||| (t ^^^ ones) * 2 ^ 7) % W64
    t ≤ u ∧ u < W64 ∧ t < W64 ∧ u / 2 ^ 56 = cnt b 8 ∧ cnt b 8 ≤ 8 ∧ ∀ j, j < 8 → bt r j = if b j = 1 then cnt b j else 128 + cnt b j := by
  have f : ∀ n : Fin 256, let b := fun j => n.val / 2 ^ j % 2; let t := pk b 8; let u := t * ones % W64; let r := ((u - t) ||| (t ^^^ ones) * 2 ^ 7) % W64
      t ≤ u ∧ u < W64 ∧ t < W64 ∧ u / 2 ^ 56 = cnt b 8 ∧ cnt b 8 ≤ 8 ∧ ∀ j : Fin 8, bt r j = if b j = 1 then cnt b j else 128 + cnt b j := by decide +kernel
  have h0 := hb 0 (by omega); have h1 := hb 1 (by omega); have h2 := hb 2 (by omega); have h3 := hb 3 (by omega)
  have h4 := hb 4 (by omega); have h5 := hb 5 (by omega); have h6 := hb 6 (by omega); have h7 := hb 7 (by omega)
  let n := b 0 + 2 * b 1 + 4 * b 2 + 8 * b 3 + 16 * b 4 + 32 * b 5 + 64 * b 6 + 128 * b 7
  have hn : n < 256 := by omega
  have e : ∀ j, j < 8 → b j = n / 2 ^ j % 2 := by
    intro j hj
    match j, hj with
    | 0, _ => simp only [Nat.pow_zero]; omega
    | 1, _ | 2, _ | 3, _ | 4, _ | 5, _ | 6, _ | 7, _ => simp only [Nat.reducePow]; omega
  have := f ⟨n, hn⟩
  dsimp only at this ⊢
  rw [← pk_congr 8 e, ← cnt_congr 8 e] at this
  obtain ⟨a1, a2, a3, a4, a5, a6⟩ := this
  refine ⟨a1, a2, a3, a4, a5, fun j hj => (a6 ⟨j, hj⟩).trans ?_⟩
  dsimp only; rw [cnt_congr j fun i hi => e i (by omega)]; simp only [e j hj]

/-! ### The positions of 8 operations -/
theorem go_succ (c : Chunk) (k n : Nat) (p : Pos) : go c k (n + 1) p = adv c (c.tok (k + n)).toNat (go c k n p) := by
  induction n generalizing k p with
  | zero => rfl
  | succ n ih => rw [go, ih, go, Nat.add_right_comm, Nat.add_assoc]
/-- What is read as the code of the offset: 0 if the offset is the last one. -/
def esy (c : Chunk) (t : Nat) (p : Pos) : Nat := if t % 2 = 1 then 0 else (c.sym p.sym).toNat
theorem go_cnt (c : Chunk) (k : Nat) (p : Pos) (j : Nat) : (go c k j p).ll = p.ll + cnt (fun j => (c.tok (k + j)).toNat / 2 % 2) j ∧
    (go c k j p).sym = p.sym + cnt (fun j => 1 - (c.tok (k + j)).toNat % 2) j := by
  induction j with
  | zero => exact ⟨rfl, rfl⟩
  | succ j ih =>
    rw [go_succ]; simp only [adv, cnt, ih.1, ih.2]
    refine ⟨by omega, ?_⟩
    split <;> omega
/-- The two numbers with a byte for each operation from `k` on. -/
def Exp (c : Chunk) (k : Nat) (p : Pos) (l y : Nat) : Prop := ∀ j, j < 8 → bt l j = llc c (c.tok (k + j)).toNat (go c k j p) ∧ bt y j = esy c (c.tok (k + j)).toNat (go c k j p)

/-- Everything is the same but the registers that this code uses. -/
structure Frm (s u : St) : Prop where
  ax : u.ax = s.ax
  cx : u.cx = s.cx
  dx : u.dx = s.dx
  si : u.si = s.si
  di : u.di = s.di
  r8 : u.r8 = s.r8
  r9 : u.r9 = s.r9
  r10 : u.r10 = s.r10
  r11 : u.r11 = s.r11
  r12 : u.r12 = s.r12
  f0 : u.f0 = s.f0
  f1 : u.f1 = s.f1
  f2 : u.f2 = s.f2
  f3 : u.f3 = s.f3
  f4 : u.f4 = s.f4
  g3 : u.g 3 = s.g 3
  g4 : u.g 4 = s.g 4
  m : u.m = s.m
  rt : u.rt = s.rt

abbrev L := List (Ln Lab)
def expI : L := [.i (.shr .q .t1 .r15 1), .i (.and .q .t1 .t1 (.g 3)), .i (.mul .t2 .t1 (.g 3)), .i (.sub .r14 .t2 (.r .t1)), .i (.xor .t1 .t1 (.g 3)),
  .i (.orl .r14 .r14 .t1 7), .i (.movxr (.v 2) .r14), .i (.ldd (.v 3) ⟨.bx, none, 0, 0, .x1⟩), .i (.tbl8 (.v 2) (.v 3) (.v 2)), .i (.movrx (.g 1) (.v 2)),
  .i (.addr .bx .bx .t2 56), .i (.bic .t1 (.g 3) .r15), .i (.mul .t2 .t1 (.g 3)), .i (.sub .r14 .t2 (.r .t1)), .i (.xor .t1 .t1 (.g 3)),
  .i (.orl .r14 .r14 .t1 7), .i (.movxr (.v 4) .r14), .i (.ldd (.v 5) ⟨(.g 0), none, 0, 0, .x1⟩), .i (.tbl8 (.v 4) (.v 5) (.v 4)), .i (.movrx (.g 2) (.v 4)),
  .i (.addr (.g 0) (.g 0) .t2 56)]

/-- One load, from another buffer than `dst`. -/
macro "xr" h:term : tactic => `(tactic|
  (refine Run.i (by dsimp only [ok, Rd, St.set, St.get, St.setx, St.getx, St.src, St.fl, St.idx, Sc.mul, St.ea]; nw; exact Or.inr (Or.inr $h)) ?_
   dsimp only [next, St.set, St.get, St.setx, St.getx, St.src, St.fl, St.idx, Sc.mul, St.ea, Sz.opd, Sz.res, World.arg]
   nw))

variable {W : World} {A : Adrs} {N : Nat} {F : Pos} {m0 : Nat → Byte} {Q : St → Prop} {c' : L} {f d : Bool} {c : Chunk}
/-- What is picked, by the numbers of `exp_ok`, from 8 bytes at `a`. -/
theorem pick {m : Nat → Byte} {b : Nat → Nat} {a r j : Nat} (hj : j < 8) (hr : bt r j = if b j = 1 then cnt b j else 128 + cnt b j) (h8 : b j = 1 → cnt b j < 8) :
    (if j < 8 ∧ (if j < 8 then byteOf r j else 0).toNat < 16 then if (if j < 8 then byteOf r j else 0).toNat < 8 then m (a + (if j < 8 then byteOf r j else 0).toNat) else 0 else 0) =
      if b j = 1 then m (a + cnt b j) else 0 := by
  have e : (byteOf r j).toNat = if b j = 1 then cnt b j else 128 + cnt b j := by rw [← hr, byteOf, BitVec.toNat_ofNat]
  rw [ite_eq_left hj, e]
  by_cases h : b j = 1
  · have := h8 h
    rw [ite_eq_left h, ite_eq_left ⟨hj, by omega⟩, ite_eq_left this, ite_eq_left h]
  · rw [ite_eq_right h, ite_eq_right (by omega), ite_eq_right h]
theorem cnt_lt {b : Nat → Nat} {n j : Nat} (hj : j < n) (h : b j = 1) : cnt b j < cnt b n := by
  induction n with
  | zero => omega
  | succ n ih =>
    rw [cnt]
    by_cases e : j = n
    · subst e; omega
    · have := ih (by omega); omega

/-- One of the two halves, with its numbers. -/
structure Hf (b : Nat → Nat) (T U V X R : Nat) : Prop where
  u : T * ones % W64 = U
  le : T ≤ U
  lt : U < W64
  x : T ^^^ ones = X
  r : ((U - T) ||| X * 2 ^ 7) % W64 = R
  v : U / 2 ^ 56 = V
  n : V = cnt b 8 ∧ V ≤ 8
  b : ∀ j, j < 8 → bt R j = if b j = 1 then cnt b j else 128 + cnt b j
theorem hf {b : Nat → Nat} {T : Nat} (hb : ∀ j, j < 8 → b j ≤ 1) (e : T = pk b 8) : ∃ U V X R, Hf b T U V X R := by
  subst e
  have ⟨p1, p2, p3, p4, p5, p6⟩ := exp_ok b hb
  exact ⟨_, _, _, _, rfl, p1, p2, rfl, rfl, rfl, ⟨p4, p4 ▸ p5⟩, p6⟩
def halfI (g : R) (b : R) (x y : X) : L := [.i (.mul .t2 .t1 (.g 3)), .i (.sub .r14 .t2 (.r .t1)), .i (.xor .t1 .t1 (.g 3)),
  .i (.orl .r14 .r14 .t1 7), .i (.movxr x .r14), .i (.ldd y ⟨b, none, 0, 0, .x1⟩), .i (.tbl8 x y x), .i (.movrx g x), .i (.addr b b .t2 56)]
theorem half1 {b : Nat → Nat} {T U V X R a : Nat} {s : St} (E : Env W A N F) (h : Hf b T U V X R) (h1 : s.t1 = T) (h3 : s.g 3 = ones) (hb : s.bx = a) (ro : W.ro a 8)
    (g : ∀ u, Frm s u → u.r15 = s.r15 → u.bx = a + V → u.g 0 = s.g 0 → u.g 2 = s.g 2 → (∀ j, j < 8 → bt (u.g 1) j = if b j = 1 then (s.m (a + cnt b j)).toNat else 0) →
      Run (code f d) W Q c' u) : Run (code f d) W Q (halfI (.g 1) .bx (.v 2) (.v 3) ++ c') s := by
  have ba := E.bnd ro (by decide)
  obtain ⟨hu, le, lt, hx, hr, hv, hn, hbt⟩ := h
  unfold halfI; simp only [List.cons_append, List.nil_append]
  x1; rw [h1, h3, hu]
  x1; x1; rw [h3, hx]
  x1; rw [hr]
  x1
  xr (by rw [hb]; exact ro)
  x1
  x1
  x1; rw [hv]
  refine g _ ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩ rfl (by rw [hb]) rfl rfl fun j hj => ?_
  dsimp only
  simp only [ite_true, show ((2 : Fin 10) = 3) = False from by decide, ite_false]
  rw [bt_le hj, Nat.zero_add, pick (m := s.m) (b := b) hj (hbt j hj) fun h => Nat.lt_of_lt_of_le (cnt_lt hj h) (hn.1 ▸ hn.2), hb]
  split <;> rfl
theorem half2 {b : Nat → Nat} {T U V X R a : Nat} {s : St} (E : Env W A N F) (h : Hf b T U V X R) (h1 : s.t1 = T) (h3 : s.g 3 = ones) (hb : s.g 0 = a) (ro : W.ro a 8)
    (g : ∀ u, Frm s u → u.r15 = s.r15 → u.g 0 = a + V → u.bx = s.bx → u.g 1 = s.g 1 → (∀ j, j < 8 → bt (u.g 2) j = if b j = 1 then (s.m (a + cnt b j)).toNat else 0) →
      Run (code f d) W Q c' u) : Run (code f d) W Q (halfI (.g 2) (.g 0) (.v 4) (.v 5) ++ c') s := by
  have ba := E.bnd ro (by decide)
  obtain ⟨hu, le, lt, hx, hr, hv, hn, hbt⟩ := h
  unfold halfI; simp only [List.cons_append, List.nil_append]
  x1; rw [h1, h3, hu]
  x1; x1; rw [h3, hx]
  x1; rw [hr]
  x1
  xr (by rw [hb]; exact ro)
  x1
  x1
  x1; rw [hv]
  refine g _ ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩ rfl (by simp only [ite_true, show ((0 : Fin 6) = 2) = False from by decide, ite_false]; omega) rfl rfl fun j hj => ?_
  dsimp only
  simp only [ite_true, show ((2 : Fin 6) = 0) = False from by decide, show ((4 : Fin 10) = 5) = False from by decide, ite_false]
  rw [bt_le hj, Nat.zero_add, pick (m := s.m) (b := b) hj (hbt j hj) fun h => Nat.lt_of_lt_of_le (cnt_lt hj h) (hn.1 ▸ hn.2), hb]
  split <;> rfl
theorem expand_ok {k : Nat} {p : Pos} {s : St} (E : Env W A N F) (H : A.Has m0 c) (hll : p.ll ≤ F.ll) (hsym : p.sym ≤ F.sym) (hb : s.bx = A.ll + p.ll) (hg : s.g 0 = A.sym + p.sym)
    (h15 : ∀ j, j < 8 → bt s.r15 j = (c.tok (k + j)).toNat) (h3 : s.g 3 = ones) (K : Kept W m0 s.m)
    (g : ∀ u, Frm s u → u.bx = A.ll + (go c k 8 p).ll → u.g 0 = A.sym + (go c k 8 p).sym → Exp c k p (u.g 1) (u.g 2) → Run (code f d) W Q c' u) :
    Run (code f d) W Q (expI ++ c') s := by
  have r1 := E.ll (A.ll + p.ll) 8 (by omega) (by omega)
  have r2 := E.sym (A.sym + p.sym) 8 (by omega) (by omega)
  have b1 := E.bnd r1 (by decide); have b2 := E.bnd r2 (by decide)
  have e1 : s.r15 / 2 ^ 1 &&& ones = pk (fun j => (c.tok (k + j)).toNat / 2 % 2) 8 := by
    rw [and_pk]; exact pk_congr 8 fun j hj => by
      have := h15 j hj; dsimp only [bt] at this ⊢
      rw [← this, Nat.div_div_eq_div_mul, Nat.mul_comm, ← Nat.div_div_eq_div_mul]; omega
  have e2 : ones &&& (18446744073709551615 ^^^ s.r15) = pk (fun j => 1 - (c.tok (k + j)).toNat % 2) 8 := by
    rw [Nat.and_comm, and_pk]; exact pk_congr 8 fun j hj => by
      have := h15 j hj; dsimp only [bt] at this ⊢
      rw [not_bit j hj, ← this]; omega
  obtain ⟨U, V, X, R, h1⟩ := hf (fun j _ => by omega) e1
  obtain ⟨U', V', X', R', h2⟩ := hf (fun j _ => by omega) e2
  show Run _ _ _ (.i (.shr .q .t1 .r15 1) :: .i (.and .q .t1 .t1 (.g 3)) :: (halfI (.g 1) .bx (.v 2) (.v 3) ++ (.i (.bic .t1 (.g 3) .r15) :: (halfI (.g 2) (.g 0) (.v 4) (.v 5) ++ c')))) s
  x1; x1; rw [h3]
  refine half1 E h1 rfl h3 hb r1 fun u f r15 bx g0 g2 b1 => ?_
  have f3 := f.g3
  x1; rw [f3, h3, r15]
  refine half2 E h2 rfl (f3.trans h3) (g0.trans hg) r2 fun v f' _ g0' bx' g1' b2 => ?_
  have cc := go_cnt c k p
  have ld : ∀ {a j : Nat} (_ : W.ro a 8) (_ : j < 8), s.m (a + j) = m0 (a + j) := fun h hj => E.byte K h hj
  refine g v ⟨f'.ax.trans f.ax, f'.cx.trans f.cx, f'.dx.trans f.dx, f'.si.trans f.si, f'.di.trans f.di, f'.r8.trans f.r8, f'.r9.trans f.r9, f'.r10.trans f.r10, f'.r11.trans f.r11,
    f'.r12.trans f.r12, f'.f0.trans f.f0, f'.f1.trans f.f1, f'.f2.trans f.f2, f'.f3.trans f.f3, f'.f4.trans f.f4, f'.g3.trans f.g3, f'.g4.trans f.g4, f'.m.trans f.m, f'.rt.trans f.rt⟩
    (by rw [bx', (cc 8).1, ← Nat.add_assoc, ← h1.n.1]; exact bx) (by rw [g0', (cc 8).2, ← Nat.add_assoc, ← h2.n.1]) fun j hj => ⟨?_, ?_⟩
  · rw [g1']; refine (b1 j hj).trans ?_
    rw [llc, (cc j).1]; dsimp only
    split
    · next q => rw [ld r1 (Nat.lt_of_lt_of_le (cnt_lt hj q) (h1.n.1 ▸ h1.n.2)), Nat.add_assoc, H.ll]
    · rfl
  · rw [b2 j hj, esy, (cc j).2]
    by_cases q : 1 - (c.tok (k + j)).toNat % 2 = 1
    · rw [ite_eq_left q, ite_eq_right (by omega), show u.m = s.m from f.m, ld r2 (Nat.lt_of_lt_of_le (cnt_lt hj q) (h2.n.1 ▸ h2.n.2)), Nat.add_assoc, H.sym]
    · rw [ite_eq_right q, ite_eq_left (by omega)]
end Minlz.Simd.ARM64
