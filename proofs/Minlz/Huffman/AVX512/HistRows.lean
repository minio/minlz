import Minlz.Huffman.AVX512.HistFlush
import Minlz.Huffman.AVX512.VertPack
/-! `histAsm`: how rows of 64 bytes go to the bins. Bin `b` gets the numbers of the bytes whose top two bits are `b`. -/
namespace Minlz.Huffman.AVX512.Hist
open Minlz.Asm
open _root_.Minlz.AMD64 (el els el_els els_bit el_vec)
set_option linter.unusedSimpArgs false
variable {W : World} {Q : St → Prop} {T P : Nat} {m m' : Nat → Byte}

/-! ### Masks -/
/-- `k` picks the bytes of `x` whose top two bits are `b`, of those that `K` picks. -/
def Picks (K : BitVec 64) (x : BitVec 512) (b : Nat) (k : BitVec 64) : Prop := ∀ j, j < 64 → k.getLsbD j = (K.getLsbD j && (el 8 x j).toNat / 64 == b)
/-- How often a byte is among those that `K` picks. -/
def among (K : BitVec 64) (x : BitVec 512) (v : Nat) : Nat := cnt (fun j => K.getLsbD j && (el 8 x j).toNat == v) 64
abbrev nums (z : Fin 32 → BitVec 512) (x : BitVec 512) : BitVec 512 := AMD64.affine x (z 0)
theorem nums_at {z : Fin 32 → BitVec 512} (C : Const z) {x : BitVec 512} {j : Nat} (hj : j < 64) : (el 8 (nums z x) j).toNat = num6 (el 8 x j).toNat := by rw [nums, C.num]; exact aff_ok hj
theorem num_is {x b q : Nat} (hq : q < 64) : (x / 64 == b && num6 x == q) = (x == byte6 b q) := by
  obtain ⟨h1, h2⟩ := byte6_ok (t := b) hq
  rw [Bool.eq_iff_iff, Bool.and_eq_true, beq_iff_eq, beq_iff_eq, beq_iff_eq, num6_inj (y := byte6 b q), h1, h2]
/-- What a store puts into bin `b`. -/
theorem picked {z : Fin 32 → BitVec 512} (C : Const z) {K k : BitVec 64} {x d : BitVec 512} {b q : Nat} (h : Picks K x b k) (hq : q < 64) :
    times (el 8 (AMD64.squeeze k d (nums z x))) (AMD64.ones k 64) q = among K x (byte6 b q) := by
  refine (squeeze_cnt (k := k) (d := d) (x := nums z x) (p := fun v => v.toNat == q) (Nat.le_refl 64)).trans (cnt_congr fun j hj => ?_)
  rw [h j hj, nums_at C hj, Bool.and_assoc, num_is hq]
theorem all_byte {v : BitVec 32} {c : Byte} (h : ∀ i, i < 4 → v.extractLsb' (8 * i) 8 = c) {j : Nat} (hj : j < 64) : el 8 (AMD64.all 32 v) j = c := by
  have a := AMD64.el_el (w := 32) (v := 8) (i := j / 4) (j := j % 4) (x := AMD64.all 32 v) (by omega)
  rw [show el 32 (AMD64.all 32 v) (j / 4) = v from el_els (by decide) (by decide) (by omega), h _ (by omega)] at a
  rw [a, el]; congr 1; omega
theorem Const.top {z : Fin 32 → BitVec 512} (C : Const z) {j : Nat} (hj : j < 64) : el 8 (z 2) j = 0xC0#8 ∧ el 8 (z 3) j = 0x40#8 ∧ el 8 (z 4) j = 0x80#8 := by
  rw [C.b3, C.b1, C.b2]; exact ⟨all_byte (by decide) hj, all_byte (by decide) hj, all_byte (by decide) hj⟩
theorem cmp_bit {op : AMD64.Cmp} {k : BitVec 64} {x y : BitVec 512} {j : Nat} (hj : j < 64) : (AMD64.cmpb op k x y).getLsbD j = (op.op (el 8 x j) (el 8 y j) && k.getLsbD j) := bits_bit hj
theorem ones_bit {j : Nat} (hj : j < 64) : (BitVec.allOnes 64).getLsbD j = true := by rw [BitVec.getLsbD_allOnes, decide_eq_true hj]
/-- The four masks. Bytes that `K` leaves out are 0. -/
theorem masks4 {z : Fin 32 → BitVec 512} (C : Const z) {K : BitVec 64} {x t : BitVec 512} (hK : ∀ j, j < 64 → K.getLsbD j = false → el 8 x j = 0) (ht : t = AMD64.bin .andd 512 x (z 2)) :
    Picks K x 0 (AMD64.cmpb .testnm K t t) ∧ Picks K x 1 (AMD64.cmpb .eq (BitVec.allOnes 64) t (z 3)) ∧ Picks K x 2 (AMD64.cmpb .eq (BitVec.allOnes 64) t (z 4)) ∧ Picks K x 3 (AMD64.cmpb .eq (BitVec.allOnes 64) t (z 2)) := by
  have a : ∀ j, j < 64 → el 8 t j = el 8 x j &&& 0xC0#8 := fun j hj => by rw [ht, Pack.and_at (z := 64) (by decide) hj, (C.top hj).1]
  have e0 : ∀ v : BitVec 8, ((v &&& 0xC0#8) &&& (v &&& 0xC0#8) == 0) = (v.toNat / 64 == 0) := by decide
  have e1 : ∀ v : BitVec 8, (v &&& 0xC0#8 == 0x40#8) = (v.toNat / 64 == 1) := by decide
  have e2 : ∀ v : BitVec 8, (v &&& 0xC0#8 == 0x80#8) = (v.toNat / 64 == 2) := by decide
  have e3 : ∀ v : BitVec 8, (v &&& 0xC0#8 == 0xC0#8) = (v.toNat / 64 == 3) := by decide
  have o : ∀ {j b : Nat}, j < 64 → b ≠ 0 → ((el 8 x j).toNat / 64 == b && true) = (K.getLsbD j && (el 8 x j).toNat / 64 == b) := fun {j b} hj hb => by
    cases h : K.getLsbD j with
    | true => rw [Bool.and_true, Bool.true_and]
    | false => rw [hK j hj h, Bool.false_and, Bool.and_true]; exact beq_eq_false_iff_ne.mpr (by show 0 / 64 ≠ b; omega)
  refine ⟨fun j hj => ?_, fun j hj => ?_, fun j hj => ?_, fun j hj => ?_⟩
  · rw [cmp_bit hj, a j hj, AMD64.Cmp.op, e0, Bool.and_comm]
  · rw [cmp_bit hj, a j hj, (C.top hj).2.1, AMD64.Cmp.op, e1, ones_bit hj]; exact o hj (by decide)
  · rw [cmp_bit hj, a j hj, (C.top hj).2.2, AMD64.Cmp.op, e2, ones_bit hj]; exact o hj (by decide)
  · rw [cmp_bit hj, a j hj, (C.top hj).1, AMD64.Cmp.op, e3, ones_bit hj]; exact o hj (by decide)

/-! ### Bins that grow -/
/-- How many bytes are in each bin. -/
def cnts (s : St) : Nat → Nat | 0 => s.cx | 1 => s.r9 | 2 => s.r10 | _ => s.r11
theorem four {p : Nat → Prop} (h0 : p 0) (h1 : p 1) (h2 : p 2) (h3 : p 3) : ∀ b, b < 4 → p b
  | 0, _ => h0 | 1, _ => h1 | 2, _ => h2 | 3, _ => h3 | _ + 4, h => absurd h (by omega)
/-- `c b` more bytes, `f b`, go to bin `b`. -/
theorem Bins.more (I : Own W T P) {n n' c : Nat → Nat} {U U' : Nat → Nat → Nat} {f : Nat → Nat → Byte} (B : Bins T P n U m) (hn : ∀ b, b < 4 → n' b = n b + c b ∧ n b + c b ≤ 16384)
    (old : ∀ b, b < 4 → ∀ i, i < n b → m' (T + 16384 * b + i) = m (T + 16384 * b + i)) (new : ∀ b, b < 4 → ∀ i, i < c b → m' (T + 16384 * b + n b + i) = f b i) (k : ∀ i, ¬ (T ≤ i ∧ i < T + 65536) → m' i = m i)
    (hU : ∀ b, b < 4 → ∀ q, q < 64 → U' b q = U b q + times (f b) (c b) q) : Bins T P n' U' m' := fun b hb => by
  have ap := I.apart
  obtain ⟨h1, h2⟩ := hn b hb
  refine ⟨by omega, fun q hq => ?_⟩
  have e1 : ctr m' (P + 128 * b) q = ctr m (P + 128 * b) q := ctr_congr hq fun i a1 a2 => k i (by omega)
  have e2 : times (fun i => m' (T + 16384 * b + i)) (n b) q = times (fun i => m (T + 16384 * b + i)) (n b) q := times_congr fun i hi => old b hb i hi
  have e3 : times (fun i => m' (T + 16384 * b + (n b + i))) (c b) q = times (f b) (c b) q := times_congr fun i hi => by rw [← Nat.add_assoc]; exact new b hb i hi
  rw [h1, times_add, hU b hb q hq, ← (B b hb).2 q hq, e1, e2, e3]; omega
/-- A store of 64 bytes at the end of bin `b`. -/
def pushed (T b n : Nat) (f : Nat → Byte) (m : Nat → Byte) : Nat → Byte := put m (T + 16384 * b + n) 64 f
theorem pushed_out {b n i : Nat} {f : Nat → Byte} (h : ¬ (T + 16384 * b + n ≤ i ∧ i < T + 16384 * b + n + 64)) : pushed T b n f m i = m i := put_out (by omega)
theorem pushed_in {b n i : Nat} {f : Nat → Byte} (h : i < 64) : pushed T b n f m (T + 16384 * b + n + i) = f i := by unfold pushed put; rw [ite_eq_left (by omega)]; exact congrArg _ (by omega)
/-- What four stores leave, one for each bin. -/
theorem pushed4 {n : Nat → Nat} {f : Nat → Nat → Byte} (hn : ∀ b, b < 4 → n b + 64 ≤ 16384) (e : m' = pushed T 3 (n 3) (f 3) (pushed T 2 (n 2) (f 2) (pushed T 1 (n 1) (f 1) (pushed T 0 (n 0) (f 0) m)))) :
    (∀ b, b < 4 → ∀ i, i < n b → m' (T + 16384 * b + i) = m (T + 16384 * b + i)) ∧ (∀ b, b < 4 → ∀ i, i < 64 → m' (T + 16384 * b + n b + i) = f b i) ∧ ∀ i, ¬ (T ≤ i ∧ i < T + 65536) → m' i = m i := by
  have h0 := hn 0 (by decide); have h1 := hn 1 (by decide); have h2 := hn 2 (by decide); have h3 := hn 3 (by decide)
  subst e
  refine ⟨four ?_ ?_ ?_ ?_, four ?_ ?_ ?_ ?_, fun i hi => ?_⟩
  iterate 4 exact fun i hi => by rw [pushed_out (by omega), pushed_out (by omega), pushed_out (by omega), pushed_out (by omega)]
  · exact fun i hi => by rw [pushed_out (by omega), pushed_out (by omega), pushed_out (by omega), pushed_in hi]
  · exact fun i hi => by rw [pushed_out (by omega), pushed_out (by omega), pushed_in hi]
  · exact fun i hi => by rw [pushed_out (by omega), pushed_in hi]
  · exact fun i hi => by rw [pushed_in hi]
  · rw [pushed_out (by omega), pushed_out (by omega), pushed_out (by omega), pushed_out (by omega)]

/-! ### Rows -/
/-- A round has `K` rows from `B` on, of `N` that are left, and `k` of them are in the bins, as is what `U0` says. The next `r` have room there, even if they all go to
one bin. -/
structure Mid (W : World) (T P B N K X : Nat) (m0 : Nat → Byte) (U0 : Nat → Nat → Nat) (k r : Nat) (s : St) : Prop where
  dx : s.dx = T
  t2 : s.t2 = P
  si : s.si = X
  bx : s.bx = B + 64 * k
  ax : 0 < N → s.ax + 64 = B + 64 * N
  di : s.di + k + r = K
  C : Const s.zs.z
  bins : Bins T P (cnts s) (fun b q => U0 b q + times (fun i => m0 (B + i)) (64 * k) (byte6 b q)) s.m
  room : ∀ b, b < 4 → cnts s b + 64 * r ≤ 16384
  kept : Kept T P m0 s.m
/-- What can be read: the rows, which are at multiples of 64. -/
structure Rows (W : World) (T P B N : Nat) : Prop where
  rd : ∀ a w, B ≤ a → a + w ≤ B + 64 * N → 0 < w → Rd W a w
  al : B % 64 = 0
  scr : 0 < N → B + 64 * N ≤ T ∨ T + 65536 ≤ B
  frm : 0 < N → B + 64 * N ≤ P ∨ P + 584 ≤ B
  top : B + 64 * N < 281474976710656
variable {B N K X k r : Nat} {m0 : Nat → Byte} {U0 : Nat → Nat → Nat} {s u : St}
/-- Row `k`, as a vector. -/
def Row (B k : Nat) (m0 : Nat → Byte) (x : BitVec 512) : Prop := ∀ j, j < 64 → el 8 x j = m0 (B + 64 * k + j)
theorem Row.among {x : BitVec 512} (h : Row B k m0 x) {v : Nat} : among (BitVec.allOnes 64) x v = times (fun i => m0 (B + (64 * k + i))) 64 v :=
  cnt_congr fun j hj => by rw [ones_bit hj, Bool.true_and, h j hj, Nat.add_assoc]
theorem Mid.load (R : Rows W T P B N) (M : Mid W T P B N K X m0 U0 k r s) {a k' : Nat} (ha : a = B + 64 * k') (hk : k' < N) : Row B k' m0 (vec 64 fun i => s.m (a + i)) := fun j hj => by
  have := R.scr (by omega); have := R.frm (by omega)
  rw [el_vec hj, ite_eq_left hj, ha]; exact M.kept _ (by omega) (by omega)
/-- One more row is in the bins. -/
theorem Mid.step (I : Own W T P) (M : Mid W T P B N K X m0 U0 k (r + 1) s) {x : BitVec 512} (hx : Row B k m0 x) {c : Nat → Nat} {f : Nat → Nat → Byte} (dx : u.dx = s.dx) (t2 : u.t2 = s.t2) (si : u.si = s.si) (bx : u.bx = s.bx + 64) (ax : u.ax = s.ax) (di : u.di = s.di)
    (C : Const u.zs.z) (hc : ∀ b, b < 4 → c b ≤ 64 ∧ cnts u b = cnts s b + c b)
    (h : (∀ b, b < 4 → ∀ i, i < cnts s b → u.m (T + 16384 * b + i) = s.m (T + 16384 * b + i)) ∧ (∀ b, b < 4 → ∀ i, i < c b → u.m (T + 16384 * b + cnts s b + i) = f b i) ∧ ∀ i, ¬ (T ≤ i ∧ i < T + 65536) → u.m i = s.m i)
    (hf : ∀ b, b < 4 → ∀ q, q < 64 → times (f b) (c b) q = among (BitVec.allOnes 64) x (byte6 b q)) : Mid W T P B N K X m0 U0 (k + 1) r u := by
  have rm := M.room; have d := M.di; have b0 := M.bx
  refine ⟨dx.trans M.dx, t2.trans M.t2, si.trans M.si, by omega, by rw [ax]; exact M.ax, by omega, C, M.bins.more I (c := c) (f := f) (fun b hb => ⟨(hc b hb).2, by have := rm b hb; have := (hc b hb).1; omega⟩) h.1 h.2.1 h.2.2 (fun b hb q hq => ?_),
    fun b hb => by have := rm b hb; have := (hc b hb).1; have := (hc b hb).2; omega, fun i h1 h2 => (h.2.2 i h2).trans (M.kept i h1 h2)⟩
  rw [hf b hb q hq, hx.among, show 64 * (k + 1) = 64 * k + 64 by omega, times_add, Nat.add_assoc]

/-! ### The three loops -/
theorem absent {K : BitVec 64} {x : BitVec 512} {b q : Nat} (hq : q < 64) (h : ∀ j, j < 64 → (el 8 x j).toNat / 64 ≠ b) : among K x (byte6 b q) = 0 := cnt_none fun j hj => by
  rw [show ((el 8 x j).toNat == byte6 b q) = false from beq_eq_false_iff_ne.mpr fun e => h j hj (by rw [e]; exact (byte6_ok hq).1), Bool.and_false]
theorem no_bits {k : BitVec 64} (h : (k ||| k == 0) = true) {j : Nat} : k.getLsbD j = false := by
  have : k = 0 := by rw [BitVec.or_self] at h; exact beq_iff_eq.mp h
  rw [this]; exact BitVec.getLsbD_zero
/-- What the code goes on with, in a round, when the next rows are done. -/
abbrev Goes (W : World) (Q : St → Prop) (T P B N K X : Nat) (m0 : Nat → Byte) (U0 : Nat → Nat → Nat) (k : Nat) : Prop := ∀ u, Mid W T P B N K X m0 U0 k 0 u → Run code W Q (code .histrecheck) u
theorem row1_ok (I : Own W T P) (R : Rows W T P B N) (hK : K ≤ N) (g2 : ∀ {r k s}, 0 < r → Mid W T P B N K X m0 U0 k r s → s.r12 = r → Row B k m0 (s.zs.z 10) → Goes W Q T P B N K X m0 U0 (k + r) → Run code W Q (code .histrow2) s) :
    ∀ (r : Nat) {k : Nat} {s : St}, 0 < r → Mid W T P B N K X m0 U0 k r s → s.r12 = r → Goes W Q T P B N K X m0 U0 (k + r) → Run code W Q (code .histrow1) s := by
  intro r
  induction r with
  | zero => omega
  | succ r ih =>
  intro k s _ M r12 g
  have top := R.top; have topT := I.top; have al := R.al; have bx := M.bx; have di := M.di; have dx := M.dx; have rm := M.room 0 (by decide)
  have rm : s.cx + 64 * (r + 1) ≤ 16384 := rm
  uc
  zo ⟨R.rd _ 64 (by omega) (by omega) (by decide), by omega⟩
  have hx := M.load R (k' := k) bx (by omega)
  generalize vec 64 (fun i => s.m (s.bx + i)) = x at *
  z1; z1; zv; xj c
  · refine g2 (Nat.succ_pos r) ⟨M.dx, M.t2, M.si, M.bx, M.ax, M.di, (by cz M.C), M.bins, M.room, M.kept⟩ r12 (by dsimp only; zv; exact hx) g
  · have no : ∀ j, j < 64 → (el 8 x j).toNat / 64 = 0 := fun j hj => by
      have a := no_bits c (j := j)
      rw [cmp_bit hj, ones_bit hj, Bool.and_true, (M.C.top hj).1, AMD64.Cmp.op] at a
      have : ∀ v : BitVec 8, (v &&& 0xC0#8 != 0) = false → v.toNat / 64 = 0 := by decide
      exact this _ a
    zg y hy
    zo I.scr _ 64 (by omega) (by omega) (by decide)
    x1; x1; x1
    have M' : ∀ u : St, u.dx = s.dx → u.t2 = s.t2 → u.si = s.si → u.bx = s.bx + 64 → u.ax = s.ax → u.di = s.di → Const u.zs.z → u.cx = s.cx + 64 → u.r9 = s.r9 → u.r10 = s.r10 → u.r11 = s.r11 → u.m = put s.m (s.dx + s.cx) 64 (el 8 y) → Mid W T P B N K X m0 U0 (k + 1) r u :=
      fun u h1 h2 h3 h4 h5 h6 h7 a0 a1 a2 a3 e => by
        rw [dx] at e; have e : u.m = pushed T 0 s.cx (el 8 y) s.m := e
        refine M.step I hx (c := fun b => if b = 0 then 64 else 0) (f := fun _ => el 8 y) h1 h2 h3 h4 h5 h6 h7 (four ⟨by decide, a0⟩ ⟨by decide, a1⟩ ⟨by decide, a2⟩ ⟨by decide, a3⟩)
          ⟨four (fun i (hi : i < s.cx) => ?_) (fun i _ => ?_) (fun i _ => ?_) (fun i _ => ?_), four (fun i hi => ?_) (fun i hi => absurd hi (Nat.not_lt_zero _)) (fun i hi => absurd hi (Nat.not_lt_zero _)) (fun i hi => absurd hi (Nat.not_lt_zero _)), fun i hi => ?_⟩ fun b hb q hq => ?_
        iterate 4 rw [e, pushed_out (by omega)]
        · rw [e]; exact pushed_in hi
        · rw [e, pushed_out (by omega)]
        · by_cases h0 : b = 0
          · subst h0
            refine cnt_congr fun j hj => ?_
            rw [hy, nums_at M.C hj, ones_bit hj, Bool.true_and, ← num_is hq, no j hj]; rfl
          · rw [absent hq fun j hj => by rw [no j hj]; exact fun h => h0 h.symm]; rw [ite_eq_right h0]; rfl
    xj d
    · exact ih (k := k + 1) (by omega) (M' _ rfl rfl rfl rfl rfl rfl (by cz M.C) rfl rfl rfl rfl rfl) (by dsimp only; omega) (by rw [show k + 1 + r = k + (r + 1) by omega]; exact g)
    · obtain rfl : r = 0 := by omega
      exact .jmp (g _ (M' _ rfl rfl rfl rfl rfl rfl (by cz M.C) rfl rfl rfl rfl rfl))
/-- The larger one of two, as `CMOVA` picks it, and the smaller one. -/
theorem above {a b x y : Nat} : (if ((some (decide (a < b))).bind fun c => (some (decide (a = b))).map fun z => !(c || z)) = some true then x else y) = if b < a then x else y := by
  simp only [Option.bind_some, Option.map_some, Option.some.injEq, Bool.not_eq_true', Bool.or_eq_false_iff, decide_eq_false_iff_not]; split <;> split <;> omega
/-- One more row, in four parts. -/
theorem Mid.step4 (I : Own W T P) (M : Mid W T P B N K X m0 U0 k (r + 1) s) {x : BitVec 512} (hx : Row B k m0 x) {kk : Nat → BitVec 64} {d : Nat → BitVec 512} (hk : ∀ b, b < 4 → Picks (BitVec.allOnes 64) x b (kk b)) (dx : u.dx = s.dx) (t2 : u.t2 = s.t2) (si : u.si = s.si)
    (bx : u.bx = s.bx + 64) (ax : u.ax = s.ax) (di : u.di = s.di) (C : Const u.zs.z) (hc : ∀ b, b < 4 → cnts u b = cnts s b + AMD64.ones (kk b) 64)
    (h : (∀ b, b < 4 → ∀ i, i < cnts s b → u.m (T + 16384 * b + i) = s.m (T + 16384 * b + i)) ∧ (∀ b, b < 4 → ∀ i, i < AMD64.ones (kk b) 64 → u.m (T + 16384 * b + cnts s b + i) = el 8 (AMD64.squeeze (kk b) (d b) (nums s.zs.z x)) i) ∧ ∀ i, ¬ (T ≤ i ∧ i < T + 65536) → u.m i = s.m i) :
    Mid W T P B N K X m0 U0 (k + 1) r u :=
  M.step I hx (c := fun b => AMD64.ones (kk b) 64) (f := fun b => el 8 (AMD64.squeeze (kk b) (d b) (nums s.zs.z x))) dx t2 si bx ax di C (fun b hb => ⟨ones_max, hc b hb⟩) h fun b hb _ hq => picked M.C (hk b hb) hq
theorem two_masks {z : Fin 32 → BitVec 512} (C : Const z) {x : BitVec 512} (h : ∀ j, j < 64 → (el 8 x j).toNat < 128) :
    ∀ b, b < 4 → Picks (BitVec.allOnes 64) x b (match b with | 0 => AMD64.cmpb .testnm (BitVec.allOnes 64) x (z 3) | 1 => AMD64.cmpb .testm (BitVec.allOnes 64) x (z 3) | _ => 0) := by
  have e0 : ∀ v : BitVec 8, v.toNat < 128 → (v &&& 0x40#8 == 0) = (v.toNat / 64 == 0) := by decide
  have e1 : ∀ v : BitVec 8, v.toNat < 128 → (v &&& 0x40#8 != 0) = (v.toNat / 64 == 1) := by decide
  have z0 : ∀ b, 2 ≤ b → Picks (BitVec.allOnes 64) x b 0 := fun b hb j hj => by
    rw [show (0 : BitVec 64).getLsbD j = false from BitVec.getLsbD_zero]
    have := h j hj; rw [beq_eq_false_iff_ne.mpr (show (el 8 x j).toNat / 64 ≠ b by omega), Bool.and_false]
  have a0 : Picks (BitVec.allOnes 64) x 0 (AMD64.cmpb .testnm (BitVec.allOnes 64) x (z 3)) := fun j hj => by rw [cmp_bit hj, (C.top hj).2.1, AMD64.Cmp.op, e0 _ (h j hj), Bool.and_comm]
  have a1 : Picks (BitVec.allOnes 64) x 1 (AMD64.cmpb .testm (BitVec.allOnes 64) x (z 3)) := fun j hj => by rw [cmp_bit hj, (C.top hj).2.1, AMD64.Cmp.op, e1 _ (h j hj), Bool.and_comm]
  exact four a0 a1 (z0 2 (by decide)) (z0 3 (by decide))
/-- Where the row after this one is, or the last one if there is none. -/
theorem next_row (R : Rows W T P B N) (M : Mid W T P B N K X m0 U0 k (r + 1) s) (hK : K ≤ N) : ∃ k', (if s.ax < s.bx + 64 then s.ax else s.bx + 64) = B + 64 * k' ∧ k' < N ∧ (0 < r → k' = k + 1) := by
  have := M.bx; have := M.di; have := M.ax (by omega); have := R.top
  by_cases h : k + 1 < N
  · exact ⟨k + 1, by rw [ite_eq_right (by omega)]; omega, h, fun _ => rfl⟩
  · exact ⟨N - 1, by split <;> omega, by omega, by omega⟩
theorem row2_ok (I : Own W T P) (R : Rows W T P B N) (hK : K ≤ N) (g4 : ∀ {r k s}, 0 < r → Mid W T P B N K X m0 U0 k r s → s.r12 = r → Row B k m0 (s.zs.z 10) → Goes W Q T P B N K X m0 U0 (k + r) → Run code W Q (code .histrow4) s) :
    ∀ (r : Nat) {k : Nat} {s : St}, 0 < r → Mid W T P B N K X m0 U0 k r s → s.r12 = r → Row B k m0 (s.zs.z 10) → Goes W Q T P B N K X m0 U0 (k + r) → Run code W Q (code .histrow2) s := by
  intro r
  induction r with
  | zero => omega
  | succ r ih =>
  intro k s _ M r12 hx g
  have top := R.top; have topT := I.top; have al := R.al; have bx := M.bx; have di := M.di; have dx := M.dx
  have rm0 : s.cx + 64 * (r + 1) ≤ 16384 := M.room 0 (by decide)
  have rm1 : s.r9 + 64 * (r + 1) ≤ 16384 := M.room 1 (by decide)
  obtain ⟨k', e, k1, k2⟩ := next_row R M hK
  uc; x1; x1; x1
  simp only [holds]; rw [above, e]
  zo ⟨R.rd _ 64 (by omega) (by omega) (by decide), by omega⟩
  have hx' := M.load R (k' := k') rfl k1
  generalize vec 64 (fun i => s.m (B + 64 * k' + i)) = x' at *
  z1; z1; zv; xj c
  · exact g4 (Nat.succ_pos r) ⟨M.dx, M.t2, M.si, M.bx, M.ax, M.di, (by cz M.C), M.bins, M.room, M.kept⟩ r12 (by dsimp only; zv; exact hx) g
  · have lo : ∀ j, j < 64 → (el 8 (s.zs.z 10) j).toNat < 128 := fun j hj => by
      have a := no_bits c (j := j)
      rw [AMD64.tops, bits_bit hj] at a
      have : ∀ v : BitVec 8, v.getLsbD 7 = false → v.toNat < 128 := by decide
      exact this _ a
    have PK := two_masks M.C lo
    z1; z1; zv
    generalize hk1 : AMD64.cmpb .testm (BitVec.allOnes 64) (s.zs.z 10) (s.zs.z 3) = K1 at *
    generalize hk2 : AMD64.cmpb .testnm (BitVec.allOnes 64) (s.zs.z 10) (s.zs.z 3) = K2 at *
    have co : AMD64.ones K1 64 + AMD64.ones K2 64 = 64 := ones_not fun i hi => by
      have a : K2.getLsbD i = _ := PK 0 (by decide) i hi; have b : K1.getLsbD i = _ := PK 1 (by decide) i hi
      rw [a, b, ones_bit hi, Bool.true_and, Bool.true_and]
      have := lo i hi; rw [Bool.eq_iff_iff, Bool.not_eq_true', beq_iff_eq, beq_eq_false_iff_ne]; omega
    zg y hy; zg y1 hy1; zg y2 hy2
    zo I.scr _ 64 (by omega) (by omega) (by decide)
    zg y3 hy3
    zo I.scr _ 64 (by omega) (by omega) (by decide)
    z1; z1; zv
    rw [BitVec.ofNat_toNat, BitVec.setWidth_eq]
    have o1 := ones_max (k := K1) (j := 64)
    have o2 := ones_max (k := K2) (j := 64)
    have M' : ∀ u : St, u.dx = s.dx → u.t2 = s.t2 → u.si = s.si → u.bx = s.bx + 64 → u.ax = s.ax → u.di = s.di → Const u.zs.z → u.cx = s.cx + AMD64.ones K2 64 → u.r9 = s.r9 + AMD64.ones K1 64 → u.r10 = s.r10 → u.r11 = s.r11 →
        u.m = put (put s.m (s.dx + s.cx) 64 (el 8 y2)) (s.dx + s.r9 + 16384) 64 (el 8 y3) → Mid W T P B N K X m0 U0 (k + 1) r u := fun u h1 h2 h3 h4 h5 h6 h7 a0 a1 a2 a3 e => by
      rw [dx, show T + s.r9 + 16384 = T + 16384 * 1 + s.r9 by omega, hy2, hy3, hy1, hy] at e
      have e : u.m = pushed T 1 s.r9 _ (pushed T 0 s.cx _ s.m) := e
      have z0 : AMD64.ones 0 64 = 0 := by decide
      have zr : ∀ {i : Nat}, ¬ i < AMD64.ones 0 64 := fun {i} h => by rw [z0] at h; omega
      refine M.step4 I hx PK (d := fun _ => nums s.zs.z (s.zs.z 10)) h1 h2 h3 h4 h5 h6 h7 (four a0 a1 (a2.trans (show s.r10 = s.r10 + AMD64.ones 0 64 by rw [z0]; rfl)) (a3.trans (show s.r11 = s.r11 + AMD64.ones 0 64 by rw [z0]; rfl)))
        ⟨four (fun i (hi : i < s.cx) => ?_) (fun i (hi : i < s.r9) => ?_) (fun i _ => ?_) (fun i _ => ?_), four (fun i (hi : i < AMD64.ones K2 64) => ?_) (fun i (hi : i < AMD64.ones K1 64) => ?_) (fun i hi => absurd hi zr) (fun i hi => absurd hi zr), fun i hi => ?_⟩
      iterate 4 rw [e, pushed_out (by omega), pushed_out (by omega)]
      · rw [e, pushed_out (by show ¬ (_ ≤ T + 16384 * 0 + s.cx + i ∧ _); omega)]; exact pushed_in (by omega)
      · rw [e]; exact pushed_in (by omega)
      · rw [e, pushed_out (by omega), pushed_out (by omega)]
    x1; x1; x1
    zg y5 hy5
    x1; x1; xj d
    · exact ih (k := k + 1) (by omega) (M' _ rfl rfl rfl rfl rfl rfl (by cz M.C) (by dsimp only; omega) rfl rfl rfl rfl) (by dsimp only; omega) (by dsimp only; zv; rw [hy5, ← k2 (by omega)]; exact hx') (by rw [show k + 1 + r = k + (r + 1) by omega]; exact g)
    · obtain rfl : r = 0 := by omega
      exact .jmp (g _ (M' _ rfl rfl rfl rfl rfl rfl (by cz M.C) (by dsimp only; omega) rfl rfl rfl rfl))
theorem row4_ok (I : Own W T P) (R : Rows W T P B N) (hK : K ≤ N) :
    ∀ (r : Nat) {k : Nat} {s : St}, 0 < r → Mid W T P B N K X m0 U0 k r s → s.r12 = r → Row B k m0 (s.zs.z 10) → Goes W Q T P B N K X m0 U0 (k + r) → Run code W Q (code .histrow4) s := by
  intro r
  induction r with
  | zero => omega
  | succ r ih =>
  intro k s _ M r12 hx g
  have top := R.top; have topT := I.top; have al := R.al; have bx := M.bx; have di := M.di; have dx := M.dx
  have rm0 : s.cx + 64 * (r + 1) ≤ 16384 := M.room 0 (by decide)
  have rm1 : s.r9 + 64 * (r + 1) ≤ 16384 := M.room 1 (by decide)
  have rm2 : s.r10 + 64 * (r + 1) ≤ 16384 := M.room 2 (by decide)
  have rm3 : s.r11 + 64 * (r + 1) ≤ 16384 := M.room 3 (by decide)
  obtain ⟨k', e, k1, k2⟩ := next_row R M hK
  uc; x1; x1; x1
  simp only [holds]; rw [above, e]
  zo ⟨R.rd _ 64 (by omega) (by omega) (by decide), by omega⟩
  have hx' := M.load R (k' := k') rfl k1
  generalize vec 64 (fun i => s.m (B + 64 * k' + i)) = x' at *
  zg t ht
  z1; z1; z1; z1; zv
  obtain ⟨p1, p2, p3, p4⟩ := masks4 M.C (K := BitVec.allOnes 64) (fun j hj h => by rw [ones_bit hj] at h; cases h) ht
  generalize AMD64.cmpb .testnm (BitVec.allOnes 64) t t = K1 at *
  generalize AMD64.cmpb .eq (BitVec.allOnes 64) t (s.zs.z 3) = K2 at *
  generalize AMD64.cmpb .eq (BitVec.allOnes 64) t (s.zs.z 4) = K3 at *
  generalize AMD64.cmpb .eq (BitVec.allOnes 64) t (s.zs.z 2) = K4 at *
  have PK : ∀ b, b < 4 → Picks (BitVec.allOnes 64) (s.zs.z 10) b (match b with | 0 => K1 | 1 => K2 | 2 => K3 | _ => K4) := four p1 p2 p3 p4
  have o1 := ones_max (k := K1) (j := 64); have o2 := ones_max (k := K2) (j := 64); have o3 := ones_max (k := K3) (j := 64); have o4 := ones_max (k := K4) (j := 64)
  zg y hy
  zg a1 ha1; zg b1 hb1
  zo I.scr _ 64 (by omega) (by omega) (by decide)
  z1; z1; zv; rw [BitVec.ofNat_toNat, BitVec.setWidth_eq]; x1
  zg a2 ha2; zg b2 hb2
  zo I.scr _ 64 (by omega) (by omega) (by decide)
  z1; z1; zv; rw [BitVec.ofNat_toNat, BitVec.setWidth_eq]; x1
  zg a3 ha3; zg b3 hb3
  zo I.scr _ 64 (by omega) (by omega) (by decide)
  z1; z1; zv; rw [BitVec.ofNat_toNat, BitVec.setWidth_eq]; x1
  zg a4 ha4; zg b4 hb4
  zo I.scr _ 64 (by omega) (by omega) (by decide)
  z1; z1; zv; rw [BitVec.ofNat_toNat, BitVec.setWidth_eq]; x1
  have M' : ∀ u : St, u.dx = s.dx → u.t2 = s.t2 → u.si = s.si → u.bx = s.bx + 64 → u.ax = s.ax → u.di = s.di → Const u.zs.z → u.cx = s.cx + AMD64.ones K1 64 → u.r9 = s.r9 + AMD64.ones K2 64 → u.r10 = s.r10 + AMD64.ones K3 64 → u.r11 = s.r11 + AMD64.ones K4 64 →
      u.m = put (put (put (put s.m (s.dx + s.cx) 64 (el 8 b1)) (s.dx + s.r9 + 16384) 64 (el 8 b2)) (s.dx + s.r10 + 32768) 64 (el 8 b3)) (s.dx + s.r11 + 49152) 64 (el 8 b4) → Mid W T P B N K X m0 U0 (k + 1) r u := fun u h1 h2 h3 h4 h5 h6 h7 a0 a1' a2' a3' e => by
    rw [dx, show T + s.r9 + 16384 = T + 16384 * 1 + s.r9 by omega, show T + s.r10 + 32768 = T + 16384 * 2 + s.r10 by omega, show T + s.r11 + 49152 = T + 16384 * 3 + s.r11 by omega, hb1, hb2, hb3, hb4, ha1, ha2, ha3, ha4, hy] at e
    have H := pushed4 (T := T) (m := s.m) (m' := u.m) (n := cnts s) (f := fun b => el 8 (AMD64.squeeze (match b with | 0 => K1 | 1 => K2 | 2 => K3 | _ => K4) (nums s.zs.z (s.zs.z 10)) (nums s.zs.z (s.zs.z 10)))) (fun b hb => by have := M.room b hb; omega) e
    exact M.step4 I hx PK (d := fun _ => nums s.zs.z (s.zs.z 10)) h1 h2 h3 h4 h5 h6 h7 (four a0 a1' a2' a3') ⟨H.1, fun b hb i hi => H.2.1 b hb i (Nat.lt_of_lt_of_le hi ones_max), H.2.2⟩
  zg y5 hy5
  x1; x1; xj d
  · exact ih (k := k + 1) (by omega) (M' _ rfl rfl rfl rfl rfl rfl (by cz M.C) rfl rfl rfl rfl rfl) (by dsimp only; omega) (by dsimp only; zv; rw [hy5, ← k2 (by omega)]; exact hx') (by rw [show k + 1 + r = k + (r + 1) by omega]; exact g)
  · obtain rfl : r = 0 := by omega
    exact .jmp (g _ (M' _ rfl rfl rfl rfl rfl rfl (by cz M.C) rfl rfl rfl rfl rfl))
end Minlz.Huffman.AVX512.Hist
