import Minlz.Simd.Env
import Minlz.Spec.SimdDict
/-! The loops for SIMD blocks with a phrase book, for both architectures: what they are given, and what an operation does to memory. -/
namespace Minlz.Simd.Ent
open Minlz.Asm

/-- The phrase book in memory. The number of 4 bytes at `dir + 4 * e` has, in its low 3 bytes, where in `book` the entry `e` begins, and in its top
byte how long it is. There are 64 bytes to read at each. -/
structure Lib (W : World) (m0 : Nat → Byte) (b : Book) (book dir : Nat) : Prop where
  ptr : ∀ e, e < 65535 → W.ro (dir + 4 * e) 4
  len : ∀ e, e < 65535 → (b e).length = le m0 (dir + 4 * e) 4 / 16777216 ∧ (b e).length ≤ 64
  ro : ∀ e a w, e < 65535 → book + le m0 (dir + 4 * e) 4 % 16777216 ≤ a → a + w ≤ book + le m0 (dir + 4 * e) 4 % 16777216 + 64 → W.ro a w
  byte : ∀ e j, e < 65535 → j < (b e).length → m0 (book + le m0 (dir + 4 * e) 4 % 16777216 + j) = (b e).getD j 0

variable {W : World} {b : Book} {c : Chunk} {t k n N : Nat} {p : Pos} {m m1 m2 : Nat → Byte}

/-! ### Positions -/
theorem num_lt (h : t ≤ 199) : num c t p < 65535 := by
  have h1 := bits_lt c.raw p.bit (numBits t)
  have h2 : 2 ^ numBits t ≤ 2 ^ 15 := Nat.pow_le_pow_right (by decide) (by unfold numBits; omega)
  unfold num; omega
/-- For a token that is not for an entry, all is as in a block without a phrase book. -/
theorem Good.plain (g : Good c k p) (h : (c.tok k).toNat < 136) : Simd.Good c k p := ⟨by omega, g.ll, g.sym h⟩
theorem adv_plain (h : t < 136) : adv b c t p = Simd.adv c t p := by unfold adv; rw [ite_eq_left h]
theorem adv_le (b : Book) (c : Chunk) (t : Nat) (p : Pos) : Le p (adv b c t p) := by
  unfold adv; split
  · exact Simd.adv_le ..
  · exact ⟨Nat.le_add_right .., Nat.le_refl _, litLen_le .., Nat.le_add_right .., Nat.le_add_right .., by dsimp only; omega⟩
/-- The literals and the offset are read before what follows. -/
theorem litd_le (b : Book) (c : Chunk) (t : Nat) (p : Pos) : Le (litd c t p) (adv b c t p) := by
  unfold adv; split
  · exact ⟨Nat.le_refl _, (Simd.adv_le c t p).sym, length_le .., (Simd.adv_le c t p).bit, Nat.le_refl _, by simp only [Simd.adv]; omega⟩
  · exact ⟨Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_add_right .., Nat.le_refl _, by dsimp only; omega⟩
theorem _root_.Minlz.Simd.Le.trans {p q r : Pos} (a : Le p q) (b : Le q r) : Le p r :=
  ⟨Nat.le_trans a.ll b.ll, Nat.le_trans a.sym b.sym, Nat.le_trans a.esc b.esc, Nat.le_trans a.bit b.bit, Nat.le_trans a.lit b.lit, Nat.le_trans a.len b.len⟩
theorem go_le (b : Book) (c : Chunk) (k n : Nat) (p : Pos) : Le p (go b c k n p) := by
  induction n generalizing k p with
  | zero => exact ⟨Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _⟩
  | succ n ih => exact (adv_le ..).trans (ih (k + 1) _)
theorem go_add (b : Book) (c : Chunk) (k a n : Nat) (p : Pos) : go b c k (a + n) p = go b c (k + a) n (go b c k a p) := by
  induction a generalizing k p with
  | zero => simp [go]
  | succ a ih => rw [Nat.add_right_comm, go, ih, go]; congr 1; omega
theorem go_snoc (b : Book) (c : Chunk) (n : Nat) (p : Pos) : go b c 0 (n + 1) p = adv b c (c.tok n).toNat (go b c 0 n p) := by
  rw [go_add]; simp [go]
theorem upto_le (b : Book) (c : Chunk) (p : Pos) (h : k ≤ n) : Le (go b c 0 k p) (go b c 0 n p) := by
  obtain ⟨d, rfl⟩ := Nat.exists_eq_add_of_le h
  rw [go_add]; exact go_le ..
theorem run_snoc (b : Book) (c : Chunk) (k n : Nat) (p : Pos) (out : Bytes) :
    run b c k (n + 1) p out = (run b c k n p out).bind (step b c (c.tok (k + n)).toNat (go b c k n p)) := by
  induction n generalizing k p out with
  | zero => simp [run, go]
  | succ n ih =>
    rw [run]
    conv => rhs; rw [run, Option.bind_assoc]
    congr 1; funext o
    rw [ih, go, show k + 1 + n = k + (n + 1) by omega]

/-! ### Operations -/
/-- `m'` is `m` after the operation `t`. -/
structure Opd (W : World) (b : Book) (c : Chunk) (t : Nat) (p : Pos) (m m' : Nat → Byte) : Prop where
  out : ∀ out, Out W m p.len out → match step b c t p out with
    | some o => Out W m' (adv b c t p).len o ∧ bad W m' = bad W m
    | none => bad W m' = 1
  keep : bad W m = 1 → bad W m' = 1
theorem Opd.plain (h : t < 136) (o : Simd.Opd W c t p m m1) : Opd W b c t p m m1 := by
  refine ⟨fun out x => ?_, o.keep⟩
  have := o.out out x
  rw [step, ite_eq_left h, adv_plain h]; exact this
/-- The literals are in `m1`, and after them the entry in `m2`. -/
theorem Opd.entry (h : ¬ t < 136) (L : Litd W c p (litLen c t p).1 m m1) (e1 : bad W m1 = bad W m) (e2 : bad W m2 = bad W m1)
    (old : ∀ i, i < p.len + (litLen c t p).1 → m2 (W.lo + i) = m1 (W.lo + i))
    (new : ∀ j, j < (b (num c t p)).length → m2 (W.lo + (p.len + (litLen c t p).1) + j) = (b (num c t p)).getD j 0) : Opd W b c t p m m2 := by
  refine ⟨fun out x => ?_, fun x => e2.trans (e1.trans x)⟩
  have o := L.output rfl x
  rw [step, ite_eq_right h, adv, ite_eq_right h]
  refine ⟨⟨by rw [List.length_append, o.len], fun i hi => ?_⟩, e2.trans e1⟩
  dsimp only at hi
  rw [getD_app, o.len]; split
  · next q => rw [old i q]; exact o.bytes i q
  · next q => rw [← new _ (by omega)]; congr 1; omega

/-- What the first `n` operations do to memory. -/
structure Opds (W : World) (b : Book) (c : Chunk) (n : Nat) (p : Pos) (m m' : Nat → Byte) : Prop where
  out : ∀ out, Out W m p.len out → match run b c 0 n p out with
    | some o => Out W m' (go b c 0 n p).len o ∧ bad W m' = bad W m
    | none => bad W m' = 1
/-- Bytes after the output do not matter. -/
theorem Opds.same (a : Opds W b c n p m m1) (st : bad W m2 = bad W m1) (h : ∀ i, i < (go b c 0 n p).len → m2 (W.lo + i) = m1 (W.lo + i)) : Opds W b c n p m m2 := by
  refine ⟨fun out x => ?_⟩
  have := a.out out x
  split at this
  · exact ⟨⟨this.1.len, fun i hi => (h i hi).trans (this.1.bytes i hi)⟩, st.trans this.2⟩
  · exact st.trans this
theorem Opds.nil : Opds W b c 0 p m m := ⟨fun _ h => ⟨h, rfl⟩⟩
theorem Opds.snoc (a : Opds W b c n p m m1) (o : Opd W b c (c.tok n).toNat (go b c 0 n p) m1 m2) : Opds W b c (n + 1) p m m2 := by
  refine ⟨fun out h => ?_⟩
  have x := a.out out h
  rw [run_snoc, go_snoc, Nat.zero_add]
  cases e : run b c 0 n p out with
  | none => rw [e] at x; exact o.keep x
  | some q =>
    rw [e] at x
    have y := o.out q x.1
    simp only [Option.bind_some]
    cases e' : step b c (c.tok n).toNat (go b c 0 n p) q with
    | none => rw [e'] at y; exact y
    | some q' => rw [e'] at y; exact ⟨y.1, y.2.trans x.2⟩

/-- What holds when a loop returns, which says that it ran `k` of `n` operations: `Stops`, and `st` has where it stopped, unless it reports an error. -/
structure Final (W : World) (b : Book) (c : Chunk) (n top k : Nat) (p : Pos) (m m' : Nat → Byte) : Prop where
  kept : Kept W m m'
  le : k ≤ n
  room : bad W m' = 1 ∨ W.lo + (go b c 0 k p).len ≤ W.hi
  out : ∀ out, Out W m p.len out → (bad W m' = bad W m ∧ Asm.le m' W.tlo 8 = (go b c 0 k p).len ∧ Asm.le m' (W.tlo + 8) 8 = (go b c 0 k p).lit ∧ Asm.le m' (W.tlo + 16) 8 = (go b c 0 k p).last ∧
      ∃ o, run b c 0 k p out = some o ∧ Out W m' (go b c 0 k p).len o) ∨
    (bad W m' = 1 ∧ ∃ j, j ≤ n ∧ (run b c 0 j p out = none ∨ (j < n ∧ top < (go b c 0 (j + 1) p).len)))
/-- What the last instructions store, `p'` being where the loop stopped. -/
theorem Opds.fin {p' : Pos} (o : Opds W b c k p m m1) (hp : p' = go b c 0 k p) (hk : k ≤ n) (st : W.thi = W.tlo + 32) (ap : W.hi ≤ W.tlo ∨ W.thi ≤ W.lo) (room : W.lo + p'.len ≤ W.hi)
    (big : p'.len < W64 ∧ p'.lit < W64 ∧ p'.last < W64) (K : Kept W m m1) {top : Nat}
    (hm : m2 = put (put (put m1 W.tlo 8 (byteOf p'.len)) (W.tlo + 8) 8 (byteOf p'.lit)) (W.tlo + 16) 8 (byteOf p'.last)) : Final W b c n top k p m m2 := by
  subst hp
  have same : ∀ i, ¬ (W.tlo ≤ i ∧ i < W.tlo + 24) → m2 i = m1 i := fun i hi => by
    rw [hm]; simp only [put]; rw [ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_right (by omega)]
  have wr : ∀ x : Nat, x < W64 → x % 256 ^ 8 = x := fun x h => Nat.mod_eq_of_lt h
  have o2 := o.same (m2 := m2) (le_congr fun j hj => same _ (by omega)) fun i hi => same _ (by omega)
  refine ⟨fun a x y => (same a (by omega)).trans (K a x y), hk, .inr room, fun out h => ?_⟩
  have := o2.out out h
  split at this
  · next e =>
    refine .inl ⟨this.2, ?_, ?_, ?_, _, e, this.1⟩
    · rw [← wr _ big.1, hm]
      exact le_of fun j hj => by simp only [put]; rw [ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_left (by omega), Nat.add_sub_cancel_left]
    · rw [← wr _ big.2.1, hm]
      exact le_of fun j hj => by simp only [put]; rw [ite_eq_right (by omega), ite_eq_left (by omega), Nat.add_sub_cancel_left]
    · rw [← wr _ big.2.2, hm]; exact le_put
  · next e => exact .inr ⟨this, k, hk, .inl e⟩
/-- It reports an error because operation `j` ends after `top`. -/
theorem Final.past {top j : Nat} (K : Kept W m m2) (hk : k ≤ n) (hj : j < n) (e : bad W m2 = 1) (h : top < (go b c 0 (j + 1) p).len) : Final W b c n top k p m m2 :=
  ⟨K, hk, .inl e, fun _ _ => .inr ⟨e, j, by omega, .inr ⟨hj, h⟩⟩⟩

/-! ### What the loops are given -/
/-- Where the operations may end that end at `F`, by the room in `dst`. -/
def cap (W : World) (F : Pos) : Pos := { F with len := W.hi - W.lo - 64 }
theorem Le.cap {p F : Pos} (h : Le p F) (l : p.len + 64 ≤ W.hi - W.lo) : Le p (cap W F) := ⟨h.ll, h.sym, h.esc, h.bit, h.lit, by show p.len ≤ W.hi - W.lo - 64; omega⟩
/-- `N` operations from `p0` on. There is room for the output up to `top`, or for all that the operations output and 64 bytes more. Positions count from the start of a
content of `cl` bytes that is not in `dst`. -/
structure Given (W : World) (A : Adrs) (N top : Nat) (m0 : Nat → Byte) (b : Book) (c : Chunk) (p0 : Pos) (bk dir : Nat) (cl : Nat := 0) : Prop where
  env : Env W A N (cap W (go b c 0 N p0))
  has : A.Has m0 c
  good : ∀ i, i < N → Good c i (go b c 0 i p0)
  first : 0 < p0.len ∧ (c.flat = true → 32 ≤ p0.len)
  last : p0.last < W64 ∧ 0 < p0.last
  lib : ∀ i, i < N → ¬ (c.tok i).toNat < 136 → Lib W m0 b bk dir
  room : top ≤ W.hi - W.lo + cl ∨ (go b c 0 N p0).len + 64 ≤ W.hi - W.lo + cl
  top : top < 4611686018427387905
  start : cl ≤ p0.len ∧ p0.len ≤ W.hi - W.lo + cl
section
variable {A : Adrs} {top bk dir cl : Nat} {m0 : Nat → Byte} {p0 : Pos}
theorem Given.fits (G : Given W A N top m0 b c p0 bk dir cl) {x : Nat} (h : x ≤ top) (h' : x ≤ (go b c 0 N p0).len + 64) : x ≤ W.hi - W.lo + cl := by
  rcases G.room with r | r <;> omega
theorem Given.after (G : Given W A N top m0 b c p0 bk dir cl) (k : Nat) : cl ≤ (go b c 0 k p0).len := Nat.le_trans G.start.1 (go_le b c 0 k p0).len
theorem Given.pos (G : Given W A N top m0 b c p0 bk dir cl) (k : Nat) : 0 < (go b c 0 k p0).len ∧ (c.flat = true → 32 ≤ (go b c 0 k p0).len) := by
  have := (go_le b c 0 k p0).len
  exact ⟨by have := G.first.1; omega, fun h => by have := G.first.2 h; omega⟩
theorem Given.next (G : Given W A N top m0 b c p0 bk dir cl) (hk : k < N) : Le (adv b c (c.tok k).toNat (go b c 0 k p0)) (go b c 0 N p0) := by
  rw [← go_snoc]; exact upto_le b c p0 hk
theorem Given.cur (G : Given W A N top m0 b c p0 bk dir cl) (hk : k < N) (h : (c.tok k).toNat < 136) :
    Cur c N (Simd.adv c (c.tok k).toNat (go b c 0 k p0)) k (go b c 0 k p0) :=
  ⟨hk, (G.good k hk).plain h, ⟨Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _⟩, fun z => by have := (G.pos k).1; omega⟩
theorem Given.lasts (G : Given W A N top m0 b c p0 bk dir cl) (hk : k ≤ N) : (go b c 0 k p0).last < W64 ∧ 0 < (go b c 0 k p0).last := by
  induction k with
  | zero => exact G.last
  | succ k ih =>
    have ih := ih (by omega)
    rw [go_snoc]
    by_cases h : (c.tok k).toNat < 136
    · rw [adv_plain h]; exact offset_lt (G.cur (by omega) h) ih
    · unfold adv; rw [ite_eq_right h]; exact ih
end
end Minlz.Simd.Ent
