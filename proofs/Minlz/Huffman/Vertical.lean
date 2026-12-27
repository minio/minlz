import Minlz.Huffman.Merging
import Minlz.Huffman.Unpack
/-! The Huffman decoder: vertical flat codes in memory, whichever CPU reads them. -/
namespace Minlz.Huffman
open Minlz.Asm
variable {W : World} {A : Adrs} {P : Prog} {ops : List Op} {m0 m : Nat → Byte} {o : Op} {w b di : Nat} {v : Nat → Byte}

/-- All values of the blocks before `b`, and of block `b` those in the first `di` lanes, are in memory. -/
def Filled (A : Adrs) (o : Op) (w b di : Nat) (v m m' : Nat → Byte) : Prop :=
  (∀ j, j < o.k → (j < 8 * w * b ∨ j < 8 * w * b + 8 * w ∧ j % w < di) → m' (o.at A + j) = v j) ∧ ∀ i, i < o.at A ∨ o.at A + o.k ≤ i → m' i = m i
/-- What all vertical steps have in common. `K` is the number of blocks. -/
structure Flat (W : World) (A : Adrs) (P : Prog) (ops : List Op) (m0 m : Nat → Byte) (o : Op) (w K : Nat) : Prop where
  E : Env W A P ops m0
  kp : Kept W m0 m
  fits : o.Fits P
  hw : w = 16 ∨ w = 64
  k : o.k = 8 * w * K
  lt : o.k < 4294967296
  d : o.d < 8
  bm : o.bm + o.k * o.d / 8 ≤ P.blockLen
theorem Filled.next {m' : Nat → Byte} (hw : w = 16 ∨ w = 64) (F : Filled A o w b w v m m') : Filled A o w (b + 1) 0 v m m' :=
  ⟨fun j hj c => F.1 j hj (by rcases hw with rfl | rfl <;> omega), F.2⟩
theorem Filled.all {m' : Nat → Byte} (F : Filled A o w b 0 v m m') (h : o.k ≤ 8 * w * b) : m' = put m (o.at A) o.k v := by
  funext i
  by_cases c : i < o.at A ∨ o.at A + o.k ≤ i
  · rw [put_out c, F.2 i c]
  · rw [put, ite_eq_left (by omega), ← F.1 (i - o.at A) (by omega) (.inl (by omega)), show o.at A + (i - o.at A) = i by omega]
theorem Flat.kept {K : Nat} {m' : Nat → Byte} (H : Flat W A P ops m0 m o w K) (F : ∀ i, i < o.at A ∨ o.at A + o.k ≤ i → m' i = m i) : Kept W m0 m' := fun i h1 h2 => by
  rw [F i (by rcases H.E.out H.fits with h | h <;> omega)]; exact H.kp i h1 h2
/-- A block's rows are inside the step's region. -/
theorem Flat.region {K : Nat} (H : Flat W A P ops m0 m o w K) (h : b < K) : 8 * w * b + 8 * w ≤ o.k ∧ b * (w * o.d) + w * o.d ≤ o.k * o.d / 8 := by
  have hk := H.k
  have room : 8 * w * b + 8 * w ≤ o.k := by rcases H.hw with rfl | rfl <;> omega
  refine ⟨room, ?_⟩
  rw [← Nat.succ_mul, Nat.le_div_iff_mul_le (by decide)]
  refine Nat.le_trans (Nat.le_of_eq ?_) (Nat.mul_le_mul_right o.d room)
  simp only [Nat.succ_eq_add_one, Nat.add_mul, Nat.one_mul]
  congr 1 <;> ac_rfl
/-- One row of a block can be read. -/
theorem Flat.rd {K : Nat} {m' : Nat → Byte} (H : Flat W A P ops m0 m o w K) (hb : b < K) (S : Kept W m0 m') {a r z : Nat} (hr : r < o.d) (ha : a = A.blk + o.bm + b * (w * o.d) + r * w + di) (hz : di + z ≤ w) (z0 : 0 < z) :
    W.ro a z ∧ (∀ j, j < z → m' (a + j) = row (o.region P) w o.d b (di + j) r) ∧ a + z < 281474976710656 := by
  have rg := (H.region hb).2; have bt := H.E.top; have bm := H.bm
  have rw' : r * w + w ≤ w * o.d := by rw [← Nat.succ_mul, Nat.mul_comm]; exact Nat.mul_le_mul_left w hr
  have ro := H.E.blk a z (by omega) (by omega)
  refine ⟨ro, fun j hj => ?_, by omega⟩
  rw [H.E.byte S ro hj, row, Op.region, H.E.block, ha]
  congr 1; omega
/-- The value of code `j`. -/
def vals (P : Prog) (o : Op) (w : Nat) (T : Nat → Byte) (j : Nat) : Byte := T (Huffman.code (o.region P) (vert w o.d j) o.d)
theorem code_lt {f : Nat → Byte} {p : Nat → Nat} : ∀ {d : Nat}, code f p d < 2 ^ d
  | 0 => by simp [code]
  | d + 1 => by
    have := code_lt (f := f) (p := p) (d := d); have b := bit_lt (f := f) (i := p d)
    have : bit f (p d) * 2 ^ d ≤ 1 * 2 ^ d := Nat.mul_le_mul_right _ (by omega)
    rw [code, Nat.pow_succ]; omega
/-- The table of the values, from the step's first one on. -/
abbrev tabOf (A : Adrs) (o : Op) (m0 : Nat → Byte) (c : Nat) : Byte := m0 (A.rank + o.p + c)
/-- Its values are those of the specification. -/
theorem value_eq (E : Env W A P ops m0) (h : o.table P) {c : Nat} (hc : c < 2 ^ o.d) : tabOf A o m0 c = o.value P c := by
  obtain ⟨h1, h2⟩ := h
  obtain ⟨t, ht⟩ := Option.isSome_iff_exists.mp h1
  simp only [Op.value, ht, tabOf]; rw [(E.some t ht).2 _ (by omega), Nat.add_assoc]
end Minlz.Huffman
