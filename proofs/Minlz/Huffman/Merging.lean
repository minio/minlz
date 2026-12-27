import Minlz.Huffman.Steps
/-! The Huffman decoder: what a merge reads and writes, whichever CPU runs it. -/
namespace Minlz.Huffman
open Minlz.Asm
variable {W : World} {A : Adrs} {P : Prog} {ops : List Op} {k : Nat} {m0 m : Nat → Byte} {o : Op}

/-- 16 values: the next ones of the right child, which are in `x4`, and those of the left one, which are in the register `l`. -/
def two (R L : Nat → Byte) (w j : Nat) : Byte := if w / 2 ^ j % 2 = 1 then R (pop j w) else L (j - pop j w)
/-- A step that merges, whose numbers passed the tests at its beginning. -/
structure Merge (W : World) (A : Adrs) (P : Prog) (ops : List Op) (m0 m : Nat → Byte) (o : Op) : Prop where
  E : Env W A P ops m0
  K : Kept W m0 m
  fits : o.Fits P
  kd : o.kind = 0 ∨ o.kind = 1
  map : o.bm + (o.k + 7) / 8 ≤ P.blockLen
  r : o.r + o.k ≤ P.room
  l : o.kind = 0 → o.l + o.k ≤ P.room
  lt : o.k < 4294967296
/-- What a step with one of two values for each bit reads and writes. -/
structure Both (W : World) (A : Adrs) (P : Prog) (ops : List Op) (m0 m : Nat → Byte) (o : Op) (v : Nat → Byte) : Prop where
  E : Env W A P ops m0
  K : Kept W m0 m
  fits : o.Fits P
  M : Map W (A.blk + o.bm) o.k m0 (o.region P)
  v : ∀ j, v j = if bit (o.region P) j = 1 then BitVec.ofNat 8 o.q else BitVec.ofNat 8 o.p
  lt : o.k < 4294967296
/-- Where the next values of the children are, after `c` values of the step. -/
abbrev rt (A : Adrs) (P : Prog) (o : Op) (c : Nat) : Nat := A.arena + o.r + ones (o.region P) c
abbrev lf (A : Adrs) (P : Prog) (o : Op) (c : Nat) : Nat := A.arena + o.l + (c - ones (o.region P) c)
/-- The first `c` values are in memory. They are right if the children were out of the way. -/
def Stored (A : Adrs) (P : Prog) (m : Nat → Byte) (o : Op) (c : Nat) (m' : Nat → Byte) : Prop :=
  ∃ v, (o.Clear P → ∀ j, j < c → v j = o.val P (inner A m) j) ∧ m' = put m (o.at A) c v
theorem Stored.zero : Stored A P m o 0 m := ⟨fun _ => 0, fun _ j h => by omega, put_nil.symm⟩
theorem Stored.more {c n : Nat} {m' g : Nat → Byte} (S : Stored A P m o c m')
    (h : ∀ v, m' = put m (o.at A) c v → o.Clear P → ∀ x, x < n → g x = o.val P (inner A m) (c + x)) : Stored A P m o (c + n) (put m' (o.at A + c) n g) := by
  obtain ⟨v, hv, e⟩ := S
  refine ⟨fun j => if j < c then v j else g (j - c), fun C j hj => ?_, ?_⟩
  · dsimp only; split
    · exact hv C j ‹_›
    · rw [h v e C _ (by omega), show c + (j - c) = j by omega]
  · rw [e, put_vals (v := v) (v' := fun j => if j < c then v j else g (j - c)) fun x hx => (ite_eq_left hx).symm]
    exact put_app fun x _ => by rw [ite_eq_right (by omega), Nat.add_sub_cancel_left]

variable {c : Nat}
theorem Merge.kept (H : Merge W A P ops m0 m o) {m' : Nat → Byte} (S : Stored A P m o c m') (hc : c ≤ o.k) : Kept W m0 m' := by
  obtain ⟨v, -, rfl⟩ := S; exact (H.E.out H.fits).kept H.K hc
theorem Merge.mapE (H : Merge W A P ops m0 m o) : Map W (A.blk + o.bm) o.k m0 (o.region P) := Env.map H.E H.map
/-- Up to 128 bytes at a child's next value can be read, as the last 128 bytes of the scratch buffer are spare. -/
theorem Merge.rdR (H : Merge W A P ops m0 m o) (h : c < o.k) {w : Nat} (hw : w ≤ 128 := by decide) : Rd W (rt A P o c) w ∧ rt A P o c + w < 281474976710656 := by
  have := H.r; have := H.E.arena; have := H.E.top; have := ones_le (f := o.region P) (n := c)
  unfold Prog.room at *; unfold rt; exact ⟨.inl (.inr (.inl (by omega))), by omega⟩
theorem Merge.rdL (H : Merge W A P ops m0 m o) (k0 : o.kind = 0) (h : c < o.k) {w : Nat} (hw : w ≤ 128 := by decide) : Rd W (lf A P o c) w ∧ lf A P o c + w < 281474976710656 := by
  have := H.l k0; have := H.E.arena; have := H.E.top; have := ones_le (f := o.region P) (n := c)
  unfold Prog.room at *; unfold lf; exact ⟨.inl (.inr (.inl (by omega))), by omega⟩
/-- A child's value that is still to come was not overwritten. -/
theorem Merge.right (H : Merge W A P ops m0 m o) (C : o.Clear P) {x : Nat} (h : c ≤ x) (hx : x < o.k) (b : bit (o.region P) x = 1) {v : Nat → Byte} :
    put m (o.at A) c v (A.arena + o.r + ones (o.region P) x) = inner A m (o.r + ones (o.region P) x) := by
  have a := H.E.apart; have r := H.r; have ar := H.E.arena; have out := H.E.out H.fits; have f := H.fits; have ds := H.E.dst; have kd := H.kd
  have s : ones (o.region P) (x + 1) = ones (o.region P) x + 1 := by rw [ones, b]
  have q := ones_mono (f := o.region P) (a := x + 1) (b := o.k - (x + 1)); have l := ones_le (f := o.region P) (n := x)
  rw [show x + 1 + (o.k - (x + 1)) = o.k by omega] at q
  rw [put_out ?_, inner, Nat.add_assoc]
  unfold Op.Clear Huffman.Clear at C; unfold Op.Fits Prog.room at f; unfold Op.at; unfold Prog.room at r; dsimp only at C
  by_cases d : o.flags % 2 = 1
  · rw [ite_eq_left d] at f ⊢; omega
  · rw [ite_eq_right d] at f ⊢; replace C := C (by omega)
    rcases kd with kd | kd
    · have := (C.1 kd).2; omega
    · have := C.2 kd; omega
theorem Merge.left (H : Merge W A P ops m0 m o) (C : o.Clear P) (k0 : o.kind = 0) {x : Nat} (h : c ≤ x) (hx : x < o.k) (b : bit (o.region P) x = 0) {v : Nat → Byte} :
    put m (o.at A) c v (A.arena + o.l + (x - ones (o.region P) x)) = inner A m (o.l + (x - ones (o.region P) x)) := by
  have a := H.E.apart; have r := H.l k0; have ar := H.E.arena; have out := H.E.out H.fits; have f := H.fits; have ds := H.E.dst
  have s : ones (o.region P) (x + 1) = ones (o.region P) x := by rw [ones, b]; rfl
  have q := ones_mono (f := o.region P) (a := x + 1) (b := o.k - (x + 1)); have l := ones_le (f := o.region P) (n := x)
  rw [show x + 1 + (o.k - (x + 1)) = o.k by omega] at q
  rw [put_out ?_, inner, Nat.add_assoc]
  unfold Op.Clear Huffman.Clear at C; unfold Op.Fits Prog.room at f; unfold Op.at; unfold Prog.room at r; dsimp only at C
  by_cases d : o.flags % 2 = 1
  · rw [ite_eq_left d] at f ⊢; omega
  · rw [ite_eq_right d] at f ⊢; replace C := C (by omega)
    have := (C.1 k0).1; omega
/-- The values that a merge picks are right, where the code has the next `N` ones of each child. -/
theorem Merge.value (H : Merge W A P ops m0 m o) {v R L : Nat → Byte} {n w N : Nat} (C : o.Clear P) {e : Nat} (B : Bits (o.region P) e n w) (n16 : n ≤ N)
    (hR : ∀ i, i < N → R i = put m (o.at A) c v (rt A P o e + i)) (hL : o.kind = 0 → ∀ i, i < N → L i = put m (o.at A) c v (lf A P o e + i))
    (hp : o.kind = 1 → ∀ i, L i = BitVec.ofNat 8 o.p) {j : Nat} (hj : j < n) (hk : e + j < o.k) (he : c ≤ e := by exact Nat.le_refl _) : two R L w j = o.val P (inner A m) (e + j) := by
  have h := B.ones (j := j) (by omega); have p := pop_le (n := j) (v := w); have b := B j hj; have l := ones_le (f := o.region P) (n := e)
  unfold two; rw [b]
  by_cases d : bit (o.region P) (e + j) = 1
  · have := H.right (c := c) C (by omega) hk d (v := v)
    rw [ite_eq_left d, hR _ (by omega), Nat.add_assoc, ← h, this]
    rcases H.kd with kd | kd <;> simp only [Op.val, kd, d, ite_true]
  · have := bit_lt (f := o.region P) (i := e + j)
    rw [ite_eq_right d]
    rcases H.kd with kd | kd
    · have := H.left (c := c) C kd (by omega) hk (by omega) (v := v)
      rw [hL kd _ (by omega), show lf A P o e + (j - pop j w) = A.arena + o.l + (e + j - ones (o.region P) (e + j)) by unfold lf; omega, this]
      simp only [Op.val, kd, d, ite_false]
    · rw [hp kd]; simp only [Op.val, kd, d, ite_false]

/-- A pointer that was moved back may be below 0 until the load adds `i` again. -/
theorem wrap {a f i b : Nat} (h : f ≤ i) (e : b + f = a + i) (hb : b < 18446744073709551616) : ((((a : Int) - f) % 18446744073709551616).toNat + i) % 18446744073709551616 = b := by omega
theorem moves {f : Nat → Byte} {N i w a l : Nat} (B : Bits f c N w) (h : i ≤ N) : a + ones f (c + i) = a + ones f c + pop i w ∧ l + (c + i - ones f (c + i)) + pop i w = l + (c - ones f c) + i := by
  have := B.ones h; have := ones_le (f := f) (n := c); have := pop_le (n := i) (v := w); omega
theorem Bits.low {f : Nat → Byte} {c n w : Nat} (h : Bits f c n w) : Bits f c n (w % 2 ^ n) := fun j hj => by
  rw [← h j hj, ← Nat.toNat_testBit, ← Nat.toNat_testBit, Nat.testBit_mod_two_pow]; simp [hj]
end Minlz.Huffman
