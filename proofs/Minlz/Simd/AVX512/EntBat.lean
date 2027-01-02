import Minlz.Simd.AVX512.Begin
import Minlz.Simd.Ent
/-! Up to 64 operations of a block with a phrase book, as `Bat` has them. For the literals, the escapes and the symbols they are like those of a block without one, in which each token for an entry is one
for literals only. -/
namespace Minlz.Simd.Ent
open Minlz.Asm (sum)
open Minlz.AMD64 (last offs syms toks)
variable {b : Book} {c : Chunk} {k n i : Nat} {p : Pos}

def isE (c : Chunk) (k j : Nat) : Bool := decide (136 ≤ (c.tok (k + j)).toNat)
/-- The block without a phrase book. -/
def pl (c : Chunk) : Chunk := { c with tok := fun i => if (c.tok i).toNat < 136 then c.tok i else if (c.tok i).toNat / 2 % 2 = 1 then 3 else 1 }
theorem pl_plain (h : (c.tok i).toNat < 136) : (pl c).tok i = c.tok i := ite_eq_left h
theorem pl_ent (h : ¬ (c.tok i).toNat < 136) : ((pl c).tok i).toNat % 2 = 1 ∧ ((pl c).tok i).toNat / 2 % 2 = (c.tok i).toNat / 2 % 2 ∧ ((pl c).tok i).toNat / 4 = 0 ∧ ((pl c).tok i).toNat ≤ 3 := by
  have e : (pl c).tok i = if (c.tok i).toNat / 2 % 2 = 1 then 3 else 1 := ite_eq_right h
  rw [e]; split
  · next q => rw [q]; decide
  · next q => rw [show (c.tok i).toNat / 2 % 2 = 0 by omega]; decide

structure Same (q q' : Pos) : Prop where
  ll : q.ll = q'.ll
  sym : q.sym = q'.sym
  esc : q.esc = q'.esc
  lit : q.lit = q'.lit
theorem litLen_same {q q' : Pos} {t t' : Nat} (h : Same q q') (ht : t' / 2 % 2 = t / 2 % 2) : litLen (pl c) t' q' = litLen c t q := by
  unfold litLen; rw [ht, h.ll, h.esc]; rfl
theorem length_zero {e : Nat} : length c 0 e = (0, e) := ite_eq_left (by decide)
theorem go_snoc' (b : Book) (c : Chunk) (k n : Nat) (p : Pos) : go b c k (n + 1) p = adv b c (c.tok (k + n)).toNat (go b c k n p) := by
  rw [go_add]; simp [go]
theorem go_same (b : Book) (c : Chunk) (k : Nat) (p : Pos) (i : Nat) : Same (go b c k i p) (Simd.go (pl c) k i p) := by
  induction i with
  | zero => exact ⟨rfl, rfl, rfl, rfl⟩
  | succ i ih =>
    rw [go_snoc', Simd.go_snoc]
    by_cases h : (c.tok (k + i)).toNat < 136
    · rw [adv_plain h, pl_plain h]
      have l := litLen_same (c := c) (t := (c.tok (k + i)).toNat) ih rfl
      refine ⟨by simp only [Simd.adv, ih.ll], by simp only [Simd.adv, ih.sym], ?_, by simp only [Simd.adv, ih.lit, l]⟩
      simp only [Simd.adv, matchLen, l]; rfl
    · obtain ⟨h1, h2, h3, -⟩ := pl_ent h
      have l := litLen_same (c := c) ih h2
      unfold adv; rw [ite_eq_right h]
      refine ⟨by simp only [Simd.adv, ih.ll, h2], by simp only [Simd.adv, ih.sym, h1, ite_true], ?_, by simp only [Simd.adv, ih.lit, l]⟩
      simp only [Simd.adv, matchLen, l, h3, length_zero]

/-- What the code that finds the offsets knows of them. -/
def bat (c : Chunk) (k n : Nat) (p : Pos) : Bat where
  raw := c.raw
  S := syms (pl c) k n p
  B i := if decide (i < n) && isE c k i then numBits (c.tok (k + i)).toNat else symBits (syms (pl c) k n p i)
  T := toks (pl c) k n
  O := offs (pl c) k n
  E i := decide (i < n) && isE c k i
  bit := p.bit
  last := p.last
theorem bat_E (h : i < n) : (bat c k n p).E i = isE c k i := by show (decide (i < n) && _) = _; rw [decide_eq_true h, Bool.true_and]
theorem bat_off (i : Nat) : (bat c k n p).off (i + 1) = if (bat c k n p).O i then (bat c k n p).val i else (bat c k n p).off i := by
  unfold Bat.off; rw [last]
  by_cases h : (bat c k n p).O i = true
  · rw [ite_eq_left h, ite_eq_left h, ite_eq_right (by omega), Nat.add_sub_cancel]
  · rw [ite_eq_right h, ite_eq_right h]
theorem bat_pos (b : Book) (c : Chunk) (k n : Nat) (p : Pos) (hi : i ≤ n) : (go b c k i p).bit = (bat c k n p).pos i ∧ (go b c k i p).last = (bat c k n p).off i := by
  induction i with
  | zero => exact ⟨rfl, rfl⟩
  | succ i ih =>
    obtain ⟨h1, h2⟩ := ih (by omega)
    have lt : i < n := by omega
    have ps : (bat c k n p).pos (i + 1) = (bat c k n p).pos i + (bat c k n p).B i := (Nat.add_assoc ..).symm
    have o : (bat c k n p).O i = hasOff (pl c) k i := by show (decide (i < n) && _) = _; rw [decide_eq_true lt, Bool.true_and]
    have s : (bat c k n p).S i = symOf (pl c) k p i := ite_eq_left lt
    have b' : (bat c k n p).B i = if isE c k i then numBits (c.tok (k + i)).toNat else symBits ((bat c k n p).S i) := by
      show (if (bat c k n p).E i then _ else _) = _; rw [bat_E lt]; rfl
    rw [go_snoc', bat_off, ps, b', o, ← h1, ← h2]
    by_cases h : (c.tok (k + i)).toNat < 136
    · have e : isE c k i = false := decide_eq_false (by omega)
      have y : (Simd.go (pl c) k i p).sym = p.sym + cnt (hasOff (pl c) k) i := (go_batch (pl c) k p i).2.1
      rw [← (go_same b c k p i).sym] at y
      rw [adv_plain h, e, s, symOf, ← y]
      simp only [Simd.adv, offset]
      by_cases q : (c.tok (k + i)).toNat % 2 = 1
      · have z : hasOff (pl c) k i = false := by rw [hasOff, pl_plain h]; exact decide_eq_false (by omega)
        rw [ite_eq_left q, ite_eq_left q, z]; exact ⟨rfl, rfl⟩
      · have z : hasOff (pl c) k i = true := by rw [hasOff, pl_plain h]; exact decide_eq_true (by omega)
        rw [ite_eq_right q, ite_eq_right q, z]
        refine ⟨rfl, ?_⟩
        unfold Bat.val
        rw [bat_E lt, e, b', e, s, symOf, z, ← y, ← h1]; rfl
    · have e : isE c k i = true := decide_eq_true (by omega)
      have z : hasOff (pl c) k i = false := by rw [hasOff]; exact decide_eq_false (by have := (pl_ent h).1; omega)
      unfold adv; rw [ite_eq_right h, e, z]; exact ⟨rfl, rfl⟩
/-- The number of its entry. -/
theorem bat_num (b : Book) (p : Pos) (hi : i < n) (h : ¬ (c.tok (k + i)).toNat < 136) : (bat c k n p).val i = num c (c.tok (k + i)).toNat (go b c k i p) := by
  have e : isE c k i = true := decide_eq_true (by omega)
  have b' : (bat c k n p).B i = numBits (c.tok (k + i)).toNat := by show (if (bat c k n p).E i then _ else _) = _; rw [bat_E hi, e]; rfl
  unfold Bat.val num; rw [bat_E hi, e, b', (bat_pos b c k n p (Nat.le_of_lt hi)).1]; rfl

/-- What Go has checked of the operations, for the block without a phrase book. -/
theorem good_pl (g : Good c (k + i) (go b c k i p)) : Simd.Good (pl c) (k + i) (Simd.go (pl c) k i p) := by
  have s := go_same b c k p i
  by_cases h : (c.tok (k + i)).toNat < 136
  · refine ⟨by rw [pl_plain h]; omega, fun x => ?_, fun x => ?_⟩
    · rw [pl_plain h] at x; rw [← s.ll]; exact g.ll x
    · rw [pl_plain h] at x; rw [← s.sym]; exact g.sym h x
  · obtain ⟨h1, h2, -, h3⟩ := pl_ent h
    exact ⟨by omega, fun x => by rw [← s.ll]; exact g.ll (h2 ▸ x), fun x => by omega⟩
theorem bat_ok (g : ∀ i, i < n → Good c (k + i) (go b c k i p)) : (bat c k n p).Ok n := by
  have O := AMD64.plain_ok (c := pl c) (k := k) (n := n) (p := p) fun i hi => by
    have q := good_pl (g i hi)
    unfold symOf; split
    · next h =>
      have := (q.sym (by simpa [hasOff] using h)).2
      rw [(go_batch (pl c) k p i).2.1] at this; omega
    · decide
  refine ⟨O.s176, fun i => ?_, fun i h => ?_, fun i hi => ⟨?_, (O.far i hi).2⟩, O.tok⟩
  · show (if _ then _ else _) ≤ _
    split
    · next h =>
      have lt : i < n := by simp only [Bool.and_eq_true, decide_eq_true_eq] at h; exact h.1
      exact Nat.le_trans (Nat.sub_le_sub_right (Nat.div_le_div_right (g i lt).tok) 34) (by decide)
    · exact O.b20 i
  · show (if (bat c k n p).E i then _ else _) = _; rw [h]; rfl
  · show (if decide (i < n) && _ then _ else _) = 0
    rw [decide_eq_false (by omega), Bool.false_and]; exact (O.far i hi).1

/-- The lengths. -/
theorem lits_pl (b : Book) (c : Chunk) (k i : Nat) (p : Pos) : (litLen (pl c) ((pl c).tok (k + i)).toNat (Simd.go (pl c) k i p)).1 = (litLen c (c.tok (k + i)).toNat (go b c k i p)).1 := by
  rw [litLen_same (go_same b c k p i)]
  by_cases h : (c.tok (k + i)).toNat < 136
  · rw [pl_plain h]
  · exact (pl_ent h).2.1
theorem mats_pl (b : Book) (c : Chunk) (k i : Nat) (p : Pos) : (matchLen (pl c) ((pl c).tok (k + i)).toNat (Simd.go (pl c) k i p)).1 =
    if (c.tok (k + i)).toNat < 136 then (matchLen c (c.tok (k + i)).toNat (go b c k i p)).1 else 0 := by
  unfold matchLen
  by_cases h : (c.tok (k + i)).toNat < 136
  · rw [ite_eq_left h, pl_plain h, litLen_same (go_same b c k p i) rfl]; rfl
  · rw [ite_eq_right h, (pl_ent h).2.2.1, length_zero]
end Minlz.Simd.Ent
