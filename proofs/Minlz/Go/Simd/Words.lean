import Minlz.TCB.Go.Simd
import Minlz.Go.Simd.Ready
import Minlz.TCB.SimdDict
/-! # The contracts count what the spec says

contract_lean.go counts what the operations of a chunk use and output by sums over its streams. These are the positions of `Minlz/TCB/SimdDict.lean`, which the
theorems about the assembly are about. -/
namespace minlz
open Go2Lean
open Minlz.Simd (Chunk Pos)
open Minlz.Simd.Ent (Book)
variable {d : simdChunk} {lits : Nat → Minlz.Block.Byte} {b : Book}
theorem symBits_eq {s : UInt8} (h : s.toNat ≤ 175) : (Minlz.Simd.symBits s.toNat : Int) = offBits s := by
  unfold Minlz.Simd.symBits offBits; split <;> split <;> omega
/-- What operation `i` uses, and how long its output is, if the ones before it have used what the contracts count. An entry adds up to 64 bytes. -/
theorem words_step (v : tokens d.tok) (l : ∀ k, k < Ls d d.tok.data.size → (d.ll.data[k]!).toNat ≤ 33) (o : ∀ k, k < Os d d.tok.data.size → (d.offc.data[k]!).toNat ≤ 175) (en : ∀ e, (b e).length ≤ 64)
    {i : Nat} (hi : i + 1 ≤ d.tok.data.size) {p p' : Pos} (e : p' = Minlz.Simd.Ent.adv b (d.chunk lits) ((d.chunk lits).tok i).toNat p)
    (p1 : p.ll = Ls d i) (p2 : p.sym = Os d i) (p3 : p.esc = Gs d i) (p4 : (p.bit : Int) = Bs d i) (p5 : p.lit = Rs d i) :
    p'.ll = Ls d (i + 1) ∧ p'.sym = Os d (i + 1) ∧ p'.esc = Gs d (i + 1) ∧ (p'.bit : Int) = Bs d (i + 1) ∧ p'.lit = Rs d (i + 1) ∧
      Ns d (i + 1) + p.len ≤ p'.len + Ns d i ∧ p'.len + Ns d i + 64 * Hs d i ≤ p.len + Ns d (i + 1) + 64 * Hs d (i + 1) := by
  have tk : ((d.chunk lits).tok i).toNat = (d.tok.data[i]!).toNat := rfl
  rw [tk] at e; clear tk
  have v := v i (by omega)
  have s1 := Ls_succ (d := d) (i := i); have s2 := Os_succ (d := d) (i := i); have s3 := Gs_succ (d := d) (i := i); have s4 := Bs_succ (d := d) (i := i); have s5 := Ns_succ (d := d) (i := i)
  have s6 : Hs d (i + 1) = Hs d i + _ := countP_succ _ i
  have s7 : Rs d (i + 1) = Rs d i + _ := sm_succ _ i
  have m1 := Ls_mono (d := d) hi; have m2 := Os_mono (d := d) hi
  simp only [decide_eq_true_eq] at s6
  have ll : ((d.chunk lits).ll p.ll).toNat = (d.ll.data[Ls d i]!).toNat := by rw [p1]; rfl
  have es : ∀ k, ((d.chunk lits).esc k).toNat = (d.esc.data[k]!).toNat := fun _ => rfl
  have sy : ((d.chunk lits).sym p.sym).toNat = (d.offc.data[Os d i]!).toNat := by rw [p2]; rfl
  have l := l (Ls d i); have o := o (Os d i)
  have en := en (Minlz.Simd.Ent.num (d.chunk lits) (d.tok.data[i]!).toNat p)
  unfold Minlz.Simd.Ent.adv Minlz.Simd.adv at e
  unfold Minlz.Simd.matchLen Minlz.Simd.litLen Minlz.Simd.length at e
  simp only [ll, sy] at e
  generalize (d.tok.data[i]!).toNat = t at *
  have k2 : ((d.ll.data[Ls d i]!).toNat < 33) = ¬ 32 < (d.ll.data[Ls d i]!).toNat := propext (by omega)
  have k4 : (t % 2 = 0) = ¬ t % 2 = 1 := propext (by omega)
  have k5 : (136 ≤ t) = ¬ t < 136 := propext (by omega)
  have k6 : (t / 4 < 33) = (t < 132) := propext (by omega)
  have k7 : (t / 4 = 33) = (¬ t < 132 ∧ t < 136) := propext (by omega)
  have sb : t % 2 = 0 → t < 136 → (Minlz.Simd.symBits (d.offc.data[Os d i]!).toNat : Int) = offBits (d.offc.data[Os d i]!) := fun h h' => symBits_eq (o (by rw [ite_eq_left ⟨h, h'⟩] at s2; omega))
  simp only [k2, k4, k5, k6, k7] at e s2 s3 s4 s5 s6 s7
  clear k2 k4 k5 k6 k7
  by_cases h : t < 136 <;> by_cases h1 : t / 2 % 2 = 1 <;> by_cases h2 : 32 < (d.ll.data[Ls d i]!).toNat <;> by_cases h3 : t < 132 <;> by_cases h4 : t % 2 = 1 <;>
    first
    | (exfalso; omega)
    | (simp only [h, h1, h2, h3, h4, not_true_eq_false, not_false_eq_true, true_and, and_true, and_false, ite_true, ite_false, Nat.add_zero, Nat.zero_add, es, p3, Minlz.Simd.Ent.numBits] at e s1 s2 s3 s4 s5 s6 s7 ⊢
       try rw [show Gs d (i + 1) - 1 = Gs d i by omega] at s5
       try rw [show Gs d (i + 1) - 1 = Gs d i + 1 by omega] at s5
       subst e; dsimp only
       try have sb := sb (by omega) (by omega)
       refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_⟩ <;> omega)
/-- The position after the first `i` operations. -/
abbrev simdChunk.after (d : simdChunk) (lits : Nat → Minlz.Block.Byte) (b : Book) (last i : Nat) : Pos := Minlz.Simd.Ent.go b (d.chunk lits) 0 i ⟨0, 0, 0, 0, 0, last, 0⟩
theorem after_succ {last i : Nat} : d.after lits b last (i + 1) = Minlz.Simd.Ent.adv b (d.chunk lits) ((d.chunk lits).tok i).toNat (d.after lits b last i) := by
  have snoc : ∀ (n k : Nat) (p : Pos), Minlz.Simd.Ent.go b (d.chunk lits) k (n + 1) p = Minlz.Simd.Ent.adv b (d.chunk lits) ((d.chunk lits).tok (k + n)).toNat (Minlz.Simd.Ent.go b (d.chunk lits) k n p) := by
    intro n; induction n with
    | zero => intro k p; rfl
    | succ n ih => intro k p; rw [Minlz.Simd.Ent.go, ih, show k + 1 + n = k + (n + 1) by omega]; rfl
  have := snoc i 0 ⟨0, 0, 0, 0, 0, last, 0⟩
  rwa [Nat.zero_add] at this
/-- What the first `i` operations use, and how long the output of those from `j` on is. -/
theorem words_at (v : tokens d.tok) (l : ∀ k, k < Ls d d.tok.data.size → (d.ll.data[k]!).toNat ≤ 33) (o : ∀ k, k < Os d d.tok.data.size → (d.offc.data[k]!).toNat ≤ 175) (en : ∀ e, (b e).length ≤ 64) (last : Nat) :
    ∀ i, i ≤ d.tok.data.size → let p := d.after lits b last i
      (p.ll = Ls d i ∧ p.sym = Os d i ∧ p.esc = Gs d i ∧ (p.bit : Int) = Bs d i ∧ p.lit = Rs d i) ∧
        ∀ j, j ≤ i → let q := d.after lits b last j; Ns d i + q.len ≤ p.len + Ns d j ∧ p.len + Ns d j + 64 * Hs d j ≤ q.len + Ns d i + 64 * Hs d i := by
  intro i
  induction i with
  | zero => intro _; refine ⟨by simp [Minlz.Simd.Ent.go, Ls, Os, Gs, Es, Bs, Rs, sm], fun j hj => ?_⟩; obtain rfl : j = 0 := (by omega); dsimp only; omega
  | succ i ih =>
    intro hi
    obtain ⟨⟨p1, p2, p3, p4, p5⟩, p6⟩ := ih (by omega)
    obtain ⟨q1, q2, q3, q4, q5, q6, q7⟩ := words_step (lits := lits) v l o en hi after_succ p1 p2 p3 p4 p5
    refine ⟨⟨q1, q2, q3, q4, q5⟩, fun j hj => ?_⟩
    rcases Nat.lt_or_ge i j with h | h
    · obtain rfl : j = i + 1 := by omega
      dsimp only; omega
    · have := p6 j h; dsimp only at this ⊢; omega
/-- The counts in the contracts are the positions in the specification, for a chunk that is counted and valid. -/
theorem words (c : counted (some d)) (v : valid (some d)) (en : ∀ e, (b e).length ≤ 64) (last i : Nat) (hi : i ≤ d.tok.data.size) :
    let p := Minlz.Simd.Ent.go b (d.chunk lits) 0 i ⟨0, 0, 0, 0, 0, last, 0⟩; let k := Int64.ofNat i
    p.ll = litsTo (some d) k ∧ p.sym = offsTo (some d) k ∧ p.esc = escsTo (some d) k ∧ p.bit = bitsTo (some d) k ∧ p.lit = readTo (some d) k ∧
      lenTo (some d) k ≤ p.len ∧ p.len ≤ lenTo (some d) k + 64 * entsTo (some d) k := by
  obtain ⟨_, e, c⟩ := c; cases e; obtain ⟨_, e, v1, v2, v3⟩ := v; cases e
  simp only [litsTo_eq, offsTo_eq, nat_len] at c
  obtain ⟨a, a'⟩ := words_at (lits := lits) v1 (fun k hk => (v2 k (by omega)).2) (fun k hk => (v3 k (by omega)).2) en last i hi
  have a' := a' 0 (Nat.zero_le _)
  have z : Ns d 0 = 0 ∧ Hs d 0 = 0 := by simp [Ns, Hs, Ls, Gs, Es, sm]
  have z' : (d.after lits b last 0).len = 0 := rfl
  have e : (Int64.ofNat i).toInt.toNat = i := by rw [Int64.toInt_ofNat_of_lt (by have := d.tok.size_lt; omega), Int.toNat_natCast]
  dsimp only [simdChunk.after] at a a' z' ⊢
  simp only [litsTo_eq, offsTo_eq, escsTo_eq, bitsTo_eq, readTo_eq, lenTo_eq, entsTo_eq, e]
  omega
end minlz
