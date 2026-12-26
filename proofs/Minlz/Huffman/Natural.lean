import Minlz.Huffman.Vertical
/-! The Huffman decoder: natural flat codes in memory, whichever CPU reads them. -/
namespace Minlz.Huffman
open Minlz.Asm
variable {W : World} {A : Adrs} {P : Prog} {ops : List Op} {m0 m : Nat → Byte} {o : Op} {q : Nat}

/-- How many bytes the next codes take, of `z` that are left, at most 16. -/
def need (d z : Nat) : Nat := (min z 16 * d + 7) / 8
theorem need_le {d z : Nat} (d7 : d ≤ 7) : need d z ≤ 14 := by
  have : min z 16 * d ≤ 16 * 7 := Nat.mul_le_mul (Nat.min_le_right _ _) d7
  unfold need; omega
/-- The value of code `j`. -/
def vnat (P : Prog) (o : Op) (T : Nat → Byte) (j : Nat) : Byte := T (Huffman.code (o.region P) (natural o.d j) o.d)
/-- What a natural step has throughout. -/
structure Nats (W : World) (A : Adrs) (P : Prog) (ops : List Op) (m0 m : Nat → Byte) (o : Op) : Prop where
  E : Env W A P ops m0
  kp : Kept W m0 m
  fits : o.Fits P
  lt : o.k < 4294967296 ∧ o.bm < 4294967296
  d2 : 2 ≤ o.d
  d7 : o.d ≤ 7
  bm : o.bm + (o.k * o.d + 7) / 8 ≤ P.blockLen
/-- The bytes from the next codes on are in the block. -/
theorem Nats.next (H : Nats W A P ops m0 m o) {S r : Nat} {m' : Nat → Byte} (K : Kept W m0 m') (hS : S = A.blk + o.bm + 2 * (q * o.d)) (hr : 16 * q + r = o.k) :
    S + need o.d r ≤ A.blk + P.blockLen ∧ (∀ x w, S ≤ x → x + w ≤ A.blk + P.blockLen → W.ro x w) ∧ ∀ i, S + i < A.blk + P.blockLen → m' (S + i) = o.region P (2 * (q * o.d) + i) := by
  have bm := H.bm
  have z : (16 * q + min r 16) * o.d ≤ o.k * o.d := Nat.mul_le_mul_right _ (by omega)
  rw [Nat.add_mul, Nat.mul_assoc] at z
  have ro : ∀ x w, S ≤ x → x + w ≤ A.blk + P.blockLen → W.ro x w := fun x w h1 h2 => H.E.blk x w (by omega) (by omega)
  refine ⟨by unfold need; omega, ro, fun i hi => ?_⟩
  rw [H.E.byte K (ro (S + i) 1 (by omega) (by omega)) (j := 0) (by decide) |> fun e => (show m' (S + i) = m0 (S + i) from e), hS, Op.region, H.E.block]
  congr 1; omega
theorem lane16_lt {X : Nat → Byte} {d j : Nat} : lane16 X d j < 2 ^ d := Nat.mod_lt _ (Nat.two_pow_pos _)
/-- A code of 8 bits is a byte. -/
theorem code8 {f : Nat → Byte} {c : Nat} : code f (natural 8 c) 8 = (f c).toNat := by
  rw [code_of (X := (f c).toNat) (a := 0) fun m hm => ?_, Nat.pow_zero, Nat.div_one]
  · exact Nat.mod_eq_of_lt (f c).isLt
  · unfold bit natural; rw [show (c * 8 + m) / 8 = c by omega, show (c * 8 + m) % 8 = m by omega, Nat.zero_add]
end Minlz.Huffman
