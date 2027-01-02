import Minlz.Avx512
import Minlz.Machine
import Minlz.Tac
import Minlz.Omega
/-! What the elements of the results of the AVX-512 instructions are. -/
namespace Minlz.AMD64

theorem els_bit (w : Nat) (f : Nat → BitVec w) (hw : 0 < w) : ∀ (n i : Nat), w * n ≤ 512 → (els w f n).getLsbD i = (decide (i < w * n) && (f (i / w)).getLsbD (i % w))
  | 0, i, _ => by simp [els]
  | n + 1, i, h => by
    have h' : w * n + w ≤ 512 := by rw [← Nat.mul_succ]; exact h
    rw [els, BitVec.getLsbD_or, els_bit w f hw n i (by omega), BitVec.getLsbD_shiftLeft, BitVec.getLsbD_setWidth, Nat.mul_succ]
    by_cases a : i < w * n
    · simp [a, show i < w * n + w by omega]
    · by_cases b : i < w * n + w
      · have e : i / w = n := by
          rw [Nat.div_eq_iff hw]; constructor <;> (rw [Nat.mul_comm] ; omega)
        have r : i % w = i - w * n := by have := Nat.div_add_mod i w; rw [e] at this; omega
        simp [a, b, e, r, show i < 512 by omega, show i - w * n < 512 by omega]
      · have : w ≤ i - w * n := by omega
        simp [a, b, BitVec.getLsbD_of_ge _ _ this]

/-- An element of what is made element by element. -/
theorem el_els {w n i : Nat} {f : Nat → BitVec w} (hw : 0 < w) (h : w * n ≤ 512) (hi : i < n) : el w (els w f n) i = f i := by
  apply BitVec.eq_of_getLsbD_eq; intro j hj
  have b : w * i + j < w * n := Nat.lt_of_lt_of_le (Nat.add_lt_add_left hj _) (by rw [← Nat.mul_succ]; exact Nat.mul_le_mul_left _ hi)
  rw [el, BitVec.getLsbD_extractLsb', els_bit w f hw n _ h]
  have d : (w * i + j) / w = i := by rw [Nat.mul_add_div hw, Nat.div_eq_of_lt hj, Nat.add_zero]
  have r : (w * i + j) % w = j := by rw [Nat.mul_add_mod, Nat.mod_eq_of_lt hj]
  simp [hj, b, d, r]
theorem el_els_far {w n i : Nat} {f : Nat → BitVec w} (hw : 0 < w) (h : w * n ≤ 512) (hi : n ≤ i) : el w (els w f n) i = 0 := by
  apply BitVec.eq_of_getLsbD_eq; intro j hj
  have b : ¬ w * i + j < w * n := by have := Nat.mul_le_mul_left w hi; omega
  rw [el, BitVec.getLsbD_extractLsb', els_bit w f hw n _ h]; simp [b]
theorem ext_el {w n : Nat} {x y : BitVec 512} (hw : 0 < w) (h : w * n = 512) (e : ∀ i, i < n → el w x i = el w y i) : x = y := by
  apply BitVec.eq_of_getLsbD_eq; intro j hj
  have d : j / w < n := by rw [Nat.div_lt_iff_lt_mul hw, Nat.mul_comm]; omega
  have := congrArg (·.getLsbD (j % w)) (e _ d)
  simp only [el, BitVec.getLsbD_extractLsb', Nat.mod_lt _ hw, decide_true, Bool.true_and, Nat.div_add_mod] at this
  exact this
/-- A small element of a larger one. -/
theorem el_el {w v i j : Nat} {x : BitVec 512} (h : v * j + v ≤ w) : (el w x i).extractLsb' (v * j) v = x.extractLsb' (w * i + v * j) v := by
  apply BitVec.eq_of_getLsbD_eq; intro k hk
  simp only [el, BitVec.getLsbD_extractLsb', hk, decide_true, Bool.true_and, show v * j + k < w by omega, Nat.add_assoc]
theorem ofNat_el {w : Nat} {x : BitVec 512} {i : Nat} : el w x i = BitVec.ofNat w (x.toNat / 2 ^ (w * i)) := by
  apply BitVec.eq_of_toNat_eq; rw [el, BitVec.extractLsb'_toNat, BitVec.toNat_ofNat, Nat.shiftRight_eq_div_pow]
/-- Byte `i` of a vector made of memory. -/
theorem el_vec {n i : Nat} {f : Nat → BitVec 8} (hi : i < 64) : el 8 (Asm.vec n f) i = if i < n then f i else 0 := el_els (by decide) (by decide) hi
end Minlz.AMD64
