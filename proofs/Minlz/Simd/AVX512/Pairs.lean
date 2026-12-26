import Minlz.Simd.AVX512.Escapes
/-! Loops for blocks with many escapes: the lengths of 64 operations, with their escapes, in words of 16 bits. The code does 32 operations at a time. -/
namespace Minlz.Simd.AVX512
open Minlz.Asm Minlz.AMD64
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {m0 : Nat → Byte} {Q : St → Prop} {code : Lab → List (Ln Lab)} {c' : List (Ln Lab)} {fl en : Bool} {dl : Rs} {c : Chunk} {k n : Nat} {p : Pos}

/-- Two more registers: where the escapes are read, and a mask. -/
@[reducible] def rs (dl : Rs) : R := match dl with | .o => .r10 | .d => .r11 | .eo => .r11 | .ed => .r12
@[reducible] def rm (dl : Rs) : R := match dl with | .o => .r11 | .d => .r12 | .eo => .r12 | .ed => .r13
@[reducible] def wid (dl : Rs) (s : St) (x y : Nat) : St := match dl with
  | .o => { s with r10 := x, r11 := y }
  | .d => { s with r11 := x, r12 := y }
  | .eo => { s with r11 := x, r12 := y }
  | .ed => { s with r12 := x, r13 := y }
/-- The vector registers of this code: the codes of the literal lengths, a constant, the escapes, and one more. Loops for blocks with a phrase book still have the tokens in
register 16. -/
@[reducible] def vl (fl : Bool) : Fin 32 := if fl then 15 else 14
@[reducible] def vk (fl : Bool) : Fin 32 := if fl then 16 else 15
@[reducible] def vx (fl en : Bool) : Fin 32 := if fl then 17 else if en then 18 else 16
@[reducible] def vt (fl en : Bool) : Fin 32 := if fl then 20 else if en then 20 else 19
/-- The mask of the matches with an escape. -/
@[reducible] def me (en : Bool) : Fin 8 := if en then 4 else 3
/-- Where the escapes are read is in a slot, or in the argument of the result. -/
@[reducible] def escI (dl : Rs) (en : Bool) : Ln Lab := .i (if en then .mov .q (rs dl) (.r .f0) else .saved (rs dl))
@[reducible] def escv (en : Bool) (s : St) : Nat := if en then s.f0 else s.rt

/-! ### Which operations have escapes -/
def marksI (dl : Rs) (fl en : Bool) : List (Ln Lab) :=
  [.i (.mov .d (rg dl 1) (.i 555819297)), .i (.avx (.bcast 4 (vk fl) (rg dl 1))), .i (.avx (.cmp .eq 1 none (vl fl) (vk fl))), .i (.mov .d (rg dl 1) (.i 2223277188)),
   .i (.avx (.bcast 4 (vk fl) (rg dl 1))), .i (.avx (.cmp .geu (me en) none 13 (vk fl))), .i (.avx (.kget (rg dl 1) 1)), .i (.avx (.kget (rg dl 2) (me en))), escI dl en,
   .i (.mov .d (rg dl 3) (.i 16711935)), .i (.avx (.bcast 4 (vk fl) (rg dl 3)))]
theorem el8_all {x : BitVec 32} {j : Nat} (hj : j < 64) : el 8 (all 32 x) j = x.extractLsb' (8 * (j % 4)) 8 := by
  rw [show j = 4 * (j / 4) + j % 4 by omega, el8_32 (by omega), el_all (w := 32) (n := 16) (by decide) rfl (by omega)]; congr 2; omega
theorem all_33 {j : Nat} (hj : j < 64) : el 8 (all 32 (BitVec.ofNat 32 555819297)) j = 33 := by
  rw [el8_all hj]; exact (by decide : ∀ j : Fin 4, (BitVec.ofNat 32 555819297).extractLsb' (8 * j.val) 8 = 33) ⟨j % 4, by omega⟩
theorem all_132 {j : Nat} (hj : j < 64) : el 8 (all 32 (BitVec.ofNat 32 2223277188)) j = 132 := by
  rw [el8_all hj]; exact (by decide : ∀ j : Fin 4, (BitVec.ofNat 32 2223277188).extractLsb' (8 * j.val) 8 = 132) ⟨j % 4, by omega⟩
theorem all_low {j : Nat} (hj : j < 64) : el 8 (all 32 (BitVec.ofNat 32 16711935)) j = if j % 2 = 0 then 255 else 0 := by
  rw [el8_all hj]; refine ((by decide : ∀ j : Fin 4, (BitVec.ofNat 32 16711935).extractLsb' (8 * j.val) 8 = if j.val % 2 = 0 then 255 else 0) ⟨j % 4, by omega⟩).trans ?_
  dsimp only; rw [show j % 4 % 2 = j % 2 by omega]
theorem marks_ok {s : St} (next : ∀ y a b c1 zf cf lf zs (u w : BitVec 64), a = u.toNat → b = w.toNat → (∀ i, i < 64 → u.getLsbD i = (el 8 (s.zs.z (vl fl)) i == 33)) →
      (∀ i, i < 64 → w.getLsbD i = decide (132 ≤ (el 8 (s.zs.z 13) i).toNat)) → (∀ r, r ≠ vk fl → zs.z r = s.zs.z r) → zs.z (vk fl) = all 32 (BitVec.ofNat 32 16711935) → zs.a = s.zs.a → (zs.k 2 = s.zs.k 2 ∧ (en = true → zs.k 3 = s.zs.k 3)) →
      Asm.Run code W Q c' (scr dl (wid dl s (escv en s) y) a b c1 zf cf lf zs)) : Asm.Run code W Q (marksI dl fl en ++ c') s := by
  have n1 : vl fl ≠ vk fl := by cases fl <;> decide
  have n2 : (13 : Fin 32) ≠ vk fl := by cases fl <;> decide
  unfold marksI
  generalize vl fl = L at *; generalize vk fl = K at *
  have fin := fun (y a b c1 : Nat) zf cf lf (zs : Zs) (u w : BitVec 64) (hu : u = cmpb .eq (BitVec.allOnes 64) (s.zs.z L) (all 32 (BitVec.ofNat 32 555819297)))
      (hw : w = cmpb .geu (BitVec.allOnes 64) (s.zs.z 13) (all 32 (BitVec.ofNat 32 2223277188))) (ha : a = u.toNat) (hb : b = w.toNat) h3 h4 h5 h6 =>
    next y a b c1 zf cf lf zs u w ha hb (fun i hi => by rw [hu, cmpb, bits_bit hi, all_33 hi, BitVec.getLsbD_allOnes, decide_eq_true hi, Bool.and_true]; rfl)
      (fun i hi => by rw [hw, cmpb, bits_bit hi, all_132 hi, BitVec.getLsbD_allOnes, decide_eq_true hi, Bool.and_true]; rfl) h3 h4 h5 h6
  revert fin
  cases en <;> cases dl <;>
  · intro fin
    simp only [rg, rs, me, escI, ite_true, ite_false, Bool.false_eq_true, List.cons_append, List.nil_append]
    iterate 11 z1
    refine fin _ _ _ _ _ _ _ _ _ _ ?_ ?_ rfl rfl ?_ ?_ ?_ ⟨?_, fun h => ?_⟩
    · regs [n1]
    · regs [n2]
    · intro r hr; regs [hr]
    · regs []
    · regs []
    · regs []
    · first | exact absurd h (by decide) | regs []

/-! ### The escapes of 32 operations -/
def pairI (dl : Rs) (fl en h : Bool) : List (Ln Lab) := let M := if h then rg dl 1 else rm dl
  [.i (.mov .q (rg dl 3) (.i 6148914691236517205)), .i (.avx (.pdep M (rg dl 1) (rg dl 3))), .i (.shl .q (rg dl 3) (rg dl 3) 1), .i (.avx (.pdep (rg dl 3) (rg dl 2) (rg dl 3))), .i (.orq M M (.r (rg dl 3)))] ++
  ((if h then [] else [.i (.shr .q (rg dl 1) (rg dl 1) 32), .i (.shr .q (rg dl 2) (rg dl 2) 32)]) ++
  [.i (.avx (.kset 8 1 M)), .i (.avx (.expand (vx fl en) 1 ⟨rs dl, none, 0, 0, .x1⟩)), .i (.avx (.popcnt M M)), .i (.add .q (rs dl) (rs dl) (.r M))])
theorem or_nat {x y : BitVec 64} : BitVec.ofNat 64 ((x.toNat ||| y.toNat) % 256 ^ 8) = x ||| y := by
  rw [← BitVec.toNat_or, Nat.mod_eq_of_lt (x ||| y).isLt, ofNat_nat]
theorem pair_ok {u w : BitVec 64} {B y c1 : Nat} {e : Nat → Bool} {f : Nat → Byte} {zf cf lf : Option Bool} {zs : Zs} {s : St} {h : Bool}
    (he : ∀ j, j < 64 → (if j % 2 = 0 then u.getLsbD (j / 2) else w.getLsbD (j / 2)) = e j) (top : B + cnt e 64 < 281474976710656) (ro : ∀ i, i < cnt e 64 → W.ro (B + i) 1)
    (hf : ∀ i, i < cnt e 64 → s.m (B + i) = f i)
    (next : ∀ y a b c1 zf cf lf zs', (h = false → a = (u >>> 32).toNat ∧ b = (w >>> 32).toNat) → (∀ j, j < 64 → el 8 (zs'.z (vx fl en)) j = if e j then f (cnt e j) else 0) →
      (∀ r, r ≠ vx fl en → zs'.z r = zs.z r) → zs'.a = zs.a → (∀ r, r ≠ 1 → zs'.k r = zs.k r) → Asm.Run code W Q c' (scr dl (wid dl s (B + cnt e 64) y) a b c1 zf cf lf zs')) :
    Asm.Run code W Q (pairI dl fl en h ++ c') (scr dl (wid dl s B y) u.toNat w.toNat c1 zf cf lf zs) := by
  have wv : ∀ j, j < 64 → (pdep u 0x5555555555555555 ||| pdep w 0xAAAAAAAAAAAAAAAA).getLsbD j = e j := fun j hj => (weave hj).trans (he j hj)
  generalize hM : (pdep u 0x5555555555555555 ||| pdep w 0xAAAAAAAAAAAAAAAA) = M at wv
  have o : ∀ j, j ≤ 64 → ones M j = cnt e j := fun j hj => by rw [ones_eq, cnt_congr fun i hi => wv i (by omega)]
  have val : ∀ m : Nat → Byte, m = s.m → ∀ j, j < 64 → el 8 (els 8 (fun i => if M.getLsbD i then m (B + ones M i) else 0) 64) j = if e j then f (cnt e j) else 0 := fun m hm j hj => by
    rw [hm, el_els (by decide) (by decide) hj, wv j hj]
    by_cases c : e j = true
    · rw [ite_eq_left c, ite_eq_left c, o j (by omega), hf]
      have := sum_mono (fun j => if e j then 1 else 0) (show j + 1 ≤ 64 from hj)
      rw [sum, c] at this; exact this
    · rw [ite_eq_right c, ite_eq_right c]
  have sh : ∀ x : BitVec 64, (x >>> 32).toNat = x.toNat / 2 ^ 32 := fun x => by rw [BitVec.toNat_ushiftRight, Nat.shiftRight_eq_div_pow]
  have o64 := o 64 (Nat.le_refl _)
  unfold pairI
  generalize vx fl en = X at *
  cases h <;> cases dl <;>
  · simp only [rg, rs, rm, List.cons_append, List.nil_append, ite_true, ite_false, Bool.false_eq_true]
    iterate 5 z1
    simp only [ofNat_nat, show BitVec.ofNat 64 (6148914691236517205 * 2) = 0xAAAAAAAAAAAAAAAA from rfl, show 6148914691236517205#64 = 0x5555555555555555 from rfl, ← BitVec.toNat_or]
    rw [hM]
    repeat z1
    rw [ofNat_nat]
    refine Run.i ?_ ?_
    · intro i hi
      have hi : i < ones M 64 := hi
      zr_ok
      refine .inr (.inr ?_)
      rw [show ((((B + 0 + 0 : Nat) : Int) - (0 : Nat)) % W64).toNat + i = B + i by omega]
      exact ro i (by omega)
    zr_next; nw
    z1; z1
    rw [ofNat_nat, o64, Nat.mod_eq_of_lt (show B + cnt e 64 < W64 by omega)]
    refine next _ _ _ _ _ _ _ _ (fun h => ?_) (fun j hj => ?_) (fun r hr => ?_) ?_ ?_
    · first | exact absurd h (by decide) | exact ⟨(sh u).symm, (sh w).symm⟩
    · rw [setz_same, setk_same]; exact val _ rfl j hj
    · regs [hr]
    · regs []
    · intro r hr; regs [hr]
end Minlz.Simd.AVX512
