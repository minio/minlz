import Minlz.Simd.AVX512.Vectors
import Minlz.Simd.Run
/-! The parts of the batch that use other registers besides vectors: masks for as many bytes as there are, and a window of 64 bytes of raw bits. -/
namespace Minlz.Simd.AVX512
open Minlz.Asm Minlz.AMD64
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {m0 : Nat → Byte} {Q : St → Prop} {code : Lab → List (Ln Lab)} {c' : List (Ln Lab)} {fl : Bool}

/-- What a step needs, and the state after it, for the steps that only AVX-512 has too. -/
macro "zr_ok" : tactic => `(tactic| dsimp only [ok, Z.ok, Wr, Rd, St.set, St.get, St.src, St.fl, St.idx, Sc.mul, St.ea, St.setz, St.setk])
macro "zr_next" : tactic => `(tactic| dsimp only [next, Z.next, St.set, St.get, St.src, St.fl, St.idx, Sc.mul, St.ea, Sz.opd, Sz.res, World.arg, St.setz, St.setk])
macro "z1" : tactic => `(tactic|
  (refine Run.i ?_ ?_
   · first | exact trivial | exact Option.some_ne_none _ | (zr_ok; nw; omega)
   zr_next
   nw))

/-- Which registers a loop has for anything before the copies. Loops for differences have the last offset in the first one that the others use. Those for blocks with a phrase book
leave `R8` alone, and have an own choice too. -/
inductive Rs | o | d | eo | ed
@[reducible] def rgs (en d : Bool) : Rs := match en, d with | false, false => .o | false, true => .d | true, false => .eo | true, true => .ed
instance : Coe Bool Rs := ⟨rgs false⟩
variable {dl : Rs}
@[reducible] def rg (dl : Rs) (n : Nat) : R := match dl, n with
  | .o, 1 => .si | .o, 2 => .r8 | .o, _ => .r9 | .d, 1 => .r8 | .d, 2 => .r9 | .d, _ => .r10
  | .eo, 1 => .si | .eo, 2 => .r9 | .eo, _ => .r10 | .ed, 1 => .r9 | .ed, 2 => .r10 | .ed, _ => .r11
/-- `s` but for them, the flags, the vectors and the masks. -/
@[reducible] def scr (dl : Rs) (s : St) (a b c : Nat) (zf cf lf : Option Bool) (zs : Zs) : St := match dl with
  | .o => { s with si := a, r8 := b, r9 := c, zf := zf, cf := cf, lf := lf, zs := zs }
  | .d => { s with r8 := a, r9 := b, r10 := c, zf := zf, cf := cf, lf := lf, zs := zs }
  | .eo => { s with si := a, r9 := b, r10 := c, zf := zf, cf := cf, lf := lf, zs := zs }
  | .ed => { s with r9 := a, r10 := b, r11 := c, zf := zf, cf := cf, lf := lf, zs := zs }

/-- A mask of the first `w` places, as `BZHI` of all ones makes it. -/
theorem mask_bits {w i : Nat} (hi : i < 64) (hw : w ≤ 64) : (BitVec.ofNat 64 (18446744073709551615 % 2 ^ (w % 256) % 256 ^ 8)).getLsbD i = decide (i < w) := by
  rw [Nat.mod_eq_of_lt (show w < 256 by omega), show (256 : Nat) ^ 8 = 2 ^ 64 from rfl, show (18446744073709551615 : Nat) = 2 ^ 64 - 1 from rfl]
  simp only [BitVec.getLsbD_ofNat, Nat.testBit_mod_two_pow, Nat.testBit_two_pow_sub_one, hi, decide_true, Bool.true_and, Bool.and_true]
theorem el_all {w : Nat} {x : BitVec w} {n i : Nat} (hw : 0 < w) (hn : w * n = 512) (hi : i < n) : el w (all w x) i = x := by
  rw [all, show 512 / w = n by rw [← hn, Nat.mul_div_cancel_left _ hw], el_els hw (by omega) hi]

/-- 64 bytes of raw bits, or as many as there are, from the byte where the bit position of the group is. -/
def windowI (dl : Rs) (fl : Bool) (g : Nat) : List (Ln Lab) :=
  [.i (.avx (.low 8 (rg dl 2) (gq fl g))), .i (.shr .q (rg dl 2) (rg dl 2) 3), .i (.mov .q (rg dl 1) (.r (.g 5))), .i (.subs (rg dl 1) (rg dl 1) (.r (rg dl 2))),
   .i (.mov .d (rg dl 3) (.i 64)), .i (.cmp .q (rg dl 1) (.r (rg dl 3))), .i (.csel .gt .q (rg dl 1) (rg dl 3) (rg dl 1)), .i (.mov .q (rg dl 3) (.i 18446744073709551615)),
   .i (.bzhi (rg dl 3) (rg dl 3) (rg dl 1)), .i (.avx (.kset 8 1 (rg dl 3))), .i (.mov .q (rg dl 3) (.r (.g 4))), .i (.avx (.ldk (gr fl g 22) 1 ⟨rg dl 3, some (rg dl 2), 0, 0, .x1⟩)),
   .i (.shl .q (rg dl 2) (rg dl 2) 3), .i (.avx (.bcast 4 (gr fl g 23) (rg dl 2)))]
theorem if_64 {a b : Nat} (ha : a < 9223372036854775808) (hb : b = 64) :
    (if ((Sz.q.slt a b).bind fun l => (some (decide (a = b))).map fun z => !(l || z)) = some true then b else a) = min a 64 := by
  subst hb; simp only [Option.bind_some, Option.map_some, Option.some.injEq, Bool.not_eq_true', Bool.or_eq_false_iff, decide_eq_false_iff_not]; split <;> omega
theorem window_ok {raw : Nat → Byte} {R nr P g : Nat} {s : St} (h4 : s.g 4 = R) (h5 : s.g 5 = nr) (hP : (s.zs.z (gq fl g)).toNat % 256 ^ 8 = P) (le : P / 8 ≤ nr) (top : R + nr < 281474976710656)
    (ro : ∀ a, R ≤ a → a < R + nr → W.ro a 1) (hr : ∀ i, i < nr → s.m (R + i) = raw i)
    (k : ∀ a b c zf cf lf k1 z22 z23, (∀ i, i < 64 → el 8 z22 i = if P / 8 + i < nr then raw (P / 8 + i) else 0) → (∀ i, i < 16 → el 32 z23 i = BitVec.ofNat 32 (8 * (P / 8))) →
      Asm.Run code W Q c' (scr dl s a b c zf cf lf (((s.zs.setk 1 k1).setz (gr fl g 22) z22).setz (gr fl g 23) z23))) :
    Asm.Run code W Q (windowI dl fl g ++ c') s := by
  have w64 : min (nr - P / 8) 64 ≤ 64 := Nat.min_le_right ..
  have B := fun i (hi : i < 64) => mask_bits hi w64
  generalize hk : BitVec.ofNat 64 (18446744073709551615 % 2 ^ (min (nr - P / 8) 64 % 256) % 256 ^ 8) = k1 at B
  have lt : P < 256 ^ 8 := hP ▸ Nat.mod_lt _ (by decide)
  have big : R + P / 8 < W64 := by omega
  cases dl <;>
  each_goal
    simp only [windowI, rg, List.cons_append, List.nil_append]
    z1; rw [hP]
    z1; z1; rw [h5]
    iterate 4 z1
    simp only [holds]
    rw [if_64 (by omega) rfl]
    z1; z1; z1
    rw [hk]
    z1; rw [h4]
    refine Run.i ?_ ?_
    · intro i hi hb
      have hb : k1.getLsbD i = true := hb
      rw [B i hi, decide_eq_true_eq] at hb
      zr_ok
      refine .inr (.inr ?_)
      rw [show ((((R + P / 8 + 0 : Nat) : Int) - (0 : Nat)) % W64).toNat + i = R + P / 8 + i by omega]
      exact ro _ (by omega) (by omega)
    zr_next; nw
    z1; z1
    refine k _ _ _ _ _ _ k1 _ _ (fun i hi => ?_) (fun i hi => ?_)
    · rw [el_els (by decide) (by decide) hi]
      show (if k1.getLsbD i = true then _ else _) = _
      rw [B i hi]
      simp only [decide_eq_true_eq]
      by_cases c : P / 8 + i < nr
      · rw [ite_eq_left (by omega), ite_eq_left c, Nat.add_assoc]; exact hr _ c
      · rw [ite_eq_right (by omega), ite_eq_right c]
    · exact (el_all (w := 32) (by decide) rfl hi).trans (congrArg _ (by omega))
end Minlz.Simd.AVX512
