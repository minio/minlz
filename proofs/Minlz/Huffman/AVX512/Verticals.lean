import Minlz.Huffman.AVX512.Merges
import Minlz.Huffman.AMD64.Rank
/-! The Huffman decoder with AVX-512: vertical flat codes. There are 12 loops, for 2 to 7 bits in blocks of 16 and of 64 lanes. `unitI` prints them all. -/
namespace Minlz.Huffman.AVX512
open Minlz.Asm
open _root_.Minlz.AMD64 (el els el_els els_bit el_vec)
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {P : Prog} {ops : List Op} {n k : Nat} {m0 m : Nat → Byte} {Q : St → Prop} {o : Op} {c' : List (Ln Lab)} {s : St} {T : Nat → Byte} {d w t b : Nat} {z : Fin 32 → BitVec 512}

/-! ### Bits of bytes -/
theorem el_bit {x : BitVec 512} {j i : Nat} (h : i < 8) : (el 8 x j).getLsbD i = x.getLsbD (8 * j + i) := by simp [el, h]
theorem low_el {x : BitVec 512} {w j : Nat} (h : j < w) : el 8 (AMD64.low (8 * w) x) j = el 8 x j := by
  apply BitVec.eq_of_getLsbD_eq; intro i hi
  rw [el_bit hi, el_bit hi, AMD64.low, BitVec.getLsbD_setWidth, BitVec.getLsbD_setWidth]
  by_cases c : 8 * j + i < 512
  · simp [c, show 8 * j + i < 8 * w by omega]
  · simp [c, BitVec.getLsbD_of_ge x (8 * j + i) (by omega)]
/-- Shifts of 2 bytes at a time, where the bit stays in its byte. -/
theorem srlw_bit {x : BitVec 512} {q j i : Nat} (hj : j < 64) (hi : i + q < 8) : (el 8 (AMD64.shi .srlw x q) j).getLsbD i = (el 8 x j).getLsbD (i + q) := by
  rw [el_bit (by omega), el_bit hi]
  refine (els_bit 16 _ (by decide) (512 / 16) _ (by decide)).trans ?_
  simp only [AMD64.Shi.op, el, BitVec.getLsbD_ushiftRight, BitVec.getLsbD_extractLsb']
  rw [decide_eq_true (show 8 * j + i < 16 * (512 / 16) by omega), decide_eq_true (show q + (8 * j + i) % 16 < 16 by omega), Bool.true_and, Bool.true_and]; congr 1; omega
theorem sllw_bit {x : BitVec 512} {q j i : Nat} (hj : j < 64) (hi : i < 8) (hq : q ≤ i) : (el 8 (AMD64.shi .sllw x q) j).getLsbD i = (el 8 x j).getLsbD (i - q) := by
  rw [el_bit hi, el_bit (by omega)]
  refine (els_bit 16 _ (by decide) (512 / 16) _ (by decide)).trans ?_
  simp only [AMD64.Shi.op, el, BitVec.getLsbD_shiftLeft, BitVec.getLsbD_extractLsb']
  rw [decide_eq_true (show 8 * j + i < 16 * (512 / 16) by omega), decide_eq_true (show (8 * j + i) % 16 < 16 by omega), decide_eq_false (show ¬ (8 * j + i) % 16 < q by omega), decide_eq_true (show (8 * j + i) % 16 - q < 16 by omega)]
  simp only [Bool.true_and, Bool.not_false]; congr 1; omega
/-- `d` where the mask has a 1, and `a` elsewhere. -/
theorem tern_bit {D a M : BitVec 512} {j i : Nat} (hj : j < 64) (hi : i < 8) : (el 8 (AMD64.ternlog 228 D a M) j).getLsbD i = if (el 8 M j).getLsbD i then (el 8 D j).getLsbD i else (el 8 a j).getLsbD i := by
  rw [el_bit hi, el_bit hi, el_bit hi, el_bit hi]
  refine (els_bit 1 _ (by decide) 512 _ (by decide)).trans ?_
  rw [Nat.div_one, Nat.mod_one, decide_eq_true (show 8 * j + i < 1 * 512 by omega), Bool.true_and]
  cases D.getLsbD (8 * j + i) <;> cases a.getLsbD (8 * j + i) <;> cases M.getLsbD (8 * j + i) <;> rfl
/-- 4 bytes of memory in all places. -/
theorem all4 {m : Nat → Byte} {a j : Nat} (hj : j < 64) : el 8 (AMD64.all 32 (BitVec.ofNat 32 (le m a 4))) j = m (a + j % 4) := by
  apply BitVec.eq_of_getLsbD_eq; intro i hi
  rw [el_bit hi, ← byte_le m a (show j % 4 < 4 by omega)]
  refine (els_bit 32 _ (by decide) (512 / 32) _ (by decide)).trans ?_
  rw [decide_eq_true (show 8 * j + i < 32 * (512 / 32) by omega), Bool.true_and, byteOf, BitVec.getLsbD_ofNat, BitVec.getLsbD_ofNat, show 256 ^ (j % 4) = 2 ^ (8 * (j % 4)) by rw [Nat.pow_mul], Nat.testBit_div_two_pow]
  rw [decide_eq_true (show (8 * j + i) % 32 < 32 by omega), decide_eq_true hi]; simp only [Bool.true_and]; congr 1; omega

/-! ### The tables -/
/-- What `decTernMask`, `decPeriodic`, `decNatShuf` and `decNatCtrl` have. -/
def masks (i : Nat) : Byte := BitVec.ofNat 8 (2 ^ (6 - i / 4) - 1)
def periodic (i : Nat) : Byte := BitVec.ofNat 8 (i % 64 % 2 ^ (i / 64 + 2))
def natShuf (i : Nat) : Byte := BitVec.ofNat 8 ((i / 64 + 2) * (i % 64 / 8) + i % 8)
def natCtrl (i : Nat) : Byte := BitVec.ofNat 8 ((i / 8 + 2) * (i % 8))
/-- Table `t` is in memory and has the `n` bytes `f`. -/
structure Const (W : World) (m0 : Nat → Byte) (t n : Nat) (f : Nat → Byte) : Prop where
  ro : ∀ i w, i + w ≤ n → W.ro (W.glob t + i) w
  val : ∀ i, i < n → m0 (W.glob t + i) = f i
theorem Const.at {t n i : Nat} {f : Nat → Byte} (C : Const W m0 t n f) (E : Env W A P ops m0) (K : Kept W m0 m) (h : i < n) : m (W.glob t + i) = f i :=
  (E.byte K (C.ro i 1 (by omega)) (j := 0) (by decide)).trans (C.val i h)
theorem Const.top {t n : Nat} {f : Nat → Byte} (C : Const W m0 t n f) (E : Env W A P ops m0) (h : 0 < n) : W.glob t + n < 281474976710656 := (E.sep _ _ (C.ro 0 n (by omega)) h).2.2
structure Tab (W : World) (m0 : Nat → Byte) : Prop where
  mask : Const W m0 0 24 masks
  per : Const W m0 1 256 periodic
  shuf : Const W m0 2 384 natShuf
  ctrl : Const W m0 3 48 natCtrl

/-! ### One code of each lane -/
@[reducible] def rg (n : Nat) : Fin 32 := Fin.ofNat 32 n
/-- The register for code `t`, and the one after it. -/
@[reducible] def dst (t : Nat) : Nat := 16 + 2 * t % 8
def shr (w : Nat) (op : AMD64.Shi) (n : Nat) : AMD64.Zf := if w = 64 then .shi op n else .shil op 128 n
/-- How many bytes of the table the lookup sees. -/
def seen (w d : Nat) : Nat := if w = 64 ∨ d = 6 then 64 else if d = 5 then 32 else 16
def look (w d : Nat) : AMD64.Zf := if seen w d = 64 then .permb else .permbl (seen w d)
/-- The values of code `t` in all lanes: the code's bits go to the bottom of the byte, whose other bits do not matter. -/
def unitI (w d t : Nat) : List (Ln Lab) :=
  (if t * d % 8 = 0 then (if d = 7 then [.i (.avx (.reg .mov (rg (dst t)) (rg (t * d / 8)) 0 0))] else []) else
    .i (.avx (.reg (shr w .srlw (t * d % 8)) (rg (dst t)) (rg (t * d / 8)) 0 0)) :: if t * d % 8 + d ≤ 8 then [] else
      [.i (.avx (.reg (shr w .sllw (8 - t * d % 8)) (rg (dst t + 1)) (rg (t * d / 8 + 1)) 0 0)), .i (.avx (.tern w 228 (rg (dst t)) (rg (dst t + 1)) 0 (4 * (t * d % 8 - 2))))]) ++
  [.i (.avx (.reg (if d = 7 then .permi2b else look w d) (rg (dst t)) (if d = 7 then 10 else rg (if t * d % 8 = 0 then t * d / 8 else dst t)) (if d = 7 then 11 else 10) 0)),
   .i (.avx (.st w ⟨.dx, none, w * t, 0, .x1⟩ (rg (dst t))))]
def rowsI (w : Nat) : Nat → Nat → List (Ln Lab)
  | 0, _ => []
  | n + 1, r => .i (.avx (.ld w (rg r) ⟨.si, none, w * r, 0, .x1⟩)) :: rowsI w n (r + 1)
def unitsI (w d : Nat) : Nat → Nat → List (Ln Lab)
  | 0, _ => []
  | n + 1, t => unitI w d t ++ unitsI w d n (t + 1)
def loopI (w d : Nat) (l : Lab) : List (Ln Lab) := rowsI w d 0 ++ (unitsI w d 8 0 ++ [.i (.add .q .si .si (.i (w * d))), .i (.add .q .dx .dx (.i (8 * w))), .i (.dec .q .cx), .jcc .ne l, .jmp .advance])
/-- The names of the loops. -/
def lab (w d : Nat) : Lab × Lab := if w = 64 then (match d with | 2 => (.v512d2, .v512d2loop) | 3 => (.v512d3, .v512d3loop) | 4 => (.v512d4, .v512d4loop) | 5 => (.v512d5, .v512d5loop) | 6 => (.v512d6, .v512d6loop) | _ => (.v512d7loop, .v512d7loop))
  else match d with | 2 => (.v128d2, .v128d2loop) | 3 => (.v128d3, .v128d3loop) | 4 => (.v128d4, .v128d4loop) | 5 => (.v128d5, .v128d5loop) | 6 => (.v128d6, .v128d6loop) | _ => (.v128d7loop, .v128d7loop)
set_option maxRecDepth 20000 in
theorem code_loop (hw : w = 16 ∨ w = 64) (d2 : 2 ≤ d) (d7 : d ≤ 7) : code (lab w d).2 = loopI w d (lab w d).2 := by
  obtain rfl | rfl | rfl | rfl | rfl | rfl : d = 2 ∨ d = 3 ∨ d = 4 ∨ d = 5 ∨ d = 6 ∨ d = 7 := by omega
  all_goals rcases hw with rfl | rfl <;> rfl

/-! ### The code for the table -/
/-- The table's values are in `z10`, again and again, or in `z10` and `z11`. -/
def tabI (d : Nat) : List (Ln Lab) := match d with
  | 7 => [.i (.avx (.ld 64 10 ⟨.r12, none, 0, 0, .x1⟩)), .i (.avx (.ld 64 11 ⟨.r12, none, 64, 0, .x1⟩))]
  | 6 => [.i (.avx (.ld 64 10 ⟨.r12, none, 0, 0, .x1⟩))]
  | d => [.i (.mov .d .ax (.i (2 ^ 2 ^ d - 1))), .i (.avx (.kset 8 1 .ax)), .i (.avx (.ldk 10 1 ⟨.r12, none, 0, 0, .x1⟩)), .i (.avx (.ldgo 64 11 1 (64 * (d - 2)))), .i (.avx (.reg .permb 10 11 10 0))]
set_option maxRecDepth 20000 in
theorem code_tab (hw : w = 16 ∨ w = 64) (d2 : 2 ≤ d) (d6 : d ≤ 6) : code (lab w d).1 = tabI d ++ [.jmp (lab w d).2] := by
  obtain rfl | rfl | rfl | rfl | rfl : d = 2 ∨ d = 3 ∨ d = 4 ∨ d = 5 ∨ d = 6 := by omega
  all_goals rcases hw with rfl | rfl <;> rfl
set_option maxRecDepth 20000 in
theorem code_v512 : code .v512 = AMD64.vertI .fail .advance 9 ++ (AMD64.dispI (fun d => (lab 64 d).1) [2, 3, 4, 5, 6] ++ (tabI 7 ++ [.jmp (lab 64 7).2])) := rfl
set_option maxRecDepth 20000 in
theorem code_v128 : code .v128 = AMD64.vertI .fail .advance 7 ++ (AMD64.dispI (fun d => (lab 16 d).1) [2, 3, 4, 5, 6] ++ (tabI 7 ++ [.jmp (lab 16 7).2])) := rfl

/-! ### One code of each lane, proved -/
theorem rg_val {n : Nat} (h : n < 32) : (rg n).val = n := Nat.mod_eq_of_lt h
theorem rg_ne {a b : Nat} (ha : a < 32) (hb : b < 32) (h : a ≠ b) : rg a ≠ rg b := fun e => h (by have := congrArg Fin.val e; rwa [rg_val ha, rg_val hb] at this)
theorem setz_eq {z : Zs} {r : Fin 32} {v : BitVec 512} : (z.setz r v).z r = v := ite_eq_left rfl
theorem setz_ne {z : Zs} {r x : Fin 32} {v : BitVec 512} (h : x ≠ r) : (z.setz r v).z x = z.z x := ite_eq_right h
theorem code_low {R : Nat → Byte} {B : Byte} (d8 : d ≤ 8) (t8 : t < 8) (h : ∀ i, i < d → B.getLsbD i = (R ((t * d + i) / 8)).getLsbD ((t * d + i) % 8)) : B.toNat % 2 ^ d = le R 0 d / 2 ^ (t * d) % 2 ^ d := by
  apply Nat.eq_of_testBit_eq; intro i
  rw [Nat.testBit_mod_two_pow, Nat.testBit_mod_two_pow, Nat.testBit_div_two_pow, Nat.add_comm i]
  by_cases e : i < d
  · have : t * d ≤ 7 * d := Nat.mul_le_mul_right d (by omega)
    refine congrArg _ ((h i e).trans ?_)
    rw [Nat.testBit_eq_decide_div_mod_eq, bit_le (by omega), BitVec.getLsbD, Nat.testBit_eq_decide_div_mod_eq]
  · simp [e]
theorem shr_at {op : AMD64.Shi} {q j : Nat} {D a b : BitVec 512} {k : BitVec 64} (hw : w = 16 ∨ w = 64) (hj : j < w) : el 8 ((shr w op q).op D a b k) j = el 8 (AMD64.shi op a q) j := by
  rcases hw with rfl | rfl
  · exact low_el (w := 16) hj
  · rfl
/-- The table's values, as the lookup finds them. -/
def Held (d : Nat) (T : Nat → Byte) (z : Fin 32 → BitVec 512) : Prop :=
  if d = 7 then ∀ j, j < 64 → el 8 (z 10) j = T j ∧ el 8 (z 11) j = T (64 + j) else ∀ j, j < 64 → el 8 (z 10) j = T (j % 2 ^ d)
theorem perm_at {n j : Nat} {c x : BitVec 512} (hn : n ≤ 64) (hj : j < n) : el 8 (AMD64.perm 8 n c x) j = el 8 x ((el 8 c j).toNat % n) := el_els (by decide) (by omega) hj
theorem look_at {X D z10 z11 : BitVec 512} {k : BitVec 64} {j : Nat} (hw : w = 16 ∨ w = 64) (d2 : 2 ≤ d) (d6 : d ≤ 6) (H : ∀ j, j < 64 → el 8 z10 j = T (j % 2 ^ d)) (hj : j < w) : el 8 ((look w d).op D X z10 k) j = T ((el 8 X j).toNat % 2 ^ d) := by
  have sn : (look w d).op D X z10 k = AMD64.perm 8 (seen w d) X z10 := by
    unfold look; split
    · next h => rw [h]; rfl
    · rfl
  have s1 : seen w d ≤ 64 ∧ j < seen w d ∧ 0 < seen w d ∧ 2 ^ d ∣ seen w d := by
    unfold seen
    obtain rfl | rfl | rfl | rfl | rfl : d = 2 ∨ d = 3 ∨ d = 4 ∨ d = 5 ∨ d = 6 := by omega
    all_goals rcases hw with rfl | rfl <;> refine ⟨by decide, ?_, by decide, by decide⟩ <;> simp <;> omega
  have lt := Nat.mod_lt (el 8 X j).toNat s1.2.2.1
  rw [sn, perm_at s1.1 s1.2.1, H _ (by omega), Nat.mod_mod_of_dvd _ s1.2.2.2]
theorem look7_at {X z10 z11 : BitVec 512} {j : Nat} (H : ∀ j, j < 64 → el 8 z10 j = T j ∧ el 8 z11 j = T (64 + j)) (hj : j < 64) : el 8 (AMD64.permi2b X z10 z11) j = T ((el 8 X j).toNat % 2 ^ 7) := by
  refine (el_els (by decide) (by decide) hj).trans ?_
  dsimp only
  split
  · exact (H _ ‹_›).1
  · rw [(H _ (by omega)).2]; congr 1; omega
/-- The table with the masks for `VPTERNLOGD`. -/
theorem Tab.masks (TB : Tab W m0) (E : Env W A P ops m0) (K : Kept W m0 m) {q j i : Nat} (hq : 2 ≤ q) (q8 : q < 8) (hj : j < 64) (hi : i < 8) :
    (el 8 (AMD64.all 32 (BitVec.ofNat 32 (le m (W.glob 0 + 4 * (q - 2)) 4))) j).getLsbD i = decide (i < 8 - q) := by
  have e : m (W.glob 0 + (4 * (q - 2) + j % 4)) = Huffman.AVX512.masks (4 * (q - 2) + j % 4) := TB.mask.at E K (by omega)
  rw [all4 hj, Nat.add_assoc, e, Huffman.AVX512.masks, show 6 - (4 * (q - 2) + j % 4) / 4 = 8 - q by omega, BitVec.getLsbD_ofNat, Nat.testBit_two_pow_sub_one]; simp [hi]
theorem unit_ok (E : Env W A P ops m0) (TB : Tab W m0) (K : Kept W m0 s.m) (hw : w = 16 ∨ w = 64) (d2 : 2 ≤ d) (d7 : d ≤ 7) (t8 : t < 8) {R : Nat → Nat → Byte}
    (H : Held d T s.zs.z) (Rw : ∀ r, r < d → ∀ j, j < w → el 8 (s.zs.z (rg r)) j = R r j) (wr : Wr W (s.dx + w * t) w) (lt : s.dx + w * t < 18446744073709551616)
    (g : ∀ zs f, (∀ r : Fin 32, r.val < 16 → zs.z r = s.zs.z r) → (∀ j, j < w → f j = T (le (fun r => R r j) 0 d / 2 ^ (t * d) % 2 ^ d)) → Run code W Q c' { s with zs := zs, m := put s.m (s.dx + w * t) w f }) :
    Run code W Q (unitI w d t ++ c') s := by
  have td : t * d ≤ 7 * d := Nat.mul_le_mul_right d (by omega)
  have ht : dst t = 16 + 2 * t % 8 := rfl
  have tt := TB.mask.top E (by decide)
  -- the end, where the codes are in register `x`
  have last : ∀ (zs : Zs) (x : Nat), x = (if d = 7 then dst t else if t * d % 8 = 0 then t * d / 8 else dst t) → (∀ r : Fin 32, r.val < 16 → zs.z r = s.zs.z r) →
      (∀ j, j < w → (el 8 (zs.z (rg x)) j).toNat % 2 ^ d = le (fun r => R r j) 0 d / 2 ^ (t * d) % 2 ^ d) →
      Run code W Q (.i (.avx (.reg (if d = 7 then .permi2b else look w d) (rg (dst t)) (if d = 7 then 10 else rg (if t * d % 8 = 0 then t * d / 8 else dst t)) (if d = 7 then 11 else 10) 0)) ::
        .i (.avx (.st w ⟨.dx, none, w * t, 0, .x1⟩ (rg (dst t)))) :: c') { s with zs := zs } := fun zs x hx old hv => by
    z1
    zo wr
    refine g _ _ (fun r hr => ?_) fun j hj => ?_
    · rw [setz_ne (fun e => by rw [e, rg_val (by omega)] at hr; omega)]; exact old r hr
    · rw [setz_eq, ← hv j hj]
      by_cases c : d = 7
      · subst c
        simp only [ite_true] at hx ⊢
        unfold Held at H; rw [ite_eq_left rfl] at H
        rw [hx]
        refine look7_at (fun j hj => ?_) (by omega)
        rw [old 10 (by decide), old 11 (by decide)]; exact H j hj
      · unfold Held at H; rw [ite_eq_right c] at H
        simp only [c, ite_false] at hx ⊢
        rw [hx]
        exact look_at (z11 := 0) hw d2 (by omega) (fun j hj => by rw [old 10 (by decide)]; exact H j hj) hj
  have old : ∀ (v : BitVec 512) (r : Fin 32), r.val < 16 → (s.zs.setz (rg (dst t)) v).z r = s.zs.z r := fun v r hr => setz_ne fun e => by rw [e, rg_val (by omega)] at hr; omega
  unfold unitI
  by_cases c0 : t * d % 8 = 0
  · have cd : ∀ j, j < w → (el 8 (s.zs.z (rg (t * d / 8))) j).toNat % 2 ^ d = le (fun r => R r j) 0 d / 2 ^ (t * d) % 2 ^ d := fun j hj => code_low (by omega) t8 fun i hi => by
      rw [Rw _ (by omega) j hj, show (t * d + i) / 8 = t * d / 8 by omega, show (t * d + i) % 8 = i by omega]
    rw [ite_eq_left c0]
    by_cases c : d = 7
    · rw [ite_eq_left c]; simp only [List.cons_append, List.nil_append]
      z1
      exact last _ (dst t) (ite_eq_left c).symm (old _) fun j hj => by rw [setz_eq]; exact cd j hj
    · rw [ite_eq_right c]; simp only [List.nil_append]
      exact last s.zs (t * d / 8) (by rw [ite_eq_right c, ite_eq_left c0]) (fun _ _ => rfl) cd
  · rw [ite_eq_right c0]; simp only [List.cons_append, List.append_assoc]
    have x0 : dst t = if d = 7 then dst t else if t * d % 8 = 0 then t * d / 8 else dst t := by rw [ite_eq_right c0]; exact (ite_self _).symm
    z1
    by_cases c1 : t * d % 8 + d ≤ 8
    · rw [ite_eq_left c1]; simp only [List.nil_append]
      refine last _ (dst t) x0 (old _) fun j hj => code_low (by omega) t8 fun i hi => ?_
      rw [setz_eq, shr_at hw hj, srlw_bit (by omega) (by omega), Rw _ (by omega) j hj, show (t * d + i) / 8 = t * d / 8 by omega, show (t * d + i) % 8 = i + t * d % 8 by omega]
    · rw [ite_eq_right c1]; simp only [List.cons_append, List.nil_append]
      z1
      zo .inr (.inr (TB.mask.ro _ _ (by omega)))
      refine last _ (dst t) x0 (fun r hr => ?_) fun j hj => code_low (by omega) t8 fun i hi => ?_
      · rw [setz_ne fun e => by rw [e, rg_val (by omega)] at hr; omega, setz_ne fun e => by rw [e, rg_val (by omega)] at hr; omega]; exact old _ r hr
      · have ne : rg (dst t) ≠ rg (dst t + 1) := rg_ne (by omega) (by omega) (by omega)
        have ne2 : rg (t * d / 8 + 1) ≠ rg (dst t) := rg_ne (by omega) (by omega) (by omega)
        rw [setz_eq, low_el hj, tern_bit (by omega) (by omega), TB.masks E K (by omega) (by omega) (by omega) (by omega), setz_ne ne, setz_eq, setz_eq, setz_ne ne2, shr_at hw hj, shr_at hw hj]
        by_cases c2 : i < 8 - t * d % 8
        · rw [ite_eq_left (decide_eq_true c2), srlw_bit (by omega) (by omega), Rw _ (by omega) j hj, show (t * d + i) / 8 = t * d / 8 by omega, show (t * d + i) % 8 = i + t * d % 8 by omega]
        · rw [ite_eq_right (by rw [decide_eq_false c2]; decide), sllw_bit (by omega) (by omega) (by omega), Rw _ (by omega) j hj, show (t * d + i) / 8 = t * d / 8 + 1 by omega, show (t * d + i) % 8 = i - (8 - t * d % 8) by omega]

/-! ### The loop -/
variable {K : Nat}
theorem Held.of {z z' : Fin 32 → BitVec 512} (H : Held d T z) (h : ∀ r : Fin 32, 10 ≤ r.val → r.val < 14 → z' r = z r) : Held d T z' := by
  unfold Held at *; rw [h 10 (by decide) (by decide), h 11 (by decide) (by decide)]; exact H
/-- Row `r` of block `b`. -/
abbrev rowAt (P : Prog) (o : Op) (w b r j : Nat) : Byte := row (o.region P) w o.d b j r
theorem units_ok (H : Flat W A P ops m0 m o w K) (TB : Tab W m0) (d2 : 2 ≤ o.d) (hb : b < K) : ∀ (n : Nat) {t : Nat} {s : St}, t + n = 8 → Held o.d T s.zs.z → (∀ r, r < o.d → ∀ j, j < w → el 8 (s.zs.z (rg r)) j = rowAt P o w b r j) →
    s.dx = o.at A + 8 * w * b → s.m = put m (o.at A) (8 * w * b + w * t) (vals P o w T) →
    (∀ zs, Held o.d T zs.z → Run code W Q c' { s with zs := zs, m := put m (o.at A) (8 * w * b + 8 * w) (vals P o w T) }) → Run code W Q (unitsI w o.d n t ++ c') s
  | 0, t, s, ht, h, _, _, hm, g => by
    have := g s.zs h
    rw [show 8 * w * b + 8 * w = 8 * w * b + w * t by rw [show t = 8 by omega, Nat.mul_comm w 8], ← hm] at this
    exact this
  | n + 1, t, s, ht, h, Rw, dx, hm, g => by
    have hw := H.hw; have rg' := (H.region hb).1; have out := H.E.out H.fits; have top := H.E.outTop H.fits; have d8 := H.d
    have wt : w * t + w ≤ 8 * w := by rw [← Nat.mul_succ, Nat.mul_comm]; exact Nat.mul_le_mul_right w (by omega)
    have K' : Kept W m0 s.m := by rw [hm]; exact out.kept H.kp (by omega)
    unfold unitsI; rw [List.append_assoc]
    refine unit_ok H.E TB K' hw d2 (by omega) (by omega) h (R := rowAt P o w b) Rw (out.wr (by omega) (by omega) (by omega)) (by omega) fun zs f h1 h2 => ?_
    refine units_ok H TB d2 hb n (t := t + 1) (s := { s with zs := zs, m := put s.m (s.dx + w * t) w f }) (by omega) (h.of fun r _ hr => h1 r (by omega)) (fun r hr j hj => ?_) (by exact dx) ?_ (by exact g)
    · dsimp only; rw [h1 _ (by rw [rg_val (by omega)]; omega)]; exact Rw r hr j hj
    · dsimp only
      rw [put_more hm (by omega) (w := w) (f := vals P o w T) fun x hx => ?_, Nat.mul_succ, Nat.add_assoc]
      rw [h2 x hx, vals, Nat.mul_comm w t, vert_code hw (by omega) hx]
theorem rows_ok (H : Flat W A P ops m0 m o w K) (hb : b < K) : ∀ (n : Nat) {r : Nat} {s : St}, r + n = o.d → Kept W m0 s.m → s.si = A.blk + o.bm + b * (w * o.d) → Held o.d T s.zs.z → (∀ r', r' < r → ∀ j, j < w → el 8 (s.zs.z (rg r')) j = rowAt P o w b r' j) →
    (∀ zs, Held o.d T zs.z → (∀ r, r < o.d → ∀ j, j < w → el 8 (zs.z (rg r)) j = rowAt P o w b r j) → Run code W Q c' { s with zs := zs }) → Run code W Q (rowsI w n r ++ c') s
  | 0, r, s, hr, _, _, h, Rw, g => g s.zs h (by rw [show r = o.d by omega] at Rw; exact Rw)
  | n + 1, r, s, hr, K', si, h, Rw, g => by
    have hw := H.hw; have d8 := H.d
    obtain ⟨ro, val, top⟩ := H.rd hb K' (a := s.si + w * r) (r := r) (di := 0) (z := w) (by omega) (by rw [si, Nat.mul_comm r]; rfl) (by omega) (by omega)
    unfold rowsI; rw [List.cons_append]
    zr ro
    refine rows_ok H hb n (r := r + 1) (s := { s with zs := s.zs.setz (rg r) (vec w fun i => s.m (s.si + w * r + i)) }) (by omega) (by exact K') (by exact si) (h.of fun x hx _ => setz_ne fun e => by rw [e, rg_val (by omega)] at hx; omega) (fun r' h' j hj => ?_) (by exact g)
    by_cases e : r' = r
    · dsimp only; rw [e, setz_eq, el_vec (by omega), ite_eq_left hj, val j hj, Nat.zero_add]
    · dsimp only; rw [setz_ne (rg_ne (by omega) (by omega) e)]; exact Rw r' (by omega) j hj
theorem vloop_ok {l : Lab} (hc : code l = loopI w o.d l) (H : Flat W A P ops m0 m o w K) (TB : Tab W m0) (d2 : 2 ≤ o.d) (g : Goes W Q A P n k (put m (o.at A) o.k (vals P o w T))) :
    ∀ (r : Nat) {b : Nat} {s : St}, s.cx = r → 0 < r → b + r = K → Fixed A P n k s → s.si = A.blk + o.bm + b * (w * o.d) → s.dx = o.at A + 8 * w * b → Held o.d T s.zs.z → s.m = put m (o.at A) (8 * w * b) (vals P o w T) → Run code W Q (code l) s := by
  intro r
  induction r with
  | zero => intro b s _ h; exact absurd h (Nat.lt_irrefl 0)
  | succ r ih =>
    intro b s hr _ hb F si dx h hm
    have rg' := H.region (b := b) (by omega); have top := H.E.outTop H.fits; have bt := H.E.top; have bm := H.bm; have lt := H.lt; have hk := H.k
    have wd : w * o.d ≤ 64 * 7 := Nat.mul_le_mul (by have := H.hw; omega) (by have := H.d; omega)
    have hK : K ≤ o.k := by rw [hk]; exact Nat.le_mul_of_pos_left _ (by have := H.hw; omega)
    have K' : Kept W m0 s.m := by rw [hm]; exact (H.E.out H.fits).kept H.kp (by omega)
    rw [hc]; unfold loopI
    refine rows_ok H (by omega) o.d (by omega) K' si h (fun r' h' => by omega) fun zs h Rw => ?_
    refine units_ok H TB d2 (b := b) (by omega) 8 (t := 0) rfl (by exact h) (by exact Rw) (by exact dx) (by exact hm) fun zs h => ?_
    dsimp only
    x1; x1; x1; xj c
    · refine ih (b := b + 1) (by dsimp only; omega) (by omega) (by omega) (fixed F) ?_ ?_ h ?_
      · dsimp only; rw [si, Nat.add_mul, Nat.one_mul, Nat.add_assoc]
      · dsimp only; rw [dx, Nat.mul_add, Nat.mul_one, Nat.add_assoc]
      · dsimp only; rw [Nat.mul_add, Nat.mul_one]
    · refine .jmp (g _ (fixed F) ?_)
      dsimp only; rw [hk, show K = b + 1 by omega, Nat.mul_add, Nat.mul_one]

/-! ### Before the loop -/
/-- The table of values from `r12` on. -/
def Values (W : World) (d : Nat) (T : Nat → Byte) (s : St) : Prop := ∀ i z, 0 < z → i + z ≤ 2 ^ d → W.ro (s.r12 + i) z ∧ (∀ j, j < z → s.m (s.r12 + i + j) = T (i + j)) ∧ s.r12 + i + z < 562949953421312
theorem low_all {z : Nat} : Low (BitVec.ofNat 64 (2 ^ z - 1)) z := fun i hi => by
  rw [BitVec.getLsbD_ofNat, Nat.testBit_two_pow_sub_one]; simp [hi]
/-- Up to 32 values are loaded by a mask, and then repeated. -/
theorem short_ok (E : Env W A P ops m0) (TB : Tab W m0) (K : Kept W m0 s.m) (d2 : 2 ≤ d) (d5 : d ≤ 5) (V : Values W d T s) {v : Nat} (hv : v = 2 ^ 2 ^ d - 1) (v32 : v < 4294967296)
    (g : ∀ zs, Held d T zs.z → Run code W Q c' { s with ax := v, zs := zs }) :
    Run code W Q (.i (.mov .d .ax (.i v)) :: .i (.avx (.kset 8 1 .ax)) :: .i (.avx (.ldk 10 1 ⟨.r12, none, 0, 0, .x1⟩)) :: .i (.avx (.ldgo 64 11 1 (64 * (d - 2)))) :: .i (.avx (.reg .permb 10 11 10 0)) :: c') s := by
  have p5 : 2 ^ d ≤ 32 := show 2 ^ d ≤ 2 ^ 5 from Nat.pow_le_pow_right (by decide) d5
  have p0 := Nat.two_pow_pos d
  have t0 := (V 0 1 (by decide) (by omega)).2.2; have pt := TB.per.top E (by decide)
  have lo : Low (BitVec.ofNat 64 v) (2 ^ d) := by rw [hv]; exact low_all
  x1; z1
  zo fun i hi hb => .inr (.inr (V i 1 (by decide) (by have := of_decide_eq_true ((lo i hi).symm.trans hb); omega)).1)
  zo .inr (.inr (TB.per.ro _ _ (by omega)))
  z1
  refine g _ ?_
  unfold Held; rw [ite_eq_right (by omega)]
  intro j hj
  have jl : j % 2 ^ d < 2 ^ d := Nat.mod_lt _ p0
  have e1 : (el 8 (vec 64 fun i => s.m (W.glob 1 + 64 * (d - 2) + i)) j).toNat % 64 = j % 2 ^ d := by
    rw [el_vec hj, ite_eq_left hj, Nat.add_assoc, TB.per.at E K (by omega), periodic, show (64 * (d - 2) + j) % 64 = j by omega, show (64 * (d - 2) + j) / 64 + 2 = d by omega, BitVec.toNat_ofNat]; omega
  refine (perm_at (n := 64) (by decide) hj).trans ?_
  refine (congrArg _ e1).trans ?_
  refine (el_els (by decide) (by decide) (by omega)).trans ((ite_eq_left ((lo _ (by omega)).trans (decide_eq_true jl))).trans ?_)
  have := (V (j % 2 ^ d) 1 (by decide) (by omega)).2.1 0 (by decide); simpa using this
theorem tab_ok (E : Env W A P ops m0) (TB : Tab W m0) (K : Kept W m0 s.m) (d2 : 2 ≤ d) (d7 : d ≤ 7) (V : Values W d T s) (g : ∀ a zs, Held d T zs.z → Run code W Q c' { s with ax := a, zs := zs }) : Run code W Q (tabI d ++ c') s := by
  obtain rfl | rfl | rfl | rfl | rfl | rfl : d = 2 ∨ d = 3 ∨ d = 4 ∨ d = 5 ∨ d = 6 ∨ d = 7 := by omega
  iterate 4 exact short_ok E TB K (by decide) (by decide) V (by decide) (by decide) (g _)
  · obtain ⟨r0, v0, t0⟩ := V 0 64 (by decide) (by decide)
    simp only [tabI, List.cons_append, List.nil_append]; simp only [Nat.add_zero, Nat.zero_add] at r0 v0 t0
    zr r0
    refine g s.ax _ ?_
    unfold Held; rw [ite_eq_right (by decide)]; intro j hj
    refine (el_vec hj).trans ((ite_eq_left hj).trans ((v0 j hj).trans (congrArg T ?_))); omega
  · obtain ⟨r0, v0, t0⟩ := V 0 64 (by decide) (by decide); obtain ⟨r1, v1, t1⟩ := V 64 64 (by decide) (by decide)
    simp only [tabI, List.cons_append, List.nil_append]; simp only [Nat.add_zero, Nat.zero_add] at r0 v0 t0
    zr r0; zr r1
    refine g s.ax _ ?_
    unfold Held; rw [ite_eq_left rfl]; intro j hj
    exact ⟨(el_vec hj).trans ((ite_eq_left hj).trans (v0 j hj)), (el_vec hj).trans ((ite_eq_left hj).trans (v1 j hj))⟩
/-- The values that a step may read are in memory. -/
theorem values_ok (E : Env W A P ops m0) (K : Kept W m0 s.m) (T : o.table P) (r12 : s.r12 = A.rank + o.p) : Values W o.d (tabOf A o m0) s := fun i z h0 h => by
  obtain ⟨h1, h2⟩ := T
  obtain ⟨t, ht⟩ := Option.isSome_iff_exists.mp h1
  have r := (E.some t ht).1 (A.rank + o.p + i) z (by omega) (by omega)
  have top := (E.sep _ _ r h0).2.2
  rw [r12]; exact ⟨r, fun j hj => (E.byte K r hj).trans (congrArg m0 (by omega)), by omega⟩
/-- One jump for each number of bits, and what they jump to: the table, and the loop. -/
theorem go_ok (H : Flat W A P ops m0 m o w (o.k / (8 * w))) (TB : Tab W m0) (d2 : 2 ≤ o.d) (tb : o.table P) (h0 : 0 < o.k / (8 * w)) (g : Goes W Q A P n k (put m (o.at A) o.k (vals P o w (tabOf A o m0)))) (F : Fixed A P n k s)
    (dx : s.dx = o.at A) (cx : s.cx = o.k / (8 * w)) (si : s.si = A.blk + o.bm) (r12 : s.r12 = A.rank + o.p) (r11 : s.r11 = o.d) (hm : s.m = m) :
    Run code W Q (AMD64.dispI (fun d => (lab w d).1) [2, 3, 4, 5, 6] ++ (tabI 7 ++ [.jmp (lab w 7).2])) s := by
  have d7 : o.d ≤ 7 := by have := H.d; omega
  have go : ∀ z cf lf, Run code W Q (tabI o.d ++ [.jmp (lab w o.d).2]) { s with zf := z, cf := cf, lf := lf } := fun z cf lf => by
    have K' : Kept W m0 s.m := by rw [hm]; exact H.kp
    refine tab_ok H.E TB (by exact K') d2 d7 (T := tabOf A o m0) (by exact values_ok H.E (s := s) K' tb r12) fun a zs h => ?_
    exact .jmp (vloop_ok (code_loop H.hw d2 d7) H TB d2 g _ (b := 0) rfl (by dsimp only; omega) (by dsimp only; omega) (fixed F) (by dsimp only; omega) (by dsimp only; omega) h (by dsimp only; rw [hm, Nat.mul_zero, put_nil]))
  refine AMD64.disp_ok _ (by omega) (by decide) (fun d hd e z cf lf => ?_) fun hn z cf lf => ?_
  · obtain rfl : d = o.d := e.symm.trans r11
    have d6 : o.d ≤ 6 := by simp only [List.mem_cons, List.not_mem_nil, or_false] at hd; omega
    rw [code_tab H.hw d2 d6]; exact go _ _ _
  · have e : o.d = 7 := by simp only [List.mem_cons, List.not_mem_nil, or_false, forall_eq_or_imp, forall_eq] at hn; omega
    have := go z cf lf; rwa [e] at this
theorem Fixed.same {u : St} (F : Fixed A P n k s) (S : AMD64.Same s u) : Fixed A P n k u := ⟨S.di.trans F.di, S.bx.trans F.bx, S.r13.trans F.r13, S.r8.trans F.r8, S.r10.trans F.r10⟩
theorem vert_ok (E : Env W A P ops m0) (TB : Tab W m0) (K : Kept W m0 m) (hk : k < ops.length) (R : Rec m0 (A.ops + 32 * k) o) (fits : o.Fits P) {q : Nat} (kd : o.kind = 3 ∧ w = 64 ∧ q = 9 ∨ o.kind = 4 ∧ w = 16 ∧ q = 7)
    (g : Did W Q A P ops.length k m o) (b : Fails W Q A P ops.length k m0 o) (B : Begun A P ops.length k m o s) :
    Run code W Q (AMD64.vertI .fail .advance q ++ (AMD64.dispI (fun d => (lab w d).1) [2, 3, 4, 5, 6] ++ (tabI 7 ++ [.jmp (lab w 7).2]))) s := by
  obtain ⟨F, dx, cx, si, r9, r14, hm⟩ := B
  subst hm
  exact AMD64.vertI_ok E K hk R fits kd (fun u S => F.same S) g b F.di F.bx cx si r9 r14 fun H d2 tb h0 g u S e1 e2 e3 e4 e5 e6 _ => go_ok H TB d2 tb h0 g (F.same S) (e1.trans dx) e2 e3 e4 e5 e6
theorem v512_ok (E : Env W A P ops m0) (T : Tab W m0) (K : Kept W m0 m) (hk : k < ops.length) (R : Rec m0 (A.ops + 32 * k) o) (fits : o.Fits P) (kd : o.kind = 3)
    (g : Did W Q A P ops.length k m o) (b : Fails W Q A P ops.length k m0 o) (B : Begun A P ops.length k m o s) : Run code W Q (code .v512) s := by
  rw [code_v512]; exact vert_ok E T K hk R fits (.inl ⟨kd, rfl, rfl⟩) g b B
theorem v128_ok (E : Env W A P ops m0) (T : Tab W m0) (K : Kept W m0 m) (hk : k < ops.length) (R : Rec m0 (A.ops + 32 * k) o) (fits : o.Fits P) (kd : o.kind = 4)
    (g : Did W Q A P ops.length k m o) (b : Fails W Q A P ops.length k m0 o) (B : Begun A P ops.length k m o s) : Run code W Q (code .v128) s := by
  rw [code_v128]; exact vert_ok E T K hk R fits (.inr ⟨kd, rfl, rfl⟩) g b B
end Minlz.Huffman.AVX512
