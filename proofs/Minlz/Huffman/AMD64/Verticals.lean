import Minlz.Huffman.AMD64.Flat
import Minlz.Huffman.Vertical
/-! The Huffman decoder on amd64: vertical flat codes. There are 12 loops, for 2 to 7 bits in blocks of 16 and of 64 lanes. `codesI`, `lookI` and `body` print them all. -/
namespace Minlz.Huffman.AMD64
open Minlz.Asm
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {P : Prog} {ops : List Op} {n k : Nat} {m0 m : Nat → Byte} {Q : St → Prop} {o : Op} {c' : List (Ln Lab)} {s : St} {V : Nat → Nat → Byte} {T : Nat → Byte} {d z t w off b : Nat} {v : Nat → Byte}

/-! ### Masks -/
/-- The register that has a mask, if there is one. Otherwise it comes from memory. -/
def mreg : Nat → Nat → Option Nat
  | 5, 31 => some 9 | 5, 7 => some 10 | 5, 24 => some 11 | 5, 1 => some 12 | 5, 30 => some 13
  | 4, 15 => some 6
  | 3, 7 => some 5 | 3, 3 => some 6 | 3, 4 => some 7 | 3, 1 => some 8 | 3, 6 => some 9
  | 2, 3 => some 4
  | _, _ => none
/-- The masks that have one, in the order in which the code loads them. -/
def mlist : Nat → List Nat | 5 => [31, 7, 24, 1, 30] | 4 => [15] | 3 => [7, 3, 4, 1, 6] | 2 => [3] | _ => []
theorem mreg_mem {M r : Nat} (h : mreg d M = some r) : M ∈ mlist d ∧ 4 ≤ r ∧ r < 14 := by
  unfold mreg at h; split at h <;> cases h <;> decide
def fillAt (M : Nat) : Nat := 8896 + 32 * fills.idxOf M
/-- The table of constants has the byte `M`. -/
def Fill (M : Nat) : Prop := fills.getD (fills.idxOf M) 0 = M ∧ fills.idxOf M < 21
instance {M : Nat} : Decidable (Fill M) := inferInstanceAs (Decidable (_ ∧ _))
theorem decTab_fill {M j : Nat} (h : Fill M) (hj : j < 32) : decTab (fillAt M + j) = BitVec.ofNat 8 M := by
  obtain ⟨h1, h2⟩ := h
  unfold decTab fillAt
  rw [ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_right (by omega), show (8896 + 32 * fills.idxOf M + j - 8896) / 32 = fills.idxOf M by omega, h1]
def Masks (d : Nat) (V : Nat → Nat → Byte) : Prop := ∀ M r, mreg d M = some r → ∀ j, j < 32 → V r j = BitVec.ofNat 8 M
def andI (d z dst src M : Nat) : Ln Lab := match mreg d M with
  | some r => bin .and z dst src r
  | none => .i (.avx2 (.binm .and z (yx dst) (yx src) ⟨.r8, none, fillAt M, 0, .x1⟩))
theorem andI_ok (E : Env W A P ops m0) (TB : Tab W m0) (K : Kept W m0 m) (r8 : s.r8 = W.glob 0) (hz : z = 32 ∨ z = 16) {dst src M : Nat} (h1 : dst < 32) (h2 : src < 32) (F : Fill M) (Mk : Masks d V)
    (g : Run code W Q c' (vst s (upd V dst fun j => if j < z then V src j &&& BitVec.ofNat 8 M else 0) m)) : Run code W Q (andI d z dst src M :: c') (vst s V m) := by
  unfold andI
  split
  · rename_i r h
    refine bin_ok h1 h2 (by have := mreg_mem h; omega) ?_
    refine Eq.mp (congrArg (fun f => Run code W Q c' (vst s (upd V dst f) m)) (funext fun j => ?_)) g
    split
    · rw [Yf.op]; dsimp only; rw [Mk M r h j (by omega)]
    · rfl
  · have tt := TB.top E; have f2 := F.2
    have e : s.r8 + fillAt M = W.glob 0 + fillAt M := by rw [r8]
    have l : fillAt M + 32 ≤ 9568 := by unfold fillAt; omega
    refine .i ?_ ?_
    · dsimp only [ok, Y.ok, Rd, St.get, St.idx, Sc.mul, St.ea]; nw; exact .inr (.inr (TB.rd _ e (by omega)))
    · dsimp only [next, Y.next]; rw [vst_get h2, vst_set h1]
      dsimp only [St.get, St.idx, Sc.mul, St.ea]; nw
      refine Eq.mp (congrArg (fun f => Run code W Q c' (vst s (upd V dst f) m)) (funext fun j => ?_)) g
      split
      · rw [Yf.op]; dsimp only; rw [TB.at E K _ e (by omega), decTab_fill F (by omega)]
      · rfl
theorem fill_ok : ∀ d, d < 8 → 2 ≤ d → Fill (2 ^ d - 1) ∧ ∀ t, t < 8 → 8 < t * d % 8 + d → Fill (255 / 2 ^ (t * d % 8)) ∧ Fill (2 ^ d - 2 ^ (8 - t * d % 8)) := by decide
theorem mask_low : ∀ d, d < 8 → ∀ i, i < 8 → (BitVec.ofNat 8 (2 ^ d - 1)).getLsbD i = decide (i < d) := by decide
theorem mask_r : ∀ q, q < 8 → ∀ i, i < 8 → (BitVec.ofNat 8 (255 / 2 ^ q)).getLsbD i = decide (i < 8 - q) := by decide
theorem mask_l : ∀ q, q < 8 → ∀ d, d < 8 → 8 < q + d → ∀ i, i < 8 → (BitVec.ofNat 8 (2 ^ d - 2 ^ (8 - q))).getLsbD i = decide (8 - q ≤ i ∧ i < d) := by decide

/-! ### The codes -/
/-- For 7 bits the code loads each row where it needs it. Otherwise the rows are in registers, from `tmp d` on. -/
def ldc (d z w off r dst : Nat) : List (Ln Lab) := if d = 7 then [ldv z dst (w * r + off)] else []
def src (d r dst : Nat) : Nat := if d = 7 then dst else tmp d + r
/-- Codes `t` of `z` lanes, from lane `off` on. -/
def codesI (d z w off t : Nat) : List (Ln Lab) := ldc d z w off (t * d / 8) 0 ++
  if t * d % 8 = 0 then [andI d z 0 (src d (t * d / 8) 0) (2 ^ d - 1)]
  else shi false z (t * d % 8) 0 (src d (t * d / 8) 0) :: if t * d % 8 + d ≤ 8 then [andI d z 0 0 (2 ^ d - 1)]
    else andI d z 0 0 (255 / 2 ^ (t * d % 8)) :: (ldc d z w off (t * d / 8 + 1) 1 ++
      [shi true z (8 - t * d % 8) 1 (src d (t * d / 8 + 1) 1), andI d z 1 1 (2 ^ d - 2 ^ (8 - t * d % 8)), bin .or z 0 0 1])
/-- Where the rows are: `R r j` is byte `j` of row `r`. -/
structure Rows (W : World) (s : St) (V : Nat → Nat → Byte) (m : Nat → Byte) (d z w off : Nat) (R : Nat → Nat → Byte) : Prop where
  reg : d ≠ 7 → ∀ r, r < d → ∀ j, j < z → V (tmp d + r) j = R r j
  mem : d = 7 → ∀ r, r < d → W.ro (s.si + (w * r + off)) z ∧ (∀ j, j < z → m (s.si + (w * r + off) + j) = R r j) ∧ s.si + (w * r + off) < 18446744073709551616
theorem tmp_le (h : d ≤ 7) : 2 ≤ tmp d ∧ tmp d ≤ 8 := by unfold tmp; split <;> omega
theorem ldc_ok {R : Nat → Nat → Byte} (hz : z = 32 ∨ z = 16) (d7 : d ≤ 7) (H : Rows W s V m d z w off R) {r dst : Nat} (hr : r < d) (hd : dst < 2)
    (g : ∀ V', (∀ i, i ≠ dst → V' i = V i) → src d r dst < 32 → (∀ j, j < z → V' (src d r dst) j = R r j) → Run code W Q c' (vst s V' m)) : Run code W Q (ldc d z w off r dst ++ c') (vst s V m) := by
  have tl := tmp_le d7
  unfold ldc
  by_cases c : d = 7
  · obtain ⟨h1, h2, h3⟩ := H.mem c r hr
    have e : src d r dst = dst := by unfold src; rw [ite_eq_left c]
    rw [ite_eq_left c]
    refine ldv_ok hz (by omega) h1 h3 fun f hf => g _ (fun i hi => upd_ne hi) (by omega) fun j hj => ?_
    rw [e, upd_eq, hf j hj]; exact h2 j hj
  · have e : src d r dst = tmp d + r := by unfold src; rw [ite_eq_right c]
    rw [ite_eq_right c]
    exact g V (fun _ _ => rfl) (by omega) fun j hj => by rw [e]; exact H.reg c r hr j hj
theorem code_byte {R : Nat → Byte} (d8 : d ≤ 8) {B : Byte} (t8 : t < 8) (h : ∀ i, i < 8 → B.getLsbD i = (decide (i < d) && (R ((t * d + i) / 8)).getLsbD ((t * d + i) % 8))) : B.toNat = le R 0 d / 2 ^ (t * d) % 2 ^ d := by
  apply Nat.eq_of_testBit_eq; intro i
  rw [Nat.testBit_mod_two_pow, Nat.testBit_div_two_pow, Nat.add_comm i]
  by_cases c : i < 8
  · refine (h i c).trans ?_
    by_cases e : i < d
    · have : t * d ≤ 7 * d := Nat.mul_le_mul_right d (by omega)
      rw [get_bit, Nat.testBit_eq_decide_div_mod_eq, bit_le (by omega)]
    · simp [e]
  · have : B.toNat.testBit i = false := BitVec.getLsbD_of_ge B i (by omega)
    rw [this]; simp [show ¬ i < d by omega]
theorem Masks.of {V' : Nat → Nat → Byte} (H : Masks d V) (h : ∀ i, 2 ≤ i → V' i = V i) : Masks d V' := fun M r e j hj => by
  rw [h r (by have := mreg_mem e; omega)]; exact H M r e j hj
theorem mreg_tmp : ∀ d, d ≤ 7 → ∀ M, M ∈ mlist d → ∀ r, mreg d M = some r → tmp d + d ≤ r := by decide
theorem Masks.of' {V' : Nat → Nat → Byte} (H : Masks d V) (d7 : d ≤ 7) (h : ∀ i, tmp d ≤ i → V' i = V i) : Masks d V' := fun M r e j hj => by
  rw [h r (by have := mreg_tmp d d7 M (mreg_mem e).1 r e; omega)]; exact H M r e j hj
theorem Masks.cols {V' : Nat → Nat → Byte} (H : Masks d V) (d7 : d < 7) (h : ∀ i, tmp d + d ≤ i → V' i = V i) : Masks d V' := fun M r e j hj => by
  rw [h r (mreg_tmp d (by omega) M (mreg_mem e).1 r e)]; exact H M r e j hj
theorem Table.cols {V' : Nat → Nat → Byte} (H : Table d T V) (d7 : d < 7) (h : ∀ i, tmp d + d ≤ i → V' i = V i) : Table d T V' := fun q hq j hj => by
  rw [h _ (by have : ∀ d, d < 7 → tmp d + d ≤ tab d := by decide
              have := this d d7; omega)]; exact H q hq j hj
theorem Rows.of {V' : Nat → Nat → Byte} {R : Nat → Nat → Byte} (H : Rows W s V m d z w off R) (d7 : d ≤ 7) (h : ∀ i, 2 ≤ i → V' i = V i) : Rows W s V' m d z w off R :=
  ⟨fun c r hr j hj => by rw [h _ (by have := tmp_le d7; omega)]; exact H.reg c r hr j hj, H.mem⟩
theorem codes_ok (E : Env W A P ops m0) (TB : Tab W m0) (K : Kept W m0 m) (r8 : s.r8 = W.glob 0) (hz : z = 32 ∨ z = 16) (d2 : 2 ≤ d) (d7 : d ≤ 7) (t8 : t < 8) (Mk : Masks d V) {R : Nat → Nat → Byte} (H : Rows W s V m d z w off R)
    (g : ∀ V', (∀ i, 2 ≤ i → V' i = V i) → (∀ j, j < z → (V' 0 j).toNat = le (fun r => R r j) 0 d / 2 ^ (t * d) % 2 ^ d) → Run code W Q c' (vst s V' m)) : Run code W Q (codesI d z w off t ++ c') (vst s V m) := by
  have td : t * d ≤ 7 * d := Nat.mul_le_mul_right d (by omega)
  obtain ⟨f1, f2⟩ := fill_ok d (by omega) d2
  unfold codesI; rw [List.append_assoc]
  refine ldc_ok hz d7 H (r := t * d / 8) (by omega) (by decide) fun V1 a1 s1 r1 => ?_
  have b1 : ∀ i, 2 ≤ i → V1 i = V i := fun i hi => a1 i (by omega)
  by_cases c0 : t * d % 8 = 0
  · rw [ite_eq_left c0]
    refine andI_ok E TB K r8 hz (by decide) s1 f1 (Mk.of b1) (g _ (fun i hi => (upd_ne (by omega)).trans (b1 i hi)) fun j hj => code_byte (by omega) t8 fun i hi => ?_)
    rw [upd_eq, ite_eq_left hj, BitVec.getLsbD_and, mask_low d (by omega) i hi, r1 j hj, Bool.and_comm, show (t * d + i) / 8 = t * d / 8 by omega, show (t * d + i) % 8 = i by omega]
  · rw [ite_eq_right c0, List.cons_append]
    refine shi_ok (by decide) s1 ?_
    have e2 : ∀ i, 2 ≤ i → ∀ f, upd V1 0 f i = V i := fun i hi f => (upd_ne (by omega)).trans (b1 i hi)
    by_cases c1 : t * d % 8 + d ≤ 8
    · rw [ite_eq_left c1]
      refine andI_ok E TB K r8 hz (by decide) (by decide) f1 (Mk.of fun i hi => e2 i hi _) (g _ (fun i hi => (upd_ne (by omega)).trans (e2 i hi _)) fun j hj => code_byte (by omega) t8 fun i hi => ?_)
      rw [upd_eq, ite_eq_left hj, BitVec.getLsbD_and, mask_low d (by omega) i hi, upd_eq, ite_eq_left hj, Bool.and_comm]
      by_cases id : i < d
      · simp only [Bool.false_eq_true, ite_false, id, decide_true, Bool.true_and]
        rw [shr_bit (by omega), r1 j hj, show (t * d + i) / 8 = t * d / 8 by omega, show (t * d + i) % 8 = i + t * d % 8 by omega]
      · simp [id]
    · obtain ⟨f3, f4⟩ := f2 t t8 (by omega)
      rw [ite_eq_right c1, List.cons_append]
      refine andI_ok E TB K r8 hz (by decide) (by decide) f3 (Mk.of fun i hi => e2 i hi _) ?_
      have e3 : ∀ i, 2 ≤ i → ∀ f f', upd (upd V1 0 f) 0 f' i = V i := fun i hi f f' => (upd_ne (by omega)).trans (e2 i hi _)
      rw [List.append_assoc]
      refine ldc_ok hz d7 (H.of d7 fun i hi => e3 i hi _ _) (r := t * d / 8 + 1) (by omega) (by decide) fun V2 a2 s2 r2 => ?_
      have b2 : ∀ i, 2 ≤ i → V2 i = V i := fun i hi => (a2 i (by omega)).trans (e3 i hi _ _)
      simp only [List.cons_append, List.nil_append]
      refine shi_ok (by decide) s2 (andI_ok E TB K r8 hz (by decide) (by decide) f4 (Mk.of fun i hi => (upd_ne (by omega)).trans (b2 i hi)) (bin_ok (by decide) (by decide) (by decide) ?_))
      refine g _ (fun i hi => (upd_ne (by omega)).trans ((upd_ne (by omega)).trans ((upd_ne (by omega)).trans (b2 i hi)))) fun j hj => code_byte (by omega) t8 fun i hi => ?_
      rw [upd_eq, ite_eq_left hj, Yf.op]; dsimp only
      rw [upd_eq, upd_eq, upd_ne (show 0 ≠ 1 by decide), upd_ne (show 0 ≠ 1 by decide), a2 0 (by decide), upd_eq, upd_eq]
      simp only [ite_eq_left hj, ite_true, Bool.false_eq_true, ite_false]
      rw [BitVec.getLsbD_or, BitVec.getLsbD_and, BitVec.getLsbD_and, mask_r _ (by omega) i hi, mask_l _ (by omega) d (by omega) (by omega) i hi]
      by_cases c2 : i < 8 - t * d % 8
      · rw [shr_bit (by omega), r1 j hj, show (t * d + i) / 8 = t * d / 8 by omega, show (t * d + i) % 8 = i + t * d % 8 by omega]
        simp [c2, show i < d by omega]
        omega
      · rw [shl_bit (by omega) hi, r2 j hj]
        by_cases id : i < d
        · rw [show (t * d + i) / 8 = t * d / 8 + 1 by omega, show (t * d + i) % 8 = i - (8 - t * d % 8) by omega]
          simp [c2, id, show 8 - t * d % 8 ≤ i by omega]
        · simp [c2, id]

/-! ### Eight values of each lane -/
def unitI (d z w off t : Nat) : List (Ln Lab) := codesI d z w off t ++ (lookI d z ++ [stv z (w * t + off)])
def unitsI (d z w off : Nat) : Nat → Nat → List (Ln Lab)
  | 0, _ => []
  | n + 1, t => unitI d z w off t ++ unitsI d z w off n (t + 1)
/-- `n` rows, from row `r` on, go to registers. -/
def colsI (d z w off : Nat) : Nat → Nat → List (Ln Lab)
  | 0, _ => []
  | n + 1, r => ldv z (tmp d + r) (w * r + off) :: colsI d z w off n (r + 1)
def halfI2 (d z w off : Nat) : List (Ln Lab) := (if d = 7 then [] else colsI d z w off d 0) ++ unitsI d z w off 8 0
def body (d w : Nat) : List (Ln Lab) := if w = 64 then halfI2 d 32 64 0 ++ halfI2 d 32 64 32 else halfI2 d 16 16 0
def vendI (d w : Nat) (l : Lab) : List (Ln Lab) := [.i (.add .q .si .si (.i (w * d))), .i (.add .q .dx .dx (.i (8 * w))), .i (.dec .q .cx), .jcc .ne l, .jmp .advance]
/-- `z` lanes from lane `off` on, in blocks of `w`. -/
def Lanes (z w off : Nat) : Prop := (z = 16 ∧ w = 16 ∧ off = 0) ∨ (z = 32 ∧ w = 64 ∧ (off = 0 ∨ off = 32))
/-- Of block `b`, the first `t` values of the lanes from `off` on are in memory, too. -/
def Partly (A : Adrs) (o : Op) (z w b off t : Nat) (v m m' : Nat → Byte) : Prop :=
  (∀ j, j < o.k → (j < 8 * w * b ∨ j < 8 * w * b + 8 * w ∧ (j % w < off ∨ j % w < off + z ∧ j % (8 * w) / w < t)) → m' (o.at A + j) = v j) ∧ ∀ i, i < o.at A ∨ o.at A + o.k ≤ i → m' i = m i
theorem Partly.begin {m' : Nat → Byte} (h : Filled A o w b off v m m') : Partly A o z w b off 0 v m m' := ⟨fun j hj c => h.1 j hj (c.imp id fun ⟨a, q⟩ => ⟨a, q.elim id fun q => absurd q.2 (Nat.not_lt_zero _)⟩), h.2⟩
theorem Partly.end {m' : Nat → Byte} (L : Lanes z w off) (h : Partly A o z w b off 8 v m m') : Filled A o w b (off + z) v m m' :=
  ⟨fun j hj c => h.1 j hj (by rcases L with ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl | rfl⟩ <;> omega), h.2⟩
theorem Partly.more {m' f : Nat → Byte} (L : Lanes z w off) (t8 : t < 8) (hk : 8 * w * b + 8 * w ≤ o.k) (h : Partly A o z w b off t v m m') (hf : ∀ x, x < z → f x = v (8 * w * b + t * w + (off + x))) :
    Partly A o z w b off (t + 1) v m (put m' (o.at A + 8 * w * b + (w * t + off)) z f) := by
  refine ⟨fun j hj c => ?_, fun i hi => ?_⟩
  · by_cases e : 8 * w * b + (w * t + off) ≤ j ∧ j < 8 * w * b + (w * t + off) + z
    · rw [put, ite_eq_left (by omega), hf _ (by omega), Nat.mul_comm t]; exact congrArg v (by omega)
    · rw [put_out (by omega)]
      refine h.1 j hj ?_
      rcases L with ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl | rfl⟩ <;> omega
  · rw [put_out (by rcases L with ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl | rfl⟩ <;> omega)]; exact h.2 i hi

/-- A block's rows and the place of its values, whose numbers are in the registers. -/
structure Block (W : World) (A : Adrs) (P : Prog) (ops : List Op) (m0 m : Nat → Byte) (o : Op) (w K b : Nat) (s : St) : Prop where
  H : Flat W A P ops m0 m o w K
  TB : Tab W m0
  r8 : s.r8 = W.glob 0
  d2 : 2 ≤ o.d
  hb : b < K
  si : s.si = A.blk + o.bm + b * (w * o.d)
  dx : s.dx = o.at A + 8 * w * b
variable {K : Nat}
/-- Row `r`, from lane `off` on. -/
abbrev rowAt (P : Prog) (o : Op) (w b off r j : Nat) : Byte := row (o.region P) w o.d b (off + j) r
theorem Lanes.le (L : Lanes z w off) : off + z ≤ w ∧ (z = 32 ∨ z = 16) := by rcases L with ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl | rfl⟩ <;> decide
theorem Block.mem (B : Block W A P ops m0 m o w K b s) (L : Lanes z w off) {m' : Nat → Byte} (S : Kept W m0 m') {r : Nat} (hr : r < o.d) :
    W.ro (s.si + (w * r + off)) z ∧ (∀ j, j < z → m' (s.si + (w * r + off) + j) = rowAt P o w b off r j) ∧ s.si + (w * r + off) < 18446744073709551616 := by
  have l := L.le
  obtain ⟨h1, h2, h3⟩ := B.H.rd B.hb S (a := s.si + (w * r + off)) (z := z) (di := off) hr (by rw [B.si, Nat.mul_comm r]; omega) l.1 (by omega)
  exact ⟨h1, h2, by omega⟩
theorem Table.of {V' : Nat → Nat → Byte} (H : Table d T V) (d7 : d ≤ 7) (h : ∀ i, tmp d ≤ i → V' i = V i) : Table d T V' := fun q hq j hj => by
  rw [h _ (by have : ∀ d, d ≤ 7 → tmp d ≤ tab d := by decide
              have := this d d7; omega)]; exact H q hq j hj
theorem units_ok (B : Block W A P ops m0 m o w K b s) (L : Lanes z w off) : ∀ (n : Nat) {t : Nat} {V : Nat → Nat → Byte} {m' : Nat → Byte}, t + n = 8 → Table o.d T V → Masks o.d V →
    (o.d ≠ 7 → ∀ r, r < o.d → ∀ j, j < z → V (tmp o.d + r) j = rowAt P o w b off r j) → Partly A o z w b off t (vals P o w T) m m' →
    (∀ V' m', (∀ i, tmp o.d ≤ i → V' i = V i) → Partly A o z w b off 8 (vals P o w T) m m' → Run code W Q c' (vst s V' m')) → Run code W Q (unitsI o.d z w off n t ++ c') (vst s V m')
  | 0, t, V, m', ht, _, _, _, S, g => g V m' (fun _ _ => rfl) (by rw [show t = 8 by omega] at S; exact S)
  | n + 1, t, V, m', ht, TV, Mk, RV, S, g => by
    have H := B.H; have l := L.le; have d7 : o.d ≤ 7 := by have := H.d; omega
    have hw := H.hw; have rg := H.region B.hb; have out := H.E.out H.fits; have top := H.E.outTop H.fits; have tl := tmp_le d7
    have K' : Kept W m0 m' := H.kept S.2
    have wt : w * t + w ≤ 8 * w := by rw [← Nat.mul_succ, Nat.mul_comm]; exact Nat.mul_le_mul_right w (by omega)
    unfold unitsI unitI; simp only [List.append_assoc]
    refine codes_ok H.E B.TB K' B.r8 l.2 B.d2 d7 (by omega) Mk (R := rowAt P o w b off) ⟨RV, fun _ r hr => B.mem L K' hr⟩ fun V1 a1 c1 => ?_
    refine look_ok B.d2 d7 (by omega) (TV.of d7 fun i hi => a1 i (by omega)) (fun j hj => by rw [c1 j hj]; exact Nat.mod_lt _ (Nat.two_pow_pos _)) fun V2 a2 c2 => ?_
    simp only [List.cons_append, List.nil_append]
    refine stv_ok l.2 (out.wr (by rw [B.dx]; omega) (by rw [B.dx]; omega) (by omega)) (by rw [B.dx]; omega) ?_
    have a3 : ∀ i, tmp o.d ≤ i → V2 i = V i := fun i hi => (a2 i hi).trans (a1 i (by omega))
    rw [B.dx]
    refine units_ok B L n (t := t + 1) (by omega) (TV.of d7 a3) (Mk.of' d7 a3) (fun c r hr j hj => by rw [a3 _ (by omega)]; exact RV c r hr j hj)
      (S.more L (by omega) rg.1 fun x hx => ?_) fun V' m' h1 h2 => g V' m' (fun i hi => (h1 i hi).trans (a3 i hi)) h2
    rw [c2 x hx, c1 x hx, vals, vert_code hw (by omega) (by omega)]
theorem cols_ok (B : Block W A P ops m0 m o w K b s) (L : Lanes z w off) {m' : Nat → Byte} (S : Kept W m0 m') (d6 : o.d < 7) : ∀ (n : Nat) {r : Nat} {V : Nat → Nat → Byte}, r + n = o.d →
    (∀ r', r' < r → ∀ j, j < z → V (tmp o.d + r') j = rowAt P o w b off r' j) →
    (∀ V', (∀ i, tmp o.d + o.d ≤ i → V' i = V i) → (∀ r', r' < o.d → ∀ j, j < z → V' (tmp o.d + r') j = rowAt P o w b off r' j) → Run code W Q c' (vst s V' m')) → Run code W Q (colsI o.d z w off n r ++ c') (vst s V m')
  | 0, r, V, hr, h, g => g V (fun _ _ => rfl) (by rw [show r = o.d by omega] at h; exact h)
  | n + 1, r, V, hr, h, g => by
    have l := L.le; have tl := tmp_le (d := o.d) (by omega)
    obtain ⟨h1, h2, h3⟩ := B.mem L S (r := r) (by omega)
    unfold colsI; rw [List.cons_append]
    refine ldv_ok l.2 (by omega) h1 h3 fun f hf => cols_ok B L S d6 n (r := r + 1) (by omega) (fun r' hr' j hj => ?_) fun V' a c => g V' (fun i hi => (a i hi).trans (upd_ne (by omega))) c
    by_cases e : r' = r
    · rw [e, upd_eq, hf j hj]; exact h2 j hj
    · rw [upd_ne (by omega)]; exact h r' (by omega) j hj
/-- What stays in registers. -/
def Held (d : Nat) (T : Nat → Byte) (V : Nat → Nat → Byte) : Prop := Table d T V ∧ Masks d V
theorem half2_ok (B : Block W A P ops m0 m o w K b s) (L : Lanes z w off) {V : Nat → Nat → Byte} {m' : Nat → Byte} (h : Held o.d T V) (S : Filled A o w b off (vals P o w T) m m')
    (g : ∀ V' m', Held o.d T V' → Filled A o w b (off + z) (vals P o w T) m m' → Run code W Q c' (vst s V' m')) : Run code W Q (halfI2 o.d z w off ++ c') (vst s V m') := by
  have d7 : o.d ≤ 7 := by have := B.H.d; omega
  unfold halfI2; rw [List.append_assoc]
  by_cases c : o.d = 7
  · rw [ite_eq_left c]
    exact units_ok B L 8 rfl h.1 h.2 (fun e => absurd c e) (.begin S) fun V' m' a S => g V' m' ⟨h.1.of d7 a, h.2.of' d7 a⟩ (S.end L)
  · rw [ite_eq_right c]
    refine cols_ok B L (B.H.kept S.2) (by omega) o.d (by omega) (fun r' hr' => by omega) fun V1 a1 c1 => ?_
    have h1 := h.1.cols (by omega) a1; have h2 := h.2.cols (by omega) a1
    exact units_ok B L 8 rfl h1 h2 (fun _ => c1) (.begin S) fun V' m' a S => g V' m' ⟨h1.of d7 a, h2.of' d7 a⟩ (S.end L)

/-! ### The loop -/
theorem body_ok (B : Block W A P ops m0 m o w K b s) {V : Nat → Nat → Byte} {m' : Nat → Byte} (h : Held o.d T V) (S : Filled A o w b 0 (vals P o w T) m m')
    (g : ∀ V' m', Held o.d T V' → Filled A o w b w (vals P o w T) m m' → Run code W Q c' (vst s V' m')) : Run code W Q (body o.d w ++ c') (vst s V m') := by
  unfold body
  rcases B.H.hw with rfl | rfl
  · rw [ite_eq_right (by omega)]
    exact half2_ok B (.inl ⟨rfl, rfl, rfl⟩) h S g
  · rw [ite_eq_left rfl, List.append_assoc]
    exact half2_ok B (.inr ⟨rfl, rfl, .inl rfl⟩) h S fun V' m' h S => half2_ok B (.inr ⟨rfl, rfl, .inr rfl⟩) h S g
theorem tab_le : ∀ d, d ≤ 7 → tab d + 2 ^ (d - 4) = 16 ∧ 2 ^ (d - 4) ≤ 8 := by decide
theorem Held.reg {V : Nat → Nat → Byte} {u : St} (h : Held d T V) (d7 : d ≤ 7) (e : ∀ i, i < 32 → regsOf u i = V i) : Held d T (regsOf u) :=
  ⟨fun q hq j hj => by rw [e _ (by have := tab_le d d7; omega)]; exact h.1 q hq j hj, fun M r hr j hj => by rw [e r (by have := mreg_mem hr; omega)]; exact h.2 M r hr j hj⟩
theorem vloop_ok {l : Lab} (hc : code l = body o.d w ++ vendI o.d w l) (H : Flat W A P ops m0 m o w K) (TB : Tab W m0) (d2 : 2 ≤ o.d) (g : Goes W Q A P n k (put m (o.at A) o.k (vals P o w T))) :
    ∀ (r : Nat) {b : Nat} {s : St}, s.cx = r → 0 < r → b + r = K → Fixed W A P n k s → s.si = A.blk + o.bm + b * (w * o.d) → s.dx = o.at A + 8 * w * b → Held o.d T (regsOf s) →
      Filled A o w b 0 (vals P o w T) m s.m → Run code W Q (code l) s := by
  intro r
  induction r with
  | zero => intro b s _ h; exact absurd h (Nat.lt_irrefl 0)
  | succ r ih =>
    intro b s hr _ hb F si dx h S
    have B : Block W A P ops m0 m o w K b s := ⟨H, TB, F.r8, d2, by omega, si, dx⟩
    have rg := H.region B.hb; have top := H.E.outTop H.fits; have bt := H.E.top; have bm := H.bm; have lt := H.lt; have hk := H.k
    have wd : w * o.d ≤ 64 * 7 := Nat.mul_le_mul (by have := H.hw; omega) (by have := H.d; omega)
    have hK : K ≤ o.k := by rw [hk]; exact Nat.le_mul_of_pos_left _ (by have := H.hw; omega)
    rw [hc, ← vst_self (s := s)]
    refine body_ok B h S fun V' m' h' S' => ?_
    have S' := S'.next H.hw
    have e : ∀ u : St, u = vst u V' m' → Held o.d T (regsOf u) := fun u e => h'.reg (by have := H.d; omega) fun i hi => by rw [e]; exact vst_get hi
    unfold vendI
    x1; x1; x1; xj c
    · refine ih (b := b + 1) (by dsimp only; omega) (by omega) (by omega) (fixed F) ?_ ?_ (e _ rfl) S'
      · dsimp only; rw [si, Nat.add_mul, Nat.one_mul, Nat.add_assoc]
      · dsimp only; rw [dx, Nat.mul_add, Nat.mul_one, Nat.add_assoc]
    · exact .jmp (g _ (fixed F) (S'.all (by rw [hk, show K = b + 1 by omega]; exact Nat.le_refl _)))

/-! ### Before the loop -/
def tabsI (d : Nat) : Nat → Nat → List (Ln Lab)
  | 0, _ => []
  | n + 1, q => .i (.bcast (yx (tab d + q)) ⟨.r12, none, 16 * q, 0, .x1⟩) :: tabsI d n (q + 1)
def masksI (d : Nat) (l : List Nat) : List (Ln Lab) := l.map fun M => .i (.ldy (yx ((mreg d M).getD 0)) ⟨.r8, none, fillAt M, 0, .x1⟩)
def heldI (d : Nat) : List (Ln Lab) := tabsI d (2 ^ (d - 4)) 0 ++ masksI d (mlist d)
theorem tabs_ok (d7 : d ≤ 7) (ro : ∀ i, i + 16 ≤ 2 ^ (d - 4) * 16 → W.ro (s.r12 + i) 16 ∧ ∀ j, j < 16 → m (s.r12 + i + j) = T (i + j)) (lt : s.r12 + 128 < 18446744073709551616) :
    ∀ (n : Nat) {q : Nat} {V : Nat → Nat → Byte}, q + n = 2 ^ (d - 4) → (∀ q', q' < q → ∀ j, j < 32 → V (tab d + q') j = T (16 * q' + j % 16)) → (∀ V', Table d T V' → Run code W Q c' (vst s V' m)) →
      Run code W Q (tabsI d n q ++ c') (vst s V m)
  | 0, q, V, hq, h, g => g V fun q' h' => h q' (by omega)
  | n + 1, q, V, hq, h, g => by
    have t16 := tab_le d d7
    obtain ⟨h1, h2⟩ := ro (16 * q) (by omega)
    unfold tabsI; rw [List.cons_append]
    refine .i ?_ ?_
    · dsimp only [ok, Rd, St.get, St.idx, Sc.mul, St.ea]; nw; exact .inr (.inr h1)
    · dsimp only [next]; rw [vst_set (by omega)]
      dsimp only [St.get, St.idx, Sc.mul, St.ea]; nw
      refine tabs_ok d7 ro lt n (q := q + 1) (by omega) (fun q' h' j hj => ?_) g
      by_cases e : q' = q
      · rw [e, upd_eq]; exact h2 _ (Nat.mod_lt _ (by decide))
      · rw [upd_ne (by omega)]; exact h q' (by omega) j hj
theorem mreg_inj : ∀ d, d ≤ 7 → ∀ M, M ∈ mlist d → (mreg d M).isSome ∧ Fill M ∧ ∀ M', M' ∈ mlist d → mreg d M = mreg d M' → M = M' := by decide
theorem masks_ok (E : Env W A P ops m0) (TB : Tab W m0) (K : Kept W m0 m) (r8 : s.r8 = W.glob 0) (d7 : d ≤ 7) : ∀ (l : List Nat) {V : Nat → Nat → Byte}, (∀ M, M ∈ l → M ∈ mlist d) →
    (∀ M r, mreg d M = some r → M ∉ l → ∀ j, j < 32 → V r j = BitVec.ofNat 8 M) → Table d T V → (∀ V', Held d T V' → Run code W Q c' (vst s V' m)) → Run code W Q (masksI d l ++ c') (vst s V m)
  | [], V, _, h, t, g => g V ⟨t, fun M r e => h M r e List.not_mem_nil⟩
  | M :: l, V, sub, h, t, g => by
    have M0 := sub M (List.mem_cons_self ..)
    obtain ⟨h1, F, inj⟩ := mreg_inj d d7 M M0
    obtain ⟨r, hr⟩ := Option.isSome_iff_exists.mp h1
    have f2 := F.2; have mm := mreg_mem hr; have tt := TB.top E
    have e : s.r8 + fillAt M = W.glob 0 + fillAt M := by rw [r8]
    have l' : fillAt M + 32 ≤ 9568 := by unfold fillAt; omega
    have rt : r < tab d := (by decide : ∀ d, d ≤ 7 → ∀ M, M ∈ mlist d → ∀ r, mreg d M = some r → r < tab d) d d7 M M0 r hr
    unfold masksI; rw [List.map_cons, List.cons_append, hr, Option.getD_some]
    refine .i ?_ ?_
    · dsimp only [ok, Rd, St.get, St.idx, Sc.mul, St.ea]; nw; exact .inr (.inr (TB.rd _ e (by omega)))
    · dsimp only [next]; rw [vst_set (by omega)]
      dsimp only [St.get, St.idx, Sc.mul, St.ea]; nw
      refine masks_ok E TB K r8 d7 l (fun x hx => sub x (List.mem_cons_of_mem _ hx)) (fun M' r' h' ni j hj => ?_) (fun q hq j hj => by rw [upd_ne (by omega)]; exact t q hq j hj) g
      by_cases c : M' = M
      · rw [c, hr] at h'; cases h'; rw [c, upd_eq, TB.at E K _ e (by omega), decTab_fill F hj]
      · rw [upd_ne fun q => c (inj M' (mreg_mem h').1 (by rw [hr, h', q])).symm]
        exact h M' r' h' (fun q => (List.mem_cons.mp q).elim c ni) j hj
theorem held_ok (E : Env W A P ops m0) (TB : Tab W m0) (K : Kept W m0 s.m) (r8 : s.r8 = W.glob 0) (d7 : d ≤ 7) (ro : ∀ i, i + 16 ≤ 2 ^ (d - 4) * 16 → W.ro (s.r12 + i) 16 ∧ ∀ j, j < 16 → s.m (s.r12 + i + j) = T (i + j))
    (lt : s.r12 + 128 < 18446744073709551616) (g : ∀ V', Held d T V' → Run code W Q c' (vst s V' s.m)) : Run code W Q (heldI d ++ c') s := by
  have : Run code W Q (heldI d ++ c') (vst s (regsOf s) s.m) := by
    unfold heldI; rw [List.append_assoc]
    exact tabs_ok d7 ro lt _ (Nat.zero_add _) (fun q' h => absurd h (Nat.not_lt_zero _)) fun V' t => masks_ok E TB K r8 d7 _ (fun _ h => h) (fun M r h ni => absurd (mreg_mem h).1 ni) t g
  rwa [vst_self] at this
/-- The names of the loops. -/
def lab (w d : Nat) : Lab × Lab := if w = 64 then (match d with | 2 => (.v512d2, .v512d2loop) | 3 => (.v512d3, .v512d3loop) | 4 => (.v512d4, .v512d4loop) | 5 => (.v512d5, .v512d5loop) | 6 => (.v512d6, .v512d6loop) | _ => (.v512d7loop, .v512d7loop))
  else match d with | 2 => (.v128d2, .v128d2loop) | 3 => (.v128d3, .v128d3loop) | 4 => (.v128d4, .v128d4loop) | 5 => (.v128d5, .v128d5loop) | 6 => (.v128d6, .v128d6loop) | _ => (.v128d7loop, .v128d7loop)
set_option maxRecDepth 20000 in
theorem code_loop (hw : w = 16 ∨ w = 64) (d2 : 2 ≤ d) (d7 : d ≤ 7) : code (lab w d).2 = body d w ++ vendI d w (lab w d).2 := by
  obtain rfl | rfl | rfl | rfl | rfl | rfl : d = 2 ∨ d = 3 ∨ d = 4 ∨ d = 5 ∨ d = 6 ∨ d = 7 := by omega
  all_goals rcases hw with rfl | rfl <;> rfl
set_option maxRecDepth 20000 in
theorem code_held (hw : w = 16 ∨ w = 64) (d2 : 2 ≤ d) (d6 : d ≤ 6) : code (lab w d).1 = heldI d ++ [.jmp (lab w d).2] := by
  obtain rfl | rfl | rfl | rfl | rfl : d = 2 ∨ d = 3 ∨ d = 4 ∨ d = 5 ∨ d = 6 := by omega
  all_goals rcases hw with rfl | rfl <;> rfl

/-! ### The beginning of a flat step -/
/-- The tests of the region, whose length is in `ax`, and of the table, which `r12` points into afterwards. -/
def rankI : List (Ln Lab) := [.i (.add .q .ax .ax (.r .r14)), .i (.cmp .q .ax (.r .r9)), .jcc .a .fail, .i (.add .q .si .si (.r .r14)), .i (.ld 8 .r12 ⟨.di, none, 96, 0, .x1⟩), .i (.tst .q .r12), .jcc .e .fail,
  .i (.ld 1 .ax ⟨.bx, none, 3, 0, .x1⟩), .i (.add .q .r12 .r12 (.r .ax)), .i (.mov .d .r9 (.i 1)), .i (.shlv .r9 .r9 .r11), .i (.add .q .r9 .r9 (.r .ax)), .i (.cmp .q .r9 (.i 320)), .jcc .a .fail]
/-- 16 values of the table, as far as the code reads it. -/
theorem rank_ro (E : Env W A P ops m0) (K : Kept W m0 m) (T : o.table P) (p : o.p < 256) {i z : Nat} (h : i + z ≤ 16 ∨ i + z ≤ 2 ^ o.d) :
    W.ro (A.rank + o.p + i) z ∧ (∀ j, j < z → m (A.rank + o.p + i + j) = tabOf A o m0 (i + j)) ∧ A.rank + o.p + 320 < 562949953421312 := by
  obtain ⟨h1, h2⟩ := T
  obtain ⟨t, ht⟩ := Option.isSome_iff_exists.mp h1
  have ro := (E.some t ht).1
  have top := (E.sep _ _ (ro A.rank 320 (by omega) (by omega)) (by decide)).2.2
  have r := ro (A.rank + o.p + i) z (by omega) (by omega)
  exact ⟨r, fun j hj => (E.byte K r hj).trans (congrArg m0 (by omega)), by omega⟩
theorem rank_ok (E : Env W A P ops m0) (hk : k < ops.length) (R : Rec m0 (A.ops + 32 * k) o) (K : Kept W m0 s.m) (F : Fixed W A P ops.length k s) {need : Nat} (lt : need < 1099511627776)
    (ax : s.ax = need) (si : s.si = A.blk) (r9 : s.r9 = P.blockLen) (r14 : s.r14 = o.bm) (r11 : s.r11 = o.d) (d8 : o.d ≤ 8) (b : ¬ (o.bm + need ≤ P.blockLen ∧ o.table P) → ∀ u, Fixed W A P ops.length k u → Kept W m0 u.m → Run code W Q (code .fail) u)
    (g : o.bm + need ≤ P.blockLen → o.table P → ∀ p q z cf lf, Run code W Q c' { s with ax := p, r9 := q, si := A.blk + o.bm, r12 := A.rank + o.p, zf := z, cf := cf, lf := lf }) : Run code W Q (rankI ++ c') s := by
  have rl := R.lt; have top := E.top; have bx := F.bx; have di := F.di
  have ar := E.sep _ _ (E.argsro A.args 104 (by omega) (by omega)) (by decide)
  have d2 := E.argf K E.args.2.2.2.2.2.2.2.2 (y := s.di + 96) (by decide) (by omega); have d3 := E.fld K hk R.p (y := s.bx + 3) (by decide) (by omega)
  unfold rankI; simp only [List.cons_append, List.nil_append]
  x1; x1; xj h2
  · exact b (fun f => by omega) _ (fixed F) K
  · x1; xr d2.1; rw [d2.2]; x1; xj h3
    · refine b (fun f => ?_) _ (fixed F) K
      have := f.2.1; rw [E.none.mpr h3] at this; exact absurd this (by decide)
    · obtain ⟨t, ht⟩ : ∃ t, P.ranks = some t := by
        cases e : P.ranks with
        | none => exact absurd (E.none.mp e) h3
        | some t => exact ⟨t, rfl⟩
      have t2 := (E.sep _ _ ((E.some t ht).1 A.rank 320 (by omega) (by omega)) (by decide)).2.2
      have p7 : 2 ^ o.d ≤ 256 := show 2 ^ o.d ≤ 2 ^ 8 from Nat.pow_le_pow_right (by decide) d8
      xr d3.1; rw [d3.2]
      x1; x1; x1
      rw [r11, Nat.mod_eq_of_lt (show o.d < 64 by omega), Nat.one_mul, Nat.mod_eq_of_lt (show 2 ^ o.d < 18446744073709551616 by omega)]
      x1; x1; xj h4
      · exact b (fun f => by have := f.2.2; omega) _ (fixed F) K
      · have := g (by omega) ⟨by rw [ht]; rfl, by omega⟩ o.p (2 ^ o.d + o.p)
        rw [show s.si + s.r14 = A.blk + o.bm by rw [si, r14], ← r11]; rw [← r11] at this
        exact this _ _ _
theorem and_low {x n : Nat} : x &&& (2 ^ n - 1) = x % 2 ^ n := Nat.and_two_pow_sub_one_eq_mod x n

/-! ### Blocks of 64 lanes, and of 16 -/
def vertI (w q : Nat) : List (Ln Lab) := [.i (.ld 1 .r11 ⟨.bx, none, 2, 0, .x1⟩), .i (.lea .d .ax ⟨.r11, none, 0, 2, .x1⟩), .i (.cmp .d .ax (.i 5)), .jcc .a .fail, .i (.avx2 (.tst 4 .cx (2 ^ q - 1))), .jcc .ne .fail,
  .i (.mov .q .ax (.r .cx)), .i (.mul .ax .ax .r11), .i (.avx2 (.shr .ax 3))] ++ (rankI ++ (.i (.avx2 (.shr .cx q)) :: .jcc .e .advance :: (dispI (fun d => (lab w d).1) [2, 3, 4, 5, 6] ++ (heldI 7 ++ [.jmp (lab w 7).2]))))
set_option maxRecDepth 20000 in
theorem code_v512 : code .v512 = vertI 64 9 := rfl
set_option maxRecDepth 20000 in
theorem code_v128 : code .v128 = vertI 16 7 := rfl
theorem vert_ok (E : Env W A P ops m0) (TB : Tab W m0) (K : Kept W m0 m) (hk : k < ops.length) (R : Rec m0 (A.ops + 32 * k) o) (fits : o.Fits P) {q : Nat} (kd : o.kind = 3 ∧ w = 64 ∧ q = 9 ∨ o.kind = 4 ∧ w = 16 ∧ q = 7)
    (g : Did W Q A P ops.length k m o) (b : Fails W Q A P ops.length k m0 o) {s : St} (B : Begun W A P ops.length k m o s) : Run code W Q (vertI w q) s := by
  obtain ⟨F, dx, cx, si, r9, r14, hm⟩ := B
  have lt := R.lt; have top := E.top; have bx := F.bx
  have hw : w = 16 ∨ w = 64 := by omega
  have q8 : 2 ^ q = 8 * w := by rcases kd with ⟨_, rfl, rfl⟩ | ⟨_, rfl, rfl⟩ <;> rfl
  have fine : o.Fine P ↔ o.k % (8 * w) = 0 ∧ 2 ≤ o.d ∧ o.d ≤ 7 ∧ o.bm + o.k * o.d / 8 ≤ P.blockLen ∧ o.table P := by
    unfold Op.Fine
    rcases kd with ⟨kd, rfl, _⟩ | ⟨kd, rfl, _⟩ <;> rw [kd] <;> exact ⟨fun h => h.2, fun h => ⟨fits, h⟩⟩
  subst hm
  have d1 := E.fld K hk R.d (y := s.bx + 2) (by decide) (by omega)
  have md : s.cx &&& (2 ^ q - 1) = o.k % (8 * w) := by rw [and_low, q8, cx]
  unfold vertI; simp only [List.cons_append, List.nil_append]
  xr d1.1; rw [d1.2]
  x1; x1; xj h1
  · exact b (by rw [fine]; omega) _ (fixed F) K
  · have d2' : 2 ≤ o.d ∧ o.d ≤ 7 := by omega
    have mm : s.cx * o.d ≤ 4294967296 * 7 := Nat.mul_le_mul (by omega) d2'.2
    y1; rw [md]; xj h2
    · exact b (by rw [fine]; omega) _ (fixed F) K
    · x1; x1; y1
      refine rank_ok E hk R (by exact K) (by exact fixed F) (need := o.k * o.d / 8) (by rw [cx] at mm; omega) (by dsimp only; rw [cx]) (by exact si) (by exact r9) (by exact r14) rfl (by omega)
        (fun f => b (by rw [fine]; exact fun h => f h.2.2.2)) fun h3 tb p1 q1 z1 cf1 l1 => ?_
      have g := g (fine.mpr ⟨h2, d2'.1, d2'.2, h3, tb⟩)
      dsimp only
      y1; rw [q8, cx]; xj h5
      · exact g (o.val P (inner A s.m)) (fun _ _ _ => rfl) _ (fixed F) (by rw [show o.k = 0 by rcases hw with rfl | rfl <;> omega, put_nil])
      · have H : Flat W A P ops m0 s.m o w (o.k / (8 * w)) := ⟨E, K, fits, hw, by rcases hw with rfl | rfl <;> omega, by omega, by omega, h3⟩
        have g1 : Goes W Q A P ops.length k (put s.m (o.at A) o.k (vals P o w (tabOf A o m0))) := g _ fun _ j _ => by
          rw [vals, value_eq E tb code_lt]
          rcases kd with ⟨kd, rfl, _⟩ | ⟨kd, rfl, _⟩ <;> simp only [Op.val, kd]
        /- The loop, with its registers. -/
        have go : ∀ u : St, Fixed W A P ops.length k u → u.dx = s.dx → u.cx = o.k / (8 * w) → u.si = A.blk + o.bm → u.r12 = A.rank + o.p → u.m = s.m → Run code W Q (heldI o.d ++ [.jmp (lab w o.d).2]) u := fun u F e1 e2 e3 e4 e5 => by
          have p4 : 2 ^ (o.d - 4) * 16 ≤ 16 ∨ 2 ^ (o.d - 4) * 16 ≤ 2 ^ o.d := (by decide : ∀ d, d ≤ 7 → 2 ^ (d - 4) * 16 ≤ 16 ∨ 2 ^ (d - 4) * 16 ≤ 2 ^ d) o.d d2'.2
          have t2 := (rank_ro (i := 0) (z := 16) E K tb lt.2.2.2.1 (.inl (by decide))).2.2
          refine held_ok (T := tabOf A o m0) E TB (by rw [e5]; exact K) F.r8 d2'.2 (fun i hi => ?_) (by omega) fun V h => ?_
          · have := rank_ro (i := i) (z := 16) E K tb lt.2.2.2.1 (by omega)
            rw [e4, e5]; exact ⟨this.1, this.2.1⟩
          · refine .jmp (vloop_ok (code_loop hw d2'.1 d2'.2) H TB d2'.1 g1 (o.k / (8 * w)) (b := 0) (by exact e2) (by omega) (Nat.zero_add _) (fixed F) ?_ ?_ (h.reg d2'.2 fun i hi => vst_get hi) ?_)
            · dsimp only; omega
            · dsimp only; omega
            · exact ⟨fun j _ c => by omega, fun i _ => by dsimp only; rw [e5]⟩
        refine disp_ok _ (by dsimp only; omega) (by decide) (fun d hd e z cf lf => ?_) fun hn z cf lf => ?_
        · dsimp only at e; subst e
          have d6 : o.d ≤ 6 := by simp only [List.mem_cons, List.not_mem_nil, or_false] at hd; omega
          rw [code_held hw d2'.1 d6]
          exact go _ (fixed F) rfl rfl rfl rfl rfl
        · have e : o.d = 7 := by dsimp only at hn; simp only [List.mem_cons, List.not_mem_nil, or_false, forall_eq_or_imp, forall_eq] at hn; omega
          have := go { s with ax := p1, r9 := q1, r11 := o.d, cx := o.k / (8 * w), si := A.blk + o.bm, r12 := A.rank + o.p, zf := z, cf := cf, lf := lf } (fixed F) rfl rfl rfl rfl rfl
          rw [e] at this ⊢; exact this
theorem v512_ok (E : Env W A P ops m0) (T : Tab W m0) (K : Kept W m0 m) (hk : k < ops.length) (R : Rec m0 (A.ops + 32 * k) o) (fits : o.Fits P) (kd : o.kind = 3)
    (g : Did W Q A P ops.length k m o) (b : Fails W Q A P ops.length k m0 o) {s : St} (B : Begun W A P ops.length k m o s) : Run code W Q (code .v512) s := by
  rw [code_v512]; exact vert_ok E T K hk R fits (.inl ⟨kd, rfl, rfl⟩) g b B
theorem v128_ok (E : Env W A P ops m0) (T : Tab W m0) (K : Kept W m0 m) (hk : k < ops.length) (R : Rec m0 (A.ops + 32 * k) o) (fits : o.Fits P) (kd : o.kind = 4)
    (g : Did W Q A P ops.length k m o) (b : Fails W Q A P ops.length k m0 o) {s : St} (B : Begun W A P ops.length k m o s) : Run code W Q (code .v128) s := by
  rw [code_v128]; exact vert_ok E T K hk R fits (.inr ⟨kd, rfl, rfl⟩) g b B
end Minlz.Huffman.AMD64
