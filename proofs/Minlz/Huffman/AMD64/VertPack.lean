import Minlz.Huffman.PackVertical
import Minlz.Huffman.AMD64.Numbered
import Minlz.Huffman.AMD64.EncodeCode
/-! The Huffman encoder: the loops of `packAVX2Asm` for vertical codes of 2 to 7 bits, for blocks of 512 and of 128 codes. -/
namespace Minlz.Huffman.AMD64.Pack
open Minlz.Asm
set_option linter.unusedSimpArgs false
variable {W : World} {Q : St → Prop} {m0 : Nat → Byte} {D S T n w d z base : Nat} {c' : List (Ln Lab)}

/-! ### Bytes, bit by bit -/
theorem bt_get {b : Byte} {t : Nat} : bt b t = (b.getLsbD t).toNat := bt_test
theorem bt_or {a b : Byte} {t : Nat} : bt (a ||| b) t = if bt a t = 0 then bt b t else 1 := by
  simp only [bt_get, BitVec.getLsbD_or]; cases a.getLsbD t <;> simp
/-- Where the masks are in the table: 32 bytes with 255 * 2^k or 255 / 2^k. -/
def mask : Bool → Nat → Nat
  | true, k => [0, 53632, 53312, 53568, 53344, 53728, 53376, 53664].getD k 0
  | false, k => [0, 53696, 53600, 54080, 54112, 54464, 54496].getD k 0
def maskByte (left : Bool) (k : Nat) : Byte := BitVec.ofNat 8 (if left then 255 * 2 ^ k else 255 / 2 ^ k)
def Masked (left : Bool) (k : Nat) : Prop := 0 < k ∧ k < if left then 8 else 7
instance {l k} : Decidable (Masked l k) := inferInstanceAs (Decidable (_ ∧ _))
theorem mask_bit : ∀ l k t, k < 8 → t < 8 → (maskByte l k).getLsbD t = if l then decide (k ≤ t) else decide (t + k < 8) := by
  intro l k t hk ht; revert l; revert t; revert k; decide
theorem mask_le : ∀ l k, k < 8 → mask l k + 32 ≤ 54688 := by intro l k hk; revert l; revert k; decide
/-- A shift of 2 bytes at a time, and then the mask: every byte is shifted by itself. -/
theorem shifted {x y : Nat → Byte} {l : Bool} {k j t : Nat} (hk : k < 8) (ht : t < 8) (hy : y j = maskByte l k) :
    bt (Yf.op (lanes 2 fun i => if l then lane 2 x i * 2 ^ k else lane 2 x i / 2 ^ k) y .and j) t = if l then (if k ≤ t then bt (x j) (t - k) else 0) else if t + k < 8 then bt (x j) (t + k) else 0 := by
  dsimp only [Yf.op]; rw [bt_get, BitVec.getLsbD_and, hy, mask_bit l k t hk ht]
  cases l
  · simp only [Bool.false_eq_true, ite_false]
    by_cases c : t + k < 8
    · rw [ite_eq_left c, shr_bit c, bt_get]; simp [c]
    · rw [ite_eq_right c]; simp [c]
  · simp only [ite_true]
    by_cases c : k ≤ t
    · rw [ite_eq_left c, shl_bit c ht, bt_get]; simp [c]
    · rw [ite_eq_right c]; simp [c]
theorem yx_ne : ∀ x, x < 32 → ∀ y, y < 32 → x ≠ y → yx x ≠ yx y := by decide +kernel

/-! ### How rows of codes are put together -/
/-- For each register and bit of a lane, the row and the bit that it is a copy of. Row 8 has zeros, and of row 9 nothing is known. -/
abbrev Tags := Nat → Nat → Nat × Nat
def Rep (z : Nat) (C : Nat → Nat → Byte) (T : Tags) (s : St) : Prop := ∀ x j t, x < 32 → j < z → t < 8 → (T x t).1 < 9 → bt (s.getx (yx x) j) t = bt (C (T x t).1 j) (T x t).2
/-- A row less the lowest rank; every byte shifted by itself; and two registers together. -/
inductive Op | ld (d r : Nat) | sh (left : Bool) (d n k : Nat) | or (d n : Nat)
def ldI (z d D : Nat) : Ln Lab := if z = 32 then .i (.ldy (yx d) ⟨.cx, none, D, 0, .x1⟩) else .i (.ldz (yx d) ⟨.cx, none, D, 0, .x1⟩)
def Op.ln (z w off : Nat) : Op → List (Ln Lab)
  | .ld d r => [ldI z d (w * r + off), .i (.avx2 (.bin .subs z (yx d) (yx d) .x0))]
  | .sh l d n k => [.i (.avx2 (.shi l z k (yx d) (yx n))), .i (.avx2 (.binm .and z (yx d) (yx d) ⟨.di, none, mask l k, 0, .x1⟩))]
  | .or d n => [.i (.avx2 (.bin .or z (yx d) (yx d) (yx n)))]
def Op.tag (b : Nat) (T : Tags) : Op → Tags
  | .ld d r => fun x t => if x = d then (if t < b then (r, t) else (8, 0)) else T x t
  | .sh l d n k => fun x t => if x = d then (if l then (if k ≤ t then T n (t - k) else (8, 0)) else if t + k < 8 then T n (t + k) else (8, 0)) else T x t
  | .or d n => fun x t => if x = d then (if (T d t).1 = 8 then T n t else if (T n t).1 = 8 then T d t else (9, 0)) else T x t
def Op.fine : Op → Bool | .ld d r => 0 < d && d < 32 && r < 8 | .sh l d n k => 0 < d && d < 32 && n < 32 && Masked l k | .or d n => 0 < d && d < 32 && n < 32
/-- The code for `d` bits, and the registers with its `d` rows. -/
def ops : Nat → List Op
  | 2 => [.ld 1 0, .ld 2 1, .sh true 2 2 2, .or 1 2, .ld 2 2, .sh true 2 2 4, .or 1 2, .ld 2 3, .sh true 2 2 6, .or 1 2, .ld 2 4, .ld 3 5, .sh true 3 3 2, .or 2 3, .ld 3 6, .sh true 3 3 4, .or 2 3, .ld 3 7, .sh true 3 3 6, .or 2 3]
  | 3 => [.ld 1 0, .ld 2 1, .sh true 2 2 3, .or 1 2, .ld 2 2, .sh true 3 2 6, .or 1 3, .sh false 2 2 2, .ld 3 3, .sh true 3 3 1, .or 2 3, .ld 3 4, .sh true 3 3 4, .or 2 3, .ld 3 5, .sh true 4 3 7, .or 2 4, .sh false 3 3 1, .ld 4 6, .sh true 4 4 2, .or 3 4, .ld 4 7, .sh true 4 4 5, .or 3 4]
  | 4 => [.ld 1 0, .ld 2 1, .sh true 2 2 4, .or 1 2, .ld 2 2, .ld 3 3, .sh true 3 3 4, .or 2 3, .ld 3 4, .ld 4 5, .sh true 4 4 4, .or 3 4, .ld 4 6, .ld 5 7, .sh true 5 5 4, .or 4 5]
  | 5 => [.ld 1 0, .ld 2 1, .sh true 3 2 5, .or 1 3, .sh false 2 2 3, .ld 3 2, .sh true 3 3 2, .or 2 3, .ld 3 3, .sh true 4 3 7, .or 2 4, .sh false 3 3 1, .ld 4 4, .sh true 5 4 4, .or 3 5, .sh false 4 4 4, .ld 5 5, .sh true 5 5 1, .or 4 5, .ld 5 6, .sh true 6 5 6, .or 4 6, .sh false 5 5 2, .ld 6 7, .sh true 6 6 3, .or 5 6]
  | 6 => [.ld 1 0, .ld 2 1, .sh true 3 2 6, .or 1 3, .sh false 2 2 2, .ld 3 2, .sh true 4 3 4, .or 2 4, .sh false 3 3 4, .ld 4 3, .sh true 4 4 2, .or 3 4, .ld 4 4, .ld 5 5, .sh true 6 5 6, .or 4 6, .sh false 5 5 2, .ld 6 6, .sh true 7 6 4, .or 5 7, .sh false 6 6 4, .ld 7 7, .sh true 7 7 2, .or 6 7]
  | _ => [.ld 1 0, .ld 2 1, .sh true 3 2 7, .or 1 3, .sh false 2 2 1, .ld 3 2, .sh true 4 3 6, .or 2 4, .sh false 3 3 2, .ld 4 3, .sh true 5 4 5, .or 3 5, .sh false 4 4 3, .ld 5 4, .sh true 6 5 4, .or 4 6, .sh false 5 5 4, .ld 6 5, .sh true 7 6 3, .or 5 7, .sh false 6 6 5, .ld 7 6, .sh true 8 7 2, .or 6 8, .sh false 7 7 6, .ld 8 7, .sh true 8 8 1, .or 7 8]
def outs : Nat → List Nat
  | 2 => [1, 2]
  | 3 => [1, 2, 3]
  | 4 => [1, 2, 3, 4]
  | 5 => [1, 2, 3, 4, 5]
  | 6 => [1, 2, 3, 4, 5, 6]
  | _ => [1, 2, 3, 4, 5, 6, 7]
set_option maxRecDepth 4000 in
/-- Every bit of the output is the right one. This is all that is special about a number of bits. -/
theorem tags_ok : ∀ d, d < 8 → 2 ≤ d → (ops d).all Op.fine = true ∧ ((outs d).length = d ∧ (outs d).all (· < 32) = true) ∧ ∀ q, q < d → ∀ t, t < 8 → (ops d).foldl (Op.tag d) (fun _ _ => (9, 0)) ((outs d).getD q 0) t = ((8 * q + t) / d, (8 * q + t) % d) := by decide +kernel

/-- Only vectors have changed, and not `x0`. -/
structure Only (s t : St) : Prop where
  r : ∀ r, t.get r = s.get r
  x0 : t.x0 = s.x0
  m : t.m = s.m
theorem Only.setx {s u : St} (h : Only s u) {d : Nat} (hd : 0 < d ∧ d < 32) {f : Nat → Byte} : Only s (u.setx (yx d) f) :=
  ⟨fun r => get_setx.trans (h.r r), (getx_other (x := .x0) (yx_ne 0 (by decide) d hd.2 (by omega))).trans h.x0, m_setx.trans h.m⟩
/-- What the code finds in memory: the rows, at `S`, and the masks, in the table at `T`. -/
structure Rows (W : World) (C : Nat → Nat → Byte) (z w off b base : Nat) (s : St) : Prop where
  size : z = 32 ∨ z = 16
  bs : base < 256 ∧ ∀ j, j < 32 → s.x0 j = BitVec.ofNat 8 base
  ld : ∀ r, r < 8 → Rd W (s.cx + (w * r + off)) z ∧ s.cx + (w * r + off) < W64 ∧ ∀ j, j < z → BitVec.ofNat 8 ((s.m (s.cx + (w * r + off) + j)).toNat - base) = C r j
  lt : ∀ r j, r < 8 → j < z → (C r j).toNat < 2 ^ b
  zero : ∀ j, C 8 j = 0
  msk : ∀ l k, Masked l k → W.ro (s.di + mask l k) z ∧ ∀ i, i < 32 → s.m (s.di + mask l k + i) = maskByte l k
  top : s.di + 54688 < W64
theorem Rep.set {C : Nat → Nat → Byte} {T T' : Tags} {s : St} (R : Rep z C T s) {d : Nat} (hd : 0 < d ∧ d < 32) {f : Nat → Byte} (ht : ∀ x t, x ≠ d → T' x t = T x t)
    (h : ∀ j t, j < z → t < 8 → (T' d t).1 < 9 → bt (f j) t = bt (C (T' d t).1 j) (T' d t).2) : Rep z C T' (s.setx (yx d) f) := fun x j t hx hj h8 hr => by
  by_cases c : x = d
  · subst c; rw [getx_setx]; exact h j t hj h8 hr
  · rw [getx_other (yx_ne x hx d hd.2 c)]; rw [ht x t c] at hr ⊢; exact R x j t hx hj h8 hr
theorem ops_ok {C : Nat → Nat → Byte} {s : St} {off b : Nat} (H : Rows W C z w off b base s) : ∀ {l : List Op} {T : Tags} {u : St}, Rep z C T u → Only s u → l.all Op.fine = true →
    (∀ u, Only s u → Rep z C (l.foldl (Op.tag b) T) u → Run code W Q c' u) → Run code W Q (l.flatMap (Op.ln z w off) ++ c') u
  | [], T, u, R, o, _, g => g u o R
  | p :: l, T, u, R, o, h, g => by
    rw [List.all_cons, Bool.and_eq_true] at h
    have hz := H.size
    rw [List.flatMap_cons, List.append_assoc]
    cases p with
    | ld d r =>
      have f := h.1; simp only [Op.fine, Bool.and_eq_true, decide_eq_true_eq] at f
      obtain ⟨rd, lt, val⟩ := H.ld r f.2
      have ea : u.ea ⟨.cx, none, w * r + off, 0, .x1⟩ = s.cx + (w * r + off) := by
        have : u.cx = s.cx := o.r .cx
        dsimp only [St.ea, St.get, St.idx, Sc.mul]; rw [this]; omega
      have fin : ∀ F : Nat → Byte, (∀ j, j < z → F j = s.m (s.cx + (w * r + off) + j)) → Run code W Q (.i (.avx2 (.bin .subs z (yx d) (yx d) .x0)) :: (l.flatMap (Op.ln z w off) ++ c')) (u.setx (yx d) F) := fun F hF => by
        refine .i trivial ?_
        dsimp only [next, Y.next]; rw [getx_setx, setx_setx, getx_other (x := .x0) (yx_ne 0 (by decide) d f.1.2 (by omega))]
        refine ops_ok H (T := Op.tag b T (.ld d r)) (R.set f.1 (fun x t c => ite_eq_right c) fun j t hj ht hr => ?_) (o.setx f.1) h.2 g
        have e : (Op.tag b T (.ld d r)) d t = if t < b then (r, t) else (8, 0) := ite_eq_left rfl
        rw [e, ite_eq_left hj]
        have v : Yf.op F (u.getx .x0) .subs j = C r j := by
          dsimp only [Yf.op]; rw [hF j hj, show u.getx .x0 j = BitVec.ofNat 8 base from (congrFun o.x0 j).trans (H.bs.2 j (by omega)), BitVec.toNat_ofNat, Nat.mod_eq_of_lt H.bs.1]; exact val j hj
        rw [v]; split
        · rfl
        · next q => rw [H.zero, bt_zero, bt, Nat.div_eq_of_lt (Nat.lt_of_lt_of_le (H.lt r j f.2 hj) (Nat.pow_le_pow_right (by decide) (by omega)))]
      unfold Op.ln ldI; simp only [List.cons_append, List.nil_append]
      rcases hz with rfl | rfl <;> simp only [ite_true, show ¬ (16 : Nat) = 32 by decide, ite_false]
      · refine .i (by dsimp only [ok]; rw [ea]; exact rd) ?_
        dsimp only [next]; rw [ea, o.m]; exact fin _ fun j hj => rfl
      · refine .i (by dsimp only [ok]; rw [ea]; exact rd) ?_
        dsimp only [next]; rw [ea, o.m]; exact fin _ fun j hj => ite_eq_left hj
    | sh left d n k =>
      have f := h.1; simp only [Op.fine, Bool.and_eq_true, decide_eq_true_eq] at f
      obtain ⟨⟨fd, fn⟩, fk⟩ := f
      have k8 : k < 8 := by unfold Masked at fk; split at fk <;> omega
      obtain ⟨rd, val⟩ := H.msk left k fk
      have ml := mask_le left k k8; have top := H.top
      have ea : ∀ F, (u.setx (yx d) F).ea ⟨.di, none, mask left k, 0, .x1⟩ = s.di + mask left k := fun F => by
        have : (u.setx (yx d) F).get .di = s.di := get_setx.trans (o.r .di)
        dsimp only [St.ea, St.idx, Sc.mul]; rw [this]; omega
      refine .i trivial (.i ?_ ?_)
      · dsimp only [ok, Y.ok, next, Y.next]; rw [ea]
        exact .inr (.inr rd)
      · dsimp only [next, Y.next]; rw [ea, getx_setx, setx_setx, m_setx, o.m]
        refine ops_ok H (T := Op.tag b T (.sh left d n k)) (R.set fd (fun x t c => ite_eq_right c) fun j t hj ht hr => ?_) (o.setx fd) h.2 g
        have e : (Op.tag b T (.sh left d n k)) d t = if left then (if k ≤ t then T n (t - k) else (8, 0)) else if t + k < 8 then T n (t + k) else (8, 0) := ite_eq_left rfl
        rw [e] at hr ⊢
        rw [ite_eq_left hj]
        have v := shifted (x := u.getx (yx n)) (y := fun i => s.m (s.di + mask left k + i)) (l := left) (j := j) k8 ht (val j (by omega))
        have w' : Yf.op (fun j => if j < z then lanes 2 (fun i => if left then lane 2 (u.getx (yx n)) i * 2 ^ k else lane 2 (u.getx (yx n)) i / 2 ^ k) j else 0) (fun i => s.m (s.di + mask left k + i)) .and j =
            Yf.op (lanes 2 fun i => if left then lane 2 (u.getx (yx n)) i * 2 ^ k else lane 2 (u.getx (yx n)) i / 2 ^ k) (fun i => s.m (s.di + mask left k + i)) .and j := by dsimp only [Yf.op]; rw [ite_eq_left hj]
        rw [w', v]
        cases left <;> simp only [Bool.false_eq_true, ite_false, ite_true] at hr ⊢ <;> split at hr <;> rename_i q <;> simp only [q, ite_true, ite_false]
        · exact R n j _ fn hj q hr
        · rw [H.zero, bt_zero]
        · exact R n j _ fn hj (by omega) hr
        · rw [H.zero, bt_zero]
    | or d n =>
      have f := h.1; simp only [Op.fine, Bool.and_eq_true, decide_eq_true_eq] at f
      refine .i trivial ?_
      dsimp only [next, Y.next]
      refine ops_ok H (T := Op.tag b T (.or d n)) (R.set f.1 (fun x t c => ite_eq_right c) fun j t hj ht hr => ?_) (o.setx f.1) h.2 g
      have e : (Op.tag b T (.or d n)) d t = if (T d t).1 = 8 then T n t else if (T n t).1 = 8 then T d t else (9, 0) := ite_eq_left rfl
      rw [e] at hr ⊢
      rw [ite_eq_left hj]; dsimp only [Yf.op]; rw [bt_or]
      split at hr <;> rename_i q
      · have a := R d j t f.1.2 hj ht (by omega)
        rw [q, H.zero, bt_zero] at a
        rw [ite_eq_left a, ite_eq_left q]; exact R n j t f.2 hj ht hr
      · split at hr <;> rename_i q2
        · have a := R n j t f.2 hj ht (by omega)
          rw [q2, H.zero, bt_zero] at a
          have r := R d j t f.1.2 hj ht hr
          rw [ite_eq_right q, ite_eq_left q2, a, ← r]
          have := bt_lt (b := u.getx (yx d) j) (t := t); split <;> omega
        · exact absurd hr (by decide)

/-! ### The code -/
def stI (z D x : Nat) : Ln Lab := if z = 32 then .i (.sty ⟨.ax, none, D, 0, .x1⟩ (yx x)) else .i (.avx2 (.sto 16 ⟨.ax, none, D, 0, .x1⟩ (yx x)))
def strs (z w off : Nat) : Nat → List Nat → List (Ln Lab)
  | _, [] => []
  | q, x :: l => stI z (w * q + off) x :: strs z w off (q + 1) l
/-- `k` times `z` lanes, from lane `off` on. -/
def lanesI (d w z : Nat) : Nat → Nat → List (Ln Lab)
  | 0, _ => []
  | k + 1, off => (ops d).flatMap (Op.ln z w off) ++ (strs z w off 0 (outs d) ++ lanesI d w z k (off + z))
def endI (d w : Nat) (c : Asm.R) (l le : Lab) : List (Ln Lab) := [.i (.add .q .cx .cx (.i (8 * w))), .i (.add .q .ax .ax (.i (w * d))), .i (.dec .q c), .jcc .ne l, .jmp le]
/-- Blocks of 512 codes are done 32 lanes at a time, those of 7 bits 16. -/
def width (d : Nat) : Nat := if d = 7 then 16 else 32
def lab512 : Nat → Lab × Lab | 2 => (.packd2v512, .packd2v512end) | 3 => (.packd3v512, .packd3v512end) | 4 => (.packd4v512, .packd4v512end) | 5 => (.packd5v512, .packd5v512end) | 6 => (.packd6v512, .packd6v512end) | _ => (.packd7v512, .packd7v512end)
def lab128 : Nat → Lab × Lab | 2 => (.packd2v128, .packd2v128end) | 3 => (.packd3v128, .packd3v128end) | 4 => (.packd4v128, .packd4v128end) | 5 => (.packd5v128, .packd5v128end) | 6 => (.packd6v128, .packd6v128end) | _ => (.packd7v128, .packd7v128end)
theorem code512 (h2 : 2 ≤ d) (h7 : d ≤ 7) : code (lab512 d).1 = lanesI d 64 (width d) (64 / width d) 0 ++ endI d 64 .bx (lab512 d).1 (lab512 d).2 := by
  obtain rfl | rfl | rfl | rfl | rfl | rfl : d = 2 ∨ d = 3 ∨ d = 4 ∨ d = 5 ∨ d = 6 ∨ d = 7 := by omega
  all_goals rfl
theorem code128 (h2 : 2 ≤ d) (h7 : d ≤ 7) : code (lab128 d).1 = lanesI d 16 16 1 0 ++ endI d 16 .si (lab128 d).1 (lab128 d).2 := by
  obtain rfl | rfl | rfl | rfl | rfl | rfl : d = 2 ∨ d = 3 ∨ d = 4 ∨ d = 5 ∨ d = 6 ∨ d = 7 := by omega
  all_goals rfl

/-! ### The loops -/
/-- A rank less the lowest one. -/
abbrev cod (m0 : Nat → Byte) (S base j : Nat) : Byte := BitVec.ofNat 8 ((m0 (S + j)).toNat - base)
/-- Whole blocks: `n` ranks at `S`, from `base` on and `2^d` of them, and room for their codes at `D`. `m0` is the memory before. -/
structure Vert (W : World) (m0 : Nat → Byte) (D S T n w d z base : Nat) : Prop where
  hw : Wide w z
  hd : 2 ≤ d ∧ d ≤ 7
  hn : n % (8 * w) = 0
  rd : ∀ a l, S ≤ a → a + l ≤ S + n → Rd W a l
  wr : ∀ a l, D ≤ a → a + l ≤ D + n * d / 8 → 0 < l → Wr W a l
  top : S + n < 281474976710656 ∧ D + n * d / 8 < 281474976710656 ∧ T + 54688 < 281474976710656
  apart : (S + n ≤ D ∨ D + n * d / 8 ≤ S) ∧ (T + 54688 ≤ D ∨ D + n * d / 8 ≤ T)
  ro : ∀ a l, T ≤ a → a + l ≤ T + 54688 → W.ro a l
  masks : ∀ l k, Masked l k → ∀ i, i < 32 → m0 (T + mask l k + i) = maskByte l k
  bs : base < 256
  codes : ∀ j, j < n → (m0 (S + j)).toNat < base + 2 ^ d
/-- `b` blocks are done, and `di` lanes of the next one. `s0` is the state before, and `c` counts the blocks that are left. -/
structure At (m0 : Nat → Byte) (D S T n w d z base : Nat) (c : Asm.R) (s0 : St) (b di : Nat) (s : St) : Prop where
  ax : s.ax = D + b * (w * d)
  cx : s.cx = S + b * (8 * w)
  dii : s.di = T
  left : (s.get c + b) * (8 * w) = n ∧ 0 < s.get c
  x0 : ∀ j, j < 32 → s.x0 j = BitVec.ofNat 8 base
  out : ∀ i, Dom w d z b di 0 i → s.m (D + i) = vbyte w d (cod m0 S base) i
  keep : ∀ i, i < D ∨ D + n * d / 8 ≤ i → s.m i = m0 i
  rest : ∀ r, r ≠ .ax → r ≠ .cx → r ≠ c → s.get r = s0.get r
/-- The `d` rows are stored. `E` is what the output should be. -/
theorem strs_ok {b di Z : Nat} {E : Nat → Byte} (hw : Wide w z) (h2 : 2 ≤ d) (h7 : d ≤ 7) (dz : di % z = 0) (lt : di < w) (wr : ∀ a l, D ≤ a → a + l ≤ D + Z → 0 < l → Wr W a l) (top : D + Z < 281474976710656)
    (room : ∀ q, q < d → b * (w * d) + di + q * w + z ≤ Z) : ∀ {l : List Nat} {q : Nat} {s : St}, q + l.length = d → s.ax = D + b * (w * d) →
      (∀ i (h : i < l.length) j, j < z → s.getx (yx l[i]) j = E (b * (w * d) + di + (q + i) * w + j)) → (∀ i, Dom w d z b di q i → s.m (D + i) = E i) →
      (∀ m, (∀ i, Dom w d z b di d i → m (D + i) = E i) → (∀ i, i < D ∨ D + Z ≤ i → m i = s.m i) → Run code W Q c' { s with m := m }) → Run code W Q (strs z w di q l ++ c') s
  | [], q, s, e, _, _, dn, g => g s.m (fun i h => dn i (by rw [show q = d from e]; exact h)) fun _ _ => rfl
  | x :: l, q, s, e, ax, hx, dn, g => by
    rw [List.length_cons] at e
    have rm := room q (by omega)
    have z' : q * w + w = (q + 1) * w := (Nat.succ_mul q w).symm
    have zc : w * q = q * w := Nat.mul_comm ..
    have z0 : 0 < z := by have := hw.size; omega
    have ea : s.ea ⟨.ax, none, w * q + di, 0, .x1⟩ = D + (b * (w * d) + di + q * w) := by dsimp only [St.ea, St.get, St.idx, Sc.mul]; omega
    have wr' := wr (D + (b * (w * d) + di + q * w)) z (by omega) (by omega) z0
    have fin : Run code W Q (strs z w di (q + 1) l ++ c') { s with m := put s.m (D + (b * (w * d) + di + q * w)) z (s.getx (yx x)) } := by
      refine strs_ok (E := E) hw h2 h7 dz lt wr top room (l := l) (q := q + 1) (by omega) ax (fun i h j hj => ?_) (fun i h => ?_) fun m h k => ?_
      · have := hx (i + 1) (by simp only [List.length_cons]; omega) j hj
        rw [show q + 1 + i = q + (i + 1) by omega]; exact (show _ = s.getx (yx l[i]) j by cases yx l[i] <;> rfl).trans this
      · dsimp only
        by_cases c : b * (w * d) + di + q * w ≤ i ∧ i < b * (w * d) + di + q * w + z
        · unfold put; rw [ite_eq_left (by omega), show D + i - (D + (b * (w * d) + di + q * w)) = i - (b * (w * d) + di + q * w) by omega]
          exact (hx 0 (by simp) _ (by omega)).trans (congrArg E (by rw [Nat.add_zero]; omega))
        · rw [put_out (by omega)]; exact dn i ((h.store hw h2 h7 dz lt (by omega)).resolve_right c)
      · exact g m h fun i hi => (k i hi).trans (put_out (by omega))
    unfold strs stI; rw [List.cons_append]
    rcases hw.size with rfl | rfl <;> simp only [ite_true, show ¬ (16 : Nat) = 32 by decide, ite_false]
    · refine .i (by dsimp only [ok]; rw [ea]; exact wr') ?_
      dsimp only [next]; rw [ea]; exact fin
    · refine .i (by dsimp only [ok, Y.ok]; rw [ea]; exact wr') ?_
      dsimp only [next, Y.next]; rw [ea]; exact fin
/-- The rows of `z` lanes. -/
def rowsAt (m0 : Nat → Byte) (S w base a r j : Nat) : Byte := if r < 8 then cod m0 S base (a + r * w + j) else 0
theorem hx_ok {b di : Nat} {s : St} (hw : Wide w z) (h2 : 2 ≤ d) (h7 : d ≤ 7) (dz : di % z = 0) (lt : di < w)
    (R : Rep z (rowsAt m0 S w base (b * (8 * w) + di)) ((ops d).foldl (Op.tag d) fun _ _ => (9, 0)) s) (i : Nat) (h : i < (outs d).length) (j : Nat) (hj : j < z) :
    s.getx (yx (outs d)[i]) j = vbyte w d (cod m0 S base) (b * (w * d) + di + (0 + i) * w + j) := by
  obtain ⟨-, ⟨len, al⟩, tg⟩ := tags_ok d (by omega) h2
  have hi : i < d := by omega
  have r := at_row (b := b) hw h2 h7 dz lt hi hj
  refine bt_ext fun t ht => ?_
  have tg := tg i hi t ht
  rw [List.getD_eq_getElem?_getD, List.getElem?_eq_getElem h, Option.getD_some] at tg
  have l : (8 * i + t) / d < 8 := by rw [Nat.div_lt_iff_lt_mul (by omega)]; omega
  have q := R (outs d)[i] j t (of_decide_eq_true (List.all_eq_true.1 al _ (List.getElem_mem h))) hj ht (by rw [tg]; dsimp only; omega)
  rw [q, tg, vbyte, bt_by ht (by exact bt_lt), Nat.zero_add, vcode, r.1, r.2.1, r.2.2, rowsAt]
  dsimp only; rw [ite_eq_left l]
  exact congrArg (fun k => bt (cod m0 S base k) _) (by omega)
/-- `k` times `z` lanes. -/
theorem lanes_ok (V : Vert W m0 D S T n w d z base) {c : Asm.R} {s0 : St} {b : Nat} : ∀ {k di : Nat} {s : St}, di + k * z = w → di % z = 0 → At m0 D S T n w d z base c s0 b di s →
    (∀ s, At m0 D S T n w d z base c s0 b w s → Run code W Q c' s) → Run code W Q (lanesI d w z k di ++ c') s
  | 0, di, s, e, _, A, g => g s (by rw [show w = di by omega]; rw [show w = di by omega] at A; exact A)
  | k + 1, di, s, e, dz, A, g => by
    obtain ⟨hw, ⟨h2, h7⟩, hn, rd, wr, top, ap, ro, masks, bs, codes⟩ := V
    obtain ⟨ax, cx, dii, ⟨left, pos⟩, x0, out, keep, rest⟩ := A
    have z0 : 0 < z := by have := hw.size; omega
    have e' : (k + 1) * z = k * z + z := Nat.succ_mul ..
    have lt : di < w := by omega
    have hb : b * (8 * w) + 8 * w ≤ n := by
      have := Nat.mul_le_mul_right (8 * w) (show b + 1 ≤ s.get c + b by omega); rw [left, Nat.succ_mul] at this; exact this
    have io := fun q hq => in_out (b := b) (di := di) (q := q) hw h2 h7 dz lt hq hb
    have io0 := io 0 (by omega)
    obtain ⟨fine, ⟨len, -⟩, -⟩ := tags_ok d (by omega) h2
    unfold lanesI; rw [List.append_assoc, List.append_assoc]
    have rw7 : ∀ r, r < 8 → w * r ≤ 7 * w ∧ w * r = r * w := fun r hr => ⟨by rw [Nat.mul_comm]; exact Nat.mul_le_mul_right w (by omega), Nat.mul_comm ..⟩
    have H : Rows W (rowsAt m0 S w base (b * (8 * w) + di)) z w di d base s := by
      refine ⟨hw.size, ⟨bs, x0⟩, fun r hr => ?_, fun r j hr hj => ?_, fun j => rfl, fun l k hk => ?_, by omega⟩
      · have := rw7 r hr
        refine ⟨rd _ _ (by omega) (by omega), by omega, fun j hj => ?_⟩
        rw [keep _ (by omega)]; unfold rowsAt; rw [ite_eq_left hr]
        exact congrArg (fun a => BitVec.ofNat 8 ((m0 a).toNat - base)) (by omega)
      · have := rw7 r hr
        unfold rowsAt; rw [ite_eq_left hr, BitVec.toNat_ofNat]
        have := codes (b * (8 * w) + di + r * w + j) (by omega)
        exact Nat.lt_of_le_of_lt (Nat.mod_le _ _) (by have := Nat.two_pow_pos d; omega)
      · have ml := mask_le l k (by unfold Masked at hk; split at hk <;> omega)
        have z32 : z ≤ 32 := by have := hw.size; omega
        exact ⟨ro _ _ (by omega) (by omega), fun i hi => by rw [keep _ (by omega), dii]; exact masks l k hk i hi⟩
    refine ops_ok H (T := fun _ _ => (9, 0)) (fun _ _ _ _ _ _ h => absurd h (Nat.lt_irrefl 9)) ⟨fun _ => rfl, rfl, rfl⟩ fine fun u o R => ?_
    refine strs_ok (E := vbyte w d (cod m0 S base)) hw h2 h7 dz lt wr top.2.1 io (l := outs d) (q := 0) (by omega) ((o.r .ax).trans ax) (hx_ok hw h2 h7 dz lt R) (by rw [o.m]; exact out) fun m dn k' => ?_
    refine lanes_ok ⟨hw, ⟨h2, h7⟩, hn, rd, wr, top, ap, ro, masks, bs, codes⟩ (k := k) (by omega) (by rw [Nat.add_mod_right]; exact dz)
      ⟨(o.r .ax).trans ax, (o.r .cx).trans cx, (o.r .di).trans dii, ?_, fun j hj => (congrFun o.x0 j).trans (x0 j hj), fun i h => dn i (h.lanes hw h2 h7), fun i h => (k' i h).trans (by rw [o.m]; exact keep i h), fun r h1 h2 h3 => ?_⟩ g
    · rw [show ({ u with m := m } : St).get c = s.get c from (show _ = u.get c by cases c <;> rfl).trans (o.r c)]; exact ⟨left, pos⟩
    · exact ((show _ = u.get r by cases r <;> rfl).trans (o.r r)).trans (rest r h1 h2 h3)
/-- All blocks are done. -/
structure Ended (m0 : Nat → Byte) (D S T n w d base : Nat) (c : Asm.R) (s0 s : St) : Prop where
  ax : s.ax = D + n * d / 8
  cx : s.cx = S + n
  dii : s.di = T
  x0 : ∀ j, j < 32 → s.x0 j = BitVec.ofNat 8 base
  out : ∀ i, i < n * d / 8 → s.m (D + i) = vbyte w d (cod m0 S base) i
  keep : ∀ i, i < D ∨ D + n * d / 8 ≤ i → s.m i = m0 i
  rest : ∀ r, r ≠ .ax → r ≠ .cx → r ≠ c → s.get r = s0.get r
theorem loop_ok (V : Vert W m0 D S T n w d z base) {c : Asm.R} (hc : c = .bx ∨ c = .si) {k : Nat} {l le : Lab} (hl : code l = lanesI d w z k 0 ++ endI d w c l le) (kz : k * z = w) {s0 : St}
    (g : ∀ s, Ended m0 D S T n w d base c s0 s → Run code W Q (code le) s) : ∀ (μ : Nat) {b : Nat} {s : St}, s.get c = μ → At m0 D S T n w d z base c s0 b 0 s → Run code W Q (code l) s := by
  intro μ
  induction μ using Nat.strongRecOn with
  | _ μ ih =>
  intro b s hμ A
  rw [hl]
  refine lanes_ok V (by omega) (Nat.zero_mod _) A fun u B => ?_
  obtain ⟨hw, ⟨h2, h7⟩, hn, -, -, top, -, -, -, -, -⟩ := V
  have cu : u.get c = s.get c := by
    have h1 := A.left.1; have h2 := B.left.1
    have := Nat.eq_of_mul_eq_mul_right (show 0 < 8 * w by have := hw.lanes; omega) (h1.trans h2.symm); omega
  obtain ⟨ax, cx, dii, ⟨left, pos⟩, x0, out, keep, rest⟩ := B
  have e1 : (b + 1) * (w * d) = b * (w * d) + w * d := Nat.succ_mul ..
  have e2 : (b + 1) * (8 * w) = b * (8 * w) + 8 * w := Nat.succ_mul ..
  have hb : (b + 1) * (8 * w) ≤ n := by rw [← left]; exact Nat.mul_le_mul_right _ (by omega)
  have q8 : ∀ x, x * (8 * w) * d = 8 * (x * (w * d)) := fun x => by simp only [Nat.mul_assoc, Nat.mul_left_comm]
  have hz : (b + 1) * (w * d) ≤ n * d / 8 := by have := Nat.mul_le_mul_right d hb; rw [q8] at this; omega
  have dn : ∀ i, Dom w d z (b + 1) 0 0 i → u.m (D + i) = vbyte w d (cod m0 S base) i := fun i h => out i (h.block hw)
  have step : ∀ t : St, t.ax = u.ax + w * d → t.cx = u.cx + 8 * w → t.di = u.di → t.x0 = u.x0 → t.m = u.m → t.get c + 1 = u.get c → (∀ r, r ≠ .ax → r ≠ .cx → r ≠ c → t.get r = u.get r) →
      (0 < t.get c → Run code W Q (code l) t) ∧ (t.get c = 0 → Run code W Q (code le) t) := fun t hax hcx hdi hx hm hct hr => by
    refine ⟨fun p => ih (t.get c) (by omega) rfl (b := b + 1) ⟨by omega, by omega, hdi.trans dii, ⟨by rw [← left]; congr 1; omega, p⟩, fun j hj => (congrFun hx j).trans (x0 j hj), by rw [hm]; exact dn, by rw [hm]; exact keep, fun r a b c => (hr r a b c).trans (rest r a b c)⟩, fun p => g t ?_⟩
    have n' : (b + 1) * (8 * w) = n := by rw [← left]; congr 1; omega
    have z' : n * d / 8 = (b + 1) * (w * d) := by rw [← n', q8]; exact Nat.mul_div_cancel_left _ (by decide)
    refine ⟨by omega, by omega, hdi.trans dii, fun j hj => (congrFun hx j).trans (x0 j hj), fun i hi => ?_, by rw [hm]; exact keep, fun r a b c => (hr r a b c).trans (rest r a b c)⟩
    rw [hm]; refine dn i (.inl ?_)
    rw [Nat.div_lt_iff_lt_mul (Nat.mul_pos (by have := hw.lanes; omega) (by omega))]; omega
  have small : u.get c ≤ n := by
    have := Nat.le_mul_of_pos_right (u.get c + b) (show 0 < 8 * w by have := hw.lanes; omega); omega
  unfold endI
  clear out dn keep rest A ih g
  rcases hc with rfl | rfl <;> dsimp only [St.get] at pos left cu small
  all_goals
    x1; x1; x1
    refine Run.br _ rfl (fun c => ?_) fun c => .jmp ?_
    · simp only [Bool.not_eq_true', decide_eq_false_iff_not] at c
      refine (step _ ?_ ?_ ?_ ?_ ?_ ?_ ?_).1 ?_
      all_goals first
        | exact rfl
        | (dsimp only [St.get]; omega)
        | (intro r a b c; cases r <;> first | rfl | exact absurd rfl a | exact absurd rfl b | exact absurd rfl c)
    · simp only [Bool.not_eq_false', decide_eq_true_eq] at c
      refine (step _ ?_ ?_ ?_ ?_ ?_ ?_ ?_).2 ?_
      all_goals first
        | exact rfl
        | (dsimp only [St.get]; omega)
        | (intro r a b c; cases r <;> first | rfl | exact absurd rfl a | exact absurd rfl b | exact absurd rfl c)
end Minlz.Huffman.AMD64.Pack
