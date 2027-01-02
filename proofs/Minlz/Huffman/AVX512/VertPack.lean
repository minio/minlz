import Minlz.Huffman.PackBlocks
import Minlz.Huffman.AVX512.Split
import Minlz.Huffman.AVX512.Verticals
/-! The Huffman encoder with AVX-512: the loops of `packAsm` for vertical codes of 2 to 7 bits, all 64 or 16 lanes of a block at once. -/
namespace Minlz.Huffman.AVX512.Pack
open Minlz.Asm Packs
open _root_.Minlz.AMD64 (el els el_els els_bit el_vec)
set_option linter.unusedSimpArgs false
variable {W : World} {Q : St → Prop} {m0 : Nat → Byte} {D S n w z d base : Nat} {c' : List (Ln Lab)}

/-! ### Masks -/
/-- The masks that the code for `d` bits has in the registers from `z1` on: shifts to the left or to the right, and by how much. -/
def msks : Nat → List (Bool × Nat)
  | 2 => [(true, 2), (true, 4), (true, 6)]
  | 3 => [(true, 3), (true, 6), (false, 2), (true, 1), (true, 4), (true, 7), (false, 1), (true, 2), (true, 5)]
  | 4 => [(true, 4)]
  | 5 => [(true, 5), (false, 3), (true, 2), (true, 7), (false, 1), (true, 4), (false, 4), (true, 1), (true, 6), (false, 2), (true, 3)]
  | 6 => [(true, 6), (false, 2), (true, 4), (false, 4), (true, 2)]
  | _ => [(true, 7), (false, 1), (true, 6), (false, 2), (true, 5), (false, 3), (true, 4), (false, 4), (true, 3), (false, 5), (true, 2), (false, 6), (true, 1)]
abbrev mk (d r : Nat) : Bool × Nat := (msks d).getD (r - 1) (true, 0)
/-- Where a mask is in the table, in units of 4 bytes. -/
def maskAt : Bool × Nat → Nat | (true, k) => k | (false, k) => 8 + k
/-- The first register that the code may change. The output is in this one and those that follow it. -/
abbrev fst (d : Nat) : Nat := (msks d).length + 1
/-- What stays in registers: less the lowest rank, and the masks. -/
def Const (d base : Nat) (s : St) : Prop := (∀ j, j < 64 → el 8 (s.zs.z 0) j = BitVec.ofNat 8 (256 - base)) ∧ ∀ r, 0 < r → r < fst d → ∀ j, j < 64 → el 8 (s.zs.z (rg r)) j = maskByte (mk d r).1 (mk d r).2
theorem const_ok : Steady (Const d base) := fun u t h _ _ e => by unfold Const; rw [e]; exact h

/-! ### How rows of codes are put together -/
@[reducible] def reg (s : St) (x j : Nat) : Byte := el 8 (s.zs.z (rg x)) j
/-- A row less the lowest rank; a shift of 2 bytes at a time; `d := d or (n and mask r)`; and `d := d and mask r`. -/
inductive Op | ld (d r : Nat) | sh (left : Bool) (d n k : Nat) | tern (d n r : Nat) | and (d r : Nat)
def dir (l : Bool) : AMD64.Shi := if l then .sllw else .srlw
def Op.ln (z : Nat) : Op → Ln Lab
  | .ld d r => .i (.avx (.binm .addb z (rg d) 0 ⟨.cx, none, z * r, 0, .x1⟩))
  | .sh l d n k => .i (.avx (.reg (shr z (dir l) k) (rg d) (rg n) 0 0))
  | .tern d n r => .i (.avx (.reg (if z = 64 then .ternlog 248 else .ternlogl 128 248) (rg d) (rg n) (rg r) 0))
  | .and d r => .i (.avx (.reg (.bin .andd (8 * z)) (rg d) (rg d) (rg r) 0))
/-- Whether a mask has bit `t` of a byte. -/
def on (q : Bool × Nat) (t : Nat) : Bool := if q.1 then decide (q.2 ≤ t) else decide (t + q.2 < 8)
def Op.tag (e b : Nat) (T : Tags) : Op → Tags
  | .ld d r => fun x t => if x = d then (if t < b then (r, t) else (8, 0)) else T x t
  | .sh l d n k => fun x t => if x = d then (if l then (if k ≤ t then T n (t - k) else (9, 0)) else if t + k < 8 then T n (t + k) else (9, 0)) else T x t
  | .tern d n r => fun x t => if x = d then (if on (mk e r) t then (if (T d t).1 = 8 then T n t else if (T n t).1 = 8 then T d t else (9, 0)) else T d t) else T x t
  | .and d r => fun x t => if x = d then (if on (mk e r) t then T d t else (8, 0)) else T x t
def Op.fine (e : Nat) : Op → Bool
  | .ld d r => fst e ≤ d && d < 32 && r < 8 | .sh _ d n k => fst e ≤ d && d < 32 && n < 32 && k < 8
  | .tern d n r => fst e ≤ d && d < 32 && n < 32 && 0 < r && r < fst e | .and d r => fst e ≤ d && d < 32 && 0 < r && r < fst e
/-- The code for `d` bits. -/
def ops : Nat → List Op
  | 2 => [.ld 4 0, .ld 5 1, .sh true 5 5 2, .tern 4 5 1, .ld 5 2, .sh true 5 5 4, .tern 4 5 2, .ld 5 3, .sh true 5 5 6, .tern 4 5 3, .ld 5 4, .ld 6 5, .sh true 6 6 2, .tern 5 6 1, .ld 6 6, .sh true 6 6 4, .tern 5 6 2, .ld 6 7, .sh true 6 6 6, .tern 5 6 3]
  | 3 => [.ld 10 0, .ld 11 1, .sh true 11 11 3, .tern 10 11 1, .ld 11 2, .sh true 12 11 6, .tern 10 12 2, .sh false 11 11 2, .and 11 3, .ld 12 3, .sh true 12 12 1, .tern 11 12 4, .ld 12 4, .sh true 12 12 4, .tern 11 12 5, .ld 12 5, .sh true 13 12 7, .tern 11 13 6, .sh false 12 12 1, .and 12 7, .ld 13 6, .sh true 13 13 2, .tern 12 13 8, .ld 13 7, .sh true 13 13 5, .tern 12 13 9]
  | 4 => [.ld 2 0, .ld 3 1, .sh true 3 3 4, .tern 2 3 1, .ld 3 2, .ld 4 3, .sh true 4 4 4, .tern 3 4 1, .ld 4 4, .ld 5 5, .sh true 5 5 4, .tern 4 5 1, .ld 5 6, .ld 6 7, .sh true 6 6 4, .tern 5 6 1]
  | 5 => [.ld 12 0, .ld 13 1, .sh true 14 13 5, .tern 12 14 1, .sh false 13 13 3, .and 13 2, .ld 14 2, .sh true 14 14 2, .tern 13 14 3, .ld 14 3, .sh true 15 14 7, .tern 13 15 4, .sh false 14 14 1, .and 14 5, .ld 15 4, .sh true 16 15 4, .tern 14 16 6, .sh false 15 15 4, .and 15 7, .ld 16 5, .sh true 16 16 1, .tern 15 16 8, .ld 16 6, .sh true 17 16 6, .tern 15 17 9, .sh false 16 16 2, .and 16 10, .ld 17 7, .sh true 17 17 3, .tern 16 17 11]
  | 6 => [.ld 6 0, .ld 7 1, .sh true 8 7 6, .tern 6 8 1, .sh false 7 7 2, .and 7 2, .ld 8 2, .sh true 9 8 4, .tern 7 9 3, .sh false 8 8 4, .and 8 4, .ld 9 3, .sh true 9 9 2, .tern 8 9 5, .ld 9 4, .ld 10 5, .sh true 11 10 6, .tern 9 11 1, .sh false 10 10 2, .and 10 2, .ld 11 6, .sh true 12 11 4, .tern 10 12 3, .sh false 11 11 4, .and 11 4, .ld 12 7, .sh true 12 12 2, .tern 11 12 5]
  | _ => [.ld 14 0, .ld 15 1, .sh true 16 15 7, .tern 14 16 1, .sh false 15 15 1, .and 15 2, .ld 16 2, .sh true 17 16 6, .tern 15 17 3, .sh false 16 16 2, .and 16 4, .ld 17 3, .sh true 18 17 5, .tern 16 18 5, .sh false 17 17 3, .and 17 6, .ld 18 4, .sh true 19 18 4, .tern 17 19 7, .sh false 18 18 4, .and 18 8, .ld 19 5, .sh true 20 19 3, .tern 18 20 9, .sh false 19 19 5, .and 19 10, .ld 20 6, .sh true 21 20 2, .tern 19 21 11, .sh false 20 20 6, .and 20 12, .ld 21 7, .sh true 21 21 1, .tern 20 21 13]
theorem mk_lt : ∀ d, d < 8 → ∀ r, r < 32 → (mk d r).2 < 8 := by decide
set_option maxRecDepth 8000 in
/-- Every bit of the output is the right one. This is all that is special about a number of bits. -/
theorem tags_ok : ∀ d, d < 8 → 2 ≤ d → (ops d).all (Op.fine d) = true ∧ fst d + d ≤ 32 ∧ ∀ q, q < d → ∀ t, t < 8 → (ops d).foldl (Op.tag d d) (fun _ _ => (9, 0)) (fst d + q) t = ((8 * q + t) / d, (8 * q + t) % d) := by decide +kernel

theorem or_and_bit {D a M : BitVec 512} {j i : Nat} (hj : j < 64) (hi : i < 8) : (el 8 (AMD64.ternlog 248 D a M) j).getLsbD i = ((el 8 D j).getLsbD i || ((el 8 a j).getLsbD i && (el 8 M j).getLsbD i)) := by
  rw [el_bit hi, el_bit hi, el_bit hi, el_bit hi]
  refine (els_bit 1 _ (by decide) 512 _ (by decide)).trans ?_
  rw [Nat.div_one, Nat.mod_one, decide_eq_true (show 8 * j + i < 1 * 512 by omega), Bool.true_and]
  cases D.getLsbD (8 * j + i) <;> cases a.getLsbD (8 * j + i) <;> cases M.getLsbD (8 * j + i) <;> rfl
theorem and_at {x y : BitVec 512} {j : Nat} (hz : z ≤ 64) (hj : j < z) : el 8 (AMD64.bin .andd (8 * z) x y) j = el 8 x j &&& el 8 y j := by
  rw [AMD64.bin, low_el hj]
  apply BitVec.eq_of_getLsbD_eq; intro i hi
  rw [el_bit hi, BitVec.getLsbD_and, el_bit hi, el_bit hi]
  refine (els_bit 32 _ (by decide) (512 / 32) _ (by decide)).trans ?_
  simp only [AMD64.Bin.op, el, BitVec.getLsbD_and, BitVec.getLsbD_extractLsb']
  rw [decide_eq_true (show 8 * j + i < 32 * (512 / 32) by omega), decide_eq_true (show (8 * j + i) % 32 < 32 by omega), Nat.div_add_mod]; simp only [Bool.true_and]
theorem add_at {x y : BitVec 512} {j : Nat} (hz : z ≤ 64) (hj : j < z) : el 8 (AMD64.bin .addb (8 * z) x y) j = el 8 x j + el 8 y j := by
  rw [AMD64.bin, low_el hj]; exact el_els (n := 64) (by decide) (by decide) (show j < 64 by omega)
theorem less {b : Byte} (h : base < 256) (l : base ≤ b.toNat) : BitVec.ofNat 8 (256 - base) + b = BitVec.ofNat 8 (b.toNat - base) := by
  apply BitVec.eq_of_toNat_eq; rw [BitVec.toNat_add, BitVec.toNat_ofNat, BitVec.toNat_ofNat]; have := b.isLt; omega

/-- Only vectors have changed. -/
structure Only (s t : St) : Prop where
  r : ∀ r, t.get r = s.get r
  m : t.m = s.m
theorem Const.set {s : St} (h : Const d base s) {x : Nat} (hx : fst d ≤ x ∧ x < 32) {v : BitVec 512} : Const d base (s.setz (rg x) v) := by
  have p : 0 < x := Nat.lt_of_lt_of_le (Nat.succ_pos _) hx.1
  refine ⟨fun j hj => ?_, fun r h0 hr j hj => ?_⟩
  · rw [show (s.setz (rg x) v).zs.z 0 = s.zs.z 0 from setz_ne (rg_ne (a := 0) (by decide) hx.2 (by omega))]; exact h.1 j hj
  · rw [show (s.setz (rg x) v).zs.z (rg r) = s.zs.z (rg r) from setz_ne (rg_ne (by omega) hx.2 (by omega))]; exact h.2 r h0 hr j hj
theorem Rep.set {C : Nat → Nat → Byte} {T T' : Tags} {s : St} (R : Rep z C T (reg s)) {x : Nat} (hx : x < 32) {v : BitVec 512} (ht : ∀ y t, y ≠ x → T' y t = T y t)
    (h : ∀ j t, j < z → t < 8 → (T' x t).1 < 9 → bt (el 8 v j) t = bt (C (T' x t).1 j) (T' x t).2) : Rep z C T' (reg (s.setz (rg x) v)) := fun y j t hy hj h8 hr => by
  unfold reg
  by_cases c : y = x
  · subst c; rw [show (s.setz (rg y) v).zs.z (rg y) = v from setz_same]; exact h j t hj h8 hr
  · rw [show (s.setz (rg x) v).zs.z (rg y) = s.zs.z (rg y) from setz_ne (rg_ne hy hx c)]; rw [ht y t c] at hr ⊢; exact R y j t hy hj h8 hr
/-- What the code finds in memory: the rows. -/
structure Rows (W : World) (C : Nat → Nat → Byte) (z b base : Nat) (s : St) : Prop where
  size : z = 16 ∨ z = 64
  bs : base < 256
  ld : ∀ r, r < 8 → Rd W (s.cx + z * r) z ∧ s.cx + z * r < W64 ∧ ∀ j, j < z → base ≤ (s.m (s.cx + z * r + j)).toNat ∧ BitVec.ofNat 8 ((s.m (s.cx + z * r + j)).toNat - base) = C r j
  lt : ∀ r j, r < 8 → j < z → (C r j).toNat < 2 ^ b
  zero : ∀ j, C 8 j = 0
theorem mask_on {q : Bool × Nat} {t : Nat} (hq : q.2 < 8) (ht : t < 8) : (maskByte q.1 q.2).getLsbD t = on q t := Packs.mask_bit _ _ _ hq ht
theorem ops_ok {C : Nat → Nat → Byte} {s : St} {b : Nat} (H : Rows W C z b base s) (d8 : d < 8) : ∀ {l : List Op} {T : Tags} {u : St}, Rep z C T (reg u) → Only s u → Const d base u → l.all (Op.fine d) = true →
    (∀ u, Only s u → Const d base u → Rep z C (l.foldl (Op.tag d b) T) (reg u) → Run code W Q c' u) → Run code W Q (l.map (Op.ln z) ++ c') u
  | [], T, u, R, o, K, _, g => g u o K R
  | p :: l, T, u, R, o, K, h, g => by
    rw [List.all_cons, Bool.and_eq_true] at h
    have hz := H.size
    have z64 : z ≤ 64 := by omega
    have fin : ∀ {x : Nat} {v : BitVec 512}, fst d ≤ x ∧ x < 32 → (∀ y t, y ≠ x → p.tag d b T y t = T y t) → (∀ j t, j < z → t < 8 → (p.tag d b T x t).1 < 9 → bt (el 8 v j) t = bt (C (p.tag d b T x t).1 j) (p.tag d b T x t).2) →
        Run code W Q (l.map (Op.ln z) ++ c') (u.setz (rg x) v) := fun hx ht hv => ops_ok H d8 (T := p.tag d b T) (Rep.set R hx.2 ht hv) ⟨o.r, o.m⟩ (K.set hx) h.2 g
    clear g
    rw [List.map_cons, List.cons_append]
    cases p with
    | ld x r =>
      have f := h.1; simp only [Op.fine, Bool.and_eq_true, decide_eq_true_eq] at f
      obtain ⟨rd, lt, val⟩ := H.ld r f.2
      have ea : u.ea ⟨.cx, none, z * r, 0, .x1⟩ = s.cx + z * r := by
        have : u.cx = s.cx := o.r .cx
        dsimp only [St.ea, St.get, St.idx, Sc.mul]; rw [this]; omega
      refine .i (by dsimp only [ok, Z.ok]; rw [ea]; exact rd) ?_
      dsimp only [next, Z.next]; rw [ea, o.m]
      refine fin f.1 (fun y t c => ite_eq_right c) fun j t hj ht hr => ?_
      rw [show Op.tag d b T (.ld x r) x t = if t < b then (r, t) else (8, 0) from ite_eq_left rfl, add_at z64 hj, K.1 j (by omega), el_vec (by omega), ite_eq_left hj, less H.bs (val j hj).1, (val j hj).2]
      split
      · rfl
      · next q => rw [H.zero, bt_zero, bt, Nat.div_eq_of_lt (Nat.lt_of_lt_of_le (H.lt r j f.2 hj) (Nat.pow_le_pow_right (by decide) (by omega)))]
    | sh left x n k =>
      have f := h.1; simp only [Op.fine, Bool.and_eq_true, decide_eq_true_eq] at f
      refine .i trivial ?_
      dsimp only [next, Z.next]
      refine fin f.1.1 (fun y t c => ite_eq_right c) fun j t hj ht hr => ?_
      have e : Op.tag d b T (.sh left x n k) x t = if left then (if k ≤ t then T n (t - k) else (9, 0)) else if t + k < 8 then T n (t + k) else (9, 0) := ite_eq_left rfl
      rw [e] at hr ⊢
      rw [shr_at hz hj, bt_get]
      cases left <;> simp only [Bool.false_eq_true, ite_false, ite_true, dir] at hr ⊢ <;> split at hr <;> rename_i q <;> simp only [q, ite_true, ite_false]
      · rw [srlw_bit (by omega) q, ← bt_get]; exact R n j _ f.1.2 hj q hr
      · exact absurd hr (by decide)
      · rw [sllw_bit (by omega) ht q, ← bt_get]; exact R n j _ f.1.2 hj (by omega) hr
      · exact absurd hr (by decide)
    | tern x n r =>
      have f := h.1; simp only [Op.fine, Bool.and_eq_true, decide_eq_true_eq] at f
      obtain ⟨⟨⟨fx, fn⟩, r0⟩, fr⟩ := f
      refine .i trivial ?_
      dsimp only [next, Z.next]
      refine fin fx (fun y t c => ite_eq_right c) fun j t hj ht hr => ?_
      have e : Op.tag d b T (.tern x n r) x t = if on (mk d r) t then (if (T x t).1 = 8 then T n t else if (T n t).1 = 8 then T x t else (9, 0)) else T x t := ite_eq_left rfl
      have v : (el 8 ((if z = 64 then AMD64.Zf.ternlog 248 else .ternlogl 128 248).op (u.zs.z (rg x)) (u.zs.z (rg n)) (u.zs.z (rg r)) (u.zs.k 0)) j).getLsbD t = ((el 8 (u.zs.z (rg x)) j).getLsbD t || ((el 8 (u.zs.z (rg n)) j).getLsbD t && on (mk d r) t)) := by
        rw [← mask_on (mk_lt d d8 r (by omega)) ht, ← K.2 r r0 fr j (by omega), ← or_and_bit (by omega) ht]
        rcases hz with rfl | rfl
        · exact congrArg (·.getLsbD t) (low_el hj)
        · rfl
      rw [e] at hr ⊢
      rw [bt_get, v]
      cases c : on (mk d r) t <;> simp only [c, Bool.false_eq_true, ite_false, ite_true, Bool.and_false, Bool.or_false, Bool.and_true] at hr ⊢
      · rw [← bt_get]; exact R x j t fx.2 hj ht hr
      · split at hr <;> rename_i q
        · have a := R x j t fx.2 hj ht (by omega)
          rw [q, H.zero, bt_zero, bt_get] at a
          have a : (el 8 (u.zs.z (rg x)) j).getLsbD t = false := by cases h : (el 8 (u.zs.z (rg x)) j).getLsbD t <;> simp [h] at a ⊢
          rw [a, Bool.false_or, ite_eq_left q, ← bt_get]; exact R n j t fn hj ht hr
        · split at hr <;> rename_i q2
          · have a := R n j t fn hj ht (by omega)
            rw [q2, H.zero, bt_zero, bt_get] at a
            have a : (el 8 (u.zs.z (rg n)) j).getLsbD t = false := by cases h : (el 8 (u.zs.z (rg n)) j).getLsbD t <;> simp [h] at a ⊢
            rw [a, Bool.or_false, ite_eq_right q, ite_eq_left q2, ← bt_get]; exact R x j t fx.2 hj ht hr
          · exact absurd hr (by decide)
    | and x r =>
      have f := h.1; simp only [Op.fine, Bool.and_eq_true, decide_eq_true_eq] at f
      obtain ⟨⟨fx, r0⟩, fr⟩ := f
      refine .i trivial ?_
      dsimp only [next, Z.next]
      refine fin fx (fun y t c => ite_eq_right c) fun j t hj ht hr => ?_
      have e : Op.tag d b T (.and x r) x t = if on (mk d r) t then T x t else (8, 0) := ite_eq_left rfl
      rw [e] at hr ⊢
      rw [show el 8 (AMD64.Zf.op (.bin .andd (8 * z)) (u.zs.z (rg x)) (u.zs.z (rg x)) (u.zs.z (rg r)) (u.zs.k 0)) j = _ from and_at z64 hj, bt_get, BitVec.getLsbD_and, K.2 r r0 fr j (by omega), mask_on (mk_lt d d8 r (by omega)) ht]
      cases c : on (mk d r) t <;> simp only [c, Bool.false_eq_true, ite_false, ite_true, Bool.and_false, Bool.and_true] at hr ⊢
      · rw [H.zero, bt_zero]; rfl
      · rw [← bt_get]; exact R x j t fx.2 hj ht hr

/-! ### The loops -/
/-- `k` rows of the output, from row `q` on. -/
def strs (z f : Nat) : Nat → Nat → List (Ln Lab)
  | _, 0 => []
  | q, k + 1 => .i (.avx (.st z ⟨.ax, none, z * q, 0, .x1⟩ (rg (f + q)))) :: strs z f (q + 1) k
def blockI (d z : Nat) : List (Ln Lab) := (ops d).map (Op.ln z) ++ strs z (fst d) 0 d
def lab512 : Nat → Lab × Lab | 2 => (.packd2v512, .packd2v512end) | 3 => (.packd3v512, .packd3v512end) | 4 => (.packd4v512, .packd4v512end) | 5 => (.packd5v512, .packd5v512end) | 6 => (.packd6v512, .packd6v512end) | _ => (.packd7v512, .packd7v512end)
def lab128 : Nat → Lab × Lab | 2 => (.packd2v128, .packd2v128end) | 3 => (.packd3v128, .packd3v128end) | 4 => (.packd4v128, .packd4v128end) | 5 => (.packd5v128, .packd5v128end) | 6 => (.packd6v128, .packd6v128end) | _ => (.packd7v128, .packd7v128end)
theorem code512 (h2 : 2 ≤ d) (h7 : d ≤ 7) : code (lab512 d).1 = blockI d 64 ++ endI d 64 .bx (lab512 d).1 (lab512 d).2 := by
  obtain rfl | rfl | rfl | rfl | rfl | rfl : d = 2 ∨ d = 3 ∨ d = 4 ∨ d = 5 ∨ d = 6 ∨ d = 7 := by omega
  all_goals rfl
theorem code128 (h2 : 2 ≤ d) (h7 : d ≤ 7) : code (lab128 d).1 = blockI d 16 ++ endI d 16 .si (lab128 d).1 (lab128 d).2 := by
  obtain rfl | rfl | rfl | rfl | rfl | rfl : d = 2 ∨ d = 3 ∨ d = 4 ∨ d = 5 ∨ d = 6 ∨ d = 7 := by omega
  all_goals rfl
theorem strs_ok {B V f : Nat} {E : Nat → Byte} (hw : w = 16 ∨ w = 64) (wr : ∀ a l, D ≤ a → a + l ≤ D + V → 0 < l → Wr W a l) (top : D + V < 281474976710656) (room : B + d * w ≤ V) : ∀ {k q : Nat} {s : St}, q + k = d → s.ax = D + B →
    (∀ q j, q < d → j < w → el 8 (s.zs.z (rg (f + q))) j = E (B + q * w + j)) → (∀ i, i < B + q * w → s.m (D + i) = E i) →
    (∀ m, (∀ i, i < B + d * w → m (D + i) = E i) → (∀ i, i < D ∨ D + V ≤ i → m i = s.m i) → Run code W Q c' { s with m := m }) → Run code W Q (strs w f q k ++ c') s
  | 0, q, s, e, _, _, dn, g => g s.m (fun i h => dn i (by rw [show q = d from e]; exact h)) fun _ _ => rfl
  | k + 1, q, s, e, ax, hx, dn, g => by
    have z' : q * w + w = (q + 1) * w := (Nat.succ_mul q w).symm
    have zc : w * q = q * w := Nat.mul_comm ..
    have le := Nat.mul_le_mul_right w (show q + 1 ≤ d by omega)
    have ea : s.ea ⟨.ax, none, w * q, 0, .x1⟩ = D + (B + q * w) := by dsimp only [St.ea, St.get, St.idx, Sc.mul]; omega
    refine .i (by dsimp only [ok, Z.ok]; rw [ea]; exact wr _ _ (by omega) (by omega) (by omega)) ?_
    dsimp only [next, Z.next]; rw [ea]
    refine strs_ok (E := E) hw wr top room (k := k) (q := q + 1) (by omega) ax hx (fun i h => ?_) fun m h k => ?_
    · dsimp only
      by_cases c : B + q * w ≤ i
      · unfold put; rw [ite_eq_left (by omega), show D + i - (D + (B + q * w)) = i - (B + q * w) by omega, hx q _ (by omega) (by omega)]; exact congrArg E (by omega)
      · rw [put_out (by omega)]; exact dn i (by omega)
    · exact g m h fun i hi => (k i hi).trans (put_out (by omega))
theorem makes_ok {p : Nat} (I : Ranks W m0 D S n d base) (hw : w = 16 ∨ w = 64) (h7 : d ≤ 7) (hp : p % (8 * w) = 0) (le : p ≤ n) : Makes code W Q (Const d base) m0 D S p w d base (blockI d w) := fun {b s c'} hb ax cx K out keep g => by
  have h2 := I.hd.1; have top := I.top; have ap := I.apart
  have e := split8 (n := n) (d := d) (p := p) (by rcases hw with rfl | rfl <;> omega) le
  have io := Packs.in_out ⟨hw, ⟨h2, h7⟩, hp⟩ hb
  have eb : (b + 1) * (w * d) = b * (w * d) + d * w := by rw [Nat.succ_mul, Nat.mul_comm w d]
  obtain ⟨fine, reg, tg⟩ := tags_ok d (by omega) h2
  have H : Rows W (rowsAt m0 S w base (b * (8 * w) + 0)) w d base s := by
    refine ⟨hw, I.bs, fun r hr => ?_, fun r j hr hj => ?_, fun j => rfl⟩
    · have := Nat.mul_le_mul_left w (show r + 1 ≤ 8 by omega); rw [Nat.mul_succ] at this
      refine ⟨I.rd _ _ (by omega) (by omega), by omega, fun j hj => ?_⟩
      rw [keep _ (by omega), show s.cx + w * r + j = S + (b * (8 * w) + 0 + r * w + j) by rw [Nat.mul_comm r]; omega]
      exact ⟨(I.codes _ (by rw [Nat.mul_comm r]; omega)).1, (ite_eq_left hr).symm⟩
    · have := Nat.mul_le_mul_left w (show r + 1 ≤ 8 by omega); rw [Nat.mul_succ] at this
      unfold rowsAt; rw [ite_eq_left hr]; exact (cod_ok I (by rw [Nat.mul_comm r]; omega)).2
  unfold blockI; rw [List.append_assoc]
  refine ops_ok H (by omega) (T := fun _ _ => (9, 0)) (fun _ _ _ _ _ _ h => absurd h (Nat.lt_irrefl 9)) ⟨fun _ => rfl, rfl⟩ K fine fun u o K' R => ?_
  refine strs_ok (D := D) (B := b * (w * d)) (V := p * d / 8) (E := vbyte w d (cod m0 S base)) hw (fun a l h1 h2 h3 => I.wr a l h1 (by omega) h3) (by omega) (by rw [← eb]; exact io) (Nat.zero_add d) ((o.r .ax).trans ax) (fun q j hq hj => ?_) (fun i hi => ?_) fun m dn k => ?_
  · exact R.out (di := 0) (by unfold Fits; omega) h2 h7 (Nat.zero_mod _) (by omega) (o := fst d + q) (by omega) hq (tg q hq) hj
  · rw [o.m]; exact out i (by omega)
  · refine g _ (fun r => (show _ = u.get r by cases r <;> rfl).trans (o.r r)) K' (fun i hi => dn i (by omega)) fun i hi => (k i hi).trans (by rw [o.m]; exact keep i hi)
end Minlz.Huffman.AVX512.Pack
