import Minlz.Bits
import Minlz.Huffman.Env
import Minlz.Huffman.ARM64.EncodeCode
import Minlz.Spec.HuffmanEncode
/-! The Huffman encoder: `gatherNEONAsm`, which ranks 16 bytes at a time. -/
namespace Minlz.Huffman.ARM64.Gather
open Minlz.Asm
set_option linter.unusedSimpArgs false
variable {W : World} {Q : St → Prop} {D S T n k : Nat} {m0 f : Nat → Byte}

/-- What it is given: `n` bytes at `S` and a table of 256 at `T`, which are apart from the ranks at `D`. -/
structure In (W : World) (D S T n : Nat) : Prop where
  arg : W.args 0 = D ∧ W.args 1 = S ∧ W.args 2 = n ∧ W.args 3 = T
  dst : W.lo = D ∧ W.hi = D + n
  top : D + n < 281474976710656 ∧ S + n < 281474976710656 ∧ T + 256 < 281474976710656
  src : ∀ a w, S ≤ a → a + w ≤ S + n → W.ro a w
  tab : ∀ a w, T ≤ a → a + w ≤ T + 256 → W.ro a w
  apart : (S + n ≤ D ∨ D + n ≤ S) ∧ (T + 256 ≤ D ∨ D + n ≤ T)
  n16 : n % 16 = 0 ∧ 0 < n

/-! ### One lookup in 256 bytes -/
/-- The registers with the table. -/
def quarter : Fin 4 → List X
  | 0 => [.v 2, .v 3, .v 4, .v 5] | 1 => [.v 6, .v 18, .v 19, .v 20] | 2 => [.v 21, .v 22, .v 23, .v 7] | 3 => [.v 24, .v 8, .v 9, .v 25]
def Table (f : Nat → Byte) (s : St) : Prop := ∀ (p : Fin 4) q (hq : q < (quarter p).length) j, j < 16 → s.getx (quarter p)[q] j = f (64 * p.val + (16 * q + j))
theorem tbl_ok {c' : List (Ln Lab)} {keep : Bool} {s : St} (p : Fin 4) (h : Table f s)
    (g : ∀ Y, (∀ j, j < 16 → Y j = if (s.x0 j).toNat < 64 then f (64 * p.val + (s.x0 j).toNat) else if keep then s.x1 j else 0) → Run code W Q c' { s with x1 := Y }) :
    Run code W Q (.i (.neon (.tbl keep .x1 .x0 (quarter p))) :: c') s := by
  refine .i trivial (g _ fun j _ => ?_)
  have l : ∀ p, 16 * (quarter p).length = 64 := by decide
  have q := picked (T := f) (t := 64 * p.val) (z := (s.x0 j).toNat) s (h p) (e := if keep then s.x1 j else 0)
  rw [l p] at q; exact q
theorem sub_ok {c' : List (Ln Lab)} {s : St} (h : ∀ j, s.v 17 j = 64) (g : ∀ X, (∀ j, j < 16 → (X j).toNat = ((s.x0 j).toNat + 192) % 256) → Run code W Q c' { s with x0 := X }) :
    Run code W Q (.i (.vop .sub 16 .x0 .x0 (.v 17)) :: c') s := by
  refine .i trivial (g _ fun j hj => ?_)
  dsimp only [St.getx, Vop.op]
  rw [ite_eq_left hj, h, BitVec.toNat_sub, show (64 : Byte).toNat = 64 from rfl]; omega
def lookI : List (Ln Lab) := [.i (.neon (.tbl false .x1 .x0 (quarter 0))), .i (.vop .sub 16 .x0 .x0 (.v 17)), .i (.neon (.tbl true .x1 .x0 (quarter 1))), .i (.vop .sub 16 .x0 .x0 (.v 17)),
  .i (.neon (.tbl true .x1 .x0 (quarter 2))), .i (.vop .sub 16 .x0 .x0 (.v 17)), .i (.neon (.tbl true .x1 .x0 (quarter 3)))]
theorem Table.same {s u : St} (h : Table f s) (e : ∀ i, i ≠ 16 → u.v i = s.v i) : Table f u := fun p q hq j hj => by
  rw [← h p q hq j hj]
  have : ∀ (p : Fin 4) q (hq : q < (quarter p).length), ∃ i : Fin 26, i ≠ 16 ∧ (quarter p)[q] = .v i := by decide
  obtain ⟨i, n, e'⟩ := this p q hq; rw [e']; dsimp only [St.getx]; rw [e i n]
theorem Table.x {s : St} (h : Table f s) (X Y : Nat → Byte) : Table f { s with x0 := X, x1 := Y } := h.same fun _ _ => rfl
theorem look_ok {c' : List (Ln Lab)} {s : St} (h : Table f s) (h17 : ∀ j, s.v 17 j = 64)
    (g : ∀ X Y, (∀ j, j < 16 → Y j = f (s.x0 j).toNat) → Run code W Q c' { s with x0 := X, x1 := Y }) : Run code W Q (lookI ++ c') s := by
  refine tbl_ok 0 h fun Y0 y0 => sub_ok h17 fun X1 x1 => tbl_ok 1 (h.x _ _) fun Y1 y1 => sub_ok h17 fun X2 x2 => tbl_ok 2 (h.x _ _) fun Y2 y2 => sub_ok h17 fun X3 x3 =>
    tbl_ok 3 (h.x _ _) fun Y3 y3 => g _ _ fun j hj => ?_
  have b := (s.x0 j).isLt
  have y0 := y0 j hj; have y1 := y1 j hj; have y2 := y2 j hj; have y3 := y3 j hj; have x1 := x1 j hj; have x2 := x2 j hj; have x3 := x3 j hj
  dsimp only at *
  generalize (s.x0 j).toNat = z at *
  rw [x1] at x2 y1; rw [x2] at x3 y2; rw [x3] at y3
  rw [y3, y2, y1, y0]
  simp only [ite_true, show ((3 : Fin 4).val) = 3 from rfl, show ((2 : Fin 4).val) = 2 from rfl, show ((1 : Fin 4).val) = 1 from rfl, show ((0 : Fin 4).val) = 0 from rfl]
  by_cases c0 : z < 64
  · rw [ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_left (by omega)]; exact congrArg f (by omega)
  by_cases c1 : z < 128
  · rw [ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_left (by omega)]; exact congrArg f (by omega)
  by_cases c2 : z < 192
  · rw [ite_eq_right (by omega), ite_eq_left (by omega)]; exact congrArg f (by omega)
  · rw [ite_eq_left (by omega)]; exact congrArg f (by omega)

/-! ### The largest rank -/
/-- `N` has the maximum of the lanes of `M` that are `w` apart. -/
def Max (M : Nat → Byte) (w : Nat) (N : Nat → Byte) : Prop :=
  (∀ i j, i < 16 → j < 16 → i % w = j % w → (M i).toNat ≤ (N j).toNat) ∧ ∀ j, j < 16 → ∃ i, i < 16 ∧ N j = M i
theorem Max.half {M N N' : Nat → Byte} {w : Nat} (hw : w = 8 ∨ w = 4 ∨ w = 2 ∨ w = 1) (h : Max M (2 * w) N)
    (e : ∀ j, j < 16 → N' j = if (N ((j + w) % 16)).toNat < (N j).toNat then N j else N ((j + w) % 16)) : Max M w N' := by
  refine ⟨fun i j hi hj c => ?_, fun j hj => ?_⟩
  · have q : i % (2 * w) = j % (2 * w) ∨ i % (2 * w) = (j + w) % 16 % (2 * w) := by rcases hw with rfl | rfl | rfl | rfl <;> omega
    rw [e j hj]; rcases q with q | q
    · have := h.1 i j hi hj q; split <;> omega
    · have := h.1 i ((j + w) % 16) hi (by omega) q; split <;> omega
  · rw [e j hj]; split
    · exact h.2 j hj
    · exact h.2 _ (by omega)
def maxI (w : Nat) : List (Ln Lab) := [.i (.neon (.extr .x0 (.v 16) (.v 16) w)), .i (.vop .maxu 16 (.v 16) (.v 16) .x0)]
theorem max_ok {c' : List (Ln Lab)} {s : St} {M : Nat → Byte} {w : Nat} (hw : w = 8 ∨ w = 4 ∨ w = 2 ∨ w = 1) (h : Max M (2 * w) (s.v 16))
    (g : ∀ u : St, u.m = s.m → u.rt = s.rt → Max M w (u.v 16) → Run code W Q c' u) : Run code W Q (maxI w ++ c') s := by
  refine .i trivial (.i trivial (g _ rfl rfl (h.half hw fun j hj => ?_)))
  dsimp only [next, N.next, St.setx, St.getx, Vop.op]
  simp only [ite_true, ite_eq_left hj]
  have q : (if j + w < 16 then s.v 16 (j + w) else s.v 16 (j + w - 16)) = s.v 16 ((j + w) % 16) := by
    split
    · rw [Nat.mod_eq_of_lt (by omega)]
    · congr 1; omega
  simp only [q]

/-! ### The loop -/
/-- The rank of byte `i`. -/
def rank (m0 : Nat → Byte) (S T i : Nat) : Byte := m0 (T + (m0 (S + i)).toNat)
/-- `k` bytes are done. -/
structure Inv (D S T n : Nat) (m0 : Nat → Byte) (k : Nat) (s : St) : Prop where
  ax : s.ax = D + k
  cx : s.cx = S + k
  dx : k + s.dx = n
  pos : 0 < s.dx
  k16 : k % 16 = 0
  tb : Table (fun i => m0 (T + i)) s
  v17 : ∀ j, s.v 17 j = 64
  st : s.m = put m0 D k (rank m0 S T)
  le : ∀ i, i < k → (rank m0 S T i).toNat ≤ (s.v 16 (i % 16)).toNat
  max : ∀ j, j < 16 → s.v 16 j = 0 ∨ ∃ i, i < k ∧ rank m0 S T i = s.v 16 j
/-- What it leaves. -/
abbrev Left (D S T n : Nat) (m0 m : Nat → Byte) (rt : Nat) : Prop :=
  Ranked (fun i => m0 (T + i)) (fun i => m0 (S + i)) n (fun i => m (D + i)) (rt % 256)

theorem loop_ok (I : In W D S T n) : ∀ (μ : Nat) {k : Nat} {s : St}, s.dx = μ → Inv D S T n m0 k s → Run code W (fun t => Left D S T n m0 t.m t.rt) (code .gatherloop) s := by
  intro μ
  induction μ using Nat.strongRecOn with
  | _ μ ih =>
  intro k s hμ V
  obtain ⟨arg, dst, top, src, tab, ap, n16⟩ := I
  obtain ⟨ax, cx, dx, pos, k16, tb, v17, st, le, max⟩ := V
  have e : code .gatherloop = .i (.neon (.ldm [.x0] .cx 16)) :: (lookI ++ (.i (.vop .maxu 16 (.v 16) (.v 16) .x1) :: .i (.neon (.stm [.x1] .ax 16)) :: .i (.neon (.subsi .dx .dx 16)) :: .jcc .ne .gatherloop ::
    (maxI 8 ++ (maxI 4 ++ (maxI 2 ++ (maxI 1 ++ [.i (.neon (.getb (.g 0) (.v 16))), .i (.resb (.g 0)), .ret])))))) := rfl
  rw [e]
  xo (.inr (.inr (src s.cx 16 (by omega) (by omega))))
  refine look_ok (f := fun i => m0 (T + i)) (tb.x _ s.x1) v17 fun X Y y => ?_
  have y' : ∀ j, j < 16 → Y j = rank m0 S T (k + j) := fun j hj => by
    rw [y j hj]; dsimp only; rw [st, put_out (a := D) (w := k) (i := s.cx + j) (by omega), rank, cx, Nat.add_assoc]
  refine .i trivial ?_
  dsimp only [next, St.setx, St.getx, Vop.op]
  refine st1_ok (.inl (by dsimp only [St.get]; omega)) ?_
  dsimp only [St.set, St.get, St.getx]; rw [mod64 (a := s.ax + 16) (by omega)]
  refine .i trivial ?_
  dsimp only [next, N.next, St.set, St.get, St.fl]
  rw [sub_nw (by omega) (by omega)]
  have le' : ∀ i, i < k + 16 → (rank m0 S T i).toNat ≤ (if i % 16 < 16 then if (Y (i % 16)).toNat < (s.v 16 (i % 16)).toNat then s.v 16 (i % 16) else Y (i % 16) else 0).toNat := fun i hi => by
    rw [ite_eq_left (by omega)]
    by_cases c : i < k
    · have := le i c; split <;> omega
    · have := y' (i % 16) (by omega); rw [show k + i % 16 = i by omega] at this
      rw [← this]; split <;> omega
  have max' : ∀ j, j < 16 → (if j < 16 then if (Y j).toNat < (s.v 16 j).toNat then s.v 16 j else Y j else 0) = 0 ∨
      ∃ i, i < k + 16 ∧ rank m0 S T i = if j < 16 then if (Y j).toNat < (s.v 16 j).toNat then s.v 16 j else Y j else 0 := fun j hj => by
    rw [ite_eq_left hj]; split
    · rcases max j hj with h | ⟨i, h1, h2⟩
      · exact .inl h
      · exact .inr ⟨i, by omega, h2⟩
    · exact .inr ⟨k + j, by omega, (y' j hj).symm⟩
  have st' : put s.m s.ax 16 Y = put m0 D (k + 16) (rank m0 S T) := by
    rw [st, ax]; exact put_app y'
  xj c
  · refine ih (s.dx - 16) (by omega) rfl ⟨by dsimp only; omega, by dsimp only; omega, by dsimp only; omega, by dsimp only; omega, by omega, tb.same fun i h => ite_eq_right h, v17, st', le', max'⟩
  · have kn : k + 16 = n := by omega
    rw [kn] at le' max' st'
    refine max_ok (M := fun j => if j < 16 then if (Y j).toNat < (s.v 16 j).toNat then s.v 16 j else Y j else 0) (.inl rfl) ⟨fun i j hi hj c => ?_, fun j hj => ⟨j, hj, rfl⟩⟩ fun u1 m1 _ h1 =>
      max_ok (.inr (.inl rfl)) h1 fun u2 m2 _ h2 => max_ok (.inr (.inr (.inl rfl))) h2 fun u3 m3 _ h3 => max_ok (.inr (.inr (.inr rfl))) h3 fun u4 m4 _ h4 => ?_
    · rw [show i = j by omega]; exact Nat.le_refl _
    refine .i trivial (.i trivial (.ret ?_))
    dsimp only [next, N.next, St.set, St.get, St.getx]
    have b := (u4.v 16 0).isLt
    have lw : lower 1 u4.rt ((u4.v 16 0).toNat % 256) % 256 = (u4.v 16 0).toNat := by
      have := lower_mod (w := 1) (d := u4.rt) (v := (u4.v 16 0).toNat % 256) (by omega); rw [show 256 ^ 1 = 256 from rfl] at this; omega
    rw [ite_eq_left rfl, m4, m3, m2, m1]
    unfold Left
    rw [lw]
    refine ⟨fun i hi => ?_, fun i hi => ?_, ?_⟩
    · dsimp only; rw [st', put, ite_eq_left (by omega), Nat.add_sub_cancel_left]; rfl
    · dsimp only; rw [st', put, ite_eq_left (by omega), Nat.add_sub_cancel_left]
      exact Nat.le_trans (le' i hi) (h4.1 (i % 16) 0 (by omega) (by decide) (by omega))
    · obtain ⟨j, hj, e⟩ := h4.2 0 (by decide)
      rw [e]
      rcases max' j hj with q | ⟨i, h1, h2⟩
      · left; exact congrArg BitVec.toNat q
      · right; refine ⟨i, h1, ?_⟩
        dsimp only; rw [st', put, ite_eq_left (by omega), Nat.add_sub_cancel_left, h2]

theorem gather_ok (I : In W D S T n) {s : St} (hs : s.m = m0) : Run code W (fun t => Left D S T n m0 t.m t.rt) (code .entry) s := by
  have I' := I
  obtain ⟨⟨a0, a1, a2, a3⟩, dst, top, src, tab, ap, n16⟩ := I
  subst hs
  uc
  xs
  simp only [a0, a1, a2, a3]
  xo (.inr (.inr (tab T 64 (by omega) (by omega))))
  xo (.inr (.inr (tab (T + 64) 64 (by omega) (by omega))))
  xo (.inr (.inr (tab (T + 64 + 64) 64 (by omega) (by omega))))
  refine .i ?_ ?_
  · dsimp only [ok, N.ok, St.get]; rw [mod64 (by omega)]; exact .inr (.inr (tab _ _ (by omega) (by exact Nat.le_refl _)))
  dsimp only [next, N.next, St.ldm, St.set, St.get, St.setx]; rw [mod64 (a := T + 64 + 64 + 64) (by omega)]
  refine .i trivial (.i trivial (.jmp (loop_ok (k := 0) I' _ rfl ⟨rfl, rfl, Nat.zero_add _, n16.2, rfl, fun p q hq0 j hj => ?_, fun j => rfl, put_nil.symm, fun i h => absurd h (Nat.not_lt_zero _), fun j hj => .inl ?_⟩)))
  · have e : ∀ {a b}, a = b → s.m a = s.m b := fun h => congrArg s.m h
    have a4 : ∀ p : Fin 4, p = 0 ∨ p = 1 ∨ p = 2 ∨ p = 3 := by decide
    have p4 := a4 p
    have l4 : ∀ p, (quarter p).length = 4 := by decide
    have hq : q < 4 := l4 p ▸ hq0
    have q4 : q = 0 ∨ q = 1 ∨ q = 2 ∨ q = 3 := by omega
    rcases p4 with rfl | rfl | rfl | rfl <;> rcases q4 with rfl | rfl | rfl | rfl <;>
      (simp only [next, N.next, St.setx, St.getx, quarter, List.getElem_cons_zero, List.getElem_cons_succ, Fin.isValue, Fin.reduceEq, ite_true, ite_false]; refine e ?_; simp only [Fin.isValue, Fin.val_zero, Fin.val_one, Fin.val_two, show ((3 : Fin 4).val) = 3 from rfl]; omega)
  · dsimp only [next, N.next, St.setx, St.getx, Vop.op]
    simp only [ite_true, ite_eq_left hj, BitVec.xor_self]; rfl
end Minlz.Huffman.ARM64.Gather
