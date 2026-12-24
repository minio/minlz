import Minlz.Huffman.ARM64.Partition
/-! The Huffman encoder: `partNoneNEONAsm`, which writes only the bitmap of an inner node. -/
namespace Minlz.Huffman.ARM64.PartNone
open Minlz.Asm Partition
set_option linter.unusedSimpArgs false
variable {W : World} {Q : St → Prop} {m0 : Nat → Byte} {R B n thr k : Nat}

/-- What it is given: `n` ranks at `R`, and room for the bitmap at `B`. -/
structure In (W : World) (m0 : Nat → Byte) (R B n thr : Nat) : Prop where
  arg : W.args 0 = R ∧ W.args 1 = B ∧ W.args 2 = n ∧ W.args 3 % 256 = thr
  buf : W.lo = B ∧ W.hi = B + n / 8
  top : R + n < 281474976710656 ∧ B + n / 8 < 281474976710656
  n8 : n % 8 = 0
  ro : ∀ a w, R ≤ a → a + w ≤ R + n → W.ro a w
  apart : R + n ≤ B ∨ B + n / 8 ≤ R
/-- `k` ranks are done. -/
structure Loop (m0 : Nat → Byte) (R B n thr k : Nat) (s : St) : Prop where
  ax : s.ax = R + k
  dx : s.dx = B + k / 8
  bx : k + s.bx = n
  k8 : k % 8 = 0
  di : s.di = ones (marks thr fun j => m0 (R + j)) k
  v25 : ∀ j, s.v 25 j = BitVec.ofNat 8 thr
  v9 : ∀ j, j < 16 → s.v 9 j = BitVec.ofNat 8 (2 ^ (j % 8))
  bits : Marked thr (fun j => m0 (R + j)) B s.m k
  src : ∀ j, j < n → s.m (R + j) = m0 (R + j)
/-- What it leaves. -/
def Done (R B n thr : Nat) (m0 m : Nat → Byte) (rt : Nat) : Prop :=
  Split thr n (fun j => m0 (R + j)) (fun i => m (B + i)) none none ∧ rt = ones (fun i => m (B + i)) n
theorem Loop.done {s : St} (h : Loop m0 R B n thr n s) : Done R B n thr m0 s.m s.di := by
  have e : ∀ i, i < n / 8 → s.m (B + i) = marks thr (fun j => m0 (R + j)) i := h.bits
  have k8 := h.k8
  refine ⟨split_of (G := none) (L := none) (fun j h1 h2 => by omega) (fun i hi => e i (by omega)) (fun _ h => by cases h) (fun _ h => by cases h), h.di.trans (ones_congr fun i hi => (e i (by omega)).symm)⟩

theorem loop8_ok (I : In W m0 R B n thr) (lt : thr < 256) : ∀ (μ : Nat) {k : Nat} {s : St}, s.bx = μ → Loop m0 R B n thr k s → Run code W (fun t => Done R B n thr m0 t.m t.rt) (code .noneloop8) s := by
  intro μ
  induction μ using Nat.strongRecOn with
  | _ μ ih =>
  intro k s hμ L
  have L' := L
  obtain ⟨ax, dx, bx, k8, di, v25, v9, bits, src⟩ := L
  obtain ⟨-, buf, top, n8, ro, apart⟩ := I
  have e : code .noneloop8 = .jcc (.z .bx) .nonedone :: (mask8I ++ [.i (.neon (.cnt .x4 .x4)), .i (.neon (.low .r11 .x4)), .i (.add .q .di .di (.r .r11)), .i (.sub .bx .bx (.i 8)), .jmp .noneloop8]) := rfl
  rw [e]
  xj c
  · obtain rfl : k = n := by omega
    uc; exact .i trivial (.ret L'.done)
  refine mask8_ok (r := fun j => m0 (R + j)) (thr := thr) (k := k) k8 v25 lt v9 (.inr (.inr (ro _ _ (by omega) (by omega)))) (.inl (by omega)) (by omega)
    (fun j hj => by rw [ax, Nat.add_assoc]; exact src _ (by omega)) fun X0 X4 _ x4 x0 => ?_
  have o := (mark_bits (f := marks thr fun j => m0 (R + j)) k8).ones (j := 8) (Nat.le_refl _)
  have p := pop_le (n := 8) (v := (marks thr (fun j => m0 (R + j)) (k / 8)).toNat)
  have l := ones_le (f := marks thr fun j => m0 (R + j)) (n := k)
  iterate 4 refine .i trivial ?_
  dsimp only [next, N.next, St.set, St.get, St.setx, St.getx, St.src, St.fl, Sz.res]
  rw [le_byte fun j hj h0 => by rw [ite_eq_left (by omega), x0 j h0]; rfl, ite_eq_left (by decide), x4, BitVec.toNat_ofNat, Nat.mod_eq_of_lt (show pop 8 _ < 2 ^ 8 by omega)]
  refine .jmp (ih (s.bx - 8) (by omega) (k := k + 8) (by dsimp only; omega) ⟨by dsimp only; omega, by dsimp only; omega, by dsimp only; omega, by omega, by dsimp only; omega, v25, v9, ?_, fun j hj => ?_⟩)
  · dsimp only; rw [dx]; exact bits.more k8 (by decide)
  · dsimp only; rw [put_out (by omega)]; exact src j hj
theorem loop64_ok (I : In W m0 R B n thr) (lt : thr < 256) : ∀ (μ : Nat) {k : Nat} {s : St}, s.bx = μ → Loop m0 R B n thr k s → Run code W (fun t => Done R B n thr m0 t.m t.rt) (code .noneloop64) s := by
  intro μ
  induction μ using Nat.strongRecOn with
  | _ μ ih =>
  intro k s hμ L
  have I' := I; have L' := L
  obtain ⟨ax, dx, bx, k8, di, v25, v9, bits, src⟩ := L
  obtain ⟨-, buf, top, n8, ro, apart⟩ := I
  have e : code .noneloop64 = .i (.cmp .q .bx (.i 64)) :: .jcc .lt .noneloop8 :: (maskI ++ [.i (.neon (.sum8 .x5 .x5)), .i (.neon (.low .r11 .x5)), .i (.add .q .di .di (.r .r11)), .i (.sub .bx .bx (.i 64)), .jmp .noneloop64]) := rfl
  rw [e]
  refine .i trivial ?_
  dsimp only [next, St.get, St.src, St.fl, Sz.opd]
  xj c
  · exact loop8_ok I' lt _ rfl ⟨ax, dx, bx, k8, di, v25, v9, bits, src⟩
  have c : 64 ≤ s.bx := by omega
  refine mask_ok (r := fun j => m0 (R + j)) (thr := thr) (k := k) k8 v25 lt v9 (.inr (.inr (ro _ _ (by dsimp only; omega) (by dsimp only; omega)))) (.inl (by dsimp only; omega)) (by dsimp only; omega)
    (fun j hj => by dsimp only; rw [ax, Nat.add_assoc]; exact src _ (by omega)) fun X0 X1 X2 X3 X4 X5 V _ _ _ _ x4 x5 hV => ?_
  have hb : Bits (marks thr fun j => m0 (R + j)) k 64 (le X4 0 8) := bits_le (n := 8) k8 fun i hi => by rw [Nat.zero_add]; exact x4 i hi
  have o := hb.ones (j := 64) (Nat.le_refl _)
  have p := pop_le (n := 64) (v := le X4 0 8)
  have l := ones_le (f := marks thr fun j => m0 (R + j)) (n := k)
  have q := sum_counts x5
  iterate 4 refine .i trivial ?_
  dsimp only [next, N.next, St.set, St.get, St.setx, St.getx, St.src, St.fl, Sz.res]
  rw [q, le_byte fun j hj h0 => ?_, ite_eq_left (by decide), byteOf_zero, Nat.mod_eq_of_lt (show pop 64 _ < 256 by omega)]
  · refine .jmp (ih (s.bx - 64) (by omega) (k := k + 64) (by dsimp only; omega) ⟨by dsimp only; omega, by dsimp only; omega, by dsimp only; omega, by omega, by dsimp only; omega,
      fun j => (congrFun (hV 25 (by decide) (by decide)) j).trans (v25 j), fun j hj => (congrFun (hV 9 (by decide) (by decide)) j).trans (v9 j hj), ?_, fun j hj => ?_⟩)
    · dsimp only; rw [dx]; exact bits.more k8 (by decide)
    · dsimp only; rw [put_out (by omega)]; exact src j hj
  · split
    · rw [show j = 1 by omega, byteOf, Nat.div_eq_of_lt (show pop 64 _ < 256 ^ 1 by omega)]; rfl
    · rfl
theorem none_ok (I : In W m0 R B n thr) {s : St} (hs : s.m = m0) : Run code W (fun t => Done R B n thr m0 t.m t.rt) (code .entry) s := by
  have I' := I
  obtain ⟨⟨a0, a1, a2, a3⟩, -, top, -, -, -⟩ := I
  subst hs
  uc
  iterate 7 refine .i trivial ?_
  exact .jmp (loop64_ok I' (by omega) _ (k := 0) rfl ⟨a0, a1, (Nat.zero_add _).trans a2, rfl, rfl, fun j => dup_thr a3, lit_bits, fun j h => absurd h (Nat.not_lt_zero _), fun _ _ => rfl⟩)
end Minlz.Huffman.ARM64.PartNone
