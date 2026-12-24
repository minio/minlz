import Minlz.Huffman.ARM64.Partition
/-! The Huffman encoder: `partRightNEONAsm`, which writes the bitmap of an inner node and its larger ranks. -/
namespace Minlz.Huffman.ARM64.PartRight
open Minlz.Asm Partition
set_option linter.unusedSimpArgs false
variable {W : World} {Q : St → Prop} {m0 : Nat → Byte} {R Rt B n thr k : Nat}

/-- What it is given: `n` ranks at `R`, room for as many at `Rt`, and for the bitmap at `B`. -/
structure In (W : World) (m0 : Nat → Byte) (R Rt B n thr : Nat) : Prop where
  arg : W.args 0 = R ∧ W.args 1 = Rt ∧ W.args 2 = B ∧ W.args 3 = n ∧ W.args 4 % 256 = thr
  buf : W.lo = Rt ∧ W.hi = Rt + n ∧ W.tlo = B ∧ W.thi = B + n / 8
  top : R + n < 281474976710656 ∧ Rt + n < 281474976710656 ∧ B + n / 8 < 281474976710656 ∧ W.glob 0 + 4096 < 281474976710656
  n8 : n % 8 = 0
  ro : ∀ a w, R ≤ a → a + w ≤ R + n → W.ro a w
  P : Places R Rt B n
  /-- The table `ctab`. -/
  roT : ∀ a w, W.glob 0 ≤ a → a + w ≤ W.glob 0 + 4096 → W.ro a w
  tab : CtabOk fun i => m0 (W.glob 0 + i)
  apart : (W.glob 0 + 4096 ≤ Rt ∨ Rt + n ≤ W.glob 0) ∧ (W.glob 0 + 4096 ≤ B ∨ B + n / 8 ≤ W.glob 0)
/-- What is only read has not changed. -/
def Src (W : World) (m0 : Nat → Byte) (R n : Nat) (m : Nat → Byte) : Prop := (∀ j, j < n → m (R + j) = m0 (R + j)) ∧ ∀ j, j < 4096 → m (W.glob 0 + j) = m0 (W.glob 0 + j)
/-- `k` ranks are done. -/
structure Loop (W : World) (m0 : Nat → Byte) (R Rt B n thr k : Nat) (s : St) : Prop where
  ax : s.ax = R + k
  dx : s.dx = B + k / 8
  bx : k + s.bx = n
  k8 : k % 8 = 0
  di : s.di = Rt + ones (marks thr fun j => m0 (R + j)) k
  cx : s.cx = Rt
  r8 : s.r8 = W.glob 0
  r9 : s.r9 = W.glob 0 + 2048
  r15 : s.r15 = 72340172838076673
  v25 : ∀ j, s.v 25 j = BitVec.ofNat 8 thr
  v9 : ∀ j, j < 16 → s.v 9 j = BitVec.ofNat 8 (2 ^ (j % 8))
  bits : Marked thr (fun j => m0 (R + j)) B s.m k
  right : Rights (marks thr fun j => m0 (R + j)) (fun j => m0 (R + j)) Rt s.m k
  src : Src W m0 R n s.m
/-- What it leaves. -/
def Done (R Rt B n thr : Nat) (m0 m : Nat → Byte) (rt : Nat) : Prop :=
  Split thr n (fun j => m0 (R + j)) (fun i => m (B + i)) (some fun i => m (Rt + i)) none ∧ rt = ones (fun i => m (B + i)) n
theorem Loop.done {s : St} (h : Loop W m0 R Rt B n thr n s) : Done R Rt B n thr m0 s.m (s.di - Rt) :=
  ⟨split_of (G := some Rt) (L := none) (fun j h1 h2 => by have := h.k8; omega) (fun i hi => h.bits i (by have := h.k8; omega)) (fun _ h' => by cases h'; exact h.right) (fun _ h => by cases h),
    by rw [h.di, Nat.add_sub_cancel_left]; exact ones_congr fun i hi => (h.bits i (by have := h.k8; omega)).symm⟩

/-! ### The larger ones of 8 ranks -/
def rightI (i : Nat) (b : Asm.R) (x : X) (p : Option Asm.R) : List (Ln Lab) :=
  [.i (.bfx .r13 .r10 i 8), .i (.ldd (.v 10) ⟨b, some .r13, 0, 0, .x8⟩), .i (.tbl8 (.v 10) x (.v 10)), .i (.neon (.std ⟨.di, p, 0, 0, .x1⟩ (.v 10)))]
theorem ldd_at {d : X} {a : Adr} {A : Nat} {c' : List (Ln Lab)} {s : St} (e : s.ea a = A) (o : Rd W A 8) (g : Run code W Q c' (s.setx d fun j => if j < 8 then s.m (A + j) else 0)) : Run code W Q (.i (.ldd d a) :: c') s := by
  subst e; exact .i o g
theorem std_at {x : X} {a : Adr} {A : Nat} {c' : List (Ln Lab)} {s : St} (e : s.ea a = A) (o : Wr W A 8) (g : Run code W Q c' { s with m := put s.m A 8 (s.getx x) }) : Run code W Q (.i (.neon (.std a x)) :: c') s := by
  subst e; exact .i o g
theorem right_ok (I : In W m0 R Rt B n thr) {s : St} {i h c e : Nat} {b : Asm.R} {x : X} {p : Option Asm.R} (hx : x = .x0 ∨ x = .x1 ∨ x = .x2 ∨ x = .x3)
    (hb : b = .r8 ∧ h = 0 ∨ b = .r9 ∧ h = 8) (r8 : s.r8 = W.glob 0) (r9 : s.r9 = W.glob 0 + 2048)
    (hp : ∀ a V z cf l, ({ s with r13 := a, v := V, zf := z, cf := cf, lf := l } : St).idx p = s.idx p) (at' : s.di + s.idx p = Rt + ones (marks thr fun j => m0 (R + j)) c)
    (bits : Bits (marks thr fun j => m0 (R + j)) c 8 (s.r10 / 2 ^ i)) (hc : c + 8 ≤ n) (he : e ≤ n) (xv : ∀ t, t < 8 → s.getx x (h + t) = m0 (R + (c + t)))
    (S : Src W m0 R n s.m) (M : Marked thr (fun j => m0 (R + j)) B s.m e) (T : Rights (marks thr fun j => m0 (R + j)) (fun j => m0 (R + j)) Rt s.m c) {c' : List (Ln Lab)}
    (g : ∀ a V z cf l m, (∀ m, m ≠ 10 → V m = s.v m) → Src W m0 R n m → Marked thr (fun j => m0 (R + j)) B m e → Rights (marks thr fun j => m0 (R + j)) (fun j => m0 (R + j)) Rt m (c + 8) →
      Run code W Q c' { s with r13 := a, v := V, zf := z, cf := cf, lf := l, m := m }) : Run code W Q (rightI i b x p ++ c') s := by
  have l0 := Nat.mod_lt (s.r10 / 2 ^ i) (show 256 > 0 by decide)
  obtain ⟨-, buf, top, n8, -, ⟨p1, p2, p3⟩, roT, tab, ap⟩ := I
  have o := ones_le (f := marks thr fun j => m0 (R + j)) (n := c)
  have hh : 256 * h ≤ 2048 := by omega
  have eb : s.get b = W.glob 0 + 256 * h := by rcases hb with ⟨rfl, rfl⟩ | ⟨rfl, rfl⟩ <;> dsimp only [St.get] <;> omega
  -- What the table picks.
  have pick : ∀ t, t < 8 → s.r10 / 2 ^ i / 2 ^ t % 2 = 1 → s.m (W.glob 0 + 256 * h + s.r10 / 2 ^ i % 256 * 8 + pop t (s.r10 / 2 ^ i)) = BitVec.ofNat 8 (h + t) := fun t ht b1 => by
    have q := tab _ l0 t ht ((low_bit ht).trans b1); have pl := pop_le (n := t) (v := s.r10 / 2 ^ i)
    rw [low_pop (by omega)] at q
    rw [Nat.add_assoc, Nat.add_assoc, S.2 _ (by omega)]
    rcases hb with ⟨-, rfl⟩ | ⟨-, rfl⟩
    · rw [Nat.zero_add, Nat.zero_add]; exact q.1
    · exact q.2
  have rd : W.ro (W.glob 0 + 256 * h + s.r10 / 2 ^ i % 256 * 8) 8 := roT _ _ (by omega) (by omega)
  have w1 : Wr W (Rt + ones (marks thr fun j => m0 (R + j)) c) 8 := .inl (by omega)
  have fin : ∀ V : Nat → Byte, (∀ t, t < 8 → s.r10 / 2 ^ i / 2 ^ t % 2 = 1 → V (pop t (s.r10 / 2 ^ i)) = m0 (R + (c + t))) →
      let m := put s.m (Rt + ones (marks thr fun j => m0 (R + j)) c) 8 V
      Src W m0 R n m ∧ Marked thr (fun j => m0 (R + j)) B m e ∧ Rights (marks thr fun j => m0 (R + j)) (fun j => m0 (R + j)) Rt m (c + 8) := fun V hV =>
    ⟨⟨fun j hj => by rw [put_out (by omega)]; exact S.1 j hj, fun j hj => by rw [put_out (by omega)]; exact S.2 j hj⟩, M.keep (by omega),
      T.more fun t ht b1 => by rw [bits.ones (by omega), Nat.add_sub_cancel_left]; exact hV t ht ((bits t ht).trans b1)⟩
  unfold rightI; simp only [List.cons_append, List.nil_append]
  refine .i trivial (ldd_at (A := W.glob 0 + 256 * h + s.r10 / 2 ^ i % 256 * 8) ?_ (.inr (.inr rd)) (.i trivial (std_at (A := Rt + ones (marks thr fun j => m0 (R + j)) c) ?_ w1 ?_)))
  · rcases hb with ⟨rfl, rfl⟩ | ⟨rfl, rfl⟩ <;> dsimp only [next, St.set, St.get, St.fl, St.ea, St.idx, Sc.mul] at eb ⊢ <;> omega
  · dsimp only [next, St.setx, St.set, St.get, St.fl, St.ea, Sc.mul]; rw [hp]; omega
  have f := fin (fun j => if j < 8 ∧ (if j < 8 then s.m (W.glob 0 + 256 * h + s.r10 / 2 ^ i % 256 * 8 + j) else 0).toNat < 16 then s.getx x (if j < 8 then s.m (W.glob 0 + 256 * h + s.r10 / 2 ^ i % 256 * 8 + j) else 0).toNat else 0) fun t ht b1 => by
    have pl := pop_le (n := t) (v := s.r10 / 2 ^ i)
    have z : (BitVec.ofNat 8 (h + t)).toNat = h + t := by rw [BitVec.toNat_ofNat]; omega
    simp only [show pop t (s.r10 / 2 ^ i) < 8 by omega, ite_true, true_and, pick t ht b1, z, show h + t < 16 by omega]
    exact xv t ht
  dsimp only [next, St.setx, St.getx, St.set, St.get, St.fl]
  simp only [ite_true]
  rcases hx with rfl | rfl | rfl | rfl <;> exact g _ _ _ _ _ _ (fun m hm => by simp only [ite_eq_right hm]) f.1 f.2.1 f.2.2

/-! ### The loops -/
theorem loop8_ok (I : In W m0 R Rt B n thr) (lt : thr < 256) : ∀ (μ : Nat) {k : Nat} {s : St}, s.bx = μ → Loop W m0 R Rt B n thr k s → Run code W (fun t => Done R Rt B n thr m0 t.m t.rt) (code .rightloop8) s := by
  intro μ
  induction μ using Nat.strongRecOn with
  | _ μ ih =>
  intro k s hμ L
  have L' := L; have I' := I
  obtain ⟨ax, dx, bx, k8, di, cx, r8, r9, r15, v25, v9, bits, right, src⟩ := L
  obtain ⟨-, buf, top, n8, ro, ⟨p1, p2, p3⟩, -, -, ap⟩ := I
  have l := ones_le (f := marks thr fun j => m0 (R + j)) (n := k)
  have e : code .rightloop8 = .jcc (.z .bx) .rightdone :: (mask8I ++ (rightI 0 .r8 .x0 none ++ [.i (.neon (.cnt .x4 .x4)), .i (.neon (.low .r11 .x4)), .i (.add .q .di .di (.r .r11)), .i (.sub .bx .bx (.i 8)), .jmp .rightloop8])) := rfl
  rw [e]
  xj c
  · obtain rfl : k = n := by omega
    have q := L'.done
    uc; refine .i trivial (.i trivial (.ret ?_))
    dsimp only [next, St.set, St.get, St.src, St.fl]; rw [cx, sub_nw (by omega) (by omega)]; exact q
  refine mask8_ok (r := fun j => m0 (R + j)) (thr := thr) (k := k) k8 v25 lt v9 (.inr (.inr (ro _ _ (by omega) (by omega)))) (.inr (.inl (by omega))) (by omega)
    (fun j hj => by rw [ax, Nat.add_assoc]; exact src.1 _ (by omega)) fun X0 X4 x0 x4 x4' => ?_
  have hb := mark_bits (f := marks thr fun j => m0 (R + j)) k8
  have o := hb.ones (j := 8) (Nat.le_refl _)
  have p := pop_le (n := 8) (v := (marks thr (fun j => m0 (R + j)) (k / 8)).toNat)
  refine right_ok I' (c := k) (e := k + 8) (h := 0) (.inl rfl) (.inl ⟨rfl, rfl⟩) (by exact r8) (by exact r9) (fun _ _ _ _ _ => rfl) (by exact di) (by rw [Nat.pow_zero, Nat.div_one]; exact hb) (by omega) (by omega)
    (fun t ht => by rw [Nat.zero_add]; exact x0 t ht) ⟨fun j hj => ?_, fun j hj => ?_⟩ (by dsimp only; rw [dx]; exact bits.more k8 (by decide)) (by dsimp only; exact right.keep (by omega)) fun a V z cf lf m hV S M T => ?_
  · dsimp only; rw [put_out (by omega)]; exact src.1 j hj
  · dsimp only; rw [put_out (by omega)]; exact src.2 j hj
  iterate 4 refine .i trivial ?_
  dsimp only [next, N.next, St.set, St.get, St.setx, St.getx, St.src, St.fl, Sz.res]
  rw [le_byte fun j hj h0 => by rw [ite_eq_left (by omega), x4' j h0]; rfl, ite_eq_left (by decide), x4, BitVec.toNat_ofNat, Nat.mod_eq_of_lt (show pop 8 _ < 2 ^ 8 by omega)]
  exact .jmp (ih (s.bx - 8) (by omega) (k := k + 8) (by dsimp only; omega) ⟨by dsimp only; omega, by dsimp only; omega, by dsimp only; omega, by omega, by dsimp only; omega, cx, r8, r9, r15,
    fun j => (congrFun (hV 25 (by decide)) j).trans (v25 j), fun j hj => (congrFun (hV 9 (by decide)) j).trans (v9 j hj), M, T, S⟩)
theorem loop64_ok (I : In W m0 R Rt B n thr) (lt : thr < 256) : ∀ (μ : Nat) {k : Nat} {s : St}, s.bx = μ → Loop W m0 R Rt B n thr k s → Run code W (fun t => Done R Rt B n thr m0 t.m t.rt) (code .rightloop64) s := by
  intro μ
  induction μ using Nat.strongRecOn with
  | _ μ ih =>
  intro k s hμ L
  have L' := L; have I' := I
  obtain ⟨ax, dx, bx, k8, di, cx, r8, r9, r15, v25, v9, bits, right, src⟩ := L
  obtain ⟨-, buf, top, n8, ro, ⟨p1, p2, p3⟩, -, -, ap⟩ := I
  have l := ones_le (f := marks thr fun j => m0 (R + j)) (n := k)
  have e : code .rightloop64 = .i (.cmp .q .bx (.i 64)) :: .jcc .lt .rightloop8 :: (maskI ++ ([.i (.movrx .r11 .x5), .i (.mul .r12 .r11 .r15), .i (.bfx .f2 .r12 0 8), .i (.bfx .f3 .r12 8 8), .i (.bfx .f0 .r12 16 8),
    .i (.bfx .f1 .r12 24 8), .i (.bfx .f4 .r12 32 8), .i (.bfx (.g 1) .r12 40 8), .i (.bfx (.g 2) .r12 48 8)] ++ (rightI 0 .r8 .x0 none ++ (rightI 8 .r9 .x0 (some .f2) ++ (rightI 16 .r8 .x1 (some .f3) ++ (rightI 24 .r9 .x1 (some .f0) ++ (rightI 32 .r8 .x2 (some .f1) ++ (rightI 40 .r9 .x2 (some .f4) ++ (rightI 48 .r8 .x3 (some (.g 1)) ++ (rightI 56 .r9 .x3 (some (.g 2)) ++ [.i (.addr .di .di .r12 56), .i (.sub .bx .bx (.i 64)), .jmp .rightloop64])))))))))) := rfl
  rw [e]
  refine .i trivial ?_
  dsimp only [next, St.get, St.src, St.fl, Sz.opd]
  xj c
  · exact loop8_ok I' lt _ rfl ⟨ax, dx, bx, k8, di, cx, r8, r9, r15, v25, v9, bits, right, src⟩
  have c : 64 ≤ s.bx := by omega
  refine mask_ok (r := fun j => m0 (R + j)) (thr := thr) (k := k) k8 v25 lt v9 (.inr (.inr (ro _ _ (by dsimp only; omega) (by dsimp only; omega)))) (.inr (.inl (by dsimp only; omega))) (by dsimp only; omega)
    (fun j hj => by dsimp only; rw [ax, Nat.add_assoc]; exact src.1 _ (by omega)) fun X0 X1 X2 X3 X4 X5 V x0 x1 x2 x3 x4 x5 hV => ?_
  have hb : Bits (marks thr fun j => m0 (R + j)) k 64 (le X4 0 8) := bits_le (n := 8) k8 fun i hi => by rw [Nat.zero_add]; exact x4 i hi
  have T := counts64 (m := X4) (X := X5) (a := 0) fun j hj => by rw [Nat.zero_add]; exact x5 j hj
  dsimp only at T; rw [← r15] at T
  have o := fun j (h : j ≤ 64) => hb.ones (j := j) h
  have p := pop_le (n := 64) (v := le X4 0 8)
  have S0 : Src W m0 R n (put s.m s.dx 8 fun i => marks thr (fun j => m0 (R + j)) (k / 8 + i)) := ⟨fun j hj => by rw [put_out (by omega)]; exact src.1 j hj, fun j hj => by rw [put_out (by omega)]; exact src.2 j hj⟩
  have M0 : Marked thr (fun j => m0 (R + j)) B (put s.m s.dx 8 fun i => marks thr (fun j => m0 (R + j)) (k / 8 + i)) (k + 64) := by rw [dx]; exact bits.more k8 (by decide)
  have T0 : Rights (marks thr fun j => m0 (R + j)) (fun j => m0 (R + j)) Rt (put s.m s.dx 8 fun i => marks thr (fun j => m0 (R + j)) (k / 8 + i)) k := right.keep (by omega)
  simp only [List.cons_append, List.nil_append]
  iterate 9 refine .i trivial ?_
  dsimp only [next, N.next, St.set, St.get, St.setx, St.getx, St.fl]
  generalize le X5 0 8 * s.r15 % 18446744073709551616 = P at *
  generalize le X4 0 8 = M at *
  have t1 : s.di + P / 2 ^ 0 % 2 ^ 8 = Rt + ones (marks thr fun j => m0 (R + j)) (k + 8) := by have q := T.1; have := o 8 (by decide); simp only [Nat.reducePow, Nat.div_one]; omega
  have t2 : s.di + P / 2 ^ 8 % 2 ^ 8 = Rt + ones (marks thr fun j => m0 (R + j)) (k + 16) := by have q := T.2.1; have := o 16 (by decide); simp only [Nat.reducePow, Nat.div_one]; omega
  have t3 : s.di + P / 2 ^ 16 % 2 ^ 8 = Rt + ones (marks thr fun j => m0 (R + j)) (k + 24) := by have q := T.2.2.1; have := o 24 (by decide); simp only [Nat.reducePow, Nat.div_one]; omega
  have t4 : s.di + P / 2 ^ 24 % 2 ^ 8 = Rt + ones (marks thr fun j => m0 (R + j)) (k + 32) := by have q := T.2.2.2.1; have := o 32 (by decide); simp only [Nat.reducePow, Nat.div_one]; omega
  have t5 : s.di + P / 2 ^ 32 % 2 ^ 8 = Rt + ones (marks thr fun j => m0 (R + j)) (k + 40) := by have q := T.2.2.2.2.1; have := o 40 (by decide); simp only [Nat.reducePow, Nat.div_one]; omega
  have t6 : s.di + P / 2 ^ 40 % 2 ^ 8 = Rt + ones (marks thr fun j => m0 (R + j)) (k + 48) := by have q := T.2.2.2.2.2.1; have := o 48 (by decide); simp only [Nat.reducePow, Nat.div_one]; omega
  have t7 : s.di + P / 2 ^ 48 % 2 ^ 8 = Rt + ones (marks thr fun j => m0 (R + j)) (k + 56) := by have q := T.2.2.2.2.2.2.1; have := o 56 (by decide); simp only [Nat.reducePow, Nat.div_one]; omega
  have t8 : (s.di + P / 2 ^ 56) % W64 = Rt + ones (marks thr fun j => m0 (R + j)) (k + 64) := by have q := T.2.2.2.2.2.2.2; have := o 64 (by decide); simp only [Nat.reducePow]; omega
  clear T
  refine right_ok I' (i := 0) (c := k + 0) (e := k + 64) (h := 0) (x := .x0) (p := none) (.inl rfl) (.inl ⟨rfl, rfl⟩) (by exact r8) (by exact r9) (fun _ _ _ _ _ => rfl) (by exact di) (hb.part 0 (by decide)) (by omega) (by omega)
    (fun t ht => (x0 _ (by omega)).trans (congrArg (fun a => m0 (R + a)) (by omega))) (by exact S0) (by exact M0) (by exact T0) fun a V0 z cf lf w0 h0 S1 M1 T1 => ?_
  refine right_ok I' (i := 8) (c := k + 8) (e := k + 64) (h := 8) (x := .x0) (p := (some .f2)) (.inl rfl) (.inr ⟨rfl, rfl⟩) (by exact r8) (by exact r9) (fun _ _ _ _ _ => rfl) (by exact t1) (hb.part 8 (by decide)) (by omega) (by omega)
    (fun t ht => (x0 _ (by omega)).trans (congrArg (fun a => m0 (R + a)) (by omega))) (by exact S1) (by exact M1) (by exact T1) fun a V1 z cf lf w1 h1 S2 M2 T2 => ?_
  refine right_ok I' (i := 16) (c := k + 16) (e := k + 64) (h := 0) (x := .x1) (p := (some .f3)) (.inr (.inl rfl)) (.inl ⟨rfl, rfl⟩) (by exact r8) (by exact r9) (fun _ _ _ _ _ => rfl) (by exact t2) (hb.part 16 (by decide)) (by omega) (by omega)
    (fun t ht => (x1 _ (by omega)).trans (congrArg (fun a => m0 (R + a)) (by omega))) (by exact S2) (by exact M2) (by exact T2) fun a V2 z cf lf w2 h2 S3 M3 T3 => ?_
  refine right_ok I' (i := 24) (c := k + 24) (e := k + 64) (h := 8) (x := .x1) (p := (some .f0)) (.inr (.inl rfl)) (.inr ⟨rfl, rfl⟩) (by exact r8) (by exact r9) (fun _ _ _ _ _ => rfl) (by exact t3) (hb.part 24 (by decide)) (by omega) (by omega)
    (fun t ht => (x1 _ (by omega)).trans (congrArg (fun a => m0 (R + a)) (by omega))) (by exact S3) (by exact M3) (by exact T3) fun a V3 z cf lf w3 h3 S4 M4 T4 => ?_
  refine right_ok I' (i := 32) (c := k + 32) (e := k + 64) (h := 0) (x := .x2) (p := (some .f1)) (.inr (.inr (.inl rfl))) (.inl ⟨rfl, rfl⟩) (by exact r8) (by exact r9) (fun _ _ _ _ _ => rfl) (by exact t4) (hb.part 32 (by decide)) (by omega) (by omega)
    (fun t ht => (x2 _ (by omega)).trans (congrArg (fun a => m0 (R + a)) (by omega))) (by exact S4) (by exact M4) (by exact T4) fun a V4 z cf lf w4 h4 S5 M5 T5 => ?_
  refine right_ok I' (i := 40) (c := k + 40) (e := k + 64) (h := 8) (x := .x2) (p := (some .f4)) (.inr (.inr (.inl rfl))) (.inr ⟨rfl, rfl⟩) (by exact r8) (by exact r9) (fun _ _ _ _ _ => rfl) (by exact t5) (hb.part 40 (by decide)) (by omega) (by omega)
    (fun t ht => (x2 _ (by omega)).trans (congrArg (fun a => m0 (R + a)) (by omega))) (by exact S5) (by exact M5) (by exact T5) fun a V5 z cf lf w5 h5 S6 M6 T6 => ?_
  refine right_ok I' (i := 48) (c := k + 48) (e := k + 64) (h := 0) (x := .x3) (p := (some (.g 1))) (.inr (.inr (.inr rfl))) (.inl ⟨rfl, rfl⟩) (by exact r8) (by exact r9) (fun _ _ _ _ _ => rfl) (by simp only [St.idx, St.get, Fin.isValue, Fin.reduceEq, ite_true, ite_false]; exact t6) (hb.part 48 (by decide)) (by omega) (by omega)
    (fun t ht => (x3 _ (by omega)).trans (congrArg (fun a => m0 (R + a)) (by omega))) (by exact S6) (by exact M6) (by exact T6) fun a V6 z cf lf w6 h6 S7 M7 T7 => ?_
  refine right_ok I' (i := 56) (c := k + 56) (e := k + 64) (h := 8) (x := .x3) (p := (some (.g 2))) (.inr (.inr (.inr rfl))) (.inr ⟨rfl, rfl⟩) (by exact r8) (by exact r9) (fun _ _ _ _ _ => rfl) (by simp only [St.idx, St.get, Fin.isValue, Fin.reduceEq, ite_true, ite_false]; exact t7) (hb.part 56 (by decide)) (by omega) (by omega)
    (fun t ht => (x3 _ (by omega)).trans (congrArg (fun a => m0 (R + a)) (by omega))) (by exact S7) (by exact M7) (by exact T7) fun a V7 z cf lf w7 h7 S8 M8 T8 => ?_
  have hV' : ∀ m, m ≠ 10 → V7 m = V m := fun m a => (h7 m a).trans ((h6 m a).trans ((h5 m a).trans ((h4 m a).trans ((h3 m a).trans ((h2 m a).trans ((h1 m a).trans (h0 m a)))))))
  iterate 2 refine .i trivial ?_
  dsimp only [next, N.next, St.set, St.get, St.src, St.fl]
  rw [t8]
  exact .jmp (ih (s.bx - 64) (by omega) (k := k + 64) (by dsimp only; omega) ⟨by dsimp only; omega, by dsimp only; omega, by dsimp only; omega, by omega, rfl, cx, r8, r9, r15,
    fun j => (congrFun ((hV' 25 (by decide)).trans (hV 25 (by decide) (by decide))) j).trans (v25 j), fun j hj => (congrFun ((hV' 9 (by decide)).trans (hV 9 (by decide) (by decide))) j).trans (v9 j hj), M8, T8, S8⟩)
theorem right64_ok (I : In W m0 R Rt B n thr) {s : St} (hs : s.m = m0) : Run code W (fun t => Done R Rt B n thr m0 t.m t.rt) (code .entry) s := by
  have I' := I
  obtain ⟨⟨a0, a1, a2, a3, a4⟩, -, top, -, -, -, -, -, -⟩ := I
  subst hs
  uc
  iterate 11 refine .i trivial ?_
  exact .jmp (loop64_ok I' (by omega) _ (k := 0) rfl ⟨a0, a2, (Nat.zero_add _).trans a3, rfl, a1, a1, rfl, (by show (W.glob 0 + 2048) % W64 = _; omega), rfl, fun j => dup_thr a4, lit_bits,
    fun j h => absurd h (Nat.not_lt_zero _), fun j h => absurd h (Nat.not_lt_zero _), fun _ _ => rfl, fun _ _ => rfl⟩)
end Minlz.Huffman.ARM64.PartRight
