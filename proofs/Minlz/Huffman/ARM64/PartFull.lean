import Minlz.Huffman.ARM64.Partition
/-! The Huffman encoder: `partFullNEONAsm`, which splits the ranks of an inner node, 64 at a time. The smaller ranks stay in the buffer. -/
namespace Minlz.Huffman.ARM64.PartFull
open Minlz.Asm Partition
set_option linter.unusedSimpArgs false
variable {W : World} {Q : St → Prop} {m0 : Nat → Byte} {R Rt B n thr k c : Nat}

/-- What it is given: `n` ranks at `R`, room for as many at `Rt`, and for the bitmap at `B`. -/
structure In (W : World) (m0 : Nat → Byte) (R Rt B n thr : Nat) : Prop where
  arg : W.args 0 = R ∧ W.args 1 = Rt ∧ W.args 2 = B ∧ W.args 3 = n ∧ W.args 4 % 256 = thr
  buf : W.lo = R ∧ W.hi = R + n ∧ W.tlo = Rt ∧ W.thi = Rt + n ∧ W.xlo = B ∧ W.xhi = B + n / 8
  top : R + n < 281474976710656 ∧ Rt + n < 281474976710656 ∧ B + n / 8 < 281474976710656
  P : Places R Rt B n
  n64 : n % 64 = 0 ∧ 0 < n
  /-- The tables `p16A` and `p16B`. -/
  roA : ∀ a w, W.glob 0 ≤ a → a + w ≤ W.glob 0 + 4096 → W.ro a w
  roB : ∀ a w, W.glob 1 ≤ a → a + w ≤ W.glob 1 + 8192 → W.ro a w
  tabs : P16Ok (fun i => m0 (W.glob 0 + i)) fun i => m0 (W.glob 1 + i)
  sep : ∀ a w, W.ro a w → 0 < w → (a + w ≤ W.lo ∨ W.hi ≤ a) ∧ (a + w ≤ W.tlo ∨ W.thi ≤ a) ∧ (a + w ≤ W.xlo ∨ W.xhi ≤ a) ∧ a + w < 281474976710656
abbrev ranks (m0 : Nat → Byte) (R j : Nat) : Byte := m0 (R + j)
/-- `k` ranks are done. -/
structure Loop (W : World) (m0 : Nat → Byte) (R Rt B n thr k : Nat) (s : St) : Prop where
  ax : s.ax = R + k
  dx : s.dx = B + k / 8
  bx : k + s.bx = n
  k64 : k % 64 = 0 ∧ 0 < s.bx
  si : s.si = R + (k - ones (marks thr (ranks m0 R)) k)
  di : s.di = Rt + ones (marks thr (ranks m0 R)) k
  cx : s.cx = Rt
  r8 : s.r8 = W.glob 0
  r9 : s.r9 = W.glob 1
  r15 : s.r15 = 72340172838076673
  v25 : ∀ j, s.v 25 j = BitVec.ofNat 8 thr
  v9 : ∀ j, j < 16 → s.v 9 j = BitVec.ofNat 8 (2 ^ (j % 8))
  v8 : ∀ j, j < 16 → s.v 8 j = BitVec.ofNat 8 (15 - j)
  mid : Mid R Rt B n thr (ranks m0 R) k k s.m
  kept : Kept3 W m0 s.m

theorem tbl1_ok {d i x : X} {c' : List (Ln Lab)} {s : St} (g : ∀ Y, (∀ j z, z < 16 → s.getx i j = BitVec.ofNat 8 z → Y j = s.getx x z) → Run code W Q c' (s.setx d Y)) :
    Run code W Q (.i (.neon (.tbl false d i [x])) :: c') s := by
  refine .i trivial (g _ fun j z hz e => ?_)
  have t : (s.getx i j).toNat = z := by rw [e, BitVec.toNat_ofNat]; omega
  rw [t, dite_eq_left (show z / 16 < [x].length by simp only [List.length_cons, List.length_nil]; omega)]
  simp only [show z / 16 = 0 by omega, Nat.mod_eq_of_lt hz, List.getElem_cons_zero]
/-- 16 ranks of `x`, by the two parts of their index. -/
theorem shuf_ok {w : Nat} {x : X} {c' : List (Ln Lab)} {s : St} (hx : ∀ V, ({ s with v := V } : St).getx x = s.getx x) (h : ∀ t, t < 16 → s.v 10 (spot w t) ||| s.v 11 (spot w t) = BitVec.ofNat 8 t) (v8 : ∀ j, j < 16 → s.v 8 j = BitVec.ofNat 8 (15 - j))
    (g : ∀ V, (∀ t, t < 16 → V 10 (spot w t) = (s.getx x) t) → (∀ t, t < 16 → V 11 (15 - spot w t) = (s.getx x) t) → (∀ m, m ≠ 10 → m ≠ 11 → V m = s.v m) → Run code W Q c' { s with v := V }) :
    Run code W Q (.i (.neon (.orr (.v 10) (.v 10) (.v 11))) :: .i (.neon (.tbl false (.v 10) (.v 10) [x])) :: .i (.neon (.tbl false (.v 11) (.v 8) [.v 10])) :: c') s := by
  refine .i trivial (tbl1_ok fun Y y => tbl1_ok fun Z z => ?_)
  have y' : ∀ t, t < 16 → Y (spot w t) = s.getx x t := fun t ht =>
    (y (spot w t) t ht (by dsimp only [next, N.next, St.setx, St.getx]; rw [ite_eq_left rfl]; exact h t ht)).trans (congrFun (hx _) _)
  refine g _ (fun t ht => ?_) (fun t ht => ?_) fun m h1 h2 => ?_
  · simp only [Fin.isValue, Fin.reduceEq, ite_true, ite_false]; exact y' t ht
  · have l := spot_lt (w := w) ht
    have q := z (15 - spot w t) (spot w t) l (by dsimp only [next, N.next, St.setx, St.getx]; simp only [Fin.isValue, Fin.reduceEq, ite_false]; rw [v8 _ (by omega)]; exact congrArg _ (by omega))
    dsimp only [next, N.next, St.setx, St.getx] at q; simp only [Fin.isValue, ite_true] at q ⊢; rw [q, y' t ht]
  · simp only [ite_eq_right h1, ite_eq_right h2]
/-- The two vectors for 16 ranks, whose bits begin at bit `i` of `r10`. -/
def indexI (i : Nat) (x : X) : List (Ln Lab) := [.i (.bfx .r13 .r10 i 8), .i (.bfx .r14 .r10 (i + 8) 8), .i (.bfx .t1 .r11 i 8), .i (.adds .r13 .r8 .r13 4), .i (.adds .r14 .r9 .r14 5), .i (.add .q .r14 .r14 (.r .t1)),
  .i (.neon (.ldm [.v 10] .r13 0)), .i (.neon (.ldm [.v 11] .r14 0)), .i (.neon (.orr (.v 10) (.v 10) (.v 11))), .i (.neon (.tbl false (.v 10) (.v 10) [x])), .i (.neon (.tbl false (.v 11) (.v 8) [.v 10]))]
theorem index_ok (I : In W m0 R Rt B n thr) {s : St} (K : Kept3 W m0 s.m) {i : Nat} {x : X} (hx : ∀ V, ({ s with v := V } : St).getx x = s.getx x) (r8 : s.r8 = W.glob 0) (r9 : s.r9 = W.glob 1)
    (v8 : ∀ j, j < 16 → s.v 8 j = BitVec.ofNat 8 (15 - j)) (pc : s.r11 / 2 ^ i % 2 ^ 8 = pop 8 (s.r10 / 2 ^ i)) {c' : List (Ln Lab)}
    (g : ∀ a b d V z cf l, (∀ t, t < 16 → V 10 (spot (s.r10 / 2 ^ i) t) = s.getx x t) → (∀ t, t < 16 → V 11 (15 - spot (s.r10 / 2 ^ i) t) = s.getx x t) → (∀ m, m ≠ 10 → m ≠ 11 → V m = s.v m) →
      Run code W Q c' { s with r13 := a, r14 := b, t1 := d, v := V, zf := z, cf := cf, lf := l }) : Run code W Q (indexI i x ++ c') s := by
  have l0 := Nat.mod_lt (s.r10 / 2 ^ i) (show 256 > 0 by decide); have l1 := Nat.mod_lt (s.r10 / 2 ^ (i + 8)) (show 256 > 0 by decide)
  have p8 := pop_le (n := 8) (v := s.r10 / 2 ^ i)
  have gA := I.sep _ _ (I.roA (W.glob 0) 4096 (Nat.le_refl _) (Nat.le_refl _)) (by decide)
  have gB := I.sep _ _ (I.roB (W.glob 1) 8192 (Nat.le_refl _) (Nat.le_refl _)) (by decide)
  have val : ∀ t, t < 16 → s.m (s.r8 + s.r10 / 2 ^ i % 256 * 16 + spot (s.r10 / 2 ^ i) t) ||| s.m (s.r9 + s.r10 / 2 ^ (i + 8) % 256 * 32 + pop 8 (s.r10 / 2 ^ i) + spot (s.r10 / 2 ^ i) t) = BitVec.ofNat 8 t := fun t ht => by
    have := p16 I.tabs (w := s.r10 / 2 ^ i) ht
    have sl := spot_lt (w := s.r10 / 2 ^ i) ht
    rw [K _ (by omega) (by omega) (by omega), K _ (by omega) (by omega) (by omega), ← this, r8, r9, Nat.div_div_eq_div_mul, show 2 ^ i * 256 = 2 ^ (i + 8) by rw [Nat.pow_add]]
    simp only [Nat.add_assoc]
  unfold indexI; simp only [List.cons_append, List.nil_append]
  iterate 6 x1
  xo (.inr (.inr (I.roA (s.r8 + s.r10 / 2 ^ i % 256 * 16) 16 (by omega) (by omega))))
  xo (.inr (.inr (I.roB (s.r9 + s.r10 / 2 ^ (i + 8) % 256 * 32 + s.r11 / 2 ^ i % 256) 16 (by omega) (by omega))))
  refine shuf_ok (w := s.r10 / 2 ^ i) (x := x) (fun V => (hx V).trans (hx _).symm) ?_ (by exact v8) fun V e10 e11 ev => ?_
  · simp only [Fin.isValue, Fin.reduceEq, ite_true, ite_false]; exact fun t ht => pc ▸ val t ht
  · refine g _ _ _ V _ _ _ (fun t ht => (e10 t ht).trans (congrFun (hx _) _)) (fun t ht => (e11 t ht).trans (congrFun (hx _) _)) fun m h1 h2 => (ev m h1 h2).trans ?_
    simp only [ite_eq_right h1, ite_eq_right h2]

theorem stx_at {x : X} {a : Adr} {A : Nat} {c' : List (Ln Lab)} {s : St} (e : s.ea a = A) (o : Wr W A 16) (g : Run code W Q c' { s with m := put s.m A 16 (s.getx x) }) : Run code W Q (.i (.stx a x) :: c') s := by
  subst e; exact .i o g
/-- Both vectors are stored, `p` ranks further from the places for the first 16. -/
def storeI (i : Nat) : Option Asm.R → List (Ln Lab)
  | none => [.i (.neon (.add0 true .f1 .si)), .i (.stx ⟨.f1, none, i, 0, .x1⟩ (.v 10)), .i (.neon (.add0 false .f4 .di)), .i (.neon (.stm [.v 11] .f4 0))]
  | some p => [.i (.sub .f1 .si (.r p)), .i (.stx ⟨.f1, none, i, 0, .x1⟩ (.v 10)), .i (.add .q .f4 .di (.r p)), .i (.neon (.stm [.v 11] .f4 0))]
def before (s : St) : Option Asm.R → Nat | none => 0 | some p => s.get p
theorem before_f2 {s : St} : before s (some .f2) = s.f2 := rfl
theorem before_f3 {s : St} : before s (some .f3) = s.f3 := rfl
theorem before_f0 {s : St} : before s (some .f0) = s.f0 := rfl
theorem group_ok (I : In W m0 R Rt B n thr) {s : St} {i : Nat} {x : X} {p : Option Asm.R} (hx : ∀ V, ({ s with v := V } : St).getx x = s.getx x) (hp : p = none ∨ p = some .f2 ∨ p = some .f3 ∨ p = some .f0)
    (r8 : s.r8 = W.glob 0) (r9 : s.r9 = W.glob 1) (v8 : ∀ j, j < 16 → s.v 8 j = BitVec.ofNat 8 (15 - j)) (pc : s.r11 / 2 ^ i % 2 ^ 8 = pop 8 (s.r10 / 2 ^ i))
    (si : s.si = R + (k - ones (marks thr (ranks m0 R)) k)) (di : s.di = Rt + ones (marks thr (ranks m0 R)) k) (pv : before s p = pop i s.r10) (bits : Bits (marks thr (ranks m0 R)) k 64 s.r10)
    (hi : i + 16 ≤ 64) (hk : k + 64 ≤ n) (xv : ∀ t, t < 16 → s.getx x t = m0 (R + (k + i + t))) (K : Kept3 W m0 s.m) (M : Mid R Rt B n thr (ranks m0 R) (k + 64) (k + i) s.m) {c' : List (Ln Lab)}
    (g : ∀ a b d f1 f4 V z cf l m, (∀ m, m ≠ 10 → m ≠ 11 → V m = s.v m) → Kept3 W m0 m → Mid R Rt B n thr (ranks m0 R) (k + 64) (k + i + 16) m →
      Run code W Q c' { s with r13 := a, r14 := b, t1 := d, f1 := f1, f4 := f4, v := V, zf := z, cf := cf, lf := l, m := m }) : Run code W Q (indexI i x ++ (storeI i p ++ c')) s := by
  refine index_ok I K hx r8 r9 v8 pc fun a b d V z cf l e10 e11 ev => ?_
  have o1 := ones_le (f := marks thr (ranks m0 R)) (n := k)
  have o2 : ones (marks thr (ranks m0 R)) (k + i) = ones (marks thr (ranks m0 R)) k + pop i s.r10 := bits.ones (by omega)
  have o3 := pop_le (n := i) (v := s.r10)
  have M' := M.step I.P (w := s.r10 / 2 ^ i) (x := s.getx x) (by omega) hk (bits.part i hi) xv e10 e11
  have top := I.top
  obtain ⟨lo, hi', tlo, thi, xlo, xhi⟩ := I.buf
  have w1 : Wr W (R + (k + i - ones (marks thr (ranks m0 R)) (k + i))) 16 := .inl (by omega)
  have w2 : Wr W (Rt + ones (marks thr (ranks m0 R)) (k + i)) 16 := .inr (.inl (by omega))
  have K' := (K.put (v := V 10) w1).put (v := V 11) w2
  generalize ones (marks thr (ranks m0 R)) (k + i) = o at *
  have a1 : ((((((s.si : Int) - before s p) % W64).toNat + 0 + i : Nat) : Int) - (0 : Nat)) % W64 = ((R + (k + i - o) : Nat) : Int) := by omega
  have a1 := congrArg Int.toNat a1; rw [Int.toNat_natCast] at a1
  have a2 : (s.di + before s p) % W64 = Rt + o := by omega
  have fin : ∀ f1 z cf l, Run code W Q (.i (.neon (.stm [.v 11] .f4 0)) :: c') { s with r13 := a, r14 := b, t1 := d, f1 := f1, f4 := Rt + o, v := V, zf := z, cf := cf, lf := l, m := put s.m (R + (k + i - o)) 16 (V 10) } := fun f1 z cf l =>
    st1_ok w2 (g a b d f1 _ V z cf l _ ev K' M')
  rcases hp with rfl | rfl | rfl | rfl <;> dsimp only [before] at a1 a2 <;> unfold storeI <;> simp only [List.cons_append, List.nil_append]
  · refine .i trivial (stx_at (A := R + (k + i - o)) ?_ w1 (.i trivial ?_))
    · dsimp only [next, N.next, St.set, St.get, St.ea, St.idx, Sc.mul]; omega
    · have q := fin s.si z cf l; rw [show Rt + o = s.di by omega] at q; exact q
  all_goals
    refine .i trivial (stx_at (A := R + (k + i - o)) a1 w1 (.i trivial ?_))
    dsimp only [next, N.next, St.set, St.get, St.src, St.fl, Sz.res] at a2 ⊢; rw [a2]; exact fin ..

/-! ### The loop -/
/-- How many ones the bytes of the bitmap have, in `r11`; and those up to each byte, in `r12`, and three of them. -/
def countI : List (Ln Lab) := [.i (.movrx .r11 .x5), .i (.mul .r12 .r11 .r15), .i (.bfx .f2 .r12 8 8), .i (.bfx .f3 .r12 24 8), .i (.bfx .f0 .r12 40 8)]
def endI : List (Ln Lab) := [.i (.shr .q .r12 .r12 56), .i (.add .q .di .di (.r .r12)), .i (.sub .si .si (.r .r12)), .i (.add .q .si .si (.i 64)), .i (.neon (.subsi .bx .bx 64)), .jcc .ne .fullloop,
  .i (.sub .di .di (.r .cx)), .i (.result (.r .di)), .ret]
/-- What it leaves. -/
def Done (R Rt B n thr : Nat) (m0 m : Nat → Byte) (rt : Nat) : Prop :=
  Split thr n (ranks m0 R) (fun i => m (B + i)) (some fun i => m (Rt + i)) (some fun i => m (R + i)) ∧ rt = ones (fun i => m (B + i)) n
theorem loop_ok (I : In W m0 R Rt B n thr) (lt : thr < 256) : ∀ (μ : Nat) {k : Nat} {s : St}, s.bx = μ → Loop W m0 R Rt B n thr k s → Run code W (fun t => Done R Rt B n thr m0 t.m t.rt) (code .fullloop) s := by
  intro μ
  induction μ using Nat.strongRecOn with
  | _ μ ih =>
  intro k s hμ L
  obtain ⟨ax, dx, bx, k64, si, di, cx, r8, r9, r15, v25, v9, v8, mid, kept⟩ := L
  have n64 := I.n64; have top := I.top; have buf := I.buf; have P := I.P
  have e : code .fullloop = maskI ++ (countI ++ (indexI 0 .x0 ++ (storeI 0 none ++ (indexI 16 .x1 ++ (storeI 16 (some .f2) ++ (indexI 32 .x2 ++ (storeI 32 (some .f3) ++ (indexI 48 .x3 ++ (storeI 48 (some .f0) ++ endI))))))))) := rfl
  rw [e]
  refine mask_ok (r := ranks m0 R) (thr := thr) (k := k) (by omega) v25 lt v9 (.inl (.inl (by omega))) (.inr (.inr (by unfold World.More; omega))) (by omega)
    (fun j hj => by rw [ax, Nat.add_assoc]; exact mid.rest _ (by omega) (by omega)) fun X0 X1 X2 X3 X4 X5 V x0 x1 x2 x3 x4 x5 hV => ?_
  have hb : Bits (marks thr (ranks m0 R)) k 64 (le X4 0 8) := bits_le (n := 8) (by omega) fun i hi => by rw [Nat.zero_add]; exact x4 i hi
  have T := counts64 (m := X4) (X := X5) (a := 0) fun j hj => by rw [Nat.zero_add]; exact x5 j hj
  have pc : ∀ i j, i = 8 * j → j < 8 → le X5 0 8 / 2 ^ i % 2 ^ 8 = pop 8 (le X4 0 8 / 2 ^ i) := fun i j e h => by
    have := count_at (X := X4) (Y := X5) x5 h; rwa [show 256 ^ j = 2 ^ i by rw [e, Nat.pow_mul]] at this
  have tot := hb.ones (j := 64) (Nat.le_refl _)
  have o1 := ones_le (f := marks thr (ranks m0 R)) (n := k)
  have o2 := pop_le (n := 64) (v := le X4 0 8)
  have m1 := mid.mark (w := 64) P (by omega) rfl (by omega)
  have K1 : Kept3 W m0 (put s.m s.dx 8 fun i => marks thr (ranks m0 R) (k / 8 + i)) := kept.put (.inr (.inr (by unfold World.More; omega)))
  rw [← dx] at m1
  have v25' : ∀ j, V 25 j = BitVec.ofNat 8 thr := fun j => by rw [hV 25 (by decide) (by decide)]; exact v25 j
  have v9' : ∀ j, j < 16 → V 9 j = BitVec.ofNat 8 (2 ^ (j % 8)) := fun j => by rw [hV 9 (by decide) (by decide)]; exact v9 j
  have v8' : ∀ j, j < 16 → V 8 j = BitVec.ofNat 8 (15 - j) := fun j => by rw [hV 8 (by decide) (by decide)]; exact v8 j
  unfold countI; simp only [List.cons_append, List.nil_append]
  iterate 5 x1
  dsimp only at T
  rw [← r15] at T
  generalize le X5 0 8 * s.r15 % 18446744073709551616 = p at *
  generalize le X4 0 8 = M at *; generalize le X5 0 8 = C at *
  refine group_ok I (k := k) (i := 0) (x := .x0) (p := none) (fun _ => rfl) (.inl rfl) (by exact r8) (by exact r9) (by exact v8') (by exact pc 0 0 rfl (by decide)) (by exact si) (by exact di) (by exact rfl) (by exact hb) (by decide) (by omega) (by exact x0) (by exact K1) (by exact m1) fun a b d f1 f4 V1 z cf l q1 h1 K2 m2 => ?_
  have w1 : ∀ j, j < 16 → V1 8 j = BitVec.ofNat 8 (15 - j) := fun j hj => (congrFun (h1 8 (by decide) (by decide)) j).trans (v8' j hj)
  refine group_ok I (k := k) (i := 16) (x := .x1) (p := (some .f2)) (fun _ => rfl) (.inr (.inl rfl)) (by exact r8) (by exact r9) (by exact w1) (by exact pc 16 2 rfl (by decide)) (by exact si) (by exact di) (by exact before_f2.trans T.2.1) (by exact hb) (by decide) (by omega) (by exact x1) (by exact K2) (by exact m2) fun a b d f1 f4 V2 z cf l q2 h2 K3 m3 => ?_
  have w2 : ∀ j, j < 16 → V2 8 j = BitVec.ofNat 8 (15 - j) := fun j hj => (congrFun (h2 8 (by decide) (by decide)) j).trans (w1 j hj)
  refine group_ok I (k := k) (i := 32) (x := .x2) (p := (some .f3)) (fun _ => rfl) (.inr (.inr (.inl rfl))) (by exact r8) (by exact r9) (by exact w2) (by exact pc 32 4 rfl (by decide)) (by exact si) (by exact di) (by exact before_f3.trans T.2.2.2.1) (by exact hb) (by decide) (by omega) (by exact x2) (by exact K3) (by exact m3) fun a b d f1 f4 V3 z cf l q3 h3 K4 m4 => ?_
  have w3 : ∀ j, j < 16 → V3 8 j = BitVec.ofNat 8 (15 - j) := fun j hj => (congrFun (h3 8 (by decide) (by decide)) j).trans (w2 j hj)
  refine group_ok I (k := k) (i := 48) (x := .x3) (p := (some .f0)) (fun _ => rfl) (.inr (.inr (.inr rfl))) (by exact r8) (by exact r9) (by exact w3) (by exact pc 48 6 rfl (by decide)) (by exact si) (by exact di) (by exact before_f0.trans T.2.2.2.2.2.1) (by exact hb) (by decide) (by omega) (by exact x3) (by exact K4) (by exact m4) fun a b d f1 f4 V4 z cf l q4 h4 K5 m5 => ?_
  have hV4 : ∀ m, m ≠ 10 → m ≠ 11 → V4 m = V m := fun m a b => (h4 m a b).trans ((h3 m a b).trans ((h2 m a b).trans (h1 m a b)))
  have T7 : p / 2 ^ 56 = pop 64 M := by simp only [Nat.reducePow]; exact T.2.2.2.2.2.2.2
  clear pc T m1 m2 m3 m4 K1 K2 K3 K4 w1 w2 w3 h1 h2 h3 h4
  unfold endI
  iterate 5 refine .i trivial ?_
  dsimp only [next, N.next, St.set, St.get, St.src, St.fl, Sz.opd, Sz.res]
  rw [T7]
  have o3 := ones_le (f := marks thr (ranks m0 R)) (n := k + 64)
  have di' : (s.di + pop 64 M) % W64 = Rt + ones (marks thr (ranks m0 R)) (k + 64) := by omega
  have si' : (((((s.si : Int) - (pop 64 M : Nat)) % W64).toNat + 64) % W64) = R + (k + 64 - ones (marks thr (ranks m0 R)) (k + 64)) := by omega
  have bx' : (((s.bx : Int) - (64 : Nat)) % W64).toNat = s.bx - 64 := by omega
  rw [di', si', bx']
  xj c
  · refine ih (s.bx - 64) (by omega) (k := k + 64) rfl ⟨by dsimp only; omega, by dsimp only; omega, by dsimp only; omega, ⟨by omega, by dsimp only; omega⟩, rfl, rfl, cx, r8, r9, r15,
      fun j => (congrFun (hV4 25 (by decide) (by decide)) j).trans (v25' j), fun j hj => (congrFun (hV4 9 (by decide) (by decide)) j).trans (v9' j hj),
      fun j hj => (congrFun (hV4 8 (by decide) (by decide)) j).trans (v8' j hj), m5, K5⟩
  · have kn : k + 64 = n := by omega
    rw [kn] at m5 di' o3 ⊢
    refine .i trivial (.i trivial (.ret ⟨m5.split (by omega), ?_⟩))
    dsimp only [next, St.set, St.get, St.src, St.fl]
    rw [cx, sub_nw (by omega) (by omega), Nat.add_sub_cancel_left]
    exact ones_congr fun i hi => (m5.bits i (by omega)).symm
theorem lit_back : ∀ j, j < 16 → (if j < 8 then byteOf 579005069656919567 j else byteOf 283686952306183 (j - 8)) = BitVec.ofNat 8 (15 - j) := by decide
theorem full_ok (I : In W m0 R Rt B n thr) {s : St} (hs : s.m = m0) : Run code W (fun t => Done R Rt B n thr m0 t.m t.rt) (code .entry) s := by
  have I' := I
  obtain ⟨⟨a0, a1, a2, a3, a4⟩, -, top, -, n64, -, -, -, -⟩ := I
  subst hs
  uc
  iterate 13 refine .i trivial ?_
  refine .jmp (loop_ok I' (by omega) _ (k := 0) rfl ⟨a0, a2, (Nat.zero_add _).trans a3, ⟨rfl, by show 0 < W.args 3; omega⟩, a0, a1, a1, rfl, rfl, rfl, fun j => dup_thr a4, lit_bits, lit_back,
    ⟨fun j h => absurd h (Nat.not_lt_zero _), fun j h => absurd h (Nat.not_lt_zero _), fun j _ _ => rfl, fun j h => absurd h (Nat.not_lt_zero _)⟩, fun _ _ _ _ => rfl⟩)
end Minlz.Huffman.ARM64.PartFull
