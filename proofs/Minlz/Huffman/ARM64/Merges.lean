import Minlz.Huffman.ARM64.Both
import Minlz.Huffman.Merge
/-! The Huffman decoder: a merge of two children, or of a child and a value. -/
namespace Minlz.Huffman.ARM64
open Minlz.Asm
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {P : Prog} {ops : List Op} {k : Nat} {m0 m : Nat → Byte} {Q : St → Prop} {o : Op}

/-- The table `mergeTab`, which Go fills when a program starts. -/
structure Tab (W : World) (m0 : Nat → Byte) : Prop where
  ro0 : ∀ b, b < 256 → W.ro (W.glob 0 + b * 16) 16
  ro1 : ∀ b, b < 256 → W.ro (W.glob 0 + 4096 + b * 16) 16
  v0 : ∀ b j, b < 256 → j < 16 → m0 (W.glob 0 + b * 16 + j) = row0 b j
  v1 : ∀ b j, b < 256 → j < 16 → m0 (W.glob 0 + 4096 + b * 16 + j) = row1 b j

/-- The index for the 16 values whose bits begin at bit `i` of `r10`. -/
def ixI (i : Nat) : List (Ln Lab) := [.i (.bfx .r12 .r10 i 8), .i (.bfx .r13 .r10 (i + 8) 8), .i (.adds .r12 .di .r12 4), .i (.adds .r13 .r8 .r13 4),
  .i (.neon (.ldm [.x1] .r12 0)), .i (.neon (.ldm [.x2] .r13 0)), .i (.vop .sub 16 .x1 .x1 .x2)]
theorem ix_ok (E : Env W A P ops m0) (T : Tab W m0) {s : St} (K : Kept W m0 s.m) (di : s.di = W.glob 0) (r8 : s.r8 = W.glob 0 + 4096) (i : Nat) {c' : List (Ln Lab)}
    (g : ∀ a b X Y z cf l, (∀ j, j < 16 → (X j).toNat = pick (s.r10 / 2 ^ i) j) → Run code W Q c' { s with r12 := a, r13 := b, x1 := X, x2 := Y, zf := z, cf := cf, lf := l }) :
    Run code W Q (ixI i ++ c') s := by
  have l0 := Nat.mod_lt (s.r10 / 2 ^ i) (show 256 > 0 by decide); have l1 := Nat.mod_lt (s.r10 / 2 ^ (i + 8)) (show 256 > 0 by decide)
  have r0 := T.ro0 _ l0; have r1 := T.ro1 _ l1
  have v0 := fun j => T.v0 _ j l0; have v1 := fun j => T.v1 _ j l1
  rw [← di] at r0; rw [← r8] at r1; rw [← di] at v0; rw [← r8] at v1
  have b0 := E.sep _ _ r0 (by decide); have b1 := E.sep _ _ r1 (by decide)
  unfold ixI; simp only [List.cons_append, List.nil_append]
  iterate 4 x1
  xo (Or.inr (Or.inr r0))
  xo (Or.inr (Or.inr r1))
  x1
  refine g _ _ _ _ _ _ _ fun j hj => ?_
  dsimp only [Vop.op]
  rw [ite_eq_left hj, E.byte K r0 hj, E.byte K r1 hj, v0 j hj, v1 j hj, ← rows hj, Nat.pow_add, ← Nat.div_div_eq_div_mul]

/-- 16 values: the next ones of the right child, which are in `x4`, and those of the left one, which are in the register `l`. -/
def two (R L : Nat → Byte) (w j : Nat) : Byte := if w / 2 ^ j % 2 = 1 then R (pop j w) else L (j - pop j w)
def takeI (d l : X) : List (Ln Lab) := [.i (.neon (.tbl false d .x2 [l])), .i (.neon (.tbl true d .x1 [.x4]))]
theorem take_ok {d l : X} (hd : d = .x5 ∧ l = .x3 ∨ d = .x3 ∧ l = .x5) {s : St} {w : Nat} (h1 : ∀ j, j < 16 → (s.x1 j).toNat = pick w j) (h2 : ∀ j, j < 16 → s.x2 j = 240 - s.x1 j) {c' : List (Ln Lab)}
    (g : ∀ Y, (∀ j, j < 16 → Y j = two s.x4 (s.getx l) w j) → Run code W Q c' (s.setx d Y)) : Run code W Q (takeI d l ++ c') s := by
  unfold takeI; simp only [List.cons_append, List.nil_append]
  rcases hd with ⟨rfl, rfl⟩ | ⟨rfl, rfl⟩
  all_goals
    xo trivial
    xo trivial
    refine g _ fun j hj => ?_
    have p := pop_le (n := j) (v := w)
    have e2 : (s.x2 j).toNat = (240 + 256 - pick w j) % 256 := by rw [h2 j hj, BitVec.toNat_sub, h1 j hj]; have := pick_lt (w := w) hj; have : (240 : Byte).toNat = 240 := rfl; omega
    have e1 := h1 j hj
    unfold two; unfold pick at e1 e2
    by_cases c : w / 2 ^ j % 2 = 1
    · rw [ite_eq_left c] at e1 e2 ⊢
      simp only [e1, show pop j w / 16 < 0 + 1 by omega, dite_true, show pop j w / 16 = 0 by omega, List.getElem_cons_zero, Nat.mod_eq_of_lt (show pop j w < 16 by omega)]
      exact dite_eq_left (show 0 < 0 + 1 by decide)
    · rw [ite_eq_right c] at e1 e2 ⊢
      have e3 : (240 + 256 - (240 + pop j w - j)) % 256 = j - pop j w := by omega
      rw [e3] at e2
      simp only [e1, e2, show ¬ (240 + pop j w - j) / 16 < 0 + 1 by omega, dite_false, ite_true, show (j - pop j w) / 16 < 0 + 1 by omega, dite_true,
        show (j - pop j w) / 16 = 0 by omega, List.getElem_cons_zero, Nat.mod_eq_of_lt (show j - pop j w < 16 by omega)]
      exact dite_eq_left (show 0 < 0 + 1 by decide)
/-- The same where the left child is a value, which fills `v9`. -/
def overI (d : X) : List (Ln Lab) := [.i (.neon (.mov d (.v 9))), .i (.neon (.tbl true d .x1 [.x4]))]
theorem over_ok {d : X} (hd : d = .x5 ∨ d = .x3) {s : St} {w : Nat} {b : Byte} (h1 : ∀ j, j < 16 → (s.x1 j).toNat = pick w j) (h9 : ∀ j, s.v 9 j = b) {c' : List (Ln Lab)}
    (g : ∀ Y, (∀ j, j < 16 → Y j = two s.x4 (fun _ => b) w j) → Run code W Q c' (s.setx d Y)) : Run code W Q (overI d ++ c') s := by
  unfold overI; simp only [List.cons_append, List.nil_append]
  rcases hd with rfl | rfl
  all_goals
    xo trivial
    xo trivial
    refine g _ fun j hj => ?_
    have p := pop_le (n := j) (v := w)
    have e1 := h1 j hj
    unfold two; unfold pick at e1
    by_cases c : w / 2 ^ j % 2 = 1
    · rw [ite_eq_left c] at e1 ⊢
      simp only [e1, show pop j w / 16 < 0 + 1 by omega, dite_true, show pop j w / 16 = 0 by omega, List.getElem_cons_zero, Nat.mod_eq_of_lt (show pop j w < 16 by omega)]
      exact dite_eq_left (show 0 < 0 + 1 by decide)
    · rw [ite_eq_right c] at e1 ⊢
      simp only [e1, show ¬ (240 + pop j w - j) / 16 < 0 + 1 by omega, dite_false, ite_true, h9]

/-! ### What a merge reads and writes -/
/-- A step that merges, whose numbers passed the tests at its beginning. -/
structure Merge (W : World) (A : Adrs) (P : Prog) (ops : List Op) (m0 m : Nat → Byte) (o : Op) : Prop where
  E : Env W A P ops m0
  T : Tab W m0
  K : Kept W m0 m
  fits : o.Fits P
  kd : o.kind = 0 ∨ o.kind = 1
  map : o.bm + (o.k + 7) / 8 ≤ P.blockLen
  r : o.r + o.k ≤ P.room
  l : o.kind = 0 → o.l + o.k ≤ P.room
  lt : o.k < 4294967296
/-- Where the next values of the children are, after `c` values of the step. -/
abbrev rt (A : Adrs) (P : Prog) (o : Op) (c : Nat) : Nat := A.arena + o.r + ones (o.region P) c
abbrev lf (A : Adrs) (P : Prog) (o : Op) (c : Nat) : Nat := A.arena + o.l + (c - ones (o.region P) c)
/-- The first `c` values are in memory. They are right if the children were out of the way. -/
def Stored (A : Adrs) (P : Prog) (m : Nat → Byte) (o : Op) (c : Nat) (m' : Nat → Byte) : Prop :=
  ∃ v, (o.Clear P → ∀ j, j < c → v j = o.val P (inner A m) j) ∧ m' = put m (o.at A) c v
theorem Stored.zero : Stored A P m o 0 m := ⟨fun _ => 0, fun _ j h => by omega, put_nil.symm⟩
theorem Stored.more {c n : Nat} {m' g : Nat → Byte} (S : Stored A P m o c m')
    (h : ∀ v, m' = put m (o.at A) c v → o.Clear P → ∀ x, x < n → g x = o.val P (inner A m) (c + x)) : Stored A P m o (c + n) (put m' (o.at A + c) n g) := by
  obtain ⟨v, hv, e⟩ := S
  refine ⟨fun j => if j < c then v j else g (j - c), fun C j hj => ?_, ?_⟩
  · dsimp only; split
    · exact hv C j ‹_›
    · rw [h v e C _ (by omega), show c + (j - c) = j by omega]
  · rw [e, put_vals (v := v) (v' := fun j => if j < c then v j else g (j - c)) fun x hx => (ite_eq_left hx).symm]
    exact put_app fun x _ => by rw [ite_eq_right (by omega), Nat.add_sub_cancel_left]

variable {c : Nat}
theorem Merge.kept (H : Merge W A P ops m0 m o) {m' : Nat → Byte} (S : Stored A P m o c m') (hc : c ≤ o.k) : Kept W m0 m' := by
  obtain ⟨v, -, rfl⟩ := S; exact (H.E.out H.fits).kept H.K hc
theorem Merge.mapE (H : Merge W A P ops m0 m o) : Map W (A.blk + o.bm) o.k m0 (o.region P) := Env.map H.E H.map
/-- 16 bytes at a child's next value can be read, as the last 128 bytes of the scratch buffer are spare. -/
theorem Merge.rdR (H : Merge W A P ops m0 m o) (h : c < o.k) : Rd W (rt A P o c) 16 ∧ rt A P o c + 16 < 281474976710656 := by
  have := H.r; have := H.E.arena; have := H.E.top; have := ones_le (f := o.region P) (n := c)
  unfold Prog.room at *; unfold rt; exact ⟨.inl (.inr (.inl (by omega))), by omega⟩
theorem Merge.rdL (H : Merge W A P ops m0 m o) (k0 : o.kind = 0) (h : c < o.k) : Rd W (lf A P o c) 16 ∧ lf A P o c + 16 < 281474976710656 := by
  have := H.l k0; have := H.E.arena; have := H.E.top; have := ones_le (f := o.region P) (n := c)
  unfold Prog.room at *; unfold lf; exact ⟨.inl (.inr (.inl (by omega))), by omega⟩
/-- A child's value that is still to come was not overwritten. -/
theorem Merge.right (H : Merge W A P ops m0 m o) (C : o.Clear P) {x : Nat} (h : c ≤ x) (hx : x < o.k) (b : bit (o.region P) x = 1) {v : Nat → Byte} :
    put m (o.at A) c v (A.arena + o.r + ones (o.region P) x) = inner A m (o.r + ones (o.region P) x) := by
  have a := H.E.apart; have r := H.r; have ar := H.E.arena; have out := H.E.out H.fits; have f := H.fits; have ds := H.E.dst; have kd := H.kd
  have s : ones (o.region P) (x + 1) = ones (o.region P) x + 1 := by rw [ones, b]
  have q := ones_mono (f := o.region P) (a := x + 1) (b := o.k - (x + 1)); have l := ones_le (f := o.region P) (n := x)
  rw [show x + 1 + (o.k - (x + 1)) = o.k by omega] at q
  rw [put_out ?_, inner, Nat.add_assoc]
  unfold Op.Clear Huffman.Clear at C; unfold Op.Fits Prog.room at f; unfold Op.at; unfold Prog.room at r; dsimp only at C
  by_cases d : o.flags % 2 = 1
  · rw [ite_eq_left d] at f ⊢; omega
  · rw [ite_eq_right d] at f ⊢; replace C := C (by omega)
    rcases kd with kd | kd
    · have := (C.1 kd).2; omega
    · have := C.2 kd; omega
theorem Merge.left (H : Merge W A P ops m0 m o) (C : o.Clear P) (k0 : o.kind = 0) {x : Nat} (h : c ≤ x) (hx : x < o.k) (b : bit (o.region P) x = 0) {v : Nat → Byte} :
    put m (o.at A) c v (A.arena + o.l + (x - ones (o.region P) x)) = inner A m (o.l + (x - ones (o.region P) x)) := by
  have a := H.E.apart; have r := H.l k0; have ar := H.E.arena; have out := H.E.out H.fits; have f := H.fits; have ds := H.E.dst
  have s : ones (o.region P) (x + 1) = ones (o.region P) x := by rw [ones, b]; rfl
  have q := ones_mono (f := o.region P) (a := x + 1) (b := o.k - (x + 1)); have l := ones_le (f := o.region P) (n := x)
  rw [show x + 1 + (o.k - (x + 1)) = o.k by omega] at q
  rw [put_out ?_, inner, Nat.add_assoc]
  unfold Op.Clear Huffman.Clear at C; unfold Op.Fits Prog.room at f; unfold Op.at; unfold Prog.room at r; dsimp only at C
  by_cases d : o.flags % 2 = 1
  · rw [ite_eq_left d] at f ⊢; omega
  · rw [ite_eq_right d] at f ⊢; replace C := C (by omega)
    have := (C.1 k0).1; omega
/-- The values that a merge picks are right. -/
theorem Merge.value (H : Merge W A P ops m0 m o) {v R L : Nat → Byte} {n w : Nat} (C : o.Clear P) (B : Bits (o.region P) c n w) (n16 : n ≤ 16)
    (hR : ∀ i, i < 16 → R i = put m (o.at A) c v (rt A P o c + i)) (hL : o.kind = 0 → ∀ i, i < 16 → L i = put m (o.at A) c v (lf A P o c + i))
    (hp : o.kind = 1 → ∀ i, L i = BitVec.ofNat 8 o.p) {j : Nat} (hj : j < n) (hk : c + j < o.k) : two R L w j = o.val P (inner A m) (c + j) := by
  have e := B.ones (j := j) (by omega); have p := pop_le (n := j) (v := w); have b := B j hj; have l := ones_le (f := o.region P) (n := c)
  unfold two; rw [b]
  by_cases d : bit (o.region P) (c + j) = 1
  · have := H.right (c := c) C (by omega) hk d (v := v)
    rw [ite_eq_left d, hR _ (by omega), Nat.add_assoc, ← e, this]
    rcases H.kd with kd | kd <;> simp only [Op.val, kd, d, ite_true]
  · have := bit_lt (f := o.region P) (i := c + j)
    rw [ite_eq_right d]
    rcases H.kd with kd | kd
    · have := H.left (c := c) C kd (by omega) hk (by omega) (v := v)
      rw [hL kd _ (by omega), show lf A P o c + (j - pop j w) = A.arena + o.l + (c + j - ones (o.region P) (c + j)) by unfold lf; omega, this]
      simp only [Op.val, kd, d, ite_false]
    · rw [hp kd]; simp only [Op.val, kd, d, ite_false]

/-! ### 16 values -/
/-- The registers that a merge does not change. -/
structure Const (W : World) (A : Adrs) (P : Prog) (n k : Nat) (o : Op) (s : St) : Prop where
  F : Fixed A P n k s
  di : s.di = W.glob 0
  r8 : s.r8 = W.glob 0 + 4096
  r9 : s.r9 = 72340172838076673
  si : s.si = A.arena + o.r
  c25 : o.kind = 0 → ∀ j, s.v 25 j = 240
  c9 : o.kind = 1 → ∀ j, s.v 9 j = BitVec.ofNat 8 o.p
macro "const" C:ident : term => `(⟨⟨($C).F.f1, ($C).F.f4, ($C).F.g1, ($C).F.g2, ($C).F.t1⟩, ($C).di, ($C).r8, ($C).r9, ($C).si, ($C).c25, ($C).c9⟩)
/-- After `c` values. -/
structure Loop (W : World) (A : Adrs) (P : Prog) (n k : Nat) (m : Nat → Byte) (o : Op) (c : Nat) (s : St) : Prop where
  C : Const W A P n k o s
  ax : s.ax = o.at A + c
  cx : s.cx = A.blk + o.bm + c / 8
  g0 : c + s.g 0 = o.k
  c16 : c % 16 = 0
  bx : s.bx = rt A P o c
  dx : o.kind = 0 → s.dx = lf A P o c
  st : Stored A P m o c s.m
/-- The next `N` values' bits are in `r10`, and `i` of these values are stored. -/
structure Grp (W : World) (A : Adrs) (P : Prog) (n k : Nat) (m : Nat → Byte) (o : Op) (N c i : Nat) (s : St) : Prop where
  C : Const W A P n k o s
  ax : s.ax = o.at A + (c + i)
  cx : s.cx = A.blk + o.bm + c / 8 + N / 8
  g0 : c + s.g 0 = o.k
  c16 : c % 16 = 0
  z : N ≤ s.g 0
  w : Bits (o.region P) c N s.r10
  lt : s.r10 < 2 ^ N
  bx : s.bx = rt A P o c
  dx : o.kind = 0 → s.dx = lf A P o c
  n16 : N ≠ 16 → s.f2 = pop 16 s.r10 ∧ s.f3 = pop 32 s.r10 ∧ s.f0 = pop 48 s.r10 ∧ s.r11 / 72057594037927936 = pop 64 s.r10
  st : Stored A P m o (c + i) s.m

def vvput (i : Nat) : List (Ln Lab) := [.i (.ldx .x3 ⟨.r14, none, i, 0, .x1⟩), .i (.neon (.ldm [.x4] .r15 0)), .i (.neon (.tbl false .x5 .x2 [.x3])),
  .i (.neon (.tbl true .x5 .x1 [.x4])), .i (.neon (.stm [.x5] .ax 16))]
theorem vvput_ok (H : Merge W A P ops m0 m o) (k0 : o.kind = 0) {N i : Nat} (hi : i + 16 ≤ N) {s : St} (G : Grp W A P ops.length k m o N c i s)
    (x1 : ∀ j, j < 16 → (s.x1 j).toNat = pick (s.r10 / 2 ^ i) j) (x2 : ∀ j, j < 16 → s.x2 j = 240 - s.x1 j) (r14 : (s.r14 + i) % 18446744073709551616 = lf A P o (c + i)) (r15 : s.r15 = rt A P o (c + i))
    {c' : List (Ln Lab)} (g : ∀ u, Grp W A P ops.length k m o N c (i + 16) u → Run code W Q c' u) : Run code W Q (vvput i ++ c') s := by
  obtain ⟨C, ax, cx, g0, c16, z, w, lt, bx, dx, n16, st⟩ := G
  have rR := H.rdR (c := c + i) (by omega); have rL := H.rdL (c := c + i) k0 (by omega)
  have out := H.E.out H.fits; have top := H.E.outTop H.fits
  rw [← r15] at rR
  have ea : ((((s.r14 + 0 + i : Nat) : Int) - ((0 : Nat) : Int)) % 18446744073709551616).toNat = lf A P o (c + i) := by omega
  unfold vvput; simp only [List.cons_append, List.nil_append]
  refine Run.i ?_ ?_
  · run_ok; rw [ea]; exact rL.1
  run_next; rw [ea]
  xo rR.1
  refine take_ok (d := .x5) (l := .x3) (.inl ⟨rfl, rfl⟩) (s := { s with x3 := fun j => s.m (lf A P o (c + i) + j), x4 := fun j => s.m (s.r15 + j) }) (w := s.r10 / 2 ^ i) (c' := .i (.neon (.stm [.x5] .ax 16)) :: c') x1 x2 fun Y hY => ?_
  dsimp only at hY
  xo (out.wr (a := s.ax) (w := 16) (by omega) (by omega) (by decide))
  refine g _ ⟨const C, by dsimp only; omega, cx, g0, c16, z, w, lt, bx, dx, n16, ?_⟩
  dsimp only
  rw [ax, ← Nat.add_assoc c i 16]
  refine st.more fun v e C' x hx => ?_
  rw [dite_eq_left (show x / 16 < 1 by omega)]
  simp only [show x / 16 = 0 by omega, List.getElem_cons_zero, Nat.mod_eq_of_lt hx]
  rw [hY x hx]
  exact H.value C' (w.part i hi) (Nat.le_refl 16) (fun j _ => by rw [r15, e]) (fun _ j _ => by rw [e]) (fun k1 => by omega) hx (by omega)

/-- A pointer that was moved back may be below 0 until the load adds `i` again. -/
theorem wrap {a f i b : Nat} (h : f ≤ i) (e : b + f = a + i) (hb : b < 18446744073709551616) : ((((a : Int) - f) % 18446744073709551616).toNat + i) % 18446744073709551616 = b := by omega
theorem moves {f : Nat → Byte} {N i w a l : Nat} (B : Bits f c N w) (h : i ≤ N) : a + ones f (c + i) = a + ones f c + pop i w ∧ l + (c + i - ones f (c + i)) + pop i w = l + (c - ones f c) + i := by
  have := B.ones h; have := ones_le (f := f) (n := c); have := pop_le (n := i) (v := w); omega
/-- Where the children's next values are, and all 16 values. -/
def vvad : Nat → List (Ln Lab)
  | 0 => [.i (.neon (.add0 true .r14 .dx)), .i (.neon (.add0 false .r15 .bx))]
  | 16 => [.i (.sub .r14 .dx (.r .f2)), .i (.add .q .r15 .bx (.r .f2))]
  | 32 => [.i (.sub .r14 .dx (.r .f3)), .i (.add .q .r15 .bx (.r .f3))]
  | _ => [.i (.sub .r14 .dx (.r .f0)), .i (.add .q .r15 .bx (.r .f0))]
def vvgrp (i : Nat) : List (Ln Lab) := ixI i ++ ([.i (.vop .sub 16 .x2 (.v 25) .x1)] ++ (vvad i ++ vvput i))
theorem vvgrp_ok (H : Merge W A P ops m0 m o) (k0 : o.kind = 0) {N i : Nat} (hi : i + 16 ≤ N) (h : i = 0 ∨ N ≠ 16 ∧ (i = 16 ∨ i = 32 ∨ i = 48)) {s : St} (G : Grp W A P ops.length k m o N c i s)
    {c' : List (Ln Lab)} (g : ∀ u, Grp W A P ops.length k m o N c (i + 16) u → Run code W Q c' u) : Run code W Q (vvgrp i ++ c') s := by
  have ⟨C, ax, cx, g0, c16, z, w, lt, bx, dx, n16, st⟩ := G
  have rR := H.rdR (c := c) (by omega); have rL := H.rdL (c := c) k0 (by omega); have lR := H.rdR (c := c + i) (by omega); have lL := H.rdL (c := c + i) k0 (by omega)
  have d := dx k0; have mv := moves (a := A.arena + o.r) (l := A.arena + o.l) w (show i ≤ N by omega)
  have pi := pop_le (n := i) (v := s.r10)
  unfold vvgrp; simp only [List.append_assoc]
  refine ix_ok H.E H.T (H.kept st (by omega)) C.di C.r8 i fun a b X Y zf cf lf' hX => ?_
  simp only [List.cons_append, List.nil_append]
  x1
  rcases h with rfl | ⟨n, rfl | rfl | rfl⟩ <;> simp only [vvad, List.cons_append, List.nil_append]
  · xo trivial
    xo trivial
    refine vvput_ok H k0 hi ?_ ?_ (fun j hj => ?_) ?_ ?_ g
    · exact ⟨const C, ax, cx, g0, c16, z, w, lt, bx, dx, n16, st⟩
    · exact hX
    · exact (ite_eq_left hj).trans (congrArg (· - X j) (C.c25 k0 j))
    · exact (Nat.mod_eq_of_lt (show s.dx + 0 < _ by omega)).trans (dx k0)
    · exact bx
  all_goals
    have q := n16 n
    x1; x1
    refine vvput_ok H k0 hi ?_ ?_ (fun j hj => ?_) ?_ ?_ g
    · exact ⟨const C, ax, cx, g0, c16, z, w, lt, bx, dx, n16, st⟩
    · exact hX
    · exact (ite_eq_left hj).trans (congrArg (· - X j) (C.c25 k0 j))
    · dsimp only; first | rw [q.1] | rw [q.2.1] | rw [q.2.2.1]
      rw [d]; exact wrap pi mv.2 (by omega)
    · dsimp only; first | rw [q.1] | rw [q.2.1] | rw [q.2.2.1]
      rw [bx]; exact mv.1.symm

/-- The same if the left child is a value. -/
def cvad : Nat → List (Ln Lab)
  | 0 => [.i (.neon (.add0 false .r15 .bx))]
  | 16 => [.i (.add .q .r15 .bx (.r .f2))]
  | 32 => [.i (.add .q .r15 .bx (.r .f3))]
  | _ => [.i (.add .q .r15 .bx (.r .f0))]
def cvput : List (Ln Lab) := [.i (.neon (.ldm [.x4] .r15 0)), .i (.neon (.mov .x5 (.v 9))), .i (.neon (.tbl true .x5 .x1 [.x4])), .i (.neon (.stm [.x5] .ax 16))]
def cvgrp (i : Nat) : List (Ln Lab) := ixI i ++ (cvad i ++ cvput)
theorem cvput_ok (H : Merge W A P ops m0 m o) (k1 : o.kind = 1) {N i : Nat} (hi : i + 16 ≤ N) {s : St} (G : Grp W A P ops.length k m o N c i s)
    (x1 : ∀ j, j < 16 → (s.x1 j).toNat = pick (s.r10 / 2 ^ i) j) (r15 : s.r15 = rt A P o (c + i))
    {c' : List (Ln Lab)} (g : ∀ u, Grp W A P ops.length k m o N c (i + 16) u → Run code W Q c' u) : Run code W Q (cvput ++ c') s := by
  obtain ⟨C, ax, cx, g0, c16, z, w, lt, bx, dx, n16, st⟩ := G
  have rR := H.rdR (c := c + i) (by omega)
  have out := H.E.out H.fits; have top := H.E.outTop H.fits
  rw [← r15] at rR
  unfold cvput; simp only [List.cons_append, List.nil_append]
  xo rR.1
  refine over_ok (d := .x5) (.inl rfl) (s := { s with x4 := fun j => s.m (s.r15 + j) }) (w := s.r10 / 2 ^ i) (c' := .i (.neon (.stm [.x5] .ax 16)) :: c') x1 (C.c9 k1) fun Y hY => ?_
  dsimp only at hY
  xo (out.wr (a := s.ax) (w := 16) (by omega) (by omega) (by decide))
  refine g _ ⟨const C, by dsimp only; omega, cx, g0, c16, z, w, lt, bx, dx, n16, ?_⟩
  dsimp only
  rw [ax, ← Nat.add_assoc c i 16]
  refine st.more fun v e C' x hx => ?_
  rw [dite_eq_left (show x / 16 < 1 by omega)]
  simp only [show x / 16 = 0 by omega, List.getElem_cons_zero, Nat.mod_eq_of_lt hx]
  rw [hY x hx]
  exact H.value C' (w.part i hi) (Nat.le_refl 16) (fun j _ => by rw [r15, e]) (fun k0 => by omega) (fun _ _ => rfl) hx (by omega)
theorem cvgrp_ok (H : Merge W A P ops m0 m o) (k1 : o.kind = 1) {N i : Nat} (hi : i + 16 ≤ N) (h : i = 0 ∨ N ≠ 16 ∧ (i = 16 ∨ i = 32 ∨ i = 48)) {s : St} (G : Grp W A P ops.length k m o N c i s)
    {c' : List (Ln Lab)} (g : ∀ u, Grp W A P ops.length k m o N c (i + 16) u → Run code W Q c' u) : Run code W Q (cvgrp i ++ c') s := by
  have ⟨C, ax, cx, g0, c16, z, w, lt, bx, dx, n16, st⟩ := G
  have rR := H.rdR (c := c) (by omega); have lR := H.rdR (c := c + i) (by omega)
  have mv := moves (a := A.arena + o.r) (l := 0) w (show i ≤ N by omega)
  have pi := pop_le (n := i) (v := s.r10)
  unfold cvgrp; simp only [List.append_assoc]
  refine ix_ok H.E H.T (H.kept st (by omega)) C.di C.r8 i fun a b X Y zf cf lf' hX => ?_
  rcases h with rfl | ⟨n, rfl | rfl | rfl⟩ <;> simp only [cvad, List.cons_append, List.nil_append]
  · xo trivial
    refine cvput_ok H k1 hi ?_ ?_ ?_ g
    · exact ⟨const C, ax, cx, g0, c16, z, w, lt, bx, dx, n16, st⟩
    · exact hX
    · exact bx
  all_goals
    have q := n16 n
    x1
    refine cvput_ok H k1 hi ?_ ?_ ?_ g
    · exact ⟨const C, ax, cx, g0, c16, z, w, lt, bx, dx, n16, st⟩
    · exact hX
    · dsimp only; first | rw [q.1] | rw [q.2.1] | rw [q.2.2.1]
      rw [bx]; exact mv.1.symm
end Minlz.Huffman.ARM64
