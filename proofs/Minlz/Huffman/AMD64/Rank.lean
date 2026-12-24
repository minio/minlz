import Minlz.Huffman.AMD64.Tac
import Minlz.Huffman.Vertical
/-! The Huffman decoders for AVX2 and AVX-512: how a step for flat codes begins. Both have the same code here, with their own names. -/
namespace Minlz.Huffman.AMD64
open Minlz.Asm
set_option linter.unusedSimpArgs false
variable {Lab : Type} {code : Lab → List (Ln Lab)} {W : World} {A : Adrs} {P : Prog} {ops : List Op} {k w : Nat} {m0 m : Nat → Byte} {Q : St → Prop} {o : Op} {c' : List (Ln Lab)} {s : St}

/-- The registers that no step changes are the same. -/
structure Same (s u : St) : Prop where
  di : u.di = s.di
  bx : u.bx = s.bx
  r13 : u.r13 = s.r13
  r8 : u.r8 = s.r8
  r10 : u.r10 = s.r10
  f0 : u.f0 = s.f0
  f1 : u.f1 = s.f1
macro "same" : term => `(⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩)
/-- One jump for each number of bits. -/
def dispI (f : Nat → Lab) (l : List Nat) : List (Ln Lab) := l.flatMap fun d => [.i (.cmp .d .r11 (.i d)), .jcc .e (f d)]
theorem disp_ok {f : Nat → Lab} : ∀ (l : List Nat) {s : St}, s.r11 < 256 → (∀ d, d ∈ l → d < 256) → (∀ d, d ∈ l → s.r11 = d → ∀ z cf lf, Run code W Q (code (f d)) { s with zf := z, cf := cf, lf := lf }) →
    ((∀ d, d ∈ l → s.r11 ≠ d) → ∀ z cf lf, Run code W Q c' { s with zf := z, cf := cf, lf := lf }) → Run code W Q (dispI f l ++ c') s
  | [], s, _, _, _, h => h (fun _ h => by cases h) s.zf s.cf s.lf
  | d :: l, s, lt, sm, g, h => by
    have := sm d (List.mem_cons_self ..)
    unfold dispI; simp only [List.flatMap_cons, List.cons_append, List.nil_append, List.append_assoc]
    x1; xj c
    · exact g d (List.mem_cons_self ..) c _ _ _
    · refine disp_ok l (by exact lt) (fun x hx => sm x (List.mem_cons_of_mem _ hx)) (fun x hx => g x (List.mem_cons_of_mem _ hx)) fun hn => h fun x hx => ?_
      rcases List.mem_cons.mp hx with rfl | hx
      · exact c
      · exact hn x hx
/-- The tests of the region, whose length is in `ax`, and of the table, which `r12` points into afterwards. -/
def rankI (fl : Lab) : List (Ln Lab) := [.i (.add .q .ax .ax (.r .r14)), .i (.cmp .q .ax (.r .r9)), .jcc .a fl, .i (.add .q .si .si (.r .r14)), .i (.ld 8 .r12 ⟨.di, none, 96, 0, .x1⟩), .i (.tst .q .r12), .jcc .e fl,
  .i (.ld 1 .ax ⟨.bx, none, 3, 0, .x1⟩), .i (.add .q .r12 .r12 (.r .ax)), .i (.mov .d .r9 (.i 1)), .i (.shlv .r9 .r9 .r11), .i (.add .q .r9 .r9 (.r .ax)), .i (.cmp .q .r9 (.i 320)), .jcc .a fl]
/-- Values of the table, as far as the code reads it. -/
theorem rank_ro (E : Env W A P ops m0) (K : Kept W m0 m) (T : o.table P) (p : o.p < 256) {i z : Nat} (h : i + z ≤ 16 ∨ i + z ≤ 2 ^ o.d) :
    W.ro (A.rank + o.p + i) z ∧ (∀ j, j < z → m (A.rank + o.p + i + j) = tabOf A o m0 (i + j)) ∧ A.rank + o.p + 320 < 562949953421312 := by
  obtain ⟨h1, h2⟩ := T
  obtain ⟨t, ht⟩ := Option.isSome_iff_exists.mp h1
  have ro := (E.some t ht).1
  have top := (E.sep _ _ (ro A.rank 320 (by omega) (by omega)) (by decide)).2.2
  have r := ro (A.rank + o.p + i) z (by omega) (by omega)
  exact ⟨r, fun j hj => (E.byte K r hj).trans (congrArg m0 (by omega)), by omega⟩
theorem rank_ok {fl : Lab} (E : Env W A P ops m0) (hk : k < ops.length) (R : Rec m0 (A.ops + 32 * k) o) (K : Kept W m0 s.m) (di : s.di = A.args) (bx : s.bx = A.ops + 32 * k) {need : Nat} (lt : need < 1099511627776)
    (ax : s.ax = need) (si : s.si = A.blk) (r9 : s.r9 = P.blockLen) (r14 : s.r14 = o.bm) (r11 : s.r11 = o.d) (d8 : o.d ≤ 8) (b : ¬ (o.bm + need ≤ P.blockLen ∧ o.table P) → ∀ u, Same s u → Kept W m0 u.m → Run code W Q (code fl) u)
    (g : o.bm + need ≤ P.blockLen → o.table P → ∀ p q z cf lf, Run code W Q c' { s with ax := p, r9 := q, si := A.blk + o.bm, r12 := A.rank + o.p, zf := z, cf := cf, lf := lf }) : Run code W Q (rankI fl ++ c') s := by
  have rl := R.lt; have top := E.top
  have ar := E.sep _ _ (E.argsro A.args 104 (by omega) (by omega)) (by decide)
  have d2 := E.argf K E.args.2.2.2.2.2.2.2.2 (y := s.di + 96) (by decide) (by omega); have d3 := E.fld K hk R.p (y := s.bx + 3) (by decide) (by omega)
  unfold rankI; simp only [List.cons_append, List.nil_append]
  x1; x1; xj h2
  · exact b (fun f => by omega) _ (by exact same) K
  · x1; xr d2.1; rw [d2.2]; x1; xj h3
    · refine b (fun f => ?_) _ (by exact same) K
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
      · exact b (fun f => by have := f.2.2; omega) _ (by exact same) K
      · have := g (by omega) ⟨by rw [ht]; rfl, by omega⟩ o.p (2 ^ o.d + o.p)
        rw [show s.si + s.r14 = A.blk + o.bm by rw [si, r14], ← r11]; rw [← r11] at this
        exact this _ _ _
theorem and_low {x n : Nat} : x &&& (2 ^ n - 1) = x % 2 ^ n := Nat.and_two_pow_sub_one_eq_mod x n

/-! ### Vertical codes -/
/-- The tests of a step whose blocks have `2 ^ q` codes. -/
def vertI (fl ad : Lab) (q : Nat) : List (Ln Lab) := [.i (.ld 1 .r11 ⟨.bx, none, 2, 0, .x1⟩), .i (.lea .d .ax ⟨.r11, none, 0, 2, .x1⟩), .i (.cmp .d .ax (.i 5)), .jcc .a fl, .i (.avx2 (.tst 4 .cx (2 ^ q - 1))), .jcc .ne fl,
  .i (.mov .q .ax (.r .cx)), .i (.mul .ax .ax .r11), .i (.avx2 (.shr .ax 3))] ++ (rankI fl ++ [.i (.avx2 (.shr .cx q)), .jcc .e ad])
/-- After them, the step has blocks, and `r12` points at the values. -/
theorem vertI_ok {fl ad : Lab} {I : St → Prop} (E : Env W A P ops m0) (K : Kept W m0 s.m) (hk : k < ops.length) (R : Rec m0 (A.ops + 32 * k) o) (fits : o.Fits P) {q : Nat} (kd : o.kind = 3 ∧ w = 64 ∧ q = 9 ∨ o.kind = 4 ∧ w = 16 ∧ q = 7)
    (hI : ∀ u, Same s u → I u) (g : Huffman.Did code W Q ad I A P s.m o) (b : Huffman.Fails code W Q fl I P m0 o)
    (di : s.di = A.args) (bx : s.bx = A.ops + 32 * k) (cx : s.cx = o.k) (si : s.si = A.blk) (r9 : s.r9 = P.blockLen) (r14 : s.r14 = o.bm)
    (h : Flat W A P ops m0 s.m o w (o.k / (8 * w)) → 2 ≤ o.d → o.table P → 0 < o.k / (8 * w) → Huffman.Goes code W Q ad I (put s.m (o.at A) o.k (vals P o w (tabOf A o m0))) →
      ∀ u, Same s u → u.dx = s.dx → u.cx = o.k / (8 * w) → u.si = A.blk + o.bm → u.r12 = A.rank + o.p → u.r11 = o.d → u.m = s.m → u.zs = s.zs → Run code W Q c' u) : Run code W Q (vertI fl ad q ++ c') s := by
  have lt := R.lt; have top := E.top
  have hw : w = 16 ∨ w = 64 := by omega
  have q8 : 2 ^ q = 8 * w := by rcases kd with ⟨_, rfl, rfl⟩ | ⟨_, rfl, rfl⟩ <;> rfl
  have fine : o.Fine P ↔ o.k % (8 * w) = 0 ∧ 2 ≤ o.d ∧ o.d ≤ 7 ∧ o.bm + o.k * o.d / 8 ≤ P.blockLen ∧ o.table P := by
    unfold Op.Fine
    rcases kd with ⟨kd, rfl, _⟩ | ⟨kd, rfl, _⟩ <;> rw [kd] <;> exact ⟨fun h => h.2, fun h => ⟨fits, h⟩⟩
  have d1 := E.fld K hk R.d (y := s.bx + 2) (by decide) (by omega)
  have md : s.cx &&& (2 ^ q - 1) = o.k % (8 * w) := by rw [and_low, q8, cx]
  unfold vertI; simp only [List.cons_append, List.nil_append, List.append_assoc]
  xr d1.1; rw [d1.2]
  x1; x1; xj h1
  · exact b (by rw [fine]; omega) _ (hI _ same) K
  · have d2' : 2 ≤ o.d ∧ o.d ≤ 7 := by omega
    have mm : s.cx * o.d ≤ 4294967296 * 7 := Nat.mul_le_mul (by omega) d2'.2
    y1; rw [md]; xj h2
    · exact b (by rw [fine]; omega) _ (hI _ same) K
    · x1; x1; y1
      refine rank_ok E hk R (by exact K) (by exact di) (by exact bx) (need := o.k * o.d / 8) (by rw [cx] at mm; omega) (by dsimp only; rw [cx]) (by exact si) (by exact r9) (by exact r14) rfl (by omega)
        (fun f u S => b (by rw [fine]; exact fun h => f h.2.2.2) u (hI u ⟨S.di, S.bx, S.r13, S.r8, S.r10, S.f0, S.f1⟩)) fun h3 tb p1 q1 z1 cf1 l1 => ?_
      have g := g (fine.mpr ⟨h2, d2'.1, d2'.2, h3, tb⟩)
      dsimp only
      y1; rw [q8, cx]; xj h5
      · exact g (o.val P (inner A s.m)) (fun _ _ _ => rfl) _ (hI _ same) (by rw [show o.k = 0 by rcases hw with rfl | rfl <;> omega, put_nil])
      · have H : Flat W A P ops m0 s.m o w (o.k / (8 * w)) := ⟨E, K, fits, hw, by rcases hw with rfl | rfl <;> omega, by omega, by omega, h3⟩
        refine h H d2'.1 tb (Nat.pos_of_ne_zero h5) (g _ fun _ j _ => ?_) _ same rfl rfl rfl rfl rfl rfl rfl
        rw [vals, value_eq E tb code_lt]
        rcases kd with ⟨kd, rfl, _⟩ | ⟨kd, rfl, _⟩ <;> simp only [Op.val, kd]
end Minlz.Huffman.AMD64
