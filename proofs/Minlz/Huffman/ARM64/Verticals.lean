import Minlz.Huffman.ARM64.Vertical
/-! The Huffman decoder: the six loops for vertical flat codes. -/
namespace Minlz.Huffman.ARM64
open Minlz.Asm
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {P : Prog} {ops : List Op} {n k : Nat} {m0 m : Nat → Byte} {Q : St → Prop} {o : Op} {w b di K : Nat} {T : Nat → Byte}

/-- One instruction that only computes. -/
macro "xc" : tactic => `(tactic|
  (refine Run.i ?_ ?_
   · exact trivial
   run_next
   try simp only [Fin.reduceEq, ite_true, ite_false, Nat.reducePow, Vop.op]))

theorem keep_tabs {V V' : Fin 26 → Nat → Byte} {x : Fin 26} (h : x ∈ tabs) (h9 : V' 9 = V 9) (h2 : V' 2 = V 2) (h3 : V' 3 = V 3) (h4 : V' 4 = V 4) (h5 : V' 5 = V 5) (h8 : V' 8 = V 8)
    (h6 : V' 6 = V 6) (h18 : V' 18 = V 18) (h19 : V' 19 = V 19) (h20 : V' 20 = V 20) : V' x = V x := by
  simp only [tabs, List.mem_cons, List.not_mem_nil, or_false] at h
  rcases h with rfl | rfl | rfl | rfl | rfl | rfl | rfl | rfl | rfl | rfl <;> assumption
theorem rgs : rg 0 = 10 ∧ rg 1 = 11 ∧ rg 2 = 12 ∧ rg 3 = 13 ∧ rg 4 = 14 ∧ rg 5 = 15 ∧ rg 6 = 16 ∧ rg 7 = 17 := by decide
/-- What a lookup in 16 bytes for each register of `l` gives, where these have the values from `t` on. -/
theorem lookup {l : List X} {t z : Nat} (u : St) (h : ∀ q (hq : q < l.length) j, j < 16 → u.getx l[q] j = T (t + (16 * q + j))) {e : Byte} :
    (if h : z / 16 < l.length then u.getx l[z / 16] (z % 16) else if false = true then e else 0) = if z < 16 * l.length then T (t + z) else 0 := by
  by_cases c : z / 16 < l.length
  · rw [dite_eq_left c, h _ c _ (Nat.mod_lt _ (by decide)), ite_eq_left (by omega), Nat.div_add_mod]
  · rw [dite_eq_right c]; exact (ite_eq_right (by decide)).trans (ite_eq_right (by omega)).symm
/-- The registers of the table's lower and upper 64 values. -/
def lo : List X := [.v 2, .v 3, .v 4, .v 5]
def hi : List X := [.v 6, .v 18, .v 19, .v 20]
theorem Table.lo {d : Nat} {u : St} (H : Table d T u.v) : ∀ q (hq : q < lo.length) j, j < 16 → u.getx lo[q] j = T (0 + (16 * q + j))
  | 0, _, j, h => by rw [Nat.zero_add, Nat.mul_zero, Nat.zero_add]; exact H.v2 j h
  | 1, _, j, h => by rw [Nat.zero_add]; exact H.v3 j h
  | 2, _, j, h => by rw [Nat.zero_add]; exact H.v4 j h
  | 3, _, j, h => by rw [Nat.zero_add]; exact H.v5 j h
theorem Table.up {d : Nat} {u : St} (H : Table d T u.v) (d7 : d = 7) : ∀ q (hq : q < Huffman.ARM64.hi.length) j, j < 16 → u.getx Huffman.ARM64.hi[q] j = T (64 + (16 * q + j))
  | 0, _, j, h => by rw [Nat.mul_zero, Nat.zero_add]; exact (H.hi d7).2.1 j h
  | 1, _, j, h => by rw [← Nat.add_assoc]; exact (H.hi d7).2.2.1 j h
  | 2, _, j, h => by rw [← Nat.add_assoc]; exact (H.hi d7).2.2.2.1 j h
  | 3, _, j, h => by rw [← Nat.add_assoc]; exact (H.hi d7).2.2.2.2 j h
/-- Up to 6 bits: one lookup in the first registers. -/
theorem look_ok {l : List X} (L : ∀ q (hq : q < l.length), ∃ h : q < lo.length, l[q] = lo[q]) (u : St) (i : Fin 26) (c'' : List (Ln Lab)) (_ : i ∈ regs) (H : Table o.d T u.v)
    (g : ∀ V, (∀ x, x ≠ i → x ≠ 24 → V x = u.v x) → (∀ j, j < 16 → V i j = pickT (16 * l.length) T (u.v i j)) → Run code W Q c'' { u with v := V }) : Run code W Q (look l i ++ c'') u := by
  unfold look; simp only [List.cons_append, List.nil_append]
  refine Run.i trivial ?_
  refine g _ (fun x h _ => ite_eq_right h) fun j hj => ?_
  rw [ite_eq_left rfl, pickT, ← Nat.zero_add (u.v i j).toNat]
  simp only [Nat.zero_add]
  refine (lookup (T := T) (t := 0) u fun q hq j hj => ?_).trans (by rw [Nat.zero_add])
  obtain ⟨h, e⟩ := L q hq
  rw [e]; exact H.lo q h j hj
/-- 7 bits: a lookup in the upper 64 values with 64 less, one in the lower ones, and both together, as one of them gives 0. -/
def look128 (i : Fin 26) : List (Ln Lab) := [.i (.vop .sub 16 (.v 24) (.v i) (.v 8)), .i (.neon (.tbl false (.v 24) (.v 24) hi)), .i (.neon (.tbl false (.v i) (.v i) lo)), .i (.neon (.orr (.v i) (.v i) (.v 24)))]
theorem look7 (d7 : o.d = 7) (u : St) (i : Fin 26) (c'' : List (Ln Lab)) (hi' : i ∈ regs) (H : Table o.d T u.v)
    (g : ∀ V, (∀ x, x ≠ i → x ≠ 24 → V x = u.v x) → (∀ j, j < 16 → V i j = pickT 128 T (u.v i j)) → Run code W Q c'' { u with v := V }) : Run code W Q (look128 i ++ c'') u := by
  have i24 : i ≠ 24 := fun e => absurd (e ▸ hi') (by decide)
  unfold look128; simp only [List.cons_append, List.nil_append]
  let u1 : St := { u with v := fun m => if m = 24 then (fun j => if j < 16 then u.v i j - u.v 8 j else 0) else u.v m }
  let u2 : St := u1.setx (.v 24) fun j => if h : (u1.v 24 j).toNat / 16 < hi.length then u1.getx hi[(u1.v 24 j).toNat / 16] ((u1.v 24 j).toNat % 16) else if false = true then u1.v 24 j else 0
  let u3 : St := u2.setx (.v i) fun j => if h : (u2.v i j).toNat / 16 < lo.length then u2.getx lo[(u2.v i j).toNat / 16] ((u2.v i j).toNat % 16) else if false = true then u2.v i j else 0
  refine Run.i trivial (Run.i trivial (Run.i trivial (Run.i trivial ?_)))
  have H1 : Table o.d T u1.v := H.of' fun x _ h => ite_eq_right h
  have H2 : Table o.d T u2.v := H1.of' fun x _ h => ite_eq_right h
  refine g (fun m => if m = i then (fun j => u3.v i j ||| u3.v 24 j) else u3.v m) (fun x h1 h2 => ?_) fun j hj => ?_
  · exact (ite_eq_right h1).trans ((ite_eq_right h1).trans ((ite_eq_right h2).trans (ite_eq_right h2)))
  · have a : u2.v i j = u.v i j := congrFun ((ite_eq_right i24).trans (ite_eq_right i24)) j
    have b0 : u1.v 24 = fun j => if j < 16 then u.v i j - u.v 8 j else 0 := by dsimp only [u1]; exact ite_eq_left rfl
    have b : u1.v 24 j = u.v i j - 64 := by rw [b0]; dsimp only; rw [ite_eq_left hj, (H.hi d7).1]
    have a' : u3.v i j = _ := (congrFun (ite_eq_left rfl) j).trans (lookup (T := T) (t := 0) u2 H2.lo)
    have b1 : u3.v 24 = u2.v 24 := ite_eq_right (Ne.symm i24)
    have b2 : u2.v 24 = fun j => if h : (u1.v 24 j).toNat / 16 < hi.length then u1.getx hi[(u1.v 24 j).toNat / 16] ((u1.v 24 j).toNat % 16) else if false = true then u1.v 24 j else 0 := by dsimp only [u2]; exact ite_eq_left rfl
    have b' : u3.v 24 j = _ := (congrFun (b1.trans b2) j).trans (lookup (T := T) (t := 64) u1 (H1.up d7))
    rw [ite_eq_left rfl, a', b', a, b, pickT, BitVec.toNat_sub, show (64 : Byte).toNat = 64 from rfl, show 16 * lo.length = 64 from rfl, show 16 * hi.length = 64 from rfl]
    have lt := (u.v i j).isLt
    by_cases c : (u.v i j).toNat < 64
    · rw [ite_eq_left c, ite_eq_right (by omega), ite_eq_left (by omega), Nat.zero_add]; exact BitVec.or_zero
    · by_cases c2 : (u.v i j).toNat < 128
      · rw [ite_eq_right c, ite_eq_left (by omega), ite_eq_left c2, show 64 + (2 ^ 8 - 64 + (u.v i j).toNat) % 2 ^ 8 = (u.v i j).toNat by omega]; exact BitVec.zero_or
      · rw [ite_eq_right c, ite_eq_right (by omega), ite_eq_right c2]; rfl

/-! ### The loops -/
/-- For each of 8 rows of codes, that they are the right bits of the bytes. -/
macro "codes" e:ident V:ident s:ident x:ident t:ident ht:ident hx:ident : tactic => `(tactic|
  (intro $t $x $ht $hx
   have $(Lean.mkIdent `M) : ∀ a, (a &&& ($s).v 9 $x).toNat = a.toNat % 2 ^ _ := fun a => masked (by rw [($V).v9, $e:ident]) (by decide)
   have $(Lean.mkIdent `b) : ∀ r, (($s).m (adr (($s).cx + ($s).di) ($s).si r + $x)).toNat < 256 := fun r => (($s).m _).isLt
   rw [$e:ident]
   have $(Lean.mkIdent `q) : $t = 0 ∨ $t = 1 ∨ $t = 2 ∨ $t = 3 ∨ $t = 4 ∨ $t = 5 ∨ $t = 6 ∨ $t = 7 := by omega))
macro "code1" M:ident hx:ident : tactic => `(tactic|
  (simp only [rgs, Fin.reduceEq, ite_true, ite_false, $hx:ident, $M:ident, lanes1, lane1, BitVec.toNat_ofNat, le, adr, Nat.reduceAdd, Nat.reducePow, Nat.reduceMul, Nat.mul_zero, Nat.add_zero, Nat.div_one]; omega))
theorem body2 (H : Flat W A P ops m0 m o w K) (e : o.d = 2) {b di : Nat} {s : St} (V : Vt A P n k m o w (vals P o w T) T b di s)
    (g : ∀ u, Vt A P n k m o w (vals P o w T) T b di u → u.r8 = u.ax + di → Codes w b di (vals P o w T) u.v → Run code W Q (strs regs ++ endI .vunpack2) u) : Run code W Q (code .vunpack2) s := by
  have ⟨⟨top, top'⟩, R⟩ := H.rows V
  have r : ∀ r, r < 2 → Rd W (adr (s.cx + s.di) s.si r) 16 := fun r h => .inr (.inr (R r (by omega)).1)
  uc; x1; x1
  xo r 0 (by decide)
  xo r 1 (by decide)
  iterate 12 xc
  refine flat_end H.hw (z := 16) (by rw [e]; decide) V g (K := look [.v 2]) (look_ok (l := [.v 2]) (by decide)) (R := fun r j => s.m (adr (s.cx + s.di) s.si r + j)) (fun r hr => (R r hr).2) ?_ ?_ ?_
  · exact ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩
  · exact fun x hx => keep_tabs hx rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl
  · codes e V s x t ht hx
    have b0 := b 0; have b1 := b 1
    simp only [adr] at b0 b1
    rcases q with rfl | rfl | rfl | rfl | rfl | rfl | rfl | rfl <;> code1 M hx
theorem body3 (H : Flat W A P ops m0 m o w K) (e : o.d = 3) {b di : Nat} {s : St} (V : Vt A P n k m o w (vals P o w T) T b di s)
    (g : ∀ u, Vt A P n k m o w (vals P o w T) T b di u → u.r8 = u.ax + di → Codes w b di (vals P o w T) u.v → Run code W Q (strs regs ++ endI .vunpack3) u) : Run code W Q (code .vunpack3) s := by
  have ⟨⟨top, top'⟩, R⟩ := H.rows V
  have r : ∀ r, r < 3 → Rd W (adr (s.cx + s.di) s.si r) 16 := fun r h => .inr (.inr (R r (by omega)).1)
  uc; x1; x1
  xo r 0 (by decide)
  xo r 1 (by decide)
  xo r 2 (by decide)
  iterate 16 xc
  refine flat_end H.hw (z := 16) (by rw [e]; decide) V g (K := look [.v 2]) (look_ok (l := [.v 2]) (by decide)) (R := fun r j => s.m (adr (s.cx + s.di) s.si r + j)) (fun r hr => (R r hr).2) ?_ ?_ ?_
  · exact ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩
  · exact fun x hx => keep_tabs hx rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl
  · codes e V s x t ht hx
    have b0 := b 0; have b1 := b 1; have b2 := b 2
    simp only [adr] at b0 b1 b2
    rcases q with rfl | rfl | rfl | rfl | rfl | rfl | rfl | rfl <;> code1 M hx
theorem body4 (H : Flat W A P ops m0 m o w K) (e : o.d = 4) {b di : Nat} {s : St} (V : Vt A P n k m o w (vals P o w T) T b di s)
    (g : ∀ u, Vt A P n k m o w (vals P o w T) T b di u → u.r8 = u.ax + di → Codes w b di (vals P o w T) u.v → Run code W Q (strs regs ++ endI .vunpack4) u) : Run code W Q (code .vunpack4) s := by
  have ⟨⟨top, top'⟩, R⟩ := H.rows V
  have r : ∀ r, r < 4 → Rd W (adr (s.cx + s.di) s.si r) 16 := fun r h => .inr (.inr (R r (by omega)).1)
  uc; x1; x1
  xo r 0 (by decide)
  xo r 1 (by decide)
  xo r 2 (by decide)
  xo r 3 (by decide)
  iterate 8 xc
  refine flat_end H.hw (z := 16) (by rw [e]; decide) V g (K := look [.v 2]) (look_ok (l := [.v 2]) (by decide)) (R := fun r j => s.m (adr (s.cx + s.di) s.si r + j)) (fun r hr => (R r hr).2) ?_ ?_ ?_
  · exact ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩
  · exact fun x hx => keep_tabs hx rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl
  · codes e V s x t ht hx
    have b0 := b 0; have b1 := b 1; have b2 := b 2; have b3 := b 3
    simp only [adr] at b0 b1 b2 b3
    rcases q with rfl | rfl | rfl | rfl | rfl | rfl | rfl | rfl <;> code1 M hx
theorem body5 (H : Flat W A P ops m0 m o w K) (e : o.d = 5) {b di : Nat} {s : St} (V : Vt A P n k m o w (vals P o w T) T b di s)
    (g : ∀ u, Vt A P n k m o w (vals P o w T) T b di u → u.r8 = u.ax + di → Codes w b di (vals P o w T) u.v → Run code W Q (strs regs ++ endI .vunpack5) u) : Run code W Q (code .vunpack5) s := by
  have ⟨⟨top, top'⟩, R⟩ := H.rows V
  have r : ∀ r, r < 5 → Rd W (adr (s.cx + s.di) s.si r) 16 := fun r h => .inr (.inr (R r (by omega)).1)
  uc; x1; x1
  xo r 0 (by decide)
  xo r 1 (by decide)
  xo r 2 (by decide)
  xo r 3 (by decide)
  xo r 4 (by decide)
  iterate 18 xc
  refine flat_end H.hw (z := 32) (by rw [e]; decide) V g (K := look [.v 2, .v 3]) (look_ok (l := [.v 2, .v 3]) (by decide)) (R := fun r j => s.m (adr (s.cx + s.di) s.si r + j)) (fun r hr => (R r hr).2) ?_ ?_ ?_
  · exact ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩
  · exact fun x hx => keep_tabs hx rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl
  · codes e V s x t ht hx
    have b0 := b 0; have b1 := b 1; have b2 := b 2; have b3 := b 3; have b4 := b 4
    simp only [adr] at b0 b1 b2 b3 b4
    rcases q with rfl | rfl | rfl | rfl | rfl | rfl | rfl | rfl <;> code1 M hx
theorem body6 (H : Flat W A P ops m0 m o w K) (e : o.d = 6) {b di : Nat} {s : St} (V : Vt A P n k m o w (vals P o w T) T b di s)
    (g : ∀ u, Vt A P n k m o w (vals P o w T) T b di u → u.r8 = u.ax + di → Codes w b di (vals P o w T) u.v → Run code W Q (strs regs ++ endI .vunpack6) u) : Run code W Q (code .vunpack6) s := by
  have ⟨⟨top, top'⟩, R⟩ := H.rows V
  have r : ∀ r, r < 6 → Rd W (adr (s.cx + s.di) s.si r) 16 := fun r h => .inr (.inr (R r (by omega)).1)
  uc; x1; x1
  xo r 0 (by decide)
  xo r 1 (by decide)
  xo r 2 (by decide)
  xo r 3 (by decide)
  xo r 4 (by decide)
  xo r 5 (by decide)
  iterate 16 xc
  refine flat_end H.hw (z := 64) (by rw [e]; decide) V g (K := look [.v 2, .v 3, .v 4, .v 5]) (look_ok (l := [.v 2, .v 3, .v 4, .v 5]) (by decide)) (R := fun r j => s.m (adr (s.cx + s.di) s.si r + j)) (fun r hr => (R r hr).2) ?_ ?_ ?_
  · exact ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩
  · exact fun x hx => keep_tabs hx rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl
  · codes e V s x t ht hx
    have b0 := b 0; have b1 := b 1; have b2 := b 2; have b3 := b 3; have b4 := b 4; have b5 := b 5
    simp only [adr] at b0 b1 b2 b3 b4 b5
    rcases q with rfl | rfl | rfl | rfl | rfl | rfl | rfl | rfl <;> code1 M hx
theorem body7 (H : Flat W A P ops m0 m o w K) (e : o.d = 7) {b di : Nat} {s : St} (V : Vt A P n k m o w (vals P o w T) T b di s)
    (g : ∀ u, Vt A P n k m o w (vals P o w T) T b di u → u.r8 = u.ax + di → Codes w b di (vals P o w T) u.v → Run code W Q (strs regs ++ endI .vunpack7) u) : Run code W Q (code .vunpack7) s := by
  have ⟨⟨top, top'⟩, R⟩ := H.rows V
  have r : ∀ r, r < 7 → Rd W (adr (s.cx + s.di) s.si r) 16 := fun r h => .inr (.inr (R r (by omega)).1)
  uc; x1; x1
  xo r 0 (by decide)
  xo r 1 (by decide)
  xo r 2 (by decide)
  xo r 3 (by decide)
  xo r 4 (by decide)
  xo r 5 (by decide)
  xo r 6 (by decide)
  iterate 20 xc
  refine flat_end H.hw (z := 128) (by rw [e]; decide) V g (K := look128) (look7 e) (R := fun r j => s.m (adr (s.cx + s.di) s.si r + j)) (fun r hr => (R r hr).2) ?_ ?_ ?_
  · exact ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩
  · exact fun x hx => keep_tabs hx rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl
  · codes e V s x t ht hx
    have b0 := b 0; have b1 := b 1; have b2 := b 2; have b3 := b 3; have b4 := b 4; have b5 := b 5; have b6 := b 6
    simp only [adr] at b0 b1 b2 b3 b4 b5 b6
    rcases q with rfl | rfl | rfl | rfl | rfl | rfl | rfl | rfl <;> code1 M hx

/-! ### The beginning -/
theorem _root_.Minlz.Huffman.code_lt {f : Nat → Byte} {p : Nat → Nat} : ∀ {d : Nat}, Huffman.code f p d < 2 ^ d
  | 0 => by rw [Huffman.code]; decide
  | d + 1 => by
    rw [Huffman.code, Nat.pow_succ]; have := code_lt (f := f) (p := p) (d := d); have b := bit_lt (f := f) (i := p d)
    obtain h | h : bit f (p d) = 0 ∨ bit f (p d) = 1 := by omega
    all_goals rw [h]; omega
/-- The table of the values, from the step's first one on. -/
abbrev tabOf (A : Adrs) (o : Op) (m0 : Nat → Byte) (c : Nat) : Byte := m0 (A.rank + o.p + c)
/-- Its values are those of the specification. -/
theorem value_eq (E : Env W A P ops m0) (h : o.table P) {c : Nat} (hc : c < 2 ^ o.d) : tabOf A o m0 c = o.value P c := by
  obtain ⟨h1, h2⟩ := h
  obtain ⟨t, ht⟩ := Option.isSome_iff_exists.mp h1
  simp only [Op.value, ht, tabOf]; rw [(E.some t ht).2 _ (by omega), Nat.add_assoc]
/-- The registers before the bounds of a flat step are checked. -/
structure Flats (A : Adrs) (P : Prog) (n k : Nat) (m : Nat → Byte) (o : Op) (w : Nat) (s : St) : Prop where
  B : Begun A P n k m o s
  si : s.si = w
theorem vert_ok (E : Env W A P ops m0) (K : Kept W m0 m) (hk : k < ops.length) (R : Rec m0 (A.ops + 32 * k) o) (fits : o.Fits P) (kd : o.kind = 3 ∧ w = 64 ∨ o.kind = 4 ∧ w = 16) (md : o.k % (8 * w) = 0)
    (g : Did W Q A P ops.length k m o) (b : Fails W Q A P ops.length k m0 o) {s : St} (S : Flats A P ops.length k m o w s) : Run code W Q (code .vert) s := by
  obtain ⟨⟨F, ax, g0, cx, r11, r12, hm⟩, si⟩ := S
  have lt := R.lt; have top := E.top; have f4 := F.f4; have f1 := F.f1
  have ar := E.sep _ _ (E.argsro A.args 104 (by omega) (by omega)) (by decide)
  have hw : w = 16 ∨ w = 64 := by omega
  have fine : o.Fine P ↔ 2 ≤ o.d ∧ o.d ≤ 7 ∧ o.bm + o.k * o.d / 8 ≤ P.blockLen ∧ o.table P := by
    unfold Op.Fine
    rcases kd with ⟨kd, rfl⟩ | ⟨kd, rfl⟩ <;> rw [kd] <;> exact ⟨fun h => h.2.2, fun h => ⟨fits, md, h⟩⟩
  subst hm
  have mm : o.d * o.k < 256 * 4294967296 := Nat.mul_lt_mul'' lt.2.2.1 lt.2.2.2.2.2.1
  rw [Nat.mul_comm o.k] at fine
  have d1 := fld E K hk F R.d (by decide) rfl; have d2 := argf E K F E.args.2.2.2.2.2.2.2.2 (by decide) rfl; have d3 := fld E K hk F R.p (by decide) rfl
  have rk : ¬ A.rank = 0 → ∃ t, P.ranks = some t ∧ (∀ a w, A.rank ≤ a → a + w ≤ A.rank + 320 → W.ro a w) ∧ A.rank + 320 < 281474976710656 := fun h => by
    cases e : P.ranks with
    | none => exact absurd (E.none.mp e) h
    | some t => exact ⟨t, rfl, (E.some t e).1, (E.sep _ _ ((E.some t e).1 A.rank 320 (by omega) (by omega)) (by decide)).2.2⟩
  uc; xr d1.1; rw [d1.2]
  x1; x1; xj h1
  · exact b (by rw [fine]; omega) _ ⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩ K
  · have d2' : 2 ≤ o.d ∧ o.d ≤ 7 := by omega
    have g0' : s.g 0 = o.k := g0
    have mm' : o.d * s.g 0 < 256 * 4294967296 := by rw [g0]; exact mm
    x1; x1; x1; x1; xj h2
    · exact b (by rw [fine]; rw [g0'] at h2; omega) _ ⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩ K
    · rw [g0'] at h2
      x1; xr d2.1; rw [d2.2]
      xj h3
      · refine b (fun f => ?_) _ ⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩ K
        have := (fine.mp f).2.2.2.1; rw [E.none.mpr h3] at this; exact absurd this (by decide)
      · obtain ⟨t, ht, ro, rt⟩ := rk h3
        have p7 : 2 ^ o.d ≤ 128 := show 2 ^ o.d ≤ 2 ^ 7 from Nat.pow_le_pow_right (by decide) d2'.2
        have p1 := Nat.pow_pos (n := o.d) (show 0 < 2 by decide)
        xr d3.1; rw [d3.2]
        x1; x1; x1
        rw [Nat.mod_eq_of_lt (show o.d < 64 by omega), Nat.one_mul, Nat.mod_eq_of_lt (show 2 ^ o.d < 18446744073709551616 by omega)]
        x1; x1
        xj h4
        · exact b (by rw [fine]; unfold Op.table; omega) _ ⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩ K
        · have tab : o.table P := ⟨by rw [ht]; rfl, by omega⟩
          have g := g (fine.mpr ⟨d2'.1, d2'.2, by omega, tab⟩)
          xj h5
          · exact g (o.val P (inner A s.m)) (fun _ _ _ => rfl) _ ⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩ (by rw [show o.k = 0 by rw [← g0']; exact h5, put_nil])
          · have mw : s.si * o.d ≤ 64 * 7 := by rw [si]; exact Nat.mul_le_mul (by omega) d2'.2
            have H : Flat W A P ops m0 s.m o w (o.k / (8 * w)) :=
              ⟨E, K, fits, hw, by rcases hw with rfl | rfl <;> omega, by omega, by omega, by rw [Nat.mul_comm]; omega⟩
            have g1 : Goes W Q A P ops.length k (put s.m (o.at A) o.k (vals P o w (tabOf A o m0))) := g _ fun _ j _ => by
              rw [vals, value_eq E tab code_lt]
              rcases kd with ⟨kd, rfl⟩ | ⟨kd, rfl⟩ <;> simp only [Op.val, kd]
            have val : ∀ c, c < 128 → A.rank + o.p + c < A.rank + 320 → s.m (A.rank + o.p + c) = tabOf A o m0 c := fun c _ h =>
              E.byte K (ro (A.rank + o.p + c) 1 (by omega) (by omega)) (j := 0) (by decide)
            /- What the state has to be when a loop begins. -/
            have mk : ∀ u : St, Fixed A P ops.length k u → u.ax = s.ax → u.cx = s.cx + s.r12 → u.g 0 = s.g 0 → u.si = s.si → u.di = 0 → u.r10 = s.si * o.d → u.m = s.m → (∀ j, u.v 9 j = BitVec.ofNat 8 (2 ^ o.d - 1)) → Table o.d (tabOf A o m0) u.v →
                Vt A P ops.length k s.m o w (vals P o w (tabOf A o m0)) (tabOf A o m0) 0 0 u := fun u F e1 e2 e3 e4 e5 e6 e7 e9 T =>
              ⟨F, by omega, by rw [Nat.zero_mul]; omega, by omega, by omega, by omega, e5, rfl, by omega, by rw [e6, si], T, e9, ⟨fun j _ h => by omega, fun i _ => by rw [e7]⟩⟩
            x1; x1; x1; x1
            rw [Nat.mod_eq_of_lt (show o.d < 64 by omega), Nat.one_mul, Nat.mod_eq_of_lt (show 2 ^ o.d < 18446744073709551616 by omega)]
            x1
            xo trivial
            xo (Or.inr (Or.inr (ro (A.rank + o.p) 64 (by omega) (by omega))))
            have t9 : ∀ j, byteOf (2 ^ o.d - 1) (j % 1) = BitVec.ofNat 8 (2 ^ o.d - 1) := fun j => by simp [byteOf, Nat.mod_one]
            have v2 : ∀ j, j < 16 → s.m (A.rank + o.p + j) = tabOf A o m0 j := fun j hj => val _ (by omega) (by omega)
            have v3 : ∀ j, j < 16 → s.m (A.rank + o.p + 16 + j) = tabOf A o m0 (16 + j) := fun j hj => by rw [Nat.add_assoc _ 16]; exact val _ (by omega) (by omega)
            have v4 : ∀ j, j < 16 → s.m (A.rank + o.p + 16 + 16 + j) = tabOf A o m0 (32 + j) := fun j hj => by rw [show A.rank + o.p + 16 + 16 + j = A.rank + o.p + (32 + j) by omega]; exact val _ (by omega) (by omega)
            have v5 : ∀ j, j < 16 → s.m (A.rank + o.p + 16 + 16 + 16 + j) = tabOf A o m0 (48 + j) := fun j hj => by rw [show A.rank + o.p + 16 + 16 + 16 + j = A.rank + o.p + (48 + j) by omega]; exact val _ (by omega) (by omega)
            x1; xj c
            · exact vloop_ok H g1 (fun V g => body2 H c V g) _ rfl (mk _ ⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩ rfl rfl rfl rfl rfl rfl rfl t9 ⟨v2, v3, v4, v5, fun h => by omega⟩)
            · x1; xj c
              · exact vloop_ok H g1 (fun V g => body3 H c V g) _ rfl (mk _ ⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩ rfl rfl rfl rfl rfl rfl rfl t9 ⟨v2, v3, v4, v5, fun h => by omega⟩)
              · x1; xj c
                · exact vloop_ok H g1 (fun V g => body4 H c V g) _ rfl (mk _ ⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩ rfl rfl rfl rfl rfl rfl rfl t9 ⟨v2, v3, v4, v5, fun h => by omega⟩)
                · x1; xj c
                  · exact vloop_ok H g1 (fun V g => body5 H c V g) _ rfl (mk _ ⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩ rfl rfl rfl rfl rfl rfl rfl t9 ⟨v2, v3, v4, v5, fun h => by omega⟩)
                  · x1; xj c
                    · exact vloop_ok H g1 (fun V g => body6 H c V g) _ rfl (mk _ ⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩ rfl rfl rfl rfl rfl rfl rfl t9 ⟨v2, v3, v4, v5, fun h => by omega⟩)
                    · have d7 : o.d = 7 := by omega
                      have q7 : 2 ^ o.d = 128 := by rw [d7]
                      refine .jmp ?_
                      uc; x1
                      xo (Or.inr (Or.inr (ro (A.rank + o.p + 64) 64 (by omega) (by omega))))
                      x1
                      have w : ∀ a j, j < 16 → a ≤ 48 → s.m (A.rank + o.p + 64 + a + j) = tabOf A o m0 (64 + a + j) := fun a j hj ha => by
                        rw [show A.rank + o.p + 64 + a + j = A.rank + o.p + (64 + a + j) by omega]; exact val _ (by omega) (by omega)
                      refine .jmp (vloop_ok H g1 (fun V g => body7 H d7 V g) _ rfl (mk _ ⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩ rfl rfl rfl rfl rfl rfl rfl t9
                        ⟨v2, v3, v4, v5, fun _ => ⟨fun _ => ?_, fun j hj => w 0 j hj (by decide), fun j hj => w 16 j hj (by decide), fun j hj => w 32 j hj (by decide), fun j hj => w 48 j hj (by decide)⟩⟩))
                      rfl
theorem and_low {x n : Nat} : x &&& (2 ^ n - 1) = x % 2 ^ n := Nat.and_two_pow_sub_one_eq_mod x n
/-- Blocks of 64 lanes, and of 16. -/
theorem v512_ok (E : Env W A P ops m0) (K : Kept W m0 m) (hk : k < ops.length) (R : Rec m0 (A.ops + 32 * k) o) (fits : o.Fits P) (kd : o.kind = 3)
    (g : Did W Q A P ops.length k m o) (b : Fails W Q A P ops.length k m0 o) {s : St} (B : Begun A P ops.length k m o s) : Run code W Q (code .v512) s := by
  have ⟨F, ax, g0, cx, r11, r12, hm⟩ := B
  have a : s.g 0 &&& 511 = o.k % 512 := by rw [g0]; exact and_low (n := 9)
  uc; x1; x1; rw [a]
  xj h
  · refine b (fun f => ?_) _ ⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩ (by dsimp only; rw [hm]; exact K)
    have := f.2; rw [kd] at this; exact h this.1
  · exact .jmp (vert_ok (w := 64) E K hk R fits (.inl ⟨kd, rfl⟩) (by omega) g b ⟨⟨⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩, ax, g0, cx, r11, r12, hm⟩, rfl⟩)
theorem v128_ok (E : Env W A P ops m0) (K : Kept W m0 m) (hk : k < ops.length) (R : Rec m0 (A.ops + 32 * k) o) (fits : o.Fits P) (kd : o.kind = 4)
    (g : Did W Q A P ops.length k m o) (b : Fails W Q A P ops.length k m0 o) {s : St} (B : Begun A P ops.length k m o s) : Run code W Q (code .v128) s := by
  have ⟨F, ax, g0, cx, r11, r12, hm⟩ := B
  have a : s.g 0 &&& 127 = o.k % 128 := by rw [g0]; exact and_low (n := 7)
  uc; x1; x1; rw [a]
  xj h
  · refine b (fun f => ?_) _ ⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩ (by dsimp only; rw [hm]; exact K)
    have := f.2; rw [kd] at this; exact h this.1
  · exact .jmp (vert_ok (w := 16) E K hk R fits (.inr ⟨kd, rfl⟩) (by omega) g b ⟨⟨⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩, ax, g0, cx, r11, r12, hm⟩, rfl⟩)
end Minlz.Huffman.ARM64
