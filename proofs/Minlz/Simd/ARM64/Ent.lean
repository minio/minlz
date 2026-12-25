import Minlz.Simd.Ent
import Minlz.Simd.ARM64.Whole
/-! The NEON loops for SIMD blocks with a phrase book. They share with the other NEON loops the parts from the literals to the first 32 bytes of a match. -/
namespace Minlz.Simd.ARM64
open Minlz.Asm
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {N top bk dir : Nat} {m0 : Nat → Byte} {Q : St → Prop} {f d : Bool} {b : Ent.Book} {c : Chunk} {p0 : Pos} {F : Pos} {o : O} {r : St} {κ : Lab → L} {c' : L}

theorem ent_op_eq : ent f d (.op o) = .i (.cmp .q .r10 (.r (.g 4))) :: .jcc .a (.stop o) :: opI true f d o := by cases f <;> cases d <;> cases o <;> rfl
theorem ent_delta : HasDelta (ent f true) true f o := by
  constructor
  · intro _; cases f <;> cases o <;> rfl
  all_goals intro h; subst h; cases o <;> rfl
theorem ent_litback : ent f d (.litback o) = addI ++ (.i (.cmp .q .r13 (.i 136)) :: .jcc .ae (.book o) :: (offI o ++ endI f o)) := by cases f <;> cases d <;> cases o <;> rfl
theorem ent_match : HasMatch (ent f d) true f o := by
  constructor
  · intro h; subst h; constructor <;> cases d <;> cases o <;> rfl
  all_goals intro h; subst h; cases d <;> cases o <;> rfl
theorem noCst : Cst true f d W r := ⟨fun h => by (cases h), fun h => by (cases h)⟩

/-- The arguments that the loops read again. -/
structure Again (W : World) (A : Adrs) (N bk dir : Nat) : Prop where
  lit : W.args 1 = A.lit
  n : W.args 7 = N
  st : W.args 9 = W.tlo
  book : W.args 10 = bk
  dir : W.args 11 = dir
  /-- `dst` is not in the first bytes of memory: the loops take 96 from addresses in it. -/
  lo : 96 ≤ W.lo

/-! ### Literals -/
theorem ent_litloop {t n Z : Nat} {p : Pos} {m : Nat → Byte} (E : Env W A N F) (H : A.Has m0 c) (k1 : Kept W m0 m) (h1 : p.lit + Z ≤ F.lit + 64) (h2 : W.lo + p.len + Z ≤ W.hi)
    (g : ∀ u, Long W A r c p t n Z m u → Run (ent f d) W Q (ent f d (.litback o)) u) :
    ∀ (x q : Nat) (s : St), s.t1 = x → 0 < x → Long W A r c p t n q m s → q + 32 * x = Z → s.r15 = A.lit + p.lit + q → s.t2 = W.lo + p.len + q →
      Run (ent f d) W Q (ent f d (.litloop o)) s := by
  intro x
  induction x with
  | zero => intro _ _ _ h; omega
  | succ x ih =>
  intro q s ht1 _ L hx h15 h16
  obtain ⟨⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩, r13, r14, hP, h32⟩ := L
  have top := E.top; have room := E.room
  have bl := E.bnd (E.lit (A.lit + F.lit) 64 (by omega) (by omega)) (by decide)
  uc
  lits32
  xs; xj h
  · exact ih (q + 32) _ (by dsimp only; omega) (by omega) ⟨⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩, r13, r14, hP.to (by omega), by omega⟩ (by omega) (by dsimp only; omega) (by dsimp only; omega)
  · exact .jmp (g _ ⟨⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩, r13, r14, hP.to (by omega), by omega⟩)

/-- Many literals: the loop stops before the operation if they end too close to `top`. -/
theorem ent_litlong {t : Nat} {p : Pos} {m : Nat → Byte} (E : Env W A N F) (H : A.Has m0 c) (g4 : r.g 4 + 96 = W.lo + top) (k1 : Kept W m0 m)
    (h1 : p.lit + (33 + (c.esc p.esc).toNat) ≤ F.lit) (h2 : W.lo + p.len ≤ W.hi) (h3 : p.esc < F.esc)
    (fit : p.len + (c.esc p.esc).toNat + 97 ≤ top → W.lo + p.len + ((c.esc p.esc).toNat + 64) ≤ W.hi)
    (gd : ∀ u : St, Regs W A r p u → Ag m u.m (lit W c p m) (W.lo + p.len) W.hi (W.lo + p.len) → Run (ent f d) W Q (ent f d (.stop o)) u)
    (g : p.len + (c.esc p.esc).toNat + 97 ≤ top → ∀ u, Long W A r c p t (33 + (c.esc p.esc).toNat) (33 + (c.esc p.esc).toNat) m u → Run (ent f d) W Q (ent f d (.litback o)) u)
    (s : St) (R : Regs W A r p s) (r13 : s.r13 = t)
    (hP : Ag m s.m (lit W c p m) (W.lo + p.len) W.hi (W.lo + p.len + 32)) : Run (ent f d) W Q (ent f d (.litlong o)) s := by
  obtain ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R
  have etop := E.top; have room := E.room
  have bl := E.bnd (E.lit (A.lit + F.lit) 64 (by omega) (by omega)) (by decide)
  have ge := E.esc (A.esc + p.esc) 1 (by omega) (by omega)
  have be := E.bnd ge (by decide)
  have b1 := (c.esc p.esc).isLt
  have g4' : s.g 4 + 96 = W.lo + top := by rw [hg]; exact g4
  uc
  xr (by rw [di]; exact ge)
  rw [show le s.m s.di 1 = (c.esc p.esc).toNat by rw [di, E.le (k1.trans (hP.kept (by omega) (Nat.le_refl _))) ge, le_one, H.esc]]
  generalize (c.esc p.esc).toNat = b at *
  xs
  xj h
  · exact gd _ ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ (hP.to (by omega))
  · have ht : p.len + b + 97 ≤ top := by omega
    have ft := fit ht
    xs
    refine .jmp (ent_litloop (n := 33 + b) (Z := 32 + 32 * ((b + 32) / 32)) E H k1 (by omega) (by omega) (fun u L => g ht u ⟨L.R, L.r13, L.r14, L.P.to (by omega), by omega⟩)
      ((b + 32) / 32) 32 _ (by om) (by omega)
      ⟨⟨ax, cx, si, by dsimp only; omega, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩, r13, by dsimp only; omega, hP, by omega⟩ (by omega) ?_ ?_) <;> dsimp only <;> omega

/-! ### Matches -/
/-- The last 32 bytes, and how long the match was. -/
theorem ent_longlast {r' n q : Nat} {p : Pos} {mb : Nat → Byte} (E : Env W A N F) (h2 : W.lo + p.len + n ≤ W.hi) (hr : 0 < r' ∧ r' ≤ p.len) (h32 : 32 ≤ n) (hn : n ≤ q + 32) (n64 : n < 65536)
    (g : ∀ u, Mid W A r p r' n n (32 ≤ r') mb u → Run (ent f d) W Q (ent f d (.next o)) u)
    (s : St) (R : Regs W A r p s) (ht2 : s.t2 = n) (h15 : s.r15 = W.lo + p.len - r') (hP : Agb (32 ≤ r') mb s.m (spec mb (W.lo + p.len) r') (W.lo + p.len) W.hi (W.lo + p.len + q)) :
    Run (ent f d) W Q (ent f d (.longlast o)) s := by
  obtain ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R
  have etop := E.top
  generalize r' = r at *
  uc
  iterate 5 x1
  cut32
  x1
  exact .jmp (g _ ⟨⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩, by dsimp only; omega, hP.to (by omega)⟩)

theorem ent_longloop {r' n : Nat} {p : Pos} {mb : Nat → Byte} (E : Env W A N F) (h2 : W.lo + p.len + n ≤ W.hi) (hr : 0 < r' ∧ r' ≤ p.len) (n64 : n < 65536)
    (g : ∀ u, Mid W A r p r' n n (32 ≤ r') mb u → Run (ent f d) W Q (ent f d (.next o)) u) :
    ∀ (x q : Nat) (s : St), n ≤ q + x → 32 ≤ q → q ≤ n → Regs W A r p s → s.t2 = n → s.r14 = q → s.r15 = W.lo + p.len - r' →
      Agb (32 ≤ r') mb s.m (spec mb (W.lo + p.len) r') (W.lo + p.len) W.hi (W.lo + p.len + q) → Run (ent f d) W Q (ent f d (.longloop o)) s := by
  intro x
  induction x using Nat.strongRecOn with
  | _ x ih =>
  intro q s hx h32 hq R ht2 h14 h15 hP
  have ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R
  have etop := E.top
  uc
  x1; x1; xj h
  · exact ent_longlast (q := q) E h2 hr (by omega) (by omega) n64 g _ ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ ht2 h15 hP
  · have ih := ih (x - 32) (by omega) (q + 32)
    clear g
    generalize r' = r at *
    iterate 4 x1
    cut32
    x1
    exact .jmp (ih _ (by omega) (by omega) (by omega) ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ ht2 (by dsimp only; omega) h15 (hP.to (by omega)))

/-- The rest of a long match: the loop stops and reports an error if it ends after `top`. -/
theorem ent_longok {r' : Nat} {p : Pos} {mb : Nat → Byte} (E : Env W A N F) (H : A.Has m0 c) (I : Again W A N bk dir) (g4 : r.g 4 + 96 = W.lo + top) (h3 : p.esc < F.esc)
    (fit : p.len + (33 + (c.esc p.esc).toNat) ≤ top → W.lo + p.len + (33 + (c.esc p.esc).toNat) ≤ W.hi) (h2 : W.lo + p.len + 32 ≤ W.hi)
    (k1 : Kept W m0 mb) (hr : 0 < r' ∧ r' ≤ p.len)
    (gd : top < p.len + (33 + (c.esc p.esc).toNat) → ∀ u : St, Regs W A r { p with esc := p.esc + 1 } u → Kept W mb u.m → bad W u.m = 1 → Run (ent f d) W Q (ent f d .done) u)
    (g : p.len + (33 + (c.esc p.esc).toNat) ≤ top → ∀ u, Mid W A r { p with esc := p.esc + 1 } r' (33 + (c.esc p.esc).toNat) (33 + (c.esc p.esc).toNat) (32 ≤ r') mb u → Run (ent f d) W Q (ent f d (.next o)) u)
    (s : St) (R : Regs W A r p s) (h15 : s.r15 = W.lo + p.len - r')
    (hP : Agb (32 ≤ r') mb s.m (spec mb (W.lo + p.len) r') (W.lo + p.len) W.hi (W.lo + p.len + 32)) : Run (ent f d) W Q (ent f d (longl f o)) s := by
  obtain ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R
  have etop := E.top; have room := E.room; have st := E.st; have lo := I.lo
  have ge := E.esc (A.esc + p.esc) 1 (by omega) (by omega)
  have be := E.bnd ge (by decide)
  have b1 := (c.esc p.esc).isLt
  have g4' : s.g 4 + 96 = W.lo + top := by rw [hg]; exact g4
  have kb := hP.1.kept (W := W) (by omega) (Nat.le_refl _)
  rw [show ent f d (longl f o) = ent false false (.longok o) by cases f <;> cases d <;> rfl]
  uc
  xr (by rw [di]; exact ge)
  rw [show le s.m s.di 1 = (c.esc p.esc).toNat by rw [di, E.le (k1.trans kb) ge, le_one, H.esc]]
  generalize (c.esc p.esc).toNat = b at *
  xs
  xj h
  · rw [show ent f d .past = ent false false .past from rfl]
    uc
    x1; x1
    rw [I.st]
    x1
    refine .jmp (gd (by omega) _ ⟨ax, cx, si, by dsimp only; omega, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ (kb.trans fun a _ y => ?_) le_put)
    simp only [put]; rw [ite_eq_right (by omega)]
  · have ht : p.len + (33 + b) ≤ top := by omega
    have ft := fit ht
    xs
    exact .jmp (ent_longloop (p := { p with esc := p.esc + 1 }) (n := 33 + b) E (by dsimp only; omega) hr (by omega) (g ht) (33 + b) 32 _ (by omega) (by omega) (by omega)
      ⟨ax, cx, si, by dsimp only; omega, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ (by dsimp only; omega) rfl h15 hP)

/-! ### Entries -/
/-- The number of an entry: `r15` is how many bits it has, and `t2` a mask of them. -/
def numI (o : O) : L := match o with
  | .e _ => [.i (.shr .q .t1 .r12 3), .i (.ld 8 .t1 ⟨.si, some .t1, 0, 0, .x1⟩), .i (.low .q .r13 .r12 3), .i (.shrv .r9 .t1 .r13), .i (.and .q .t1 .r9 .t2), .i (.shrv .r9 .r9 .r15)]
  | .o _ => [.i (.and .q .t1 .r9 .t2)]
  | .t => [.i (.shr .q .f4 .f4 8), .i (.shr .q .t1 .r12 3), .i (.ld 8 .t1 ⟨.si, some .t1, 0, 0, .x1⟩), .i (.low .q .r13 .r12 3), .i (.shrv .t1 .t1 .r13), .i (.and .q .t1 .t1 .t2)]
theorem num_ok {p : Pos} {s : St} {n : Nat} (E : Env W A N F) (H : A.Has m0 c) (K : Kept W m0 s.m) (hb : p.bit ≤ F.bit) (si : s.si = A.raw) (r12 : s.r12 = p.bit) (hr : Rw c o p.bit s.r9)
    (r15 : s.r15 = n) (h2 : s.t2 = 2 ^ n - 1) (hn : n ≤ 20)
    (g : ∀ a e x y z cf l, a = bits c.raw p.bit n → y = o.sh s.f4 → Rw' c o (p.bit + n) x → Run κ W Q c' { s with t1 := a, t2 := 2 ^ n - 1, r15 := n, r13 := e, r9 := x, f4 := y, zf := z, cf := cf, lf := l }) :
    Run κ W Q (numI o ++ c') s := by
  have rr : W.ro (A.raw + p.bit / 8) 8 := E.raw _ _ (by omega) (by omega)
  have b2 := E.bnd rr (by decide)
  have vr := E.le K rr
  have v64 : le m0 (A.raw + p.bit / 8) 8 < W64 := le_lt ..
  have ea : s.si + s.r12 / 2 ^ 3 = A.raw + p.bit / 8 := by rw [si, r12]
  have em : s.r12 % 2 ^ 3 % 64 = p.bit % 8 := by omega
  have es : s = { s with t2 := 2 ^ n - 1, r15 := n } := by rw [← h2, ← r15]
  rw [es]
  cases o with
  | o i =>
    unfold numI; simp only [List.cons_append, List.nil_append]
    x1; rw [Nat.and_two_pow_sub_one_eq_mod]
    exact g _ s.r13 _ _ _ _ _ (hr i rfl n hn) rfl (fun i h => by cases h)
  | t =>
    unfold numI; simp only [List.cons_append, List.nil_append]
    x1; x1
    xr (by rw [ea]; exact rr)
    rw [ea, vr]
    iterate 3 x1
    rw [em, Nat.and_two_pow_sub_one_eq_mod]
    exact g _ _ _ _ _ _ _ (by rw [H.raw, bits_le _ _ _ _ (by omega)]) rfl (fun i h => by cases h)
  | e i =>
    unfold numI; simp only [List.cons_append, List.nil_append]
    x1
    xr (by rw [ea]; exact rr)
    rw [ea, vr]
    iterate 4 x1
    rw [em, Nat.and_two_pow_sub_one_eq_mod, show n % 64 = n by omega]
    exact g _ _ _ _ _ _ _ (by rw [H.raw, bits_le _ _ _ _ (by omega)]) rfl (fun i _ q hq => by rw [H.raw, bits_le' _ _ _ _ _ (by omega)])

theorem ent_book_eq : ent f d (.book o) = [.i (.bfx .r15 .r13 2 6), .i (.sub .r15 .r15 (.i 34)), .i (.mov .q .t2 (.i 1)), .i (.shlv .t2 .t2 .r15), .i (.sub .t2 .t2 (.i 1))] ++ (numI o ++
    [.i (.add .q .t1 .t1 (.r .t2)), .i (.add .q .r12 .r12 (.r .r15)), .i (.arg .t2 (.p 11)), .i (.ld 4 .t1 ⟨.t2, some .t1, 0, 0, .x4⟩), .i (.arg .t2 (.p 10)), .i (.low .q .r15 .t1 24),
      .i (.add .q .t2 .t2 (.r .r15)), .i (.ld2 .x2 .x3 ⟨.t2, none, 0, 0, .x1⟩), .i (.st2 ⟨.r10, none, 0, 0, .x1⟩ .x2 .x3), .i (.ld2 .x2 .x3 ⟨.t2, none, 32, 0, .x1⟩),
      .i (.st2 ⟨.r10, none, 32, 0, .x1⟩ .x2 .x3), .i (.addr .r10 .r10 .t1 24), .jmp (.nxt o)]) := by cases f <;> cases d <;> cases o <;> rfl
/-- An entry of the phrase book, after the literals. It copies 64 bytes. -/
theorem ent_book {t : Nat} {p : Pos} {m : Nat → Byte} (E : Env W A N F) (H : A.Has m0 c) (lib : Ent.Lib W m0 b bk dir) (I : Again W A N bk dir) (t199 : t ≤ 199) (t136 : ¬ t < 136) {v : St}
    (K1 : Kept W m0 v.m) (lb : p.bit + Ent.numBits t ≤ F.bit) (D : p.len + (litLen c t p).1 + 64 ≤ W.hi - W.lo) (L1 : Litd W c p (litLen c t p).1 m v.m) (B1 : bad W v.m = bad W m)
    (hr : Rw c o p.bit v.r9) (R1 : Regs W A r (litd c t p) v) (r13 : v.r13 = t)
    (g : ∀ r' u, Fix o r r' → Rw' c o (Ent.adv b c t p).bit r'.r9 → Regs W A r' (Ent.adv b c t p) u → Kept W m0 u.m → Ent.Opd W b c t p m u.m → (Ent.adv b c t p).len ≤ W.hi - W.lo →
      Run (ent f d) W Q (ent f d (.nxt o)) u) : Run (ent f d) W Q (ent f d (.book o)) v := by
  have etop := E.top; have room := E.room; have st := E.st; have ap := E.apart
  obtain ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R1
  have nl := Ent.num_lt (c := c) (p := p) t199
  obtain ⟨a1, a2⟩ := lib.len _ nl
  have ad : Ent.adv b c t p = { litd c t p with bit := p.bit + Ent.numBits t, last := p.last, len := p.len + (litLen c t p).1 + (b (Ent.num c t p)).length } := by
    rw [Ent.adv, ite_eq_right t136]
  have nb : Ent.numBits t ≤ 15 := by unfold Ent.numBits; omega
  have rp := lib.ptr _ nl; have re := fun a w => lib.ro _ a w nl
  have b2 := E.bnd rp (by decide); have b3 := E.sep _ _ (re _ 64 (Nat.le_refl _) (Nat.le_refl _)) (by decide)
  have b5 := E.bnd (E.raw (A.raw + F.bit / 8) 1 (by omega) (by omega)) (by decide)
  have hn : Ent.num c t p = 2 ^ Ent.numBits t - 1 + bits c.raw p.bit (Ent.numBits t) := rfl
  have p1 := Nat.pow_pos (n := Ent.numBits t) (show 0 < 2 by decide)
  have p2 : 2 ^ Ent.numBits t ≤ 32768 := show 2 ^ Ent.numBits t ≤ 2 ^ 15 from Nat.pow_le_pow_right (by decide) nb
  have l64 := bits_lt c.raw p.bit (Ent.numBits t)
  have byt := fun j => lib.byte _ j nl
  have e12 : v.r12 = p.bit := r12
  have e10 : v.r10 = W.lo + (p.len + (litLen c t p).1) := r10
  have en : v.r13 / 2 ^ 2 % 2 ^ 6 - 34 = Ent.numBits t := by rw [r13]; unfold Ent.numBits; omega
  have en' : 34 ≤ v.r13 / 2 ^ 2 % 2 ^ 6 := by omega
  have new := Ent.Opd.entry (b := b) (m2 := put (put v.m (W.lo + (p.len + (litLen c t p).1)) 32 fun j => m0 (bk + le m0 (dir + 4 * Ent.num c t p) 4 % 16777216 + j))
      (W.lo + (p.len + (litLen c t p).1) + 32) 32 fun j => m0 (bk + le m0 (dir + 4 * Ent.num c t p) 4 % 16777216 + (32 + j))) t136 L1 B1
    (le_congr fun j hj => by simp only [put]; rw [ite_eq_right (by omega), ite_eq_right (by omega)])
    (fun i hi => by simp only [put]; rw [ite_eq_right (by omega), ite_eq_right (by omega)])
    (fun j hj => by
      rw [← byt j hj]; simp only [put]
      by_cases h : j < 32
      · rw [ite_eq_right (by omega), ite_eq_left (by omega)]; congr 2; omega
      · rw [ite_eq_left (by omega)]; congr 2; omega)
  rw [ent_book_eq]
  simp only [List.cons_append, List.nil_append]
  x1; x1
  rw [en]
  generalize hnb : Ent.numBits t = n at *
  x1; x1
  rw [show n % 64 = n by omega, Nat.one_mul]
  x1
  refine num_ok (p := p) (n := n) E H K1 (by omega) si e12 hr rfl rfl (by omega) fun a e x y z cf l ha hy hx => ?_
  dsimp only at hy ⊢
  rw [← ha] at hn l64
  generalize hp2 : 2 ^ n = y2 at *
  generalize he : Ent.num c t p = e' at *
  x1; x1; x1
  rw [I.dir]
  xr (by rw [show dir + (a + (y2 - 1)) * 4 = dir + 4 * e' by omega]; exact rp)
  rw [show dir + (a + (y2 - 1)) * 4 = dir + 4 * e' by omega, E.le K1 rp]
  have q32 := le_lt m0 (dir + 4 * e') 4
  generalize le m0 (dir + 4 * e') 4 = q at *
  x1
  rw [I.book]
  x1; x1
  xr (re _ _ (by omega) (by omega))
  x1
  xr (re _ _ (by omega) (by omega))
  x1; x1
  refine .jmp (g { r with r9 := x, f4 := y } _ ⟨rfl, rfl, rfl, rfl, rfl, by rw [hy, f4], rfl, rfl⟩ (by rw [ad]; exact hx)
    (by rw [ad]; exact ⟨ax, cx, si, di, by dsimp only; omega, r11, by dsimp only; omega, f2, f3, dx, bx, r8, rfl, f0, f1, rfl, hg⟩) ?_ ?_ (by rw [ad]; dsimp only; omega))
  all_goals
    dsimp only
    have em : (put (put v.m v.r10 32 fun j => if j < 16 then v.m (bk + q % 2 ^ 24 + j) else v.m (bk + q % 2 ^ 24 + 16 + (j - 16))) (v.r10 + 32) 32 fun j =>
        if j < 16 then put v.m v.r10 32 (fun j => if j < 16 then v.m (bk + q % 2 ^ 24 + j) else v.m (bk + q % 2 ^ 24 + 16 + (j - 16))) (bk + q % 2 ^ 24 + 32 + j)
        else put v.m v.r10 32 (fun j => if j < 16 then v.m (bk + q % 2 ^ 24 + j) else v.m (bk + q % 2 ^ 24 + 16 + (j - 16))) (bk + q % 2 ^ 24 + 32 + 16 + (j - 16))) =
        put (put v.m (W.lo + (p.len + (litLen c t p).1)) 32 fun j => m0 (bk + q % 16777216 + j)) (W.lo + (p.len + (litLen c t p).1) + 32) 32 fun j => m0 (bk + q % 16777216 + (32 + j)) := by
      rw [e10]
      simp only [ld2_eq]
      funext i; simp only [put]
      split
      · rw [ite_eq_right (by omega), Nat.add_assoc]
        exact K1 _ (by omega) (by omega)
      · split
        · exact K1 _ (by omega) (by omega)
        · rfl
    first | rw [em] | erw [em]
  · refine K1.trans fun a x y => ?_
    simp only [put]; rw [ite_eq_right (by omega), ite_eq_right (by omega)]
  · exact new
end Minlz.Simd.ARM64
