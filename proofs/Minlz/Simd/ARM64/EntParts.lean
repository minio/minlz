import Minlz.Simd.Ent
import Minlz.Simd.Cont
import Minlz.Simd.ARM64.Whole
/-! The NEON loops for SIMD blocks with a phrase book, and those for blocks whose dictionary's content is in a buffer of its own. These are the same loops: `rel` says
that there is a content, and the others are proved as if there were one of 0 bytes. They share with the other NEON loops the parts from the literals to the first 32
bytes of a match. -/
namespace Minlz.Simd.ARM64
open Minlz.Asm
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {N top bk dir cl ct B : Nat} {m0 : Nat → Byte} {Q : St → Prop} {rel f d : Bool} {c : Chunk} {F : Pos} {o : O} {r : St}

/-! ### The listings -/
/-- The literals of an operation with differences, and what is added to them, which can be in the content. -/
def opR (f : Bool) (o : O) : L := tokI o ++ (.i (.ld2 .x0 .x1 ⟨.cx, none, 0, 0, .x1⟩) :: (srcI true f ++
  [.i (.sub .r15 .r10 (.r .t1)), .i (.sub .t2 (.g 3) (.r .r15)), .i (.sub .t2 .t2 (.i 1)), .i (.cmp .q .t2 (.i 31)), .jcc .b (.dcross o), .i (.add .q .t2 .r15 (.r .f3)), .i (.cmp .q .r15 (.r (.g 3))),
    .i (.csel .b .q .r15 .t2 .r15), .i (.ld2 .x2 .x3 ⟨.r15, none, 0, 0, .x1⟩), .jmp (.dloaded o)]))
theorem ent_op_eq : ent rel f d (.op o) = .i (.cmp .q .r10 (.r (.g 4))) :: .jcc .a (.stop o) :: if rel && d then opR f o else opI true f d o := by cases rel <;> cases f <;> cases d <;> cases o <;> rfl
theorem ent_delta : HasDelta (ent rel f true) true f o := by
  constructor
  · intro _; cases rel <;> cases f <;> cases o <;> rfl
  all_goals intro h; subst h; cases rel <;> cases o <;> rfl
/-- To the match, with the offset in `r11`. In a loop with a content, what a match copies from can be there. -/
def endR (f : Bool) (o : O) : L := if f then endI true o else [.i (.subs .r15 .r10 (.r .r11)), .i (.ccmp .r15 .ax), .jcc .b (.clamp o), .jmp (.clamped o)]
theorem ent_litback : ent rel f d (.litback o) = addI ++ (.i (.cmp .q .r13 (.i 136)) :: .jcc .ae (.book o) :: (offI o ++ if rel then endR f o else endI f o)) := by cases rel <;> cases f <;> cases d <;> cases o <;> rfl
theorem ent_match : HasMatch (ent false f d) true f o := by
  constructor
  · intro h; subst h; constructor <;> cases d <;> cases o <;> rfl
  all_goals intro h; subst h; cases d <;> cases o <;> rfl
theorem ent_flat : HasFlat (ent rel true d) o := by constructor <;> cases rel <;> cases d <;> cases o <;> rfl
theorem noCst : Cst true f d W r := ⟨fun h => by (cases h), fun h => by (cases h)⟩

/-- The arguments that the loops read again. -/
structure Again (W : World) (A : Adrs) (N bk dir : Nat) (rel : Bool) (B : Nat) : Prop where
  lit : W.args 1 = A.lit
  n : W.args 7 = N
  st : W.args 9 = W.tlo
  book : W.args 10 = bk
  dir : W.args 11 = dir
  /-- `dst`, or a content before it, does not begin in the first bytes of memory: the loops take 96 from addresses in it. -/
  lo : 96 ≤ B
  /-- The buffer on the stack. -/
  buf : rel = true → W.glob 2 = W.xlo
/-- What the loops keep in registers: the end less 96, and for the content the distance from the output to it, and where `dst` begins. -/
structure Hold (W : World) (top : Nat) (rel : Bool) (ct B : Nat) (r : St) : Prop where
  g4 : r.g 4 + 96 = B + top
  rel : rel = true → r.f3 = (ct + 18446744073709551616 - B) % 18446744073709551616 ∧ r.g 3 = W.lo
theorem Hold.to {r' : St} (h : Hold W top rel ct B r) (h3 : r'.f3 = r.f3) (hg : r'.g = r.g) : Hold W top rel ct B r' := ⟨by rw [hg]; exact h.g4, fun x => by rw [h3, hg]; exact h.rel x⟩

/-! ### Literals -/
section
variable {t : Nat} {p : Pos} {m G : Nat → Byte}
theorem ent_litloop {n Z : Nat} (E : Env W A N F) (H : A.Has m0 c) (ks : Still W m0 m) (far : ∀ j, 32 ≤ j → G (B + p.len + j) = c.lits (p.lit + j)) (hB : W.lo ≤ B + p.len) (h1 : p.lit + Z ≤ F.lit + 64)
    (h2 : B + p.len + Z ≤ W.hi) (g : ∀ u, Long W B G A r p t n Z m u → Run (ent rel f d) W Q (ent rel f d (.litback o)) u) :
    ∀ (x q : Nat) (s : St), s.t1 = x → 0 < x → Long W B G A r p t n q m s → q + 32 * x = Z → s.r15 = A.lit + p.lit + q → s.t2 = B + p.len + q →
      Run (ent rel f d) W Q (ent rel f d (.litloop o)) s := by
  intro x
  induction x with
  | zero => intro _ _ _ h; omega
  | succ x ih =>
  intro q s ht1 _ L hx h15 h16
  obtain ⟨⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩, r13, r14, hP, h32⟩ := L
  have r10 : s.r10 = B + p.len := r10
  have top := E.top; have room := E.room
  have bl := E.bnd (E.lit (A.lit + F.lit) 64 (by omega) (by omega)) (by decide)
  uc
  lits32
  xs; xj h
  · exact ih (q + 32) _ (by dsimp only; omega) (by omega) ⟨⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩, r13, r14, hP.to (by omega), by omega⟩ (by omega) (by dsimp only; omega) (by dsimp only; omega)
  · exact .jmp (g _ ⟨⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩, r13, r14, hP.to (by omega), by omega⟩)

/-- Many literals: the loop stops before the operation if they end too close to `top`. -/
theorem ent_litlong (E : Env W A N F) (H : A.Has m0 c) (hr : Hold W top rel ct B r) (ks : Still W m0 m) (far : ∀ j, 32 ≤ j → G (B + p.len + j) = c.lits (p.lit + j)) (hB : W.lo ≤ B + p.len)
    (h1 : p.lit + (33 + (c.esc p.esc).toNat) ≤ F.lit) (h2 : B + p.len ≤ W.hi) (h3 : p.esc < F.esc)
    (fit : p.len + (c.esc p.esc).toNat + 97 ≤ top → B + p.len + ((c.esc p.esc).toNat + 64) ≤ W.hi)
    (gd : top < p.len + (c.esc p.esc).toNat + 97 → ∀ u : St, Regs (W.at B) A r p u → Ag m u.m G (B + p.len) W.hi (B + p.len) → Run (ent rel f d) W Q (ent rel f d (.stop o)) u)
    (g : p.len + (c.esc p.esc).toNat + 97 ≤ top → ∀ u, Long W B G A r p t (33 + (c.esc p.esc).toNat) (33 + (c.esc p.esc).toNat) m u → Run (ent rel f d) W Q (ent rel f d (.litback o)) u)
    (s : St) (R : Regs (W.at B) A r p s) (r13 : s.r13 = t)
    (hP : Ag m s.m G (B + p.len) W.hi (B + p.len + 32)) : Run (ent rel f d) W Q (ent rel f d (.litlong o)) s := by
  obtain ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R
  have r10 : s.r10 = B + p.len := r10
  have etop := E.top; have room := E.room
  have bl := E.bnd (E.lit (A.lit + F.lit) 64 (by omega) (by omega)) (by decide)
  have ge := E.esc (A.esc + p.esc) 1 (by omega) (by omega)
  have be := E.bnd ge (by decide)
  have b1 := (c.esc p.esc).isLt
  have g4' : s.g 4 + 96 = B + top := by rw [hg]; exact hr.g4
  uc
  xr (by rw [di]; exact ge)
  rw [show le s.m s.di 1 = (c.esc p.esc).toNat by rw [di, (ks.ag E hP hB (Nat.le_refl _)).le ge, le_one, H.esc]]
  generalize (c.esc p.esc).toNat = b at *
  xs
  xj h
  · exact gd (by omega) _ ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ (hP.to (by omega))
  · have ht : p.len + b + 97 ≤ top := by omega
    have ft := fit ht
    xs
    refine .jmp (ent_litloop (n := 33 + b) (Z := 32 + 32 * ((b + 32) / 32)) E H ks far hB (by omega) (by omega) (fun u L => g ht u ⟨L.R, L.r13, L.r14, L.P.to (by omega), by omega⟩)
      ((b + 32) / 32) 32 _ (by om) (by omega)
      ⟨⟨ax, cx, si, by dsimp only; omega, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩, r13, by dsimp only; omega, hP, by omega⟩ (by omega) ?_ ?_) <;> dsimp only <;> omega
end
end Minlz.Simd.ARM64
