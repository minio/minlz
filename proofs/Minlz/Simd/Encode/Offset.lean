import Minlz.Simd.Encode.Step
/-! An offset, as its symbol and raw bits: `Offs`. -/
namespace Minlz.Asm
-- Lean's own `omega`, which takes less time for the goals here.
attribute [-tactic] Minlz.Near.omega
/-- How many zeros there are above the highest one bit. -/
theorem tz_rev {k v : Nat} (h : v < 2 ^ k) (h0 : v ≠ 0) : tz k (rev k v) = k - 1 - Nat.log2 v := by
  induction k with
  | zero => omega
  | succ k ih =>
    rw [rev_snoc k v h, tz]
    have p : 0 < 2 ^ k := Nat.pow_pos (by decide)
    have q : 2 ^ (k + 1) = 2 ^ k * 2 := Nat.pow_succ ..
    by_cases c : v < 2 ^ k
    · rw [Nat.mod_eq_of_lt c, Nat.div_eq_of_lt c, ite_eq_right (by omega), show (2 * rev k v + 0) / 2 = rev k v by omega, ih c]
      have := (Nat.log2_lt h0).2 c; omega
    · have e : v / 2 ^ k = 1 := Nat.div_eq_of_lt_le (by omega) (by omega)
      rw [e, ite_eq_left (by omega), (Nat.log2_eq_iff h0).2 ⟨by omega, h⟩]; omega
theorem clz_log {v : Nat} (h : v < W64) (h0 : v ≠ 0) : clz v ^^^ 63 = Nat.log2 v := by
  have l : Nat.log2 v < 64 := (Nat.log2_lt h0).2 h
  rw [clz, shut_eq, tz_rev h h0]
  have : ∀ x : Fin 64, (64 - 1 - x.val) ^^^ 63 = x.val := by decide
  exact this ⟨_, l⟩
section
variable {Lab : Type} {code : Lab → List (Ln Lab)} {W : World} {Q : St → Prop} {c : List (Ln Lab)} {s : St}
theorem Run.shrv' {d n q : R} (k : Nat) (h : s.get q = k) (hk : k < 64) (g : Run code W Q c ((s.set d (s.get n / 2 ^ k)).fl none none)) : Run code W Q (.i (.shrv d n q) :: c) s :=
  .i trivial (by dsimp only [next]; rw [h, Nat.mod_eq_of_lt hk]; exact g)
theorem Run.shlv' {d n q : R} (k v : Nat) (h : s.get q = k) (hk : k < 64) (hv : s.get n * 2 ^ k = v) (hl : v < W64) (g : Run code W Q c ((s.set d v).fl none none)) :
    Run code W Q (.i (.shlv d n q) :: c) s :=
  .i trivial (by dsimp only [next]; rw [h, Nat.mod_eq_of_lt hk, hv, Nat.mod_eq_of_lt hl]; exact g)
end
end Minlz.Asm
namespace Minlz.SimdEnc.Offs
open Minlz.Asm
open Minlz.Simd (Streams rawBits rawBits_lt)
set_option maxHeartbeats 1000000
variable {a : Arch} {W : World} {P : St → Prop} {src : Bytes} {H : Nat → Byte} {w N B : Nat} {z : Streams}
@[reducible] def keep : List R := [.ax, .bx, .dx, .si, .di, .r8, .r9, .r10, .r14, .r15, .f0, .f1, .f2, .f3, .f4, .g 2, .g 4, .g 6, .g 12, .g 13, .g 14, .g 15, .g 19]
theorem and32 {x : Nat} (h : x < 64) : x &&& 32 = 32 * (x / 32) := by
  have : ∀ x : Fin 64, x.val &&& 32 = 32 * (x.val / 32) := by decide
  exact this ⟨x, h⟩
theorem run (v : Sh) (E : Env W src H w N) (s : St) (M : Mm W src H w N s.m B z) (G : Regs W z s) (o0 : 0 < s.r8) (o1 : s.r8 < 16777216)
    (b1 : z.nTok ≤ 32768 ∧ z.nLL ≤ 32768 ∧ z.nSym < 32768 ∧ z.nEsc ≤ 65536 ∧ W.xlo + z.nLits ≤ W.xhi) (b2 : z.nRaw ≤ 130000) (c1 : z.nacc < 32 ∧ z.acc < 2 ^ z.nacc)
    (k : ∀ t, Same keep s t → Mm W src H w N t.m B (z.offs s.r8) → Regs W (z.offs s.r8) t → P { t with rt := 0 }) : Run (code v a) W P (code v a .start) s := by
  have ⟨e1, e2, e3, e4, e5, e6, e7, e8, e9, e10, e11, e12, e13, e14, er, _⟩ := E
  obtain ⟨g1, g2, g3, g4, g5, g6, g7⟩ := G
  have or1 : s.r8 / 8 ||| 1 ≠ 0 := by intro e; simp at e
  have or2 : s.r8 / 8 ||| 1 < 2 ^ 21 := Nat.or_lt_two_pow (by omega) (by decide)
  simp only [Nat.reducePow] at or2
  have b20 := rawBits_lt o1
  have lz : clz (s.r8 / 8 ||| 1) ^^^ 63 = rawBits s.r8 := clz_log (by omega) or1
  have lg : Nat.log2 (s.r8 / 8 ||| 1) = rawBits s.r8 := rfl
  have F := M.offs E (a := s.g 0) (b := s.g 1) (o := s.r8) (y := s.r8 / 2 ^ rawBits s.r8 + rawBits s.r8 * 8) (x := z.acc + s.r8 % 2 ^ rawBits s.r8 * 2 ^ z.nacc)
    (by omega) (by unfold Free; omega) (by omega) (by omega) (by omega) rfl rfl (by omega)
  have done : ∀ t, Same keep s t → t.m = _ → t.g 0 = s.g 0 + 1 → t.g 1 = s.g 1 + 4 * ((z.nacc + rawBits s.r8) / 32) → t.g 3 = (z.nacc + rawBits s.r8) % 32 →
      t.g 5 = (z.acc + s.r8 % 2 ^ rawBits s.r8 * 2 ^ z.nacc) / 2 ^ (32 * ((z.nacc + rawBits s.r8) / 32)) → P { t with rt := 0 } := fun t h1 h2 h3 h4 h5 h6 =>
    k t h1 (by rw [h2]; exact F) (by
      simp only [Same, St.get, and_true] at h1
      exact ⟨by simp only [h1]; exact g1, by simp only [h1]; exact g2, by rw [h3, g3]; rfl, by rw [h4, g4, Nat.add_assoc]; rfl, by simp only [h1]; exact g5, h5, h6⟩)
  clear F k
  have dm := Nat.div_add_mod s.r8 (2 ^ rawBits s.r8)
  have ml := Nat.mod_lt s.r8 (Nat.pow_pos (n := rawBits s.r8) (show 2 > 0 by decide))
  have x51 : s.r8 % 2 ^ rawBits s.r8 * 2 ^ z.nacc < 2 ^ 51 := by
    refine Nat.lt_of_lt_of_le (Nat.mul_lt_mul_of_pos_right ml (Nat.pow_pos (by decide))) ?_
    rw [← Nat.pow_add]; exact Nat.pow_le_pow_right (by decide) (by omega)
  have a32 : 2 ^ z.nacc ≤ 2 ^ 31 := Nat.pow_le_pow_right (by decide) (by omega)
  simp only [Nat.reducePow] at x51 a32
  have orr : s.r8 % 2 ^ rawBits s.r8 * 2 ^ z.nacc ||| z.acc = z.acc + s.r8 % 2 ^ rawBits s.r8 * 2 ^ z.nacc := by
    rw [Nat.mul_comm, ← Nat.two_pow_add_eq_or_of_lt c1.2, Nat.add_comm]
  rw [Nat.mul_comm] at dm
  have a3 := and32 (x := z.nacc + rawBits s.r8) (by omega)
  generalize hx : s.r8 % 2 ^ rawBits s.r8 * 2 ^ z.nacc = x at *
  generalize hr : s.r8 % 2 ^ rawBits s.r8 = r at *
  generalize hq : s.r8 / 2 ^ rawBits s.r8 = q at *
  generalize hqb : q * 2 ^ rawBits s.r8 = qb at *
  generalize hb : rawBits s.r8 = b at *
  have q24 : q < 16777216 := by rw [← hq]; exact Nat.lt_of_le_of_lt (Nat.div_le_self _ _) o1
  cases a with
  | amd64 =>
    cases v <;>
    each_goal
      uc; y1; y1; y1; y1; rw [lg]
      y1; refine Run.shrv' b (by rfl) (by omega) ?_; dsimp only [St.set, St.get, St.fl]; (try gs); rw [hq]
      iterate 4 y1
      refine Run.shlv' b qb (by rfl) (by omega) (by exact hqb) (by omega) ?_; dsimp only [St.set, St.get, St.fl]; try gs
      iterate 5 y1
      refine Run.shlv' z.nacc x (by dsimp only [St.get]; gm) (by omega) (by dsimp only [St.get]; rw [show s.r8 - qb = r by omega]; exact hx) (by omega) ?_; dsimp only [St.set, St.get, St.fl]; try gs
      y1; rw [g7, orr]; y1; y1; y1; y1; rw [g6, a3]
      refine Run.shrv' (32 * ((z.nacc + b) / 32)) (by rfl) (by omega) ?_; dsimp only [St.set, St.get, St.fl]; try gs
      ys
      exact .jmp (.i trivial (.ret (done _ (by same) (by gm) (by gm) (by gm) (by gm) (by gm))))
  | arm64 =>
    cases v <;>
    each_goal
      uc; y1; y1; y1; y1; rw [lz]; y1; y1
      rw [ite_eq_left (by simp)]
      refine Run.shrv' b (by rfl) (by omega) ?_; dsimp only [St.set, St.get, St.fl]; (try gs); rw [hq]
      first
      | (iterate 3 y1
         refine Run.shlv' b qb (by rfl) (by omega) (by exact hqb) (by omega) ?_)
      | (iterate 6 y1
         refine Run.shlv' b qb (by rfl) (by omega) (by exact hqb) (by omega) ?_)
      dsimp only [St.set, St.get, St.fl]; try gs
      iterate 3 y1
      refine Run.shlv' z.nacc x (by dsimp only [St.get]; gm) (by omega) (by dsimp only [St.get]; rw [show s.r8 - qb = r by omega]; exact hx) (by omega) ?_; dsimp only [St.set, St.get, St.fl]; try gs
      (first | (y1; rw [g7, orr]) | (y1; y1; rw [g7, orr])); y1; y1; rw [g6, a3]
      refine Run.shrv' (32 * ((z.nacc + b) / 32)) (by rfl) (by omega) ?_; dsimp only [St.set, St.get, St.fl]; try gs
      ys
      exact .jmp (.i trivial (.ret (done _ (by same) (by gm) (by gm) (by gm) (by gm) (by gm))))
end Minlz.SimdEnc.Offs
