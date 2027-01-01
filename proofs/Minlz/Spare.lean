import Lean.Elab.Tactic.Basic
import Minlz.Embed
import Minlz.Omega
/-! What a routine never writes stays as it was. That needs no proof for each routine: a look at its instructions is enough. -/
namespace Minlz.Asm

/-- The registers for numbers that an instruction writes. -/
def Z.out : Z → List R
  | .kget d _ | .low _ d _ | .popcnt d _ | .pdep d _ _ | .lda _ d _ _ _ | .negl d | .lds _ d _ | .subs d _ | .bsf d _ => [d]
  | _ => []
def N.out : N → List R
  | .low d _ | .getb d _ | .csinc _ d _ _ | .czero _ d _ | .madd d _ _ _ | .subsl d _ _ _ | .subsi d _ _ | .add0 _ d _ | .orsr d _ _ _ => [d]
  | .ldm _ b _ | .stm _ b _ | .ldr _ b _ | .str _ b _ | .ldd _ b _ | .ldh _ b _ | .st _ _ b _ => [b]
  | _ => []
def Y.out : Y → List R
  | .getq d _ | .ror d _ _ | .popc d _ | .bzl d _ _ | .andl d _ | .cmov _ d _ | .subs d _ | .addz d _ | .orz d _ | .andz d _ | .muli d _ _ | .shr d _
  | .getd d _ | .mask d _ | .hi d _ | .notl d | .xorl d _ | .addw d _ _ _ => [d]
  | _ => []
def I.out : I → List R
  | .mov _ d _ | .zero _ d | .lea _ d _ | .add _ d _ _ | .sub d _ _ | .subs d _ _ | .sub32 d _ _ | .subs32 d _ _ | .adds d _ _ _ | .mul d _ _ | .xor d _ _
  | .or d _ _ | .shl _ d _ _ | .shlb d _ | .sar d _ _ | .ctz d _ | .clz d _ | .rbit d _ | .inc _ d | .dec _ d | .shr _ d _ _ | .low _ d _ _ | .lows _ d _ _
  | .ext d _ _ | .csel _ _ d _ _ | .ld _ d _ | .ldlo _ d _ | .bfi _ d _ | .xorm d _ | .arg d _ | .saved d | .addm d _ | .neg d _ | .and _ d _ _ | .bic d _ _
  | .xori d _ _ | .orl d _ _ _ | .shrv d _ _ | .bzhi d _ _ | .bfx d _ _ _ | .addr d _ _ _ | .addrs d _ _ _ | .glob d _ | .movrx d _ | .orq d _ _ | .andi d _ _
  | .ori d _ _ | .bsr d _ | .shlv d _ _ | .setb _ d | .cset _ d | .subm d _ | .mask d _ | .movl _ _ d _ | .subr d _ _ _ | .argb d _ _ => [d]
  | .ldp _ d b _ => [d, b]
  | .ldxp _ b _ | .ld2p _ _ b _ | .st2p _ _ b _ => [b]
  | .avx o => o.out | .neon o => o.out | .avx2 o => o.out
  | _ => []

theorem get_fl (s : St) (z c l) (r : R) : (s.fl z c l).get r = s.get r := by cases r <;> rfl
theorem get_m (s : St) (m rt) (r : R) : ({ s with m := m, rt := rt } : St).get r = s.get r := by cases r <;> rfl
theorem get_zs (s : St) (z) (r : R) : ({ s with zs := z } : St).get r = s.get r := by cases r <;> rfl
/-- An instruction leaves all other registers alone. -/
theorem next_get (W : World) (s : St) (i : I) (r : R) (h : r ∉ i.out) : (next W s i).get r = s.get r := by
  cases i
  case avx o =>
    cases o <;> simp only [I.out, Z.out, List.mem_singleton, List.not_mem_nil, not_false_eq_true] at h <;>
      first
      | exact get_zs s _ r
      | exact get_m s _ s.rt r
      | (simp only [next, Z.next, get_fl, get_set] <;> first | rfl | exact ite_eq_right h)
  case neon o =>
    cases o <;> simp only [I.out, N.out, List.mem_singleton, List.not_mem_nil, not_false_eq_true] at h <;>
      first
      | exact get_setx s _ _ r
      | exact get_m s _ s.rt r
      | (simp only [next, N.next, get_fl, get_set, get_setx, get_ldm] <;> first | rfl | exact ite_eq_right h | exact (ite_eq_right h).trans (get_m s _ s.rt r))
  case avx2 o =>
    cases o <;> simp only [I.out, Y.out, List.mem_singleton, List.not_mem_nil, not_false_eq_true] at h <;>
      first
      | exact get_setx s _ _ r
      | exact get_m s _ s.rt r
      | exact get_zs s _ r
      | (simp only [next, Y.next, get_fl, get_set] <;> first | rfl | exact ite_eq_right h)
  case dec z d => simp only [I.out, List.mem_singleton] at h; cases z <;> simp only [next, get_fl, get_set] <;> exact ite_eq_right h
  case ldp w d b k =>
    simp only [I.out, List.mem_cons, List.not_mem_nil, or_false, not_or] at h
    simp only [next, get_set]; rw [ite_eq_right h.2, ite_eq_right h.1]
  case vzero => cases r <;> rfl
  all_goals
    simp only [I.out, List.mem_singleton, List.not_mem_nil, not_false_eq_true] at h
    first
    | exact get_setx s _ _ r
    | exact get_m s _ _ r
    | (simp only [next, get_fl, get_set, get_setx] <;> first | rfl | exact ite_eq_right h | exact (ite_eq_right h).trans (get_m s _ s.rt r))

/-- Whether a line writes none of the registers `p`. -/
def Ln.spares {L : Type} (p : R → Bool) : Ln L → Bool
  | .i j => j.out.all fun r => !p r
  | _ => true
theorem Run.spare {L : Type} {code : L → List (Ln L)} {W : World} {Q : St → Prop} {c : List (Ln L)} {s : St} (p : R → Bool) (hc : ∀ l, (code l).all (Ln.spares p) = true)
    (h : Run code W Q c s) (s0 : St) : c.all (Ln.spares p) = true → (∀ r, p r = true → s.get r = s0.get r) →
      Run code W (fun t => Q t ∧ ∀ r, p r = true → t.get r = s0.get r) c s := by
  induction h with
  | ret q => exact fun _ e => .ret ⟨q, e⟩
  | i o _ ih =>
    intro n e
    simp only [List.all_cons, Bool.and_eq_true] at n
    refine .i o (ih n.2 fun r hr => (next_get W _ _ r fun m => ?_).trans (e r hr))
    have := List.all_eq_true.mp n.1 r m
    simp [hr] at this
  | jmp _ ih => exact fun _ e => .jmp (ih (hc _) e)
  | taken o _ ih => exact fun _ e => .taken o (ih (hc _) e)
  | not o _ ih =>
    intro n e
    simp only [List.all_cons, Bool.and_eq_true] at n
    exact .not o (ih n.2 e)

/-- The slots of the stack. -/
def R.slot : R → Bool | .g _ => true | _ => false
/-- The slots are the same, by the names that the copy of a routine has for them. -/
abbrev Slots (ρ : R → R) (s u : St) : Prop := ∀ n, u.get (ρ (.g n)) = s.get (ρ (.g n))
/-- `Emb.call` for a routine that writes no slot. -/
theorem Emb.calls {S L : Type} {sub : S → List (Ln S)} {code : L → List (Ln L)} {f : S → L} {ρ : Ren} {x : S} (C : Emb sub code f ρ x)
    (hs : ∀ l, (sub l).all (Ln.spares R.slot) = true) {W : World} {P Q : St → Prop} (l : S) (hl : l ≠ x) (s : St)
    (h : Run sub W P (sub l) (s.ren ρ.to)) (k : ∀ u : St, P (u.ren ρ.to) → Slots ρ.to s u → Run code W Q (code (f x)) u) : Run code W Q (code (f l)) s :=
  C.call l hl s (h.spare R.slot hs (s.ren ρ.to) (hs l) fun _ _ => rfl) fun u ⟨p, e⟩ => k u p fun n => by simpa only [get_ren] using e (.g n) rfl
/-- By a look at each block. -/
macro "spares" : tactic => `(tactic| (intro l; cases l <;> rfl))
open Lean Elab Tactic in
/-- `rfl`, for two terms that only Lean's kernel compares, as `decide +kernel` does. The kernel computes with numbers at once, but only in terms without variables. -/
elab "kernel_rfl" : tactic => do
  let g ← getMainGoal
  let t ← instantiateMVars (← g.getType)
  if t.hasFVar || t.hasMVar then throwError "kernel_rfl: there are variables in{indentExpr t}"
  let some (_, x, _) := t.eq? | throwError "kernel_rfl: not an equation"
  g.assign (← Meta.mkEqRefl x)
/-- `Same`, for each register. -/
theorem Same.all {rs : List R} {s t : St} : Same rs s t ↔ ∀ r ∈ rs, t.get r = s.get r := by
  induction rs with
  | nil => simp [Same]
  | cons r rs ih => simp [Same, ih]
/-! Lists of registers as numbers with a bit for each, as Lean's kernel computes with numbers at once. -/
def R.ix : R → Nat
  | .ax => 0 | .bx => 1 | .cx => 2 | .dx => 3 | .si => 4 | .di => 5 | .r8 => 6 | .r9 => 7 | .r10 => 8 | .r11 => 9 | .r12 => 10 | .r13 => 11 | .r14 => 12 | .r15 => 13 | .bp => 14
  | .t1 => 15 | .t2 => 16 | .f0 => 17 | .f1 => 18 | .f2 => 19 | .f3 => 20 | .f4 => 21 | .g n => 22 + n.val
def R.of (n : Nat) : R :=
  if h : 22 ≤ n ∧ n < 48 then .g ⟨n - 22, by omega⟩ else [R.ax, .bx, .cx, .dx, .si, .di, .r8, .r9, .r10, .r11, .r12, .r13, .r14, .r15, .bp, .t1, .t2, .f0, .f1, .f2, .f3, .f4].getD n .ax
theorem R.of_ix (r : R) : R.of r.ix = r := by
  cases r with
  | g n => simp only [R.of, R.ix, show 22 ≤ 22 + n.val ∧ 22 + n.val < 48 by omega, and_self, dite_true, Nat.add_sub_cancel_left]
  | _ => rfl
theorem R.ix_inj {r q : R} (h : r.ix = q.ix) : r = q := by rw [← R.of_ix r, h, R.of_ix]
def R.mask : List R → Nat
  | [] => 0
  | r :: rs => 2 ^ r.ix ||| R.mask rs
theorem R.mask_bit {rs : List R} {r : R} : (R.mask rs).testBit r.ix = true ↔ r ∈ rs := by
  induction rs with
  | nil => simp [R.mask]
  | cons q rs ih =>
    rw [R.mask, Nat.testBit_or, Bool.or_eq_true, ih, Nat.testBit_two_pow, decide_eq_true_eq, List.mem_cons]
    exact or_congr ⟨fun h => (R.ix_inj h).symm, fun h => by rw [h]⟩ Iff.rfl
/-- Some of the registers that are the same. Only their names are looked at, which takes much less time than a `simp` with what each of them has. -/
theorem Same.sub {rs rs' : List R} {s t : St} (h : Same rs s t) (e : Nat.beq (R.mask rs' ||| R.mask rs) (R.mask rs) = true := by kernel_rfl) : Same rs' s t :=
  Same.all.mpr fun r hr => Same.all.mp h r (R.mask_bit.mp (by rw [← Nat.eq_of_beq_eq_true e, Nat.testBit_or, R.mask_bit.mpr hr, Bool.true_or]))
theorem Same.append {rs rs' : List R} {s t : St} (h : Same rs s t) (h' : Same rs' s t) : Same (rs ++ rs') s t :=
  Same.all.mpr fun r hr => (List.mem_append.mp hr).elim (Same.all.mp h r) (Same.all.mp h' r)
theorem Same.slots {ρ : R → R} {ns : List (Fin 26)} {s t : St} (h : ∀ n ∈ ns, t.get (ρ (.g n)) = s.get (ρ (.g n))) : Same (ns.map fun n => ρ (.g n)) s t :=
  Same.all.mpr fun r hr => by obtain ⟨n, hn, rfl⟩ := List.mem_map.mp hr; exact h n hn
/-- The result's slot is no register. -/
theorem Same.rt {keep : List R} {s t : St} {n : Nat} : Same keep s { t with rt := n } ↔ Same keep s t := by
  induction keep with
  | nil => exact Iff.rfl
  | cons r rs ih => exact and_congr (by rw [show ({ t with rt := n } : St).get r = t.get r from get_m t t.m n r]) ih
/-- The same registers, by the names that the copy of a routine has for them. -/
theorem Same.ren {ρ : R → R} {keep : List R} {s t : St} (h : Same keep (s.ren ρ) (t.ren ρ)) : Same (keep.map ρ) s t := by
  induction keep with
  | nil => trivial
  | cons r rs ih => exact ⟨by simpa only [get_ren] using h.1, ih h.2⟩
end Minlz.Asm
