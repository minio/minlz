import Minlz.Rename
import Minlz.Tac
import Lean.Meta.Tactic.Simp.RegisterCommand
/-! Code that is a copy of other code, with its registers and labels renamed. avo writes out the same routine, such as the one for
literals, at every place that needs it, with the registers that are free there. Each routine is proved once, and `Run.embed` says
that what is proved of it holds of its copies. -/
/-- Which registers a copy of a routine has, for `rn` and `renamed`. -/
register_simp_attr rens
namespace Minlz.Asm

theorem get_set (s : St) (d r : R) (n : Nat) : (s.set d n).get r = if r = d then n else s.get r := by
  cases d <;> cases r <;> first | rfl | simp only [St.set, St.get, R.g.injEq]
theorem set_get {s : St} {d : R} : s.set d (s.get d) = s := by
  cases d <;> first | rfl | (simp only [St.set, St.get]; congr; funext m; split <;> first | rfl | (next h => rw [h]))
theorem get_setx (s : St) (d : X) (v) (r : R) : (s.setx d v).get r = s.get r := by cases d <;> cases r <;> rfl
theorem get_ldm (m : Nat → Byte) (r : R) (x : List X) : ∀ (s : St) (a : Nat), (s.ldm m x a).get r = s.get r := by
  induction x with
  | nil => intro s a; rfl
  | cons x l ih => intro s a; simp only [St.ldm, ih, get_setx]
theorem St.same {s t : St} (g : ∀ r, s.get r = t.get r) (x : ∀ r, s.getx r = t.getx r) (z : s.zf = t.zf) (c : s.cf = t.cf) (l : s.lf = t.lf) (m : s.m = t.m)
    (rt : s.rt = t.rt) (zs : s.zs = t.zs) : s = t := by
  have gg : s.g = t.g := funext fun n => g (.g n); have xv : s.v = t.v := funext fun n => x (.v n)
  cases s; cases t
  have g0 := g .ax; have g1 := g .bx; have g2 := g .cx; have g3 := g .dx; have g4 := g .si; have g5 := g .di; have g6 := g .r8
  have g7 := g .r9; have g8 := g .r10; have g9 := g .r11; have g10 := g .r12; have g11 := g .r13; have g12 := g .r14; have g13 := g .r15
  have g14 := g .bp; have g15 := g .t1; have g16 := g .t2; have g17 := g .f0; have g18 := g .f1; have g19 := g .f2; have g20 := g .f3
  have g21 := g .f4
  have x0 := x .x0; have x1 := x .x1; have x2 := x .x2; have x3 := x .x3; have x4 := x .x4; have x5 := x .x5
  dsimp only at *
  subst_vars; rfl

/-! ### Renaming -/
theorem Ren.inj (ρ : Ren) {a b : R} : ρ.to a = ρ.to b ↔ a = b :=
  ⟨fun h => by rw [← ρ.inv_to a, h, ρ.inv_to], fun h => by rw [h]⟩

/-- The state as the routine sees it. -/
@[reducible] def St.ren (ρ : R → R) (s : St) : St :=
  { s with
    ax := s.get (ρ .ax), bx := s.get (ρ .bx), cx := s.get (ρ .cx), dx := s.get (ρ .dx), si := s.get (ρ .si), di := s.get (ρ .di)
    r8 := s.get (ρ .r8), r9 := s.get (ρ .r9), r10 := s.get (ρ .r10), r11 := s.get (ρ .r11), r12 := s.get (ρ .r12), r13 := s.get (ρ .r13)
    r14 := s.get (ρ .r14), r15 := s.get (ρ .r15), bp := s.get (ρ .bp), t1 := s.get (ρ .t1), t2 := s.get (ρ .t2), f0 := s.get (ρ .f0)
    f1 := s.get (ρ .f1), f2 := s.get (ρ .f2), f3 := s.get (ρ .f3), f4 := s.get (ρ .f4), g := fun n => s.get (ρ (.g n)) }

theorem get_ren (ρ : R → R) (s : St) (r : R) : (s.ren ρ).get r = s.get (ρ r) := by cases r <;> rfl
theorem getx_ren (ρ : R → R) (s : St) (x : X) : (s.ren ρ).getx x = s.getx x := by cases x <;> rfl
theorem set_same (s : St) (d : R) (v : Nat) : (∀ x, (s.set d v).getx x = s.getx x) ∧ (s.set d v).zf = s.zf ∧ (s.set d v).cf = s.cf ∧
    (s.set d v).m = s.m ∧ (s.set d v).rt = s.rt ∧ (s.set d v).lf = s.lf := by
  cases d <;> exact ⟨fun x => by cases x <;> rfl, rfl, rfl, rfl, rfl, rfl⟩
theorem set_zs (s : St) (d : R) (v : Nat) : (s.set d v).zs = s.zs := by cases d <;> rfl
theorem setx_zs (s : St) (d : X) (v) : (s.setx d v).zs = s.zs := by cases d <;> rfl
theorem set_ren (ρ : Ren) (s : St) (d : R) (v : Nat) : (s.set (ρ.to d) v).ren ρ.to = (s.ren ρ.to).set d v := by
  obtain ⟨a1, a2, a3, a4, a5, a6⟩ := set_same s (ρ.to d) v
  obtain ⟨b1, b2, b3, b4, b5, b6⟩ := set_same (s.ren ρ.to) d v
  refine St.same (fun r => ?_) (fun x => ?_) (a2.trans b2.symm) (a3.trans b3.symm) (a6.trans b6.symm) (a4.trans b4.symm) (a5.trans b5.symm)
    ((set_zs s (ρ.to d) v).trans (set_zs (s.ren ρ.to) d v).symm)
  · rw [get_ren, get_set, get_set, get_ren]; simp only [ρ.inj]
  · exact ((show ((s.set (ρ.to d) v).ren ρ.to).getx x = (s.set (ρ.to d) v).getx x by cases x <;> rfl).trans (a1 x)).trans
      ((show s.getx x = (s.ren ρ.to).getx x by cases x <;> rfl).trans (b1 x).symm)
theorem fl_ren (ρ : R → R) (s : St) (z c l) : (s.fl z c l).ren ρ = (s.ren ρ).fl z c l := by
  refine St.same (fun r => ?_) (fun x => by cases x <;> rfl) rfl rfl rfl rfl rfl rfl
  have : ∀ (r : R), (s.fl z c l).get r = s.get r := fun r => by cases r <;> rfl
  rw [get_ren, this]
theorem setx_ren (ρ : R → R) (s : St) (d : X) (v) : (s.setx d v).ren ρ = (s.ren ρ).setx d v := by
  have : ∀ (r : R), (s.setx d v).get r = s.get r := fun r => by cases d <;> cases r <;> rfl
  refine St.same (fun r => ?_) (fun x => by cases d <;> cases x <;> rfl) (by cases d <;> rfl) (by cases d <;> rfl) (by cases d <;> rfl) (by cases d <;> rfl) (by cases d <;> rfl) (by cases d <;> rfl)
  rw [get_ren, this]; cases d <;> cases r <;> rfl
theorem src_ren (ρ : R → R) (s : St) (x : Src) : s.src (x.ren ρ) = (s.ren ρ).src x := by
  cases x with
  | r q => exact (get_ren ρ s q).symm
  | i => rfl
theorem ea_ren (ρ : R → R) (s : St) (a : Adr) : s.ea (a.ren ρ) = (s.ren ρ).ea a := by
  obtain ⟨b, x, d, n, k⟩ := a
  cases x <;> simp only [St.ea, St.idx, get_ren]
theorem m_ren (ρ : R → R) (s : St) (m rt) : { s with m := m, rt := rt }.ren ρ = { s.ren ρ with m := m, rt := rt } := by
  have : ∀ (r : R), ({ s with m := m, rt := rt } : St).get r = s.get r := fun r => by cases r <;> rfl
  refine St.same (fun r => ?_) (fun x => by cases x <;> rfl) rfl rfl rfl rfl rfl rfl
  rw [get_ren, this]
theorem zs_ren (ρ : R → R) (s : St) (z) : { s with zs := z }.ren ρ = { s.ren ρ with zs := z } := by
  have : ∀ (r : R), ({ s with zs := z } : St).get r = s.get r := fun r => by cases r <;> rfl
  refine St.same (fun r => ?_) (fun x => by cases x <;> rfl) rfl rfl rfl rfl rfl rfl
  rw [get_ren, this]

theorem holds_ren (ρ : R → R) (s : St) (c : Cond) : holds s (c.ren ρ) = holds (s.ren ρ) c := by
  cases c <;> simp only [holds, get_ren]
theorem ldm_ren (ρ : R → R) (m : Nat → Byte) (x : List X) : ∀ (s : St) (a : Nat), (s.ldm m x a).ren ρ = (s.ren ρ).ldm m x a := by
  induction x with
  | nil => intro s a; rfl
  | cons x l ih => intro s a; simp only [St.ldm, ih, setx_ren]
theorem next_ren (ρ : Ren) (W : World) (s : St) (i : I) : (next W s (i.ren ρ.to)).ren ρ.to = next W (s.ren ρ.to) i := by
  have m := fun v => m_ren ρ.to s v s.rt
  cases i
  case st w a r => exact (m _).trans (by rw [ea_ren, ← get_ren ρ.to s r])
  case sti a n => exact (m _).trans (by rw [ea_ren])
  case stx a x => exact (m _).trans (by rw [ea_ren])
  case stxa a x => exact (m _).trans (by rw [ea_ren])
  case result x => exact (m_ren ρ.to s s.m _).trans (by rw [src_ren])
  case stn a n => exact (m _).trans (by rw [ea_ren])
  case sty a x => exact (m _).trans (by rw [ea_ren])
  case st2 a x y => exact (m _).trans (by rw [ea_ren])
  case st2p x y b k => simp only [next, set_ren, get_ren]
  case res w k r => exact (m _).trans (by rw [← get_ren ρ.to s r])
  case vzero =>
    refine St.same (fun r => ?_) (fun x => by cases x <;> rfl) rfl rfl rfl rfl rfl rfl
    rw [get_ren]
  case avx o =>
    have z := fun v => zs_ren ρ.to s v
    cases o
    case st w a r => exact (m _).trans (by rw [ea_ren])
    case kset w d n => exact (z _).trans (by rw [← get_ren ρ.to s n])
    case bcast w d n => exact (z _).trans (by rw [← get_ren ρ.to s n])
    case ld w d a => exact (z _).trans (by rw [ea_ren])
    case bcm w d a => exact (z _).trans (by rw [ea_ren])
    case ldk d k a => exact (z _).trans (by rw [ea_ren])
    case expand d k a => exact (z _).trans (by rw [ea_ren])
    case permbm d i a => exact (z _).trans (by rw [ea_ren])
    case kld d a => exact (z _).trans (by rw [ea_ren])
    case zxq d a => exact (z _).trans (by rw [ea_ren])
    case ldal d a => exact (z _).trans (by rw [ea_ren])
    case ldkx d k a => exact (z _).trans (by rw [ea_ren])
    case binm op w d a m => exact (z _).trans (by rw [ea_ren])
    case kst a k => exact (m _).trans (by rw [ea_ren])
    case stk a k r => exact (m _).trans (by rw [ea_ren])
    case ktst a b => simp only [next, Z.next, fl_ren]
    case negl d => simp only [next, Z.next, fl_ren, set_ren, get_ren]
    case kget => simp only [next, Z.next, set_ren]
    case low => simp only [next, Z.next, set_ren]
    case popcnt => simp only [next, Z.next, fl_ren, set_ren, get_ren]
    case pdep => simp only [next, Z.next, set_ren, get_ren]
    case lda => simp only [next, Z.next, set_ren, get_ren]
    case lds => simp only [next, Z.next, set_ren]
    case sts w o n => exact (z _).trans (by rw [← get_ren ρ.to s n])
    case stx w x k o n => exact (z _).trans (by rw [← get_ren ρ.to s n, ← get_ren ρ.to s x])
    case subs => simp only [next, Z.next, fl_ren, set_ren, get_ren]
    case bsf => simp only [next, Z.next, fl_ren, set_ren, get_ren]
    all_goals exact z _
  case neon o =>
    cases o
    case stm x b k => simp only [next, N.next, set_ren, get_ren]
    case str n b k => simp only [next, N.next, set_ren, get_ren]
    case st w n b k => simp only [next, N.next, set_ren, get_ren]
    case std a n => exact (m _).trans (by rw [ea_ren])
    case csinc c d n m => have := holds_ren ρ.to s c; simp only [next, N.next, set_ren, get_ren, this]
    case czero c d m => have := holds_ren ρ.to s c; simp only [next, N.next, set_ren, get_ren, this]
    all_goals simp only [next, N.next, fl_ren, set_ren, setx_ren, ldm_ren, get_ren, getx_ren]; try rfl
  case avx2 o =>
    cases o
    case sto w a n => exact (m _).trans (by rw [ea_ren])
    case sth a n => exact (m _).trans (by rw [ea_ren])
    case cmov c d a => have := holds_ren ρ.to s c; simp only [next, Y.next, set_ren, get_ren, ea_ren, this]
    all_goals simp only [next, Y.next, fl_ren, set_ren, setx_ren, ea_ren, get_ren, getx_ren]; try rfl
  case dec z d => cases z <;> simp only [next, fl_ren, set_ren, get_ren]
  case csel c z d n m => have := holds_ren ρ.to s c; simp only [next, set_ren, get_ren, this]
  case setb c d => have := holds_ren ρ.to s c; simp only [next, set_ren, get_ren, this]
  case cset c d => have := holds_ren ρ.to s c; simp only [next, set_ren, this]
  all_goals simp only [next, fl_ren, set_ren, setx_ren, src_ren, ea_ren, get_ren, getx_ren]; try rfl
theorem ok_ren (ρ : R → R) (W : World) (s : St) (i : I) (h : ok W (s.ren ρ) i) : ok W s (i.ren ρ) := by
  cases i
  case avx o => cases o <;> simp only [ok, Z.ok, ea_ren, get_ren] at * <;> exact h
  case neon o => cases o <;> simp only [ok, N.ok, ea_ren, get_ren, holds_ren] at * <;> exact h
  case avx2 o => cases o <;> simp only [ok, Y.ok, ea_ren, get_ren, holds_ren] at * <;> exact h
  all_goals simp only [ok, ea_ren, get_ren, holds_ren] at * <;> exact h
@[reducible] def Ln.goes {L : Type} : Ln L → Bool | .ret => false | _ => true
/-- **A copy does what the routine does.** `ex` are the labels where the routine ends, and `hx` says that the copy goes on from each. -/
theorem Run.embed {S L : Type} {sub : S → List (Ln S)} {code : L → List (Ln L)} {f : S → L} (ρ : Ren) (ex : S → Prop) {W : World} {P Q : St → Prop}
    (hc : ∀ l, ex l ∨ code (f l) = (sub l).map (.ren ρ.to f)) (hr : ∀ l, ex l ∨ (sub l).all Ln.goes = true)
    (hx : ∀ l, ex l → ∀ s : St, Run sub W P (sub l) (s.ren ρ.to) → Run code W Q (code (f l)) s) {c t} (h : Run sub W P c t) :
    ∀ s : St, s.ren ρ.to = t → c.all Ln.goes = true → Run code W Q (c.map (.ren ρ.to f)) s := by
  have go : ∀ {l : S} {s : St}, (∀ s' : St, s'.ren ρ.to = s.ren ρ.to → (sub l).all Ln.goes = true → Run code W Q ((sub l).map (.ren ρ.to f)) s') →
      Run sub W P (sub l) (s.ren ρ.to) → Run code W Q (code (f l)) s := by
    intro l s ih h
    by_cases e : ex l
    · exact hx l e s h
    · rw [(hc l).resolve_left e]; exact ih s rfl ((hr l).resolve_left e)
  induction h with
  | ret _ => intro s _ n; simp at n
  | i o _ ih =>
    intro s e n; subst e
    exact .i (ok_ren _ _ _ _ o) (ih _ (next_ren ρ W s _) (by simp only [List.all_cons, Bool.and_eq_true] at n; exact n.2))
  | jmp h ih => intro s e _; subst e; exact .jmp (go ih h)
  | taken o h ih => intro s e _; subst e; exact .taken ((holds_ren _ _ _).trans o) (go ih h)
  | not o _ ih => intro s e n; subst e; exact .not ((holds_ren _ _ _).trans o) (ih _ rfl (by simp only [List.all_cons, Bool.and_eq_true] at n; exact n.2))

/-- `f` is where a copy of the routine `sub` is in `code`, with the registers `ρ.to`. It ends at `x`. -/
structure Emb {S L : Type} (sub : S → List (Ln S)) (code : L → List (Ln L)) (f : S → L) (ρ : Ren) (x : S) : Prop where
  hx : sub x = [.ret]
  hc : ∀ l, l = x ∨ code (f l) = (sub l).map (.ren ρ.to f)
  hr : ∀ l, l = x ∨ (sub l).all Ln.goes = true
theorem Emb.call {S L : Type} {sub : S → List (Ln S)} {code : L → List (Ln L)} {f : S → L} {ρ : Ren} {x : S} (C : Emb sub code f ρ x) {W : World} {P Q : St → Prop} (l : S) (hl : l ≠ x) (s : St)
    (h : Run sub W P (sub l) (s.ren ρ.to)) (k : ∀ u : St, P (u.ren ρ.to) → Run code W Q (code (f x)) u) : Run code W Q (code (f l)) s := by
  rw [(C.hc l).resolve_left hl]
  exact h.embed ρ (· = x) C.hc C.hr (fun l e s h => by subst e; rw [C.hx] at h; cases h with | ret h => exact k s h) s rfl ((C.hr l).resolve_left hl)
macro "emb" : tactic => `(tactic| exact ⟨rfl, by intro l; cases l <;> first | exact .inl rfl | exact .inr rfl,
  by intro l; cases l <;> first | exact .inl rfl | exact .inr rfl⟩)

/-- The same for a routine with more than one end. It ends at the labels that `ex` numbers, where it leaves that number as its result. -/
structure Emb2 {S L : Type} (sub : S → List (Ln S)) (code : L → List (Ln L)) (f : S → L) (ρ : Ren) (ex : S → Option Nat) : Prop where
  hx : ∀ l k, ex l = some k → sub l = [.i (.result (.i k)), .ret]
  hc : ∀ l, ex l ≠ none ∨ code (f l) = (sub l).map (.ren ρ.to f)
  hr : ∀ l, ex l ≠ none ∨ (sub l).all Ln.goes = true
theorem Emb2.call {S L : Type} {sub : S → List (Ln S)} {code : L → List (Ln L)} {f : S → L} {ρ : Ren} {ex : S → Option Nat} (C : Emb2 sub code f ρ ex) {W : World} {P Q : St → Prop} (l : S) (hl : ex l = none) (s : St)
    (h : Run sub W P (sub l) (s.ren ρ.to)) (k : ∀ l n, ex l = some n → ∀ u : St, P { u.ren ρ.to with rt := n } → Run code W Q (code (f l)) u) : Run code W Q (code (f l)) s := by
  rw [(C.hc l).resolve_left (fun h => h hl)]
  refine h.embed ρ (fun l => ex l ≠ none) C.hc C.hr (fun l e s h => ?_) s rfl ((C.hr l).resolve_left (fun h => h hl))
  obtain ⟨n, e⟩ := Option.ne_none_iff_exists'.mp e
  rw [C.hx l n e] at h
  cases h with | i _ h => cases h with | ret h => exact k l n e s h
macro "emb2" : tactic => `(tactic| exact ⟨by intro l k h; cases l <;> cases h <;> rfl,
  by intro l; cases l <;> first | exact .inl (Option.some_ne_none _) | exact .inr rfl,
  by intro l; cases l <;> first | exact .inl (Option.some_ne_none _) | exact .inr rfl⟩)
/-- A whole function whose registers are renamed. -/
theorem Run.moved {L : Type} {code : L → List (Ln L)} (ρ : Ren) {W : World} {P : St → Prop} {c t} (h : Run code W P c t) :
    ∀ s : St, s.ren ρ.to = t → Run (fun l => (code l).map (.ren ρ.to id)) W (fun u => P (u.ren ρ.to)) (c.map (.ren ρ.to id)) s := by
  induction h with
  | ret h => intro s e; subst e; exact .ret h
  | i o _ ih => intro s e; subst e; exact .i (ok_ren _ _ _ _ o) (ih _ (next_ren ρ W s _))
  | jmp _ ih => intro s e; exact .jmp (ih s e)
  | taken o _ ih => intro s e; subst e; exact .taken ((holds_ren _ _ _).trans o) (ih s rfl)
  | not o _ ih => intro s e; subst e; exact .not ((holds_ren _ _ _).trans o) (ih s rfl)
end Minlz.Asm
