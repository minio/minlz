import Minlz.Embed
/-! Copies of routines that have more than one end, and whole functions with other registers. -/
namespace Minlz.Asm
macro "ren_ok" : tactic => `(tactic| (intro r; cases r with | g n => (revert n; decide) | _ => rfl))
/-- `f` is where a copy of the routine `sub` is in `code`, with the registers `ρ.to`. It ends at the labels that `ex` numbers, where it leaves
that number as its result. -/
structure Emb2 {S L : Type} (sub : S → List (Ln S)) (code : L → List (Ln L)) (f : S → L) (ρ : Ren) (ex : S → Option Nat) : Prop where
  hx : ∀ l k, ex l = some k → sub l = [.i (.result (.i k)), .ret]
  hc : ∀ l, ex l ≠ none ∨ code (f l) = (sub l).map (.ren ρ.to f)
  hr : ∀ l, ex l ≠ none ∨ (sub l).all Ln.goes = true
theorem Emb2.embed {S L : Type} {sub : S → List (Ln S)} {code : L → List (Ln L)} {f : S → L} {ρ : Ren} {ex : S → Option Nat} {W : World} {P Q : St → Prop}
    (C : Emb2 sub code f ρ ex) {c t} (h : Run sub W P c t)
    (k : ∀ l n, ex l = some n → ∀ u : St, P { u.ren ρ.to with rt := n } → Run code W Q (code (f l)) u) :
    ∀ s : St, s.ren ρ.to = t → c.all Ln.goes = true → Run code W Q (c.map (.ren ρ.to f)) s := by
  have go : ∀ {l : S} {s : St}, (∀ s' : St, s'.ren ρ.to = s.ren ρ.to → (sub l).all Ln.goes = true → Run code W Q ((sub l).map (.ren ρ.to f)) s') →
      Run sub W P (sub l) (s.ren ρ.to) → Run code W Q (code (f l)) s := by
    intro l s ih h
    cases e : ex l with
    | some n =>
      rw [C.hx l n e] at h
      cases h with | i _ h => cases h with | ret h => exact k l n e s h
    | none =>
      rw [(C.hc l).resolve_left (fun h => h e)]; exact ih s rfl ((C.hr l).resolve_left (fun h => h e))
  induction h with
  | ret _ => intro s _ n; simp at n
  | i o _ ih =>
    intro s e n; subst e
    exact .i (ok_ren _ _ _ _ o) (ih _ (next_ren ρ W s _) (by simp only [List.all_cons, Bool.and_eq_true] at n; exact n.2))
  | jmp h ih => intro s e _; subst e; exact .jmp (go ih h)
  | taken o h ih => intro s e _; subst e; exact .taken ((holds_ren _ _ _).trans o) (go ih h)
  | not o _ ih => intro s e n; subst e; exact .not ((holds_ren _ _ _).trans o) (ih _ rfl (by simp only [List.all_cons, Bool.and_eq_true] at n; exact n.2))
/-- The same from a label. -/
theorem Emb2.call {S L : Type} {sub : S → List (Ln S)} {code : L → List (Ln L)} {f : S → L} {ρ : Ren} {ex : S → Option Nat} {W : World} {P Q : St → Prop}
    (C : Emb2 sub code f ρ ex) (l : S) (hl : ex l = none) (s : St) (h : Run sub W P (sub l) (s.ren ρ.to))
    (k : ∀ l n, ex l = some n → ∀ u : St, P { u.ren ρ.to with rt := n } → Run code W Q (code (f l)) u) : Run code W Q (code (f l)) s := by
  rw [(C.hc l).resolve_left (fun h => h hl)]; exact C.embed h k s rfl ((C.hr l).resolve_left (fun h => h hl))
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
