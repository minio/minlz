import Minlz.Encode.Phrase
/-! What an entry of the phrase book would cost. The number that this leaves decides only whether an encoder takes the entry, and either way is right. So all that is
said here is what stays as it was. -/
namespace Minlz.Encode.Cost
open Minlz.Asm
variable {v : Sh} {a : Arch} {W : World} {P : St → Prop}
/-- What the routine leaves alone. -/
@[reducible] def keep (v : Sh) (a : Arch) : List R :=
  [.ax, .bx, .dx, .si, .di, .r10, .r11, .r12, .r13, .r14, .r15, .bp, .t1, .t2, .f1, .f2, .f3, .g 0, .g 1, .g 2, .g 3, .g 4, .g 5, .g 6, .g 7, .g 8, .g 9, .g 10, .g 11, .g 12, .g 13] ++
  match v, a with | _, .amd64 => [.f0, .f4] | .a, .arm64 => [.cx, .f0] | .b, .arm64 => [.cx] | .d, .arm64 => [.cx, .f4] | .c, .arm64 => [.cx, .f0, .f4]
/-- Where the number of the entry is at the end as well. -/
@[reducible] def also : Sh → Arch → R | _, .amd64 => .cx | .b, .arm64 | .d, .arm64 => .f0 | _, .arm64 => .f1
def Ends (P : St → Prop) (v : Sh) (a : Arch) (s : St) : Prop := ∀ t, Same (keep v a) s t → t.m = s.m → t.get (also v a) = s.get (Phrase.num a) → P t

theorem exit_ok {s t : St} (E : Ends P v a s) (h : Same (keep v a) s t) (m : t.m = s.m) (n : t.get (also v a) = s.get (Phrase.num a)) :
    Run (code v a) W P (code v a .exit) t := by
  cases v <;> cases a <;> exact .ret (E t h m n)
theorem lits {s0 : St} (E : Ends P v a s0) (s : St) (h : Same (keep v a) s0 s) (m : s.m = s0.m) (n : s.get (also v a) = s0.get (Phrase.num a)) :
    Run (code v a) W P (code v a .lits) s := by
  cases v <;> cases a <;>
  each_goal
    uc; xs; xj c
    · exact exit_ok E (h.trans (by same)) m n
    xs; xj c
    · exact exit_ok E (h.trans (by same)) m n
    xs; xj c
    · exact exit_ok E (h.trans (by same)) m n
    xs; xj c
    · exact exit_ok E (h.trans (by same)) m n
    xs; exact .jmp (exit_ok E (h.trans (by same)) m n)
theorem unfused {s0 : St} (E : Ends P v a s0) (s : St) (h : Same (keep v a) s0 s) (m : s.m = s0.m) (n : s.get (also v a) = s0.get (Phrase.num a)) :
    Run (code v a) W P (code v a .unfused) s := by
  cases v <;> cases a <;>
  each_goal
    uc; xs; xj c
    · exact lits E _ (h.trans (by same)) m n
    xs; exact .jmp (lits E _ (h.trans (by same)) m n)
theorem run (v : Sh) (a : Arch) (s : St) (E : Ends P v a s) : Run (code v a) W P (code v a .start) s := by
  cases v <;> cases a <;>
  each_goal
    uc; xs; xj c
    · exact unfused E _ (by same) rfl rfl
    xs; xj c
    · exact unfused E _ (by same) rfl rfl
    xs; xj c
    · exact exit_ok E (by same) rfl rfl
    xs; exact .jmp (exit_ok E (by same) rfl rfl)
theorem spares (v : Sh) (a : Arch) : ∀ l, (code v a l).all (Ln.spares R.slot) = true := by cases v <;> cases a <;> spares
/-- A copy of the routine in an encoder. -/
theorem calls {L : Type} {co : L → List (Ln L)} {ρ : Ren} {Q : St → Prop} {f : Lab → L} (C : Emb (code v a) co f ρ .exit) (s : St)
    (k : ∀ u : St, Same ((keep v a).map ρ.to) s u → u.m = s.m → u.get (ρ.to (also v a)) = s.get (ρ.to (Phrase.num a)) → Slots ρ.to s u → Run co W Q (co (f .exit)) u) :
    Run co W Q (co (f .start)) s :=
  C.calls (spares v a) .start (fun h => nomatch h) s (P := fun u => Same (keep v a) (s.ren ρ.to) u ∧ u.m = s.m ∧ u.get (also v a) = s.get (ρ.to (Phrase.num a)))
    (Cost.run v a _ fun t h m n => ⟨h, m, by rw [n, get_ren]⟩) fun u ⟨h, m, n⟩ sl => k u h.ren m (by rwa [get_ren] at n) sl
theorem call {L : Type} {co : L → List (Ln L)} {ρ : Ren} {Q : St → Prop} {f : Lab → L} (C : Emb (code v a) co f ρ .exit) (s : St)
    (k : ∀ u : St, Same ((keep v a).map ρ.to) s u → u.m = s.m → u.get (ρ.to (also v a)) = s.get (ρ.to (Phrase.num a)) → Run co W Q (co (f .exit)) u) :
    Run co W Q (co (f .start)) s :=
  calls C s fun u h m n _ => k u h m n
end Minlz.Encode.Cost
