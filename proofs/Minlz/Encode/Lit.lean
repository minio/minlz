import Minlz.Encode.LitCopy
/-! Literals where the source goes on behind them: `emitLiteral`. -/
namespace Minlz.Encode
open Minlz.Asm
set_option maxHeartbeats 1000000
variable {W : World} {P : St → Prop}


namespace Lit
/-- **`emitLiteral`** writes `n` literals, their header in its shortest form. It may read 16 bytes and write 3 and 16 of them. -/
theorem run (a : Arch) {S n : Nat} (s : St) (hS : s.get (base a) = S) (hn : s.si = n) (l : Lits W S s.cx n (max n 16)) (k : LitEnds (keep a) P W S n s) :
    Run (code a) W P (code a .start) s := by
  have ⟨lo, hi, src, pos, nn, wn, ap, top⟩ := l
  subst hn
  have fin : ∀ {t u : St} {hs l'}, l' = .memmove_end_copy ∨ l' = .memmove_mid_end_copy → Mid (keep a) W S s.si s t hs → t.get (base a) = S → t.si = s.si →
      t.r9 = t.cx + s.si → Same (.r9 :: .cx :: keep a) t u → Cpd W t.m u.m t.cx (t.get (base a)) t.si → Run (code a) W P (code a l') u := by
    intro t u hs l' hl' h e1 e2 e3 e4 c
    obtain ⟨q1, q2, e4⟩ := e4
    rw [e1, e2] at c
    dsimp only [St.get] at q1 q2
    rcases hl' with rfl | rfl <;> cases a <;>
    · uc; xs
      exact .jmp (.ret (h.ends l k (by exact e4) (by exact c) (by om)))
  have c16 : ∀ {t : St}, t.si = s.si → t.get (base a) = S → s.cx ≤ t.cx → t.cx ≤ s.cx + 3 → Cp W t.cx (t.get (base a)) t.si 16 ∨ 16 < s.si := by
    intro t e1 e2 h1 h2
    by_cases c : 16 < s.si
    · exact .inr c
    · rw [e1, e2]; exact .inl ⟨by omega, by omega, by omega, by omega, by omega, by omega, by omega⟩
  have cn : ∀ {t : St}, t.si = s.si → t.get (base a) = S → s.cx ≤ t.cx → t.cx ≤ s.cx + 3 → Cp W t.cx (t.get (base a)) t.si t.si := by
    intro t e1 e2 h1 h2
    rw [e1, e2]; exact ⟨by omega, by omega, by omega, by omega, by omega, by omega, by omega⟩
  cases a <;> dsimp only [base, St.get] at hS <;> subst hS <;>
  · uc; xs; xj c
    · uc; xs; xj c1
      · exact move16 _ ((c16 (by om) (by om) (by om) (by om)).resolve_right (by omega)) (by om) (by om)
          fun u e c => fin (.inl rfl) (mid (litB_1 (by omega))) (by om) (by om) (by om) e c
      xs; xj c2
      · exact move32 _ (cn (by om) (by om) (by om) (by om)) (by om) (by om)
          fun u e c => fin (.inl rfl) (mid (litB_1 (by omega))) (by om) (by om) (by om) e c
      · exact .jmp (move64 _ (cn (by om) (by om) (by om) (by om)) (by om) (by om)
          fun u e c => fin (.inl rfl) (mid (litB_1 (by omega))) (by om) (by om) (by om) e c)
    xs; xj c1
    · uc; xs; xj c2
      · uc; xs; xj c3
        · exact mid32 _ (cn (by om) (by om) (by om) (by om)) (by om) (by om)
            fun u e c => fin (.inr rfl) (mid (litB_2 (by omega) (by omega))) (by om) (by om) (by om) e c
        · exact .jmp (mid64 _ (cn (by om) (by om) (by om) (by om)) (by om) (by om)
            fun u e c => fin (.inr rfl) (mid (litB_2 (by omega) (by omega))) (by om) (by om) (by om) e c)
      · exact .jmp (long (mid (litB_2 (by omega) (by omega))) l k (by om) (by om) (by om))
    · xs; exact .jmp (long (mid (litB_3 (by omega) (by omega))) l k (by om) (by om) (by om))
end Lit

namespace LitEnd
/-- **`emitLiteral`** at the end of the source: it reads and writes no more than the `n` literals and their header. -/
theorem run (a : Arch) {S n : Nat} (s : St) (hS : s.get (base a) = S) (hn : s.ax = n) (l : Lits W S s.cx n n) (k : LitEnds keep P W S n s) :
    Run (code a) W P (code a .start) s := by
  have ⟨lo, hi, src, pos, nn, wn, ap, top⟩ := l
  subst hn
  have fin : ∀ {t u : St} {hs l'}, l' = .memmove_end_copy ∨ l' = .memmove_mid_end_copy → Mid keep W S s.ax s t hs → t.get (base a) = S → t.ax = s.ax →
      t.bx = t.cx + s.ax → Same (.bx :: .cx :: keep) t u → Cpd W t.m u.m t.cx (t.get (base a)) t.ax → Run (code a) W P (code a l') u := by
    intro t u hs l' hl' h e1 e2 e3 e4 c
    obtain ⟨q1, q2, e4⟩ := e4
    rw [e1, e2] at c
    dsimp only [St.get] at q1 q2
    rcases hl' with rfl | rfl <;> cases a <;>
    · uc; xs
      exact .jmp (.ret (h.ends l k (by exact e4) (by exact c) (by om)))
  have cn : ∀ {t : St}, t.ax = s.ax → t.get (base a) = S → s.cx ≤ t.cx → t.cx ≤ s.cx + 3 → Cp W t.cx (t.get (base a)) t.ax t.ax := by
    intro t e1 e2 h1 h2
    rw [e1, e2]; exact ⟨by omega, by omega, by omega, by omega, by omega, by omega, by omega⟩
  cases a <;> dsimp only [base, St.get] at hS <;> subst hS <;>
  · uc; xs; xj c
    · uc; xs; xj c1
      · exact move2 _ (cn (by om) (by om) (by om) (by om)) (by om) (by om)
          fun u e c => fin (.inl rfl) (mid (litB_1 (by omega))) (by om) (by om) (by om) e c
      xj c2
      · exact move3 _ (cn (by om) (by om) (by om) (by om)) (by om) (by om)
          fun u e c => fin (.inl rfl) (mid (litB_1 (by omega))) (by om) (by om) (by om) e c
      xs; xj c3
      · exact move8 _ (cn (by om) (by om) (by om) (by om)) (by om) (by om)
          fun u e c => fin (.inl rfl) (mid (litB_1 (by omega))) (by om) (by om) (by om) e c
      xs; xj c4
      · exact move16 _ (cn (by om) (by om) (by om) (by om)) (by om) (by om)
          fun u e c => fin (.inl rfl) (mid (litB_1 (by omega))) (by om) (by om) (by om) e c
      xs; xj c5
      · exact move32 _ (cn (by om) (by om) (by om) (by om)) (by om) (by om)
          fun u e c => fin (.inl rfl) (mid (litB_1 (by omega))) (by om) (by om) (by om) e c
      · omega
    xs; xj c1
    · uc; xs; xj c2
      · uc; xs; xj c3
        · exact mid32 _ (cn (by om) (by om) (by om) (by om)) (by om) (by om)
            fun u e c => fin (.inr rfl) (mid (litB_2 (by omega) (by omega))) (by om) (by om) (by om) e c
        · exact .jmp (mid64 _ (cn (by om) (by om) (by om) (by om)) (by om) (by om)
            fun u e c => fin (.inr rfl) (mid (litB_2 (by omega) (by omega))) (by om) (by om) (by om) e c)
      · exact .jmp (long (mid (litB_2 (by omega) (by omega))) l k (by om) (by om) (by om))
    · xs; exact .jmp (long (mid (litB_3 (by omega) (by omega))) l k (by om) (by om) (by om))
end LitEnd
end Minlz.Encode
