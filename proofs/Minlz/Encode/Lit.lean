import Minlz.Encode.LitMoves
import Minlz.Encode.LitEndMoves
/-! Literals where the source goes on behind them: `emitLiteral`. -/
namespace Minlz.Encode
open Minlz.Asm
-- Lean's own `omega`, which takes less time for the goals here.
attribute [-tactic] Minlz.Near.omega
set_option maxHeartbeats 4000000
variable {W : World} {P : St → Prop}


namespace Lit
/-- How many bytes a short copy may take from the source and leave in `dst`, however few the literals are. -/
@[reducible] def Sh.pad : Sh → Nat | .b | .c | .bm | .cm => 8 | _ => 16
/-- **`emitLiteral`** writes `n` literals, their header in its shortest form. It may read `w` bytes and write as many behind the header, even if there are fewer literals. -/
theorem run (v : Sh) (a : Arch) {S n h w : Nat} (hw : v.pad ≤ w) (s : St) (hS : s.get (base a) = S) (hn : s.si = n) (l : Lits W S s.cx n (max n w) h)
    (big : v.big = true ∨ n < 65566) (k : LitEnds (keep a) P W S n s) : Run (code v a) W P (code v a .start) s := by
  have ⟨lo, hi, ⟨hx, h4⟩, src, pos, nn, wn, ap, top⟩ := l
  subst hn
  have fin : ∀ {t u : St} {hs l'}, l' = .memmove_end_copy ∨ l' = .memmove_mid_end_copy → Mid (keep a) W S s.si s t hs → t.get (base a) = S → t.si = s.si →
      t.r9 = t.cx + s.si → Same (.r9 :: .cx :: keep a) t u → Cpd W t.m u.m t.cx (t.get (base a)) t.si → Run (code v a) W P (code v a l') u := by
    intro t u hs l' hl' h e1 e2 e3 e4 c
    obtain ⟨q1, q2, e4⟩ := e4
    rw [e1, e2] at c
    dsimp only [St.get] at q1 q2
    rcases hl' with rfl | rfl <;> cases a <;> cases v <;>
    each_goal
      uc; xs
      exact .jmp (.ret (h.ends l k (by exact e4) (by exact c) (by om)))
  have cw : ∀ {t : St} (y : Nat), t.si = s.si → t.get (base a) = S → s.cx ≤ t.cx → t.cx ≤ s.cx + h → s.si ≤ y → y ≤ max s.si w →
      Cp W t.cx (t.get (base a)) t.si y := by
    intro t y e1 e2 h1 h2 h3 h5
    rw [e1, e2]; exact ⟨by omega, by omega, by omega, by omega, by omega, by omega, by omega⟩
  have cn : ∀ {t : St}, t.si = s.si → t.get (base a) = S → s.cx ≤ t.cx → t.cx ≤ s.cx + h → Cp W t.cx (t.get (base a)) t.si t.si := by
    intro t e1 e2 h1 h2
    rw [e1, e2]; exact ⟨by omega, by omega, by omega, by omega, by omega, by omega, by omega⟩
  have short : v.halves = false → s.si ≤ 16 → ∀ {t : St} {hs}, Mid (keep a) W S s.si s t hs → t.get (base a) = S → t.si = s.si →
      t.r9 = t.cx + s.si → Run (code v a) W P (code v a .emit_lit_memmove_memmove_move_8through16) t := by
    intro hv h16 t hs h e1 e2 e3
    have := h.cx; have := h.hl l
    have : v.pad = 16 := by cases v <;> first | rfl | cases hv
    refine move16 (by cases v <;> cases a <;> first | exact .inl rfl | cases hv) t (cw 16 e2 e1 (by omega) (by omega) (by omega) (by omega)) (by om) (by om)
      fun u e c => fin (.inl rfl) h e1 e2 e3 e c
  have short' : v.halves = true → s.si ≤ 16 → ∀ {t : St} {hs}, Mid (keep a) W S s.si s t hs → t.get (base a) = S → t.si = s.si →
      t.r9 = t.cx + s.si → (s.si ≤ 8 → Run (code v a) W P (code v a .emit_lit_memmove_memmove_move_8) t) ∧
        (8 < s.si → Run (code v a) W P (code v a .emit_lit_memmove_memmove_move_8through16) t) := by
    intro hv h16 t hs h e1 e2 e3
    have := h.cx; have := h.hl l
    have : v.pad = 8 := by cases v <;> first | rfl | cases hv
    exact ⟨fun h8 => move8 (by cases v <;> cases a <;> first | exact .inl rfl | cases hv) t (cw 8 e2 e1 (by omega) (by omega) (by omega) (by omega)) (by om) (by om)
        fun u e c => fin (.inl rfl) h e1 e2 e3 e c,
      fun h8 => move16' (by cases v <;> cases a <;> first | exact .inl rfl | cases hv) t (cn e2 e1 (by omega) (by omega)) (by om) (by om)
        fun u e c => fin (.inl rfl) h e1 e2 e3 e c⟩
  have one : s.si < 30 → 16 < s.si → ∀ {t : St} {hs}, Mid (keep a) W S s.si s t hs → t.get (base a) = S → t.si = s.si → t.r9 = t.cx + s.si →
      Run (code v a) W P (code v a .emit_lit_memmove_memmove_move_17through32) t := by
    intro _ _ t hs h e1 e2 e3
    have := h.cx; have := h.hl l
    exact move32 (blk v a) t (cn e2 e1 (by omega) (by omega)) (by om) (by om) fun u e c => fin (.inl rfl) h e1 e2 e3 e c
  have two : s.si ≤ 64 → 30 ≤ s.si → ∀ {t : St} {hs}, Mid (keep a) W S s.si s t hs → t.get (base a) = S → t.si = s.si → t.r9 = t.cx + s.si →
      (s.si ≤ 32 → Run (code v a) W P (code v a .emit_lit_memmove_mid_memmove_move_17through32) t) ∧
      (32 < s.si → Run (code v a) W P (code v a .emit_lit_memmove_mid_memmove_move_33through64) t) := by
    intro _ _ t hs h e1 e2 e3
    have := h.cx; have := h.hl l
    exact ⟨fun _ => mid32 (blk v a) t (cn e2 e1 (by omega) (by omega)) (by om) (by om) fun u e c => fin (.inr rfl) h e1 e2 e3 e c,
      fun _ => mid64 (blk v a) t (cn e2 e1 (by omega) (by omega)) (by om) (by om) fun u e c => fin (.inr rfl) h e1 e2 e3 e c⟩
  cases a <;> dsimp only [base, St.get] at hS <;> subst hS <;> cases v <;> simp only [Sh.big, Bool.false_eq_true, false_or] at big <;>
  each_goal
    uc; xs; xj c
    · uc; xs; xj c1
      · first
        | exact short rfl (by omega) (mid (litB_1 (by omega))) (by om) (by om) (by om)
        | exact (short' rfl (by omega) (mid (litB_1 (by omega))) (by om) (by om) (by om)).1 (by omega)
      xs; xj c2
      · first
        | exact one (by omega) (by omega) (mid (litB_1 (by omega))) (by om) (by om) (by om)
        | exact (short' rfl (by omega) (mid (litB_1 (by omega))) (by om) (by om) (by om)).2 (by omega)
      · first
        | omega
        | (xs; xj c3
           · exact one (by omega) (by omega) (mid (litB_1 (by omega))) (by om) (by om) (by om)
           · omega)
    xs; xj c1
    · uc; xs; xj c2
      · uc; xs; xj c3
        · exact (two (by omega) (by omega) (mid (litB_2 (by omega) (by omega))) (by om) (by om) (by om)).1 (by omega)
        · exact .jmp ((two (by omega) (by omega) (mid (litB_2 (by omega) (by omega))) (by om) (by om) (by om)).2 (by omega))
      · exact .jmp (long (mid (litB_2 (by omega) (by omega))) l k (by om) (by om) (by om))
    · first
      | (xs; exact .jmp (long (mid (litB_3 (by omega) (by omega))) l k (by om) (by om) (by om)))
      | (xs; xj c2
         · uc; xs; exact .jmp (long (mid (litB_3 (by omega) (by omega))) l k (by om) (by om) (by om))
         · xs; exact .jmp (long (mid (litB_4' (by omega))) l k (by om) (by om) (by om)))
end Lit

namespace LitEnd
/-- **`emitLiteral`** at the end of the source: it reads and writes no more than the `n` literals and their header. -/
theorem run (v : Sh) (a : Arch) {S n h : Nat} (s : St) (hS : s.get (base a) = S) (hn : s.get (num v) = n) (l : Lits W S s.cx n n h)
    (big : v.big = true ∨ n < 65566) (k : LitEnds keep P W S n s) : Run (code v a) W P (code v a .start) s := by
  have ⟨lo, hi, ⟨hx, h4⟩, src, pos, nn, wn, ap, top⟩ := l
  have fin : ∀ {t u : St} {hs l'}, l' = .memmove_end_copy ∨ l' = .memmove_mid_end_copy → Mid keep W S n s t hs → t.get (base a) = S → t.ax = n →
      t.bx = t.cx + n → Same (.bx :: .cx :: keep) t u → Cpd W t.m u.m t.cx (t.get (base a)) t.ax → Run (code v a) W P (code v a l') u := by
    intro t u hs l' hl' h e1 e2 e3 e4 c
    obtain ⟨q1, q2, e4⟩ := e4
    rw [e1, e2] at c
    dsimp only [St.get] at q1 q2
    rcases hl' with rfl | rfl <;> cases a <;> cases v <;>
    each_goal
      uc; xs
      exact .jmp (.ret (h.ends l k (by exact e4) (by exact c) (by om)))
  have cn : ∀ {t : St}, t.ax = n → t.get (base a) = S → s.cx ≤ t.cx → t.cx ≤ s.cx + h → Cp W t.cx (t.get (base a)) t.ax t.ax := by
    intro t e1 e2 h1 h2
    rw [e1, e2]; exact ⟨by omega, by omega, by omega, by omega, by omega, by omega, by omega⟩
  have one : ∀ {t : St} {hs}, Mid keep W S n s t hs → t.get (base a) = S → t.ax = n → t.bx = t.cx + n →
      (n < 3 → Run (code v a) W P (code v a .emit_lit_memmove_memmove_move_1or2) t) ∧
      (n = 3 → Run (code v a) W P (code v a .emit_lit_memmove_memmove_move_3) t) ∧
      (3 < n → n ≤ 8 → Run (code v a) W P (code v a .emit_lit_memmove_memmove_move_4through8) t) ∧
      (8 < n → n ≤ 16 → Run (code v a) W P (code v a .emit_lit_memmove_memmove_move_8through16) t) ∧
      (16 < n → n ≤ 32 → Run (code v a) W P (code v a .emit_lit_memmove_memmove_move_17through32) t) := by
    intro t hs h e1 e2 e3
    have := h.cx; have := h.hl l
    have c := cn e2 e1 (by omega) (by omega)
    exact ⟨fun _ => move2 (blk v a) t c (by om) (by om) fun u e c => fin (.inl rfl) h e1 e2 e3 e c,
      fun _ => move3 (blk v a) t c (by om) (by om) fun u e c => fin (.inl rfl) h e1 e2 e3 e c,
      fun _ _ => move8 (blk v a) t c (by om) (by om) fun u e c => fin (.inl rfl) h e1 e2 e3 e c,
      fun _ _ => move16 (blk v a) t c (by om) (by om) fun u e c => fin (.inl rfl) h e1 e2 e3 e c,
      fun _ _ => move32 (blk v a) t c (by om) (by om) fun u e c => fin (.inl rfl) h e1 e2 e3 e c⟩
  have two : ∀ {t : St} {hs}, Mid keep W S n s t hs → t.get (base a) = S → t.ax = n → t.bx = t.cx + n →
      (17 ≤ n → n ≤ 32 → Run (code v a) W P (code v a .emit_lit_memmove_mid_memmove_move_17through32) t) ∧
      (32 < n → n ≤ 64 → Run (code v a) W P (code v a .emit_lit_memmove_mid_memmove_move_33through64) t) := by
    intro t hs h e1 e2 e3
    have := h.cx; have := h.hl l
    have c := cn e2 e1 (by omega) (by omega)
    exact ⟨fun _ _ => mid32 (blk v a) t c (by om) (by om) fun u e c => fin (.inr rfl) h e1 e2 e3 e c,
      fun _ _ => mid64 (blk v a) t c (by om) (by om) fun u e c => fin (.inr rfl) h e1 e2 e3 e c⟩
  cases a <;> dsimp only [base, St.get] at hS <;> subst hS <;> cases v <;> dsimp only [num, St.get] at hn <;> subst hn <;>
    simp only [Sh.big, Bool.false_eq_true, false_or] at big <;>
  each_goal
    uc; xs; xj c
    · uc; xs; xj c1
      · exact (one (mid (litB_1 (by omega))) (by om) (by om) (by om)).1 (by omega)
      xj c2
      · exact (one (mid (litB_1 (by omega))) (by om) (by om) (by om)).2.1 (by omega)
      xs; xj c3
      · exact (one (mid (litB_1 (by omega))) (by om) (by om) (by om)).2.2.1 (by omega) (by omega)
      xs; xj c4
      · exact (one (mid (litB_1 (by omega))) (by om) (by om) (by om)).2.2.2.1 (by omega) (by omega)
      xs; xj c5
      · exact (one (mid (litB_1 (by omega))) (by om) (by om) (by om)).2.2.2.2 (by omega) (by omega)
      · omega
    xs; xj c1
    · uc; xs; xj c2
      · uc; xs; xj c3
        · exact (two (mid (litB_2 (by omega) (by omega))) (by om) (by om) (by om)).1 (by omega) (by omega)
        · exact .jmp ((two (mid (litB_2 (by omega) (by omega))) (by om) (by om) (by om)).2 (by omega) (by omega))
      · exact .jmp (long (mid (litB_2 (by omega) (by omega))) l k (by om) (by om) (by om))
    · first
      | (xs; exact .jmp (long (mid (litB_3 (by omega) (by omega))) l k (by om) (by om) (by om)))
      | (xs; xj c2
         · uc; xs; exact .jmp (long (mid (litB_3 (by omega) (by omega))) l k (by om) (by om) (by om))
         · xs; exact .jmp (long (mid (litB_4' (by omega))) l k (by om) (by om) (by om)))
end LitEnd
end Minlz.Encode
