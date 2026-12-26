import Minlz.Encode.LitCopy
/-! The copies of literals in `LitEnd`, at the end of the source. -/
namespace Minlz.Encode
open Minlz.Asm
set_option maxHeartbeats 4000000
variable {W : World} {P : St → Prop}

namespace LitEnd
/-- Where the literals come from, and how many they are. -/
@[reducible] def base : Arch → R | .amd64 => .dx | .arm64 => .f2
@[reducible] def num : Sh → R | .b | .c => .si | _ => .ax
abbrev keep : List R := [.r11, .r12, .r13, .r14, .r15, .bp, .f0, .f1, .f2, .f3]
variable {v : Sh} {a : Arch} {C : Lab → List (Ln Lab)}
abbrev Is (C : Lab → List (Ln Lab)) (a : Arch) (l : Lab) : Prop := C l = code .s a l ∨ C l = code .b a l
/-- A copy that ends at `l'`. -/
abbrev Moves (C : Lab → List (Ln Lab)) (a : Arch) (x y : Nat) (l l' : Lab) : Prop :=
  CopiesTo C (.bx :: .cx :: keep) (·.cx) (·.get (base a)) (·.ax) (·.ax) x y l l'
/-- The shapes for a phrase book use other registers here. -/
abbrev Is' (C : Lab → List (Ln Lab)) (a : Arch) (l : Lab) : Prop := Is C a l ∨ C l = code .e a l
theorem move2 (hC : Is' C a .emit_lit_memmove_memmove_move_1or2) : Moves C a 1 2 .emit_lit_memmove_memmove_move_1or2 .memmove_end_copy := by moves base
theorem move3 (hC : Is' C a .emit_lit_memmove_memmove_move_3) : Moves C a 3 3 .emit_lit_memmove_memmove_move_3 .memmove_end_copy := by moves base
theorem move8 (hC : Is C a .emit_lit_memmove_memmove_move_4through8) :
    Moves C a 4 8 .emit_lit_memmove_memmove_move_4through8 .memmove_end_copy := by moves base
theorem move16 (hC : Is C a .emit_lit_memmove_memmove_move_8through16) :
    Moves C a 8 16 .emit_lit_memmove_memmove_move_8through16 .memmove_end_copy := by moves base
theorem move32 (hC : Is C a .emit_lit_memmove_memmove_move_17through32) :
    Moves C a 17 32 .emit_lit_memmove_memmove_move_17through32 .memmove_end_copy := by moves base
theorem mid32 (hC : Is C a .emit_lit_memmove_mid_memmove_move_17through32) :
    Moves C a 17 32 .emit_lit_memmove_mid_memmove_move_17through32 .memmove_mid_end_copy := by moves base
theorem mid64 (hC : Is C a .emit_lit_memmove_mid_memmove_move_33through64) :
    Moves C a 33 64 .emit_lit_memmove_mid_memmove_move_33through64 .memmove_mid_end_copy := by moves base
theorem loop (hC : C .emit_lit_memmove_long_large_forward_sse_loop_32 = code .s .amd64 .emit_lit_memmove_long_large_forward_sse_loop_32) :
    Aligned C (fun s t => t.cx = s.bx ∧ Same keep s t) (·.cx) (·.dx) (·.ax) (·.r8)
    .emit_lit_memmove_long_large_forward_sse_loop_32 .exit := by
  aligned (·.cx), (·.ax), (·.r8)
theorem loop16 (hC : C .emit_lit_memmove_long_large_big_loop_back = code .s .arm64 .emit_lit_memmove_long_large_big_loop_back) :
    By16 C keep (·.ax) (·.r8) (·.r9) (·.r10) (·.bx) .emit_lit_memmove_long_large_big_loop_back .exit := by
  by16 (·.r10)

theorem long {S n w x : Nat} {s t : St} {hs : Bytes} (h : Mid keep W S n s t hs) (l : Lits W S s.cx n w x) (k : LitEnds keep P W S n s)
    (hS : t.get (base a) = S) (hn : t.get (num v) = n) (h1 : 64 ≤ n) : Run (code v a) W P (code v a .memmove_long) t := by
  have ⟨lo, hi, hx, src, pos, nn, wn, ap, top⟩ := l
  have cx := h.cx; have hl := h.hl l
  have c : Cp W t.cx S n n := ⟨by omega, by omega, by omega, by omega, by omega, by omega, by omega⟩
  have L := @loop (code v .amd64) (by cases v <;> rfl)
  have L16 := @loop16 (code v .arm64) (by cases v <;> rfl)
  cases a <;> dsimp only [base, St.get] at hS <;> subst hS <;> cases v <;> dsimp only [num, St.get] at hn <;> subst hn
  case amd64.s | amd64.l | amd64.b | amd64.c | amd64.d | amd64.e =>
    uc; xs; xj c1
    · refine L t.m _ _ ?_ ?_ (c.start t.m) ?_ ?_ ?_ ?_ (fun _ _ => rfl) (fun _ _ => rfl) (fun _ _ => rfl) (fun _ _ => rfl) ?_
      · exact c
      · om
      · intro i h1 h2; dsimp only at h1 h2; omega
      · om
      · om
      · om
      · exact fun u ⟨e1, e2⟩ c => .ret (h.ends l k e2 c e1)
    · omega
  all_goals
    uc; xs
    refine .jmp (L16 t.m _ ?_ ?_ ?_ ?_ ?_ ?_ ?_ ?_ ?_)
    · exact c
    · om
    · exact .start
    · om
    · om
    · om
    · om
    · om
    · exact fun u e1 e2 c => .ret (h.ends l k e2 c e1)
end LitEnd
end Minlz.Encode
