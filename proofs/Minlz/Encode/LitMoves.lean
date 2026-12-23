import Minlz.Encode.LitCopy
/-! The copies of literals in `Lit`, where the source goes on behind them. -/
namespace Minlz.Encode
open Minlz.Asm
open Minlz.Decode (Bytes)
set_option maxHeartbeats 4000000
variable {W : World} {P : St → Prop}

namespace Lit
/-- Where the literals come from. -/
@[reducible] def base : Arch → R | .amd64 => .r8 | .arm64 => .f2
abbrev keep : Arch → List R
  | .amd64 => [.ax, .bx, .dx, .si, .di, .r14, .r15, .bp, .f0, .f1, .f2, .f3, .f4]
  | .arm64 => [.ax, .bx, .dx, .si, .di, .r8, .r15, .bp, .f0, .f1, .f3, .f4]
variable {v : Sh} {a : Arch} {C : Lab → List (Ln Lab)}
/-- What the block at `l` is: in the shape `s`, or in `b`. -/
abbrev Is (C : Lab → List (Ln Lab)) (a : Arch) (l : Lab) : Prop := C l = code .s a l ∨ C l = code .b a l
/-- A copy that ends at `l'`. -/
abbrev Moves (C : Lab → List (Ln Lab)) (a : Arch) (n w : St → Nat) (x y : Nat) (l l' : Lab) : Prop :=
  CopiesTo C (.r9 :: .cx :: keep a) (·.cx) (·.get (base a)) n w x y l l'
theorem move8 (hC : C .emit_lit_memmove_memmove_move_8 = code .b a .emit_lit_memmove_memmove_move_8 ∨ False) :
    Moves C a (·.si) (fun _ => 8) 1 8 .emit_lit_memmove_memmove_move_8 .memmove_end_copy := by moves base
theorem move16 (hC : C .emit_lit_memmove_memmove_move_8through16 = code .s a .emit_lit_memmove_memmove_move_8through16 ∨ False) :
    Moves C a (·.si) (fun _ => 16) 1 16 .emit_lit_memmove_memmove_move_8through16 .memmove_end_copy := by moves base
theorem move16' (hC : C .emit_lit_memmove_memmove_move_8through16 = code .b a .emit_lit_memmove_memmove_move_8through16 ∨ False) :
    Moves C a (·.si) (·.si) 8 16 .emit_lit_memmove_memmove_move_8through16 .memmove_end_copy := by moves base
theorem move32 (hC : Is C a .emit_lit_memmove_memmove_move_17through32) :
    Moves C a (·.si) (·.si) 17 32 .emit_lit_memmove_memmove_move_17through32 .memmove_end_copy := by moves base
theorem move64 (hC : Is C a .emit_lit_memmove_memmove_move_33through64) :
    Moves C a (·.si) (·.si) 33 64 .emit_lit_memmove_memmove_move_33through64 .memmove_end_copy := by moves base
theorem mid32 (hC : Is C a .emit_lit_memmove_mid_memmove_move_17through32) :
    Moves C a (·.si) (·.si) 17 32 .emit_lit_memmove_mid_memmove_move_17through32 .memmove_mid_end_copy := by moves base
theorem mid64 (hC : Is C a .emit_lit_memmove_mid_memmove_move_33through64) :
    Moves C a (·.si) (·.si) 33 64 .emit_lit_memmove_mid_memmove_move_33through64 .memmove_mid_end_copy := by moves base
theorem loop (hC : C .emit_lit_memmove_long_large_forward_sse_loop_32 = code .s .amd64 .emit_lit_memmove_long_large_forward_sse_loop_32) :
    Aligned C (fun s t => t.cx = s.r9 ∧ Same (keep .amd64) s t) (·.cx) (·.r8) (·.si) (·.r12)
    .emit_lit_memmove_long_large_forward_sse_loop_32 .exit := by
  aligned (·.cx), (·.si), (·.r12)
theorem loop16 (hC : C .emit_lit_memmove_long_large_big_loop_back = code .s .arm64 .emit_lit_memmove_long_large_big_loop_back) :
    By16 C (keep .arm64) (·.si) (·.r12) (·.r13) (·.r14) (·.r9) .emit_lit_memmove_long_large_big_loop_back .exit := by
  by16 (·.r14)

theorem out {u : St} (h : P u) : Run (code v a) W P (code v a .exit) u := by cases v <;> cases a <;> exact .ret h
theorem long {S n w x : Nat} {s t : St} {hs : Bytes} (h : Mid (keep a) W S n s t hs) (l : Lits W S s.cx n w x) (k : LitEnds (keep a) P W S n s)
    (hS : t.get (base a) = S) (hn : t.si = n) (h1 : 64 ≤ n) : Run (code v a) W P (code v a .memmove_long) t := by
  have ⟨lo, hi, hx, src, pos, nn, wn, ap, top⟩ := l
  have cx := h.cx; have hl := h.hl l
  subst hn
  have c : Cp W t.cx S t.si t.si := ⟨by omega, by omega, by omega, by omega, by omega, by omega, by omega⟩
  cases a <;> dsimp only [base, St.get] at hS <;> subst hS
  · rw [show code v .amd64 .memmove_long = code .s .amd64 .memmove_long by cases v <;> rfl]
    uc; xs; xj c1
    · refine loop (C := code v .amd64) (by cases v <;> rfl) t.m _ _ c (by om) (c.start t.m) (fun i h1 h2 => by dsimp only at h1 h2; omega) (by om) (by om)
        (by om) (fun _ _ => rfl) (fun _ _ => rfl) (fun _ _ => rfl) (fun _ _ => rfl) fun u ⟨e1, e2⟩ c => out (h.ends l k e2 c e1)
    · omega
  · rw [show code v .arm64 .memmove_long = code .s .arm64 .memmove_long by cases v <;> rfl]
    uc; xs
    exact .jmp (loop16 (C := code v .arm64) (by cases v <;> rfl) t.m _ c (by om) .start (by om) (by om) (by om) (by om) (by om)
      fun u e1 e2 c => out (h.ends l k e2 c e1))
end Lit
end Minlz.Encode
