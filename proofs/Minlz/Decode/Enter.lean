import Minlz.Decode.Ops
import Minlz.Decode.Step
/-! The blocks that copy an entry of the phrase book, which is in a buffer of its own: one of the fixed sizes, and 64 bytes at once. -/
namespace Minlz.Decode
open Minlz.Asm
variable {a : Arch}
set_option maxHeartbeats 1000000

/-- `n` bytes from `S`, where 64 may be read, to `D`, where there is room for `w`. -/
structure Cpe (W : World) (D S n w : Nat) : Prop where
  lo : W.lo ≤ D
  hi : D + w ≤ W.hi
  pos : 0 < n
  le : n ≤ w ∧ w ≤ 64
  ro : ∀ x k, S ≤ x → x + k ≤ S + 64 → W.ro x k
  off : S + 64 ≤ W.lo ∨ W.hi ≤ S
  top : D + w < 281474976710656 ∧ S + 64 < 281474976710656
theorem EntOk.ro' {W M e A} (E : EntOk W M e A) (x k : Nat) (h1 : A ≤ x) (h2 : x + k ≤ A + 64) : W.ro x k := by
  have := E.ro (x - A) k (by omega); rwa [show A + (x - A) = x by omega] at this

set_option hygiene false in
/-- `x1`, for a load from the entry too: `ro` says that it may be read. -/
macro "xe" : tactic => `(tactic|
  (refine Run.i ?_ ?_
   · first | exact trivial | exact Option.some_ne_none _ | (run_ok; nw; first | exact .inr (.inr (ro _ _ (by omega) (by omega))) | omega)
   run_next
   nw))
set_option hygiene false in
/-- `xm`, with `xe`. -/
macro "xme" : tactic => `(tactic|
  repeat (xe; try (refine Run.cut (Pt.st hP ?_ ?_ ?_) ?_
                   · omega
                   · omega
                   · src_eq
                   intro m hP; dsimp only)))

/-- The code from `l` copies an entry of `n` bytes, between `x` and `y`, from `S` to `si`, and goes on at `l'`. -/
abbrev Enters (a : Arch) (keep : List R) (S n : St → Nat) (x y : Nat) (l l' : Lab) : Prop :=
  ∀ {W : World} {Q : St → Prop} (s : St), Cpe W s.si (S s) (n s) (n s) → x ≤ n s → n s ≤ y →
    (∀ t, Same keep s t → Cpd W s.m t.m s.si (S s) (n s) → Run (code .book a) W Q (code .book a l') t) → Run (code .book a) W Q (code .book a l) s
set_option hygiene false in
macro "enters" S:term "," n:term : tactic => `(tactic|
  (intro W Q s c h1 h2 k
   obtain ⟨lo, hi, n0, nw, ro, off, top⟩ := c
   dsimp only at *
   cases a <;>
   · have hP : Pt s.m s.m (fun i => s.m (i - s.si + $S s)) s.si (s.si + $n s) (fun _ => False) := .start
     dsimp only at hP; uc; xme
     refine .jmp (k _ (by same) (Cpd.of hP lo hi fun i a b => ?_))
     omega))
theorem fast_entry_1or2 : Enters a keepF (·.r11) (·.r12) 1 2 .fast_entry_memmove_move_1or2 .fast_copy_done := by enters (·.r11), (·.r12)
theorem fast_entry_3 : Enters a keepF (·.r11) (·.r12) 3 3 .fast_entry_memmove_move_3 .fast_copy_done := by enters (·.r11), (·.r12)
theorem fast_entry_4through8 : Enters a keepF (·.r11) (·.r12) 4 8 .fast_entry_memmove_move_4through8 .fast_copy_done := by enters (·.r11), (·.r12)
theorem fast_entry_8through16 : Enters a keepF (·.r11) (·.r12) 8 16 .fast_entry_memmove_move_8through16 .fast_copy_done := by enters (·.r11), (·.r12)
theorem fast_entry_17through32 : Enters a keepF (·.r11) (·.r12) 17 32 .fast_entry_memmove_move_17through32 .fast_copy_done := by enters (·.r11), (·.r12)
theorem fast_entry_33through64 : Enters a keepF (·.r11) (·.r12) 33 64 .fast_entry_memmove_move_33through64 .fast_copy_done := by enters (·.r11), (·.r12)
theorem remain_entry_1or2 : Enters a keepR (·.bx) (·.dx) 1 2 .remain_entry_memmove_move_1or2 .remain_copy_done := by enters (·.bx), (·.dx)
theorem remain_entry_3 : Enters a keepR (·.bx) (·.dx) 3 3 .remain_entry_memmove_move_3 .remain_copy_done := by enters (·.bx), (·.dx)
theorem remain_entry_4through8 : Enters a keepR (·.bx) (·.dx) 4 8 .remain_entry_memmove_move_4through8 .remain_copy_done := by enters (·.bx), (·.dx)
theorem remain_entry_8through16 : Enters a keepR (·.bx) (·.dx) 8 16 .remain_entry_memmove_move_8through16 .remain_copy_done := by enters (·.bx), (·.dx)
theorem remain_entry_17through32 : Enters a keepR (·.bx) (·.dx) 17 32 .remain_entry_memmove_move_17through32 .remain_copy_done := by enters (·.bx), (·.dx)
theorem remain_entry_33through64 : Enters a keepR (·.bx) (·.dx) 33 64 .remain_entry_memmove_move_33through64 .remain_copy_done := by enters (·.bx), (·.dx)
end Minlz.Decode
