import Minlz.Decode.Ops
import Minlz.Decode.Step
/-! The blocks that copy an entry of the phrase book of up to 64 bytes. -/
namespace Minlz.Decode
open Minlz.Asm
variable {kd : Kind} {a : Arch}
set_option maxHeartbeats 1000000

theorem EntOk.ro' {W M e A} (E : EntOk W M e A) (x k : Nat) (h1 : A ≤ x) (h2 : x + k ≤ A + 64) : W.ro x k := by
  have := E.ro (x - A) k (by omega); rwa [show A + (x - A) = x by omega] at this
theorem fast_entry_1or2 : Copies .fast kd a keepF (·.r11) (·.r12) (·.r12) 1 2 .fast_entry_memmove_move_1or2 .fast_copy_done := by copies
theorem fast_entry_3 : Copies .fast kd a keepF (·.r11) (·.r12) (·.r12) 3 3 .fast_entry_memmove_move_3 .fast_copy_done := by copies
theorem fast_entry_4through8 : Copies .fast kd a keepF (·.r11) (·.r12) (·.r12) 4 8 .fast_entry_memmove_move_4through8 .fast_copy_done := by copies
theorem fast_entry_8through16 : Copies .fast kd a keepF (·.r11) (·.r12) (·.r12) 8 16 .fast_entry_memmove_move_8through16 .fast_copy_done := by copies
theorem fast_entry_17through32 : Copies .fast kd a keepF (·.r11) (·.r12) (·.r12) 17 32 .fast_entry_memmove_move_17through32 .fast_copy_done := by copies
theorem fast_entry_33through64 : Copies .fast kd a keepF (·.r11) (·.r12) (·.r12) 33 64 .fast_entry_memmove_move_33through64 .fast_copy_done := by copies
theorem remain_entry_1or2 : Copies .exact kd a keepR (·.bx) (·.dx) (·.dx) 1 2 .remain_entry_memmove_move_1or2 .remain_copy_done := by copies
theorem remain_entry_3 : Copies .exact kd a keepR (·.bx) (·.dx) (·.dx) 3 3 .remain_entry_memmove_move_3 .remain_copy_done := by copies
theorem remain_entry_4through8 : Copies .exact kd a keepR (·.bx) (·.dx) (·.dx) 4 8 .remain_entry_memmove_move_4through8 .remain_copy_done := by copies
theorem remain_entry_8through16 : Copies .exact kd a keepR (·.bx) (·.dx) (·.dx) 8 16 .remain_entry_memmove_move_8through16 .remain_copy_done := by copies
theorem remain_entry_17through32 : Copies .exact kd a keepR (·.bx) (·.dx) (·.dx) 17 32 .remain_entry_memmove_move_17through32 .remain_copy_done := by copies
theorem remain_entry_33through64 : Copies .exact kd a keepR (·.bx) (·.dx) (·.dx) 33 64 .remain_entry_memmove_move_33through64 .remain_copy_done := by copies
end Minlz.Decode
