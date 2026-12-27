import Minlz.Decode.Tac
/-! The blocks that copy a fixed number of loads and stores, for literals and for copies that do not overlap. -/
namespace Minlz.Decode
open Minlz.Asm
variable {kd : Kind} {a : Arch}
set_option maxHeartbeats 1000000
theorem fast_lit_0_copy_memmove_move_8through16 : Copies .fast kd a keepL (·.r8) (·.r12) (fun _ => 16) 1 16 .fast_lit_0_copy_memmove_move_8through16 .fast_litcopy_done := by copies
theorem fast_lit_0_copy_memmove_move_17through32 : Copies .fast kd a keepL (·.r8) (·.r12) (·.r12) 17 32 .fast_lit_0_copy_memmove_move_17through32 .fast_litcopy_done := by copies
theorem fast_lit_0_copy_memmove_move_33through64 : Copies .fast kd a keepL (·.r8) (·.r12) (·.r12) 33 64 .fast_lit_0_copy_memmove_move_33through64 .fast_litcopy_done := by copies
theorem fast_lit_longer_copy_memmove_move_17through32 : Copies .fast kd a keepL (·.r8) (·.r12) (·.r12) 17 32 .fast_lit_longer_copy_memmove_move_17through32 .fast_litcopy_done := by copies
theorem fast_lit_longer_copy_memmove_move_33through64 : Copies .fast kd a keepL (·.r8) (·.r12) (·.r12) 33 64 .fast_lit_longer_copy_memmove_move_33through64 .fast_litcopy_done := by copies
theorem fast_copy_short_no_ol_memmove_move_8through16 : Copies .fast kd a keepF (·.r11) (·.r12) (fun _ => 16) 1 16 .fast_copy_short_no_ol_memmove_move_8through16 .fast_copy_done := by copies
theorem fast_copy_short_no_ol_memmove_move_17through32 : Copies .fast kd a keepF (·.r11) (·.r12) (·.r12) 17 32 .fast_copy_short_no_ol_memmove_move_17through32 .fast_copy_done := by copies
theorem fast_copy_short_no_ol_memmove_move_33through64 : Copies .fast kd a keepF (·.r11) (·.r12) (·.r12) 33 64 .fast_copy_short_no_ol_memmove_move_33through64 .fast_copy_done := by copies
theorem fast_copy_short_memmove_move_8through16 : Copies .fast kd a keepF (·.r11) (·.r12) (fun _ => 16) 1 16 .fast_copy_short_memmove_move_8through16 .fast_copy_done := by copies
theorem fast_copy_short_memmove_move_17through32 : Copies .fast kd a keepF (·.r11) (·.r12) (·.r12) 17 32 .fast_copy_short_memmove_move_17through32 .fast_copy_done := by copies
theorem fast_copy_short_memmove_move_33through64 : Copies .fast kd a keepF (·.r11) (·.r12) (·.r12) 33 64 .fast_copy_short_memmove_move_33through64 .fast_copy_done := by copies
theorem remain_lit_0_copy_memmove_move_1or2 : Copies .exact kd a keepR (·.r8) (·.dx) (·.dx) 1 2 .remain_lit_0_copy_memmove_move_1or2 .remain_litcopy_done := by copies
theorem remain_lit_0_copy_memmove_move_3 : Copies .exact kd a keepR (·.r8) (·.dx) (·.dx) 3 3 .remain_lit_0_copy_memmove_move_3 .remain_litcopy_done := by copies
theorem remain_lit_0_copy_memmove_move_4through8 : Copies .exact kd a keepR (·.r8) (·.dx) (·.dx) 4 8 .remain_lit_0_copy_memmove_move_4through8 .remain_litcopy_done := by copies
theorem remain_lit_0_copy_memmove_move_8through16 : Copies .exact kd a keepR (·.r8) (·.dx) (·.dx) 8 16 .remain_lit_0_copy_memmove_move_8through16 .remain_litcopy_done := by copies
theorem remain_lit_0_copy_memmove_move_17through32 : Copies .exact kd a keepR (·.r8) (·.dx) (·.dx) 17 32 .remain_lit_0_copy_memmove_move_17through32 .remain_litcopy_done := by copies
theorem remain_lit_0_copy_memmove_move_33through64 : Copies .exact kd a keepR (·.r8) (·.dx) (·.dx) 33 64 .remain_lit_0_copy_memmove_move_33through64 .remain_litcopy_done := by copies
theorem remain_lit_longer_copy_memmove_move_17through32 : Copies .exact kd a keepR (·.r8) (·.dx) (·.dx) 17 32 .remain_lit_longer_copy_memmove_move_17through32 .remain_litcopy_done := by copies
theorem remain_lit_longer_copy_memmove_move_33through64 : Copies .exact kd a keepR (·.r8) (·.dx) (·.dx) 33 64 .remain_lit_longer_copy_memmove_move_33through64 .remain_litcopy_done := by copies
theorem remain_copy_short_no_ol_memmove_move_4through8 : Copies .exact kd a keepR (·.bx) (·.dx) (·.dx) 4 8 .remain_copy_short_no_ol_memmove_move_4through8 .remain_copy_done := by copies
theorem remain_copy_short_no_ol_memmove_move_8through16 : Copies .exact kd a keepR (·.bx) (·.dx) (·.dx) 8 16 .remain_copy_short_no_ol_memmove_move_8through16 .remain_copy_done := by copies
theorem remain_copy_short_no_ol_memmove_move_17through32 : Copies .exact kd a keepR (·.bx) (·.dx) (·.dx) 17 32 .remain_copy_short_no_ol_memmove_move_17through32 .remain_copy_done := by copies
theorem remain_copy_short_no_ol_memmove_move_33through64 : Copies .exact kd a keepR (·.bx) (·.dx) (·.dx) 33 64 .remain_copy_short_no_ol_memmove_move_33through64 .remain_copy_done := by copies
theorem remain_copy_short_memmove_move_1or2 : Copies .exact kd a keepR (·.bx) (·.dx) (·.dx) 1 2 .remain_copy_short_memmove_move_1or2 .remain_copy_done := by copies
theorem remain_copy_short_memmove_move_3 : Copies .exact kd a keepR (·.bx) (·.dx) (·.dx) 3 3 .remain_copy_short_memmove_move_3 .remain_copy_done := by copies
theorem remain_copy_short_memmove_move_4through8 : Copies .exact kd a keepR (·.bx) (·.dx) (·.dx) 4 8 .remain_copy_short_memmove_move_4through8 .remain_copy_done := by copies
theorem remain_copy_short_memmove_move_8through16 : Copies .exact kd a keepR (·.bx) (·.dx) (·.dx) 8 16 .remain_copy_short_memmove_move_8through16 .remain_copy_done := by copies
theorem remain_copy_short_memmove_move_17through32 : Copies .exact kd a keepR (·.bx) (·.dx) (·.dx) 17 32 .remain_copy_short_memmove_move_17through32 .remain_copy_done := by copies
theorem remain_copy_short_memmove_move_33through64 : Copies .exact kd a keepR (·.bx) (·.dx) (·.dx) 33 64 .remain_copy_short_memmove_move_33through64 .remain_copy_done := by copies
end Minlz.Decode
