import Minlz.Decode.Blocks
/-! The loops that copy more than 64 bytes that do not overlap. amd64 stores its first and last 32 bytes apart and aligns the
stores between them; arm64 goes from the start in steps of 32 bytes, and ends with the last 32. -/
namespace Minlz.Decode
open Minlz.Asm
variable {kd : Kind}
set_option maxHeartbeats 1000000

theorem fast_litcopy_aligned : Aligned (code .fast kd .amd64) (Same keepL) (·.si) (·.r8) (·.r12) (·.r13) .fast_litcopy_longlarge_forward_sse_loop_32 .fast_litcopy_done := by
  aligned (·.si), (·.r12), (·.r13)
theorem fast_copy_aligned : Aligned (code .fast kd .amd64) (Same keepF) (·.si) (·.r11) (·.r12) (·.r15) .fast_copy_longlarge_forward_sse_loop_32 .fast_copy_done := by
  aligned (·.si), (·.r12), (·.r15)
theorem remain_litcopy_aligned : Aligned (code .exact kd .amd64) (Same keepR) (·.si) (·.r8) (·.dx) (·.r11) .remain_litcopy_longlarge_forward_sse_loop_32 .remain_litcopy_done := by
  aligned (·.si), (·.dx), (·.r11)
theorem remain_copy_aligned : Aligned (code .exact kd .amd64) (Same keepR) (·.si) (·.bx) (·.dx) (·.r12) .remain_copy_longlarge_forward_sse_loop_32 .remain_copy_done := by
  aligned (·.si), (·.dx), (·.r12)
end Minlz.Decode
