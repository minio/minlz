import Minlz.Encode.Better.Fused2
/-! The better level: a short copy with its literals in one operation, for arm64. -/
namespace Minlz.Encode.Better
open Minlz.Asm
set_option Elab.async false
set_option maxHeartbeats 8000000
each_case fused2_arm64 arm64 : Fused2 := by fused2_proof
end Minlz.Encode.Better
