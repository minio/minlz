import Minlz.Encode.Better.Fused3
/-! The better level: a far copy with its literals in one operation, for arm64. -/
namespace Minlz.Encode.Better
open Minlz.Asm
set_option Elab.async false
set_option maxHeartbeats 8000000
each_case fused3_arm64 arm64 : Fused3 := by fused3_proof
end Minlz.Encode.Better
