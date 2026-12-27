import Minlz.Encode.Better.Fused2
/-! The better level: a short copy with its literals in one operation, for amd64. -/
namespace Minlz.Encode.Better
open Minlz.Asm
set_option Elab.async false
set_option maxHeartbeats 8000000
each_case fused2_amd64 amd64 : Fused2 := by fused2_proof
end Minlz.Encode.Better
