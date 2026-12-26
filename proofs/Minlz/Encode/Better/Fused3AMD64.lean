import Minlz.Encode.Better.Fused3
/-! The better level: a far copy with its literals in one operation, for amd64. -/
namespace Minlz.Encode.Better
open Minlz.Asm
set_option Elab.async false
set_option maxHeartbeats 8000000
each_case fused3_amd64 amd64 : Fused3 := by fused3_proof
end Minlz.Encode.Better
