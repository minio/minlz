import Minlz.Simd.Encode.Repeat
/-! A match at the offset for a repeat, for arm64. -/
namespace Minlz.SimdEnc
open Minlz.Asm
set_option maxHeartbeats 4000000
set_option Elab.async false
theorem repeat_arm64 : RepeatOk .arm64 := by repeat_proof Arch.arm64
end Minlz.SimdEnc
