import Minlz.Simd.Encode.Repeat
/-! A match at the offset for a repeat, for amd64. -/
namespace Minlz.SimdEnc
open Minlz.Asm
set_option maxHeartbeats 4000000
set_option Elab.async false
theorem repeat_amd64 : RepeatOk .amd64 := by repeat_proof Arch.amd64
end Minlz.SimdEnc
