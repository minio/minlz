import Minlz.Simd.Encode.RepeatAMD64
import Minlz.Simd.Encode.RepeatARM64
/-! A match at the offset for a repeat, for both CPUs. -/
namespace Minlz.SimdEnc
open Minlz.Asm
theorem repeat_ok {a : Arch} : RepeatOk a := match a with | .amd64 => repeat_amd64 | .arm64 => repeat_arm64
end Minlz.SimdEnc
