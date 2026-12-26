import Minlz.Simd.Encode.Best.Case
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Match)
open Minlz.Encode (at')
set_option maxHeartbeats 100000000
theorem search_pw2_amd64 : BetterOk .pbetter .w2 .amd64 := by pbetter_case
end Minlz.SimdEnc
