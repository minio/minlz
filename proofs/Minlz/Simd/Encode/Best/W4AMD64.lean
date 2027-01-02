import Minlz.Simd.Encode.Best.Case
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Match)
open Minlz.Encode (at')
set_option maxHeartbeats 100000000
theorem search_w4_amd64 : BetterOk .better .w4 .amd64 := by better_case
end Minlz.SimdEnc
