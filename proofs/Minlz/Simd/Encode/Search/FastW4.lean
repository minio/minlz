import Minlz.Simd.Encode.Search.Case
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Match)
open Minlz.Encode (at')
set_option maxHeartbeats 100000000
theorem search_fast_w4_amd64 : SearchOk .fast .w4 .amd64 := by search_case
theorem search_fast_w4_arm64 : SearchOk .fast .w4 .arm64 := by search_case
end Minlz.SimdEnc
