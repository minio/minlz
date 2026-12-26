import Minlz.Simd.Encode.Search.Case
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Match)
open Minlz.Encode (at')
set_option maxHeartbeats 100000000
theorem search_pfast_w4_amd64 : SearchOk .pfast .w4 .amd64 := by psearch_case
end Minlz.SimdEnc
