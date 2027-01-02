import Minlz.Simd.Encode.Search.Case
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Match)
open Minlz.Encode (at')
-- Lean's own `omega`, which takes less time for the goals here.
attribute [-tactic] Minlz.Near.omega
set_option maxHeartbeats 100000000
theorem search_pfast_w2_arm64 : SearchOk .pfast .w2 .arm64 := by psearch_case
end Minlz.SimdEnc
