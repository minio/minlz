import Minlz.Simd.Encode.Search.Case
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Match)
open Minlz.Encode (at')
-- Lean's own `omega`, which takes less time for the goals here.
attribute [-tactic] Minlz.Near.omega
set_option maxHeartbeats 100000000
theorem search_dmid_amd64 (zz : Z) : SearchOk (.dmid zz) .w4 .amd64 := by have zf := zz.fit; dsearch_case
end Minlz.SimdEnc
