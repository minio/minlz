import Minlz.Simd.Encode.Best.Case
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Match)
open Minlz.Encode (at')
set_option maxHeartbeats 100000000
theorem search_pdbetter_amd64 (zz : Z) : BetterOk (.pdbetter zz) .w4 .amd64 := by have zf := zz.fit; have zt := zf.2.2.2; pdbetter_case
end Minlz.SimdEnc
