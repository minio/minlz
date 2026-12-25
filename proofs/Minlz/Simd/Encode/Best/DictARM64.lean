import Minlz.Simd.Encode.Best.Case
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Match)
open Minlz.Encode (at')
set_option maxHeartbeats 100000000
theorem search_dbetter_arm64 (zz : Z) : BetterOk (.dbetter zz) .w4 .arm64 := by have zf := zz.fit; have zt := zf.2.2.2; dbetter_case
end Minlz.SimdEnc
