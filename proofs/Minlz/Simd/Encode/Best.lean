import Minlz.Simd.Encode.Best.W4AMD64
import Minlz.Simd.Encode.Best.W4ARM64
import Minlz.Simd.Encode.Best.W2AMD64
import Minlz.Simd.Encode.Best.W2ARM64
/-! The search for a match, for the level with the best matches: every case. -/
namespace Minlz.SimdEnc
open Minlz.Asm
variable {v : V} {a : Arch}

theorem better_search_ok : BetterOk v a := by
  cases v <;> cases a
  · exact search_w4_amd64
  · exact search_w4_arm64
  · exact search_w2_amd64
  · exact search_w2_arm64
end Minlz.SimdEnc
