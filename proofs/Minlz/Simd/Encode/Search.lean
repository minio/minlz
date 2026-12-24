import Minlz.Simd.Encode.Search.FastW4
import Minlz.Simd.Encode.Search.FastW2
import Minlz.Simd.Encode.Search.MidW4
import Minlz.Simd.Encode.Search.MidW2
/-! The search for a match, for the two fastest levels: every case. -/
namespace Minlz.SimdEnc
open Minlz.Asm
variable {l : L} {v : V} {a : Arch}

theorem search_ok (hl : l ≠ .better) : SearchOk l v a := by
  cases l
  case better => exact absurd rfl hl
  all_goals cases v <;> cases a
  · exact search_fast_w4_amd64
  · exact search_fast_w4_arm64
  · exact search_fast_w2_amd64
  · exact search_fast_w2_arm64
  · exact search_mid_w4_amd64
  · exact search_mid_w4_arm64
  · exact search_mid_w2_amd64
  · exact search_mid_w2_arm64
end Minlz.SimdEnc
