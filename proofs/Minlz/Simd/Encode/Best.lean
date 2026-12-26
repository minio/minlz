import Minlz.Simd.Encode.Search
import Minlz.Simd.Encode.Best.W4AMD64
import Minlz.Simd.Encode.Best.W4ARM64
import Minlz.Simd.Encode.Best.W2AMD64
import Minlz.Simd.Encode.Best.W2ARM64
import Minlz.Simd.Encode.Best.DictAMD64
import Minlz.Simd.Encode.Best.DictARM64
import Minlz.Simd.Encode.Best.PW4AMD64
import Minlz.Simd.Encode.Best.PW4ARM64
import Minlz.Simd.Encode.Best.PW2AMD64
import Minlz.Simd.Encode.Best.PW2ARM64
import Minlz.Simd.Encode.Best.PDictAMD64
import Minlz.Simd.Encode.Best.PDictARM64
/-! The search for a match, for the levels with the best matches: every case. -/
namespace Minlz.SimdEnc
open Minlz.Asm
variable {l : L} {v : V} {a : Arch}

theorem better_search_ok (hl : l.top = true) (hv : l.has v) : BetterOk l v a := by
  cases l
  case dbetter zz =>
    cases v
    · cases a
      · exact search_dbetter_amd64 zz
      · exact search_dbetter_arm64 zz
    · exact hv.elim
  case better =>
    cases v <;> cases a
    · exact search_w4_amd64
    · exact search_w4_arm64
    · exact search_w2_amd64
    · exact search_w2_arm64
  case pdbetter zz =>
    cases v
    · cases a
      · exact search_pdbetter_amd64 zz
      · exact search_pdbetter_arm64 zz
    · exact hv.elim
  case pbetter =>
    cases v <;> cases a
    · exact search_pw4_amd64
    · exact search_pw4_arm64
    · exact search_pw2_amd64
    · exact search_pw2_arm64
  all_goals cases hl
end Minlz.SimdEnc
