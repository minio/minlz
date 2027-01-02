import Minlz.Simd.Encode.Search.FastW4
import Minlz.Simd.Encode.Search.FastW2
import Minlz.Simd.Encode.Search.MidW4
import Minlz.Simd.Encode.Search.MidW2
import Minlz.Simd.Encode.Search.DictAMD64
import Minlz.Simd.Encode.Search.DictARM64
import Minlz.Simd.Encode.Search.PfastW4AMD64
import Minlz.Simd.Encode.Search.PfastW2AMD64
import Minlz.Simd.Encode.Search.PmidW4AMD64
import Minlz.Simd.Encode.Search.PmidW2AMD64
import Minlz.Simd.Encode.Search.PDictAMD64
import Minlz.Simd.Encode.Search.PfastW4ARM64
import Minlz.Simd.Encode.Search.PfastW2ARM64
import Minlz.Simd.Encode.Search.PmidW4ARM64
import Minlz.Simd.Encode.Search.PmidW2ARM64
import Minlz.Simd.Encode.Search.PDictARM64
/-! The search for a match, for the two fastest levels: every case. -/
namespace Minlz.SimdEnc
open Minlz.Asm
variable {l : L} {v : V} {a : Arch}

/-- Whether there is such an encoder: with a dictionary, entries have 4 bytes. -/
@[reducible] def L.has : L → V → Prop | .dmid _, .w2 | .dbetter _, .w2 | .pdmid _, .w2 | .pdbetter _, .w2 => False | _, _ => True
theorem search_ok (hl : l.top = false) (hv : l.has v) : SearchOk l v a := by
  cases l
  case better => cases hl
  case dbetter => cases hl
  case pbetter => cases hl
  case pdbetter => cases hl
  case dmid zz =>
    cases v
    · cases a
      · exact search_dmid_amd64 zz
      · exact search_dmid_arm64 zz
    · exact hv.elim
  case pdmid zz =>
    cases v
    · cases a
      · exact search_pdmid_amd64 zz
      · exact search_pdmid_arm64 zz
    · exact hv.elim
  all_goals cases v <;> cases a
  · exact search_fast_w4_amd64
  · exact search_fast_w4_arm64
  · exact search_fast_w2_amd64
  · exact search_fast_w2_arm64
  · exact search_mid_w4_amd64
  · exact search_mid_w4_arm64
  · exact search_mid_w2_amd64
  · exact search_mid_w2_arm64
  · exact search_pfast_w4_amd64
  · exact search_pfast_w4_arm64
  · exact search_pfast_w2_amd64
  · exact search_pfast_w2_arm64
  · exact search_pmid_w4_amd64
  · exact search_pmid_w4_arm64
  · exact search_pmid_w2_amd64
  · exact search_pmid_w2_arm64
end Minlz.SimdEnc
