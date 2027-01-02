import Minlz.Encode.All
import Minlz.Encode.Abi
import Minlz.ARM64.EncodeWhole
/-! The encoders of plain blocks, proved on Verified Garbage's arm64 machine. -/
namespace Minlz.ARM64
open Minlz.Encode
set_option maxHeartbeats 2000000
theorem dictEncoders_vg : ∀ f ∈ encoders, DictEncoder cpu f := .all link encoders_ok encoders_whole (by fine)
#print axioms dictEncoders_vg
theorem dictOnly_vg : ∀ f ∈ dictOnly, DictEncoder cpu f := .all link dictOnly_ok dictOnly_whole (by fine)
#print axioms dictOnly_vg
theorem bookOnes_vg : ∀ f ∈ bookOnes, DictEncoder cpu f := .all link bookOnes_ok bookOnes_whole (by fine)
#print axioms bookOnes_vg
theorem encoders_vg : ∀ f ∈ encoders, Encoder cpu f := .all link (by every exact ⟨by decide, rfl, rfl, rfl⟩) dictEncoders_vg
#print axioms encoders_vg
end Minlz.ARM64
