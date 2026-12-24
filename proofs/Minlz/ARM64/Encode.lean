import Minlz.Encode.Abi
import Minlz.ARM64.Cpu
/-! The encoders of plain blocks, proved on Verified Garbage's arm64 machine. -/
namespace Minlz.ARM64
open Minlz.Encode
theorem encoders_vg : ∀ f ∈ encoders, Encoder cpu f := .all link (by every whole)
#print axioms encoders_vg
end Minlz.ARM64
