import Minlz.Encode.Abi
import Minlz.AMD64.Cpu
/-! The encoders of plain blocks, proved on Verified Garbage's x86-64 machine. -/
namespace Minlz.AMD64
open Minlz.Encode
theorem encoders_vg : ∀ f ∈ encoders, Encoder cpu f := .all link (by every whole)
#print axioms encoders_vg
end Minlz.AMD64
