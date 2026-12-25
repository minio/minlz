import Minlz.Encode.Abi
import Minlz.AMD64.Cpu
/-! The encoders of plain blocks, proved on Verified Garbage's x86-64 machine. -/
namespace Minlz.AMD64
open Minlz.Encode
theorem dictEncoders_vg : ∀ f ∈ encoders, DictEncoder cpu f := .all link (by every whole) (by fine)
#print axioms dictEncoders_vg
theorem dictOnly_vg : ∀ f ∈ dictOnly, DictEncoder cpu f := .only link (by every whole) (by fine)
#print axioms dictOnly_vg
theorem encoders_vg : ∀ f ∈ encoders, Encoder cpu f := .all link dictEncoders_vg
#print axioms encoders_vg
end Minlz.AMD64
