import Minlz.Simd.Encode.Abi
import Minlz.AMD64.SimdEncodeWhole
/-! The encoders of SIMD blocks, proved on Verified Garbage's x86-64 machine. -/
namespace Minlz.AMD64
open Minlz.SimdEnc
set_option maxHeartbeats 2000000
theorem simdEncoders_vg : ∀ f ∈ encoders, Encoder cpu f := .all link simdEncoders_whole (by each_simd exact ⟨by decide, by decide, by decide, by decide, .inl rfl, Nat.zero_le _⟩)
#print axioms simdEncoders_vg
end Minlz.AMD64
