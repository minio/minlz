import Minlz.Simd.Encode.Abi
import Minlz.ARM64.Cpu
/-! The encoders of SIMD blocks, proved on Verified Garbage's arm64 machine. -/
namespace Minlz.ARM64
open Minlz.SimdEnc
set_option maxHeartbeats 2000000
theorem simdEncoders_vg : ∀ f ∈ encoders, Encoder cpu f := .all link (by each_simd whole) (by each_simd exact ⟨by decide, by decide, by decide, by decide, .inl rfl, Nat.zero_le _⟩)
#print axioms simdEncoders_vg
end Minlz.ARM64
