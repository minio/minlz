import Minlz.Simd.Encode.Every
import Minlz.AMD64.Cpu
/-! Every line of the encoders of SIMD blocks is an instruction of Verified Garbage's x86-64 machine, in a file of its own as in `EncodeWhole.lean`. -/
namespace Minlz.AMD64
open Minlz.SimdEnc
set_option maxHeartbeats 2000000
theorem simdEncoders_whole : ∀ f ∈ encoders, link.Whole (f.lay cpu) (real f.l f.v cpu.arch) := by each_simd whole
end Minlz.AMD64
