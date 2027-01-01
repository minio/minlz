import Minlz.Encode.Every
import Minlz.AMD64.Cpu
/-! Every line of the encoders of plain blocks is an instruction of Verified Garbage's x86-64 machine. This needs only the listings, so Lean can check it while it is still at the proofs. -/
namespace Minlz.AMD64
open Minlz.Encode
set_option maxHeartbeats 2000000
theorem encoders_whole : ∀ f ∈ encoders, link.Whole (f.lay cpu) (f.code cpu.arch) := by every whole
theorem dictOnly_whole : ∀ f ∈ dictOnly, link.Whole (f.lay cpu) (f.code cpu.arch) := by every whole
theorem bookOnes_whole : ∀ f ∈ bookOnes, link.Whole (f.lay cpu) (f.code cpu.arch) := by every whole
end Minlz.AMD64
