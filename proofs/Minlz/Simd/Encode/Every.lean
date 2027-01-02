import Minlz.TCB.SimdEncodeAbi
import Minlz.Omega
/-! Going through the encoders of SIMD blocks. -/
namespace Minlz.SimdEnc
/-- A property of each of the encoders. -/
macro "each_simd" t:tactic : tactic => `(tactic| (simp only [encoders, List.forall_mem_cons]; refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, fun _ h => absurd h (List.not_mem_nil)⟩ <;> $t))
end Minlz.SimdEnc
