import Minlz.TCB.EncodeAbi
import Minlz.Omega
/-! Going through the encoders of plain blocks. -/
namespace Minlz.Encode
/-- A property of each of the encoders. -/
macro "every" t:tactic : tactic => `(tactic|
  (simp only [encoders, dictOnly, bookOnes, List.forall_mem_cons]
   first
   | refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, fun _ h => absurd h (List.not_mem_nil)⟩ <;> $t
   | refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, fun _ h => absurd h (List.not_mem_nil)⟩ <;> $t
   | refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, fun _ h => absurd h (List.not_mem_nil)⟩ <;> $t))
/-- What an encoder's frame is, by computing it. -/
macro "fine" : tactic => `(tactic| (every exact ⟨by decide, by decide, by decide, by decide⟩))
end Minlz.Encode
