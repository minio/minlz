import Minlz.Encode.BetterBook.Fused3
/-! The better level with a phrase book: a far copy with its literals in one operation, for arm64. -/
namespace Minlz.Encode.BetterBook
open Minlz.Asm
open Better (Fits Looks)
set_option Elab.async false
set_option maxHeartbeats 8000000
each_case fused3_arm64 arm64 : Fused3 := by fused3_proof
end Minlz.Encode.BetterBook
