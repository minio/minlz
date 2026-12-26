import Minlz.Simd.Encode.Frame
/-! The return blocks of the encoders for arm64, which have four forms without a phrase book and three with one. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Match Answer)
open Minlz.Encode (at')
set_option maxHeartbeats 4000000
-- One proof at a time: together they need more than 6 GB of memory.
set_option Elab.async false
variable {l : L} {v : V} {a : Arch} {c : C} {W : World} {src : Bytes} {H : Nat → Byte} {w N B : Nat} {z z0 : Streams}
theorem ret_fast_arm64 : Stores false (code .fast .w4 .arm64 .return) := by stores
theorem ret_mid_arm64 : Stores false (code .mid .w4 .arm64 .return) := by stores
theorem ret_dmid_arm64 (z : Z) : Stores false (code (.dmid z) .w4 .arm64 .return) := by stores
theorem ret_dbetter_arm64 (z : Z) : Stores false (code (.dbetter z) .w4 .arm64 .return) := by stores
theorem ret_pfast_arm64 : Stores true (code .pfast .w4 .arm64 .return) := by stores
theorem ret_pmid_arm64 : Stores true (code .pmid .w4 .arm64 .return) := by stores
theorem ret_pbetter_arm64 : Stores true (code .pbetter .w4 .arm64 .return) := by stores
end Minlz.SimdEnc
