import Minlz.Simd.Encode.Frame
/-! The return blocks of the encoders for amd64, which have three forms without a phrase book and two with one. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Match Answer)
open Minlz.Encode (at')
set_option maxHeartbeats 4000000
-- One proof at a time: together they need more than 6 GB of memory.
set_option Elab.async false
variable {l : L} {v : V} {a : Arch} {c : C} {W : World} {src : Bytes} {H : Nat → Byte} {w N B : Nat} {z z0 : Streams}
theorem ret_fast_amd64 : Stores false (code .fast .w4 .amd64 .return) := by stores
theorem ret_dmid_amd64 (z : Z) : Stores false (code (.dmid z) .w4 .amd64 .return) := by stores
theorem ret_dbetter_amd64 (z : Z) : Stores false (code (.dbetter z) .w4 .amd64 .return) := by stores
theorem ret_pmid_amd64 : Stores true (code .pmid .w4 .amd64 .return) := by stores
theorem ret_pbetter_amd64 : Stores true (code .pbetter .w4 .amd64 .return) := by stores
end Minlz.SimdEnc
