import Minlz.Decode.Abi
import Minlz.ARM64.Cpu
/-! `decodeBlockAsm`, proved on Verified Garbage's arm64 machine. -/
namespace Minlz.ARM64
theorem decodeBlock_vg : Decode.Decoder cpu := .of link (by whole)
#print axioms decodeBlock_vg
end Minlz.ARM64
