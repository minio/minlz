import Minlz.Decode.Abi
import Minlz.AMD64.Cpu
/-! `decodeBlockAsm`, proved on Verified Garbage's x86-64 machine. -/
namespace Minlz.AMD64
theorem decodeBlock_vg : Decode.Decoder cpu := .of link (by whole)
#print axioms decodeBlock_vg
end Minlz.AMD64
