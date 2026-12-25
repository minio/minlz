import Minlz.Decode.Abi
import Minlz.AMD64.Cpu
/-! The decoders of plain blocks, proved on Verified Garbage's x86-64 machine. -/
namespace Minlz.AMD64
theorem decodeBlock_vg : Decode.Decoder cpu := .of link (by whole)
#print axioms decodeBlock_vg
theorem decodeBlockDict_vg : Decode.DictDecoder cpu .dict := .of link (by whole)
#print axioms decodeBlockDict_vg
theorem decodeBlockDictBook_vg : Decode.DictDecoder cpu .book := .of link (by whole)
#print axioms decodeBlockDictBook_vg
end Minlz.AMD64
