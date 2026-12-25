import Minlz.Decode.Abi
import Minlz.ARM64.Cpu
/-! The decoders of plain blocks, proved on Verified Garbage's arm64 machine. -/
namespace Minlz.ARM64
theorem decodeBlock_vg : Decode.Decoder cpu := .of link (by whole)
#print axioms decodeBlock_vg
theorem decodeBlockDict_vg : Decode.DictDecoder cpu .dict := .of link (by whole)
#print axioms decodeBlockDict_vg
theorem decodeBlockDictBook_vg : Decode.DictDecoder cpu .book := .of link (by whole)
#print axioms decodeBlockDictBook_vg
end Minlz.ARM64
