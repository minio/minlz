import Minlz.Decode.Abi
import Minlz.ARM64.Cpu
/-! The decoders of plain blocks, proved on Verified Garbage's arm64 machine. -/
namespace Minlz.ARM64
theorem decodeBlock_vg : Decode.Decoder cpu := .of link (by whole)
#print axioms decodeBlock_vg
theorem decodeBlockDict_vg : Decode.DictDecoder cpu .withDict := .of link (by whole)
#print axioms decodeBlockDict_vg
theorem decodeBlockDictBook_vg : Decode.DictDecoder cpu .book := .of link (by whole)
#print axioms decodeBlockDictBook_vg
theorem decodeBlockReloc_vg : Decode.DictDecoder cpu .reloc := .of link (by whole)
#print axioms decodeBlockReloc_vg
theorem decodeBlockRelocBook_vg : Decode.DictDecoder cpu .relocBook := .of link (by whole)
#print axioms decodeBlockRelocBook_vg
end Minlz.ARM64
