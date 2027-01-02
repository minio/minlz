import minlz_gen
import internal.pivco.tree.tree_gen
import Minlz.TCB.AMD64.Abi
import Minlz.TCB.AMD64.Cpu
import Minlz.TCB.AMD64.Op
import Minlz.TCB.ARM64.Abi
import Minlz.TCB.ARM64.Cpu
import Minlz.TCB.Block
import Minlz.TCB.Count
import Minlz.TCB.CountAbi
import Minlz.TCB.Cpu
import Minlz.TCB.DecodeAbi
import Minlz.TCB.Dict
import Minlz.TCB.Encode
import Minlz.TCB.EncodeAbi
import Minlz.TCB.EncodePhrases
import Minlz.TCB.Format.File
import Minlz.TCB.Go.Calls
import Minlz.TCB.Go.Simd
import Minlz.TCB.Go.SimdEncode
import Minlz.TCB.Helpers
import Minlz.TCB.Histogram
import Minlz.TCB.Huffman
import Minlz.TCB.HuffmanAbi
import Minlz.TCB.HuffmanEncode
import Minlz.TCB.HuffmanTables
import Minlz.TCB.HuffmanTree
import Minlz.TCB.Jobs
import Minlz.TCB.Phrases
import Minlz.TCB.Run
import Minlz.TCB.SearchTable
import Minlz.TCB.Simd
import Minlz.TCB.SimdAbi
import Minlz.TCB.SimdDict
import Minlz.TCB.SimdEncode
import Minlz.TCB.SimdEncodeAbi
import Minlz.TCB.SimdEncodePhrases
import Minlz.TCB.SimdEntAbi
import Minlz.TCB.SimdRunAbi
import Minlz.TCB.Values
import Minlz.Decode.Code
import Minlz.Encode.Routines
import Minlz.Encode.AMD64.HelperCode
import Minlz.Encode.Fast.Code
import Minlz.Encode.Mid.Code
import Minlz.Encode.Better.Code
import Minlz.Encode.MidBook.Code
import Minlz.Encode.BetterBook.Code
import Minlz.Simd.AMD64.Code
import Minlz.Simd.AVX512.Code
import Minlz.Simd.ARM64.Code
import Minlz.Simd.Count.AMD64.Code
import Minlz.Simd.Count.AMD64.RecordCode
import Minlz.Simd.Count.AVX512.Code
import Minlz.Simd.Count.AVX512.RecordCode
import Minlz.Simd.Count.ARM64.Code
import Minlz.Simd.Count.ARM64.RecordCode
import Minlz.Simd.Encode.Routines
import Minlz.Simd.Encode.Code
import Minlz.Huffman.ARM64.Code
import Minlz.Huffman.ARM64.EncodeCode
import Minlz.Huffman.AMD64.Code
import Minlz.Huffman.AMD64.EncodeCode
import Minlz.Huffman.AVX512.Code
import Minlz.Huffman.AVX512.EncodeCode
import Minlz.Huffman.AVX512.HistCode
import Minlz.Search.Code
/-! What check.py's proofs prove, in full. No proof is imported here, so that none can change how a statement reads. Lean compiles this file, and then Proved.lean has Lean's kernel compare each statement with
what the theorem of that name states, so that neither can change without the other. The definitions in the statements are under "What to trust" in README.md: a change to one of those changes what is proved, and
this file does not show it. It follows check/Statements.lean of lz4's proofs (pierrec/lz4#371). -/

/-- Says what a theorem states, and after `given` which axioms it may rest on besides Lean's three standard ones. Proved.lean reads the two definitions that this makes. -/
syntax "proved " ident " : " term (" given " ident,+)? : command
macro_rules
  | `(proved $t : $s) => `(def $(Lean.mkIdent (`stated ++ t.getId)) : Prop := $s)
  | `(proved $t : $s given $ts,*) => do
    let names ← ts.getElems.mapM fun a => `(``$a)
    `(def $(Lean.mkIdent (`stated ++ t.getId)) : Prop := $s
      def $(Lean.mkIdent (`given ++ t.getId)) : List Lean.Name := [$names,*])

/-! ## AMD64
The namespaces are opened, not entered, so that a name that two of them have is ambiguous here. -/
section
open Minlz Minlz.AMD64

/-! ### Blocks: the decoders -/
section
proved Minlz.AMD64.decodeBlock_vg : Decode.Decoder cpu
proved Minlz.AMD64.decodeBlockDict_vg : Decode.DictDecoder cpu .withDict
proved Minlz.AMD64.decodeBlockDictBook_vg : Decode.DictDecoder cpu .book
proved Minlz.AMD64.decodeBlockReloc_vg : Decode.DictDecoder cpu .reloc
proved Minlz.AMD64.decodeBlockRelocBook_vg : Decode.DictDecoder cpu .relocBook
end

/-! ### Blocks: the encoders -/
section
open Minlz.Encode
proved Minlz.AMD64.dictEncoders_vg : ∀ f ∈ encoders, DictEncoder cpu f
proved Minlz.AMD64.dictOnly_vg : ∀ f ∈ dictOnly, DictEncoder cpu f
proved Minlz.AMD64.bookOnes_vg : ∀ f ∈ bookOnes, DictEncoder cpu f
proved Minlz.AMD64.encoders_vg : ∀ f ∈ encoders, Encoder cpu f
end

/-! ### Blocks: the six small functions of the encoders -/
section
open Minlz.Asm Minlz.Huffman Minlz.Encode Minlz.Encode.Helper
open VG (Mem Addr)
proved Minlz.AMD64.emitLiteral_vg : ∀ (v : cpu.State) (dst lit : Addr) (z n : Nat) (x y w : BitVec 64),
    (emitLiteral dst lit z n x y w).Done cpu (helpLay 6) EmitLiteral.code .entry v
proved Minlz.AMD64.emitRepeat_vg : ∀ (v : cpu.State) (dst : Addr) (z n : Nat) (x y : BitVec 64),
    (emitRepeat dst z n x y).Done cpu (helpLay 4) EmitRepeat.code .entry v
proved Minlz.AMD64.emitCopy_vg : ∀ (v : cpu.State) (dst : Addr) (z off n : Nat) (x y : BitVec 64),
    (emitCopy dst z off n x y).Done cpu (helpLay 5) EmitCopy.code .entry v
proved Minlz.AMD64.emitCopyLits2_vg : ∀ (v : cpu.State) (dst lits : Addr) (z k off n : Nat) (x y w : BitVec 64),
    (emitCopyLits2 dst lits z k off n x y w).Done cpu (helpLay 8) EmitCopyLits2.code .entry v
proved Minlz.AMD64.emitCopyLits3_vg : ∀ (v : cpu.State) (dst lits : Addr) (z k off n : Nat) (x y w : BitVec 64),
    (emitCopyLits3 dst lits z k off n x y w).Done cpu (helpLay 8) EmitCopyLits3.code .entry v
proved Minlz.AMD64.matchLen_vg : ∀ (v : cpu.State) (a b : Addr) (n : Nat) (x y w : BitVec 64),
    (matchLen a b n x y w).Done cpu (helpLay 6) Helper.MatchLen.code .entry v
end

/-! ### SIMD blocks: the encoders -/
section
open Minlz.SimdEnc
proved Minlz.AMD64.simdEncoders_vg : ∀ f ∈ encoders, Encoder cpu f
end

/-! ### SIMD blocks: the loops that run the operations -/
section
open Minlz.Asm Minlz.Simd
open VG (Mem Addr)
proved Minlz.AMD64.simdExec_vg : ∀ (v : cpu.State) (a : Call) (esc : Bool),
    Pre v.mem v.rd v.wr (cpu.sp v + 24) a [(v.syms "simdOffTab", 1024), (v.syms "simdPatternTab", 1056)] →
    Tables v.mem (v.syms "simdOffTab") (v.syms "simdPatternTab") →
    a.nraw = none →
    (esc = false → (a.fin v.mem).esc = 0) →
    (cpu.sp v).toNat + 24 < 2 ^ 64 →
    cpu.Runs (lay a 24 32 simdSym) (Simd.AMD64.code false a.flat a.delta esc) (fun t => Done v.mem (cpu.mem t) (cpu.sp v + 24) a ∧ cpu.Kept v t) .entry v
proved Minlz.AMD64.simdRun_vg : ∀ (v : cpu.State) (a : Run.Call) (esc : Bool),
    let L := runLay a.flat; let P := cpu.sp v + BitVec.ofNat 64 L.sp
    Run.Pre v.mem v.rd v.wr (L.frame (cpu.sp v)) L.low P a [(v.syms "simdOffTab", 1024), (v.syms "simdPatternTab", 1056)] → Tables v.mem (v.syms "simdOffTab") (v.syms "simdPatternTab") →
    (cpu.sp v).toNat + L.sp < 2 ^ 64 → cpu.Runs L (Simd.AMD64.code true a.flat a.delta esc) (fun t => Run.Done v.mem (cpu.mem t) (L.frame (cpu.sp v)) P a ∧ cpu.Kept v t) .entry v
proved Minlz.AMD64.simdExecEnt_vg : ∀ (v : cpu.State) (a : Ent.Call),
    let r := a.cont.isSome; let P := cpu.sp v + BitVec.ofNat 64 (entSp r)
    Ent.Pre v.mem v.rd v.wr P a [(v.syms "simdOffTab", 1024), (v.syms "simdPatternTab", 1056)] (entFr r (cpu.sp v)) (if r then 80 else 0) → Tables v.mem (v.syms "simdOffTab") (v.syms "simdPatternTab") →
    (cpu.sp v).toNat + entSp r < 2 ^ 64 → a.nraw = none →
    cpu.Runs (Ent.lay (entSp r) 32 simdSym) (Simd.AMD64.ent r a.flat a.delta) (fun t => Ent.Done v.mem (cpu.mem t) P a (entFr r (cpu.sp v)) ∧ cpu.Kept v t) .entry v
end

/-! ### SIMD blocks: the same with AVX-512 -/
section
open Minlz.Asm Minlz.Simd
open Minlz.Simd.AVX512 (Esc)
open VG (Mem Addr)
proved Minlz.AMD64.simdExec512_vg : ∀ (v : cpu.State) (a : Call) (esc : Esc) (k : Nat),
    let L := execLay512 a esc; let P := cpu.sp v + BitVec.ofNat 64 L.sp
    let tabs := tabs512 (v.syms "simdOffTab") (v.syms "simdPermTab") (v.syms "simdLowByteTab") (v.syms "simdIotaTab"); let fr := [⟨cpu.sp v, 8 * L.slots⟩, ⟨P + 24, 32⟩]
    Pre v.mem v.rd v.wr P a tabs fr L.sp → Tables512 v.mem (v.syms "simdOffTab") (v.syms "simdPermTab") (v.syms "simdLowByteTab") (v.syms "simdIotaTab") → a.nraw = some k →
    (esc = .no → (a.fin v.mem).esc = 0) → (v.mem.readW (a.st + 16) 64).toNat < 2 ^ 32 → (cpu.sp v).toNat + L.sp < 2 ^ 64 →
    cpu.Runs L (Simd.AVX512.code false a.flat a.delta esc) (fun t => Done v.mem (cpu.mem t) P a fr ∧ cpu.Kept v t) .entry v
proved Minlz.AMD64.simdRun512_vg : ∀ (v : cpu.State) (a : Run.Call) (esc : Esc),
    let L := runLay512 esc; let P := cpu.sp v + BitVec.ofNat 64 L.sp
    let tabs := tabs512 (v.syms "simdOffTab") (v.syms "simdPermTab") (v.syms "simdLowByteTab") (v.syms "simdIotaTab")
    Run.Pre v.mem v.rd v.wr (L.frame (cpu.sp v)) L.low P a tabs → Tables512 v.mem (v.syms "simdOffTab") (v.syms "simdPermTab") (v.syms "simdLowByteTab") (v.syms "simdIotaTab") →
    (v.mem.readW (a.st + 16) 64).toNat < 2 ^ 32 → (cpu.sp v).toNat + L.sp < 2 ^ 64 →
    cpu.Runs L (Simd.AVX512.code true a.flat a.delta esc) (fun t => Run.Done v.mem (cpu.mem t) (L.frame (cpu.sp v)) P a ∧ cpu.Kept v t) .entry v
proved Minlz.AMD64.simdExecEnt512_vg : ∀ (v : cpu.State) (a : Ent.Call) (nr : Nat),
    let P := cpu.sp v + BitVec.ofNat 64 1200
    let tabs := tabs512 (v.syms "simdOffTab") (v.syms "simdPermTab") (v.syms "simdLowByteTab") (v.syms "simdIotaTab") ++ [(v.syms "simdEntTab", 192)]
    Ent.Pre v.mem v.rd v.wr P a tabs (Ent.fr512 (cpu.sp v)) 1200 → Tables512 v.mem (v.syms "simdOffTab") (v.syms "simdPermTab") (v.syms "simdLowByteTab") (v.syms "simdIotaTab") →
    EntTabOk512 (fun i => (v.mem (v.syms "simdEntTab" + BitVec.ofNat 64 i)).toNat) → a.nraw = some nr → a.cont = none → (v.mem.readW (a.st + 16) 64).toNat < 2 ^ 32 → (cpu.sp v).toNat + 1200 < 2 ^ 64 →
    cpu.Runs (Ent.lay512 entSym512) (Simd.AVX512.ent false a.flat a.delta) (fun t => Ent.Done v.mem (cpu.mem t) P a (Ent.fr512 (cpu.sp v)) ∧ cpu.Kept v t) .entry v
end

/-! ### SIMD blocks: the functions that count -/
section
open Minlz.Asm Minlz.Simd Minlz.Simd.Count
proved Minlz.AMD64.simdStats_vg : ∀ (v : cpu.State) (g : Fn) (b : VG.Addr) (n : Nat),
    Pre Simd.Count.AMD64.form 32 g v.mem v.rd v.wr (cpu.sp v + 8) b n (statsTab v g) →
    (g = .ent → EntTabOk fun i => (v.mem (v.syms "simdEntStatsTab" + BitVec.ofNat 64 i)).toNat) →
    (cpu.sp v).toNat + 8 < 2 ^ 64 →
    cpu.Runs (lay 32 (statsSym g)) (Simd.Count.AMD64.code g) (fun t => Done Simd.Count.AMD64.form g v.mem (cpu.mem t) (cpu.sp v + 8) b n ∧ cpu.Kept v t) .entry v
proved Minlz.AMD64.simdStatsAVX512_vg : ∀ (v : cpu.State) (g : Fn) (b : VG.Addr) (n : Nat),
    Pre Simd.Count.AMD64.form 1 g v.mem v.rd v.wr (cpu.sp v + 8) b n →
    (cpu.sp v).toNat + 8 < 2 ^ 64 →
    cpu.Runs (lay 0) (Simd.Count.AVX512.code g) (fun t => Done Simd.Count.AMD64.form g v.mem (cpu.mem t) (cpu.sp v + 8) b n ∧ cpu.Kept v t) .entry v
proved Minlz.AMD64.simdCount_vg : ∀ (v : cpu.State) (g : Part) (c b : VG.Addr) (len : Nat),
    Record.Pre g v.mem v.rd v.wr (cpu.sp v + 8) c b len →
    (cpu.sp v).toNat + 8 < 2 ^ 64 →
    cpu.Runs (Record.lay 32) (Simd.Count.AMD64.Record.code g) (fun t => Record.Done g v.mem (cpu.mem t) c b len ∧ cpu.Kept v t) .entry v
proved Minlz.AMD64.simdCountAVX512_vg : ∀ (v : cpu.State) (g : Part) (c b : VG.Addr) (len : Nat),
    Record.Pre g v.mem v.rd v.wr (cpu.sp v + 8) c b len →
    (cpu.sp v).toNat + 8 < 2 ^ 64 →
    cpu.Runs (Record.lay 0) (Simd.Count.AVX512.Record.code g) (fun t => Record.Done g v.mem (cpu.mem t) c b len ∧ cpu.Kept v t) .entry v
end

/-! ### Huffman blocks: the decoders -/
section
open Minlz.Asm Minlz.Huffman
open VG (Mem Addr)
proved Minlz.AMD64.execAVX2_vg : ∀ (v : cpu.State) (a : Call),
    Pre v.mem v.rd v.wr (huffLay.frame (cpu.sp v)) huffLay.low (cpu.sp v + BitVec.ofNat 64 huffLay.sp) a [(v.syms "avx2DecTab", 9568)] →
    HuffTable v.mem (v.syms "avx2DecTab") →
    (cpu.sp v).toNat + 32 < 2 ^ 64 →
    cpu.Runs huffLay Huffman.AMD64.code (fun t => Done v.mem (cpu.mem t) (huffLay.frame (cpu.sp v)) (cpu.sp v + BitVec.ofNat 64 huffLay.sp) a ∧ cpu.Kept v t) .entry v
proved Minlz.AMD64.execAVX512_vg : ∀ (v : cpu.State) (a : Call),
    Pre v.mem v.rd v.wr [] 0 (cpu.sp v + 8) a (huffTabs512 v) →
    HuffTables512 v.mem (v.syms "decTernMask") (v.syms "decPeriodic") (v.syms "decNatShuf") (v.syms "decNatCtrl") →
    (cpu.sp v).toNat + 8 < 2 ^ 64 →
    cpu.Runs huffLay512 Huffman.AVX512.code (fun t => Done v.mem (cpu.mem t) [] (cpu.sp v + 8) a ∧ cpu.Kept v t) .entry v
end

/-! ### Huffman blocks: the encoders' parts -/
section
open Minlz.Asm Minlz.Huffman Minlz.Huffman.AMD64
open VG (Mem Addr)
proved Minlz.AMD64.gatherAVX2_vg : ∀ (v : cpu.State) (ranks src s2r : Addr) (n : Nat),
    (gather 1 ranks src s2r n).Done cpu gatherLay Gather.code .entry v
proved Minlz.AMD64.partFullAVX2_vg : ∀ (v : cpu.State) (ranks right bm : Addr) (n thr : Nat) (w : BitVec 64),
    (partFull ranks right bm n (n + 15) ((n + 7) / 8 + 1) thr w [(v.syms "avx2EncTab", 54688)] fun mem => 0 < n ∧ Partition.TabOk (buf mem (v.syms "avx2EncTab"))).Done cpu (partLay 5) PartFull.code .entry v
proved Minlz.AMD64.partRightAVX2_vg : ∀ (v : cpu.State) (ranks right bm : Addr) (n thr : Nat) (w : BitVec 64),
    (partRight ranks right bm n (n + 15) ((n + 7) / 8 + 1) thr w [(v.syms "avx2EncTab", 54688)] fun mem => 0 < n ∧ Partition.TabOk (buf mem (v.syms "avx2EncTab"))).Done cpu (partLay 5) PartRight.code .entry v
proved Minlz.AMD64.partNoneAVX2_vg : ∀ (v : cpu.State) (ranks bm : Addr) (n thr : Nat) (w : BitVec 64),
    (partNone ranks bm n ((n + 7) / 8 + 1) thr w [(v.syms "avx2EncTab", 54688)] fun mem => 0 < n ∧ Partition.TabOk (buf mem (v.syms "avx2EncTab"))).Done cpu (partLay 4) PartNone.code .entry v
proved Minlz.AMD64.packAVX2_vg : ∀ (v : cpu.State) (dst ranks : Addr) (n a b d base : Nat) (w : BitVec 64),
    (pack dst ranks n a b d base w [(v.syms "avx2EncTab", 54688)] fun mem => 12 ≤ dst.toNat ∧ Pack.PackOk (buf mem (v.syms "avx2EncTab"))).Done cpu (encLay 0 8 0 32 6 false encSym) Pack.code .entry v
proved Minlz.AMD64.gatherAVX512_vg : ∀ (v : cpu.State) (ranks src s2r : Addr) (n : Nat),
    (gather 1 ranks src s2r n).Done cpu (encLay512 4 true fun _ => none) AVX512.Gather.code .entry v
proved Minlz.AMD64.partFullAVX512_vg : ∀ (v : cpu.State) (ranks right bm : Addr) (n thr : Nat) (w : BitVec 64),
    (partFull ranks right bm n (n + 63) ((n + 7) / 8 + 7) thr w [] fun _ => True).Done cpu (encLay512 5 true fun _ => none) AVX512.PartFull.code .entry v
proved Minlz.AMD64.partRightAVX512_vg : ∀ (v : cpu.State) (ranks right bm : Addr) (n thr : Nat) (w : BitVec 64),
    (partRight ranks right bm n (n + 63) ((n + 7) / 8 + 7) thr w [] fun _ => True).Done cpu (encLay512 5 true fun _ => none) AVX512.PartRight.code .entry v
proved Minlz.AMD64.partNoneAVX512_vg : ∀ (v : cpu.State) (ranks bm : Addr) (n thr : Nat) (w : BitVec 64),
    (partNone ranks bm n ((n + 7) / 8 + 7) thr w [] fun _ => True).Done cpu (encLay512 4 true fun _ => none) AVX512.PartNone.code .entry v
proved Minlz.AMD64.packAVX512_vg : ∀ (v : cpu.State) (dst ranks : Addr) (n a b d base : Nat) (w : BitVec 64),
    (pack dst ranks n a b d base w (packTabs512 v) fun mem => PackTabOk512 fun k => buf mem (packTab512 v k)).Done cpu (encLay512 6 false packSym512) AVX512.Pack.code .entry v
proved Minlz.AMD64.histAVX512_vg : ∀ (v : cpu.State) (h src scratch : Addr) (n : Nat),
    (hist h src scratch (v.gpr .rsp) n [(v.syms "histTranspose", 64)] fun mem => HistTabOk (buf mem (v.syms "histTranspose"))).Done cpu histLay AVX512.Hist.code .entry v
end

/-! ### The search table -/
section
open Minlz.Asm Minlz.Huffman Minlz.Search
open VG (Mem Addr)
proved Minlz.AMD64.packBitsSSE2_vg : ∀ (v : cpu.State) (dst src : Addr) (n : Nat) (c c' : BitVec 64),
    (packBits 256 dst src n c c').Done cpu (packBitsLay 16) SSE2.code .entry v
proved Minlz.AMD64.packBitsAVX2_vg : ∀ (v : cpu.State) (dst src : Addr) (n : Nat) (c c' : BitVec 64),
    (packBits 256 dst src n c c').Done cpu (packBitsLay 32) AVX2.code .entry v
end
end

/-! ## ARM64 -/
section
open Minlz Minlz.ARM64

/-! ### Blocks: the decoders -/
section
proved Minlz.ARM64.decodeBlock_vg : Decode.Decoder cpu
proved Minlz.ARM64.decodeBlockDict_vg : Decode.DictDecoder cpu .withDict
proved Minlz.ARM64.decodeBlockDictBook_vg : Decode.DictDecoder cpu .book
proved Minlz.ARM64.decodeBlockReloc_vg : Decode.DictDecoder cpu .reloc
proved Minlz.ARM64.decodeBlockRelocBook_vg : Decode.DictDecoder cpu .relocBook
end

/-! ### Blocks: the encoders -/
section
open Minlz.Encode
proved Minlz.ARM64.dictEncoders_vg : ∀ f ∈ encoders, DictEncoder cpu f
proved Minlz.ARM64.dictOnly_vg : ∀ f ∈ dictOnly, DictEncoder cpu f
proved Minlz.ARM64.bookOnes_vg : ∀ f ∈ bookOnes, DictEncoder cpu f
proved Minlz.ARM64.encoders_vg : ∀ f ∈ encoders, Encoder cpu f
end

/-! ### SIMD blocks: the encoders -/
section
open Minlz.SimdEnc
proved Minlz.ARM64.simdEncoders_vg : ∀ f ∈ encoders, Encoder cpu f
end

/-! ### SIMD blocks: the loops that run the operations -/
section
open Minlz.Asm Minlz.Simd
open VG (Mem Addr)
proved Minlz.ARM64.simdExecBatch_vg : ∀ (v : cpu.State) (a : Call),
    Pre v.mem v.rd v.wr (cpu.sp v + 8) a [(v.syms "simdOffTabNEON", 2048), (v.syms "simdPermTabNEON", 1056)] →
    Tables v.mem (v.syms "simdOffTabNEON") (v.syms "simdPermTabNEON") →
    a.nraw = none →
    (cpu.sp v).toNat + 8 < 2 ^ 64 →
    cpu.Runs (lay a 8 16 simdSym) (Simd.ARM64.code false a.flat a.delta) (fun t => Done v.mem (cpu.mem t) (cpu.sp v + 8) a ∧ cpu.Kept v t) .entry v
proved Minlz.ARM64.simdRun_vg : ∀ (v : cpu.State) (a : Run.Call),
    Run.Pre v.mem v.rd v.wr [] 0 (cpu.sp v + 8) a [(v.syms "simdOffTabNEON", 2048), (v.syms "simdPermTabNEON", 1056)] →
    Tables v.mem (v.syms "simdOffTabNEON") (v.syms "simdPermTabNEON") →
    (cpu.sp v).toNat + 8 < 2 ^ 64 →
    cpu.Runs (Run.lay 0 8 16 simdSym) (Simd.ARM64.code true a.flat a.delta) (fun t => Run.Done v.mem (cpu.mem t) [] (cpu.sp v + 8) a ∧ cpu.Kept v t) .entry v
proved Minlz.ARM64.simdExecEnt_vg : ∀ (v : cpu.State) (a : Ent.Call),
    let r := a.cont.isSome; let P := cpu.sp v + BitVec.ofNat 64 (entSp r)
    Ent.Pre v.mem v.rd v.wr P a [(v.syms "simdOffTabNEON", 2048), (v.syms "simdPermTabNEON", 1056)] (entFr r (cpu.sp v)) (if r then 80 else 0) → Tables v.mem (v.syms "simdOffTabNEON") (v.syms "simdPermTabNEON") →
    a.cl + 96 ≤ a.dst.toNat → (cpu.sp v).toNat + entSp r < 2 ^ 64 → a.nraw = none →
    cpu.Runs (Ent.lay64 (entSp r) simdSym (entBuf r)) (Simd.ARM64.ent r a.flat a.delta) (fun t => Ent.Done v.mem (cpu.mem t) P a (entFr r (cpu.sp v)) ∧ cpu.Kept v t) .entry v
end

/-! ### SIMD blocks: the functions that count -/
section
open Minlz.Asm Minlz.Simd Minlz.Simd.Count
proved Minlz.ARM64.simdStats_vg : ∀ (v : cpu.State) (g : Fn) (b : VG.Addr) (n : Nat),
    Pre Simd.Count.ARM64.form 16 g v.mem v.rd v.wr (cpu.sp v + 8) b n →
    (cpu.sp v).toNat + 8 < 2 ^ 64 →
    cpu.Runs (lay 16) (Simd.Count.ARM64.code g) (fun t => Done Simd.Count.ARM64.form g v.mem (cpu.mem t) (cpu.sp v + 8) b n ∧ cpu.Kept v t) .entry v
proved Minlz.ARM64.simdCount_vg : ∀ (v : cpu.State) (g : Part) (c b : VG.Addr) (len : Nat),
    Record.Pre g v.mem v.rd v.wr (cpu.sp v + 8) c b len →
    (cpu.sp v).toNat + 8 < 2 ^ 64 →
    cpu.Runs (Record.lay 16) (Simd.Count.ARM64.Record.code g) (fun t => Record.Done g v.mem (cpu.mem t) c b len ∧ cpu.Kept v t) .entry v
end

/-! ### Huffman blocks: the decoders -/
section
open Minlz.Asm Minlz.Huffman
open VG (Mem Addr)
proved Minlz.ARM64.execNEON_vg : ∀ (v : cpu.State) (a : Call),
    Pre v.mem v.rd v.wr [] 0 (cpu.sp v + 8) a [(v.syms "mergeTab", 8192), (v.syms "natUnpackTab", 512)] →
    HuffTables v.mem (v.syms "mergeTab") (v.syms "natUnpackTab") →
    (cpu.sp v).toNat + 8 < 2 ^ 64 →
    cpu.Runs (lay 0 8 16 huffSym) Huffman.ARM64.code (fun t => Done v.mem (cpu.mem t) [] (cpu.sp v + 8) a ∧ cpu.Kept v t) .entry v
end

/-! ### Huffman blocks: the encoders' parts -/
section
open Minlz.Asm Minlz.Huffman Minlz.Huffman.ARM64
open VG (Mem Addr)
proved Minlz.ARM64.gatherNEON_vg : ∀ (v : cpu.State) (ranks src s2r : Addr) (n : Nat),
    (gather 16 ranks src s2r n).Done cpu (neonLay 4 true fun _ => none) Gather.code .entry v
proved Minlz.ARM64.partFullNEON_vg : ∀ (v : cpu.State) (ranks right bm : Addr) (n thr : Nat) (w : BitVec 64),
    (partFull ranks right bm n n (n / 8) thr w [(v.syms "p16A", 4096), (v.syms "p16B", 8192)] fun mem => (n % 64 = 0 ∧ 0 < n) ∧ P16Ok (buf mem (v.syms "p16A")) (buf mem (v.syms "p16B"))).Done cpu (neonLay 5 true fullSym) PartFull.code .entry v
proved Minlz.ARM64.partRightNEON_vg : ∀ (v : cpu.State) (ranks right bm : Addr) (n thr : Nat) (w : BitVec 64),
    (partRight ranks right bm n n (n / 8) thr w [(v.syms "ctab", 4096)] fun mem => n % 8 = 0 ∧ CtabOk (buf mem (v.syms "ctab"))).Done cpu (neonLay 5 true rightSym) PartRight.code .entry v
proved Minlz.ARM64.partNoneNEON_vg : ∀ (v : cpu.State) (ranks bm : Addr) (n thr : Nat) (w : BitVec 64),
    (partNone ranks bm n (n / 8) thr w [] fun _ => n % 8 = 0).Done cpu (neonLay 4 true fun _ => none) PartNone.code .entry v
proved Minlz.ARM64.vertPackNEON_vg : ∀ (v : cpu.State) (dst ranks : Addr) (n l d base : Nat) (w : BitVec 64),
    (vertPack dst ranks n l d base w).Done cpu (neonLay 5 false fun _ => none) VertPack.code .entry v
proved Minlz.ARM64.natPackNEON_vg : ∀ (v : cpu.State) (dst ranks : Addr) (n z d base : Nat) (w : BitVec 64),
    (natPack dst ranks n z d base w (v.syms "natPackTab")).Done cpu (neonLay 5 true packSym) NatPack.code .entry v
end

/-! ### The search table -/
section
open Minlz.Asm Minlz.Huffman Minlz.Search
open VG (Mem Addr)
proved Minlz.ARM64.packBitsNEON_vg : ∀ (v : cpu.State) (dst src : Addr) (n : Nat) (c c' : BitVec 64),
    (packBits 128 dst src n c c').Done cpu (packBitsLay) NEON.code .entry v
end
end

/-! ## The format
What a block and a file can be read as is defined in Minlz/TCB/Format, from the documents of the format. There is one reading at most. -/
section
open Minlz.Fmt
open Minlz.Block (Byte Book)
/- In a file, a block is without the indicator byte: it also has one type only. -/
proved Minlz.Fmt.Body.unique : ∀ {dict : Option Dict} {type type' : Nat} {b out out' : List Byte}, Body dict type b out → Body dict type' b out' → type = type' ∧ out = out'
proved Minlz.Fmt.Block.unique : ∀ {dict : Option Dict} {b out out' : List Byte}, Minlz.Fmt.Block dict b out → Minlz.Fmt.Block dict b out' → out = out'
proved Minlz.Fmt.File.unique : ∀ {e : Env} {b out out' : List Byte}, File e b out → File e b out' → out = out'
/- What the decoders of plain blocks are proved to find is that reading, and they find it whenever there is one. -/
proved Minlz.Fmt.decode_iff : ∀ {book : Option Book} {content : List Byte} {last size : Nat} {src out : List Byte},
    Minlz.Block.dictDecode book content last size src = some out ↔ Ops book last content src (content ++ out) ∧ out.length = size
end

/-! ## The Go code

The contracts of these functions are in the comments that start with `//lean:`, and contract_lean.go has the words in them. -/

/-! ### What it and the assembly assume of each other -/
section
open minlz VG Go2Lean Std.WP
proved minlz.packBits.contract : packBits.IsAsm → packBits.spec
proved minlz.phrases.book : ∀ {mem : Mem} {d b : Addr} {buf : Go2Lean.Slice UInt8} {dir : Go2Lean.Slice UInt32} {count : Int64}, phrases buf (some dir) count →
  (∀ e, e < 65536 → mem.readW (d + BitVec.ofNat 64 (4 * e)) 32 = (dir.data[e]!).toBitVec) → (∀ i, i < buf.data.size → mem (b + BitVec.ofNat 64 i) = (buf.data[i]!).toBitVec) →
  Minlz.Phrases mem (entry buf dir) d b buf.data.size ∧ (entry buf dir 65535).length = 0
/- The counts in the contracts of the Go code for SIMD blocks are the positions that the specification has for the operations of a chunk. -/
proved minlz.words : ∀ {d : simdChunk} {lits : Nat → Minlz.Block.Byte} {b : Minlz.Simd.Ent.Book}, minlz.counted (some d) → valid (some d) → (∀ e, (b e).length ≤ 64) → ∀ last i : Nat, i ≤ d.tok.data.size →
  let p := Minlz.Simd.Ent.go b (d.chunk lits) 0 i ⟨0, 0, 0, 0, 0, last, 0⟩; let k := Int64.ofNat i
  p.ll = litsTo (some d) k ∧ p.sym = offsTo (some d) k ∧ p.esc = escsTo (some d) k ∧ p.bit = bitsTo (some d) k ∧ p.lit = readTo (some d) k ∧
    lenTo (some d) k ≤ p.len ∧ p.len ≤ lenTo (some d) k + 64 * entsTo (some d) k
/- What the Go code assumes of the functions that call the loops for SIMD blocks, for a chunk and buffers of sizes that Go can have in memory (`Fits`, and the bounds here). Each `IsAsm` is trusted: a call in Go is a run of the assembly. -/
proved minlz.simdCountTok.contract : ∀ {d : simdChunk}, simdCountTok.IsAsm → Fits d →
    ⦃ some d ≠ none ⦄ simdCountTok (some d) ⦃ fun c => ranTok c (some d) ⦄
proved minlz.simdCountLL.contract : ∀ {d : simdChunk}, simdCountLL.IsAsm → Fits d →
    ⦃ some d ≠ none ⦄ simdCountLL (some d) ⦃ fun c => ranLL c (some d) ⦄
proved minlz.simdCountOffc.contract : ∀ {d : simdChunk}, simdCountOffc.IsAsm → Fits d →
    ⦃ some d ≠ none ⦄ simdCountOffc (some d) ⦃ fun c => ranOffc c (some d) ⦄
proved minlz.simdCountEsc.contract : ∀ {d : simdChunk}, simdCountEsc.IsAsm → Fits d →
    ⦃ some d ≠ none ⦄ simdCountEsc (some d) ⦃ fun c => ranEsc c (some d) ⦄
proved minlz.simdRunChunk.contract : ∀ {d : simdChunk}, simdRunChunk.IsAsm → ∀ {dst lits : Slice UInt8} {k0 : Int64} {s : Slice Int64}, Fits d → dst.data.size ≤ 2 ^ 40 → lits.data.size ≤ 2 ^ 41 →
    ⦃ (lastOk (some s) ∧ counted (some d) ∧ valid (some d) ∧ plain (some d) ∧ padded (some d)) ∧ (0 ≤ k0.toInt ∧ k0.toInt ≤ d.tok.data.size) ∧ (d.counted.toInt = 15 → tallied (some d)) ∧
      (d.delta = true ∧ (s.data[0]!).toInt = 0 → (dst.data[0]!).toNat = 0) ∧ 0 < dst.data.size ∧ 0 ≤ (s.data[1]!).toInt ∧ (s.data[1]!).toInt ≤ lits.data.size ⦄
    simdRunChunk dst lits (some d) k0 (some s)
    ⦃ fun (r, dst', c', st') => (dst'.data.size = dst.data.size ∧ lastOk st' ∧ recut c' (some d)) ∧ (r.toInt = -1 ∧ moved st' (some s) c' 0 0 ∨
      (k0.toInt ≤ r.toInt ∧ r.toInt ≤ d.tok.data.size ∧ ((st'.getD default).data[0]!).toInt ≤ dst.data.size ∧ moved st' (some s) c' k0 r) ∧ (r.toInt = d.tok.data.size ∨ «at» c' r (c'.getD default).cut)) ⦄
proved minlz.simdExec.contract : ∀ {d : simdChunk}, simdExec.IsAsm → ∀ {dst lits : Slice UInt8} {n : Int64} {s : Slice Int64}, Fits d → dst.data.size ≤ 2 ^ 40 → lits.data.size ≤ 2 ^ 41 →
    ⦃ fun _ => (lastOk (some s) ∧ counted (some d) ∧ valid (some d) ∧ plain (some d) ∧ padded (some d)) ∧ (¬ d.flat = true ∧ 0 < n.toInt ∧ n.toInt ≤ d.tok.data.size) ∧
      (0 ≤ (s.data[0]!).toInt ∧ (s.data[0]!).toInt + lenTo (some d) n + 64 ≤ dst.data.size) ∧ (0 ≤ (s.data[1]!).toInt ∧ (s.data[1]!).toInt + readTo (some d) n + 64 ≤ lits.data.size) ∧
      ((s.data[0]!).toInt = 0 → (dst.data[0]!).toNat = 0 ∧ litsTo (some d) 1 = 1) ⦄
    simdExec dst lits (some d) n (some s)
    ⦃ fun (dst', lits', c', st') _ => (dst'.data.size = dst.data.size ∧ «same» lits' lits ∧ kept c' (some d) ∧ lastOk st') ∧ moved st' (some s) c' 0 n ⦄
proved minlz.simdExecFlat.contract : ∀ {d : simdChunk}, simdExecFlat.IsAsm → ∀ {dst lits : Slice UInt8} {k0 k : Int64} {cur s : Slice Int64}, Fits d → dst.data.size ≤ 2 ^ 40 → lits.data.size ≤ 2 ^ 41 →
    ⦃ fun _ => (lastOk (some s) ∧ counted (some d) ∧ valid (some d) ∧ plain (some d) ∧ padded (some d)) ∧ (d.flat = true ∧ 0 ≤ k0.toInt ∧ k0.toInt < k.toInt ∧ k.toInt ≤ d.tok.data.size) ∧ «at» (some d) k0 cur ∧
      (32 ≤ (s.data[0]!).toInt ∧ (s.data[0]!).toInt + lenTo (some d) k - lenTo (some d) k0 + 64 ≤ dst.data.size) ∧
      (0 ≤ (s.data[1]!).toInt ∧ (s.data[1]!).toInt + readTo (some d) k - readTo (some d) k0 + 64 ≤ lits.data.size) ⦄
    simdExecFlat dst lits (some d) k0 k cur (some s)
    ⦃ fun (dst', lits', c', st') _ => (dst'.data.size = dst.data.size ∧ «same» lits' lits ∧ kept c' (some d) ∧ lastOk st') ∧ moved st' (some s) c' k0 k ⦄
proved minlz.simdEntAsm.contract : ∀ {d : simdChunk} {book : Option dictPhrases}, simdEntAsm.IsAsm → ∀ {dst cont lits : Slice UInt8} {k n : Int64} {cur : Slice Int64} {«end» : Int64} {s : Slice Int64}, Fits d → dst.data.size ≤ 2 ^ 40 → cont.data.size ≤ 2 ^ 40 → lits.data.size ≤ 2 ^ 41 →
    ⦃ fun _ => (lastOk (some s) ∧ counted (some d) ∧ valid (some d) ∧ padded (some d) ∧ booked book (some d)) ∧ (0 ≤ k.toInt ∧ k.toInt ≤ n.toInt ∧ n.toInt ≤ d.tok.data.size) ∧ «at» (some d) k cur ∧
      (0 < (s.data[0]!).toInt ∧ (d.flat = true → 32 ≤ (s.data[0]!).toInt) ∧ cont.data.size ≤ (s.data[0]!).toInt ∧ (s.data[0]!).toInt ≤ (cont.data.size : Int) + dst.data.size) ∧
      (0 ≤ (s.data[1]!).toInt ∧ (s.data[1]!).toInt + readTo (some d) n - readTo (some d) k + 64 ≤ lits.data.size) ∧
      ((s.data[3]!).toInt = 0 ∧ 64 ≤ dst.data.size ∧ 0 ≤ «end».toInt ∧ («end».toInt ≤ (cont.data.size : Int) + dst.data.size ∨ «end».toInt = 4611686018427387904 ∧ within (some d) (some s) k n cont dst)) ⦄
    simdEntAsm dst cont lits (some d) book k n cur «end» (some s)
    ⦃ fun (r, dst', cont', lits', c', book', st') _ => (dst'.data.size = dst.data.size ∧ «same» cont' cont ∧ «same» lits' lits ∧ kept c' (some d) ∧ keptBook book' book ∧ k.toInt ≤ r.toInt ∧ r.toInt ≤ n.toInt) ∧ four st' ∧
      (((st'.getD default).data[3]!).toInt = 0 → lastOk st' ∧ movedEnt st' (some s) c' k r ∧ ((st'.getD default).data[0]!).toInt ≤ (cont'.data.size : Int) + dst'.data.size ∧
        («end».toInt = 4611686018427387904 → r.toInt = n.toInt ∨ r.toInt = k.toInt ∧ movedEnt st' (some s) c' k k)) ⦄
/- The same for the functions that call the encoders of SIMD blocks, without the tables of a dictionary and with them. -/
proved minlz.asmEncoder.callAsm.contract : asmEncoder.callAsm.IsAsm → asmEncoder.callAsm.spec
proved minlz.asmEncoder.callAsmB.contract : asmEncoder.callAsmB.IsAsm → asmEncoder.callAsmB.spec
end

/-! ### What it does -/
section
open minlz
proved minlz.SearchTableConfig.buildThroughBytes.correct : SearchTableConfig.buildThroughBytes.spec given load64.trusted, store8.trusted, packBits.trusted
proved minlz.autoTableSize.correct : autoTableSize.spec
proved minlz.dictPhraseDir.correct : dictPhraseDir.spec
proved minlz.newPhraseSlots.correct : newPhraseSlots.spec given load64.trusted
proved minlz.dictClass.insertBytes.correct : dictClass.insertBytes.spec given load64.trusted
proved minlz.dictClass.masterBytes.correct : dictClass.masterBytes.spec given load64.trusted
proved minlz.dictClass.prepareBytes.correct : dictClass.prepareBytes.spec given load64.trusted
proved minlz.dictBBits.correct : dictBBits.spec
proved minlz.dictBTable.correct : dictBTable.spec given load64.trusted
proved minlz.parseCopy.correct : parseCopy.spec given uvarintOf.trusted, hashCopy.trusted, blockCopy.trusted
proved minlz.dictPhrases.keyTabCopy.correct : dictPhrases.keyTabCopy.spec given load64.trusted, unmade.trusted
proved minlz.simdChunk.runChecked.correct : simdChunk.runChecked.spec given simdExecExact.trusted, simdRunChunk.trusted
proved minlz.simdChunk.run.correct : simdChunk.run.spec given simdExec.trusted, simdExecFlat.trusted, simdExecExact.trusted, simdRunChunk.trusted
proved minlz.simdChunk.runEnt.correct : simdChunk.runEnt.spec given simdLLStats.trusted, simdOffStats.trusted, simdEntStats.trusted, simdExecEnt.trusted, simdEntAsm.trusted
proved minlz.opsCopy.correct : opsCopy.spec given simdCounts.trusted, streamCopy.trusted, recCopy.trusted, rvarintCopy.trusted, uvarintCopy.trusted, rawCopy.trusted, fillCopy.trusted, chunkLitsCopy.trusted, load64.trusted, simdTokStats.trusted, simdCountTok.trusted, simdCountLL.trusted, simdCountOffc.trusted, simdCountEsc.trusted,
  simdExec.trusted, simdExecFlat.trusted, simdExecExact.trusted, simdRunChunk.trusted, simdLLStats.trusted, simdOffStats.trusted, simdEntStats.trusted, simdExecEnt.trusted, simdEntAsm.trusted
proved minlz.asmEncoder.parse.correct : asmEncoder.parse.spec given asmEncoder.inGo.trusted, asmEncoder.callAsm.trusted, asmEncoder.callAsmB.trusted,
  classOf.trusted, pooled.trusted, pooledB.trusted, classB.trusted, load64.trusted
proved minlz.asmEncoder.runAsmB.correct : asmEncoder.runAsmB.spec given asmEncoder.callAsmB.trusted, classB.trusted
end
section
open internal.pivco.tree
proved internal.pivco.tree.unusedCopy.correct : unusedCopy.spec
proved internal.pivco.tree.Table.buildCopy.correct : Table.buildCopy.spec
proved internal.pivco.tree.encodeCopy.correct : encodeCopy.spec given gatherCopy.trusted, packCopy.trusted, partCopy.trusted
end
