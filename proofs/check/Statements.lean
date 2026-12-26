import Lean
import Minlz.AMD64.Decode
import Minlz.AMD64.Encode
import Minlz.AMD64.Helpers
import Minlz.AMD64.SimdEncode
import Minlz.AMD64.Simd
import Minlz.AMD64.Simd512
import Minlz.AMD64.Count
import Minlz.AMD64.Huffman
import Minlz.AMD64.HuffmanEncode
import Minlz.AMD64.Search
import Minlz.ARM64.Decode
import Minlz.ARM64.Encode
import Minlz.ARM64.SimdEncode
import Minlz.ARM64.Simd
import Minlz.ARM64.Count
import Minlz.ARM64.Huffman
import Minlz.ARM64.HuffmanEncode
import Minlz.ARM64.Search
/-! What check.py's proofs prove, in full. Lean compares each statement here with what the theorem states, so that neither can change without the other. The
definitions in them are under "What to trust" in README.md: a change to one of those changes what is proved, and this file does not show it. It follows
check/Statements.lean of lz4's proofs (pierrec/lz4#371). -/

/-- Fails unless the theorem states what follows the colon, and rests only on Lean's three standard axioms. It asks Lean's environment, because a proof could
print anything. -/
syntax "proved " ident " : " term : command
open Lean Elab Command Term Meta in
elab_rules : command
  | `(proved $t : $s) => liftTermElabM do
    let t ← realizeGlobalConstNoOverload t
    let s ← elabType s
    synthesizeSyntheticMVarsNoPostponing
    let .thmInfo c ← getConstInfo t | throwError "{t} is not a theorem"
    let s ← instantiateMVars s
    if s.hasMVar then throwError "{t}: the statement here leaves something open: {s}"
    unless ← isDefEq s c.type do throwError "{t} states something else: {c.type}"
    for a in ← collectAxioms t do
      unless #[``propext, ``Classical.choice, ``Quot.sound].contains a do throwError "{t} rests on {a}"
    IO.println s!"proved: {t}"

/-! ## AMD64 -/
namespace Minlz.AMD64

/-! ### Blocks: the decoders -/
section
proved decodeBlock_vg : Decode.Decoder cpu
proved decodeBlockDict_vg : Decode.DictDecoder cpu .withDict
proved decodeBlockDictBook_vg : Decode.DictDecoder cpu .book
proved decodeBlockReloc_vg : Decode.DictDecoder cpu .reloc
proved decodeBlockRelocBook_vg : Decode.DictDecoder cpu .relocBook
end

/-! ### Blocks: the encoders -/
section
open Minlz.Encode
proved dictEncoders_vg : ∀ f ∈ encoders, DictEncoder cpu f
proved dictOnly_vg : ∀ f ∈ dictOnly, DictEncoder cpu f
proved bookOnes_vg : ∀ f ∈ bookOnes, DictEncoder cpu f
proved encoders_vg : ∀ f ∈ encoders, Encoder cpu f
end

/-! ### Blocks: the six small functions of the encoders -/
section
open Minlz.Asm Minlz.Huffman Minlz.Encode Minlz.Encode.Helper
open VG (Mem Addr)
proved emitLiteral_vg : ∀ (v : cpu.State) (dst lit : Addr) (z n : Nat) (x y w : BitVec 64),
    (emitLiteral dst lit z n x y w).Done cpu (helpLay 6) EmitLiteral.code .entry v
proved emitRepeat_vg : ∀ (v : cpu.State) (dst : Addr) (z n : Nat) (x y : BitVec 64),
    (emitRepeat dst z n x y).Done cpu (helpLay 4) EmitRepeat.code .entry v
proved emitCopy_vg : ∀ (v : cpu.State) (dst : Addr) (z off n : Nat) (x y : BitVec 64),
    (emitCopy dst z off n x y).Done cpu (helpLay 5) EmitCopy.code .entry v
proved emitCopyLits2_vg : ∀ (v : cpu.State) (dst lits : Addr) (z k off n : Nat) (x y w : BitVec 64),
    (emitCopyLits2 dst lits z k off n x y w).Done cpu (helpLay 8) EmitCopyLits2.code .entry v
proved emitCopyLits3_vg : ∀ (v : cpu.State) (dst lits : Addr) (z k off n : Nat) (x y w : BitVec 64),
    (emitCopyLits3 dst lits z k off n x y w).Done cpu (helpLay 8) EmitCopyLits3.code .entry v
proved matchLen_vg : ∀ (v : cpu.State) (a b : Addr) (n : Nat) (x y w : BitVec 64),
    (matchLen a b n x y w).Done cpu (helpLay 6) Helper.MatchLen.code .entry v
end

/-! ### SIMD blocks: the encoders -/
section
open Minlz.SimdEnc
proved simdEncoders_vg : ∀ f ∈ encoders, Encoder cpu f
end

/-! ### SIMD blocks: the loops that run the operations -/
section
open Minlz.Asm Minlz.Simd
open VG (Mem Addr)
proved simdExec_vg : ∀ (v : cpu.State) (a : Call) (esc : Bool),
    Pre v.mem v.rd v.wr (cpu.sp v + 24) a [(v.syms "simdOffTab", 1024), (v.syms "simdPatternTab", 1056)] →
    Tables v.mem (v.syms "simdOffTab") (v.syms "simdPatternTab") →
    a.nraw = none →
    (esc = false → (a.fin v.mem).esc = 0) →
    (cpu.sp v).toNat + 24 < 2 ^ 64 →
    cpu.Runs (lay a 24 32 simdSym) (Simd.AMD64.code false a.flat a.delta esc) (fun t => Done v.mem (cpu.mem t) (cpu.sp v + 24) a ∧ cpu.Kept v t) .entry v
proved simdRun_vg : ∀ (v : cpu.State) (a : Run.Call) (esc : Bool),
    let L := runLay a.flat; let P := cpu.sp v + BitVec.ofNat 64 L.sp
    Run.Pre v.mem v.rd v.wr (L.frame (cpu.sp v)) L.low P a [(v.syms "simdOffTab", 1024), (v.syms "simdPatternTab", 1056)] → Tables v.mem (v.syms "simdOffTab") (v.syms "simdPatternTab") →
    (cpu.sp v).toNat + L.sp < 2 ^ 64 → cpu.Runs L (Simd.AMD64.code true a.flat a.delta esc) (fun t => Run.Done v.mem (cpu.mem t) (L.frame (cpu.sp v)) P a ∧ cpu.Kept v t) .entry v
proved simdExecEnt_vg : ∀ (v : cpu.State) (a : Ent.Call),
    let r := a.cont.isSome; let P := cpu.sp v + BitVec.ofNat 64 (entSp r)
    Ent.Pre v.mem v.rd v.wr P a [(v.syms "simdOffTab", 1024), (v.syms "simdPatternTab", 1056)] (entFr r (cpu.sp v)) (if r then 80 else 0) → Tables v.mem (v.syms "simdOffTab") (v.syms "simdPatternTab") →
    (cpu.sp v).toNat + entSp r < 2 ^ 64 → a.nraw = none →
    cpu.Runs (Ent.lay (entSp r) 32 simdSym) (Simd.AMD64.ent r a.flat a.delta) (fun t => Ent.Done v.mem (cpu.mem t) P a (entFr r (cpu.sp v)) ∧ cpu.Kept v t) .entry v
end

/-! ### SIMD blocks: the same with AVX-512 -/
section
open Minlz.Asm Minlz.Simd
open Minlz.Simd.AVX512 (Esc many)
open VG (Mem Addr)
proved simdExec512_vg : ∀ (v : cpu.State) (a : Call) (esc : Esc) (k : Nat),
    let L := execLay512 a esc; let P := cpu.sp v + BitVec.ofNat 64 L.sp
    let tabs := tabs512 (v.syms "simdOffTab") (v.syms "simdPermTab") (v.syms "simdLowByteTab") (v.syms "simdIotaTab"); let fr := [⟨cpu.sp v, 8 * L.slots⟩, ⟨P + 24, 32⟩]
    Pre v.mem v.rd v.wr P a tabs fr L.sp → Tables512 v.mem (v.syms "simdOffTab") (v.syms "simdPermTab") (v.syms "simdLowByteTab") (v.syms "simdIotaTab") → a.nraw = some k →
    (esc = .no → (a.fin v.mem).esc = 0) → (v.mem.readW (a.st + 16) 64).toNat < 2 ^ 32 → (cpu.sp v).toNat + L.sp < 2 ^ 64 →
    cpu.Runs L (Simd.AVX512.code false a.flat a.delta esc) (fun t => Done v.mem (cpu.mem t) P a fr ∧ cpu.Kept v t) .entry v
proved simdRun512_vg : ∀ (v : cpu.State) (a : Run.Call) (esc : Esc),
    let L := runLay512 esc; let P := cpu.sp v + BitVec.ofNat 64 L.sp
    let tabs := tabs512 (v.syms "simdOffTab") (v.syms "simdPermTab") (v.syms "simdLowByteTab") (v.syms "simdIotaTab")
    Run.Pre v.mem v.rd v.wr (L.frame (cpu.sp v)) L.low P a tabs → Tables512 v.mem (v.syms "simdOffTab") (v.syms "simdPermTab") (v.syms "simdLowByteTab") (v.syms "simdIotaTab") →
    (v.mem.readW (a.st + 16) 64).toNat < 2 ^ 32 → (cpu.sp v).toNat + L.sp < 2 ^ 64 →
    cpu.Runs L (Simd.AVX512.code true a.flat a.delta esc) (fun t => Run.Done v.mem (cpu.mem t) (L.frame (cpu.sp v)) P a ∧ cpu.Kept v t) .entry v
proved simdExecEnt512_vg : ∀ (v : cpu.State) (a : Ent.Call) (nr : Nat),
    let P := cpu.sp v + BitVec.ofNat 64 1200
    let tabs := tabs512 (v.syms "simdOffTab") (v.syms "simdPermTab") (v.syms "simdLowByteTab") (v.syms "simdIotaTab") ++ [(v.syms "simdEntTab", 192)]
    Ent.Pre v.mem v.rd v.wr P a tabs (Ent.fr512 (cpu.sp v)) 1200 → Tables512 v.mem (v.syms "simdOffTab") (v.syms "simdPermTab") (v.syms "simdLowByteTab") (v.syms "simdIotaTab") →
    EntTabOk512 (fun i => (v.mem (v.syms "simdEntTab" + BitVec.ofNat 64 i)).toNat) → a.nraw = some nr → a.cont = none → (v.mem.readW (a.st + 16) 64).toNat < 2 ^ 32 → (cpu.sp v).toNat + 1200 < 2 ^ 64 →
    cpu.Runs (Ent.lay512 entSym512) (Simd.AVX512.ent false a.flat a.delta) (fun t => Ent.Done v.mem (cpu.mem t) P a (Ent.fr512 (cpu.sp v)) ∧ cpu.Kept v t) .entry v
end

/-! ### SIMD blocks: the functions that count -/
section
open Minlz.Asm Minlz.Simd Minlz.Simd.Count
proved simdStats_vg : ∀ (v : cpu.State) (g : Fn) (b : VG.Addr) (n : Nat),
    Pre Simd.Count.AMD64.form 32 g v.mem v.rd v.wr (cpu.sp v + 8) b n (statsTab v g) →
    (g = .ent → EntTabOk fun i => (v.mem (v.syms "simdEntStatsTab" + BitVec.ofNat 64 i)).toNat) →
    (cpu.sp v).toNat + 8 < 2 ^ 64 →
    cpu.Runs (lay 32 (statsSym g)) (Simd.Count.AMD64.code g) (fun t => Done Simd.Count.AMD64.form g v.mem (cpu.mem t) (cpu.sp v + 8) b n ∧ cpu.Kept v t) .entry v
proved simdStatsAVX512_vg : ∀ (v : cpu.State) (g : Fn) (b : VG.Addr) (n : Nat),
    Pre Simd.Count.AMD64.form 1 g v.mem v.rd v.wr (cpu.sp v + 8) b n →
    (cpu.sp v).toNat + 8 < 2 ^ 64 →
    cpu.Runs (lay 0) (Simd.Count.AVX512.code g) (fun t => Done Simd.Count.AMD64.form g v.mem (cpu.mem t) (cpu.sp v + 8) b n ∧ cpu.Kept v t) .entry v
proved simdCount_vg : ∀ (v : cpu.State) (g : Part) (c b : VG.Addr) (len : Nat),
    Record.Pre g v.mem v.rd v.wr (cpu.sp v + 8) c b len →
    (cpu.sp v).toNat + 8 < 2 ^ 64 →
    cpu.Runs (Record.lay 32) (Simd.Count.AMD64.Record.code g) (fun t => Record.Done g v.mem (cpu.mem t) c b len ∧ cpu.Kept v t) .entry v
proved simdCountAVX512_vg : ∀ (v : cpu.State) (g : Part) (c b : VG.Addr) (len : Nat),
    Record.Pre g v.mem v.rd v.wr (cpu.sp v + 8) c b len →
    (cpu.sp v).toNat + 8 < 2 ^ 64 →
    cpu.Runs (Record.lay 0) (Simd.Count.AVX512.Record.code g) (fun t => Record.Done g v.mem (cpu.mem t) c b len ∧ cpu.Kept v t) .entry v
end

/-! ### Huffman blocks: the decoders -/
section
open Minlz.Asm Minlz.Huffman
open VG (Mem Addr)
proved execAVX2_vg : ∀ (v : cpu.State) (a : Call),
    Pre v.mem v.rd v.wr (huffLay.frame (cpu.sp v)) huffLay.low (cpu.sp v + BitVec.ofNat 64 huffLay.sp) a [(v.syms "avx2DecTab", 9568)] →
    HuffTable v.mem (v.syms "avx2DecTab") →
    (cpu.sp v).toNat + 32 < 2 ^ 64 →
    cpu.Runs huffLay Huffman.AMD64.code (fun t => Done v.mem (cpu.mem t) (huffLay.frame (cpu.sp v)) (cpu.sp v + BitVec.ofNat 64 huffLay.sp) a ∧ cpu.Kept v t) .entry v
proved execAVX512_vg : ∀ (v : cpu.State) (a : Call),
    Pre v.mem v.rd v.wr [] 0 (cpu.sp v + 8) a (huffTabs512 v) →
    HuffTables512 v.mem (v.syms "decTernMask") (v.syms "decPeriodic") (v.syms "decNatShuf") (v.syms "decNatCtrl") →
    (cpu.sp v).toNat + 8 < 2 ^ 64 →
    cpu.Runs huffLay512 Huffman.AVX512.code (fun t => Done v.mem (cpu.mem t) [] (cpu.sp v + 8) a ∧ cpu.Kept v t) .entry v
end

/-! ### Huffman blocks: the encoders' parts -/
section
open Minlz.Asm Minlz.Huffman Minlz.Huffman.AMD64
open VG (Mem Addr)
proved gatherAVX2_vg : ∀ (v : cpu.State) (ranks src s2r : Addr) (n : Nat),
    (gather 1 ranks src s2r n).Done cpu gatherLay Gather.code .entry v
proved partFullAVX2_vg : ∀ (v : cpu.State) (ranks right bm : Addr) (n thr : Nat) (w : BitVec 64),
    (partFull ranks right bm n (n + 15) ((n + 7) / 8 + 1) thr w [(v.syms "avx2EncTab", 54688)] fun mem => 0 < n ∧ Partition.TabOk (buf mem (v.syms "avx2EncTab"))).Done cpu (partLay 5) PartFull.code .entry v
proved partRightAVX2_vg : ∀ (v : cpu.State) (ranks right bm : Addr) (n thr : Nat) (w : BitVec 64),
    (partRight ranks right bm n (n + 15) ((n + 7) / 8 + 1) thr w [(v.syms "avx2EncTab", 54688)] fun mem => 0 < n ∧ Partition.TabOk (buf mem (v.syms "avx2EncTab"))).Done cpu (partLay 5) PartRight.code .entry v
proved partNoneAVX2_vg : ∀ (v : cpu.State) (ranks bm : Addr) (n thr : Nat) (w : BitVec 64),
    (partNone ranks bm n ((n + 7) / 8 + 1) thr w [(v.syms "avx2EncTab", 54688)] fun mem => 0 < n ∧ Partition.TabOk (buf mem (v.syms "avx2EncTab"))).Done cpu (partLay 4) PartNone.code .entry v
proved packAVX2_vg : ∀ (v : cpu.State) (dst ranks : Addr) (n a b d base : Nat) (w : BitVec 64),
    (pack dst ranks n a b d base w [(v.syms "avx2EncTab", 54688)] fun mem => 12 ≤ dst.toNat ∧ Pack.PackOk (buf mem (v.syms "avx2EncTab"))).Done cpu (encLay 0 8 0 32 6 false encSym) Pack.code .entry v
proved gatherAVX512_vg : ∀ (v : cpu.State) (ranks src s2r : Addr) (n : Nat),
    (gather 1 ranks src s2r n).Done cpu (encLay512 4 true fun _ => none) AVX512.Gather.code .entry v
proved partFullAVX512_vg : ∀ (v : cpu.State) (ranks right bm : Addr) (n thr : Nat) (w : BitVec 64),
    (partFull ranks right bm n (n + 63) ((n + 7) / 8 + 7) thr w [] fun _ => True).Done cpu (encLay512 5 true fun _ => none) AVX512.PartFull.code .entry v
proved partRightAVX512_vg : ∀ (v : cpu.State) (ranks right bm : Addr) (n thr : Nat) (w : BitVec 64),
    (partRight ranks right bm n (n + 63) ((n + 7) / 8 + 7) thr w [] fun _ => True).Done cpu (encLay512 5 true fun _ => none) AVX512.PartRight.code .entry v
proved partNoneAVX512_vg : ∀ (v : cpu.State) (ranks bm : Addr) (n thr : Nat) (w : BitVec 64),
    (partNone ranks bm n ((n + 7) / 8 + 7) thr w [] fun _ => True).Done cpu (encLay512 4 true fun _ => none) AVX512.PartNone.code .entry v
proved packAVX512_vg : ∀ (v : cpu.State) (dst ranks : Addr) (n a b d base : Nat) (w : BitVec 64),
    (pack dst ranks n a b d base w (packTabs512 v) fun mem => PackTabOk512 fun k => buf mem (packTab512 v k)).Done cpu (encLay512 6 false packSym512) AVX512.Pack.code .entry v
proved histAVX512_vg : ∀ (v : cpu.State) (h src scratch : Addr) (n : Nat),
    (hist h src scratch (v.gpr .rsp) n [(v.syms "histTranspose", 64)] fun mem => HistTabOk (buf mem (v.syms "histTranspose"))).Done cpu histLay AVX512.Hist.code .entry v
end

/-! ### The search table -/
section
open Minlz.Asm Minlz.Huffman Minlz.Search
open VG (Mem Addr)
proved packBitsSSE2_vg : ∀ (v : cpu.State) (dst src : Addr) (n : Nat) (c c' : BitVec 64),
    (packBits 256 dst src n c c').Done cpu (packBitsLay 16) SSE2.code .entry v
proved packBitsAVX2_vg : ∀ (v : cpu.State) (dst src : Addr) (n : Nat) (c c' : BitVec 64),
    (packBits 256 dst src n c c').Done cpu (packBitsLay 32) AVX2.code .entry v
end
end Minlz.AMD64

/-! ## ARM64 -/
namespace Minlz.ARM64

/-! ### Blocks: the decoders -/
section
proved decodeBlock_vg : Decode.Decoder cpu
proved decodeBlockDict_vg : Decode.DictDecoder cpu .withDict
proved decodeBlockDictBook_vg : Decode.DictDecoder cpu .book
proved decodeBlockReloc_vg : Decode.DictDecoder cpu .reloc
proved decodeBlockRelocBook_vg : Decode.DictDecoder cpu .relocBook
end

/-! ### Blocks: the encoders -/
section
open Minlz.Encode
proved dictEncoders_vg : ∀ f ∈ encoders, DictEncoder cpu f
proved dictOnly_vg : ∀ f ∈ dictOnly, DictEncoder cpu f
proved bookOnes_vg : ∀ f ∈ bookOnes, DictEncoder cpu f
proved encoders_vg : ∀ f ∈ encoders, Encoder cpu f
end

/-! ### SIMD blocks: the encoders -/
section
open Minlz.SimdEnc
proved simdEncoders_vg : ∀ f ∈ encoders, Encoder cpu f
end

/-! ### SIMD blocks: the loops that run the operations -/
section
open Minlz.Asm Minlz.Simd
open VG (Mem Addr)
proved simdExecBatch_vg : ∀ (v : cpu.State) (a : Call),
    Pre v.mem v.rd v.wr (cpu.sp v + 8) a [(v.syms "simdOffTabNEON", 2048), (v.syms "simdPermTabNEON", 1056)] →
    Tables v.mem (v.syms "simdOffTabNEON") (v.syms "simdPermTabNEON") →
    a.nraw = none →
    (cpu.sp v).toNat + 8 < 2 ^ 64 →
    cpu.Runs (lay a 8 16 simdSym) (Simd.ARM64.code false a.flat a.delta) (fun t => Done v.mem (cpu.mem t) (cpu.sp v + 8) a ∧ cpu.Kept v t) .entry v
proved simdRun_vg : ∀ (v : cpu.State) (a : Run.Call),
    Run.Pre v.mem v.rd v.wr [] 0 (cpu.sp v + 8) a [(v.syms "simdOffTabNEON", 2048), (v.syms "simdPermTabNEON", 1056)] →
    Tables v.mem (v.syms "simdOffTabNEON") (v.syms "simdPermTabNEON") →
    (cpu.sp v).toNat + 8 < 2 ^ 64 →
    cpu.Runs (Run.lay 0 8 16 simdSym) (Simd.ARM64.code true a.flat a.delta) (fun t => Run.Done v.mem (cpu.mem t) [] (cpu.sp v + 8) a ∧ cpu.Kept v t) .entry v
proved simdExecEnt_vg : ∀ (v : cpu.State) (a : Ent.Call),
    let r := a.cont.isSome; let P := cpu.sp v + BitVec.ofNat 64 (entSp r)
    Ent.Pre v.mem v.rd v.wr P a [(v.syms "simdOffTabNEON", 2048), (v.syms "simdPermTabNEON", 1056)] (entFr r (cpu.sp v)) (if r then 80 else 0) → Tables v.mem (v.syms "simdOffTabNEON") (v.syms "simdPermTabNEON") →
    a.cl + 96 ≤ a.dst.toNat → (cpu.sp v).toNat + entSp r < 2 ^ 64 → a.nraw = none →
    cpu.Runs (Ent.lay64 (entSp r) simdSym (entBuf r)) (Simd.ARM64.ent r a.flat a.delta) (fun t => Ent.Done v.mem (cpu.mem t) P a (entFr r (cpu.sp v)) ∧ cpu.Kept v t) .entry v
end

/-! ### SIMD blocks: the functions that count -/
section
open Minlz.Asm Minlz.Simd Minlz.Simd.Count
proved simdStats_vg : ∀ (v : cpu.State) (g : Fn) (b : VG.Addr) (n : Nat),
    Pre Simd.Count.ARM64.form 16 g v.mem v.rd v.wr (cpu.sp v + 8) b n →
    (cpu.sp v).toNat + 8 < 2 ^ 64 →
    cpu.Runs (lay 16) (Simd.Count.ARM64.code g) (fun t => Done Simd.Count.ARM64.form g v.mem (cpu.mem t) (cpu.sp v + 8) b n ∧ cpu.Kept v t) .entry v
proved simdCount_vg : ∀ (v : cpu.State) (g : Part) (c b : VG.Addr) (len : Nat),
    Record.Pre g v.mem v.rd v.wr (cpu.sp v + 8) c b len →
    (cpu.sp v).toNat + 8 < 2 ^ 64 →
    cpu.Runs (Record.lay 16) (Simd.Count.ARM64.Record.code g) (fun t => Record.Done g v.mem (cpu.mem t) c b len ∧ cpu.Kept v t) .entry v
end

/-! ### Huffman blocks: the decoders -/
section
open Minlz.Asm Minlz.Huffman
open VG (Mem Addr)
proved execNEON_vg : ∀ (v : cpu.State) (a : Call),
    Pre v.mem v.rd v.wr [] 0 (cpu.sp v + 8) a [(v.syms "mergeTab", 8192), (v.syms "natUnpackTab", 512)] →
    HuffTables v.mem (v.syms "mergeTab") (v.syms "natUnpackTab") →
    (cpu.sp v).toNat + 8 < 2 ^ 64 →
    cpu.Runs (lay 0 8 16 huffSym) Huffman.ARM64.code (fun t => Done v.mem (cpu.mem t) [] (cpu.sp v + 8) a ∧ cpu.Kept v t) .entry v
end

/-! ### Huffman blocks: the encoders' parts -/
section
open Minlz.Asm Minlz.Huffman Minlz.Huffman.ARM64
open VG (Mem Addr)
proved gatherNEON_vg : ∀ (v : cpu.State) (ranks src s2r : Addr) (n : Nat),
    (gather 16 ranks src s2r n).Done cpu (neonLay 4 true fun _ => none) Gather.code .entry v
proved partFullNEON_vg : ∀ (v : cpu.State) (ranks right bm : Addr) (n thr : Nat) (w : BitVec 64),
    (partFull ranks right bm n n (n / 8) thr w [(v.syms "p16A", 4096), (v.syms "p16B", 8192)] fun mem => (n % 64 = 0 ∧ 0 < n) ∧ P16Ok (buf mem (v.syms "p16A")) (buf mem (v.syms "p16B"))).Done cpu (neonLay 5 true fullSym) PartFull.code .entry v
proved partRightNEON_vg : ∀ (v : cpu.State) (ranks right bm : Addr) (n thr : Nat) (w : BitVec 64),
    (partRight ranks right bm n n (n / 8) thr w [(v.syms "ctab", 4096)] fun mem => n % 8 = 0 ∧ CtabOk (buf mem (v.syms "ctab"))).Done cpu (neonLay 5 true rightSym) PartRight.code .entry v
proved partNoneNEON_vg : ∀ (v : cpu.State) (ranks bm : Addr) (n thr : Nat) (w : BitVec 64),
    (partNone ranks bm n (n / 8) thr w [] fun _ => n % 8 = 0).Done cpu (neonLay 4 true fun _ => none) PartNone.code .entry v
proved vertPackNEON_vg : ∀ (v : cpu.State) (dst ranks : Addr) (n l d base : Nat) (w : BitVec 64),
    (vertPack dst ranks n l d base w).Done cpu (neonLay 5 false fun _ => none) VertPack.code .entry v
proved natPackNEON_vg : ∀ (v : cpu.State) (dst ranks : Addr) (n z d base : Nat) (w : BitVec 64),
    (natPack dst ranks n z d base w (v.syms "natPackTab")).Done cpu (neonLay 5 true packSym) NatPack.code .entry v
end

/-! ### The search table -/
section
open Minlz.Asm Minlz.Huffman Minlz.Search
open VG (Mem Addr)
proved packBitsNEON_vg : ∀ (v : cpu.State) (dst src : Addr) (n : Nat) (c c' : BitVec 64),
    (packBits 128 dst src n c c').Done cpu (packBitsLay) NEON.code .entry v
end
end Minlz.ARM64
