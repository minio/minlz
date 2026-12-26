import Minlz.AMD64.Decode
import Minlz.AMD64.Encode
import Minlz.AMD64.Helpers
import Minlz.AMD64.Simd512
import Minlz.AMD64.SimdEncode
import Minlz.AMD64.Count
import Minlz.AMD64.HuffmanEncode
import Minlz.AMD64.Huffman
import Minlz.AMD64.Search
import Minlz.Listing
import VerifiedGarbage.TCB.X86_64.Print
/-! The Intel text of each proved amd64 instruction, for check/match.py: Verified Garbage's own, and ours for those that we add. -/
open Minlz.Asm Minlz.AMD64
open VG.X86_64 hiding Src Cond
/-- The low `len` bits of a register for vectors, and a register for masks, with the braces of a write mask. -/
def z (r : VReg) (len : Nat := 512) : String := (match len with | 128 => "xmm" | 256 => "ymm" | _ => "zmm") ++ toString r.num
def k : KReg → String | .k0 => "k0" | .k1 => "k1" | .k2 => "k2" | .k3 => "k3" | .k4 => "k4" | .k5 => "k5" | .k6 => "k6" | .k7 => "k7"
def ptr : Nat → String | 4 => "DWORD PTR " | 8 => "QWORD PTR " | 16 => "XMMWORD PTR " | 32 => "YMMWORD PTR " | _ => "ZMMWORD PTR "
def binName : Bin → String
  | .addb => "vpaddb" | .addw => "vpaddw" | .addd => "vpaddd" | .addq => "vpaddq" | .subb => "vpsubb" | .subd => "vpsubd" | .subq => "vpsubq" | .subusb => "vpsubusb"
  | .andd => "vpandd" | .andnd => "vpandnd" | .xord => "vpxord" | .maxsd => "vpmaxsd" | .maxud => "vpmaxud" | .minud => "vpminud" | .sllvd => "vpsllvd" | .srlvd => "vpsrlvd"
  | .andq => "vpandq" | .xorq => "vpxorq" | .ord => "vpord" | .maxub => "vpmaxub" | .sllvq => "vpsllvq" | .maddubsw => "vpmaddubsw" | .maddwd => "vpmaddwd"
def shiName : Shi → String | .sllq => "vpsllq" | .srld => "vpsrld" | .srlw => "vpsrlw" | .sllw => "vpsllw" | .slld => "vpslld" | .srlq => "vpsrlq"
/-- An instruction with a table for its operand in memory is a line of its own kind, with the name of the table. -/
def at_ (n : Nat) (f : String → String) : Loc → String
  | .symo t o => s!"rip {t}+{o} " ++ f (ptr n ++ "[rip]")
  | .mem m => "i " ++ f (ptr n ++ m.addr)
  | .sym t => s!"rip {t} " ++ f (ptr n ++ "[rip]")
def cmpName : Cmp → String | .testm => "vptestmb" | .testnm => "vptestnmb" | .eq => "vpcmpeqb" | .geu => "vpcmpnltub" | .gtu => "vpcmpnleub"
def under (d : KReg) : Option KReg → String | some m => k d ++ "{" ++ k m ++ "}" | none => k d
def ztext : Zi → String
  | .reg f d a b m => "i " ++ match f with
    | .bin op len => s!"{binName op} {z d len}, {z a len}, {z b len}"
    | .shi op n => s!"{shiName op} {z d}, {z a}, {n}" | .shil op len n => s!"{shiName op} {z d len}, {z a len}, {n}" | .shrb n => s!"vpsrldq {z d 128}, {z a 128}, {n}"
    | .bink op c => s!"{binName op} {z d}\{{k m}}" ++ (if c then "{z}" else "") ++ s!", {z a}, {z b}" | .blendb => s!"vpblendmb {z d}\{{k m}}, {z a}, {z b}"
    | .permbl n => s!"vpermb {z d (8 * n)}, {z a (8 * n)}, {z b (8 * n)}" | .permi2b => s!"vpermi2b {z d}, {z a}, {z b}" | .multishift => s!"vpmultishiftqb {z d}, {z a}, {z b}"
    | .spread => s!"vpexpandb {z d}\{{k m}}, {z a}" | .squeeze => s!"vpcompressb {z d}\{{k m}}, {z a}" | .popb => s!"vpopcntb {z d}, {z a}"
    | .affine => s!"vgf2p8affineqb {z d}, {z a}, {z b}, 0" | .ternlogl len n => s!"vpternlogd {z d len}, {z a len}, {z b len}, {n.toNat}" | .ternlogq n => s!"vpternlogq {z d}, {z a}, {z b}, {n.toNat}"
    | .mov => s!"vmovdqa64 {z d}, {z a}"
    | .movb c => s!"vmovdqu8 {z d}\{{k m}}" ++ (if c then "{z}" else "") ++ s!", {z a}"
    | .movk c => s!"vmovdqa32 {z d}\{{k m}}" ++ (if c then "{z}" else "") ++ s!", {z a}"
    | .shufb => s!"vpshufb {z d}, {z a}, {z b}" | .permb => s!"vpermb {z d}, {z a}, {z b}" | .permd => s!"vpermd {z d}, {z a}, {z b}"
    | .permi2d => s!"vpermi2d {z d}, {z a}, {z b}" | .ternlog n => s!"vpternlogd {z d}, {z a}, {z b}, {n.toNat}"
    | .align w n => s!"valign{if w = 32 then "d" else "q"} {z d}, {z a}, {z b}, {n}" | .sadbw => s!"vpsadbw {z d}, {z a}, {z b}"
    | .zxbd => s!"vpmovzxbd {z d}, {z a 128}" | .zxbw => s!"vpmovzxbw {z d}, {z a 256}"
    | .extract len n => s!"vextracti{if len = 128 then "32x4" else "64x4"} {z d len}, {z a}, {n}" | .shufd n => s!"vpshufd {z d 128}, {z a 128}, {n.toNat}"
  | .bcast d a => "i " ++ s!"vpbroadcastd {z d}, {a.name32}"
  | .bcastm n d m => at_ n (fun x => s!"{match n with | 4 => "vpbroadcastd" | 8 => "vpbroadcastq" | _ => "vbroadcasti32x4"} {z d}, {x}") m
  | .load n d m => at_ n (fun x => s!"vmovdqu64 {z d (8 * n)}, {x}") m
  | .store 4 m a => "i " ++ s!"vmovd {ptr 4}{m.addr}, {z a 128}"
  | .store n m a => "i " ++ s!"vmovdqu64 {ptr n}{m.addr}, {z a (8 * n)}"
  | .loadk d m a => "i " ++ s!"vmovdqu8 {z d}\{{k m}}" ++ "{z}" ++ s!", {ptr 64}{a.addr}"
  | .expand d m a => "i " ++ s!"vpexpandb {z d}\{{k m}}" ++ "{z}" ++ s!", {ptr 64}{a.addr}"
  | .permbm d i m => "i " ++ s!"vpermb {z d 256}, {z i 256}, {ptr 32}{m.addr}"
  | .cmp op d m a b => "i " ++ s!"{cmpName op} {under d m}, {z a}, {z b}" | .cmpm op d q a m => at_ 64 (fun x => s!"{cmpName op} {under d q}, {z a}, {x}") m
  | .kq d a => "i " ++ s!"kmovq {k d}, {a.name}" | .qk d a => "i " ++ s!"kmovq {d.name}, {k a}" | .kw d a => "i " ++ s!"kmovw {k d}, {a.name32}"
  | .kshr d a n => "i " ++ s!"kshiftrq {k d}, {k a}, {n}"
  | .movd d a => "i " ++ s!"vmovd {d.name32}, {z a 128}" | .movq d a => "i " ++ s!"vmovq {d.name}, {z a 128}"
  | .pdep d a m => "i " ++ s!"pdep {d.name}, {a.name}, {m.name}"
  | .bcastr w d a => "i " ++ s!"vpbroadcast{match w with | 8 => "b" | 16 => "w" | 32 => "d" | _ => "q"} {z d}, {if w = 64 then a.name else a.name32}"
  | .binm op len d a m => at_ (len / 8) (fun x => s!"{binName op} {z d len}, {z a len}, {x}") m
  | .ternm len n d a m => at_ 4 (fun x => s!"vpternlogd {z d len}, {z a len}, {x}" ++ "{1to" ++ s!"{len / 32}}, {n.toNat}") m
  | .loada d m => "i " ++ s!"vmovdqa64 {z d}, {ptr 64}{m.addr}"
  | .loadkx d m a => "i " ++ s!"vmovdqu8 {z d 128}\{{k m}}" ++ "{z}" ++ s!", {ptr 16}{a.addr}" | .storek m q a => "i " ++ s!"vmovdqu8 {ptr 64}{m.addr}\{{k q}}, {z a}"
  | .zxbqm d m => "i " ++ s!"vpmovzxbq {z d}, {ptr 8}{m.addr}" | .kload d m => "i " ++ s!"kmovq {k d}, {ptr 8}{m.addr}" | .kstore m a => "i " ++ s!"kmovq {ptr 8}{m.addr}, {k a}"
  | .kandn d a b => "i " ++ s!"kandnq {k d}, {k a}, {k b}" | .kor d a b => "i " ++ s!"korq {k d}, {k a}, {k b}" | .kxor d a b => "i " ++ s!"kxorq {k d}, {k a}, {k b}" | .knot d a => "i " ++ s!"knotq {k d}, {k a}" | .kortest a b => "i " ++ s!"kortestq {k a}, {k b}" | .b2m d a => "i " ++ s!"vpmovb2m {k d}, {z a}"
def text : VI → String
  | .avx i => ztext i
  | .vg (.leaSym d n) => s!"sym {d.name} {n}"
  | .vg i => "i " ++ "; ".intercalate (i.ins.map Ins.intel)
  | .neg32 d => "i " ++ s!"neg {d.name32}"
  | .pmovmskb d a => "i " ++ s!"pmovmskb {d.name32}, xmm{a.num}"
  | .vbinSym op d a n k => s!"rip {n}+{k} {op.name} ymm{d.num}, ymm{a.num}, {ptr 32}[rip]"
def dump {L : Type} (fn : String) (w : L → String) (ls : List L) (lay : Lay) (c : L → List (Ln L)) : IO Unit := Minlz.Listing.print text (·.name) fn w ls (vcode lay c)
#eval Minlz.Listing.all cpu dump
#eval Minlz.Listing.counts dump "AVX2" reprStr Minlz.Simd.Count.AMD64.Lab.all 32 Minlz.Simd.Count.AMD64.code statsSym
#eval Minlz.Listing.records dump "AVX2" reprStr Minlz.Simd.Count.AMD64.Record.Lab.all 32 Minlz.Simd.Count.AMD64.Record.code
#eval Minlz.Listing.counts dump "AVX512" reprStr Minlz.Simd.Count.AVX512.Lab.all 0 Minlz.Simd.Count.AVX512.code
#eval Minlz.Listing.records dump "AVX512" reprStr Minlz.Simd.Count.AVX512.Record.Lab.all 0 Minlz.Simd.Count.AVX512.Record.code
open Minlz.Simd.AMD64 in
#eval do
  for (f, flat) in [("", false), ("Flat", true)] do
    for (d, delta) in [("", false), ("Delta", true)] do
      for (e, rel) in [("Ent", false), ("Reloc", true)] do
        dump s!"simdExec{e}{f}{d}AVX2" reprStr (Lab.all.filter fun l => !(ent rel flat delta l).isEmpty) (Minlz.Simd.Ent.lay (entSp rel) 32 simdSym) (ent rel flat delta)
      for (e, esc) in [("", true), ("NoEsc", false)] do
        let c run := (Lab.all.filter fun l => !(code run flat delta esc l).isEmpty, code run flat delta esc)
        dump s!"simdExec{f}{d}AVX2{e}" reprStr (c false).1 (Minlz.Simd.lay (Minlz.Listing.call flat delta) 24 32 simdSym) (c false).2
        dump s!"simdRun{f}{d}AVX2{e}" reprStr (c true).1 (runLay flat) (c true).2
open Minlz.Simd.AVX512 in
#eval do
  for (f, flat) in [("", false), ("Flat", true)] do
    for (d, delta) in [("", false), ("Delta", true)] do
      dump s!"simdExecEnt{f}{d}AVX512" reprStr (Lab.all.filter fun l => !(ent false flat delta l).isEmpty) (Minlz.Simd.Ent.lay512 entSym512) (ent false flat delta)
      for (e, esc) in [("", Esc.few), ("NoEsc", .no), ("Esc", .many)] do
        let c run := (Lab.all.filter fun l => !(code run flat delta esc l).isEmpty, code run flat delta esc)
        dump s!"simdExec{f}{d}AVX512{e}" reprStr (c false).1 (execLay512 (Minlz.Listing.call flat delta (some 0)) esc) (c false).2
        dump s!"simdRun{f}{d}AVX512{e}" reprStr (c true).1 (runLay512 esc) (c true).2
open Minlz.Encode.Helper in
#eval do
  dump "emitLiteral" reprStr EmitLiteral.Lab.all (helpLay 6) EmitLiteral.code
  dump "emitRepeat" reprStr EmitRepeat.Lab.all (helpLay 4) EmitRepeat.code
  dump "emitCopy" reprStr EmitCopy.Lab.all (helpLay 5) EmitCopy.code
  dump "emitCopyLits2" reprStr EmitCopyLits2.Lab.all (helpLay 8) EmitCopyLits2.code
  dump "emitCopyLits3" reprStr EmitCopyLits3.Lab.all (helpLay 8) EmitCopyLits3.code
  dump "matchLen" reprStr MatchLen.Lab.all (helpLay 6) MatchLen.code
#eval dump "internal/pivco/kernel.execAVX2Asm" reprStr Minlz.Huffman.AMD64.Lab.all huffLay Minlz.Huffman.AMD64.code
#eval dump "internal/pivco/kernel.execAVX512Asm" reprStr Minlz.Huffman.AVX512.Lab.all huffLay512 Minlz.Huffman.AVX512.code
open Minlz.Huffman Minlz.Huffman.AMD64 in
#eval do
  let p := "internal/pivco/kernel."
  dump (p ++ "gatherAVX2Asm") reprStr Gather.Lab.all gatherLay Gather.code
  dump (p ++ "partFullAVX2Asm") reprStr PartFull.Lab.all (partLay 5) PartFull.code
  dump (p ++ "partRightAVX2Asm") reprStr PartRight.Lab.all (partLay 5) PartRight.code
  dump (p ++ "partNoneAVX2Asm") reprStr PartNone.Lab.all (partLay 4) PartNone.code
  dump (p ++ "packAVX2Asm") reprStr Pack.Lab.all (encLay 0 8 0 32 6 false encSym) Pack.code
open Minlz.Huffman.AVX512 in
#eval do
  let p := "internal/pivco/kernel."
  dump (p ++ "gatherAsm") reprStr Gather.Lab.all (encLay512 4 true fun _ => none) Gather.code
  dump (p ++ "partFullAsm") reprStr PartFull.Lab.all (encLay512 5 true fun _ => none) PartFull.code
  dump (p ++ "partRightAsm") reprStr PartRight.Lab.all (encLay512 5 true fun _ => none) PartRight.code
  dump (p ++ "partNoneAsm") reprStr PartNone.Lab.all (encLay512 4 true fun _ => none) PartNone.code
  dump (p ++ "packAsm") reprStr Pack.Lab.all (encLay512 6 false packSym512) Pack.code
  dump (p ++ "histAsm") reprStr Hist.Lab.all histLay Hist.code
open Minlz.Search in
#eval do
  dump "packBitsSSE2" reprStr SSE2.Lab.all (packBitsLay 16) SSE2.code
  dump "packBitsAVX2" reprStr AVX2.Lab.all (packBitsLay 32) AVX2.code
