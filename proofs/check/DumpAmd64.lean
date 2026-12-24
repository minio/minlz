import Minlz.AMD64.Decode
import Minlz.AMD64.Encode
import Minlz.AMD64.Simd512
import Minlz.AMD64.SimdEncode
import Minlz.AMD64.Count
import Minlz.AMD64.HuffmanEncode
import Minlz.AMD64.Huffman
import Minlz.Listing
import VerifiedGarbage.TCB.X86_64.Print
/-! The Intel text of each proved amd64 instruction, for check/match.py: Verified Garbage's own, and ours for those that we add. -/
open Minlz.Asm Minlz.AMD64
open VG.X86_64 hiding Src Cond
def y (x : XReg) : String := s!"ymm{x.num}"
def vn (l : VLen) (x : XReg) : String := match l with | .l128 => s!"xmm{x.num}" | .l256 => y x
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
def ztext : Zi → String
  | .reg f d a b m => "i " ++ match f with
    | .bin op len => s!"{binName op} {z d len}, {z a len}, {z b len}"
    | .shi op n => s!"{shiName op} {z d}, {z a}, {n}" | .shil op len n => s!"{shiName op} {z d len}, {z a len}, {n}" | .shrb n => s!"vpsrldq {z d 128}, {z a 128}, {n}"
    | .bink op c => s!"{binName op} {z d}\{{k m}}" ++ (if c then "{z}" else "") ++ s!", {z a}, {z b}" | .blendb => s!"vpblendmb {z d}\{{k m}}, {z a}, {z b}"
    | .permbl n => s!"vpermb {z d (8 * n)}, {z a (8 * n)}, {z b (8 * n)}" | .permi2b => s!"vpermi2b {z d}, {z a}, {z b}" | .multishift => s!"vpmultishiftqb {z d}, {z a}, {z b}"
    | .spread => s!"vpexpandb {z d}\{{k m}}, {z a}" | .squeeze => s!"vpcompressb {z d}\{{k m}}, {z a}" | .popb => s!"vpopcntb {z d}, {z a}"
    | .affine => s!"vgf2p8affineqb {z d}, {z a}, {z b}, 0" | .ternlogl len n => s!"vpternlogd {z d len}, {z a len}, {z b len}, {n.toNat}" | .ternlogq n => s!"vpternlogq {z d}, {z a}, {z b}, {n.toNat}"
    | .mov => s!"vmovdqa64 {z d}, {z a}"
    | .movk c => s!"vmovdqa32 {z d}\{{k m}}" ++ (if c then "{z}" else "") ++ s!", {z a}"
    | .shufb => s!"vpshufb {z d}, {z a}, {z b}" | .permb => s!"vpermb {z d}, {z a}, {z b}" | .permd => s!"vpermd {z d}, {z a}, {z b}"
    | .permi2d => s!"vpermi2d {z d}, {z a}, {z b}" | .ternlog n => s!"vpternlogd {z d}, {z a}, {z b}, {n.toNat}"
    | .align w n => s!"valign{if w = 32 then "d" else "q"} {z d}, {z a}, {z b}, {n}" | .sadbw => s!"vpsadbw {z d}, {z a}, {z b}"
    | .zxbd => s!"vpmovzxbd {z d}, {z a 128}" | .zxbw => s!"vpmovzxbw {z d}, {z a 256}"
    | .extract len n => s!"vextracti{if len = 128 then "32x4" else "64x4"} {z d len}, {z a}, {n}" | .shufd n => s!"vpshufd {z d 128}, {z a 128}, {n.toNat}"
  | .bcast d a => "i " ++ s!"vpbroadcastd {z d}, {a.name32}"
  | .bcastm n d m => at_ n (fun x => s!"{match n with | 4 => "vpbroadcastd" | 8 => "vpbroadcastq" | _ => "vbroadcasti32x4"} {z d}, {x}") m
  | .load n d m => at_ n (fun x => s!"vmovdqu64 {z d (8 * n)}, {x}") m
  | .store n m a => "i " ++ s!"vmovdqu64 {ptr n}{m.addr}, {z a (8 * n)}"
  | .loadk d m a => "i " ++ s!"vmovdqu8 {z d}\{{k m}}" ++ "{z}" ++ s!", {ptr 64}{a.addr}"
  | .expand d m a => "i " ++ s!"vpexpandb {z d}\{{k m}}" ++ "{z}" ++ s!", {ptr 64}{a.addr}"
  | .permbm d i m => "i " ++ s!"vpermb {z d 256}, {z i 256}, {ptr 32}{m.addr}"
  | .cmp op d m a b => "i " ++ (match op with | .testm => "vptestmb" | .testnm => "vptestnmb" | .eq => "vpcmpeqb" | .geu => "vpcmpnltub" | .gtu => "vpcmpnleub") ++
    s!" {k d}{match m with | some m => "{" ++ k m ++ "}" | none => ""}, {z a}, {z b}"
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
def vbName : Vb → String
  | .minub => "vpminub" | .maxub => "vpmaxub" | .cmpeqb => "vpcmpeqb" | .sadbw => "vpsadbw" | .srlw _ => "vpsrlw" | .packuswb => "vpackuswb" | .subusb => "vpsubusb" | .maddubsw => "vpmaddubsw"
def text : VI → String
  | .avx i => ztext i
  | .vg (.leaSym d n) => s!"sym {d.name} {n}"
  | .vg i => "i " ++ "; ".intercalate (i.ins.map Ins.intel)
  | .bzhi d n m => "i " ++ s!"bzhi {d.name}, {n.name}, {m.name}"
  | .setcc c d => "i " ++ s!"set{c.name} {d.name8}"
  | .cmpmi m n => "i " ++ s!"cmp QWORD PTR {m.addr}, {n.toInt}"
  | .addm m n => "i " ++ s!"add QWORD PTR {m.addr}, {n.name}"
  | .incm m => "i " ++ s!"inc QWORD PTR {m.addr}"
  | .orm m n => "i " ++ s!"or QWORD PTR {m.addr}, {n.name}"
  | .ormi m n => "i " ++ s!"or QWORD PTR {m.addr}, {n.toInt}"
  | .vb (.srlw k) l d n _ => "i " ++ s!"vpsrlw {vn l d}, {vn l n}, {k}"
  | .vb op l d a b => "i " ++ s!"{vbName op} {vn l d}, {vn l a}, {vn l b}"
  | .popcnt32 d n => "i " ++ s!"popcnt {d.name32}, {n.name32}"
  | .bzhi32 d n m => "i " ++ s!"bzhi {d.name32}, {n.name32}, {m.name32}"
  | .vinserti128m d a m => "i " ++ s!"vinserti128 {y d}, {y a}, XMMWORD PTR {m.addr}, 1"
  | .vmovqStore m a => "i " ++ s!"vmovq QWORD PTR {m.addr}, xmm{a.num}"
  | .vmovqR d a => "i " ++ s!"vmovq {d.name}, xmm{a.num}"
  | .vpbroadcastdm d m => "i " ++ s!"vpbroadcastd {y d}, DWORD PTR {m.addr}"
  | .test8 a n => "i " ++ s!"test {a.name8}, {n.toNat}"
  | .vpbroadcastb d a => "i " ++ s!"vpbroadcastb {y d}, xmm{a.num}"
  | .vmovd d a => "i " ++ s!"vmovd xmm{d.num}, {a.name32}"
  | .vbm op l d a m => "i " ++ s!"{vbName op} {vn l d}, {vn l a}, {ptr (match l with | .l128 => 16 | .l256 => 32)}{m.addr}"
  | .vpmovzxbwm d m => "i " ++ s!"vpmovzxbw {y d}, XMMWORD PTR {m.addr}"
  | .vextracti128m m a => "i " ++ s!"vextracti128 XMMWORD PTR {m.addr}, {y a}, 1"
  | .vmovdStore m a => "i " ++ s!"vmovd DWORD PTR {m.addr}, xmm{a.num}"
  | .vmovdR d a => "i " ++ s!"vmovd {d.name32}, xmm{a.num}"
  | .movzx8h d n => "i " ++ s!"movzx {d.name32}, {(n.name8.take 1)}h"
  | .not32 d => "i " ++ s!"not {d.name32}" | .neg32 d => "i " ++ s!"neg {d.name32}"
  | .addw d m => "i " ++ s!"add {d.name16}, WORD PTR {m.addr}"
def dump {L : Type} (fn : String) (w : L → String) (ls : List L) (lay : Lay) (c : L → List (Ln L)) : IO Unit := Minlz.Listing.print text (·.name) fn w ls (vcode lay c)
#eval Minlz.Listing.all cpu dump
#eval Minlz.Listing.counts dump "AVX2" reprStr Minlz.Simd.Count.AMD64.Lab.all 32 Minlz.Simd.Count.AMD64.code
#eval Minlz.Listing.records dump "AVX2" reprStr Minlz.Simd.Count.AMD64.Record.Lab.all 32 Minlz.Simd.Count.AMD64.Record.code
#eval Minlz.Listing.counts dump "AVX512" reprStr Minlz.Simd.Count.AVX512.Lab.all 0 Minlz.Simd.Count.AVX512.code
#eval Minlz.Listing.records dump "AVX512" reprStr Minlz.Simd.Count.AVX512.Record.Lab.all 0 Minlz.Simd.Count.AVX512.Record.code
open Minlz.Simd.AMD64 in
#eval do
  for (f, flat) in [("", false), ("Flat", true)] do
    for (d, delta) in [("", false), ("Delta", true)] do
      for (e, esc) in [("", true), ("NoEsc", false)] do
        let c run := (Lab.all.filter fun l => !(code run flat delta esc l).isEmpty, code run flat delta esc)
        dump s!"simdExec{f}{d}AVX2{e}" reprStr (c false).1 (Minlz.Simd.lay (Minlz.Listing.call flat delta) 24 32 simdSym) (c false).2
        dump s!"simdRun{f}{d}AVX2{e}" reprStr (c true).1 (runLay flat) (c true).2
open Minlz.Simd.AVX512 in
#eval do
  for (f, flat) in [("", false), ("Flat", true)] do
    for (d, delta) in [("", false), ("Delta", true)] do
      for (e, esc) in [("", Esc.few), ("NoEsc", .no), ("Esc", .many)] do
        dump s!"simdRun{f}{d}AVX512{e}" reprStr (Lab.all.filter fun l => !(code flat delta esc l).isEmpty) (runLay512 esc) (code flat delta esc)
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
