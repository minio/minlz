import Minlz.TCB.EncodePhrases
import Minlz.TCB.Phrases
import Minlz.TCB.Cpu
import Minlz.Rename
import Minlz.Encode.Fast.Code
import Minlz.Encode.Mid.Code
import Minlz.Encode.Better.Code
import Minlz.Encode.MidBook.Code
import Minlz.Encode.BetterBook.Code
/-! The encoders of plain blocks: all of them, with their listings and tables, what they are given, and what they do, in Verified Garbage's terms: `Pre` and `Done` without a dictionary,
`Given` and `Did` with one. `Encoder` and `DictEncoder` say that one is right on a CPU. -/
namespace Minlz.Encode.Fast
open Minlz.Asm
/-- How many bytes an entry of the table has, how long a source can be, and how long the header of literals. -/
@[reducible] def V.w : V → Nat | .s => 2 | _ => 4
@[reducible] def V.top : V → Nat | .s => 65536 | .b => 196608 | .l => 2097152 | .x => 8519680
/-- How many tables of a dictionary an encoder uses. The one that does is only for blocks with a dictionary. -/
@[reducible] def V.dict : V → Nat | .b => 1 | _ => 0
/-- What the block of such an encoder can have at most. -/
@[reducible] def V.most : V → Nat | .b => 65536 | v => v.top
end Minlz.Encode.Fast

namespace Minlz.Encode.Mid
open Minlz.Asm
/-- How many bytes an entry of the table has, how long a source can be, and how long the header of literals. -/
@[reducible] def V.w : V → Nat | .s => 2 | _ => 4
@[reducible] def V.top : V → Nat | .s => 65536 | .b => 196608 | .l => 2097152 | .x => 8519680
/-- How many tables of a dictionary an encoder uses. The one that does is only for blocks with a dictionary. -/
@[reducible] def V.dict : V → Nat | .b => 1 | _ => 0
/-- What the block of such an encoder can have at most. -/
@[reducible] def V.most : V → Nat | .b => 65536 | v => v.top
end Minlz.Encode.Mid

namespace Minlz.Encode.Better
open Minlz.Asm
/-- How many bytes an entry of the table has, how long a source can be, and how long the header of literals. -/
@[reducible] def V.w : V → Nat | .s => 2 | _ => 4
@[reducible] def V.top : V → Nat | .s => 65536 | .b => 196608 | .m => 524288 | .l => 2097152 | .x => 8519680
/-- How many tables of a dictionary an encoder uses. The one that does is only for blocks with a dictionary. -/
@[reducible] def V.dict : V → Nat | .b => 2 | _ => 0
/-- What the block of such an encoder can have at most. -/
@[reducible] def V.most : V → Nat | .b => 65536 | v => v.top
end Minlz.Encode.Better

namespace Minlz.Encode
open Minlz.Asm
/-- An encoder: its name in Go, its listing with the listing's labels and first label, how long a source must be and may be with the content of a dictionary before it, and
its table, of `N` entries of `w` bytes. Those that are only for blocks with a dictionary also take a number of tables from it, `dict`, and their source can have at most `most`
bytes without the content. Those with a phrase book also get tables of phrases, of `pts` entries each. -/
structure Fn where
  name : String
  Lab : Type
  labels : List Lab
  word : Lab → String
  code : Arch → Lab → List (Ln Lab)
  entry : Lab
  (lo hi w N : Nat)
  (dict most : Nat)
  pts : List Nat
/-- Such an encoder, from one of the others with its listing by those names. -/
def Fn.only (f : Fn) (ρ : Arch → Ren) (lo dict most : Nat) : Fn := { f with code := fun a l => (f.code a l).map (.ren (ρ a).to id), lo, dict, most }

/-- What an encoder uses of a dictionary: `dict` tables of the positions of its content, and, if it uses the phrase book, tables of phrases with `pts` entries each. -/
structure Kind where
  dict : Nat
  pts : List Nat
@[reducible] def Fn.kind (f : Fn) : Kind := ⟨f.dict, f.pts⟩
end Minlz.Encode

namespace Minlz.Encode
open Minlz.Asm
def fastFn (name : String) (p : Fast.Par) (v : Fast.V) (N : Nat) : Fn := ⟨name, Fast.Lab, Fast.Lab.all, reprStr, Fast.code p v, .entry, 33, v.top, v.w, N, 0, v.top, []⟩
def midFn (name : String) (p : Mid.Par) (v : Mid.V) (N : Nat) : Fn := ⟨name, Mid.Lab, Mid.Lab.all, reprStr, Mid.code p v, .entry, 17, v.top, v.w, N, 0, v.top, []⟩
/-- This level has two tables, one behind the other. -/
def betterFn (name : String) (p : Better.Par) (v : Better.V) (N0 N1 : Nat) : Fn := ⟨name, Better.Lab, Better.Lab.all, reprStr, Better.code p v, .entry, 17, v.top, v.w, N0 + N1, 0, v.top, []⟩
def midBookFn (name : String) (p : MidBook.Par) (v : MidBook.V) (N : Nat) : Fn := ⟨name, MidBook.Lab, MidBook.Lab.all, reprStr, MidBook.code p v, .entry, 17, v.top, v.w, N, 0, v.top, [N]⟩
def betterBookFn (name : String) (p : BetterBook.Par) (v : BetterBook.V) (N0 N1 : Nat) : Fn :=
  ⟨name, BetterBook.Lab, BetterBook.Lab.all, reprStr, BetterBook.code p v, .entry, 17, v.top, v.w, N0 + N1, 0, v.top, [N0, N1]⟩

/-- avo gives those that are only for blocks with a dictionary other registers. The proofs have the names of the others, and these are the machine's. -/
def regs : Arch → Ren
  | .amd64 => ⟨fun | .bx => .si | .cx => .dx | .dx => .bx | .si => .cx | r => r, fun | .bx => .dx | .cx => .si | .dx => .cx | .si => .bx | r => r, by ren_ok⟩
  | .arm64 => ⟨fun | .bx => .si | .cx => .dx | .dx => .bx | .si => .cx | .g 0 => .g 1 | .g 1 => .g 0 | r => r,
      fun | .bx => .dx | .cx => .si | .dx => .cx | .si => .bx | .g 0 => .g 1 | .g 1 => .g 0 | r => r, by ren_ok⟩
def betterRegs : Arch → Ren
  | .amd64 => regs .amd64
  | .arm64 => ⟨fun | .bx => .si | .cx => .dx | .dx => .bx | .si => .cx | .f4 => .g 1 | .g 0 => .f4 | .g 1 => .g 0 | r => r,
      fun | .bx => .dx | .cx => .si | .dx => .cx | .si => .bx | .f4 => .g 0 | .g 0 => .g 1 | .g 1 => .f4 | r => r, by ren_ok⟩
/-- The registers and slots of those with a phrase book. -/
def bookA : Arch → Ren
  | .amd64 => ⟨fun | .bx => .si | .cx => .dx | .dx => .bx | .si => .cx | .g 0 => .g 8 | .g 1 => .g 0 | .g 2 => .g 1 | .g 3 => .g 2 | .g 4 => .g 3 | .g 5 => .g 4 | .g 6 => .g 5 | .g 7 => .g 6 | .g 8 => .g 7 | r => r,
      fun | .bx => .dx | .cx => .si | .dx => .cx | .si => .bx | .g 0 => .g 1 | .g 1 => .g 2 | .g 2 => .g 3 | .g 3 => .g 4 | .g 4 => .g 5 | .g 5 => .g 6 | .g 6 => .g 7 | .g 7 => .g 8 | .g 8 => .g 0 | r => r, by ren_ok⟩
  | .arm64 => ⟨fun | .bx => .si | .cx => .dx | .dx => .bx | .si => .cx | .bp => .f1 | .f0 => .g 3 | .f1 => .bp | .f4 => .g 8 | .g 1 => .g 7 | .g 2 => .g 6 | .g 3 => .g 5 | .g 4 => .f4 | .g 5 => .g 1 | .g 6 => .g 2 | .g 7 => .f0 | .g 8 => .g 4 | r => r,
      fun | .bx => .dx | .cx => .si | .dx => .cx | .si => .bx | .bp => .f1 | .f0 => .g 7 | .f1 => .bp | .f4 => .g 4 | .g 1 => .g 5 | .g 2 => .g 6 | .g 3 => .f0 | .g 4 => .g 8 | .g 5 => .g 3 | .g 6 => .g 2 | .g 7 => .g 1 | .g 8 => .f4 | r => r, by ren_ok⟩
def bookB : Arch → Ren
  | .amd64 => ⟨fun | .bx => .si | .cx => .dx | .dx => .bx | .si => .cx | .r10 => .r11 | .r11 => .r10 | r => r,
      fun | .bx => .dx | .cx => .si | .dx => .cx | .si => .bx | .r10 => .r11 | .r11 => .r10 | r => r, by ren_ok⟩
  | .arm64 => ⟨fun | .bx => .si | .cx => .dx | .dx => .bx | .si => .cx | .r10 => .r11 | .r11 => .r10 | .bp => .f1 | .f0 => .g 3 | .f1 => .bp | .f3 => .f0 | .f4 => .g 9 | .g 0 => .g 8 | .g 1 => .g 7 | .g 2 => .g 6 | .g 3 => .g 5 | .g 4 => .f4 | .g 5 => .g 1 | .g 6 => .g 2 | .g 7 => .f3 | .g 8 => .g 4 | .g 9 => .g 0 | r => r,
      fun | .bx => .dx | .cx => .si | .dx => .cx | .si => .bx | .r10 => .r11 | .r11 => .r10 | .bp => .f1 | .f0 => .f3 | .f1 => .bp | .f3 => .g 7 | .f4 => .g 4 | .g 0 => .g 9 | .g 1 => .g 5 | .g 2 => .g 6 | .g 3 => .f0 | .g 4 => .g 8 | .g 5 => .g 3 | .g 6 => .g 2 | .g 7 => .g 1 | .g 8 => .g 0 | .g 9 => .f4 | r => r, by ren_ok⟩
def betterBookA : Arch → Ren
  | .amd64 => ⟨fun | .bx => .si | .cx => .dx | .dx => .bx | .si => .cx | .di => .r9 | .r9 => .r10 | .r10 => .r11 | .r11 => .di | .g 0 => .g 10 | .g 1 => .g 0 | .g 2 => .g 1 | .g 3 => .g 2 | .g 4 => .g 3 | .g 5 => .g 4 | .g 6 => .g 5 | .g 7 => .g 6 | .g 8 => .g 7 | .g 9 => .g 8 | .g 10 => .g 9 | r => r,
      fun | .bx => .dx | .cx => .si | .dx => .cx | .si => .bx | .di => .r11 | .r9 => .di | .r10 => .r9 | .r11 => .r10 | .g 0 => .g 1 | .g 1 => .g 2 | .g 2 => .g 3 | .g 3 => .g 4 | .g 4 => .g 5 | .g 5 => .g 6 | .g 6 => .g 7 | .g 7 => .g 8 | .g 8 => .g 9 | .g 9 => .g 10 | .g 10 => .g 0 | r => r, by ren_ok⟩
  | .arm64 => ⟨fun | .bx => .si | .cx => .dx | .dx => .bx | .si => .cx | .di => .r9 | .r9 => .r10 | .r10 => .r11 | .r11 => .di | .bp => .f1 | .f0 => .g 4 | .f1 => .f4 | .f4 => .g 1 | .g 0 => .g 10 | .g 1 => .bp | .g 3 => .g 12 | .g 4 => .f0 | .g 5 => .g 0 | .g 6 => .g 3 | .g 7 => .g 8 | .g 8 => .g 7 | .g 9 => .g 6 | .g 10 => .g 5 | .g 12 => .g 9 | r => r,
      fun | .bx => .dx | .cx => .si | .dx => .cx | .si => .bx | .di => .r11 | .r9 => .di | .r10 => .r9 | .r11 => .r10 | .bp => .g 1 | .f0 => .g 4 | .f1 => .bp | .f4 => .f1 | .g 0 => .g 5 | .g 1 => .f4 | .g 3 => .g 6 | .g 4 => .f0 | .g 5 => .g 10 | .g 6 => .g 9 | .g 7 => .g 8 | .g 8 => .g 7 | .g 9 => .g 12 | .g 10 => .g 0 | .g 12 => .g 3 | r => r, by ren_ok⟩
def betterBookA64 : Arch → Ren
  | .amd64 => betterBookA .amd64
  | .arm64 => ⟨fun | .bx => .si | .cx => .dx | .dx => .bx | .si => .cx | .di => .r9 | .r9 => .r10 | .r10 => .r11 | .r11 => .di | .bp => .g 2 | .f0 => .f1 | .f1 => .f0 | .g 0 => .g 10 | .g 1 => .bp | .g 2 => .g 3 | .g 3 => .g 12 | .g 4 => .g 1 | .g 5 => .g 0 | .g 6 => .g 4 | .g 7 => .g 8 | .g 8 => .g 7 | .g 9 => .g 6 | .g 10 => .g 5 | .g 12 => .g 9 | r => r,
      fun | .bx => .dx | .cx => .si | .dx => .cx | .si => .bx | .di => .r11 | .r9 => .di | .r10 => .r9 | .r11 => .r10 | .bp => .g 1 | .f0 => .f1 | .f1 => .f0 | .g 0 => .g 5 | .g 1 => .g 4 | .g 2 => .bp | .g 3 => .g 2 | .g 4 => .g 6 | .g 5 => .g 10 | .g 6 => .g 9 | .g 7 => .g 8 | .g 8 => .g 7 | .g 9 => .g 12 | .g 10 => .g 0 | .g 12 => .g 3 | r => r, by ren_ok⟩
def betterBookB : Arch → Ren
  | .amd64 => ⟨fun | .bx => .si | .cx => .dx | .dx => .bx | .si => .cx | r => r,
      fun | .bx => .dx | .cx => .si | .dx => .cx | .si => .bx | r => r, by ren_ok⟩
  | .arm64 => ⟨fun | .bx => .si | .cx => .dx | .dx => .bx | .si => .cx | .bp => .f1 | .f0 => .bp | .f1 => .f4 | .f4 => .g 1 | .g 0 => .g 4 | .g 1 => .g 14 | .g 3 => .g 12 | .g 4 => .f0 | .g 5 => .g 0 | .g 6 => .g 3 | .g 7 => .g 8 | .g 8 => .g 7 | .g 9 => .g 6 | .g 10 => .g 5 | .g 12 => .g 9 | .g 14 => .g 10 | r => r,
      fun | .bx => .dx | .cx => .si | .dx => .cx | .si => .bx | .bp => .f0 | .f0 => .g 4 | .f1 => .bp | .f4 => .f1 | .g 0 => .g 5 | .g 1 => .f4 | .g 3 => .g 6 | .g 4 => .g 0 | .g 5 => .g 10 | .g 6 => .g 9 | .g 7 => .g 8 | .g 8 => .g 7 | .g 9 => .g 12 | .g 10 => .g 14 | .g 12 => .g 3 | .g 14 => .g 1 | r => r, by ren_ok⟩
def fastOnly (name : String) (p : Fast.Par) (N : Nat) : Fn := (fastFn name p .b N).only regs 19 Fast.V.b.dict Fast.V.b.most
def midOnly (name : String) (p : Mid.Par) (N : Nat) : Fn := (midFn name p .b N).only regs 17 Mid.V.b.dict Mid.V.b.most
def betterOnly (name : String) (p : Better.Par) (N0 N1 : Nat) : Fn := (betterFn name p .b N0 N1).only betterRegs 17 Better.V.b.dict Better.V.b.most
def midBook (name : String) (p : MidBook.Par) (v : MidBook.V) (N : Nat) : Fn := (midBookFn name p v N).only (match v with | .b => bookB | _ => bookA) 17 v.dict v.most
def betterBook (name : String) (p : BetterBook.Par) (v : BetterBook.V) (N0 N1 : Nat) : Fn :=
  (betterBookFn name p v N0 N1).only (match v with | .b => betterBookB | .s => betterBookA64 | _ => betterBookA) 17 v.dict v.most

/-- All encoders of plain blocks. check/check.py compares the listing of each with the function that has its name. -/
def encoders : List Fn := [
  fastFn "encodeFastBlockAsm1K" Fast.FastBlockAsm1K .s 512,
  fastFn "encodeFastBlockAsm4K" Fast.FastBlockAsm4K .s 1024,
  fastFn "encodeFastBlockAsm16K" Fast.FastBlockAsm16K .s 2048,
  fastFn "encodeFastBlockAsm64K" Fast.FastBlockAsm64K .s 4096,
  fastFn "encodeFastBlockAsm512K" Fast.FastBlockAsm512K .l 8192,
  fastFn "encodeFastBlockAsm2MB" Fast.FastBlockAsm2MB .l 8192,
  fastFn "encodeFastBlockAsm" Fast.FastBlockAsm .x 16384,
  midFn "encodeBlockAsm1K" Mid.BlockAsm1K .s 512,
  midFn "encodeBlockAsm4K" Mid.BlockAsm4K .s 1024,
  midFn "encodeBlockAsm16K" Mid.BlockAsm16K .s 4096,
  midFn "encodeBlockAsm64K" Mid.BlockAsm64K .s 8192,
  midFn "encodeBlockAsm512K" Mid.BlockAsm512K .l 16384,
  midFn "encodeBlockAsm2MB" Mid.BlockAsm2MB .l 32768,
  midFn "encodeBlockAsm" Mid.BlockAsm .x 32768,
  betterFn "encodeBetterBlockAsm1K" Better.BetterBlockAsm1K .s 2048 256,
  betterFn "encodeBetterBlockAsm4K" Better.BetterBlockAsm4K .s 4096 1024,
  betterFn "encodeBetterBlockAsm16K" Better.BetterBlockAsm16K .s 16384 2048,
  betterFn "encodeBetterBlockAsm64K" Better.BetterBlockAsm64K .s 32768 4096,
  betterFn "encodeBetterBlockAsm512K" Better.BetterBlockAsm512K .m 65536 8192,
  betterFn "encodeBetterBlockAsm2MB" Better.BetterBlockAsm2MB .l 131072 16384,
  betterFn "encodeBetterBlockAsm" Better.BetterBlockAsm .x 131072 16384]
/-- Those that are only for blocks with a dictionary. -/
def dictOnly : List Fn := [
  fastOnly "encodeFastBlockDictBAsm1K" Fast.FastBlockDictBAsm1K 512,
  fastOnly "encodeFastBlockDictBAsm4K" Fast.FastBlockDictBAsm4K 1024,
  fastOnly "encodeFastBlockDictBAsm16K" Fast.FastBlockDictBAsm16K 2048,
  fastOnly "encodeFastBlockDictBAsm64K" Fast.FastBlockDictBAsm64K 4096,
  midOnly "encodeBlockDictBAsm1K" Mid.BlockDictBAsm1K 512,
  midOnly "encodeBlockDictBAsm4K" Mid.BlockDictBAsm4K 1024,
  midOnly "encodeBlockDictBAsm16K" Mid.BlockDictBAsm16K 4096,
  midOnly "encodeBlockDictBAsm64K" Mid.BlockDictBAsm64K 8192,
  betterOnly "encodeBetterBlockDictBAsm1K" Better.BetterBlockDictBAsm1K 2048 256,
  betterOnly "encodeBetterBlockDictBAsm4K" Better.BetterBlockDictBAsm4K 4096 1024,
  betterOnly "encodeBetterBlockDictBAsm16K" Better.BetterBlockDictBAsm16K 16384 2048,
  betterOnly "encodeBetterBlockDictBAsm64K" Better.BetterBlockDictBAsm64K 32768 4096]

/-- Those with a phrase book. -/
def bookOnes : List Fn := [
  midBook "encodeBlockDictA5Asm64K" MidBook.BlockDictA5Asm64K .s 8192,
  midBook "encodeBlockDictA5Asm512K" MidBook.BlockDictA5Asm512K .l 16384,
  midBook "encodeBlockDictA5Asm2MB" MidBook.BlockDictA5Asm2MB .l 32768,
  midBook "encodeBlockDictA5Asm" MidBook.BlockDictA5Asm .x 32768,
  midBook "encodeBlockDictB5Asm1K" MidBook.BlockDictB5Asm1K .b 512,
  midBook "encodeBlockDictB5Asm4K" MidBook.BlockDictB5Asm4K .b 1024,
  midBook "encodeBlockDictB5Asm16K" MidBook.BlockDictB5Asm16K .b 4096,
  midBook "encodeBlockDictB5Asm64K" MidBook.BlockDictB5Asm64K .b 8192,
  betterBook "encodeBetterBlockDictA5Asm64K" BetterBook.BetterBlockDictA5Asm64K .s 32768 4096,
  betterBook "encodeBetterBlockDictA5Asm512K" BetterBook.BetterBlockDictA5Asm512K .m 65536 8192,
  betterBook "encodeBetterBlockDictA5Asm2MB" BetterBook.BetterBlockDictA5Asm2MB .l 131072 16384,
  betterBook "encodeBetterBlockDictA5Asm" BetterBook.BetterBlockDictA5Asm .x 131072 16384,
  betterBook "encodeBetterBlockDictB5Asm1K" BetterBook.BetterBlockDictB5Asm1K .b 2048 256,
  betterBook "encodeBetterBlockDictB5Asm4K" BetterBook.BetterBlockDictB5Asm4K .b 4096 1024,
  betterBook "encodeBetterBlockDictB5Asm16K" BetterBook.BetterBlockDictB5Asm16K .b 16384 2048,
  betterBook "encodeBetterBlockDictB5Asm64K" BetterBook.BetterBlockDictB5Asm64K .b 32768 4096]

end Minlz.Encode

namespace Minlz.Encode
open Minlz.Asm
open Minlz.Block (Encodes BookEncodes)
open VG (Addr Region InRegions)
/-- What an encoder, such as `encodeFastBlockAsm64K(dst, src []byte, tmp *[8192]byte, s0, r0 int) int`, is given when it is called
without a dictionary, at its first instruction after Go's prologue. Its arguments are at `P`. It may read `src` and its arguments, may
read and write `dst`, `tmp`, its result and its own frame, `fr`, which takes the `low` bytes below `P`, and may touch nothing else. -/
structure Pre (mem : VG.Mem) (rd wr fr : List Region) (low : Nat) (P dst src tmp : Addr) (dlen slen tlen : Nat) : Prop where
  rd : rd = [⟨src, slen⟩, ⟨P, 72⟩]
  wr : wr = ⟨dst, dlen⟩ :: ⟨tmp, tlen⟩ :: ⟨P + 72, 8⟩ :: fr
  a0 : mem.readW P 64 = dst
  a8 : mem.readW (P + 8) 64 = BitVec.ofNat 64 dlen
  a24 : mem.readW (P + 24) 64 = src
  a32 : mem.readW (P + 32) 64 = BitVec.ofNat 64 slen
  a48 : mem.readW (P + 48) 64 = tmp
  /-- There is no dictionary: encoding starts at the first byte, and the offset for a repeat is 1. -/
  s0 : mem.readW (P + 56) 64 = 0
  r0 : mem.readW (P + 64) 64 = 1
  /-- The table is empty. -/
  zero : ∀ i, i < tlen → mem (tmp + BitVec.ofNat 64 i) = 0
  /-- `dst` may be up to 3 bytes shorter than `src`. -/
  room : slen ≤ dlen + 3
  /-- User addresses. -/
  dhi : dst.toNat + dlen < 2 ^ 48
  shi : src.toNat + slen < 2 ^ 48
  thi : tmp.toNat + tlen < 2 ^ 48
  phi : P.toNat + 80 < 2 ^ 63
  plo : low ≤ P.toNat
  /-- `dst`, `src`, `tmp`, and the stack from the frame to the result, are apart. -/
  apart : dst.toNat + dlen ≤ src.toNat ∨ src.toNat + slen ≤ dst.toNat
  apartDT : dst.toNat + dlen ≤ tmp.toNat ∨ tmp.toNat + tlen ≤ dst.toNat
  apartST : src.toNat + slen ≤ tmp.toNat ∨ tmp.toNat + tlen ≤ src.toNat
  apartD : dst.toNat + dlen + low ≤ P.toNat ∨ P.toNat + 80 ≤ dst.toNat
  apartS : src.toNat + slen + low ≤ P.toNat ∨ P.toNat + 80 ≤ src.toNat
  apartT : tmp.toNat + tlen + low ≤ P.toNat ∨ P.toNat + 80 ≤ tmp.toNat

/-- What holds when it returns. -/
structure Done (mem mem' : VG.Mem) (wr : List Region) (P dst src : Addr) (dlen slen : Nat) : Prop where
  /-- The result is 0, or `dst` starts with a block of `src`, and the result is the length of that. -/
  result : mem'.readW (P + 72) 64 = 0 ∨
    ∃ b, Encodes (bytes mem src slen) b ∧ b.length ≤ dlen ∧ mem'.readW (P + 72) 64 = BitVec.ofNat 64 b.length ∧ bytes mem' dst b.length = b
  /-- Nothing has changed but what it may write. -/
  frame : ∀ x : Addr, ¬ InRegions wr x 1 → mem' x = mem x

/-- The arguments of an encoder that starts behind the content of a dictionary: `dst`; the content and, right behind it, what is to be encoded; the table; their sizes; how
long the content is; and the offset for a repeat at the start. Then the tables that the dictionary has, for an encoder that uses them, and how many entries each of them has. -/
structure Call where
  (dst src tmp : Addr)
  (dlen slen tlen s0 r0 : Nat)
  (dt dts : Addr := 0)
  n : Nat := 0
  /-- For an encoder that uses the phrase book: the tables of phrases, the directory of the entries, the entries, how many bytes they take with the 64 behind them, and what
  they are. -/
  (pt pts dir book : Addr := 0)
  blen : Nat := 0
  ent : Block.Book := fun _ => []

/-- How many bytes the arguments of an encoder take. The result is behind them, and the last two are `s0` and `r0`. -/
@[reducible] def Kind.size (k : Kind) : Nat := 72 + 24 * k.dict + match k.pts with | [] => 0 | _ :: l => 56 + 24 * l.length
/-- Whether it uses nothing of a dictionary. -/
@[reducible] def Kind.none : Kind → Bool | ⟨0, []⟩ => true | _ => false
/-- The tables of a dictionary, and where among the arguments they are. -/
@[reducible] def Call.tables (c : Call) : Nat → List (Nat × Region) | 0 => [] | 1 => [(56, ⟨c.dt, 4 * c.n⟩)] | _ => [(56, ⟨c.dt, 4 * c.n⟩), (80, ⟨c.dts, 4 * c.n⟩)]
/-- The same for the phrase book. A table of phrases has 8 bytes for each of its entries, and they can be anything. -/
@[reducible] def Call.phrases (c : Call) (d : Nat) : List Nat → List (Nat × Region)
  | [] => []
  | [n] => [(56 + 24 * d, ⟨c.pt, 8 * n⟩), (80 + 24 * d, ⟨c.dir, 262144⟩), (88 + 24 * d, ⟨c.book, c.blen⟩)]
  | n :: n' :: _ => [(56 + 24 * d, ⟨c.pt, 8 * n⟩), (80 + 24 * d, ⟨c.pts, 8 * n'⟩), (104 + 24 * d, ⟨c.dir, 262144⟩), (112 + 24 * d, ⟨c.book, c.blen⟩)]
/-- All that an encoder only reads, besides the source. -/
def Call.only (c : Call) (k : Kind) : List (Nat × Region) := c.tables k.dict ++ c.phrases k.dict k.pts
/-- What each of these is: an argument points to it, and it is apart from what the encoder writes. -/
structure Only (mem : VG.Mem) (low : Nat) (k : Kind) (P : Addr) (c : Call) (t : Nat × Region) : Prop where
  arg : mem.readW (P + BitVec.ofNat 64 t.1) 64 = t.2.base
  hi : t.2.base.toNat + t.2.len < 2 ^ 48
  apartD : c.dst.toNat + c.dlen ≤ t.2.base.toNat ∨ t.2.base.toNat + t.2.len ≤ c.dst.toNat
  apartT : c.tmp.toNat + c.tlen ≤ t.2.base.toNat ∨ t.2.base.toNat + t.2.len ≤ c.tmp.toNat
  apartP : t.2.base.toNat + t.2.len + low ≤ P.toNat ∨ P.toNat + k.size + 8 ≤ t.2.base.toNat

/-- What an encoder is given then, at its first instruction after Go's prologue. It is as in `Pre`, but for where it starts, the offset for a repeat, and the table, whose
entries have `w` bytes, and it may also read what `k` says of the dictionary. -/
structure Given (mem : VG.Mem) (rd wr fr : List Region) (low : Nat) (P : Addr) (c : Call) (w : Nat) (k : Kind) : Prop where
  rd : rd = ⟨c.src, c.slen⟩ :: ⟨P, k.size⟩ :: (c.only k).map Prod.snd
  wr : wr = ⟨c.dst, c.dlen⟩ :: ⟨c.tmp, c.tlen⟩ :: ⟨P + BitVec.ofNat 64 k.size, 8⟩ :: fr
  a0 : mem.readW P 64 = c.dst
  a8 : mem.readW (P + 8) 64 = BitVec.ofNat 64 c.dlen
  a24 : mem.readW (P + 24) 64 = c.src
  a32 : mem.readW (P + 32) 64 = BitVec.ofNat 64 c.slen
  a48 : mem.readW (P + 48) 64 = c.tmp
  as0 : mem.readW (P + BitVec.ofNat 64 (k.size - 16)) 64 = BitVec.ofNat 64 c.s0
  ar0 : mem.readW (P + BitVec.ofNat 64 (k.size - 8)) 64 = BitVec.ofNat 64 c.r0
  s0 : c.s0 ≤ c.slen
  /-- The first repeat does not reach before the content. Without content its offset is 1. -/
  r0 : 0 < c.r0 ∧ c.r0 ≤ max c.s0 1
  /-- Each entry of the table is a position before the start, or 0. -/
  tab : ∀ i, w * i + w ≤ c.tlen → (mem.read (c.tmp + BitVec.ofNat 64 (w * i)) w).toNat < max c.s0 1
  only : ∀ t ∈ c.only k, Only mem low k P c t
  /-- So is each entry, of 4 bytes, of the tables of the dictionary. All have the same length, a power of two of at least 2. -/
  entry : ∀ t ∈ c.tables k.dict, ∀ i, i < c.n → (mem.read (t.2.base + BitVec.ofNat 64 (4 * i)) 4).toNat < max c.s0 1
  len : 0 < k.dict → mem.readW (P + 64) 64 = BitVec.ofNat 64 c.n ∧ ∃ j, 1 ≤ j ∧ j ≤ 32 ∧ c.n = 2 ^ j
  book : k.pts ≠ [] → Phrases mem c.ent c.dir c.book c.blen
  /-- `dst` may be up to 3 bytes shorter than what is to be encoded. -/
  room : c.slen - c.s0 ≤ c.dlen + 3
  /-- User addresses. -/
  dhi : c.dst.toNat + c.dlen < 2 ^ 48
  shi : c.src.toNat + c.slen < 2 ^ 48
  thi : c.tmp.toNat + c.tlen < 2 ^ 48
  phi : P.toNat + k.size + 8 < 2 ^ 63
  plo : low ≤ P.toNat
  /-- `dst`, `src`, `tmp`, and the stack from the frame to the result, are apart. -/
  apart : c.dst.toNat + c.dlen ≤ c.src.toNat ∨ c.src.toNat + c.slen ≤ c.dst.toNat
  apartDT : c.dst.toNat + c.dlen ≤ c.tmp.toNat ∨ c.tmp.toNat + c.tlen ≤ c.dst.toNat
  apartST : c.src.toNat + c.slen ≤ c.tmp.toNat ∨ c.tmp.toNat + c.tlen ≤ c.src.toNat
  apartD : c.dst.toNat + c.dlen + low ≤ P.toNat ∨ P.toNat + k.size + 8 ≤ c.dst.toNat
  apartS : c.src.toNat + c.slen + low ≤ P.toNat ∨ P.toNat + k.size + 8 ≤ c.src.toNat
  apartT : c.tmp.toNat + c.tlen + low ≤ P.toNat ∨ P.toNat + k.size + 8 ≤ c.tmp.toNat

/-- What holds when it returns. -/
structure Did (mem mem' : VG.Mem) (wr : List Region) (P : Addr) (c : Call) (k : Kind) : Prop where
  /-- The result is 0, or `dst` starts with a block of what follows the content, for a decoder that has that content, and the result is the length of the block. Only an encoder
  that uses the phrase book writes entries of it, and then adds 2^32 to the result: without that, a decoder needs no phrase book for the block. -/
  result : mem'.readW (P + BitVec.ofNat 64 k.size) 64 = 0 ∨
    ∃ entries b, (entries = true → k.pts ≠ []) ∧ BookEncodes c.ent ((bytes mem c.src c.slen).take c.s0) c.r0 entries ((bytes mem c.src c.slen).drop c.s0) b ∧ b.length ≤ c.dlen ∧
      mem'.readW (P + BitVec.ofNat 64 k.size) 64 = BitVec.ofNat 64 (b.length + if entries then 2 ^ 32 else 0) ∧ bytes mem' c.dst b.length = b
  /-- Nothing has changed but what it may write. -/
  frame : ∀ x : Addr, ¬ InRegions wr x 1 → mem' x = mem x

/-- An encoder's use of the stack: the arguments are `sp` bytes above the stack pointer, and it has `slots` slots of 8 bytes, the first of them `base` bytes above it. -/
@[reducible] def lay (k : Kind) (sp base slots : Nat) : Lay := { args := k.size, ret := k.size, sp := sp, slots := slots, base := base, ptrs := !k.none, both := true }
/-- How far the arguments of an encoder are above the stack pointer, where its slots begin, and how many it has. Those that are only for blocks with a dictionary have one more,
for which amd64 has a larger frame. Those with a phrase book have the largest frames, and arm64 has the slots in different parts of them. -/
def Fn.frame (C : Cpu) (f : Fn) : Nat × Nat × Nat := match f.dict, f.pts, C.arch with
  | 0, [], _ => (C.enc, 0, C.slots) | _, [], .amd64 => (C.enc + 8, 0, C.slots + 1) | _, [], .arm64 => (C.enc, 0, C.slots)
  | 0, _, .amd64 => (160, 0, 18) | _, _, .amd64 => (168, 0, 19)
  | 0, [_], .arm64 => (168, 16, 7) | _, [_], .arm64 => (184, 16, 8) | 0, _, .arm64 => (168, 48, 10) | _, _, .arm64 => (184, 8, 16)
@[reducible] def Fn.lay (C : Cpu) (f : Fn) : Lay := Encode.lay f.kind (f.frame C).1 (f.frame C).2.1 (f.frame C).2.2
/-- **An encoder of plain blocks is right on the CPU `C` with a dictionary**: from any state that `Given` allows, if the content and the source are together as long
as the encoder takes, and the source alone is long enough and not too long, it returns, no instruction having faulted, and there `Did` holds. -/
def DictEncoder (C : Cpu) (f : Fn) : Prop :=
  ∀ (v : C.State) (c : Call), let L := f.lay C; let P := C.sp v + BitVec.ofNat 64 L.sp
    Given (C.mem v) (C.rd v) (C.wr v) (L.frame (C.sp v)) L.low P c f.w f.kind → (C.sp v).toNat + L.sp < 2 ^ 64 → c.tlen = f.w * f.N → f.lo ≤ c.slen - c.s0 → c.slen ≤ f.hi →
    c.slen - c.s0 ≤ f.most → C.Runs L (f.code C.arch) (fun t => Did (C.mem v) (C.mem t) (C.wr v) P c f.kind ∧ C.Kept v t) f.entry v

/-- **An encoder of plain blocks is right on the CPU `C`**: from any state that `Pre` allows, with a source as long as the encoder takes, it
returns, no instruction having faulted, and there `Done` holds. -/
def Encoder (C : Cpu) (f : Fn) : Prop :=
  ∀ (v : C.State) (dst src tmp : Addr) (dlen slen : Nat), let L := lay ⟨0, []⟩ C.enc 0 C.slots; let P := C.sp v + BitVec.ofNat 64 C.enc
    Pre (C.mem v) (C.rd v) (C.wr v) (L.frame (C.sp v)) L.low P dst src tmp dlen slen (f.w * f.N) → (C.sp v).toNat + C.enc < 2 ^ 64 → f.lo ≤ slen → slen ≤ f.hi →
    C.Runs L (f.code C.arch) (fun t => Done (C.mem v) (C.mem t) (C.wr v) P dst src dlen slen ∧ C.Kept v t) f.entry v

end Minlz.Encode
