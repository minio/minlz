import Minlz.TCB.Dict
import Minlz.TCB.Phrases
import Minlz.TCB.Cpu
import Minlz.Rename
import Minlz.Decode.Code
/-! The decoders of plain blocks: their listings, what they are given, and what they do, in Verified Garbage's terms. `Pre` and `Done` are for `decodeBlockAsm`, `Given` and `Did` for
those that use a dictionary. `Decoder` and `DictDecoder` say that they are right on a CPU. -/
namespace Minlz.Decode
open Minlz.Asm
/-- Whether the exact loop has other registers than the fast one. -/
def Kind.turns (k : Kind) : Arch → Bool | .amd64 => false | .arm64 => k.rel
/-- What a register of the exact loop is called in the fast loop, and the way back. -/
def back : R → R | .dx => .r12 | .f4 => .dx | .r12 => .f4 | r => r
def forth : R → R | .r12 => .dx | .dx => .f4 | .f4 => .r12 | r => r
/-- The code of a decoder, by the names of loop `v`. -/
def code (v : Loop) (k : Kind) (a : Arch) (l : Lab) : Code := match v, l.loop with
  | .fast, .exact => bif k.turns a then (text k a l).map (.ren back id) else text k a l
  | .exact, .fast => bif k.turns a then (text k a l).map (.ren forth id) else text k a l
  | _, _ => text k a l
/-- What a register of the fast loop is called on the machine, and the way back. -/
def Kind.regs (k : Kind) (a : Arch) : Ren := match k.rel, k.booked, a with
  | false, _, _ => ⟨id, id, fun _ => rfl⟩
  | true, true, .amd64 => ⟨fun | .ax => .cx | .cx => .dx | .dx => .ax | r => r, fun | .cx => .ax | .dx => .cx | .ax => .dx | r => r, by ren_ok⟩
  | true, false, .amd64 => ⟨fun | .ax => .cx | .cx => .dx | .dx => .ax | .f2 => .f0 | .f3 => .f1 | .f4 => .f2 | .f0 => .f3 | .f1 => .f4 | r => r,
      fun | .cx => .ax | .dx => .cx | .ax => .dx | .f0 => .f2 | .f1 => .f3 | .f2 => .f4 | .f3 => .f0 | .f4 => .f1 | r => r, by ren_ok⟩
  | true, true, .arm64 => ⟨fun | .ax => .cx | .cx => .dx | .dx => .ax | .r12 => .f4 | .f4 => .r12 | .f0 => .f2 | .f1 => .f3 | .f2 => .f0 | .f3 => .f1 | r => r,
      fun | .cx => .ax | .dx => .cx | .ax => .dx | .f4 => .r12 | .r12 => .f4 | .f2 => .f0 | .f3 => .f1 | .f0 => .f2 | .f1 => .f3 | r => r, by ren_ok⟩
  | true, false, .arm64 => ⟨fun | .ax => .cx | .cx => .dx | .dx => .ax | .r12 => .f0 | .f4 => .r12 | .f0 => .f2 | .f1 => .f3 | .f2 => .f4 | .f3 => .f1 | r => r,
      fun | .cx => .ax | .dx => .cx | .ax => .dx | .f0 => .r12 | .r12 => .f4 | .f2 => .f0 | .f3 => .f1 | .f4 => .f2 | .f1 => .f3 | r => r, by ren_ok⟩
/-- The code of a decoder, as Go links it: the blocks that it has, by the names of the machine. -/
def real (k : Kind) (a : Arch) (l : Lab) : Code := bif k.has l then (code .fast k a l).map (.ren (k.regs a).to id) else []
end Minlz.Decode

namespace Minlz.Decode
open Minlz.Asm
open VG (Mem Addr Region InRegions)
/-- What `decodeBlockAsm(dst, src []byte) int` is given, at its first instruction after Go's prologue. Its arguments are at `P`.
It may read `src` and its arguments, may read and write `dst` and its result, and may touch nothing else, not even its frame. -/
structure Pre (mem : Mem) (rd wr : List Region) (P dst src : Addr) (dlen slen : Nat) : Prop where
  rd : rd = [⟨src, slen⟩, ⟨P, 40⟩]
  wr : wr = [⟨dst, dlen⟩, ⟨P + 48, 8⟩]
  a0 : mem.readW P 64 = dst
  a8 : mem.readW (P + 8) 64 = BitVec.ofNat 64 dlen
  a24 : mem.readW (P + 24) 64 = src
  a32 : mem.readW (P + 32) 64 = BitVec.ofNat 64 slen
  /-- User addresses, and none in the first 20 bytes. -/
  dlo : 20 ≤ dst.toNat
  slo : 20 ≤ src.toNat
  dhi : dst.toNat + dlen < 2 ^ 48
  shi : src.toNat + slen < 2 ^ 48
  phi : P.toNat + 56 < 2 ^ 63
  len : dlen < 2 ^ 32
  /-- `dst`, `src`, and the arguments with the result, are apart. -/
  apart : dst.toNat + dlen ≤ src.toNat ∨ src.toNat + slen ≤ dst.toNat
  apartD : dst.toNat + dlen ≤ P.toNat ∨ P.toNat + 56 ≤ dst.toNat
  apartS : src.toNat + slen ≤ P.toNat ∨ P.toNat + 56 ≤ src.toNat

/-- What holds when it returns. -/
structure Done (mem mem' : Mem) (P dst src : Addr) (dlen slen : Nat) : Prop where
  /-- The result is 0 and `dst` is what the block decodes to, or the result is 1. -/
  result : match Block.decode dlen (bytes mem src slen) with
    | some out => mem'.readW (P + 48) 64 = 0 ∧ bytes mem' dst dlen = out
    | none => mem'.readW (P + 48) 64 = 1
  /-- Nothing has changed but `dst` and the result. -/
  frame : ∀ x : Addr, ¬ (⟨dst, dlen⟩ : Region).Contains x 1 → ¬ (⟨P + 48, 8⟩ : Region).Contains x 1 → mem' x = mem x

/-- The arguments of a decoder that uses a dictionary. -/
structure Call where
  /-- `dst`, the block, the phrase book, the directory of its entries, and the content of the dictionary, for a decoder that has that in a buffer of
  its own. For the others the content is at the start of `dst`. -/
  (dst src book dir cont : Addr)
  /-- The sizes of `dst`, of the block, and of the content; the offset for a repeat at the start; and the size of the phrase book with the 64 bytes
  that follow it. -/
  (dlen slen d0 last blen : Nat)
  /-- The entries of the phrase book. -/
  ent : Block.Book

/-- How many bytes the arguments take, and where the result is. -/
def Kind.args (k : Kind) : Nat := match k.rel, k.booked, k.dict with | true, true, _ => 96 | true, false, _ => 80 | false, true, _ => 80 | false, false, true => 64 | false, false, false => 40
def Kind.ret (k : Kind) : Nat := match k.rel, k.booked, k.dict with | true, true, _ => 96 | true, false, _ => 80 | false, true, _ => 80 | false, false, true => 64 | false, false, false => 48
/-- The phrase book, for a block of type 5. -/
def Kind.uses (k : Kind) (ent : Block.Book) : Option Block.Book := match k.booked with | true => some ent | false => none
/-- Where the content is, and how much of `dst` it takes. -/
def Kind.from' (k : Kind) (c : Call) : Addr := match k.rel with | true => c.cont | false => c.dst
def Kind.skip (k : Kind) (c : Call) : Nat := match k.rel with | true => 0 | false => c.d0

/-- What a decoder is given at its first instruction after Go's prologue, `k` says which. Its arguments are at `P`. It may read the block, its arguments,
the phrase book, and the content in a buffer of its own with the 64 bytes after it; may read and write `dst`, its result and its own frame, `fr`, which is in the
`low` bytes below `P`; and may touch nothing else. -/
structure Given (k : Kind) (mem : Mem) (rd wr fr : List Region) (low : Nat) (P : Addr) (c : Call) : Prop where
  rd : rd = [⟨c.src, c.slen⟩, ⟨P, k.args⟩] ++ (if k.booked then [⟨c.dir, 262144⟩, ⟨c.book, c.blen⟩] else []) ++ if k.rel then [⟨c.cont, c.d0 + 64⟩] else []
  wr : wr = [⟨c.dst, c.dlen⟩, ⟨P + BitVec.ofNat 64 k.ret, 8⟩] ++ fr
  a0 : mem.readW P 64 = c.dst
  a8 : mem.readW (P + 8) 64 = BitVec.ofNat 64 c.dlen
  a24 : mem.readW (P + 24) 64 = c.src
  a32 : mem.readW (P + 32) 64 = BitVec.ofNat 64 c.slen
  /-- Without a dictionary there is no content, and the offset for a repeat is 1. -/
  plain : k = .plain → c.d0 = 0 ∧ c.last = 1
  dict : k ≠ .plain → k.rel = false → mem.readW (P + 48) 64 = BitVec.ofNat 64 c.d0 ∧ mem.readW (P + 56) 64 = BitVec.ofNat 64 c.last
  cont : k.rel = true → mem.readW (P + 48) 64 = c.cont ∧ mem.readW (P + 56) 64 = BitVec.ofNat 64 c.d0 ∧ mem.readW (P + 72) 64 = BitVec.ofNat 64 c.last
  book : k.booked = true → mem.readW (P + if k.rel then 80 else 64) 64 = c.book ∧ mem.readW (P + if k.rel then 88 else 72) 64 = c.dir ∧ Phrases mem c.ent c.dir c.book c.blen
  d0 : k.rel = false → c.d0 ≤ c.dlen
  last : 0 < c.last ∧ c.last < 2 ^ 32
  /-- User addresses, and none in the first 20 bytes. -/
  dlo : 20 ≤ c.dst.toNat
  slo : 20 ≤ c.src.toNat
  dhi : c.dst.toNat + c.dlen < 2 ^ 48
  shi : c.src.toNat + c.slen < 2 ^ 48
  bhi : k.booked = true → c.dir.toNat + 262144 < 2 ^ 48 ∧ c.book.toNat + c.blen < 2 ^ 48
  chi : k.rel = true → c.cont.toNat + c.d0 + 64 < 2 ^ 48
  phi : P.toNat + k.ret + 8 < 2 ^ 63
  plo : low ≤ P.toNat
  len : c.dlen < 2 ^ 32
  /-- `dst`, and the stack from the frame to the result, are apart from each other and from what is read. -/
  apart : c.dst.toNat + c.dlen ≤ c.src.toNat ∨ c.src.toNat + c.slen ≤ c.dst.toNat
  apartB : k.booked = true → (c.dst.toNat + c.dlen ≤ c.dir.toNat ∨ c.dir.toNat + 262144 ≤ c.dst.toNat) ∧ (c.dst.toNat + c.dlen ≤ c.book.toNat ∨ c.book.toNat + c.blen ≤ c.dst.toNat)
  apartC : k.rel = true → c.dst.toNat + c.dlen ≤ c.cont.toNat ∨ c.cont.toNat + c.d0 + 64 ≤ c.dst.toNat
  apartD : c.dst.toNat + c.dlen + low ≤ P.toNat ∨ P.toNat + k.ret + 8 ≤ c.dst.toNat
  apartS : c.src.toNat + c.slen + low ≤ P.toNat ∨ P.toNat + k.ret + 8 ≤ c.src.toNat
  apartP : k.booked = true → (c.dir.toNat + 262144 + low ≤ P.toNat ∨ P.toNat + k.ret + 8 ≤ c.dir.toNat) ∧ (c.book.toNat + c.blen + low ≤ P.toNat ∨ P.toNat + k.ret + 8 ≤ c.book.toNat)
  apartQ : k.rel = true → c.cont.toNat + c.d0 + 64 + low ≤ P.toNat ∨ P.toNat + k.ret + 8 ≤ c.cont.toNat

/-- What holds when it returns. -/
structure Did (k : Kind) (mem mem' : Mem) (wr : List Region) (P : Addr) (c : Call) : Prop where
  /-- The result is 0 and `dst`, from where the content ends if it is there, is what the block decodes to, or the result is 1. -/
  result : match Block.dictDecode (k.uses c.ent) (bytes mem (k.from' c) c.d0) c.last (c.dlen - k.skip c) (bytes mem c.src c.slen) with
    | some out => mem'.readW (P + BitVec.ofNat 64 k.ret) 64 = 0 ∧ bytes mem' (c.dst + BitVec.ofNat 64 (k.skip c)) (c.dlen - k.skip c) = out
    | none => mem'.readW (P + BitVec.ofNat 64 k.ret) 64 = 1
  /-- The content of the dictionary is still at the start of `dst`, if it was there, also when the result is 1. Go's `Reader` uses it again for the next block. -/
  kept : bytes mem' c.dst (k.skip c) = bytes mem c.dst (k.skip c)
  /-- Nothing has changed but what it may write. -/
  frame : ∀ x : Addr, ¬ InRegions wr x 1 → mem' x = mem x

/-- A decoder's use of the stack: the arguments are `sp` bytes above the stack pointer, and it has `slots` slots of 8 bytes. -/
@[reducible] def lay (k : Kind) (sp slots : Nat) : Lay := { args := k.args, ret := k.ret, sp := sp, slots := slots, ptrs := true }
/-- How far above the stack pointer Go's prologue leaves the arguments, and how many slots of 8 bytes the code has from the stack pointer up. Only amd64's keeps
something there: the two addresses of the phrase book, two numbers about the content in a buffer of its own, and with those how much of a copy is left. -/
def Kind.frame (C : Cpu) (k : Kind) : Nat × Nat := match k.rel, k.booked, C.arch with
  | true, true, .amd64 => (56, 5) | true, true, .arm64 => (72, 0) | true, false, .amd64 => (40, 3) | true, false, .arm64 => (56, 0)
  | false, true, .amd64 => (32, 2) | false, true, .arm64 => (40, 0) | false, false, _ => (C.dec, 0)
/-- **A decoder `k` that uses a dictionary is right on the CPU `C`.** From any state that `Given` allows it returns, no instruction having faulted, and there `Did`
holds. -/
def DictDecoder (C : Cpu) (k : Kind) : Prop :=
  ∀ (v : C.State) (c : Call), let L := lay k (k.frame C).1 (k.frame C).2; let P := C.sp v + BitVec.ofNat 64 (k.frame C).1
    Given k (C.mem v) (C.rd v) (C.wr v) (L.frame (C.sp v)) L.low P c → (C.sp v).toNat + (k.frame C).1 < 2 ^ 64 →
    C.Runs L (real k C.arch) (fun t => Did k (C.mem v) (C.mem t) (C.wr v) P c ∧ C.Kept v t) .entry v

/-- **minlz's decoder of plain blocks is right on the CPU `C`.** From any state that `Pre` allows it returns, no instruction having
faulted, and there `Done` holds. -/
def Decoder (C : Cpu) : Prop :=
  ∀ (v : C.State) (dst src : Addr) (dlen slen : Nat), let P := C.sp v + BitVec.ofNat 64 C.dec
    Pre (C.mem v) (C.rd v) (C.wr v) P dst src dlen slen → (C.sp v).toNat + C.dec < 2 ^ 64 →
    C.Runs (lay .plain C.dec 0) (real .plain C.arch) (fun t => Done (C.mem v) (C.mem t) P dst src dlen slen ∧ C.Kept v t) .entry v

end Minlz.Decode
