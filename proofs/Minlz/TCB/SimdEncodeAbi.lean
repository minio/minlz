import Minlz.TCB.SimdEncodePhrases
import Minlz.TCB.SimdAbi
import Minlz.TCB.Phrases
import Minlz.Simd.Encode.Code
/-! The encoders of SIMD blocks: all of them, what they are given, and what they do, in Verified Garbage's terms. `Encoder` says that one is right on a CPU. -/
namespace Minlz.SimdEnc
open Minlz.Asm
/-- Whether it looks for entries of a phrase book. -/
@[reducible] def L.book : L → Bool | .pfast | .pmid | .pbetter | .pdmid _ | .pdbetter _ => true | _ => false
/-- Whether it is one of those that have a second table, and never look for a match right behind another. -/
@[reducible] def L.top : L → Bool | .better | .dbetter _ | .pbetter | .pdbetter _ => true | _ => false
/-- How many bytes an entry of its tables has. -/
@[reducible] def ew : L → V → Nat | .dmid _, _ | .dbetter _, _ | .pdmid _, _ | .pdbetter _, _ => 4 | _, .w4 => 4 | _, .w2 => 2
/-- How many entries the table has for blocks of a size, if there is a dictionary, or the two tables. -/
@[reducible] def Z.n : Z → Nat | .k64 => 8192 | .k16 => 4096 | .k4 => 1024 | .k1 => 512
@[reducible] def Z.n1 : Z → Nat | .k64 => 65536 | .k16 => 32768 | .k4 => 8192 | .k1 => 4096
@[reducible] def Z.n2 : Z → Nat | .k64 => 8192 | .k16 => 4096 | .k4 => 2048 | .k1 => 512
/-- How many entries there are. The highest levels have two tables, the second right behind the first. -/
@[reducible] def size : L → V → Nat
  | .fast, _ | .pfast, _ => 8192 | .mid, .w4 | .pmid, .w4 => 32768 | .mid, .w2 | .pmid, .w2 => 16384 | .better, .w4 | .pbetter, .w4 => 147456 | .better, .w2 | .pbetter, .w2 => 73728
  | .dmid z, _ | .pdmid z, _ => z.n | .dbetter z, _ | .pdbetter z, _ => z.n1 + z.n2
@[reducible] def L.blen : L → Nat | .dbetter _ | .pdbetter _ => 8 | _ => 6
end Minlz.SimdEnc

namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Answer)
/-- Where the next call goes on, once Go code has done what it was told. -/
def _root_.Minlz.Simd.Answer.next (A : Answer) (z : Streams) : Nat := if 2 ≤ A.code then A.base + A.len else z.pos
end Minlz.SimdEnc

namespace Minlz.SimdEnc
open Minlz.Asm
/-- The arguments that point to the tables with what may be an entry for each hash, and how many of them there are: as many as in the table with that hash. -/
@[reducible] def L.pts : L → V → List (Nat × Nat)
  | .pfast, v => [(5, size .pfast v)] | .pmid, v => [(5, size .pmid v)] | .pdmid z, _ => [(8, z.n)]
  | .pbetter, .w4 => [(7, 131072), (10, 16384)] | .pbetter, .w2 => [(7, 65536), (10, 8192)] | .pdbetter z, _ => [(13, z.n1), (16, z.n2)] | _, _ => []
end Minlz.SimdEnc

namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Answer Apart)
open VG (Mem Addr Region InRegions)
/-- The arguments of a call. -/
structure Args where
  (st src tab : Addr)
  slen : Nat
  /-- The tables of a dictionary, for the levels that use one, how many entries each of them has, and how long its content is, which `src` begins with. -/
  (dt dts : Addr := 0)
  (n s0 : Nat := 0)
  /-- For the levels with the phrase book: the tables of phrases, the directory of the entries, the entries, how many bytes they take with the 64 behind them, and what they are. -/
  (pt pts dir book : Addr := 0)
  blen : Nat := 0
  ent : Simd.Ent.Book := fun _ => []
/-- How many bytes `lits` has: as many as there are behind the content. -/
@[reducible] def Args.cap (a : Args) : Nat := a.slen - a.s0
/-- How many bytes the arguments of a level take. The result is behind them. The highest level has two more even without a dictionary, but does not read them then. -/
@[reducible] def L.ret : L → Nat | .better => 56 | .dmid _ => 64 | .dbetter _ => 104 | .pfast | .pmid => 96 | .pdmid _ => 120 | .pbetter => 136 | .pdbetter _ => 184 | _ => 40
/-- How many bytes of `simdStreams` a level uses. Those with the phrase book also have the count of entries, `ents`. -/
@[reducible] def L.used (l : L) : Nat := if l.book then 295064 else 295056
/-- Those tables, and which arguments point to them. -/
@[reducible] def Args.tables (a : Args) : L → List (Nat × Region)
  | .dmid _ | .pdmid _ => [(5, ⟨a.dt, 4 * a.n⟩)] | .dbetter _ | .pdbetter _ => [(7, ⟨a.dt, 4 * a.n⟩), (10, ⟨a.dts, 4 * a.n⟩)] | _ => []
/-- The same for the phrase book. A table of phrases has 8 bytes for each of its entries, and they can be anything. -/
@[reducible] def Args.phrases (a : Args) (l : L) (v : V) : List (Nat × Region) := match l.pts v with
  | [] => []
  | [t] => [(t.1, ⟨a.pt, 8 * t.2⟩), (l.dir, ⟨a.dir, 262144⟩), (l.text, ⟨a.book, a.blen⟩)]
  | t :: t' :: _ => [(t.1, ⟨a.pt, 8 * t.2⟩), (t'.1, ⟨a.pts, 8 * t'.2⟩), (l.dir, ⟨a.dir, 262144⟩), (l.text, ⟨a.book, a.blen⟩)]
/-- All that an encoder only reads, besides the source. -/
def Args.only (a : Args) (l : L) (v : V) : List (Nat × Region) := a.tables l ++ a.phrases l v
/-- `simdStreams` at `st`, with the offsets that Go gives its fields. `lits` is a slice. -/
def streams (mem : Mem) (st : Addr) : Streams where
  tok i := mem (st + BitVec.ofNat 64 (105 + i))
  ll i := mem (st + BitVec.ofNat 64 (32873 + i))
  sym i := mem (st + BitVec.ofNat 64 (65641 + i))
  esc i := mem (st + BitVec.ofNat 64 (98409 + i))
  raw i := mem (st + BitVec.ofNat 64 (163945 + i))
  lits i := mem (mem.readW (st + 80) 64 + BitVec.ofNat 64 i)
  nTok := (mem.readW st 64).toNat
  nLL := (mem.readW (st + 8) 64).toNat
  nSym := (mem.readW (st + 16) 64).toNat
  nEsc := (mem.readW (st + 24) 64).toNat
  nRaw := (mem.readW (st + 32) 64).toNat
  nLits := (mem.readW (st + 40) 64).toNat
  nacc := (mem.readW (st + 48) 64).toNat
  acc := (mem.readW (st + 56) 64).toNat
  pos := (mem.readW (st + 64) 64).toNat
  rep := (mem.readW (st + 72) 64).toNat
  overlap := mem (st + 104) != 0
/-- The result, which is `ret` bytes behind the first argument at `P`, and what `simdStreams` has with it. -/
def answer (mem : Mem) (P st : Addr) (ret : Nat) : Answer where
  code := (mem.readW (P + BitVec.ofNat 64 ret) 64).toNat
  site := (mem.readW (st + 295024) 64).toNat
  base := (mem.readW (st + 295032) 64).toNat
  len := (mem.readW (st + 295040) 64).toNat
  off := (mem.readW (st + 295048) 64).toNat
/-- `ents`, the count of entries. -/
def ents (mem : Mem) (st : Addr) : Nat := (mem.readW (st + 295056) 64).toNat
/-- How far the streams are filled, and that what they say of offsets and positions is possible. Each operation adds at most one value to a
stream, two to the escapes, and 20 raw bits. The first `s0` bytes of the source are the content of a dictionary, and no literals. -/
structure Fit (s0 : Nat) (src : List Byte) (s : Streams) : Prop where
  tok : s.nTok ≤ 32768
  ll : s.nLL ≤ s.nTok
  sym : s.nSym ≤ s.nTok
  esc : s.nEsc ≤ 2 * s.nTok
  raw : 8 * s.nRaw + s.nacc ≤ 20 * s.nTok + 32
  lits : s.nLits + s0 ≤ s.pos
  pos : s.pos ≤ src.length
  bits : s.nacc < 32 ∧ s.acc < 2 ^ s.nacc
  rep : 0 < s.rep ∧ s.rep ≤ max s.pos 1
/-- All entries of a table, of `w` bytes each, are positions before `b`. -/
def Before (mem : Mem) (tab : Addr) (w tlen b : Nat) : Prop := ∀ i, w * i + w ≤ tlen → (mem.read (tab + BitVec.ofNat 64 (w * i)) w).toNat < b
/-- What each region is that is only read: an argument points to it, and it is apart from what the encoder writes. -/
structure Only (mem : Mem) (low : Nat) (P : Addr) (l : L) (tlen : Nat) (a : Args) (t : Nat × Region) : Prop where
  arg : mem.readW (P + BitVec.ofNat 64 (8 * t.1)) 64 = t.2.base
  hi : t.2.base.toNat + t.2.len < 2 ^ 48
  ds : a.st.toNat + l.used ≤ t.2.base.toNat ∨ t.2.base.toNat + t.2.len ≤ a.st.toNat
  dt : a.tab.toNat + tlen ≤ t.2.base.toNat ∨ t.2.base.toNat + t.2.len ≤ a.tab.toNat
  dl : (mem.readW (a.st + 80) 64).toNat + a.cap ≤ t.2.base.toNat ∨ t.2.base.toNat + t.2.len ≤ (mem.readW (a.st + 80) 64).toNat
  dP : t.2.base.toNat + t.2.len + low ≤ P.toNat ∨ P.toNat + l.ret + 8 ≤ t.2.base.toNat
/-- What an encoder, such as `encodeBlockSIMDAsm(s *simdStreams, src []byte, tab *[128 << 10]byte) int`, is given at its first instruction
after Go's prologue. Its arguments, which the level `l` says the size of, are at `P`, and the result is behind them. It may read `src` and its arguments, may read and
write the struct, the table, as many bytes of `lits` as `src` has behind the content of a dictionary, its result and its own frame, `fr`, which is in the `low` bytes below `P`, and
may touch nothing else. With a dictionary, it may also read the tables of that, and with the phrase book, what belongs to it. -/
structure Pre (mem : Mem) (rd wr fr : List Region) (low : Nat) (P : Addr) (l : L) (v : V) (w tlen : Nat) (a : Args) : Prop where
  rd : rd = ⟨a.src, a.slen⟩ :: ⟨P, l.ret⟩ :: (a.only l v).map Prod.snd
  wr : wr = ⟨a.st, l.used⟩ :: ⟨a.tab, tlen⟩ :: ⟨mem.readW (a.st + 80) 64, a.cap⟩ :: ⟨P + BitVec.ofNat 64 l.ret, 8⟩ :: fr
  a0 : mem.readW P 64 = a.st
  a8 : mem.readW (P + 8) 64 = a.src
  a16 : mem.readW (P + 16) 64 = BitVec.ofNat 64 a.slen
  a32 : mem.readW (P + 32) 64 = a.tab
  len : 16 ≤ a.slen ∧ a.slen ≤ 8388608
  fit : Fit a.s0 (bytes mem a.src a.slen) (streams mem a.st)
  /-- Go code has emptied a full chunk. -/
  lt : (streams mem a.st).nTok < 32768
  /-- `overlap` is a bool. -/
  ov : (mem (a.st + 104)).toNat ≤ 1
  /-- `asmSite` is 1 only behind a match. The highest levels do not read it. -/
  site : l.top = false → mem.readW (a.st + 295024) 64 = 1 → 2 ≤ (streams mem a.st).pos
  tab : Before mem a.tab w tlen (max (streams mem a.st).pos 1)
  only : ∀ t ∈ a.only l v, Only mem low P l tlen a t
  /-- Each entry, of 4 bytes, of the tables of the dictionary is a position in the content, or 0. All have the same length, a power of two of at least 2. -/
  entry : ∀ t ∈ a.tables l, ∀ i, i < a.n → (mem.read (t.2.base + BitVec.ofNat 64 (4 * i)) 4).toNat < max a.s0 1
  n : a.tables l ≠ [] → mem.readW (P + BitVec.ofNat 64 (8 * l.blen)) 64 = BitVec.ofNat 64 a.n ∧ ∃ k, 1 ≤ k ∧ k ≤ 32 ∧ a.n = 2 ^ k
  /-- The phrase book has no entry 65535: a token cannot have that number. -/
  book : l.book = true → Phrases mem a.ent a.dir a.book a.blen ∧ a.ent 65535 = []
  /-- User addresses. -/
  dhi : a.st.toNat + l.used < 2 ^ 48
  shi : a.src.toNat + a.slen < 2 ^ 48
  thi : a.tab.toNat + tlen < 2 ^ 48
  lhi : (mem.readW (a.st + 80) 64).toNat + a.cap < 2 ^ 48
  phi : P.toNat + l.ret + 8 < 2 ^ 63
  plo : low ≤ P.toNat
  /-- The struct, `src`, the table, `lits`, and the stack from the frame to the result, are apart. -/
  ds : Apart a.st l.used a.src a.slen
  dt : Apart a.st l.used a.tab tlen
  dl : Apart a.st l.used (mem.readW (a.st + 80) 64) a.cap
  st : Apart a.src a.slen a.tab tlen
  sl : Apart a.src a.slen (mem.readW (a.st + 80) 64) a.cap
  tl : Apart a.tab tlen (mem.readW (a.st + 80) 64) a.cap
  dP : a.st.toNat + l.used + low ≤ P.toNat ∨ P.toNat + l.ret + 8 ≤ a.st.toNat
  sP : a.src.toNat + a.slen + low ≤ P.toNat ∨ P.toNat + l.ret + 8 ≤ a.src.toNat
  tP : a.tab.toNat + tlen + low ≤ P.toNat ∨ P.toNat + l.ret + 8 ≤ a.tab.toNat
  lP : (mem.readW (a.st + 80) 64).toNat + a.cap + low ≤ P.toNat ∨ P.toNat + l.ret + 8 ≤ (mem.readW (a.st + 80) 64).toNat

/-- What holds when it returns. -/
structure Done (mem mem' : Mem) (wr : List Region) (P : Addr) (l : L) (w tlen : Nat) (a : Args) : Prop where
  /-- With the phrase book, what it added can also copy entries, and it has counted them. -/
  book : l.book = true → Simd.Ent.Call.Right a.ent (bytes mem a.src a.slen) (streams mem a.st) (streams mem' a.st) (ents mem a.st) (ents mem' a.st) (answer mem' P a.st l.ret)
  right : l.book = false → Simd.Call.Right (bytes mem a.src a.slen) (streams mem a.st) (streams mem' a.st) (answer mem' P a.st l.ret)
  -- What the next call needs:
  fit : Fit a.s0 (bytes mem a.src a.slen) (streams mem' a.st)
  ov : (mem' (a.st + 104)).toNat ≤ 1
  site : (answer mem' P a.st l.ret).site = 1 → 2 ≤ (answer mem' P a.st l.ret).next (streams mem' a.st)
  tab : (answer mem' P a.st l.ret).code ≠ 0 → Before mem' a.tab w tlen (max ((answer mem' P a.st l.ret).next (streams mem' a.st)) 1)
  /-- The pointer, the length and the capacity of `lits` are the same, and so are the literals from before the call. Those of earlier chunks of the block are among them, of
  which `Call.Right` says nothing. -/
  hdr : ∀ k, k < 24 → mem' (a.st + BitVec.ofNat 64 (80 + k)) = mem (a.st + BitVec.ofNat 64 (80 + k))
  lits : ∀ i, i < (streams mem a.st).nLits → (streams mem' a.st).lits i = (streams mem a.st).lits i
  /-- Nothing has changed but what it may write. -/
  frame : ∀ x : Addr, ¬ InRegions wr x 1 → mem' x = mem x

section
@[reducible] def lay (ret sp slots base : Nat) : Lay := { args := ret, ret := ret, sp := sp, slots := slots, base := base, ptrs := true }

end
/-- An encoder of SIMD blocks: its name in Go, its level, and how wide the entries of its table are, if the level leaves that open. -/
structure Fn where
  name : String
  l : L
  v : V := .w4
/-- All of them: without a dictionary, and with one, for each size of a block, and the same with the phrase book. check/check.py compares the listing of each with the function that has its name. -/
def encoders : List Fn := [⟨"encodeFastBlockSIMDAsm", .fast, .w4⟩, ⟨"encodeFastBlockSIMDAsm64K", .fast, .w2⟩, ⟨"encodeBlockSIMDAsm", .mid, .w4⟩, ⟨"encodeBlockSIMDAsm64K", .mid, .w2⟩,
  ⟨"encodeBetterBlockSIMDAsm", .better, .w4⟩, ⟨"encodeBetterBlockSIMDAsm64K", .better, .w2⟩,
  { name := "encodeBlockSIMDDictBAsm64K", l := .dmid .k64 }, { name := "encodeBlockSIMDDictBAsm16K", l := .dmid .k16 }, { name := "encodeBlockSIMDDictBAsm4K", l := .dmid .k4 },
  { name := "encodeBlockSIMDDictBAsm1K", l := .dmid .k1 }, { name := "encodeBetterBlockSIMDDictBAsm64K", l := .dbetter .k64 }, { name := "encodeBetterBlockSIMDDictBAsm16K", l := .dbetter .k16 },
  { name := "encodeBetterBlockSIMDDictBAsm4K", l := .dbetter .k4 }, { name := "encodeBetterBlockSIMDDictBAsm1K", l := .dbetter .k1 },
  ⟨"encodeFastBlockSIMDPhrasesAsm", .pfast, .w4⟩, ⟨"encodeFastBlockSIMDPhrasesAsm64K", .pfast, .w2⟩, ⟨"encodeBlockSIMDPhrasesAsm", .pmid, .w4⟩, ⟨"encodeBlockSIMDPhrasesAsm64K", .pmid, .w2⟩,
  ⟨"encodeBetterBlockSIMDPhrasesAsm", .pbetter, .w4⟩, ⟨"encodeBetterBlockSIMDPhrasesAsm64K", .pbetter, .w2⟩,
  { name := "encodeBlockSIMDDictBPhrasesAsm64K", l := .pdmid .k64 }, { name := "encodeBlockSIMDDictBPhrasesAsm16K", l := .pdmid .k16 },
  { name := "encodeBlockSIMDDictBPhrasesAsm4K", l := .pdmid .k4 }, { name := "encodeBlockSIMDDictBPhrasesAsm1K", l := .pdmid .k1 },
  { name := "encodeBetterBlockSIMDDictBPhrasesAsm64K", l := .pdbetter .k64 }, { name := "encodeBetterBlockSIMDDictBPhrasesAsm16K", l := .pdbetter .k16 },
  { name := "encodeBetterBlockSIMDDictBPhrasesAsm4K", l := .pdbetter .k4 }, { name := "encodeBetterBlockSIMDDictBPhrasesAsm1K", l := .pdbetter .k1 }]
/-- How far the arguments are above the stack pointer, and how many slots there are. With a dictionary there is one more, for which amd64 has a larger frame.
With the phrase book there are 13 more than that takes, on both. -/
@[reducible] def Fn.frame (C : Cpu) (f : Fn) : Nat × Nat := match f.l, C.arch with
  | .fast, _ => (C.senc, C.few) | .mid, _ | .better, _ => (C.senc, 11)
  | .pfast, .amd64 | .pmid, .amd64 | .pbetter, .amd64 => (208, 24) | .pfast, .arm64 | .pmid, .arm64 | .pbetter, .arm64 => (216, 24)
  | .pdmid _, .amd64 | .pdbetter _, .amd64 => (216, 25) | .pdmid _, .arm64 | .pdbetter _, .arm64 => (232, 25) | _, .amd64 => (C.senc + 8, 12) | _, .arm64 => (C.senc, 12)
/-- Its use of the stack. -/
@[reducible] def Fn.lay (f : Fn) (C : Cpu) : Lay := SimdEnc.lay f.l.ret (f.frame C).1 (f.frame C).2 C.base
/-- How many bytes its table has. -/
@[reducible] def Fn.tlen (f : Fn) : Nat := ew f.l f.v * size f.l f.v

/-- **An encoder of SIMD blocks is right on the CPU `C`**: from any state that `Pre` allows it returns, no instruction having faulted, and there
`Done` holds. -/
def Encoder (C : Cpu) (f : Fn) : Prop :=
  ∀ (s : C.State) (a : Args), let L := f.lay C; let P := C.sp s + BitVec.ofNat 64 (f.frame C).1
    Pre (C.mem s) (C.rd s) (C.wr s) (L.frame (C.sp s)) L.low P f.l f.v (ew f.l f.v) f.tlen a → (C.sp s).toNat + (f.frame C).1 < 2 ^ 64 →
    C.Runs L (real f.l f.v C.arch) (fun t => Done (C.mem s) (C.mem t) (C.wr s) P f.l (ew f.l f.v) f.tlen a ∧ C.Kept s t) .entry s

end Minlz.SimdEnc
