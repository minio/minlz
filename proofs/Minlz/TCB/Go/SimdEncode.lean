import Minlz.TCB.Go.Calls
import Minlz.TCB.SimdEncodeAbi
/-! What is trusted of the calls of the encoders of SIMD blocks in Go: how Go keeps the streams and the tables in memory, and that a call is a run of the machine code (`callAsm.IsAsm`
and `callAsmB.IsAsm`). -/
open Go2Lean Std.WP
open VG (Mem Addr)
open Minlz (Cpu)
namespace Minlz.SimdEnc
open Minlz.Asm
/-- What Go code has to see to before it calls an encoder. -/
structure Args.Fine (a : Args) (f : Fn) (m : Mem) : Prop where
  len : 16 ≤ a.slen ∧ a.slen ≤ 8388608
  fit : Fit a.s0 (bytes m a.src a.slen) (streams m a.st)
  lt : (streams m a.st).nTok < 32768
  site : m.readW (a.st + 295024) 64 = 1 → 2 ≤ (streams m a.st).pos
  tab : Before m a.tab (ew f.l f.v) f.tlen (max (streams m a.st).pos 1)
  entry : ∀ t ∈ a.tables f.l, ∀ i, i < a.n → (m.read (t.2.base + BitVec.ofNat 64 (4 * i)) 4).toNat < max a.s0 1
  n : a.tables f.l ≠ [] → ∃ k, 1 ≤ k ∧ k ≤ 32 ∧ a.n = 2 ^ k
  book : f.l.book = true → Phrases m a.ent a.dir a.book a.blen ∧ a.ent 65535 = []
/-- **Trusted**: a call of the encoder `f` on the CPU `C` for the arguments `a`, which are at `P`, from the memory `m` to the memory `m'`. What `Pre` says of the arguments and of where the
buffers are holds if `Fine` does. -/
def RanOn (C : Cpu) (f : Fn) (a : Args) (P : Addr) (m m' : Mem) : Prop := ∃ v t, m = C.mem v ∧ m' = C.mem t ∧ P = C.sp v + BitVec.ofNat 64 (f.frame C).1 ∧
  (a.Fine f m → Pre m (C.rd v) (C.wr v) ((f.lay C).frame (C.sp v)) (f.lay C).low P f.l f.v (ew f.l f.v) f.tlen a) ∧ (C.sp v).toNat + (f.frame C).1 < 2 ^ 64 ∧
  EndsIn C (f.lay C) (real f.l f.v C.arch) .entry v t
/-- **Trusted**: the same, on one of the two CPUs. -/
def Ran (f : Fn) (a : Args) (P : Addr) (m m' : Mem) : Prop := RanOn AMD64.cpu f a P m m' ∨ RanOn ARM64.cpu f a P m m'
/-- The six that need no dictionary, by the number that Go gives them. -/
def asmFn (k : Int) : Fn := match k with
  | 0 => ⟨"encodeFastBlockSIMDAsm", .fast, .w4⟩ | 1 => ⟨"encodeBlockSIMDAsm", .mid, .w4⟩ | 2 => ⟨"encodeBetterBlockSIMDAsm", .better, .w4⟩
  | 3 => ⟨"encodeFastBlockSIMDAsm64K", .fast, .w2⟩ | 4 => ⟨"encodeBlockSIMDAsm64K", .mid, .w2⟩ | _ => ⟨"encodeBetterBlockSIMDAsm64K", .better, .w2⟩
/-- The six that only use the phrase book of one. -/
def bookFn (k : Int) : Fn := match k with
  | 0 => ⟨"encodeFastBlockSIMDPhrasesAsm", .pfast, .w4⟩ | 1 => ⟨"encodeBlockSIMDPhrasesAsm", .pmid, .w4⟩ | 2 => ⟨"encodeBetterBlockSIMDPhrasesAsm", .pbetter, .w4⟩
  | 3 => ⟨"encodeFastBlockSIMDPhrasesAsm64K", .pfast, .w2⟩ | 4 => ⟨"encodeBlockSIMDPhrasesAsm64K", .pmid, .w2⟩ | _ => ⟨"encodeBetterBlockSIMDPhrasesAsm64K", .pbetter, .w2⟩
/-- The eight for the tables of a dictionary, by the numbers of the parser and of the class of the size that Go gives them. -/
def dictFn (k c : Int) : Fn := match k, c with
  | 1, 0 => { name := "encodeBlockSIMDDictBAsm1K", l := .dmid .k1 } | 1, 1 => { name := "encodeBlockSIMDDictBAsm4K", l := .dmid .k4 }
  | 1, 2 => { name := "encodeBlockSIMDDictBAsm16K", l := .dmid .k16 } | 1, _ => { name := "encodeBlockSIMDDictBAsm64K", l := .dmid .k64 }
  | _, 0 => { name := "encodeBetterBlockSIMDDictBAsm1K", l := .dbetter .k1 } | _, 1 => { name := "encodeBetterBlockSIMDDictBAsm4K", l := .dbetter .k4 }
  | _, 2 => { name := "encodeBetterBlockSIMDDictBAsm16K", l := .dbetter .k16 } | _, _ => { name := "encodeBetterBlockSIMDDictBAsm64K", l := .dbetter .k64 }
/-- The eight that use the phrase book too. -/
def dictBookFn (k c : Int) : Fn := match k, c with
  | 1, 0 => { name := "encodeBlockSIMDDictBPhrasesAsm1K", l := .pdmid .k1 } | 1, 1 => { name := "encodeBlockSIMDDictBPhrasesAsm4K", l := .pdmid .k4 }
  | 1, 2 => { name := "encodeBlockSIMDDictBPhrasesAsm16K", l := .pdmid .k16 } | 1, _ => { name := "encodeBlockSIMDDictBPhrasesAsm64K", l := .pdmid .k64 }
  | _, 0 => { name := "encodeBetterBlockSIMDDictBPhrasesAsm1K", l := .pdbetter .k1 } | _, 1 => { name := "encodeBetterBlockSIMDDictBPhrasesAsm4K", l := .pdbetter .k4 }
  | _, 2 => { name := "encodeBetterBlockSIMDDictBPhrasesAsm16K", l := .pdbetter .k16 } | _, _ => { name := "encodeBetterBlockSIMDDictBPhrasesAsm64K", l := .pdbetter .k64 }
end Minlz.SimdEnc
namespace minlz
open Minlz.SimdEnc Minlz.Asm
/-- The words of the record, by their offsets. `lits` is at `b`. -/
def simdStreams.words (s : simdStreams) (b : Addr) : List (Nat × BitVec 64) := [(0, s.nTok.toBitVec), (8, s.nLL.toBitVec), (16, s.nOffc.toBitVec), (24, s.nEsc.toBitVec), (32, s.nRaw.toBitVec), (40, s.nLits.toBitVec), (48, s.nacc.toBitVec),
  (56, s.acc.toBitVec), (64, s.pos.toBitVec), (72, s.rep.toBitVec), (80, b), (88, BitVec.ofNat 64 s.lits.data.size), (295024, s.asmSite.toBitVec), (295032, s.asmBase.toBitVec), (295040, s.asmLen.toBitVec), (295048, s.asmOff.toBitVec)]
/-- **Trusted**: how Go keeps `s` in memory, at `st`. The record is that of `simdStreams` in encode-simd.go. The contract says nothing of the bytes in its arrays. -/
structure Kept (m : Mem) (st b : Addr) (s : simdStreams) : Prop where
  word : ∀ x ∈ s.words b, m.readW (st + BitVec.ofNat 64 x.1) 64 = x.2
  tok : s.tok.size = 32768
  ll : s.ll.size = 32768
  offc : s.offc.size = 32768
  esc : s.esc.size = 65536
  raw : s.raw.size = 131075
  lits : s.lits.data.size < 2 ^ 48
/-- What the contracts of `callAsm` and `callAsmB` ask of an encoder, and of the block with what comes before it. `IsAsm` says nothing of other calls, nor of tables that are not as the contracts have them. -/
def asmEncoder.Asks (e : asmEncoder) (src : Slice UInt8) : Prop := options e ∧ counts e.simdStreams 0 ∧ e.simdStreams.nTok.toInt < 32768 ∧ (e.simdStreams.rep.toInt ≤ e.simdStreams.pos.toInt ∨ e.simdStreams.rep.toInt ≤ 1) ∧
  16 ≤ (src.data.size : Int) ∧ (src.data.size : Int) ≤ 8388608 ∧ e.simdStreams.pos.toInt ≤ src.data.size ∧ (e.simdStreams.lits.data.size : Int) ≤ src.data.size ∧
  e.simdStreams.nLits.toInt + src.data.size ≤ e.simdStreams.pos.toInt + e.simdStreams.lits.data.size ∧ (e.simdStreams.asmSite.toInt = 1 → 2 ≤ e.simdStreams.pos.toInt)
/-- **Trusted**: how Go keeps a table of phrases in memory, at `x`. -/
def Slots (m : Mem) (x : Addr) (t : Slice UInt64) : Prop := ∀ i, i < t.data.size → (m.read (x + BitVec.ofNat 64 (8 * i)) 8).toNat = (t.data[i]!).toNat
/-- **Trusted**: the same for the table with the directory and the entries of the phrase book, to which the arguments `a` point. -/
structure Shown (m : Mem) (a : Args) (t : phraseTab) (dir : Slice UInt32) : Prop where
  tab : Slots m a.pt t.t
  dir : ∀ e, e < 65536 → m.readW (a.dir + BitVec.ofNat 64 (4 * e)) 32 = (dir.data[e]!).toBitVec
  text : At m a.book t.buf
/-- **Trusted**: a call with tables of phrases gets them as its arguments, `pbs` only if `two`, and gives them back as they are in memory after it. -/
structure Tables (m m' : Mem) (a : Args) (two : Prop) (pb pbs pb' pbs' : Option phraseTab) : Prop where
  gone : pb = none → pb' = none
  one : ¬ two ∨ pb = none → pbs' = pbs
  book : ∀ t dir, pb = some t → t.dir = some dir → dir.data.size = 65536 → a.blen = t.buf.data.size ∧ a.ent = entry t.buf dir ∧ Shown m a t dir ∧
    ∃ t' dir', pb' = some t' ∧ t'.dir = some dir' ∧ dir'.data.size = 65536 ∧ t'.t.data.size = t.t.data.size ∧ t'.buf.data.size = t.buf.data.size ∧ Shown m' a t' dir'
  second : two → ∀ t u, pb = some t → pbs = some u → Slots m a.pts u.t ∧ ∃ u', pbs' = some { u with t := u' } ∧ u'.data.size = u.t.data.size ∧ Slots m' a.pts u'
/-- **Trusted**: `callAsm` calls the encoder with the number `k`, with its arguments: without a table of phrases, one that uses no phrase book. The literals are for what is in `src` behind the first `s0` bytes. -/
def asmEncoder.callAsm.IsAsm : Prop := ∀ (e : asmEncoder) (src : Slice UInt8) (k : Int64) (tab : Slice UInt8) (maxOff : Slice Int64) (pb pbs : Option phraseTab) w, e.Asks src → 0 ≤ k.toInt → k.toInt ≤ 5 → (tab.data.size : Int) = tabSize k →
  tabBefore tab k e.simdStreams.pos 0 → indexes pb pbs k → ∃ (a : Args) (P b b' : Addr) (m m' : Mem) (r : Int64) (s' : _root_.minlz.simdStreams) (src' tab' : Slice UInt8) (pb' pbs' : Option phraseTab),
    let f := if pb = none then asmFn k.toInt else bookFn k.toInt
    Ran f a P m m' ∧ (a.slen = src.data.size ∧ a.s0 + e.simdStreams.lits.data.size = src.data.size) ∧ (Kept m a.st b e.simdStreams ∧ At m a.src src ∧ At m a.tab tab) ∧
    asmEncoder.callAsm (some e) src k tab maxOff pb pbs w = .ok ((r, some { e with simdStreams := s' }, src', tab', pb', pbs'), w) ∧
    (Kept m' a.st b' s' ∧ src'.data.size = src.data.size ∧ At m' a.src src' ∧ tab'.data.size = tab.data.size ∧ At m' a.tab tab' ∧ r.toBitVec = m'.readW (P + BitVec.ofNat 64 f.l.ret) 64) ∧
    Tables m m' a (k.toInt = 2 ∨ k.toInt = 5) pb pbs pb' pbs'

/-- The words of a slice are at `a`. -/
def Words (m : Mem) (a : Addr) (t : Slice UInt32) : Prop := ∀ i, i < t.data.size → (m.read (a + BitVec.ofNat 64 (4 * i)) 4).toNat = (t.data[i]!).toNat
/-- **Trusted**: `callAsmB` calls the encoder with the numbers `k` and `c`, with its arguments: without a table of phrases, one that uses no phrase book. Only parser 2 gets `dts`. -/
def asmEncoder.callAsmB.IsAsm : Prop := ∀ (e : asmEncoder) (src : Slice UInt8) (k c : Int64) (t dt dts : Slice UInt32) (maxOff : Slice Int64) (pb pbs : Option phraseTab) w, e.Asks src → 1 ≤ k.toInt → k.toInt ≤ 2 → 0 ≤ c.toInt → c.toInt ≤ 3 → (t.data.size : Int) = wordsSize k c →
  wordsBefore t e.simdStreams.pos 0 → held dt src e.simdStreams → (k.toInt = 2 → (dts.data.size : Int) = dt.data.size ∧ held dts src e.simdStreams) → indexesB pb pbs k c →
  ∃ (a : Args) (P b b' : Addr) (m m' : Mem) (r : Int64) (s' : _root_.minlz.simdStreams) (src' : Slice UInt8) (t' dt' dts' : Slice UInt32) (pb' pbs' : Option phraseTab),
    let f := if pb = none then dictFn k.toInt c.toInt else dictBookFn k.toInt c.toInt
    Ran f a P m m' ∧ (a.slen = src.data.size ∧ a.s0 + e.simdStreams.lits.data.size = src.data.size ∧ a.n = dt.data.size) ∧
    (Kept m a.st b e.simdStreams ∧ At m a.src src ∧ Words m a.tab t ∧ Words m a.dt dt ∧ (k.toInt = 2 → Words m a.dts dts)) ∧
    asmEncoder.callAsmB (some e) src k c t dt dts maxOff pb pbs w = .ok ((r, some { e with simdStreams := s' }, src', t', dt', dts', pb', pbs'), w) ∧
    (Kept m' a.st b' s' ∧ src'.data.size = src.data.size ∧ At m' a.src src' ∧ t'.data.size = t.data.size ∧ Words m' a.tab t' ∧ r.toBitVec = m'.readW (P + BitVec.ofNat 64 f.l.ret) 64) ∧
    (dt'.data.size = dt.data.size ∧ Words m' a.dt dt') ∧ (k.toInt = 2 → dts'.data.size = dts.data.size ∧ Words m' a.dts dts') ∧ (k.toInt = 1 → dts' = dts) ∧ Tables m m' a (k.toInt = 2) pb pbs pb' pbs'
end minlz
