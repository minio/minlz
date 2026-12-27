import Minlz.TCB.Go.Calls
import Minlz.Simd.AMD64.Code
import Minlz.Simd.AVX512.Code
import Minlz.Simd.ARM64.Code
import Minlz.Simd.Count.AMD64.RecordCode
import Minlz.Simd.Count.AVX512.RecordCode
import Minlz.Simd.Count.ARM64.RecordCode
/-! What is trusted of the calls of the loops for SIMD blocks in Go: how Go keeps a chunk in memory (`Rec`), and that a call is a run of the machine code (each `IsAsm`). -/
open Go2Lean Std.WP
open VG (Mem Addr)
namespace minlz
open Minlz.Simd (Part)
open Minlz.Simd.Count.Record (nums)
/-- Where Go keeps the record of a chunk and its streams. -/
structure Place where
  (c tok ll offc esc raw : Addr)
def Place.of (p : Place) : Part → Addr | .tok => p.tok | .ll => p.ll | .off => p.offc | .esc => p.esc
def simdChunk.of (d : simdChunk) : Part → Slice UInt8 | .tok => d.tok | .ll => d.ll | .off => d.offc | .esc => d.esc
/-- The fields of a chunk that are numbers, by their offsets. -/
def simdChunk.num (d : simdChunk) : Nat → Int64
  | 120 => d.nLL | 128 => d.nOff | 136 => d.nEsc | 144 => d.bits | 160 => d.cOut | 168 => d.cLit | 176 => d.cOff | 184 => d.cEsc | 192 => d.cLLEsc | 200 => d.cSumLL
  | 208 => d.cSumEsc | 216 => d.cBits | 224 => d.counted | 232 => d.cut.data[0]! | 240 => d.cut.data[1]! | 248 => d.cut.data[2]! | 256 => d.cut.data[3]! | _ => 0
def fields : List Nat := [120, 128, 136, 144, 160, 168, 176, 184, 192, 200, 208, 216, 224, 232, 240, 248, 256]
/-- The slice `s` is the field of the record `c` at `k`, and has its bytes at `b`, apart from the record. -/
structure Holds (m : Mem) (c : Addr) (k : Nat) (b : Addr) (s : Slice UInt8) : Prop where
  base : nums m c k = b.toNat
  len : nums m c (k + 8) = s.data.size
  bytes : At m b s
  apart : c.toNat + 264 ≤ b.toNat ∨ b.toNat + s.data.size ≤ c.toNat
  top : b.toNat + s.data.size < 2 ^ 48
/-- **Trusted**: how Go keeps the chunk `d` in memory. The record is that of `simdChunk` in decode-simd.go. -/
structure Rec (m : Mem) (p : Place) (d : simdChunk) : Prop where
  tok : Holds m p.c 0 p.tok d.tok
  ll : Holds m p.c 24 p.ll d.ll
  offc : Holds m p.c 48 p.offc d.offc
  esc : Holds m p.c 72 p.esc d.esc
  raw : Holds m p.c 96 p.raw d.raw
  num : ∀ k ∈ fields, nums m p.c k = (d.num k).toBitVec.toNat
  delta : m (p.c + 152) = if d.delta then 1 else 0
  flat : m (p.c + 153) = if d.flat then 1 else 0
  cut : d.cut.data.size = 4
  top : p.c.toNat + 264 < 2 ^ 48
/-- A chunk that Go can have in memory. -/
def Fits (d : simdChunk) : Prop := d.cut.data.size = 4 ∧ ∀ s ∈ [d.tok, d.ll, d.offc, d.esc, d.raw], s.data.size ≤ 2 ^ 40
end minlz

namespace minlz
open Go2Lean
open Minlz.Simd (Chunk)
/-- The chunk that a `simdChunk` is, with its literals. -/
def simdChunk.chunk (d : simdChunk) (lits : Nat → Minlz.Block.Byte) : Chunk where
  delta := d.delta
  flat := d.flat
  tok i := (d.tok.data[i]!).toBitVec
  ll i := (d.ll.data[i]!).toBitVec
  sym i := (d.offc.data[i]!).toBitVec
  esc i := (d.esc.data[i]!).toBitVec
  raw i := (d.raw.data[i]!).toBitVec
  lits
end minlz

open Go2Lean Std.WP
open VG (Mem Addr)
namespace Minlz
open Simd (Part)
open Simd.Count
/-- **Trusted**: a call of one of the functions that count, from the memory `m` to the memory `m'`. The record of the chunk is at `c`, and the stream at `b`. -/
inductive CountRan (g : Part) (c b : Addr) (len : Nat) : Mem → Mem → Prop
  | avx2 {v t} : Record.Pre g (AMD64.cpu.mem v) (AMD64.cpu.rd v) (AMD64.cpu.wr v) (AMD64.cpu.sp v + 8) c b len → (AMD64.cpu.sp v).toNat + 8 < 2 ^ 64 →
      EndsIn AMD64.cpu (Record.lay 32) (Simd.Count.AMD64.Record.code g) .entry v t → CountRan g c b len (AMD64.cpu.mem v) (AMD64.cpu.mem t)
  | avx512 {v t} : Record.Pre g (AMD64.cpu.mem v) (AMD64.cpu.rd v) (AMD64.cpu.wr v) (AMD64.cpu.sp v + 8) c b len → (AMD64.cpu.sp v).toNat + 8 < 2 ^ 64 →
      EndsIn AMD64.cpu (Record.lay 0) (Simd.Count.AVX512.Record.code g) .entry v t → CountRan g c b len (AMD64.cpu.mem v) (AMD64.cpu.mem t)
  | neon {v t} : Record.Pre g (ARM64.cpu.mem v) (ARM64.cpu.rd v) (ARM64.cpu.wr v) (ARM64.cpu.sp v + 8) c b len → (ARM64.cpu.sp v).toNat + 8 < 2 ^ 64 →
      EndsIn ARM64.cpu (Record.lay 16) (Simd.Count.ARM64.Record.code g) .entry v t → CountRan g c b len (ARM64.cpu.mem v) (ARM64.cpu.mem t)
end Minlz
namespace minlz
open Minlz.Simd (Part one)
/-- **Trusted**: `f` calls the function that counts the streams of the part `g`. -/
def CountsBy (g : Part) (f : Option simdChunk → GoM (Option simdChunk)) : Prop := ∀ d, Fits d → ∃ p m m' d',
  Minlz.CountRan g p.c (p.of g) (d.of g).data.size m m' ∧ Rec m p d ∧ f (some d) = .ok (some d') ∧ Rec m' p d'
def simdCountTok.IsAsm : Prop := CountsBy .tok simdCountTok
def simdCountLL.IsAsm : Prop := CountsBy .ll simdCountLL
def simdCountOffc.IsAsm : Prop := CountsBy .off simdCountOffc
def simdCountEsc.IsAsm : Prop := CountsBy .esc simdCountEsc

end minlz

open Go2Lean Std.WP
open VG (Mem Addr)
namespace Minlz
open Simd
/-- What Go code has to see to before it calls a `simdRun…` loop: the counts are right if the record says that they are there, and the first byte of a block is 0 if its literals are differences. -/
def Simd.Run.Call.Fine (a : Run.Call) (m : Mem) : Prop := (Count.Record.nums m a.c 224 = 15 → Counted (a.chunk m) a.n (Count.Record.nums m a.c)) ∧ (a.delta = true → (m.readW a.st 64).toNat = 0 → m a.dst = 0) ∧
  (m.readW (a.st + 16) 64).toNat < 2 ^ 32
/-- **Trusted**: a call of one of the `simdRun…` loops for the arguments `a`, which are at `P`, from the memory `m` to the memory `m'`. What `Run.Pre` says of the arguments and of where the buffers
are holds if `Fine` does. -/
inductive RunRan (a : Run.Call) (P : Addr) : Mem → Mem → Prop
  | avx2 {v t : AMD64.cpu.State} {L : Asm.Lay} (esc : Bool) : L = AMD64.runLay a.flat → P = AMD64.cpu.sp v + BitVec.ofNat 64 L.sp → (AMD64.cpu.sp v).toNat + L.sp < 2 ^ 64 →
      (a.Fine v.mem → Run.Pre v.mem v.rd v.wr (L.frame (AMD64.cpu.sp v)) L.low P a [(v.syms "simdOffTab", 1024), (v.syms "simdPatternTab", 1056)]) →
      AMD64.Tables v.mem (v.syms "simdOffTab") (v.syms "simdPatternTab") → EndsIn AMD64.cpu L (Simd.AMD64.code true a.flat a.delta esc) .entry v t → RunRan a P v.mem (AMD64.cpu.mem t)
  | avx512 {v t : AMD64.cpu.State} {L : Asm.Lay} (esc : Simd.AVX512.Esc) : L = AMD64.runLay512 esc → P = AMD64.cpu.sp v + BitVec.ofNat 64 L.sp → (AMD64.cpu.sp v).toNat + L.sp < 2 ^ 64 →
      (a.Fine v.mem → Run.Pre v.mem v.rd v.wr (L.frame (AMD64.cpu.sp v)) L.low P a (AMD64.tabs512 (v.syms "simdOffTab") (v.syms "simdPermTab") (v.syms "simdLowByteTab") (v.syms "simdIotaTab"))) →
      AMD64.Tables512 v.mem (v.syms "simdOffTab") (v.syms "simdPermTab") (v.syms "simdLowByteTab") (v.syms "simdIotaTab") → EndsIn AMD64.cpu L (Simd.AVX512.code true a.flat a.delta esc) .entry v t →
      RunRan a P v.mem (AMD64.cpu.mem t)
  | neon {v t : ARM64.cpu.State} : P = ARM64.cpu.sp v + 8 → (ARM64.cpu.sp v).toNat + 8 < 2 ^ 64 →
      (a.Fine v.mem → Run.Pre v.mem v.rd v.wr [] 0 P a [(v.syms "simdOffTabNEON", 2048), (v.syms "simdPermTabNEON", 1056)]) →
      ARM64.Tables v.mem (v.syms "simdOffTabNEON") (v.syms "simdPermTabNEON") → EndsIn ARM64.cpu (Run.lay 0 8 16 ARM64.simdSym) (Simd.ARM64.code true a.flat a.delta) .entry v t →
      RunRan a P v.mem (ARM64.cpu.mem t)
end Minlz
namespace minlz
open Minlz.Simd (Counted one)
/-- **Trusted**: how Go keeps the four numbers of `st`. -/
def Four (m : Mem) (a : Addr) (s : Slice Int64) : Prop := s.data.size = 4 ∧ ∀ i, i < 4 → m.readW (a + BitVec.ofNat 64 (8 * i)) 64 = (s.data[i]!).toBitVec
/-- The arguments of a call for operations `k0` on of the chunk `d`. `cap` has the capacities of the slices. -/
def simdRunChunk.call (p : Place) (pd pl ps : Addr) (dst : Slice UInt8) (d : simdChunk) (k0 : Int64) (cap : Minlz.Simd.Run.Lens) : Minlz.Simd.Run.Call :=
  { dst := pd, lits := pl, st := ps, c := p.c, tok := p.tok, ll := p.ll, offc := p.offc, esc := p.esc, raw := p.raw, dlen := dst.data.size, n := d.tok.data.size, k0 := k0.toInt.toNat, cap,
    flat := d.flat, delta := d.delta }
/-- What the contract of `simdRunChunk` asks for. `IsAsm` says nothing of other calls: the loops take the counts of the chunk as they are if the record says that they are there. -/
def simdRunChunk.Asks (dst lits : Slice UInt8) (d : simdChunk) (k0 : Int64) (s : Slice Int64) : Prop :=
  (lastOk (some s) ∧ counted (some d) ∧ valid (some d) ∧ plain (some d) ∧ padded (some d)) ∧ (0 ≤ k0.toInt ∧ k0.toInt ≤ d.tok.data.size) ∧ (d.counted.toInt = 15 → tallied (some d)) ∧
    (d.delta = true ∧ (s.data[0]!).toInt = 0 → (dst.data[0]!).toNat = 0) ∧ 0 < dst.data.size ∧ 0 ≤ (s.data[1]!).toInt ∧ (s.data[1]!).toInt ≤ lits.data.size
/-- **Trusted**: `simdRunChunk` calls one of the loops, the one for the flags of the chunk, with its arguments. -/
def simdRunChunk.IsAsm : Prop := ∀ (dst lits : Slice UInt8) (d : simdChunk) (k0 : Int64) (s : Slice Int64), Fits d → dst.data.size ≤ 2 ^ 40 → lits.data.size ≤ 2 ^ 41 →
  simdRunChunk.Asks dst lits d k0 s → ∃ (p : Place) (pd pl ps P : Addr) (cap : Minlz.Simd.Run.Lens) (m m' : Mem) (r : Int64) (dst' : Slice UInt8) (d' : simdChunk) (s' : Slice Int64),
    Minlz.RunRan (simdRunChunk.call p pd pl ps dst d k0 cap) P m m' ∧ (Rec m p d ∧ At m pd dst ∧ At m pl lits ∧ Four m ps s) ∧
    (d.tok.data.size ≤ cap.tok ∧ d.ll.data.size ≤ cap.ll ∧ d.offc.data.size ≤ cap.sym ∧ d.esc.data.size ≤ cap.esc ∧ d.raw.data.size ≤ cap.raw) ∧
    simdRunChunk dst lits (some d) k0 (some s) = .ok (r, dst', some d', some s') ∧
    (Rec m' p d' ∧ dst'.data.size = dst.data.size ∧ At m' pd dst' ∧ Four m' ps s' ∧ r.toBitVec = m'.readW (P + 72) 64)

end minlz

open Go2Lean Std.WP
open VG (Mem Addr)
namespace Minlz
open Simd
/-- What Go code has to see to before it calls a `simdExec…` loop: the operations read no more than there is, `sz` bytes of each stream and of the literals, 8 or 64 of them in reserve; they
end 64 bytes before the end of `dst`; and the values are valid. `none` is what makes Go choose a loop that reads no escapes. -/
structure Simd.Call.Fine (a : Simd.Call) (m : Mem) (sz : Run.Lens) (none : Prop) : Prop where
  ll : (a.fin m).ll + 8 ≤ sz.ll
  sym : (a.fin m).sym + 8 ≤ sz.sym
  esc : (a.fin m).esc + 8 ≤ sz.esc
  raw : (a.fin m).bit / 8 + 8 ≤ sz.raw
  lit : (a.fin m).lit + 64 ≤ sz.lit
  room : (a.fin m).len + 64 ≤ a.dlen
  sound : Sound (a.chunk m) a.n (a.pos m) (m a.dst)
  last : (m.readW (a.st + 16) 64).toNat < 2 ^ 32
  no : none → (a.fin m).esc = 0
/-- **Trusted**: a call of one of the `simdExec…` loops for the arguments `a`, from the memory `m` to the memory `m'`. What `Pre` says of the arguments and of where the buffers are holds if `Fine`
does. -/
inductive ExecRan (a : Simd.Call) (sz : Run.Lens) (none : Prop) : Mem → Mem → Prop
  | avx2 {v t : AMD64.cpu.State} (esc : Bool) : a.nraw = .none → (esc = false → none) → (AMD64.cpu.sp v).toNat + 24 < 2 ^ 64 →
      (a.Fine v.mem sz none → Pre v.mem v.rd v.wr (AMD64.cpu.sp v + 24) a [(v.syms "simdOffTab", 1024), (v.syms "simdPatternTab", 1056)]) →
      AMD64.Tables v.mem (v.syms "simdOffTab") (v.syms "simdPatternTab") → EndsIn AMD64.cpu (lay a 24 32 AMD64.simdSym) (Simd.AMD64.code false a.flat a.delta esc) .entry v t → ExecRan a sz none v.mem (AMD64.cpu.mem t)
  | avx512 {v t : AMD64.cpu.State} {L : Asm.Lay} {P : Addr} (esc : Simd.AVX512.Esc) : a.nraw = some sz.raw → (esc = .no → none) → L = AMD64.execLay512 a esc → P = AMD64.cpu.sp v + BitVec.ofNat 64 L.sp →
      (AMD64.cpu.sp v).toNat + L.sp < 2 ^ 64 →
      (a.Fine v.mem sz none → Pre v.mem v.rd v.wr P a (AMD64.tabs512 (v.syms "simdOffTab") (v.syms "simdPermTab") (v.syms "simdLowByteTab") (v.syms "simdIotaTab")) [⟨AMD64.cpu.sp v, 8 * L.slots⟩, ⟨P + 24, 32⟩] L.sp) →
      AMD64.Tables512 v.mem (v.syms "simdOffTab") (v.syms "simdPermTab") (v.syms "simdLowByteTab") (v.syms "simdIotaTab") → EndsIn AMD64.cpu L (Simd.AVX512.code false a.flat a.delta esc) .entry v t →
      ExecRan a sz none v.mem (AMD64.cpu.mem t)
  | neon {v t : ARM64.cpu.State} : a.nraw = .none → (ARM64.cpu.sp v).toNat + 8 < 2 ^ 64 →
      (a.Fine v.mem sz none → Pre v.mem v.rd v.wr (ARM64.cpu.sp v + 8) a [(v.syms "simdOffTabNEON", 2048), (v.syms "simdPermTabNEON", 1056)]) →
      ARM64.Tables v.mem (v.syms "simdOffTabNEON") (v.syms "simdPermTabNEON") → EndsIn ARM64.cpu (lay a 8 16 ARM64.simdSym) (Simd.ARM64.code false a.flat a.delta) .entry v t → ExecRan a sz none v.mem (ARM64.cpu.mem t)
end Minlz
namespace minlz
open Minlz.Simd (Sound)
/-- The arguments of a call for the operations from `k` on, `n` of them, of the chunk `d`, from the stream positions `cur`. -/
def execCall (p : Place) (pd pl ps : Addr) (dst : Slice UInt8) (d : simdChunk) (k n : Nat) (cur : Slice Int64) (nraw : Option Nat) : Minlz.Simd.Call :=
  { dst := pd, lits := pl, st := ps, tok := p.tok + BitVec.ofNat 64 k, ll := p.ll + BitVec.ofNat 64 (cur.data[0]!).toInt.toNat, offc := p.offc + BitVec.ofNat 64 (cur.data[1]!).toInt.toNat,
    esc := p.esc + BitVec.ofNat 64 (cur.data[2]!).toInt.toNat, raw := p.raw, dlen := dst.data.size, n, bit := (cur.data[3]!).toInt.toNat, flat := d.flat, delta := d.delta, nraw }
/-- How many bytes of each stream there are from `cur` on, and of the literals. -/
def left (lits : Slice UInt8) (d : simdChunk) (k : Nat) (cur : Slice Int64) : Minlz.Simd.Run.Lens :=
  { tok := d.tok.data.size - k, ll := d.ll.data.size - (cur.data[0]!).toInt.toNat, sym := d.offc.data.size - (cur.data[1]!).toInt.toNat, esc := d.esc.data.size - (cur.data[2]!).toInt.toNat,
    raw := d.raw.data.size, lit := lits.data.size }
/-- **Trusted**: `f` is a call of one of the loops, the one for the flags of the chunk, for the operations from `k` on, `n` of them, on a processor that has the instructions. Go gives the loops no address of the
chunk or of the literals to write to, and keeps `dst` and `st` apart from them, so these stay as they are. 8 bytes after the tokens can be read: `opsCopy` asks for that where it makes the chunk (`loadable`). -/
def ExecAsm (f : GoIO (Slice UInt8 × Slice UInt8 × Option simdChunk × Option (Slice Int64))) (dst lits : Slice UInt8) (d : simdChunk) (k n : Nat) (cur s : Slice Int64) : Prop :=
  ∀ w, ∃ (p : Place) (pd pl ps : Addr) (nraw : Option Nat) (m m' : Mem) (dst' : Slice UInt8) (s' : Slice Int64),
    Minlz.ExecRan (execCall p pd pl ps dst d k n cur nraw) (left lits d k cur) (d.nEsc.toInt = 0) m m' ∧ (Rec m p d ∧ At m pd dst ∧ At m pl lits ∧ Four m ps s) ∧
    f w = .ok ((dst', lits, some d, some s'), w) ∧ dst'.data.size = dst.data.size ∧ At m' pd dst' ∧ Four m' ps s'
/-- What the contract of `simdExec` asks for. `IsAsm` says nothing of other calls: Go panics if one gives it an empty slice, and a loop can fault. -/
def simdExec.Asks (dst lits : Slice UInt8) (d : simdChunk) (n : Int64) (s : Slice Int64) : Prop :=
  (lastOk (some s) ∧ counted (some d) ∧ valid (some d) ∧ plain (some d) ∧ padded (some d)) ∧ (¬ d.flat = true ∧ 0 < n.toInt ∧ n.toInt ≤ d.tok.data.size) ∧
    (0 ≤ (s.data[0]!).toInt ∧ (s.data[0]!).toInt + lenTo (some d) n + 64 ≤ dst.data.size) ∧ (0 ≤ (s.data[1]!).toInt ∧ (s.data[1]!).toInt + readTo (some d) n + 64 ≤ lits.data.size) ∧
    ((s.data[0]!).toInt = 0 → (dst.data[0]!).toNat = 0 ∧ litsTo (some d) 1 = 1)
def simdExec.IsAsm : Prop := ∀ (dst lits : Slice UInt8) (d : simdChunk) (n : Int64) (s : Slice Int64), Fits d → dst.data.size ≤ 2 ^ 40 → lits.data.size ≤ 2 ^ 41 → simdExec.Asks dst lits d n s →
  ExecAsm (simdExec dst lits (some d) n (some s)) dst lits d 0 n.toInt.toNat (Slice.ofList (List.replicate 4 0)) s
/-- The same for `simdExecFlat`. -/
def simdExecFlat.Asks (dst lits : Slice UInt8) (d : simdChunk) (k0 k : Int64) (cur s : Slice Int64) : Prop :=
  (lastOk (some s) ∧ counted (some d) ∧ valid (some d) ∧ plain (some d) ∧ padded (some d)) ∧ (d.flat = true ∧ 0 ≤ k0.toInt ∧ k0.toInt < k.toInt ∧ k.toInt ≤ d.tok.data.size) ∧ «at» (some d) k0 cur ∧
    (32 ≤ (s.data[0]!).toInt ∧ (s.data[0]!).toInt + lenTo (some d) k - lenTo (some d) k0 + 64 ≤ dst.data.size) ∧
    (0 ≤ (s.data[1]!).toInt ∧ (s.data[1]!).toInt + readTo (some d) k - readTo (some d) k0 + 64 ≤ lits.data.size)
def simdExecFlat.IsAsm : Prop := ∀ (dst lits : Slice UInt8) (d : simdChunk) (k0 k : Int64) (cur s : Slice Int64), Fits d → dst.data.size ≤ 2 ^ 40 → lits.data.size ≤ 2 ^ 41 →
  simdExecFlat.Asks dst lits d k0 k cur s → ExecAsm (simdExecFlat dst lits (some d) k0 k cur (some s)) dst lits d k0.toInt.toNat (k.toInt - k0.toInt).toNat cur s
end minlz

open Go2Lean Std.WP
open VG (Mem Addr)
namespace Minlz
open Simd
namespace Simd.Ent
/-- What Go code has to see to before it calls one of these loops: the operations read no more than there is, `sz` bytes of each stream and of the literals, 8 or 64 of them in reserve;
`top` is in the output, or they all end 64 bytes before its end; the first position is far enough; and the values are valid, and no error was found yet. -/
structure Call.Fine (a : Ent.Call) (m : Mem) (sz : Run.Lens) : Prop where
  ll : (a.fin m).ll + 8 ≤ sz.ll
  sym : (a.fin m).sym + 8 ≤ sz.sym
  esc : (a.fin m).esc + 8 ≤ sz.esc
  raw : (a.fin m).bit / 8 + 8 ≤ sz.raw
  lit : (a.fin m).lit + 64 ≤ sz.lit
  phr : match a.phrases with
    | some s => ∀ e, e < 65535 → ptrAt m a.dir e % 2 ^ 24 + 64 ≤ s ∧ ptrAt m a.dir e / 2 ^ 24 ≤ 64
    | none => ∀ i, i < a.n → ((a.chunk m).tok i).toNat < 136
  min : 64 ≤ a.dlen
  room : a.top ≤ a.dlen + a.cl ∨ (a.fin m).len + 64 ≤ a.dlen + a.cl
  top : a.top ≤ 2 ^ 62
  first : 0 < (a.pos m).len ∧ (a.flat = true → 32 ≤ (a.pos m).len) ∧ a.cl ≤ (a.pos m).len ∧ (a.pos m).len ≤ a.dlen + a.cl
  last : 0 < (a.pos m).last ∧ (a.pos m).last < 2 ^ 32
  good : ∀ i, i < a.n → Good (a.chunk m) i (go (a.phr m) (a.chunk m) 0 i (a.pos m))
  flag : m.readW (a.st + 24) 64 = 0
/-- **Trusted**: a call of one of these loops for the arguments `a`, which are at `P`, from the memory `m` to the memory `m'`. What `Pre` says of the arguments and of where the buffers are holds
if `Fine` does. -/
inductive EntRan (a : Ent.Call) (sz : Run.Lens) (P : Addr) : Mem → Mem → Prop
  | avx2 {v t : AMD64.cpu.State} : a.nraw = none → P = AMD64.cpu.sp v + BitVec.ofNat 64 (AMD64.entSp a.cont.isSome) → (AMD64.cpu.sp v).toNat + AMD64.entSp a.cont.isSome < 2 ^ 64 →
      (a.Fine v.mem sz → Pre v.mem v.rd v.wr P a [(v.syms "simdOffTab", 1024), (v.syms "simdPatternTab", 1056)] (AMD64.entFr a.cont.isSome (AMD64.cpu.sp v)) (if a.cont.isSome then 80 else 0)) →
      AMD64.Tables v.mem (v.syms "simdOffTab") (v.syms "simdPatternTab") →
      EndsIn AMD64.cpu (Ent.lay (AMD64.entSp a.cont.isSome) 32 AMD64.simdSym) (Simd.AMD64.ent a.cont.isSome a.flat a.delta) .entry v t → EntRan a sz P v.mem (AMD64.cpu.mem t)
  | avx512 {v t : AMD64.cpu.State} : a.nraw = some sz.raw → a.cont = none → P = AMD64.cpu.sp v + BitVec.ofNat 64 1200 → (AMD64.cpu.sp v).toNat + 1200 < 2 ^ 64 →
      (a.Fine v.mem sz → Pre v.mem v.rd v.wr P a (AMD64.tabs512 (v.syms "simdOffTab") (v.syms "simdPermTab") (v.syms "simdLowByteTab") (v.syms "simdIotaTab") ++ [(v.syms "simdEntTab", 192)])
        (Ent.fr512 (AMD64.cpu.sp v)) 1200) →
      AMD64.Tables512 v.mem (v.syms "simdOffTab") (v.syms "simdPermTab") (v.syms "simdLowByteTab") (v.syms "simdIotaTab") →
      AMD64.EntTabOk512 (fun i => (v.mem (v.syms "simdEntTab" + BitVec.ofNat 64 i)).toNat) →
      EndsIn AMD64.cpu (Ent.lay512 AMD64.entSym512) (Simd.AVX512.ent false a.flat a.delta) .entry v t → EntRan a sz P v.mem (AMD64.cpu.mem t)
  | neon {v t : ARM64.cpu.State} : a.nraw = none → P = ARM64.cpu.sp v + BitVec.ofNat 64 (ARM64.entSp a.cont.isSome) → (ARM64.cpu.sp v).toNat + ARM64.entSp a.cont.isSome < 2 ^ 64 →
      a.cl + 96 ≤ a.dst.toNat →
      (a.Fine v.mem sz → Pre v.mem v.rd v.wr P a [(v.syms "simdOffTabNEON", 2048), (v.syms "simdPermTabNEON", 1056)] (ARM64.entFr a.cont.isSome (ARM64.cpu.sp v)) (if a.cont.isSome then 80 else 0)) →
      ARM64.Tables v.mem (v.syms "simdOffTabNEON") (v.syms "simdPermTabNEON") →
      EndsIn ARM64.cpu (Ent.lay64 (ARM64.entSp a.cont.isSome) ARM64.simdSym (ARM64.entBuf a.cont.isSome)) (Simd.ARM64.ent a.cont.isSome a.flat a.delta) .entry v t → EntRan a sz P v.mem (ARM64.cpu.mem t)
end Simd.Ent
end Minlz
namespace minlz
/-- **Trusted**: how Go keeps a phrase book in memory, its bytes at `b` and its directory at `r`. -/
def Shelf (m : Mem) (b r : Addr) (k : dictPhrases) : Prop := At m b k.buf ∧ ∃ dir, k.dir = some dir ∧ ∀ e, e < 65536 → m.readW (r + BitVec.ofNat 64 (4 * e)) 32 = (dir.data[e]!).toBitVec
/-- The arguments of a call: those of the other loops, and the phrase book, where to stop, and the content if it has any bytes. -/
def entCall (p : Place) (pd pl ps pb pr pc : Addr) (dst cont : Slice UInt8) (d : simdChunk) (book : Option dictPhrases) (k n : Nat) (cur : Slice Int64) (top : Nat) (nraw : Option Nat) : Minlz.Simd.Ent.Call :=
  { toCall := execCall p pd pl ps dst d k n cur nraw, book := pb, dir := pr, phrases := book.map fun b => b.buf.data.size, top, cont := if cont.data.size = 0 then none else some (pc, cont.data.size) }
/-- What the contract of `simdEntAsm` asks for. `IsAsm` says nothing of other calls. -/
def simdEntAsm.Asks (dst cont lits : Slice UInt8) (d : simdChunk) (book : Option dictPhrases) (k n : Int64) (cur : Slice Int64) («end» : Int64) (s : Slice Int64) : Prop :=
  (lastOk (some s) ∧ counted (some d) ∧ valid (some d) ∧ padded (some d) ∧ booked book (some d)) ∧ (0 ≤ k.toInt ∧ k.toInt ≤ n.toInt ∧ n.toInt ≤ d.tok.data.size) ∧ «at» (some d) k cur ∧
    (0 < (s.data[0]!).toInt ∧ (d.flat = true → 32 ≤ (s.data[0]!).toInt) ∧ cont.data.size ≤ (s.data[0]!).toInt ∧ (s.data[0]!).toInt ≤ (cont.data.size : Int) + dst.data.size) ∧
    (0 ≤ (s.data[1]!).toInt ∧ (s.data[1]!).toInt + readTo (some d) n - readTo (some d) k + 64 ≤ lits.data.size) ∧
    ((s.data[3]!).toInt = 0 ∧ 64 ≤ dst.data.size ∧ 0 ≤ «end».toInt ∧ («end».toInt ≤ (cont.data.size : Int) + dst.data.size ∨ «end».toInt = 4611686018427387904 ∧ within (some d) (some s) k n cont dst))
/-- **Trusted**: `simdEntAsm` runs nothing and returns `k`, on a processor without the instructions or if there is no operation, or it calls one of the loops, the one for the flags of the chunk and for a
content if there is one, for the operations from `k` on, up to `n`. Go gives the loops no address of the chunk, the literals, the content or the phrase book to write to, and keeps `dst` and `st` apart from them, so these
stay as they are. 8 bytes after the tokens can be read, and 64 after the content. -/
def simdEntAsm.IsAsm : Prop := ∀ (dst cont lits : Slice UInt8) (d : simdChunk) (book : Option dictPhrases) (k n : Int64) (cur : Slice Int64) («end» : Int64) (s : Slice Int64) (w : World),
  Fits d → dst.data.size ≤ 2 ^ 40 → cont.data.size ≤ 2 ^ 40 → lits.data.size ≤ 2 ^ 41 → simdEntAsm.Asks dst cont lits d book k n cur «end» s →
  simdEntAsm dst cont lits (some d) book k n cur «end» (some s) w = .ok ((k, dst, cont, lits, some d, book, some s), w) ∨
  ∃ (p : Place) (pd pl ps pb pr pc P : Addr) (nraw : Option Nat) (m m' : Mem) (r : Int64) (dst' : Slice UInt8) (s' : Slice Int64),
    let a := entCall p pd pl ps pb pr pc dst cont d book k.toInt.toNat (n.toInt - k.toInt).toNat cur «end».toInt.toNat nraw
    Minlz.Simd.Ent.EntRan a (left lits d k.toInt.toNat cur) P m m' ∧ (Rec m p d ∧ At m pd dst ∧ At m pl lits ∧ At m pc cont ∧ Four m ps s ∧ ∀ b, book = some b → Shelf m pb pr b) ∧
    simdEntAsm dst cont lits (some d) book k n cur «end» (some s) w = .ok ((r, dst', cont, lits, some d, book, some s'), w) ∧ dst'.data.size = dst.data.size ∧ At m' pd dst' ∧ Four m' ps s' ∧
    r.toInt = k.toInt + a.ran m' P
end minlz
