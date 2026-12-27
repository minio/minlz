import Minlz.TCB.Format.File
import Minlz.Format.Read
/-! A program that reads a file as the format says, or finds that it can't be read. Nothing here has to be trusted. -/
namespace Minlz.Fmt
open Minlz.Block (Byte Book)

/-- The type and the data of the first chunk, and what is behind it. -/
def readChunk : List Byte → Option (Nat × List Byte × List Byte)
  | [] => none
  | t :: l => if l.length < 3 ∨ (l.drop 3).length < number (l.take 3) then none else
    some (t.toNat, (l.drop 3).take (number (l.take 3)), (l.drop 3).drop (number (l.take 3)))
def readSized (l : List Byte) : Option (List Byte × List Byte) :=
  (varint l).bind fun (n, r) => if r.length < n then none else some (r.take n, r.drop n)

/-! ### Dictionaries -/
def readTableList (k : Kind) : Nat → List Byte → Option (List Lens × List Byte)
  | 0, l => some ([], l)
  | _ + 1, [] => none
  | n + 1, m :: l => (readTable true k m.toNat l).bind fun (t, l) => (readTableList k n l).map fun (ts, l) => (t :: ts, l)
def readTables : List Byte → Option (Kind → List Lens)
  | a :: b :: c :: d :: e :: l => if 4 < a.toNat ∨ 4 < b.toNat ∨ 4 < c.toNat ∨ 4 < d.toNat ∨ 3 < e.toNat then none else
    (readTableList .tok a.toNat l).bind fun (t1, l) => (readTableList .ll b.toNat l).bind fun (t2, l) => (readTableList .sym c.toNat l).bind fun (t3, l) =>
    (readTableList .esc d.toNat l).bind fun (t4, l) => (readTableList .lit e.toNat l).bind fun (t5, l) =>
    if l = [] then some (fun | .tok => t1 | .ll => t2 | .sym => t3 | .esc => t4 | .lit => t5) else none
  | _ => none
/-- The bytes in pieces of these lengths. -/
def cut : List Nat → List Byte → Option (List (List Byte))
  | [], l => if l = [] then some [] else none
  | n :: ns, l => if l.length < n then none else (cut ns (l.drop n)).map (l.take n :: ·)
def readEntries (l : List Byte) : Option Book :=
  if l.length < 2 ∨ (l.drop 2).length < number (l.take 2) then none else
  let ns := ((l.drop 2).take (number (l.take 2))).map (·.toNat)
  if ∀ n ∈ ns, n ≤ 64 then (cut ns ((l.drop 2).drop (number (l.take 2)))).map fun es i => es.getD i [] else none
def isText (l : List Byte) : Bool := ByteArray.validateUTF8 ⟨(l.map UInt8.ofBitVec).toArray⟩
/-! The parts of a dictionary, which are there if a bit of its flags says so. -/
def readComment (on : Bool) (r : List Byte) : Option (List Byte) :=
  if on then (readSized r).bind fun (x, r) => (read none x).bind fun text => if text.length ≤ 16384 ∧ isText text then some r else none else some r
def readRepeat (on : Bool) (r : List Byte) : Option (Option Nat × List Byte) := if on then (varint r).map fun (p, r) => (some p, r) else some (none, r)
def readAllTables (on : Bool) (r : List Byte) : Option ((Kind → List Lens) × List Byte) :=
  if on then (readSized r).bind fun (x, r) => (readTables x).map fun t => (t, r) else some (fun _ => [], r)
def readBook (on : Bool) (r : List Byte) : Option (Option Book × List Byte) :=
  if on then (readSized r).bind fun (x, r) => (read none x).bind fun all => (readEntries all).map fun k => (some k, r) else some (none, r)
def lastOf (size : Nat) : Option Nat → Option Nat
  | none => some 1
  | some p => if p < size then some (size - p) else none
def readStored (e : Env) (b : List Byte) : Option Dict :=
  match b.drop 8 with
  | [] => none
  | f :: r => if 16 ≤ f.toNat then none else
    (readComment (f.toNat.testBit 3) r).bind fun r =>
    if b.take 8 ≠ le 8 (e.xxh3 (byte (f.toNat % 8) :: r)) then none else
    (readRepeat (f.toNat.testBit 0) r).bind fun (p, r) => (readAllTables (f.toNat.testBit 1) r).bind fun (t, r) => (readBook (f.toNat.testBit 2) r).bind fun (k, r) =>
    (read none r).bind fun c => if 2 ^ 17 < c.length then none else (lastOf c.length p).map fun last => ⟨c, last, t, k⟩

/-! ### Chunks -/
/-- How much of the largest size a dictionary takes from a block of this type. -/
def Stream.taken (s : Stream) (type : Nat) : Nat := if 2 ≤ type then (s.dict.getD .none).content.length else 0
/-- A chunk with a block `b`, whose type has to be one of `types`, behind the checksum `sum`, which is that of `of out`. -/
def readBlock (s : Stream) (types : List Nat) (b : List Byte) (right : List Byte → Bool) : Option (List Byte) :=
  (varint b).bind fun (v, _) => if v / 2 ^ 24 ∉ types then none else
  (readBody s.dict b).bind fun out => if s.most < s.taken (v / 2 ^ 24) + out.length ∨ right out = false then none else some out
def readData (e : Env) (s : Stream) (t : Nat) (d : List Byte) : Option (List Byte) :=
  if t = 0x01 then if d.length < 4 ∨ s.most < (d.drop 4).length ∨ d.take 4 ≠ le 4 (e.crc (d.drop 4)) then none else some (d.drop 4) else
  if t = 0x02 then readBlock s [0, 3, 5] (d.drop 4) fun out => d.take 4 = le 4 (e.crc out) else
  if t = 0x03 then (varint (d.drop 4)).bind fun (_, ops) => readBlock s [0, 3, 5] (d.drop 4) fun _ => d.take 4 = le 4 (e.crc ops) else
  if t = 0x10 ∧ s.simd then readBlock s [1, 2, 4] (d.drop 8) fun out => d.take 8 = le 8 (e.xxh3 out) else none
/-- The dictionary behind an identifier with this `info`. -/
def readDict (e : Env) (info : Nat) (f : List Byte) : Option (Option Dict × List Byte) :=
  if info.testBit 7 then (readChunk f).bind fun (t, c, f) =>
    if t = 0x21 then (readStored e c).map fun d => (some d, f) else
    if t = 0x22 ∧ c.length = 8 then (e.known (number c)).map fun d => (some d, f) else none
  else some (none, f)
def At.size : At → Nat
  | .inside s => s.size
  | _ => 0
def At.stream : At → Option Stream
  | .inside s => some s
  | _ => none
def At.isFirst : At → Bool
  | .first => true
  | _ => false
instance {t} : Decidable (Skipped t) := inferInstanceAs (Decidable (_ ∨ _))
/-- What the chunk with type `t` and data `d` does, if `go` reads what is behind it. -/
def readNext (e : Env) (go : At → List Byte → Option (List Byte)) (p : At) (t : Nat) (d f : List Byte) : Option (List Byte) :=
  if t = 0x20 then if d = [] ∨ varint d = some (p.size, []) then go .between f else none else
  if t = 0xff then
    let info := (d.getD 5 0).toNat
    if p.stream.isSome ∨ d ≠ ident info ∨ 13 < info % 16 then none else
    (readDict e info f).bind fun (dict, f) => go (.inside ⟨info.testBit 6, 2 ^ (10 + info % 16), dict, 0⟩) f else
  if Skipped t then if p.isFirst then none else go p f else
  p.stream.bind fun s => (readData e s t d).bind fun o => (go (.inside { s with size := s.size + o.length }) f).map (o ++ ·)
def readRest (e : Env) : Nat → At → List Byte → Option (List Byte)
  | _, .inside _, [] => none
  | _, _, [] => some []
  | 0, _, _ => none
  | n + 1, p, l => (readChunk l).bind fun (t, d, f) => readNext e (readRest e n) p t d f
/-- What the file is. -/
def readFile (e : Env) (b : List Byte) : Option (List Byte) := readRest e b.length .first b
end Minlz.Fmt
