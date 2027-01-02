import Minlz.TCB.Format.Block
/-! # What a file can be read as

The chunks of a stream, and a dictionary as a stream stores it: "STREAM FORMAT" in `SPEC.md`, and 1 and 3.1 to 3.3 of `SPEC_DICT.md`. `File.unique` proves that no file can be read in two ways.

Not here: indexes and search tables, which are chunks that a decoder skips, a sidecar of a stream with a dictionary, which has no blocks, and streams of Snappy and S2.

This file is trusted. -/
namespace Minlz.Fmt
open Minlz.Block (Byte)

/-- What the format takes from elsewhere: the masked CRC-32C (3) and XXH3, as numbers of 4 and 8 bytes, and the dictionaries that the application has, by their ID. -/
structure Env where
  (crc xxh3 : List Byte → Nat)
  known : Nat → Option Dict

/-! ### 1 of `SPEC_DICT.md`: a dictionary -/
/-- 1.3: one table is a mode and then what a record stores. Token tables are those of a block of type 4. -/
inductive TableList (k : Kind) : List Byte → List Lens → Prop
  | nil : TableList k [] []
  | cons {m : Byte} {b t l ts} : Stores true k m.toNat b t → Good true k t → TableList k l ts → TableList k (m :: (b ++ l)) (t :: ts)
/-- The number of tables of each stream, and then the tables. -/
def AllTables (b : List Byte) (t : Kind → List Lens) : Prop :=
  ∃ b1 b2 b3 b4 b5, b = [byte (t .tok).length, byte (t .ll).length, byte (t .sym).length, byte (t .esc).length, byte (t .lit).length] ++ (b1 ++ b2 ++ b3 ++ b4 ++ b5) ∧
    TableList .tok b1 (t .tok) ∧ TableList .ll b2 (t .ll) ∧ TableList .sym b3 (t .sym) ∧ TableList .esc b4 (t .esc) ∧ TableList .lit b5 (t .lit) ∧
    (∀ k, (t k).length ≤ 4) ∧ (t .lit).length ≤ 3
/-- 1.4: how many entries there are, their lengths, and their bytes. An entry that the book doesn't have is empty. -/
def Entries (b : List Byte) (book : Block.Book) : Prop :=
  ∃ es : List (List Byte), es.length ≤ 65535 ∧ (∀ e ∈ es, e.length ≤ 64) ∧ b = le 2 es.length ++ es.map (fun e => byte e.length) ++ es.flatten ∧ book = fun i => es.getD i []
/-- A part of a dictionary, behind its size. -/
def Sized (b x : List Byte) : Prop := ∃ s, Varint s x.length ∧ b = s ++ x
/-- 1: `b` stores the dictionary `d`. The ID is the hash of what follows it, less the comment and its flag. -/
def Stored (e : Env) (b : List Byte) (d : Dict) : Prop :=
  ∃ (flags : Nat) (comment rep tables book content : List Byte), flags < 16 ∧
    b = le 8 (e.xxh3 (byte (flags % 8) :: (rep ++ tables ++ book ++ content))) ++ byte flags :: (comment ++ (rep ++ tables ++ book ++ content)) ∧
    (if flags.testBit 3 then ∃ x text, Sized comment x ∧ Block .none x text ∧ text.length ≤ 16384 ∧ ∃ s : String, text = s.toUTF8.toList.map (·.toBitVec) else comment = []) ∧
    (if flags.testBit 0 then ∃ p, Varint rep p ∧ p < d.content.length ∧ d.last = d.content.length - p else rep = [] ∧ d.last = 1) ∧
    (if flags.testBit 1 then ∃ x, Sized tables x ∧ AllTables x d.tables else tables = [] ∧ d.tables = fun _ => []) ∧
    (if flags.testBit 2 then ∃ x all bk, Sized book x ∧ Block .none x all ∧ Entries all bk ∧ d.book = some bk else book = [] ∧ d.book = .none) ∧
    Block .none content d.content ∧ d.content.length ≤ 2 ^ 17

/-! ### 4 of `SPEC.md`: chunks -/
/-- 1: a type, the size of the data in 3 bytes, and the data. -/
def chunk (type : Nat) (data : List Byte) : List Byte := byte type :: (le 3 data.length ++ data)
/-- What the identifier of a stream says, its dictionary, and how many bytes the stream has output. -/
structure Stream where
  simd : Bool
  most : Nat
  dict : Option Dict
  size : Nat
/-- 4.1: the data of an identifier. Bits 4 and 5 of `info` are hints. An extension byte says that there is a dictionary: no other flag has a meaning, and one that sets no flag is not allowed. -/
def ident (info : Nat) : List Byte := [0x4d, 0x69, 0x6e, 0x4c, 0x7a, byte info] ++ if info.testBit 7 then [1] else []
/-- 3.2 of `SPEC_DICT.md`: the chunk behind the identifier that gives the dictionary: the whole of it, or its ID. -/
inductive DictChunk (e : Env) : List Byte → Dict → Prop
  | whole {b d} : b.length < 2 ^ 24 → Stored e b d → DictChunk e (chunk 0x21 b) d
  | known {id d} : id < 2 ^ 64 → e.known id = some d → DictChunk e (chunk 0x22 (le 8 id)) d
/-- The largest output of a block of this type. With a dictionary, the content counts too. -/
def Stream.Fits (s : Stream) (type : Nat) (out : List Byte) : Prop := (if 2 ≤ type then (s.dict.getD .none).content.length else 0) + out.length ≤ s.most
/-- A chunk that outputs `out`. -/
inductive Data (e : Env) (s : Stream) : List Byte → List Byte → Prop
  /-- 4.2 -/
  | plain {out} : out.length ≤ s.most → Data e s (chunk 0x01 (le 4 (e.crc out) ++ out)) out
  /-- 4.4 -/
  | block {type b out} : b.length < 2 ^ 24 - 4 → type = 0 ∨ type = 3 ∨ type = 5 → Body s.dict type b out → s.Fits type out → Data e s (chunk 0x02 (le 4 (e.crc out) ++ b)) out
  /-- 4.5: the checksum is that of the block behind its size. -/
  | blockCrc {type h v ops out} : (h ++ ops).length < 2 ^ 24 - 4 → type = 0 ∨ type = 3 ∨ type = 5 → Varint h v → Body s.dict type (h ++ ops) out → s.Fits type out →
      Data e s (chunk 0x03 (le 4 (e.crc ops) ++ (h ++ ops))) out
  /-- 4.5B -/
  | simd {type b out} : s.simd = true → b.length < 2 ^ 24 - 8 → type = 1 ∨ type = 2 ∨ type = 4 → Body s.dict type b out → s.Fits type out →
      Data e s (chunk 0x10 (le 8 (e.xxh3 out) ++ b)) out
/-- 4.7, 4.9, 4.10: the types of the chunks that a decoder skips. -/
def Skipped (type : Nat) : Prop := 0x40 ≤ type ∧ type ≤ 0xbf ∨ type = 0xfe
/-- 4.6: the end of a stream that has output `size` bytes. -/
def Eof (size : Nat) (b : List Byte) : Prop := b = chunk 0x20 [] ∨ ∃ v, Varint v size ∧ b = chunk 0x20 v

/-- Where a file is: at its start, behind the end of a stream, or in one. -/
inductive At
  | first
  | between
  | inside (s : Stream)
/-- The rest of a file, and what it outputs. A file has no bytes, or starts with an identifier or with the end of an empty stream. Each stream has an end. -/
inductive Rest (e : Env) : At → List Byte → List Byte → Prop
  | done {p} : p = .first ∨ p = .between → Rest e p [] []
  | empty {p b f out} : p = .first ∨ p = .between → Eof 0 b → Rest e .between f out → Rest e p (b ++ f) out
  | ident {p info c dict f out} : p = .first ∨ p = .between → info < 256 → info % 16 ≤ 13 → (if info.testBit 7 then ∃ d, DictChunk e c d ∧ dict = some d else c = [] ∧ dict = .none) →
      Rest e (.inside ⟨info.testBit 6, 2 ^ (10 + info % 16), dict, 0⟩) f out → Rest e p (chunk 0xff (ident info) ++ c ++ f) out
  | data {s b o f out} : Data e s b o → Rest e (.inside { s with size := s.size + o.length }) f out → Rest e (.inside s) (b ++ f) (o ++ out)
  | skip {p type x f out} : p ≠ .first → Skipped type → x.length < 2 ^ 24 → Rest e p f out → Rest e p (chunk type x ++ f) out
  | eof {s b f out} : Eof s.size b → Rest e .between f out → Rest e (.inside s) (b ++ f) out
/-- The file `b` can be read as `out`. -/
def File (e : Env) (b out : List Byte) : Prop := Rest e .first b out
end Minlz.Fmt
