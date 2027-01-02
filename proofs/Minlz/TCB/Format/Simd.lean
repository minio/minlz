import Minlz.TCB.Format.Pivco
import Minlz.TCB.SimdDict
/-! # What a SIMD block can be read as

How the literals and the streams of the operations are put into a block: sections 1.0 to 5 of `SPEC_SIMD.md`, whose section numbers these are, and 2.1 to 2.4 of
`SPEC_DICT.md`. What the operations then do is in `Minlz/TCB/Simd.lean` and `Minlz/TCB/SimdDict.lean`.

This file is trusted. -/
namespace Minlz.Fmt
open Minlz.Block (Byte Book)

/-- What a block takes from its dictionary: the content, the offset for the first repeat, the tables for each stream, and the phrase book. -/
structure Dict where
  content : List Byte
  last : Nat
  tables : Kind → List Lens
  book : Option Book
/-- What a block without a dictionary starts from. -/
def Dict.none : Dict := ⟨[], 1, fun _ => [], .none⟩

/-- 2.2: the data that is stored for the values `xs`, if they are coded. Tokens and literals have their number in front. -/
def Coded (k : Kind) (t : Lens) (xs data : List Byte) : Prop :=
  ∃ p, Pivco t xs p ∧ data = (match k with | .tok | .lit => le 2 xs.length | _ => []) ++ p
/-- 2.3 of `SPEC_DICT.md`: which table of the dictionary a mode selects. -/
def Kind.fromDict : Kind → Nat
  | lit => 5
  | _ => 4
/-- 2.2: the entry `rec` in the records says how the values `xs` are stored as `data`. `cur` is the stream's current table before it, and the last argument is that after it. -/
inductive Entry (ent : Bool) (tables : List Lens) (k : Kind) (cur : Option Lens) : (rec data xs : List Byte) → Option Lens → Prop
  | plain {v xs} : Varint v (8 * xs.length) → Entry ent tables k cur v xs xs cur
  | current {v t data xs} : cur = some t → Varint v (8 * data.length + 1) → Coded k t xs data → Entry ent tables k cur v data xs cur
  | new {v m b t data xs} : Varint v (8 * data.length + m) → Stores ent k m b t → Good ent k t → Coded k t xs data → Entry ent tables k cur (v ++ b) data xs (some t)
  | dict {v i t data xs} : tables[i]? = some t → k.fromDict + i ≤ 7 → Varint v (8 * data.length + (k.fromDict + i)) → Coded k t xs data → Entry ent tables k cur v data xs cur

/-- 4.1: what a chunk has, uncompressed: its flags and its five streams. -/
structure Chunk where
  flags : Byte
  (tok ll sym esc raw : List Byte)
/-- The current table of each stream. -/
abbrev Tables := Kind → Option Lens
/-- 4.1: the record `rec` and the data `data` of a chunk with at most `limit` operations. Each stream has exactly the values that the operations read. -/
inductive Record (ent : Bool) (d : Dict) (limit : Nat) (cur : Tables) : (rec data : List Byte) → Chunk → Tables → Prop
  | mk {c : Chunk} {r1 r2 r3 r4 r5 d1 d2 d3 d4 t1 t2 t3 t4} : c.flags.toNat < 16 →
      Entry ent (d.tables .tok) .tok (cur .tok) r1 d1 c.tok t1 → Entry ent (d.tables .ll) .ll (cur .ll) r2 d2 c.ll t2 →
      Entry ent (d.tables .sym) .sym (cur .sym) r3 d3 c.sym t3 → Entry ent (d.tables .esc) .esc (cur .esc) r4 d4 c.esc t4 → Varint r5 (8 * c.raw.length) →
      1 ≤ c.tok.length → c.tok.length ≤ limit →
      (∀ x ∈ c.tok, Kind.tok.InRange ent x.toNat) → (∀ x ∈ c.ll, Kind.ll.InRange ent x.toNat) → (∀ x ∈ c.sym, Kind.sym.InRange ent x.toNat) →
      c.ll.length = c.tok.countP (fun t => t.toNat / 2 % 2 = 1) → c.sym.length = c.tok.countP (fun t => t.toNat ≤ 135 ∧ t.toNat % 2 = 0) →
      c.esc.length = c.ll.countP (fun n => n.toNat = 33) + c.tok.countP (fun t => t.toNat / 4 = 33) →
      c.raw.length = ((c.sym.map fun s => Simd.symBits s.toNat).sum + (c.tok.map fun t => Simd.Ent.numBits t.toNat).sum + 7) / 8 →
      Record ent d limit cur (c.flags :: (r1 ++ r2 ++ r3 ++ r4 ++ r5)) (d1 ++ d2 ++ d3 ++ d4 ++ c.raw) c
        fun | .tok => t1 | .ll => t2 | .sym => t3 | .esc => t4 | .lit => cur .lit
/-- 4: the records of the chunks, one after the other, and their data. -/
inductive Records (ent : Bool) (d : Dict) (limit : Nat) : Tables → (recs data : List Byte) → List Chunk → Prop
  | nil {cur} : Records ent d limit cur [] [] []
  | cons {cur r a c cur' rs as cs} : Record ent d limit cur r a c cur' → Records ent d limit cur' rs as cs → Records ent d limit cur (r ++ rs) (a ++ as) (c :: cs)
/-- 3: the records of the literal blocks, each of which has 1 to 65535 literals. -/
inductive Literals (ent : Bool) (d : Dict) : Option Lens → (recs data : List Byte) → List (List Byte) → Prop
  | nil {cur} : Literals ent d cur [] [] []
  | cons {cur r a l cur' rs as ls} : Entry ent (d.tables .lit) .lit cur r a l cur' → 1 ≤ l.length → l.length ≤ 65535 → Literals ent d cur' rs as ls →
      Literals ent d cur (r ++ rs) (a ++ as) (l :: ls)
/-- 2: a section is its data, the records, and the size of the records. -/
def Section (recs data out : List Byte) : Prop := ∃ size, Reverse size recs.length ∧ out = data ++ recs ++ size

/-! ### 4.3 The operations -/
/-- The chunk as `Minlz/TCB/Simd.lean` has it. The literals are those of the whole block. -/
def Chunk.streams (c : Chunk) (lits : List Byte) : Simd.Chunk :=
  let get (l : List Byte) (i : Nat) : Byte := l.getD i 0
  ⟨c.flags.toNat % 2 = 1, c.flags.toNat / 2 % 2 = 1, get c.tok, get c.ll, get c.sym, get c.esc, get c.raw, get lits⟩
/-- Where a chunk starts, and where its operations end. The literals, the offset for repeats and the output go on from chunk to chunk. -/
def start (lit last : Nat) (out : List Byte) : Simd.Pos := ⟨0, 0, 0, 0, lit, last, out.length⟩
def stop (book : Book) (c : Chunk) (lits : List Byte) (lit last : Nat) (out : List Byte) : Simd.Pos :=
  Simd.Ent.go book (c.streams lits) 0 c.tok.length (start lit last out)
/-- The chunks take the output from `out` to `fin`, and the literals from number `lit` to number `lit'`. 4.2: a chunk outputs at least as many bytes as it has operations. -/
inductive Runs (book : Book) (lits : List Byte) : (lit last : Nat) → (out : List Byte) → List Chunk → (lit' : Nat) → (fin : List Byte) → Prop
  | nil {lit last out} : Runs book lits lit last out [] lit out
  | cons {lit last out c cs out' lit' fin} :
      Simd.Ent.run book (c.streams lits) 0 c.tok.length (start lit last out) out = some out' → out.length + c.tok.length ≤ out'.length →
      Runs book lits (stop book c lits lit last out).lit (stop book c lits lit last out).last out' cs lit' fin → Runs book lits lit last out (c :: cs) lit' fin

/-- 1.0: the most operations of a chunk. -/
def limit (flags : Byte) : Nat := if flags.toNat % 8 = 6 then 65535 else 1024 * 2 ^ (flags.toNat % 8)
/-- 2: the block `b`, from its flags on, can be read as `out`, which has `size` bytes. `own` is whether it is of type 1, which has no dictionary: it must have literals, and its first operation must have some.
Bits 3 and 4 of the flags, and 2 and 3 of a chunk's, are hints that a decoder ignores. -/
def Simd (own ent : Bool) (d : Dict) (size : Nat) (b out : List Byte) : Prop :=
  ∃ flags lz lit l recs data cs recs' data' ls n fin,
    b = flags :: (lz ++ lit ++ l) ∧ flags.toNat < 32 ∧ flags.toNat % 8 ≤ 6 ∧ Reverse l lz.length ∧
    (lz = [] ∧ recs = [] ∧ data = [] ∨ Section recs data lz) ∧ Records ent d (limit flags) (fun _ => .none) recs data cs ∧ cs.length ≤ 128 ∧
    Section recs' data' lit ∧ Literals ent d .none recs' data' ls ∧ ls.length ≤ 1024 ∧
    (own = true → ls ≠ [] ∧ ∀ c ∈ cs.head?, ∀ t ∈ c.tok.head?, t.toNat / 2 % 2 = 1) ∧
    /- 5: the operations, and then the literals that are left. -/
    Runs ((if ent then d.book else .none).getD fun _ => []) ls.flatten 0 d.last d.content cs n fin ∧ n ≤ ls.flatten.length ∧
    fin ++ ls.flatten.drop n = d.content ++ out ∧ out.length = size
end Minlz.Fmt
