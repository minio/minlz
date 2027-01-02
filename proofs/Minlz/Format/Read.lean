import Minlz.TCB.Format.Block
/-! A program that reads a block as the format says, or finds that it can't be read. `Block.unique` rests on it: it finds every reading. Nothing here has to be trusted. -/
namespace Minlz.Fmt
open Minlz.Block (Byte Book)

/-! ### Numbers -/
def digits : List Byte → Option (Nat × List Byte)
  | [] => none
  | b :: l => if b.toNat < 128 then some (b.toNat, l) else (digits l).map fun (v, r) => (b.toNat - 128 + 128 * v, r)
def varint (l : List Byte) : Option (Nat × List Byte) :=
  (digits l).bind fun (v, r) => if l.length - r.length ≤ 10 ∧ v < 2 ^ 64 then some (v, r) else none
/-- The number at the end, and what is before it. -/
def reverse (l : List Byte) : Option (Nat × List Byte) := (varint l.reverse).map fun (v, r) => (v, r.reverse)
/-- The records and the data of a section. -/
def readSection (l : List Byte) : Option (List Byte × List Byte) :=
  (reverse l).bind fun (n, r) => if n ≤ r.length then some (r.drop (r.length - n), r.take (r.length - n)) else none

/-! ### Tables -/
def listed (t : Lens) : Array Nat := ((List.range 256).map t).toArray
def look (a : Array Nat) : Lens := fun v => a.getD v 0
def single (t : Lens) : Option Nat := (List.range 256).find? fun v => t v ≠ 0
def isSingle (t : Lens) : Bool := match single t with
  | some v => (List.range 256).all fun u => t u = if u = v then 1 else 0
  | none => false
def isComplete (most : Nat) (l : List Nat) : Bool := l.all (· ≤ most) && weight most l = 2 ^ most
def isGood (ent : Bool) (k : Kind) (t : Lens) : Bool :=
  (isComplete 11 ((List.range 256).map t) || isSingle t) && (List.range 256).all fun v => t v = 0 || decide (k.InRange ent v)
/-- How long a table is, and what it is. -/
def tableSize (ent : Bool) : Kind → Nat → Option Nat
  | k, 2 => some (k.count ent / 2)
  | .tok, 3 => some (if ent then 15 else 11)
  | .ll, 3 => some 6
  | .sym, 3 => some 12
  | .esc, 3 => some 8
  | .lit, 3 => some 7
  | .lit, 4 => some 5
  | _, _ => none
def tableOf (ent : Bool) (b : List Byte) : Kind → Nat → Option Lens
  | k, 2 => some fun v => if v < k.count ent then nibble b v else 0
  | .tok, 3 =>
    if isComplete 15 ((List.range (groupLayout ent).n).map (nibble b)) && decide (ent = true → nibble b 27 = 0 ∧ nibble b 29 = 0) &&
      (List.range (if ent then 3 else 2)).all fun f => isComplete 15 ((List.range 4).map fun j => nibble b ((groupLayout ent).n + 4 * f + j)) then some (tokLens ent b) else none
  | .ll, 3 => if nibble b 11 = 0 then some (llLayout.lens b) else none
  | .sym, 3 => some (symLayout.lens b)
  | .esc, 3 => some (escLayout.lens b)
  | .lit, 3 => if nibble b 13 = 0 then some (litLayout.lens b) else none
  | .lit, 4 => if nibble b 9 = 0 then some (deltaLayout.lens b) else none
  | _, _ => none
/-- Lean would make the array again for each value that is looked up if this were inlined. -/
@[noinline] def keep (ent : Bool) (k : Kind) (a : Array Nat) (l : List Byte) : Option (Lens × List Byte) := if isGood ent k (look a) then some (look a, l) else none
def readTable (ent : Bool) (k : Kind) (m : Nat) (l : List Byte) : Option (Lens × List Byte) :=
  (tableSize ent k m).bind fun n => if n ≤ l.length then
    (tableOf ent (l.take n) k m).bind fun t => keep ent k (listed t) (l.drop n) else none

/-! ### Pivco blocks -/
def grow : Nat → Nat → List (Nat × List Byte) → Option (Tree × List (Nat × List Byte))
  | _, _, [] => none
  | 0, _, _ => none
  | f + 1, d, (d', vs) :: gs => if d' = d then some (.group vs, gs) else
    (grow f (d + 1) ((d', vs) :: gs)).bind fun (l, gs) => (grow f (d + 1) gs).map fun (r, gs) => (.node l r, gs)
def treeOf (t : Lens) : Option Tree :=
  if isSingle t then (single t).map fun v => .group [byte v, byte v] else
  (grow 12 0 (byDepth t)).bind fun (tr, gs) => if gs = [] then some tr else none
/-- The first `n` bits. -/
def unpack (n : Nat) (s : List Byte) : List Bool :=
  let a := s.toArray
  (List.range n).map fun i => (a.getD (i / 8) 0).toNat.testBit (i % 8)
def merge : List Bool → List Byte → List Byte → List Byte
  | [], _, _ => []
  | true :: bs, ls, r :: rs => r :: merge bs ls rs
  | false :: bs, l :: ls, rs => l :: merge bs ls rs
  | _, _, _ => []
/-- Where bit `m` of code `j` of `n` is. -/
def place (d n j m : Nat) : Nat :=
  if d = 8 then 8 * j + m else
  let a := 512 * (n / 512)
  let b := 128 * ((n - a) / 128)
  let vert (w j : Nat) := let s := j % (8 * w) / w * d + m; 8 * (j / (8 * w) * (w * d) + s / 8 * w + j % w) + s % 8
  if j < a then vert 64 j else if j < a + b then 8 * (a / 8 * d) + vert 16 (j - a) else 8 * ((a + b) / 8 * d) + (j - a - b) * d + m
def unflat (d n : Nat) (s : List Byte) : List Nat :=
  let a := s.toArray
  (List.range n).map fun j => ((List.range d).map fun m => let i := place d n j m; if (a.getD (i / 8) 0).toNat.testBit (i % 8) then 2 ^ m else 0).sum
/-- `n` values and what is behind them. What isn't as it has to be is found afterwards. -/
def Tree.read : Tree → Nat → List Byte → Option (List Byte × List Byte)
  | group [a], n, s => some (List.replicate n a, s)
  | group [a, b], n, s => some ((unpack n s).map fun x => if x then b else a, s.drop ((n + 7) / 8))
  | group vs, n, s => some ((unflat vs.length.log2 n s).map fun c => vs.getD c 0, s.drop ((n * vs.length.log2 + 7) / 8))
  | node l r, n, s =>
    if n = 0 then some ([], s) else
    let k := number (s.take 2)
    if n < k then none else
    let s := s.drop 2
    if n - k < k then
      (r.read k s).bind fun (rs, s) => (l.read (n - k) s).map fun (ls, s) => (merge (unpack n s) ls rs, s.drop ((n + 7) / 8))
    else
      (l.read (n - k) s).bind fun (ls, s) => (r.read k s).map fun (rs, s) => (merge (unpack n s) ls rs, s.drop ((n + 7) / 8))
/-- The `n` values of the block `s`. -/
def readPivco (t : Lens) (n : Nat) (s : List Byte) : Option (List Byte) :=
  if n = 0 ∨ 65535 < n then none else
  (treeOf t).bind fun tr => (tr.read n s).bind fun (xs, _) => if xs.length = n ∧ (∀ x ∈ xs, t x.toNat ≠ 0) ∧ s = tr.store xs then some xs else none

/-! ### SIMD blocks -/
def readCoded (k : Kind) (t : Lens) (n : Nat) (s : List Byte) : Option (List Byte) :=
  match k with
  | .tok | .lit => if s.length < 2 then none else readPivco t (number (s.take 2)) (s.drop 2)
  | _ => readPivco t n s
/-- An entry of a stream that has `n` values, if the entry doesn't say how many: the values, the current table, and what is left of the records and of the data. -/
def readEntry (ent : Bool) (tables : List Lens) (k : Kind) (cur : Option Lens) (n : Nat) (recs data : List Byte) :
    Option (List Byte × Option Lens × List Byte × List Byte) :=
  (varint recs).bind fun (v, recs) =>
    if data.length < v / 8 then none else
    let s := data.take (v / 8)
    let data := data.drop (v / 8)
    if v % 8 = 0 then some (s, cur, recs, data) else
    if v % 8 = 1 then cur.bind fun t => (readCoded k t n s).map fun xs => (xs, cur, recs, data) else
    if k.fromDict ≤ v % 8 then tables[v % 8 - k.fromDict]?.bind fun t => (readCoded k t n s).map fun xs => (xs, cur, recs, data) else
    (readTable ent k (v % 8) recs).bind fun (t, recs) => (readCoded k t n s).map fun xs => (xs, some t, recs, data)

def nLit (tok : List Byte) : Nat := tok.countP fun t => t.toNat / 2 % 2 = 1
def nSym (tok : List Byte) : Nat := tok.countP fun t => t.toNat ≤ 135 ∧ t.toNat % 2 = 0
def nEsc (tok ll : List Byte) : Nat := ll.countP (fun n => n.toNat = 33) + tok.countP (fun t => t.toNat / 4 = 33)
def nRaw (tok sym : List Byte) : Nat := ((sym.map fun s => Simd.symBits s.toNat).sum + (tok.map fun t => Simd.Ent.numBits t.toNat).sum + 7) / 8
def readRecord (ent : Bool) (d : Dict) (limit : Nat) (cur : Tables) : List Byte → List Byte → Option (Chunk × Tables × List Byte × List Byte)
  | [], _ => none
  | flags :: recs, data => if 16 ≤ flags.toNat then none else
    (readEntry ent (d.tables .tok) .tok (cur .tok) 0 recs data).bind fun (tok, t1, recs, data) =>
    if tok.length = 0 ∨ limit < tok.length ∨ ¬ ∀ x ∈ tok, Kind.tok.InRange ent x.toNat then none else
    (readEntry ent (d.tables .ll) .ll (cur .ll) (nLit tok) recs data).bind fun (ll, t2, recs, data) =>
    if ll.length ≠ nLit tok ∨ ¬ ∀ x ∈ ll, Kind.ll.InRange ent x.toNat then none else
    (readEntry ent (d.tables .sym) .sym (cur .sym) (nSym tok) recs data).bind fun (sym, t3, recs, data) =>
    if sym.length ≠ nSym tok ∨ ¬ ∀ x ∈ sym, Kind.sym.InRange ent x.toNat then none else
    (readEntry ent (d.tables .esc) .esc (cur .esc) (nEsc tok ll) recs data).bind fun (esc, t4, recs, data) =>
    if esc.length ≠ nEsc tok ll then none else
    (varint recs).bind fun (v, recs) =>
    if v ≠ 8 * nRaw tok sym ∨ data.length < nRaw tok sym then none else
    some (⟨flags, tok, ll, sym, esc, data.take (nRaw tok sym)⟩, (fun | .tok => t1 | .ll => t2 | .sym => t3 | .esc => t4 | .lit => cur .lit), recs, data.drop (nRaw tok sym))
def readRecords (ent : Bool) (d : Dict) (limit : Nat) : Nat → Tables → List Byte → List Byte → Option (List Chunk)
  | _, _, [], data => if data = [] then some [] else none
  | 0, _, _, _ => none
  | f + 1, cur, recs, data => (readRecord ent d limit cur recs data).bind fun (c, cur, recs, data) => (readRecords ent d limit f cur recs data).map (c :: ·)
def readLiterals (ent : Bool) (d : Dict) : Nat → Option Lens → List Byte → List Byte → Option (List (List Byte))
  | _, _, [], data => if data = [] then some [] else none
  | 0, _, _, _ => none
  | f + 1, cur, recs, data => (readEntry ent (d.tables .lit) .lit cur 0 recs data).bind fun (l, cur, recs, data) =>
    if l.length = 0 ∨ 65535 < l.length then none else (readLiterals ent d f cur recs data).map (l :: ·)
def runs (book : Book) (lits : List Byte) (lit last : Nat) (out : List Byte) : List Chunk → Option (Nat × List Byte)
  | [] => some (lit, out)
  | c :: cs => (Simd.Ent.run book (c.streams lits) 0 c.tok.length (start lit last out) out).bind fun out' =>
    if out'.length < out.length + c.tok.length then none else
    let q := stop book c lits lit last out
    runs book lits q.lit q.last out' cs
def startsWithLits (cs : List Chunk) : Bool := match cs with
  | c :: _ => match c.tok with | t :: _ => t.toNat / 2 % 2 = 1 | [] => true
  | [] => true
def readSimd (own ent : Bool) (d : Dict) (size : Nat) : List Byte → Option (List Byte)
  | [] => none
  | flags :: body => if 32 ≤ flags.toNat ∨ 6 < flags.toNat % 8 then none else
    (reverse body).bind fun (n, body) => if body.length < n then none else
    (if n = 0 then some ([], []) else readSection (body.take n)).bind fun (recs, data) =>
    (readRecords ent d (limit flags) recs.length (fun _ => none) recs data).bind fun cs =>
    if 128 < cs.length then none else
    (readSection (body.drop n)).bind fun (recs, data) =>
    (readLiterals ent d recs.length none recs data).bind fun ls =>
    if 1024 < ls.length ∨ own = true ∧ (ls = [] ∨ ¬ startsWithLits cs) then none else
    let lits := ls.flatten
    (runs ((if ent then d.book else none).getD fun _ => []) lits 0 d.last d.content cs).bind fun (n, fin) =>
    let all := fin ++ lits.drop n
    if n ≤ lits.length ∧ all.length = d.content.length + size ∧ all.take d.content.length = d.content then some (all.drop d.content.length) else none

/-! ### Blocks -/
def readBody (dict : Option Dict) (b : List Byte) : Option (List Byte) :=
  (varint b).bind fun (v, r) =>
  let size := v % 2 ^ 24
  let type := v / 2 ^ 24
  let content := (dict.getD .none).content
  if size = 0 ∨ maxSize < size then none else
  if type = 0 then if size < r.length then none else Block.decode size r else
  if type = 1 then if size < b.length + 64 then none else readSimd true false .none size r else
  dict.bind fun d =>
  if maxSize < content.length + size ∨ 5 < type ∨ 4 ≤ type ∧ d.book.isNone then none else
  if type % 2 = 1 then if size < r.length then none else Block.dictDecode (if type = 5 then d.book else none) d.content d.last size r else
  if size < b.length + 64 then none else readSimd false (type = 4) d size r
def read (dict : Option Dict) : List Byte → Option (List Byte)
  | [] => none
  | [0] => some []
  | i :: b => if i ≠ 0 then none else
    match varint b with
    | some (0, r) => if r = [] ∨ maxSize < r.length then none else some r
    | _ => readBody dict b
end Minlz.Fmt
