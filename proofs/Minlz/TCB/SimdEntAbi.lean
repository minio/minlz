import Minlz.TCB.SimdDict
import Minlz.TCB.SimdAbi
/-! The loops for SIMD blocks with a phrase book or a dictionary: what they are given, and what they do. -/
namespace Minlz.Simd.Ent
open Minlz.Asm
open VG (Mem Addr Region)
/-- The number of 32 bits that the directory of a phrase book has for entry `e`: where in the book it begins, and in the top byte how long it is. -/
def ptrAt (mem : Mem) (dir : Addr) (e : Nat) : Nat := (mem.readW (dir + BitVec.ofNat 64 (4 * e)) 32).toNat
/-- The phrase book that is in memory. -/
def bookAt (mem : Mem) (book dir : Addr) : Book := fun e =>
  (List.range (ptrAt mem dir e / 2 ^ 24)).map fun j => mem (book + BitVec.ofNat 64 (ptrAt mem dir e % 2 ^ 24 + j))

/-- The arguments of a loop: those of the other loops, and the phrase book. `phrases` is its size, or none if there is no phrase book, and `top` is where
the operations have to end that the loop runs. Positions in the output count from the start of the content, if there is one. The loops with AVX-512 take the length
of `raw` too, and no content. -/
structure Call extends Simd.Call where
  (book dir : Addr)
  phrases : Option Nat
  top : Nat
  /-- The content of a dictionary, and its size, for the loops that leave it in a buffer of its own. With the others all of the output is in `dst`. -/
  cont : Option (Addr × Nat) := none
namespace Call
variable (a : Call) (mem : Mem)
def phr : Book := bookAt mem a.book a.dir
def chunk : Chunk := a.toCall.chunk mem
def pos : Pos := a.toCall.pos mem
/-- Where the operations end, if the loop runs all of them. -/
def fin : Pos := go (a.phr mem) (a.chunk mem) 0 a.n (a.pos mem)
/-- How long the content is, and where: the output from position `cl` on is in `dst`. -/
def cl : Nat := match a.cont with | some c => c.2 | none => 0
/-- The first `n` bytes of the output. -/
def out (n : Nat) : Bytes := match a.cont with | some c => bytes mem c.1 c.2 ++ bytes mem a.dst (n - c.2) | none => bytes mem a.dst n
/-- What may be read: of each stream what the operations use of it and 8 bytes more, or 64 of the literals; all of `raw` if its length is given; the phrase book with its directory; and the content and 64 bytes more. -/
def bufs : List (Addr × Nat) :=
  [(a.tok, a.n + 8), (a.ll, (a.fin mem).ll + 8), (a.offc, (a.fin mem).sym + 8), (a.esc, (a.fin mem).esc + 8), (a.raw, max ((a.fin mem).bit / 8 + 8) (a.nraw.getD 0)), (a.lits, (a.fin mem).lit + 64)] ++
    (match a.phrases with | some s => [(a.dir, 262144), (a.book, s)] | none => []) ++ match a.cont with | some c => [(c.1, c.2 + 64)] | none => []
/-- The arguments in their order. The loops that have the content in `dst` do not use the last two. -/
def args : List Addr := match a.nraw with
  | some k => [a.dst, a.lits, a.tok, a.ll, a.offc, a.raw, BitVec.ofNat 64 k, a.esc, BitVec.ofNat 64 a.n, BitVec.ofNat 64 a.bit, a.st, a.book, a.dir, BitVec.ofNat 64 a.top] ++ []
  | none => [a.dst, a.lits, a.tok, a.ll, a.offc, a.raw, a.esc, BitVec.ofNat 64 a.n, BitVec.ofNat 64 a.bit, a.st, a.book, a.dir, BitVec.ofNat 64 a.top] ++
    match a.cont with | some c => [c.1, BitVec.ofNat 64 c.2] | none => []
/-- How far the result is after the first argument. -/
def ret : Nat := if a.nraw.isSome then 112 else 120
/-- How many operations the loop says it ran. -/
def ran (mem' : Mem) (P : Addr) : Nat := (mem'.readW (P + BitVec.ofNat 64 a.ret) 64).toNat
end Call
/-- What a loop is given, at its first instruction after Go's prologue. Its arguments are at `P`, and the place for its result is after them. It may
read the streams, the phrase book, the content, its tables `tabs` and its arguments, may read and write `dst`, `st`, the arguments from `esc` on and `fr`, which is in
the `low` bytes below the arguments, and may touch nothing else. -/
structure Pre (mem : Mem) (rd wr : List Region) (P : Addr) (a : Call) (tabs : List (Addr × Nat)) (fr : List Region := []) (low : Nat := 0) : Prop where
  rd : rd = (a.bufs mem ++ tabs).map (fun b => ⟨b.1, b.2⟩) ++ [⟨P, a.ret + 8⟩]
  wr : wr = [⟨a.dst, a.dlen⟩, ⟨a.st, 32⟩, ⟨P + 48, 8⟩, ⟨P + 56, a.ret - 48⟩, ⟨P + BitVec.ofNat 64 a.ret, 8⟩] ++ fr
  args : ∀ k, (h : k < a.args.length) → mem.readW (P + BitVec.ofNat 64 (8 * k)) 64 = a.args[k]
  /-- The directory's entries are in the phrase book, with 64 bytes to read at each. Without a phrase book, no token asks for an entry. -/
  phr : match a.phrases with
    | some s => ∀ e, e < 65535 → ptrAt mem a.dir e % 2 ^ 24 + 64 ≤ s ∧ ptrAt mem a.dir e / 2 ^ 24 ≤ 64
    | none => ∀ i, i < a.n → ((a.chunk mem).tok i).toNat < 136
  /-- The length of `raw`: it has all bits that the operations use. -/
  raw : ∀ k, a.nraw = some k → (a.fin mem).bit ≤ 8 * k
  /-- User addresses. -/
  dhi : a.dst.toNat + a.dlen < 2 ^ 48
  shi : a.st.toNat + 32 < 2 ^ 48
  bhi : ∀ b ∈ a.bufs mem ++ tabs, b.1.toNat + b.2 < 2 ^ 48
  phi : P.toNat + a.ret + 8 < 2 ^ 63
  plo : low ≤ P.toNat
  /-- What is written is apart from everything else. -/
  ds : Apart a.dst a.dlen a.st 32
  bd : ∀ b ∈ a.bufs mem ++ tabs, Apart b.1 b.2 a.dst a.dlen
  bs : ∀ b ∈ a.bufs mem ++ tabs, Apart b.1 b.2 a.st 32
  dP : a.dst.toNat + a.dlen + low ≤ P.toNat ∨ P.toNat + a.ret + 8 ≤ a.dst.toNat
  sP : a.st.toNat + 32 + low ≤ P.toNat ∨ P.toNat + a.ret + 8 ≤ a.st.toNat
  bP : ∀ b ∈ a.bufs mem ++ tabs, b.1.toNat + b.2 + low ≤ P.toNat ∨ P.toNat + a.ret + 8 ≤ b.1.toNat
  /-- The output of a SIMD block has more than 64 bytes. `top` is in `dst`, or all operations end at least 64 bytes before the end of `dst`: then `top` can be a number that is out of reach. -/
  min : 64 ≤ a.dlen
  room : a.top ≤ a.dlen + a.cl ∨ (a.fin mem).len + 64 ≤ a.dlen + a.cl
  top : a.top ≤ 2 ^ 62
  /-- Go code runs the operations itself up to position 1, or 32 in chunks without overlap, and has checked the streams. -/
  first : 0 < (a.pos mem).len ∧ (a.flat = true → 32 ≤ (a.pos mem).len) ∧ a.cl ≤ (a.pos mem).len ∧ (a.pos mem).len ≤ a.dlen + a.cl
  /-- A content is not empty. If it were before `dst`, it would not begin below address 0. The stack is at user addresses too. -/
  cont : ∀ c, a.cont = some c → 0 < c.2 ∧ c.2 ≤ a.dst.toNat ∧ P.toNat < 2 ^ 48
  last : (a.pos mem).last ≠ 0
  good : ∀ i, i < a.n → Good (a.chunk mem) i (go (a.phr mem) (a.chunk mem) 0 i (a.pos mem))
  /-- No error was found yet. -/
  flag : mem.readW (a.st + 24) 64 = 0

/-- What holds when it returns. The last word of `st` is not 0 if it reports an error. -/
structure Done (mem mem' : Mem) (P : Addr) (a : Call) (fr : List Region := []) : Prop where
  le : a.ran mem' P ≤ a.n
  /-- The operations that it ran did what the spec says, or it reports an error, for which there is a reason. -/
  stops : let q := go (a.phr mem) (a.chunk mem) 0 (a.ran mem' P) (a.pos mem)
    Stops (a.phr mem) (a.chunk mem) a.n a.top (a.ran mem' P) (a.pos mem) (a.out mem (a.pos mem).len) (a.out mem' q.len) (mem'.readW (a.st + 24) 64 ≠ 0) ∧
    /- If it reports no error, `st` has where it stopped, which is in `dst`. -/
    (mem'.readW (a.st + 24) 64 = 0 → (mem'.readW a.st 64).toNat = q.len ∧ (mem'.readW (a.st + 8) 64).toNat = q.lit ∧ (mem'.readW (a.st + 16) 64).toNat = q.last ∧ q.len ≤ a.dlen + a.cl)
  /-- Nothing has changed but `dst`, `st`, the arguments from `esc` on, and `fr`. -/
  frame : ∀ x : Addr, ¬ (⟨a.dst, a.dlen⟩ : Region).Contains x 1 → ¬ (⟨a.st, 32⟩ : Region).Contains x 1 → ¬ (⟨P + 48, a.ret - 40⟩ : Region).Contains x 1 →
    (∀ r ∈ fr, ¬ r.Contains x 1) → mem' x = mem x

/-- How amd64's loops use the stack. All arguments after `esc` are slots, and so is the result; `esc` is what `Lay.ret` is for. The frame has a buffer of `slots` numbers. -/
@[reducible] def lay (sp vec : Nat) (sym : Nat → Option String) (slots : Nat := 0) : Lay :=
  { args := 128, ret := 48, sp, slots, arr := slots, vec, sym, ptrs := true, shx := true, ups := 9, upa := 56 }
/-- arm64's loops leave the arguments as they are. `buf` is the buffer in the frame, if there is one. -/
@[reducible] def lay64 (sp : Nat) (sym : Nat → Option String) (buf : Option (Nat × Nat) := none) : Lay := { args := 128, ret := 120, sp, slots := 0, sym, ptrs := true, shx := true, buf }

/-- How the loops for AVX-512 use the stack: 1168 bytes of arrays and two slots. All arguments from `ll` on are slots too. -/
@[reducible] def lay512 (sym : Nat → Option String) : Lay := { args := 120, ret := 112, sp := 1200, slots := 148, arr := 146, vec := 0, sym, ptrs := true, shx := true, ups := 11, upa := 24 }
@[reducible] def fr512 (sp : Addr) : List Region := [⟨sp, 1184⟩, ⟨sp + BitVec.ofNat 64 1200 + BitVec.ofNat 64 24, 88⟩]
end Minlz.Simd.Ent
