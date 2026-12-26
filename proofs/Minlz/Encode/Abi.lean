import Minlz.Encode.Fn
import Minlz.Phrases
import Minlz.Cpu
/-! What an encoder of plain blocks is given, and what it does, in Verified Garbage's terms: `Pre` and `Done` without a dictionary, `Given` and `Did` with one; and
that it is right on a CPU, `Encoder` and `DictEncoder`. -/
namespace Minlz.Encode
open Minlz.Asm
open Minlz.Block (Encodes DictEncodes BookEncodes)
open VG (Addr Region InRegions)
variable {mem : VG.Mem} {rd wr fr : List Region}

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

/-! ### With a dictionary -/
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
/-- The world of the proof's machine. -/
def world (mem : VG.Mem) (P : Addr) (c : Call) (k : Kind) : World :=
  { lo := c.dst.toNat, hi := c.dst.toNat + c.dlen, slo := c.src.toNat, shi := c.src.toNat + c.slen, tlo := c.tmp.toNat, thi := c.tmp.toNat + c.tlen, s0 := c.s0, r0 := c.r0
    ro := fun x w => ∃ t ∈ c.only k, t.2.base.toNat ≤ x ∧ x + w ≤ t.2.base.toNat + t.2.len
    args := match k.none with | true => fun _ => 0 | false => fun i => le (flat mem) (P.toNat + 8 * i) 8
    given := fun m => (∀ t ∈ c.tables k.dict, ∀ i, i < c.n → le m (t.2.base.toNat + 4 * i) 4 < max c.s0 1) ∧ (k.pts ≠ [] → Listed m c.ent c.dir.toNat c.book.toNat c.blen) }

variable {P : Addr} {c : Call} {w low sp base slots : Nat} {k : Kind}
/-- All encoders are of these kinds. -/
@[reducible] def Kind.Ok (k : Kind) : Prop := k.dict ≤ 2 ∧ k.pts.length ≤ 2
theorem Kind.Ok.size (h : k.Ok) : 72 ≤ k.size ∧ k.size ≤ 200 ∧ k.size % 8 = 0 := by
  obtain ⟨d, _ | ⟨n, l⟩⟩ := k <;> obtain ⟨h1, h2⟩ := h <;> dsimp only [Kind.size, List.length_cons] at * <;> omega
theorem Call.tables_len {d : Nat} {t : Nat × Region} (h : t ∈ c.tables d) : t.2.len = 4 * c.n := by
  match d, h with
  | 1, h => rw [List.mem_singleton.mp h]
  | _ + 2, h => rcases List.mem_cons.mp h with rfl | h; rfl; rw [List.mem_singleton.mp h]
theorem Call.in_tables {t : Nat × Region} (h : t ∈ c.tables k.dict) : t ∈ c.only k := List.mem_append_left _ h
/-- Where the phrase book is among the arguments. -/
theorem Call.in_book (o : k.Ok) (h : k.pts ≠ []) : (56 + 24 * k.dict + 24 * k.pts.length, ⟨c.dir, 262144⟩) ∈ c.only k ∧ (64 + 24 * k.dict + 24 * k.pts.length, ⟨c.book, c.blen⟩) ∈ c.only k := by
  obtain ⟨d, l⟩ := k
  match l, h, o with
  | [n], _, _ => exact ⟨List.mem_append_right _ (by simp [Call.phrases]; omega), List.mem_append_right _ (by simp [Call.phrases]; omega)⟩
  | [n, n'], _, _ => exact ⟨List.mem_append_right _ (by simp [Call.phrases]; omega), List.mem_append_right _ (by simp [Call.phrases]; omega)⟩
  | _ :: _ :: _ :: _, _, o => exact absurd o.2 (by simp)
theorem Given.fixed (p : Given mem rd wr fr low P c w k) (hk : k.Ok) (ok : Lay.Ok (lay k sp base slots)) (hl : Lay.low (lay k sp base slots) = low)
    (hf : 0 < slots → ⟨P - BitVec.ofNat 64 low, 8 * slots⟩ ∈ fr) : Fixed (world mem P c k) (lay k sp base slots) P.toNat rd wr := by
  obtain ⟨rfl, rfl, _, _, _, _, _, _, _, _, _, _, only, -, -, -, _, dhi, shi, thi, phi, plo, a1, a2, a3, a4, a5, a6⟩ := p
  have := hk.size
  refine ⟨ok, ⟨dhi, shi, thi⟩, phi, by rw [hl]; exact plo, fun _ => by simp [world], by simp, by simp [world], fun _ => by simp [world], fun _ => ?_, fun h => ?_,
    by rw [hl]; simp only [world]; omega, by rw [hl]; simp only [world]; omega, fun _ => by rw [hl]; simp only [world]; omega, ?_, fun h => absurd h (Nat.lt_irrefl 0), fun h => absurd h (by simp [lay]), rfl, fun h => absurd h (Nat.lt_irrefl 0), ⟨Nat.zero_le _, .inl (Nat.zero_le _)⟩⟩
  · rw [show BitVec.ofNat 64 (P.toNat + (lay k sp base slots).ret) = P + BitVec.ofNat 64 k.size by dsimp only; bv_omega]; simp
  · rw [hl, show BitVec.ofNat 64 (P.toNat - low) = P - BitVec.ofNat 64 low by bv_omega]; simp [hf h]
  · rintro x n ⟨t, ht, h1, h2⟩ hn
    have ⟨_, h3, _, _, h4⟩ := only t ht
    rw [hl]; dsimp only
    exact ⟨⟨t.2, List.mem_cons_of_mem _ (List.mem_cons_of_mem _ (List.mem_map_of_mem ht)), by simp only [Region.Contains]; bv_omega⟩, by omega, by omega⟩
theorem Given.env (p : Given mem rd wr fr low P c w k) (hk : k.Ok) {N : Nat} (ht : c.tlen = w * N) (h1 : 16 < c.slen - c.s0) (h2 : c.slen ≤ 8519680) :
    Env (world mem P c k) (bytes mem c.src c.slen) w N := by
  obtain ⟨_, _, _, _, _, _, _, _, _, s0, r0, _, only, -, -, -, room, dhi, shi, thi, phi, plo, a1, a2, a3, a4, a5, a6⟩ := p
  refine ⟨by simp [world, bytes_length], by simp only [world, blen, bytes_length]; omega, by simp [world, ht], by simp only [world, blen, bytes_length]; exact h1,
    by simp [bytes_length, h2], a1, a2, a3, ⟨dhi, shi, thi⟩, by simp only [world, blen, bytes_length]; omega, r0, ?_⟩
  -- What is only read stays as it was.
  intro m m' same ⟨g1, g2⟩
  have keep : ∀ t ∈ c.only k, ∀ a, t.2.base.toNat ≤ a → a < t.2.base.toNat + t.2.len → m' a = m a := fun t ht a b1 b2 => by
    have ⟨_, _, h1, h2, _⟩ := only t ht
    exact same a (by simp only [world]; omega) (by simp only [world]; omega)
  refine ⟨fun t ht i hi => ?_, fun hp e he => ?_⟩
  · have := Call.tables_len ht
    rw [le_congr (m' := m) (y := t.2.base.toNat + 4 * i) fun j hj => keep t (Call.in_tables ht) _ (by omega) (by omega)]; exact g1 t ht i hi
  · have ⟨b1, b2⟩ := Call.in_book (c := c) hk hp
    obtain ⟨o, e1, e2, e3, e4, e5⟩ := g2 hp e he
    refine ⟨o, ?_, e2, e3, e4, fun i hi => ?_⟩
    · rw [le_congr (m' := m) (y := c.dir.toNat + e * 4) fun j hj => keep _ b1 _ (by dsimp only; omega) (by dsimp only; omega)]; exact e1
    · rw [keep _ b2 _ (by dsimp only; omega) (by dsimp only; omega)]; exact e5 i hi
theorem Given.source (_ : Given mem rd wr fr low P c w k) (i : Nat) (h : i < (bytes mem c.src c.slen).length) :
    flat mem ((world mem P c k).slo + i) = at' (bytes mem c.src c.slen) i := by
  rw [bytes_length] at h; rw [at', bytes_getD h]; simp [flat, world, BitVec.ofNat_add]
theorem Given.table (p : Given mem rd wr fr low P c w k) {N : Nat} (ht : c.tlen = w * N) (i : Nat) (h : i < N) :
    le (flat mem) ((world mem P c k).tlo + w * i) w < max (world mem P c k).s0 1 := by
  have a1 : w * i + w ≤ w * N := by rw [← Nat.mul_succ]; exact Nat.mul_le_mul_left _ h
  have := p.tab i (by omega)
  rwa [read_le (flat mem) mem w _ ((world mem P c k).tlo + w * i) fun j _ => by simp only [flat, world, BitVec.ofNat_add, BitVec.ofNat_toNat, BitVec.setWidth_eq]] at this

/-- What is in the tables of the dictionary, and in the phrase book. -/
theorem Given.books (p : Given mem rd wr fr low P c w k) (hk : k.Ok) : (world mem P c k).given (flat mem) := by
  refine ⟨fun t ht i hi => ?_, fun hp => (p.book hp).listed (p.only _ (Call.in_book hk hp).1).hi⟩
  have := p.entry t ht i hi
  rwa [read_le (flat mem) mem 4 _ (t.2.base.toNat + 4 * i) fun j _ => by simp only [flat, BitVec.ofNat_add, BitVec.ofNat_toNat, BitVec.setWidth_eq]] at this
/-- The number that an argument is, for an encoder that uses a dictionary. -/
theorem Given.num (p : Given mem rd wr fr low P c w k) (hn : k.none = false) {o i : Nat} {x : BitVec 64} (h : mem.readW (P + BitVec.ofNat 64 o) 64 = x) (hi : o = 8 * i) (ho : o ≤ k.size) :
    (world mem P c k).args i = x.toNat := by
  have := p.phi
  simp only [world, hn]
  exact flat_arg h (by bv_omega) rfl
theorem Given.lookup (p : Given mem rd wr fr low P c w k) (hk : k.Ok) (hn : k.none = false) (hd : 0 < k.dict) {t : Nat × Region} (ht : t ∈ c.tables k.dict) {i : Nat} (hi : t.1 = 8 * i ∧ t.1 ≤ 80) :
    Lookup (world mem P c k) i 8 := by
  obtain ⟨a, j, k1, k2, e⟩ := p.len hd
  have T := p.only t (Call.in_tables ht); have l := Call.tables_len ht; have h := T.hi
  have sz : 88 ≤ k.size := by unfold Kind.size; omega
  have g := p.num hn T.arg hi.1 (by omega)
  have : c.n ≤ 4294967296 := by rw [e]; exact Nat.pow_le_pow_right (n := 2) (by decide) k2
  have n : (world mem P c k).args 8 = c.n := (p.num hn (o := 64) (i := 8) a rfl (by omega)).trans (by rw [BitVec.toNat_ofNat]; omega)
  refine ⟨j, k1, k2, n.trans e, by rw [g, ← e]; omega, fun i hi => ⟨⟨t, Call.in_tables ht, ?_, ?_⟩, fun m h => ?_⟩⟩ <;> rw [← e] at hi <;> rw [g]
  · omega
  · omega
  · exact h.1 t ht i hi
theorem Given.pt (p : Given mem rd wr fr low P c w k) (hn : k.none = false) {o n i : Nat} {a : Addr} (ht : (o, ⟨a, 8 * n⟩) ∈ c.only k) (hi : o = 8 * i) (ho : o ≤ k.size) : Pt (world mem P c k) i n := by
  have T := p.only _ ht
  have g := p.num hn T.arg hi ho; have h := T.hi
  dsimp only at g h
  exact ⟨by rw [g]; exact h, fun j hj => ⟨_, ht, by rw [g]; dsimp only; omega, by rw [g]; dsimp only; omega⟩⟩
theorem Given.listed (p : Given mem rd wr fr low P c w k) (hk : k.Ok) (hn : k.none = false) (hp : k.pts ≠ []) {i i' : Nat} (hi : 56 + 24 * k.dict + 24 * k.pts.length = 8 * i) (hi' : i' = i + 1)
    {m : Nat → Byte} (h : (world mem P c k).given m) : Book (world mem P c k) m c.ent ((world mem P c k).args i) ((world mem P c k).args i') := by
  have ⟨b1, b2⟩ := Call.in_book (c := c) hk hp
  have T1 := p.only _ b1; have T2 := p.only _ b2
  have sz : 72 + 24 * k.dict + 24 * k.pts.length ≤ k.size := by
    obtain ⟨d, _ | ⟨n, l⟩⟩ := k
    · exact absurd rfl hp
    · dsimp only [Kind.size, List.length_cons]; omega
  have g1 := p.num hn T1.arg hi (by dsimp only; omega); have g2 := p.num hn T2.arg (i := i') (by dsimp only; omega) (by dsimp only; omega)
  have h1 := T1.hi; have h2 := T2.hi
  dsimp only at g1 g2 h1 h2
  rw [g1, g2]
  refine ⟨fun x n x1 x2 => .inr (.inr ⟨_, b1, by dsimp only; omega, by dsimp only; omega⟩), h1, fun e he => ?_⟩
  obtain ⟨o, e1, e2, e3, e4, e5⟩ := h.2 hp e he
  exact ⟨o, e1, e2, e3, ⟨fun x n x1 x2 => .inr (.inr ⟨_, b2, by dsimp only; omega, by dsimp only; omega⟩), by omega⟩, e5⟩
theorem Given.start (p : Given mem rd wr fr low P c w k) (hk : k.Ok) : Books (world mem P c k) c.ent k := by
  have shi := p.shi; have h1 := p.s0; have h2 := p.r0; have sz := hk.size
  by_cases hn : k.none = true
  · obtain ⟨_ | _, _ | _⟩ := k <;> first | rfl | exact absurd hn (by simp [Kind.none])
  replace hn := Bool.eq_false_iff.mpr hn
  have s0 : ∀ i, k.size - 16 = 8 * i → (world mem P c k).args i = (world mem P c k).s0 := fun i hi =>
    (p.num hn p.as0 hi (by omega)).trans (by simp only [BitVec.toNat_ofNat, world]; omega)
  have r0 : ∀ i, k.size - 8 = 8 * i → (world mem P c k).args i = (world mem P c k).r0 := fun i hi =>
    (p.num hn p.ar0 hi (by omega)).trans (by simp only [BitVec.toNat_ofNat, world]; omega)
  have l1 : 0 < k.dict → Lookup (world mem P c k) 7 8 := fun h => p.lookup hk hn h (t := (56, ⟨c.dt, 4 * c.n⟩)) (by
    obtain ⟨_ | _ | _, _⟩ := k
    · exact absurd h (Nat.lt_irrefl 0)
    all_goals exact List.mem_cons_self ..) ⟨rfl, show 56 ≤ 80 by decide⟩
  have l2 : 1 < k.dict → Lookup (world mem P c k) 10 8 := fun h => p.lookup hk hn (by omega) (t := (80, ⟨c.dts, 4 * c.n⟩)) (by
    obtain ⟨_ | _ | _, _⟩ := k
    · exact absurd h (Nat.not_lt_zero 1)
    · exact absurd h (Nat.lt_irrefl 1)
    · exact List.mem_cons_of_mem _ (List.mem_cons_self ..)) ⟨rfl, show 80 ≤ 80 by decide⟩
  obtain ⟨d, _ | ⟨n, l⟩⟩ := k
  · match d with
    | 0 => cases hn
    | 1 => exact ⟨l1 (by decide), s0 10 rfl, r0 11 rfl⟩
    | 2 => exact ⟨l1 (by decide), l2 (by decide), s0 13 rfl, r0 14 rfl⟩
    | _ + 3 => exact absurd hk.1 (by simp)
  · have hl := hk.2; have hd := hk.1
    dsimp only [Kind.size, List.length_cons] at hl hd s0 r0 sz
    refine ⟨l1, l2, fun i hi => ?_, fun m h => p.listed hk hn (List.cons_ne_nil _ _) (by dsimp only [List.length_cons]; omega) (by omega) h, s0 _ (by omega), r0 _ (by omega)⟩
    have hs : ∀ o, o ≤ 128 + 24 * d + 24 * l.length → o ≤ (⟨d, n :: l⟩ : Kind).size := fun o h => by dsimp only [Kind.size]; omega
    match l, i, hi with
    | [], 0, _ => exact p.pt hn (o := 56 + 24 * d) (a := c.pt) (List.mem_append_right _ (List.mem_cons_self ..)) (by omega) (hs _ (by omega))
    | [], i + 1, hi => exact absurd hi (by simp)
    | [n'], 0, _ => exact p.pt hn (o := 56 + 24 * d) (a := c.pt) (List.mem_append_right _ (List.mem_cons_self ..)) (by omega) (hs _ (by omega))
    | [n'], 1, _ => exact p.pt hn (o := 80 + 24 * d) (a := c.pts) (List.mem_append_right _ (List.mem_cons_of_mem _ (List.mem_cons_self ..))) (by omega) (hs _ (by omega))
    | [n'], i + 2, hi => exact absurd hi (by simp)
    | _ :: _ :: _, _, _ => exact absurd hl (by simp)

theorem Given.mrel (p : Given mem rd wr fr low P c w k) (hk : k.Ok) (hl : Lay.low (lay k sp base slots) = low) :
    MRel (world mem P c k) (lay k sp base slots) P.toNat mem (flat mem) ((mem.read (BitVec.ofNat 64 (P.toNat + k.size)) 8).toNat)
      fun j => (mem.read (BitVec.ofNat 64 (P.toNat - low + 8 * j)) 8).toNat := by
  obtain ⟨_, _, a0, a8, a24, a32, a48, as0, ar0, s0, r0, _, _, -, -, -, _, dhi, shi, thi, phi, _⟩ := p
  have := hk.size
  refine ⟨fun a _ _ _ => by simp [flat], fun g hg => ?_, rfl, fun j _ => by rw [hl], fun _ h => absurd h (Nat.not_lt_zero _)⟩
  have named : k.none = true → k.size = 72 := fun h => by obtain ⟨_ | _, _ | _⟩ := k <;> first | rfl | exact absurd h (by simp [Kind.none])
  cases g
  case p j =>
    have hn : k.none = false := by have := hg.2.2.2; simpa [lay] using this
    simp only [Arg.off, World.arg, world, hn]
  case s0 =>
    have hn : k.none = true := by have := hg.2.2.2; simpa [lay] using this
    rw [named hn] at as0; simp only [Arg.off, World.arg, world]; exact flat_arg as0 (by bv_omega) (by rw [BitVec.toNat_ofNat]; omega)
  case r0 =>
    have hn : k.none = true := by have := hg.2.2.2; simpa [lay] using this
    rw [named hn] at ar0; simp only [Arg.off, World.arg, world]; exact flat_arg ar0 (by bv_omega) (by rw [BitVec.toNat_ofNat]; omega)
  all_goals simp only [Arg.off, World.arg, world]
  · exact flat_arg a0 (by bv_omega) rfl
  · exact flat_arg a8 (by bv_omega) (by rw [BitVec.toNat_ofNat]; omega)
  · exact flat_arg a24 (by bv_omega) rfl
  · exact flat_arg a32 (by bv_omega) (by rw [BitVec.toNat_ofNat]; omega)
  · exact flat_arg a48 (by bv_omega) rfl

theorem Given.done (p : Given mem rd wr fr low P c w k) (hk : k.Ok) (hl : Lay.low (lay k sp base slots) = low)
    (hf : 0 < slots → ⟨P - BitVec.ofNat 64 low, 8 * slots⟩ ∈ fr) (hs : 8 * slots ≤ low) {mem' : VG.Mem} {t : St} {sl : Nat → Nat} (small : c.slen ≤ 8519680)
    (q : Ends (world mem P c k) (bytes mem c.src c.slen) c.ent k.pts t ∧ ∀ a, ¬ Wr (world mem P c k) a 1 → t.m a = flat mem a)
    (h : MRel (world mem P c k) (lay k sp base slots) P.toNat mem' t.m t.rt sl) : Did mem mem' wr P c k := by
  have sz := hk.size
  obtain ⟨_, rfl, _, _, _, _, _, _, _, _, _, _, _, -, -, -, room, dhi, shi, thi, phi, plo, a1, a2, a3, a4, a5, a6⟩ := p
  obtain ⟨q1, q2⟩ := q
  have rt : (mem'.readW (P + BitVec.ofNat 64 k.size) 64).toNat = t.rt := by
    rw [← h.rt, VG.Mem.readW, BitVec.setWidth_eq, show P + BitVec.ofNat 64 k.size = BitVec.ofNat 64 (P.toNat + (lay k sp base slots).ret) by dsimp only; bv_omega]
  refine ⟨?_, fun x hx => ?_⟩
  · rcases q1 with q1 | ⟨f, b, e0, e1, e4, e2, e3⟩
    · exact .inl (BitVec.eq_of_toNat_eq (rt.trans q1))
    · simp only [world] at e4 e3
      have sm := e1.small
      rw [List.length_drop, bytes_length] at sm
      refine .inr ⟨f, b, e0, e1, by omega, BitVec.eq_of_toNat_eq (rt.trans (e2.trans ?_)), ?_⟩
      · rw [BitVec.toNat_ofNat]; cases f <;> simp <;> omega
      apply List.ext_getElem (by rw [bytes_length])
      intro i h1 h2
      have := e3 i h2
      have e : (c.dst + BitVec.ofNat 64 i).toNat = c.dst.toNat + i := by bv_omega
      simp only [bytes, List.getElem_map, List.getElem_range]
      rw [← h.bytes _ (by dsimp only; omega) (by rw [hl]; dsimp only; omega), e]
      simpa [List.getD_eq_getElem?_getD, h2] using this
  · have no : ∀ r ∈ (⟨c.dst, c.dlen⟩ :: ⟨c.tmp, c.tlen⟩ :: ⟨P + BitVec.ofNat 64 k.size, 8⟩ :: fr : List Region), ¬ r.Contains x 1 := fun r h1 h2 => hx ⟨r, h1, h2⟩
    have n1 := no _ (List.mem_cons_self ..)
    have n2 := no _ (List.mem_cons_of_mem _ (List.mem_cons_self ..))
    have n3 := no _ (List.mem_cons_of_mem _ (List.mem_cons_of_mem _ (List.mem_cons_self ..)))
    simp only [Region.Contains] at n1 n2 n3
    rw [← h.bytes x (by dsimp only; bv_omega) ?_, q2 _ (by simp only [world, Wr, World.More]; bv_omega)]
    · simp [flat]
    · rw [hl]; dsimp only
      by_cases h0 : 0 < slots
      · have n4 := no _ (List.mem_cons_of_mem _ (List.mem_cons_of_mem _ (List.mem_cons_of_mem _ (hf h0))))
        simp only [Region.Contains] at n4
        bv_omega
      · omega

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

/-- What the theorem needs of an encoder besides that it is right, which can be computed. -/
structure Fn.Fine (C : Cpu) (f : Fn) : Prop where
  sp : 8 ≤ (f.frame C).1 ∧ (f.frame C).1 ≤ 4096 ∧ (f.frame C).1 % 8 = 0
  slots : 8 * (f.frame C).2.2 ≤ (f.lay C).low ∧ (f.frame C).2.2 ≤ 21 ∧ (f.frame C).2.1 ≤ (f.frame C).1
  len : 16 < f.lo ∧ f.hi ≤ 8519680
  kind : f.kind.Ok
theorem DictEncoder.of {C : Cpu} (K : C.Link) {f : Fn} (all : K.Whole (f.lay C) (f.code C.arch)) (h : f.Right) (o : f.Fine C) : DictEncoder C f := by
  intro v c L P p hsp ht a1 a2 a3
  have hk := o.kind; have sz := hk.size
  have ok : L.Ok := ⟨sz.2.1, sz.2.1, o.slots.1, o.sp, .inl rfl, Nat.zero_le _⟩
  have fr := fun h => Asm.Lay.in_frame (L := L) (sp := C.sp v) (P := P) rfl o.slots.2.2 h
  have l := bytes_length (m := C.mem v) (a := c.src) (n := c.slen)
  have hf := o.len
  exact K.mono (fun t ⟨⟨u, _, q, g⟩, e⟩ => ⟨p.done hk rfl fr ok.slots (by omega) q g, e⟩)
    (K.run all (Nat.le_trans o.slots.2.1 (show 21 ≤ 0 + 31 by decide)) rfl hsp (p.fixed hk ok rfl fr) (p.mrel hk rfl) (fun _ _ h => by cases h)
      fun s hs _ => h _ (p.env hk ht (by omega) (by omega)) (by simp only [world, blen, l]; exact a1) (by omega) (by simp only [world, blen, l]; exact a3) (p.start hk) s (hs ▸ p.source) (hs ▸ p.table ht)
        (hs ▸ p.books hk))

/-! ### Without one -/
/-- **An encoder of plain blocks is right on the CPU `C`**: from any state that `Pre` allows, with a source as long as the encoder takes, it
returns, no instruction having faulted, and there `Done` holds. -/
def Encoder (C : Cpu) (f : Fn) : Prop :=
  ∀ (v : C.State) (dst src tmp : Addr) (dlen slen : Nat), let L := lay ⟨0, []⟩ C.enc 0 C.slots; let P := C.sp v + BitVec.ofNat 64 C.enc
    Pre (C.mem v) (C.rd v) (C.wr v) (L.frame (C.sp v)) L.low P dst src tmp dlen slen (f.w * f.N) → (C.sp v).toNat + C.enc < 2 ^ 64 → f.lo ≤ slen → slen ≤ f.hi →
    C.Runs L (f.code C.arch) (fun t => Done (C.mem v) (C.mem t) (C.wr v) P dst src dlen slen ∧ C.Kept v t) f.entry v

theorem read_zero {m : VG.Mem} {a : Addr} {n : Nat} (h : ∀ i, i < n → m (a + BitVec.ofNat 64 i) = 0) : (m.read a n).toNat = 0 := by
  rw [read_le (fun _ => 0) m n a 0 fun j hj => (h j hj).symm]
  clear h
  induction n with
  | zero => simp only [le]
  | succ n ih => rw [le_succ, show le (fun _ => (0 : Byte)) (0 + 1) n = le (fun _ => 0) 0 n from le_congr fun _ _ => rfl, ih]; rfl
/-- That is the case of a dictionary without content. -/
theorem Pre.given {P dst src tmp : Addr} {dlen slen tlen low w : Nat} (hw : 0 < w) (p : Pre mem rd wr fr low P dst src tmp dlen slen tlen) :
    Given mem rd wr fr low P { dst, src, tmp, dlen, slen, tlen, s0 := 0, r0 := 1 } w ⟨0, []⟩ := by
  refine ⟨p.rd, p.wr, p.a0, p.a8, p.a24, p.a32, p.a48, p.s0, p.r0, Nat.zero_le _, show 0 < 1 ∧ 1 ≤ max 0 1 by decide, fun i hi => ?_, fun _ h => (nomatch h), fun _ h => (nomatch h), fun h => absurd h (by decide), fun h => absurd rfl h, p.room, p.dhi, p.shi, p.thi, p.phi, p.plo,
    p.apart, p.apartDT, p.apartST, p.apartD, p.apartS, p.apartT⟩
  dsimp only at hi ⊢
  rw [read_zero fun j hj => ?_]
  · decide
  · rw [BitVec.add_assoc, ← BitVec.ofNat_add]; exact p.zero _ (by omega)
theorem _root_.Minlz.Block.DictEncodes.plain {src b : List Byte} (h : DictEncodes [] 1 src b) : Encodes src b := ⟨by rw [← Block.dictDecode_none]; exact h.1, h.2, h.3⟩
theorem DictEncoder.plain {C : Cpu} (K : C.Link) {f : Fn} (hw : 0 < f.w ∧ f.dict = 0 ∧ f.pts = [] ∧ f.most = f.hi) (h : DictEncoder C f) : Encoder C f := by
  obtain ⟨name, Lab, labels, word, code, entry, lo, hi, w, N, dict, most, pts⟩ := f
  obtain ⟨hw, rfl, rfl, hm⟩ := hw
  dsimp only at hm; subst hm
  intro v dst src tmp dlen slen L P p hsp a1 a2
  exact K.mono (fun t ⟨⟨r, k⟩, e⟩ => ⟨⟨r.imp id fun ⟨f, b, n, e1, e2⟩ => by cases f with | true => exact absurd rfl (n rfl) | false => exact ⟨b, DictEncodes.plain ⟨e1.1, e1.2, e1.3⟩, e2⟩, k⟩, e⟩) (h v _ (p.given hw) hsp rfl a1 a2 a2)
theorem DictEncoder.all {C : Cpu} (K : C.Link) {fs : List Fn} (ok : ∀ f ∈ fs, f.Right) (all : ∀ f ∈ fs, K.Whole (f.lay C) (f.code C.arch)) (o : ∀ f ∈ fs, f.Fine C) : ∀ f ∈ fs, DictEncoder C f :=
  fun f hf => .of K (all f hf) (ok f hf) (o f hf)
theorem Encoder.all {C : Cpu} (K : C.Link) {fs : List Fn} (hw : ∀ f ∈ fs, 0 < f.w ∧ f.dict = 0 ∧ f.pts = [] ∧ f.most = f.hi) (h : ∀ f ∈ fs, DictEncoder C f) : ∀ f ∈ fs, Encoder C f :=
  fun f hf => (h f hf).plain K (hw f hf)
end Minlz.Encode
