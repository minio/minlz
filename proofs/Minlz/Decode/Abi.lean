import Minlz.Decode.Whole
import Minlz.Cpu
/-! What the decoders of plain blocks are given, and what they do, in Verified Garbage's terms: `Pre` and `Done` for `decodeBlockAsm`, `Given` and
`Does` for those that use a dictionary; and that they are right on a CPU, `Decoder` and `DictDecoder`. -/
namespace Minlz.Decode
open Minlz.Asm
open VG (Mem Addr Region InRegions)
variable {mem : Mem} {rd wr fr : List Region}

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

/-! ### With a dictionary -/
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
theorem Kind.sizes (k : Kind) : k.args ≤ k.ret ∧ k.ret ≤ 96 ∧ (k.rel = true → 80 ≤ k.ret) ∧ (k ≠ .plain → 64 ≤ k.ret) ∧ (k.booked = true → (if k.rel then 96 else 80) ≤ k.ret) := by
  obtain ⟨d, b, r⟩ := k; cases d <;> cases b <;> cases r <;> decide
/-- The phrase book, for a block of type 5. -/
def Kind.uses (k : Kind) (ent : Block.Book) : Option Block.Book := match k.booked with | true => some ent | false => none
/-- Where the content is, and how much of `dst` it takes. -/
def Kind.from' (k : Kind) (c : Call) : Addr := match k.rel with | true => c.cont | false => c.dst
def Kind.skip (k : Kind) (c : Call) : Nat := match k.rel with | true => 0 | false => c.d0

/-- What Go's `parseDictPhrases` makes: for each number, the directory has where the entry begins and, in the top byte, its length, which is at most 64. The
entry is there in the phrase book, and 64 bytes from where it begins are. -/
def Phrases (mem : Mem) (c : Call) : Prop :=
  ∀ e, e < 65536 → ∃ o, (mem.readW (c.dir + BitVec.ofNat 64 (4 * e)) 32).toNat = o + 2 ^ 24 * (c.ent e).length ∧ (c.ent e).length ≤ 64 ∧ o < 2 ^ 24 ∧
    o + 64 ≤ c.blen ∧ bytes mem (c.book + BitVec.ofNat 64 o) (c.ent e).length = c.ent e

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
  book : k.booked = true → mem.readW (P + if k.rel then 80 else 64) 64 = c.book ∧ mem.readW (P + if k.rel then 88 else 72) 64 = c.dir ∧ Phrases mem c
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

/-- What the block can use, for the proof. -/
def Kind.dt (k : Kind) (ent : Block.Book) (cont : Bytes) : Dict := ⟨k.uses ent, match k.rel with | true => cont | false => []⟩
theorem dec_dict {k : Kind} {ent : Block.Book} {cont src : Bytes} {last size : Nat} :
    Block.dictDecode (k.uses ent) cont last size src = (dec (k.dt ent cont) ((k.before cont).length + size) last src (k.before cont)).map (·.drop (k.before cont).length) := by
  unfold Kind.dt Kind.before
  cases k.rel <;> simp only [Block.dictDecode, dec, rest, Option.map_bind, List.length_nil, List.nil_append, List.append_nil, Nat.zero_add, List.drop_zero] <;>
    (congr 1; funext out; simp only [Function.comp]; split <;> rfl)
theorem dec_length {dt : Dict} {last size : Nat} {r out o : Bytes} (h : dec dt size last r out = some o) : o.length = size := by
  rw [dec, rest, Option.bind_eq_some_iff] at h
  obtain ⟨o', _, h⟩ := h
  split at h
  · next c => cases h; rw [List.length_drop]; omega
  · cases h

/-- A decoder's use of the stack: the arguments are `sp` bytes above the stack pointer, and it has `slots` slots of 8 bytes. -/
@[reducible] def lay (k : Kind) (sp slots : Nat) : Lay := { args := k.args, ret := k.ret, sp := sp, slots := slots, ptrs := true }
/-- The world of the proof's machine. -/
def world (k : Kind) (mem : Mem) (P : Addr) (c : Call) : World :=
  { lo := c.dst.toNat, hi := c.dst.toNat + c.dlen, slo := c.src.toNat, shi := c.src.toNat + c.slen
    ro := fun x w => (k.booked = true ∧ ((c.dir.toNat ≤ x ∧ x + w ≤ c.dir.toNat + 262144) ∨ (c.book.toNat ≤ x ∧ x + w ≤ c.book.toNat + c.blen))) ∨
      (k.rel = true ∧ c.cont.toNat ≤ x ∧ x + w ≤ c.cont.toNat + c.d0 + 64)
    args := fun i => le (flat mem) (P.toNat + 8 * i) 8 }

variable {k : Kind} {P : Addr} {c : Call} {low sp slots : Nat}
theorem Given.fixed (p : Given k mem rd wr fr low P c) (hsp : 8 ≤ sp ∧ sp ≤ 4096 ∧ sp % 8 = 0) (hs : 8 * slots ≤ low) (hl : Lay.low (lay k sp slots) = low)
    (hf : 0 < slots → ⟨P - BitVec.ofNat 64 low, 8 * slots⟩ ∈ fr) : Fixed (world k mem P c) (lay k sp slots) P.toNat rd wr := by
  have ar := k.sizes
  have dhi := p.dhi; have shi := p.shi; have phi := p.phi; have plo := p.plo; have := p.apartD; have := p.apartS
  refine ⟨⟨by dsimp only; omega, by dsimp only; omega, by rw [hl]; exact hs, hsp, .inl rfl, Nat.zero_le _⟩, ⟨dhi, shi, by simp [world]⟩, by dsimp only; omega, by rw [hl]; exact plo,
    fun _ => by rw [p.rd]; simp [world], by rw [p.rd]; simp, by rw [p.wr]; simp [world], fun h => absurd h (Nat.lt_irrefl 0), fun _ => ?_, fun h => ?_,
    by rw [hl]; simp only [world]; omega, by rw [hl]; simp only [world]; omega, fun h => absurd h (Nat.lt_irrefl 0), ?_, fun h => absurd h (Nat.lt_irrefl 0), fun h => absurd h (by simp), rfl, fun h => absurd h (Nat.lt_irrefl 0), ⟨Nat.zero_le _, .inl (Nat.zero_le _)⟩⟩
  · rw [show BitVec.ofNat 64 (P.toNat + (lay k sp slots).ret) = P + BitVec.ofNat 64 k.ret by dsimp only; bv_omega, p.wr]; simp
  · rw [hl, show BitVec.ofNat 64 (P.toNat - low) = P - BitVec.ofNat 64 low by bv_omega, p.wr]; exact List.mem_append_right _ (hf h)
  · rintro x w (⟨hk, h⟩ | ⟨hk, h⟩) hw
    · have ⟨b1, b2⟩ := p.bhi hk; have ⟨b3, b4⟩ := p.apartP hk
      rw [p.rd, hl]; dsimp only
      rcases h with h | h
      · exact ⟨⟨⟨c.dir, 262144⟩, by simp [hk], by simp only [Region.Contains]; bv_omega⟩, by omega, by omega⟩
      · exact ⟨⟨⟨c.book, c.blen⟩, by simp [hk], by simp only [Region.Contains]; bv_omega⟩, by omega, by omega⟩
    · have b1 := p.chi hk; have b2 := p.apartQ hk
      rw [p.rd, hl]; dsimp only
      exact ⟨⟨⟨c.cont, c.d0 + 64⟩, by simp [hk], by simp only [Region.Contains]; bv_omega⟩, by omega, by omega⟩

theorem Given.mrel (_ : Given k mem rd wr fr low P c) (hl : Lay.low (lay k sp slots) = low) :
    MRel (world k mem P c) (lay k sp slots) P.toNat mem (flat mem) ((mem.read (BitVec.ofNat 64 (P.toNat + k.ret)) 8).toNat)
      fun j => (mem.read (BitVec.ofNat 64 (P.toNat - low + 8 * j)) 8).toNat := by
  refine ⟨fun a _ _ _ => by simp [flat], fun g hg => ?_, rfl, fun j _ => by rw [hl], fun _ h => absurd h (Nat.not_lt_zero _)⟩
  cases g
  case p j => rfl
  all_goals exact absurd hg.2.2 (by simp)

theorem Given.bufs (p : Given k mem rd wr fr low P c) : Bufs (world k mem P c) := by
  have phi := p.phi; have dhi := p.dhi; have shi := p.shi
  refine ⟨p.dlo, p.slo, by simp [world], by simp [world], dhi, shi, by have := p.len; simp only [world]; omega, p.apart, ?_, ?_, ?_, ?_⟩ <;> simp only [world]
  · exact flat_arg p.a0 (by bv_omega) rfl
  · exact flat_arg p.a8 (by bv_omega) (by rw [BitVec.toNat_ofNat]; omega)
  · exact flat_arg p.a24 (by bv_omega) rfl
  · exact flat_arg p.a32 (by bv_omega) (by rw [BitVec.toNat_ofNat]; omega)

theorem Given.start (p : Given k mem rd wr fr low P c) (a : Arch) :
    Start k c.ent a (world k mem P c) (flat mem) c.last (bytes mem (k.from' c) c.d0) (c.cont.toNat + c.d0) := by
  have phi := p.phi; have dhi := p.dhi; have d0 := p.d0; have la := p.last; have ⟨_, _, s1, s2, s3⟩ := k.sizes
  refine ⟨la, fun h => by rw [bytes_length]; have := d0 h; simp only [world]; omega, fun h i hi => ?_, fun h => by rw [bytes_length]; exact p.plain h, fun h hr => ?_, fun h => ?_,
    fun h fr e1 e2 => ?_, fun h fr e1 e2 => ?_⟩
  · rw [bytes_length] at hi; rw [bytes_getD hi]; unfold Kind.from'; rw [h]; simp [flat, world, BitVec.ofNat_add]
  · obtain ⟨a1, a2⟩ := p.dict h hr
    have := s2 h; have := d0 hr
    rw [bytes_length]
    exact ⟨flat_arg a1 (by bv_omega) (by rw [BitVec.toNat_ofNat]; omega), flat_arg a2 (by bv_omega) (by rw [BitVec.toNat_ofNat]; omega)⟩
  · obtain ⟨a1, a2, a3⟩ := p.cont h
    have := s1 h; have := p.chi h
    have a1 : (world k mem P c).args 6 = c.cont.toNat := flat_arg a1 (by bv_omega) rfl
    rw [bytes_length, a1]
    exact ⟨rfl, flat_arg a2 (by bv_omega) (by rw [BitVec.toNat_ofNat]; omega), flat_arg a3 (by bv_omega) (by rw [BitVec.toNat_ofNat]; omega), by omega⟩
  · have b1 := p.chi h; have b2 := p.apartC h
    rw [bytes_length] at e1
    refine ⟨by rw [bytes_length]; dsimp only; omega, fun x w h1 h2 => ?_, fun i hi => ?_, ?_, by dsimp only; omega, by rw [bytes_length]; exact e1, e2⟩
    · rw [bytes_length] at h1 h2; dsimp only at h1 h2
      exact .inr (.inr (.inr ⟨h, by omega, by omega⟩))
    · dsimp only at hi ⊢
      rw [bytes_length] at hi ⊢; rw [bytes_getD hi, Nat.add_sub_cancel]; unfold Kind.from'; rw [h]; simp [flat, BitVec.ofNat_add]
    · rw [bytes_length]; simp only [world]; omega
  · obtain ⟨a1, a2, ph⟩ := p.book h
    obtain ⟨b1, b2⟩ := p.bhi h; obtain ⟨b3, b4⟩ := p.apartB h
    have := s3 h
    have ⟨a1, a2⟩ : (world k mem P c).args (if k.rel then 10 else 8) = c.book.toNat ∧ (world k mem P c).args (if k.rel then 11 else 9) = c.dir.toNat := by
      revert a1 a2 this
      cases k.rel <;> (intro a1 a2 this; simp only [ite_true, ite_false, Bool.false_eq_true] at a1 a2 this ⊢; exact ⟨flat_arg a1 (by bv_omega) rfl, flat_arg a2 (by bv_omega) rfl⟩)
    rw [a1] at e1; rw [a2] at e2
    refine ⟨fun e he => ?_, fun e he => ?_, ?_, fun e he => ?_⟩ <;> rw [e2]
    · exact .inl ⟨h, .inl ⟨by omega, by omega⟩⟩
    · simp only [world]; omega
    · exact b1
    · obtain ⟨o, h1, h2, h3, h4, h5⟩ := ph e he
      refine ⟨o, h3, ?_, h2, fun i hi => ?_, fun x w hx => ?_, ?_, ?_⟩ <;> try rw [e1]
      · refine Eq.trans ?_ h1
        rw [Mem.readW, BitVec.setWidth_eq, show c.dir + BitVec.ofNat 64 (4 * e) = BitVec.ofNat 64 (c.dir.toNat + e * 4) by bv_omega]
        exact (read_le _ _ _ _ _ fun j _ => by simp only [flat, BitVec.ofNat_add]).symm
      · have q := bytes_getD (m := mem) (a := c.book + BitVec.ofNat 64 o) hi
        rw [h5] at q
        rw [q]; simp [flat, BitVec.ofNat_add]
      · exact .inl ⟨h, .inr ⟨by omega, by omega⟩⟩
      · simp only [world]; omega
      · omega

theorem Given.run (p : Given k mem rd wr fr low P c) (a : Arch) (s : St) (hs : s.m = flat mem) :
    Run (real k a) (world k mem P c) (Post (k.before (bytes mem (k.from' c) c.d0)).length (world k mem P c) (flat mem) (dec (k.dt c.ent (bytes mem (k.from' c) c.d0)) c.dlen c.last (bytes mem c.src c.slen) (k.before (bytes mem (k.from' c) c.d0))))
      (real k a .entry) s := by
  have := decode_run k a p.bufs (p.start a) (bytes mem c.src c.slen) (by simp [bytes_length, world]) (fun i hi => by
    rw [bytes_length] at hi; rw [bytes_getD hi]; simp [flat, world, BitVec.ofNat_add]) (s.ren (k.regs a).to) hs
  rw [show (world k mem P c).size = c.dlen by simp [World.size, world]] at this
  exact Decode.Run.real rfl this fun _ _ h => h

theorem Given.done (p : Given k mem rd wr fr low P c) (hs : 8 * slots ≤ low) (hl : Lay.low (lay k sp slots) = low) (hf : 0 < slots → ⟨P - BitVec.ofNat 64 low, 8 * slots⟩ ∈ fr)
    {mem' : Mem} {t : St} {sl : Nat → Nat}
    (q : Post (k.before (bytes mem (k.from' c) c.d0)).length (world k mem P c) (flat mem) (dec (k.dt c.ent (bytes mem (k.from' c) c.d0)) c.dlen c.last (bytes mem c.src c.slen) (k.before (bytes mem (k.from' c) c.d0))) t)
    (h : MRel (world k mem P c) (lay k sp slots) P.toNat mem' t.m t.rt sl) : Did k mem mem' wr P c := by
  have dhi := p.dhi; have phi := p.phi; have plo := p.plo; have ad := p.apartD
  have ⟨d0, kl⟩ : k.skip c ≤ c.dlen ∧ (k.before (bytes mem (k.from' c) c.d0)).length = k.skip c := by
    have := p.d0; unfold Kind.skip Kind.before; revert this
    cases k.rel <;> intro d0
    · exact ⟨d0 rfl, bytes_length ..⟩
    · exact ⟨Nat.zero_le _, rfl⟩
  have by' := h.bytes; rw [hl] at by'; dsimp only at by'
  obtain ⟨q1, qk, q2⟩ := q
  rw [kl] at qk
  have rt : (mem'.readW (P + BitVec.ofNat 64 k.ret) 64).toNat = t.rt := by
    rw [← h.rt, Mem.readW, BitVec.setWidth_eq, show P + BitVec.ofNat 64 k.ret = BitVec.ofNat 64 (P.toNat + k.ret) by bv_omega]
  refine ⟨?_, ?_, fun x hx => ?_⟩
  · rw [dec_dict, kl, show k.skip c + (c.dlen - k.skip c) = c.dlen by omega]
    generalize k.skip c = d at *
    generalize e : dec _ _ _ _ _ = o at q2 ⊢
    cases o with
    | none => exact BitVec.eq_of_toNat_eq (rt.trans q2)
    | some out =>
      have hl := dec_length e
      refine ⟨BitVec.eq_of_toNat_eq (rt.trans q2.1), ?_⟩
      apply List.ext_getElem (by rw [bytes_length, List.length_drop, hl])
      intro i h1 h2
      rw [bytes_length] at h1
      have := q2.2 (d + i) (by omega)
      have e : (c.dst + BitVec.ofNat 64 d + BitVec.ofNat 64 i).toNat = c.dst.toNat + (d + i) := by bv_omega
      simp only [bytes, List.getElem_map, List.getElem_range, List.getElem_drop]
      rw [← by' _ (by omega) (by omega), e]
      simpa [world, List.getD_eq_getElem?_getD, show d + i < out.length by omega] using this
  · apply List.ext_getElem (by rw [bytes_length, bytes_length])
    intro i h1 h2
    rw [bytes_length] at h1
    have := qk i h1
    have e : (c.dst + BitVec.ofNat 64 i).toNat = c.dst.toNat + i := by bv_omega
    simp only [bytes, List.getElem_map, List.getElem_range]
    rw [← by' _ (by omega) (by omega), e]
    simpa [world, flat, BitVec.ofNat_add] using this
  · rw [p.wr] at hx
    have no : ∀ r ∈ ([⟨c.dst, c.dlen⟩, ⟨P + BitVec.ofNat 64 k.ret, 8⟩] ++ fr : List Region), ¬ r.Contains x 1 := fun r h1 h2 => hx ⟨r, h1, h2⟩
    have n1 := no ⟨c.dst, c.dlen⟩ (by simp)
    have n2 := no ⟨P + BitVec.ofNat 64 k.ret, 8⟩ (by simp)
    simp only [Region.Contains] at n1 n2
    rw [← by' x (by bv_omega) ?_, q1 _ (by simp only [world]; bv_omega)]
    · simp [flat]
    · by_cases h0 : 0 < slots
      · have n3 := no _ (List.mem_append_right _ (hf h0))
        simp only [Region.Contains] at n3
        bv_omega
      · omega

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

/-- What a frame must be. -/
def FrameOk (sp slots : Nat) : Prop := (8 ≤ sp ∧ sp ≤ 4096 ∧ sp % 8 = 0) ∧ 8 * slots ≤ sp ∧ slots ≤ 13
instance {sp slots} : Decidable (FrameOk sp slots) := inferInstanceAs (Decidable (_ ∧ _))
theorem DictDecoder.of {C : Cpu} {k : Kind} (K : C.Link) (all : K.Whole (lay k (k.frame C).1 (k.frame C).2) (real k C.arch))
    (h : FrameOk (k.frame C).1 (k.frame C).2 := by decide) : DictDecoder C k := by
  intro v c L P p hsp
  have fr := fun h => Asm.Lay.in_frame (L := L) (sp := C.sp v) (P := P) rfl (Nat.zero_le _) h
  have hs : 8 * (k.frame C).2 ≤ L.low := by
    have := h.2.1; simp only [L, Lay.low]; split <;> omega
  exact K.mono (fun _ ⟨⟨_, _, q, g⟩, e⟩ => ⟨p.done hs rfl fr q.1 g, e⟩)
    (K.run all (Nat.le_trans h.2.2 (Nat.le_add_left ..)) rfl hsp (p.fixed h.1 hs rfl fr) (p.mrel rfl) (fun _ _ h => by cases h) fun s hs _ => p.run C.arch s hs)

/-! ### Without one -/
/-- **minlz's decoder of plain blocks is right on the CPU `C`.** From any state that `Pre` allows it returns, no instruction having
faulted, and there `Done` holds. -/
def Decoder (C : Cpu) : Prop :=
  ∀ (v : C.State) (dst src : Addr) (dlen slen : Nat), let P := C.sp v + BitVec.ofNat 64 C.dec
    Pre (C.mem v) (C.rd v) (C.wr v) P dst src dlen slen → (C.sp v).toNat + C.dec < 2 ^ 64 →
    C.Runs (lay .plain C.dec 0) (real .plain C.arch) (fun t => Done (C.mem v) (C.mem t) P dst src dlen slen ∧ C.Kept v t) .entry v


/-- `decodeBlockAsm` is the case without content. -/
theorem Pre.given {P dst src : Addr} {dlen slen : Nat} (p : Pre mem rd wr P dst src dlen slen) :
    Given .plain mem rd wr [] 0 P ⟨dst, src, 0, 0, 0, dlen, slen, 0, 1, 0, fun _ => []⟩ := by
  obtain ⟨h1, h2, a0, a8, a24, a32, dlo, slo, dhi, shi, phi, len, b1, b2, b3⟩ := p
  exact ⟨by simpa [Kind.args] using h1, by simpa [Kind.ret] using h2, a0, a8, a24, a32, fun _ => ⟨rfl, rfl⟩, fun h => absurd rfl h, fun h => (by cases h), fun h => (by cases h), fun _ => Nat.zero_le _,
    show 0 < 1 ∧ 1 < 2 ^ 32 by decide, dlo, slo, dhi, shi, fun h => (by cases h), fun h => (by cases h), by simpa [Kind.ret] using phi, Nat.zero_le _, len, b1, fun h => (by cases h), fun h => (by cases h),
    by simpa [Kind.ret] using b2, by simpa [Kind.ret] using b3, fun h => (by cases h), fun h => (by cases h)⟩

theorem Decoder.of {C : Cpu} (K : C.Link) (all : K.Whole (lay .plain C.dec 0) (real .plain C.arch)) (h : 8 ≤ C.dec ∧ C.dec ≤ 4096 ∧ C.dec % 8 = 0 := by decide) : Decoder C := by
  intro v dst src dlen slen P p hsp
  refine K.mono (fun t ⟨⟨r, _, f⟩, e⟩ => ⟨⟨?_, fun x h1 h2 => f x ?_⟩, e⟩) (DictDecoder.of (k := .plain) K all ⟨h, Nat.zero_le _, Nat.zero_le _⟩ v _ p.given hsp)
  · rw [show C.sp v + BitVec.ofNat 64 (Kind.plain.frame C).1 = P from rfl] at r
    simpa [Kind.uses, Kind.ret, Kind.skip, bytes, Block.dictDecode_none] using r
  · rw [p.wr]; rintro ⟨r, hr, c⟩
    simp only [List.mem_cons, List.not_mem_nil, or_false] at hr
    rcases hr with rfl | rfl
    · exact h1 c
    · exact h2 c
end Minlz.Decode
