import Minlz.Simd.Encode.Whole
import Minlz.Simd.Encode.Like
import Minlz.Simd.Abi
import Minlz.Phrases
/-! What an encoder of SIMD blocks is given, and what it does, in Verified Garbage's terms: `Pre` and `Done`; and that all of them are
right on a CPU, `Encoders`. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Answer Apart)
open VG (Mem Addr Region InRegions)
set_option maxHeartbeats 2000000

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
theorem L.ret_le (l : L) : 40 ≤ l.ret ∧ l.ret ≤ 184 := by cases l <;> dsimp only [L.ret] <;> omega
theorem L.used_le (l : L) : 295056 ≤ l.used ∧ l.used ≤ 295064 ∧ (l.book = true → l.used = 295064) := by cases l <;> simp [L.used, L.book]
theorem Args.at (a : Args) (l : L) (v : V) : ∀ t ∈ a.only l v, 8 * t.1 + 8 ≤ l.ret := by cases l <;> cases v <;> simp [Args.only, Args.phrases, Args.tables, L.pts, L.ret, L.dir, L.text]
theorem L.blen_le (l : L) : l.blen ≤ 8 := by cases l <;> simp [L.blen]
theorem Args.books (a : Args) (l : L) : ∀ i ∈ l.books, ∃ t ∈ a.tables l, t.1 = i := by cases l <;> simp
theorem Args.tables_len {a : Args} {l : L} {t : Nat × Region} : t ∈ a.tables l → t.2.len = 4 * a.n := by cases l <;> simp <;> (try rintro (rfl | rfl)) <;> (try rintro rfl) <;> rfl
theorem Args.in_tables {a : Args} {l : L} {v : V} {t : Nat × Region} (h : t ∈ a.tables l) : t ∈ a.only l v := List.mem_append_left _ h
theorem Args.in_pts (a : Args) (l : L) (v : V) : ∀ t ∈ l.pts v, ∃ x, (t.1, (⟨x, 8 * t.2⟩ : Region)) ∈ a.only l v := by
  intro t ht
  cases l <;> cases v <;> simp only [L.pts, List.mem_cons, List.not_mem_nil, or_false] at ht <;> first
  | exact ht.elim
  | (rcases ht with rfl | rfl
     · exact ⟨a.pt, List.mem_append_right _ (List.mem_cons_self ..)⟩
     · exact ⟨a.pts, List.mem_append_right _ (List.mem_cons_of_mem _ (List.mem_cons_self ..))⟩)
  | (subst ht; exact ⟨a.pt, List.mem_append_right _ (List.mem_cons_self ..)⟩)
theorem Args.in_book (a : Args) {l : L} (v : V) (h : l.book = true) : (l.dir, (⟨a.dir, 262144⟩ : Region)) ∈ a.only l v ∧ (l.text, (⟨a.book, a.blen⟩ : Region)) ∈ a.only l v := by
  cases l <;> first
  | (cases h; done)
  | (cases v <;> exact ⟨List.mem_append_right _ (by simp [Args.phrases]), List.mem_append_right _ (by simp [Args.phrases])⟩)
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

/-- The world of the proof's machine. -/
def world (mem : Mem) (P : Addr) (l : L) (v : V) (tlen : Nat) (a : Args) : World :=
  { lo := a.st.toNat, hi := a.st.toNat + l.used, slo := a.src.toNat, shi := a.src.toNat + a.slen, tlo := a.tab.toNat, thi := a.tab.toNat + tlen,
    xlo := (mem.readW (a.st + 80) 64).toNat, xhi := (mem.readW (a.st + 80) 64).toNat + a.cap, args := fun k => le (flat mem) (P.toNat + 8 * k) 8
    s0 := a.s0, bks := [some a.ent], ro := fun x w => ∃ t ∈ a.only l v, t.2.base.toNat ≤ x ∧ x + w ≤ t.2.base.toNat + t.2.len
    given := fun m => (∀ t ∈ a.tables l, ∀ i, i < a.n → le m (t.2.base.toNat + 4 * i) 4 < max a.s0 1) ∧ (l.book = true → Listed m a.ent a.dir.toNat a.book.toNat a.blen) }

section
variable {mem mem' : Mem} {rd wr fr : List Region} {low w tlen sp slots base : Nat} {l : L} {v : V} {P : Addr} {a : Args}
@[reducible] def lay (ret sp slots base : Nat) : Lay := { args := ret, ret := ret, sp := sp, slots := slots, base := base, ptrs := true }

theorem Pre.fixed (p : Pre mem rd wr fr low P l v w tlen a) (ok : (lay l.ret sp slots base).Ok) (hl : (lay l.ret sp slots base).low = low)
    (hf : 0 < slots → ⟨P - BitVec.ofNat 64 low, 8 * slots⟩ ∈ fr) : Fixed (world mem P l v tlen a) (lay l.ret sp slots base) P.toNat rd wr := by
  have dhi := p.dhi; have shi := p.shi; have thi := p.thi; have lhi := p.lhi; have phi := p.phi; have plo := p.plo
  have h1 := p.dP; have h2 := p.sP; have h3 := p.tP; have h4 := p.lP
  have hr1 := p.rd; have hw := p.wr; have hr := l.ret_le
  refine ⟨ok, ⟨dhi, shi, thi⟩, by show P.toNat + l.ret + 8 < _; omega, by rw [hl]; exact plo, fun _ => by rw [hr1]; simp [world], by rw [hr1]; simp, by rw [hw]; simp [world], fun _ => by rw [hw]; simp [world], fun _ => ?_, fun h => ?_,
    by rw [hl]; simp only [world]; omega, by rw [hl]; simp only [world]; omega, fun _ => by rw [hl]; simp only [world]; omega, ?_, fun h => ⟨by rw [hw]; simp [world], lhi, by rw [hl]; simp only [world]; omega⟩, fun h => absurd h (by simp [lay]), rfl, fun h => absurd h (Nat.lt_irrefl 0), ⟨Nat.zero_le _, .inl (Nat.zero_le _)⟩⟩
  · rw [hw, show (lay l.ret sp slots base).ret = l.ret from rfl, BitVec.ofNat_add]; simp
  · rw [hl, show BitVec.ofNat 64 (P.toNat - low) = P - BitVec.ofNat 64 low by bv_omega, hw]; simp [hf h]
  · rintro x n ⟨t, ht, x1, x2⟩ hn
    have ⟨_, t1, _, _, _, t2⟩ := p.only t ht
    clear h1 h2 h3 h4
    rw [hl, hr1]; dsimp only
    exact ⟨⟨t.2, List.mem_cons_of_mem _ (List.mem_cons_of_mem _ (List.mem_map_of_mem ht)), by simp only [Region.Contains]; bv_omega⟩, by omega, by omega⟩
theorem Pre.mrel (p : Pre mem rd wr fr low P l v w tlen a) (hl : (lay l.ret sp slots base).low = low) :
    MRel (world mem P l v tlen a) (lay l.ret sp slots base) P.toNat mem (flat mem) ((mem.read (BitVec.ofNat 64 (P.toNat + l.ret)) 8).toNat)
      fun k => (mem.read (BitVec.ofNat 64 (P.toNat - low + 8 * k)) 8).toNat := by
  refine ⟨fun x _ _ _ => by simp [flat], fun g hg => ?_, rfl, fun k hk => by rw [hl], fun _ h => absurd h (Nat.not_lt_zero _)⟩
  cases g
  case p k => rfl
  all_goals exact absurd hg.2.2 (by simp)

theorem Pre.env (p : Pre mem rd wr fr low P l v w tlen a) {N : Nat} (ht : tlen = w * N) :
    Env (world mem P l v tlen a) (bytes mem a.src a.slen) (fun i => flat mem (a.st.toNat + i)) w N := by
  have dhi := p.dhi; have shi := p.shi; have thi := p.thi; have lhi := p.lhi; have phi := p.phi; have len := p.len
  have hr := l.ret_le; have h1 := p.ds; have h2 := p.dt; have h3 := p.dl; have h4 := p.st; have h5 := p.sl; have h6 := p.tl; have hu := l.used_le.1
  simp only [Apart] at h1 h2 h3 h4 h5 h6
  refine ⟨by simp [world, bytes_length], Nat.add_le_add_left hu _, by simp only [world, bytes_length, Args.cap]; omega, by simp [world, ht], by rw [bytes_length]; exact len.1, by rw [bytes_length]; exact len.2, ?_, h1, by simp only [world]; omega, h2,
    h5, h4, by simp only [world]; omega, ⟨dhi, shi, thi, lhi⟩, ?_, ⟨flat_arg p.a0 (by simp) rfl, flat_arg p.a8 (by bv_omega) rfl, ?_, flat_arg p.a32 (by bv_omega) rfl⟩⟩
  · refine (Asm.le_congr (m' := flat mem) (y := a.st.toNat + 80) fun j hj => by simp only [Nat.add_assoc]).trans ?_
    exact flat_arg rfl (by bv_omega) rfl
  -- What is only read stays as it was.
  · intro m m' same ⟨g1, g2⟩
    clear h1 h2 h3 h4 h5 h6
    have keep : ∀ t ∈ a.only l v, ∀ x, t.2.base.toNat ≤ x → x < t.2.base.toNat + t.2.len → m' x = m x := fun t ht x b1 b2 => by
      have ⟨_, _, t1, t2, t3, _⟩ := p.only t ht
      exact same x (by simp only [world]; omega) (by simp only [world]; omega) (by simp only [world]; omega)
    refine ⟨fun t ht i hi => ?_, fun hp e he => ?_⟩
    · have := Args.tables_len ht
      rw [Asm.le_congr (m' := m) (y := t.2.base.toNat + 4 * i) fun j hj => keep t (Args.in_tables ht) _ (by omega) (by omega)]; exact g1 t ht i hi
    · have ⟨b1, b2⟩ := a.in_book v hp
      obtain ⟨o, e1, e2, e3, e4, e5⟩ := g2 hp e he
      refine ⟨o, ?_, e2, e3, e4, fun i hi => ?_⟩
      · rw [Asm.le_congr (m' := m) (y := a.dir.toNat + e * 4) fun j hj => keep _ b1 _ (by dsimp only; omega) (by dsimp only; omega)]; exact e1
      · rw [keep _ b2 _ (by dsimp only; omega) (by dsimp only; omega)]; exact e5 i hi
  · rw [bytes_length]; exact flat_arg p.a16 (by bv_omega) (by rw [BitVec.toNat_ofNat]; omega)

/-- What is in the tables of a dictionary and in the phrase book, and what they are. -/
theorem Pre.books (p : Pre mem rd wr fr low P l v w tlen a) : (world mem P l v tlen a).given (flat mem) := by
  refine ⟨fun t ht i hi => ?_, fun hp => (p.book hp).1.listed (p.only _ (a.in_book v hp).1).hi⟩
  have := p.entry t ht i hi
  rwa [read_le (flat mem) mem 4 _ (t.2.base.toNat + 4 * i) fun j _ => by simp only [flat, BitVec.ofNat_add, BitVec.ofNat_toNat, BitVec.setWidth_eq]] at this
/-- The address that such an argument is. -/
theorem Pre.num (p : Pre mem rd wr fr low P l v w tlen a) {t : Nat × Region} (ht : t ∈ a.only l v) : (world mem P l v tlen a).args t.1 = t.2.base.toNat := by
  have phi := p.phi; have := a.at l v t ht
  exact flat_arg (p.only t ht).arg (by bv_omega) rfl
theorem Pre.lookup (p : Pre mem rd wr fr low P l v w tlen a) (i : Nat) (hi : i ∈ l.books) : Encode.Lookup (world mem P l v tlen a) i l.blen := by
  obtain ⟨t, ht, rfl⟩ := a.books l i hi
  obtain ⟨n, k, k1, k2, e⟩ := p.n (List.ne_nil_of_mem ht)
  have phi := p.phi; have r2 := l.blen_le; have hr := l.ret_le; have tl := Args.tables_len ht
  have T := p.only t (Args.in_tables ht); have top := T.hi
  have g := p.num (Args.in_tables ht)
  have m : (world mem P l v tlen a).args l.blen = a.n := by
    have : a.n ≤ 4294967296 := by rw [e]; exact Nat.pow_le_pow_right (n := 2) (by decide) k2
    exact flat_arg n (by bv_omega) (by rw [BitVec.toNat_ofNat]; omega)
  refine ⟨k, k1, k2, m.trans e, by rw [g, ← e]; omega, fun j hj => ⟨⟨t, Args.in_tables ht, ?_, ?_⟩, fun m h => ?_⟩⟩ <;> rw [← e] at hj <;> rw [g]
  · omega
  · omega
  · exact h.1 t ht j hj
theorem Pre.booked (p : Pre mem rd wr fr low P l v w tlen a) (hb : l.book = true) : Booked l v (world mem P l v tlen a) := by
  refine ⟨fun t ht => ?_, fun m hm => ?_, (p.book hb).2⟩
  · obtain ⟨x, hx⟩ := a.in_pts l v t ht
    have g := p.num hx; have h := (p.only _ hx).hi
    dsimp only at g h
    exact ⟨by rw [g]; exact h, fun j hj => ⟨_, hx, by rw [g]; dsimp only; omega, by rw [g]; dsimp only; omega⟩⟩
  · have ⟨b1, b2⟩ := a.in_book v hb
    have g1 := p.num b1; have g2 := p.num b2; have h1 := (p.only _ b1).hi; have h2 := (p.only _ b2).hi
    dsimp only at g1 g2 h1 h2
    rw [g1, g2]
    refine ⟨fun x n x1 x2 => .inr (.inr ⟨_, b1, by dsimp only; omega, by dsimp only; omega⟩), h1, fun e he => ?_⟩
    obtain ⟨o, e1, e2, e3, e4, e5⟩ := hm.2 hb e he
    exact ⟨o, e1, e2, e3, ⟨fun x n x1 x2 => .inr (.inr ⟨_, b2, by dsimp only; omega, by dsimp only; omega⟩), by omega⟩, e5⟩
theorem Pre.given (p : Pre mem rd wr fr low P l v w tlen a) {N : Nat} (ht : tlen = w * N) :
    Given l v (world mem P l v tlen a) (bytes mem a.src a.slen) (fun i => flat mem (a.st.toNat + i)) w N (flat mem) (max (streams mem a.st).pos 1) (streams mem a.st) := by
  have dhi := p.dhi; have shi := p.shi; have thi := p.thi; have lhi := p.lhi; have ⟨u1, _, u3⟩ := l.used_le
  have ⟨f1, f2, f3, f4, f5, f6, f7, f8, f9⟩ := p.fit
  have g : ∀ k, k + 8 ≤ 295056 → le (flat mem) (a.st.toNat + k) 8 = (mem.readW (a.st + BitVec.ofNat 64 k) 64).toNat := fun k _ =>
    flat_arg (A := a.st + BitVec.ofNat 64 k) rfl (by rw [BitVec.ofNat_add, BitVec.ofNat_toNat, BitVec.setWidth_eq]) rfl
  have g0 := g 0 (by decide)
  simp only [BitVec.add_zero, Nat.add_zero] at g0
  have b : ∀ (x : Addr) i, flat mem (x.toNat + i) = mem (x + BitVec.ofNat 64 i) := fun x i => by simp [flat, BitVec.ofNat_add]
  refine ⟨⟨g0, g 8 (by decide), g 16 (by decide), g 32 (by decide), g 40 (by decide), g 48 (by decide), g 56 (by decide), g 64 (by decide), g 72 (by decide), ?_⟩,
    ⟨fun i hi => ?_, fun i hi => ?_, fun i _ => ?_, fun i _ => ?_, fun i _ => ?_, fun i _ => ?_, fun i _ => ?_, fun i _ => b _ _, g 24 (by decide), fun _ _ _ => rfl, p.books⟩,
    ⟨f1, f2, f3, f4, f5, f6, f7⟩, f8, f9, p.lt, fun h e => ?_, Nat.le_refl _, p.lookup, Nat.le_trans (Nat.le_add_left ..) f6,
    fun hb => ⟨p.booked hb, by simp only [world]; have := u3 hb; omega, Asm.le_congr fun j _ => by simp only [world, Nat.add_assoc]⟩⟩
  · have o := p.ov
    simp only [le, world, b, Nat.mul_zero, Nat.add_zero, streams]
    have : (mem (a.st + 104)) = 0 ∨ (mem (a.st + 104)) = 1 := by
      rcases Nat.lt_or_ge (mem (a.st + 104)).toNat 1 with h | h
      · exact .inl (BitVec.eq_of_toNat_eq (by simpa using h))
      · exact .inr (BitVec.eq_of_toNat_eq (show _ = 1 by omega))
    show (mem (a.st + 104)).toNat = _
    rcases this with h | h <;> rw [h] <;> rfl
  · rw [bytes_length] at hi; rw [Minlz.Encode.at', bytes_getD hi]; exact b _ _
  · have : w * i + w ≤ w * N := by rw [← Nat.mul_succ]; exact Nat.mul_le_mul_left _ hi
    have := p.tab i (by omega)
    rwa [read_le (flat mem) mem w _ (a.tab.toNat + w * i) fun j _ => by simp only [flat, BitVec.ofNat_add]; simp] at this
  all_goals first | (rw [Nat.add_assoc]; exact b _ _) | skip
  refine p.site h (BitVec.eq_of_toNat_eq ?_)
  exact (g 295024 (by decide)).symm.trans e

/-- What is apart from the stack is apart from the result and the slots. -/
theorem apart_ret {ret x p n : Nat} (plo : low ≤ p) (hs : 8 * n ≤ low) (h : x + low < p ∨ p + ret + 8 ≤ x) :
    ¬ (p + ret ≤ x ∧ x < p + ret + 8) ∧ ¬ (p - low ≤ x ∧ x < p - low + 8 * n) := by omega
theorem Pre.done (p : Pre mem rd wr fr low P l v w tlen a) (hw : 0 < w) (hl : (lay l.ret sp slots base).low = low) (hs : 8 * slots ≤ low)
    (hf : 0 < slots → ⟨P - BitVec.ofNat 64 low, 8 * slots⟩ ∈ fr) {N : Nat} (ht : tlen = w * N) {t : St} {sl : Nat → Nat}
    (q : Post l (world mem P l v tlen a) (bytes mem a.src a.slen) (fun i => flat mem (a.st.toNat + i)) w N (streams mem a.st) t ∧ ∀ x, ¬ Wr (world mem P l v tlen a) x 1 → t.m x = flat mem x)
    (h : MRel (world mem P l v tlen a) (lay l.ret sp slots base) P.toNat mem' t.m t.rt sl) : Done mem mem' wr P l w tlen a := by
  have dhi := p.dhi; have shi := p.shi; have thi := p.thi; have lhi := p.lhi; have phi := p.phi; have plo := p.plo; have len := p.len; have hr := l.ret_le; have ⟨u1, _, u3⟩ := l.used_le
  have h1 := p.dP; have h2 := p.sP; have h3 := p.tP; have h4 := p.lP
  have far : ∀ (x : Addr) (i : Nat), ((x = a.st ∧ i < l.used) ∨ (x = a.tab ∧ i < tlen) ∨ (x = mem.readW (a.st + 80) 64 ∧ i < a.cap)) →
      x.toNat + i < 2 ^ 48 ∧ (x.toNat + i + low < P.toNat ∨ P.toNat + l.ret + 8 ≤ x.toNat + i) := by
    intro x i hx; rcases hx with ⟨rfl, hi⟩ | ⟨rfl, hi⟩ | ⟨rfl, hi⟩
    · clear h2 h3 h4; omega
    · clear h1 h2 h4; omega
    · clear h1 h2 h3; omega
  clear h1 h2 h3 h4
  have E := p.env ht
  obtain ⟨⟨z, A, B, ⟨k1, k2, k3, k4, k5, k6, k7, k8, k9, k10⟩, M, R, acc, rp, ⟨⟨n, K, cnt, none⟩, ans⟩, ⟨t1, t2, t3, t4⟩, hB, s1, s2⟩, q2⟩ := q
  have ⟨r1, r2, r3, r4, r5, r6, r7⟩ := R
  have cp : a.cap = a.slen - (world mem P l v tlen a).s0 := rfl
  have b : ∀ (x : Addr) (i : Nat), ((x = a.st ∧ i < l.used) ∨ (x = a.tab ∧ i < tlen) ∨ (x = mem.readW (a.st + 80) 64 ∧ i < a.cap)) → mem' (x + BitVec.ofNat 64 i) = t.m (x.toNat + i) := by
    intro x i hx
    have ⟨f1, f2⟩ := far x i hx
    have e : (x + BitVec.ofNat 64 i).toNat = x.toNat + i := by
      rw [BitVec.toNat_add, BitVec.toNat_ofNat, Nat.add_mod_mod]; exact Nat.mod_eq_of_lt (by omega)
    rw [← e]
    have e1 : ¬ (P.toNat + l.ret ≤ x.toNat + i ∧ x.toNat + i < P.toNat + l.ret + 8) := (apart_ret plo hs f2).1
    have e2 : ¬ (P.toNat - low ≤ x.toNat + i ∧ x.toNat + i < P.toNat - low + 8 * slots) := (apart_ret plo hs f2).2
    exact (h.bytes _ (by rw [e]; exact e1) (by rw [e, hl]; exact e2)).symm
  have g : ∀ k, k + 8 ≤ l.used → (mem'.readW (a.st + BitVec.ofNat 64 k) 64).toNat = le t.m (a.st.toNat + k) 8 := fun k hk => by
    rw [Mem.readW, BitVec.setWidth_eq]
    refine read_le _ _ _ _ _ fun j hj => ?_
    rw [BitVec.add_assoc, ← BitVec.ofNat_add, b _ _ (.inl ⟨rfl, by omega⟩), Nat.add_assoc]
  have g0 := g 0 (by omega)
  simp only [BitVec.add_zero, Nat.add_zero] at g0
  have ptr : mem'.readW (a.st + 80) 64 = mem.readW (a.st + 80) 64 := by
    refine BitVec.eq_of_toNat_eq ((g 80 (by omega)).trans ?_)
    refine (Asm.le_congr (m' := flat mem) (y := a.st.toNat + 80) fun j hj => ?_).trans (flat_arg rfl (by simp; rfl) rfl)
    have := M.hdr (80 + j) (by omega) (by omega)
    simp only [world] at this; rw [Nat.add_assoc, this]
  have rt : (mem'.readW (P + BitVec.ofNat 64 l.ret) 64).toNat = t.rt := by
    rw [← h.rt, Mem.readW, BitVec.setWidth_eq, BitVec.ofNat_add]; simp
  have ov : mem' (a.st + 104) = BitVec.ofNat 8 (Mtch.bit z.overlap) := by
    have := b a.st 104 (.inl ⟨rfl, by omega⟩)
    simp only [le, Nat.mul_zero, Nat.add_zero, world] at k10
    refine BitVec.eq_of_toNat_eq ?_
    rw [show a.st + 104 = a.st + BitVec.ofNat 64 104 from rfl, this, k10]; cases z.overlap <;> rfl
  have num : Simd.Like z (streams mem' a.st) := by
    refine ⟨⟨g0.trans k1, (g 8 (by omega)).trans k2, (g 16 (by omega)).trans k3, (g 24 (by omega)).trans M.nEsc, (g 32 (by omega)).trans k4, (g 40 (by omega)).trans k5, (g 48 (by omega)).trans k6,
      (g 56 (by omega)).trans k7, (g 64 (by omega)).trans k8, (g 72 (by omega)).trans k9⟩, ?_, fun i hi => ?_, fun i hi => ?_, fun i hi => ?_, fun i hi => ?_, fun i hi => ?_, fun i hi => ?_⟩
    · simp only [streams]; rw [ov]; cases z.overlap <;> rfl
    · exact (b _ _ (.inl ⟨rfl, by omega⟩)).trans ((congrArg t.m (Nat.add_assoc ..).symm).trans (M.tok i hi))
    · exact (b _ _ (.inl ⟨rfl, by omega⟩)).trans ((congrArg t.m (Nat.add_assoc ..).symm).trans (M.ll i hi))
    · exact (b _ _ (.inl ⟨rfl, by omega⟩)).trans ((congrArg t.m (Nat.add_assoc ..).symm).trans (M.sym i hi))
    · exact (b _ _ (.inl ⟨rfl, by omega⟩)).trans ((congrArg t.m (Nat.add_assoc ..).symm).trans (M.esc i hi))
    · exact (b _ _ (.inl ⟨rfl, by omega⟩)).trans ((congrArg t.m (Nat.add_assoc ..).symm).trans (M.raw i hi))
    · simp only [streams]; rw [ptr]
      rw [bytes_length] at r7
      exact (b _ _ (.inr (.inr ⟨rfl, by omega⟩))).trans (M.lits i hi)
  obtain ⟨n1, n2, n3, n4, n5, n6, n7, n8, n9, n10⟩ := num.num
  have code : (answer mem' P a.st l.ret).code = A.code := rt.trans t1
  have sit : (answer mem' P a.st l.ret).site = A.site := (g 295024 (by omega)).trans t2
  have bs : 2 ≤ A.code → (answer mem' P a.st l.ret).base = A.base ∧ (answer mem' P a.st l.ret).len = A.len := fun h =>
    ⟨(g 295032 (by omega)).trans (t3 h).1, (g 295040 (by omega)).trans (t3 h).2⟩
  have nx : (answer mem' P a.st l.ret).next (streams mem' a.st) = A.next z := by
    simp only [Answer.next, code, n9]; split
    · next h => rw [(bs h).1, (bs h).2]
    · rfl
  have ok : ∀ n, A.code = n → A.Ok (bytes mem a.src a.slen) z → (answer mem' P a.st l.ret).Ok (bytes mem a.src a.slen) (streams mem' a.st) := fun n hn o => by
    unfold Answer.Ok at o ⊢
    rw [code]; rw [hn] at o ⊢
    match n with
    | 0 => trivial
    | 1 => exact n1.trans o
    | 2 =>
      try dsimp only at o ⊢
      rw [n1, n9, (bs (by omega)).1, (bs (by omega)).2, show (answer mem' P a.st l.ret).off = A.off from (g 295048 (by omega)).trans (t4 (.inl hn))]; exact o
    | 3 => (try dsimp only at o ⊢); rw [n1, n9, n10, (bs (by omega)).1, (bs (by omega)).2]; exact o
    | n + 4 => exact o.elim
  have on : (streams mem a.st).pos ≤ (streams mem' a.st).pos ∧ (streams mem a.st).nTok ≤ (streams mem' a.st).nTok ∧ (streams mem' a.st).nTok ≤ 32768 := by
    rw [n9, n1]; exact ⟨K.grow.le.len, K.grow.tok, r1⟩
  have grows : Simd.Grows (streams mem a.st) (streams mem' a.st) :=
    ⟨fun i h1 h2 => by rw [n1] at h2; rw [num.tok i h2]; exact K.grow.grows.each i h1 h2, by rw [n1, n9]; exact K.grow.grows.all⟩
  have new : Simd.Ent.entries (streams mem' a.st).tok (streams mem a.st).nTok ((streams mem' a.st).nTok - (streams mem a.st).nTok) = n := by
    rw [n1, ← K.count]; exact Simd.Ent.entries_congr fun i _ h => num.tok i (by have := K.grow.tok; omega)
  refine ⟨fun hb => ⟨fun k p C => (K.codes k p C).like num, fun h k p C => (K.plain (new.symm.trans h) k p C).like num, ?_, on, grows, ?_⟩,
    fun hb => ⟨fun k p C => (K.plain (none hb) k p C).like num, on, grows, ?_⟩, ⟨by rw [n1]; exact r1, by rw [n2, n1]; exact r2, by rw [n3, n1]; exact r3, by rw [n4, n1]; exact r4, by rw [n5, n7, n1]; exact r5, by rw [n6, n9]; exact r6, by rw [n9]; exact r7,
      by rw [n7, n8]; exact acc, by rw [n10, n9]; exact rp⟩, by rw [ov]; cases z.overlap <;> decide, by rw [sit, nx]; exact s2, fun hc i hi => ?_, fun k hk => ?_, fun i hi => (num.lits i (Nat.lt_of_lt_of_le hi K.grow.le.lit)).trans (K.grow.ext.lits i hi), fun x hx => ?_⟩
  · rw [new]
    refine (g 295056 (by rw [u3 hb]; omega)).trans ((cnt hb).1.trans ?_)
    congr 2
    exact (Asm.le_congr (m' := flat mem) (y := a.st.toNat + 295056) fun j _ => by simp only [Nat.add_assoc]).trans (flat_arg rfl (by simp [BitVec.ofNat_add]) rfl)
  · rcases ans with o | ⟨_, a1, a6, a7, a2, a3, a4, a5⟩
    · exact .inl (ok _ rfl o)
    · refine .inr ⟨code.trans a1, ?_⟩
      rw [n1, n9, (bs (by omega)).1, (bs (by omega)).2, show (answer mem' P a.st l.ret).off = A.off from (g 295048 (by omega)).trans (t4 (.inr a1))]
      exact ⟨a6, a7, a2, a3, a4, a5⟩
  · rcases ans with o | ⟨a1, _⟩
    · exact ok _ rfl o
    · rw [hb] at a1; cases a1
  · rw [nx]
    have hB := hB (by rwa [code] at hc)
    have hi' : i < N := by
      refine Nat.lt_of_mul_lt_mul_left (a := w) ?_
      omega
    have := M.tab i hi'
    rw [read_le t.m mem' w _ (a.tab.toNat + w * i) fun j hj => by rw [BitVec.add_assoc, ← BitVec.ofNat_add, b _ _ (.inr (.inl ⟨rfl, by omega⟩)), Nat.add_assoc]]
    exact Nat.lt_of_lt_of_le this hB
  · rw [b _ _ (.inl ⟨rfl, by omega⟩), show a.st.toNat + (80 + k) = (world mem P l v tlen a).lo + (80 + k) from rfl, M.hdr (80 + k) (by omega) (by omega)]
    simp [flat, BitVec.ofNat_add]
  · have hw' := p.wr
    subst hw'
    have no : ∀ r ∈ (⟨a.st, l.used⟩ :: ⟨a.tab, tlen⟩ :: ⟨mem.readW (a.st + 80) 64, a.cap⟩ :: ⟨P + BitVec.ofNat 64 l.ret, 8⟩ :: fr : List Region), ¬ r.Contains x 1 := fun r h1 h2 => hx ⟨r, h1, h2⟩
    have n1 := no _ (List.mem_cons_self ..)
    have n2 := no _ (List.mem_cons_of_mem _ (List.mem_cons_self ..))
    have n3 := no _ (List.mem_cons_of_mem _ (List.mem_cons_of_mem _ (List.mem_cons_self ..)))
    have n4 := no _ (List.mem_cons_of_mem _ (List.mem_cons_of_mem _ (List.mem_cons_of_mem _ (List.mem_cons_self ..))))
    simp only [Region.Contains] at n1 n2 n3 n4
    rw [← h.bytes x (by show ¬ (P.toNat + l.ret ≤ _ ∧ _ < P.toNat + l.ret + 8); bv_omega) ?_, q2 _ (by simp only [world, Wr, World.More]; bv_omega)]
    · simp [flat]
    · rw [hl]; show ¬ (_ ∧ _ < P.toNat - low + 8 * slots)
      by_cases c : 0 < slots
      · have n5 := no _ (List.mem_cons_of_mem _ (List.mem_cons_of_mem _ (List.mem_cons_of_mem _ (List.mem_cons_of_mem _ (hf c)))))
        simp only [Region.Contains] at n5
        bv_omega
      · omega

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

theorem Encoder.of {C : Cpu} (K : C.Link) {f : Fn} (all : K.Whole (f.lay C) (real f.l f.v C.arch)) (ok : (f.lay C).Ok) (hb : C.base ≤ (f.frame C).1) (hs : (f.lay C).slots ≤ 25) (hv : f.l.has f.v) :
    Encoder C f := by
  intro s a L P p hsp
  have fr := fun h => Asm.Lay.in_frame (L := L) (sp := C.sp s) (P := P) rfl hb h
  exact K.mono (fun t ⟨⟨u, _, q, g⟩, e⟩ => ⟨p.done (by cases f.l <;> cases f.v <;> exact Nat.zero_lt_succ _) rfl ok.slots fr rfl q g, e⟩)
    (K.run all (Nat.le_trans hs (show 25 ≤ 0 + 31 by decide)) rfl hsp (p.fixed ok rfl fr) (p.mrel rfl) (fun _ _ h => by cases h)
      fun t ht _ => run hv (B := max (streams (C.mem s) a.st).pos 1) (p.env rfl) t (by rw [ht]; exact p.given rfl))
theorem Encoder.all {C : Cpu} (K : C.Link) (all : ∀ f ∈ encoders, K.Whole (f.lay C) (real f.l f.v C.arch))
    (ok : ∀ f ∈ encoders, (f.lay C).Ok) (hb : ∀ f ∈ encoders, C.base ≤ (f.frame C).1 := by decide) (hs : ∀ f ∈ encoders, (f.lay C).slots ≤ 25 := by decide) : ∀ f ∈ encoders, Encoder C f :=
  fun f hf => .of K (all f hf) (ok f hf) (hb f hf) (hs f hf) ((by simp only [encoders, List.forall_mem_cons, L.has]; simp : ∀ f ∈ encoders, f.l.has f.v) f hf)
/-- A property of each of the encoders. -/
macro "each_simd" t:tactic : tactic => `(tactic| (simp only [encoders, List.forall_mem_cons]; refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, fun _ h => absurd h (List.not_mem_nil)⟩ <;> $t))
end Minlz.SimdEnc
