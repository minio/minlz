import Minlz.Simd.Env
import Minlz.Cpu
/-! What the loops of SIMD blocks are given, and what they do, in Verified Garbage's terms: `Pre` and `Done`. The theorems of both
architectures are about them, and `Pre.runs` is what their proofs share. -/
namespace Minlz.Simd
open Minlz.Asm
open VG (Mem Addr Region InRegions)

/-- The arguments of a loop. The chunk is at `tok` to `esc`, and its literals are at `lits`. -/
structure Call where
  (dst lits tok ll offc raw esc st : Addr)
  /-- The size of `dst`, the number of operations, and the first bit of `raw` that they use. -/
  (dlen n bit : Nat)
  (flat delta : Bool)
  /-- The length of `raw`, for the loops with AVX-512: they take it after `raw`, and read nothing after it. -/
  nraw : Option Nat := none
/-- A chunk that is in memory: where its streams and its literals begin. -/
def chunkAt (mem : Mem) (flat delta : Bool) (tok ll offc esc raw lits : Addr) : Chunk :=
  let s (b : Addr) (i : Nat) : Byte := mem (b + BitVec.ofNat 64 i)
  { delta, flat, tok := s tok, ll := s ll, sym := s offc, esc := s esc, raw := s raw, lits := s lits }
namespace Call
variable (a : Call) (mem : Mem)
/-- The chunk that is in memory. -/
def chunk : Chunk := chunkAt mem a.flat a.delta a.tok a.ll a.offc a.esc a.raw a.lits
/-- Where the operations begin: `st` has how long the output is, how many literals have been read, and the repeat offset. -/
def pos : Pos :=
  { ll := 0, sym := 0, esc := 0, bit := a.bit, len := (mem.readW a.st 64).toNat, lit := (mem.readW (a.st + 8) 64).toNat, last := (mem.readW (a.st + 16) 64).toNat }
/-- Where they end. -/
def fin : Pos := go (a.chunk mem) 0 a.n (a.pos mem)
/-- What may be read of each stream: what the operations use of it, and 8 bytes more, or 64 of the literals. -/
def bufs : List (Addr × Nat) :=
  [(a.tok, a.n + 8), (a.ll, (a.fin mem).ll + 8), (a.offc, (a.fin mem).sym + 8), (a.esc, (a.fin mem).esc + 8), (a.raw, max ((a.fin mem).bit / 8 + 8) (a.nraw.getD 0)),
    (a.lits, (a.fin mem).lit + 64)]
/-- How much further the arguments after `raw` are if there is its length. -/
def more : Nat := if a.nraw.isSome then 8 else 0
/-- The bytes that the arguments take: `bit` is only there in chunks without overlap. -/
def size : Nat := (if a.flat then 80 else 72) + a.more
theorem more_le : a.more = 0 ∨ a.more = 8 := by unfold more; split <;> simp
end Call

/-- `n` bytes from `a` and `m` bytes from `b` have none in common. -/
def Apart (a : Addr) (n : Nat) (b : Addr) (m : Nat) : Prop := a.toNat + n ≤ b.toNat ∨ b.toNat + m ≤ a.toNat

/-- What a loop is given, at its first instruction after Go's prologue. Its arguments are at `P`. It may read the streams, its tables
`tabs` and its arguments, may read and write `dst`, `st`, the argument `esc` and `fr`, and may touch nothing else. Nothing is in `fr` but for the loops with
AVX-512: there it is their frame, in the `low` bytes below `P`, and the arguments from `ll` to the length of `raw`, of which they change the first two. -/
structure Pre (mem : Mem) (rd wr : List Region) (P : Addr) (a : Call) (tabs : List (Addr × Nat)) (fr : List Region := []) (low : Nat := 0) : Prop where
  rd : rd = (a.bufs mem ++ tabs).map (fun b => ⟨b.1, b.2⟩) ++ [⟨P, a.size⟩]
  wr : wr = [⟨a.dst, a.dlen⟩, ⟨a.st, 32⟩, ⟨P + BitVec.ofNat 64 (48 + a.more), 8⟩] ++ fr
  a0 : mem.readW P 64 = a.dst
  a8 : mem.readW (P + 8) 64 = a.lits
  a16 : mem.readW (P + 16) 64 = a.tok
  a24 : mem.readW (P + 24) 64 = a.ll
  a32 : mem.readW (P + 32) 64 = a.offc
  a40 : mem.readW (P + 40) 64 = a.raw
  a48 : mem.readW (P + BitVec.ofNat 64 (48 + a.more)) 64 = a.esc
  a56 : mem.readW (P + BitVec.ofNat 64 (56 + a.more)) 64 = BitVec.ofNat 64 a.n
  a64 : a.flat = true → mem.readW (P + BitVec.ofNat 64 (64 + a.more)) 64 = BitVec.ofNat 64 a.bit
  ast : mem.readW (P + BitVec.ofNat 64 ((if a.flat then 72 else 64) + a.more)) 64 = a.st
  /-- The length of `raw`: it has all bits that the operations use. -/
  raw : ∀ k, a.nraw = some k → mem.readW (P + 48) 64 = BitVec.ofNat 64 k ∧ (a.fin mem).bit ≤ 8 * k
  /-- Without `bit` among the arguments, the first bit is 0. -/
  bit : a.flat = false → a.bit = 0
  /-- User addresses. -/
  dhi : a.dst.toNat + a.dlen < 2 ^ 48
  shi : a.st.toNat + 32 < 2 ^ 48
  bhi : ∀ b ∈ a.bufs mem ++ tabs, b.1.toNat + b.2 < 2 ^ 48
  phi : P.toNat + 88 < 2 ^ 63
  plo : low ≤ P.toNat
  /-- What is written is apart from everything else. -/
  ds : Apart a.dst a.dlen a.st 32
  bd : ∀ b ∈ a.bufs mem ++ tabs, Apart b.1 b.2 a.dst a.dlen
  bs : ∀ b ∈ a.bufs mem ++ tabs, Apart b.1 b.2 a.st 32
  dP : a.dst.toNat + a.dlen + low ≤ P.toNat ∨ P.toNat + 88 ≤ a.dst.toNat
  sP : a.st.toNat + 32 + low ≤ P.toNat ∨ P.toNat + 88 ≤ a.st.toNat
  bP : ∀ b ∈ a.bufs mem ++ tabs, b.1.toNat + b.2 + low ≤ P.toNat ∨ P.toNat + 88 ≤ b.1.toNat
  /-- The operations end at least 64 bytes before the end of `dst`, and Go code has checked the streams. -/
  room : (a.fin mem).len + 64 ≤ a.dlen
  sound : Sound (a.chunk mem) a.n (a.pos mem) (mem a.dst)

/-- What the first `n` operations of a chunk leave, from the position `p`. -/
structure Ran (mem mem' : Mem) (dst st : Addr) (c : Chunk) (n : Nat) (p : Pos) : Prop where
  /-- `st` has where the operations end. -/
  len : (mem'.readW st 64).toNat = (go c 0 n p).len
  lit : (mem'.readW (st + 8) 64).toNat = (go c 0 n p).lit
  last : (mem'.readW (st + 16) 64).toNat = (go c 0 n p).last
  /-- `dst` begins with what the operations output, from the output so far; or one of them is refused, and the last word of `st` is 1. -/
  out : match run c 0 n p (bytes mem dst p.len) with
    | some o => bytes mem' dst (go c 0 n p).len = o ∧ mem'.readW (st + 24) 64 = mem.readW (st + 24) 64
    | none => mem'.readW (st + 24) 64 = 1
/-- What holds when it returns. -/
structure Done (mem mem' : Mem) (P : Addr) (a : Call) (fr : List Region := []) : Prop where
  ran : Ran mem mem' a.dst a.st (a.chunk mem) a.n (a.pos mem)
  /-- Nothing has changed but `dst`, `st`, the argument `esc` and `fr`. -/
  frame : ∀ x : Addr, ¬ (⟨a.dst, a.dlen⟩ : Region).Contains x 1 → ¬ (⟨a.st, 32⟩ : Region).Contains x 1 → ¬ (⟨P + BitVec.ofNat 64 (48 + a.more), 8⟩ : Region).Contains x 1 →
    (∀ r ∈ fr, ¬ r.Contains x 1) → mem' x = mem x

variable {mem mem' : Mem} {rd wr fr : List Region} {P : Addr} {a : Call} {tabs : List (Addr × Nat)} {low sp vec slots arr ups upa : Nat} {sym : Nat → Option String}

/-- The world of the proof's machine, for loops that read `src`, `bufs` and `tabs`, and write `dst`, `st` and `x`. -/
@[reducible] def worldOf (mem : Mem) (P dst : Addr) (dlen : Nat) (st : Addr) (src : Addr × Nat) (bufs tabs : List (Addr × Nat)) (x : Addr × Nat := (0, 0)) : World where
  lo := dst.toNat
  hi := dst.toNat + dlen
  slo := src.1.toNat
  shi := src.1.toNat + src.2
  tlo := st.toNat
  thi := st.toNat + 32
  xlo := x.1.toNat
  xhi := x.1.toNat + x.2
  ro x w := ∃ b ∈ bufs ++ tabs, b.1.toNat ≤ x ∧ x + w ≤ b.1.toNat + b.2
  args k := le (flat mem) (P.toNat + 8 * k) 8
  glob k := ((tabs[k]?).getD (0, 0)).1.toNat
@[reducible] def world (mem : Mem) (P : Addr) (a : Call) (tabs : List (Addr × Nat)) (arr : Nat := 0) : World :=
  { worldOf mem P a.dst a.dlen a.st (a.tok, a.n + 8) (a.bufs mem) tabs with arr }
def lay (a : Call) (sp vec : Nat) (sym : Nat → Option String) (slots arr ups upa : Nat := 0) : Lay := { args := a.size, ret := 48 + a.more, sp, slots, arr, vec, sym, ptrs := true, shx := true, ups, upa }
def adrs (a : Call) : Adrs := ⟨a.tok.toNat, a.ll.toNat, a.offc.toNat, a.esc.toNat, a.raw.toNat, a.lits.toNat⟩

theorem chunkAt_eq {mem : Mem} {f d : Bool} {tok ll offc esc raw lits : Addr} :
    chunkAt mem f d tok ll offc esc raw lits = Adrs.chunk ⟨tok.toNat, ll.toNat, offc.toNat, esc.toNat, raw.toNat, lits.toNat⟩ f d (flat mem) := by
  have h : ∀ b : Addr, (fun i => mem (b + BitVec.ofNat 64 i)) = fun i => flat mem (b.toNat + i) := fun b => funext fun i => by simp [flat, BitVec.ofNat_add]
  simp only [chunkAt, h]
theorem has (a : Call) (mem : Mem) : (adrs a).Has (flat mem) (a.chunk mem) := by
  rw [Call.chunk, chunkAt_eq]; exact Adrs.has ..

/-- What the proofs of the loops need to know of the buffers, from what a caller promises of them. -/
theorem env_of {W : World} {dst st : Addr} {dlen N : Nat} {bufs : List (Addr × Nat)} {A : Adrs} {F : Pos} (lo : W.lo = dst.toNat ∧ W.hi = dst.toNat + dlen) (tlo : W.tlo = st.toNat ∧ W.thi = st.toNat + 32)
    (ro : W.ro = fun x w => ∃ b ∈ bufs, b.1.toNat ≤ x ∧ x + w ≤ b.1.toNat + b.2) (dhi : dst.toNat + dlen < 2 ^ 48) (shi : st.toNat + 32 < 2 ^ 48) (ds : Apart dst dlen st 32)
    (b : ∀ b ∈ bufs, b.1.toNat + b.2 < 2 ^ 48 ∧ Apart b.1 b.2 dst dlen ∧ Apart b.1 b.2 st 32) (room : F.len + 64 ≤ dlen)
    (cov : ∀ q ∈ [(A.tok, N + 8), (A.ll, F.ll + 8), (A.sym, F.sym + 8), (A.esc, F.esc + 8), (A.raw, F.bit / 8 + 8), (A.lit, F.lit + 64)], ∃ b ∈ bufs, b.1.toNat = q.1 ∧ q.2 ≤ b.2) : Env W A N F := by
  obtain ⟨l1, l2⟩ := lo; obtain ⟨t1, t2⟩ := tlo
  have h : ∀ q ∈ [(A.tok, N + 8), (A.ll, F.ll + 8), (A.sym, F.sym + 8), (A.esc, F.esc + 8), (A.raw, F.bit / 8 + 8), (A.lit, F.lit + 64)], ∀ x w, q.1 ≤ x → x + w ≤ q.1 + q.2 → W.ro x w := fun q hq x w h1 h2 => by
    obtain ⟨b, hb, e, l⟩ := cov q hq
    rw [ro]; exact ⟨b, hb, by omega, by omega⟩
  simp only [Apart] at ds b
  refine ⟨⟨by omega, by omega⟩, by omega, by omega, ?_, by omega, fun x w h1 h2 => h _ (.head _) x w h1 (by dsimp only; omega), fun x w h1 h2 => h _ (.tail _ (.head _)) x w h1 (by dsimp only; omega),
    fun x w h1 h2 => h _ (.tail _ (.tail _ (.head _))) x w h1 (by dsimp only; omega), fun x w h1 h2 => h _ (.tail _ (.tail _ (.tail _ (.head _)))) x w h1 (by dsimp only; omega),
    fun x w h1 h2 => h _ (.tail _ (.tail _ (.tail _ (.tail _ (.head _))))) x w h1 (by dsimp only; omega), fun x w h1 h2 => h _ (.tail _ (.tail _ (.tail _ (.tail _ (.tail _ (.head _)))))) x w h1 (by dsimp only; omega)⟩
  intro x w hx hw
  rw [ro] at hx
  obtain ⟨c, hc, h1, h2⟩ := hx
  have := b c hc; omega
theorem Pre.env (p : Pre mem rd wr P a tabs fr low) (arr : Nat := 0) : Env (world mem P a tabs arr) (adrs a) a.n (a.fin mem) := by
  refine env_of (bufs := a.bufs mem ++ tabs) ⟨rfl, rfl⟩ ⟨rfl, rfl⟩ rfl p.dhi p.shi p.ds (fun b hb => ⟨p.bhi b hb, p.bd b hb, p.bs b hb⟩) p.room fun q hq => ?_
  simp only [List.mem_cons, List.not_mem_nil, or_false] at hq
  rcases hq with rfl | rfl | rfl | rfl | rfl | rfl
  · exact ⟨(a.tok, a.n + 8), by simp [Call.bufs], rfl, Nat.le_refl _⟩
  · exact ⟨(a.ll, (a.fin mem).ll + 8), by simp [Call.bufs], rfl, Nat.le_refl _⟩
  · exact ⟨(a.offc, (a.fin mem).sym + 8), by simp [Call.bufs], rfl, Nat.le_refl _⟩
  · exact ⟨(a.esc, (a.fin mem).esc + 8), by simp [Call.bufs], rfl, Nat.le_refl _⟩
  · exact ⟨(a.raw, max ((a.fin mem).bit / 8 + 8) (a.nraw.getD 0)), by simp [Call.bufs], rfl, Nat.le_max_left ..⟩
  · exact ⟨(a.lits, (a.fin mem).lit + 64), by simp [Call.bufs], rfl, Nat.le_refl _⟩

theorem Pre.fixed (p : Pre mem rd wr P a tabs fr low) (ok : (lay a sp vec sym slots arr ups upa).Ok) (hl : (lay a sp vec sym slots arr ups upa).low = low)
    (hf : 0 < slots → (⟨P - BitVec.ofNat 64 low, 8 * slots⟩ : Region) ∈ fr) (hu : 0 < ups → (⟨P + BitVec.ofNat 64 upa, 8 * ups⟩ : Region) ∈ fr) (hu' : upa + 8 * ups ≤ 48 + a.more) :
    Fixed (world mem P a tabs arr) (lay a sp vec sym slots arr ups upa) P.toNat rd wr := by
  have dhi := p.dhi; have shi := p.shi; have phi := p.phi; have plo := p.plo; have dP := p.dP; have sP := p.sP; have mo := a.more_le
  have sz : 72 ≤ a.size ∧ a.size ≤ 88 := by unfold Call.size; split <;> omega
  have hr := p.rd; have hw := p.wr
  have ht : (a.tok, a.n + 8) ∈ a.bufs mem ++ tabs := by simp [Call.bufs]
  have t1 := p.bhi _ ht; have t2 := p.bP _ ht
  dsimp only at t1 t2
  refine ⟨ok, ⟨dhi, t1, shi⟩, by simp only [lay]; omega, by rw [hl]; exact plo, fun _ => ?_, ?_, ?_, fun _ => ?_, fun _ => ?_, fun h => ?_,
    by rw [hl]; simp only [lay]; omega, by rw [hl]; simp only [lay]; omega, fun _ => by rw [hl]; simp only [lay]; omega, ?_, fun h => absurd h (Nat.lt_irrefl 0), fun h => absurd h (by simp [lay]), rfl,
    fun h => ?_, ⟨by simp only [lay]; omega, .inl (by simp only [lay]; omega)⟩⟩
  · rw [hr]; exact List.mem_append_left _ (List.mem_map.2 ⟨_, ht, by simp⟩)
  · rw [hr]; exact List.mem_append_right _ (by simp [lay])
  · rw [hw]; simp
  · rw [hw]; simp
  · rw [show (lay a sp vec sym slots arr ups upa).ret = 48 + a.more from rfl, BitVec.ofNat_add, BitVec.ofNat_toNat, BitVec.setWidth_eq, hw]; simp
  · rw [hl, show BitVec.ofNat 64 (P.toNat - low) = P - BitVec.ofNat 64 low by bv_omega, hw]; exact List.mem_append_right _ (hf h)
  · rintro x w ⟨b, hb, h1, h2⟩ hw
    have b1 := p.bhi b hb; have b2 := p.bP b hb
    refine ⟨⟨⟨b.1, b.2⟩, ?_, ?_⟩, by omega, by rw [hl]; simp only [lay]; omega⟩
    · rw [hr]; exact List.mem_append_left _ (List.mem_map.2 ⟨b, hb, rfl⟩)
    · simp only [Region.Contains]; bv_omega
  · rw [BitVec.ofNat_add, BitVec.ofNat_toNat, BitVec.setWidth_eq, hw]; exact List.mem_append_right _ (hu h)

theorem Pre.mrel (p : Pre mem rd wr P a tabs fr low) (hl : (lay a sp vec sym slots arr ups upa).low = low) :
    MRel (world mem P a tabs arr) (lay a sp vec sym slots arr ups upa) P.toNat mem (flat mem) (a.esc.toNat)
      fun k => if k < slots then (mem.read (BitVec.ofNat 64 (P.toNat - low + 8 * k)) 8).toNat else (mem.read (BitVec.ofNat 64 (P.toNat + upa + 8 * (k - slots))) 8).toNat := by
  have phi := p.phi; have mo := a.more_le
  refine ⟨fun x _ _ _ => by simp [flat], fun g hg => ?_, ?_, fun k hk => by rw [hl]; exact (ite_eq_left (show k < slots from hk)).symm, fun k hk => by rw [ite_eq_right (by simp only [lay]; omega), show (lay a sp vec sym slots arr ups upa).slots + k - slots = k by simp only [lay]; omega]; rfl⟩
  · cases g
    case p k => rfl
    all_goals exact absurd hg.2.2 (by simp [lay])
  · have := p.a48
    rw [show BitVec.ofNat 64 (P.toNat + (lay a sp vec sym slots arr ups upa).ret) = P + BitVec.ofNat 64 (48 + a.more) by simp only [lay]; bv_omega, ← this, Mem.readW, BitVec.setWidth_eq]

theorem Pre.args (p : Pre mem rd wr P a tabs) (hn : a.nraw = none) : Args (world mem P a tabs) (adrs a) a.n a.flat a.bit := by
  have phi := p.phi; have E := p.env
  have n48 := E.bnd (E.tok (a.tok.toNat + a.n) 8 (by simp [adrs]) (by simp only [adrs]; omega)) (by decide)
  have b48 := E.bnd (E.raw (a.raw.toNat + (a.fin mem).bit / 8) 8 (by simp [adrs]) (by simp only [adrs]; omega)) (by decide)
  have bl : a.bit ≤ (a.fin mem).bit := (go_le (a.chunk mem) 0 a.n (a.pos mem)).bit
  have m0 : a.more = 0 := by simp [Call.more, hn]
  have a56 := p.a56; have a64 := p.a64; have := p.ast
  rw [m0] at a56 a64 this
  refine ⟨flat_arg p.a0 (by bv_omega) rfl, flat_arg p.a8 (by bv_omega) rfl, flat_arg p.a16 (by bv_omega) rfl, flat_arg p.a24 (by bv_omega) rfl, flat_arg p.a32 (by bv_omega) rfl,
    flat_arg p.a40 (by bv_omega) rfl, flat_arg a56 (by bv_omega) (by rw [BitVec.toNat_ofNat]; omega), ?_, fun h => flat_arg (a64 h) (by bv_omega) (by rw [BitVec.toNat_ofNat]; omega)⟩
  cases h : a.flat <;> rw [h] at this <;> exact flat_arg this (by simp; bv_omega) rfl
/-- The arguments of the loops with AVX-512 that they do not change. -/
structure Args512 (W : World) (A : Adrs) (N : Nat) (f : Bool) (bit : Nat) : Prop where
  dst : W.args 0 = W.lo
  lit : W.args 1 = A.lit
  tok : W.args 2 = A.tok
  n : W.args 8 = N
  st : W.args (if f then 10 else 9) = W.tlo
  pos : f = true → W.args 9 = bit
theorem Pre.args512 (p : Pre mem rd wr P a tabs fr low) {k : Nat} (hn : a.nraw = some k) (arr : Nat) : Args512 (world mem P a tabs arr) (adrs a) a.n a.flat a.bit := by
  have phi := p.phi; have E := p.env
  have n48 := E.bnd (E.tok (a.tok.toNat + a.n) 8 (by simp [adrs]) (by simp only [adrs]; omega)) (by decide)
  have b48 := E.bnd (E.raw (a.raw.toNat + (a.fin mem).bit / 8) 8 (by simp [adrs]) (by simp only [adrs]; omega)) (by decide)
  have bl : a.bit ≤ (a.fin mem).bit := (go_le (a.chunk mem) 0 a.n (a.pos mem)).bit
  have m0 : a.more = 8 := by simp [Call.more, hn]
  have a56 := p.a56; have a64 := p.a64; have := p.ast
  rw [m0] at a56 a64 this
  refine ⟨flat_arg p.a0 (by bv_omega) rfl, flat_arg p.a8 (by bv_omega) rfl, flat_arg p.a16 (by bv_omega) rfl,
    flat_arg a56 (by bv_omega) (by rw [BitVec.toNat_ofNat]; omega), ?_, fun h => flat_arg (a64 h) (by bv_omega) (by rw [BitVec.toNat_ofNat]; omega)⟩
  cases h : a.flat <;> rw [h] at this <;> exact flat_arg this (by simp; bv_omega) rfl

/-- What `st` has at first. -/
theorem Pre.st (p : Pre mem rd wr P a tabs fr low) : le (flat mem) a.st.toNat 8 = (a.pos mem).len ∧ le (flat mem) (a.st.toNat + 8) 8 = (a.pos mem).lit ∧
    le (flat mem) (a.st.toNat + 16) 8 = (a.pos mem).last := by
  have := p.shi
  exact ⟨flat_arg rfl (by simp) rfl, flat_arg rfl (by bv_omega) rfl, flat_arg rfl (by bv_omega) rfl⟩

/-- What `st` has. -/
theorem st_word {m : Nat → Byte} {st : Addr} (shi : st.toNat + 32 < 2 ^ 48) (h : ∀ x : Addr, st.toNat ≤ x.toNat → x.toNat < st.toNat + 32 → m x.toNat = mem x) (i : Nat) (hi : i < 4) :
    (mem.readW (st + BitVec.ofNat 64 (8 * i)) 64).toNat = le m (st.toNat + 8 * i) 8 := by
  rw [Mem.readW, BitVec.setWidth_eq]
  refine read_le _ _ _ _ _ fun j hj => ?_
  rw [← h (st + BitVec.ofNat 64 (8 * i) + BitVec.ofNat 64 j) (by bv_omega) (by bv_omega)]
  congr 1; bv_omega
/-- The output so far is the first bytes of `dst`. -/
theorem out_bytes {W : World} {m : Nat → Byte} {dst : Addr} {dlen n : Nat} {o : Bytes} (lo : W.lo = dst.toNat) (dhi : dst.toNat + dlen < 2 ^ 48) (hn : n ≤ dlen)
    (h : ∀ x : Addr, dst.toNat ≤ x.toNat → x.toNat < dst.toNat + dlen → m x.toNat = mem x) : Out W m n o ↔ bytes mem dst n = o := by
  have at_ : ∀ i, i < n → m (W.lo + i) = mem (dst + BitVec.ofNat 64 i) := fun i hi => by
    have q : (dst + BitVec.ofNat 64 i).toNat = dst.toNat + i := by bv_omega
    rw [← h _ (by omega) (by omega), q, lo]
  constructor
  · intro ⟨l, b⟩
    apply List.ext_getElem (by rw [bytes_length, l])
    intro i h1 h2
    have := b i (by omega)
    simp only [bytes, List.getElem_map, List.getElem_range]
    rw [← at_ i (by omega)]
    simpa [List.getD_eq_getElem?_getD, h2] using this
  · rintro rfl
    exact ⟨bytes_length, fun i hi => by rw [bytes_getD hi, at_ i hi]⟩

/-- What the operations leave, from memory that is `mem` at `dst` and `st`. -/
theorem Final.ran {W : World} {c : Chunk} {n dlen : Nat} {p : Pos} {m1 m' : Nat → Byte} {dst st : Addr} (q : Final W c n p m1 m') (lo : W.lo = dst.toNat) (tlo : W.tlo = st.toNat)
    (dhi : dst.toNat + dlen < 2 ^ 48) (shi : st.toNat + 32 < 2 ^ 48) (room : (go c 0 n p).len ≤ dlen)
    (h : ∀ x : Addr, (dst.toNat ≤ x.toNat ∧ x.toNat < dst.toNat + dlen) ∨ (st.toNat ≤ x.toNat ∧ x.toNat < st.toNat + 32) → m1 x.toNat = mem x ∧ m' x.toNat = mem' x) :
    Ran mem mem' dst st c n p := by
  have w := st_word shi fun x a b => (h x (.inr ⟨a, b⟩)).2
  have w1 := st_word shi fun x a b => (h x (.inr ⟨a, b⟩)).1
  refine ⟨?_, ((w 1 (by decide)).trans (tlo ▸ rfl)).trans q.lit, ((w 2 (by decide)).trans (tlo ▸ rfl)).trans q.last, ?_⟩
  · have := ((w 0 (by decide)).trans (tlo ▸ rfl)).trans q.len; simpa using this
  · have := q.out (bytes mem dst p.len) ((out_bytes lo dhi (Nat.le_trans (go_le c 0 n p).len room) fun x a b => (h x (.inl ⟨a, b⟩)).1).2 rfl)
    generalize run c 0 n p (bytes mem dst p.len) = r at this ⊢
    simp only [bad, tlo] at this
    cases r with
    | some o => exact ⟨(out_bytes lo dhi room fun x a b => (h x (.inl ⟨a, b⟩)).2).1 this.1, BitVec.eq_of_toNat_eq (((w 3 (by decide)).trans this.2).trans (w1 3 (by decide)).symm)⟩
    | none => exact BitVec.eq_of_toNat_eq ((w 3 (by decide)).trans (show _ = (1 : BitVec 64).toNat from this))
theorem Pre.done (p : Pre mem rd wr P a tabs fr low) (hl : (lay a sp vec sym slots arr ups upa).low = low) (hs : 8 * slots ≤ low)
    (hf : 0 < slots → (⟨P - BitVec.ofNat 64 low, 8 * slots⟩ : Region) ∈ fr) (hu : 0 < ups → (⟨P + BitVec.ofNat 64 upa, 8 * ups⟩ : Region) ∈ fr) (hu' : upa + 8 * ups ≤ 48 + a.more) {t : St} {sl : Nat → Nat}
    (q : Final (world mem P a tabs arr) (a.chunk mem) a.n (a.pos mem) (flat mem) t.m) (h : MRel (world mem P a tabs arr) (lay a sp vec sym slots arr ups upa) P.toNat mem' t.m t.rt sl) :
    Done mem mem' P a fr := by
  have dhi := p.dhi; have shi := p.shi; have phi := p.phi; have plo := p.plo; have dP := p.dP; have sP := p.sP; have room := p.room; have mo := a.more_le
  have b : ∀ x : Addr, ¬ (P.toNat + 48 + a.more ≤ x.toNat ∧ x.toNat < P.toNat + 56 + a.more) → ¬ (P.toNat - low ≤ x.toNat ∧ x.toNat < P.toNat - low + 8 * slots) →
      ¬ (P.toNat + upa ≤ x.toNat ∧ x.toNat < P.toNat + upa + 8 * ups) → t.m x.toNat = mem' x := fun x hx hy hz =>
    h.byte x (by simp only [lay]; omega) (by rw [hl]; exact hy) hz
  refine ⟨q.ran rfl rfl dhi shi (Nat.le_of_add_right_le room) fun x hx => ⟨by simp [flat], b x (by omega) (by omega) (by omega)⟩, fun x h1 h2 h3 h4 => ?_⟩
  simp only [Region.Contains] at h1 h2 h3
  have s1 : ¬ (P.toNat - low ≤ x.toNat ∧ x.toNat < P.toNat - low + 8 * slots) := by
    by_cases c : 0 < slots
    · have := h4 _ (hf c); simp only [Region.Contains] at this; bv_omega
    · omega
  have s2 : ¬ (P.toNat + upa ≤ x.toNat ∧ x.toNat < P.toNat + upa + 8 * ups) := by
    by_cases c : 0 < ups
    · have := h4 _ (hu c); simp only [Region.Contains] at this; bv_omega
    · omega
  have s3 : ¬ (P.toNat + 48 + a.more ≤ x.toNat ∧ x.toNat < P.toNat + 56 + a.more) := by rcases mo with e | e <;> rw [e] at h3 ⊢ <;> bv_omega
  rw [← b x s3 s1 s2, q.kept _ (by dsimp only; bv_omega) (by dsimp only; bv_omega)]
  simp [flat]

/-! ### The tables -/
section
variable {dst st : Addr} {dlen k n : Nat} {src b x : Addr × Nat} {bufs : List (Addr × Nat)}
theorem tab_byte (hb : tabs[k]? = some b) (i : Nat) : flat mem ((worldOf mem P dst dlen st src bufs tabs x).glob k + i) = mem (b.1 + BitVec.ofNat 64 i) := by
  simp [hb, flat, BitVec.ofNat_add]
theorem tab_le (hb : tabs[k]? = some b) (i w : Nat) : le (flat mem) ((worldOf mem P dst dlen st src bufs tabs x).glob k + i) w = (mem.read (b.1 + BitVec.ofNat 64 i) w).toNat :=
  (read_le _ _ _ _ _ fun j _ => by rw [Nat.add_assoc, tab_byte hb, BitVec.ofNat_add, BitVec.add_assoc]).symm
theorem tab_ro (hb : tabs[k]? = some b) {i w : Nat} (h : i + w ≤ b.2) : (worldOf mem P dst dlen st src bufs tabs x).ro ((worldOf mem P dst dlen st src bufs tabs x).glob k + i) w :=
  ⟨b, List.mem_append_right _ (List.mem_of_getElem? hb), by simp [hb], by simp [hb]; omega⟩
end

/-- A loop that does the operations on the proof's machine does what `Done` says on the CPU. A loop whose arguments are slots knows what they are. -/
theorem Pre.runsUps {C : Cpu} (K : C.Link) {v : C.State} (p : Pre (C.mem v) (C.rd v) (C.wr v) (C.sp v + BitVec.ofNat 64 sp) a tabs fr low)
    {Lab : Type} {code : Lab → List (Ln Lab)} {entry : Lab} (all : K.Whole (lay a sp vec sym slots arr ups upa) code) (hsp : (C.sp v).toNat + sp < 2 ^ 64)
    (hs : ∀ k n, sym k = some n → (tabs[k]?).map (·.1) = some (C.syms v n)) (ok : (lay a sp vec sym slots arr ups upa).Ok) (hl : (lay a sp vec sym slots arr ups upa).low = low)
    (hf : 0 < slots → (⟨C.sp v + BitVec.ofNat 64 sp - BitVec.ofNat 64 low, 8 * slots⟩ : Region) ∈ fr) (hu : 0 < ups → (⟨C.sp v + BitVec.ofNat 64 sp + BitVec.ofNat 64 upa, 8 * ups⟩ : Region) ∈ fr)
    (hu' : upa + 8 * ups ≤ 48 + a.more) (hn : slots + ups ≤ arr + 13) (arm : C.arch = .arm64 → ups = 0)
    (r : ∀ s : St, s.m = flat (C.mem v) → s.rt = a.esc.toNat →
      (C.arch = .amd64 → 0 < ups → slots = arr + 2 → ∀ k : Fin 4, s.g ⟨k.val + 2, by omega⟩ = ((C.mem v).read (C.sp v + BitVec.ofNat 64 sp + BitVec.ofNat 64 (upa + 8 * k.val)) 8).toNat) →
      Run code (world (C.mem v) (C.sp v + BitVec.ofNat 64 sp) a tabs arr)
        (fun t => Final (world (C.mem v) (C.sp v + BitVec.ofNat 64 sp) a tabs arr) (a.chunk (C.mem v)) a.n (a.pos (C.mem v)) (flat (C.mem v)) t.m) (code entry) s) :
    C.Runs (lay a sp vec sym slots arr ups upa) code (fun t => Done (C.mem v) (C.mem t) (C.sp v + BitVec.ofNat 64 sp) a fr ∧ C.Kept v t) entry v :=
  K.mono (fun _ ⟨⟨_, _, q, g⟩, e⟩ => ⟨p.done hl (hl ▸ ok.slots) hf hu hu' q.1 g, e⟩)
    (K.runSp all hn arm rfl hsp (p.fixed ok hl hf hu hu') (p.mrel hl) (fun k n e => by
      obtain ⟨b, h1, h2⟩ := Option.map_eq_some_iff.mp (hs k n e); simp [h1, h2]) fun s h1 h2 h3 => r s h1 h2 fun x y z k => by
        have e := (h3 x).2 y
        have a : ∀ j, j < 4 → (if arr + (j + 2) < slots then ((C.mem v).read (BitVec.ofNat 64 ((C.sp v + BitVec.ofNat 64 sp).toNat - low + 8 * (arr + (j + 2)))) 8).toNat else
            ((C.mem v).read (BitVec.ofNat 64 ((C.sp v + BitVec.ofNat 64 sp).toNat + upa + 8 * (arr + (j + 2) - slots))) 8).toNat) =
            ((C.mem v).read (C.sp v + BitVec.ofNat 64 sp + BitVec.ofNat 64 (upa + 8 * j)) 8).toNat := fun j hj => by
          rw [ite_eq_right (by omega), show arr + (j + 2) - slots = j by omega, Nat.add_assoc, BitVec.ofNat_add, BitVec.ofNat_toNat, BitVec.setWidth_eq]
        obtain ⟨e1, e2, e3, e4⟩ := e
        match k with
        | 0 => exact e1.trans (a 0 (by decide))
        | 1 => exact e2.trans (a 1 (by decide))
        | 2 => exact e3.trans (a 2 (by decide))
        | 3 => exact e4.trans (a 3 (by decide)))
/-- The same for a loop that has no frame and no such arguments. -/
theorem Pre.runs {C : Cpu} (K : C.Link) {v : C.State} (p : Pre (C.mem v) (C.rd v) (C.wr v) (C.sp v + BitVec.ofNat 64 sp) a tabs)
    {Lab : Type} {code : Lab → List (Ln Lab)} {entry : Lab} (all : K.Whole (lay a sp vec sym) code) (hsp : (C.sp v).toNat + sp < 2 ^ 64)
    (hs : ∀ k n, sym k = some n → (tabs[k]?).map (·.1) = some (C.syms v n))
    (r : ∀ s : St, s.m = flat (C.mem v) → s.rt = a.esc.toNat → Run code (world (C.mem v) (C.sp v + BitVec.ofNat 64 sp) a tabs)
      (fun t => Final (world (C.mem v) (C.sp v + BitVec.ofNat 64 sp) a tabs) (a.chunk (C.mem v)) a.n (a.pos (C.mem v)) (flat (C.mem v)) t.m) (code entry) s)
    (h : 8 ≤ sp ∧ sp ≤ 4096 ∧ sp % 8 = 0 := by decide) (hv : vec = 16 ∨ vec = 32 ∨ vec = 0 := by decide) :
    C.Runs (lay a sp vec sym) code (fun t => Done (C.mem v) (C.mem t) (C.sp v + BitVec.ofNat 64 sp) a ∧ C.Kept v t) entry v :=
  p.runsUps K all hsp hs ⟨by have := a.more_le; simp only [lay, Call.size]; split <;> omega, by have := a.more_le; simp only [lay]; omega, by simp [lay, Lay.low], h, hv, Nat.zero_le _⟩ rfl
    (fun h => absurd h (Nat.lt_irrefl 0)) (fun h => absurd h (Nat.lt_irrefl 0)) (Nat.zero_le _) (by omega) (fun _ => rfl) fun s h1 h2 _ => r s h1 h2
/-- What the proofs of the loops need of the start state. -/
theorem Pre.sound' (p : Pre mem rd wr P a tabs fr low) : Sound (a.chunk mem) a.n (a.pos mem) (flat mem (world mem P a tabs arr).lo) := by
  have := p.sound; simpa [flat, world] using this
end Minlz.Simd
