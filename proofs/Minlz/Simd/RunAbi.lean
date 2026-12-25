import Minlz.Simd.Abi
import Minlz.Simd.Run
import Minlz.Simd.Count.Record
/-! What the loops are given that find out themselves whether there is room for the operations, and what they do, in Verified Garbage's terms. -/
namespace Minlz.Simd.Run
open Minlz.Asm
open VG (Mem Addr Region InRegions)
open Count.Record (nums nums_eq)

/-- The arguments of a loop, and what Go's record of the chunk says, which is at `c`. -/
structure Call where
  (dst lits st c tok ll offc esc raw : Addr)
  /-- The size of `dst`, the number of operations, and the first one to run. -/
  (dlen n k0 : Nat)
  /-- How many bytes may be read of each stream (the capacity of its slice), and the number of literals. -/
  cap : Lens
  (flat delta : Bool)
namespace Call
variable (a : Call) (mem : Mem)
/-- The chunk that is in memory. -/
def chunk : Chunk := chunkAt mem a.flat a.delta a.tok a.ll a.offc a.esc a.raw a.lits
/-- Where the operations begin: `st` has how long the output is, how many literals have been read, and the repeat offset. -/
def pos : Pos := start (a.chunk mem) a.k0 (mem.readW a.st 64).toNat (mem.readW (a.st + 8) 64).toNat (mem.readW (a.st + 16) 64).toNat
/-- What may be read. -/
def bufs : List (Addr × Nat) := [(a.tok, a.cap.tok), (a.ll, a.cap.ll), (a.offc, a.cap.sym), (a.esc, a.cap.esc), (a.raw, a.cap.raw), (a.lits, a.cap.lit)]
end Call

/-- What a loop is given, at its first instruction after Go's prologue. Its arguments are at `P`. It may read the streams, the literals, its tables
`tabs` and its arguments, may read and write `dst`, `st`, the record, its result and its own frame, `fr`, which is in the `low` bytes below `P`, and may touch
nothing else. Nothing is said of the room. -/
structure Pre (mem : Mem) (rd wr fr : List Region) (low : Nat) (P : Addr) (a : Call) (tabs : List (Addr × Nat)) : Prop where
  rd : rd = (a.bufs ++ tabs).map (fun b => ⟨b.1, b.2⟩) ++ [⟨P, 72⟩]
  wr : wr = [⟨a.dst, a.dlen⟩, ⟨a.st, 32⟩, ⟨a.c, 264⟩, ⟨P + 72, 8⟩] ++ fr
  a0 : mem.readW P 64 = a.dst
  a8 : mem.readW (P + 8) 64 = BitVec.ofNat 64 a.dlen
  a24 : mem.readW (P + 24) 64 = a.lits
  a32 : mem.readW (P + 32) 64 = BitVec.ofNat 64 a.cap.lit
  a48 : mem.readW (P + 48) 64 = a.c
  a56 : mem.readW (P + 56) 64 = BitVec.ofNat 64 a.k0
  a64 : mem.readW (P + 64) 64 = a.st
  k0 : a.k0 < 2 ^ 64
  /-- The slices of the record: where the streams are, how many tokens there are, and the capacities. -/
  base : nums mem a.c 0 = a.tok.toNat ∧ nums mem a.c 24 = a.ll.toNat ∧ nums mem a.c 48 = a.offc.toNat ∧ nums mem a.c 72 = a.esc.toNat ∧ nums mem a.c 96 = a.raw.toNat
  size : nums mem a.c 8 = a.n ∧ nums mem a.c 16 = a.cap.tok ∧ nums mem a.c 32 = a.cap.ll ∧ nums mem a.c 56 = a.cap.sym ∧ nums mem a.c 80 = a.cap.esc ∧ nums mem a.c 104 = a.cap.raw
  len : a.n ≤ a.cap.tok
  /-- If the record says that all streams are counted, the counts are right. -/
  counted : nums mem a.c 224 = 15 → Counted (a.chunk mem) a.n (nums mem a.c)
  /-- Literals that are differences are added to a byte before them. Go code has set the first byte of a block to 0, for the first ones. -/
  zero : a.delta = true → (mem.readW a.st 64).toNat = 0 → mem a.dst = 0
  /-- User addresses. -/
  dhi : a.dst.toNat + a.dlen < 2 ^ 48
  shi : a.st.toNat + 32 < 2 ^ 48
  chi : a.c.toNat + 264 < 2 ^ 48
  bhi : ∀ b ∈ a.bufs ++ tabs, b.1.toNat + b.2 < 2 ^ 48
  phi : P.toNat + 80 < 2 ^ 63
  plo : low ≤ P.toNat
  /-- What is written is apart from everything else. -/
  ds : Apart a.dst a.dlen a.st 32
  dc : Apart a.dst a.dlen a.c 264
  sc : Apart a.st 32 a.c 264
  bd : ∀ b ∈ a.bufs ++ tabs, Apart b.1 b.2 a.dst a.dlen
  bs : ∀ b ∈ a.bufs ++ tabs, Apart b.1 b.2 a.st 32
  bc : ∀ b ∈ a.bufs ++ tabs, Apart b.1 b.2 a.c 264
  dP : a.dst.toNat + a.dlen + low ≤ P.toNat ∨ P.toNat + 80 ≤ a.dst.toNat
  sP : a.st.toNat + 32 + low ≤ P.toNat ∨ P.toNat + 80 ≤ a.st.toNat
  cP : a.c.toNat + 264 + low ≤ P.toNat ∨ P.toNat + 80 ≤ a.c.toNat
  bP : ∀ b ∈ a.bufs ++ tabs, b.1.toNat + b.2 + low ≤ P.toNat ∨ P.toNat + 80 ≤ b.1.toNat

/-- What holds when it has run the operations from `k0` to `K`. -/
structure To (mem mem' : Mem) (fr : List Region) (P : Addr) (a : Call) (K : Nat) : Prop where
  result : mem'.readW (P + 72) 64 = BitVec.ofNat 64 K
  from_ : a.k0 ≤ K
  to : K ≤ a.n
  ran : Ran mem mem' a.dst a.st ((a.chunk mem).from a.k0) (K - a.k0) (a.pos mem)
  room : (go ((a.chunk mem).from a.k0) 0 (K - a.k0) (a.pos mem)).len ≤ a.dlen
  /-- If operations are left, the record has how much of the streams those before `K` read. -/
  cut : K < a.n → nums mem' a.c 232 = (upto (a.chunk mem) K).ll ∧ nums mem' a.c 240 = (upto (a.chunk mem) K).sym ∧ nums mem' a.c 248 = (upto (a.chunk mem) K).esc ∧
    nums mem' a.c 256 = (upto (a.chunk mem) K).bit
  /-- Nothing has changed but `dst`, `st`, those numbers, the result and the frame. -/
  frame : ∀ x : Addr, ¬ (⟨a.dst, a.dlen⟩ : Region).Contains x 1 → ¬ (⟨a.st, 32⟩ : Region).Contains x 1 → ¬ (⟨a.c + 232, 32⟩ : Region).Contains x 1 →
    ¬ (⟨P + 72, 8⟩ : Region).Contains x 1 → (∀ r ∈ fr, ¬ r.Contains x 1) → mem' x = mem x
/-- What holds when it returns: it ran some operations, or it ran none, returned -1, and nothing has changed but its frame. -/
def Done (mem mem' : Mem) (fr : List Region) (P : Addr) (a : Call) : Prop :=
  (∃ K, To mem mem' fr P a K) ∨ mem'.readW (P + 72) 64 = -1 ∧ ∀ x : Addr, ¬ (⟨P + 72, 8⟩ : Region).Contains x 1 → (∀ r ∈ fr, ¬ r.Contains x 1) → mem' x = mem x

variable {mem mem' : Mem} {rd wr fr : List Region} {low slots sp vec arr : Nat} {sym : Nat → Option String} {P : Addr} {a : Call} {tabs : List (Addr × Nat)}
@[reducible] def world (mem : Mem) (P : Addr) (a : Call) (tabs : List (Addr × Nat)) (arr : Nat := 0) : World :=
  { worldOf mem P a.dst a.dlen a.st (a.tok, a.cap.tok) a.bufs tabs (a.c, 264) with arr }
@[reducible] def lay (slots sp vec : Nat) (sym : Nat → Option String) (arr : Nat := 0) : Lay := { args := 72, ret := 72, sp, slots, arr, vec, sym, ptrs := true, shx := true }
def adrs (a : Call) : Adrs := ⟨a.tok.toNat, a.ll.toNat, a.offc.toNat, a.esc.toNat, a.raw.toNat, a.lits.toNat⟩
theorem chunk_eq : a.chunk mem = (adrs a).chunk a.flat a.delta (flat mem) := chunkAt_eq

theorem Pre.env (p : Pre mem rd wr fr low P a tabs) (arr : Nat := 0) : Env (world mem P a tabs arr) (flat mem) (adrs a) a.cap a.c.toNat a.n a.k0 := by
  have h : ∀ b ∈ a.bufs, ∀ x w, b.1.toNat ≤ x → x + w ≤ b.1.toNat + b.2 → (world mem P a tabs arr).ro x w := fun b hb x w h1 h2 => ⟨b, List.mem_append_left _ hb, h1, h2⟩
  have dhi := p.dhi; have shi := p.shi; have chi := p.chi; have phi := p.phi; have ds := p.ds; have dc := p.dc; have sc := p.sc; have k0 := p.k0
  have b1 := fun b hb => p.bhi b (List.mem_append_left _ hb)
  simp only [Apart] at ds dc sc
  have e : ∀ {k v : Nat}, k < 264 → nums mem a.c k = v → num (flat mem) a.c.toNat k = v := fun hk h => (nums_eq p.chi hk).symm.trans h
  obtain ⟨c0, c1, c2, c3, c4⟩ := p.base; obtain ⟨z0, z1, z2, z3, z4, z5⟩ := p.size
  have q : ∀ b ∈ a.bufs, b.1.toNat + b.2 < 2 ^ 48 := b1
  have q1 := q (a.tok, a.cap.tok) (by simp [Call.bufs]); have q2 := q (a.ll, a.cap.ll) (by simp [Call.bufs]); have q3 := q (a.offc, a.cap.sym) (by simp [Call.bufs])
  have q4 := q (a.esc, a.cap.esc) (by simp [Call.bufs]); have q5 := q (a.raw, a.cap.raw) (by simp [Call.bufs]); have q6 := q (a.lits, a.cap.lit) (by simp [Call.bufs])
  refine ⟨⟨dhi, shi, chi⟩, Nat.le_add_right .., rfl, ⟨rfl, rfl⟩, ds, dc, sc, ?_, h (a.tok, a.cap.tok) (by simp [Call.bufs]),
    h (a.ll, a.cap.ll) (by simp [Call.bufs]),
    h (a.offc, a.cap.sym) (by simp [Call.bufs]),
    h (a.esc, a.cap.esc) (by simp [Call.bufs]),
    h (a.raw, a.cap.raw) (by simp [Call.bufs]),
    h (a.lits, a.cap.lit) (by simp [Call.bufs]), ⟨q1, q2, q3, q4, q5, q6⟩, p.len, ⟨e (by decide) c0, e (by decide) c1, e (by decide) c2, e (by decide) c3, e (by decide) c4⟩,
    ⟨e (by decide) z0, e (by decide) z1, e (by decide) z2, e (by decide) z3, e (by decide) z4, e (by decide) z5⟩, ?_, fun _ _ _ => trivial⟩
  · rintro x w ⟨b, hb, h1, h2⟩ hw
    have a1 := p.bhi b hb; have a2 := p.bd b hb; have a3 := p.bs b hb; have a4 := p.bc b hb
    simp only [Apart] at a2 a3 a4; dsimp only; omega
  · have n1 := p.dhi
    refine ⟨flat_arg p.a0 (by bv_omega) rfl, ?_, flat_arg p.a24 (by bv_omega) rfl, flat_arg p.a32 (by bv_omega) (by rw [BitVec.toNat_ofNat]; dsimp only at q6; omega), flat_arg p.a48 (by bv_omega) rfl,
      flat_arg p.a56 (by bv_omega) (by rw [BitVec.toNat_ofNat]; omega), flat_arg p.a64 (by bv_omega) rfl⟩
    dsimp only; rw [Nat.add_sub_cancel_left]
    exact flat_arg p.a8 (by bv_omega) (by rw [BitVec.toNat_ofNat]; omega)

theorem Pre.fixed (p : Pre mem rd wr fr low P a tabs) (ok : (lay slots sp vec sym arr).Ok) (hl : (lay slots sp vec sym arr).low = low)
    (hf : 0 < slots → (⟨P - BitVec.ofNat 64 low, 8 * slots⟩ : Region) ∈ fr) : Fixed (world mem P a tabs arr) (lay slots sp vec sym arr) P.toNat rd wr := by
  have dhi := p.dhi; have shi := p.shi; have chi := p.chi; have phi := p.phi; have dP := p.dP; have sP := p.sP; have cP := p.cP; have plo := p.plo
  have e : BitVec.ofNat 64 (P.toNat + 72) = P + 72 := by bv_omega
  have hr := p.rd; have hw := p.wr
  have ht : (a.tok, a.cap.tok) ∈ a.bufs ++ tabs := by simp [Call.bufs]
  have t1 := p.bhi _ ht; have t2 := p.bP _ ht
  dsimp only at t1 t2
  refine ⟨ok, ⟨dhi, t1, shi⟩, by simp only [lay]; omega, by rw [hl]; exact plo, fun _ => ?_, ?_, ?_, fun _ => ?_, fun _ => ?_, fun h => ?_,
    by rw [hl]; simp only [lay]; omega, by rw [hl]; simp only [lay]; omega, fun _ => by rw [hl]; simp only [lay]; omega, ?_, fun _ => ⟨?_, chi, by rw [hl]; simp only [lay]; omega⟩, fun h => absurd h (by simp [lay]), rfl, fun h => absurd h (Nat.lt_irrefl 0), ⟨Nat.zero_le _, .inl (Nat.zero_le _)⟩⟩
  · rw [hr]; exact List.mem_append_left _ (List.mem_map.2 ⟨_, ht, by simp⟩)
  · rw [hr]; exact List.mem_append_right _ (by simp [lay])
  · rw [hw]; simp
  · rw [hw]; simp
  · rw [hw, show (lay slots sp vec sym arr).ret = 72 from rfl, e]; simp
  · rw [hl, show BitVec.ofNat 64 (P.toNat - low) = P - BitVec.ofNat 64 low by bv_omega, hw]; exact List.mem_append_right _ (hf h)
  · rintro x w ⟨b, hb, h1, h2⟩ hw
    have b1 := p.bhi b hb; have b2 := p.bP b hb
    refine ⟨⟨⟨b.1, b.2⟩, ?_, ?_⟩, by omega, by rw [hl]; simp only [lay]; omega⟩
    · rw [hr]; exact List.mem_append_left _ (List.mem_map.2 ⟨b, hb, rfl⟩)
    · simp only [Region.Contains]; bv_omega
  · rw [hw]; simp

theorem Pre.mrel (p : Pre mem rd wr fr low P a tabs) (hl : (lay slots sp vec sym arr).low = low) :
    MRel (world mem P a tabs arr) (lay slots sp vec sym arr) P.toNat mem (flat mem) (mem.read (P + 72) 8).toNat fun k => (mem.read (BitVec.ofNat 64 (P.toNat - low + 8 * k)) 8).toNat := by
  have phi := p.phi
  refine ⟨fun x _ _ _ => by simp [flat], fun g hg => ?_, ?_, fun k hk => by rw [hl], fun _ h => absurd h (Nat.not_lt_zero _)⟩
  · cases g
    case p k => rfl
    all_goals exact absurd hg.2.2 (by simp [lay])
  · rw [show BitVec.ofNat 64 (P.toNat + (lay slots sp vec sym arr).ret) = P + 72 by simp only [lay]; bv_omega]

theorem st_eq (h : a.st.toNat + 32 < 2 ^ 48) : from_ (world mem P a tabs arr) (a.chunk mem) a.k0 (flat mem) = a.pos mem := by
  have e0 := flat_arg (mem := mem) (A := a.st) rfl (n := a.st.toNat) (by simp) rfl
  have e1 := flat_arg (mem := mem) (A := a.st + 8) rfl (n := a.st.toNat + 8) (by bv_omega) rfl
  have e2 := flat_arg (mem := mem) (A := a.st + 16) rfl (n := a.st.toNat + 16) (by bv_omega) rfl
  simp only [from_, Call.pos, e0, e1, e2]

theorem Pre.done (p : Pre mem rd wr fr low P a tabs) (hl : (lay slots sp vec sym arr).low = low) (hs : 8 * slots ≤ low)
    (hf : 0 < slots → (⟨P - BitVec.ofNat 64 low, 8 * slots⟩ : Region) ∈ fr) {t : St} {sl : Nat → Nat}
    (q : Final (world mem P a tabs arr) (a.chunk mem) a.c.toNat a.n a.k0 (flat mem) t.m t.rt) (h : MRel (world mem P a tabs arr) (lay slots sp vec sym arr) P.toNat mem' t.m t.rt sl) : Done mem mem' fr P a := by
  have dhi := p.dhi; have shi := p.shi; have chi := p.chi; have phi := p.phi; have dP := p.dP; have sP := p.sP; have cP := p.cP; have ds := p.ds; have dc := p.dc; have sc := p.sc; have cap := p.len; have plo := p.plo
  have t1 := p.bhi (a.tok, a.cap.tok) (by simp [Call.bufs])
  simp only [Apart] at ds dc sc
  have b : ∀ x : Addr, ¬ (P.toNat + 72 ≤ x.toNat ∧ x.toNat < P.toNat + 80) → ¬ (P.toNat - low ≤ x.toNat ∧ x.toNat < P.toNat - low + 8 * slots) → t.m x.toNat = mem' x := fun x hx hy =>
    h.bytes x hx (by rw [hl]; exact hy)
  have fs : ∀ x : Addr, (∀ r ∈ fr, ¬ r.Contains x 1) → ¬ (P.toNat - low ≤ x.toNat ∧ x.toNat < P.toNat - low + 8 * slots) := fun x hx => by
    by_cases c : 0 < slots
    · have := hx _ (hf c); simp only [Region.Contains] at this; bv_omega
    · omega
  have rt : (mem'.readW (P + 72) 64).toNat = t.rt := by
    rw [← h.rt, Mem.readW, BitVec.setWidth_eq]; congr 2
  rcases q with ⟨k, e⟩ | ⟨k1, k2, k3, m1, cu, k4, f⟩
  · refine .inr ⟨BitVec.eq_of_toNat_eq (rt.trans (k.trans rfl)), fun x hx hy => ?_⟩
    simp only [Region.Contains] at hx
    rw [← b x (by bv_omega) (fs x hy), e]; simp [flat]
  · rw [st_eq shi] at k3 f
    refine .inl ⟨t.rt, BitVec.eq_of_toNat_eq (rt.trans (by rw [BitVec.toNat_ofNat]; dsimp only at t1; omega)), k1, k2, ?_, by dsimp only at k3; omega, fun hk => ?_, fun x h1 h2 h3 h4 h5 => ?_⟩
    · refine f.ran rfl rfl dhi shi (by dsimp only at k3; omega) fun x hx => ⟨?_, b x (by omega) (by omega)⟩
      rw [cu _ (by omega)]; simp [flat]
    · have n' : ∀ k, 232 ≤ k → k ≤ 256 → nums mem' a.c k = num m1 a.c.toNat k := fun k _ _ => by
        rw [nums, Mem.readW, BitVec.setWidth_eq]
        refine (read_le t.m _ _ _ (a.c.toNat + k) fun j hj => ?_).trans (le_congr fun j hj => f.kept _ (by dsimp only; omega) (by dsimp only; omega))
        rw [← b _ (by bv_omega) (by bv_omega)]; congr 1; bv_omega
      rw [n' _ (by decide) (by decide), n' _ (by decide) (by decide), n' _ (by decide) (by decide), n' _ (by decide) (by decide)]
      exact k4 hk
    · simp only [Region.Contains] at h1 h2 h3 h4
      rw [← b x (by bv_omega) (fs x h5), f.kept _ (by dsimp only; bv_omega) (by dsimp only; bv_omega), cu _ (by bv_omega)]; simp [flat]

theorem Pre.counted' (p : Pre mem rd wr fr low P a tabs) (h : num (flat mem) a.c.toNat 224 = 15) : Counted ((adrs a).chunk a.flat a.delta (flat mem)) a.n (num (flat mem) a.c.toNat) := by
  have e : ∀ k, k < 264 → nums mem a.c k = num (flat mem) a.c.toNat k := fun k hk => nums_eq p.chi hk
  have := p.counted ((e _ (by decide)).trans h)
  rw [chunk_eq] at this
  obtain ⟨h0, h1, h2, h3, h4, h5, h6, h7, h8⟩ := this
  simp only [e 160 (by decide), e 168 (by decide), e 176 (by decide), e 184 (by decide), e 192 (by decide), e 200 (by decide), e 208 (by decide), e 216 (by decide)] at *
  exact ⟨h0, h1, h2, h3, h4, h5, h6, h7, h8⟩
theorem Pre.zero' (p : Pre mem rd wr fr low P a tabs) (h : a.delta = true) (h' : le (flat mem) (world mem P a tabs).tlo 8 = 0) : flat mem (world mem P a tabs).lo = 0 := by
  have := p.zero h ((flat_arg (mem := mem) (A := a.st) rfl (n := a.st.toNat) (by simp) rfl).symm.trans h')
  simpa [flat] using this

/-- A loop that does this on the proof's machine does what `Done` says on the CPU. -/
theorem Pre.runs {C : Cpu} (K : C.Link) {v : C.State} {L : Lay} (hL : L = lay slots sp vec sym arr) (p : Pre (C.mem v) (C.rd v) (C.wr v) (L.frame (C.sp v)) L.low (C.sp v + BitVec.ofNat 64 L.sp) a tabs)
    {Lab : Type} {code : Lab → List (Ln Lab)} {entry : Lab} (all : K.Whole L code) (hsp : (C.sp v).toNat + L.sp < 2 ^ 64)
    (hs : ∀ k n, sym k = some n → (tabs[k]?).map (·.1) = some (C.syms v n))
    (r : ∀ s : St, s.m = flat (C.mem v) → Asm.Run code (world (C.mem v) (C.sp v + BitVec.ofNat 64 L.sp) a tabs arr)
      (fun t => Final (world (C.mem v) (C.sp v + BitVec.ofNat 64 L.sp) a tabs arr) ((adrs a).chunk a.flat a.delta (flat (C.mem v))) a.c.toNat a.n a.k0 (flat (C.mem v)) t.m t.rt) (code entry) s)
    (ok : L.Ok) (n : slots ≤ arr + 13) :
    C.Runs L code (fun t => Done (C.mem v) (C.mem t) (L.frame (C.sp v)) (C.sp v + BitVec.ofNat 64 L.sp) a ∧ C.Kept v t) entry v := by
  subst hL
  have fr := fun h => Asm.Lay.in_frame (L := lay slots sp vec sym arr) (sp := C.sp v) rfl (Nat.zero_le _) h
  exact K.mono (fun _ ⟨⟨_, _, q, g⟩, e⟩ => ⟨p.done rfl ok.slots fr (chunk_eq ▸ q.1) g, e⟩)
    (K.run all n rfl hsp (p.fixed ok rfl fr) (p.mrel rfl) (fun k n e => by
      obtain ⟨b, h1, h2⟩ := Option.map_eq_some_iff.mp (hs k n e); simp [h1, h2]) fun s h _ => r s h)
end Minlz.Simd.Run
