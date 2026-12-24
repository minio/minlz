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
`tabs` and its arguments, may read and write `dst`, `st`, the record and its result, and may touch nothing else. Nothing is said of the room. -/
structure Pre (mem : Mem) (rd wr : List Region) (P : Addr) (a : Call) (tabs : List (Addr × Nat)) : Prop where
  rd : rd = (a.bufs ++ tabs).map (fun b => ⟨b.1, b.2⟩) ++ [⟨P, 72⟩]
  wr : wr = [⟨a.dst, a.dlen⟩, ⟨a.st, 32⟩, ⟨a.c, 264⟩, ⟨P + 72, 8⟩]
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
  /-- What is written is apart from everything else. -/
  ds : Apart a.dst a.dlen a.st 32
  dc : Apart a.dst a.dlen a.c 264
  sc : Apart a.st 32 a.c 264
  bd : ∀ b ∈ a.bufs ++ tabs, Apart b.1 b.2 a.dst a.dlen
  bs : ∀ b ∈ a.bufs ++ tabs, Apart b.1 b.2 a.st 32
  bc : ∀ b ∈ a.bufs ++ tabs, Apart b.1 b.2 a.c 264
  dP : Apart a.dst a.dlen P 80
  sP : Apart a.st 32 P 80
  cP : Apart a.c 264 P 80
  bP : ∀ b ∈ a.bufs ++ tabs, Apart b.1 b.2 P 80

/-- What holds when it has run the operations from `k0` to `K`. -/
structure To (mem mem' : Mem) (P : Addr) (a : Call) (K : Nat) : Prop where
  result : mem'.readW (P + 72) 64 = BitVec.ofNat 64 K
  from_ : a.k0 ≤ K
  to : K ≤ a.n
  ran : Ran mem mem' a.dst a.st ((a.chunk mem).from a.k0) (K - a.k0) (a.pos mem)
  room : (go ((a.chunk mem).from a.k0) 0 (K - a.k0) (a.pos mem)).len ≤ a.dlen
  /-- If operations are left, the record has how much of the streams those before `K` read. -/
  cut : K < a.n → nums mem' a.c 232 = (upto (a.chunk mem) K).ll ∧ nums mem' a.c 240 = (upto (a.chunk mem) K).sym ∧ nums mem' a.c 248 = (upto (a.chunk mem) K).esc ∧
    nums mem' a.c 256 = (upto (a.chunk mem) K).bit
  /-- Nothing has changed but `dst`, `st`, those numbers and the result. -/
  frame : ∀ x : Addr, ¬ (⟨a.dst, a.dlen⟩ : Region).Contains x 1 → ¬ (⟨a.st, 32⟩ : Region).Contains x 1 → ¬ (⟨a.c + 232, 32⟩ : Region).Contains x 1 →
    ¬ (⟨P + 72, 8⟩ : Region).Contains x 1 → mem' x = mem x
/-- What holds when it returns: it ran some operations, or it ran none, returned -1, and nothing has changed. -/
def Done (mem mem' : Mem) (P : Addr) (a : Call) : Prop :=
  (∃ K, To mem mem' P a K) ∨ mem'.readW (P + 72) 64 = -1 ∧ ∀ x : Addr, ¬ (⟨P + 72, 8⟩ : Region).Contains x 1 → mem' x = mem x

variable {mem mem' : Mem} {rd wr : List Region} {P : Addr} {a : Call} {tabs : List (Addr × Nat)}
@[reducible] def world (mem : Mem) (P : Addr) (a : Call) (tabs : List (Addr × Nat)) : World := worldOf mem P a.dst a.dlen a.st (a.tok, a.cap.tok) a.bufs tabs (a.c, 264)
def lay (sp vec : Nat) (sym : Nat → Option String) : Lay := { args := 72, ret := 72, sp, slots := 0, vec, sym, ptrs := true, shx := true }
def adrs (a : Call) : Adrs := ⟨a.tok.toNat, a.ll.toNat, a.offc.toNat, a.esc.toNat, a.raw.toNat, a.lits.toNat⟩
theorem chunk_eq : a.chunk mem = (adrs a).chunk a.flat a.delta (flat mem) := chunkAt_eq

theorem Pre.env (p : Pre mem rd wr P a tabs) : Env (world mem P a tabs) (flat mem) (adrs a) a.cap a.c.toNat a.n a.k0 := by
  have h : ∀ b ∈ a.bufs, ∀ x w, b.1.toNat ≤ x → x + w ≤ b.1.toNat + b.2 → (world mem P a tabs).ro x w := fun b hb x w h1 h2 => ⟨b, List.mem_append_left _ hb, h1, h2⟩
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
    ⟨e (by decide) z0, e (by decide) z1, e (by decide) z2, e (by decide) z3, e (by decide) z4, e (by decide) z5⟩, ?_⟩
  · rintro x w ⟨b, hb, h1, h2⟩ hw
    have a1 := p.bhi b hb; have a2 := p.bd b hb; have a3 := p.bs b hb; have a4 := p.bc b hb
    simp only [Apart] at a2 a3 a4; dsimp only; omega
  · have n1 := p.dhi
    refine ⟨flat_arg p.a0 (by bv_omega) rfl, ?_, flat_arg p.a24 (by bv_omega) rfl, flat_arg p.a32 (by bv_omega) (by rw [BitVec.toNat_ofNat]; dsimp only at q6; omega), flat_arg p.a48 (by bv_omega) rfl,
      flat_arg p.a56 (by bv_omega) (by rw [BitVec.toNat_ofNat]; omega), flat_arg p.a64 (by bv_omega) rfl⟩
    dsimp only; rw [Nat.add_sub_cancel_left]
    exact flat_arg p.a8 (by bv_omega) (by rw [BitVec.toNat_ofNat]; omega)

theorem Pre.fixed (p : Pre mem rd wr P a tabs) {sp vec : Nat} {sym : Nat → Option String} (h : 8 ≤ sp ∧ sp ≤ 4096 ∧ sp % 8 = 0) (hv : vec = 16 ∨ vec = 32) :
    Fixed (world mem P a tabs) (lay sp vec sym) P.toNat rd wr := by
  have dhi := p.dhi; have shi := p.shi; have chi := p.chi; have phi := p.phi; have dP := p.dP; have sP := p.sP; have cP := p.cP
  simp only [Apart] at dP sP cP
  have e : BitVec.ofNat 64 (P.toNat + 72) = P + 72 := by bv_omega
  have hr := p.rd; have hw := p.wr
  have ht : (a.tok, a.cap.tok) ∈ a.bufs ++ tabs := by simp [Call.bufs]
  have t1 := p.bhi _ ht; have t2 := p.bP _ ht
  simp only [Apart] at t2
  have lo : (lay sp vec sym).low = 0 := by simp [lay, Lay.low]
  refine ⟨⟨by simp only [lay]; omega, by simp [lay], by simp [lay, Lay.low], h, hv⟩, ⟨dhi, t1, shi⟩, by simp only [lay]; omega, by simp [lay, Lay.low], ?_, ?_, ?_, fun _ => ?_, fun _ => ?_, by simp [lay],
    by rw [lo]; simp only [lay]; omega, by rw [lo]; simp only [lay]; omega, fun _ => by rw [lo]; simp only [lay]; omega, ?_, fun _ => ⟨?_, chi, by rw [lo]; simp only [lay]; omega⟩, fun h => absurd h (by simp [lay])⟩
  · rw [hr]; exact List.mem_append_left _ (List.mem_map.2 ⟨_, ht, by simp⟩)
  · rw [hr]; exact List.mem_append_right _ (by simp [lay])
  · rw [hw]; simp
  · rw [hw]; simp
  · rw [hw, show (lay sp vec sym).ret = 72 from rfl, e]; simp
  · rintro x w ⟨b, hb, h1, h2⟩ hw
    have b1 := p.bhi b hb; have b2 := p.bP b hb
    simp only [Apart] at b2
    refine ⟨⟨⟨b.1, b.2⟩, ?_, ?_⟩, by omega, by rw [lo]; simp only [lay]; omega⟩
    · rw [hr]; exact List.mem_append_left _ (List.mem_map.2 ⟨b, hb, rfl⟩)
    · simp only [Region.Contains]; bv_omega
  · rw [hw]; simp

theorem Pre.mrel (p : Pre mem rd wr P a tabs) (sp vec : Nat) (sym : Nat → Option String) :
    MRel (world mem P a tabs) (lay sp vec sym) P.toNat mem (flat mem) (mem.read (P + 72) 8).toNat fun _ => 0 := by
  have phi := p.phi
  refine ⟨fun x _ _ => by simp [flat], fun g hg => ?_, ?_, fun k hk => by simp [lay] at hk⟩
  · cases g
    case p k => rfl
    all_goals exact absurd hg.2.2 (by simp [lay])
  · rw [show BitVec.ofNat 64 (P.toNat + (lay sp vec sym).ret) = P + 72 by simp only [lay]; bv_omega]

theorem st_eq (h : a.st.toNat + 32 < 2 ^ 48) : from_ (world mem P a tabs) (a.chunk mem) a.k0 (flat mem) = a.pos mem := by
  have e0 := flat_arg (mem := mem) (A := a.st) rfl (n := a.st.toNat) (by simp) rfl
  have e1 := flat_arg (mem := mem) (A := a.st + 8) rfl (n := a.st.toNat + 8) (by bv_omega) rfl
  have e2 := flat_arg (mem := mem) (A := a.st + 16) rfl (n := a.st.toNat + 16) (by bv_omega) rfl
  simp only [from_, Call.pos, e0, e1, e2]

theorem Pre.done (p : Pre mem rd wr P a tabs) {sp vec : Nat} {sym : Nat → Option String} {t : St} {sl : Nat → Nat}
    (q : Final (world mem P a tabs) (a.chunk mem) a.c.toNat a.n a.k0 (flat mem) t.m t.rt) (h : MRel (world mem P a tabs) (lay sp vec sym) P.toNat mem' t.m t.rt sl) : Done mem mem' P a := by
  have dhi := p.dhi; have shi := p.shi; have chi := p.chi; have phi := p.phi; have dP := p.dP; have sP := p.sP; have cP := p.cP; have ds := p.ds; have dc := p.dc; have sc := p.sc; have cap := p.len
  have t1 := p.bhi (a.tok, a.cap.tok) (by simp [Call.bufs])
  simp only [Apart] at dP sP cP ds dc sc
  have b : ∀ x : Addr, ¬ (P.toNat + 72 ≤ x.toNat ∧ x.toNat < P.toNat + 80) → t.m x.toNat = mem' x := fun x hx =>
    h.bytes x (by simp only [lay]; omega) (by simp only [lay]; omega)
  have rt : (mem'.readW (P + 72) 64).toNat = t.rt := by
    rw [← h.rt, Mem.readW, BitVec.setWidth_eq]; congr 2
  rcases q with ⟨k, e⟩ | ⟨k1, k2, k3, m1, cu, k4, f⟩
  · refine .inr ⟨BitVec.eq_of_toNat_eq (rt.trans (k.trans rfl)), fun x hx => ?_⟩
    simp only [Region.Contains] at hx
    rw [← b x (by bv_omega), e]; simp [flat]
  · rw [st_eq shi] at k3 f
    refine .inl ⟨t.rt, BitVec.eq_of_toNat_eq (rt.trans (by rw [BitVec.toNat_ofNat]; dsimp only at t1; omega)), k1, k2, ?_, by dsimp only at k3; omega, fun hk => ?_, fun x h1 h2 h3 h4 => ?_⟩
    · refine f.ran rfl rfl dhi shi (by dsimp only at k3; omega) fun x hx => ⟨?_, b x (by omega)⟩
      rw [cu _ (by omega)]; simp [flat]
    · have n' : ∀ k, 232 ≤ k → k ≤ 256 → nums mem' a.c k = num m1 a.c.toNat k := fun k _ _ => by
        rw [nums, Mem.readW, BitVec.setWidth_eq]
        refine (read_le t.m _ _ _ (a.c.toNat + k) fun j hj => ?_).trans (le_congr fun j hj => f.kept _ (by dsimp only; omega) (by dsimp only; omega))
        rw [← b _ (by bv_omega)]; congr 1; bv_omega
      rw [n' _ (by decide) (by decide), n' _ (by decide) (by decide), n' _ (by decide) (by decide), n' _ (by decide) (by decide)]
      exact k4 hk
    · simp only [Region.Contains] at h1 h2 h3 h4
      rw [← b x (by bv_omega), f.kept _ (by dsimp only; bv_omega) (by dsimp only; bv_omega), cu _ (by bv_omega)]; simp [flat]

theorem Pre.counted' (p : Pre mem rd wr P a tabs) (h : num (flat mem) a.c.toNat 224 = 15) : Counted ((adrs a).chunk a.flat a.delta (flat mem)) a.n (num (flat mem) a.c.toNat) := by
  have e : ∀ k, k < 264 → nums mem a.c k = num (flat mem) a.c.toNat k := fun k hk => nums_eq p.chi hk
  have := p.counted ((e _ (by decide)).trans h)
  rw [chunk_eq] at this
  obtain ⟨h0, h1, h2, h3, h4, h5, h6, h7, h8⟩ := this
  simp only [e 160 (by decide), e 168 (by decide), e 176 (by decide), e 184 (by decide), e 192 (by decide), e 200 (by decide), e 208 (by decide), e 216 (by decide)] at *
  exact ⟨h0, h1, h2, h3, h4, h5, h6, h7, h8⟩
theorem Pre.zero' (p : Pre mem rd wr P a tabs) (h : a.delta = true) (h' : le (flat mem) (world mem P a tabs).tlo 8 = 0) : flat mem (world mem P a tabs).lo = 0 := by
  have := p.zero h ((flat_arg (mem := mem) (A := a.st) rfl (n := a.st.toNat) (by simp) rfl).symm.trans h')
  simpa [flat] using this

/-- A loop that does this on the proof's machine does what `Done` says on the CPU. -/
theorem Pre.runs {C : Cpu} (K : C.Link) {v : C.State} {sp vec : Nat} {sym : Nat → Option String} (p : Pre (C.mem v) (C.rd v) (C.wr v) (C.sp v + BitVec.ofNat 64 sp) a tabs)
    {Lab : Type} {code : Lab → List (Ln Lab)} {entry : Lab} (all : K.Whole (lay sp vec sym) code) (hsp : (C.sp v).toNat + sp < 2 ^ 64)
    (hs : ∀ k n, sym k = some n → (tabs[k]?).map (·.1) = some (C.syms v n))
    (r : ∀ s : St, s.m = flat (C.mem v) → Asm.Run code (world (C.mem v) (C.sp v + BitVec.ofNat 64 sp) a tabs)
      (fun t => Final (world (C.mem v) (C.sp v + BitVec.ofNat 64 sp) a tabs) ((adrs a).chunk a.flat a.delta (flat (C.mem v))) a.c.toNat a.n a.k0 (flat (C.mem v)) t.m t.rt) (code entry) s)
    (h : 8 ≤ sp ∧ sp ≤ 4096 ∧ sp % 8 = 0 := by decide) (hv : vec = 16 ∨ vec = 32 := by decide) :
    C.Runs (lay sp vec sym) code (fun t => Done (C.mem v) (C.mem t) (C.sp v + BitVec.ofNat 64 sp) a ∧ C.Kept v t) entry v :=
  K.mono (fun _ ⟨⟨_, _, q, g⟩, e⟩ => ⟨p.done (chunk_eq ▸ q.1) g, e⟩)
    (K.run (sl := fun _ => 0) all (Nat.zero_le _) rfl hsp (p.fixed h hv) (p.mrel sp vec sym) (fun k n e => by
      obtain ⟨b, h1, h2⟩ := Option.map_eq_some_iff.mp (hs k n e); simp [h1, h2]) fun s h _ => r s h)
end Minlz.Simd.Run
