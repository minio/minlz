import Minlz.Simd.Encode.Whole
import Minlz.Simd.Encode.Like
import Minlz.Cpu
/-! What an encoder of SIMD blocks is given, and what it does, in Verified Garbage's terms: `Pre` and `Done`; and that all of them are
right on a CPU, `Encoders`. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Answer)
open VG (Mem Addr Region InRegions)
set_option maxHeartbeats 2000000

/-- The arguments of a call. -/
structure Args where
  (st src tab : Addr)
  slen : Nat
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
/-- How far the streams are filled, and that what they say of offsets and positions is possible. Each operation adds at most one value to a
stream, two to the escapes, and 20 raw bits. -/
structure Fit (src : List Byte) (s : Streams) : Prop where
  tok : s.nTok ≤ 32768
  ll : s.nLL ≤ s.nTok
  sym : s.nSym ≤ s.nTok
  esc : s.nEsc ≤ 2 * s.nTok
  raw : 8 * s.nRaw + s.nacc ≤ 20 * s.nTok + 32
  lits : s.nLits ≤ s.pos
  pos : s.pos ≤ src.length
  bits : s.nacc < 32 ∧ s.acc < 2 ^ s.nacc
  rep : 0 < s.rep ∧ s.rep ≤ max s.pos 1
/-- All entries of a table, of `w` bytes each, are positions before `b`. -/
def Before (mem : Mem) (tab : Addr) (w tlen b : Nat) : Prop := ∀ i, w * i + w ≤ tlen → (mem.read (tab + BitVec.ofNat 64 (w * i)) w).toNat < b
/-- `n` bytes from `a` and `m` bytes from `b` have none in common. -/
def Apart (a : Addr) (n : Nat) (b : Addr) (m : Nat) : Prop := a.toNat + n ≤ b.toNat ∨ b.toNat + m ≤ a.toNat

/-- What an encoder, such as `encodeBlockSIMDAsm(s *simdStreams, src []byte, tab *[128 << 10]byte) int`, is given at its first instruction
after Go's prologue. Its arguments take `ret` bytes from `P`, and the result is behind them. It may read `src` and its arguments, may read and
write the struct, the table, as many bytes of `lits` as `src` has, its result and its own frame, `fr`, which is in the `low` bytes below `P`, and
may touch nothing else. -/
structure Pre (mem : Mem) (rd wr fr : List Region) (low : Nat) (P : Addr) (ret w tlen : Nat) (a : Args) : Prop where
  rd : rd = [⟨a.src, a.slen⟩, ⟨P, ret⟩]
  wr : wr = ⟨a.st, 295056⟩ :: ⟨a.tab, tlen⟩ :: ⟨mem.readW (a.st + 80) 64, a.slen⟩ :: ⟨P + BitVec.ofNat 64 ret, 8⟩ :: fr
  a0 : mem.readW P 64 = a.st
  a8 : mem.readW (P + 8) 64 = a.src
  a16 : mem.readW (P + 16) 64 = BitVec.ofNat 64 a.slen
  a32 : mem.readW (P + 32) 64 = a.tab
  len : 16 ≤ a.slen ∧ a.slen ≤ 8388608
  fit : Fit (bytes mem a.src a.slen) (streams mem a.st)
  /-- Go code has emptied a full chunk. -/
  lt : (streams mem a.st).nTok < 32768
  /-- `overlap` is a bool. -/
  ov : (mem (a.st + 104)).toNat ≤ 1
  /-- `asmSite` is 1 only behind a match. The highest level, which has two arguments more, does not read it. -/
  site : ret = 40 → mem.readW (a.st + 295024) 64 = 1 → 2 ≤ (streams mem a.st).pos
  tab : Before mem a.tab w tlen (max (streams mem a.st).pos 1)
  /-- User addresses. -/
  dhi : a.st.toNat + 295056 < 2 ^ 48
  shi : a.src.toNat + a.slen < 2 ^ 48
  thi : a.tab.toNat + tlen < 2 ^ 48
  lhi : (mem.readW (a.st + 80) 64).toNat + a.slen < 2 ^ 48
  phi : P.toNat + 80 < 2 ^ 63
  plo : low ≤ P.toNat
  /-- The struct, `src`, the table, `lits`, and the stack from the frame to the result, are apart. -/
  ds : Apart a.st 295056 a.src a.slen
  dt : Apart a.st 295056 a.tab tlen
  dl : Apart a.st 295056 (mem.readW (a.st + 80) 64) a.slen
  st : Apart a.src a.slen a.tab tlen
  sl : Apart a.src a.slen (mem.readW (a.st + 80) 64) a.slen
  tl : Apart a.tab tlen (mem.readW (a.st + 80) 64) a.slen
  dP : a.st.toNat + 295056 + low ≤ P.toNat ∨ P.toNat + 80 ≤ a.st.toNat
  sP : a.src.toNat + a.slen + low ≤ P.toNat ∨ P.toNat + 80 ≤ a.src.toNat
  tP : a.tab.toNat + tlen + low ≤ P.toNat ∨ P.toNat + 80 ≤ a.tab.toNat
  lP : (mem.readW (a.st + 80) 64).toNat + a.slen + low ≤ P.toNat ∨ P.toNat + 80 ≤ (mem.readW (a.st + 80) 64).toNat

/-- Where the next call begins, once Go code has added the operation that a call left to it. -/
def from' (A : Answer) (z : Streams) : Nat := if 2 ≤ A.code then A.base + A.len else z.pos
/-- What holds when it returns. -/
structure Done (mem mem' : Mem) (wr : List Region) (P : Addr) (ret w tlen : Nat) (a : Args) : Prop where
  right : Simd.Call.Right (bytes mem a.src a.slen) (streams mem a.st) (streams mem' a.st) (answer mem' P a.st ret)
  -- What the next call needs:
  fit : Fit (bytes mem a.src a.slen) (streams mem' a.st)
  ov : (mem' (a.st + 104)).toNat ≤ 1
  site : (answer mem' P a.st ret).site = 1 → 2 ≤ from' (answer mem' P a.st ret) (streams mem' a.st)
  tab : (answer mem' P a.st ret).code ≠ 0 → Before mem' a.tab w tlen (max (from' (answer mem' P a.st ret) (streams mem' a.st)) 1)
  ptr : mem'.readW (a.st + 80) 64 = mem.readW (a.st + 80) 64
  /-- Nothing has changed but what it may write. -/
  frame : ∀ x : Addr, ¬ InRegions wr x 1 → mem' x = mem x

/-- The world of the proof's machine. -/
def world (mem : Mem) (P : Addr) (tlen : Nat) (a : Args) : World :=
  { lo := a.st.toNat, hi := a.st.toNat + 295056, slo := a.src.toNat, shi := a.src.toNat + a.slen, tlo := a.tab.toNat, thi := a.tab.toNat + tlen,
    xlo := (mem.readW (a.st + 80) 64).toNat, xhi := (mem.readW (a.st + 80) 64).toNat + a.slen, args := fun k => le (flat mem) (P.toNat + 8 * k) 8 }

section
variable {mem mem' : Mem} {rd wr fr : List Region} {low ret w tlen sp slots base : Nat} {P : Addr} {a : Args}
@[reducible] def lay (ret sp slots base : Nat) : Lay := { args := ret, ret := ret, sp := sp, slots := slots, base := base, ptrs := true }

theorem Pre.fixed (p : Pre mem rd wr fr low P ret w tlen a) (hr : ret = 40 ∨ ret = 56) (ok : (lay ret sp slots base).Ok) (hl : (lay ret sp slots base).low = low)
    (hf : 0 < slots → ⟨P - BitVec.ofNat 64 low, 8 * slots⟩ ∈ fr) : Fixed (world mem P tlen a) (lay ret sp slots base) P.toNat rd wr := by
  have dhi := p.dhi; have shi := p.shi; have thi := p.thi; have lhi := p.lhi; have phi := p.phi; have plo := p.plo
  have h1 := p.dP; have h2 := p.sP; have h3 := p.tP; have h4 := p.lP
  have hr1 := p.rd; have hw := p.wr
  refine ⟨ok, ⟨dhi, shi, thi⟩, by show P.toNat + ret + 8 < _; omega, by rw [hl]; exact plo, fun _ => by rw [hr1]; simp [world], by rw [hr1]; simp, by rw [hw]; simp [world], fun _ => by rw [hw]; simp [world], fun _ => ?_, fun h => ?_,
    by rw [hl]; simp only [world]; omega, by rw [hl]; simp only [world]; omega, fun _ => by rw [hl]; simp only [world]; omega, fun _ _ h => h.elim, fun h => ⟨by rw [hw]; simp [world], lhi, by rw [hl]; simp only [world]; omega⟩, fun h => absurd h (by simp [lay]), rfl⟩
  · rw [hw, show (lay ret sp slots base).ret = ret from rfl, BitVec.ofNat_add]; simp
  · rw [hl, show BitVec.ofNat 64 (P.toNat - low) = P - BitVec.ofNat 64 low by bv_omega, hw]; simp [hf h]
theorem Pre.mrel (p : Pre mem rd wr fr low P ret w tlen a) (hl : (lay ret sp slots base).low = low) :
    MRel (world mem P tlen a) (lay ret sp slots base) P.toNat mem (flat mem) ((mem.read (BitVec.ofNat 64 (P.toNat + ret)) 8).toNat)
      fun k => (mem.read (BitVec.ofNat 64 (P.toNat - low + 8 * k)) 8).toNat := by
  refine ⟨fun x _ _ => by simp [flat], fun g hg => ?_, rfl, fun k hk => by rw [hl]⟩
  cases g
  case p k => rfl
  all_goals exact absurd hg.2.2 (by simp)

theorem Pre.env (p : Pre mem rd wr fr low P ret w tlen a) {N : Nat} (ht : tlen = w * N) :
    Env (world mem P tlen a) (bytes mem a.src a.slen) (fun i => flat mem (a.st.toNat + i)) w N := by
  have dhi := p.dhi; have shi := p.shi; have thi := p.thi; have lhi := p.lhi; have phi := p.phi; have len := p.len
  have h1 := p.ds; have h2 := p.dt; have h3 := p.dl; have h4 := p.st; have h5 := p.sl; have h6 := p.tl
  simp only [Apart] at h1 h2 h3 h4 h5 h6
  refine ⟨by simp [world, bytes_length], rfl, by simp [world, bytes_length], by simp [world, ht], by rw [bytes_length]; exact len.1, by rw [bytes_length]; exact len.2, ?_, h1, by simp only [world]; omega, h2,
    h5, h4, by simp only [world]; omega, ⟨dhi, shi, thi, lhi⟩, ⟨flat_arg p.a0 (by simp) rfl, flat_arg p.a8 (by bv_omega) rfl, ?_, flat_arg p.a32 (by bv_omega) rfl⟩⟩
  · refine (Asm.le_congr (m' := flat mem) (y := a.st.toNat + 80) fun j hj => by simp only [Nat.add_assoc]).trans ?_
    exact flat_arg rfl (by bv_omega) rfl
  · rw [bytes_length]; exact flat_arg p.a16 (by bv_omega) (by rw [BitVec.toNat_ofNat]; omega)

theorem Pre.given (p : Pre mem rd wr fr low P ret w tlen a) {l : L} (hl : l ≠ .better → ret = 40) {N : Nat} (ht : tlen = w * N) :
    Given l (world mem P tlen a) (bytes mem a.src a.slen) (fun i => flat mem (a.st.toNat + i)) w N (flat mem) (max (streams mem a.st).pos 1) (streams mem a.st) := by
  have dhi := p.dhi; have shi := p.shi; have thi := p.thi; have lhi := p.lhi
  have ⟨f1, f2, f3, f4, f5, f6, f7, f8, f9⟩ := p.fit
  have g : ∀ k, k + 8 ≤ 295056 → le (flat mem) (a.st.toNat + k) 8 = (mem.readW (a.st + BitVec.ofNat 64 k) 64).toNat := fun k _ =>
    flat_arg (A := a.st + BitVec.ofNat 64 k) rfl (by rw [BitVec.ofNat_add, BitVec.ofNat_toNat, BitVec.setWidth_eq]) rfl
  have g0 := g 0 (by decide)
  simp only [BitVec.add_zero, Nat.add_zero] at g0
  have b : ∀ (x : Addr) i, flat mem (x.toNat + i) = mem (x + BitVec.ofNat 64 i) := fun x i => by simp [flat, BitVec.ofNat_add]
  refine ⟨⟨g0, g 8 (by decide), g 16 (by decide), g 32 (by decide), g 40 (by decide), g 48 (by decide), g 56 (by decide), g 64 (by decide), g 72 (by decide), ?_⟩,
    ⟨fun i hi => ?_, fun i hi => ?_, fun i _ => ?_, fun i _ => ?_, fun i _ => ?_, fun i _ => ?_, fun i _ => ?_, fun i _ => b _ _, g 24 (by decide), fun _ _ _ => rfl⟩,
    ⟨f1, f2, f3, f4, f5, f6, f7⟩, f8, f9, p.lt, fun h e => ?_, Nat.le_refl _⟩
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
  refine p.site (hl h) (BitVec.eq_of_toNat_eq ?_)
  exact (g 295024 (by decide)).symm.trans e

/-- What is apart from the stack is apart from the result and the slots. -/
theorem apart_ret {x p n : Nat} (hr : ret = 40 ∨ ret = 56) (plo : low ≤ p) (hs : 8 * n ≤ low) (h : x + low < p ∨ p + 80 ≤ x) :
    ¬ (p + ret ≤ x ∧ x < p + ret + 8) ∧ ¬ (p - low ≤ x ∧ x < p - low + 8 * n) := by omega
theorem Pre.done (p : Pre mem rd wr fr low P ret w tlen a) (hw : 0 < w) (hr : ret = 40 ∨ ret = 56) (hl : (lay ret sp slots base).low = low) (hs : 8 * slots ≤ low)
    (hf : 0 < slots → ⟨P - BitVec.ofNat 64 low, 8 * slots⟩ ∈ fr) {N : Nat} (ht : tlen = w * N) {t : St} {sl : Nat → Nat}
    (q : Post (world mem P tlen a) (bytes mem a.src a.slen) (fun i => flat mem (a.st.toNat + i)) w N (streams mem a.st) t ∧ ∀ x, ¬ Wr (world mem P tlen a) x 1 → t.m x = flat mem x)
    (h : MRel (world mem P tlen a) (lay ret sp slots base) P.toNat mem' t.m t.rt sl) : Done mem mem' wr P ret w tlen a := by
  have dhi := p.dhi; have shi := p.shi; have thi := p.thi; have lhi := p.lhi; have phi := p.phi; have plo := p.plo; have len := p.len
  have h1 := p.dP; have h2 := p.sP; have h3 := p.tP; have h4 := p.lP
  have far : ∀ (x : Addr) (i : Nat), ((x = a.st ∧ i < 295056) ∨ (x = a.tab ∧ i < tlen) ∨ (x = mem.readW (a.st + 80) 64 ∧ i < a.slen)) →
      x.toNat + i < 2 ^ 48 ∧ (x.toNat + i + low < P.toNat ∨ P.toNat + 80 ≤ x.toNat + i) := by
    intro x i hx; rcases hx with ⟨rfl, hi⟩ | ⟨rfl, hi⟩ | ⟨rfl, hi⟩
    · clear h2 h3 h4; omega
    · clear h1 h2 h4; omega
    · clear h1 h2 h3; omega
  clear h1 h2 h3 h4
  have E := p.env ht
  obtain ⟨⟨z, A, B, ⟨k1, k2, k3, k4, k5, k6, k7, k8, k9, k10⟩, M, R, acc, rp, ⟨c, on, ans⟩, ⟨t1, t2, t3, t4⟩, hB, s1, s2⟩, q2⟩ := q
  have ⟨r1, r2, r3, r4, r5, r6, r7⟩ := R
  have b : ∀ (x : Addr) (i : Nat), ((x = a.st ∧ i < 295056) ∨ (x = a.tab ∧ i < tlen) ∨ (x = mem.readW (a.st + 80) 64 ∧ i < a.slen)) → mem' (x + BitVec.ofNat 64 i) = t.m (x.toNat + i) := by
    intro x i hx
    have ⟨f1, f2⟩ := far x i hx
    have e : (x + BitVec.ofNat 64 i).toNat = x.toNat + i := by
      rw [BitVec.toNat_add, BitVec.toNat_ofNat, Nat.add_mod_mod]; exact Nat.mod_eq_of_lt (by omega)
    rw [← e]
    have e1 : ¬ (P.toNat + ret ≤ x.toNat + i ∧ x.toNat + i < P.toNat + ret + 8) := (apart_ret hr plo hs f2).1
    have e2 : ¬ (P.toNat - low ≤ x.toNat + i ∧ x.toNat + i < P.toNat - low + 8 * slots) := (apart_ret hr plo hs f2).2
    exact (h.bytes _ (by rw [e]; exact e1) (by rw [e, hl]; exact e2)).symm
  have g : ∀ k, k + 8 ≤ 295056 → (mem'.readW (a.st + BitVec.ofNat 64 k) 64).toNat = le t.m (a.st.toNat + k) 8 := fun k hk => by
    rw [Mem.readW, BitVec.setWidth_eq]
    refine read_le _ _ _ _ _ fun j hj => ?_
    rw [BitVec.add_assoc, ← BitVec.ofNat_add, b _ _ (.inl ⟨rfl, by omega⟩), Nat.add_assoc]
  have g0 := g 0 (by decide)
  simp only [BitVec.add_zero, Nat.add_zero] at g0
  have ptr : mem'.readW (a.st + 80) 64 = mem.readW (a.st + 80) 64 := by
    refine BitVec.eq_of_toNat_eq ((g 80 (by decide)).trans ?_)
    refine (Asm.le_congr (m' := flat mem) (y := a.st.toNat + 80) fun j hj => ?_).trans (flat_arg rfl (by simp; rfl) rfl)
    have := M.hdr (80 + j) (by omega) (by omega)
    simp only [world] at this; rw [Nat.add_assoc, this]
  have rt : (mem'.readW (P + BitVec.ofNat 64 ret) 64).toNat = t.rt := by
    rw [← h.rt, Mem.readW, BitVec.setWidth_eq, BitVec.ofNat_add]; simp
  have ov : mem' (a.st + 104) = BitVec.ofNat 8 (Mtch.bit z.overlap) := by
    have := b a.st 104 (.inl ⟨rfl, by omega⟩)
    simp only [le, Nat.mul_zero, Nat.add_zero, world] at k10
    refine BitVec.eq_of_toNat_eq ?_
    rw [show a.st + 104 = a.st + BitVec.ofNat 64 104 from rfl, this, k10]; cases z.overlap <;> rfl
  have num : Simd.Like z (streams mem' a.st) := by
    refine ⟨⟨g0.trans k1, (g 8 (by decide)).trans k2, (g 16 (by decide)).trans k3, (g 24 (by decide)).trans M.nEsc, (g 32 (by decide)).trans k4, (g 40 (by decide)).trans k5, (g 48 (by decide)).trans k6,
      (g 56 (by decide)).trans k7, (g 64 (by decide)).trans k8, (g 72 (by decide)).trans k9⟩, ?_, fun i hi => ?_, fun i hi => ?_, fun i hi => ?_, fun i hi => ?_, fun i hi => ?_, fun i hi => ?_⟩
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
  have code : (answer mem' P a.st ret).code = A.code := rt.trans t1
  have sit : (answer mem' P a.st ret).site = A.site := (g 295024 (by decide)).trans t2
  have bs : 2 ≤ A.code → (answer mem' P a.st ret).base = A.base ∧ (answer mem' P a.st ret).len = A.len := fun h =>
    ⟨(g 295032 (by decide)).trans (t3 h).1, (g 295040 (by decide)).trans (t3 h).2⟩
  have nx : from' (answer mem' P a.st ret) (streams mem' a.st) = A.next z := by
    simp only [from', Answer.next, code, n9]; split
    · next h => rw [(bs h).1, (bs h).2]
    · rfl
  have ok : ∀ n, A.code = n → A.Ok (bytes mem a.src a.slen) z → (answer mem' P a.st ret).Ok (bytes mem a.src a.slen) (streams mem' a.st) := fun n hn o => by
    unfold Answer.Ok at o ⊢
    rw [code]; rw [hn] at o ⊢
    match n with
    | 0 => trivial
    | 1 => exact n1.trans o
    | 2 =>
      try dsimp only at o ⊢
      rw [n9, (bs (by omega)).1, (bs (by omega)).2, show (answer mem' P a.st ret).off = A.off from (g 295048 (by decide)).trans (t4 hn)]; exact o
    | 3 => (try dsimp only at o ⊢); rw [n9, n10, (bs (by omega)).1, (bs (by omega)).2]; exact o
    | n + 4 => exact o.elim
  refine ⟨⟨fun k p C => (c k p C).like num, by rw [n9, n1]; exact on, ok _ rfl ans⟩,
    ⟨by rw [n1]; exact r1, by rw [n2, n1]; exact r2, by rw [n3, n1]; exact r3, by rw [n4, n1]; exact r4, by rw [n5, n7, n1]; exact r5, by rw [n6, n9]; exact r6, by rw [n9]; exact r7,
      by rw [n7, n8]; exact acc, by rw [n10, n9]; exact rp⟩, by rw [ov]; cases z.overlap <;> decide, by rw [sit, nx]; exact s2, fun hc i hi => ?_, ptr, fun x hx => ?_⟩
  · rw [nx]
    have hB := hB (by rwa [code] at hc)
    have hi' : i < N := by
      refine Nat.lt_of_mul_lt_mul_left (a := w) ?_
      omega
    have := M.tab i hi'
    rw [read_le t.m mem' w _ (a.tab.toNat + w * i) fun j hj => by rw [BitVec.add_assoc, ← BitVec.ofNat_add, b _ _ (.inr (.inl ⟨rfl, by omega⟩)), Nat.add_assoc]]
    exact Nat.lt_of_lt_of_le this hB
  · have hw' := p.wr
    subst hw'
    have no : ∀ r ∈ (⟨a.st, 295056⟩ :: ⟨a.tab, tlen⟩ :: ⟨mem.readW (a.st + 80) 64, a.slen⟩ :: ⟨P + BitVec.ofNat 64 ret, 8⟩ :: fr : List Region), ¬ r.Contains x 1 := fun r h1 h2 => hx ⟨r, h1, h2⟩
    have n1 := no _ (List.mem_cons_self ..)
    have n2 := no _ (List.mem_cons_of_mem _ (List.mem_cons_self ..))
    have n3 := no _ (List.mem_cons_of_mem _ (List.mem_cons_of_mem _ (List.mem_cons_self ..)))
    have n4 := no _ (List.mem_cons_of_mem _ (List.mem_cons_of_mem _ (List.mem_cons_of_mem _ (List.mem_cons_self ..))))
    simp only [Region.Contains] at n1 n2 n3 n4
    rw [← h.bytes x (by show ¬ (P.toNat + ret ≤ _ ∧ _ < P.toNat + ret + 8); bv_omega) ?_, q2 _ (by simp only [world, Wr, World.More]; bv_omega)]
    · simp [flat]
    · rw [hl]; show ¬ (_ ∧ _ < P.toNat - low + 8 * slots)
      by_cases c : 0 < slots
      · have n5 := no _ (List.mem_cons_of_mem _ (List.mem_cons_of_mem _ (List.mem_cons_of_mem _ (List.mem_cons_of_mem _ (hf c)))))
        simp only [Region.Contains] at n5
        bv_omega
      · omega

end

deriving instance DecidableEq for L
/-- An encoder of SIMD blocks: its name in Go, its level, and how wide the entries of its table are. -/
structure Fn where
  name : String
  l : L
  v : V
/-- All of them, without a dictionary. check/check.py compares the listing of each with the function that has its name. -/
def encoders : List Fn := [⟨"encodeFastBlockSIMDAsm", .fast, .w4⟩, ⟨"encodeFastBlockSIMDAsm64K", .fast, .w2⟩, ⟨"encodeBlockSIMDAsm", .mid, .w4⟩, ⟨"encodeBlockSIMDAsm64K", .mid, .w2⟩,
  ⟨"encodeBetterBlockSIMDAsm", .better, .w4⟩, ⟨"encodeBetterBlockSIMDAsm64K", .better, .w2⟩]
/-- The bytes that its arguments take. The highest level has two more, which it does not read without a dictionary. -/
@[reducible] def Fn.ret (f : Fn) : Nat := if f.l = .better then 56 else 40
/-- Its use of the stack. -/
@[reducible] def Fn.lay (f : Fn) (C : Cpu) : Lay := SimdEnc.lay f.ret C.senc (if f.l = .fast then C.few else 11) C.base

/-- **An encoder of SIMD blocks is right on the CPU `C`**: from any state that `Pre` allows it returns, no instruction having faulted, and there
`Done` holds. -/
def Encoder (C : Cpu) (f : Fn) : Prop :=
  ∀ (s : C.State) (a : Args), let L := f.lay C; let P := C.sp s + BitVec.ofNat 64 C.senc
    Pre (C.mem s) (C.rd s) (C.wr s) (L.frame (C.sp s)) L.low P f.ret f.v.w (f.v.w * size f.l f.v) a → (C.sp s).toNat + C.senc < 2 ^ 64 →
    C.Runs L (real f.l f.v C.arch) (fun t => Done (C.mem s) (C.mem t) (C.wr s) P f.ret f.v.w (f.v.w * size f.l f.v) a ∧ C.Kept s t) .entry s

theorem Encoder.of {C : Cpu} (K : C.Link) {f : Fn} (all : K.Whole (f.lay C) (real f.l f.v C.arch)) (ok : (f.lay C).Ok) (hb : C.base ≤ C.senc) (hs : (f.lay C).slots ≤ 11) :
    Encoder C f := by
  intro s a L P p hsp
  have fr := fun h => Asm.Lay.in_frame (L := L) (sp := C.sp s) (P := P) rfl hb h
  have hr : f.ret = 40 ∨ f.ret = 56 := by simp only [Fn.ret]; split <;> simp
  exact K.mono (fun t ⟨⟨u, _, q, g⟩, e⟩ => ⟨p.done (by cases f.v <;> decide) hr rfl ok.slots fr rfl q g, e⟩)
    (K.run all (Nat.le_trans hs (show 11 ≤ 0 + 13 by decide)) rfl hsp (p.fixed hr ok rfl fr) (p.mrel rfl) (fun _ _ h => by cases h)
      fun t ht _ => run (B := max (streams (C.mem s) a.st).pos 1) (p.env rfl) t (by rw [ht]; exact p.given (fun h => ite_eq_right h) rfl))
theorem Encoder.all {C : Cpu} (K : C.Link) (all : ∀ f ∈ encoders, K.Whole (f.lay C) (real f.l f.v C.arch))
    (ok : ∀ f ∈ encoders, (f.lay C).Ok) (hb : C.base ≤ C.senc := by decide) (hs : ∀ f ∈ encoders, (f.lay C).slots ≤ 11 := by decide) : ∀ f ∈ encoders, Encoder C f :=
  fun f hf => .of K (all f hf) (ok f hf) hb (hs f hf)
/-- A property of each of the encoders. -/
macro "each_simd" t:tactic : tactic => `(tactic| (simp only [encoders, List.forall_mem_cons]; refine ⟨?_, ?_, ?_, ?_, ?_, ?_, fun _ h => absurd h (List.not_mem_nil)⟩ <;> $t))
end Minlz.SimdEnc
