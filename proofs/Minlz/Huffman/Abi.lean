import Minlz.Simd.Abi
import Minlz.Huffman.Run
/-! What the Huffman decoder is given, and what it does, in Verified Garbage's terms: `Pre` and `Done`. -/
namespace Minlz.Huffman
open Minlz.Asm
open VG (Mem Addr Region InRegions)
open Simd (Apart)

/-- The fields of Go's `Program`, which is at `args`: the steps, the block, the scratch buffer, the output, and the table of values, whose
address is 0 if there is none. -/
structure Call where
  (args ops blk arena dst rank : Addr)
  (n blkLen arenaLen dstLen : Nat)
/-- Go's record of a step, which has 32 bytes, at `x`. -/
def opAt (mem : Mem) (x : Addr) : Op :=
  let f (i w : Nat) : Nat := (mem.read (x + BitVec.ofNat 64 i) w).toNat
  { kind := f 0 1, flags := f 1 1, d := f 2 1, p := f 3 1, q := f 4 1, k := f 8 4, kr := f 12 4, bm := f 16 4, out := f 20 4, l := f 24 4, r := f 28 4 }
namespace Call
variable (a : Call) (mem : Mem)
/-- What is in memory: the steps, what they read, and the two buffers. -/
def list : List Op := (List.range a.n).map fun k => opAt mem (a.ops + BitVec.ofNat 64 (32 * k))
def prog : Prog where
  block i := mem (a.blk + BitVec.ofNat 64 i)
  blockLen := a.blkLen
  arenaLen := a.arenaLen
  dstLen := a.dstLen
  ranks := if a.rank = 0 then none else some fun i => mem (a.rank + BitVec.ofNat 64 i)
def bufs : Bufs := ⟨fun i => mem (a.arena + BitVec.ofNat 64 i), fun i => mem (a.dst + BitVec.ofNat 64 i)⟩
/-- What may only be read. The table has 320 values. -/
def reads : List (Addr × Nat) := [(a.args, 104), (a.ops, 32 * a.n), (a.blk, a.blkLen)] ++ if a.rank = 0 then [] else [(a.rank, 320)]
end Call

/-- What the decoder is given, at its first instruction after Go's prologue. Its argument, the address of Go's `Program`, is at `P`. It may read
that, the steps, the block, the table of values and its own tables `tabs`, may read and write the scratch buffer, the output, its result and its own
frame, `fr`, which is in the `low` bytes below `P`, and may touch nothing else. **Nothing is said of the steps**: any list will do, and any block. -/
structure Pre (mem : Mem) (rd wr fr : List Region) (low : Nat) (P : Addr) (a : Call) (tabs : List (Addr × Nat)) : Prop where
  rd : rd = (a.reads ++ tabs).map (fun b => ⟨b.1, b.2⟩) ++ [⟨P, 8⟩]
  wr : wr = [⟨a.dst, a.dstLen⟩, ⟨a.arena, a.arenaLen⟩, ⟨P + 8, 8⟩] ++ fr
  arg : mem.readW P 64 = a.args
  /-- The slices in Go's `Program`. -/
  ops : mem.readW a.args 64 = a.ops ∧ mem.readW (a.args + 8) 64 = BitVec.ofNat 64 a.n
  blk : mem.readW (a.args + 24) 64 = a.blk ∧ mem.readW (a.args + 32) 64 = BitVec.ofNat 64 a.blkLen
  arena : mem.readW (a.args + 48) 64 = a.arena ∧ mem.readW (a.args + 56) 64 = BitVec.ofNat 64 a.arenaLen
  dst : mem.readW (a.args + 72) 64 = a.dst ∧ mem.readW (a.args + 80) 64 = BitVec.ofNat 64 a.dstLen
  rank : mem.readW (a.args + 96) 64 = a.rank
  /-- User addresses. -/
  dhi : a.dst.toNat + a.dstLen < 2 ^ 48
  ahi : a.arena.toNat + a.arenaLen < 2 ^ 48
  bhi : ∀ b ∈ a.reads ++ tabs, b.1.toNat + b.2 < 2 ^ 48
  phi : P.toNat + 16 < 2 ^ 63
  plo : low ≤ P.toNat
  /-- What is written is apart from everything else. -/
  da : Apart a.dst a.dstLen a.arena a.arenaLen
  bd : ∀ b ∈ a.reads ++ tabs, Apart b.1 b.2 a.dst a.dstLen
  ba : ∀ b ∈ a.reads ++ tabs, Apart b.1 b.2 a.arena a.arenaLen
  dP : a.dst.toNat + a.dstLen + low ≤ P.toNat ∨ P.toNat + 16 ≤ a.dst.toNat
  aP : a.arena.toNat + a.arenaLen + low ≤ P.toNat ∨ P.toNat + 16 ≤ a.arena.toNat
  bP : ∀ b ∈ a.reads ++ tabs, b.1.toNat + b.2 + low ≤ P.toNat ∨ P.toNat + 16 ≤ b.1.toNat

/-- What holds when it returns. -/
structure Done (mem mem' : Mem) (fr : List Region) (P : Addr) (a : Call) : Prop where
  /-- The result is -1, or the number of the first step that is not fine. -/
  result : mem'.readW (P + 8) 64 = match bad (a.prog mem) (a.list mem) with | none => -1 | some i => BitVec.ofNat 64 i
  /-- If all steps are fine, and no merge has a child in its way, the buffers have what the steps give. -/
  out : bad (a.prog mem) (a.list mem) = none → (∀ o ∈ a.list mem, o.Clear (a.prog mem)) →
    (∀ j, j < a.dstLen → mem' (a.dst + BitVec.ofNat 64 j) = (run (a.prog mem) (a.list mem) (a.bufs mem)).dst j) ∧
    ∀ j, j < a.arenaLen → mem' (a.arena + BitVec.ofNat 64 j) = (run (a.prog mem) (a.list mem) (a.bufs mem)).arena j
  /-- Nothing has changed but the two buffers, the result and the frame. -/
  frame : ∀ x : Addr, ¬ (⟨a.dst, a.dstLen⟩ : Region).Contains x 1 → ¬ (⟨a.arena, a.arenaLen⟩ : Region).Contains x 1 → ¬ (⟨P + 8, 8⟩ : Region).Contains x 1 →
    (∀ r ∈ fr, ¬ r.Contains x 1) → mem' x = mem x

variable {mem mem' : Mem} {rd wr fr : List Region} {low slots sp vec : Nat} {sym : Nat → Option String} {P : Addr} {a : Call} {tabs : List (Addr × Nat)}
@[reducible] def world (mem : Mem) (P : Addr) (a : Call) (tabs : List (Addr × Nat)) : World :=
  { Simd.worldOf mem P a.dst a.dstLen a.arena (a.args, 104) a.reads tabs with thi := a.arena.toNat + a.arenaLen }
/-- Its tables, as the proof's machine reads them. -/
theorem tab_byte {k : Nat} {b : Addr × Nat} (hb : tabs[k]? = some b) (i : Nat) : flat mem ((world mem P a tabs).glob k + i) = mem (b.1 + BitVec.ofNat 64 i) := by
  simp [hb, flat, BitVec.ofNat_add]
theorem tab_ro {k : Nat} {b : Addr × Nat} (hb : tabs[k]? = some b) {i w : Nat} (h : i + w ≤ b.2) : (world mem P a tabs).ro ((world mem P a tabs).glob k + i) w :=
  ⟨b, List.mem_append_right _ (List.mem_of_getElem? hb), by simp [hb], by simp [hb]; omega⟩
@[reducible] def lay (slots sp vec : Nat) (sym : Nat → Option String) : Lay := { args := 8, ret := 8, sp, slots, vec, sym, ptrs := true, shx := true }
def adrs (a : Call) : Adrs := ⟨a.args.toNat, a.ops.toNat, a.blk.toNat, a.arena.toNat, a.dst.toNat, a.rank.toNat⟩

theorem bad_lt {P : Prog} : ∀ {l : List Op} {i : Nat}, bad P l = some i → i < l.length
  | o :: l, i, h => by
    simp only [bad] at h
    split at h
    · obtain ⟨j, h1, rfl⟩ := Option.map_eq_some_iff.mp h
      have := bad_lt h1; simp only [List.length_cons]; omega
    · cases h; simp

theorem Pre.env (p : Pre mem rd wr fr low P a tabs) : Env (world mem P a tabs) (adrs a) (a.prog mem) (a.list mem) (flat mem) := by
  have h : ∀ b ∈ a.reads, ∀ x w, b.1.toNat ≤ x → x + w ≤ b.1.toNat + b.2 → (world mem P a tabs).ro x w := fun b hb x w h1 h2 => ⟨b, List.mem_append_left _ hb, h1, h2⟩
  have len : (a.list mem).length = a.n := by simp [Call.list]
  have dhi := p.dhi; have ahi := p.ahi; have da := p.da; have phi := p.phi
  have m1 : (a.args, 104) ∈ a.reads := by simp [Call.reads]
  have m2 : (a.ops, 32 * a.n) ∈ a.reads := by simp [Call.reads]
  have m3 : (a.blk, a.blkLen) ∈ a.reads := by simp [Call.reads]
  have b1 := p.bhi _ (List.mem_append_left _ m1); have b2 := p.bhi _ (List.mem_append_left _ m2); have b3 := p.bhi _ (List.mem_append_left _ m3)
  dsimp only at b1 b2 b3
  simp only [Apart] at da
  have nat : ∀ {n : Nat}, n < 2 ^ 48 → (BitVec.ofNat 64 n).toNat = n := fun h => by rw [BitVec.toNat_ofNat]; omega
  refine ⟨⟨rfl, rfl⟩, ⟨rfl, rfl⟩, ⟨dhi, ahi, by rw [len]; exact b2, b3⟩, da, ?_, h _ m3, fun i => ?_, h _ m1, flat_arg p.arg (by simp) rfl,
    ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩, by rw [len]; exact h _ m2, fun k hk => ?_, ?_, ?_⟩
  · rintro x w ⟨b, hb, h1, h2⟩ hw
    have a1 := p.bhi b hb; have a2 := p.bd b hb; have a3 := p.ba b hb
    simp only [Apart] at a2 a3; dsimp only; omega
  · simp [Call.prog, adrs, flat, BitVec.ofNat_add]
  · exact flat_arg p.ops.1 (by simp [adrs]) rfl
  · exact flat_arg p.ops.2 (by simp only [adrs]; bv_omega) (by rw [len]; exact nat (by omega))
  · exact flat_arg p.blk.1 (by simp only [adrs]; bv_omega) rfl
  · exact flat_arg p.blk.2 (by simp only [adrs]; bv_omega) (nat (by omega))
  · exact flat_arg p.arena.1 (by simp only [adrs]; bv_omega) rfl
  · exact flat_arg p.arena.2 (by simp only [adrs]; bv_omega) (nat (by omega))
  · exact flat_arg p.dst.1 (by simp only [adrs]; bv_omega) rfl
  · exact flat_arg p.dst.2 (by simp only [adrs]; bv_omega) (nat (by omega))
  · exact flat_arg p.rank (by simp only [adrs]; bv_omega) rfl
  · have e : (a.list mem)[k] = opAt mem (a.ops + BitVec.ofNat 64 (32 * k)) := by simp [Call.list]
    have f : ∀ i w, le (flat mem) ((adrs a).ops + 32 * k + i) w = (mem.read (a.ops + BitVec.ofNat 64 (32 * k) + BitVec.ofNat 64 i) w).toNat := fun i w =>
      (read_le _ _ _ _ _ fun j _ => by simp [adrs, flat, BitVec.ofNat_add]).symm
    rw [e]; exact ⟨f 0 1, f 1 1, f 2 1, f 3 1, f 4 1, f 8 4, f 12 4, f 16 4, f 20 4, f 24 4, f 28 4⟩
  · simp only [Call.prog, adrs]
    split
    · next c => simp [c]
    · next c => simp only [reduceCtorEq, false_iff]; exact fun e => c (BitVec.eq_of_toNat_eq (by simpa using e))
  · intro t e
    simp only [Call.prog] at e
    split at e
    · cases e
    · next c =>
      cases e
      exact ⟨h (a.rank, 320) (by rw [Call.reads, ite_eq_right c]; simp), fun i _ => by simp [adrs, flat, BitVec.ofNat_add]⟩

theorem Pre.fixed (p : Pre mem rd wr fr low P a tabs) (ok : (lay slots sp vec sym).Ok) (hl : (lay slots sp vec sym).low = low)
    (hf : 0 < slots → (⟨P - BitVec.ofNat 64 low, 8 * slots⟩ : Region) ∈ fr) : Asm.Fixed (world mem P a tabs) (lay slots sp vec sym) P.toNat rd wr := by
  have dhi := p.dhi; have ahi := p.ahi; have phi := p.phi; have dP := p.dP; have aP := p.aP; have plo := p.plo
  have e : BitVec.ofNat 64 (P.toNat + 8) = P + 8 := by bv_omega
  have m1 : (a.args, 104) ∈ a.reads ++ tabs := by simp [Call.reads]
  have t1 := p.bhi _ m1; have t2 := p.bP _ m1
  have hr := p.rd; have hw := p.wr
  dsimp only at t1 t2
  refine ⟨ok, ⟨dhi, t1, ahi⟩, by simp only [lay]; omega, by rw [hl]; exact plo, fun _ => ?_, ?_, ?_, fun _ => ?_, fun _ => ?_,
    fun h => ?_, by rw [hl]; simp only [lay]; omega, by rw [hl]; simp only [lay]; omega, fun _ => by rw [hl]; simp only [lay]; omega, ?_,
    fun h => absurd h (Nat.lt_irrefl 0), fun h => absurd h (by simp [lay]), rfl, fun h => absurd h (Nat.lt_irrefl 0), ⟨Nat.zero_le _, .inl (Nat.zero_le _)⟩⟩
  · rw [hr]; exact List.mem_append_left _ (List.mem_map.2 ⟨_, m1, by simp⟩)
  · rw [hr]; exact List.mem_append_right _ (by simp [lay])
  · rw [hw]; simp
  · rw [hw]; simp
  · rw [hw, show (lay slots sp vec sym).ret = 8 from rfl, e]; simp
  · rw [hl, show BitVec.ofNat 64 (P.toNat - low) = P - BitVec.ofNat 64 low by bv_omega, hw]; exact List.mem_append_right _ (hf h)
  · rintro x w ⟨b, hb, h1, h2⟩ hw
    have b1 := p.bhi b hb; have b2 := p.bP b hb
    refine ⟨⟨⟨b.1, b.2⟩, ?_, ?_⟩, by omega, by rw [hl]; simp only [lay]; omega⟩
    · rw [hr]; exact List.mem_append_left _ (List.mem_map.2 ⟨b, hb, rfl⟩)
    · simp only [Region.Contains]; bv_omega
theorem Pre.mrel (p : Pre mem rd wr fr low P a tabs) (hl : (lay slots sp vec sym).low = low) :
    MRel (world mem P a tabs) (lay slots sp vec sym) P.toNat mem (flat mem) (mem.read (P + 8) 8).toNat fun k => (mem.read (BitVec.ofNat 64 (P.toNat - low + 8 * k)) 8).toNat := by
  have phi := p.phi
  refine ⟨fun x _ _ _ => by simp [flat], fun g hg => ?_, ?_, fun k hk => by rw [hl], fun _ h => absurd h (Nat.not_lt_zero _)⟩
  · cases g
    case p k => rfl
    all_goals exact absurd hg.2.2 (by simp [lay])
  · rw [show BitVec.ofNat 64 (P.toNat + (lay slots sp vec sym).ret) = P + 8 by simp only [lay]; bv_omega]

theorem Pre.holds (_ : Pre mem rd wr fr low P a tabs) : Holds (adrs a) (a.prog mem) (flat mem) (a.bufs mem) :=
  ⟨fun j _ => by simp [adrs, flat, Call.bufs, BitVec.ofNat_add], fun j _ => by simp [adrs, flat, Call.bufs, BitVec.ofNat_add]⟩
theorem Pre.done (p : Pre mem rd wr fr low P a tabs) (hl : (lay slots sp vec sym).low = low) (hs : 8 * slots ≤ low)
    (hf : 0 < slots → (⟨P - BitVec.ofNat 64 low, 8 * slots⟩ : Region) ∈ fr) {t : St} {sl : Nat → Nat}
    (q : Final (world mem P a tabs) (adrs a) (a.prog mem) (flat mem) (a.list mem) 0 (a.bufs mem) t) (h : MRel (world mem P a tabs) (lay slots sp vec sym) P.toNat mem' t.m t.rt sl) : Done mem mem' fr P a := by
  have dhi := p.dhi; have ahi := p.ahi; have phi := p.phi; have dP := p.dP; have aP := p.aP
  have b2 := p.bhi (a.ops, 32 * a.n) (by simp [Call.reads]); have plo := p.plo
  dsimp only at b2
  have b : ∀ x : Addr, ¬ (P.toNat + 8 ≤ x.toNat ∧ x.toNat < P.toNat + 16) → ¬ (P.toNat - low ≤ x.toNat ∧ x.toNat < P.toNat - low + 8 * slots) → t.m x.toNat = mem' x := fun x hx hy =>
    h.bytes x (by simp only [lay]; omega) (by rw [hl]; exact hy)
  have fs : ∀ x : Addr, (∀ r ∈ fr, ¬ r.Contains x 1) → ¬ (P.toNat - low ≤ x.toNat ∧ x.toNat < P.toNat - low + 8 * slots) := fun x hx => by
    by_cases c : 0 < slots
    · have := hx _ (hf c); simp only [Region.Contains] at this; bv_omega
    · omega
  refine ⟨BitVec.eq_of_toNat_eq ?_, fun e c => ⟨fun j hj => ?_, fun j hj => ?_⟩, fun x h1 h2 h3 h4 => ?_⟩
  · have rt : (mem'.readW (P + 8) 64).toNat = t.rt := by
      rw [← h.rt, Mem.readW, BitVec.setWidth_eq]; congr 2
    rw [rt, q.result]
    cases e : bad (a.prog mem) (a.list mem) with
    | none => rfl
    | some i =>
      have := bad_lt e
      simp only [Call.list, List.length_map, List.length_range] at this
      show 0 + i = _; rw [Nat.zero_add, BitVec.toNat_ofNat]; omega
  · rw [← (q.holds e c).dst j hj, ← b _ (by bv_omega) (by bv_omega)]; congr 1; simp only [adrs]; bv_omega
  · rw [← (q.holds e c).arena j hj, ← b _ (by bv_omega) (by bv_omega)]; congr 1; simp only [adrs]; bv_omega
  · simp only [Region.Contains] at h1 h2 h3
    rw [← b x (by bv_omega) (fs x h4), q.kept _ (by dsimp only; bv_omega) (by dsimp only; bv_omega)]; simp [flat]

/-- A decoder that does this on the proof's machine does what `Done` says on the CPU. -/
theorem Pre.runs {C : Cpu} (K : C.Link) {v : C.State} {L : Lay} (hL : L = lay slots sp vec sym) (p : Pre (C.mem v) (C.rd v) (C.wr v) (L.frame (C.sp v)) L.low (C.sp v + BitVec.ofNat 64 L.sp) a tabs)
    {Lab : Type} {code : Lab → List (Ln Lab)} {entry : Lab} (all : K.Whole L code) (hsp : (C.sp v).toNat + L.sp < 2 ^ 64)
    (hs : ∀ k n, sym k = some n → (tabs[k]?).map (·.1) = some (C.syms v n))
    (r : ∀ s : St, s.m = flat (C.mem v) → Run code (world (C.mem v) (C.sp v + BitVec.ofNat 64 L.sp) a tabs)
      (Final (world (C.mem v) (C.sp v + BitVec.ofNat 64 L.sp) a tabs) (adrs a) (a.prog (C.mem v)) (flat (C.mem v)) (a.list (C.mem v)) 0 (a.bufs (C.mem v))) (code entry) s)
    (ok : L.Ok) (n : slots ≤ 13 := by decide) :
    C.Runs L code (fun t => Done (C.mem v) (C.mem t) (L.frame (C.sp v)) (C.sp v + BitVec.ofNat 64 L.sp) a ∧ C.Kept v t) entry v := by
  subst hL
  have fr := fun h => Asm.Lay.in_frame (L := lay slots sp vec sym) (sp := C.sp v) rfl (Nat.zero_le _) h
  exact K.mono (fun _ ⟨⟨_, _, q, h⟩, e⟩ => ⟨p.done rfl ok.slots fr q.1 h, e⟩)
    (K.run all (by simp only [lay]; omega) rfl hsp (p.fixed ok rfl fr) (p.mrel rfl) (fun k n e => by
      obtain ⟨b, h1, h2⟩ := Option.map_eq_some_iff.mp (hs k n e); simp [h1, h2]) fun s h _ => r s h)
end Minlz.Huffman
