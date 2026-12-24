import Minlz.Decode.Whole
import Minlz.Cpu
/-! What `decodeBlockAsm` is given, and what it does, in Verified Garbage's terms: `Pre` and `Done`; and that it is right on a CPU,
`Decoder`. -/
namespace Minlz.Decode
open Minlz.Asm
open VG (Mem Addr Region InRegions)
variable {mem : Mem} {rd wr : List Region}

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

theorem decode_length {size : Nat} {r out : Bytes} (h : Block.decode size r = some out) : out.length = size := by
  rw [← dec_decode, dec, Option.bind_eq_some_iff] at h
  obtain ⟨o, _, h⟩ := h
  split at h
  · next c => cases h; exact c
  · cases h

/-- The world of the proof's machine. -/
def world (dst src : Addr) (dlen slen : Nat) : World :=
  { lo := dst.toNat, hi := dst.toNat + dlen, slo := src.toNat, shi := src.toNat + slen }
/-- The decoder's use of the stack. Its frame holds nothing, and `sp` is how far it is below the arguments. -/
def lay (sp : Nat) : Lay := { args := 40, ret := 48, sp := sp, slots := 0 }

theorem Pre.fixed {P dst src : Addr} {dlen slen : Nat} (p : Pre mem rd wr P dst src dlen slen) {sp : Nat} (h : 8 ≤ sp ∧ sp ≤ 4096 ∧ sp % 8 = 0) :
    Fixed (world dst src dlen slen) (lay sp) P.toNat rd wr := by
  obtain ⟨rfl, rfl, _, _, _, _, dlo, slo, dhi, shi, phi, len, a1, a2, a3⟩ := p
  refine ⟨⟨by simp [lay], by simp [lay], by simp [lay, Lay.low], h, .inl rfl, Nat.zero_le _⟩, ⟨dhi, shi, by simp [world]⟩, phi, by simp [lay, Lay.low], fun _ => by simp [world], by simp [lay], by simp [world],
    by simp [world], fun _ => ?_, by simp [lay], by simp only [lay, Lay.low, world, ite_true]; omega,
    by simp only [lay, Lay.low, world, ite_true]; omega, by simp [world], fun _ _ h => h.elim, fun h => absurd h (Nat.lt_irrefl 0), fun h => absurd h (by simp [lay]), rfl⟩
  rw [show BitVec.ofNat 64 (P.toNat + (lay sp).ret) = P + 48 by simp only [lay]; bv_omega]; simp
theorem Pre.bufs {P dst src : Addr} {dlen slen : Nat} (p : Pre mem rd wr P dst src dlen slen) : Bufs (world dst src dlen slen) := by
  obtain ⟨_, _, _, _, _, _, dlo, slo, dhi, shi, phi, len, a1, a2, a3⟩ := p
  exact ⟨dlo, slo, by simp [world], by simp [world], dhi, shi, by simp only [world]; omega, a1⟩

theorem Pre.mrel {P dst src : Addr} {dlen slen : Nat} (p : Pre mem rd wr P dst src dlen slen) (sp : Nat) (sl : Nat → Nat) :
    MRel (world dst src dlen slen) (lay sp) P.toNat mem (flat mem) ((mem.read (BitVec.ofNat 64 (P.toNat + 48)) 8).toNat) sl := by
  obtain ⟨_, _, a0, a8, a24, a32, dlo, slo, dhi, shi, phi, len, _⟩ := p
  refine ⟨fun a _ _ => by simp [flat], fun g hg => ?_, rfl, fun k hk => by simp [lay] at hk⟩
  cases g <;> simp only [Arg.off, World.arg, world]
  · exact flat_arg a0 (by bv_omega) rfl
  · exact flat_arg a8 (by bv_omega) (by rw [BitVec.toNat_ofNat]; omega)
  · exact flat_arg a24 (by bv_omega) rfl
  · exact flat_arg a32 (by bv_omega) (by rw [BitVec.toNat_ofNat]; omega)
  all_goals first | (have h := hg.1; simp only [lay, Arg.off] at h; omega) | exact absurd hg.2.2 (by simp [lay])

theorem Pre.run {P dst src : Addr} {dlen slen : Nat} (p : Pre mem rd wr P dst src dlen slen) (a : Arch) (s : St) (hs : s.m = flat mem) :
    Run (code a) (world dst src dlen slen) (Post (world dst src dlen slen) (flat mem) (Block.decode dlen (bytes mem src slen))) (code a .entry) s := by
  have := decode_run a p.bufs (bytes mem src slen) (by simp [bytes_length, world]) (fun i hi => by
    rw [bytes_length] at hi; rw [bytes_getD hi]; simp [flat, world, BitVec.ofNat_add]) s hs
  rwa [show (world dst src dlen slen).size = dlen by simp [World.size, world]] at this

theorem Pre.done {P dst src : Addr} {dlen slen : Nat} (p : Pre mem rd wr P dst src dlen slen) {mem' : Mem} {t : St}
    (q : Post (world dst src dlen slen) (flat mem) (Block.decode dlen (bytes mem src slen)) t)
    {sp : Nat} {sl : Nat → Nat} (h : MRel (world dst src dlen slen) (lay sp) P.toNat mem' t.m t.rt sl) : Done mem mem' P dst src dlen slen := by
  obtain ⟨_, _, _, _, _, _, dlo, slo, dhi, shi, phi, len, _, a2, _⟩ := p
  obtain ⟨q1, q2⟩ := q
  have rt : (mem'.readW (P + 48) 64).toNat = t.rt := by
    rw [← h.rt, Mem.readW, BitVec.setWidth_eq, show P + 48 = BitVec.ofNat 64 (P.toNat + 48) by bv_omega]; rfl
  refine ⟨?_, fun x h1 h2 => ?_⟩
  · generalize e : Block.decode _ _ = o at q2 ⊢
    cases o with
    | none => exact BitVec.eq_of_toNat_eq (rt.trans q2)
    | some out =>
      have hl := decode_length e
      refine ⟨BitVec.eq_of_toNat_eq (rt.trans q2.1), ?_⟩
      apply List.ext_getElem (by rw [bytes_length, hl])
      intro i h1 h2
      have := q2.2 i h2
      have e : (dst + BitVec.ofNat 64 i).toNat = dst.toNat + i := by bv_omega
      simp only [bytes, List.getElem_map, List.getElem_range]
      rw [← h.bytes _ (by simp only [lay]; omega) (by simp only [lay]; omega), e]
      simpa [world, List.getD_eq_getElem?_getD, h2] using this
  · simp only [Region.Contains] at h1 h2
    rw [← h.bytes x (by simp only [lay]; bv_omega) (by simp only [lay]; omega), q1 _ (by simp only [world]; bv_omega)]
    simp [flat]

/-- **minlz's decoder of plain blocks is right on the CPU `C`.** From any state that `Pre` allows it returns, no instruction having
faulted, and there `Done` holds. -/
def Decoder (C : Cpu) : Prop :=
  ∀ (v : C.State) (dst src : Addr) (dlen slen : Nat), let P := C.sp v + BitVec.ofNat 64 C.dec
    Pre (C.mem v) (C.rd v) (C.wr v) P dst src dlen slen → (C.sp v).toNat + C.dec < 2 ^ 64 →
    C.Runs (lay C.dec) (code C.arch) (fun t => Done (C.mem v) (C.mem t) P dst src dlen slen ∧ C.Kept v t) .entry v

theorem Decoder.of {C : Cpu} (K : C.Link) (all : K.Whole (lay C.dec) (code C.arch)) (h : 8 ≤ C.dec ∧ C.dec ≤ 4096 ∧ C.dec % 8 = 0 := by decide) : Decoder C :=
  fun v _ _ _ _ p hsp => K.mono (fun _ ⟨⟨_, _, q, g⟩, e⟩ => ⟨p.done q.1 g, e⟩)
    (K.run (sl := fun _ => 0) all (Nat.zero_le _) rfl hsp (p.fixed h) (p.mrel C.dec _) (fun _ _ h => by cases h) fun s hs _ => p.run C.arch s hs)
end Minlz.Decode
