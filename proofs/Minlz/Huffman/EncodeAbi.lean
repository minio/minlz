import Minlz.Simd.Abi
import Minlz.Spec.HuffmanEncode
/-! What a function that encodes Huffman blocks is given, in Verified Garbage's terms, and what it leaves alone: `Given` and `Frame`. -/
namespace Minlz.Huffman
open Minlz.Asm
open VG (Mem Addr Region InRegions)
open Simd (Apart)

/-- What a function is given, at its first instruction after Go's prologue. Its arguments are from `P` on, 8 bytes each, where the arguments of one byte
that are next to each other share 8, of which the rest may be anything. It may read `reads` and its arguments, may read and write `writes` and, if it has a
result, the 8 bytes for it after the arguments, and may touch nothing else. -/
structure Given (mem : Mem) (rd wr : List Region) (P : Addr) (args : List (BitVec 64)) (out : Bool) (writes reads : List (Addr × Nat)) : Prop where
  rd : rd = reads.map (fun b => ⟨b.1, b.2⟩) ++ [⟨P, 8 * args.length⟩]
  wr : wr = writes.map (fun b => ⟨b.1, b.2⟩) ++ if out then [⟨P + BitVec.ofNat 64 (8 * args.length), 8⟩] else []
  has : ∀ k (h : k < args.length), mem.readW (P + BitVec.ofNat 64 (8 * k)) 64 = args[k]
  /-- User addresses. -/
  hi : ∀ b ∈ writes ++ reads, b.1.toNat + b.2 < 2 ^ 48
  phi : P.toNat + 56 < 2 ^ 63
  /-- What is written is apart from everything else. -/
  apart : writes.Pairwise fun b c => Apart b.1 b.2 c.1 c.2
  sep : ∀ b ∈ writes, ∀ c ∈ reads, Apart b.1 b.2 c.1 c.2
  own : ∀ b ∈ writes ++ reads, Apart b.1 b.2 P (8 * args.length + 8)
/-- Nothing has changed but `writes` and the result. -/
def Frame (mem mem' : Mem) (P : Addr) (args : List (BitVec 64)) (writes : List (Addr × Nat)) : Prop :=
  ∀ x : Addr, (∀ b ∈ writes, ¬ (⟨b.1, b.2⟩ : Region).Contains x 1) → ¬ (⟨P + BitVec.ofNat 64 (8 * args.length), 8⟩ : Region).Contains x 1 → mem' x = mem x

variable {mem mem' : Mem} {rd wr : List Region} {P : Addr} {args : List (BitVec 64)} {out : Bool} {writes reads : List (Addr × Nat)}
/-- The world of the proof's machine: up to three buffers that are written, and what is read. -/
@[reducible] def encWorld (mem : Mem) (P : Addr) (writes reads : List (Addr × Nat)) (tab : Nat → Addr) : World where
  lo := (writes.getD 0 (0, 0)).1.toNat
  hi := (writes.getD 0 (0, 0)).1.toNat + (writes.getD 0 (0, 0)).2
  tlo := (writes.getD 1 (0, 0)).1.toNat
  thi := (writes.getD 1 (0, 0)).1.toNat + (writes.getD 1 (0, 0)).2
  xlo := (writes.getD 2 (0, 0)).1.toNat
  xhi := (writes.getD 2 (0, 0)).1.toNat + (writes.getD 2 (0, 0)).2
  slo := (reads.getD 0 (0, 0)).1.toNat
  shi := (reads.getD 0 (0, 0)).1.toNat + (reads.getD 0 (0, 0)).2
  ro x w := ∃ b ∈ reads, b.1.toNat ≤ x ∧ x + w ≤ b.1.toNat + b.2
  args k := le (flat mem) (P.toNat + 8 * k) 8
  glob k := (tab k).toNat
def encLay (n : Nat) (out : Bool) (sym : Nat → Option String) : Lay := { args := 8 * n, ret := 8 * n, sp := 8, slots := 0, sym, ptrs := true, out }

theorem Given.arg (p : Given mem rd wr P args out writes reads) {tab : Nat → Addr} {k : Nat} (h : k < args.length) :
    (encWorld mem P writes reads tab).args k = args[k].toNat := by
  have := p.phi; have := p.has k h
  refine flat_arg (A := P + BitVec.ofNat 64 (8 * k)) this ?_ rfl
  apply BitVec.eq_of_toNat_eq; simp [BitVec.toNat_add]
/-- What is known of the buffers that are written. -/
theorem Given.wrote (p : Given mem rd wr P args out writes reads) (k : Nat) :
    (writes.getD k (0, 0)).1.toNat + (writes.getD k (0, 0)).2 < 2 ^ 48 ∧ (0 < (writes.getD k (0, 0)).2 → writes.getD k (0, 0) ∈ writes) := by
  by_cases h : k < writes.length
  · rw [List.getD_eq_getElem?_getD, List.getElem?_eq_getElem h, Option.getD_some]
    exact ⟨p.hi _ (List.mem_append_left _ (List.getElem_mem h)), fun _ => List.getElem_mem h⟩
  · rw [List.getD_eq_getElem?_getD, List.getElem?_eq_none (by omega), Option.getD_none]
    exact ⟨by decide, fun h => absurd h (by decide)⟩
theorem getD_mem {l : List (Addr × Nat)} (h : 1 ≤ l.length) : l.getD 0 (0, 0) ∈ l := by
  cases l with | nil => simp at h | cons a l => simp
theorem Given.fixed (p : Given mem rd wr P args out writes reads) (hw : 1 ≤ writes.length ∧ writes.length ≤ 3) (hr : 1 ≤ reads.length) (ha : args.length ≤ 5)
    {tab : Nat → Addr} {sym : Nat → Option String} : Asm.Fixed (encWorld mem P writes reads tab) (encLay args.length out sym) P.toNat rd wr := by
  have phi := p.phi
  have w0 := getD_mem hw.1; have r0 := getD_mem hr
  have b0 := (p.wrote 0).1; have b1 := p.wrote 1; have b2 := p.wrote 2; have c0 := p.hi _ (List.mem_append_right _ r0)
  have o0 := p.own _ (List.mem_append_left _ w0); have q0 := p.own _ (List.mem_append_right _ r0)
  have o1 := fun h => p.own _ (List.mem_append_left _ (b1.2 h)); have o2 := fun h => p.own _ (List.mem_append_left _ (b2.2 h))
  simp only [Apart] at o0 q0 o1 o2
  have inw : ∀ b ∈ writes, (⟨BitVec.ofNat 64 b.1.toNat, b.1.toNat + b.2 - b.1.toNat⟩ : Region) ∈ wr := fun b hb => by
    rw [p.wr, Nat.add_sub_cancel_left, BitVec.ofNat_toNat, BitVec.setWidth_eq]; exact List.mem_append_left _ (List.mem_map.2 ⟨b, hb, rfl⟩)
  have low : (encLay args.length out sym).low = 0 := by simp [encLay, Lay.low]
  refine ⟨⟨by simp only [encLay]; omega, by simp only [encLay]; omega, by simp [encLay, Lay.low], by simp [encLay], .inl rfl, Nat.zero_le _⟩, ⟨b0, c0, b1.1⟩, by simp only [encLay]; omega, by rw [low]; omega,
    ?_, ?_, inw _ w0, fun h => inw _ (b1.2 (by dsimp only at h; omega)), fun h => ?_, fun h => absurd h (by simp [encLay]), ?_, ?_, fun h => ?_, ?_, fun h => ⟨inw _ (b2.2 (by dsimp only at h; omega)), b2.1, ?_⟩, fun h => absurd h (by simp [encLay]), rfl⟩
  · dsimp only; rw [p.rd, Nat.add_sub_cancel_left, BitVec.ofNat_toNat, BitVec.setWidth_eq]; exact List.mem_append_left _ (List.mem_map.2 ⟨_, r0, rfl⟩)
  · rw [p.rd]; exact List.mem_append_right _ (by simp [encLay])
  · have h : out = true := h
    rw [p.wr, ite_eq_left h]; refine List.mem_append_right _ (List.mem_singleton.2 ?_)
    simp only [encLay]; congr 1; bv_omega
  · rw [low]; simp only [encLay]; omega
  · rw [low]; simp only [encLay]; omega
  · rw [low]; have := o1 (by dsimp only at h; omega); simp only [encLay]; omega
  · rintro x w ⟨b, hb, h1, h2⟩ hw
    have a1 := p.hi b (List.mem_append_right _ hb); have a2 := p.own b (List.mem_append_right _ hb)
    simp only [Apart] at a2
    refine ⟨⟨⟨b.1, b.2⟩, ?_, ?_⟩, by omega, by rw [low]; simp only [encLay]; omega⟩
    · rw [p.rd]; exact List.mem_append_left _ (List.mem_map.2 ⟨b, hb, rfl⟩)
    · simp only [Region.Contains]; bv_omega
  · rw [low]; have := o2 (by dsimp only at h; omega); simp only [encLay]; omega
theorem Given.mrel (p : Given mem rd wr P args out writes reads) {tab : Nat → Addr} {sym : Nat → Option String} (_ : args.length ≤ 5) :
    MRel (encWorld mem P writes reads tab) (encLay args.length out sym) P.toNat mem (flat mem) (mem.read (P + BitVec.ofNat 64 (8 * args.length)) 8).toNat fun _ => 0 := by
  have phi := p.phi
  refine ⟨fun x _ _ => by simp [flat], fun g hg => ?_, ?_, fun k hk => by simp [encLay] at hk⟩
  · cases g
    case p k => rfl
    all_goals exact absurd hg.2.2 (by simp [encLay])
  · rw [show BitVec.ofNat 64 (P.toNat + (encLay args.length out sym).ret) = P + BitVec.ofNat 64 (8 * args.length) by simp only [encLay]; bv_omega]

/-- What a function leaves: `m` is the memory at the end, as the proof's machine has it. -/
def Leaves (mem mem' : Mem) (P : Addr) (args : List (BitVec 64)) (writes : List (Addr × Nat)) (Q : (Nat → Byte) → Nat → Prop) : Prop :=
  (∃ m, Q m (mem'.readW (P + BitVec.ofNat 64 (8 * args.length)) 64).toNat ∧ ∀ b ∈ writes, ∀ j, j < b.2 → m (b.1.toNat + j) = mem' (b.1 + BitVec.ofNat 64 j)) ∧ Frame mem mem' P args writes
theorem Given.leaves (p : Given mem rd wr P args out writes reads) (ha : args.length ≤ 5) {tab : Nat → Addr} {sym : Nat → Option String} {Q : (Nat → Byte) → Nat → Prop} {m : Nat → Byte} {rt : Nat} {sl : Nat → Nat}
    (q : Q m rt) (same : ∀ a, ¬ Wr (encWorld mem P writes reads tab) a 1 → m a = flat mem a) (h : MRel (encWorld mem P writes reads tab) (encLay args.length out sym) P.toNat mem' m rt sl) :
    Leaves mem mem' P args writes Q := by
  have phi := p.phi
  have b : ∀ x : Addr, ¬ (P.toNat + 8 * args.length ≤ x.toNat ∧ x.toNat < P.toNat + 8 * args.length + 8) → m x.toNat = mem' x := fun x hx =>
    h.bytes x (by simp only [encLay]; omega) (by simp only [encLay]; omega)
  have eP : (P + BitVec.ofNat 64 (8 * args.length)).toNat = P.toNat + 8 * args.length := by simp only [BitVec.toNat_add, BitVec.toNat_ofNat]; omega
  have eA : BitVec.ofNat 64 (P.toNat + 8 * args.length) = P + BitVec.ofNat 64 (8 * args.length) := BitVec.eq_of_toNat_eq (by rw [eP, BitVec.toNat_ofNat]; omega)
  have r : (mem'.readW (P + BitVec.ofNat 64 (8 * args.length)) 64).toNat = rt := by rw [← h.rt, Mem.readW, BitVec.setWidth_eq, ← eA]; rfl
  refine ⟨⟨m, by rw [r]; exact q, fun c hc j hj => ?_⟩, fun x h1 h2 => ?_⟩
  · have o := p.own c (List.mem_append_left _ hc); have i := p.hi c (List.mem_append_left _ hc)
    simp only [Apart] at o
    have e : (c.1 + BitVec.ofNat 64 j).toNat = c.1.toNat + j := by simp only [BitVec.toNat_add, BitVec.toNat_ofNat]; omega
    rw [← b _ (by omega), e]
  · simp only [Region.Contains, BitVec.toNat_sub, eP] at h2
    have := x.isLt
    rw [← b x (by omega), same _ fun w => ?_]
    · simp [flat]
    · have k : ∀ i, (writes.getD i (0, 0)).1.toNat ≤ x.toNat → x.toNat + 1 ≤ (writes.getD i (0, 0)).1.toNat + (writes.getD i (0, 0)).2 → False := fun i h3 h4 => by
        have := h1 _ ((p.wrote i).2 (by omega)); have := (p.wrote i).1
        simp only [Region.Contains, BitVec.toNat_sub] at *; omega
      rcases w with ⟨a, b⟩ | ⟨a, b, _⟩ | ⟨a, b, _⟩
      · exact k 0 a b
      · exact k 1 a b
      · exact k 2 a b
/-- A function that does this on the proof's machine does it on the CPU. -/
theorem Given.runs {C : Cpu} (K : C.Link) {v : C.State} {sym : Nat → Option String} (p : Given (C.mem v) (C.rd v) (C.wr v) (C.sp v + 8) args out writes reads)
    (hw : 1 ≤ writes.length ∧ writes.length ≤ 3) (hr : 1 ≤ reads.length) (ha : args.length ≤ 5)
    {Lab : Type} {code : Lab → List (Ln Lab)} {entry : Lab} (all : K.Whole (encLay args.length out sym) code) (hsp : (C.sp v).toNat + 8 < 2 ^ 64)
    {tab : Nat → Addr} (hs : ∀ k n, sym k = some n → C.syms v n = tab k) {Q : (Nat → Byte) → Nat → Prop}
    (r : ∀ s : St, s.m = flat (C.mem v) → Run code (encWorld (C.mem v) (C.sp v + 8) writes reads tab) (fun t => Q t.m t.rt) (code entry) s) :
    C.Runs (encLay args.length out sym) code (fun t => Leaves (C.mem v) (C.mem t) (C.sp v + 8) args writes Q ∧ C.Kept v t) entry v :=
  K.mono (fun _ ⟨⟨_, _, q, h⟩, e⟩ => ⟨p.leaves ha q.1 q.2 h, e⟩)
    (K.run (sl := fun _ => 0) all (Nat.zero_le _) rfl hsp (p.fixed hw hr ha) (p.mrel ha) (fun k n e => by rw [hs k n e]) fun s h _ => r s h)
end Minlz.Huffman
