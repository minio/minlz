import Minlz.Simd.Abi
import Minlz.Spec.HuffmanEncode
/-! What a function that encodes Huffman blocks is given, in Verified Garbage's terms, and what it leaves alone: `Given` and `Frame`. -/
namespace Minlz.Huffman
open Minlz.Asm
open VG (Mem Addr Region InRegions)
open Simd (Apart)

/-- What a function is given, at its first instruction after Go's prologue. Its arguments are from `P` on, 8 bytes each, where the arguments of one byte
that are next to each other share 8, of which the rest may be anything. It may read `reads` and its arguments, may read and write `writes` and, if it has a
result, the 8 bytes for it after the arguments and its own frame, `fr`, which is in the `low` bytes below `P`, and may touch nothing else. -/
structure Given (mem : Mem) (rd wr fr : List Region) (low : Nat) (P : Addr) (args : List (BitVec 64)) (out : Bool) (writes reads : List (Addr × Nat)) : Prop where
  rd : rd = reads.map (fun b => ⟨b.1, b.2⟩) ++ [⟨P, 8 * args.length⟩]
  wr : wr = writes.map (fun b => ⟨b.1, b.2⟩) ++ (if out then [⟨P + BitVec.ofNat 64 (8 * args.length), 8⟩] else []) ++ fr
  has : ∀ k (h : k < args.length), mem.readW (P + BitVec.ofNat 64 (8 * k)) 64 = args[k]
  /-- User addresses. -/
  hi : ∀ b ∈ writes ++ reads, b.1.toNat + b.2 < 2 ^ 48
  phi : P.toNat + 8 * args.length + 8 < 2 ^ 63
  plo : low ≤ P.toNat
  /-- What is written is apart from everything else. -/
  apart : writes.Pairwise fun b c => Apart b.1 b.2 c.1 c.2
  sep : ∀ b ∈ writes, ∀ c ∈ reads, Apart b.1 b.2 c.1 c.2
  own : ∀ b ∈ writes ++ reads, b.1.toNat + b.2 + low ≤ P.toNat ∨ P.toNat + (8 * args.length + 8) ≤ b.1.toNat
/-- Nothing has changed but `writes`, the result and the frame. -/
def Frame (mem mem' : Mem) (fr : List Region) (P : Addr) (args : List (BitVec 64)) (writes : List (Addr × Nat)) : Prop :=
  ∀ x : Addr, (∀ b ∈ writes, ¬ (⟨b.1, b.2⟩ : Region).Contains x 1) → ¬ (⟨P + BitVec.ofNat 64 (8 * args.length), 8⟩ : Region).Contains x 1 →
    (∀ r ∈ fr, ¬ r.Contains x 1) → mem' x = mem x

variable {mem mem' : Mem} {rd wr fr : List Region} {low slots sp arr vec : Nat} {P : Addr} {args : List (BitVec 64)} {out : Bool} {writes reads : List (Addr × Nat)}
/-- The world of the proof's machine: up to three buffers that are written, and what is read. -/
@[reducible] def encWorld (mem : Mem) (P : Addr) (writes reads : List (Addr × Nat)) (tab : Nat → Addr) (arr : Nat) : World where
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
  arr := arr
/-- The use of the stack: `n` arguments from `sp` above the stack pointer on, and `slots` slots, of which the first `arr` are an array. -/
@[reducible] def encLay (slots sp arr vec n : Nat) (out : Bool) (sym : Nat → Option String) : Lay := { args := 8 * n, ret := 8 * n, sp, slots, arr, vec, sym, ptrs := true, shx := true, out }

theorem encLay_ok {slots sp arr vec n : Nat} {out : Bool} {sym : Nat → Option String} (hn : n ≤ 12) (hs : slots = 0 ∨ 8 * slots ≤ sp) (hsp : 8 ≤ sp ∧ sp ≤ 4096 ∧ sp % 8 = 0) (hv : vec = 16 ∨ vec = 32 ∨ vec = 0)
    (ha : arr ≤ slots) : (encLay slots sp arr vec n out sym).Ok := ⟨by dsimp only; omega, by dsimp only; omega, by dsimp only [Lay.low]; split <;> omega, hsp, hv, ha⟩
theorem Given.arg (p : Given mem rd wr fr low P args out writes reads) {tab : Nat → Addr} {k : Nat} (h : k < args.length) :
    (encWorld mem P writes reads tab arr).args k = args[k].toNat := by
  have := p.phi; have := p.has k h
  refine flat_arg (A := P + BitVec.ofNat 64 (8 * k)) this ?_ rfl
  apply BitVec.eq_of_toNat_eq; simp [BitVec.toNat_add]
/-- What is known of the buffers that are written. -/
theorem Given.wrote (p : Given mem rd wr fr low P args out writes reads) (k : Nat) :
    (writes.getD k (0, 0)).1.toNat + (writes.getD k (0, 0)).2 < 2 ^ 48 ∧ (0 < (writes.getD k (0, 0)).2 → writes.getD k (0, 0) ∈ writes) := by
  by_cases h : k < writes.length
  · rw [List.getD_eq_getElem?_getD, List.getElem?_eq_getElem h, Option.getD_some]
    exact ⟨p.hi _ (List.mem_append_left _ (List.getElem_mem h)), fun _ => List.getElem_mem h⟩
  · rw [List.getD_eq_getElem?_getD, List.getElem?_eq_none (by omega), Option.getD_none]
    exact ⟨by decide, fun h => absurd h (by decide)⟩
theorem getD_mem {l : List (Addr × Nat)} (h : 1 ≤ l.length) : l.getD 0 (0, 0) ∈ l := by
  cases l with | nil => simp at h | cons a l => simp
/-- And of the first that is only read. -/
theorem Given.read (p : Given mem rd wr fr low P args out writes reads) : (reads.getD 0 (0, 0)).1.toNat + (reads.getD 0 (0, 0)).2 < 2 ^ 48 ∧ (0 < (reads.getD 0 (0, 0)).2 → reads.getD 0 (0, 0) ∈ reads) := by
  cases reads with
  | nil => exact ⟨by decide, fun h => absurd h (by decide)⟩
  | cons b l => exact ⟨p.hi _ (List.mem_append_right _ (by simp)), fun _ => by simp⟩
theorem Given.fixed (p : Given mem rd wr fr low P args out writes reads) (hw : 1 ≤ writes.length ∧ writes.length ≤ 3) {tab : Nat → Addr} {sym : Nat → Option String}
    (ok : (encLay slots sp arr vec args.length out sym).Ok) (hl : (encLay slots sp arr vec args.length out sym).low = low) (hf : 0 < slots → (⟨P - BitVec.ofNat 64 low, 8 * slots⟩ : Region) ∈ fr) :
    Asm.Fixed (encWorld mem P writes reads tab arr) (encLay slots sp arr vec args.length out sym) P.toNat rd wr := by
  have phi := p.phi; have plo := p.plo
  have w0 := getD_mem hw.1
  have b0 := (p.wrote 0).1; have b1 := p.wrote 1; have b2 := p.wrote 2; obtain ⟨c0, r0⟩ := p.read
  have o0 := p.own _ (List.mem_append_left _ w0); have q0 : (reads.getD 0 (0, 0)).1.toNat + (reads.getD 0 (0, 0)).2 + low ≤ P.toNat ∨ P.toNat + (8 * args.length + 8) ≤ (reads.getD 0 (0, 0)).1.toNat := by
    cases reads with | nil => exact .inl (by simpa using plo) | cons b l => exact p.own b (List.mem_append_right _ (by simp))
  have o1 := fun h => p.own _ (List.mem_append_left _ (b1.2 h)); have o2 := fun h => p.own _ (List.mem_append_left _ (b2.2 h))
  have inw : ∀ b ∈ writes, (⟨BitVec.ofNat 64 b.1.toNat, b.1.toNat + b.2 - b.1.toNat⟩ : Region) ∈ wr := fun b hb => by
    rw [p.wr, Nat.add_sub_cancel_left, BitVec.ofNat_toNat, BitVec.setWidth_eq]; exact List.mem_append_left _ (List.mem_append_left _ (List.mem_map.2 ⟨b, hb, rfl⟩))
  refine ⟨ok, ⟨b0, c0, b1.1⟩, by dsimp only; omega, by rw [hl]; exact plo,
    fun h => ?_, ?_, inw _ w0, fun h => inw _ (b1.2 (by dsimp only at h; omega)), fun h => ?_, fun h => ?_, ?_, ?_, fun h => ?_, ?_, fun h => ⟨inw _ (b2.2 (by dsimp only at h; omega)), b2.1, ?_⟩, fun h => absurd h (by simp), rfl, fun h => absurd h (Nat.lt_irrefl 0), ⟨Nat.zero_le _, .inl (Nat.zero_le _)⟩⟩
  · dsimp only; rw [p.rd, Nat.add_sub_cancel_left, BitVec.ofNat_toNat, BitVec.setWidth_eq]; exact List.mem_append_left _ (List.mem_map.2 ⟨_, r0 (by dsimp only at h; omega), rfl⟩)
  · rw [p.rd]; exact List.mem_append_right _ (by simp)
  · have h : out = true := h
    rw [p.wr, ite_eq_left h]; refine List.mem_append_left _ (List.mem_append_right _ (List.mem_singleton.2 ?_))
    dsimp only; congr 1; bv_omega
  · rw [hl, show BitVec.ofNat 64 (P.toNat - low) = P - BitVec.ofNat 64 low by bv_omega, p.wr]; exact List.mem_append_right _ (hf h)
  · rw [hl]; dsimp only; omega
  · rw [hl]; dsimp only; omega
  · rw [hl]; have := o1 (by dsimp only at h; omega); dsimp only; omega
  · rintro x w ⟨b, hb, h1, h2⟩ hw
    have a1 := p.hi b (List.mem_append_right _ hb); have a2 := p.own b (List.mem_append_right _ hb)
    refine ⟨⟨⟨b.1, b.2⟩, ?_, ?_⟩, by omega, by rw [hl]; dsimp only; omega⟩
    · rw [p.rd]; exact List.mem_append_left _ (List.mem_map.2 ⟨b, hb, rfl⟩)
    · simp only [Region.Contains]; bv_omega
  · rw [hl]; have := o2 (by dsimp only at h; omega); dsimp only; omega
theorem Given.mrel (p : Given mem rd wr fr low P args out writes reads) {tab : Nat → Addr} {sym : Nat → Option String} (hl : (encLay slots sp arr vec args.length out sym).low = low) :
    MRel (encWorld mem P writes reads tab arr) (encLay slots sp arr vec args.length out sym) P.toNat mem (flat mem) (mem.read (P + BitVec.ofNat 64 (8 * args.length)) 8).toNat
      fun k => (mem.read (BitVec.ofNat 64 (P.toNat - low + 8 * k)) 8).toNat := by
  have phi := p.phi
  refine ⟨fun x _ _ _ => by simp [flat], fun g hg => ?_, ?_, fun k hk => by rw [hl], fun _ h => absurd h (Nat.not_lt_zero _)⟩
  · cases g
    case p k => rfl
    all_goals exact absurd hg.2.2 (by simp)
  · rw [show BitVec.ofNat 64 (P.toNat + 8 * args.length) = P + BitVec.ofNat 64 (8 * args.length) by bv_omega]

/-- What a function leaves: `m` is the memory at the end, as the proof's machine has it. -/
def Leaves (mem mem' : Mem) (fr : List Region) (P : Addr) (args : List (BitVec 64)) (writes : List (Addr × Nat)) (Q : (Nat → Byte) → Nat → Prop) : Prop :=
  (∃ m, Q m (mem'.readW (P + BitVec.ofNat 64 (8 * args.length)) 64).toNat ∧ ∀ b ∈ writes, ∀ j, j < b.2 → m (b.1.toNat + j) = mem' (b.1 + BitVec.ofNat 64 j)) ∧ Frame mem mem' fr P args writes
theorem Given.leaves (p : Given mem rd wr fr low P args out writes reads) {tab : Nat → Addr} {sym : Nat → Option String} (hl : (encLay slots sp arr vec args.length out sym).low = low) (hs : 8 * slots ≤ low)
    (hf : 0 < slots → (⟨P - BitVec.ofNat 64 low, 8 * slots⟩ : Region) ∈ fr) {Q : (Nat → Byte) → Nat → Prop} {m : Nat → Byte} {rt : Nat} {sl : Nat → Nat} (q : Q m rt)
    (same : ∀ a, ¬ Wr (encWorld mem P writes reads tab arr) a 1 → m a = flat mem a) (h : MRel (encWorld mem P writes reads tab arr) (encLay slots sp arr vec args.length out sym) P.toNat mem' m rt sl) :
    Leaves mem mem' fr P args writes Q := by
  have phi := p.phi; have plo := p.plo
  have b : ∀ x : Addr, ¬ (P.toNat + 8 * args.length ≤ x.toNat ∧ x.toNat < P.toNat + 8 * args.length + 8) → ¬ (P.toNat - low ≤ x.toNat ∧ x.toNat < P.toNat - low + 8 * slots) → m x.toNat = mem' x := fun x hx hy =>
    h.bytes x (by dsimp only; omega) (by rw [hl]; exact hy)
  have fs : ∀ x : Addr, (∀ r ∈ fr, ¬ r.Contains x 1) → ¬ (P.toNat - low ≤ x.toNat ∧ x.toNat < P.toNat - low + 8 * slots) := fun x hx => by
    by_cases c : 0 < slots
    · have := hx _ (hf c); simp only [Region.Contains] at this; bv_omega
    · omega
  have eP : (P + BitVec.ofNat 64 (8 * args.length)).toNat = P.toNat + 8 * args.length := by simp only [BitVec.toNat_add, BitVec.toNat_ofNat]; omega
  have eA : BitVec.ofNat 64 (P.toNat + 8 * args.length) = P + BitVec.ofNat 64 (8 * args.length) := BitVec.eq_of_toNat_eq (by rw [eP, BitVec.toNat_ofNat]; omega)
  have r : (mem'.readW (P + BitVec.ofNat 64 (8 * args.length)) 64).toNat = rt := by rw [← h.rt, Mem.readW, BitVec.setWidth_eq, ← eA]
  refine ⟨⟨m, by rw [r]; exact q, fun c hc j hj => ?_⟩, fun x h1 h2 h3 => ?_⟩
  · have o := p.own c (List.mem_append_left _ hc); have i := p.hi c (List.mem_append_left _ hc)
    have e : (c.1 + BitVec.ofNat 64 j).toNat = c.1.toNat + j := by simp only [BitVec.toNat_add, BitVec.toNat_ofNat]; omega
    rw [← b _ (by omega) (by omega), e]
  · have h3 := fs x h3
    simp only [Region.Contains, BitVec.toNat_sub, eP] at h2
    have := x.isLt
    rw [← b x (by omega) h3, same _ fun w => ?_]
    · simp [flat]
    · have k : ∀ i, (writes.getD i (0, 0)).1.toNat ≤ x.toNat → x.toNat + 1 ≤ (writes.getD i (0, 0)).1.toNat + (writes.getD i (0, 0)).2 → False := fun i h3 h4 => by
        have := h1 _ ((p.wrote i).2 (by omega)); have := (p.wrote i).1
        simp only [Region.Contains, BitVec.toNat_sub] at *; omega
      rcases w with ⟨a, b⟩ | ⟨a, b, _⟩ | ⟨a, b, _⟩
      · exact k 0 a b
      · exact k 1 a b
      · exact k 2 a b
/-- A function that does this on the proof's machine does it on the CPU. Code of amd64 may use the stack pointer as the base of an address. -/
theorem Given.runsSp {C : Cpu} (K : C.Link) {v : C.State} {L : Lay} {sym : Nat → Option String} (hL : L = encLay slots sp arr vec args.length out sym)
    (p : Given (C.mem v) (C.rd v) (C.wr v) (L.frame (C.sp v)) L.low (C.sp v + BitVec.ofNat 64 L.sp) args out writes reads)
    (hw : 1 ≤ writes.length ∧ writes.length ≤ 3) {Lab : Type} {code : Lab → List (Ln Lab)} {entry : Lab} (all : K.Whole L code) (hsp : (C.sp v).toNat + L.sp < 2 ^ 64)
    {tab : Nat → Addr} (hs : ∀ k n, sym k = some n → C.syms v n = tab k) {Q : (Nat → Byte) → Nat → Prop}
    (r : ∀ s : St, s.m = flat (C.mem v) → (C.arch = .amd64 → s.t2 = (C.sp v).toNat) → Run code (encWorld (C.mem v) (C.sp v + BitVec.ofNat 64 L.sp) writes reads tab arr) (fun t => Q t.m t.rt) (code entry) s) (ok : L.Ok) (n : slots ≤ arr + 31 := by decide) :
    C.Runs L code (fun t => Leaves (C.mem v) (C.mem t) (L.frame (C.sp v)) (C.sp v + BitVec.ofNat 64 L.sp) args writes Q ∧ C.Kept v t) entry v := by
  subst hL
  have fr := fun h => Asm.Lay.in_frame (L := encLay slots sp arr vec args.length out sym) (sp := C.sp v) rfl (Nat.zero_le _) h
  exact K.mono (fun _ ⟨⟨_, _, q, h⟩, e⟩ => ⟨p.leaves rfl ok.slots fr q.1 q.2 h, e⟩)
    (K.runSp all (by simpa using n) (fun _ => rfl) rfl hsp (p.fixed hw ok rfl fr) (p.mrel rfl) (fun k n e => by rw [hs k n e]) fun s h _ e => r s h fun x => (e x).1)
theorem Given.runs {C : Cpu} (K : C.Link) {v : C.State} {L : Lay} {sym : Nat → Option String} (hL : L = encLay slots sp arr vec args.length out sym)
    (p : Given (C.mem v) (C.rd v) (C.wr v) (L.frame (C.sp v)) L.low (C.sp v + BitVec.ofNat 64 L.sp) args out writes reads)
    (hw : 1 ≤ writes.length ∧ writes.length ≤ 3) {Lab : Type} {code : Lab → List (Ln Lab)} {entry : Lab} (all : K.Whole L code) (hsp : (C.sp v).toNat + L.sp < 2 ^ 64)
    {tab : Nat → Addr} (hs : ∀ k n, sym k = some n → C.syms v n = tab k) {Q : (Nat → Byte) → Nat → Prop}
    (r : ∀ s : St, s.m = flat (C.mem v) → Run code (encWorld (C.mem v) (C.sp v + BitVec.ofNat 64 L.sp) writes reads tab arr) (fun t => Q t.m t.rt) (code entry) s) (ok : L.Ok) (n : slots ≤ arr + 31 := by decide) :
    C.Runs L code (fun t => Leaves (C.mem v) (C.mem t) (L.frame (C.sp v)) (C.sp v + BitVec.ofNat 64 L.sp) args writes Q ∧ C.Kept v t) entry v :=
  p.runsSp K hL hw all hsp hs (fun s h _ => r s h) ok n
end Minlz.Huffman
