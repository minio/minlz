import Minlz.Encode.All
import Minlz.Cpu
/-! What an encoder of plain blocks is given, and what it does, in Verified Garbage's terms: `Pre` and `Done` without a dictionary, `Given` and `Did` with one; and
that it is right on a CPU, `Encoder` and `DictEncoder`. -/
namespace Minlz.Encode
open Minlz.Asm
open Minlz.Block (Encodes DictEncodes)
open VG (Addr Region InRegions)
variable {mem : VG.Mem} {rd wr fr : List Region}

/-- What an encoder, such as `encodeFastBlockAsm64K(dst, src []byte, tmp *[8192]byte, s0, r0 int) int`, is given when it is called
without a dictionary, at its first instruction after Go's prologue. Its arguments are at `P`. It may read `src` and its arguments, may
read and write `dst`, `tmp`, its result and its own frame, `fr`, which takes the `low` bytes below `P`, and may touch nothing else. -/
structure Pre (mem : VG.Mem) (rd wr fr : List Region) (low : Nat) (P dst src tmp : Addr) (dlen slen tlen : Nat) : Prop where
  rd : rd = [⟨src, slen⟩, ⟨P, 72⟩]
  wr : wr = ⟨dst, dlen⟩ :: ⟨tmp, tlen⟩ :: ⟨P + 72, 8⟩ :: fr
  a0 : mem.readW P 64 = dst
  a8 : mem.readW (P + 8) 64 = BitVec.ofNat 64 dlen
  a24 : mem.readW (P + 24) 64 = src
  a32 : mem.readW (P + 32) 64 = BitVec.ofNat 64 slen
  a48 : mem.readW (P + 48) 64 = tmp
  /-- There is no dictionary: encoding starts at the first byte, and the offset for a repeat is 1. -/
  s0 : mem.readW (P + 56) 64 = 0
  r0 : mem.readW (P + 64) 64 = 1
  /-- The table is empty. -/
  zero : ∀ i, i < tlen → mem (tmp + BitVec.ofNat 64 i) = 0
  /-- `dst` may be up to 3 bytes shorter than `src`. -/
  room : slen ≤ dlen + 3
  /-- User addresses. -/
  dhi : dst.toNat + dlen < 2 ^ 48
  shi : src.toNat + slen < 2 ^ 48
  thi : tmp.toNat + tlen < 2 ^ 48
  phi : P.toNat + 80 < 2 ^ 63
  plo : low ≤ P.toNat
  /-- `dst`, `src`, `tmp`, and the stack from the frame to the result, are apart. -/
  apart : dst.toNat + dlen ≤ src.toNat ∨ src.toNat + slen ≤ dst.toNat
  apartDT : dst.toNat + dlen ≤ tmp.toNat ∨ tmp.toNat + tlen ≤ dst.toNat
  apartST : src.toNat + slen ≤ tmp.toNat ∨ tmp.toNat + tlen ≤ src.toNat
  apartD : dst.toNat + dlen + low ≤ P.toNat ∨ P.toNat + 80 ≤ dst.toNat
  apartS : src.toNat + slen + low ≤ P.toNat ∨ P.toNat + 80 ≤ src.toNat
  apartT : tmp.toNat + tlen + low ≤ P.toNat ∨ P.toNat + 80 ≤ tmp.toNat

/-- What holds when it returns. -/
structure Done (mem mem' : VG.Mem) (wr : List Region) (P dst src : Addr) (dlen slen : Nat) : Prop where
  /-- The result is 0, or `dst` starts with a block of `src`, and the result is the length of that. -/
  result : mem'.readW (P + 72) 64 = 0 ∨
    ∃ b, Encodes (bytes mem src slen) b ∧ b.length ≤ dlen ∧ mem'.readW (P + 72) 64 = BitVec.ofNat 64 b.length ∧ bytes mem' dst b.length = b
  /-- Nothing has changed but what it may write. -/
  frame : ∀ x : Addr, ¬ InRegions wr x 1 → mem' x = mem x

/-! ### With a dictionary -/
/-- The arguments of an encoder that starts behind the content of a dictionary: `dst`; the content and, right behind it, what is to be encoded; the table; their sizes; how
long the content is; and the offset for a repeat at the start. -/
structure Call where
  (dst src tmp : Addr)
  (dlen slen tlen s0 r0 : Nat)

/-- What an encoder is given then, at its first instruction after Go's prologue. It is as in `Pre`, but for where it starts, the offset for a repeat, and the table, whose
entries have `w` bytes. -/
structure Given (mem : VG.Mem) (rd wr fr : List Region) (low : Nat) (P : Addr) (c : Call) (w : Nat) : Prop where
  rd : rd = [⟨c.src, c.slen⟩, ⟨P, 72⟩]
  wr : wr = ⟨c.dst, c.dlen⟩ :: ⟨c.tmp, c.tlen⟩ :: ⟨P + 72, 8⟩ :: fr
  a0 : mem.readW P 64 = c.dst
  a8 : mem.readW (P + 8) 64 = BitVec.ofNat 64 c.dlen
  a24 : mem.readW (P + 24) 64 = c.src
  a32 : mem.readW (P + 32) 64 = BitVec.ofNat 64 c.slen
  a48 : mem.readW (P + 48) 64 = c.tmp
  a56 : mem.readW (P + 56) 64 = BitVec.ofNat 64 c.s0
  a64 : mem.readW (P + 64) 64 = BitVec.ofNat 64 c.r0
  s0 : c.s0 ≤ c.slen
  /-- The first repeat does not reach before the content. Without content its offset is 1. -/
  r0 : 0 < c.r0 ∧ c.r0 ≤ max c.s0 1
  /-- Each entry of the table is a position before the start, or 0. -/
  tab : ∀ i, w * i + w ≤ c.tlen → (mem.read (c.tmp + BitVec.ofNat 64 (w * i)) w).toNat < max c.s0 1
  /-- `dst` may be up to 3 bytes shorter than what is to be encoded. -/
  room : c.slen - c.s0 ≤ c.dlen + 3
  /-- User addresses. -/
  dhi : c.dst.toNat + c.dlen < 2 ^ 48
  shi : c.src.toNat + c.slen < 2 ^ 48
  thi : c.tmp.toNat + c.tlen < 2 ^ 48
  phi : P.toNat + 80 < 2 ^ 63
  plo : low ≤ P.toNat
  /-- `dst`, `src`, `tmp`, and the stack from the frame to the result, are apart. -/
  apart : c.dst.toNat + c.dlen ≤ c.src.toNat ∨ c.src.toNat + c.slen ≤ c.dst.toNat
  apartDT : c.dst.toNat + c.dlen ≤ c.tmp.toNat ∨ c.tmp.toNat + c.tlen ≤ c.dst.toNat
  apartST : c.src.toNat + c.slen ≤ c.tmp.toNat ∨ c.tmp.toNat + c.tlen ≤ c.src.toNat
  apartD : c.dst.toNat + c.dlen + low ≤ P.toNat ∨ P.toNat + 80 ≤ c.dst.toNat
  apartS : c.src.toNat + c.slen + low ≤ P.toNat ∨ P.toNat + 80 ≤ c.src.toNat
  apartT : c.tmp.toNat + c.tlen + low ≤ P.toNat ∨ P.toNat + 80 ≤ c.tmp.toNat

/-- What holds when it returns. -/
structure Did (mem mem' : VG.Mem) (wr : List Region) (P : Addr) (c : Call) : Prop where
  /-- The result is 0, or `dst` starts with a block of what follows the content, for a decoder that has that content, and the result is the length of the block. -/
  result : mem'.readW (P + 72) 64 = 0 ∨
    ∃ b, DictEncodes ((bytes mem c.src c.slen).take c.s0) c.r0 ((bytes mem c.src c.slen).drop c.s0) b ∧ b.length ≤ c.dlen ∧
      mem'.readW (P + 72) 64 = BitVec.ofNat 64 b.length ∧ bytes mem' c.dst b.length = b
  /-- Nothing has changed but what it may write. -/
  frame : ∀ x : Addr, ¬ InRegions wr x 1 → mem' x = mem x

/-- An encoder's use of the stack: the arguments are `sp` bytes above the stack pointer, and it has `slots` slots of 8 bytes. -/
@[reducible] def lay (sp slots : Nat) : Lay := { args := 72, ret := 72, sp := sp, slots := slots }
/-- The world of the proof's machine. -/
def world (c : Call) : World :=
  { lo := c.dst.toNat, hi := c.dst.toNat + c.dlen, slo := c.src.toNat, shi := c.src.toNat + c.slen, tlo := c.tmp.toNat, thi := c.tmp.toNat + c.tlen, s0 := c.s0, r0 := c.r0 }

variable {P : Addr} {c : Call} {w low sp slots : Nat}
theorem Given.fixed (p : Given mem rd wr fr low P c w) (ok : Lay.Ok (lay sp slots)) (hl : Lay.low (lay sp slots) = low)
    (hf : 0 < slots → ⟨P - BitVec.ofNat 64 low, 8 * slots⟩ ∈ fr) : Fixed (world c) (lay sp slots) P.toNat rd wr := by
  obtain ⟨rfl, rfl, _, _, _, _, _, _, _, _, _, _, _, dhi, shi, thi, phi, plo, a1, a2, a3, a4, a5, a6⟩ := p
  refine ⟨ok, ⟨dhi, shi, thi⟩, phi, by rw [hl]; exact plo, fun _ => by simp [world], by simp, by simp [world], fun _ => by simp [world], fun _ => ?_, fun h => ?_,
    by rw [hl]; simp only [world]; omega, by rw [hl]; simp only [world]; omega, fun _ => by rw [hl]; simp only [world]; omega, fun _ _ h => h.elim, fun h => absurd h (Nat.lt_irrefl 0), fun h => absurd h (by simp [lay]), rfl⟩
  · rw [show BitVec.ofNat 64 (P.toNat + 72) = P + 72 by bv_omega]; simp
  · rw [hl, show BitVec.ofNat 64 (P.toNat - low) = P - BitVec.ofNat 64 low by bv_omega]; simp [hf h]
theorem Given.env (p : Given mem rd wr fr low P c w) {N : Nat} (ht : c.tlen = w * N) (h1 : 16 < c.slen - c.s0) (h2 : c.slen ≤ 8519680) :
    Env (world c) (bytes mem c.src c.slen) w N := by
  obtain ⟨_, _, _, _, _, _, _, _, _, s0, r0, _, room, dhi, shi, thi, phi, plo, a1, a2, a3, a4, a5, a6⟩ := p
  exact ⟨by simp [world, bytes_length], by simp only [world, blen, bytes_length]; omega, by simp [world, ht], by simp only [world, blen, bytes_length]; exact h1,
    by simp [bytes_length, h2], a1, a2, a3, ⟨dhi, shi, thi⟩, by simp only [world, blen, bytes_length]; omega, r0⟩
theorem Given.source (_ : Given mem rd wr fr low P c w) (i : Nat) (h : i < (bytes mem c.src c.slen).length) :
    flat mem ((world c).slo + i) = at' (bytes mem c.src c.slen) i := by
  rw [bytes_length] at h; rw [at', bytes_getD h]; simp [flat, world, BitVec.ofNat_add]
theorem Given.table (p : Given mem rd wr fr low P c w) {N : Nat} (ht : c.tlen = w * N) (i : Nat) (h : i < N) :
    le (flat mem) ((world c).tlo + w * i) w < max (world c).s0 1 := by
  have a1 : w * i + w ≤ w * N := by rw [← Nat.mul_succ]; exact Nat.mul_le_mul_left _ h
  have := p.tab i (by omega)
  rwa [read_le (flat mem) mem w _ ((world c).tlo + w * i) fun j _ => by simp only [flat, world, BitVec.ofNat_add, BitVec.ofNat_toNat, BitVec.setWidth_eq]] at this

theorem Given.mrel (p : Given mem rd wr fr low P c w) (hl : Lay.low (lay sp slots) = low) :
    MRel (world c) (lay sp slots) P.toNat mem (flat mem) ((mem.read (BitVec.ofNat 64 (P.toNat + 72)) 8).toNat)
      fun k => (mem.read (BitVec.ofNat 64 (P.toNat - low + 8 * k)) 8).toNat := by
  obtain ⟨_, _, a0, a8, a24, a32, a48, a56, a64, s0, r0, _, _, dhi, shi, thi, phi, _⟩ := p
  refine ⟨fun a _ _ => by simp [flat], fun g hg => ?_, rfl, fun k hk => by rw [hl]⟩
  cases g <;> simp only [Arg.off, World.arg, world]
  · exact flat_arg a0 (by bv_omega) rfl
  · exact flat_arg a8 (by bv_omega) (by rw [BitVec.toNat_ofNat]; omega)
  · exact flat_arg a24 (by bv_omega) rfl
  · exact flat_arg a32 (by bv_omega) (by rw [BitVec.toNat_ofNat]; omega)
  · exact flat_arg a48 (by bv_omega) rfl
  · exact flat_arg a56 (by bv_omega) (by rw [BitVec.toNat_ofNat]; omega)
  · exact flat_arg a64 (by bv_omega) (by rw [BitVec.toNat_ofNat]; omega)
  · exact absurd hg.2.2 (by simp)

theorem Given.done (p : Given mem rd wr fr low P c w) (hl : Lay.low (lay sp slots) = low)
    (hf : 0 < slots → ⟨P - BitVec.ofNat 64 low, 8 * slots⟩ ∈ fr) (hs : 8 * slots ≤ low) {mem' : VG.Mem} {t : St} {sl : Nat → Nat}
    (q : Fin (world c) (bytes mem c.src c.slen) t ∧ ∀ a, ¬ Wr (world c) a 1 → t.m a = flat mem a)
    (h : MRel (world c) (lay sp slots) P.toNat mem' t.m t.rt sl) : Did mem mem' wr P c := by
  obtain ⟨_, rfl, _, _, _, _, _, _, _, _, _, _, room, dhi, shi, thi, phi, plo, a1, a2, a3, a4, a5, a6⟩ := p
  obtain ⟨q1, q2⟩ := q
  have rt : (mem'.readW (P + 72) 64).toNat = t.rt := by
    rw [← h.rt, VG.Mem.readW, BitVec.setWidth_eq, show P + 72 = BitVec.ofNat 64 (P.toNat + 72) by bv_omega]
  refine ⟨?_, fun x hx => ?_⟩
  · rcases q1 with q1 | ⟨b, e1, e4, e2, e3⟩
    · exact .inl (BitVec.eq_of_toNat_eq (rt.trans q1))
    · simp only [world] at e4 e3
      refine .inr ⟨b, e1, by omega, BitVec.eq_of_toNat_eq (rt.trans (e2.trans ?_)), ?_⟩
      · rw [BitVec.toNat_ofNat]; omega
      apply List.ext_getElem (by rw [bytes_length])
      intro i h1 h2
      have := e3 i h2
      have e : (c.dst + BitVec.ofNat 64 i).toNat = c.dst.toNat + i := by bv_omega
      simp only [bytes, List.getElem_map, List.getElem_range]
      rw [← h.bytes _ (by dsimp only; omega) (by rw [hl]; dsimp only; omega), e]
      simpa [List.getD_eq_getElem?_getD, h2] using this
  · have no : ∀ r ∈ (⟨c.dst, c.dlen⟩ :: ⟨c.tmp, c.tlen⟩ :: ⟨P + 72, 8⟩ :: fr : List Region), ¬ r.Contains x 1 := fun r h1 h2 => hx ⟨r, h1, h2⟩
    have n1 := no _ (List.mem_cons_self ..)
    have n2 := no _ (List.mem_cons_of_mem _ (List.mem_cons_self ..))
    have n3 := no _ (List.mem_cons_of_mem _ (List.mem_cons_of_mem _ (List.mem_cons_self ..)))
    simp only [Region.Contains] at n1 n2 n3
    rw [← h.bytes x (by dsimp only; bv_omega) ?_, q2 _ (by simp only [world, Wr, World.More]; bv_omega)]
    · simp [flat]
    · rw [hl]; dsimp only
      by_cases h0 : 0 < slots
      · have n4 := no _ (List.mem_cons_of_mem _ (List.mem_cons_of_mem _ (List.mem_cons_of_mem _ (hf h0))))
        simp only [Region.Contains] at n4
        bv_omega
      · omega

/-- **An encoder of plain blocks is right on the CPU `C` with a dictionary**: from any state that `Given` allows, if the content and the source are together as long
as the encoder takes, and the source alone is long enough, it returns, no instruction having faulted, and there `Did` holds. -/
def DictEncoder (C : Cpu) (f : Fn) : Prop :=
  ∀ (v : C.State) (c : Call), let L := lay C.enc C.slots; let P := C.sp v + BitVec.ofNat 64 C.enc
    Given (C.mem v) (C.rd v) (C.wr v) (L.frame (C.sp v)) L.low P c f.w → (C.sp v).toNat + C.enc < 2 ^ 64 → c.tlen = f.w * f.N → f.lo ≤ c.slen - c.s0 → c.slen ≤ f.hi →
    C.Runs L (f.code C.arch) (fun t => Did (C.mem v) (C.mem t) (C.wr v) P c ∧ C.Kept v t) f.entry v

theorem DictEncoder.of {C : Cpu} (K : C.Link) {f : Fn} (all : K.Whole (lay C.enc C.slots) (f.code C.arch)) (h : f.Right)
    (ok : (lay C.enc C.slots).Ok) (hs : C.slots ≤ 11) (hf : 16 < f.lo ∧ f.hi ≤ 8519680) : DictEncoder C f := by
  intro v c L P p hsp ht a1 a2
  have fr := fun h => Asm.Lay.in_frame (L := L) (sp := C.sp v) (P := P) rfl (Nat.zero_le _) h
  have l := bytes_length (m := C.mem v) (a := c.src) (n := c.slen)
  exact K.mono (fun t ⟨⟨u, _, q, g⟩, e⟩ => ⟨p.done rfl fr ok.slots q g, e⟩)
    (K.run all (Nat.le_trans hs (show 11 ≤ 0 + 13 by decide)) rfl hsp (p.fixed ok rfl fr) (p.mrel rfl) (fun _ _ h => by cases h)
      fun s hs _ => h _ (p.env ht (by omega) (by omega)) (by simp only [world, blen, l]; exact a1) (by omega) s (hs ▸ p.source) (hs ▸ p.table ht))

/-! ### Without one -/
/-- **An encoder of plain blocks is right on the CPU `C`**: from any state that `Pre` allows, with a source as long as the encoder takes, it
returns, no instruction having faulted, and there `Done` holds. -/
def Encoder (C : Cpu) (f : Fn) : Prop :=
  ∀ (v : C.State) (dst src tmp : Addr) (dlen slen : Nat), let L := lay C.enc C.slots; let P := C.sp v + BitVec.ofNat 64 C.enc
    Pre (C.mem v) (C.rd v) (C.wr v) (L.frame (C.sp v)) L.low P dst src tmp dlen slen (f.w * f.N) → (C.sp v).toNat + C.enc < 2 ^ 64 → f.lo ≤ slen → slen ≤ f.hi →
    C.Runs L (f.code C.arch) (fun t => Done (C.mem v) (C.mem t) (C.wr v) P dst src dlen slen ∧ C.Kept v t) f.entry v

theorem read_zero {m : VG.Mem} {a : Addr} {n : Nat} (h : ∀ i, i < n → m (a + BitVec.ofNat 64 i) = 0) : (m.read a n).toNat = 0 := by
  rw [read_le (fun _ => 0) m n a 0 fun j hj => (h j hj).symm]
  clear h
  induction n with
  | zero => simp only [le]
  | succ n ih => rw [le_succ, show le (fun _ => (0 : Byte)) (0 + 1) n = le (fun _ => 0) 0 n from le_congr fun _ _ => rfl, ih]; rfl
/-- That is the case of a dictionary without content. -/
theorem Pre.given {P dst src tmp : Addr} {dlen slen tlen low w : Nat} (hw : 0 < w) (p : Pre mem rd wr fr low P dst src tmp dlen slen tlen) :
    Given mem rd wr fr low P ⟨dst, src, tmp, dlen, slen, tlen, 0, 1⟩ w := by
  refine ⟨p.rd, p.wr, p.a0, p.a8, p.a24, p.a32, p.a48, p.s0, p.r0, Nat.zero_le _, show 0 < 1 ∧ 1 ≤ max 0 1 by decide, fun i hi => ?_, p.room, p.dhi, p.shi, p.thi, p.phi, p.plo,
    p.apart, p.apartDT, p.apartST, p.apartD, p.apartS, p.apartT⟩
  dsimp only at hi ⊢
  rw [read_zero fun j hj => ?_]
  · decide
  · rw [BitVec.add_assoc, ← BitVec.ofNat_add]; exact p.zero _ (by omega)
theorem _root_.Minlz.Block.DictEncodes.plain {src b : List Byte} (h : DictEncodes [] 1 src b) : Encodes src b := ⟨by rw [← Block.dictDecode_none]; exact h.1, h.2, h.3⟩
theorem DictEncoder.plain {C : Cpu} (K : C.Link) {f : Fn} (hw : 0 < f.w) (h : DictEncoder C f) : Encoder C f := by
  intro v dst src tmp dlen slen L P p hsp a1 a2
  exact K.mono (fun t ⟨⟨r, k⟩, e⟩ => ⟨⟨r.imp id fun ⟨b, e1, e2⟩ => ⟨b, e1.plain, e2⟩, k⟩, e⟩) (h v _ (p.given hw) hsp rfl a1 a2)
theorem DictEncoder.all {C : Cpu} (K : C.Link) (all : ∀ f ∈ encoders, K.Whole (lay C.enc C.slots) (f.code C.arch))
    (ok : (lay C.enc C.slots).Ok := by exact ⟨by decide, by decide, by decide, by decide, .inl rfl, Nat.zero_le _⟩) (hs : C.slots ≤ 11 := by decide) : ∀ f ∈ encoders, DictEncoder C f :=
  fun f hf => .of K (all f hf) (encoders_ok f hf) ok hs ((by every decide : ∀ f ∈ encoders, 16 < f.lo ∧ f.hi ≤ 8519680) f hf)
theorem Encoder.all {C : Cpu} (K : C.Link) (h : ∀ f ∈ encoders, DictEncoder C f) : ∀ f ∈ encoders, Encoder C f :=
  fun f hf => (h f hf).plain K ((by every decide : ∀ f ∈ encoders, 0 < f.w) f hf)
end Minlz.Encode
