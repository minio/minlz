import Minlz.Simd.Count.Sums
import Minlz.Cpu
/-! The functions that count the streams of a chunk and leave the numbers in Go's record of it: what they are given and what they do, on the
proof's machine (`Env` and `Final`), and in Verified Garbage's terms (`Pre` and `Done`). -/
namespace Minlz.Simd.Count
open Minlz.Asm Minlz.Simd
/-- `m` with the numbers of the list stored in the record at `C`, by their offsets. The first one is stored last. -/
def puts (C : Nat) (m : Nat → Byte) : List (Nat × Nat) → Nat → Byte
  | [] => m
  | (k, v) :: L => put (puts C m L) (C + k) 8 (byteOf v)
variable {C : Nat} {m : Nat → Byte}
/-- What is there afterwards. All offsets are multiples of 8. -/
theorem le_puts : ∀ {L : List (Nat × Nat)} {k : Nat}, (∀ p ∈ L, p.1 % 8 = 0 ∧ p.2 < W64) → k % 8 = 0 → le (puts C m L) (C + k) 8 = (L.lookup k).getD (le m (C + k) 8)
  | [], _, _, _ => rfl
  | (j, v) :: L, k, h, hk => by
    have a := h _ (List.mem_cons_self ..); dsimp only at a
    have ih := le_puts (L := L) (fun p hp => h p (List.mem_cons_of_mem _ hp)) hk
    rw [puts, List.lookup]
    by_cases e : k = j
    · subst e; rw [le_put8 a.2]; simp
    · rw [le_off (by omega), ih, beq_false_of_ne e]
theorem puts_off {a : Nat} : ∀ {L : List (Nat × Nat)}, (∀ p ∈ L, a < C + p.1 ∨ C + p.1 + 8 ≤ a) → puts C m L a = m a
  | [], _ => rfl
  | (j, v) :: L, h => by
    have a := h _ (List.mem_cons_self ..); dsimp only at a
    rw [puts, put, ite_eq_right (by omega)]; exact puts_off fun p hp => h p (List.mem_cons_of_mem _ hp)

namespace Record
/-- The record is at `C`, and the stream of `len` bytes at `B`, as the record says. -/
structure Env (W : World) (m0 : Nat → Byte) (g : Part) (C B len : Nat) : Prop where
  xlo : W.xlo = C
  xhi : W.xhi = C + 264
  ctop : C + 264 < 281474976710656
  slo : W.slo = B
  shi : W.shi = B + len
  top : B + len < 281474976710656
  arg : W.args 0 = C
  base : le m0 (C + g.at) 8 = B
  size : le m0 (C + (g.at + 8)) 8 = len
  apart : C + 264 ≤ B ∨ B + len ≤ C
/-- How many bytes to count, and whether the function does it. -/
def num (m0 : Nat → Byte) (g : Part) (C : Nat) : Nat := le m0 (C + g.need) 8
def goes (m0 : Nat → Byte) (g : Part) (C len : Nat) : Prop := (g = .tok ∨ le m0 (C + 224) 8 = g.before) ∧ num m0 g C ≤ len
instance {m0 : Nat → Byte} {g : Part} {C len : Nat} : Decidable (goes m0 g C len) := inferInstanceAs (Decidable (_ ∧ _))
/-- What is in memory at the end. -/
def Final (m0 : Nat → Byte) (g : Part) (C B len : Nat) (m : Nat → Byte) : Prop :=
  (if goes m0 g C len then Tally (fun k => m0 (B + k)) (num m0 g C) (fun k => le m0 (C + k) 8) (fun k => le m (C + k) 8) g else le m (C + 224) 8 = 0) ∧
    ∀ a, (∀ k ∈ g.sets, a < C + k ∨ C + k + 8 ≤ a) → m a = m0 a

variable {m0 : Nat → Byte} {g : Part} {C B len : Nat}
/-- What an end has to show: the function counted, and these are the numbers that it stored. -/
theorem Final.of {L : List (Nat × Nat)} {m : Nat → Byte} (hg : goes m0 g C len) (e : m = puts C m0 L) (hL : ∀ p ∈ L, p.1 ∈ g.sets ∧ p.1 % 8 = 0 ∧ p.2 < W64)
    (t : Tally (fun k => m0 (B + k)) (num m0 g C) (fun k => le m0 (C + k) 8) (fun k => if k % 8 = 0 then (L.lookup k).getD (le m0 (C + k) 8) else le m (C + k) 8) g) : Final m0 g C B len m := by
  refine ⟨?_, fun a ha => ?_⟩
  · rw [ite_eq_left hg]
    have : (fun k => if k % 8 = 0 then (L.lookup k).getD (le m0 (C + k) 8) else le m (C + k) 8) = fun k => le m (C + k) 8 := funext fun k => by
      split
      · rw [e]; exact (le_puts (fun p hp => (hL p hp).2) (by assumption)).symm
      · rfl
    rwa [this] at t
  · rw [e]; exact puts_off fun p hp => ha _ (hL p hp).1
/-- Which it did not, if it stored a 0 only. -/
theorem Final.no {m : Nat → Byte} (hg : ¬ goes m0 g C len) (hs : 224 ∈ g.sets) (e : m = put m0 (C + 224) 8 (byteOf 0)) : Final m0 g C B len m := by
  refine ⟨?_, fun a ha => ?_⟩
  · rw [ite_eq_right hg, e, le_put8 (by decide)]
  · have := ha _ hs; rw [e, put, ite_eq_right (by omega)]

/-- Each number that is stored has its place, and is below 2^64. -/
macro "stored" : tactic => `(tactic| exact ⟨by simp [Part.sets], by dsimp only, by dsimp only; first | omega | (split <;> decide)⟩)
section
variable {m : Nat → Byte} {f : Nat → Byte} {n : Nat}
/-- The four functions, if they count. `e` is the number of escapes that the first one makes of tokens that are not all valid, too. -/
theorem tok_final {e : Nat} {pre : List (Nat × Nat)} (hn : num m0 .tok C = len) (hf : (fun k => m0 (B + k)) = f) (top : len < 281474976710656) (hp : pre = [] ∨ pre = [(224, 0)])
    (he : TokOk f len → e = total (one (· / 4 = 33)) f len) (e64 : e < W64)
    (h : m = puts C m0 ([(224, if TokOk f len then 1 else 0), (184, e), (176, total (one (· % 2 = 0)) f len), (168, total (one (· / 2 % 2 = 1)) f len), (160, total (· / 4) f len)] ++ pre)) : Final m0 .tok C B len m := by
  have b1 := room (· / 4) f (by decide +kernel) len; have b2 := room (one (· / 2 % 2 = 1)) f (by decide +kernel) len; have b3 := evens f len
  refine Final.of ⟨.inl rfl, by rw [hn]; exact Nat.le_refl _⟩ h ?_ ?_
  · intro p q; rcases hp with rfl | rfl <;> simp only [List.cons_append, List.nil_append, List.mem_cons, List.not_mem_nil, or_false] at q
    · rcases q with rfl | rfl | rfl | rfl | rfl <;> stored
    · rcases q with rfl | rfl | rfl | rfl | rfl | rfl <;> stored
  · rw [hf, hn]; rcases hp with rfl | rfl <;> exact ⟨rfl, rfl, rfl, he, rfl⟩
theorem ll_final (hg : goes m0 .ll C len) (hn : num m0 .ll C = n) (hf : (fun k => m0 (B + k)) = f) (top : n < 281474976710656)
    (h : m = puts C m0 [(224, if LLOk f n then 3 else 0), (184, (le m0 (C + 184) 8 + total (one (· = 33)) f n) % W64), (192, total (one (· = 33)) f n), (200, total id f n)]) : Final m0 .ll C B len m := by
  have b1 := room id f (by decide +kernel) n; have b2 := room (one (· = 33)) f (by decide +kernel) n
  refine Final.of hg h ?_ ?_
  · intro p hp; simp only [List.mem_cons, List.not_mem_nil, or_false] at hp; rcases hp with rfl | rfl | rfl | rfl <;> stored
  · rw [hf, hn]; exact ⟨rfl, rfl, rfl, rfl⟩
theorem off_final (hg : goes m0 .off C len) (hn : num m0 .off C = n) (hf : (fun k => m0 (B + k)) = f) (top : n < 281474976710656)
    (h : m = puts C m0 [(224, if SymOk f n then 7 else 0), (216, total symBits f n)]) : Final m0 .off C B len m := by
  have b1 := room (fun s => max (s / 8) 1) f (by decide +kernel) n; have b2 := bits_max f n
  refine Final.of hg h ?_ ?_
  · intro p hp; simp only [List.mem_cons, List.not_mem_nil, or_false] at hp; rcases hp with rfl | rfl <;> stored
  · rw [hf, hn]; exact ⟨rfl, rfl⟩
theorem esc_final (hg : goes m0 .esc C len) (hn : num m0 .esc C = n) (hf : (fun k => m0 (B + k)) = f) (top : n < 281474976710656)
    (h : m = puts C m0 [(224, 15), (208, total id f n)]) : Final m0 .esc C B len m := by
  have b1 := room id f (by decide +kernel) n
  refine Final.of hg h ?_ ?_
  · intro p hp; simp only [List.mem_cons, List.not_mem_nil, or_false] at hp; rcases hp with rfl | rfl <;> stored
  · rw [hf, hn]; exact ⟨rfl, rfl⟩
end
/-- The load of a number of the record, or a store. -/
macro "xf" h:ident : tactic => `(tactic| (
  refine Run.i ?_ ?_
  · run_ok; nw; first | exact .inl (.inr (.inr ⟨by omega, by omega, by omega⟩)) | exact .inr (.inr ⟨by omega, by omega, by omega⟩)
  run_next; nw; try simp only [$h:ident]))

/-! ### In Verified Garbage's terms -/
open VG (Mem Addr Region)
/-- The record at `c` as numbers of 8 bytes, by their offsets. -/
def nums (mem : Mem) (c : Addr) (k : Nat) : Nat := (mem.readW (c + BitVec.ofNat 64 k) 64).toNat
/-- What a function is given, at its first instruction after Go's prologue: its argument, at `P`, is the address `c` of a chunk's record, which
says that the function's stream is the `len` bytes at `b`. It may read the stream and its argument, may read and write the record, and may touch
nothing else. -/
structure Pre (g : Part) (mem : Mem) (rd wr : List Region) (P c b : Addr) (len : Nat) : Prop where
  rd : rd = [⟨b, len⟩, ⟨P, 8⟩]
  wr : wr = [⟨c, 264⟩]
  arg : mem.readW P 64 = c
  base : mem.readW (c + BitVec.ofNat 64 g.at) 64 = b
  size : mem.readW (c + BitVec.ofNat 64 (g.at + 8)) 64 = BitVec.ofNat 64 len
  /-- User addresses. -/
  chi : c.toNat + 264 < 2 ^ 48
  bhi : b.toNat + len < 2 ^ 48
  phi : P.toNat + 16 < 2 ^ 63
  /-- The record, the stream, and the argument with the 8 bytes after it, which are Go's, have no byte in common. -/
  cb : c.toNat + 264 ≤ b.toNat ∨ b.toNat + len ≤ c.toNat
  cP : c.toNat + 264 ≤ P.toNat ∨ P.toNat + 16 ≤ c.toNat
  bP : b.toNat + len ≤ P.toNat ∨ P.toNat + 16 ≤ b.toNat
/-- What holds when it returns. If the function before it accepted its stream, and this stream has as many bytes as the counts say, the record has
what those bytes count for. Otherwise nothing is counted, and the record says so. -/
structure Done (g : Part) (mem mem' : Mem) (c b : Addr) (len : Nat) : Prop where
  counts : if (g = .tok ∨ nums mem c 224 = g.before) ∧ nums mem c g.need ≤ len then Tally (fun i => mem (b + BitVec.ofNat 64 i)) (nums mem c g.need) (nums mem c) (nums mem' c) g
    else nums mem' c 224 = 0
  /-- Only the numbers that the function sets have changed. -/
  frame : ∀ a : Addr, (∀ k ∈ g.sets, ¬ (⟨c + BitVec.ofNat 64 k, 8⟩ : Region).Contains a 1) → mem' a = mem a

variable {mem mem' : Mem} {rd wr : List Region} {P c b : Addr}
def world (P c b : Addr) (len : Nat) : World where
  lo := c.toNat
  hi := c.toNat + 264
  slo := b.toNat
  shi := b.toNat + len
  xlo := c.toNat
  xhi := c.toNat + 264
  args _ := c.toNat
/-- The use of the stack, for vectors of `vec` bytes. -/
def lay (vec : Nat) : Lay := { args := 8, ret := 8, sp := 8, slots := 0, vec, ptrs := true, shx := true, out := false }
theorem Pre.fixed {vec : Nat} (hv : vec = 16 ∨ vec = 32 ∨ vec = 0) (p : Pre g mem rd wr P c b len) : Fixed (world P c b len) (lay vec) P.toNat rd wr := by
  have chi := p.chi; have bhi := p.bhi; have phi := p.phi; have cP := p.cP; have bP := p.bP
  have w : (⟨BitVec.ofNat 64 c.toNat, c.toNat + 264 - c.toNat⟩ : Region) ∈ wr := by rw [p.wr]; simp
  exact ⟨⟨by simp [lay], by simp [lay], by simp [lay, Lay.low], by simp [lay], hv, Nat.zero_le _⟩, ⟨chi, bhi, by simp [world]⟩, by simp only [lay]; omega, by simp [lay, Lay.low], fun _ => by rw [p.rd]; simp [world], by rw [p.rd]; simp [lay], w,
    fun h => absurd h (by simp [world]), fun h => absurd h (by simp [lay]), fun h => absurd h (by simp [lay]), by simp only [lay, Lay.low, world, ite_true]; omega, by simp only [lay, Lay.low, world, ite_true]; omega,
    fun h => absurd h (by simp [world]), fun _ _ h => h.elim, fun _ => ⟨w, chi, by simp only [lay, Lay.low, world, ite_true]; omega⟩, fun h => absurd h (by simp [lay]), rfl, fun h => absurd h (Nat.lt_irrefl 0), ⟨Nat.zero_le _, .inl (Nat.zero_le _)⟩⟩
theorem Pre.mrel {vec : Nat} (p : Pre g mem rd wr P c b len) : MRel (world P c b len) (lay vec) P.toNat mem (flat mem) (mem.read (BitVec.ofNat 64 (P.toNat + 8)) 8).toNat fun _ => 0 := by
  refine ⟨fun x _ _ _ => by simp [flat], fun g hg => ?_, rfl, fun k hk => by simp [lay] at hk, fun _ h => absurd h (Nat.not_lt_zero _)⟩
  cases g
  case p k =>
    obtain rfl : k = 0 := by have := hg.1; simp only [lay, Arg.off] at this; omega
    exact flat_arg p.arg (by simp [Arg.off]) rfl
  all_goals exact absurd hg.2.2 (by simp [lay])
theorem nums_eq {k : Nat} (h : c.toNat + 264 < 2 ^ 48) (hk : k < 264) : nums mem c k = le (flat mem) (c.toNat + k) 8 := (flat_arg rfl (by bv_omega) rfl).symm
theorem Pre.env (p : Pre g mem rd wr P c b len) : Env (world P c b len) (flat mem) g c.toNat b.toNat len := by
  have bhi := p.bhi
  have a : g.at ≤ 72 := by cases g <;> decide
  have h := nums_eq (mem := mem) (k := g.at) p.chi (by omega); have h' := nums_eq (mem := mem) (k := g.at + 8) p.chi (by omega)
  refine ⟨rfl, rfl, p.chi, rfl, rfl, p.bhi, rfl, ?_, ?_, p.cb⟩
  · rw [← h, nums, p.base]
  · rw [← h', nums, p.size, BitVec.toNat_ofNat]; omega
/-- Two memories with the same 8 bytes at `a`. -/
theorem read_bytes {a x : Addr} (h : (mem'.read a 8).toNat = (mem.read a 8).toNat) (ha : a.toNat + 8 < 2 ^ 64) (hx : a.toNat ≤ x.toNat ∧ x.toNat < a.toNat + 8) : mem' x = mem x := by
  have r : ∀ m : Mem, (m.read a 8).toNat = le (flat m) a.toNat 8 := fun m => read_le _ _ _ _ _ fun j hj => by simp [flat, BitVec.ofNat_add]
  rw [r, r] at h
  have j := byte_le (flat mem') a.toNat (w := 8) (j := x.toNat - a.toNat) (by omega)
  rw [h, byte_le _ _ (by omega), show a.toNat + (x.toNat - a.toNat) = x.toNat by omega] at j
  simpa [flat] using j.symm
theorem Pre.done {vec : Nat} (p : Pre g mem rd wr P c b len) {t : St} {sl : Nat → Nat} {rt : Nat} (hr : rt = (mem.read (BitVec.ofNat 64 (P.toNat + 8)) 8).toNat)
    (q : Final (flat mem) g c.toNat b.toNat len t.m ∧ t.rt = rt) (h : MRel (world P c b len) (lay vec) P.toNat mem' t.m t.rt sl) : Done g mem mem' c b len := by
  have chi := p.chi; have phi := p.phi; have cP := p.cP; have bhi := p.bhi
  have by' : ∀ a : Addr, ¬ (P.toNat + 8 ≤ a.toNat ∧ a.toNat < P.toNat + 16) → t.m a.toNat = mem' a := fun a ha =>
    h.bytes a (by simp only [lay]; omega) (by simp only [lay]; omega)
  have n' : ∀ k, k ≤ 256 → nums mem' c k = le t.m (c.toNat + k) 8 := fun k hk => by
    rw [nums, Mem.readW, BitVec.setWidth_eq]
    refine read_le _ _ _ _ _ fun j hj => ?_
    rw [← by' _ (by bv_omega)]; congr 1; bv_omega
  obtain ⟨⟨q1, q2⟩, qr⟩ := q
  have nd : g.need ≤ 184 := by cases g <;> decide
  refine ⟨?_, fun a ha => ?_⟩
  · have f : (fun k => flat mem (b.toNat + k)) = fun i => mem (b + BitVec.ofNat 64 i) := funext fun i => by simp [flat, BitVec.ofNat_add]
    rw [f] at q1
    rw [nums_eq chi (by decide), nums_eq chi (by omega)]
    split
    · next hg =>
      rw [ite_eq_left (show goes (flat mem) g c.toNat len from hg)] at q1
      simp only [num] at q1
      cases g <;> simp only [Tally] at q1 ⊢ <;> simp only [nums_eq (mem := mem) chi (show 184 < 264 by decide), n' _ (show 160 ≤ 256 by decide), n' _ (show 168 ≤ 256 by decide), n' _ (show 176 ≤ 256 by decide),
        n' _ (show 184 ≤ 256 by decide), n' _ (show 192 ≤ 256 by decide), n' _ (show 200 ≤ 256 by decide), n' _ (show 208 ≤ 256 by decide), n' _ (show 216 ≤ 256 by decide), n' _ (show 224 ≤ 256 by decide)] <;> exact q1
    · next hg => rw [ite_eq_right (show ¬ goes (flat mem) g c.toNat len from hg)] at q1; rw [n' _ (by decide)]; exact q1
  · by_cases hx : P.toNat + 8 ≤ a.toNat ∧ a.toNat < P.toNat + 16
    · refine read_bytes (a := BitVec.ofNat 64 (P.toNat + 8)) (h.rt.trans (qr.trans hr)) (by bv_omega) (by bv_omega)
    · rw [← by' a hx, q2 a.toNat fun k hk => ?_]
      · simp [flat]
      · have := ha k hk
        have : k ≤ 224 := by cases g <;> simp [Part.sets] at hk <;> omega
        simp only [Region.Contains] at *; bv_omega
/-- A function that does this on the proof's machine does what `Done` says on the CPU. -/
theorem Pre.runs {C : Cpu} (K : C.Link) {v : C.State} {vec : Nat} (hv : vec = 16 ∨ vec = 32 ∨ vec = 0) (p : Pre g (C.mem v) (C.rd v) (C.wr v) (C.sp v + 8) c b len) {Lab : Type} {code : Lab → List (Ln Lab)} {entry : Lab}
    (all : K.Whole (lay vec) code) (hsp : (C.sp v).toNat + 8 < 2 ^ 64)
    (r : ∀ s : St, s.m = flat (C.mem v) → Run code (world (C.sp v + 8) c b len) (fun t => Final (flat (C.mem v)) g c.toNat b.toNat len t.m ∧ t.rt = s.rt) (code entry) s) :
    C.Runs (lay vec) code (fun t => Done g (C.mem v) (C.mem t) c b len ∧ C.Kept v t) entry v :=
  K.mono (fun _ ⟨⟨_, _, q, h⟩, e⟩ => ⟨p.done rfl q.1 h, e⟩) (K.run (sl := fun _ => 0) all (Nat.zero_le _) rfl hsp (p.fixed hv) p.mrel (fun _ _ e => by cases e) fun s h h' => h' ▸ r s h)
end Record
end Minlz.Simd.Count
