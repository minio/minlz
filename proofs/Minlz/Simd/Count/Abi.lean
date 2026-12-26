import Minlz.Simd.Count.Sums
import Minlz.Cpu
/-! What the functions that count are given, and what they do, in Verified Garbage's terms: `Pre` and `Done`. -/
namespace Minlz.Simd.Count
open Minlz.Asm
open VG (Mem Addr Region InRegions)

/-- The size of the results after the first one: numbers, and the byte `ok`. -/
def more (x : Form) (g : Fn) : Nat := 8 * (g.outs x - 1) + 1
/-- What a function is given, at its first instruction after Go's prologue: the arguments, at `P`, are the address `b` and the length `n` of
a stream, which is above 0 and a multiple of `k`. It may read the stream, the tables `T` and its arguments, and write its results, and may touch
nothing else. -/
structure Pre (x : Form) (k : Nat) (g : Fn) (mem : Mem) (rd wr : List Region) (P b : Addr) (n : Nat) (T : List (Addr × Nat) := []) : Prop where
  rd : rd = [⟨b, n⟩, ⟨P, 16⟩] ++ T.map fun t => ⟨t.1, t.2⟩
  wr : wr = [⟨P + 16, 8⟩, ⟨P + 24, more x g⟩]
  a0 : mem.readW P 64 = b
  a8 : mem.readW (P + 8) 64 = BitVec.ofNat 64 n
  pos : 0 < n
  rows : n % k = 0
  /-- User addresses. -/
  bhi : b.toNat + n < 2 ^ 48
  phi : P.toNat + 72 < 2 ^ 48
  bP : b.toNat + n ≤ P.toNat ∨ P.toNat + 24 + more x g ≤ b.toNat
  tabs : ∀ t ∈ T, t.1.toNat + t.2 < 2 ^ 48 ∧ (t.1.toNat + t.2 ≤ P.toNat ∨ P.toNat + 24 + more x g ≤ t.1.toNat) := by simp
/-- What holds when it returns: its results count the stream, and nothing else has changed. -/
structure Done (x : Form) (g : Fn) (mem mem' : Mem) (P b : Addr) (n : Nat) : Prop where
  counts : Counts x (fun i => mem (b + BitVec.ofNat 64 i)) n (fun k => (mem'.readW (P + 16 + BitVec.ofNat 64 (8 * k)) 64).toNat)
    (mem' (P + 16 + BitVec.ofNat 64 (8 * g.outs x))).toNat g
  frame : ∀ a : Addr, ¬ (⟨P + 16, 8 + more x g⟩ : Region).Contains a 1 → mem' a = mem a

variable {x : Form} {k : Nat} {g : Fn} {mem mem' : Mem} {rd wr : List Region} {P b : Addr} {n : Nat} {T : List (Addr × Nat)} {sym : Nat → Option String}
/-- The results after the first one are the only memory of the proof's machine that may be written. -/
def world (x : Form) (g : Fn) (mem : Mem) (P b : Addr) (n : Nat) (T : List (Addr × Nat) := []) : World where
  lo := P.toNat + 24
  hi := P.toNat + 24 + more x g
  slo := b.toNat
  shi := b.toNat + n
  xlo := P.toNat + 24
  xhi := P.toNat + 24 + more x g
  args k := le (flat mem) (P.toNat + 8 * k) 8
  ro a w := ∃ t ∈ T, t.1.toNat ≤ a ∧ a + w ≤ t.1.toNat + t.2
  glob k := ((T[k]?).getD (0, 0)).1.toNat
def lay (vec : Nat) (sym : Nat → Option String := fun _ => none) : Lay := { sym, args := 16, ret := 16, sp := 8, slots := 0, vec, ptrs := true, res := true }

theorem outs_le : 1 ≤ g.outs x ∧ g.outs x ≤ 6 := by cases g <;> simp [Fn.outs]; split <;> omega
/-- Only so many numbers are looked at. -/
theorem counts_congr {f : Nat → Byte} {r r' : Nat → Nat} {o : Nat} (h : ∀ k, k < g.outs x → r k = r' k) (c : Counts x f n r o g) : Counts x f n r' o g := by
  cases g
  case tok => rw [Counts] at c ⊢; rwa [← h 0 (by simp [Fn.outs]), ← h 1 (by simp [Fn.outs]), ← h 2 (by simp [Fn.outs]), ← h 3 (by simp [Fn.outs])]
  case ll => rw [Counts] at c ⊢; rwa [← h 0 (by simp [Fn.outs]), ← h 1 (by simp [Fn.outs])]
  case off =>
    simp only [Fn.outs] at h; rw [Counts] at c ⊢
    split at h <;> rename_i e
    · rw [ite_eq_left e] at c ⊢; rwa [← h 0 (by decide), ← h 1 (by decide)]
    · rw [ite_eq_right e] at c ⊢; rwa [← h 0 (by decide)]
  case ent =>
    rw [Counts] at c ⊢
    rwa [← h 0 (by simp [Fn.outs]), ← h 1 (by simp [Fn.outs]), ← h 2 (by simp [Fn.outs]), ← h 3 (by simp [Fn.outs]), ← h 4 (by simp [Fn.outs]), ← h 5 (by simp [Fn.outs])]

theorem Pre.fixed (p : Pre x k g mem rd wr P b n T) {vec : Nat} (hv : vec = 16 ∨ vec = 32 ∨ vec = 0) : Fixed (world x g mem P b n T) (lay vec sym) P.toNat rd wr := by
  have bhi := p.bhi; have phi := p.phi; have bP := p.bP; have o := outs_le (x := x) (g := g)
  have m : more x g ≤ 41 := by rw [more]; omega
  have e : BitVec.ofNat 64 (P.toNat + 16) = P + 16 := by bv_omega
  have e' : BitVec.ofNat 64 (P.toNat + 24) = P + 24 := by bv_omega
  have d : (⟨BitVec.ofNat 64 (P.toNat + 24), P.toNat + 24 + more x g - (P.toNat + 24)⟩ : Region) ∈ wr := by
    rw [p.wr, e', Nat.add_sub_cancel_left]; simp
  refine ⟨⟨by simp [lay], by simp [lay], by simp [lay, Lay.low], by simp [lay], hv, Nat.zero_le _⟩, ⟨by simp only [world]; omega, by simp only [world]; omega, by simp [world]⟩, by simp only [lay]; omega, by simp [lay, Lay.low], fun _ => ?_, ?_, d,
    fun h => absurd h (by simp [world]), fun _ => ?_, fun h => absurd h (by simp [lay]), .inr (by simp only [lay, world]; omega), by simp only [lay, Lay.low, world, ite_true]; omega, fun h => absurd h (by simp [world]),
    fun a w ⟨t, ht, h1, h2⟩ hw => ?_, fun _ => ⟨d, by simp only [world]; omega, .inr (by simp only [lay, world]; omega)⟩, fun _ => by simp only [world, lay], rfl, fun h => absurd h (Nat.lt_irrefl 0), ⟨Nat.zero_le _, .inl (Nat.zero_le _)⟩⟩
  · rw [p.rd]; simp [world]
  · rw [p.rd]; simp [lay]
  · rw [p.wr, show (lay vec sym).ret = 16 from rfl, e]; simp
  · obtain ⟨t1, t2⟩ := p.tabs t ht
    refine ⟨⟨⟨t.1, t.2⟩, ?_, ?_⟩, by omega, by simp only [lay, Lay.low, ite_true]; omega⟩
    · rw [p.rd]; exact List.mem_append_right _ (List.mem_map.2 ⟨t, ht, rfl⟩)
    · simp only [Region.Contains]; bv_omega
theorem Pre.mrel (p : Pre x k g mem rd wr P b n T) (vec : Nat) : MRel (world x g mem P b n T) (lay vec sym) P.toNat mem (flat mem) (mem.read (P + 16) 8).toNat fun _ => 0 := by
  have phi := p.phi
  refine ⟨fun x _ _ _ => by simp [flat], fun g hg => ?_, ?_, fun k hk => by simp [lay] at hk, fun _ h => absurd h (Nat.not_lt_zero _)⟩
  · cases g
    case p k => rfl
    all_goals exact absurd hg.2.2 (by simp [lay])
  · rw [show BitVec.ofNat 64 (P.toNat + (lay vec sym).ret) = P + 16 by simp only [lay]; bv_omega]

theorem Pre.done (p : Pre x k g mem rd wr P b n T) {vec : Nat} {t : St} {sl : Nat → Nat}
    (q : Post x g (world x g mem P b n T) (fun i => flat mem (b.toNat + i)) n t) (f : ∀ a, ¬ Wr (world x g mem P b n T) a 1 → t.m a = flat mem a)
    (h : MRel (world x g mem P b n T) (lay vec sym) P.toNat mem' t.m t.rt sl) : Done x g mem mem' P b n := by
  have phi := p.phi; have o := outs_le (x := x) (g := g)
  have by' : ∀ a : Addr, ¬ (P.toNat + 16 ≤ a.toNat ∧ a.toNat < P.toNat + 24) → t.m a.toNat = mem' a := fun a ha =>
    h.bytes a (by simp only [lay]; omega) (by simp only [lay]; omega)
  refine ⟨?_, fun a ha => ?_⟩
  · have e : (fun i => flat mem (b.toNat + i)) = fun i => mem (b + BitVec.ofNat 64 i) := funext fun i => by simp [flat, BitVec.ofNat_add]
    rw [Post, e] at q
    have ok : le t.m ((world x g mem P b n T).xlo + 8 * (g.outs x - 1)) 1 = (mem' (P + 16 + BitVec.ofNat 64 (8 * g.outs x))).toNat := by
      rw [← by' _ (by bv_omega)]; simp only [le, world, Nat.mul_zero, Nat.add_zero]; congr 2; bv_omega
    rw [ok] at q
    refine counts_congr (fun k hk => ?_) q
    cases k with
    | zero => dsimp only; rw [← h.rt, Mem.readW, BitVec.setWidth_eq]; congr 2; simp only [lay]; bv_omega
    | succ k =>
      dsimp only; rw [Mem.readW, BitVec.setWidth_eq]
      refine (read_le _ _ _ _ _ fun j hj => ?_).symm
      rw [← by' _ (by bv_omega)]; congr 1; simp only [world]; bv_omega
  · simp only [Region.Contains] at ha
    have m : more x g ≤ 41 := by rw [more]; omega
    rw [← by' a (by bv_omega), f _ (by simp only [Wr, World.More, world]; bv_omega)]; simp [flat]

/-- A function that counts on the proof's machine does what `Done` says on the CPU. -/
theorem Pre.runs {C : Cpu} (K : C.Link) {v : C.State} {vec : Nat} (p : Pre x k g (C.mem v) (C.rd v) (C.wr v) (C.sp v + 8) b n T)
    {Lab : Type} {code : Lab → List (Ln Lab)} {entry : Lab} (hs : ∀ k n, sym k = some n → (T[k]?).map (·.1) = some (C.syms v n)) (all : K.Whole (lay vec sym) code) (hsp : (C.sp v).toNat + 8 < 2 ^ 64)
    (r : ∀ s : St, s.m = flat (C.mem v) → Run code (world x g (C.mem v) (C.sp v + 8) b n T)
      (Post x g (world x g (C.mem v) (C.sp v + 8) b n T) (fun i => flat (C.mem v) (b.toNat + i)) n) (code entry) s) (hv : vec = 16 ∨ vec = 32 ∨ vec = 0 := by decide) :
    C.Runs (lay vec sym) code (fun t => Done x g (C.mem v) (C.mem t) (C.sp v + 8) b n ∧ C.Kept v t) entry v :=
  K.mono (fun _ ⟨⟨_, _, q, h⟩, e⟩ => ⟨p.done q.1 q.2 h, e⟩) (K.run (sl := fun _ => 0) all (Nat.zero_le _) rfl hsp (p.fixed hv) (p.mrel vec) (fun k n e => by have := hs k n e; simp only [world]; cases h : T[k]? <;> rw [h] at this <;> simp at this ⊢; rw [this]) fun s h _ => r s h)
/-- The arguments, as the code loads them. -/
theorem Pre.args (p : Pre x k g mem rd wr P b n T) : (world x g mem P b n T).args 0 = b.toNat ∧ (world x g mem P b n T).args 1 = n := by
  have phi := p.phi; have bhi := p.bhi
  exact ⟨flat_arg p.a0 (by simp) rfl, flat_arg p.a8 (by bv_omega) (by rw [BitVec.toNat_ofNat]; omega)⟩
end Minlz.Simd.Count
