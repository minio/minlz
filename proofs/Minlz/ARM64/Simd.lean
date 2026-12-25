import Minlz.Simd.RunAbi
import Minlz.Simd.ARM64.Entry
import Minlz.Simd.ARM64.EntLoop
import Minlz.Simd.EntAbi
import Minlz.ARM64.Cpu
/-! The batched NEON loops that run the operations of SIMD blocks, and those that also check the room for them, proved on Verified Garbage's arm64 machine. -/
namespace Minlz.ARM64
open Minlz.Asm Minlz.Simd
open VG (Mem Addr)

/-- The names of the tables, and what the tables hold. `simdOffTabNEON` is a Go variable of 256 numbers of 64 bits: for each offset symbol a
mask of its raw bits, from bit 32 on how many there are, and from bit 40 on the first offset; and 0 for symbol 0. `simdPermTabNEON` has a
row of 32 bytes for each offset up to 32. Byte `j` of a copy from `r` back is byte `j % r` of the source: the row has that number.
check/check.py checks it of the tables that Go has. -/
def simdSym : Nat → Option String | 0 => some "simdOffTabNEON" | 1 => some "simdPermTabNEON" | _ => none
def TabOk (off : Nat → Nat) (pat : Nat → Nat → Nat) : Prop :=
  off 0 = 0 ∧ (∀ s, s < 176 → 1 ≤ s → off s = 2 ^ symBits s - 1 + symBits s * 2 ^ 32 + symBase s * 2 ^ 40) ∧
  ∀ r, r < 33 → ∀ j, j < 32 → pat r j = if r = 0 then 0 else j % r
instance (off : Nat → Nat) (pat : Nat → Nat → Nat) : Decidable (TabOk off pat) := inferInstanceAs (Decidable (_ ∧ _ ∧ _))
def Tables (mem : Mem) (off pat : Addr) : Prop :=
  TabOk (fun s => (mem.readW (off + BitVec.ofNat 64 (8 * s)) 64).toNat) (fun r j => (mem (pat + BitVec.ofNat 64 (32 * r + j))).toNat)

/-- The tables, as the proof's machine reads them. -/
theorem Tables.tabs {mem : Mem} {off pat P dst st : Addr} {dlen : Nat} {src x : Addr × Nat} {bufs : List (Addr × Nat)} (T : Tables mem off pat) :
    Simd.ARM64.Tabs (worldOf mem P dst dlen st src bufs [(off, 2048), (pat, 1056)] x) (flat mem) := by
  have rd : ∀ i, le (flat mem) ((worldOf mem P dst dlen st src bufs [(off, 2048), (pat, 1056)] x).glob 0 + i) 8 = (mem.readW (off + BitVec.ofNat 64 i) 64).toNat := fun i => by
    rw [Mem.readW, BitVec.setWidth_eq]; exact tab_le (b := (off, 2048)) rfl _ _
  have r0 : ∀ {i w}, i + w ≤ 2048 → (worldOf mem P dst dlen st src bufs [(off, 2048), (pat, 1056)] x).ro ((worldOf mem P dst dlen st src bufs [(off, 2048), (pat, 1056)] x).glob 0 + i) w :=
    fun h => tab_ro (b := (off, 2048)) rfl h
  have r1 : ∀ {i w}, i + w ≤ 1056 → (worldOf mem P dst dlen st src bufs [(off, 2048), (pat, 1056)] x).ro ((worldOf mem P dst dlen st src bufs [(off, 2048), (pat, 1056)] x).glob 1 + i) w :=
    fun h => tab_ro (b := (pat, 1056)) rfl h
  refine ⟨fun _ _ => r0 (by omega), (rd 0).trans T.1, fun s x y => (rd _).trans (T.2.1 s (by omega) x), fun _ _ => r1 (by omega), fun r j hr hj => ?_⟩
  rw [Nat.add_assoc, tab_byte (b := (pat, 1056)) rfl]; exact T.2.2 r (by omega) j hj
theorem simd_all (a : Call) (d : Bool) (hn : a.nraw = none) : link.Whole (lay a 8 16 simdSym) (Simd.ARM64.code false a.flat d) := by
  simp only [lay, Call.size, Call.more, hn, Option.isSome_none, Bool.false_eq_true, ite_false, Nat.add_zero]
  generalize a.flat = f
  intro l; cases f <;> cases d <;> cases l <;> first | decide +kernel | (next o => cases o <;> first | decide +kernel | (next i => revert i; decide +kernel))

/-- **minlz's batched NEON loops for SIMD blocks are right on Verified Garbage's machine.** From any state that `Pre` and `Tables` allow, a
loop returns, no instruction having faulted, and there `Done` holds. There is no frame, so the arguments begin at 8(SP). -/
theorem simdExecBatch_vg (v : cpu.State) (a : Call) (p : Pre v.mem v.rd v.wr (cpu.sp v + 8) a [(v.syms "simdOffTabNEON", 2048), (v.syms "simdPermTabNEON", 1056)])
    (T : Tables v.mem (v.syms "simdOffTabNEON") (v.syms "simdPermTabNEON")) (hn : a.nraw = none) (hsp : (cpu.sp v).toNat + 8 < 2 ^ 64) :
    cpu.Runs (lay a 8 16 simdSym) (Simd.ARM64.code false a.flat a.delta) (fun t => Done v.mem (cpu.mem t) (cpu.sp v + 8) a ∧ cpu.Kept v t) .entry v :=
  p.runs link (simd_all a _ hn) hsp (fun | 0, _, h => by cases h; rfl | 1, _, h => by cases h; rfl)
    (Simd.ARM64.run p.env (has a v.mem) T.tabs (p.args hn) p.sound' rfl rfl ⟨rfl, rfl, rfl⟩ rfl p.bit p.st)
#print axioms simdExecBatch_vg

theorem run_all (f d : Bool) : link.Whole (Run.lay 0 8 16 simdSym) (Simd.ARM64.code true f d) := by
  intro l; cases f <;> cases d <;> cases l <;> first | decide +kernel | (next o => cases o <;> first | decide +kernel | (next i => revert i; decide +kernel))

/-- **minlz's `simdRunNEON`, `simdRunDeltaNEON`, `simdRunFlatNEON` and `simdRunFlatDeltaNEON` are right on Verified Garbage's machine.** They find
out themselves whether the slices have room for the operations. From any state that `Run.Pre` and `Tables` allow, a loop returns, no instruction
having faulted, and there `Run.Done` holds. -/
theorem simdRun_vg (v : cpu.State) (a : Run.Call) (p : Run.Pre v.mem v.rd v.wr [] 0 (cpu.sp v + 8) a [(v.syms "simdOffTabNEON", 2048), (v.syms "simdPermTabNEON", 1056)])
    (T : Tables v.mem (v.syms "simdOffTabNEON") (v.syms "simdPermTabNEON")) (hsp : (cpu.sp v).toNat + 8 < 2 ^ 64) :
    cpu.Runs (Run.lay 0 8 16 simdSym) (Simd.ARM64.code true a.flat a.delta) (fun t => Run.Done v.mem (cpu.mem t) [] (cpu.sp v + 8) a ∧ cpu.Kept v t) .entry v :=
  Run.Pre.runs (L := Run.lay 0 8 16 simdSym) link rfl p (run_all _ _) hsp (fun | 0, _, h => by cases h; rfl | 1, _, h => by cases h; rfl)
    (Simd.ARM64.room_ok p.env T.tabs p.counted' p.zero' p.k0) ⟨by decide, by decide, by decide, by decide, by decide, Nat.zero_le _⟩ (by decide)
#print axioms simdRun_vg

/-- How far the arguments are above the stack pointer, and what of the frame a loop writes to. One that has the content in a buffer of its own has 64 bytes there. -/
@[reducible] def entSp (r : Bool) : Nat := if r then 88 else 8
@[reducible] def entFr (r : Bool) (sp : Addr) : List VG.Region := if r then [⟨sp + 8, 64⟩] else []
@[reducible] def entBuf (r : Bool) : Option (Nat × Nat) := if r then some (2, 8) else none
theorem ent_whole (r f d : Bool) : link.Whole (Ent.lay64 (entSp r) simdSym (entBuf r)) (Simd.ARM64.ent r f d) := by
  intro l; cases r <;> cases f <;> cases d <;> cases l <;> first | decide +kernel | (next o => cases o <;> first | decide +kernel | (next i => revert i; decide +kernel))

/-- **minlz's NEON loops for SIMD blocks with a dictionary or a phrase book are right on Verified Garbage's machine**: `simdExecEnt`, and where `a` has a content in a buffer of its own,
`simdExecReloc`. From any state that `Ent.Pre` and `Tables` allow, a loop returns, no instruction having faulted, and there `Ent.Done` holds: it says how many operations it ran, and
these did what the spec says, or it reports an error. The loops take 96 from an address in the output, so that `dst`, or the content if it were before `dst`, may not begin in the first
96 bytes of memory. -/
theorem simdExecEnt_vg (v : cpu.State) (a : Ent.Call) : let r := a.cont.isSome; let P := cpu.sp v + BitVec.ofNat 64 (entSp r)
    Ent.Pre v.mem v.rd v.wr P a [(v.syms "simdOffTabNEON", 2048), (v.syms "simdPermTabNEON", 1056)] (entFr r (cpu.sp v)) (if r then 80 else 0) → Tables v.mem (v.syms "simdOffTabNEON") (v.syms "simdPermTabNEON") →
    a.cl + 96 ≤ a.dst.toNat → (cpu.sp v).toNat + entSp r < 2 ^ 64 →
    cpu.Runs (Ent.lay64 (entSp r) simdSym (entBuf r)) (Simd.ARM64.ent r a.flat a.delta) (fun t => Ent.Done v.mem (cpu.mem t) P a (entFr r (cpu.sp v)) ∧ cpu.Kept v t) .entry v := by
  intro r P p T lo hsp
  have num : ∀ {x : Nat}, x < 2 ^ 64 → (BitVec.ofNat 64 x).toNat = x := fun h => by rw [BitVec.toNat_ofNat, Nat.mod_eq_of_lt h]
  let x : Addr × Nat := if r then (cpu.sp v + 8, 64) else (0, 0)
  have hr : r = a.cont.isSome := rfl
  have hP : P.toNat = (cpu.sp v).toNat + entSp r := by
    have : entSp r < 2 ^ 64 := by unfold entSp; split <;> decide
    show (cpu.sp v + BitVec.ofNat 64 (entSp r)).toNat = _
    rw [BitVec.toNat_add, BitVec.toNat_ofNat, Nat.mod_eq_of_lt this, Nat.mod_eq_of_lt hsp]
  have low : r = true → P.toNat < 2 ^ 48 ∧ (cpu.sp v + 8).toNat = (cpu.sp v).toNat + 8 := fun h => by
    obtain ⟨c, e⟩ := Option.isSome_iff_exists.1 h
    refine ⟨(p.cont c e).2.2, ?_⟩
    have hs : (cpu.sp v).toNat + entSp r < 2 ^ 64 := hsp
    rw [show entSp r = 88 from if_pos h] at hs; bv_omega
  have eP : r = true → P.toNat = (cpu.sp v).toNat + 88 := fun h => hP.trans (by rw [show entSp r = 88 from if_pos h])
  have eX : r = true → x = (cpu.sp v + 8, 64) := fun h => if_pos h
  have t : Simd.ARM64.Tabs (worldOf v.mem P a.dst a.dlen a.st (a.tok, a.n + 8) (a.bufs v.mem) [(v.syms "simdOffTabNEON", 2048), (v.syms "simdPermTabNEON", 1056)] x) (flat v.mem) := T.tabs
  have C := p.content (K := fun _ _ _ => True) (arr := 0) (x := x) fun h => by
    have h : r = true := by rw [hr]; exact Option.isSome_iff_ne_none.2 h
    have := (low h).2
    have e := eP h
    show x.2 = 64 ∧ P.toNat ≤ x.1.toNat + (if r then 80 else 0) ∧ x.1.toNat + 64 ≤ P.toNat
    rw [eX h, if_pos h]; dsimp only; omega
  have ar := fun k (h : k < 13) => p.arg k (a.lt_args h)
  refine p.runs64 link (x := x) (ent_whole _ _ _) hsp (fun k o h => ?_) (fun | 0, _, h => by cases h; rfl | 1, _, h => by cases h; rfl) (by cases r <;> exact ⟨by decide, by decide, by decide, by decide, by decide, by decide⟩) ?_ ?_
    fun s h => Simd.ARM64.ent_run p.given ⟨t.1, t.2, t.3, t.4, t.5⟩ C
      ⟨ar 1 (by decide), (ar 7 (by decide)).trans (num p.nums.1), ar 9 (by decide), ar 10 (by decide), ar 11 (by decide), by omega, fun _ => rfl⟩
      ⟨ar 0 (by decide), ar 2 (by decide), ar 3 (by decide), ar 4 (by decide), ar 5 (by decide), ar 6 (by decide), (ar 8 (by decide)).trans (num p.nums.2.1), (ar 12 (by decide)).trans (num p.nums.2.2)⟩ (fun h => ?_) rfl rfl ⟨rfl, rfl, rfl⟩ p.st s h
  · have h : entBuf r = some (k, o) := h
    by_cases c : r = true
    · have := (low c).2
      rw [show entBuf r = some (2, 8) from if_pos c] at h
      cases h
      show x.1.toNat = _
      rw [eX c]; exact this
    · rw [show entBuf r = none from if_neg c] at h; cases h
  · intro h
    have h : 0 < x.2 := h
    by_cases c : r = true
    · have := low c; have e := eP c
      show (⟨x.1, x.2⟩ : VG.Region) ∈ entFr r (cpu.sp v) ∧ x.1.toNat + x.2 < 2 ^ 48 ∧ x.1.toNat + x.2 ≤ P.toNat
      rw [eX c, show entFr r (cpu.sp v) = _ from if_pos c]
      exact ⟨List.mem_cons_self .., by dsimp only; omega, by dsimp only; omega⟩
    · rw [show x = (0, 0) from if_neg c] at h; exact absurd h (Nat.lt_irrefl 0)
  · intro q hq y hy
    have hq : q ∈ entFr r (cpu.sp v) := hq
    by_cases c : r = true
    · have := low c; have e := eP c
      rw [show entFr r (cpu.sp v) = _ from if_pos c, List.mem_singleton] at hq
      subst hq
      show P.toNat ≤ y.toNat + (if r then 80 else 0) ∧ y.toNat < P.toNat
      rw [if_pos c]
      simp only [VG.Region.Contains] at hy
      obtain ⟨n, hn⟩ : ∃ n, n = P.toNat := ⟨_, rfl⟩
      rw [← hn] at e this ⊢
      bv_omega
    · rw [show entFr r (cpu.sp v) = _ from if_neg c] at hq; cases hq
  · obtain ⟨c, e⟩ := Option.isSome_iff_exists.1 h
    have l : a.args.length = 15 := by simp [Ent.Call.args, e]
    have q := (p.cont c e).2.1; have dhi := p.dhi
    have a13 := p.arg 13 (by omega); have a14 := p.arg 14 (by omega)
    unfold Ent.Call.ct Ent.Call.cl
    simp only [Ent.Call.args, e] at a13 a14 ⊢
    exact ⟨a13, a14.trans (num (by omega))⟩
#print axioms simdExecEnt_vg
end Minlz.ARM64
