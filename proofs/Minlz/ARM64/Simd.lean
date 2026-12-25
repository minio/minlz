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

theorem ent_whole (f d : Bool) : link.Whole (Ent.lay64 8 simdSym) (Simd.ARM64.ent f d) := by
  intro l; cases f <;> cases d <;> cases l <;> first | decide +kernel | (next o => cases o <;> first | decide +kernel | (next i => revert i; decide +kernel))

/-- **minlz's NEON loops for SIMD blocks with a phrase book are right on Verified Garbage's machine.** From any state that `Ent.Pre` and `Tables` allow, a loop returns, no instruction having
faulted, and there `Ent.Done` holds: it says how many operations it ran, and these did what the spec says, or it reports an error. The loops take 96 from an address in `dst`, so that `dst`
may not be in the first 96 bytes of memory. -/
theorem simdExecEnt_vg (v : cpu.State) (a : Ent.Call) (p : Ent.Pre v.mem v.rd v.wr (cpu.sp v + 8) a [(v.syms "simdOffTabNEON", 2048), (v.syms "simdPermTabNEON", 1056)])
    (T : Tables v.mem (v.syms "simdOffTabNEON") (v.syms "simdPermTabNEON")) (lo : 96 ≤ a.dst.toNat) (hsp : (cpu.sp v).toNat + 8 < 2 ^ 64) :
    cpu.Runs (Ent.lay64 8 simdSym) (Simd.ARM64.ent a.flat a.delta) (fun t => Ent.Done v.mem (cpu.mem t) (cpu.sp v + 8) a ∧ cpu.Kept v t) .entry v := by
  have num : ∀ {x : Nat}, x < 2 ^ 64 → (BitVec.ofNat 64 x).toNat = x := fun h => by rw [BitVec.toNat_ofNat, Nat.mod_eq_of_lt h]
  have t : Simd.ARM64.Tabs (worldOf v.mem (cpu.sp v + 8) a.dst a.dlen a.st (a.tok, a.n + 8) (a.bufs v.mem) [(v.syms "simdOffTabNEON", 2048), (v.syms "simdPermTabNEON", 1056)]) (flat v.mem) := T.tabs
  exact p.runs64 link (ent_whole _ _) hsp (fun | 0, _, h => by cases h; rfl | 1, _, h => by cases h; rfl) ⟨by decide, by decide, by decide, by decide, by decide, by decide⟩
    fun s h => Simd.ARM64.ent_run p.given ⟨t.1, t.2, t.3, t.4, t.5⟩
      ⟨p.arg 1 (show 1 < 13 by decide), (p.arg 7 (show 7 < 13 by decide)).trans (num p.nums.1), p.arg 9 (show 9 < 13 by decide), p.arg 10 (show 10 < 13 by decide), p.arg 11 (show 11 < 13 by decide), lo⟩
      ⟨p.arg 0 (show 0 < 13 by decide), p.arg 2 (show 2 < 13 by decide), p.arg 3 (show 3 < 13 by decide), p.arg 4 (show 4 < 13 by decide), p.arg 5 (show 5 < 13 by decide), p.arg 6 (show 6 < 13 by decide), (p.arg 8 (show 8 < 13 by decide)).trans (num p.nums.2.1),
        (p.arg 12 (show 12 < 13 by decide)).trans (num p.nums.2.2)⟩ rfl rfl ⟨rfl, rfl, rfl⟩ p.st s h
#print axioms simdExecEnt_vg
end Minlz.ARM64
