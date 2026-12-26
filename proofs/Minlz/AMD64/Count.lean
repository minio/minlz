import Minlz.Simd.Count.Abi
import Minlz.Simd.Count.AMD64.Whole
import Minlz.Simd.Count.AMD64.Chunk
import Minlz.Simd.Count.AVX512.Whole
import Minlz.Simd.Count.AVX512.Chunk
import Minlz.AMD64.Cpu
/-! The AVX2 and AVX-512 functions that count what the streams of a SIMD block use, proved on Verified Garbage's x86-64 machine. -/
namespace Minlz.AMD64
open Minlz.Asm Minlz.Simd Minlz.Simd.Count

/-- `simdEntStatsAVX2` has its numbers in a table, 32 times each. check/check.py checks it of the table that Go has. -/
def EntTabOk (t : Nat → Nat) : Prop := ∀ r, r < 6 → ∀ j, j < 32 → t (32 * r + j) = [63, 2, 1, 33, 136, 199].getD r 0
instance (t : Nat → Nat) : Decidable (EntTabOk t) := by unfold EntTabOk; infer_instance
def statsSym (g : Fn) (k : Nat) : Option String := if g = .ent ∧ k = 0 then some "simdEntStatsTab" else none
def statsTab (v : cpu.State) (g : Fn) : List (VG.Addr × Nat) := if g = .ent then [(v.syms "simdEntStatsTab", 192)] else []

/-- **minlz's `simdTokStatsAVX2`, `simdLLStatsAVX2`, `simdOffStatsAVX2` and `simdEntStatsAVX2` are right on Verified Garbage's machine.** From any
state that `Pre` allows, with a stream whose length is a multiple of 32, the function returns, no instruction having faulted, and there `Done`
holds. There is no frame, so the arguments begin at 8(SP). -/
theorem simdStats_vg (v : cpu.State) (g : Fn) (b : VG.Addr) (n : Nat) (p : Pre Simd.Count.AMD64.form 32 g v.mem v.rd v.wr (cpu.sp v + 8) b n (statsTab v g))
    (T : g = .ent → EntTabOk fun i => (v.mem (v.syms "simdEntStatsTab" + BitVec.ofNat 64 i)).toNat) (hsp : (cpu.sp v).toNat + 8 < 2 ^ 64) :
    cpu.Runs (lay 32 (statsSym g)) (Simd.Count.AMD64.code g) (fun t => Done Simd.Count.AMD64.form g v.mem (cpu.mem t) (cpu.sp v + 8) b n ∧ cpu.Kept v t) .entry v := by
  have pos := p.pos; have rows := p.rows; have bhi := p.bhi
  obtain ⟨N, rfl⟩ : ∃ N, n = 32 * N := ⟨n / 32, by omega⟩
  refine p.runs link (fun k m e => ?_) (by intro l; cases g <;> cases l <;> decide +kernel) hsp fun s h =>
    Simd.Count.AMD64.run (B := b.toNat) (N := N) g ⟨by omega, by omega, rfl, rfl, p.args.1, p.args.2, rfl⟩ (fun e => ?_) s h
  · simp only [statsSym] at e; split at e
    · next c => obtain ⟨rfl, rfl⟩ := c; cases e; rfl
    · cases e
  · subst e
    have m : ∀ r, r < 6 → ∀ j, j < 32 → flat v.mem ((v.syms "simdEntStatsTab").toNat + 32 * r + j) = BitVec.ofNat 8 ([63, 2, 1, 33, 136, 199].getD r 0) := fun r hr j hj => by
      rw [← T rfl r hr j hj, BitVec.ofNat_toNat, BitVec.setWidth_eq, flat]; congr 1; simp only [BitVec.ofNat_add, BitVec.ofNat_toNat, BitVec.setWidth_eq, BitVec.add_assoc]
    exact ⟨fun k hk => ⟨_, List.mem_singleton.2 rfl, Nat.le_add_right _ _, by dsimp only [world, statsTab]; exact (Nat.add_assoc _ _ _).symm ▸ Nat.add_le_add_left hk _⟩,
      m 0 (by decide), m 1 (by decide), m 2 (by decide), m 3 (by decide), m 4 (by decide), m 5 (by decide)⟩
#print axioms simdStats_vg
/-- **So are `simdTokStatsAVX512`, `simdLLStatsAVX512`, `simdOffStatsAVX512` and `simdEntStatsAVX512`**, for a stream of any length above 0. -/
theorem simdStatsAVX512_vg (v : cpu.State) (g : Fn) (b : VG.Addr) (n : Nat) (p : Pre Simd.Count.AMD64.form 1 g v.mem v.rd v.wr (cpu.sp v + 8) b n) (hsp : (cpu.sp v).toNat + 8 < 2 ^ 64) :
    cpu.Runs (lay 0) (Simd.Count.AVX512.code g) (fun t => Done Simd.Count.AMD64.form g v.mem (cpu.mem t) (cpu.sp v + 8) b n ∧ cpu.Kept v t) .entry v := by
  have pos := p.pos; have bhi := p.bhi
  exact p.runs link (fun _ _ e => by cases e) (by intro l; cases g <;> cases l <;> decide +kernel) hsp fun s h => Simd.Count.AVX512.run (B := b.toNat) g ⟨by omega, by omega, rfl, rfl, p.args.1, p.args.2, rfl⟩ s h
#print axioms simdStatsAVX512_vg

/-- **minlz's `simdCountTokAVX2`, `simdCountLLAVX2`, `simdCountOffcAVX2` and `simdCountEscAVX2` are right on Verified Garbage's machine.** From any
state that `Pre` allows, for a stream of any length, the function returns, no instruction having faulted, and there `Done` holds. -/
theorem simdCount_vg (v : cpu.State) (g : Part) (c b : VG.Addr) (len : Nat) (p : Record.Pre g v.mem v.rd v.wr (cpu.sp v + 8) c b len) (hsp : (cpu.sp v).toNat + 8 < 2 ^ 64) :
    cpu.Runs (Record.lay 32) (Simd.Count.AMD64.Record.code g) (fun t => Record.Done g v.mem (cpu.mem t) c b len ∧ cpu.Kept v t) .entry v :=
  p.runs link (.inr (.inl rfl)) (by intro l; cases g <;> cases l <;> decide +kernel) hsp fun s h => Simd.Count.AMD64.Record.run g p.env s h
#print axioms simdCount_vg
/-- **So are `simdCountTokAVX512`, `simdCountLLAVX512`, `simdCountOffcAVX512` and `simdCountEscAVX512`.** -/
theorem simdCountAVX512_vg (v : cpu.State) (g : Part) (c b : VG.Addr) (len : Nat) (p : Record.Pre g v.mem v.rd v.wr (cpu.sp v + 8) c b len) (hsp : (cpu.sp v).toNat + 8 < 2 ^ 64) :
    cpu.Runs (Record.lay 0) (Simd.Count.AVX512.Record.code g) (fun t => Record.Done g v.mem (cpu.mem t) c b len ∧ cpu.Kept v t) .entry v :=
  p.runs link (.inr (.inr rfl)) (by intro l; cases g <;> cases l <;> decide +kernel) hsp fun s h => Simd.Count.AVX512.Record.run g p.env s h
#print axioms simdCountAVX512_vg
end Minlz.AMD64
