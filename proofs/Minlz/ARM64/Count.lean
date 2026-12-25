import Minlz.Simd.Count.Abi
import Minlz.Simd.Count.ARM64.Whole
import Minlz.Simd.Count.ARM64.Chunk
import Minlz.ARM64.Cpu
/-! The NEON functions that count what the streams of a SIMD block use, proved on Verified Garbage's arm64 machine. -/
namespace Minlz.ARM64
open Minlz.Asm Minlz.Simd Minlz.Simd.Count

/-- **minlz's `simdTokStatsNEON`, `simdLLStatsNEON`, `simdOffStatsNEON` and `simdEntStatsNEON` are right on Verified Garbage's machine.** From any state that `Pre`
allows, with a stream whose length is a multiple of 16, the function returns, no instruction having faulted, and there `Done` holds. There is
no frame, so the arguments begin at 8(SP). -/
theorem simdStats_vg (v : cpu.State) (g : Fn) (b : VG.Addr) (n : Nat) (p : Pre Simd.Count.ARM64.form 16 g v.mem v.rd v.wr (cpu.sp v + 8) b n) (hsp : (cpu.sp v).toNat + 8 < 2 ^ 64) :
    cpu.Runs (lay 16) (Simd.Count.ARM64.code g) (fun t => Done Simd.Count.ARM64.form g v.mem (cpu.mem t) (cpu.sp v + 8) b n ∧ cpu.Kept v t) .entry v := by
  have pos := p.pos; have rows := p.rows; have bhi := p.bhi
  obtain ⟨N, rfl⟩ : ∃ N, n = 16 * N := ⟨n / 16, by omega⟩
  exact p.runs link (fun _ _ e => by cases e) (by intro l; cases g <;> cases l <;> decide +kernel) hsp fun s h =>
    Simd.Count.ARM64.run (B := b.toNat) (N := N) g ⟨by omega, by omega, rfl, rfl, p.args.1, p.args.2, rfl⟩ s h
#print axioms simdStats_vg

/-- **minlz's `simdCountTokNEON`, `simdCountLLNEON`, `simdCountOffcNEON` and `simdCountEscNEON` are right on Verified Garbage's machine.** From any
state that `Pre` allows, for a stream of any length, the function returns, no instruction having faulted, and there `Done` holds. -/
theorem simdCount_vg (v : cpu.State) (g : Part) (c b : VG.Addr) (len : Nat) (p : Record.Pre g v.mem v.rd v.wr (cpu.sp v + 8) c b len) (hsp : (cpu.sp v).toNat + 8 < 2 ^ 64) :
    cpu.Runs (Record.lay 16) (Simd.Count.ARM64.Record.code g) (fun t => Record.Done g v.mem (cpu.mem t) c b len ∧ cpu.Kept v t) .entry v :=
  p.runs link (.inl rfl) (by intro l; cases g <;> cases l <;> decide +kernel) hsp fun s h => Simd.Count.ARM64.Record.run g p.env s h
#print axioms simdCount_vg
end Minlz.ARM64
