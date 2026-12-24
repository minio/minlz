import Minlz.Simd.Abi
import Minlz.Simd.AMD64.Whole
import Minlz.AMD64.Cpu
/-! The AVX2 loops that run the operations of SIMD blocks, proved on Verified Garbage's x86-64 machine. -/
namespace Minlz.AMD64
open Minlz.Asm Minlz.Simd
open VG (Mem Addr)

/-- The names of the tables, and what the tables hold. `simdOffTab` is a Go variable of 256 numbers of 32 bits: for each offset symbol the
first offset, and in the top byte the number of raw bits. `simdPatternTab` has a row of 32 bytes for each offset up to 32. Byte `j` of a
copy from `r` back is byte `j % r` of the source: the row has that number, or 128 where that is `j` itself. check/check.py checks it of the
tables that Go has. -/
def simdSym : Nat → Option String | 0 => some "simdOffTab" | 1 => some "simdPatternTab" | _ => none
def TabOk (off : Nat → Nat) (pat : Nat → Nat → Nat) : Prop :=
  (∀ s, s < 176 → 1 ≤ s → off s = symBase s + symBits s * 2 ^ 24) ∧
  ∀ r, r < 33 → ∀ j, j < 32 → pat r j = 128 ∧ j = (if r = 0 then 0 else j % r) ∨ pat r j < 16 ∧ pat r j = if r = 0 then 0 else j % r
instance (off : Nat → Nat) (pat : Nat → Nat → Nat) : Decidable (TabOk off pat) := inferInstanceAs (Decidable (_ ∧ _))
def Tables (mem : Mem) (off pat : Addr) : Prop :=
  TabOk (fun s => (mem.readW (off + BitVec.ofNat 64 (4 * s)) 32).toNat) (fun r j => (mem (pat + BitVec.ofNat 64 (32 * r + j))).toNat)

/-- The tables, as the proof's machine reads them. -/
theorem Tables.tabs {mem : Mem} {off pat P dst st : Addr} {dlen : Nat} {src x : Addr × Nat} {bufs : List (Addr × Nat)} (T : Tables mem off pat) :
    Simd.AMD64.Tabs (worldOf mem P dst dlen st src bufs [(off, 1024), (pat, 1056)] x) (flat mem) := by
  have rd : ∀ i, le (flat mem) ((worldOf mem P dst dlen st src bufs [(off, 1024), (pat, 1056)] x).glob 0 + i) 4 = (mem.readW (off + BitVec.ofNat 64 i) 32).toNat := fun i => by
    rw [Mem.readW, BitVec.setWidth_eq]; exact tab_le (b := (off, 1024)) rfl _ _
  have r0 : ∀ {i w}, i + w ≤ 1024 → (worldOf mem P dst dlen st src bufs [(off, 1024), (pat, 1056)] x).ro ((worldOf mem P dst dlen st src bufs [(off, 1024), (pat, 1056)] x).glob 0 + i) w :=
    fun h => tab_ro (b := (off, 1024)) rfl h
  have r1 : ∀ {i w}, i + w ≤ 1056 → (worldOf mem P dst dlen st src bufs [(off, 1024), (pat, 1056)] x).ro ((worldOf mem P dst dlen st src bufs [(off, 1024), (pat, 1056)] x).glob 1 + i) w :=
    fun h => tab_ro (b := (pat, 1056)) rfl h
  refine ⟨fun _ _ => r0 (by omega), fun s x y => (rd _).trans (T.1 s (by omega) x), fun _ _ => r1 (by omega), fun r j hr hj => ?_⟩
  rw [Nat.add_assoc, tab_byte (b := (pat, 1056)) rfl]; exact T.2 r (by omega) j hj

theorem simd_all (a : Call) (d e : Bool) : link.Whole (lay a 24 32 simdSym) (Simd.AMD64.code a.flat d e) := by
  simp only [lay, Call.size]
  generalize a.flat = f
  intro l; cases f <;> cases d <;> cases e <;> cases l <;> decide +kernel

/-- **minlz's AVX2 loops for SIMD blocks are right on Verified Garbage's machine.** From any state that `Pre` and `Tables` allow, a loop
returns, no instruction having faulted, and there `Done` holds. `esc` is whether the loop is one of those that read escapes; the others
are only for chunks that have none. The frame is 8 bytes, below which Go saves BP, so that the arguments begin at 24(SP). -/
theorem simdExec_vg (v : cpu.State) (a : Call) (esc : Bool) (p : Pre v.mem v.rd v.wr (cpu.sp v + 24) a [(v.syms "simdOffTab", 1024), (v.syms "simdPatternTab", 1056)])
    (T : Tables v.mem (v.syms "simdOffTab") (v.syms "simdPatternTab")) (he : esc = false → (a.fin v.mem).esc = 0) (hsp : (cpu.sp v).toNat + 24 < 2 ^ 64) :
    cpu.Runs (lay a 24 32 simdSym) (Simd.AMD64.code a.flat a.delta esc) (fun t => Done v.mem (cpu.mem t) (cpu.sp v + 24) a ∧ cpu.Kept v t) .entry v :=
  p.runs link (simd_all a _ _) hsp (fun | 0, _, h => by cases h; rfl | 1, _, h => by cases h; rfl)
    (Simd.AMD64.run p.env (has a v.mem) T.tabs p.args p.sound' rfl rfl ⟨rfl, rfl, rfl⟩ rfl p.bit he p.st)
#print axioms simdExec_vg
end Minlz.AMD64
