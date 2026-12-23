import Minlz.Simd.Abi
import Minlz.Simd.ARM64.Whole
import Minlz.ARM64.Sim
/-! The batched NEON loops that run the operations of SIMD blocks, proved on Verified Garbage's arm64 machine. -/
namespace Minlz.ARM64
open Minlz.Asm Minlz.Simd
open VG hiding Byte
open VG.AArch64 hiding Cond eval

/-- The names of the tables. -/
def simdSym : Nat → Option String | 0 => some "simdOffTabNEON" | 1 => some "simdPermTabNEON" | _ => none

/-- What the tables hold. `simdOffTabNEON` is a Go variable of 256 numbers of 64 bits: for each offset symbol a mask of its raw bits, from bit
32 on how many there are, and from bit 40 on the first offset; and 0 for symbol 0. `simdPermTabNEON` has a row of 32 bytes for each offset
up to 32. Byte `j` of a copy from `r` back is byte `j % r` of the source: the row has that number.
check/check.py checks it of the tables that Go has. -/
def TabOk (off : Nat → Nat) (pat : Nat → Nat → Nat) : Prop :=
  off 0 = 0 ∧ (∀ s, s < 176 → 1 ≤ s → off s = 2 ^ symBits s - 1 + symBits s * 2 ^ 32 + symBase s * 2 ^ 40) ∧
  ∀ r, r < 33 → ∀ j, j < 32 → pat r j = if r = 0 then 0 else j % r
instance (off : Nat → Nat) (pat : Nat → Nat → Nat) : Decidable (TabOk off pat) := inferInstanceAs (Decidable (_ ∧ _ ∧ _))
def Tables (mem : Mem) (off pat : Addr) : Prop :=
  TabOk (fun s => (mem.readW (off + BitVec.ofNat 64 (8 * s)) 64).toNat) (fun r j => (mem (pat + BitVec.ofNat 64 (32 * r + j))).toNat)

theorem simd_all (a : Call) (d : Bool) : Whole (lay a 8 16 simdSym) (Simd.ARM64.code a.flat d) := by
  simp only [lay, Call.size]
  generalize a.flat = f
  intro l; cases f <;> cases d <;> cases l <;> first | decide +kernel | (next o => cases o <;> first | decide +kernel | (next i => revert i; decide +kernel))

/-- **minlz's batched NEON loops for SIMD blocks are right on Verified Garbage's machine.** From any state that `Pre` and `Tables` allow, a
loop returns, no instruction having faulted, and there `Done` holds. There is no frame, so the arguments begin at 8(SP). -/
theorem simdExecBatch_vg (v : State) (a : Call) (p : Pre v.mem v.rd v.wr (v.sp + 8) a [(v.syms "simdOffTabNEON", 2048), (v.syms "simdPermTabNEON", 1056)])
    (T : Tables v.mem (v.syms "simdOffTabNEON") (v.syms "simdPermTabNEON")) (hsp : v.sp.toNat + 8 < 2 ^ 64) :
    VRun vexec eval (vcode (lay a 8 16 simdSym) (Simd.ARM64.code a.flat a.delta)) (fun t => Done v.mem t.mem (v.sp + 8) a ∧ Kept v t)
      (vcode (lay a 8 16 simdSym) (Simd.ARM64.code a.flat a.delta) .entry) v := by
  have E := p.env
  have ho : ∀ b ∈ [(v.syms "simdOffTabNEON", 2048), (v.syms "simdPermTabNEON", 1056)], b.1.toNat + b.2 < 2 ^ 48 := fun b hb => p.bhi b (List.mem_append_right _ hb)
  have h0 := ho _ (List.mem_cons_self ..); have h1 := ho _ (List.mem_cons_of_mem _ (List.mem_cons_self ..))
  dsimp only at h0 h1
  have rd8 : ∀ s, s < 256 → le (flat v.mem) ((v.syms "simdOffTabNEON").toNat + 8 * s) 8 = (v.mem.readW (v.syms "simdOffTabNEON" + BitVec.ofNat 64 (8 * s)) 64).toNat := fun s hs => by
    rw [Mem.readW, BitVec.setWidth_eq]
    exact (read_le _ _ _ _ _ fun j hj => by simp only [flat]; congr 1; bv_omega).symm
  have T' : Simd.ARM64.Tabs (world v.mem (v.sp + 8) a [(v.syms "simdOffTabNEON", 2048), (v.syms "simdPermTabNEON", 1056)]) (flat v.mem) := by
    refine ⟨fun s hs => ⟨_, List.mem_append_right _ (List.mem_cons_self ..), ?_, ?_⟩, ?_, fun s x y => ?_, fun r hr => ⟨_, List.mem_append_right _ (List.mem_cons_of_mem _ (List.mem_cons_self ..)), ?_, ?_⟩, fun r j hr hj => ?_⟩
    · simp [world]
    · simp [world]; omega
    · have := (rd8 0 (by decide)).trans (by simpa using T.1); simpa [world] using this
    · have := (rd8 s (by omega)).trans (T.2.1 s (by omega) x); simpa [world] using this
    · simp [world]
    · simp [world]; omega
    · have := T.2.2 r (by omega) j hj
      have e : flat v.mem ((v.syms "simdPermTabNEON").toNat + 32 * r + j) = v.mem (v.syms "simdPermTabNEON" + BitVec.ofNat 64 (32 * r + j)) := by
        simp only [flat]; congr 1; bv_omega
      simpa only [world, List.getElem?_cons_succ, List.getElem?_cons_zero, Option.getD_some, e, Simd.ix] using this
  refine (run_vg (simd_all a _) rfl (by rw [BitVec.toNat_add]; exact (Nat.mod_eq_of_lt hsp).symm) (p.fixed (by decide) (.inl rfl)) (p.mrel 8 16 simdSym fun _ => 0) ?_
    (Simd.ARM64.run E (has a v.mem) T' p.args (by have := p.sound; simpa [flat, world] using this) rfl rfl ⟨rfl, rfl, rfl⟩ rfl p.bit p.st (absSt v a.esc.toNat) rfl rfl)).mono fun t ⟨u, _, q, g, e⟩ => ⟨p.done q g, e⟩
  intro k n h
  match k, h with
  | 0, h => cases h; rfl
  | 1, h => cases h; rfl
#print axioms simdExecBatch_vg
end Minlz.ARM64
