import Minlz.Simd.Abi
import Minlz.Simd.AMD64.Whole
import Minlz.AMD64.Sim
/-! The AVX2 loops that run the operations of SIMD blocks, proved on Verified Garbage's x86-64 machine. -/
namespace Minlz.AMD64
open Minlz.Asm Minlz.Simd
open VG hiding Byte
open VG.X86_64 hiding Src Cond

/-- The names of the tables. -/
def simdSym : Nat → Option String | 0 => some "simdOffTab" | 1 => some "simdPatternTab" | _ => none

/-- What the tables hold. `simdOffTab` is a Go variable of 256 numbers of 32 bits: for each offset symbol the first offset, and in the
top byte the number of raw bits. `simdPatternTab` has a row of 32 bytes for each offset up to 32. Byte `j` of a copy from `r` back is
byte `j % r` of the source: the row has that number, or 128 where that is `j` itself. check/check.py checks it of the tables that Go has. -/
def TabOk (off : Nat → Nat) (pat : Nat → Nat → Nat) : Prop :=
  (∀ s, s < 176 → 1 ≤ s → off s = symBase s + symBits s * 2 ^ 24) ∧
  ∀ r, r < 33 → ∀ j, j < 32 → pat r j = 128 ∧ j = (if r = 0 then 0 else j % r) ∨ pat r j < 16 ∧ pat r j = if r = 0 then 0 else j % r
instance (off : Nat → Nat) (pat : Nat → Nat → Nat) : Decidable (TabOk off pat) := inferInstanceAs (Decidable (_ ∧ _))
def Tables (mem : Mem) (off pat : Addr) : Prop :=
  TabOk (fun s => (mem.readW (off + BitVec.ofNat 64 (4 * s)) 32).toNat) (fun r j => (mem (pat + BitVec.ofNat 64 (32 * r + j))).toNat)

theorem simd_all (a : Call) (d e : Bool) : Whole (lay a 24 32 simdSym) (Simd.AMD64.code a.flat d e) := by
  simp only [lay, Call.size]
  generalize a.flat = f
  intro l; cases f <;> cases d <;> cases e <;> cases l <;> decide +kernel

/-- **minlz's AVX2 loops for SIMD blocks are right on Verified Garbage's machine.** From any state that `Pre` and `Tables` allow, a loop
returns, no instruction having faulted, and there `Done` holds. `esc` is whether the loop is one of those that read escapes; the others
are only for chunks that have none. The frame is 8 bytes, below which Go saves BP, so that the arguments begin at 24(SP). -/
theorem simdExec_vg (v : State) (a : Call) (esc : Bool) (p : Pre v.mem v.rd v.wr (v.gpr .rsp + 24) a [(v.syms "simdOffTab", 1024), (v.syms "simdPatternTab", 1056)])
    (T : Tables v.mem (v.syms "simdOffTab") (v.syms "simdPatternTab")) (he : esc = false → (a.fin v.mem).esc = 0) (hsp : (v.gpr .rsp).toNat + 24 < 2 ^ 64) :
    VRun vexec eval (vcode (lay a 24 32 simdSym) (Simd.AMD64.code a.flat a.delta esc)) (fun t => Done v.mem t.mem (v.gpr .rsp + 24) a ∧ t.gpr .rsp = v.gpr .rsp)
      (vcode (lay a 24 32 simdSym) (Simd.AMD64.code a.flat a.delta esc) .entry) v := by
  have E := p.env
  have ho : ∀ b ∈ [(v.syms "simdOffTab", 1024), (v.syms "simdPatternTab", 1056)], b.1.toNat + b.2 < 2 ^ 48 := fun b hb => p.bhi b (List.mem_append_right _ hb)
  have h0 := ho _ (List.mem_cons_self ..); have h1 := ho _ (List.mem_cons_of_mem _ (List.mem_cons_self ..))
  dsimp only at h0 h1
  have T' : Simd.AMD64.Tabs (world v.mem (v.gpr .rsp + 24) a [(v.syms "simdOffTab", 1024), (v.syms "simdPatternTab", 1056)]) (flat v.mem) := by
    refine ⟨fun s hs => ⟨_, List.mem_append_right _ (List.mem_cons_self ..), ?_, ?_⟩, fun s x y => ?_, fun r hr => ⟨_, List.mem_append_right _ (List.mem_cons_of_mem _ (List.mem_cons_self ..)), ?_, ?_⟩, fun r j hr hj => ?_⟩
    · simp [world]
    · simp [world]; omega
    · have q := T.1 s (by omega) x; dsimp only at q
      rw [← q, Mem.readW, BitVec.setWidth_eq]
      exact (read_le _ _ _ _ _ fun j hj => by simp only [flat, world]; congr 1; simp; bv_omega).symm
    · simp [world]
    · simp [world]; omega
    · have := T.2 r (by omega) j hj
      have e : flat v.mem ((v.syms "simdPatternTab").toNat + 32 * r + j) = v.mem (v.syms "simdPatternTab" + BitVec.ofNat 64 (32 * r + j)) := by
        simp only [flat]; congr 1; bv_omega
      simpa only [world, List.getElem?_cons_succ, List.getElem?_cons_zero, Option.getD_some, e, Simd.ix] using this
  refine (run_vg (simd_all a _ _) (Nat.zero_le _) (by rw [BitVec.toNat_add]; exact (Nat.mod_eq_of_lt hsp).symm) (p.fixed (by decide) (.inr rfl)) (p.mrel 24 32 simdSym fun _ => 0) ?_
    (Simd.AMD64.run E (has a v.mem) T' p.args (by have := p.sound; simpa [flat, world] using this) rfl rfl ⟨rfl, rfl, rfl⟩ rfl p.bit he p.st (absSt v a.esc.toNat fun _ => 0) rfl rfl)).mono fun t ⟨u, _, q, g, e⟩ => ⟨p.done q g, e⟩
  intro k n h
  match k, h with
  | 0, h => cases h; rfl
  | 1, h => cases h; rfl
#print axioms simdExec_vg
end Minlz.AMD64
