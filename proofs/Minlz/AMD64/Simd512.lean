import Minlz.AMD64.Simd
import Minlz.Simd.AVX512.Loops
/-! The AVX-512 loops that run the operations of SIMD blocks and check the room for them, proved on Verified Garbage's x86-64 machine, to which `Minlz.AMD64.Avx512`
adds the instructions with AVX-512. -/
namespace Minlz.AMD64
open Minlz.Asm Minlz.Simd
open Minlz.Simd.AVX512 (Esc many)
open VG (Mem Addr)

/-- The names of the tables, and what they hold: `simdOffTab` as for AVX2; `simdPermTab`, whose byte `j` of row `r` is the number of the byte that byte `j` of a copy
from `r` back is of the source; `simdLowByteTab`, which is 4 times 0, 4 times 4, 4 times 8 and 4 times 12; and `simdIotaTab`, the numbers of 32 bits from 0 to 15.
check/check.py checks it of the tables that Go has. -/
def simdSym512 : Nat → Option String | 0 => some "simdOffTab" | 1 => some "simdPermTab" | 2 => some "simdLowByteTab" | 3 => some "simdIotaTab" | _ => none
def TabOk512 (off : Nat → Nat) (perm : Nat → Nat → Nat) (low iota : Nat → Nat) : Prop :=
  (∀ s, s < 176 → 1 ≤ s → off s = symBase s + symBits s * 2 ^ 24) ∧ (∀ r, r < 33 → ∀ j, j < 32 → perm r j = if r = 0 then 0 else j % r) ∧
  (∀ j, j < 16 → low j = j / 4 * 4) ∧ ∀ i, i < 16 → iota i = i
instance (off : Nat → Nat) (perm : Nat → Nat → Nat) (low iota : Nat → Nat) : Decidable (TabOk512 off perm low iota) := inferInstanceAs (Decidable (_ ∧ _ ∧ _ ∧ _))
def Tables512 (mem : Mem) (off perm low iota : Addr) : Prop :=
  TabOk512 (fun s => (mem.readW (off + BitVec.ofNat 64 (4 * s)) 32).toNat) (fun r j => (mem (perm + BitVec.ofNat 64 (32 * r + j))).toNat)
    (fun j => (mem (low + BitVec.ofNat 64 j)).toNat) fun i => (mem.readW (iota + BitVec.ofNat 64 (4 * i)) 32).toNat
@[reducible] def tabs512 (off perm low iota : Addr) : List (Addr × Nat) := [(off, 1024), (perm, 1056), (low, 16), (iota, 64)]

theorem Tables512.tabs {mem : Mem} {off perm low iota P dst st : Addr} {dlen : Nat} {src x : Addr × Nat} {bufs : List (Addr × Nat)} (T : Tables512 mem off perm low iota) :
    Simd.AVX512.Tabs (worldOf mem P dst dlen st src bufs (tabs512 off perm low iota) x) (flat mem) := by
  refine ⟨off_tab rfl T.1, fun r h => tab_ro (b := (perm, 1056)) rfl (by dsimp only; omega), fun r j hr hj => ?_, ?_, fun j hj => ?_, ?_, fun i hi => ?_⟩
  · rw [Nat.add_assoc, tab_byte (b := (perm, 1056)) rfl]; exact T.2.1 r (by omega) j hj
  · exact tab_ro (b := (low, 16)) (i := 0) rfl (Nat.le_refl 16)
  · rw [tab_byte (b := (low, 16)) rfl]; exact BitVec.eq_of_toNat_eq ((T.2.2.1 j hj).trans (by rw [BitVec.toNat_ofNat]; omega))
  · exact tab_ro (b := (iota, 64)) (i := 0) rfl (Nat.le_refl 64)
  · refine (tab_le (b := (iota, 64)) rfl _ _).trans (Eq.trans ?_ (T.2.2.2 i hi))
    show _ = (mem.readW (iota + BitVec.ofNat 64 (4 * i)) 32).toNat
    rw [Mem.readW, BitVec.setWidth_eq]

/-- The use of the stack: 320 bytes of arrays, or 576 in the loops for many escapes, and 13 slots. Above them are BP and the return address. -/
@[reducible] def runLay512 : Esc → Lay | .many => Run.lay 85 696 0 simdSym512 72 | _ => Run.lay 53 440 0 simdSym512 40
theorem run_all512 (f d : Bool) (e : Esc) : link.Whole (runLay512 e) (Simd.AVX512.code f d e) := by
  intro l; cases f <;> cases d <;> cases e <;> cases l <;> decide +kernel

/-- **minlz's twelve `simdRun` loops for AVX-512 are right on Verified Garbage's machine**, as `simdRun_vg` says it of those for AVX2, if the repeat offset in `st` is
less than 2^32: they read no more of it. In Go code it is an offset of the block, less than 2^25, or that of a dictionary, which has at most 128 KB. `esc` is which
loop it is: one that reads no escapes, and runs nothing if the chunk has any, one for few of them, or one for many. -/
theorem simdRun512_vg (v : cpu.State) (a : Run.Call) (esc : Esc) : let L := runLay512 esc; let P := cpu.sp v + BitVec.ofNat 64 L.sp
    let tabs := tabs512 (v.syms "simdOffTab") (v.syms "simdPermTab") (v.syms "simdLowByteTab") (v.syms "simdIotaTab")
    Run.Pre v.mem v.rd v.wr (L.frame (cpu.sp v)) L.low P a tabs → Tables512 v.mem (v.syms "simdOffTab") (v.syms "simdPermTab") (v.syms "simdLowByteTab") (v.syms "simdIotaTab") →
    (v.mem.readW (a.st + 16) 64).toNat < 2 ^ 32 → (cpu.sp v).toNat + L.sp < 2 ^ 64 →
    cpu.Runs L (Simd.AVX512.code a.flat a.delta esc) (fun t => Run.Done v.mem (cpu.mem t) (L.frame (cpu.sp v)) P a ∧ cpu.Kept v t) .entry v := by
  intro L P tabs p T rep hsp
  have all : link.Whole L _ := run_all512 a.flat a.delta esc
  have syms : ∀ k n, simdSym512 k = some n → (tabs[k]?).map (·.1) = some (cpu.syms v n) :=
    fun | 0, _, h => by cases h; rfl | 1, _, h => by cases h; rfl | 2, _, h => by cases h; rfl | 3, _, h => by cases h; rfl
  have rep' : le (flat v.mem) (a.st.toNat + 16) 8 < W32 := by
    have := p.shi; rw [flat_arg (mem := v.mem) (A := a.st + 16) rfl (n := a.st.toNat + 16) (by bv_omega) rfl]; exact rep
  have T' : ∀ arr, Simd.AVX512.Tabs (Run.world v.mem P a tabs arr) (flat v.mem) := fun arr => by
    have t := T.tabs (P := P) (dst := a.dst) (dlen := a.dlen) (st := a.st) (src := (a.tok, a.cap.tok)) (bufs := a.bufs) (x := (a.c, 264))
    exact ⟨⟨t.off, t.top, t.offv⟩, t.pat, t.patv, t.low, t.lowv, t.iota, t.iotav⟩
  have r := fun arr h s h' => Simd.AVX512.room_ok (e := esc) (p.env arr) (T' arr) h rep' p.counted' p.zero' p.k0 s h'
  cases esc
  all_goals exact p.runs link rfl all hsp syms (r _ (Nat.le_of_ble_eq_true rfl)) ⟨by decide, by decide, by decide, by decide, by decide, by decide⟩ (by decide)
#print axioms simdRun512_vg
end Minlz.AMD64
