import Minlz.TCB.ARM64.Abi
import Minlz.Huffman.Abi
import Minlz.Huffman.ARM64.Whole
import Minlz.ARM64.Cpu
/-! The NEON decoder of Huffman blocks, proved on Verified Garbage's arm64 machine. -/
namespace Minlz.ARM64
open Minlz.Asm Minlz.Huffman
open VG (Mem Addr)

instance (merge nat : Nat → Byte) : Decidable (HuffTabOk merge nat) := inferInstanceAs (Decidable (_ ∧ _))
/-- **minlz's `execNEONAsm` is right on Verified Garbage's machine.** From any state that `Pre` and `HuffTables` allow, whatever the steps are, it
returns, no instruction having faulted, and there `Done` holds. There is no frame, so the argument is at 8(SP). -/
theorem execNEON_vg (v : cpu.State) (a : Call) (p : Pre v.mem v.rd v.wr [] 0 (cpu.sp v + 8) a [(v.syms "mergeTab", 8192), (v.syms "natUnpackTab", 512)])
    (T : HuffTables v.mem (v.syms "mergeTab") (v.syms "natUnpackTab")) (hsp : (cpu.sp v).toNat + 8 < 2 ^ 64) :
    cpu.Runs (lay 0 8 16 huffSym) Huffman.ARM64.code (fun t => Done v.mem (cpu.mem t) [] (cpu.sp v + 8) a ∧ cpu.Kept v t) .entry v :=
  p.runs link (slots := 0) (sp := 8) rfl (by whole) hsp (fun | 0, _, h => by cases h; rfl | 1, _, h => by cases h; rfl) (fun s h =>
    Huffman.ARM64.exec_ok p.env
      ⟨fun b _ => tab_ro rfl (by dsimp only; omega), fun b _ => by rw [Nat.add_assoc]; exact tab_ro rfl (by dsimp only; omega),
        fun b j hb hj => by rw [Nat.add_assoc, tab_byte rfl]; exact (T.1 b hb j hj).1,
        fun b j hb hj => by rw [Nat.add_assoc, Nat.add_assoc, tab_byte rfl, ← Nat.add_assoc]; exact (T.1 b hb j hj).2⟩
      ⟨fun d _ => tab_ro rfl (by dsimp only; omega), fun d q i h2 hd hq hi => by rw [Nat.add_assoc, Nat.add_assoc, tab_byte rfl, ← Nat.add_assoc]; exact T.2 d hd h2 q hq i hi⟩
      p.holds h) ⟨by decide, by decide, by decide, by decide, by decide, Nat.zero_le _⟩
#print axioms execNEON_vg
end Minlz.ARM64
