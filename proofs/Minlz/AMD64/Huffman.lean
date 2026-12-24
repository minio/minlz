import Minlz.Huffman.Abi
import Minlz.Huffman.AMD64.Whole
import Minlz.AMD64.Cpu
/-! The AVX2 decoder of Huffman blocks, proved on Verified Garbage's x86-64 machine. -/
namespace Minlz.AMD64
open Minlz.Asm Minlz.Huffman
open VG (Mem Addr)

/-- The name of its table, and what it holds: 9568 bytes, of which `decTab` says what each is. check/check.py checks this of the table that the
assembly has. -/
def huffSym : Nat → Option String | 0 => some "avx2DecTab" | _ => none
def HuffTabOk (t : Nat → Byte) : Prop := ∀ i, i < 9568 → t i = Huffman.AMD64.decTab i
instance (t : Nat → Byte) : Decidable (HuffTabOk t) := Nat.decidableBallLT 9568 fun i _ => t i = Huffman.AMD64.decTab i
def HuffTable (mem : Mem) (t : Addr) : Prop := HuffTabOk fun i => mem (t + BitVec.ofNat 64 i)

/-- The use of the stack: two slots in a frame of 16 bytes, below which Go saves BP, so that the arguments begin at 32(SP). -/
@[reducible] def huffLay : Lay := lay 2 32 32 huffSym
theorem huff_all : link.Whole huffLay Huffman.AMD64.code := by whole

/-- **minlz's `execAVX2Asm` is right on Verified Garbage's machine.** From any state that `Pre` and `HuffTable` allow, whatever the steps are, it
returns, no instruction having faulted, and there `Done` holds. -/
theorem execAVX2_vg (v : cpu.State) (a : Call) (p : Pre v.mem v.rd v.wr (huffLay.frame (cpu.sp v)) huffLay.low (cpu.sp v + BitVec.ofNat 64 huffLay.sp) a [(v.syms "avx2DecTab", 9568)])
    (T : HuffTable v.mem (v.syms "avx2DecTab")) (hsp : (cpu.sp v).toNat + 32 < 2 ^ 64) :
    cpu.Runs huffLay Huffman.AMD64.code (fun t => Done v.mem (cpu.mem t) (huffLay.frame (cpu.sp v)) (cpu.sp v + BitVec.ofNat 64 huffLay.sp) a ∧ cpu.Kept v t) .entry v :=
  p.runs link (slots := 2) (sp := 32) rfl huff_all hsp (fun | 0, _, h => by cases h; rfl) (fun s h =>
    Huffman.AMD64.exec_ok p.env ⟨fun _ _ h => tab_ro rfl h, fun i hi => by rw [tab_byte rfl]; exact T i hi⟩ p.holds h)
    ⟨by decide, by decide, by decide, by decide, by decide, Nat.zero_le _⟩
#print axioms execAVX2_vg
end Minlz.AMD64
