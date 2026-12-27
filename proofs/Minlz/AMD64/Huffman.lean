import Minlz.TCB.AMD64.Abi
import Minlz.Huffman.Abi
import Minlz.Huffman.AMD64.Whole
import Minlz.Huffman.AVX512.Whole
import Minlz.AMD64.Cpu
/-! The decoders of Huffman blocks for AVX2 and AVX-512, proved on Verified Garbage's x86-64 machine, to which `Minlz.AMD64.Avx512` adds the instructions with AVX-512. -/
namespace Minlz.AMD64
open Minlz.Asm Minlz.Huffman
open VG (Mem Addr)

instance (t : Nat → Byte) : Decidable (HuffTabOk t) := Nat.decidableBallLT 9568 fun i _ => t i = Huffman.AMD64.decTab i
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

/-! ### AVX-512 -/
instance (mask per shuf ctrl : Nat → Byte) : Decidable (HuffTabOk512 mask per shuf ctrl) := inferInstanceAs (Decidable (_ ∧ _ ∧ _ ∧ _))
theorem huff_all512 : link.Whole huffLay512 Huffman.AVX512.code := by whole
theorem const_ok {mem : Mem} {P : Addr} {a : Call} {tabs : List (Addr × Nat)} {k n : Nat} {t : Addr} {f : Nat → Byte} (h : tabs[k]? = some (t, n)) (v : ∀ i, i < n → mem (t + BitVec.ofNat 64 i) = f i) :
    Huffman.AVX512.Const (world mem P a tabs) (flat mem) k n f := ⟨fun _ _ l => tab_ro h l, fun i hi => (tab_byte h i).trans (v i hi)⟩

/-- **minlz's `execAVX512Asm` is right on Verified Garbage's machine**, as `execAVX2_vg` says it of `execAVX2Asm`. -/
theorem execAVX512_vg (v : cpu.State) (a : Call) (p : Pre v.mem v.rd v.wr [] 0 (cpu.sp v + 8) a (huffTabs512 v))
    (T : HuffTables512 v.mem (v.syms "decTernMask") (v.syms "decPeriodic") (v.syms "decNatShuf") (v.syms "decNatCtrl")) (hsp : (cpu.sp v).toNat + 8 < 2 ^ 64) :
    cpu.Runs huffLay512 Huffman.AVX512.code (fun t => Done v.mem (cpu.mem t) [] (cpu.sp v + 8) a ∧ cpu.Kept v t) .entry v :=
  p.runs link (L := huffLay512) (slots := 0) (sp := 8) rfl huff_all512 hsp (fun | 0, _, h => by cases h; rfl | 1, _, h => by cases h; rfl | 2, _, h => by cases h; rfl | 3, _, h => by cases h; rfl)
    (fun s h => Huffman.AVX512.exec_ok p.env ⟨const_ok rfl T.1, const_ok rfl T.2.1, const_ok rfl T.2.2.1, const_ok rfl T.2.2.2⟩ p.holds h)
    ⟨by decide, by decide, by decide, by decide, by decide, Nat.zero_le _⟩
#print axioms execAVX512_vg
end Minlz.AMD64
