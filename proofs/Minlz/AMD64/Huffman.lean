import Minlz.Huffman.Abi
import Minlz.Huffman.AMD64.Whole
import Minlz.Huffman.AVX512.Whole
import Minlz.AMD64.Cpu
/-! The decoders of Huffman blocks for AVX2 and AVX-512, proved on Verified Garbage's x86-64 machine, to which `Minlz.AMD64.Avx512` adds the instructions with AVX-512. -/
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

/-! ### AVX-512 -/
/-- The names of its tables, and what they hold: the masks `2 ^ n - 1` for `n` from 6 down to 1, 4 times each; for 2 to 5 bits the numbers from 0 on,
again and again; and for natural codes of 2 to 7 bits which bytes to move to each quadword, and where the codes begin in it. check/check.py checks
this of the tables that the assembly has. -/
def huffSym512 : Nat → Option String | 0 => some "decTernMask" | 1 => some "decPeriodic" | 2 => some "decNatShuf" | 3 => some "decNatCtrl" | _ => none
def HuffTabOk512 (mask per shuf ctrl : Nat → Byte) : Prop :=
  (∀ i, i < 24 → mask i = Huffman.AVX512.masks i) ∧ (∀ i, i < 256 → per i = Huffman.AVX512.periodic i) ∧ (∀ i, i < 384 → shuf i = Huffman.AVX512.natShuf i) ∧
  ∀ i, i < 48 → ctrl i = Huffman.AVX512.natCtrl i
instance (mask per shuf ctrl : Nat → Byte) : Decidable (HuffTabOk512 mask per shuf ctrl) := inferInstanceAs (Decidable (_ ∧ _ ∧ _ ∧ _))
def HuffTables512 (mem : Mem) (mask per shuf ctrl : Addr) : Prop :=
  HuffTabOk512 (fun i => mem (mask + BitVec.ofNat 64 i)) (fun i => mem (per + BitVec.ofNat 64 i)) (fun i => mem (shuf + BitVec.ofNat 64 i)) fun i => mem (ctrl + BitVec.ofNat 64 i)
@[reducible] def huffTabs512 (v : cpu.State) : List (Addr × Nat) := [(v.syms "decTernMask", 24), (v.syms "decPeriodic", 256), (v.syms "decNatShuf", 384), (v.syms "decNatCtrl", 48)]

/-- It has no frame. -/
@[reducible] def huffLay512 : Lay := lay 0 8 0 huffSym512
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
