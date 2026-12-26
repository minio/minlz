import Minlz.Link
import VerifiedGarbage.TCB.AArch64.Isa
/-! Verified Garbage's arm64 machine: its `State`, `exec` and `eval`, unmodified. It has every condition of a branch that the code has.
Trusted here: the instructions it does not have (`VI`), from the Arm Architecture Reference Manual (DDI 0487, C6.2), and `own` and `trans`, which name the instructions of the steps of `Minlz.Machine`. That the names are right is checked again
by check/check.py, which compares them with the machine code. `Minlz.Machine` is only a means of proof. -/
namespace Minlz.ARM64
open Minlz.Asm
open VG hiding Byte
open VG.AArch64 hiding Cond

/-- Verified Garbage's instructions, and the ones it lacks: forms of 32 bits of instructions that it has in 64. -/
inductive VI
  | vg (i : Instr)
  /-- `orr wd, wn, #imm` and `eor wd, wn, #imm`: ORR and EOR (immediate), 32-bit, of the bitmask that the fields encode, as for `andImm32`. -/
  | orrImm32 (d n : Reg) (immr imms : Nat) | eorImm32 (d n : Reg) (immr imms : Nat)
  /-- `neg wd, wm`: SUB (shifted register) from the zero register, 32-bit. -/
  | neg32 (d m : Reg)
  /-- `ldr wt, [sp, #off]` and `str wt, [sp, #off]`: LDR and STR (immediate), 32-bit, unsigned offset. -/
  | ldrSp32 (t : Reg) (off : Nat) | strSp32 (t : Reg) (off : Nat)
def vexec : VI → State → Option State
  | .vg i, s => exec i s
  | .orrImm32 d n r i, s => if decodeBitMaskValid 0 r i then some (s.write .w d (s.read .w n ||| (decodeBitMask 0 r i).setWidth 32)) else none
  | .eorImm32 d n r i, s => if decodeBitMaskValid 0 r i then some (s.write .w d (s.read .w n ^^^ (decodeBitMask 0 r i).setWidth 32)) else none
  | .neg32 d m, s => some (s.write .w d (-s.read .w m))
  | .ldrSp32 t off, s => if off % 4 = 0 ∧ off < 16384 then (s.load (s.sp + BitVec.ofNat 64 off) 4).map fun v => s.write .w t v else none
  | .strSp32 t off, s => if off % 4 = 0 ∧ off < 16384 then s.store (s.sp + BitVec.ofNat 64 off) 4 (s.read .w t) else none

/-- `f0` to `f4` and the first of `g`, which are slots of the stack on amd64, are registers here. `slot` has the others. -/
def reg : R → Option Reg
  | .ax => some .x0 | .cx => some .x1 | .dx => some .x2 | .bx => some .x3 | .si => some .x5 | .di => some .x6 | .r8 => some .x7
  | .r9 => some .x8 | .r10 => some .x9 | .r11 => some .x10 | .r12 => some .x11 | .r13 => some .x12 | .r14 => some .x13
  | .r15 => some .x14 | .t1 => some .x15 | .t2 => some .x16 | .bp => none
  | .f0 => some .x21 | .f1 => some .x22 | .f2 => some .x19 | .f3 => some .x20 | .f4 => some .x23
  | .g 0 => some .x4 | .g 1 => some .x24 | .g 2 => some .x25 | .g 3 => some .x26 | .g 4 => some .x17 | .g _ => none
/-- Which slot `g 5` is: the last one. An encoder of SIMD blocks with a dictionary has 12 slots, and there `g 6` is behind it. The others of `g` come below it, from there down. -/
@[reducible] def last (L : Lay) : Nat := if L.slots = 12 then 10 else L.slots - 1
/-- Those that are slots here. -/
def slot (L : Lay) : R → Option Nat
  | .bp => some 0
  | .g n => if n.val < 5 then none else if n.val = 5 then some (last L) else if n.val = 6 ∧ L.slots = 12 then some 11
    else if n.val ≤ last L + 4 then some (last L + 5 - n.val) else none
  | _ => none
def xreg : X → VReg
  | .x0 => .v0 | .x1 => .v1 | .x2 => .v2 | .x3 => .v3 | .x4 => .v4 | .x5 => .v5
  | .v n => [.v6, .v7, .v16, .v17, .v18, .v19, .v20, .v27, .v29, .v30, .v8, .v9, .v10, .v11, .v12, .v13,
      .v14, .v15, .v21, .v22, .v23, .v24, .v25, .v26, .v28, .v31][n.val]'n.isLt
def unx : VReg → X
  | .v0 => .x0 | .v1 => .x1 | .v2 => .x2 | .v3 => .x3 | .v4 => .x4 | .v5 => .x5 | .v6 => .v 0 | .v7 => .v 1 | .v8 => .v 10 | .v9 => .v 11
  | .v10 => .v 12 | .v11 => .v 13 | .v12 => .v 14 | .v13 => .v 15 | .v14 => .v 16 | .v15 => .v 17 | .v16 => .v 2 | .v17 => .v 3 | .v18 => .v 4
  | .v19 => .v 5 | .v20 => .v 6 | .v21 => .v 18 | .v22 => .v 19 | .v23 => .v 20 | .v24 => .v 21 | .v25 => .v 22 | .v26 => .v 23 | .v27 => .v 7
  | .v28 => .v 24 | .v29 => .v 8 | .v30 => .v 9 | .v31 => .v 25
/-- The next vector register, where a table in two goes on, and whether registers are in a row. -/
def succ (a : X) : Option X := if xreg a = .v31 then none else some (unx (xreg a).succ)
def row : List X → Bool | a :: b :: l => succ a = some b && row (b :: l) | _ => true
def size : Sz → Size | .d => .w | .q => .x
/-- The register that Go's assembler keeps for itself, REGTMP. No register of the proof's machine is this one. -/
abbrev tmp : Reg := .x27

/-- How an access of `k` bytes has its address: with an offset that is scaled, one that is not, or a second register, shifted. Go's
assembler takes the first that can be. -/
inductive Acc | u (o : Nat) | s (i : BitVec 9) | r (m : Reg) (k : Nat)
def Sc.log : Sc → Nat | .x1 => 0 | .x2 => 1 | .x4 => 2 | .x8 => 3
def acc (k : Nat) (a : Adr) : Option Acc := match a.x with
  | some x => if a.d = 0 ∧ a.n = 0 then (reg x).map (.r · (Sc.log a.k)) else none
  | none => if a.n = 0 ∧ a.d % k = 0 ∧ a.d < 4096 * k then some (.u a.d)
    else if a.d < 256 ∧ a.n ≤ 256 then some (.s (BitVec.ofInt 9 ((a.d : Int) - a.n))) else none

/-- The sizes of a load or a store. -/
def msize : Nat → Option MemSize | 1 => some .b | 2 => some .h | 4 => some .w | 8 => some .x | _ => none
def ldI (w : Nat) (d n : Reg) (c : Acc) : Option Instr := match w, c with
  | 1, .u o => some (.ldrb d n o) | 2, .u o => some (.ldrh d n o) | 4, .u o => some (.ldr .w d n o)
  | 8, .u o => some (.ldr .x d n o)
  | w, .s i => (msize w).map fun z => .ldur z d n i
  | w, .r m k => (msize w).bind fun z => if k = 0 then some (.ldrR z d n m false) else if k = z.log then some (.ldrR z d n m true) else none
  | _, _ => none
def stI (w : Nat) (d n : Reg) (c : Acc) : Option Instr := match w, c with
  | 1, .u o => some (.strb d n o) | 2, .u o => some (.strh d n o) | 4, .u o => some (.str .w d n o)
  | 8, .u o => some (.str .x d n o)
  | w, .s i => (msize w).map fun z => .stur z d n i
  | w, .r m k => (msize w).bind fun z => if k = 0 then some (.strR z d n m false) else if k = z.log then some (.strR z d n m true) else none
  | _, _ => none

/-- The three fields of a bitmask, for a number whose set bits are in a row or that repeats one byte whose set bits are; and whether they encode it. -/
def mfld (n : Nat) : Nat × Nat × Nat :=
  let f (w x : Nat) : Nat × Nat := let a := (List.range w).findIdx fun i => x.testBit i; ((w - a) % w, (x / 2 ^ a).log2)
  if n = n % 256 * 0x0101010101010101 then (0, (f 8 (n % 256)).1, 48 + (f 8 (n % 256)).2) else (1, f 64 n)
def mask (n : Nat) : Bool := n < 18446744073709551616 ∧ decodeBitMaskValid (mfld n).1 (mfld n).2.1 (mfld n).2.2 = true ∧
  decodeBitMask (mfld n).1 (mfld n).2.1 (mfld n).2.2 = BitVec.ofNat 64 n
/-- `d := n`, as Go's assembler does it: from the zero register; with ORR if the instruction can hold `n`; as the complement of 0; and otherwise 16 bits at a
time, leaving out those that are 0. -/
def const (d : Reg) (n : Nat) : Option (List Instr) :=
  let part i := n / 65536 ^ i % 65536
  if n = 0 then some [.movZr d]
  else if mask n then some [.movBitmask d (mfld n).1 (mfld n).2.1 (mfld n).2.2]
  else if n = 18446744073709551615 then some [.movn .x d 0 0]
  else if n < 18446744073709551616 ∧ part 0 ≠ 0 then some (.movz .x d (BitVec.ofNat 16 (part 0)) 0 ::
    ([1, 2, 3].filter fun i => part i ≠ 0).map fun i => .movk .x d (BitVec.ofNat 16 (part i)) i)
  else none

/-- The conditions of flags. -/
def code : Asm.Cond → Option CondCode
  | .e => some .eq | .ne => some .ne | .b => some .lo | .ae => some .hs | .a => some .hi | .be => some .ls
  | .lt => some .lt | .ge => some .ge | .gt => some .gt | .le => some .le | _ => none
def ctrans : Asm.Cond → Option VG.AArch64.Cond
  | .odd r => (reg r).map (.bitSet · 0) | .even r => (reg r).map (.bitClear · 0)
  | .bit b k r => if k < 64 then (reg r).map fun q => if b then .bitSet q k else .bitClear q k else none
  | .z r => (reg r).map (.zero .x) | .nz r => (reg r).map (.nonzero .x)
  | .e => some .eq | .ne => some .ne | .b => some .lo | .ae => some .hs | .a => some .hi | .be => some .ls
  | .lt => some .lt | .ge => some .ge | .gt => some .gt | .le => some .le

/-- `LD1` and `ST1` of one or four registers in a row, whose base may move by as many bytes. -/
def ldm : Nat → Bool → VReg → Reg → Option Instr
  | 1, false, t, n => some (.ld1 t n) | 1, true, t, n => some (.ld1Post t n) | 4, false, t, n => some (.ld1x4 t n) | 4, true, t, n => some (.ld1x4Post t n) | _, _, _, _ => none
def stm : Nat → Bool → VReg → Reg → Option Instr
  | 1, false, t, n => some (.st1 t n) | 1, true, t, n => some (.st1Post t n) | 4, false, t, n => some (.st1x4 t n) | 4, true, t, n => some (.st1x4Post t n) | _, _, _, _ => none
/-- What the steps are that only the Huffman decoder has. -/
def ntrans : N → Option Instr
  | .tbl k d i (t :: l) => if l.length < 4 ∧ row (t :: l) = true then some (.vop (.tblN k (l.length + 1) (xreg d) (xreg t) (xreg i))) else none
  | .cnt d n => some (.vop (.cnt8 (xreg d) (xreg n)))
  | .sum8 d n => some (.vop (.uaddlv8 (xreg d) (xreg n)))
  | .sli d n k => if k < 8 then some (.vop (.shift .sli .b16 (xreg d) (xreg n) k)) else none
  | .ushl 1 d n m => some (.vop (.ushl .b16 (xreg d) (xreg n) (xreg m)))
  | .ushl 2 d n m => some (.vop (.ushl .h8 (xreg d) (xreg n) (xreg m)))
  | .ushl 4 d n m => some (.vop (.ushl .s4 (xreg d) (xreg n) (xreg m)))
  | .ushl 8 d n m => some (.vop (.ushl .d2 (xreg d) (xreg n) (xreg m)))
  | .tst d n m => some (.vop (.cmtstB (xreg d) (xreg n) (xreg m)))
  | .orr d n m => some (.vop (.logic .orr (xreg d) (xreg n) (xreg m)))
  | .sel d n m => some (.vop (.bsel .bsl (xreg d) (xreg n) (xreg m)))
  | .uzp d n m => some (.vop (.perm .uzp1 .b16 (xreg d) (xreg n) (xreg m)))
  | .mov d n => some (.vop (.mov (xreg d) (xreg n)))
  | .dup 1 d n => do some (.vop (.dup .b16 (xreg d) (← reg n)))
  | .dup 2 d n => do some (.vop (.dup .h8 (xreg d) (← reg n)))
  | .dup 8 d n => do some (.vop (.dup .d2 (xreg d) (← reg n)))
  | .low d n => do some (.fmovWS (← reg d) (xreg n))
  | .ldm (t :: l) b k => do if l.length < 4 ∧ row (t :: l) = true ∧ (k = 0 ∨ k = 16 * (l.length + 1)) then ldm (l.length + 1) (k ≠ 0) (xreg t) (← reg b) else none
  | .stm (t :: l) b k => do if l.length < 4 ∧ row (t :: l) = true ∧ (k = 0 ∨ k = 16 * (l.length + 1)) then stm (l.length + 1) (k ≠ 0) (xreg t) (← reg b) else none
  | .ldr d b k => do some (.ld1PostR (xreg d) (← reg b) (← reg k))
  | .str n b k => do some (.st1PostR (xreg n) (← reg b) (← reg k))
  | .ldd d b k => do if k < 256 then some (.ldrdPost (xreg d) (← reg b) k) else none
  | .ldh d b k => do if k = 2 then some (.ld1rPost (xreg d) (← reg b)) else none
  | .st w n b k => do if k < 256 ∧ n ≠ b then some (.strPost (← msize w) (← reg n) (← reg b) k) else none
  | .csinc c d n m => do some (.csinc .x (← reg d) (← reg n) (← reg m) (← code c))
  | .czero c d m => do some (.cselZr (← reg d) (← reg m) (← code c))
  | .madd d n m a => do some (.madd .x (← reg d) (← reg n) (← reg m) (← reg a))
  | .subsl d n m k => do if k < 64 then some (.subsShift .lsl .x (← reg d) (← reg n) (← reg m) k) else none
  | .subsi d n k => do if k < 4096 then some (.subsImm (← reg d) (← reg n) k) else none
  | .add0 b d n => do
    let q ← reg d
    let p ← reg n
    some (if b then .subZr q p else .addZr q p)
  | .orsr d n m k => do if k < 64 then some (.logicShift .orr .lsr .x (← reg d) (← reg n) (← reg m) k) else none
  | .gtu d n m => some (.vop (.cmp .hi .b16 (xreg d) (xreg n) (xreg m)))
  | .addp d n m => some (.vop (.addpB (xreg d) (xreg n) (xreg m)))
  | .sumb d n => some (.vop (.addv8 (xreg d) (xreg n)))
  | .extr d n m k => if k < 16 then some (.vop (.ext (xreg d) (xreg n) (xreg m) k)) else none
  | .getb d n => do some (.umovB (← reg d) (xreg n) 0)
  | .std ⟨b, some x, 0, 0, .x1⟩ n => do some (.strdR (xreg n) (← reg b) (← reg x) false)
  | .std ⟨b, none, 0, 0, .x1⟩ n => do some (.strdZr (xreg n) (← reg b))
  | _ => none
/-- A load of 8 bytes into a vector: from a register, or from that plus 8 times another one. -/
def lddI (d : X) (a : Adr) : Option Instr := match a with
  | ⟨b, some x, 0, 0, .x8⟩ => do some (.ldrdR (xreg d) (← reg b) (← reg x) true)
  | a => do if a.x.isNone ∧ a.n = 0 ∧ a.d = 0 then some (.ldrd (xreg d) (← reg a.b) 0) else none
/-- What the instruction is, in a function that uses the stack as `L` says. -/
def trans (L : Lay) : I → Option Instr
  | .mov .q d (.r n) => match slot L d, slot L n with
    | some k, _ => do if 2 ≤ L.slots ∧ L.base % 8 = 0 then some (.strSp (← reg n) (L.base + 8 * k)) else none
    | none, some k => do if 2 ≤ L.slots ∧ L.base % 8 = 0 then some (.ldrSp (← reg d) (L.base + 8 * k)) else none
    | none, none => do some (.mov (← reg d) (← reg n))
  | .mov .d d (.r n) => do some (.mov32 (← reg d) (← reg n))
  | .add z d n (.r m) => do some (.add (size z) (← reg d) (← reg n) (← reg m))
  | .add z d n (.i k) => do
    if k < 4096 then some (.addImm (size z) (← reg d) (← reg n) k)
    else if k % 4096 = 0 ∧ k / 4096 < 4096 then some (.addImm12 (size z) (← reg d) (← reg n) (k / 4096)) else none
  | .lea .q d ⟨b, some x, 0, 0, .x1⟩ => do some (.add .x (← reg d) (← reg b) (← reg x))
  | .adds d n m k => do if k < 64 then some (.addShift .lsl .x (← reg d) (← reg n) (← reg m) k) else none
  | .sub d n (.r m) => do some (.sub .x (← reg d) (← reg n) (← reg m))
  | .sub d n (.i k) => do
    if k < 4096 then some (.subImm .x (← reg d) (← reg n) k)
    else if k % 4096 = 0 ∧ k / 4096 < 4096 then some (.subImm12 .x (← reg d) (← reg n) (k / 4096)) else none
  | .sub32 d n (.r m) => do some (.sub .w (← reg d) (← reg n) (← reg m))
  | .sub32 d n (.i k) => do if k < 4096 then some (.subImm .w (← reg d) (← reg n) k) else none
  | .subs d n (.r m) => do some (.subs .x (← reg d) (← reg n) (← reg m))
  | .subs d n (.i k) => do if k < 4096 then some (.subsImm (← reg d) (← reg n) k) else none
  | .subs32 d n (.r m) => do some (.subs .w (← reg d) (← reg n) (← reg m))
  | .subs32 d n (.i k) => do if k < 4096 then some (.subsImm32 (← reg d) (← reg n) k) else none
  | .mul d n m => do some (.mul .x (← reg d) (← reg n) (← reg m))
  | .xor d n m => do some (.logic .eor .x (← reg d) (← reg n) (← reg m))
  | .shl z d n k => do if k < (size z).bits then some (.lsl (size z) (← reg d) (← reg n) k) else none
  | .shr z d n k => do if k < (size z).bits then some (.lsr (size z) (← reg d) (← reg n) k) else none
  | .sar d n k => do if k < 64 then some (.asr .x (← reg d) (← reg n) k) else none
  | .clz d n => do some (.clz .x (← reg d) (← reg n))
  | .rbit d n => do some (.rbit .x (← reg d) (← reg n))
  | .low .q d n k => do if 1 ≤ k ∧ k < 32 then some (.andImm (← reg d) (← reg n) 1 0 (k - 1)) else none
  | .low .d d n k => do if 1 ≤ k ∧ k < 32 then some (.andImm32 (← reg d) (← reg n) 0 (k - 1)) else none
  | .lows .q d n k => do if 1 ≤ k ∧ k < 32 then some (.andsImm (← reg d) (← reg n) 1 0 (k - 1)) else none
  | .ext d n k => do if 1 ≤ k ∧ k < 32 then some (.ubfx (← reg d) (← reg n) 0 k) else none
  | .cmp .q a (.r b) => do some (.cmp (← reg a) (← reg b))
  | .cmp .q a (.i k) => do
    if k < 4096 then some (.cmpImm (← reg a) k) else if k = 18446744073709551615 then some (.cmnImm (← reg a) 1)
    else if k % 4096 = 0 ∧ k / 4096 < 4096 then some (.cmpImm12 .x (← reg a) (k / 4096)) else none
  | .cmp .d a (.r b) => do some (.cmp32 (← reg a) (← reg b))
  | .cmp .d a (.i k) => do
    if k < 4096 then some (.cmpImm32 (← reg a) k)
    else if k % 4096 = 0 ∧ k / 4096 < 4096 then some (.cmpImm12 .w (← reg a) (k / 4096)) else none
  | .tst z a => do some (.tst (size z) (← reg a) (← reg a))
  | .csel c z d n m => do some (.cselc (size z) (← reg d) (← reg n) (← reg m) (← code c))
  | .or d n m => do some (.logic .orr .w (← reg d) (← reg n) (← reg m))
  | .tsts a b => do some (.tst .x (← reg a) (← reg b))
  | .bfi w d n => do if 1 ≤ w ∧ w < 8 then some (.bfxil (← reg d) (← reg n) 0 (8 * w)) else none
  | .ld w d a => do ldI w (← reg d) (← reg a.b) (← acc w a)
  | .st w a n => do stI w (← reg n) (← reg a.b) (← acc w a)
  | .ldx d a => do match ← acc 16 a with
    | .u o => some (.ldrq (xreg d) (← reg a.b) o) | .s i => some (.ldurq (xreg d) (← reg a.b) i) | _ => none
  | .stx a n => do match ← acc 16 a with
    | .u o => some (.strq (xreg n) (← reg a.b) o) | .s i => some (.sturq (xreg n) (← reg a.b) i) | _ => none
  | .arg d a => do if L.has a then some (.ldrSp (← reg d) (L.sp + a.off)) else none
  | .result (.r n) => do if L.ret % 8 = 0 ∧ L.out = true then some (.strSp (← reg n) (L.sp + L.ret)) else none
  | .argb d a k => do if L.has (.p a) ∧ k < 8 ∧ L.sp + 8 * a + k < 4096 then some (.ldrbSp (← reg d) (L.sp + 8 * a + k)) else none
  | .resb r => do if L.out = true ∧ L.sp + L.ret < 4096 then some (.strbSp (← reg r) (L.sp + L.ret)) else none
  | .saved d => do if L.ret % 8 = 0 ∧ L.out = true then some (.ldrSp (← reg d) (L.sp + L.ret)) else none
  | .and z d n m => do some (.logic .and (size z) (← reg d) (← reg n) (← reg m))
  | .bic d n m => do some (.bic .x (← reg d) (← reg n) (← reg m))
  | .orl d n m k => do if k < 64 then some (.logicShift .orr .lsl .x (← reg d) (← reg n) (← reg m) k) else none
  | .shrv d n m => do some (.shiftv .lsr .x (← reg d) (← reg n) (← reg m))
  | .bfx d n l w => do if 1 ≤ w ∧ l + w ≤ 64 then some (.ubfx (← reg d) (← reg n) l w) else none
  | .addr d n m k => do if k < 64 then some (.addShift .lsr .x (← reg d) (← reg n) (← reg m) k) else none
  | .subr d n m k => do if k < 64 then some (.subShift .lsr .x (← reg d) (← reg n) (← reg m) k) else none
  | .neg d n => do some (.neg (← reg d) (← reg n))
  | .insd i d n => do if i < 2 then some (.vop (.ins .d2 (xreg d) i (← reg n))) else none
  | .addrs d n m k => do if k < 64 then some (.addsShift .lsr .x (← reg d) (← reg n) (← reg m) k) else none
  | .cmpr a m k => do if k < 64 then some (.cmpShift .lsr .x (← reg a) (← reg m) k) else none
  | .ccmp a b => do some (.ccmpR .x (← reg a) (← reg b) 0 .hs)
  | .glob d k => match L.sym k, L.buf with
    | some n, _ => do some (.adrSym (← reg d) n)
    | none, some (j, o) => do if k = j ∧ o < 4096 then some (.addSp (← reg d) o) else none
    | none, none => none
  | .ldp 1 d b k => do if k < 256 ∧ d ≠ b then some (.ldrPost .b (← reg d) (← reg b) k) else none
  | .ldp 8 d b k => do if k < 256 ∧ d ≠ b then some (.ldrPost .x (← reg d) (← reg b) k) else none
  | .ldp 2 d b k => do if k < 256 ∧ d ≠ b then some (.ldrPost .h (← reg d) (← reg b) k) else none
  | .ldp 4 d b k => do if k < 256 ∧ d ≠ b then some (.ldrPost .w (← reg d) (← reg b) k) else none
  | .tsti a k => do if mask k then some (.tstImm (← reg a) (mfld k).1 (mfld k).2.1 (mfld k).2.2) else none
  | .movd d n => do some (.fmovSW (xreg d) (← reg n))
  | .neon o => ntrans o
  | .ld2p x y b k => do if x ≠ y ∧ k % 16 = 0 ∧ k ≤ 1008 then some (.ldpqPost (xreg x) (xreg y) (← reg b) k) else none
  | .st2p x y b k => do if k % 16 = 0 ∧ k ≤ 1008 then some (.stpqPost (xreg x) (xreg y) (← reg b) k) else none
  | .ld2 x y a => do if x ≠ y ∧ a.x.isNone ∧ a.n = 0 ∧ a.d % 16 = 0 ∧ a.d ≤ 1008 then some (.ldpq (xreg x) (xreg y) (← reg a.b) a.d) else none
  | .st2 a x y => do if a.x.isNone ∧ a.n = 0 ∧ a.d % 16 = 0 ∧ a.d ≤ 1008 then some (.stpq (xreg x) (xreg y) (← reg a.b) a.d) else none
  | .movxr d n => do some (.fmovDX (xreg d) (← reg n))
  | .movrx d n => do some (.fmovXD (← reg d) (xreg n))
  | .ldd d a => lddI d a
  | .tbl8 d t i => some (.vop (.tbl8 (xreg d) (xreg t) (xreg i)))
  | .tbl d t u i => if succ t = some u then some (.vop (.tblN false 2 (xreg d) (xreg t) (xreg i))) else none
  | .vadd d n m => some (.vop (.add .b16 (xreg d) (xreg n) (xreg m)))
  | .orq d n (.r m) => do some (.logic .orr .x (← reg d) (← reg n) (← reg m))
  | .orq d n (.i k) => do if mask k then some (.orrImm (← reg d) (← reg n) (mfld k).1 (mfld k).2.1 (mfld k).2.2) else none
  | .xori d n k => do if mask k then some (.eorImm (← reg d) (← reg n) (mfld k).1 (mfld k).2.1 (mfld k).2.2) else none
  | .andi d n k => do if mask k then some (.andImm (← reg d) (← reg n) (mfld k).1 (mfld k).2.1 (mfld k).2.2) else none
  | .shlv d n m => do some (.shiftv .lsl .x (← reg d) (← reg n) (← reg m))
  | .cset c d => do some (.cset (← reg d) (← code c))
  | .ldxp x b k => do if k = 16 then some (.ld1Post (xreg x) (← reg b)) else none
  | .vop .and 16 d n m => some (.vop (.logic .and (xreg d) (xreg n) (xreg m)))
  | .vop .eor 16 d n m => some (.vop (.logic .eor (xreg d) (xreg n) (xreg m)))
  | .vop .sub 16 d n m => some (.vop (.sub .b16 (xreg d) (xreg n) (xreg m)))
  | .vop .eq 16 d n m => some (.vop (.cmeq .b16 (xreg d) (xreg n) (xreg m)))
  | .vop .minu 16 d n m => some (.vop (.uminB (xreg d) (xreg n) (xreg m)))
  | .vop .maxu 16 d n m => some (.vop (.umaxB (xreg d) (xreg n) (xreg m)))
  | .vop .addwl 16 d n m => some (.vop (.uaddw false (xreg d) (xreg n) (xreg m)))
  | .vop .addwh 16 d n m => some (.vop (.uaddw true (xreg d) (xreg n) (xreg m)))
  | .vsr 1 k d n => if 1 ≤ k ∧ k ≤ 8 then some (.vop (.shift .ushr .b16 (xreg d) (xreg n) k)) else none
  | .vimm d b => if b < 256 then some (.vop (.moviB (xreg d) b)) else none
  | .addv 1 d n => some (.vop (.uaddlv .b16 (xreg d) (xreg n)))
  | .addv 2 d n => some (.vop (.uaddlv .h8 (xreg d) (xreg n)))
  | .movl 2 i d n => do if i < 8 then some (.umovH (← reg d) (xreg n) i) else none
  | .movl 4 i d n => do if i < 4 then some (.umov .w (← reg d) (xreg n) i) else none
  | .movl 8 i d n => do if i < 2 then some (.umov .x (← reg d) (xreg n) i) else none
  | .res 8 k r => do if L.res = true ∧ k ≤ 64 ∧ (L.ret + k) % 8 = 0 then some (.strSp (← reg r) (L.sp + L.ret + 8 + k)) else none
  | .res 1 k r => do if L.res = true ∧ k ≤ 64 ∧ L.sp + L.ret + 8 + k < 4096 then some (.strbSp (← reg r) (L.sp + L.ret + 8 + k)) else none
  | _ => none
/-- An offset that a load or a store cannot hold, of which the assembler adds a part first: if a small part is enough, that, and
otherwise all but its low 12 bits. -/
def near (w : Nat) (a : Adr) : Bool := (w = 2 ∨ w = 4) ∧ a.x.isNone ∧ a.n = 0 ∧ 4096 * w ≤ a.d ∧ a.d < 4095 * w + 4096
def far (w : Nat) (a : Adr) : Bool := (w = 1 ∨ w = 2 ∨ w = 4 ∨ w = 8) ∧ a.x.isNone ∧ a.n = 0 ∧ 4096 * w ≤ a.d ∧ a.d % 4096 % w = 0 ∧ a.d < 16777216
/-- The constant of 16 bytes that Go's linker puts in read-only data for `FMOVQ $x, Vd`. Go gives it no name that its tools print, so it has one here, and
check/match.py finds it where the code does. -/
def constSym (l h : Nat) : String := s!"const.{l}.{h}"
/-- What the instructions of a step are: one, but for constants and offsets that no instruction holds. -/
def multi (L : Lay) : I → Option (List Instr)
  | .mov .q d (.i n) => do const (← reg d) n
  | .cmp .d a (.i k) =>
    if 65536 < k ∧ k < 4294967296 ∧ k % 65536 ≠ 0 then do
      some [.movz .w tmp (BitVec.ofNat 16 (k % 65536)) 0, .movk .w tmp (BitVec.ofNat 16 (k / 65536)) 1, .cmp32 (← reg a) tmp]
    else (trans L (.cmp .d a (.i k))).map ([·])
  | .cmp .q a (.i k) =>
    if 65536 < k ∧ k < 4294967296 ∧ k % 4096 ≠ 0 then do
      some [.movz .x tmp (BitVec.ofNat 16 (k % 65536)) 0, .movk .x tmp (BitVec.ofNat 16 (k / 65536)) 1, .cmp (← reg a) tmp]
    else (trans L (.cmp .q a (.i k))).map ([·])
  | .add .q d n (.i k) =>
    if 4096 < k ∧ k < 65536 ∧ k % 4096 ≠ 0 then do some [.movz .x tmp (BitVec.ofNat 16 k) 0, .add .x (← reg d) (← reg n) tmp]
    else if 65536 < k ∧ k < 16777216 ∧ k % 4096 ≠ 0 then do
      some [.addImm .x (← reg d) (← reg n) (k % 4096), .addImm12 .x (← reg d) (← reg d) (k / 4096)]
    else (trans L (.add .q d n (.i k))).map ([·])
  | .orq d n (.i k) =>
    if k < 65536 ∧ mask k = false then do some [.movz .x tmp (BitVec.ofNat 16 k) 0, .logic .orr .x (← reg d) (← reg n) tmp]
    else (trans L (.orq d n (.i k))).map ([·])
  | .sub d n (.i k) =>
    if 4096 < k ∧ k < 65536 ∧ k % 4096 ≠ 0 then do some [.movz .x tmp (BitVec.ofNat 16 k) 0, .sub .x (← reg d) (← reg n) tmp]
    else if 65536 < k ∧ k < 16777216 ∧ k % 4096 ≠ 0 then do
      some [.subImm .x (← reg d) (← reg n) (k % 4096), .subImm12 .x (← reg d) (← reg d) (k / 4096)]
    else (trans L (.sub d n (.i k))).map ([·])
  | .ld w d a => if near w a then do some [.addImm .x tmp (← reg a.b) (a.d - 4095 * w), ← ldI w (← reg d) tmp (.u (4095 * w))]
    else if far w a then do some [.addImm12 .x tmp (← reg a.b) (a.d / 4096), ← ldI w (← reg d) tmp (.u (a.d % 4096))]
    else (trans L (.ld w d a)).map ([·])
  | .st w a n => if near w a then do some [.addImm .x tmp (← reg a.b) (a.d - 4095 * w), ← stI w (← reg n) tmp (.u (4095 * w))]
    else if far w a then do some [.addImm12 .x tmp (← reg a.b) (a.d / 4096), ← stI w (← reg n) tmp (.u (a.d % 4096))]
    else (trans L (.st w a n)).map ([·])
  | .neon (.lit d l h) => if l < 2 ^ 64 ∧ h < 2 ^ 64 then
      some [.adrSym tmp (constSym l h), .ldrqTbl (xreg d) tmp 0 (constSym l h) [BitVec.ofNat 64 l, BitVec.ofNat 64 h]] else none
  | .result (.i k) => if k < 65536 ∧ L.ret % 8 = 0 ∧ L.out = true then some [.movz .x tmp (BitVec.ofNat 16 k) 0, .strSp tmp (L.sp + L.ret)] else none
  | i => (trans L i).map ([·])

/-- The two fields of a bitmask of 32 bits whose set bits are in a row; and whether they encode it. -/
def mfld32 (n : Nat) : Nat × Nat := let a := (List.range 32).findIdx fun i => n.testBit i; ((32 - a) % 32, (n / 2 ^ a).log2)
def mask32 (n : Nat) : Bool := n < 4294967296 ∧ decodeBitMaskValid 0 (mfld32 n).1 (mfld32 n).2 = true ∧ (decodeBitMask 0 (mfld32 n).1 (mfld32 n).2).setWidth 32 = BitVec.ofNat 32 n
/-- The steps whose instruction Verified Garbage lacks. -/
def own (L : Lay) : I → Option VI
  | .ori d n k => do if mask32 k then some (.orrImm32 (← reg d) (← reg n) (mfld32 k).1 (mfld32 k).2) else none
  | .avx2 (.xorl d k) => do if mask32 k then some (.eorImm32 (← reg d) (← reg d) (mfld32 k).1 (mfld32 k).2) else none
  | .avx (.negl d) => do some (.neg32 (← reg d) (← reg d))
  | .mov .d d (.r n) => match slot L n with
    | some k => do if 2 ≤ L.slots ∧ L.base % 8 = 0 ∧ L.base + 8 * k < 16384 then some (.ldrSp32 (← reg d) (L.base + 8 * k)) else none
    | none => none
  | .bfi 4 d n => match slot L d with
    | some k => do if 2 ≤ L.slots ∧ L.base % 8 = 0 ∧ L.base + 8 * k < 16384 then some (.strSp32 (← reg n) (L.base + 8 * k)) else none
    | none => none
  | _ => none
def steps (L : Lay) (i : I) : Option (List VI) := match own L i with | some j => some [j] | none => (multi L i).map (·.map .vg)

/-- A listing in these instructions, and that every line has them. -/
def vcode {Lab : Type} (L : Lay) (code : Lab → List (Ln Lab)) (l : Lab) : List (Vn VI VG.AArch64.Cond Lab) := trs (steps L) ctrans (code l)
def Whole {Lab : Type} (L : Lay) (code : Lab → List (Ln Lab)) : Prop := ∀ l, ((code l).all fun x => (x.tr (steps L) ctrans).isSome) = true
end Minlz.ARM64
