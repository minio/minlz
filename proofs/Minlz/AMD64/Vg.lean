import Minlz.Link
import VerifiedGarbage.TCB.X86_64.Isa
/-! Verified Garbage's x86-64 machine: its `State`, `exec` and `eval`, unmodified. Trusted here: the instructions it does not have
(`VI`), quoted from the Intel SDM, Vol. 2, and `trans`, which names the instructions of the steps of `Minlz.Machine`. That the names are
right is checked again by check/check.py, which compares them with the machine code. `Minlz.Machine` is only a means of proof. -/
namespace Minlz.AMD64
open Minlz.Asm
open VG hiding Byte
open VG.X86_64 hiding Src Cond eval

/-- Verified Garbage's conditions, and the signed ones, which it lacks. SDM Vol. 1, B.1: L is "less" and is SF xOR OF, and LE is "less or
equal" and is (SF xOR OF) OR ZF. GE and G are their opposites. -/
inductive VC | c (c : X86_64.Cond) | l | ge | g | le
def eval : VC → State → Option Bool
  | .c c, s => X86_64.eval c s
  | .l, s => s.sf.bind fun a => s.of.map fun b => a != b
  | .ge, s => s.sf.bind fun a => s.of.map fun b => a == b
  | .le, s => s.sf.bind fun a => s.of.bind fun b => s.zf.map fun z => a != b || z
  | .g, s => s.sf.bind fun a => s.of.bind fun b => s.zf.map fun z => a == b && !z

/-- Verified Garbage's instructions, and the ones it lacks. -/
inductive VI
  | vg (i : Instr)
  /-- `BT r32, 0`: "The CF flag contains the value of the selected bit. The ZF flag is unaffected. The OF, SF, AF, and PF flags are
  undefined." -/
  | bt0 (r : Reg)
  /-- `CMOVcc r32, r32`. The high half of the register is cleared even if the condition is false. "Flags Affected: None." -/
  | cmov32 (c : VC) (d n : Reg)
  /-- `INC r32`: "The CF flag is not affected. The OF, SF, ZF, AF, and PF flags are set according to the result." -/
  | inc32 (d : Reg)
  /-- `DEC r32`: the same is said of its flags. -/
  | dec32 (d : Reg)
  /-- `CMP r8, r8`, of the low bytes. We leave OF, which nothing here reads, undefined. -/
  | cmp8 (a b : Reg)
  /-- `LEA r32, m`: the 64-bit address, of which the low half is kept. "Flags Affected: None." -/
  | lea32 (d : Reg) (m : MemOp)
  /-- `MOV r8, m8` and `MOV r16, m16`: the other bits of the register stay (Vol. 1, 3.4.1.1). "Flags Affected: None." -/
  | movb (d : Reg) (m : MemOp) | movw (d : Reg) (m : MemOp)
  /-- `MOVDQA m128, xmm`: "the operand must be aligned on a 16-byte boundary or a general-protection exception (#GP) will be
  generated". -/
  | movdqa (m : MemOp) (x : XReg)
  /-- `MOVZX r32, r8` and `MOVZX r32, r16`. "Flags Affected: None." -/
  | movzxb (d n : Reg) | movzxw (d n : Reg)
  /-- `CMP m, r` of 8, 16, 32 or 64 bits: "The comparison is performed by subtracting the second operand from the first operand and then
  setting the status flags in the same manner as the SUB instruction." We leave OF, which nothing here reads, undefined. -/
  | cmpm8 (m : MemOp) (r : Reg) | cmpm16 (m : MemOp) (r : Reg) | cmpm32 (m : MemOp) (r : Reg) | cmpm64 (m : MemOp) (r : Reg)
  /-- `MOV m8, imm8`. "Flags Affected: None." -/
  | movbi (m : MemOp) (n : BitVec 8)
  /-- `SHL r8, imm8`, by 1 to 7. The other bits of the register stay. We leave all flags undefined. -/
  | shlb (d : Reg) (k : Nat)
  /-- `SAR r64, imm8`, by 1 to 63: "signed divide, rounding toward negative infinity". We leave all flags undefined. -/
  | sar (d : Reg) (k : Nat)
  /-- `TZCNT r64, r64`: "counts the number of trailing least significant zero bits in source operand". A processor without BMI1 runs `BSF
  r64, r64` instead, which "searches the source operand for the least significant set bit" and leaves the register undefined "if the
  content of the source operand is 0". The two agree on any other number, but for their flags, so 0 is a fault here, and all flags are
  undefined. -/
  | tzcnt (d n : Reg)
  /-- `NEG r64`: "Replaces the value of operand (the destination operand) with its two's complement". We leave all flags undefined. -/
  | neg (d : Reg)
  /-- `BZHI r64a, r64b, r64c`: "copies the bits of the first source operand (the second operand) into the destination operand (the first
  operand) and clears the higher bits in the destination according to the INDEX value specified by the second source operand (the third
  operand). The INDEX is specified by bits 7:0 of the second source operand. The INDEX value is saturated at the value of OperandSize -1."
  Its pseudocode clears bits from INDEX up if that is below 64, and none if not. We leave all flags undefined. -/
  | bzhi (d n m : Reg)
  /-- `VPADDB ymm1, ymm2, ymm3`: "Add packed byte integers from ymm2, and ymm3/m256 and store in ymm1". -/
  | vpaddb (d n m : XReg)
  /-- `VPBLENDVB ymm1, ymm2, ymm3, ymm4`: "Select byte values from ymm2 and ymm3/m256 from mask specified in the high bit of each byte in
  ymm4 and store the values into ymm1." A set bit selects from ymm3. -/
  | vpblendvb (d a b m : XReg)
  /-- `BSR r64, r64`: "Searches the source operand for the most significant set bit". The destination is undefined "if the content of the
  source operand is 0", so 0 is a fault here. We leave all flags undefined. -/
  | bsr (d n : Reg)
  /-- `SETcc r8`: "Sets the destination operand to 0 or 1 depending on the settings of the status flags". The other bits of the register
  stay. "Flags Affected: None." -/
  | setcc (c : VC) (d : Reg)
  /-- `CMOVcc r64, r64`, for the signed conditions. "Flags Affected: None." -/
  | cmov64 (c : VC) (d n : Reg)
  /-- `CMP m64, imm32`, whose immediate is sign-extended. We leave OF, which nothing here reads, undefined. -/
  | cmpmi (m : MemOp) (n : BitVec 32)
  /-- `ADD m64, r64`, `INC m64`, `OR m64, r64` and `OR m64, imm32`, whose immediate is sign-extended: the result goes back to memory. We
  leave all flags undefined. -/
  | addm (m : MemOp) (n : Reg) | incm (m : MemOp) | orm (m : MemOp) (n : Reg) | ormi (m : MemOp) (n : BitVec 32)

/-- The flags of `a - b`, but for OF. -/
def cmpFlags {n : Nat} (s : State) (a b : BitVec n) : State :=
  s.setFlags (some (decide (a.toNat < b.toNat))) none (some (a - b == 0)) (some (a - b).msb)
/-- An instruction that changes 8 bytes of memory. -/
def change (s : State) (m : MemOp) (f : BitVec 64 → BitVec 64) : Option State :=
  (s.load64 (s.ea m)).bind fun a => (s.setFlags none none none none).store64 (s.ea m) (f a)
def vexec : VI → State → Option State
  | .vg i, s => exec i s
  | .bt0 r, s => some (s.setFlags (some ((s.gpr r).getLsbD 0)) none s.zf none)
  | .cmov32 c d n, s => (eval c s).map fun z => s.setReg32 d ((s.gpr (if z then n else d)).setWidth 32)
  | .inc32 d, s =>
    let a := (s.gpr d).setWidth 32
    let r := a + 1
    some ((s.setFlags s.cf (some (addOverflow a 1 r)) (some (r == 0)) (some r.msb)).setReg32 d r)
  | .dec32 d, s =>
    let a := (s.gpr d).setWidth 32
    let r := a - 1
    some ((s.setFlags s.cf (some (subOverflow a 1 r)) (some (r == 0)) (some r.msb)).setReg32 d r)
  | .cmp8 a b, s => some (cmpFlags s ((s.gpr a).setWidth 8) ((s.gpr b).setWidth 8))
  | .lea32 d m, s => some (s.setReg32 d ((s.ea m).setWidth 32))
  | .movb d m, s => (s.load8 (s.ea m)).map fun b => s.setReg d ((s.gpr d).extractLsb' 8 (64 - 8) ++ b)
  | .movw d m, s => (s.load16 (s.ea m)).map fun b => s.setReg d ((s.gpr d).extractLsb' 16 (64 - 16) ++ b)
  | .movdqa m x, s => if (s.ea m).toNat % 16 = 0 then s.store128 (s.ea m) (s.xmm x) else none
  | .movzxb d n, s => some (s.setReg32 d (((s.gpr n).setWidth 8).setWidth 32))
  | .movzxw d n, s => some (s.setReg32 d (((s.gpr n).setWidth 16).setWidth 32))
  | .cmpm8 m r, s => (s.load8 (s.ea m)).map fun a => cmpFlags s a ((s.gpr r).setWidth 8)
  | .cmpm16 m r, s => (s.load16 (s.ea m)).map fun a => cmpFlags s a ((s.gpr r).setWidth 16)
  | .cmpm32 m r, s => (s.load32 (s.ea m)).map fun a => cmpFlags s a ((s.gpr r).setWidth 32)
  | .cmpm64 m r, s => (s.load64 (s.ea m)).map fun a => cmpFlags s a (s.gpr r)
  | .movbi m n, s => s.store8 (s.ea m) n
  | .shlb d k, s => if 1 ≤ k ∧ k ≤ 7 then
      some ((s.setFlags none none none none).setReg d ((s.gpr d).extractLsb' 8 (64 - 8) ++ ((s.gpr d).setWidth 8 <<< k))) else none
  | .sar d k, s => if 1 ≤ k ∧ k ≤ 63 then some ((s.setFlags none none none none).setReg d ((s.gpr d).sshiftRight k)) else none
  | .tzcnt d n, s => if s.gpr n ≠ 0 then some ((s.setFlags none none none none).setReg d (s.gpr n).ctz) else none

  | .neg d, s => some ((s.setFlags none none none none).setReg d (0 - s.gpr d))
  | .bzhi d n m, s => some ((s.setFlags none none none none).setReg d
      (let i := (s.gpr m).toNat % 256; if i < 64 then ((s.gpr n).setWidth i).setWidth 64 else s.gpr n))
  | .vpaddb d n m, s =>
      let f i := ofBytes fun j => byte (s.lane n i) j + byte (s.lane m i) j
      some (s.setV .l256 d (f 0) (f 1))
  | .vpblendvb d a b m, s =>
      let f i := ofBytes fun j => if (byte (s.lane m i) j).msb then byte (s.lane b i) j else byte (s.lane a i) j
      some (s.setV .l256 d (f 0) (f 1))

  | .bsr d n, s => if s.gpr n ≠ 0 then some ((s.setFlags none none none none).setReg d (BitVec.ofNat 64 (s.gpr n).toNat.log2)) else none
  | .setcc c d, s => (eval c s).map fun z => s.setReg d ((s.gpr d).extractLsb' 8 (64 - 8) ++ (BitVec.ofBool z).setWidth 8)
  | .cmov64 c d n, s => (eval c s).map fun z => s.setReg d (s.gpr (if z then n else d))
  | .cmpmi m n, s => (s.load64 (s.ea m)).map fun a => cmpFlags s a (n.signExtend 64)
  | .addm m n, s => change s m (· + s.gpr n)
  | .incm m, s => change s m (· + 1)
  | .orm m n, s => change s m (· ||| s.gpr n)
  | .ormi m n, s => change s m (· ||| n.signExtend 64)

/-- `arm64`'s scratch registers have no counterpart, and `trans` refuses them. `f0` to `f4` and `g` are slots of the stack. -/
def reg : R → Option Reg
  | .ax => some .rax | .bx => some .rbx | .cx => some .rcx | .dx => some .rdx | .si => some .rsi | .di => some .rdi
  | .r8 => some .r8 | .r9 => some .r9 | .r10 => some .r10 | .r11 => some .r11 | .r12 => some .r12 | .r13 => some .r13
  | .r14 => some .r14 | .r15 => some .r15 | .bp => some .rbp | _ => none
def slot : R → Option Nat | .f0 => some 0 | .f1 => some 1 | .f2 => some 2 | .f3 => some 3 | .f4 => some 4 | .g n => some (5 + n) | _ => none
def xreg : X → XReg
  | .x0 => .xmm0 | .x1 => .xmm1 | .x2 => .xmm2 | .x3 => .xmm3 | .x4 => .xmm4 | .x5 => .xmm5
  | .v 0 => .xmm6 | .v 1 => .xmm7 | .v 2 => .xmm8 | .v 3 => .xmm9 | .v 4 => .xmm10 | .v 5 => .xmm11 | .v 6 => .xmm12 | .v 7 => .xmm13
  | .v 8 => .xmm14 | .v 9 => .xmm15
def adr (a : Adr) : Option MemOp := do
  let x ← match a.x with
    | none => some none
    | some x => (reg x).map some
  some ⟨← reg a.b, x, a.k.mul 1, (a.d : Int) - a.n⟩
/-- `k(SP)` -/
def spOp (k : Nat) : MemOp := ⟨.rsp, none, 1, (k : Int)⟩
/-- An operand; an immediate must fit in 31 bits, so that extending its sign does nothing. -/
def src (L : Lay) : Src → Option X86_64.Src
  | .r q => match slot q with
    | some k => if k < L.slots then some (.mem (spOp (L.base + 8 * k))) else none
    | none => (reg q).map .reg
  | .i n => if n < 2147483648 then some (.imm (BitVec.ofNat 32 n)) else none

def ctrans : Cond → Option VC
  | .e => some (.c .e) | .ne => some (.c .ne) | .b => some (.c .b) | .ae => some (.c .ae) | .a => some (.c .a) | .be => some (.c .be)
  | .lt => some .l | .ge => some .ge | .gt => some .g | .le => some .le | _ => none

/-- What the instruction is, in a function that uses the stack as `L` says. -/
def trans (L : Lay) : I → Option VI
  | .mov .q d (.i n) => do if n < 18446744073709551616 then some (.vg (.movImm64 (← reg d) (BitVec.ofNat 64 n))) else none
  | .mov .q d (.r n) => match slot d with
    | some k => do if k < L.slots then some (.vg (.store (spOp (L.base + 8 * k)) (← reg n))) else none
    | none => do some (.vg (.mov (← reg d) (← src L (.r n))))
  | .mov .d d x => do some (.vg (.mov32 (← reg d) (← src L x)))
  | .zero .q d => do some (.vg (.alu .xor (← reg d) (.reg (← reg d))))
  | .zero .d d => do some (.vg (.alu32 .xor (← reg d) (.reg (← reg d))))
  | .lea .q d a => do some (.vg (.lea (← reg d) (← adr a)))
  | .lea .d d a => do some (.lea32 (← reg d) (← adr a))
  | .add .q d n x => do
    if d = n then
      match slot d, x with
      | some k, .r m => if k < L.slots then some (.addm (spOp (L.base + 8 * k)) (← reg m)) else none
      | some _, .i _ => none
      | none, x => some (.vg (.alu .add (← reg d) (← src L x)))
    else none
  | .add .d d n x => do if d = n then some (.vg (.alu32 .add (← reg d) (← src L x))) else none
  | .subs d n x => do if d = n then some (.vg (.alu .sub (← reg d) (← src L x))) else none
  | .subs32 d n x => do if d = n then some (.vg (.alu32 .sub (← reg d) (← src L x))) else none
  | .mul d n m => do if d = n then some (.vg (.imul (← reg d) (← reg m))) else none
  | .shl .q d n k => do if d = n ∧ 1 ≤ k ∧ k ≤ 63 then some (.vg (.shift .shl (← reg d) k)) else none
  | .shl .d d n k => do if d = n ∧ 1 ≤ k ∧ k ≤ 31 then some (.vg (.shift32 .shl (← reg d) k)) else none
  | .shlb d k => do if 1 ≤ k ∧ k ≤ 7 then some (.shlb (← reg d) k) else none
  | .sar d n k => do if d = n ∧ 1 ≤ k ∧ k ≤ 63 then some (.sar (← reg d) k) else none
  | .ctz d n => do some (.tzcnt (← reg d) (← reg n))
  | .inc .q d => match slot d with
    | some k => if k < L.slots then some (.incm (spOp (L.base + 8 * k))) else none
    | none => do some (.vg (.inc (← reg d)))
  | .inc .d d => do some (.inc32 (← reg d))
  | .dec .q d => do some (.vg (.dec (← reg d)))
  | .dec .d d => do some (.dec32 (← reg d))
  | .xor d n m => do if d = n then some (.vg (.alu .xor (← reg d) (.reg (← reg m)))) else none
  | .or d n m => do if d = n then some (.vg (.alu32 .or (← reg d) (.reg (← reg m)))) else none
  | .cmpb a b => do some (.cmp8 (← reg a) (← reg b))
  | .tsts a b => do some (.vg (.alu .test (← reg a) (.reg (← reg b))))
  | .shr .q d n k => do if d = n ∧ 1 ≤ k ∧ k ≤ 63 then some (.vg (.shift .shr (← reg d) k)) else none
  | .shr .d d n k => do if d = n ∧ 1 ≤ k ∧ k ≤ 31 then some (.vg (.shift32 .shr (← reg d) k)) else none
  | .lows .q d n k => do if d = n ∧ k < 32 then some (.vg (.alu .and (← reg d) (.imm (BitVec.ofNat 32 (2 ^ k - 1))))) else none
  | .lows .d d n k => do if d = n ∧ k < 32 then some (.vg (.alu32 .and (← reg d) (.imm (BitVec.ofNat 32 (2 ^ k - 1))))) else none
  | .ext d n 8 => do some (.movzxb (← reg d) (← reg n))
  | .ext d n 16 => do some (.movzxw (← reg d) (← reg n))
  | .cmp .q a x => do some (.vg (.alu .cmp (← reg a) (← src L x)))
  | .cmp .d a x => do some (.vg (.alu32 .cmp (← reg a) (← src L x)))
  | .tst .q a => do some (.vg (.alu .test (← reg a) (.reg (← reg a))))
  | .tst .d a => do some (.vg (.alu32 .test (← reg a) (.reg (← reg a))))
  | .bt n => do some (.bt0 (← reg n))
  | .csel c .q d n m => do
    match ← ctrans c with
    | .c c => if d = m then some (.vg (.cmov c (← reg d) (.reg (← reg n)))) else none
    | c => if d = m then some (.cmov64 c (← reg d) (← reg n)) else none
  | .csel c .d d n m => do if d = m then some (.cmov32 (← ctrans c) (← reg d) (← reg n)) else none
  | .ld 1 d a => do some (.vg (.movzx8 (← reg d) (← adr a)))
  | .ld 2 d a => do some (.vg (.movzx16 (← reg d) (← adr a)))
  | .ld 4 d a => do some (.vg (.mov32 (← reg d) (.mem (← adr a))))
  | .ld 8 d a => do some (.vg (.mov (← reg d) (.mem (← adr a))))
  | .ldlo 1 d a => do some (.movb (← reg d) (← adr a))
  | .ldlo 2 d a => do some (.movw (← reg d) (← adr a))
  | .cmpm 1 n a => do some (.cmpm8 (← adr a) (← reg n))
  | .cmpm 2 n a => do some (.cmpm16 (← adr a) (← reg n))
  | .cmpm 4 n a => do some (.cmpm32 (← adr a) (← reg n))
  | .cmpm 8 n a => do some (.cmpm64 (← adr a) (← reg n))
  | .addm d a => do some (.vg (.alu .add (← reg d) (.mem (← adr a))))
  | .xorm d a => do some (.vg (.alu .xor (← reg d) (.mem (← adr a))))
  | .st 1 a n => do some (.vg (.store8 (← adr a) (← reg n)))
  | .st 2 a n => do some (.vg (.store16 (← adr a) (← reg n)))
  | .st 4 a n => do some (.vg (.store32 (← adr a) (← reg n)))
  | .st 8 a n => do some (.vg (.store (← adr a) (← reg n)))
  | .sti a n => do some (.movbi (← adr a) (BitVec.ofNat 8 n))
  | .ldx d a => do if L.vec = 16 then some (.vg (.movdquLoad (xreg d) (← adr a))) else none
  | .stx a n => do some (.vg (.movdquStore (← adr a) (xreg n)))
  | .stxa a n => do some (.movdqa (← adr a) (xreg n))
  | .arg d a => do if L.has a then some (.vg (.mov (← reg d) (.mem (spOp (L.sp + a.off))))) else none
  | .result (.i n) => if n < 2147483648 then some (.vg (.storeImm (spOp (L.sp + L.ret)) (BitVec.ofNat 32 n))) else none
  | .result (.r n) => do some (.vg (.store (spOp (L.sp + L.ret)) (← reg n)))
  | .saved d => do some (.vg (.mov (← reg d) (.mem (spOp (L.sp + L.ret)))))
  | .neg d n => do if d = n then some (.neg (← reg d)) else none
  | .and .q d n m => do if d = n then some (.vg (.alu .and (← reg d) (.reg (← reg m)))) else none
  | .xori d n k => do if d = n ∧ k < 2147483648 then some (.vg (.alu .xor (← reg d) (.imm (BitVec.ofNat 32 k)))) else none
  | .shrv d n m => do
    if L.shx then some (.vg (.shiftx .shrx (← reg d) (← reg n) (← reg m)))
    else if d = n ∧ m = .cx then some (.vg (.shiftCl .shr (← reg d))) else none
  | .bzhi d n m => do some (.bzhi (← reg d) (← reg n) (← reg m))
  | .glob d k => do some (.vg (.leaSym (← reg d) (← L.sym k)))
  | .stn a n => do if n < 2147483648 then some (.vg (.storeImm (← adr a) (BitVec.ofNat 32 n))) else none
  | .ldy d a => do if L.vec = 32 then some (.vg (.vmovdquLoad .l256 (xreg d) (← adr a))) else none
  | .sty a n => do if L.vec = 32 then some (.vg (.vmovdquStore .l256 (← adr a) (xreg n))) else none
  | .bcast d a => do if L.vec = 32 then some (.vg (.vbroadcasti128 (xreg d) (← adr a))) else none
  | .vadd d n m => if L.vec = 32 then some (.vpaddb (xreg d) (xreg n) (xreg m)) else none
  | .shuf d t i => if L.vec = 32 then some (.vg (.vop (.vbin .vpshufb .l256 (xreg d) (xreg t) (xreg i)))) else none
  | .blend d m a b => if L.vec = 32 then some (.vpblendvb (xreg d) (xreg a) (xreg b) (xreg m)) else none
  | .vzero => some (.vg (.vop .vzeroupper))
  | .orq d n x => do
    if d = n then
      match slot d, x with
      | some k, .r m => if k < L.slots then some (.orm (spOp (L.base + 8 * k)) (← reg m)) else none
      | some k, .i i => if k < L.slots ∧ i < 2147483648 then some (.ormi (spOp (L.base + 8 * k)) (BitVec.ofNat 32 i)) else none
      | none, x => some (.vg (.alu .or (← reg d) (← src L x)))
    else none
  | .andi d n k => do if d = n ∧ k < 2147483648 then some (.vg (.alu .and (← reg d) (.imm (BitVec.ofNat 32 k)))) else none
  | .bsr d n => do some (.bsr (← reg d) (← reg n))
  | .shlv d n m => do if d = n ∧ m = .cx then some (.vg (.shiftCl .shl (← reg d))) else none
  | .setb c d => do some (.setcc (← ctrans c) (← reg d))
  | .subm d a => do some (.vg (.alu .sub (← reg d) (.mem (← adr a))))
  | .cmpmi a n => do if n < 2147483648 then some (.cmpmi (← adr a) (BitVec.ofNat 32 n)) else none
  | _ => none

/-- Every step is one instruction. -/
def one (L : Lay) (i : I) : Option (List VI) := (trans L i).map ([·])
/-- A listing in Verified Garbage's instructions, and that every line has them. -/
def vcode {Lab : Type} (L : Lay) (code : Lab → List (Ln Lab)) (l : Lab) : List (Vn VI VC Lab) := trs (one L) ctrans (code l)
def Whole {Lab : Type} (L : Lay) (code : Lab → List (Ln Lab)) : Prop := ∀ l, ((code l).all fun x => (x.tr (one L) ctrans).isSome) = true
end Minlz.AMD64
