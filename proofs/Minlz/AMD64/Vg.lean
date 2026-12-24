import Minlz.Link
import VerifiedGarbage.TCB.X86_64.Isa
/-! Verified Garbage's x86-64 machine: its `State`, `exec` and `eval`, unmodified. Trusted here: the instructions it does not have
(`VI`), quoted from the Intel SDM, Vol. 2, and `trans`, which names the instructions of the steps of `Minlz.Machine`. That the names are
right is checked again by check/check.py, which compares them with the machine code. `Minlz.Machine` is only a means of proof. -/
namespace Minlz.AMD64
open Minlz.Asm
open VG hiding Byte
open VG.X86_64 hiding Src Cond

/-- `VPMINUB` and `VPMAXUB` ("a SIMD compare of the packed unsigned byte integers in the second source operand and the first source operand and
returns the minimum value for each pair"), `VPCMPEQB` ("If a pair of data elements is equal, the corresponding data element in the destination
operand is set to all 1s; otherwise, it is set to all 0s"), `VPSADBW` ("the absolute value of the difference of 8 unsigned byte integers [...]
summed to produce an unsigned word integer", with zeros above it in each quadword), and `VPSRLW` by an immediate, which has no second source. -/
inductive Vb | minub | maxub | cmpeqb | sadbw | srlw (k : Nat)
def Vb.half (a b : BitVec 128) : Vb → BitVec 128
  | .minub => ofBytes fun j => if (byte a j).toNat < (byte b j).toNat then byte a j else byte b j
  | .maxub => ofBytes fun j => if (byte b j).toNat < (byte a j).toNat then byte a j else byte b j
  | .cmpeqb => ofBytes fun j => if byte a j = byte b j then 0xff else 0
  | .sadbw =>
    let dist j := ((byte a j).toNat - (byte b j).toNat) + ((byte b j).toNat - (byte a j).toNat)
    let word i := BitVec.ofNat 64 (dist i + dist (i + 1) + dist (i + 2) + dist (i + 3) + dist (i + 4) + dist (i + 5) + dist (i + 6) + dist (i + 7))
    word 8 ++ word 0
  | .srlw k => ofBytes fun j => (a.extractLsb' (16 * (j / 2)) 16 >>> k).extractLsb' (8 * (j % 2)) 8

/-- Verified Garbage's instructions, and the ones it lacks. -/
inductive VI
  | vg (i : Instr)
  /-- `BZHI r64a, r64b, r64c`: "copies the bits of the first source operand (the second operand) into the destination operand (the first
  operand) and clears the higher bits in the destination according to the INDEX value specified by the second source operand (the third
  operand). The INDEX is specified by bits 7:0 of the second source operand. The INDEX value is saturated at the value of OperandSize -1."
  Its pseudocode clears bits from INDEX up if that is below 64, and none if not. We leave all flags undefined. -/
  | bzhi (d n m : Reg)
  /-- `SETcc r8`: "Sets the destination operand to 0 or 1 depending on the settings of the status flags". The other bits of the register
  stay. "Flags Affected: None." -/
  | setcc (c : X86_64.Cond) (d : Reg)
  /-- `CMP m64, imm32`, whose immediate is sign-extended. -/
  | cmpmi (m : MemOp) (n : BitVec 32)
  /-- `ADD m64, r64`, `INC m64`, `OR m64, r64` and `OR m64, imm32`, whose immediate is sign-extended: the result goes back to memory. We
  leave all flags undefined. -/
  | addm (m : MemOp) (n : Reg) | incm (m : MemOp) | orm (m : MemOp) (n : Reg) | ormi (m : MemOp) (n : BitVec 32)
  /-- `op ymm1, ymm2, ymm3`, which does the same in both halves. -/
  | vb (op : Vb) (d a b : XReg)
  /-- `VPBROADCASTB ymm1, xmm2`: "Broadcast a byte integer in the source operand to thirty-two locations in ymm1." -/
  | vpbroadcastb (d a : XReg)
  /-- `VMOVD xmm1, r32`: `DEST[31:0] := SRC[31:0]; DEST[MAXVL-1:32] := 0`. -/
  | vmovd (d : XReg) (a : Reg)

/-- An instruction that changes 8 bytes of memory. -/
def change (s : State) (m : MemOp) (f : BitVec 64 → BitVec 64) : Option State :=
  (s.load64 (s.ea m)).bind fun a => (s.setFlags none none none none).store64 (s.ea m) (f a)
def vexec : VI → State → Option State
  | .vg i, s => exec i s
  | .bzhi d n m, s => some ((s.setFlags none none none none).setReg d
      (let i := (s.gpr m).toNat % 256; if i < 64 then ((s.gpr n).setWidth i).setWidth 64 else s.gpr n))
  | .setcc c d, s => (eval c s).map fun z => s.setReg d ((s.gpr d).extractLsb' 8 (64 - 8) ++ (BitVec.ofBool z).setWidth 8)
  | .cmpmi m n, s => (s.load64 (s.ea m)).map fun a => cmpFlags s a (n.signExtend 64)
  | .addm m n, s => change s m (· + s.gpr n)
  | .incm m, s => change s m (· + 1)
  | .orm m n, s => change s m (· ||| s.gpr n)
  | .ormi m n, s => change s m (· ||| n.signExtend 64)
  | .vb op d a b, s => some (s.setV .l256 d (op.half (s.lane a 0) (s.lane b 0)) (op.half (s.lane a 1) (s.lane b 1)))
  | .vpbroadcastb d a, s => let v := ofBytes fun _ => byte (s.lane a 0) 0; some (s.setV .l256 d v v)
  | .vmovd d a, s => some (s.setV .l128 d (((s.gpr a).setWidth 32).setWidth 128) 0)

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
/-- The same for a compare of 32 bits, which can have all of them set. -/
def src32 (L : Lay) : Src → Option X86_64.Src
  | .i n => if n = 4294967295 then some (.imm 0xffffffff) else src L (.i n)
  | x => src L x

def ctrans : Asm.Cond → Option X86_64.Cond
  | .e => some .e | .ne => some .ne | .b => some .b | .ae => some .ae | .a => some .a | .be => some .be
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
  | .lea .d d a => do some (.vg (.lea32 (← reg d) (← adr a)))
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
  | .shlb d k => do if 1 ≤ k ∧ k ≤ 7 then some (.vg (.shl8 (← reg d) k)) else none
  | .sar d n k => do if d = n ∧ 1 ≤ k ∧ k ≤ 63 then some (.vg (.shift .sar (← reg d) k)) else none
  | .ctz d n => do some (.vg (.bitScan .tzcnt (← reg d) (← reg n)))
  | .inc .q d => match slot d with
    | some k => if k < L.slots then some (.incm (spOp (L.base + 8 * k))) else none
    | none => do some (.vg (.inc (← reg d)))
  | .inc .d d => do some (.vg (.inc32 (← reg d)))
  | .dec .q d => do some (.vg (.dec (← reg d)))
  | .dec .d d => do some (.vg (.dec32 (← reg d)))
  | .xor d n m => do if d = n then some (.vg (.alu .xor (← reg d) (.reg (← reg m)))) else none
  | .or d n m => do if d = n then some (.vg (.alu32 .or (← reg d) (.reg (← reg m)))) else none
  | .cmpb a b => do some (.vg (.cmp8 (← reg a) (← reg b)))
  | .tsts a b => do some (.vg (.alu .test (← reg a) (.reg (← reg b))))
  | .shr .q d n k => do if d = n ∧ 1 ≤ k ∧ k ≤ 63 then some (.vg (.shift .shr (← reg d) k)) else none
  | .shr .d d n k => do if d = n ∧ 1 ≤ k ∧ k ≤ 31 then some (.vg (.shift32 .shr (← reg d) k)) else none
  | .lows .q d n k => do if d = n ∧ k < 32 then some (.vg (.alu .and (← reg d) (.imm (BitVec.ofNat 32 (2 ^ k - 1))))) else none
  | .lows .d d n k => do if d = n ∧ k < 32 then some (.vg (.alu32 .and (← reg d) (.imm (BitVec.ofNat 32 (2 ^ k - 1))))) else none
  | .ext d n 8 => do some (.vg (.movzx8r (← reg d) (← reg n)))
  | .ext d n 16 => do some (.vg (.movzx16r (← reg d) (← reg n)))
  | .cmp .q a x => do some (.vg (.alu .cmp (← reg a) (← src L x)))
  | .cmp .d a x => do some (.vg (.alu32 .cmp (← reg a) (← src32 L x)))
  | .tst .q a => do some (.vg (.alu .test (← reg a) (.reg (← reg a))))
  | .tst .d a => do some (.vg (.alu32 .test (← reg a) (.reg (← reg a))))
  | .bt n => do some (.vg (.bt32 (← reg n) 0))
  | .csel c .q d n m => do
    if d = m then some (.vg (.cmov (← ctrans c) (← reg d) (.reg (← reg n)))) else none
  | .csel c .d d n m => do if d = m then some (.vg (.cmov32 (← ctrans c) (← reg d) (← reg n))) else none
  | .ld 1 d a => do some (.vg (.movzx8 (← reg d) (← adr a)))
  | .ld 2 d a => do some (.vg (.movzx16 (← reg d) (← adr a)))
  | .ld 4 d a => do some (.vg (.mov32 (← reg d) (.mem (← adr a))))
  | .ld 8 d a => do some (.vg (.mov (← reg d) (.mem (← adr a))))
  | .ldlo 1 d a => do some (.vg (.movLow8 (← reg d) (← adr a)))
  | .ldlo 2 d a => do some (.vg (.movLow16 (← reg d) (← adr a)))
  | .cmpm 1 n a => do some (.vg (.cmpMem .b (← adr a) (← reg n)))
  | .cmpm 2 n a => do some (.vg (.cmpMem .w (← adr a) (← reg n)))
  | .cmpm 4 n a => do some (.vg (.cmpMem .d (← adr a) (← reg n)))
  | .cmpm 8 n a => do some (.vg (.cmpMem .q (← adr a) (← reg n)))
  | .addm d a => do some (.vg (.alu .add (← reg d) (.mem (← adr a))))
  | .xorm d a => do some (.vg (.alu .xor (← reg d) (.mem (← adr a))))
  | .st 1 a n => do some (.vg (.store8 (← adr a) (← reg n)))
  | .st 2 a n => do some (.vg (.store16 (← adr a) (← reg n)))
  | .st 4 a n => do some (.vg (.store32 (← adr a) (← reg n)))
  | .st 8 a n => do some (.vg (.store (← adr a) (← reg n)))
  | .sti a n => do some (.vg (.storeImm8 (← adr a) (BitVec.ofNat 8 n)))
  | .ldx d a => do if L.vec = 16 then some (.vg (.movdquLoad (xreg d) (← adr a))) else none
  | .stx a n => do some (.vg (.movdquStore (← adr a) (xreg n)))
  | .stxa a n => do some (.vg (.movdqaStore (← adr a) (xreg n)))
  | .arg d a => do if L.has a then some (.vg (.mov (← reg d) (.mem (spOp (L.sp + a.off))))) else none
  | .result (.i n) => if (n < 2147483648 ∨ n = 18446744073709551615) ∧ L.out = true then some (.vg (.storeImm (spOp (L.sp + L.ret)) (BitVec.ofNat 32 n))) else none
  | .result (.r n) => do if L.out = true then some (.vg (.store (spOp (L.sp + L.ret)) (← reg n))) else none
  | .saved d => do if L.out = true then some (.vg (.mov (← reg d) (.mem (spOp (L.sp + L.ret))))) else none
  | .neg d n => do if d = n then some (.vg (.neg (← reg d))) else none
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
  | .vadd d n m => if L.vec = 32 then some (.vg (.vop (.vbin .vpaddb .l256 (xreg d) (xreg n) (xreg m)))) else none
  | .shuf d t i => if L.vec = 32 then some (.vg (.vop (.vbin .vpshufb .l256 (xreg d) (xreg t) (xreg i)))) else none
  | .blend d m a b => if L.vec = 32 then some (.vg (.vop (.vpblendvb .l256 (xreg d) (xreg a) (xreg b) (xreg m)))) else none
  | .vzero => some (.vg (.vop .vzeroupper))
  | .orq d n x => do
    if d = n then
      match slot d, x with
      | some k, .r m => if k < L.slots then some (.orm (spOp (L.base + 8 * k)) (← reg m)) else none
      | some k, .i i => if k < L.slots ∧ i < 2147483648 then some (.ormi (spOp (L.base + 8 * k)) (BitVec.ofNat 32 i)) else none
      | none, x => some (.vg (.alu .or (← reg d) (← src L x)))
    else none
  | .andi d n k => do if d = n ∧ k < 2147483648 then some (.vg (.alu .and (← reg d) (.imm (BitVec.ofNat 32 k)))) else none
  | .bsr d n => do some (.vg (.bitScan .bsr (← reg d) (← reg n)))
  | .shlv d n m => do
    if L.shx then some (.vg (.shiftx .shlx (← reg d) (← reg n) (← reg m)))
    else if d = n ∧ m = .cx then some (.vg (.shiftCl .shl (← reg d))) else none
  | .setb c d => do some (.setcc (← ctrans c) (← reg d))
  | .subm d a => do some (.vg (.alu .sub (← reg d) (.mem (← adr a))))
  | .cmpmi a n => do if n < 2147483648 then some (.cmpmi (← adr a) (BitVec.ofNat 32 n)) else none
  | .vop o z d n m => if L.vec ≠ 32 then none
    else if z = 16 ∧ o = .addq then some (.vg (.vop (.vbin .vpaddq .l128 (xreg d) (xreg n) (xreg m))))
    else if z = 16 ∧ o = .pack then some (.vg (.vop (.vbin .vpunpcklqdq .l128 (xreg d) (xreg n) (xreg m))))
    else if z = 32 then match o with
      | .and => some (.vg (.vop (.vbin .vpand .l256 (xreg d) (xreg n) (xreg m)))) | .eor => some (.vg (.vop (.vbin .vpxor .l256 (xreg d) (xreg n) (xreg m))))
      | .addq => some (.vg (.vop (.vbin .vpaddq .l256 (xreg d) (xreg n) (xreg m)))) | .eq => some (.vb .cmpeqb (xreg d) (xreg n) (xreg m))
      | .minu => some (.vb .minub (xreg d) (xreg n) (xreg m)) | .maxu => some (.vb .maxub (xreg d) (xreg n) (xreg m))
      | .sad => some (.vb .sadbw (xreg d) (xreg n) (xreg m)) | .join => some (.vg (.vop (.vinserti128 (xreg d) (xreg n) (xreg m) 1))) | _ => none
    else none
  | .vsr w k d n => if L.vec = 32 ∧ w = 2 ∧ k < 16 then some (.vb (.srlw k) (xreg d) (xreg n) (xreg n)) else none
  | .movd d n => do if L.vec = 32 then some (.vmovd (xreg d) (← reg n)) else none
  | .dupb d n => if L.vec = 32 then some (.vpbroadcastb (xreg d) (xreg n)) else none
  | .high d n => if L.vec = 32 then some (.vg (.vop (.vextracti128 (xreg d) (xreg n) 1))) else none
  | .swap d n => if L.vec = 32 then some (.vg (.vop (.vpshufd .l128 (xreg d) (xreg n) 0x4e))) else none
  | .mask d n => do if L.vec = 32 then some (.vg (.vpmovmskb .l256 (← reg d) (xreg n))) else none
  | .movrx d n => do if L.vec = 32 then some (.vg (.movqR (← reg d) (xreg n))) else none
  | .movxr d n => do if L.vec = 32 then some (.vg (.vop (.vmovq (xreg d) (← reg n)))) else none
  | .ldz d a => do if L.vec = 32 then some (.vg (.vmovdquLoad .l128 (xreg d) (← adr a))) else none
  | .tsti a k => do if k < 2147483648 then some (.vg (.alu .test (← reg a) (.imm (BitVec.ofNat 32 k)))) else none
  | .cmpr8 n a => do some (.vg (.alu .cmp (← reg n) (.mem (← adr a))))
  | .res w k n => do
    if L.res = true ∧ k ≤ 64 ∧ w = 1 then some (.vg (.store8 (spOp (L.sp + L.ret + 8 + k)) (← reg n)))
    else if L.res = true ∧ k ≤ 64 ∧ w = 8 then some (.vg (.store (spOp (L.sp + L.ret + 8 + k)) (← reg n))) else none
  | _ => none

/-- Every step is one instruction. -/
def one (L : Lay) (i : I) : Option (List VI) := (trans L i).map ([·])
/-- A listing in Verified Garbage's instructions, and that every line has them. -/
def vcode {Lab : Type} (L : Lay) (code : Lab → List (Ln Lab)) (l : Lab) : List (Vn VI X86_64.Cond Lab) := trs (one L) ctrans (code l)
def Whole {Lab : Type} (L : Lay) (code : Lab → List (Ln Lab)) : Prop := ∀ l, ((code l).all fun x => (x.tr (one L) ctrans).isSome) = true
end Minlz.AMD64
