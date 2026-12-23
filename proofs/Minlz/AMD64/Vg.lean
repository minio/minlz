import Minlz.Link
import VerifiedGarbage.TCB.X86_64.Isa
/-! Verified Garbage's x86-64 machine: its `State`, `exec` and `eval`, unmodified. Trusted here: the instructions it does not have
(`VI`), quoted from the Intel SDM, Vol. 2, and `trans`, which names the instructions of the decoder's steps. That the names are
right is checked again by check/check.py, which compares them with the machine code. `Minlz.Decode.Machine` is only a means of
proof. -/
namespace Minlz.AMD64
open Minlz.Decode
open VG hiding Byte
open VG.X86_64 hiding Src Cond

/-- Verified Garbage's instructions, and the ones it lacks. -/
inductive VI
  | vg (i : Instr)
  /-- `BT r32, 0`: "The CF flag contains the value of the selected bit. The ZF flag is unaffected. The OF, SF, AF, and PF flags are
  undefined." -/
  | bt0 (r : Reg)
  /-- `CMOVE r32, r32`. The high half of the register is cleared even if the condition is false. "Flags Affected: None." -/
  | cmove32 (d n : Reg)
  /-- `INC r32`: "The CF flag is not affected. The OF, SF, ZF, AF, and PF flags are set according to the result." -/
  | inc32 (d : Reg)
  /-- `LEA r32, m`: the 64-bit address, of which the low half is kept. "Flags Affected: None." -/
  | lea32 (d : Reg) (m : MemOp)
  /-- `MOV r8, m8` and `MOV r16, m16`: the other bits of the register stay (Vol. 1, 3.4.1.1). "Flags Affected: None." -/
  | movb (d : Reg) (m : MemOp) | movw (d : Reg) (m : MemOp)
  /-- `MOVDQA m128, xmm`: "the operand must be aligned on a 16-byte boundary or a general-protection exception (#GP) will be
  generated". -/
  | movdqa (m : MemOp) (x : XReg)
  /-- `MOVZX r32, r8` and `MOVZX r32, r16`. "Flags Affected: None." -/
  | movzxb (d n : Reg) | movzxw (d n : Reg)

def vexec : VI → State → Option State
  | .vg i, s => exec i s
  | .bt0 r, s => some (s.setFlags (some ((s.gpr r).getLsbD 0)) none s.zf none)
  | .cmove32 d n, s => s.zf.map fun z => s.setReg32 d ((s.gpr (if z then n else d)).setWidth 32)
  | .inc32 d, s =>
    let a := (s.gpr d).setWidth 32
    let r := a + 1
    some ((s.setFlags s.cf (some (addOverflow a 1 r)) (some (r == 0)) (some r.msb)).setReg32 d r)
  | .lea32 d m, s => some (s.setReg32 d ((s.ea m).setWidth 32))
  | .movb d m, s => (s.load8 (s.ea m)).map fun b => s.setReg d ((s.gpr d).extractLsb' 8 (64 - 8) ++ b)
  | .movw d m, s => (s.load16 (s.ea m)).map fun b => s.setReg d ((s.gpr d).extractLsb' 16 (64 - 16) ++ b)
  | .movdqa m x, s => if (s.ea m).toNat % 16 = 0 then s.store128 (s.ea m) (s.xmm x) else none
  | .movzxb d n, s => some (s.setReg32 d (((s.gpr n).setWidth 8).setWidth 32))
  | .movzxw d n, s => some (s.setReg32 d (((s.gpr n).setWidth 16).setWidth 32))

/-- `arm64`'s scratch registers have no counterpart, and `trans` refuses them. -/
def reg : R → Option Reg
  | .ax => some .rax | .bx => some .rbx | .cx => some .rcx | .dx => some .rdx | .si => some .rsi | .di => some .rdi
  | .r8 => some .r8 | .r9 => some .r9 | .r10 => some .r10 | .r11 => some .r11 | .r12 => some .r12 | .r13 => some .r13
  | .r14 => some .r14 | .r15 => some .r15 | .bp => some .rbp | .t1 | .t2 => none
def xreg : X → XReg | .x0 => .xmm0 | .x1 => .xmm1 | .x2 => .xmm2 | .x3 => .xmm3 | .x4 => .xmm4 | .x5 => .xmm5
def adr (a : Adr) : Option MemOp := do
  let x ← match a.x with
    | none => some none
    | some x => (reg x).map some
  some ⟨← reg a.b, x, 1, (a.d : Int) - a.n⟩
/-- An operand; an immediate must fit in 31 bits, so that extending its sign does nothing. -/
def src : Src → Option X86_64.Src
  | .r q => (reg q).map .reg
  | .i n => if n < 2147483648 then some (.imm (BitVec.ofNat 32 n)) else none
/-- `k(SP)` -/
def spOp (k : Nat) : MemOp := ⟨.rsp, none, 1, (k : Int)⟩

/-- The frame is 8 bytes, below which Go saves BP, so that the arguments begin at 24(SP). -/
def trans : I → Option VI
  | .mov .q d (.i n) => do if n < 18446744073709551616 then some (.vg (.movImm64 (← reg d) (BitVec.ofNat 64 n))) else none
  | .mov .q d (.r n) => do some (.vg (.mov (← reg d) (.reg (← reg n))))
  | .mov .d d (.r n) => do some (.vg (.mov32 (← reg d) (.reg (← reg n))))
  | .zero d => do some (.vg (.alu .xor (← reg d) (.reg (← reg d))))
  | .lea .q d a => do some (.vg (.lea (← reg d) (← adr a)))
  | .lea .d d a => do some (.lea32 (← reg d) (← adr a))
  | .add .q d n x => do if d = n then some (.vg (.alu .add (← reg d) (← src x))) else none
  | .add .d d n x => do if d = n then some (.vg (.alu32 .add (← reg d) (← src x))) else none
  | .subs d n x => do if d = n then some (.vg (.alu .sub (← reg d) (← src x))) else none
  | .inc .q d => do some (.vg (.inc (← reg d)))
  | .inc .d d => do some (.inc32 (← reg d))
  | .dec d => do some (.vg (.dec (← reg d)))
  | .shr .q d n k => do if d = n ∧ 1 ≤ k ∧ k ≤ 63 then some (.vg (.shift .shr (← reg d) k)) else none
  | .shr .d d n k => do if d = n ∧ 1 ≤ k ∧ k ≤ 31 then some (.vg (.shift32 .shr (← reg d) k)) else none
  | .lows .q d n k => do if d = n ∧ k < 32 then some (.vg (.alu .and (← reg d) (.imm (BitVec.ofNat 32 (2 ^ k - 1))))) else none
  | .lows .d d n k => do if d = n ∧ k < 32 then some (.vg (.alu32 .and (← reg d) (.imm (BitVec.ofNat 32 (2 ^ k - 1))))) else none
  | .ext d n 8 => do some (.movzxb (← reg d) (← reg n))
  | .ext d n 16 => do some (.movzxw (← reg d) (← reg n))
  | .cmp .q a x => do some (.vg (.alu .cmp (← reg a) (← src x)))
  | .cmp .d a x => do some (.vg (.alu32 .cmp (← reg a) (← src x)))
  | .tst .q a => do some (.vg (.alu .test (← reg a) (.reg (← reg a))))
  | .tst .d a => do some (.vg (.alu32 .test (← reg a) (.reg (← reg a))))
  | .bt n => do some (.bt0 (← reg n))
  | .csel .q d n m => do if d = m then some (.vg (.cmov .e (← reg d) (.reg (← reg n)))) else none
  | .csel .d d n m => do if d = m then some (.cmove32 (← reg d) (← reg n)) else none
  | .ld 1 d a => do some (.vg (.movzx8 (← reg d) (← adr a)))
  | .ld 2 d a => do some (.vg (.movzx16 (← reg d) (← adr a)))
  | .ld 4 d a => do some (.vg (.mov32 (← reg d) (.mem (← adr a))))
  | .ld 8 d a => do some (.vg (.mov (← reg d) (.mem (← adr a))))
  | .ldlo 1 d a => do some (.movb (← reg d) (← adr a))
  | .ldlo 2 d a => do some (.movw (← reg d) (← adr a))
  | .st 1 a n => do some (.vg (.store8 (← adr a) (← reg n)))
  | .st 2 a n => do some (.vg (.store16 (← adr a) (← reg n)))
  | .st 4 a n => do some (.vg (.store32 (← adr a) (← reg n)))
  | .st 8 a n => do some (.vg (.store (← adr a) (← reg n)))
  | .ldx d a => do some (.vg (.movdquLoad (xreg d) (← adr a)))
  | .stx a n => do some (.vg (.movdquStore (← adr a) (xreg n)))
  | .stxa a n => do some (.movdqa (← adr a) (xreg n))
  | .arg d a => do some (.vg (.mov (← reg d) (.mem (spOp (24 + a.off)))))
  | .result (.i n) => if n < 2147483648 then some (.vg (.storeImm (spOp 72) (BitVec.ofNat 32 n))) else none
  | _ => none

def ctrans : Cond → Option X86_64.Cond
  | .e => some .e | .ne => some .ne | .b => some .b | .ae => some .ae | .a => some .a | .be => some .be | _ => none

/-- The decoder in Verified Garbage's instructions. `trans_all` says that none is dropped. -/
def vcode (l : Lab) : List (Vn VI X86_64.Cond Lab) := (code .amd64 l).filterMap (·.tr trans ctrans)
theorem trans_all (l : Lab) : ((code .amd64 l).all fun x => (x.tr trans ctrans).isSome) = true := by
  cases l <;> decide +kernel
end Minlz.AMD64
