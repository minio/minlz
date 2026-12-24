import Minlz.Link
import VerifiedGarbage.TCB.AArch64.Isa
/-! Verified Garbage's arm64 machine: its `State`, `exec` and `CondCode.holds`, unmodified. Trusted here: the instructions it does
not have (`VI` and `VC`), from the Arm Architecture Reference Manual (DDI 0487, C6.2 and C7.2), and `trans`, which names the
instructions of the steps of `Minlz.Machine`. That the names are right is checked again by check/check.py, which compares them with
the machine code. `Minlz.Machine` is only a means of proof. -/
namespace Minlz.ARM64
open Minlz.Asm
open VG hiding Byte
open VG.AArch64 hiding Cond

/-- Verified Garbage's instructions, and the ones it lacks. Each is written as GNU as has it. -/
inductive VI
  | vg (i : Instr)
  /-- `eor xd, xn, #imm`: EOR (immediate), 64-bit, of the bitmask that the fields encode, as for AND. -/
  | eorImm (d n : Reg) (bitN immr imms : Nat)
  /-- `cset xd, c`: CSINC of the zero register, with the opposite condition. -/
  | cset (d : Reg) (c : CondCode)
def vexec : VI → State → Option State
  | .vg i, s => exec i s
  | .eorImm d n b r i, s => if decodeBitMaskValid b r i then some (s.write .x d (s.read .x n ^^^ decodeBitMask b r i)) else none
  | .cset d c, s => some (s.write .x d (if c.holds s then 1 else 0))

/-- A condition of `B.cond`, or bit 0 of a register: `TBNZ` if `nz`, and `TBZ` if not; or `CBZ`. -/
inductive VC | c (c : CondCode) | tb (nz : Bool) (r : Reg) | cbz (r : Reg)
def eval : VC → State → Option Bool
  | .c c, s => some (c.holds s)
  | .tb nz r, s => some ((s.gpr r).getLsbD 0 == nz)
  | .cbz r, s => some (decide (s.gpr r = 0))

/-- `f0` to `f4` and the first of `g`, which are slots of the stack on amd64, are registers here. `slot` has the others. -/
def reg : R → Option Reg
  | .ax => some .x0 | .cx => some .x1 | .dx => some .x2 | .bx => some .x3 | .si => some .x5 | .di => some .x6 | .r8 => some .x7
  | .r9 => some .x8 | .r10 => some .x9 | .r11 => some .x10 | .r12 => some .x11 | .r13 => some .x12 | .r14 => some .x13
  | .r15 => some .x14 | .t1 => some .x15 | .t2 => some .x16 | .bp => none
  | .f0 => some .x21 | .f1 => some .x22 | .f2 => some .x19 | .f3 => some .x20 | .f4 => some .x23
  | .g 0 => some .x4 | .g 1 => some .x24 | .g 2 => some .x25 | .g 3 => some .x26 | .g 4 => some .x17 | .g 5 => none
/-- Two that are slots here: the first and the last one that the code has. -/
def slot (L : Lay) : R → Option Nat | .bp => some 0 | .g 5 => some (L.slots - 1) | _ => none
def xreg : X → VReg
  | .x0 => .v0 | .x1 => .v1 | .x2 => .v2 | .x3 => .v3 | .x4 => .v4 | .x5 => .v5
  | .v 0 => .v6 | .v 1 => .v7 | .v 2 => .v16 | .v 3 => .v17 | .v 4 => .v18 | .v 5 => .v19 | .v 6 => .v20 | .v 7 => .v21 | .v 8 => .v22 | .v 9 => .v23
/-- The next vector register, where a table in two goes on. -/
def succ : X → Option X
  | .x0 => some .x1 | .x1 => some .x2 | .x2 => some .x3 | .x3 => some .x4 | .x4 => some .x5 | .x5 => some (.v 0) | .v 0 => some (.v 1) | _ => none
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
def ldI (w : Nat) (d n : Reg) (c : Acc) : Option VI := match w, c with
  | 1, .u o => some (.vg (.ldrb d n o)) | 2, .u o => some (.vg (.ldrh d n o)) | 4, .u o => some (.vg (.ldr .w d n o))
  | 8, .u o => some (.vg (.ldr .x d n o))
  | w, .s i => (msize w).map fun z => .vg (.ldur z d n i)
  | w, .r m k => (msize w).bind fun z => if k = 0 then some (.vg (.ldrR z d n m false)) else if k = z.log then some (.vg (.ldrR z d n m true)) else none
  | _, _ => none
def stI (w : Nat) (d n : Reg) (c : Acc) : Option VI := match w, c with
  | 1, .u o => some (.vg (.strb d n o)) | 2, .u o => some (.vg (.strh d n o)) | 4, .u o => some (.vg (.str .w d n o))
  | 8, .u o => some (.vg (.str .x d n o))
  | w, .s i => (msize w).map fun z => .vg (.stur z d n i)
  | w, .r m k => (msize w).bind fun z => if k = 0 then some (.vg (.strR z d n m false)) else if k = z.log then some (.vg (.strR z d n m true)) else none
  | _, _ => none

/-- The fields of a bitmask whose bits are in a row, and whether they encode it. -/
def rot (n : Nat) : Nat := (64 - (List.range 64).findIdx fun i => n.testBit i) % 64
def top (n : Nat) : Nat := (n / 2 ^ (List.range 64).findIdx fun i => n.testBit i).log2
def mask (n : Nat) : Bool := n < 18446744073709551616 ∧ decodeBitMaskValid 1 (rot n) (top n) = true ∧ decodeBitMask 1 (rot n) (top n) = BitVec.ofNat 64 n
/-- `d := n`, as Go's assembler does it: from the zero register; with ORR if the instruction can hold `n`, which it can if the bits of `n`
that are set are in a row, or if `n` is 8 times the byte 1; and otherwise 16 bits at a time, leaving out those that are 0. -/
def const (d : Reg) (n : Nat) : Option (List VI) :=
  let a := (List.range 64).findIdx fun i => n.testBit i
  let b := (n / 2 ^ a).log2
  let part i := n / 65536 ^ i % 65536
  if n = 0 then some [.vg (.movZr d)]
  else if n < 18446744073709551616 ∧ decodeBitMaskValid 1 ((64 - a) % 64) b = true ∧ decodeBitMask 1 ((64 - a) % 64) b = BitVec.ofNat 64 n then
    some [.vg (.movBitmask d 1 ((64 - a) % 64) b)]
  else if n = 0x0101010101010101 ∧ decodeBitMaskValid 0 0 48 = true ∧ decodeBitMask 0 0 48 = BitVec.ofNat 64 n then some [.vg (.movBitmask d 0 0 48)]
  else if n < 18446744073709551616 ∧ part 0 ≠ 0 then some (.vg (.movz .x d (BitVec.ofNat 16 (part 0)) 0) ::
    ([1, 2, 3].filter fun i => part i ≠ 0).map fun i => .vg (.movk .x d (BitVec.ofNat 16 (part i)) i))
  else none

/-- The conditions of flags. -/
def code : Asm.Cond → Option CondCode
  | .e => some .eq | .ne => some .ne | .b => some .lo | .ae => some .hs | .a => some .hi | .be => some .ls
  | .lt => some .lt | .ge => some .ge | .gt => some .gt | .le => some .le | _ => none
def ctrans : Asm.Cond → Option VC
  | .odd r => (reg r).map (.tb true) | .even r => (reg r).map (.tb false) | .z r => (reg r).map .cbz | c => (code c).map .c

/-- What the instruction is, in a function that uses the stack as `L` says. -/
def trans (L : Lay) : I → Option VI
  | .mov .q d (.r n) => match slot L d, slot L n with
    | some k, _ => do if 2 ≤ L.slots ∧ L.base % 8 = 0 then some (.vg (.strSp (← reg n) (L.base + 8 * k))) else none
    | none, some k => do if 2 ≤ L.slots ∧ L.base % 8 = 0 then some (.vg (.ldrSp (← reg d) (L.base + 8 * k))) else none
    | none, none => do some (.vg (.mov (← reg d) (← reg n)))
  | .mov .d d (.r n) => do some (.vg (.mov32 (← reg d) (← reg n)))
  | .add z d n (.r m) => do some (.vg (.add (size z) (← reg d) (← reg n) (← reg m)))
  | .add z d n (.i k) => do
    if k < 4096 then some (.vg (.addImm (size z) (← reg d) (← reg n) k))
    else if k % 4096 = 0 ∧ k / 4096 < 4096 then some (.vg (.addImm12 (size z) (← reg d) (← reg n) (k / 4096))) else none
  | .lea .q d ⟨b, some x, 0, 0, .x1⟩ => do some (.vg (.add .x (← reg d) (← reg b) (← reg x)))
  | .adds d n m k => do if k < 64 then some (.vg (.addShift .lsl .x (← reg d) (← reg n) (← reg m) k)) else none
  | .sub d n (.r m) => do some (.vg (.sub .x (← reg d) (← reg n) (← reg m)))
  | .sub d n (.i k) => do
    if k < 4096 then some (.vg (.subImm .x (← reg d) (← reg n) k))
    else if k % 4096 = 0 ∧ k / 4096 < 4096 then some (.vg (.subImm12 .x (← reg d) (← reg n) (k / 4096))) else none
  | .sub32 d n (.r m) => do some (.vg (.sub .w (← reg d) (← reg n) (← reg m)))
  | .sub32 d n (.i k) => do if k < 4096 then some (.vg (.subImm .w (← reg d) (← reg n) k)) else none
  | .subs d n (.r m) => do some (.vg (.subs .x (← reg d) (← reg n) (← reg m)))
  | .subs d n (.i k) => do if k < 4096 then some (.vg (.subsImm (← reg d) (← reg n) k)) else none
  | .subs32 d n (.r m) => do some (.vg (.subs .w (← reg d) (← reg n) (← reg m)))
  | .subs32 d n (.i k) => do if k < 4096 then some (.vg (.subsImm32 (← reg d) (← reg n) k)) else none
  | .mul d n m => do some (.vg (.mul .x (← reg d) (← reg n) (← reg m)))
  | .xor d n m => do some (.vg (.logic .eor .x (← reg d) (← reg n) (← reg m)))
  | .shl z d n k => do if k < (size z).bits then some (.vg (.lsl (size z) (← reg d) (← reg n) k)) else none
  | .shr z d n k => do if k < (size z).bits then some (.vg (.lsr (size z) (← reg d) (← reg n) k)) else none
  | .sar d n k => do if k < 64 then some (.vg (.asr .x (← reg d) (← reg n) k)) else none
  | .clz d n => do some (.vg (.clz .x (← reg d) (← reg n)))
  | .rbit d n => do some (.vg (.rbit .x (← reg d) (← reg n)))
  | .low .q d n k => do if 1 ≤ k ∧ k < 32 then some (.vg (.andImm (← reg d) (← reg n) 1 0 (k - 1))) else none
  | .low .d d n k => do if 1 ≤ k ∧ k < 32 then some (.vg (.andImm32 (← reg d) (← reg n) 0 (k - 1))) else none
  | .lows .q d n k => do if 1 ≤ k ∧ k < 32 then some (.vg (.andsImm (← reg d) (← reg n) 1 0 (k - 1))) else none
  | .ext d n k => do if 1 ≤ k ∧ k < 32 then some (.vg (.ubfx (← reg d) (← reg n) 0 k)) else none
  | .cmp .q a (.r b) => do some (.vg (.cmp (← reg a) (← reg b)))
  | .cmp .q a (.i k) => do
    if k < 4096 then some (.vg (.cmpImm (← reg a) k))
    else if k % 4096 = 0 ∧ k / 4096 < 4096 then some (.vg (.cmpImm12 .x (← reg a) (k / 4096))) else none
  | .cmp .d a (.r b) => do some (.vg (.cmp32 (← reg a) (← reg b)))
  | .cmp .d a (.i k) => do
    if k < 4096 then some (.vg (.cmpImm32 (← reg a) k))
    else if k % 4096 = 0 ∧ k / 4096 < 4096 then some (.vg (.cmpImm12 .w (← reg a) (k / 4096))) else none
  | .tst z a => do some (.vg (.tst (size z) (← reg a) (← reg a)))
  | .csel c z d n m => do some (.vg (.cselc (size z) (← reg d) (← reg n) (← reg m) (← code c)))
  | .or d n m => do some (.vg (.logic .orr .w (← reg d) (← reg n) (← reg m)))
  | .tsts a b => do some (.vg (.tst .x (← reg a) (← reg b)))
  | .bfi w d n => do if 1 ≤ w ∧ w < 8 then some (.vg (.bfxil (← reg d) (← reg n) 0 (8 * w))) else none
  | .ld w d a => do ldI w (← reg d) (← reg a.b) (← acc w a)
  | .st w a n => do stI w (← reg n) (← reg a.b) (← acc w a)
  | .ldx d a => do match ← acc 16 a with
    | .u o => some (.vg (.ldrq (xreg d) (← reg a.b) o)) | .s i => some (.vg (.ldurq (xreg d) (← reg a.b) i)) | _ => none
  | .stx a n => do match ← acc 16 a with
    | .u o => some (.vg (.strq (xreg n) (← reg a.b) o)) | .s i => some (.vg (.sturq (xreg n) (← reg a.b) i)) | _ => none
  | .arg d a => do if L.has a then some (.vg (.ldrSp (← reg d) (L.sp + a.off))) else none
  | .result (.r n) => do if L.ret % 8 = 0 then some (.vg (.strSp (← reg n) (L.sp + L.ret))) else none
  | .saved d => do if L.ret % 8 = 0 then some (.vg (.ldrSp (← reg d) (L.sp + L.ret))) else none
  | .and z d n m => do some (.vg (.logic .and (size z) (← reg d) (← reg n) (← reg m)))
  | .bic d n m => do some (.vg (.bic .x (← reg d) (← reg n) (← reg m)))
  | .orl d n m k => do if k < 64 then some (.vg (.logicShift .orr .lsl .x (← reg d) (← reg n) (← reg m) k)) else none
  | .shrv d n m => do some (.vg (.shiftv .lsr .x (← reg d) (← reg n) (← reg m)))
  | .bfx d n l w => do if 1 ≤ w ∧ l + w ≤ 64 then some (.vg (.ubfx (← reg d) (← reg n) l w)) else none
  | .addr d n m k => do if k < 64 then some (.vg (.addShift .lsr .x (← reg d) (← reg n) (← reg m) k)) else none
  | .addrs d n m k => do if k < 64 then some (.vg (.addsShift .lsr .x (← reg d) (← reg n) (← reg m) k)) else none
  | .cmpr a m k => do if k < 64 then some (.vg (.cmpShift .lsr .x (← reg a) (← reg m) k)) else none
  | .ccmp a b => do some (.vg (.ccmpR .x (← reg a) (← reg b) 0 .hs))
  | .glob d k => do some (.vg (.adrSym (← reg d) (← L.sym k)))
  | .ldp 1 d b k => do if k < 256 ∧ d ≠ b then some (.vg (.ldrPost .b (← reg d) (← reg b) k)) else none
  | .ldp 8 d b k => do if k < 256 ∧ d ≠ b then some (.vg (.ldrPost .x (← reg d) (← reg b) k)) else none
  | .ld2p x y b k => do if x ≠ y ∧ k % 16 = 0 ∧ k ≤ 1008 then some (.vg (.ldpqPost (xreg x) (xreg y) (← reg b) k)) else none
  | .st2p x y b k => do if k % 16 = 0 ∧ k ≤ 1008 then some (.vg (.stpqPost (xreg x) (xreg y) (← reg b) k)) else none
  | .ld2 x y a => do if x ≠ y ∧ a.x.isNone ∧ a.n = 0 ∧ a.d % 16 = 0 ∧ a.d ≤ 1008 then some (.vg (.ldpq (xreg x) (xreg y) (← reg a.b) a.d)) else none
  | .st2 a x y => do if a.x.isNone ∧ a.n = 0 ∧ a.d % 16 = 0 ∧ a.d ≤ 1008 then some (.vg (.stpq (xreg x) (xreg y) (← reg a.b) a.d)) else none
  | .movxr d n => do some (.vg (.fmovDX (xreg d) (← reg n)))
  | .movrx d n => do some (.vg (.fmovXD (← reg d) (xreg n)))
  | .ldd d a => do if a.x.isNone ∧ a.n = 0 ∧ a.d = 0 then some (.vg (.ldrd (xreg d) (← reg a.b) 0)) else none
  | .tbl8 d t i => some (.vg (.vop (.tbl8 (xreg d) (xreg t) (xreg i))))
  | .tbl d t u i => if succ t = some u then some (.vg (.vop (.tblN false 2 (xreg d) (xreg t) (xreg i)))) else none
  | .vadd d n m => some (.vg (.vop (.add .b16 (xreg d) (xreg n) (xreg m))))
  | .orq d n (.r m) => do some (.vg (.logic .orr .x (← reg d) (← reg n) (← reg m)))
  | .orq d n (.i k) => do if mask k then some (.vg (.orrImm (← reg d) (← reg n) 1 (rot k) (top k))) else none
  | .xori d n k => do if mask k then some (.eorImm (← reg d) (← reg n) 1 (rot k) (top k)) else none
  | .andi d n k => do if mask k then some (.vg (.andImm (← reg d) (← reg n) 1 (rot k) (top k))) else none
  | .shlv d n m => do some (.vg (.shiftv .lsl .x (← reg d) (← reg n) (← reg m)))
  | .cset c d => do some (.cset (← reg d) (← code c))
  | _ => none
/-- An offset that a load or a store cannot hold, of which the assembler adds a part first: if a small part is enough, that, and
otherwise all but its low 12 bits. -/
def near (w : Nat) (a : Adr) : Bool := (w = 2 ∨ w = 4) ∧ a.x.isNone ∧ a.n = 0 ∧ 4096 * w ≤ a.d ∧ a.d < 4095 * w + 4096
def far (w : Nat) (a : Adr) : Bool := (w = 1 ∨ w = 2 ∨ w = 4 ∨ w = 8) ∧ a.x.isNone ∧ a.n = 0 ∧ 4096 * w ≤ a.d ∧ a.d % 4096 % w = 0 ∧ a.d < 16777216
/-- What the instructions of a step are: one, but for constants and offsets that no instruction holds. -/
def multi (L : Lay) : I → Option (List VI)
  | .mov .q d (.i n) => do const (← reg d) n
  | .cmp .d a (.i k) =>
    if 65536 < k ∧ k < 4294967296 ∧ k % 65536 ≠ 0 then do
      some [.vg (.movz .w tmp (BitVec.ofNat 16 (k % 65536)) 0), .vg (.movk .w tmp (BitVec.ofNat 16 (k / 65536)) 1), .vg (.cmp32 (← reg a) tmp)]
    else (trans L (.cmp .d a (.i k))).map ([·])
  | .add .q d n (.i k) =>
    if 4096 < k ∧ k < 65536 ∧ k % 4096 ≠ 0 then do some [.vg (.movz .x tmp (BitVec.ofNat 16 k) 0), .vg (.add .x (← reg d) (← reg n) tmp)]
    else if 65536 < k ∧ k < 16777216 ∧ k % 4096 ≠ 0 then do
      some [.vg (.addImm .x (← reg d) (← reg n) (k % 4096)), .vg (.addImm12 .x (← reg d) (← reg d) (k / 4096))]
    else (trans L (.add .q d n (.i k))).map ([·])
  | .orq d n (.i k) =>
    if k < 65536 ∧ mask k = false then do some [.vg (.movz .x tmp (BitVec.ofNat 16 k) 0), .vg (.logic .orr .x (← reg d) (← reg n) tmp)]
    else (trans L (.orq d n (.i k))).map ([·])
  | .sub d n (.i k) =>
    if 4096 < k ∧ k < 65536 ∧ k % 4096 ≠ 0 then do some [.vg (.movz .x tmp (BitVec.ofNat 16 k) 0), .vg (.sub .x (← reg d) (← reg n) tmp)]
    else if 65536 < k ∧ k < 16777216 ∧ k % 4096 ≠ 0 then do
      some [.vg (.subImm .x (← reg d) (← reg n) (k % 4096)), .vg (.subImm12 .x (← reg d) (← reg d) (k / 4096))]
    else (trans L (.sub d n (.i k))).map ([·])
  | .ld w d a => if near w a then do some [.vg (.addImm .x tmp (← reg a.b) (a.d - 4095 * w)), ← ldI w (← reg d) tmp (.u (4095 * w))]
    else if far w a then do some [.vg (.addImm12 .x tmp (← reg a.b) (a.d / 4096)), ← ldI w (← reg d) tmp (.u (a.d % 4096))]
    else (trans L (.ld w d a)).map ([·])
  | .st w a n => if near w a then do some [.vg (.addImm .x tmp (← reg a.b) (a.d - 4095 * w)), ← stI w (← reg n) tmp (.u (4095 * w))]
    else if far w a then do some [.vg (.addImm12 .x tmp (← reg a.b) (a.d / 4096)), ← stI w (← reg n) tmp (.u (a.d % 4096))]
    else (trans L (.st w a n)).map ([·])
  | i => (trans L i).map ([·])

/-- A listing in Verified Garbage's instructions, and that every line has them. -/
def vcode {Lab : Type} (L : Lay) (code : Lab → List (Ln Lab)) (l : Lab) : List (Vn VI VC Lab) := trs (multi L) ctrans (code l)
def Whole {Lab : Type} (L : Lay) (code : Lab → List (Ln Lab)) : Prop := ∀ l, ((code l).all fun x => (x.tr (multi L) ctrans).isSome) = true
end Minlz.ARM64
