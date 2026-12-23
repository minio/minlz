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
  /-- `and wd, wn, #(2^k-1)`: AND (immediate), 32-bit. -/
  | and32 (d n : Reg) (k : Nat)
  /-- `ands xd, xn, #(2^k-1)`: ANDS (immediate). It sets N and Z from the result, and clears C and V. -/
  | ands (d n : Reg) (k : Nat)
  /-- `add xd, xn, xm, lsl #k`: ADD (shifted register). -/
  | addlsl (d n m : Reg) (k : Nat)
  /-- `add wd, wn, #i, lsl #12` and the same of 64 bits: ADD (immediate); and SUB (immediate). -/
  | addhi (z : Size) (d n : Reg) (i : Nat) | subhi (z : Size) (d n : Reg) (i : Nat)
  /-- `subs wd, wn, #i`: SUBS (immediate), 32-bit. -/
  | subs32i (d n : Reg) (i : Nat)
  /-- `cmp wn, wm`, `cmp wn, #i` and `cmp wn, #i, lsl #12`: SUBS (shifted register), and (immediate), 32-bit, with the zero register as
  destination. -/
  | cmp32 (n m : Reg) | cmp32i (n : Reg) (i : Nat) | cmp32hi (n : Reg) (i : Nat)
  /-- `asr xd, xn, #k`: SBFM. -/
  | asr (d n : Reg) (k : Nat)
  /-- `bfxil xd, xn, #0, #(8*w)`: BFM. The other bits of `xd` stay. -/
  | bfxil (w : Nat) (d n : Reg)
  /-- `ubfx xd, xn, #0, #k`: UBFM. -/
  | ubfx (d n : Reg) (k : Nat)
  /-- `mov wd, wn`: ORR (shifted register), 32-bit. -/
  | mov32 (d n : Reg)
  /-- Loads and stores of `w` bytes at `[xn, xm, lsl #k]`, where `2^k` is 1 or `w`: `ldrb wt`, `ldrh wt`, `ldr wt` and `ldr xt`, which clear
  the rest of `xt`, and `strb`, `strh` and `str`. LDRB, LDRH, LDR, STRB, STRH and STR (register). -/
  | ldrR (w : Nat) (t n m : Reg) (k : Nat) | strR (w : Nat) (t n m : Reg) (k : Nat)
  /-- `ldurb wt, [xn, #i]`, `ldur wt, [xn, #i]` and `ldur xt, [xn, #i]`: LDURB and LDUR. -/
  | ldurb (t n : Reg) (i : BitVec 9) | ldur (z : Size) (t n : Reg) (i : BitVec 9)
  /-- `sturb wt, [xn, #i]`, `sturh wt, [xn, #i]`, `stur wt, [xn, #i]`, `stur xt, [xn, #i]` and `stur qt, [xn, #i]`: STURB, STURH, STUR and
  STUR (SIMD&FP). -/
  | sturb (t n : Reg) (i : BitVec 9) | sturh (t n : Reg) (i : BitVec 9) | stur (z : Size) (t n : Reg) (i : BitVec 9)
  | sturq (t : VReg) (n : Reg) (i : BitVec 9)

/-- The sizes of a load or a store, and the shifts that each has. -/
def scaled (w k : Nat) : Bool := (w, k) ∈ [(1, 0), (2, 0), (2, 1), (4, 0), (4, 2), (8, 0), (8, 3)]
def vexec : VI → State → Option State
  | .vg i, s => exec i s
  | .and32 d n k, s => some (s.write .w d (s.read .w n &&& BitVec.ofNat 32 (2 ^ k - 1)))
  | .ands d n k, s =>
    let r := s.read .x n &&& BitVec.ofNat 64 (2 ^ k - 1)
    some { s.write .x d r with nf := r.msb, zf := decide (r = 0), c := false, vf := false }
  | .addlsl d n m k, s => if k < 64 then some (s.write .x d (s.read .x n + s.read .x m <<< k)) else none
  | .addhi z d n i, s => if i < 4096 then some (s.write z d (s.read z n + BitVec.ofNat _ (4096 * i))) else none
  | .subhi z d n i, s => if i < 4096 then some (s.write z d (s.read z n - BitVec.ofNat _ (4096 * i))) else none
  | .subs32i d n i, s => if i < 4096 then some (s.addWithCarry .w d (s.read .w n) (~~~BitVec.ofNat 32 i) true) else none
  | .cmp32 n m, s => some (s.flagsAdd (s.read .w n) (~~~s.read .w m) true)
  | .cmp32i n i, s => if i < 4096 then some (s.flagsAdd (s.read .w n) (~~~BitVec.ofNat 32 i) true) else none
  | .cmp32hi n i, s => if i < 4096 then some (s.flagsAdd (s.read .w n) (~~~BitVec.ofNat 32 (4096 * i)) true) else none
  | .asr d n k, s => if k < 64 then some (s.write .x d ((s.read .x n).sshiftRight k)) else none
  | .bfxil w d n, s => if 1 ≤ w ∧ w < 8 then
      some (s.write .x d (((s.gpr d).extractLsb' (8 * w) (64 - 8 * w) ++ (s.gpr n).setWidth (8 * w)).setWidth 64)) else none
  | .ubfx d n k, s => if 1 ≤ k ∧ k ≤ 64 then some (s.write .x d (((s.gpr n).setWidth k).setWidth 64)) else none
  | .mov32 d n, s => some (s.write .w d (s.read .w n))
  | .ldrR w t n m k, s => if scaled w k then (s.load (s.gpr n + s.gpr m <<< k) w).map fun v => s.write .x t (v.setWidth 64) else none
  | .strR w t n m k, s => if scaled w k then s.store (s.gpr n + s.gpr m <<< k) w ((s.gpr t).setWidth (8 * w)) else none
  | .ldurb t n i, s => (s.load (s.gpr n + i.signExtend 64) 1).map fun v => s.write .w t (v.setWidth 32)
  | .ldur z t n i, s => (s.load (s.gpr n + i.signExtend 64) z.bytes).map fun v => s.write z t (v.setWidth z.bits)
  | .sturb t n i, s => s.store (s.gpr n + i.signExtend 64) 1 ((s.read .w t).setWidth 8)
  | .sturh t n i, s => s.store (s.gpr n + i.signExtend 64) 2 ((s.read .w t).setWidth 16)
  | .stur z t n i, s => s.store (s.gpr n + i.signExtend 64) z.bytes ((s.read z t).setWidth (8 * z.bytes))
  | .sturq t n i, s => s.store (s.gpr n + i.signExtend 64) 16 (s.v t)

/-- A condition of `B.cond`, or bit 0 of a register: `TBNZ` if `nz`, and `TBZ` if not. -/
inductive VC | c (c : CondCode) | tb (nz : Bool) (r : Reg)
def eval : VC → State → Option Bool
  | .c c, s => some (c.holds s)
  | .tb nz r, s => some ((s.gpr r).getLsbD 0 == nz)

/-- amd64's BP has no counterpart, and `trans` refuses it. `f0` to `f4`, which are slots of the stack on amd64, are registers here. -/
def reg : R → Option Reg
  | .ax => some .x0 | .cx => some .x1 | .dx => some .x2 | .bx => some .x3 | .si => some .x5 | .di => some .x6 | .r8 => some .x7
  | .r9 => some .x8 | .r10 => some .x9 | .r11 => some .x10 | .r12 => some .x11 | .r13 => some .x12 | .r14 => some .x13
  | .r15 => some .x14 | .t1 => some .x15 | .t2 => some .x16 | .bp => none
  | .f0 => some .x21 | .f1 => some .x22 | .f2 => some .x19 | .f3 => some .x20 | .f4 => some .x23
def xreg : X → VReg | .x0 => .v0 | .x1 => .v1 | .x2 => .v2 | .x3 => .v3 | .x4 => .v4 | .x5 => .v5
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

def ldI (w : Nat) (d n : Reg) (c : Acc) : Option VI := match w, c with
  | 1, .u o => some (.vg (.ldrb d n o)) | 2, .u o => some (.vg (.ldrh d n o)) | 4, .u o => some (.vg (.ldr .w d n o))
  | 8, .u o => some (.vg (.ldr .x d n o))
  | 1, .s i => some (.ldurb d n i) | 2, .s i => some (.vg (.ldurh d n i)) | 4, .s i => some (.ldur .w d n i) | 8, .s i => some (.ldur .x d n i)
  | w, .r m k => if scaled w k then some (.ldrR w d n m k) else none | _, _ => none
def stI (w : Nat) (d n : Reg) (c : Acc) : Option VI := match w, c with
  | 1, .u o => some (.vg (.strb d n o)) | 2, .u o => some (.vg (.strh d n o)) | 4, .u o => some (.vg (.str .w d n o))
  | 8, .u o => some (.vg (.str .x d n o))
  | 1, .s i => some (.sturb d n i) | 2, .s i => some (.sturh d n i) | 4, .s i => some (.stur .w d n i) | 8, .s i => some (.stur .x d n i)
  | w, .r m k => if scaled w k then some (.strR w d n m k) else none | _, _ => none

/-- `d := n`, as Go's assembler does it: from the zero register; with ORR if the instruction can hold `n`, which it can if the bits of `n`
that are set are in a row; and otherwise 16 bits at a time, leaving out those that are 0. -/
def const (d : Reg) (n : Nat) : Option (List VI) :=
  let a := (List.range 64).findIdx fun i => n.testBit i
  let b := (n / 2 ^ a).log2
  let part i := n / 65536 ^ i % 65536
  if n = 0 then some [.vg (.movZr d)]
  else if n < 18446744073709551616 ∧ decodeBitMaskValid 1 ((64 - a) % 64) b = true ∧ decodeBitMask 1 ((64 - a) % 64) b = BitVec.ofNat 64 n then
    some [.vg (.movBitmask d 1 ((64 - a) % 64) b)]
  else if n < 18446744073709551616 ∧ part 0 ≠ 0 then some (.vg (.movz .x d (BitVec.ofNat 16 (part 0)) 0) ::
    ([1, 2, 3].filter fun i => part i ≠ 0).map fun i => .vg (.movk .x d (BitVec.ofNat 16 (part i)) i))
  else none

/-- The conditions of flags. -/
def code : Asm.Cond → Option CondCode
  | .e => some .eq | .ne => some .ne | .b => some .lo | .ae => some .hs | .a => some .hi | .be => some .ls
  | .lt => some .lt | .ge => some .ge | .gt => some .gt | .le => some .le | _ => none
def ctrans : Asm.Cond → Option VC
  | .odd r => (reg r).map (.tb true) | .even r => (reg r).map (.tb false) | c => (code c).map .c

/-- What the instruction is, in a function that uses the stack as `L` says. -/
def trans (L : Lay) : I → Option VI
  | .mov .q d (.r n) => do some (.vg (.mov (← reg d) (← reg n)))
  | .mov .d d (.r n) => do some (.mov32 (← reg d) (← reg n))
  | .add z d n (.r m) => do some (.vg (.add (size z) (← reg d) (← reg n) (← reg m)))
  | .add z d n (.i k) => do
    if k < 4096 then some (.vg (.addImm (size z) (← reg d) (← reg n) k))
    else if k % 4096 = 0 ∧ k / 4096 < 4096 then some (.addhi (size z) (← reg d) (← reg n) (k / 4096)) else none
  | .adds d n m k => do if k < 64 then some (.addlsl (← reg d) (← reg n) (← reg m) k) else none
  | .sub d n (.r m) => do some (.vg (.sub .x (← reg d) (← reg n) (← reg m)))
  | .sub d n (.i k) => do
    if k < 4096 then some (.vg (.subImm .x (← reg d) (← reg n) k))
    else if k % 4096 = 0 ∧ k / 4096 < 4096 then some (.subhi .x (← reg d) (← reg n) (k / 4096)) else none
  | .sub32 d n (.r m) => do some (.vg (.sub .w (← reg d) (← reg n) (← reg m)))
  | .sub32 d n (.i k) => do if k < 4096 then some (.vg (.subImm .w (← reg d) (← reg n) k)) else none
  | .subs d n (.r m) => do some (.vg (.subs .x (← reg d) (← reg n) (← reg m)))
  | .subs d n (.i k) => do if k < 4096 then some (.vg (.subsImm (← reg d) (← reg n) k)) else none
  | .subs32 d n (.r m) => do some (.vg (.subs .w (← reg d) (← reg n) (← reg m)))
  | .subs32 d n (.i k) => do if k < 4096 then some (.subs32i (← reg d) (← reg n) k) else none
  | .mul d n m => do some (.vg (.mul .x (← reg d) (← reg n) (← reg m)))
  | .xor d n m => do some (.vg (.logic .eor .x (← reg d) (← reg n) (← reg m)))
  | .shl z d n k => do if k < (size z).bits then some (.vg (.lsl (size z) (← reg d) (← reg n) k)) else none
  | .shr z d n k => do if k < (size z).bits then some (.vg (.lsr (size z) (← reg d) (← reg n) k)) else none
  | .sar d n k => do if k < 64 then some (.asr (← reg d) (← reg n) k) else none
  | .clz d n => do some (.vg (.clz .x (← reg d) (← reg n)))
  | .rbit d n => do some (.vg (.rbit .x (← reg d) (← reg n)))
  | .low .q d n k => do if 1 ≤ k ∧ k < 32 then some (.vg (.andImm (← reg d) (← reg n) 1 0 (k - 1))) else none
  | .low .d d n k => do if 1 ≤ k ∧ k < 32 then some (.and32 (← reg d) (← reg n) k) else none
  | .lows .q d n k => do if 1 ≤ k ∧ k < 32 then some (.ands (← reg d) (← reg n) k) else none
  | .ext d n k => do if 1 ≤ k ∧ k < 32 then some (.ubfx (← reg d) (← reg n) k) else none
  | .cmp .q a (.r b) => do some (.vg (.cmp (← reg a) (← reg b)))
  | .cmp .q a (.i k) => do if k < 4096 then some (.vg (.cmpImm (← reg a) k)) else none
  | .cmp .d a (.r b) => do some (.cmp32 (← reg a) (← reg b))
  | .cmp .d a (.i k) => do
    if k < 4096 then some (.cmp32i (← reg a) k)
    else if k % 4096 = 0 ∧ k / 4096 < 4096 then some (.cmp32hi (← reg a) (k / 4096)) else none
  | .tst z a => do some (.vg (.tst (size z) (← reg a) (← reg a)))
  | .csel c z d n m => do some (.vg (.cselc (size z) (← reg d) (← reg n) (← reg m) (← code c)))
  | .or d n m => do some (.vg (.logic .orr .w (← reg d) (← reg n) (← reg m)))
  | .tsts a b => do some (.vg (.tst .x (← reg a) (← reg b)))
  | .bfi w d n => do if 1 ≤ w ∧ w < 8 then some (.bfxil w (← reg d) (← reg n)) else none
  | .ld w d a => do ldI w (← reg d) (← reg a.b) (← acc w a)
  | .st w a n => do stI w (← reg n) (← reg a.b) (← acc w a)
  | .ldx d a => do match ← acc 16 a with
    | .u o => some (.vg (.ldrq (xreg d) (← reg a.b) o)) | .s i => some (.vg (.ldurq (xreg d) (← reg a.b) i)) | _ => none
  | .stx a n => do match ← acc 16 a with
    | .u o => some (.vg (.strq (xreg n) (← reg a.b) o)) | .s i => some (.sturq (xreg n) (← reg a.b) i) | _ => none
  | .arg d a => do if a.off + 8 ≤ L.args then some (.vg (.ldrSp (← reg d) (L.sp + a.off))) else none
  | .result (.r n) => do if L.ret % 8 = 0 then some (.vg (.strSp (← reg n) (L.sp + L.ret))) else none
  | _ => none
/-- An offset that a load or a store of 2 or 4 bytes cannot hold, of which the assembler adds a part first: if a small part is enough,
that, and otherwise all of it. -/
def near (w : Nat) (a : Adr) : Bool := (w = 2 ∨ w = 4) ∧ a.x.isNone ∧ a.n = 0 ∧ 4096 * w ≤ a.d ∧ a.d < 4095 * w + 4096
def far (w : Nat) (a : Adr) : Bool := (w = 2 ∨ w = 4) ∧ a.x.isNone ∧ a.n = 0 ∧ 4096 * w ≤ a.d ∧ a.d % 4096 = 0 ∧ a.d < 16777216
/-- What the instructions of a step are: one, but for constants and offsets that no instruction holds. -/
def multi (L : Lay) : I → Option (List VI)
  | .mov .q d (.i n) => do const (← reg d) n
  | .cmp .d a (.i k) =>
    if 65536 < k ∧ k < 4294967296 ∧ k % 65536 ≠ 0 then do
      some [.vg (.movz .w tmp (BitVec.ofNat 16 (k % 65536)) 0), .vg (.movk .w tmp (BitVec.ofNat 16 (k / 65536)) 1), .cmp32 (← reg a) tmp]
    else (trans L (.cmp .d a (.i k))).map ([·])
  | .sub d n (.i k) =>
    if 4096 < k ∧ k < 16777216 ∧ k % 4096 ≠ 0 then do
      some [.vg (.subImm .x (← reg d) (← reg n) (k % 4096)), .subhi .x (← reg d) (← reg d) (k / 4096)]
    else (trans L (.sub d n (.i k))).map ([·])
  | .ld w d a => if near w a then do some [.vg (.addImm .x tmp (← reg a.b) (a.d - 4095 * w)), ← ldI w (← reg d) tmp (.u (4095 * w))]
    else if far w a then do some [.addhi .x tmp (← reg a.b) (a.d / 4096), ← ldI w (← reg d) tmp (.u 0)]
    else (trans L (.ld w d a)).map ([·])
  | .st w a n => if near w a then do some [.vg (.addImm .x tmp (← reg a.b) (a.d - 4095 * w)), ← stI w (← reg n) tmp (.u (4095 * w))]
    else if far w a then do some [.addhi .x tmp (← reg a.b) (a.d / 4096), ← stI w (← reg n) tmp (.u 0)]
    else (trans L (.st w a n)).map ([·])
  | i => (trans L i).map ([·])

/-- A listing in Verified Garbage's instructions, and that every line has them. -/
def vcode {Lab : Type} (L : Lay) (code : Lab → List (Ln Lab)) (l : Lab) : List (Vn VI VC Lab) := trs (multi L) ctrans (code l)
def Whole {Lab : Type} (L : Lay) (code : Lab → List (Ln Lab)) : Prop := ∀ l, ((code l).all fun x => (x.tr (multi L) ctrans).isSome) = true
end Minlz.ARM64
