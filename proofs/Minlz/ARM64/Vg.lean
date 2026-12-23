import Minlz.Link
import VerifiedGarbage.TCB.AArch64.Isa
/-! Verified Garbage's arm64 machine: its `State`, `exec` and `CondCode.holds`, unmodified. Trusted here: the instructions it does
not have (`VI` and `VC`), from the Arm Architecture Reference Manual (DDI 0487, C6.2 and C7.2), and `trans`, which names the
instructions of the decoder's steps. That the names are right is checked again by check/check.py, which compares them with the
machine code. `Minlz.Decode.Machine` is only a means of proof. -/
namespace Minlz.ARM64
open Minlz.Decode
open VG hiding Byte
open VG.AArch64 hiding Cond

/-- Verified Garbage's instructions, and the ones it lacks. Each is written as GNU as has it. -/
inductive VI
  | vg (i : Instr)
  /-- `and wd, wn, #(2^k-1)`: AND (immediate), 32-bit. -/
  | and32 (d n : Reg) (k : Nat)
  /-- `ands xd, xn, #(2^k-1)`: ANDS (immediate). It sets N and Z from the result, and clears C and V. -/
  | ands (d n : Reg) (k : Nat)
  /-- `add wd, wn, #i, lsl #12`: ADD (immediate), 32-bit. -/
  | add32hi (d n : Reg) (i : Nat)
  /-- `cmp wn, wm` and `cmp wn, #i`: SUBS (shifted register), and (immediate), 32-bit, with the zero register as destination. -/
  | cmp32 (n m : Reg) | cmp32i (n : Reg) (i : Nat)
  /-- `bfxil xd, xn, #0, #(8*w)`: BFM. The other bits of `xd` stay. -/
  | bfxil (w : Nat) (d n : Reg)
  /-- `ubfx xd, xn, #0, #k`: UBFM. -/
  | ubfx (d n : Reg) (k : Nat)
  /-- `mov wd, wn`: ORR (shifted register), 32-bit. -/
  | mov32 (d n : Reg)
  /-- `ldr wt, [xn, xm]`, `str wt, [xn, xm]` and `strh wt, [xn, xm]`: LDR, STR and STRH (register), `LSL #0`. -/
  | ldrR (t n m : Reg) | strR (t n m : Reg) | strhR (t n m : Reg)
  /-- `ldurb wt, [xn, #i]`, `ldur wt, [xn, #i]` and `ldur xt, [xn, #i]`: LDURB and LDUR. -/
  | ldurb (t n : Reg) (i : BitVec 9) | ldur (z : Size) (t n : Reg) (i : BitVec 9)
  /-- `sturb wt, [xn, #i]`, `stur wt, [xn, #i]`, `stur xt, [xn, #i]` and `stur qt, [xn, #i]`: STURB, STUR and STUR (SIMD&FP). -/
  | sturb (t n : Reg) (i : BitVec 9) | stur (z : Size) (t n : Reg) (i : BitVec 9) | sturq (t : VReg) (n : Reg) (i : BitVec 9)

def vexec : VI → State → Option State
  | .vg i, s => exec i s
  | .and32 d n k, s => some (s.write .w d (s.read .w n &&& BitVec.ofNat 32 (2 ^ k - 1)))
  | .ands d n k, s =>
    let r := s.read .x n &&& BitVec.ofNat 64 (2 ^ k - 1)
    some { s.write .x d r with nf := r.msb, zf := decide (r = 0), c := false, vf := false }
  | .add32hi d n i, s => if i < 4096 then some (s.write .w d (s.read .w n + BitVec.ofNat 32 (4096 * i))) else none
  | .cmp32 n m, s => some (s.flagsAdd (s.read .w n) (~~~s.read .w m) true)
  | .cmp32i n i, s => if i < 4096 then some (s.flagsAdd (s.read .w n) (~~~BitVec.ofNat 32 i) true) else none
  | .bfxil w d n, s => if 1 ≤ w ∧ w < 8 then
      some (s.write .x d (((s.gpr d).extractLsb' (8 * w) (64 - 8 * w) ++ (s.gpr n).setWidth (8 * w)).setWidth 64)) else none
  | .ubfx d n k, s => if 1 ≤ k ∧ k ≤ 64 then some (s.write .x d (((s.gpr n).setWidth k).setWidth 64)) else none
  | .mov32 d n, s => some (s.write .w d (s.read .w n))
  | .ldrR t n m, s => (s.load (s.gpr n + s.gpr m) 4).map fun v => s.write .w t v
  | .strR t n m, s => s.store (s.gpr n + s.gpr m) 4 (s.read .w t)
  | .strhR t n m, s => s.store (s.gpr n + s.gpr m) 2 ((s.read .w t).setWidth 16)
  | .ldurb t n i, s => (s.load (s.gpr n + i.signExtend 64) 1).map fun v => s.write .w t (v.setWidth 32)
  | .ldur z t n i, s => (s.load (s.gpr n + i.signExtend 64) z.bytes).map fun v => s.write z t (v.setWidth z.bits)
  | .sturb t n i, s => s.store (s.gpr n + i.signExtend 64) 1 ((s.read .w t).setWidth 8)
  | .stur z t n i, s => s.store (s.gpr n + i.signExtend 64) z.bytes ((s.read z t).setWidth (8 * z.bytes))
  | .sturq t n i, s => s.store (s.gpr n + i.signExtend 64) 16 (s.v t)

/-- A condition of `B.cond`, or bit 0 of a register: `TBNZ` if `nz`, and `TBZ` if not. -/
inductive VC | c (c : CondCode) | tb (nz : Bool) (r : Reg)
def eval : VC → State → Option Bool
  | .c c, s => some (c.holds s)
  | .tb nz r, s => some ((s.gpr r).getLsbD 0 == nz)

/-- amd64's BP has no counterpart, and `trans` refuses it. -/
def reg : R → Option Reg
  | .ax => some .x0 | .cx => some .x1 | .dx => some .x2 | .bx => some .x3 | .si => some .x5 | .di => some .x6 | .r8 => some .x7
  | .r9 => some .x8 | .r10 => some .x9 | .r11 => some .x10 | .r12 => some .x11 | .r13 => some .x12 | .r14 => some .x13
  | .r15 => some .x14 | .t1 => some .x15 | .t2 => some .x16 | .bp => none
def xreg : X → VReg | .x0 => .v0 | .x1 => .v1 | .x2 => .v2 | .x3 => .v3 | .x4 => .v4 | .x5 => .v5
def size : Sz → Size | .d => .w | .q => .x

/-- How an access of `k` bytes has its address: with an offset that is scaled, one that is not, or a second register. Go's
assembler takes the first that can be. -/
inductive Acc | u (o : Nat) | s (i : BitVec 9) | r (m : Reg)
def acc (k : Nat) (a : Adr) : Option Acc := match a.x with
  | some x => if a.d = 0 ∧ a.n = 0 then (reg x).map .r else none
  | none => if a.n = 0 ∧ a.d % k = 0 ∧ a.d < 4096 * k then some (.u a.d)
    else if a.d < 256 ∧ a.n ≤ 256 then some (.s (BitVec.ofInt 9 ((a.d : Int) - a.n))) else none

def ldI (w : Nat) (d n : Reg) (c : Acc) : Option VI := match w, c with
  | 1, .u o => some (.vg (.ldrb d n o)) | 2, .u o => some (.vg (.ldrh d n o)) | 4, .u o => some (.vg (.ldr .w d n o))
  | 8, .u o => some (.vg (.ldr .x d n o))
  | 1, .s i => some (.ldurb d n i) | 2, .s i => some (.vg (.ldurh d n i)) | 4, .s i => some (.ldur .w d n i) | 8, .s i => some (.ldur .x d n i)
  | 4, .r m => some (.ldrR d n m) | _, _ => none
def stI (w : Nat) (d n : Reg) (c : Acc) : Option VI := match w, c with
  | 1, .u o => some (.vg (.strb d n o)) | 2, .u o => some (.vg (.strh d n o)) | 4, .u o => some (.vg (.str .w d n o))
  | 8, .u o => some (.vg (.str .x d n o))
  | 1, .s i => some (.sturb d n i) | 4, .s i => some (.stur .w d n i) | 8, .s i => some (.stur .x d n i)
  | 4, .r m => some (.strR d n m) | 2, .r m => some (.strhR d n m) | _, _ => none

/-- There is no frame, so the arguments begin at 8(SP). -/
def trans : I → Option VI
  | .mov .q d (.r n) => do some (.vg (.mov (← reg d) (← reg n)))
  | .mov .d d (.r n) => do some (.mov32 (← reg d) (← reg n))
  | .mov .q d (.i 0) => do some (.vg (.movZr (← reg d)))
  | .mov .q d (.i 1) => do some (.vg (.movBitmask (← reg d) 1 0 0))
  | .mov .q d (.i 2) => do some (.vg (.movBitmask (← reg d) 1 63 0))
  | .mov .q d (.i 3) => do some (.vg (.movBitmask (← reg d) 1 0 1))
  | .add z d n (.r m) => do some (.vg (.add (size z) (← reg d) (← reg n) (← reg m)))
  | .add .q d n (.i k) => do if k < 4096 then some (.vg (.addImm .x (← reg d) (← reg n) k)) else none
  | .add .d d n (.i k) => do
    if k < 4096 then some (.vg (.addImm .w (← reg d) (← reg n) k))
    else if k % 4096 = 0 ∧ k / 4096 < 4096 then some (.add32hi (← reg d) (← reg n) (k / 4096)) else none
  | .sub d n (.r m) => do some (.vg (.sub .x (← reg d) (← reg n) (← reg m)))
  | .sub d n (.i k) => do if k < 4096 then some (.vg (.subImm .x (← reg d) (← reg n) k)) else none
  | .subs d n (.r m) => do some (.vg (.subs .x (← reg d) (← reg n) (← reg m)))
  | .subs d n (.i k) => do if k < 4096 then some (.vg (.subsImm (← reg d) (← reg n) k)) else none
  | .shr z d n k => do if k < 32 then some (.vg (.lsr (size z) (← reg d) (← reg n) k)) else none
  | .low .q d n k => do if 1 ≤ k ∧ k < 32 then some (.vg (.andImm (← reg d) (← reg n) 1 0 (k - 1))) else none
  | .low .d d n k => do if 1 ≤ k ∧ k < 32 then some (.and32 (← reg d) (← reg n) k) else none
  | .lows .q d n k => do if 1 ≤ k ∧ k < 32 then some (.ands (← reg d) (← reg n) k) else none
  | .ext d n k => do if 1 ≤ k ∧ k < 32 then some (.ubfx (← reg d) (← reg n) k) else none
  | .cmp .q a (.r b) => do some (.vg (.cmp (← reg a) (← reg b)))
  | .cmp .q a (.i k) => do if k < 4096 then some (.vg (.cmpImm (← reg a) k)) else none
  | .cmp .d a (.r b) => do some (.cmp32 (← reg a) (← reg b))
  | .cmp .d a (.i k) => do if k < 4096 then some (.cmp32i (← reg a) k) else none
  | .tst z a => do some (.vg (.tst (size z) (← reg a) (← reg a)))
  | .csel z d n m => do some (.vg (.cselc (size z) (← reg d) (← reg n) (← reg m) .eq))
  | .bfi w d n => do if 1 ≤ w ∧ w < 8 then some (.bfxil w (← reg d) (← reg n)) else none
  | .ld w d a => do ldI w (← reg d) (← reg a.b) (← acc w a)
  | .st w a n => do stI w (← reg n) (← reg a.b) (← acc w a)
  | .ldx d a => do match ← acc 16 a with
    | .u o => some (.vg (.ldrq (xreg d) (← reg a.b) o)) | .s i => some (.vg (.ldurq (xreg d) (← reg a.b) i)) | _ => none
  | .stx a n => do match ← acc 16 a with
    | .u o => some (.vg (.strq (xreg n) (← reg a.b) o)) | .s i => some (.sturq (xreg n) (← reg a.b) i) | _ => none
  | .arg d a => do some (.vg (.ldrSp (← reg d) (8 + a.off)))
  | .result (.r n) => do some (.vg (.strSp (← reg n) 56))
  | _ => none

def ctrans : Decode.Cond → Option VC
  | .e => some (.c .eq) | .ne => some (.c .ne) | .b => some (.c .lo) | .ae => some (.c .hs) | .a => some (.c .hi) | .be => some (.c .ls)
  | .odd r => (reg r).map (.tb true) | .even r => (reg r).map (.tb false)

/-- The decoder in Verified Garbage's instructions. `trans_all` says that none is dropped. -/
def vcode (l : Lab) : List (Vn VI VC Lab) := (code .arm64 l).filterMap (·.tr trans ctrans)
theorem trans_all (l : Lab) : ((code .arm64 l).all fun x => (x.tr trans ctrans).isSome) = true := by
  cases l <;> decide +kernel
end Minlz.ARM64
