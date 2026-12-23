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
  /-- `cmp xn, #i, lsl #12`: SUBS (immediate), 64-bit, with the zero register as destination. -/
  | cmphi (n : Reg) (i : Nat)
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
  /-- `orr xd, xn, xm, lsl #k`, `add xd, xn, xm, lsr #k`, `adds xd, xn, xm, lsr #k` and `cmp xn, xm, lsr #k`: ORR, ADD, ADDS and SUBS
  (shifted register). -/
  | orlsl (d n m : Reg) (k : Nat) | addlsr (d n m : Reg) (k : Nat) | addslsr (d n m : Reg) (k : Nat) | cmplsr (n m : Reg) (k : Nat)
  /-- `bic xd, xn, xm`: BIC (shifted register). The models have it with a rotation, which is another encoding. -/
  | bic (d n m : Reg)
  /-- `lsr xd, xn, xm`: LSRV. The shift is `xm` modulo 64. -/
  | lsrv (d n m : Reg)
  /-- `ubfx xd, xn, #l, #w`: UBFM. -/
  | ubfxl (d n : Reg) (l w : Nat)
  /-- `ccmp xn, xm, #0, hs`: CCMP (register). The flags of the compare if the condition holds, and otherwise all clear. -/
  | ccmphs (n m : Reg)
  /-- `ldrb wt, [xn], #k`, `ldr xt, [xn], #k`: LDRB and LDR (immediate), post-index. `n` and `t` are not the same. -/
  | ldrbpost (t n : Reg) (k : Nat) | ldrpost (t n : Reg) (k : Nat)
  /-- `ldp qt, qu, [xn], #k` and `stp qt, qu, [xn], #k`: LDP and STP (SIMD&FP), post-index. -/
  | ldpqpost (t u : VReg) (n : Reg) (k : Nat) | stpqpost (t u : VReg) (n : Reg) (k : Nat)
  /-- `fmov dd, xn` and `fmov xd, dn`: FMOV (general). The first clears the upper half of the vector register. -/
  | fmovdx (d : VReg) (n : Reg) | fmovxd (d : Reg) (n : VReg)
  /-- `ldr dt, [xn]`: LDR (immediate, SIMD&FP) of 64 bits, which clears the upper half. -/
  | ldrd (t : VReg) (n : Reg)
  /-- `tbl vd.8b, {vn.16b}, vm.8b`: TBL, which clears the upper half. -/
  | tbl8 (d n m : VReg)
  /-- `orr xd, xn, #imm` and `eor xd, xn, #imm`: ORR and EOR (immediate), 64-bit, of the bitmask that the fields encode, as for AND. -/
  | orImm (d n : Reg) (bitN immr imms : Nat) | eorImm (d n : Reg) (bitN immr imms : Nat)
  /-- `lsl xd, xn, xm`: LSLV. The shift is `xm` modulo 64. -/
  | lslv (d n m : Reg)
  /-- `cset xd, c`: CSINC of the zero register, with the opposite condition. -/
  | cset (d : Reg) (c : CondCode)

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
  | .cmphi n i, s => if i < 4096 then some (s.flagsAdd (s.read .x n) (~~~BitVec.ofNat 64 (4096 * i)) true) else none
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
  | .orlsl d n m k, s => if k < 64 then some (s.write .x d (s.read .x n ||| s.read .x m <<< k)) else none
  | .addlsr d n m k, s => if k < 64 then some (s.write .x d (s.read .x n + s.read .x m >>> k)) else none
  | .addslsr d n m k, s => if k < 64 then some (s.addWithCarry .x d (s.read .x n) (s.read .x m >>> k) false) else none
  | .cmplsr n m k, s => if k < 64 then some (s.flagsAdd (s.read .x n) (~~~(s.read .x m >>> k)) true) else none
  | .bic d n m, s => some (s.write .x d (s.read .x n &&& ~~~s.read .x m))
  | .lsrv d n m, s => some (s.write .x d (s.read .x n >>> ((s.gpr m).toNat % 64)))
  | .ubfxl d n l w, s => if 1 ≤ w ∧ l + w ≤ 64 then some (s.write .x d (((s.gpr n).extractLsb' l w).setWidth 64)) else none
  | .ccmphs n m, s => some (if s.c then s.flagsAdd (s.read .x n) (~~~s.read .x m) true else { s with nf := false, zf := false, c := false, vf := false })
  | .ldrbpost t n k, s => if k < 256 ∧ t ≠ n then (s.load (s.gpr n) 1).map fun v => (s.write .w t (v.setWidth 32)).write .x n (s.gpr n + BitVec.ofNat 64 k) else none
  | .ldrpost t n k, s => if k < 256 ∧ t ≠ n then (s.load (s.gpr n) 8).map fun v => (s.write .x t v).write .x n (s.gpr n + BitVec.ofNat 64 k) else none
  | .ldpqpost t u n k, s => if t ≠ u ∧ k % 16 = 0 ∧ k ≤ 1008 then
      (s.load (s.gpr n) 16).bind fun a => (s.load (s.gpr n + 16) 16).map fun b => ((s.setV t a).setV u b).write .x n (s.gpr n + BitVec.ofNat 64 k) else none
  | .stpqpost t u n k, s => if k % 16 = 0 ∧ k ≤ 1008 then
      (s.store (s.gpr n) 16 (s.v t)).bind fun s' => (s'.store (s.gpr n + 16) 16 (s.v u)).map fun s' => s'.write .x n (s.gpr n + BitVec.ofNat 64 k) else none
  | .fmovdx d n, s => some (s.setV d ((s.gpr n).setWidth 128))
  | .fmovxd d n, s => some (s.write .x d ((s.v n).setWidth 64))
  | .ldrd t n, s => (s.load (s.gpr n) 8).map fun v => s.setV t (v.setWidth 128)
  | .tbl8 d n m, s => some (s.setV d (ofVBytes fun i => let j := (vbyte (s.v m) i).toNat
      if i < 8 ∧ j < 16 then vbyte (s.v n) j else 0))
  | .orImm d n b r i, s => if decodeBitMaskValid b r i then some (s.write .x d (s.read .x n ||| decodeBitMask b r i)) else none
  | .eorImm d n b r i, s => if decodeBitMaskValid b r i then some (s.write .x d (s.read .x n ^^^ decodeBitMask b r i)) else none
  | .lslv d n m, s => some (s.write .x d (s.read .x n <<< ((s.gpr m).toNat % 64)))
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
  | .mov .d d (.r n) => do some (.mov32 (← reg d) (← reg n))
  | .add z d n (.r m) => do some (.vg (.add (size z) (← reg d) (← reg n) (← reg m)))
  | .add z d n (.i k) => do
    if k < 4096 then some (.vg (.addImm (size z) (← reg d) (← reg n) k))
    else if k % 4096 = 0 ∧ k / 4096 < 4096 then some (.addhi (size z) (← reg d) (← reg n) (k / 4096)) else none
  | .lea .q d ⟨b, some x, 0, 0, .x1⟩ => do some (.vg (.add .x (← reg d) (← reg b) (← reg x)))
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
  | .cmp .q a (.i k) => do
    if k < 4096 then some (.vg (.cmpImm (← reg a) k))
    else if k % 4096 = 0 ∧ k / 4096 < 4096 then some (.cmphi (← reg a) (k / 4096)) else none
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
  | .arg d a => do if L.has a then some (.vg (.ldrSp (← reg d) (L.sp + a.off))) else none
  | .result (.r n) => do if L.ret % 8 = 0 then some (.vg (.strSp (← reg n) (L.sp + L.ret))) else none
  | .saved d => do if L.ret % 8 = 0 then some (.vg (.ldrSp (← reg d) (L.sp + L.ret))) else none
  | .and z d n m => do some (.vg (.logic .and (size z) (← reg d) (← reg n) (← reg m)))
  | .bic d n m => do some (.bic (← reg d) (← reg n) (← reg m))
  | .orl d n m k => do if k < 64 then some (.orlsl (← reg d) (← reg n) (← reg m) k) else none
  | .shrv d n m => do some (.lsrv (← reg d) (← reg n) (← reg m))
  | .bfx d n l w => do if 1 ≤ w ∧ l + w ≤ 64 then some (.ubfxl (← reg d) (← reg n) l w) else none
  | .addr d n m k => do if k < 64 then some (.addlsr (← reg d) (← reg n) (← reg m) k) else none
  | .addrs d n m k => do if k < 64 then some (.addslsr (← reg d) (← reg n) (← reg m) k) else none
  | .cmpr a m k => do if k < 64 then some (.cmplsr (← reg a) (← reg m) k) else none
  | .ccmp a b => do some (.ccmphs (← reg a) (← reg b))
  | .glob d k => do some (.vg (.adrSym (← reg d) (← L.sym k)))
  | .ldp 1 d b k => do if k < 256 ∧ d ≠ b then some (.ldrbpost (← reg d) (← reg b) k) else none
  | .ldp 8 d b k => do if k < 256 ∧ d ≠ b then some (.ldrpost (← reg d) (← reg b) k) else none
  | .ld2p x y b k => do if x ≠ y ∧ k % 16 = 0 ∧ k ≤ 1008 then some (.ldpqpost (xreg x) (xreg y) (← reg b) k) else none
  | .st2p x y b k => do if k % 16 = 0 ∧ k ≤ 1008 then some (.stpqpost (xreg x) (xreg y) (← reg b) k) else none
  | .ld2 x y a => do if x ≠ y ∧ a.x.isNone ∧ a.n = 0 ∧ a.d % 16 = 0 ∧ a.d ≤ 1008 then some (.vg (.ldpq (xreg x) (xreg y) (← reg a.b) a.d)) else none
  | .st2 a x y => do if a.x.isNone ∧ a.n = 0 ∧ a.d % 16 = 0 ∧ a.d ≤ 1008 then some (.vg (.stpq (xreg x) (xreg y) (← reg a.b) a.d)) else none
  | .movxr d n => do some (.fmovdx (xreg d) (← reg n))
  | .movrx d n => do some (.fmovxd (← reg d) (xreg n))
  | .ldd d a => do if a.x.isNone ∧ a.n = 0 ∧ a.d = 0 then some (.ldrd (xreg d) (← reg a.b)) else none
  | .tbl8 d t i => some (.tbl8 (xreg d) (xreg t) (xreg i))
  | .tbl d t u i => if succ t = some u then some (.vg (.vop (.tblN false 2 (xreg d) (xreg t) (xreg i)))) else none
  | .vadd d n m => some (.vg (.vop (.add .b16 (xreg d) (xreg n) (xreg m))))
  | .orq d n (.r m) => do some (.vg (.logic .orr .x (← reg d) (← reg n) (← reg m)))
  | .orq d n (.i k) => do if mask k then some (.orImm (← reg d) (← reg n) 1 (rot k) (top k)) else none
  | .xori d n k => do if mask k then some (.eorImm (← reg d) (← reg n) 1 (rot k) (top k)) else none
  | .andi d n k => do if mask k then some (.vg (.andImm (← reg d) (← reg n) 1 (rot k) (top k))) else none
  | .shlv d n m => do some (.lslv (← reg d) (← reg n) (← reg m))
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
      some [.vg (.movz .w tmp (BitVec.ofNat 16 (k % 65536)) 0), .vg (.movk .w tmp (BitVec.ofNat 16 (k / 65536)) 1), .cmp32 (← reg a) tmp]
    else (trans L (.cmp .d a (.i k))).map ([·])
  | .add .q d n (.i k) =>
    if 4096 < k ∧ k < 65536 ∧ k % 4096 ≠ 0 then do some [.vg (.movz .x tmp (BitVec.ofNat 16 k) 0), .vg (.add .x (← reg d) (← reg n) tmp)]
    else if 65536 < k ∧ k < 16777216 ∧ k % 4096 ≠ 0 then do
      some [.vg (.addImm .x (← reg d) (← reg n) (k % 4096)), .addhi .x (← reg d) (← reg d) (k / 4096)]
    else (trans L (.add .q d n (.i k))).map ([·])
  | .orq d n (.i k) =>
    if k < 65536 ∧ mask k = false then do some [.vg (.movz .x tmp (BitVec.ofNat 16 k) 0), .vg (.logic .orr .x (← reg d) (← reg n) tmp)]
    else (trans L (.orq d n (.i k))).map ([·])
  | .sub d n (.i k) =>
    if 4096 < k ∧ k < 65536 ∧ k % 4096 ≠ 0 then do some [.vg (.movz .x tmp (BitVec.ofNat 16 k) 0), .vg (.sub .x (← reg d) (← reg n) tmp)]
    else if 65536 < k ∧ k < 16777216 ∧ k % 4096 ≠ 0 then do
      some [.vg (.subImm .x (← reg d) (← reg n) (k % 4096)), .subhi .x (← reg d) (← reg d) (k / 4096)]
    else (trans L (.sub d n (.i k))).map ([·])
  | .ld w d a => if near w a then do some [.vg (.addImm .x tmp (← reg a.b) (a.d - 4095 * w)), ← ldI w (← reg d) tmp (.u (4095 * w))]
    else if far w a then do some [.addhi .x tmp (← reg a.b) (a.d / 4096), ← ldI w (← reg d) tmp (.u (a.d % 4096))]
    else (trans L (.ld w d a)).map ([·])
  | .st w a n => if near w a then do some [.vg (.addImm .x tmp (← reg a.b) (a.d - 4095 * w)), ← stI w (← reg n) tmp (.u (4095 * w))]
    else if far w a then do some [.addhi .x tmp (← reg a.b) (a.d / 4096), ← stI w (← reg n) tmp (.u (a.d % 4096))]
    else (trans L (.st w a n)).map ([·])
  | i => (trans L i).map ([·])

/-- A listing in Verified Garbage's instructions, and that every line has them. -/
def vcode {Lab : Type} (L : Lay) (code : Lab → List (Ln Lab)) (l : Lab) : List (Vn VI VC Lab) := trs (multi L) ctrans (code l)
def Whole {Lab : Type} (L : Lay) (code : Lab → List (Ln Lab)) : Prop := ∀ l, ((code l).all fun x => (x.tr (multi L) ctrans).isSome) = true
end Minlz.ARM64
