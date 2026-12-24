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
  /-- `cmn xn, #imm`: ADDS (immediate), 64-bit, whose result is dropped. -/
  | cmnImm (n : Reg) (imm : Nat)
  /-- `strb wt, [sp, #off]`: STRB (immediate), unsigned offset. -/
  | strbSp (t : Reg) (off : Nat)
  /-- `ld1 {vt.16b}, [xn], #16`: LD1 (multiple structures) of one register, post-index. -/
  | ld1Post (t : VReg) (n : Reg)
  /-- `umin vd.16b, vn.16b, vm.16b`, and `umax`. -/
  | uminB (d n m : VReg) | umaxB (d n m : VReg)
  /-- `uaddw vd.8h, vn.8h, vm.8b`, and `uaddw2 vd.8h, vn.8h, vm.16b` if `hi`. -/
  | uaddw (hi : Bool) (d n m : VReg)
  /-- `movi vd.16b, #b`. -/
  | moviB (d : VReg) (b : Nat)
  /-- `umov wd, vn.h[i]`. -/
  | umovH (d : Reg) (n : VReg) (i : Nat)
  /-- `sub xd, xn, xm, lsr #k`: SUB (shifted register), 64-bit. -/
  | subLsr (d n m : Reg) (k : Nat)
  /-- `neg xd, xm`: SUB (shifted register) from the zero register, 64-bit. -/
  | neg (d m : Reg)
  -- What the Huffman decoder has besides:
  /-- `cnt vd.8b, vn.8b`, `uaddlv hd, vn.8b`, `ushl vd.T, vn.T, vm.T` and `cmtst vd.16b, vn.16b, vm.16b`. -/
  | cntB (d n : VReg) | uaddlvB (d n : VReg) | ushl (a : VArr) (d n m : VReg) | cmtstB (d n m : VReg)
  /-- `fmov wd, sn` and `fmov sd, wn`. -/
  | fmovWS (d : Reg) (n : VReg) | fmovSW (d : VReg) (n : Reg)
  /-- `ld1 {vt.16b, …}, [xn]` of `len` registers in a row, 1 to 4, and `st1`; if `post`, with post-index `#(16 * len)`. -/
  | ld1 (len : Nat) (t : VReg) (n : Reg) (post : Bool) | st1 (len : Nat) (t : VReg) (n : Reg) (post : Bool)
  /-- `ld1 {vt.16b}, [xn], xm`, and `st1`. -/
  | ld1R (t : VReg) (n m : Reg) | st1R (t : VReg) (n m : Reg)
  /-- `ldr dt, [xn], #off`, `ld1r {vt.8h}, [xn], #2`, and `str`, `strh` or `strb` of a register, `[xn], #off`. -/
  | ldrdPost (t : VReg) (n : Reg) (off : Nat) | ld1rH (t : VReg) (n : Reg) | strPost (ms : MemSize) (t n : Reg) (off : Nat)
  /-- `csinc xd, xn, xm, c`, and `csel xd, xzr, xm, c`. -/
  | csinc (d n m : Reg) (c : CondCode) | cselZr (d m : Reg) (c : CondCode)
  /-- `udiv xd, xn, xm`, which gives 0 where `xm` is 0. -/
  | udiv (d n m : Reg)
  /-- `subs xd, xn, xm, lsl #k`. -/
  | subsLsl (d n m : Reg) (k : Nat)
  /-- `add xd, xn, xzr`, or `sub` if `sub`. -/
  | addZr (sub : Bool) (d n : Reg)
  -- What the functions that encode Huffman blocks have besides:
  /-- `ldrb wt, [sp, #off]`: LDRB (immediate), unsigned offset. -/
  | ldrbSp (t : Reg) (off : Nat)
  /-- `addp vd.16b, vn.16b, vm.16b`, `addv bd, vn.8b` and `umov wd, vn.b[i]`. -/
  | addpB (d n m : VReg) | addvB (d n : VReg) | umovB (d : Reg) (n : VReg) (i : Nat)
  /-- `ldr dt, [xn, xm, lsl #3]`, `str dt, [xn, xm]`, and `str dt, [xn, xzr]`. -/
  | ldrdR (t : VReg) (n m : Reg) | strdR (t : VReg) (n m : Reg) | strdZr (t : VReg) (n : Reg)
/-- Loads and stores of `len` registers in a row, the first one at `a`. -/
def ldN (s : State) (t : VReg) (a : Addr) : Nat → Option State
  | 0 => some s
  | k + 1 => (s.load a 16).bind fun x => ldN (s.setV t x) t.succ (a + 16) k
def stN (s : State) (t : VReg) (a : Addr) : Nat → Option State
  | 0 => some s
  | k + 1 => (s.store a 16 (s.v t)).bind fun s' => stN s' t.succ (a + 16) k
def vexec : VI → State → Option State
  | .vg i, s => exec i s
  | .eorImm d n b r i, s => if decodeBitMaskValid b r i then some (s.write .x d (s.read .x n ^^^ decodeBitMask b r i)) else none
  | .cset d c, s => some (s.write .x d (if c.holds s then 1 else 0))
  | .cmnImm n k, s => if k < 4096 then some (s.flagsAdd (s.read .x n) (BitVec.ofNat 64 k) false) else none
  | .strbSp t off, s => if off < 4096 then s.store (s.sp + BitVec.ofNat 64 off) 1 ((s.read .w t).setWidth 8) else none
  | .ld1Post t n, s => (s.load (s.gpr n) 16).map fun x => (s.setV t x).write .x n (s.gpr n + 16)
  | .uminB d n m, s => some (s.setV d (ofVBytes fun e => if (vbyte (s.v n) e).toNat < (vbyte (s.v m) e).toNat then vbyte (s.v n) e else vbyte (s.v m) e))
  | .umaxB d n m, s => some (s.setV d (ofVBytes fun e => if (vbyte (s.v m) e).toNat < (vbyte (s.v n) e).toNat then vbyte (s.v n) e else vbyte (s.v m) e))
  | .uaddw hi d n m, s => some (s.setV d (ofVHalves fun e => vhalf (s.v n) e + (vbyte (s.v m) (if hi then 8 + e else e)).setWidth 16))
  | .moviB d b, s => if b < 256 then some (s.setV d (ofVBytes fun _ => BitVec.ofNat 8 b)) else none
  | .umovH d n i, s => if i < 8 then some (s.write .w d ((vhalf (s.v n) i).setWidth 32)) else none
  | .subLsr d n m k, s => if k < 64 then some (s.write .x d (s.read .x n - s.read .x m >>> k)) else none
  | .neg d m, s => some (s.write .x d (0 - s.read .x m))
  | .cntB d n, s => some (s.setV d (ofVBytes fun e => if e < 8 then BitVec.ofNat 8 (((List.range 8).map fun k => ((vbyte (s.v n) e).getLsbD k).toNat).sum) else 0))
  | .uaddlvB d n, s => some (s.setV d (BitVec.ofNat 128 (((List.range 8).map fun e => (vbyte (s.v n) e).toNat).sum % 65536)))
  | .ushl a d n m, s => some (s.setV d (a.map2 (fun _ x y =>
      let k := (y.setWidth 8).toInt
      if 0 ≤ k then x <<< k.toNat else x >>> (-k).toNat) (s.v n) (s.v m)))
  | .cmtstB d n m, s => some (s.setV d (ofVBytes fun e => if vbyte (s.v n) e &&& vbyte (s.v m) e = 0 then 0 else BitVec.allOnes 8))
  | .fmovWS d n, s => some (s.write .w d ((s.v n).setWidth 32))
  | .fmovSW d n, s => some (s.setV d ((s.read .w n).setWidth 128))
  | .ld1 len t n post, s => if 1 ≤ len ∧ len ≤ 4 then
      (ldN s t (s.gpr n) len).map fun s' => if post then s'.write .x n (s.gpr n + BitVec.ofNat 64 (16 * len)) else s' else none
  | .st1 len t n post, s => if 1 ≤ len ∧ len ≤ 4 then
      (stN s t (s.gpr n) len).map fun s' => if post then s'.write .x n (s.gpr n + BitVec.ofNat 64 (16 * len)) else s' else none
  | .ld1R t n m, s => (ldN s t (s.gpr n) 1).map fun s' => s'.write .x n (s.gpr n + s.gpr m)
  | .st1R t n m, s => (stN s t (s.gpr n) 1).map fun s' => s'.write .x n (s.gpr n + s.gpr m)
  | .ldrdPost t n off, s => if off < 256 then (s.load (s.gpr n) 8).map fun x => (s.setV t (x.setWidth 128)).write .x n (s.gpr n + BitVec.ofNat 64 off) else none
  | .ld1rH t n, s => (s.load (s.gpr n) 2).map fun x => (s.setV t (ofVHalves fun _ => x)).write .x n (s.gpr n + 2)
  | .strPost ms t n off, s => if t ≠ n ∧ off < 256 then
      (s.store (s.gpr n) ms.bytes ((s.gpr t).setWidth _)).map fun s' => s'.write .x n (s.gpr n + BitVec.ofNat 64 off) else none
  | .csinc d n m c, s => some (s.write .x d (if c.holds s then s.read .x n else s.read .x m + 1))
  | .cselZr d m c, s => some (s.write .x d (if c.holds s then 0 else s.read .x m))
  | .udiv d n m, s => some (s.write .x d (BitVec.ofNat 64 ((s.read .x n).toNat / (s.read .x m).toNat)))
  | .subsLsl d n m k, s => if k < 64 then some (s.addWithCarry .x d (s.read .x n) (~~~(s.read .x m <<< k)) true) else none
  | .addZr sub d n, s => some (s.write .x d (if sub then s.read .x n - 0 else s.read .x n + 0))
  | .ldrbSp t off, s => if off < 4096 then (s.load (s.sp + BitVec.ofNat 64 off) 1).map fun x => s.write .w t (x.setWidth 32) else none
  | .addpB d n m, s => some (s.setV d (ofVBytes fun e =>
      if e < 8 then vbyte (s.v n) (2 * e) + vbyte (s.v n) (2 * e + 1) else vbyte (s.v m) (2 * (e - 8)) + vbyte (s.v m) (2 * (e - 8) + 1)))
  | .addvB d n, s => some (s.setV d (BitVec.ofNat 128 (((List.range 8).map fun e => (vbyte (s.v n) e).toNat).sum % 256)))
  | .umovB d n i, s => if i < 16 then some (s.write .w d ((vbyte (s.v n) i).setWidth 32)) else none
  | .ldrdR t n m, s => (s.load (s.gpr n + s.gpr m <<< 3) 8).map fun x => s.setV t (x.setWidth 128)
  | .strdR t n m, s => s.store (s.gpr n + s.gpr m) 8 ((s.v t).setWidth 64)
  | .strdZr t n, s => s.store (s.gpr n + 0) 8 ((s.v t).setWidth 64)

/-- A condition of `B.cond`, or bit `k` of a register: `TBNZ` if `nz`, and `TBZ` if not; `CBZ`; or `CBNZ`. -/
inductive VC | c (c : CondCode) | tb (nz : Bool) (k : Nat) (r : Reg) | cbz (r : Reg) | cbnz (r : Reg)
def eval : VC → State → Option Bool
  | .c c, s => some (c.holds s)
  | .tb nz k r, s => some ((s.gpr r).getLsbD k == nz)
  | .cbz r, s => some (decide (s.gpr r = 0))
  | .cbnz r, s => some (!decide (s.gpr r = 0))

/-- `f0` to `f4` and the first of `g`, which are slots of the stack on amd64, are registers here. `slot` has the others. -/
def reg : R → Option Reg
  | .ax => some .x0 | .cx => some .x1 | .dx => some .x2 | .bx => some .x3 | .si => some .x5 | .di => some .x6 | .r8 => some .x7
  | .r9 => some .x8 | .r10 => some .x9 | .r11 => some .x10 | .r12 => some .x11 | .r13 => some .x12 | .r14 => some .x13
  | .r15 => some .x14 | .t1 => some .x15 | .t2 => some .x16 | .bp => none
  | .f0 => some .x21 | .f1 => some .x22 | .f2 => some .x19 | .f3 => some .x20 | .f4 => some .x23
  | .g 0 => some .x4 | .g 1 => some .x24 | .g 2 => some .x25 | .g 3 => some .x26 | .g 4 => some .x17 | .g _ => none
/-- Two that are slots here: the first and the last one that the code has. -/
def slot (L : Lay) : R → Option Nat | .bp => some 0 | .g 5 => some (L.slots - 1) | _ => none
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
that are set are in a row, or if `n` is 8 times the byte 1; as the complement of 0; and otherwise 16 bits at a time, leaving out those that are 0. -/
def const (d : Reg) (n : Nat) : Option (List VI) :=
  let a := (List.range 64).findIdx fun i => n.testBit i
  let b := (n / 2 ^ a).log2
  let part i := n / 65536 ^ i % 65536
  if n = 0 then some [.vg (.movZr d)]
  else if n < 18446744073709551616 ∧ decodeBitMaskValid 1 ((64 - a) % 64) b = true ∧ decodeBitMask 1 ((64 - a) % 64) b = BitVec.ofNat 64 n then
    some [.vg (.movBitmask d 1 ((64 - a) % 64) b)]
  else if n = 0x0101010101010101 ∧ decodeBitMaskValid 0 0 48 = true ∧ decodeBitMask 0 0 48 = BitVec.ofNat 64 n then some [.vg (.movBitmask d 0 0 48)]
  else if n = 18446744073709551615 then some [.vg (.movn .x d 0 0)]
  else if n < 18446744073709551616 ∧ part 0 ≠ 0 then some (.vg (.movz .x d (BitVec.ofNat 16 (part 0)) 0) ::
    ([1, 2, 3].filter fun i => part i ≠ 0).map fun i => .vg (.movk .x d (BitVec.ofNat 16 (part i)) i))
  else none

/-- The conditions of flags. -/
def code : Asm.Cond → Option CondCode
  | .e => some .eq | .ne => some .ne | .b => some .lo | .ae => some .hs | .a => some .hi | .be => some .ls
  | .lt => some .lt | .ge => some .ge | .gt => some .gt | .le => some .le | _ => none
def ctrans : Asm.Cond → Option VC
  | .odd r => (reg r).map (.tb true 0) | .even r => (reg r).map (.tb false 0) | .bit b k r => if k < 64 then (reg r).map (.tb b k) else none | .z r => (reg r).map .cbz | .nz r => (reg r).map .cbnz | c => (code c).map .c

/-- What the steps are that only the Huffman decoder has. -/
def ntrans : N → Option VI
  | .tbl k d i (t :: l) => if l.length < 4 ∧ row (t :: l) = true then some (.vg (.vop (.tblN k (l.length + 1) (xreg d) (xreg t) (xreg i)))) else none
  | .cnt d n => some (.cntB (xreg d) (xreg n))
  | .sum8 d n => some (.uaddlvB (xreg d) (xreg n))
  | .sli d n k => if k < 8 then some (.vg (.vop (.shift .sli .b16 (xreg d) (xreg n) k))) else none
  | .ushl 1 d n m => some (.ushl .b16 (xreg d) (xreg n) (xreg m))
  | .ushl 2 d n m => some (.ushl .h8 (xreg d) (xreg n) (xreg m))
  | .ushl 4 d n m => some (.ushl .s4 (xreg d) (xreg n) (xreg m))
  | .ushl 8 d n m => some (.ushl .d2 (xreg d) (xreg n) (xreg m))
  | .tst d n m => some (.cmtstB (xreg d) (xreg n) (xreg m))
  | .orr d n m => some (.vg (.vop (.logic .orr (xreg d) (xreg n) (xreg m))))
  | .sel d n m => some (.vg (.vop (.bsel .bsl (xreg d) (xreg n) (xreg m))))
  | .uzp d n m => some (.vg (.vop (.perm .uzp1 .b16 (xreg d) (xreg n) (xreg m))))
  | .mov d n => some (.vg (.vop (.mov (xreg d) (xreg n))))
  | .dup 1 d n => do some (.vg (.vop (.dup .b16 (xreg d) (← reg n))))
  | .dup 2 d n => do some (.vg (.vop (.dup .h8 (xreg d) (← reg n))))
  | .low d n => do some (.fmovWS (← reg d) (xreg n))
  | .ldm (t :: l) b k => do if l.length < 4 ∧ row (t :: l) = true ∧ (k = 0 ∨ k = 16 * (l.length + 1)) then some (.ld1 (l.length + 1) (xreg t) (← reg b) (k ≠ 0)) else none
  | .stm (t :: l) b k => do if l.length < 4 ∧ row (t :: l) = true ∧ (k = 0 ∨ k = 16 * (l.length + 1)) then some (.st1 (l.length + 1) (xreg t) (← reg b) (k ≠ 0)) else none
  | .ldr d b k => do some (.ld1R (xreg d) (← reg b) (← reg k))
  | .str n b k => do some (.st1R (xreg n) (← reg b) (← reg k))
  | .ldd d b k => do if k < 256 then some (.ldrdPost (xreg d) (← reg b) k) else none
  | .ldh d b k => do if k = 2 then some (.ld1rH (xreg d) (← reg b)) else none
  | .st w n b k => do if k < 256 ∧ n ≠ b then some (.strPost (← msize w) (← reg n) (← reg b) k) else none
  | .csinc c d n m => do some (.csinc (← reg d) (← reg n) (← reg m) (← code c))
  | .czero c d m => do some (.cselZr (← reg d) (← reg m) (← code c))
  | .madd d n m a => do some (.vg (.madd .x (← reg d) (← reg n) (← reg m) (← reg a)))
  | .div d n m => do some (.udiv (← reg d) (← reg n) (← reg m))
  | .subsl d n m k => do if k < 64 then some (.subsLsl (← reg d) (← reg n) (← reg m) k) else none
  | .subsi d n k => do if k < 4096 then some (.vg (.subsImm (← reg d) (← reg n) k)) else none
  | .add0 b d n => do some (.addZr b (← reg d) (← reg n))
  | .gtu d n m => some (.vg (.vop (.cmp .hi .b16 (xreg d) (xreg n) (xreg m))))
  | .addp d n m => some (.addpB (xreg d) (xreg n) (xreg m))
  | .sumb d n => some (.addvB (xreg d) (xreg n))
  | .extr d n m k => if k < 16 then some (.vg (.vop (.ext (xreg d) (xreg n) (xreg m) k))) else none
  | .getb d n => do some (.umovB (← reg d) (xreg n) 0)
  | .std ⟨b, some x, 0, 0, .x1⟩ n => do some (.strdR (xreg n) (← reg b) (← reg x))
  | .std ⟨b, none, 0, 0, .x1⟩ n => do some (.strdZr (xreg n) (← reg b))
  | _ => none
/-- A load of 8 bytes into a vector: from a register, or from that plus 8 times another one. -/
def lddI (d : X) (a : Adr) : Option VI := match a with
  | ⟨b, some x, 0, 0, .x8⟩ => do some (.ldrdR (xreg d) (← reg b) (← reg x))
  | a => do if a.x.isNone ∧ a.n = 0 ∧ a.d = 0 then some (.vg (.ldrd (xreg d) (← reg a.b) 0)) else none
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
    if k < 4096 then some (.vg (.cmpImm (← reg a) k)) else if k = 18446744073709551615 then some (.cmnImm (← reg a) 1)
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
  | .result (.r n) => do if L.ret % 8 = 0 ∧ L.out = true then some (.vg (.strSp (← reg n) (L.sp + L.ret))) else none
  | .argb d a k => do if L.has (.p a) ∧ k < 8 ∧ L.sp + 8 * a + k < 4096 then some (.ldrbSp (← reg d) (L.sp + 8 * a + k)) else none
  | .resb r => do if L.out = true ∧ L.sp + L.ret < 4096 then some (.strbSp (← reg r) (L.sp + L.ret)) else none
  | .saved d => do if L.ret % 8 = 0 ∧ L.out = true then some (.vg (.ldrSp (← reg d) (L.sp + L.ret))) else none
  | .and z d n m => do some (.vg (.logic .and (size z) (← reg d) (← reg n) (← reg m)))
  | .bic d n m => do some (.vg (.bic .x (← reg d) (← reg n) (← reg m)))
  | .orl d n m k => do if k < 64 then some (.vg (.logicShift .orr .lsl .x (← reg d) (← reg n) (← reg m) k)) else none
  | .shrv d n m => do some (.vg (.shiftv .lsr .x (← reg d) (← reg n) (← reg m)))
  | .bfx d n l w => do if 1 ≤ w ∧ l + w ≤ 64 then some (.vg (.ubfx (← reg d) (← reg n) l w)) else none
  | .addr d n m k => do if k < 64 then some (.vg (.addShift .lsr .x (← reg d) (← reg n) (← reg m) k)) else none
  | .subr d n m k => do if k < 64 then some (.subLsr (← reg d) (← reg n) (← reg m) k) else none
  | .neg d n => do some (.neg (← reg d) (← reg n))
  | .insd i d n => do if i < 2 then some (.vg (.vop (.ins .d2 (xreg d) i (← reg n)))) else none
  | .addrs d n m k => do if k < 64 then some (.vg (.addsShift .lsr .x (← reg d) (← reg n) (← reg m) k)) else none
  | .cmpr a m k => do if k < 64 then some (.vg (.cmpShift .lsr .x (← reg a) (← reg m) k)) else none
  | .ccmp a b => do some (.vg (.ccmpR .x (← reg a) (← reg b) 0 .hs))
  | .glob d k => do some (.vg (.adrSym (← reg d) (← L.sym k)))
  | .ldp 1 d b k => do if k < 256 ∧ d ≠ b then some (.vg (.ldrPost .b (← reg d) (← reg b) k)) else none
  | .ldp 8 d b k => do if k < 256 ∧ d ≠ b then some (.vg (.ldrPost .x (← reg d) (← reg b) k)) else none
  | .ldp 2 d b k => do if k < 256 ∧ d ≠ b then some (.vg (.ldrPost .h (← reg d) (← reg b) k)) else none
  | .ldp 4 d b k => do if k < 256 ∧ d ≠ b then some (.vg (.ldrPost .w (← reg d) (← reg b) k)) else none
  | .tsti a k => do if mask k then some (.vg (.tstImm (← reg a) 1 (rot k) (top k))) else none
  | .movd d n => do some (.fmovSW (xreg d) (← reg n))
  | .neon o => ntrans o
  | .ld2p x y b k => do if x ≠ y ∧ k % 16 = 0 ∧ k ≤ 1008 then some (.vg (.ldpqPost (xreg x) (xreg y) (← reg b) k)) else none
  | .st2p x y b k => do if k % 16 = 0 ∧ k ≤ 1008 then some (.vg (.stpqPost (xreg x) (xreg y) (← reg b) k)) else none
  | .ld2 x y a => do if x ≠ y ∧ a.x.isNone ∧ a.n = 0 ∧ a.d % 16 = 0 ∧ a.d ≤ 1008 then some (.vg (.ldpq (xreg x) (xreg y) (← reg a.b) a.d)) else none
  | .st2 a x y => do if a.x.isNone ∧ a.n = 0 ∧ a.d % 16 = 0 ∧ a.d ≤ 1008 then some (.vg (.stpq (xreg x) (xreg y) (← reg a.b) a.d)) else none
  | .movxr d n => do some (.vg (.fmovDX (xreg d) (← reg n)))
  | .movrx d n => do some (.vg (.fmovXD (← reg d) (xreg n)))
  | .ldd d a => lddI d a
  | .tbl8 d t i => some (.vg (.vop (.tbl8 (xreg d) (xreg t) (xreg i))))
  | .tbl d t u i => if succ t = some u then some (.vg (.vop (.tblN false 2 (xreg d) (xreg t) (xreg i)))) else none
  | .vadd d n m => some (.vg (.vop (.add .b16 (xreg d) (xreg n) (xreg m))))
  | .orq d n (.r m) => do some (.vg (.logic .orr .x (← reg d) (← reg n) (← reg m)))
  | .orq d n (.i k) => do if mask k then some (.vg (.orrImm (← reg d) (← reg n) 1 (rot k) (top k))) else none
  | .xori d n k => do if mask k then some (.eorImm (← reg d) (← reg n) 1 (rot k) (top k)) else none
  | .andi d n k => do if mask k then some (.vg (.andImm (← reg d) (← reg n) 1 (rot k) (top k))) else none
  | .shlv d n m => do some (.vg (.shiftv .lsl .x (← reg d) (← reg n) (← reg m)))
  | .cset c d => do some (.cset (← reg d) (← code c))
  | .ldxp x b k => do if k = 16 then some (.ld1Post (xreg x) (← reg b)) else none
  | .vop .and 16 d n m => some (.vg (.vop (.logic .and (xreg d) (xreg n) (xreg m))))
  | .vop .eor 16 d n m => some (.vg (.vop (.logic .eor (xreg d) (xreg n) (xreg m))))
  | .vop .sub 16 d n m => some (.vg (.vop (.sub .b16 (xreg d) (xreg n) (xreg m))))
  | .vop .eq 16 d n m => some (.vg (.vop (.cmeq .b16 (xreg d) (xreg n) (xreg m))))
  | .vop .minu 16 d n m => some (.uminB (xreg d) (xreg n) (xreg m))
  | .vop .maxu 16 d n m => some (.umaxB (xreg d) (xreg n) (xreg m))
  | .vop .addwl 16 d n m => some (.uaddw false (xreg d) (xreg n) (xreg m))
  | .vop .addwh 16 d n m => some (.uaddw true (xreg d) (xreg n) (xreg m))
  | .vsr 1 k d n => if 1 ≤ k ∧ k ≤ 8 then some (.vg (.vop (.shift .ushr .b16 (xreg d) (xreg n) k))) else none
  | .vimm d b => if b < 256 then some (.moviB (xreg d) b) else none
  | .addv 1 d n => some (.vg (.vop (.uaddlv .b16 (xreg d) (xreg n))))
  | .addv 2 d n => some (.vg (.vop (.uaddlv .h8 (xreg d) (xreg n))))
  | .movl 2 i d n => do if i < 8 then some (.umovH (← reg d) (xreg n) i) else none
  | .movl 4 i d n => do if i < 4 then some (.vg (.umov .w (← reg d) (xreg n) i)) else none
  | .movl 8 i d n => do if i < 2 then some (.vg (.umov .x (← reg d) (xreg n) i)) else none
  | .res 8 k r => do if L.res = true ∧ k ≤ 64 ∧ (L.ret + k) % 8 = 0 then some (.vg (.strSp (← reg r) (L.sp + L.ret + 8 + k))) else none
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
  | .neon (.lit d l h) => if l < 2 ^ 64 ∧ h < 2 ^ 64 then
      some [.vg (.adrSym tmp (constSym l h)), .vg (.ldrqTbl (xreg d) tmp 0 (constSym l h) [BitVec.ofNat 64 l, BitVec.ofNat 64 h])] else none
  | i => (trans L i).map ([·])

/-- A listing in Verified Garbage's instructions, and that every line has them. -/
def vcode {Lab : Type} (L : Lay) (code : Lab → List (Ln Lab)) (l : Lab) : List (Vn VI VC Lab) := trs (multi L) ctrans (code l)
def Whole {Lab : Type} (L : Lay) (code : Lab → List (Ln Lab)) : Prop := ∀ l, ((code l).all fun x => (x.tr (multi L) ctrans).isSome) = true
end Minlz.ARM64
