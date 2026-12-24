import Minlz.Link
import Minlz.AMD64.Avx512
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
summed to produce an unsigned word integer", with zeros above it in each quadword), `VPSRLW` by an immediate, which has no second source, and
`VPACKUSWB` ("converts [...] signed word integers [...] into [...] unsigned byte integers using unsigned saturation"), whose low 8 bytes are of the first
source, `VPSUBUSB` ("subtract packed unsigned byte integers in ymm3/m256 from packed unsigned byte integers in ymm2 and saturate result"), and `VPMADDUBSW`
("multiplies vertically each unsigned byte of the first source operand with the corresponding signed byte of the second source operand, producing
intermediate signed 16-bit integers. Each adjacent pair of signed words is added and the saturated result is packed to the destination operand"). -/
inductive Vb | minub | maxub | cmpeqb | sadbw | srlw (k : Nat) | packuswb | subusb | maddubsw
def Vb.half (a b : BitVec 128) : Vb → BitVec 128
  | .minub => ofBytes fun j => if (byte a j).toNat < (byte b j).toNat then byte a j else byte b j
  | .maxub => ofBytes fun j => if (byte b j).toNat < (byte a j).toNat then byte a j else byte b j
  | .cmpeqb => ofBytes fun j => if byte a j = byte b j then 0xff else 0
  | .sadbw =>
    let dist j := ((byte a j).toNat - (byte b j).toNat) + ((byte b j).toNat - (byte a j).toNat)
    let word i := BitVec.ofNat 64 (dist i + dist (i + 1) + dist (i + 2) + dist (i + 3) + dist (i + 4) + dist (i + 5) + dist (i + 6) + dist (i + 7))
    word 8 ++ word 0
  | .srlw k => ofBytes fun j => (a.extractLsb' (16 * (j / 2)) 16 >>> k).extractLsb' (8 * (j % 2)) 8
  | .packuswb => ofBytes fun j => let w := ((if j < 8 then a else b).extractLsb' (16 * (j % 8)) 16).toInt; if w < 0 then 0 else if 255 < w then 255 else BitVec.ofInt 8 w
  | .subusb => ofBytes fun j => BitVec.ofNat 8 ((byte a j).toNat - (byte b j).toNat)
  | .maddubsw => ofWords fun i =>
    let w := (byte a (2 * i)).toNat * (byte b (2 * i)).toInt + (byte a (2 * i + 1)).toNat * (byte b (2 * i + 1)).toInt
    BitVec.ofInt 16 (if w < -32768 then -32768 else if 32767 < w then 32767 else w)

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
  /-- `op ymm1, ymm2, ymm3`, which does the same in both halves, and `op xmm1, xmm2, xmm3`, with zeros above. -/
  | vb (op : Vb) (len : VLen) (d a b : XReg)
  /-- `VPBROADCASTB ymm1, xmm2`: "Broadcast a byte integer in the source operand to thirty-two locations in ymm1." -/
  | vpbroadcastb (d a : XReg)
  /-- `VMOVD xmm1, r32`: `DEST[31:0] := SRC[31:0]; DEST[MAXVL-1:32] := 0`. -/
  | vmovd (d : XReg) (a : Reg)
  /-- `POPCNT r32, r32`: "This instruction calculates the number of bits set to 1 in the second operand (source) and returns the count in the first operand".
  We leave all flags undefined. -/
  | popcnt32 (d n : Reg)
  /-- `BZHI r32a, r32b, r32c`: as `bzhi`, with 32 for 64. -/
  | bzhi32 (d n m : Reg)
  /-- `VINSERTI128 ymm1, ymm2, m128, 1`: the low half of `ymm2`, and above it the 16 bytes at `m`. -/
  | vinserti128m (d a : XReg) (m : MemOp)
  /-- `VMOVQ m64, xmm1` (`VEX.128.66.0F.WIG D6 /r`): "Move quadword from xmm2 register to xmm1/m64." -/
  | vmovqStore (m : MemOp) (a : XReg)
  /-- `VMOVQ r64, xmm1` (`VEX.128.66.0F.W1 7E /r`), which does what `movqR` does. -/
  | vmovqR (d : Reg) (a : XReg)
  /-- `VPBROADCASTD ymm1, m32`: "Broadcast a dword integer in the source operand to eight locations in ymm1." -/
  | vpbroadcastdm (d : XReg) (m : MemOp)
  /-- `TEST r8, imm8`: ZF says whether the two have no bit in common. We leave the other flags undefined. -/
  | test8 (a : Reg) (n : BitVec 8)
  /-- `vb`, whose second source is in memory. -/
  | vbm (op : Vb) (len : VLen) (d a : XReg) (m : MemOp)
  /-- `VPMOVZXBW ymm1, m128`: "Zero extend 16 packed 8-bit integers in xmm2/m128 to 16 packed 16-bit integers in ymm1." -/
  | vpmovzxbwm (d : XReg) (m : MemOp)
  /-- `VEXTRACTI128 m128, ymm2, 1`: "Extract 128 bits of integer data from ymm2 and store results in xmm1/m128", here the high half. -/
  | vextracti128m (m : MemOp) (a : XReg)
  /-- `VMOVD m32, xmm1`: "Move doubleword from xmm1 register to r/m32." -/
  | vmovdStore (m : MemOp) (a : XReg)
  /-- `VMOVD r32, xmm1`, the other way. -/
  | vmovdR (d : Reg) (a : XReg)
  /-- `MOVZX r32, r8` where `r8` is one of AH, BH, CH and DH, bits 15:8 of the register `n`. -/
  | movzx8h (d n : Reg)
  /-- `NOT r32`: "Performs a bitwise NOT operation (each 1 is set to 0, and each 0 is set to 1)". "Flags Affected: None." -/
  | not32 (d : Reg)
  /-- `ADD r16, m16`: the other bits of the register stay. We leave all flags undefined. -/
  | addw (d : Reg) (m : MemOp)
  /-- `NEG r32`: "Replaces the value of operand (the destination operand) with its two's complement." We leave all flags undefined. -/
  | neg32 (d : Reg)
  /-- Those of AVX-512. -/
  | avx (i : Zi)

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
  | .vb op len d a b, s => some (s.setV len d (op.half (s.lane a 0) (s.lane b 0)) (op.half (s.lane a 1) (s.lane b 1)))
  | .vpbroadcastb d a, s => let v := ofBytes fun _ => byte (s.lane a 0) 0; some (s.setV .l256 d v v)
  | .vmovd d a, s => some (s.setV .l128 d (((s.gpr a).setWidth 32).setWidth 128) 0)
  | .popcnt32 d n, s => some ((s.setFlags none none none none).setReg d (BitVec.ofNat 64 ((List.range 32).countP fun i => (s.gpr n).getLsbD i)))
  | .bzhi32 d n m, s => some ((s.setFlags none none none none).setReg32 d
      (let i := (s.gpr m).toNat % 256; let a := (s.gpr n).setWidth 32; if i < 32 then (a.setWidth i).setWidth 32 else a))
  | .vinserti128m d a m, s => (s.load128 (s.ea m)).map fun x => s.setV .l256 d (s.lane a 0) x
  | .vmovqStore m a, s => s.store64 (s.ea m) (qword (s.xmm a) 0)
  | .vmovqR d a, s => some (s.setReg d (qword (s.xmm a) 0))
  | .vpbroadcastdm d m, s => (s.load32 (s.ea m)).map fun x => s.setV .l256 d (ofDwords x x x x) (ofDwords x x x x)
  | .test8 a n, s => some (s.setFlags none none (some ((s.gpr a).setWidth 8 &&& n == 0)) none)
  | .vbm op .l128 d a m, s => (s.load128 (s.ea m)).map fun x => s.setV .l128 d (op.half (s.lane a 0) x) 0
  | .vbm op .l256 d a m, s => (s.load256 (s.ea m)).map fun x => s.setV .l256 d (op.half (s.lane a 0) (x.extractLsb' 0 128)) (op.half (s.lane a 1) (x.extractLsb' 128 128))
  | .vpmovzxbwm d m, s => (s.load128 (s.ea m)).map fun x => s.setV .l256 d (ofWords fun i => (byte x i).setWidth 16) (ofWords fun i => (byte x (8 + i)).setWidth 16)
  | .vextracti128m m a, s => s.store128 (s.ea m) (s.lane a 1)
  | .vmovdStore m a, s => s.store32 (s.ea m) (dword (s.xmm a) 0)
  | .vmovdR d a, s => some (s.setReg32 d (dword (s.xmm a) 0))
  | .movzx8h d n, s => some (s.setReg d (((s.gpr n).extractLsb' 8 8).setWidth 64))
  | .not32 d, s => some (s.setReg32 d (~~~ (s.gpr d).setWidth 32))
  | .addw d m, s => (s.load16 (s.ea m)).map fun x => (s.setFlags none none none none).setReg d ((s.gpr d).extractLsb' 16 48 ++ ((s.gpr d).setWidth 16 + x))
  | .neg32 d, s => some ((s.setFlags none none none none).setReg32 d (-(s.gpr d).setWidth 32))
  | .avx i, s => zexec i s

/-- `arm64`'s scratch registers have no counterpart, and `trans` refuses them. `f0` to `f4` and `g` are slots of the stack. -/
def reg : R → Option Reg
  | .ax => some .rax | .bx => some .rbx | .cx => some .rcx | .dx => some .rdx | .si => some .rsi | .di => some .rdi
  | .r8 => some .r8 | .r9 => some .r9 | .r10 => some .r10 | .r11 => some .r11 | .r12 => some .r12 | .r13 => some .r13
  | .r14 => some .r14 | .r15 => some .r15 | .bp => some .rbp | _ => none
def slot : R → Option Nat | .f0 => some 0 | .f1 => some 1 | .f2 => some 2 | .f3 => some 3 | .f4 => some 4 | .g n => some (5 + n) | _ => none
/-- There are 16 vector registers. The others of the proof's machine are arm64's. -/
def xreg : X → Option XReg
  | .x0 => some .xmm0 | .x1 => some .xmm1 | .x2 => some .xmm2 | .x3 => some .xmm3 | .x4 => some .xmm4 | .x5 => some .xmm5
  | .v n => ([.xmm6, .xmm7, .xmm8, .xmm9, .xmm10, .xmm11, .xmm12, .xmm13, .xmm14, .xmm15] : List XReg)[n.val]?
/-- The vectors and masks of AVX-512. -/
def zreg (n : Fin 32) : VReg := match n.val with
  | 0 => .lo .xmm0 | 1 => .lo .xmm1 | 2 => .lo .xmm2 | 3 => .lo .xmm3 | 4 => .lo .xmm4 | 5 => .lo .xmm5 | 6 => .lo .xmm6 | 7 => .lo .xmm7
  | 8 => .lo .xmm8 | 9 => .lo .xmm9 | 10 => .lo .xmm10 | 11 => .lo .xmm11 | 12 => .lo .xmm12 | 13 => .lo .xmm13 | 14 => .lo .xmm14 | 15 => .lo .xmm15
  | 16 => .hi .xmm16 | 17 => .hi .xmm17 | 18 => .hi .xmm18 | 19 => .hi .xmm19 | 20 => .hi .xmm20 | 21 => .hi .xmm21 | 22 => .hi .xmm22 | 23 => .hi .xmm23
  | 24 => .hi .xmm24 | 25 => .hi .xmm25 | 26 => .hi .xmm26 | 27 => .hi .xmm27 | 28 => .hi .xmm28 | 29 => .hi .xmm29 | 30 => .hi .xmm30 | _ => .hi .xmm31
def kreg (n : Fin 8) : KReg := match n.val with | 0 => .k0 | 1 => .k1 | 2 => .k2 | 3 => .k3 | 4 => .k4 | 5 => .k5 | 6 => .k6 | _ => .k7
/-- What an address may begin with: a register, or the stack pointer, which `t2` stands for. No instruction of amd64 writes `t2`. -/
def base (r : R) : Option Reg := if r = .t2 then some .rsp else reg r
def adr (a : Adr) : Option MemOp := do
  let x ← match a.x with
    | none => some none
    | some x => (reg x).map some
  some ⟨← base a.b, x, a.k.mul 1, (a.d : Int) - a.n⟩
/-- `k(SP)` -/
def spOp (k : Nat) : MemOp := ⟨.rsp, none, 1, (k : Int)⟩
/-- The numbers that an immediate of 32 bits gives when its sign is extended. -/
@[reducible] def Fits (n : Nat) : Prop := n < 2147483648 ∨ 18446744071562067968 ≤ n ∧ n < 18446744073709551616
/-- An operand. -/
def src (L : Lay) : Src → Option X86_64.Src
  | .r q => match slot q with
    | some k => if L.arr + k < L.slots then some (.mem (spOp (L.base + 8 * (L.arr + k)))) else none
    | none => (reg q).map .reg
  | .i n => if Fits n then some (.imm (BitVec.ofNat 32 n)) else none
/-- The same for a move or a compare of 32 bits, which can have any number of them. -/
def src32 (L : Lay) : Src → Option X86_64.Src
  | .i n => if n < 4294967296 then some (.imm (BitVec.ofNat 32 n)) else none
  | x => src L x

def ctrans : Asm.Cond → Option X86_64.Cond
  | .e => some .e | .ne => some .ne | .b => some .b | .ae => some .ae | .a => some .a | .be => some .be
  | .lt => some .l | .ge => some .ge | .gt => some .g | .le => some .le | _ => none

/-- What an instruction of AVX-512 is. -/
def ztrans (L : Lay) : Z → Option VI
  | .reg f d a b k => some (.avx (.reg f (zreg d) (zreg a) (zreg b) (kreg k)))
  | .cmp op d k a b => some (.avx (.cmp op (kreg d) (k.map kreg) (zreg a) (zreg b)))
  | .kshr d a n => some (.avx (.kshr (kreg d) (kreg a) n))
  | .kset 8 d n => do some (.avx (.kq (kreg d) (← reg n)))
  | .kset 2 d n => do some (.avx (.kw (kreg d) (← reg n)))
  | .kget d a => do some (.avx (.qk (← reg d) (kreg a)))
  | .low 4 d a => do some (.avx (.movd (← reg d) (zreg a)))
  | .low 8 d a => do some (.avx (.movq (← reg d) (zreg a)))
  | .bcast 4 d n => do some (.avx (.bcast (zreg d) (← reg n)))
  | .bcast 8 d n => match slot n with
    | some k => if L.arr + k < L.slots then some (.avx (.bcastm 8 (zreg d) (.mem (spOp (L.base + 8 * (L.arr + k)))))) else none
    | none => do some (.avx (.bcastr 64 (zreg d) (← reg n)))
  | .bcast 1 d n => do some (.avx (.bcastr 8 (zreg d) (← reg n)))
  | .bcast 2 d n => do some (.avx (.bcastr 16 (zreg d) (← reg n)))
  | .popcnt d n => do some (.vg (.popcnt (← reg d) (← reg n)))
  | .pdep d n k => do some (.avx (.pdep (← reg d) (← reg n) (← reg k)))
  | .ld w d a => do if w = 16 ∨ w = 32 ∨ w = 64 then some (.avx (.load w (zreg d) (.mem (← adr a)))) else none
  | .ldg w d t => do if w = 64 then some (.avx (.load w (zreg d) (.sym (← L.sym t)))) else none
  | .bcm w d a => do if w = 4 then some (.avx (.bcastm w (zreg d) (.mem (← adr a)))) else none
  | .bcg w d t => do if w = 16 then some (.avx (.bcastm w (zreg d) (.sym (← L.sym t)))) else none
  | .ldk d k a => do some (.avx (.loadk (zreg d) (kreg k) (← adr a)))
  | .expand d k a => do some (.avx (.expand (zreg d) (kreg k) (← adr a)))
  | .permbm d i a => do some (.avx (.permbm (zreg d) (zreg i) (← adr a)))
  | .st w a n => do if w = 16 ∨ w = 32 ∨ w = 64 then some (.avx (.store w (← adr a) (zreg n))) else none
  | .lda w d x k o => do
    let m : MemOp := ⟨.rsp, some (← reg x), k.mul 1, ((L.base + o : Nat) : Int)⟩
    if 4096 ≤ o then none else match w with
    | 1 => some (.vg (.movzx8 (← reg d) m)) | 2 => some (.vg (.movzx16 (← reg d) m)) | 4 => some (.vg (.mov32 (← reg d) (.mem m))) | _ => none
  | .sta o n => if o % 8 = 0 then some (.avx (.store 64 (spOp (L.base + o)) (zreg n))) else none
  | .vzero => some (.vg (.vop .vzeroupper))
  | .kandn d a b => some (.avx (.kandn (kreg d) (kreg a) (kreg b)))
  | .kor d a b => some (.avx (.kor (kreg d) (kreg a) (kreg b)))
  | .kxor d a b => some (.avx (.kxor (kreg d) (kreg a) (kreg b)))
  | .knot d a => some (.avx (.knot (kreg d) (kreg a)))
  | .b2m d a => some (.avx (.b2m (kreg d) (zreg a)))
  | .kld d a => do some (.avx (.kload (kreg d) (← adr a)))
  | .kst a k => do some (.avx (.kstore (← adr a) (kreg k)))
  | .ktst a b => some (.avx (.kortest (kreg a) (kreg b)))
  | .binm op w d a m => do if w = 16 ∨ w = 64 then some (.avx (.binm op (8 * w) (zreg d) (zreg a) (.mem (← adr m)))) else none
  | .tern w n d a t o => do if w = 16 ∨ w = 64 then some (.avx (.ternm (8 * w) n (zreg d) (zreg a) (.symo (← L.sym t) o))) else none
  | .ldgo w d t o => do if w = 64 then some (.avx (.load w (zreg d) (.symo (← L.sym t) o))) else none
  | .bcgo w d t o => do if w = 4 ∨ w = 8 then some (.avx (.bcastm w (zreg d) (.symo (← L.sym t) o))) else none
  | .ldkx d k a => do some (.avx (.loadkx (zreg d) (kreg k) (← adr a)))
  | .stk a k n => do some (.avx (.storek (← adr a) (kreg k) (zreg n)))
  | .zxq d a => do some (.avx (.zxbqm (zreg d) (← adr a)))
  | .ldal d a => do some (.avx (.loada (zreg d) (← adr a)))
  | .negl d => do some (.neg32 (← reg d))
  | _ => none

def vlen : Nat → Option VLen | 16 => some .l128 | 32 => some .l256 | _ => none
def Yf.vg : Yf → Option VBinOp
  | .and => some .vpand | .or => some .vpor | .xor => some .vpxor | .add => some .vpaddb | .shuf => some .vpshufb | .mul => some .vpmullw | .mad2 => some .vpmaddwd | _ => none
/-- Those that Verified Garbage does not have. -/
def Yf.vb : Yf → Option Vb
  | .eq => some .cmpeqb | .pack => some .packuswb | .subs => some .subusb | .minu => some .minub | .maxu => some .maxub | .mad1 => some .maddubsw | _ => none
/-- What an instruction of the Huffman code with AVX2 is. -/
def ytrans (L : Lay) : Y → Option VI
  | .bin f z d a b => match Yf.vb f with
    | some o => do some (.vb o (← vlen z) (← xreg d) (← xreg a) (← xreg b))
    | none => do some (.vg (.vop (.vbin (← Yf.vg f) (← vlen z) (← xreg d) (← xreg a) (← xreg b))))
  | .binm f z d a m => match Yf.vb f with
    | some o => do some (.vbm o (← vlen z) (← xreg d) (← xreg a) (← adr m))
    | none => do some (.vg (.vbinLoad (← Yf.vg f) (← vlen z) (← xreg d) (← xreg a) (← adr m)))
  | .shi left z k d a => do if k < 16 then some (.vg (.vop (.vshift (if left then .psllw else .psrlw) (← vlen z) (← xreg d) (← xreg a) (BitVec.ofNat 8 k)))) else none
  | .blend z d m a b => do some (.vg (.vop (.vpblendvb (← vlen z) (← xreg d) (← xreg a) (← xreg b) (← xreg m))))
  | .ldq d a => do some (.vg (.vmovqLoad (← xreg d) (← adr a)))
  | .sto 8 a n => do some (.vmovqStore (← adr a) (← xreg n))
  | .sto 16 a n => do some (.vg (.vmovdquStore .l128 (← adr a) (← xreg n)))
  | .sto 4 a n => do some (.vmovdStore (← adr a) (← xreg n))
  | .sto _ _ _ => none
  | .ins d a m => do some (.vinserti128m (← xreg d) (← xreg a) (← adr m))
  | .bcd d a => do some (.vpbroadcastdm (← xreg d) (← adr a))
  | .getq d n => do some (.vmovqR (← reg d) (← xreg n))
  | .ror d n k => do if 1 ≤ k ∧ k ≤ 31 then some (.vg (.rorx32 (← reg d) (← reg n) k)) else none
  | .popc d n => do some (.popcnt32 (← reg d) (← reg n))
  | .bzl d n m => do some (.bzhi32 (← reg d) (← reg n) (← reg m))
  | .andl d k => do if k < 4294967296 then some (.vg (.alu32 .and (← reg d) (.imm (BitVec.ofNat 32 k)))) else none
  | .bit n k => do if k < 32 then some (.vg (.bt32 (← reg n) k)) else none
  | .tst 1 a k => do if k < 256 then some (.test8 (← reg a) (BitVec.ofNat 8 k)) else none
  | .tst 4 a k => do if k < 4294967296 then some (.vg (.alu32 .test (← reg a) (.imm (BitVec.ofNat 32 k)))) else none
  | .tst _ _ _ => none
  | .cmov c d a => do some (.vg (.cmov (← ctrans c) (← reg d) (.mem (← adr a))))
  | .subs d k => do if ((BitVec.ofNat 32 k).signExtend 64).toNat = k then some (.vg (.alu .sub (← reg d) (.imm (BitVec.ofNat 32 k)))) else none
  | .orz d n => do some (.vg (.alu .or (← reg d) (.reg (← reg n))))
  | .addz d k => do if k < 2147483648 then some (.vg (.alu .add (← reg d) (.imm (BitVec.ofNat 32 k)))) else none
  | .muli d n k => do if k < 2147483648 then some (.vg (.imul3 (← reg d) (← reg n) (BitVec.ofNat 32 k))) else none
  | .shr d k => do if 1 ≤ k ∧ k ≤ 63 then some (.vg (.shift .shr (← reg d) k)) else none
  | .shq z k d a => do if k < 64 then some (.vg (.vop (.vshift .psrlq (← vlen z) (← xreg d) (← xreg a) (BitVec.ofNat 8 k)))) else none
  | .shb k d a => do if k < 16 then some (.vg (.vop (.vshift .psrldq .l128 (← xreg d) (← xreg a) (BitVec.ofNat 8 k)))) else none
  | .perm k d a => do if k < 256 then some (.vg (.vop (.vpermq (← xreg d) (← xreg a) (BitVec.ofNat 8 k)))) else none
  | .wide d m => do some (.vpmovzxbwm (← xreg d) (← adr m))
  | .sth a n => do some (.vextracti128m (← adr a) (← xreg n))
  | .getd d n => do some (.vmovdR (← reg d) (← xreg n))
  | .mask d n => do some (.vg (.vpmovmskb .l128 (← reg d) (← xreg n)))
  | .hi d n => do if n = .ax ∨ n = .bx ∨ n = .cx ∨ n = .dx then some (.movzx8h (← reg d) (← reg n)) else none
  | .notl d => do some (.not32 (← reg d))
  | .xorl d k => do if k < 4294967296 then some (.vg (.alu32 .xor (← reg d) (.imm (BitVec.ofNat 32 k)))) else none
  | .addw d x k o => do
    let i ← reg x
    if o ≤ 4096 then some (.addw (← reg d) ⟨.rsp, some i, k.mul 1, ((L.base + o : Nat) : Int)⟩) else none
  | .sta o n => do if o % 8 = 0 then some (.vg (.vmovdquStore .l256 (spOp (L.base + o)) (← xreg n))) else none

/-- What the instruction is, in a function that uses the stack as `L` says. -/
def trans (L : Lay) : I → Option VI
  | .mov .q d (.i n) => do if n < 18446744073709551616 then some (.vg (.movImm64 (← reg d) (BitVec.ofNat 64 n))) else none
  | .mov .q d (.r n) => match slot d with
    | some k => do if L.arr + k < L.slots then some (.vg (.store (spOp (L.base + 8 * (L.arr + k))) (← reg n))) else none
    | none => do some (.vg (.mov (← reg d) (← src L (.r n))))
  | .mov .d d x => do some (.vg (.mov32 (← reg d) (← src32 L x)))
  | .zero .q d => do some (.vg (.alu .xor (← reg d) (.reg (← reg d))))
  | .zero .d d => do some (.vg (.alu32 .xor (← reg d) (.reg (← reg d))))
  | .lea .q d a => do some (.vg (.lea (← reg d) (← adr a)))
  | .lea .d d a => do some (.vg (.lea32 (← reg d) (← adr a)))
  | .add .q d n x => do
    if d = n then
      match slot d, x with
      | some k, .r m => if L.arr + k < L.slots then some (.addm (spOp (L.base + 8 * (L.arr + k))) (← reg m)) else none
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
    | some k => if L.arr + k < L.slots then some (.incm (spOp (L.base + 8 * (L.arr + k)))) else none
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
  | .ldx d a => do if L.vec = 16 then some (.vg (.movdquLoad (← xreg d) (← adr a))) else none
  | .stx a n => do if L.vec ≠ 0 then some (.vg (.movdquStore (← adr a) (← xreg n))) else none
  | .stxa a n => do if L.vec ≠ 0 then some (.vg (.movdqaStore (← adr a) (← xreg n))) else none
  | .arg d a => do if L.has a then some (.vg (.mov (← reg d) (.mem (spOp (L.sp + a.off))))) else none
  | .argb d a k => do if L.has (.p a) ∧ k < 8 then some (.vg (.movzx8 (← reg d) (spOp (L.sp + 8 * a + k)))) else none
  | .resb r => do if L.out = true then some (.vg (.store8 (spOp (L.sp + L.ret)) (← reg r))) else none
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
  | .ldy d a => do if L.vec = 32 then some (.vg (.vmovdquLoad .l256 (← xreg d) (← adr a))) else none
  | .sty a n => do if L.vec = 32 then some (.vg (.vmovdquStore .l256 (← adr a) (← xreg n))) else none
  | .bcast d a => do if L.vec = 32 then some (.vg (.vbroadcasti128 (← xreg d) (← adr a))) else none
  | .vadd d n m => do if L.vec = 32 then some (.vg (.vop (.vbin .vpaddb .l256 (← xreg d) (← xreg n) (← xreg m)))) else none
  | .shuf d t i => do if L.vec = 32 then some (.vg (.vop (.vbin .vpshufb .l256 (← xreg d) (← xreg t) (← xreg i)))) else none
  | .blend d m a b => do if L.vec = 32 then some (.vg (.vop (.vpblendvb .l256 (← xreg d) (← xreg a) (← xreg b) (← xreg m)))) else none
  | .vzero => if L.vec ≠ 0 then some (.vg (.vop .vzeroupper)) else none
  | .orq d n x => do
    if d = n then
      match slot d, x with
      | some k, .r m => if L.arr + k < L.slots then some (.orm (spOp (L.base + 8 * (L.arr + k))) (← reg m)) else none
      | some k, .i i => if L.arr + k < L.slots ∧ i < 2147483648 then some (.ormi (spOp (L.base + 8 * (L.arr + k))) (BitVec.ofNat 32 i)) else none
      | none, x => some (.vg (.alu .or (← reg d) (← src L x)))
    else none
  | .andi d n k => do if d = n ∧ Fits k then some (.vg (.alu .and (← reg d) (.imm (BitVec.ofNat 32 k)))) else none
  | .bsr d n => do some (.vg (.bitScan .bsr (← reg d) (← reg n)))
  | .shlv d n m => do
    if L.shx then some (.vg (.shiftx .shlx (← reg d) (← reg n) (← reg m)))
    else if d = n ∧ m = .cx then some (.vg (.shiftCl .shl (← reg d))) else none
  | .setb c d => do some (.setcc (← ctrans c) (← reg d))
  | .subm d a => do some (.vg (.alu .sub (← reg d) (.mem (← adr a))))
  | .cmpmi a n => do if n < 2147483648 then some (.cmpmi (← adr a) (BitVec.ofNat 32 n)) else none
  | .vop o z d n m => do
    if L.vec ≠ 32 then none
    else if z = 16 ∧ o = .addq then some (.vg (.vop (.vbin .vpaddq .l128 (← xreg d) (← xreg n) (← xreg m))))
    else if z = 16 ∧ o = .pack then some (.vg (.vop (.vbin .vpunpcklqdq .l128 (← xreg d) (← xreg n) (← xreg m))))
    else if z = 32 then match o with
      | .and => some (.vg (.vop (.vbin .vpand .l256 (← xreg d) (← xreg n) (← xreg m)))) | .eor => some (.vg (.vop (.vbin .vpxor .l256 (← xreg d) (← xreg n) (← xreg m))))
      | .addq => some (.vg (.vop (.vbin .vpaddq .l256 (← xreg d) (← xreg n) (← xreg m)))) | .eq => some (.vb .cmpeqb .l256 (← xreg d) (← xreg n) (← xreg m))
      | .minu => some (.vb .minub .l256 (← xreg d) (← xreg n) (← xreg m)) | .maxu => some (.vb .maxub .l256 (← xreg d) (← xreg n) (← xreg m))
      | .sad => some (.vb .sadbw .l256 (← xreg d) (← xreg n) (← xreg m)) | .join => some (.vg (.vop (.vinserti128 (← xreg d) (← xreg n) (← xreg m) 1))) | _ => none
    else none
  | .vsr w k d n => do if L.vec = 32 ∧ w = 2 ∧ k < 16 then some (.vb (.srlw k) .l256 (← xreg d) (← xreg n) (← xreg n)) else none
  | .movd d n => do if L.vec = 32 then some (.vmovd (← xreg d) (← reg n)) else none
  | .dupb d n => do if L.vec = 32 then some (.vpbroadcastb (← xreg d) (← xreg n)) else none
  | .high d n => do if L.vec = 32 then some (.vg (.vop (.vextracti128 (← xreg d) (← xreg n) 1))) else none
  | .swap d n => do if L.vec = 32 then some (.vg (.vop (.vpshufd .l128 (← xreg d) (← xreg n) 0x4e))) else none
  | .mask d n => do if L.vec = 32 then some (.vg (.vpmovmskb .l256 (← reg d) (← xreg n))) else none
  | .movrx d n => do if L.vec = 32 then some (.vg (.movqR (← reg d) (← xreg n))) else none
  | .movxr d n => do if L.vec = 32 then some (.vg (.vop (.vmovq (← xreg d) (← reg n)))) else none
  | .ldz d a => do if L.vec = 32 then some (.vg (.vmovdquLoad .l128 (← xreg d) (← adr a))) else none
  | .tsti a k => do if k < 2147483648 then some (.vg (.alu .test (← reg a) (.imm (BitVec.ofNat 32 k)))) else none
  | .cmpr8 n a => do some (.vg (.alu .cmp (← reg n) (.mem (← adr a))))
  | .res w k n => do
    if L.res = true ∧ k ≤ 64 ∧ w = 1 then some (.vg (.store8 (spOp (L.sp + L.ret + 8 + k)) (← reg n)))
    else if L.res = true ∧ k ≤ 64 ∧ w = 8 then some (.vg (.store (spOp (L.sp + L.ret + 8 + k)) (← reg n))) else none
  | .avx o => if L.vec = 0 then ztrans L o else none
  | .avx2 o => if L.vec = 32 ∨ o.plain = true then ytrans L o else none
  | _ => none

/-- Every step is one instruction. -/
def one (L : Lay) (i : I) : Option (List VI) := (trans L i).map ([·])
/-- A listing in Verified Garbage's instructions, and that every line has them. -/
def vcode {Lab : Type} (L : Lay) (code : Lab → List (Ln Lab)) (l : Lab) : List (Vn VI X86_64.Cond Lab) := trs (one L) ctrans (code l)
def Whole {Lab : Type} (L : Lay) (code : Lab → List (Ln Lab)) : Prop := ∀ l, ((code l).all fun x => (x.tr (one L) ctrans).isSome) = true
end Minlz.AMD64
