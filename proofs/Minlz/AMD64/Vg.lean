import Minlz.TCB.AMD64.Op
import Minlz.Syntax
import Minlz.AMD64.Avx512
/-! Which of Verified Garbage's instructions the steps of `Minlz.Machine` are, by `trans` and `VI.op`. Nothing here has to be trusted: check/check.py compares what `vcode` gives with the
machine code. `Minlz.Machine`, `VI` and `Minlz.AMD64.Avx512` are only a means of proof: `OwnMem.lean` proves that Verified Garbage's instructions do the same. -/
namespace Minlz.AMD64
open Minlz.Asm
open VG hiding Byte
open VG.X86_64 hiding Src Cond

/-- Verified Garbage's instructions, and the ones it lacks. -/
inductive VI
  | vg (i : Instr)
  /-- `op ymm1, ymm2, m256` with the operand in memory `k` bytes after the symbol `n`: Verified Garbage's `vbinLoad`, whose addresses are only made of registers. -/
  | vbinSym (op : VBinOp) (d a : XReg) (n : String) (k : Nat)
  /-- Those of AVX-512. -/
  | avx (i : Zi)

def vexec : VI → State → Option State
  | .vg i, s => exec i s
  | .vbinSym op d a n k, s => (s.load256 (s.syms n + BitVec.ofNat 64 k)).map fun v =>
    s.setV .l256 d (op.sse.eval (s.lane a 0) (v.extractLsb' 0 128)) (op.sse.eval (s.lane a 1) (v.extractLsb' 128 128))
  | .avx i, s => zexec i s

/-- `arm64`'s scratch registers have no counterpart, and `trans` refuses them. `f0` to `f4` and `g` are slots of the stack. -/
def reg : R → Option Reg
  | .ax => some .rax | .bx => some .rbx | .cx => some .rcx | .dx => some .rdx | .si => some .rsi | .di => some .rdi
  | .r8 => some .r8 | .r9 => some .r9 | .r10 => some .r10 | .r11 => some .r11 | .r12 => some .r12 | .r13 => some .r13
  | .r14 => some .r14 | .r15 => some .r15 | .bp => some .rbp | _ => none
def slot (u : Bool) : R → Option Nat
  | .f0 => some (if u then 6 else 0) | .f1 => some (if u then 7 else 1) | .f2 => some (if u then 8 else 2) | .f3 => some (if u then 9 else 3) | .f4 => some (if u then 0 else 4)
  | .g n => some (if u ∧ n.val < 6 then (if n.val = 0 then 1 else if n.val = 1 then 10 else n.val) else 5 + n.val) | _ => none
/-- Whether arguments are slots. The code that has them has only six slots after its arrays: `f4`, `g 0`, and the arguments `g 2` to `g 5`. -/
@[reducible] def _root_.Minlz.Asm.Lay.up (L : Lay) : Bool := decide (0 < L.ups)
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
  | .r q => match slot L.up q with
    | some k => if L.arr + k < L.slots + L.ups then some (.mem (spOp (L.at (L.arr + k)))) else none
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
  | .bcast 8 d n => match slot L.up n with
    | some k => if L.arr + k < L.slots + L.ups then some (.avx (.bcastm 8 (zreg d) (.mem (spOp (L.at (L.arr + k)))))) else none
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
  | .negl d => do some (.vg (.neg32 (← reg d)))
  | .bing op d a t o => do some (.avx (.binm op 512 (zreg d) (zreg a) (.symo (← L.sym t) o)))
  | .cmpg op d k a t o => do some (.avx (.cmpm op (kreg d) (k.map kreg) (zreg a) (.symo (← L.sym t) o)))
  | .lds w d o => do
    if 4096 ≤ o then none else match w with
    | 4 => some (.vg (.mov32 (← reg d) (.mem (spOp (L.base + o))))) | 8 => some (.vg (.mov (← reg d) (.mem (spOp (L.base + o))))) | _ => none
  | .sts w o n => do
    if o % 8 = 0 ∧ o < 4096 then match w with
    | 4 => some (.vg (.store32 (spOp (L.base + o)) (← reg n))) | 8 => some (.vg (.store (spOp (L.base + o)) (← reg n))) | _ => none
    else none
  | .stx w x k o n => do
    if 4096 ≤ o then none else match w with
    | 4 => some (.vg (.store32 ⟨.rsp, some (← reg x), k.mul 1, ((L.base + o : Nat) : Int)⟩ (← reg n))) | _ => none
  | .stv w o n => if w = 4 ∧ o % 8 = 0 ∧ o < 4096 then some (.avx (.store 4 (spOp (L.base + o)) (zreg n))) else none
  | .subs d o => do if o < 4096 then some (.vg (.alu .sub (← reg d) (.mem (spOp (L.base + o))))) else none
  | .bsf d n => do some (.vg (.bitScan .bsf (← reg d) (← reg n)))
  | _ => none

def vlen : Nat → Option VLen | 16 => some .l128 | 32 => some .l256 | _ => none
def Yf.vg : Yf → VBinOp
  | .and => .vpand | .or => .vpor | .xor => .vpxor | .add => .vpaddb | .shuf => .vpshufb | .mul => .vpmullw | .mad2 => .vpmaddwd
  | .eq => .vpcmpeqb | .pack => .vpackuswb | .subs => .vpsubusb | .minu => .vpminub | .maxu => .vpmaxub | .mad1 => .vpmaddubsw
/-- What an instruction of the Huffman code with AVX2 is. -/
def ytrans (L : Lay) : Y → Option VI
  | .bin f z d a b => do some (.vg (.vop (.vbin (Yf.vg f) (← vlen z) (← xreg d) (← xreg a) (← xreg b))))
  | .binm f z d a m => do some (.vg (.vbinLoad (Yf.vg f) (← vlen z) (← xreg d) (← xreg a) (← adr m)))
  | .shi left z k d a => do if k < 16 then some (.vg (.vop (.vshift (if left then .psllw else .psrlw) (← vlen z) (← xreg d) (← xreg a) (BitVec.ofNat 8 k)))) else none
  | .blend z d m a b => do some (.vg (.vop (.vpblendvb (← vlen z) (← xreg d) (← xreg a) (← xreg b) (← xreg m))))
  | .ldq d a => do some (.vg (.vmovqLoad (← xreg d) (← adr a)))
  | .sto 8 a n => do some (.vg (.vmovqStore (← adr a) (← xreg n)))
  | .sto 16 a n => do some (.vg (.vmovdquStore .l128 (← adr a) (← xreg n)))
  | .sto 4 a n => do some (.vg (.vmovdStore (← adr a) (← xreg n)))
  | .sto _ _ _ => none
  | .ins d a m => do some (.vg (.vinserti128Load (← xreg d) (← xreg a) (← adr m) 1))
  | .bcd d a => do some (.vg (.vpbroadcastdLoad (← xreg d) (← adr a)))
  | .getq d n => do some (.vg (.vmovqR (← reg d) (← xreg n)))
  | .ror d n k => do if 1 ≤ k ∧ k ≤ 31 then some (.vg (.rorx32 (← reg d) (← reg n) k)) else none
  | .popc d n => do some (.vg (.popcnt32 (← reg d) (← reg n)))
  | .bzl d n m => do some (.vg (.bzhi32 (← reg d) (← reg n) (← reg m)))
  | .andl d k => do if k < 4294967296 then some (.vg (.alu32 .and (← reg d) (.imm (BitVec.ofNat 32 k)))) else none
  | .bit n k => do if k < 32 then some (.vg (.bt32 (← reg n) k)) else none
  | .tst 1 a k => do if k < 256 then some (.vg (.test8 (← reg a) (BitVec.ofNat 8 k))) else none
  | .tst 4 a k => do if k < 4294967296 then some (.vg (.alu32 .test (← reg a) (.imm (BitVec.ofNat 32 k)))) else none
  | .tst _ _ _ => none
  | .cmov c d a => do some (.vg (.cmov (← ctrans c) (← reg d) (.mem (← adr a))))
  | .subs d k => do if ((BitVec.ofNat 32 k).signExtend 64).toNat = k then some (.vg (.alu .sub (← reg d) (.imm (BitVec.ofNat 32 k)))) else none
  | .orz d n => do some (.vg (.alu .or (← reg d) (.reg (← reg n))))
  | .andz d n => do some (.vg (.alu .and (← reg d) (.reg (← reg n))))
  | .addz d k => do if k < 2147483648 then some (.vg (.alu .add (← reg d) (.imm (BitVec.ofNat 32 k)))) else none
  | .muli d n k => do if k < 2147483648 then some (.vg (.imul3 (← reg d) (← reg n) (BitVec.ofNat 32 k))) else none
  | .shr d k => do if 1 ≤ k ∧ k ≤ 63 then some (.vg (.shift .shr (← reg d) k)) else none
  | .shq z k d a => do if k < 64 then some (.vg (.vop (.vshift .psrlq (← vlen z) (← xreg d) (← xreg a) (BitVec.ofNat 8 k)))) else none
  | .shb k d a => do if k < 16 then some (.vg (.vop (.vshift .psrldq .l128 (← xreg d) (← xreg a) (BitVec.ofNat 8 k)))) else none
  | .perm k d a => do if k < 256 then some (.vg (.vop (.vpermq (← xreg d) (← xreg a) (BitVec.ofNat 8 k)))) else none
  | .wide d m => do some (.vg (.vpmovzxbwLoad (← xreg d) (← adr m)))
  | .sth a n => do some (.vg (.vextracti128Store (← adr a) (← xreg n) 1))
  | .getd d n => do some (.vg (.vmovdR (← reg d) (← xreg n)))
  | .mask d n => do some (.vg (.vpmovmskb .l128 (← reg d) (← xreg n)))
  | .hi d n => do
    let q ← reg d
    if q.ctorIdx < 8 then match n with
    | .ax => some (.vg (.movzxAh q)) | .bx => some (.vg (.movzxBh q)) | _ => none
    else none
  | .notl d => do some (.vg (.not32 (← reg d)))
  | .xorl d k => do if k < 4294967296 then some (.vg (.alu32 .xor (← reg d) (.imm (BitVec.ofNat 32 k)))) else none
  | .addw d x k o => do
    let i ← reg x
    if o ≤ 4096 then some (.vg (.addLoad16 (← reg d) ⟨.rsp, some i, k.mul 1, ((L.base + o : Nat) : Int)⟩)) else none
  | .sta o n => do if o % 8 = 0 then some (.vg (.vmovdquStore .l256 (spOp (L.base + o)) (← xreg n))) else none

/-- What the instruction is, in a function that uses the stack as `L` says. -/
def trans (L : Lay) : I → Option VI
  | .mov .q d (.i n) => match slot L.up d with
    | some k => if L.arr + k < L.slots + L.ups ∧ Fits n then some (.vg (.storeImm (spOp (L.at (L.arr + k))) (BitVec.ofNat 32 n))) else none
    | none => do if n < 18446744073709551616 then some (.vg (.movImm64 (← reg d) (BitVec.ofNat 64 n))) else none
  | .mov .q d (.r n) => match slot L.up d with
    | some k => do if L.arr + k < L.slots + L.ups then some (.vg (.store (spOp (L.at (L.arr + k))) (← reg n))) else none
    | none => do some (.vg (.mov (← reg d) (← src L (.r n))))
  | .mov .d d x => do some (.vg (.mov32 (← reg d) (← src32 L x)))
  | .bfi 4 d n => match slot L.up d with
    | some k => do if L.arr + k < L.slots + L.ups then some (.vg (.store32 (spOp (L.at (L.arr + k))) (← reg n))) else none
    | none => none
  | .zero .q d => do some (.vg (.alu .xor (← reg d) (.reg (← reg d))))
  | .zero .d d => do some (.vg (.alu32 .xor (← reg d) (.reg (← reg d))))
  | .lea .q d a => do some (.vg (.lea (← reg d) (← adr a)))
  | .lea .d d a => do some (.vg (.lea32 (← reg d) (← adr a)))
  | .add .q d n x => do
    if d = n then
      match slot L.up d, x with
      | some k, .r m => if L.arr + k < L.slots + L.ups then some (.vg (.aluStore .add (spOp (L.at (L.arr + k))) (← reg m))) else none
      | some _, .i _ => none
      | none, x => some (.vg (.alu .add (← reg d) (← src L x)))
    else none
  | .add .d d n x => do if d = n then some (.vg (.alu32 .add (← reg d) (← src L x))) else none
  | .subs d n x => do if d = n then some (.vg (.alu .sub (← reg d) (← src L x))) else none
  | .sub d n x => do
    if d = n then
      match slot L.up d, x with
      | some k, .r m => if L.arr + k < L.slots + L.ups then some (.vg (.aluStore .sub (spOp (L.at (L.arr + k))) (← reg m))) else none
      | _, _ => none
    else none
  | .subs32 d n x => do if d = n then some (.vg (.alu32 .sub (← reg d) (← src L x))) else none
  | .mul d n m => do if d = n then some (.vg (.imul (← reg d) (← reg m))) else none
  | .shl .q d n k => do if d = n ∧ 1 ≤ k ∧ k ≤ 63 then some (.vg (.shift .shl (← reg d) k)) else none
  | .shl .d d n k => do if d = n ∧ 1 ≤ k ∧ k ≤ 31 then some (.vg (.shift32 .shl (← reg d) k)) else none
  | .shlb d k => do if 1 ≤ k ∧ k ≤ 7 then some (.vg (.shl8 (← reg d) k)) else none
  | .sar d n k => do if d = n ∧ 1 ≤ k ∧ k ≤ 63 then some (.vg (.shift .sar (← reg d) k)) else none
  | .ctz d n => do some (.vg (.bitScan .tzcnt (← reg d) (← reg n)))
  | .inc .q d => match slot L.up d with
    | some k => if L.arr + k < L.slots + L.ups then some (.vg (.incMem (spOp (L.at (L.arr + k))))) else none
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
  | .cmp .q a x => match slot L.up a with
    | some k => if L.arr + k < L.slots + L.ups then match x with
        | .i n => if Fits n then some (.vg (.cmpMemImm (spOp (L.at (L.arr + k))) (BitVec.ofNat 32 n))) else none
        | .r r => do some (.vg (.cmpMem .q (spOp (L.at (L.arr + k))) (← reg r)))
      else none
    | none => do some (.vg (.alu .cmp (← reg a) (← src L x)))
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
  | .bzhi d n m => do some (.vg (.bzhi (← reg d) (← reg n) (← reg m)))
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
      match slot L.up d, x with
      | some k, .r m => if L.arr + k < L.slots + L.ups then some (.vg (.aluStore .or (spOp (L.at (L.arr + k))) (← reg m))) else none
      | some k, .i i => if L.arr + k < L.slots + L.ups ∧ i < 2147483648 then some (.vg (.orStoreImm (spOp (L.at (L.arr + k))) (BitVec.ofNat 32 i))) else none
      | none, x => some (.vg (.alu .or (← reg d) (← src L x)))
    else none
  | .andi d n k => do if d = n ∧ Fits k then some (.vg (.alu .and (← reg d) (.imm (BitVec.ofNat 32 k)))) else none
  | .ori d n k => do if d = n ∧ k < 2147483648 then some (.vg (.alu32 .or (← reg d) (.imm (BitVec.ofNat 32 k)))) else none
  | .bsr d n => do some (.vg (.bitScan .bsr (← reg d) (← reg n)))
  | .shlv d n m => do
    if L.shx then some (.vg (.shiftx .shlx (← reg d) (← reg n) (← reg m)))
    else if d = n ∧ m = .cx then some (.vg (.shiftCl .shl (← reg d))) else none
  | .setb c d => do some (.vg (.setcc (← ctrans c) (← reg d)))
  | .subm d a => do some (.vg (.alu .sub (← reg d) (.mem (← adr a))))
  | .cmpmi a n => do if n < 2147483648 then some (.vg (.cmpMemImm (← adr a) (BitVec.ofNat 32 n))) else none
  | .vop o z d n m => do
    if L.vec ≠ 32 then none
    else if z = 16 ∧ o = .addq then some (.vg (.vop (.vbin .vpaddq .l128 (← xreg d) (← xreg n) (← xreg m))))
    else if z = 16 ∧ o = .pack then some (.vg (.vop (.vbin .vpunpcklqdq .l128 (← xreg d) (← xreg n) (← xreg m))))
    else if z = 32 then match o with
      | .and => some (.vg (.vop (.vbin .vpand .l256 (← xreg d) (← xreg n) (← xreg m)))) | .eor => some (.vg (.vop (.vbin .vpxor .l256 (← xreg d) (← xreg n) (← xreg m))))
      | .addq => some (.vg (.vop (.vbin .vpaddq .l256 (← xreg d) (← xreg n) (← xreg m)))) | .eq => some (.vg (.vop (.vbin .vpcmpeqb .l256 (← xreg d) (← xreg n) (← xreg m))))
      | .minu => some (.vg (.vop (.vbin .vpminub .l256 (← xreg d) (← xreg n) (← xreg m)))) | .maxu => some (.vg (.vop (.vbin .vpmaxub .l256 (← xreg d) (← xreg n) (← xreg m))))
      | .sad => some (.vg (.vop (.vbin .vpsadbw .l256 (← xreg d) (← xreg n) (← xreg m)))) | .join => some (.vg (.vop (.vinserti128 (← xreg d) (← xreg n) (← xreg m) 1))) | _ => none
    else none
  | .vopg f d n t k => do if L.vec = 32 then some (.vbinSym (Yf.vg f) (← xreg d) (← xreg n) (← L.sym t) k) else none
  | .vsr w k d n => do if L.vec = 32 ∧ w = 2 ∧ k < 16 then some (.vg (.vop (.vshift .psrlw .l256 (← xreg d) (← xreg n) (BitVec.ofNat 8 k)))) else none
  | .movd d n => do if L.vec = 32 then some (.vg (.vop (.vmovd (← xreg d) (← reg n)))) else none
  | .dupb d n => do if L.vec = 32 then some (.vg (.vop (.vpbroadcastb .l256 (← xreg d) (← xreg n)))) else none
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
  | .avx (.negl d) => do some (.vg (.neg32 (← reg d)))
  | .avx o => if L.vec = 0 then ztrans L o else none
  | .avx2 o => if L.vec = 32 ∨ o.plain = true then ytrans L o else match o with
    | .mask d n => do if L.vec = 16 then some (.vg (.pmovmskb (← reg d) (← xreg n))) else none
    | _ => none
  | _ => none

/-! ### The instructions in Verified Garbage's names -/
def Loc.op (f : MemOp → Instr) : Loc → Op | .mem m => .vg (f m) | .sym n => .sym (f ⟨.rax, none, 1, 0⟩) n | .symo n o => .sym (f ⟨.rax, none, 1, (o : Nat)⟩) n
def lo : VReg → Option XReg | .lo r => some r | .hi _ => none
/-- A mask that is used: `k0` stands for no mask. -/
def nz (k : KReg) : Option KReg := if k = .k0 then none else some k
def Bin.ebin : Bin → Option EBinOp
  | .addb => some .vpaddb | .addw => some .vpaddw | .addq => some .vpaddq | .subb => some .vpsubb | .subq => some .vpsubq | .subusb => some .vpsubusb | .andd => some .vpandd
  | .andnd => some .vpandnd | .xord => some .vpxord | .ord => some .vpord | .maxud => some .vpmaxud | .maxub => some .vpmaxub | .andq => some .vpandq | .xorq => some .vpxorq
  | .maddubsw => some .vpmaddubsw | .maddwd => some .vpmaddwd | _ => none
def Bin.edbin : Bin → Option E5DOp | .addd => some .vpaddd | .subd => some .vpsubd | .minud => some .vpminud | _ => none
def Bin.evar : Bin → Option VVarOp | .sllvd => some .vpsllvd | .srlvd => some .vpsrlvd | .sllvq => some .vpsllvq | _ => none
def Shi.eshi : Shi → ZShiftOp | .sllq => .vpsllq | .srld => .vpsrld | .srlw => .vpsrlw | .sllw => .vpsllw | .slld => .vpslld | .srlq => .vpsrlq
def Cmp.kcmp : Cmp → KCmpOp | .testm => .vptestmb | .testnm => .vptestnmb | .eq => .vpcmpeqb | .geu => .vpcmpubNlt | .gtu => .vpcmpubNle
def Zf.vg (d a b : VReg) (k : KReg) : Zf → Option Instr
  | .bin op 512 => match op.ebin, op.edbin, op.evar with
    | some o, _, _ => some (.e5op (.bin o d a b)) | _, some o, _ => some (.e5op (.dbin o d a b)) | _, _, some o => some (.e5op (.vvar o d a b))
    | _, _, _ => if op = .maxsd then some (.epub (.vpmaxsd a b) d) else none
  | .bin op 256 => op.ebin.map fun o => .eop (.bin o d a b) | .bin op 128 => op.ebin.map fun o => .eop (.xbin o d a b) | .bin _ _ => none
  | .shi op n | .shil op 512 n => if n < op.op.1 then some (.e5op (.shift op.eshi d a (BitVec.ofNat 8 n))) else none
  | .shil op 256 n => if n < op.op.1 then some (.eop (.shift op.eshi d a (BitVec.ofNat 8 n))) else none
  | .shil op 128 n => if n < op.op.1 then some (.eop (.xshift op.eshi d a (BitVec.ofNat 8 n))) else none | .shil _ _ _ => none
  | .shrb n => do if n < 16 then some (.vop (.vshift .psrldq .l128 (← lo d) (← lo a) (BitVec.ofNat 8 n))) else none
  | .mov => some (.e5op (.vmovdqa64 d a)) | .movk z => do some (.ekop (.vmovdqa32 a) d (← nz k) z) | .movb z => do some (.ekop (.vmovdqu8 a) d (← nz k) z)
  | .bink op z => do some (.ekop (.bin (← op.ebin) a b) d (← nz k) z) | .blendb => do some (.ekop (.vpblendmb a b) d (← nz k) false)
  | .shufb => some (.e5op (.bin .vpshufb d a b)) | .sadbw => some (.e5op (.bin .vpsadbw d a b)) | .shufd n => do some (.vop (.vpshufd .l128 (← lo d) (← lo a) n))
  | .permb | .permbl 64 => some (.epub (.vpermb a b) d) | .permbl 32 => some (.epub (.ypermb a b) d) | .permbl 16 => some (.epub (.xpermb a b) d) | .permbl _ => none
  | .permd => some (.e5op (.vpermd d a b)) | .permi2d => some (.e5op (.vpermi2d d a b)) | .permi2b => some (.epub (.vpermi2b a b) d)
  | .ternlog n | .ternlogl 512 n => some (.e5op (.vpternlogd d a b n)) | .ternlogl 128 n => some (.eop (.xternlogd d a b n)) | .ternlogl _ _ => none | .ternlogq n => some (.e5op (.vpternlogq d a b n))
  | .align 32 n => if n < 16 then some (.e5op (.valignd d a b (BitVec.ofNat 8 n))) else none
  | .align 64 n => if n < 8 then some (.e5op (.valignq d a b (BitVec.ofNat 8 n))) else none | .align _ _ => none
  | .zxbd => some (.e5op (.vpmovzxbd d a)) | .zxbw => some (.e5op (.vpmovzxbw d a))
  | .extract 128 n => if n < 4 then some (.e5op (.vextracti32x4 d a (BitVec.ofNat 8 n))) else none
  | .extract 256 n => if n < 2 then some (.e5op (.vextracti64x4 d a (BitVec.ofNat 8 n))) else none | .extract _ _ => none
  | .multishift => some (.epub (.vpmultishiftqb a b) d) | .popb => some (.epub (.vpopcntb a) d) | .affine => some (.e5op (.vgf2p8affineqb d a b 0))
  | .spread => do some (.epub (.vpexpandb (← nz k) a) d) | .squeeze => do some (.epub (.vpcompressb (← nz k) a) d)
/-- What the instructions of `Minlz.AMD64.Avx512` are. -/
def Zi.op : Zi → Option Op
  | .reg f d a b k => (f.vg d a b k).map .vg
  | .bcast d a => some (.vg (.e5op (.vpbroadcastr .d d a)))
  | .bcastr 8 d a => some (.vg (.e5op (.vpbroadcastr .b d a))) | .bcastr 16 d a => some (.vg (.e5op (.vpbroadcastr .w d a)))
  | .bcastr 32 d a => some (.vg (.e5op (.vpbroadcastr .d d a))) | .bcastr 64 d a => some (.vg (.e5op (.vpbroadcastr .q d a))) | .bcastr _ _ _ => none
  | .bcastm 4 d m => some (m.op (.emem .vpbroadcastd d)) | .bcastm 8 d m => some (m.op (.emem .vpbroadcastq d)) | .bcastm 16 d m => some (m.op (.emem .vbroadcasti32x4 d)) | .bcastm _ _ _ => none
  | .load 64 d m => some (m.op (.e5Load d)) | .load 32 d m => some (m.op (.evLoad d)) | .load 16 d m => some (m.op (.emem .xmovdqu64 d)) | .load _ _ _ => none
  | .store 64 m a => some (.vg (.e5Store m a)) | .store 32 m a => some (.vg (.evStore m a)) | .store 16 m a => some (.vg (.evStore128 m a))
  | .store 4 m a => do some (.vg (.vmovdStore m (← lo a))) | .store _ _ _ => none
  | .loadk d k m => do some (.vg (.evMaskLoad8 true d (← nz k) m)) | .loadkx d k m => do some (.vg (.evMaskLoad8 false d (← nz k) m)) | .storek m k a => do some (.vg (.evMaskStore8 m (← nz k) a))
  | .expand d k m => do some (.vg (.epubLoad (.vpexpandb (← nz k)) d m)) | .permbm d i m => some (.vg (.epubLoad (.ypermb i) d m))
  | .cmp op d none a b => some (.vg (.kop (.cmp op.kcmp d .k0 a b))) | .cmp op d (some k) a b => do some (.vg (.kop (.cmp op.kcmp d (← nz k) a b)))
  | .cmpm op d none a m => some (m.op (.kcmpLoad op.kcmp d .k0 a)) | .cmpm op d (some k) a m => do let k ← nz k; some (m.op (.kcmpLoad op.kcmp d k a))
  | .kq d a => some (.vg (.kop (.kmovq d a))) | .qk d a => some (.vg (.kmovqR d a)) | .kw d a => some (.vg (.kmovwK d a))
  | .kshr d a n => if n < 64 then some (.vg (.kop (.kshiftrq d a (BitVec.ofNat 8 n)))) else none
  | .movd d a => do some (.vg (.vmovdR d (← lo a))) | .movq d a => some (.vg (.evmovqR d a)) | .pdep d a k => some (.vg (.pdep d a k))
  | .binm o 512 d a m => match o.ebin, o.edbin with | some o, _ => some (m.op (.emem (.bin o a) d)) | _, some o => some (m.op (.emem (.dbin o a) d)) | _, _ => none
  | .binm o 128 d a m => o.ebin.map fun o => m.op (.emem (.xbin o a) d) | .binm _ _ _ _ _ => none
  | .ternm 512 n d a m => some (m.op (.emem (.vpternlogd a n) d)) | .ternm 128 n d a m => some (m.op (.emem (.xternlogd a n) d)) | .ternm _ _ _ _ _ => none
  | .loada d m => some (.vg (.emem .vmovdqa64 d m)) | .zxbqm d m => some (.vg (.emem .vpmovzxbq d m)) | .kload d m => some (.vg (.kmovqLoad d m)) | .kstore m a => some (.vg (.kmovqStore m a))
  | .kandn d a b => some (.vg (.kop (.kbin .kandnq d a b))) | .kor d a b => some (.vg (.kop (.kbin .korq d a b))) | .kxor d a b => some (.vg (.kop (.kbin .kxorq d a b)))
  | .knot d a => some (.vg (.kop (.knotq d a))) | .kortest a b => some (.vg (.kortestq a b)) | .b2m d a => some (.vg (.kop (.vpmovb2m d a)))
def VI.op : VI → Option Op
  | .vg i => some (.vg i) | .vbinSym op d a n k => some (.sym (.vbinLoad op .l256 d a ⟨.rax, none, 1, (k : Nat)⟩) n) | .avx i => i.op

/-- Every step is one instruction. -/
def one (L : Lay) (i : I) : Option (List Op) := ((trans L i).bind VI.op).map ([·])
/-- A listing in Verified Garbage's instructions, and that every line has them. -/
def vcode {Lab : Type} (L : Lay) (code : Lab → List (Ln Lab)) (l : Lab) : List (Vn Op X86_64.Cond Lab) := trs (one L) ctrans (code l)
def Whole {Lab : Type} (L : Lay) (code : Lab → List (Ln Lab)) : Prop := ∀ l, ((code l).all fun x => (x.tr (one L) ctrans).isSome) = true
end Minlz.AMD64
