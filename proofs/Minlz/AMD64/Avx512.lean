import VerifiedGarbage.TCB.X86_64.Isa
import Minlz.Avx512
/-! The AVX-512 instructions of the loops of SIMD blocks, on Verified Garbage's x86-64 state. It has some of them, but only for some registers,
and none with the masks that these loops have. Trusted, and quoted from the Intel SDM, Vol. 2. Each has been run against a processor.
What they do to values is in `Minlz.Avx512`. -/
namespace Minlz.AMD64
open VG.X86_64 hiding Src Cond
open VG (Addr InRegions)

def zmm (s : State) (r : VReg) : BitVec 512 := s.vz r 3 ++ s.vz r 2 ++ s.vz r 1 ++ s.vz r 0
def setZmm (s : State) (r : VReg) (v : BitVec 512) : State := s.setVz r (el 128 v 0) (el 128 v 1) (el 128 v 2) (el 128 v 3)

/-- Where an operand in memory is: at an address, or a variable of the program, by its name. -/
inductive Loc | mem (m : MemOp) | sym (n : String)
  deriving DecidableEq, Repr
def Loc.at (s : State) : Loc → Addr | .mem m => s.ea m | .sym n => s.syms n

inductive Zi
  /-- `d := f d a b k`: the instruction has those of the operands that `f` looks at. -/
  | reg (f : Zf) (d a b : VReg) (k : KReg)
  /-- `VPBROADCASTD zmm, r32` -/
  | bcast (d : VReg) (a : Reg)
  /-- `VPBROADCASTD zmm, m32`, `VPBROADCASTQ zmm, m64` and `VBROADCASTI32X4 zmm, m128`, by the number of bytes. -/
  | bcastm (k : Nat) (d : VReg) (m : Loc)
  /-- `VMOVDQU64 zmm, m512` or `VMOVDQU64 ymm, m256` (or with 32), and the stores. `k` is the number of bytes. -/
  | load (k : Nat) (d : VReg) (m : Loc) | store (k : Nat) (m : MemOp) (a : VReg)
  /-- `VMOVDQU8 zmm {k}{z}, m512`: only the bytes whose bit of `k` is 1 are read, and the others become 0. -/
  | loadk (d : VReg) (k : KReg) (m : MemOp)
  /-- `VPEXPANDB zmm {k}{z}, m512`: "loads contiguous byte [...] integer values from the source operand [...] and expands them into the elements
  of the destination operand (the first operand) selected by the writemask": as many bytes are read as `k` has ones. -/
  | expand (d : VReg) (k : KReg) (m : MemOp)
  /-- `VPERMB ymm1, ymm2, m256` -/
  | permbm (d i : VReg) (m : MemOp)
  /-- `op k1 {k2}, zmm2, zmm3`, where `k2` may be missing: a bit that is 0 in `k2` becomes 0. -/
  | cmp (op : Cmp) (d : KReg) (k : Option KReg) (a b : VReg)
  /-- `KMOVQ k, r64`, `KMOVQ r64, k`, `KMOVW k, r32` and `KSHIFTRQ k1, k2, imm8`. -/
  | kq (d : KReg) (a : Reg) | qk (d : Reg) (a : KReg) | kw (d : KReg) (a : Reg) | kshr (d a : KReg) (n : Nat)
  /-- `VMOVD r32, xmm` and `VMOVQ r64, xmm`. -/
  | movd (d : Reg) (a : VReg) | movq (d : Reg) (a : VReg)
  /-- `PDEP r64a, r64b, r64c`: "takes the low bits from the first source operand (the second operand) and deposit them in the destination
  operand (the first operand) at the corresponding bit locations that are set in the second source operand (mask, third operand)". -/
  | pdep (d a k : Reg)
  deriving DecidableEq, Repr

/-- The `k` bytes at `a`. -/
def loadN (s : State) (k : Nat) (a : Addr) : Option (BitVec 512) :=
  if InRegions (s.rd ++ s.wr) a k then some ((s.mem.read a k).setWidth 512) else none
def storeN (s : State) (k : Nat) (a : Addr) (v : BitVec 512) : Option State :=
  if InRegions s.wr a k then some { s with mem := s.mem.write a k (v.setWidth (8 * k)) } else none

/-- The bytes from `a` on whose bit of `k` is 1 may be read. -/
def Masked (s : State) (k : BitVec 64) (a : Addr) : Prop := ∀ i < 64, k.getLsbD i = true → InRegions (s.rd ++ s.wr) (a + BitVec.ofNat 64 i) 1
instance {s k a} : Decidable (Masked s k a) := by unfold Masked; infer_instance

def zexec : Zi → State → Option State
  | .reg f d a b k, s => some (setZmm s d (f.op (zmm s d) (zmm s a) (zmm s b) (s.kreg k)))
  | .bcast d a, s => some (setZmm s d (all 32 ((s.gpr a).setWidth 32)))
  | .bcastm k d m, s => (loadN s k (m.at s)).map fun v => setZmm s d (all (8 * k) (v.setWidth (8 * k)))
  | .load k d m, s => (loadN s k (m.at s)).map (setZmm s d)
  | .store k m a, s => storeN s k (s.ea m) (zmm s a)
  | .loadk d k m, s =>
    if Masked s (s.kreg k) (s.ea m) then
      some (setZmm s d (els 8 (fun i => if (s.kreg k).getLsbD i then s.mem (s.ea m + BitVec.ofNat 64 i) else 0) 64))
    else none
  | .expand d k m, s =>
    if ∀ i < ones (s.kreg k) 64, InRegions (s.rd ++ s.wr) (s.ea m + BitVec.ofNat 64 i) 1 then
      some (setZmm s d (els 8 (fun i => if (s.kreg k).getLsbD i then s.mem (s.ea m + BitVec.ofNat 64 (ones (s.kreg k) i)) else 0) 64))
    else none
  | .permbm d i m, s => (loadN s 32 (s.ea m)).map fun v => setZmm s d (perm 8 32 (zmm s i) v)
  | .cmp op d k a b, s => some (s.setK d (cmpb op (match k with | none => BitVec.allOnes 64 | some k => s.kreg k) (zmm s a) (zmm s b)))
  | .kq d a, s => some (s.setK d (s.gpr a))
  | .qk d a, s => some (s.setReg d (s.kreg a))
  | .kw d a, s => some (s.setK d (((s.gpr a).setWidth 16).setWidth 64))
  | .kshr d a n, s => some (s.setK d (s.kreg a >>> n))
  | .movd d a, s => some (s.setReg d ((el 32 (zmm s a) 0).setWidth 64))
  | .movq d a, s => some (s.setReg d (el 64 (zmm s a) 0))
  | .pdep d a k, s => some (s.setReg d (pdep (s.gpr a) (s.gpr k)))
end Minlz.AMD64
