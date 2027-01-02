import Minlz.TCB.Cpu
import Minlz.ARM64.Vg
/-! Verified Garbage's arm64 machine as a `Cpu`: its `State`, `exec` and `eval`, unmodified. `vcode` gives the instructions of a listing, which check/check.py compares with the machine code. -/
namespace Minlz.ARM64
open Minlz.Asm
open VG.AArch64 hiding Cond

/-- What Go's code keeps in registers across an assembly function: the stack pointer, `g`, the frame pointer and the return address. -/
def Kept (v t : State) : Prop := t.sp = v.sp ∧ t.gpr .x28 = v.gpr .x28 ∧ t.gpr .x29 = v.gpr .x29 ∧ t.gpr .x30 = v.gpr .x30

def cpu : Cpu where
  arch := .arm64
  State := State
  mem := State.mem
  rd := State.rd
  wr := State.wr
  sp := State.sp
  syms := State.syms
  Kept := Kept
  Runs L code Q l v := VRun exec eval (vcode L code) Q (vcode L code l) v
  -- The decoder has no frame. The others have 64 and 112 bytes, of which the first 8 have the return address. The arguments begin 8 above a frame.
  dec := 8
  enc := 72
  senc := 120
  slots := 0
  base := 8
  few := 10
end Minlz.ARM64
