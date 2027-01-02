import Minlz.TCB.Cpu
import Minlz.AMD64.Vg
/-! Verified Garbage's x86-64 machine as a `Cpu`. `vcode` gives the instructions of a listing, which check/check.py compares with the machine code. -/
namespace Minlz.AMD64
open Minlz.Asm
open VG.X86_64 hiding Src Cond

/-- Go code needs of the registers only the stack pointer back: the assembler adds the code that saves BP, and that is not in the listings. -/
def cpu : Cpu where
  arch := .amd64
  State := State
  mem := State.mem
  rd := State.rd
  wr := State.wr
  sp v := v.gpr .rsp
  syms := State.syms
  Kept v t := t.gpr .rsp = v.gpr .rsp
  Runs L code Q l v := VRun oexec eval (vcode L code) Q (vcode L code l) v
  -- Go saves BP above each frame, of 8, 40 and 88 bytes, and above that is the return address.
  dec := 24
  enc := 56
  senc := 104
  slots := 5
  base := 0
  few := 11
end Minlz.AMD64
