import VerifiedGarbage.TCB.X86_64.Isa
/-! The instructions of Verified Garbage's x86-64 machine, and the one that we add to them. check/check.py compares the instructions of each function with the machine code. -/
namespace Minlz.AMD64
open VG.X86_64

/-- A line of code: an instruction, or one whose operand in memory has the address of the variable `n` where it has RAX here. -/
inductive Op | vg (i : Instr) | sym (i : Instr) (n : String)
/-- `sym` is what an operand relative to RIP is: "An effective address is formed by adding displacement to the 64-bit RIP of the next instruction" (SDM, Vol. 2, 2.2.1.6),
and the linker chooses the displacement that gives the variable. RAX itself is as before. -/
def oexec : Op → State → Option State
  | .vg i, s => exec i s
  | .sym i n, s => (exec i (s.setReg .rax (s.syms n))).map fun t => t.setReg .rax (s.gpr .rax)
end Minlz.AMD64
