import Minlz.TCB.Values
import VerifiedGarbage.TCB.Mem
/-! How a listing runs on one of Verified Garbage's two machines, and how a function uses the stack. -/
namespace Minlz.Asm
open VG (Mem Addr Region)

/-- A line of code whose instructions are `J` and whose conditions are `C`. -/
inductive Vn (J C Lab : Type) | i (x : J) | jcc (c : C) (l : Lab) | jmp (l : Lab) | ret
/-- A finite run to `RET`, without a fault, to a state in `Q`. `step` and `cond` are the machine's: `none` is a fault. -/
inductive VRun {S J C Lab : Type} (step : J → S → Option S) (cond : C → S → Option Bool) (code : Lab → List (Vn J C Lab))
    (Q : S → Prop) : List (Vn J C Lab) → S → Prop
  | ret {s c} : Q s → VRun step cond code Q (.ret :: c) s
  | i {s s' x c} : step x s = some s' → VRun step cond code Q c s' → VRun step cond code Q (.i x :: c) s
  | jmp {s l c} : VRun step cond code Q (code l) s → VRun step cond code Q (.jmp l :: c) s
  | taken {s k l c} : cond k s = some true → VRun step cond code Q (code l) s → VRun step cond code Q (.jcc k l :: c) s
  | not {s k l c} : cond k s = some false → VRun step cond code Q c s → VRun step cond code Q (.jcc k l :: c) s

/-! ### The stack -/
/-- How a function uses the stack. -/
structure Lay where
  /-- The bytes that the arguments take, and the offset of the result from them. A function that has no result, but writes to an
  argument, has that as its result, and does not read it as an argument. -/
  (args ret : Nat)
  /-- How far the stack pointer is below the arguments. -/
  sp : Nat
  /-- The slots of 8 bytes that the code has, from `base` above the stack pointer up. -/
  slots : Nat
  base : Nat := 0
  /-- How many of the slots, from the first one up, are the arrays of the code. -/
  arr : Nat := 0
  /-- How many bytes of a vector register the code uses, and the names of its tables. It is 0 for code with AVX-512, whose vectors are apart. -/
  vec : Nat := 16
  /-- Whether the arguments are those of `Arg.p`, and not the others. -/
  ptrs : Bool := false
  /-- Whether `dstBase` to `tmp` are arguments then as well. -/
  both : Bool := false
  sym : Nat → Option String := fun _ => none
  /-- Whether amd64 code shifts by a register with SHRX, and not SHR. -/
  shx : Bool := false
  /-- Whether there are more results after the first one. -/
  res : Bool := false
  /-- Whether there is a result at all, or an argument that the function writes to. -/
  out : Bool := true
  /-- Arguments that the code uses as slots, after the others: how many, next to each other, and the offset of the first one. -/
  (ups upa : Nat := 0)
  /-- A buffer in the frame of arm64 code, as the number of a table, and how far it is above the stack pointer. -/
  buf : Option (Nat × Nat) := none
/-- The bytes below the arguments that the code uses. -/
@[reducible] def Lay.low (L : Lay) : Nat := if L.slots = 0 then 0 else L.sp - L.base
/-- The part of the frame that the code uses. -/
def Lay.frame (L : Lay) (sp : Addr) : List Region := if L.slots = 0 then [] else [⟨sp + BitVec.ofNat 64 L.base, 8 * L.slots⟩]

/-! ### Memory -/
/-- `n` bytes of memory from `a`. -/
def bytes (m : Mem) (a : Addr) (n : Nat) : List Byte := (List.range n).map fun i => m (a + BitVec.ofNat 64 i)
/-- The memory of the proof's machine. -/
def flat (mem : Mem) (n : Nat) : Byte := mem (BitVec.ofNat 64 n)
end Minlz.Asm
