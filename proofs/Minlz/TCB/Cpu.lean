import Minlz.TCB.Run
import Minlz.Syntax
/-! A CPU as the theorems see it, so that each of them is stated and proved once and holds on both: `Minlz.AMD64.cpu` and
`Minlz.ARM64.cpu` are the two. -/
namespace Minlz
open Minlz.Asm
open VG (Mem Addr Region)

/-- What the theorems say of a CPU. -/
structure Cpu where
  arch : Arch
  State : Type
  mem : State → Mem
  /-- What code may read, and what it may read and write. -/
  (rd wr : State → List Region)
  sp : State → Addr
  /-- Where the linker has put a variable. -/
  syms : State → String → Addr
  /-- What Go needs a function to leave as it was. -/
  Kept : State → State → Prop
  /-- `Runs L code Q l v`: from the state `v`, the listing `code` runs from label `l` to its return, without a fault, and `Q` holds there.
  `L` says how the function uses the stack. -/
  Runs : {Lab : Type} → Lay → (Lab → List (Ln Lab)) → (State → Prop) → Lab → State → Prop
  /-- How far the arguments are above the stack pointer after the prologue that Go gives `decodeBlockAsm`, the encoders of plain blocks, and
  those of SIMD blocks. -/
  (dec enc senc : Nat)
  /-- How many slots of 8 bytes the encoders of plain blocks have, from the stack pointer up. -/
  slots : Nat
  /-- Where the slots of the encoders of SIMD blocks begin, and how many those of the fastest level have. The others have 11. -/
  (base few : Nat)
end Minlz
