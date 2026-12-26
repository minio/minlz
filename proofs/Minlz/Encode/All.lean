import Minlz.Encode.Fn
import Minlz.Encode.Fast.Whole
import Minlz.Encode.Mid.Whole
import Minlz.Encode.Better.Whole
import Minlz.Encode.MidBook.Whole
import Minlz.Encode.BetterBook.Whole
/-! The encoders of plain blocks, with the sizes of the sources that they take and of their tables. -/
namespace Minlz.Encode
open Minlz.Asm

def fastFn (name : String) (p : Fast.Par) (v : Fast.V) (N : Nat) : Fn := ⟨name, Fast.Lab, Fast.Lab.all, reprStr, Fast.code p v, .entry, 33, v.top, v.w, N, 0, v.top, []⟩
def midFn (name : String) (p : Mid.Par) (v : Mid.V) (N : Nat) : Fn := ⟨name, Mid.Lab, Mid.Lab.all, reprStr, Mid.code p v, .entry, 17, v.top, v.w, N, 0, v.top, []⟩
/-- This level has two tables, one behind the other. -/
def betterFn (name : String) (p : Better.Par) (v : Better.V) (N0 N1 : Nat) : Fn := ⟨name, Better.Lab, Better.Lab.all, reprStr, Better.code p v, .entry, 17, v.top, v.w, N0 + N1, 0, v.top, []⟩
def midBookFn (name : String) (p : MidBook.Par) (v : MidBook.V) (N : Nat) : Fn := ⟨name, MidBook.Lab, MidBook.Lab.all, reprStr, MidBook.code p v, .entry, 17, v.top, v.w, N, 0, v.top, [N]⟩
def betterBookFn (name : String) (p : BetterBook.Par) (v : BetterBook.V) (N0 N1 : Nat) : Fn :=
  ⟨name, BetterBook.Lab, BetterBook.Lab.all, reprStr, BetterBook.code p v, .entry, 17, v.top, v.w, N0 + N1, 0, v.top, [N0, N1]⟩

/-- avo gives those that are only for blocks with a dictionary other registers. The proofs have the names of the others, and these are the machine's. -/
def regs : Arch → Ren
  | .amd64 => ⟨fun | .bx => .si | .cx => .dx | .dx => .bx | .si => .cx | r => r, fun | .bx => .dx | .cx => .si | .dx => .cx | .si => .bx | r => r, by ren_ok⟩
  | .arm64 => ⟨fun | .bx => .si | .cx => .dx | .dx => .bx | .si => .cx | .g 0 => .g 1 | .g 1 => .g 0 | r => r,
      fun | .bx => .dx | .cx => .si | .dx => .cx | .si => .bx | .g 0 => .g 1 | .g 1 => .g 0 | r => r, by ren_ok⟩
def betterRegs : Arch → Ren
  | .amd64 => regs .amd64
  | .arm64 => ⟨fun | .bx => .si | .cx => .dx | .dx => .bx | .si => .cx | .f4 => .g 1 | .g 0 => .f4 | .g 1 => .g 0 | r => r,
      fun | .bx => .dx | .cx => .si | .dx => .cx | .si => .bx | .f4 => .g 0 | .g 0 => .g 1 | .g 1 => .f4 | r => r, by ren_ok⟩
/-- The registers and slots of those with a phrase book. -/
def bookA : Arch → Ren
  | .amd64 => ⟨fun | .bx => .si | .cx => .dx | .dx => .bx | .si => .cx | .g 0 => .g 8 | .g 1 => .g 0 | .g 2 => .g 1 | .g 3 => .g 2 | .g 4 => .g 3 | .g 5 => .g 4 | .g 6 => .g 5 | .g 7 => .g 6 | .g 8 => .g 7 | r => r,
      fun | .bx => .dx | .cx => .si | .dx => .cx | .si => .bx | .g 0 => .g 1 | .g 1 => .g 2 | .g 2 => .g 3 | .g 3 => .g 4 | .g 4 => .g 5 | .g 5 => .g 6 | .g 6 => .g 7 | .g 7 => .g 8 | .g 8 => .g 0 | r => r, by ren_ok⟩
  | .arm64 => ⟨fun | .bx => .si | .cx => .dx | .dx => .bx | .si => .cx | .bp => .f1 | .f0 => .g 3 | .f1 => .bp | .f4 => .g 8 | .g 1 => .g 7 | .g 2 => .g 6 | .g 3 => .g 5 | .g 4 => .f4 | .g 5 => .g 1 | .g 6 => .g 2 | .g 7 => .f0 | .g 8 => .g 4 | r => r,
      fun | .bx => .dx | .cx => .si | .dx => .cx | .si => .bx | .bp => .f1 | .f0 => .g 7 | .f1 => .bp | .f4 => .g 4 | .g 1 => .g 5 | .g 2 => .g 6 | .g 3 => .f0 | .g 4 => .g 8 | .g 5 => .g 3 | .g 6 => .g 2 | .g 7 => .g 1 | .g 8 => .f4 | r => r, by ren_ok⟩
def bookB : Arch → Ren
  | .amd64 => ⟨fun | .bx => .si | .cx => .dx | .dx => .bx | .si => .cx | .r10 => .r11 | .r11 => .r10 | r => r,
      fun | .bx => .dx | .cx => .si | .dx => .cx | .si => .bx | .r10 => .r11 | .r11 => .r10 | r => r, by ren_ok⟩
  | .arm64 => ⟨fun | .bx => .si | .cx => .dx | .dx => .bx | .si => .cx | .r10 => .r11 | .r11 => .r10 | .bp => .f1 | .f0 => .g 3 | .f1 => .bp | .f3 => .f0 | .f4 => .g 9 | .g 0 => .g 8 | .g 1 => .g 7 | .g 2 => .g 6 | .g 3 => .g 5 | .g 4 => .f4 | .g 5 => .g 1 | .g 6 => .g 2 | .g 7 => .f3 | .g 8 => .g 4 | .g 9 => .g 0 | r => r,
      fun | .bx => .dx | .cx => .si | .dx => .cx | .si => .bx | .r10 => .r11 | .r11 => .r10 | .bp => .f1 | .f0 => .f3 | .f1 => .bp | .f3 => .g 7 | .f4 => .g 4 | .g 0 => .g 9 | .g 1 => .g 5 | .g 2 => .g 6 | .g 3 => .f0 | .g 4 => .g 8 | .g 5 => .g 3 | .g 6 => .g 2 | .g 7 => .g 1 | .g 8 => .g 0 | .g 9 => .f4 | r => r, by ren_ok⟩
def betterBookA : Arch → Ren
  | .amd64 => ⟨fun | .bx => .si | .cx => .dx | .dx => .bx | .si => .cx | .di => .r9 | .r9 => .r10 | .r10 => .r11 | .r11 => .di | .g 0 => .g 10 | .g 1 => .g 0 | .g 2 => .g 1 | .g 3 => .g 2 | .g 4 => .g 3 | .g 5 => .g 4 | .g 6 => .g 5 | .g 7 => .g 6 | .g 8 => .g 7 | .g 9 => .g 8 | .g 10 => .g 9 | r => r,
      fun | .bx => .dx | .cx => .si | .dx => .cx | .si => .bx | .di => .r11 | .r9 => .di | .r10 => .r9 | .r11 => .r10 | .g 0 => .g 1 | .g 1 => .g 2 | .g 2 => .g 3 | .g 3 => .g 4 | .g 4 => .g 5 | .g 5 => .g 6 | .g 6 => .g 7 | .g 7 => .g 8 | .g 8 => .g 9 | .g 9 => .g 10 | .g 10 => .g 0 | r => r, by ren_ok⟩
  | .arm64 => ⟨fun | .bx => .si | .cx => .dx | .dx => .bx | .si => .cx | .di => .r9 | .r9 => .r10 | .r10 => .r11 | .r11 => .di | .bp => .f1 | .f0 => .g 4 | .f1 => .f4 | .f4 => .g 1 | .g 0 => .g 10 | .g 1 => .bp | .g 3 => .g 12 | .g 4 => .f0 | .g 5 => .g 0 | .g 6 => .g 3 | .g 7 => .g 8 | .g 8 => .g 7 | .g 9 => .g 6 | .g 10 => .g 5 | .g 12 => .g 9 | r => r,
      fun | .bx => .dx | .cx => .si | .dx => .cx | .si => .bx | .di => .r11 | .r9 => .di | .r10 => .r9 | .r11 => .r10 | .bp => .g 1 | .f0 => .g 4 | .f1 => .bp | .f4 => .f1 | .g 0 => .g 5 | .g 1 => .f4 | .g 3 => .g 6 | .g 4 => .f0 | .g 5 => .g 10 | .g 6 => .g 9 | .g 7 => .g 8 | .g 8 => .g 7 | .g 9 => .g 12 | .g 10 => .g 0 | .g 12 => .g 3 | r => r, by ren_ok⟩
def betterBookA64 : Arch → Ren
  | .amd64 => betterBookA .amd64
  | .arm64 => ⟨fun | .bx => .si | .cx => .dx | .dx => .bx | .si => .cx | .di => .r9 | .r9 => .r10 | .r10 => .r11 | .r11 => .di | .bp => .g 2 | .f0 => .f1 | .f1 => .f0 | .g 0 => .g 10 | .g 1 => .bp | .g 2 => .g 3 | .g 3 => .g 12 | .g 4 => .g 1 | .g 5 => .g 0 | .g 6 => .g 4 | .g 7 => .g 8 | .g 8 => .g 7 | .g 9 => .g 6 | .g 10 => .g 5 | .g 12 => .g 9 | r => r,
      fun | .bx => .dx | .cx => .si | .dx => .cx | .si => .bx | .di => .r11 | .r9 => .di | .r10 => .r9 | .r11 => .r10 | .bp => .g 1 | .f0 => .f1 | .f1 => .f0 | .g 0 => .g 5 | .g 1 => .g 4 | .g 2 => .bp | .g 3 => .g 2 | .g 4 => .g 6 | .g 5 => .g 10 | .g 6 => .g 9 | .g 7 => .g 8 | .g 8 => .g 7 | .g 9 => .g 12 | .g 10 => .g 0 | .g 12 => .g 3 | r => r, by ren_ok⟩
def betterBookB : Arch → Ren
  | .amd64 => ⟨fun | .bx => .si | .cx => .dx | .dx => .bx | .si => .cx | r => r,
      fun | .bx => .dx | .cx => .si | .dx => .cx | .si => .bx | r => r, by ren_ok⟩
  | .arm64 => ⟨fun | .bx => .si | .cx => .dx | .dx => .bx | .si => .cx | .bp => .f1 | .f0 => .bp | .f1 => .f4 | .f4 => .g 1 | .g 0 => .g 4 | .g 1 => .g 14 | .g 3 => .g 12 | .g 4 => .f0 | .g 5 => .g 0 | .g 6 => .g 3 | .g 7 => .g 8 | .g 8 => .g 7 | .g 9 => .g 6 | .g 10 => .g 5 | .g 12 => .g 9 | .g 14 => .g 10 | r => r,
      fun | .bx => .dx | .cx => .si | .dx => .cx | .si => .bx | .bp => .f0 | .f0 => .g 4 | .f1 => .bp | .f4 => .f1 | .g 0 => .g 5 | .g 1 => .f4 | .g 3 => .g 6 | .g 4 => .g 0 | .g 5 => .g 10 | .g 6 => .g 9 | .g 7 => .g 8 | .g 8 => .g 7 | .g 9 => .g 12 | .g 10 => .g 14 | .g 12 => .g 3 | .g 14 => .g 1 | r => r, by ren_ok⟩
def fastOnly (name : String) (p : Fast.Par) (N : Nat) : Fn := (fastFn name p .b N).only regs 19 Fast.V.b.dict Fast.V.b.most
def midOnly (name : String) (p : Mid.Par) (N : Nat) : Fn := (midFn name p .b N).only regs 17 Mid.V.b.dict Mid.V.b.most
def betterOnly (name : String) (p : Better.Par) (N0 N1 : Nat) : Fn := (betterFn name p .b N0 N1).only betterRegs 17 Better.V.b.dict Better.V.b.most
def midBook (name : String) (p : MidBook.Par) (v : MidBook.V) (N : Nat) : Fn := (midBookFn name p v N).only (match v with | .b => bookB | _ => bookA) 17 v.dict v.most
def betterBook (name : String) (p : BetterBook.Par) (v : BetterBook.V) (N0 N1 : Nat) : Fn :=
  (betterBookFn name p v N0 N1).only (match v with | .b => betterBookB | .s => betterBookA64 | _ => betterBookA) 17 v.dict v.most

/-- All encoders of plain blocks. check/check.py compares the listing of each with the function that has its name. -/
def encoders : List Fn := [
  fastFn "encodeFastBlockAsm1K" Fast.FastBlockAsm1K .s 512,
  fastFn "encodeFastBlockAsm4K" Fast.FastBlockAsm4K .s 1024,
  fastFn "encodeFastBlockAsm16K" Fast.FastBlockAsm16K .s 2048,
  fastFn "encodeFastBlockAsm64K" Fast.FastBlockAsm64K .s 4096,
  fastFn "encodeFastBlockAsm512K" Fast.FastBlockAsm512K .l 8192,
  fastFn "encodeFastBlockAsm2MB" Fast.FastBlockAsm2MB .l 8192,
  fastFn "encodeFastBlockAsm" Fast.FastBlockAsm .x 16384,
  midFn "encodeBlockAsm1K" Mid.BlockAsm1K .s 512,
  midFn "encodeBlockAsm4K" Mid.BlockAsm4K .s 1024,
  midFn "encodeBlockAsm16K" Mid.BlockAsm16K .s 4096,
  midFn "encodeBlockAsm64K" Mid.BlockAsm64K .s 8192,
  midFn "encodeBlockAsm512K" Mid.BlockAsm512K .l 16384,
  midFn "encodeBlockAsm2MB" Mid.BlockAsm2MB .l 32768,
  midFn "encodeBlockAsm" Mid.BlockAsm .x 32768,
  betterFn "encodeBetterBlockAsm1K" Better.BetterBlockAsm1K .s 2048 256,
  betterFn "encodeBetterBlockAsm4K" Better.BetterBlockAsm4K .s 4096 1024,
  betterFn "encodeBetterBlockAsm16K" Better.BetterBlockAsm16K .s 16384 2048,
  betterFn "encodeBetterBlockAsm64K" Better.BetterBlockAsm64K .s 32768 4096,
  betterFn "encodeBetterBlockAsm512K" Better.BetterBlockAsm512K .m 65536 8192,
  betterFn "encodeBetterBlockAsm2MB" Better.BetterBlockAsm2MB .l 131072 16384,
  betterFn "encodeBetterBlockAsm" Better.BetterBlockAsm .x 131072 16384]
/-- Those that are only for blocks with a dictionary. -/
def dictOnly : List Fn := [
  fastOnly "encodeFastBlockDictBAsm1K" Fast.FastBlockDictBAsm1K 512,
  fastOnly "encodeFastBlockDictBAsm4K" Fast.FastBlockDictBAsm4K 1024,
  fastOnly "encodeFastBlockDictBAsm16K" Fast.FastBlockDictBAsm16K 2048,
  fastOnly "encodeFastBlockDictBAsm64K" Fast.FastBlockDictBAsm64K 4096,
  midOnly "encodeBlockDictBAsm1K" Mid.BlockDictBAsm1K 512,
  midOnly "encodeBlockDictBAsm4K" Mid.BlockDictBAsm4K 1024,
  midOnly "encodeBlockDictBAsm16K" Mid.BlockDictBAsm16K 4096,
  midOnly "encodeBlockDictBAsm64K" Mid.BlockDictBAsm64K 8192,
  betterOnly "encodeBetterBlockDictBAsm1K" Better.BetterBlockDictBAsm1K 2048 256,
  betterOnly "encodeBetterBlockDictBAsm4K" Better.BetterBlockDictBAsm4K 4096 1024,
  betterOnly "encodeBetterBlockDictBAsm16K" Better.BetterBlockDictBAsm16K 16384 2048,
  betterOnly "encodeBetterBlockDictBAsm64K" Better.BetterBlockDictBAsm64K 32768 4096]

/-- Those with a phrase book. -/
def bookOnes : List Fn := [
  midBook "encodeBlockDictA5Asm64K" MidBook.BlockDictA5Asm64K .s 8192,
  midBook "encodeBlockDictA5Asm512K" MidBook.BlockDictA5Asm512K .l 16384,
  midBook "encodeBlockDictA5Asm2MB" MidBook.BlockDictA5Asm2MB .l 32768,
  midBook "encodeBlockDictA5Asm" MidBook.BlockDictA5Asm .x 32768,
  midBook "encodeBlockDictB5Asm1K" MidBook.BlockDictB5Asm1K .b 512,
  midBook "encodeBlockDictB5Asm4K" MidBook.BlockDictB5Asm4K .b 1024,
  midBook "encodeBlockDictB5Asm16K" MidBook.BlockDictB5Asm16K .b 4096,
  midBook "encodeBlockDictB5Asm64K" MidBook.BlockDictB5Asm64K .b 8192,
  betterBook "encodeBetterBlockDictA5Asm64K" BetterBook.BetterBlockDictA5Asm64K .s 32768 4096,
  betterBook "encodeBetterBlockDictA5Asm512K" BetterBook.BetterBlockDictA5Asm512K .m 65536 8192,
  betterBook "encodeBetterBlockDictA5Asm2MB" BetterBook.BetterBlockDictA5Asm2MB .l 131072 16384,
  betterBook "encodeBetterBlockDictA5Asm" BetterBook.BetterBlockDictA5Asm .x 131072 16384,
  betterBook "encodeBetterBlockDictB5Asm1K" BetterBook.BetterBlockDictB5Asm1K .b 2048 256,
  betterBook "encodeBetterBlockDictB5Asm4K" BetterBook.BetterBlockDictB5Asm4K .b 4096 1024,
  betterBook "encodeBetterBlockDictB5Asm16K" BetterBook.BetterBlockDictB5Asm16K .b 16384 2048,
  betterBook "encodeBetterBlockDictB5Asm64K" BetterBook.BetterBlockDictB5Asm64K .b 32768 4096]

theorem fast_ok {n p v N} (h : W64 ≤ N * 2 ^ p.h0) (hv : v.dict = 0 ∧ v.most = v.top) : (fastFn n p v N).Right := fun a W _ _ E h1 h2 h3 d s x y z =>
  ends (Fast.run (W := { W with bks := [none] }) _ _ a (E.bks _) h (Nat.le_trans (show 19 ≤ 33 by decide) h1) (.of h2 (hv.2 ▸ h3) (hv.1 ▸ d)) s x y z (hv.1 ▸ d))
theorem mid_ok {n p v N} (h : W64 ≤ N * 2 ^ p.h0) (hv : v.dict = 0 ∧ v.most = v.top) : (midFn n p v N).Right := fun a W _ _ E _ h2 h3 d s x y z =>
  ends (Mid.run (W := { W with bks := [none] }) _ _ a (E.bks _) h (.of h2 (hv.2 ▸ h3) (hv.1 ▸ d)) s x y z (hv.1 ▸ d))
theorem better_ok {n p v N0 N1} (T : Better.Tabs p v N0 N1) (hv : v.dict = 0 ∧ v.most = v.top) : (betterFn n p v N0 N1).Right := fun a W _ _ E _ h2 h3 d s x y z =>
  ends (Better.run (W := { W with bks := [none] }) _ _ a (E.bks _) T (.of h2 (hv.2 ▸ h3) (hv.1 ▸ d)) s x y z (hv.1 ▸ d))
theorem fastOnly_ok {n p N} (h : W64 ≤ N * 2 ^ p.h0) : (fastOnly n p N).Right := fun a W _ _ E h1 h2 h3 d s x y z =>
  Fn.moved regs _ _ _ s (ends (Fast.run (W := { W with bks := [none] }) _ _ a (E.bks _) h h1 (.of (v := .b) h2 h3 d) _ x y z d))
theorem midOnly_ok {n p N} (h : W64 ≤ N * 2 ^ p.h0) : (midOnly n p N).Right := fun a W _ _ E _ h2 h3 d s x y z =>
  Fn.moved regs _ _ _ s (ends (Mid.run (W := { W with bks := [none] }) _ _ a (E.bks _) h (.of (v := .b) h2 h3 d) _ x y z d))
theorem betterOnly_ok {n p N0 N1} (T : Better.Tabs p .b N0 N1) : (betterOnly n p N0 N1).Right := fun a W _ _ E _ h2 h3 d s x y z =>
  Fn.moved betterRegs _ _ _ s (ends (Better.run (W := { W with bks := [none] }) _ _ a (E.bks _) T (.of (v := .b) h2 h3 d) _ x y z d))
theorem midBook_ok {n p v N} (h : W64 ≤ N * 2 ^ p.h0) (hp : p.Flag v) : (midBook n p v N).Right := fun a W src K E _ h2 h3 ⟨l1, _, pt, bk, e1, e2⟩ s x y z =>
  Fn.moved _ _ _ _ s (booked (by exact List.cons_ne_nil _ _) (MidBook.run p v a (K := K) (E.bks _) h
    (by cases v <;> first | exact ⟨h2, h3, (l1 (by exact Nat.succ_pos _)).log.1⟩ | exact h2) hp rfl
    (.at (W := W) (by cases v <;> exact ⟨bk, pt 0 (by exact Nat.succ_pos _)⟩) false) _ x y z (by cases v <;> first | exact ⟨l1 (by exact Nat.succ_pos _), e1, e2⟩ | exact ⟨e1, e2⟩)))
theorem betterBook_ok {n p v N0 N1} (T : BetterBook.Tabs p v N0 N1) (hp : p.Flag) : (betterBook n p v N0 N1).Right := fun a W src K E _ h2 h3 ⟨l1, l2, pt, bk, e1, e2⟩ s x y z =>
  Fn.moved _ _ _ _ s (booked (by exact List.cons_ne_nil _ _) (BetterBook.run p v a (K := K) (E.bks _) T
    (by cases v <;> first | exact ⟨h2, h3, (l1 (by exact Nat.succ_pos _)).log.1⟩ | exact h2) hp rfl
    (.at (W := W) (by cases v <;> exact ⟨bk, pt 0 (by exact Nat.succ_pos _), pt 1 (by exact Nat.lt_succ_self 1)⟩) false) _ x y z (by cases v <;> first | exact ⟨l1 (by exact Nat.succ_pos _), l2 (by exact Nat.lt_succ_self 1), e1, e2⟩ | exact ⟨e1, e2⟩)))
/-- A property of each of the encoders. -/
macro "every" t:tactic : tactic => `(tactic|
  (simp only [encoders, dictOnly, bookOnes, List.forall_mem_cons]
   first
   | refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, fun _ h => absurd h (List.not_mem_nil)⟩ <;> $t
   | refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, fun _ h => absurd h (List.not_mem_nil)⟩ <;> $t
   | refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, fun _ h => absurd h (List.not_mem_nil)⟩ <;> $t))
/-- What an encoder's frame is, by computing it. -/
macro "fine" : tactic => `(tactic| (every exact ⟨by decide, by decide, by decide, by decide⟩))
theorem encoders_ok : ∀ f ∈ encoders, f.Right := by
  every first
    | exact fast_ok (by decide) ⟨rfl, rfl⟩
    | exact mid_ok (by decide) ⟨rfl, rfl⟩
    | exact better_ok ⟨by decide, by decide, rfl⟩ ⟨rfl, rfl⟩
theorem dictOnly_ok : ∀ f ∈ dictOnly, f.Right := by
  every first
    | exact fastOnly_ok (by decide)
    | exact midOnly_ok (by decide)
    | exact betterOnly_ok ⟨by decide, by decide, rfl⟩
theorem bookOnes_ok : ∀ f ∈ bookOnes, f.Right := by
  every first
    | exact midBook_ok (by decide) rfl
    | exact betterBook_ok ⟨by decide, by decide, rfl⟩ rfl
end Minlz.Encode
