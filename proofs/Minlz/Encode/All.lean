import Minlz.Encode.Fast.Whole
import Minlz.Encode.Mid.Whole
import Minlz.Encode.Better.Whole
/-! The encoders of plain blocks, with the sizes of the sources that they take and of their tables. -/
namespace Minlz.Encode
open Minlz.Asm

/-- An encoder: its name in Go, its listing with the listing's labels and first label, how long a source must be and may be, and its table, of `N`
entries of `w` bytes. -/
structure Fn where
  name : String
  Lab : Type
  labels : List Lab
  word : Lab → String
  code : Arch → Lab → List (Ln Lab)
  entry : Lab
  (lo hi w N : Nat)
def fastFn (name : String) (p : Fast.Par) (v : Fast.V) (N : Nat) : Fn := ⟨name, Fast.Lab, Fast.Lab.all, reprStr, Fast.code p v, .entry, 33, v.top, v.w, N⟩
def midFn (name : String) (p : Mid.Par) (v : Mid.V) (N : Nat) : Fn := ⟨name, Mid.Lab, Mid.Lab.all, reprStr, Mid.code p v, .entry, 17, v.top, v.w, N⟩
/-- This level has two tables, one behind the other. -/
def betterFn (name : String) (p : Better.Par) (v : Better.V) (N0 N1 : Nat) : Fn := ⟨name, Better.Lab, Better.Lab.all, reprStr, Better.code p v, .entry, 17, v.top, v.w, N0 + N1⟩

/-- All encoders of plain blocks. check/check.py compares the listing of each with the function that has its name. -/
def encoders : List Fn := [
  fastFn "encodeFastBlockAsm64K" Fast.FastBlockAsm64K .s 4096,
  fastFn "encodeFastBlockAsm16K" Fast.FastBlockAsm16K .s 2048,
  fastFn "encodeFastBlockAsm4K" Fast.FastBlockAsm4K .s 1024,
  fastFn "encodeFastBlockAsm1K" Fast.FastBlockAsm1K .s 512,
  fastFn "encodeFastBlockAsm2MB" Fast.FastBlockAsm2MB .l 8192,
  fastFn "encodeFastBlockAsm512K" Fast.FastBlockAsm512K .l 8192,
  fastFn "encodeFastBlockAsm" Fast.FastBlockAsm .x 16384,
  midFn "encodeBlockAsm64K" Mid.BlockAsm64K .s 8192,
  midFn "encodeBlockAsm16K" Mid.BlockAsm16K .s 4096,
  midFn "encodeBlockAsm4K" Mid.BlockAsm4K .s 1024,
  midFn "encodeBlockAsm1K" Mid.BlockAsm1K .s 512,
  midFn "encodeBlockAsm2MB" Mid.BlockAsm2MB .l 32768,
  midFn "encodeBlockAsm512K" Mid.BlockAsm512K .l 16384,
  midFn "encodeBlockAsm" Mid.BlockAsm .x 32768,
  betterFn "encodeBetterBlockAsm64K" Better.BetterBlockAsm64K .s 32768 4096,
  betterFn "encodeBetterBlockAsm16K" Better.BetterBlockAsm16K .s 16384 2048,
  betterFn "encodeBetterBlockAsm4K" Better.BetterBlockAsm4K .s 4096 1024,
  betterFn "encodeBetterBlockAsm1K" Better.BetterBlockAsm1K .s 2048 256,
  betterFn "encodeBetterBlockAsm512K" Better.BetterBlockAsm512K .m 65536 8192,
  betterFn "encodeBetterBlockAsm2MB" Better.BetterBlockAsm2MB .l 131072 16384,
  betterFn "encodeBetterBlockAsm" Better.BetterBlockAsm .x 131072 16384]

/-- On both architectures an encoder is right for the sources and the table that it takes: it stops, does nothing that is not allowed, and gives
back 0 or the length of a block of the source. -/
def Fn.Right (f : Fn) : Prop :=
  ∀ (a : Arch) {W : World} {src : Asm.Bytes}, Env W src f.w f.N → f.lo ≤ blen W src → src.length ≤ f.hi → ∀ s : St,
    (∀ i, i < src.length → s.m (W.slo + i) = at' src i) → (∀ i, i < f.N → le s.m (W.tlo + f.w * i) f.w < max W.s0 1) → Run (f.code a) W (Fin W src) (f.code a f.entry) s
theorem fast_ok {n p v N} (h : W64 ≤ N * 2 ^ p.h0) : (fastFn n p v N).Right := fun a _ _ E h1 h2 => Fast.run _ _ a E h h1 h2
theorem mid_ok {n p v N} (h : W64 ≤ N * 2 ^ p.h0) : (midFn n p v N).Right := fun a _ _ E _ h2 => Mid.run _ _ a E h h2
theorem better_ok {n p v N0 N1} (T : Better.Tabs p v N0 N1) : (betterFn n p v N0 N1).Right := fun a _ _ E _ h2 => Better.run _ _ a E T h2
/-- A property of each of the encoders. -/
macro "every" t:tactic : tactic => `(tactic| (simp only [encoders, List.forall_mem_cons]; refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, fun _ h => absurd h (List.not_mem_nil)⟩ <;> $t))
theorem encoders_ok : ∀ f ∈ encoders, f.Right := by
  every first
    | exact fast_ok (by decide)
    | exact mid_ok (by decide)
    | exact better_ok ⟨by decide, by decide, rfl⟩
end Minlz.Encode
