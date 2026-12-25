import Minlz.Encode.Fast.Whole
import Minlz.Encode.Mid.Whole
import Minlz.Encode.Better.Whole
/-! The encoders of plain blocks, with the sizes of the sources that they take and of their tables. -/
namespace Minlz.Encode
open Minlz.Asm

/-- An encoder: its name in Go, its listing with the listing's labels and first label, how long a source must be and may be with the content of a dictionary before it, and
its table, of `N` entries of `w` bytes. Those that are only for blocks with a dictionary also take a number of tables from it, `dict`, and their source can have at most `most`
bytes without the content. -/
structure Fn where
  name : String
  Lab : Type
  labels : List Lab
  word : Lab → String
  code : Arch → Lab → List (Ln Lab)
  entry : Lab
  (lo hi w N : Nat)
  (dict most : Nat)
def fastFn (name : String) (p : Fast.Par) (v : Fast.V) (N : Nat) : Fn := ⟨name, Fast.Lab, Fast.Lab.all, reprStr, Fast.code p v, .entry, 33, v.top, v.w, N, 0, v.top⟩
def midFn (name : String) (p : Mid.Par) (v : Mid.V) (N : Nat) : Fn := ⟨name, Mid.Lab, Mid.Lab.all, reprStr, Mid.code p v, .entry, 17, v.top, v.w, N, 0, v.top⟩
/-- This level has two tables, one behind the other. -/
def betterFn (name : String) (p : Better.Par) (v : Better.V) (N0 N1 : Nat) : Fn := ⟨name, Better.Lab, Better.Lab.all, reprStr, Better.code p v, .entry, 17, v.top, v.w, N0 + N1, 0, v.top⟩

/-- avo gives those that are only for blocks with a dictionary other registers. The proofs have the names of the others, and these are the machine's. -/
def regs : Arch → Ren
  | .amd64 => ⟨fun | .bx => .si | .si => .cx | .cx => .dx | .dx => .bx | r => r, fun | .si => .bx | .cx => .si | .dx => .cx | .bx => .dx | r => r, by ren_ok⟩
  | .arm64 => ⟨fun | .bx => .si | .si => .cx | .cx => .dx | .dx => .bx | .g 0 => .g 1 | .g 1 => .g 0 | r => r,
      fun | .si => .bx | .cx => .si | .dx => .cx | .bx => .dx | .g 1 => .g 0 | .g 0 => .g 1 | r => r, by ren_ok⟩
def betterRegs : Arch → Ren
  | .amd64 => regs .amd64
  | .arm64 => ⟨fun | .bx => .si | .si => .cx | .cx => .dx | .dx => .bx | .g 0 => .f4 | .f4 => .g 1 | .g 1 => .g 0 | r => r,
      fun | .si => .bx | .cx => .si | .dx => .cx | .bx => .dx | .f4 => .g 0 | .g 1 => .f4 | .g 0 => .g 1 | r => r, by ren_ok⟩
/-- Such an encoder, from one of the others with its listing by those names. -/
def Fn.only (f : Fn) (ρ : Arch → Ren) (lo dict most : Nat) : Fn := { f with code := fun a l => (f.code a l).map (.ren (ρ a).to id), lo, dict, most }
def fastOnly (name : String) (p : Fast.Par) (N : Nat) : Fn := (fastFn name p .b N).only regs 19 Fast.V.b.dict Fast.V.b.most
def midOnly (name : String) (p : Mid.Par) (N : Nat) : Fn := (midFn name p .b N).only regs 17 Mid.V.b.dict Mid.V.b.most
def betterOnly (name : String) (p : Better.Par) (N0 N1 : Nat) : Fn := (betterFn name p .b N0 N1).only betterRegs 17 Better.V.b.dict Better.V.b.most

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
/-- Those that are only for blocks with a dictionary. -/
def dictOnly : List Fn := [
  fastOnly "encodeFastBlockDictBAsm64K" Fast.FastBlockDictBAsm64K 4096,
  fastOnly "encodeFastBlockDictBAsm16K" Fast.FastBlockDictBAsm16K 2048,
  fastOnly "encodeFastBlockDictBAsm4K" Fast.FastBlockDictBAsm4K 1024,
  fastOnly "encodeFastBlockDictBAsm1K" Fast.FastBlockDictBAsm1K 512,
  midOnly "encodeBlockDictBAsm64K" Mid.BlockDictBAsm64K 8192,
  midOnly "encodeBlockDictBAsm16K" Mid.BlockDictBAsm16K 4096,
  midOnly "encodeBlockDictBAsm4K" Mid.BlockDictBAsm4K 1024,
  midOnly "encodeBlockDictBAsm1K" Mid.BlockDictBAsm1K 512,
  betterOnly "encodeBetterBlockDictBAsm64K" Better.BetterBlockDictBAsm64K 32768 4096,
  betterOnly "encodeBetterBlockDictBAsm16K" Better.BetterBlockDictBAsm16K 16384 2048,
  betterOnly "encodeBetterBlockDictBAsm4K" Better.BetterBlockDictBAsm4K 4096 1024,
  betterOnly "encodeBetterBlockDictBAsm1K" Better.BetterBlockDictBAsm1K 2048 256]

/-- On both architectures an encoder is right for the sources and the tables that it takes: it stops, does nothing that is not allowed, and gives
back 0 or the length of a block of the source. -/
def Fn.Right (f : Fn) : Prop :=
  ∀ (a : Arch) {W : World} {src : Asm.Bytes}, Env W src f.w f.N → f.lo ≤ blen W src → src.length ≤ f.hi → blen W src ≤ f.most → Tables W f.dict → ∀ s : St,
    (∀ i, i < src.length → s.m (W.slo + i) = at' src i) → (∀ i, i < f.N → le s.m (W.tlo + f.w * i) f.w < max W.s0 1) → (∀ x, W.ro x 4 → le s.m x 4 < max W.s0 1) →
    Run (f.code a) W (Fin W src) (f.code a f.entry) s
/-- By other names it does the same. -/
theorem Fn.moved {f : Fn} {a : Arch} {W : World} {src : Asm.Bytes} (ρ : Arch → Ren) (lo dict most : Nat) (s : St)
    (h : Run (f.code a) W (Fin W src) (f.code a f.entry) (s.ren (ρ a).to)) :
    Run ((f.only ρ lo dict most).code a) W (Fin W src) ((f.only ρ lo dict most).code a f.entry) s :=
  (Run.moved (ρ a) h s rfl).mono fun _ q => q
theorem fast_ok {n p v N} (h : W64 ≤ N * 2 ^ p.h0) (hv : v.dict = 0 ∧ v.most = v.top) : (fastFn n p v N).Right := fun a _ _ E h1 h2 h3 d s x y z =>
  Fast.run _ _ a E h (Nat.le_trans (show 19 ≤ 33 by decide) h1) (.of h2 (hv.2 ▸ h3) (hv.1 ▸ d)) s x y z (hv.1 ▸ d)
theorem mid_ok {n p v N} (h : W64 ≤ N * 2 ^ p.h0) (hv : v.dict = 0 ∧ v.most = v.top) : (midFn n p v N).Right := fun a _ _ E _ h2 h3 d s x y z =>
  Mid.run _ _ a E h (.of h2 (hv.2 ▸ h3) (hv.1 ▸ d)) s x y z (hv.1 ▸ d)
theorem better_ok {n p v N0 N1} (T : Better.Tabs p v N0 N1) (hv : v.dict = 0 ∧ v.most = v.top) : (betterFn n p v N0 N1).Right := fun a _ _ E _ h2 h3 d s x y z =>
  Better.run _ _ a E T (.of h2 (hv.2 ▸ h3) (hv.1 ▸ d)) s x y z (hv.1 ▸ d)
theorem fastOnly_ok {n p N} (h : W64 ≤ N * 2 ^ p.h0) : (fastOnly n p N).Right := fun a _ _ E h1 h2 h3 d s x y z =>
  Fn.moved regs _ _ _ s (Fast.run _ _ a E h h1 (.of (v := .b) h2 h3 d) _ x y z d)
theorem midOnly_ok {n p N} (h : W64 ≤ N * 2 ^ p.h0) : (midOnly n p N).Right := fun a _ _ E _ h2 h3 d s x y z =>
  Fn.moved regs _ _ _ s (Mid.run _ _ a E h (.of (v := .b) h2 h3 d) _ x y z d)
theorem betterOnly_ok {n p N0 N1} (T : Better.Tabs p .b N0 N1) : (betterOnly n p N0 N1).Right := fun a _ _ E _ h2 h3 d s x y z =>
  Fn.moved betterRegs _ _ _ s (Better.run _ _ a E T (.of (v := .b) h2 h3 d) _ x y z d)
/-- A property of each of the encoders. -/
macro "every" t:tactic : tactic => `(tactic|
  (simp only [encoders, dictOnly, List.forall_mem_cons]
   first
   | refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, fun _ h => absurd h (List.not_mem_nil)⟩ <;> $t
   | refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, fun _ h => absurd h (List.not_mem_nil)⟩ <;> $t))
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
end Minlz.Encode
