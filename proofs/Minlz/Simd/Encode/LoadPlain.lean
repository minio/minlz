import Minlz.Simd.Encode.Load
/-! The first block of an encoder of SIMD blocks: the fields of the struct go into registers. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams)
open Minlz.Encode (at' Lookup clz_log2)
set_option maxHeartbeats 8000000
variable {l : L} {v : V} {a : Arch} {W : World} {src : Bytes} {H : Nat → Byte} {w N B : Nat} {z : Streams}

/-- The instructions that load the fields. The encoders have seven forms of them, without jumps, so what is behind them, `c'`, does not matter. -/
theorem load_ok {code' : Lab → List (Ln Lab)} {Q : St → Prop} {c c' : List (Ln Lab)}
    (hc : c = (code .fast .w4 .amd64 .entry).take 32 ∨ c = (code .fast .w4 .arm64 .entry).take 28 ∨ c = (code .mid .w4 .arm64 .entry).take 28 ∨
      (∃ z, c = (code (.dmid z) .w4 .amd64 .entry).take 32) ∨ (∃ z, c = (code (.dmid z) .w4 .arm64 .entry).take 28) ∨ (∃ z, c = (code (.dbetter z) .w4 .amd64 .entry).take 32) ∨
      ∃ z, c = (code (.dbetter z) .w4 .arm64 .entry).take 28)
    (E : Env W src H w N) (s : St) (G : Given l v W src H w N s.m B z) (k : ∀ t, Core W src H w N B z t → t.m = s.m → t.bx = z.pos → Run code' W Q c' t) : Run code' W Q (c ++ c') s := by
  given_fields
  clear bk
  rcases hc with rfl | rfl | rfl | ⟨_, rfl⟩ | ⟨_, rfl⟩ | ⟨_, rfl⟩ | ⟨_, rfl⟩ <;>
  each_goal
    loaded
    en
    refine k _ (core _ rfl ?_ ?_ ?_ ?_ ?_ ?_ ?_ ?_ ?_ ?_ ?_ ?_ ?_) rfl rfl <;> gf
end Minlz.SimdEnc
