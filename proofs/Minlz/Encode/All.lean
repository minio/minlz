import Minlz.Encode.Fast.Whole
import Minlz.Encode.Mid.Whole
import Minlz.Encode.Better.Whole
/-! The encoders of plain blocks, with the sizes of the sources that they take and of their tables. -/
namespace Minlz.Encode
open Minlz.Asm

/-- On both architectures, `code` is right for sources of `lo` to `hi` bytes with a table of `N` entries of `w` bytes: it stops, does nothing
that is not allowed, and gives back 0 or the length of a block of the source. -/
def Right {Lab : Type} (code : Arch → Lab → List (Ln Lab)) (entry : Lab) (lo hi w N : Nat) : Prop :=
  ∀ (a : Arch) {W : World} {src : Decode.Bytes}, Env W src w N → lo ≤ src.length → src.length ≤ hi → ∀ s : St,
    (∀ i, i < src.length → s.m (W.slo + i) = at' src i) → (∀ i, W.tlo ≤ i → i < W.thi → s.m i = 0) → Run (code a) W (Fin W src) (code a entry) s

/-! ### The fastest level -/
theorem encodeFastBlockAsm64K_ok : Right (Fast.code Fast.FastBlockAsm64K .s) .entry 33 65536 2 4096 :=
  fun a _ _ E h1 h2 => Fast.run _ _ a E (by decide) h1 h2
theorem encodeFastBlockAsm16K_ok : Right (Fast.code Fast.FastBlockAsm16K .s) .entry 33 65536 2 2048 :=
  fun a _ _ E h1 h2 => Fast.run _ _ a E (by decide) h1 h2
theorem encodeFastBlockAsm4K_ok : Right (Fast.code Fast.FastBlockAsm4K .s) .entry 33 65536 2 1024 :=
  fun a _ _ E h1 h2 => Fast.run _ _ a E (by decide) h1 h2
theorem encodeFastBlockAsm1K_ok : Right (Fast.code Fast.FastBlockAsm1K .s) .entry 33 65536 2 512 :=
  fun a _ _ E h1 h2 => Fast.run _ _ a E (by decide) h1 h2
theorem encodeFastBlockAsm2MB_ok : Right (Fast.code Fast.FastBlockAsm2MB .l) .entry 33 2097152 4 8192 :=
  fun a _ _ E h1 h2 => Fast.run _ _ a E (by decide) h1 h2
theorem encodeFastBlockAsm512K_ok : Right (Fast.code Fast.FastBlockAsm512K .l) .entry 33 2097152 4 8192 :=
  fun a _ _ E h1 h2 => Fast.run _ _ a E (by decide) h1 h2
theorem encodeFastBlockAsm_ok : Right (Fast.code Fast.FastBlockAsm .x) .entry 33 8388608 4 16384 :=
  fun a _ _ E h1 h2 => Fast.run _ _ a E (by decide) h1 h2

/-! ### The middle level -/
theorem encodeBlockAsm64K_ok : Right (Mid.code Mid.BlockAsm64K .s) .entry 17 65536 2 8192 :=
  fun a _ _ E _ h2 => Mid.run _ _ a E (by decide) h2
theorem encodeBlockAsm16K_ok : Right (Mid.code Mid.BlockAsm16K .s) .entry 17 65536 2 4096 :=
  fun a _ _ E _ h2 => Mid.run _ _ a E (by decide) h2
theorem encodeBlockAsm4K_ok : Right (Mid.code Mid.BlockAsm4K .s) .entry 17 65536 2 1024 :=
  fun a _ _ E _ h2 => Mid.run _ _ a E (by decide) h2
theorem encodeBlockAsm1K_ok : Right (Mid.code Mid.BlockAsm1K .s) .entry 17 65536 2 512 :=
  fun a _ _ E _ h2 => Mid.run _ _ a E (by decide) h2
theorem encodeBlockAsm2MB_ok : Right (Mid.code Mid.BlockAsm2MB .l) .entry 17 2097152 4 32768 :=
  fun a _ _ E _ h2 => Mid.run _ _ a E (by decide) h2
theorem encodeBlockAsm512K_ok : Right (Mid.code Mid.BlockAsm512K .l) .entry 17 2097152 4 16384 :=
  fun a _ _ E _ h2 => Mid.run _ _ a E (by decide) h2
theorem encodeBlockAsm_ok : Right (Mid.code Mid.BlockAsm .x) .entry 17 8388608 4 32768 :=
  fun a _ _ E _ h2 => Mid.run _ _ a E (by decide) h2

/-! ### The better level -/
theorem encodeBetterBlockAsm64K_ok : Right (Better.code Better.BetterBlockAsm64K .s) .entry 17 65536 2 36864 :=
  fun a _ _ E _ h2 => Better.run _ _ a (N0 := 32768) (N1 := 4096) E ⟨by decide, by decide, rfl⟩ h2
theorem encodeBetterBlockAsm16K_ok : Right (Better.code Better.BetterBlockAsm16K .s) .entry 17 65536 2 18432 :=
  fun a _ _ E _ h2 => Better.run _ _ a (N0 := 16384) (N1 := 2048) E ⟨by decide, by decide, rfl⟩ h2
theorem encodeBetterBlockAsm4K_ok : Right (Better.code Better.BetterBlockAsm4K .s) .entry 17 65536 2 5120 :=
  fun a _ _ E _ h2 => Better.run _ _ a (N0 := 4096) (N1 := 1024) E ⟨by decide, by decide, rfl⟩ h2
theorem encodeBetterBlockAsm1K_ok : Right (Better.code Better.BetterBlockAsm1K .s) .entry 17 65536 2 2304 :=
  fun a _ _ E _ h2 => Better.run _ _ a (N0 := 2048) (N1 := 256) E ⟨by decide, by decide, rfl⟩ h2
theorem encodeBetterBlockAsm512K_ok : Right (Better.code Better.BetterBlockAsm512K .m) .entry 17 524288 4 73728 :=
  fun a _ _ E _ h2 => Better.run _ _ a (N0 := 65536) (N1 := 8192) E ⟨by decide, by decide, rfl⟩ h2
theorem encodeBetterBlockAsm2MB_ok : Right (Better.code Better.BetterBlockAsm2MB .l) .entry 17 2097152 4 147456 :=
  fun a _ _ E _ h2 => Better.run _ _ a (N0 := 131072) (N1 := 16384) E ⟨by decide, by decide, rfl⟩ h2
theorem encodeBetterBlockAsm_ok : Right (Better.code Better.BetterBlockAsm .x) .entry 17 8388608 4 147456 :=
  fun a _ _ E _ h2 => Better.run _ _ a (N0 := 131072) (N1 := 16384) E ⟨by decide, by decide, rfl⟩ h2
end Minlz.Encode
