import Minlz.Encode.Fast.Search
import Minlz.Encode.Fast.Behind
/-! `encodeFastBlockAsm64K` to `encodeFastBlockAsm1K`, for up to 64 KB at the fastest level: all of the main loop. -/
namespace Minlz.Encode.Fast
open Minlz.Asm
open Minlz.Decode (Bytes)
set_option maxHeartbeats 2000000
variable {p : Par} {a : Arch} {W : World} {src : Bytes} {N B d e last : Nat}

/-- The whole of the main loop. -/
theorem loop (E : Env W src 2 N) (hN : W64 ≤ N * 2 ^ p.k1) (h33 : 32 < src.length) (h64 : src.length ≤ 65536) (j d : Nat) (hd : src.length + 1 ≤ d + j) :
    Next p a W src N d := by
  induction j generalizing d with
  | zero => exact ⟨fun s e last I h => by have := I.le; omega, fun s last I h => by have := I.blk.le; omega⟩
  | succ j ih => exact ⟨fun s e last I h => search E hN h33 h64 s I (ih _ (by omega)), fun s last I h => behind E hN h33 h64 s I (ih _ (by omega))⟩

/-- **From its first instruction, each of the four encoders stops, touches only what it may, and gives back 0 or a block of `src`.** -/
theorem run (p : Par) (a : Arch) (E : Env W src 2 N) (hN : W64 ≤ N * 2 ^ p.k1) (h33 : 32 < src.length) (h64 : src.length ≤ 65536) (s : St)
    (hs : ∀ i, i < src.length → s.m (W.slo + i) = at' src i) (ht : ∀ i, W.tlo ≤ i → i < W.thi → s.m i = 0) : Runs p a W src .entry s := by
  have k := loop (p := p) (a := a) E hN h33 h64 (src.length + 1) 0 (by omega)
  have H : Blk W src 2 N s.m 1 W.lo 0 1 := ⟨[], .start, by simp, hs, .nil, fun i hi => by
    have := E.tab
    rw [le_num (v := 0) fun j hj => by rw [ht _ (by omega) (by omega)]; simp [byteOf]]; simp⟩
  have ⟨_, _, _, _, _, _, _, _, _, _⟩ := E
  cases a <;>
  · uc; xs; simp only [decide_true, if_true]
    refine .jmp (k.search _ 0 1 ⟨⟨by om, by om, by om, by om, by om⟩, by om, H, ⟨by om, by om, by om⟩, by om⟩ (by om))
end Minlz.Encode.Fast
