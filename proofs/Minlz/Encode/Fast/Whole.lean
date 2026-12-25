import Minlz.Encode.Fast.Search
import Minlz.Encode.Fast.Behind
/-! The fastest level: all of the main loop. -/
namespace Minlz.Encode.Fast
open Minlz.Asm
set_option maxHeartbeats 2000000
variable {p : Par} {v : V} {a : Arch} {W : World} {src : Bytes} {N B d e last : Nat}

/-- **From its first instruction, each of the seven encoders stops, touches only what it may, and gives back 0 or a block of `src`.** -/
theorem run (p : Par) (v : V) (a : Arch) (E : Env W src v.w N) (hN : W64 ≤ N * 2 ^ p.h0) (h33 : 32 < blen W src) (h64 : src.length ≤ v.top) (s : St)
    (hs : ∀ i, i < src.length → s.m (W.slo + i) = at' src i) (ht : ∀ i, i < N → le s.m (W.tlo + v.w * i) v.w < max W.s0 1) : Runs p v a W src .entry s := by
  have k : Next p v a W src N 0 := .all (fun s _ _ I => search E hN h33 h64 s I) (fun s _ I => behind E hN h33 h64 s I) 0
  have H := Blk.start E hs ht
  have hc : cap W src = blen W src - 17 - blen W src / 8 := rfl
  facts E, H
  have := E.big; have := E.r0
  cases v <;> cases a <;> (try dsimp only [V.w, V.top] at *) <;>
  · uc; xc
    refine .jmp (k.search _ W.s0 W.r0 ⟨⟨by om, by om, by om, by om, by om⟩, by om, H.up (by om), ⟨by om, by om, by om⟩, by om⟩ (by om))
end Minlz.Encode.Fast
