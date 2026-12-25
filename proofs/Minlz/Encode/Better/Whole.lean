import Minlz.Encode.Better.Search
/-! The better level: all of the main loop. -/
namespace Minlz.Encode.Better
open Minlz.Asm
set_option maxHeartbeats 4000000
variable {W : World} {src : Bytes} {N0 N1 : Nat}

/-- **From its first instruction, each of the seven encoders stops, touches only what it may, and gives back 0 or a block of `src`.** -/
theorem run (p : Par) (v : V) (a : Arch) (E : Env W src v.w (N0 + N1)) (T : Tabs p v N0 N1) (h64 : src.length ≤ v.top) (s : St)
    (hs : ∀ i, i < src.length → s.m (W.slo + i) = at' src i) (ht : ∀ i, i < N0 + N1 → le s.m (W.tlo + v.w * i) v.w < max W.s0 1) : Runs p v a W src .entry s := by
  have k : Next p v a W src (N0 + N1) 0 := .all (fun s _ _ I => search E h64 T s I) 0
  have H := Blk.start E hs ht
  have := E.big; have := E.r0
  facts E, H
  each <;>
  · uc; xc
    exact .jmp (k _ W.s0 W.r0 ⟨⟨by og, by og, by og, by og⟩, by og, H.up (by og), ⟨by og, by og, by og⟩, by og⟩ (by og))
end Minlz.Encode.Better
