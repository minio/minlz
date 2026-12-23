import Minlz.Encode.Better.Search
/-! The better level: all of the main loop. -/
namespace Minlz.Encode.Better
open Minlz.Asm
open Minlz.Decode (Bytes)
set_option maxHeartbeats 4000000
variable {W : World} {src : Bytes} {N0 N1 : Nat}

/-- **From its first instruction, each of the seven encoders stops, touches only what it may, and gives back 0 or a block of `src`.** -/
theorem run (p : Par) (v : V) (a : Arch) (E : Env W src v.w (N0 + N1)) (T : Tabs p v N0 N1) (h64 : src.length ≤ v.top) (s : St)
    (hs : ∀ i, i < src.length → s.m (W.slo + i) = at' src i) (ht : ∀ i, W.tlo ≤ i → i < W.thi → s.m i = 0) : Runs p v a W src .entry s := by
  have k : Next p v a W src (N0 + N1) 0 := .all (fun s _ _ I => search E h64 T s I) 0
  have H := Blk.start E hs ht
  have := E.big
  facts E, H
  each <;>
  · uc; xs; simp only [decide_true, ite_true]
    exact .jmp (k _ 0 1 ⟨⟨by og, by og, by og, by og⟩, by og, H, ⟨by og, by og, by og⟩, by og⟩ (by og))
end Minlz.Encode.Better
