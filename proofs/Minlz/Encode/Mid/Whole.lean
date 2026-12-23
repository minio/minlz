import Minlz.Encode.Mid.Search
import Minlz.Encode.Mid.Behind
/-! The middle level: all of the main loop. -/
namespace Minlz.Encode.Mid
open Minlz.Asm
open Minlz.Decode (Bytes)
set_option maxHeartbeats 8000000
variable {p : Par} {v : V} {a : Arch} {W : World} {src : Bytes} {N B d e last : Nat}

/-- **From its first instruction, each of the seven encoders stops, touches only what it may, and gives back 0 or a block of `src`.** -/
theorem run (p : Par) (v : V) (a : Arch) (E : Env W src v.w N) (hN : W64 ≤ N * 2 ^ p.h0) (h64 : src.length ≤ v.top) (s : St)
    (hs : ∀ i, i < src.length → s.m (W.slo + i) = at' src i) (ht : ∀ i, W.tlo ≤ i → i < W.thi → s.m i = 0) : Runs p v a W src .entry s := by
  have k : Next p v a W src N 0 := .all (fun s _ _ I => search E hN h64 s I) (fun s _ I => behind E hN h64 s I) 0
  have H := Blk.start E hs ht
  have hc : cap src = src.length - 17 - src.length / 32 := rfl
  have ⟨_, _, _, _, _, _, _, _, _, _⟩ := E
  cases v <;> cases a <;> (try dsimp only [V.w, V.top] at *) <;>
  · uc; xs; simp only [decide_true, ite_true]
    refine .jmp (k.search _ 0 1 ⟨⟨by om, by om, by om, by om, by om⟩, by om, H, ⟨by om, by om, by om⟩, by om⟩ (by om))
end Minlz.Encode.Mid
