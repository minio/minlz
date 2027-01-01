import Minlz.Encode.Fast.Search
import Minlz.Encode.Fast.Behind
/-! The fastest level: all of the main loop. -/
namespace Minlz.Encode.Fast
open Minlz.Asm
set_option maxHeartbeats 2000000
variable {p : Par} {v : V} {a : Arch} {W : World} [NoBook W] {src : Bytes} {N B d e last : Nat}

/-- **From its first instruction, each of these encoders stops, touches only what it may, and gives back 0 or a block of `src`.** -/
theorem run (p : Par) (v : V) (a : Arch) (E : Env W src v.w N) (hN : W64 ≤ N * 2 ^ p.h0) (h33 : 18 < blen W src) (h64 : Fits v W src) (s : St)
    (hs : ∀ i, i < src.length → s.m (W.slo + i) = at' src i) (ht : ∀ i, i < N → le s.m (W.tlo + v.w * i) v.w < max W.s0 1)
    (hr : W.given s.m) (hd : Tables W v.dict) : Runs p v a W src .entry s := by
  have k : Next p v a W src N 0 := .one (fun s _ _ I => search E hN h33 h64 s I) (fun s _ I => behind E hN h33 h64 s I) 0
  have H := Blk.start E hs ht hr
  have hc : cap W src = blen W src - 17 - blen W src / 8 := rfl
  facts E, H
  have := E.big; have := E.r0
  cases v
  case b =>
    obtain ⟨L, h10, h11⟩ := hd
    have ⟨l1, l2, l3⟩ := L.log
    have hz := clz_log2 l1 l3
    cases a <;> dsimp only [V.w, V.top, Fits] at * <;>
    each_goal
      uc; repeat xg1
      refine .jmp (k.search _ W.s0 W.r0 ⟨⟨by om, by om, by om, by om, by om, L.look (by simp only [↓reduceIte] <;> omega)⟩, by om, H.up (by om), ⟨by om, by om, by om⟩, by om⟩ (by om))
  all_goals
  have look : Look W 7 8 (s.g 0) := .inl hd
  cases a <;> dsimp only [V.w, V.top, Fits] at * <;>
  each_goal
    uc; xc
    refine .jmp (k.search _ W.s0 W.r0 ⟨⟨by om, by om, by om, by om, by om, look.of (by om)⟩, by om, H.up (by om), ⟨by om, by om, by om⟩, by om⟩ (by om))
end Minlz.Encode.Fast
