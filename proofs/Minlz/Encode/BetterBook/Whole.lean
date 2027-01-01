import Minlz.Encode.BetterBook.Search
/-! The better level with a phrase book: all of the main loop. -/
namespace Minlz.Encode.BetterBook
open Minlz.Asm
open Better (Fits Looks)
set_option Elab.async false
set_option maxHeartbeats 8000000
variable {W : World} {src : Bytes} {N0 N1 : Nat} {K : Nat → List Byte}

/-- Where such an encoder starts and the offset for a repeat there, and, for one that is only for blocks with a dictionary, the two tables of the positions of its content. -/
def Starts (W : World) : V → Prop
  | .b => Lookup W 7 8 ∧ Lookup W 10 8 ∧ W.args 23 = W.s0 ∧ W.args 24 = W.r0
  | _ => W.args 17 = W.s0 ∧ W.args 18 = W.r0
theorem all (p : Par) (v : V) (a : Arch) (E : Env W src v.w (N0 + N1)) (T : Tabs p v N0 N1) (h64 : Fits v W src) (hp : p.Flag) (gv : Given v W K N0 N1) (d : Nat) :
    Next p v a W src K (N0 + N1) d :=
  Next.all (fun f s _ _ I k => search (W := W.booked K f) (d := s.cx) ⟨E.bks _, h64, hp, rfl, T, gv.at f, k⟩ s I (Nat.le_refl _)) d
/-- **From its first instruction, each of these encoders stops, touches only what it may, and gives back 0 or a block of `src`, with a flag that says whether the block needs
the phrase book.** -/
theorem run (p : Par) (v : V) (a : Arch) (E : Env W src v.w (N0 + N1)) (T : Tabs p v N0 N1) (h64 : Fits v W src) (hp : p.Flag) (hf : W.bks = books K false) (gv : Given v W K N0 N1) (s : St)
    (hs : ∀ i, i < src.length → s.m (W.slo + i) = at' src i) (ht : ∀ i, i < N0 + N1 → le s.m (W.tlo + v.w * i) v.w < max W.s0 1)
    (hr : W.given s.m) (hd : Starts W v) : Runs p v a W src K .entry s := by
  have k := Next.own (all p v a E T h64 hp gv 0) hf
  have H := Blk.start E hs ht hr
  have := E.big; have := E.r0
  facts E, H
  cases v
  case b =>
    obtain ⟨L, L', h13, h14⟩ := hd
    have ⟨l1, l2, l3⟩ := L.log
    have hz := clz_log2 l1 l3
    cases a <;> dsimp only [Better.V.w, Better.V.top, Fits, Better.V.back, Better.V.free, St.get] at * <;>
    each_goal
      uc; repeat xg1
      exact .jmp (k _ W.s0 W.r0 ⟨⟨by og, by og, by og, by og, fun _ => ⟨L.look (by om), L'.look (by om)⟩, rfl⟩, by og, H.up (by og),
        ⟨by og, by og, by og⟩, by og⟩ (by og))
  all_goals
  obtain ⟨h13, h14⟩ := hd
  cases a <;> dsimp only [Better.V.w, Better.V.top, Fits, Better.V.back, Better.V.free, St.get] at * <;>
  each_goal
    uc; xc
    exact .jmp (k _ W.s0 W.r0 ⟨⟨by og, by og, by og, by og, nofun, rfl⟩, by og, H.up (by og), ⟨by og, by og, by og⟩, by og⟩ (by og))
end Minlz.Encode.BetterBook
