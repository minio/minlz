import Minlz.Encode.MidBook.Search
import Minlz.Encode.MidBook.Behind
/-! The middle level with a phrase book: all of the main loop. -/
namespace Minlz.Encode.MidBook
open Minlz.Asm
open Mid (Fits cap cap_add)
set_option Elab.async false
set_option maxHeartbeats 8000000
variable {W : World} {src : Bytes} {N : Nat} {K : Nat → List Byte}

theorem Given.at {v : V} (g : Given v W K N) (f : Bool) : Given v (W.booked K f) K N := by
  cases v <;> exact ⟨fun m h => have b := g.book m h; ⟨b.dir, b.top, b.ent⟩, ⟨g.pt.top, g.pt.ro⟩⟩
/-- Where such an encoder starts and the offset for a repeat there, and, for one that is only for blocks with a dictionary, the table of the positions of its content. -/
def Starts (W : World) : V → Prop
  | .b => Lookup W 7 8 ∧ W.args 17 = W.s0 ∧ W.args 18 = W.r0
  | _ => W.args 14 = W.s0 ∧ W.args 15 = W.r0
theorem all (p : Par) (v : V) (a : Arch) (E : Env W src v.w N) (hN : W64 ≤ N * 2 ^ p.h0) (h64 : Fits v W src) (hp : p.Flag v) (gv : Given v W K N) (d : Nat) :
    ∀ f, Next p v a W src K N d f :=
  Encode.Next.all (W := fun f => W.booked K f) (L := fun f => Slot W (v = .b) f)
    (fun f s _ _ I k => search (W := W.booked K f) (E.bks _) hN h64 hp rfl (gv.at f) s ⟨⟨I.reg.ax, I.reg.bx, I.reg.f0, I.reg.f1, I.reg.f3, I.reg.look⟩, I.f2, I.dst, I.le, I.cx⟩ k)
    (fun f s _ I k => behind (W := W.booked K f) (E.bks _) hN h64 hp rfl (gv.at f) s ⟨⟨I.reg.ax, I.reg.bx, I.reg.f0, I.reg.f1, I.reg.f3, I.reg.look⟩, I.f2, I.dst, I.le, I.cx⟩ k) d
/-- **From its first instruction, each of these encoders stops, touches only what it may, and gives back 0 or a block of `src`, with a flag that says whether the block needs
the phrase book.** -/
theorem run (p : Par) (v : V) (a : Arch) (E : Env W src v.w N) (hN : W64 ≤ N * 2 ^ p.h0) (h64 : Fits v W src) (hp : p.Flag v) (hf : W.bks = books K false) (gv : Given v W K N) (s : St)
    (hs : ∀ i, i < src.length → s.m (W.slo + i) = at' src i) (ht : ∀ i, i < N → le s.m (W.tlo + v.w * i) v.w < max W.s0 1)
    (hr : W.given s.m) (hd : Starts W v) : Runs p v a W src K .entry s := by
  have k := Next.own (all p v a E hN h64 hp gv 0) hf
  have H := Blk.start E hs ht hr
  have hc := cap_add E.big
  facts E, H
  have := E.big; have := E.r0
  cases v
  case b =>
    obtain ⟨L, h10, h11⟩ := hd
    have ⟨l1, l2, l3⟩ := L.log
    have hz := clz_log2 l1 l3
    cases a <;> dsimp only [Mid.V.w, Mid.V.top, Fits] at * <;>
    each_goal
      uc; repeat xg1
      refine .jmp (k.search _ W.s0 W.r0 ⟨⟨by om, by om, by om, by om, by om, ⟨fun _ => L.look (by om), rfl⟩⟩, by om, H.up (by om), ⟨by om, by om, by om⟩, by om⟩ (by om))
  all_goals
  obtain ⟨h10, h11⟩ := hd
  cases a <;> dsimp only [Mid.V.w, Mid.V.top, Fits] at * <;>
  each_goal
    uc; xc
    refine .jmp (k.search _ W.s0 W.r0 ⟨⟨by om, by om, by om, by om, by om, ⟨nofun, rfl⟩⟩, by om, H.up (by om), ⟨by om, by om, by om⟩, by om⟩ (by om))
end Minlz.Encode.MidBook
