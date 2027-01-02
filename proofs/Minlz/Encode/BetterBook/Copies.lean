import Minlz.Encode.BetterBook.Fused2AMD64
import Minlz.Encode.BetterBook.Fused2ARM64
import Minlz.Encode.BetterBook.Fused3AMD64
import Minlz.Encode.BetterBook.Fused3ARM64
/-! The better level with a phrase book: which way a match is written. -/
namespace Minlz.Encode.BetterBook
open Minlz.Asm
open Better (Fits Looks)
set_option Elab.async false
set_option maxHeartbeats 8000000
variable {p : Par} {v : V} {a : Arch} {W : World} {src : Bytes} {N N0 N1 B d e last o : Nat} {K : Nat → List Byte} {f : Bool}

theorem fused2 : Fused2 v a := by cases a; exact fused2_amd64; exact fused2_arm64
theorem fused3 : Fused3 v a := by cases a; exact fused3_amd64; exact fused3_arm64

/-- Which way a match is written, by its literals and its offset. -/
theorem copy_ok (c : Ctx p v a W src K N0 N1 d f) (s : St) (F : Hit v f W src (N0 + N1) B d s e last last o) (f2 : s.f2 = e) (ax : s.ax + (s.bx - e) + v.head < s.f0) :
    Runs p v a W src K .dict_match_copy s := by
  have ⟨_, H, _, _, hx, he, hl, l1, _, ho, di⟩ := F
  have := c.E.small; have := c.E.len; have ⟨_, _, _⟩ := c.E.top
  have h64' := c.h64
  each_v <;>
  each_goal
    uc; xs; xj c0
    · refine nolits c _ (B := B) (last := last) (o := o) ?_ (by og)
      obtain rfl : e = s.bx := by omega
      exact F.to (by same) rfl di
    xs; xj c1
    · exact lits c _ (F.to (by same) rfl di) (by og) (by og) (by og) (by og)
    first
    | (xs; xj c2
       · exact fused3 c (nofun) _ (F.to (by same) rfl di) (by og) (by og) (by og) (by og) (by omega) (by og)
       xs; xj c3
       · exact lits c _ (F.to (by same) rfl di) (by og) (by og) (by og) (by og)
       · exact fused2 c _ (F.to (by same) rfl di) (by og) (by og) (by og) (by og) (by omega) (by omega) (by og))
    | (xs; xj c3
       · exact lits c _ (F.to (by same) rfl di) (by og) (by og) (by og) (by og)
       · exact fused2 c _ (F.to (by same) rfl di) (by og) (by og) (by og) (by og) (by omega) (by omega) (by og))
end Minlz.Encode.BetterBook
