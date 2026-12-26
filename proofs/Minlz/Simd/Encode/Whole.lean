import Minlz.Simd.Encode.Search
import Minlz.Simd.Encode.Behind
import Minlz.Simd.Encode.Best
import Minlz.Simd.Encode.Entry
/-! The encoders of SIMD blocks, whole: from a call's first instruction to its return. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams)
open Minlz.Encode (at')
set_option maxHeartbeats 8000000
variable {l : L} {v : V} {a : Arch} {W : World} {src : Bytes} {H : Nat → Byte} {w N B : Nat} {z : Streams}

/-- **An encoder of SIMD blocks, whole**, with the registers of the assembly. -/
theorem run (hv : l.has v) (E : Env W src H (ew l v) (size l v)) (s : St) (G : Given l v W src H (ew l v) (size l v) s.m B z) : Run (real l v a) W (Post l W src H (ew l v) (size l v) z) (real l v a .entry) s := by
  refine Run.moved (home l a) (t := s.ren (home l a).to) (entry_ok E _ G fun d => ?_) s rfl
  cases hl : l.top
  · exact Goes.all (fun s B z I k => search_ok hl hv E s I k) (fun h s B z I k => post_ok h E s I k) d
  · exact Goes.all (fun s B z I k => better_search_ok hl hv E s I k) (fun h => by cases l <;> first | exact h.elim | cases hl) d
end Minlz.SimdEnc
