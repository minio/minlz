import Minlz.Simd.Encode.Load
/-! The same for the encoders with a phrase book, which also clear slots and load the count of entries. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams)
open Minlz.Encode (at' Lookup clz_log2)
set_option maxHeartbeats 8000000
variable {l : L} {v : V} {a : Arch} {W : World} {src : Bytes} {H : Nat → Byte} {w N B : Nat} {z : Streams}

set_option hygiene false in
/-- Behind the slots that are cleared, `en` with the count. What they have does not matter. -/
macro "ent_en" : tactic => `(tactic| ((iterate 16 (first | (refine Run.clear fun g => ?_; dsimp only) | y1)); fields; repeat (w1; (try simp only [cnt]); fields)))
/-- With a phrase book there are five forms. -/
theorem load_book {code' : Lab → List (Ln Lab)} {Q : St → Prop} {c c' : List (Ln Lab)}
    (hc : c = (code .pfast .w4 .amd64 .entry).take 48 ∨ c = (code .pfast .w4 .arm64 .entry).take 44 ∨ c = (code .pmid .w4 .arm64 .entry).take 44 ∨ c = (code .pbetter .w4 .amd64 .entry).take 48 ∨ c = (code .pbetter .w4 .arm64 .entry).take 44)
    (hb : l.book = true) (E : Env W src H w N) (s : St) (G : Given l v W src H w N s.m B z) (k : ∀ t, Core W src H w N B z t → t.m = s.m → t.bx = z.pos → t.g 6 = Asm.le H 295056 8 → Run code' W Q c' t) :
    Run code' W Q (c ++ c') s := by
  given_fields
  have ⟨_, hi, cnt⟩ := bk hb
  clear bk
  rcases hc with rfl | rfl | rfl | rfl | rfl <;>
  each_goal
    loaded
    ent_en
    refine k _ (core _ rfl ?_ ?_ ?_ ?_ ?_ ?_ ?_ ?_ ?_ ?_ ?_ ?_ ?_) rfl rfl ?_ <;> gf
end Minlz.SimdEnc
