import Minlz.Simd.Encode.Ends
/-! The end of a call whose chunk is full. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Match Answer)
open Minlz.Encode (at')
set_option maxHeartbeats 4000000
-- One proof at a time: together they need more than 6 GB of memory.
set_option Elab.async false
variable {l : L} {v : V} {a : Arch} {c : C} {W : World} {src : Bytes} {H : Nat → Byte} {w N B : Nat} {z z0 : Streams}

/-- The chunk is full. -/
theorem full_ok (h : Here l c) (E : Env W src H w N) (s : St) (C : Core W src H w N B z s) (K : Since l W src H z0 z (s.g 6)) (full : z.nTok = 32768) (hB : B ≤ z.pos) (h2 : 2 ≤ z.pos) :
    Run (code l v a) W (Post l W src H w N z0) (code l v a (Mtch.to l c .x1)) s := by
  core E, C
  have e2 := E.st; have a1 := E.args.1
  obtain ⟨n, hn⟩ : ∃ n, n = site l c := ⟨_, rfl⟩
  cases l <;> cases c <;> first | exact h.elim | (cv v <;> cases a)
  all_goals
    uc; ys
    left (⟨1, n, 0, 0, 0⟩)
    · exact .inl full
    · rfl
    · subst hn; stored
    · subst hn; exact absurd h (show ¬2 ≤ 1 by decide)
    · subst hn; exact absurd h (show ¬2 ≤ 1 by decide)
    · rcases h with h | h <;> cases h
    · intro _; exact Nat.le_trans hB (Nat.le_max_left _ _)
    · subst hn; first | exact Nat.le_refl 1 | exact Nat.zero_le 1
    · intro _; exact h2
end Minlz.SimdEnc
