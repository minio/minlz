import Minlz.Simd.Encode.Ends
/-! The end of a call that leaves an operation to Go code. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Match Answer)
open Minlz.Encode (at')
set_option maxHeartbeats 4000000
-- One proof at a time: together they need more than 6 GB of memory.
set_option Elab.async false
variable {l : L} {v : V} {a : Arch} {c : C} {W : World} {src : Bytes} {H : Nat → Byte} {w N B : Nat} {z z0 : Streams}

/-- An operation that is left to Go code. -/
theorem slow_ok (h : Here l c) (E : Env W src H w N) (s : St) (C : Core W src H w N B z s) (K : Since l W src H z0 z (s.g 6)) (lt : z.nTok < 32768) (l1 : z.pos ≤ s.cx)
    (m : Match src s.cx (s.bx - s.cx) (match c with | .rep => z.rep | _ => s.r8)) (hB : B ≤ s.bx) (h2 : 2 ≤ s.bx) :
    Run (code l v a) W (Post l W src H w N z0) (code l v a (Fits.to l c .x1)) s := by
  core E, C
  have e2 := E.st; have a1 := E.args.1
  obtain ⟨n, hn⟩ : ∃ n, n = site l c := ⟨_, rfl⟩
  obtain ⟨k, hk⟩ : ∃ k, k = (match c with | .rep => 3 | _ => 2) := ⟨_, rfl⟩
  have m1 := m.le; have m2 := m.back; have m3 := m.pos
  cases l <;> cases c <;> first | exact h.elim | (cv v <;> cases a)
  all_goals
    dsimp only at m1 m2 m3
    uc; ys
    left (⟨k, n, s.cx, s.bx - s.cx, s.r8⟩)
    · subst hk; exact .inl ⟨lt, l1, m⟩
    · exact hk.symm
    · subst hn; stored
    · stored
    · stored
    · first | (stored; done) | (subst hk; rcases h with h | h <;> cases h)
    · intro _; simp only [Simd.Answer.next]; rw [ite_eq_left (by subst hk; dsimp only; omega)]; omega
    · subst hn; first | exact Nat.le_refl 1 | exact Nat.zero_le 1
    · intro _; simp only [Simd.Answer.next]; rw [ite_eq_left (by subst hk; dsimp only; omega)]; omega
end Minlz.SimdEnc
