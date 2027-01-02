import Minlz.Simd.Encode.Frame
/-! What a call has left, once all fields of `simdStreams` are stored. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Match Answer)
open Minlz.Encode (at')
set_option maxHeartbeats 4000000
set_option Elab.async false
variable {l : L} {W : World} {src : Bytes} {H : Nat → Byte} {w N B : Nat} {z z0 : Streams}

/-- All fields, once they are stored. -/
theorem ret_done {A : Answer} (E : Env W src H w N) (s : St) (mm : Mm W src H w N s.m B z) (G : Regs W z s) (room : Room W src z) (acc : z.nacc < 32 ∧ z.acc < 2 ^ z.nacc)
    (ov : s.g 4 = Mtch.bit z.overlap) (f1 : s.f1 = z.pos) (f2 : (s.f2 + z.rep) % W64 = W.slo + 1 ∧ s.f2 < W64) (rep : 0 < z.rep ∧ z.rep ≤ max z.pos 1) (K : Since l W src H z0 z (s.g 6)) (S : Says l W src z A) (T : Told W s.m s.rt A)
    (hB : A.code ≠ 0 → B ≤ max (A.next z) 1) (hs : A.site ≤ 1) (hs1 : A.site = 1 → 2 ≤ A.next z)
    {t : St} (h1 : t.rt = s.rt) (h2 : t.m = written l.book W z (s.g 6) s.m) : Post l W src H w N z0 t := by
  have ⟨e1, e2, e3, e4, e5, e6, e7, e8, e9, e10, e11, e12, e13, e14, er, a1, a2, _⟩ := E
  have ⟨g1, g2, g3, g4, g5, g6, g7⟩ := G
  have ⟨r1, r2, r3, r4, r5, r6, r7⟩ := room
  have hp : Asm.le s.m (W.lo + 80) 8 = W.xlo := by rw [← e7]; exact Asm.le_congr fun j hj => mm.hdr (80 + j) (by omega) (by omega) ▸ by rw [Nat.add_assoc]
  have bl := bit_lt (b := z.overlap)
  have a31 : z.acc < 2147483648 := by
    have := Nat.pow_le_pow_right (show 2 > 0 by decide) (show z.nacc ≤ 31 by omega); simp only [Nat.reducePow] at this; omega
  unfold Post; rw [h1, h2]
  have F : ∀ m x k f, Mm W src H w N m B z → ((W.lo ≤ x ∧ x + k ≤ W.lo + 24) ∨ (W.lo + 32 ≤ x ∧ x + k ≤ W.lo + 80) ∨ (x = W.lo + 104 ∧ k = 1) ∨ (x = W.lo + 295056 ∧ k = 8 ∧ W.lo + 295064 ≤ W.hi)) → Mm W src H w N (Asm.put m x k f) B z :=
    fun m x k f h i => h.put E (by unfold Free; omega)
  have g64 : l.book = true → s.g 6 < W64 ∧ W.lo + 295064 ≤ W.hi := fun b => by obtain ⟨n, _, c, _⟩ := K; have := c b; omega
  have S' : ∀ g, (l.book = true → g = s.g 6) → Since l W src H z0 z g := fun g e => by
    obtain ⟨n, k1, c, d⟩ := K
    exact ⟨n, k1, fun b => by rw [e b]; exact c b, d⟩
  obtain ⟨t1, t2, t3, t4⟩ := T
  clear K
  cases hb : l.book <;> simp only [written, cond_true, cond_false] <;>
  each_goal
    refine ⟨z, A, B, ?_, ?_, room, acc, rep, ⟨S' _ fun b => ?_, S⟩, ⟨t1, ?_, fun h => ⟨?_, ?_⟩, fun h => ?_⟩, hB, hs, hs1⟩
    · constructor <;> (repeat first | rw [le_put_eq (by omega)] | rw [le_put_1 (by omega)] | rw [le_off (by omega)])
    · (repeat' refine F _ _ _ _ ?_ (by first | omega | exact .inr (.inr (.inr ⟨rfl, rfl, (g64 hb).2⟩))))
      exact mm
    · first
      | (rw [hb] at b; cases b; done)
      | (have := (g64 hb).1
         repeat first | rw [le_put_eq (by omega)] | rw [le_off (by omega)])
    · repeat rw [le_off (by omega)]
      exact t2
    · repeat rw [le_off (by omega)]
      exact (t3 h).1
    · repeat rw [le_off (by omega)]
      exact (t3 h).2
    · repeat rw [le_off (by omega)]
      exact t4 h
end Minlz.SimdEnc
