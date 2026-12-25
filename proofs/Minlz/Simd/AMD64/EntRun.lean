import Minlz.Simd.AMD64.Ent
/-! The AVX2 loops for SIMD blocks with a phrase book, whole. -/
namespace Minlz.Simd.AMD64
open Minlz.Asm
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {N top lim bk dir : Nat} {m0 : Nat → Byte} {f d : Bool} {b : Ent.Book} {c : Chunk} {p0 : Pos}

/-! ### The loop -/
theorem ent_all (G : Ent.Given W A N top m0 b c p0 bk dir) (T : Tabs W m0) (S : Slots W top lim bk dir) (hA : W.args 1 = A.lit ∧ W.args 2 = A.tok) (hf : c.flat = f) (hd : c.delta = d) (n : Nat) :
    ∀ (k : Nat) (s : St), k + (n + 1) = N → Upto W A N m0 b c p0 k s → Run (ent f d) W (Ended W b c N top p0 m0) (ent f d .loop) s := by
  induction n with
  | zero =>
    intro k s hk U
    refine ent_op G T S hA hf hd (by omega) (fun v V => ?_) s U
    rw [ite_eq_right (by omega)]
    exact ent_stop G S hA (by omega) v V.K V.o V.room V.R.r10 V.R.cx V.R.dx V.R.r9 V.R.kp
  | succ n ih =>
    intro k s hk U
    refine ent_op G T S hA hf hd (by omega) (fun v V => ?_) s U
    rw [ite_eq_left (by omega)]
    exact ih (k + 1) v (by omega) V

/-- **The loops do the operations**, up to one that they may stop at. -/
theorem ent_run (G : Ent.Given W A N top m0 b c p0 bk dir) (T : Tabs W m0) (S : Slots W top lim bk dir)
    (hA : W.args 0 = W.lo ∧ W.args 1 = A.lit ∧ W.args 2 = A.tok ∧ W.args 3 = A.ll ∧ W.args 4 = A.sym ∧ W.args 5 = A.raw) (hf : c.flat = f) (hd : c.delta = d)
    (z : p0.ll = 0 ∧ p0.sym = 0 ∧ p0.esc = 0) (st : le m0 W.tlo 8 = p0.len ∧ le m0 (W.tlo + 8) 8 = p0.lit ∧ le m0 (W.tlo + 16) 8 = p0.last)
    (s : St) (hm : s.m = m0) (hrt : s.rt = A.esc) (u : s.f4 = N ∧ s.g 0 = p0.bit ∧ s.g 2 = W.tlo ∧ s.g 3 = bk ∧ s.g 4 = dir ∧ s.g 5 = top) :
    Run (ent f d) W (Ended W b c N top p0 m0) (ent f d .entry) s := by
  have E := G.env; have l := Ent.go_le b c 0 N p0
  have etop := E.top; have room := E.room; have hst := E.st; have tb := G.top; have lm := S.lim
  have bl := E.bnd (E.lit (A.lit + (Ent.go b c 0 N p0).lit) 64 (by omega) (Nat.le_refl _)) (by decide)
  have bt := E.bnd (E.tok (A.tok + N) 8 (by omega) (by omega)) (by decide)
  have l1 := l.lit
  obtain ⟨a0, a1, a2, a3, a4, a5⟩ := hA; obtain ⟨p1, p2, p3⟩ := z; obtain ⟨st1, st2, st3⟩ := st; obtain ⟨u4, g0, g2, g3, g4, g5⟩ := u
  have go' : ∀ v : St, Regs W A N 0 p0 v → v.m = m0 → Run (ent f d) W (Ended W b c N top p0 m0) [.i (.cmp .q .dx (.r .r8)), .jcc .ae .done, .jmp .loop] v := by
    intro v R em
    have K : Kept W m0 v.m := em ▸ fun _ _ _ => rfl
    have o : Ent.Opds W b c 0 p0 m0 v.m := em ▸ .nil
    have ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ := R
    x1; xj h
    · exact ent_stop G S ⟨a1, a2⟩ (Nat.zero_le _) _ K o G.start r10 cx dx r9 kp
    · obtain ⟨n, rfl⟩ : ∃ n, N = n + 1 := ⟨N - 1, by omega⟩
      exact .jmp (ent_all G T S ⟨a1, a2⟩ hf hd n 0 _ (by omega) ⟨⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩, K, o, G.start⟩)
  rw [show ent f d .entry = ent false false .entry from rfl]
  uc
  x1; x1; x1; x1
  iterate 5 x1
  rw [a0, a1, a2, a3, a4, a5]
  x1; x1; x1
  simp only [show ((2 : Fin 8) = 5) = False from by decide, ite_false]
  rw [g2, u4]
  x1; rw [hm, st1]
  x1; rw [st2]
  x1; rw [st3]
  x1
  simp only [show ((0 : Fin 8) = 5) = False from by decide, ite_false]
  refine go' _ ⟨rfl, ?_, ?_, ?_, ?_, rfl, ?_, rfl, rfl, ?_, ?_, (S.keep _ _ _).2 ⟨g2, g3, g4, ?_⟩⟩ rfl <;> dsimp only <;> first | omega | (simp only [g5]; simp; omega)
end Minlz.Simd.AMD64
