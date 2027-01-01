import Minlz.Decode.ExactTags
import Minlz.Decode.FastOps
/-! All of a decoder, on the small machine: both loops, by induction on what is left of the block, and the entry. -/
namespace Minlz.Decode
open Minlz.Asm
set_option maxHeartbeats 1000000
variable {dc : Dct} {a : Arch} {W : World} {M : Nat → Byte}

theorem exact_ok (B : Bufs W) (K : dc.kind.booked = true → BookOk dc a W M) (C : dc.kind.rel = true → ContOk dc a W M) (N : Nat) : ExactOk dc a W M N := by
  induction N with
  | zero => exact ⟨B, K, C, fun hr h => remain_loop_ok B h fun t r' u e => by subst e; simp at hr, fun hr => by omega⟩
  | succ N k =>
    have op : ∀ {t : Byte} {r last out s}, r.length < N + 1 → Inv dc W M last (t :: r) out s → s.bx = t.toNat / 4 → OpE dc a W M last t r out s :=
      fun hr h bx => ⟨fun h5 => remain_lits_ok k h (by omega) bx h5, fun h5 hd => remain_copy_ok k ⟨h, bx⟩ (by omega) h5 hd⟩
    exact ⟨B, K, C, fun hr h => remain_loop_ok B h fun t r' u e => by
      subst e; simp only [List.length_cons] at hr; exact op (by omega), op⟩

/-- The exact loop, by the names of the fast one. -/
theorem exact_rest (B : Bufs W) (K : dc.kind.booked = true → BookOk dc a W M) (C : dc.kind.rel = true → ContOk dc a W M) {last : Nat} {r out : Bytes} {s : St}
    (h : Inv dc W M last r out s) : Does dc a W M (dec dc.dict W.size last r out) .remain_loop s :=
  Run.enter_exact (fun _ => (exact_ok B K C _).loop (Nat.le_refl _) h)
    (fun _ => (exact_ok B K C _).loop (Nat.le_refl _) ⟨h.ax, h.cx, h.si, h.hi, h.di, h.r9, h.last, h.r8, h.slo, h.src, h.keep, h.was, h.out, h.fr⟩) fun _ h => h

theorem fast_ok (B : Bufs W) (K : dc.kind.booked = true → BookOk dc a W M) (C : dc.kind.rel = true → ContOk dc a W M) (N : Nat) : FastOk dc a W M N := by
  induction N with
  | zero => exact ⟨B, K, C, fun hr => by omega, exact_rest B K C⟩
  | succ N k =>
    exact ⟨B, K, C, fun hr h f h1 h2 h3 => ⟨fun h5 => fast_lits_ok k ⟨h, f, h1, h2, h3⟩ (by omega) h5,
      fun h5 h10 => fast_copy_ok k ⟨h, f, h1, h2, h3⟩ (by omega) h5 h10⟩, exact_rest B K C⟩

/-- What a decoder is given besides the block: the dictionary's content `cont`, which the output starts with, or which ends at `cend` in a buffer of its own; and
`last`, the offset for a repeat. -/
structure Start (k : Kind) (ent : Block.Book) (a : Arch) (W : World) (M : Nat → Byte) (last : Nat) (cont : Bytes) (cend : Nat) : Prop where
  rep : 0 < last ∧ last < W32
  fits : k.rel = false → W.lo + cont.length ≤ W.hi
  has : k.rel = false → ∀ i, i < cont.length → M (W.lo + i) = cont.getD i 0
  plain : k = .plain → cont.length = 0 ∧ last = 1
  args : k ≠ .plain → k.rel = false → W.args 6 = cont.length ∧ W.args 7 = last
  far : k.rel = true → W.args 6 + cont.length = cend ∧ W.args 7 = cont.length ∧ W.args 9 = last ∧ cend < 281474976710656
  near : k.rel = true → ∀ fr : St, fr.get (lenR a) = cont.length → fr.get (endR a) = (((cend : Int) - (W.lo : Int)) % W64).toNat → ContOk ⟨k, ent, fr, cont, cend⟩ a W M
  book : k.booked = true → ∀ fr, Dct.base ⟨k, ent, fr, cont, cend⟩ a = W.args (if k.rel then 10 else 8) →
    Dct.dir ⟨k, ent, fr, cont, cend⟩ a = W.args (if k.rel then 11 else 9) → BookOk ⟨k, ent, fr, cont, cend⟩ a W M

/-- From its first instruction, the code of either architecture stops, touches only what it may, and does what the spec says of
the block that is in `src`. -/
theorem decode_run (k : Kind) (a : Arch) (B : Bufs W) {ent : Block.Book} {last cend : Nat} {cont : Bytes} (G : Start k ent a W M last cont cend) (src : Bytes)
    (hl : src.length = W.shi - W.slo) (hs : ∀ i, i < src.length → M (W.slo + i) = src.getD i 0) (s : St) (hm : s.m = M) :
    Does ⟨k, ent, s, cont, cend⟩ a W M (dec (Dct.dict ⟨k, ent, s, cont, cend⟩) W.size last src (k.before cont)) .entry s := by
  obtain ⟨g1, g2, g3, g4, g5, g6, g7, g8⟩ := G
  have F := fun u K C => fast_ok (dc := ⟨k, ent, u, cont, cend⟩) (a := a) (M := M) B K C src.length
  have := B.lo; have := B.slo; have := B.dst; have := B.src; have := B.hi; have := B.shi; have := B.size
  have ⟨a0, a1, a3, a4⟩ := B.args
  have K : ∀ i, i < (k.before cont).length → M (W.lo + i) = (k.before cont).getD i 0 := by
    unfold Kind.before; revert g3; cases k.rel <;> intro g3 i hi
    · exact g3 rfl i hi
    · exact absurd hi (Nat.not_lt_zero _)
  have I : ∀ u : St, u.m = s.m → u.ax = W.hi → u.cx = W.shi → u.si = W.lo + (k.before cont).length → u.di = (k.before cont).length → u.r8 = W.slo → u.r9 = last →
      Inv ⟨k, ent, u, cont, cend⟩ W M last src (k.before cont) u := by
    intro u m ax cx si di r8 r9
    refine ⟨ax, cx, si, ?_, di, r9, g1, by omega, by omega, by rw [r8]; exact hs, fun _ _ => by rw [m, hm], ⟨Nat.le_refl _, fun i hi => (K i hi).symm⟩,
      fun i hi => by rw [m, hm]; exact K i hi, ⟨rfl, rfl, rfl, rfl, trivial⟩⟩
    · unfold Kind.before; revert g2; cases k.rel <;> intro g2
      · exact g2 rfl
      · exact B.dst
  have ld : 0 < src.length → le s.m (W.args 3) 1 = num' 1 src := fun h => by
    rw [a3]
    exact (I { s with ax := W.hi, cx := W.shi, si := W.lo + (k.before cont).length, di := (k.before cont).length, r8 := W.slo, r9 := last } rfl rfl rfl rfl rfl rfl rfl).ld B
      (w := 1) (k := 0) rfl (by omega)
  -- What is left to do does not depend on the slots.
  obtain ⟨b, hb⟩ : ∃ b, ∀ u, Dct.dict ⟨k, ent, u, cont, cend⟩ = b := ⟨Dct.dict ⟨k, ent, s, cont, cend⟩, fun _ => rfl⟩
  rw [hb]
  have stop := fun u K C m ax cx si di r8 r9 => show Run (code .fast k a) W (Post (k.before cont).length W M (dec b W.size last src (k.before cont))) (code .fast k a .fast_end_copy) u by
    rw [← hb u]; exact (F u K C).stop (I u m ax cx si di r8 r9)
  have go := fun u K C m ax cx si di r8 r9 f h1 h2 h3 => show Run (code .fast k a) W (Post (k.before cont).length W M (dec b W.size last src (k.before cont))) (code .fast k a .fast_loop_nofetch) u by
    rw [← hb u]; exact (F u K C).nofetch (Nat.le_refl _) (I u m ax cx si di r8 r9) f h1 h2 h3
  obtain ⟨d, bk, rl⟩ := k
  cases rl
  · -- The content is there already.
    dsimp only [Kind.before] at *
    have g2 := g2 rfl
    have ⟨p1, p2⟩ : (d = false ∧ bk = false → cont.length = 0 ∧ last = 1) ∧ (¬ (d = false ∧ bk = false) → W.args 6 = cont.length ∧ W.args 7 = last) :=
      ⟨fun ⟨x, y⟩ => g4 (by rw [x, y]), fun x => g5 (fun e => x (by cases e; exact ⟨rfl, rfl⟩)) rfl⟩
    cases bk <;> cases d <;> simp only [and_self, and_false, and_true, reduceCtorEq, not_false_eq_true, not_true_eq_false, false_imp_iff, forall_const] at p1 p2 <;>
    cases a <;>
    each_goal
      ud; xs; xj c
      · exact stop _ (fun h => by first | exact g8 rfl _ rfl rfl | cases h) (fun h => by cases h) (by exact rfl) (by om) (by om) (by om) (by om) (by om) (by om)
      · have ld := ld (by omega)
        xs
        exact .jmp (go _ (fun h => by first | exact g8 rfl _ rfl rfl | cases h) (fun h => by cases h) (by exact rfl) (by om) (by om) (by om) (by om) (by om) (by om)
          ⟨by om, by om⟩ (by om) (by exact ld) (by om))
  · dsimp only [Kind.before, List.length_nil] at *
    obtain ⟨p1, p2, p3, p4⟩ := g6 rfl
    have p5 : (((cend : Int) - (W.lo : Int)) % W64).toNat = ((((W.args 6 + W.args 7 : Nat) : Int) - (W.args 0 : Int)) % W64).toNat := by rw [a0, p2, p1]
    cases bk <;> cases d <;> cases a <;>
    each_goal
      ud; xs; xj c
      · exact stop _ (fun h => by first | exact g8 rfl _ rfl rfl | cases h) (fun _ => g7 rfl _ (by exact p2) (by exact p5.symm)) (by exact rfl) (by om) (by om) (by om) (by om) (by om) (by om)
      · have ld := ld (by omega)
        xs
        exact .jmp (go _ (fun h => by first | exact g8 rfl _ rfl rfl | cases h) (fun _ => g7 rfl _ (by exact p2) (by exact p5.symm)) (by exact rfl) (by om) (by om) (by om) (by om) (by om) (by om)
          ⟨by om, by om⟩ (by om) (by exact ld) (by om))
end Minlz.Decode
