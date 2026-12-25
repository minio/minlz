import Minlz.Decode.ExactTags
import Minlz.Decode.FastOps
/-! All of a decoder, on the small machine: both loops, by induction on what is left of the block, and the entry. -/
namespace Minlz.Decode
open Minlz.Asm
set_option maxHeartbeats 1000000
variable {dc : Dct} {a : Arch} {W : World} {M : Nat → Byte}

theorem exact_ok (B : Bufs W) (K : dc.kind = .book → BookOk dc a W M) (N : Nat) : ExactOk dc a W M N := by
  induction N with
  | zero => exact ⟨B, K, fun hr h => remain_loop_ok B h fun t r' u e => by subst e; simp at hr, fun hr => by omega⟩
  | succ N k =>
    have op : ∀ {t : Byte} {r last out s}, r.length < N + 1 → Inv dc W M last (t :: r) out s → s.bx = t.toNat / 4 → OpE dc a W M last t r out s :=
      fun hr h bx => ⟨fun h5 => remain_lits_ok k h (by omega) bx h5, fun h5 hd => remain_copy_ok k ⟨h, bx⟩ (by omega) h5 hd⟩
    exact ⟨B, K, fun hr h => remain_loop_ok B h fun t r' u e => by
      subst e; simp only [List.length_cons] at hr; exact op (by omega), op⟩

theorem fast_ok (B : Bufs W) (K : dc.kind = .book → BookOk dc a W M) (N : Nat) : FastOk dc a W M N := by
  have rest : ∀ {r last out s}, Inv dc W M last r out s → Does dc a W M (dec dc.bk W.size last r out) .remain_loop s :=
    fun h => (exact_ok B K _).loop (Nat.le_refl _) h
  induction N with
  | zero => exact ⟨B, K, fun hr => by omega, rest⟩
  | succ N k =>
    exact ⟨B, K, fun hr h f h1 h2 h3 => ⟨fun h5 => fast_lits_ok k ⟨h, f, h1, h2, h3⟩ (by omega) h5,
      fun h5 h10 => fast_copy_ok k ⟨h, f, h1, h2, h3⟩ (by omega) h5 h10⟩, rest⟩

/-- What a decoder is given besides the block: the output starts with `cont`, and `last` is the offset for a repeat. -/
structure Start (k : Kind) (ent : Block.Book) (a : Arch) (W : World) (M : Nat → Byte) (last : Nat) (cont : Bytes) : Prop where
  rep : 0 < last ∧ last < W32
  fits : W.lo + cont.length ≤ W.hi
  has : ∀ i, i < cont.length → M (W.lo + i) = cont.getD i 0
  plain : k = .plain → cont.length = 0 ∧ last = 1
  args : k ≠ .plain → W.args 6 = cont.length ∧ W.args 7 = last
  book : k = .book → ∀ fr, Dct.base ⟨k, ent, fr⟩ a = W.args 8 → Dct.dir ⟨k, ent, fr⟩ a = W.args 9 → BookOk ⟨k, ent, fr⟩ a W M

/-- From its first instruction, the code of either architecture stops, touches only what it may, and does what the spec says of
the block that is in `src`. -/
theorem decode_run (k : Kind) (a : Arch) (B : Bufs W) {ent : Block.Book} {last : Nat} {cont : Bytes} (G : Start k ent a W M last cont) (src : Bytes)
    (hl : src.length = W.shi - W.slo) (hs : ∀ i, i < src.length → M (W.slo + i) = src.getD i 0) (s : St) (hm : s.m = M) :
    Does ⟨k, ent, s⟩ a W M (dec (Dct.bk ⟨k, ent, s⟩) W.size last src cont) .entry s := by
  obtain ⟨g1, g2, g3, g4, g5, g6⟩ := G
  have F := fun u (K : k = .book → BookOk ⟨k, ent, u⟩ a W M) => fast_ok (dc := ⟨k, ent, u⟩) (a := a) (M := M) B K src.length
  have := B.lo; have := B.slo; have := B.dst; have := B.src; have := B.hi; have := B.shi; have := B.size
  have ⟨a0, a1, a3, a4⟩ := B.args
  have I : ∀ u : St, u.m = s.m → u.ax = W.hi → u.cx = W.shi → u.si = W.lo + cont.length → u.di = cont.length → u.r8 = W.slo → u.r9 = last →
      Inv ⟨k, ent, u⟩ W M last src cont u :=
    fun u m ax cx si di r8 r9 => ⟨ax, cx, si, g2, di, r9, g1, by omega, by omega, by rw [r8]; exact hs,
      fun _ _ => by rw [m, hm], fun i hi => by rw [m, hm]; exact g3 i hi, ⟨rfl, rfl, rfl, rfl, trivial⟩⟩
  have ld : 0 < src.length → le s.m (W.args 3) 1 = num' 1 src := fun h => by
    rw [a3]
    exact (I { s with ax := W.hi, cx := W.shi, si := W.lo + cont.length, di := cont.length, r8 := W.slo, r9 := last } rfl rfl rfl rfl rfl rfl rfl).ld B
      (w := 1) (k := 0) rfl (by omega)
  -- What is left to do does not depend on the slots.
  obtain ⟨b, hb⟩ : ∃ b, ∀ u, Dct.bk ⟨k, ent, u⟩ = b := ⟨Dct.bk ⟨k, ent, s⟩, fun _ => rfl⟩
  rw [hb]
  have stop := fun u K m ax cx si di r8 r9 => show Run (code k a) W (Post W M (dec b W.size last src cont)) (code k a .fast_end_copy) u by
    rw [← hb u]; exact (F u K).stop (I u m ax cx si di r8 r9)
  have go := fun u K m ax cx si di r8 r9 f h1 h2 h3 => show Run (code k a) W (Post W M (dec b W.size last src cont)) (code k a .fast_loop_nofetch) u by
    rw [← hb u]; exact (F u K).nofetch (Nat.le_refl _) (I u m ax cx si di r8 r9) f h1 h2 h3
  cases k
  case plain =>
    obtain ⟨p1, p2⟩ := g4 rfl
    cases a <;>
    · ud; xs; xj c
      · exact stop _ (by intro h; cases h) (by exact rfl) (by om) (by om) (by om) (by om) (by om) (by om)
      · have ld := ld (by omega)
        xs
        exact .jmp (go _ (by intro h; cases h) (by exact rfl) (by om) (by om) (by om) (by om) (by om) (by om) ⟨by om, by om⟩ (by om) (by exact ld) (by om))
  case dict =>
    obtain ⟨p1, p2⟩ := g5 (by decide)
    cases a <;>
    · ud; xs; xj c
      · exact stop _ (by intro h; cases h) (by exact rfl) (by om) (by om) (by om) (by om) (by om) (by om)
      · have ld := ld (by omega)
        xs
        exact .jmp (go _ (by intro h; cases h) (by exact rfl) (by om) (by om) (by om) (by om) (by om) (by om) ⟨by om, by om⟩ (by om) (by exact ld) (by om))
  case book =>
    obtain ⟨p1, p2⟩ := g5 (by decide)
    cases a <;>
    · ud; xs; xj c
      · exact stop _ (fun h => g6 h _ rfl rfl) (by exact rfl) (by om) (by om) (by om) (by om) (by om) (by om)
      · have ld := ld (by omega)
        xs
        exact .jmp (go _ (fun h => g6 h _ rfl rfl) (by exact rfl) (by om) (by om) (by om) (by om) (by om) (by om) ⟨by om, by om⟩ (by om) (by exact ld) (by om))
end Minlz.Decode
