import Minlz.Decode.ExactTags
import Minlz.Decode.FastOps
/-! All of `decodeBlockAsm`, on the small machine: both loops, by induction on what is left of the block, and the entry. -/
namespace Minlz.Decode
open Minlz.Asm
open Minlz.Block (decode)
set_option maxHeartbeats 1000000
variable {a : Arch} {W : World} {M : Nat → Byte}

theorem exact_ok (B : Bufs W) (N : Nat) : ExactOk a W M N := by
  induction N with
  | zero => exact ⟨B, fun hr h => remain_loop_ok B h fun t r' u e => by subst e; simp at hr, fun hr => by omega⟩
  | succ N k =>
    have op : ∀ {t : Byte} {r last out s}, r.length < N + 1 → Inv W M last (t :: r) out s → s.bx = t.toNat / 4 → OpE a W M last t r out s :=
      fun hr h bx => ⟨fun h5 => remain_lits_ok k h (by omega) bx h5, fun h5 hd => remain_copy_ok k ⟨h, bx⟩ (by omega) h5 hd⟩
    exact ⟨B, fun hr h => remain_loop_ok B h fun t r' u e => by
      subst e; simp only [List.length_cons] at hr; exact op (by omega), op⟩

theorem fast_ok (B : Bufs W) (N : Nat) : FastOk a W M N := by
  have rest : ∀ {r last out s}, Inv W M last r out s → Does a W M (dec W.size last r out) .remain_loop s :=
    fun h => (exact_ok B _).loop (Nat.le_refl _) h
  induction N with
  | zero => exact ⟨B, fun hr => by omega, rest⟩
  | succ N k =>
    exact ⟨B, fun hr h f h1 h2 h3 => ⟨fun h5 => fast_lits_ok k ⟨h, f, h1, h2, h3⟩ (by omega) h5,
      fun h5 h10 => fast_copy_ok k ⟨h, f, h1, h2, h3⟩ (by omega) h5 h10⟩, rest⟩

/-- From its first instruction, the code of either architecture stops, touches only what it may, and does what the spec says of
the block that is in `src`. -/
theorem decode_run (a : Arch) (B : Bufs W) (src : Bytes) (hl : src.length = W.shi - W.slo)
    (hs : ∀ i, i < src.length → M (W.slo + i) = src.getD i 0) (s : St) (hm : s.m = M) :
    Does a W M (decode W.size src) .entry s := by
  rw [← dec_decode]
  have k := fast_ok (a := a) (M := M) B src.length
  have := B.lo; have := B.slo; have := B.dst; have := B.src; have := B.hi; have := B.shi; have := B.size
  have I : ∀ u : St, u.m = s.m → u.ax = W.hi → u.cx = W.shi → u.si = W.lo → u.di = 0 → u.r8 = W.slo → u.r9 = 1 → Inv W M 1 src [] u :=
    fun u m ax cx si di r8 r9 => ⟨ax, cx, si, by simpa using B.dst, di, r9, by decide, by omega, by omega, by rw [r8]; exact hs,
      fun _ _ => by rw [m, hm], fun i hi => by simp at hi⟩
  cases a <;>
  · ud; xs; xj c
    · exact k.stop (I _ (by exact rfl) (by om) (by om) (by om) (by om) (by om) (by om))
    · have ld : le s.m W.slo 1 = num' 1 src :=
        (I { s with ax := W.hi, cx := W.shi, si := W.lo, di := 0, r8 := W.slo, r9 := 1 } rfl rfl rfl rfl rfl rfl rfl).ld B (w := 1) (k := 0) rfl (by omega)
      xs
      exact .jmp (k.nofetch (Nat.le_refl _) (I _ (by exact rfl) (by om) (by om) (by om) (by om) (by om) (by om)) ⟨by om, by om⟩ (by om) (by exact ld) (by om))
end Minlz.Decode
