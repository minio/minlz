import Minlz.Encode.Helpers
/-! `emitLiteral` on its own, and `matchLen`. -/
namespace Minlz.Encode.Helper
open Minlz.Asm
set_option maxHeartbeats 8000000
variable {W : World} {D S n : Nat} {m : Nat → Byte}

namespace EmitLiteral
/-- What is known behind the header, whose bytes are `hs`. -/
structure Mid (W : World) (m : Nat → Byte) (D S n : Nat) (hs : Bytes) (t : St) : Prop where
  ax : t.ax = D + hs.length
  bx : t.bx = n + hs.length
  cx : t.cx = S
  dx : t.dx = n
  wr : Wrote W m t.m D hs
  eq : litB n = hs
/-- Where it may read and write. -/
structure Fits (W : World) (D S n : Nat) : Prop where
  lo : W.lo ≤ D
  hi : D + ((litB n).length + n) ≤ W.hi
  src : W.slo ≤ S ∧ S + n ≤ W.shi
  pos : 1 ≤ n
  small : n < 16777216
  apart : S + n ≤ W.lo ∨ W.hi ≤ S
  top : W.hi < 281474976710656 ∧ W.shi < 281474976710656
abbrev Goal (W : World) (m : Nat → Byte) (D S n : Nat) : St → Prop := Put W m D (litB n ++ stretch m S n)
variable {hs : Bytes} {t : St}
theorem Mid.cp (h : Mid W m D S n hs t) (f : Fits W D S n) : Cp W t.ax t.cx t.dx t.dx := by
  obtain ⟨h1, _, h3, h4, _, h6⟩ := h; obtain ⟨f1, f2, f3, f4, f5, f6, f7⟩ := f; rw [h6] at f2
  exact ⟨by omega, by omega, by omega, by omega, by omega, by omega, by omega⟩
/-- After the literals: the result. -/
theorem Mid.fin (h : Mid W m D S n hs t) (f : Fits W D S n) (u : St) (e : Same [.bx] t u) (c : Cpd W t.m u.m t.ax t.cx t.dx) :
    Run code W (Goal W m D S n) (code .emit_literal_end) u := by
  have l := len_lit (n := n)
  obtain ⟨h1, h2, h3, h4, h5, h6⟩ := h; obtain ⟨f1, f2, f3, f4, f5, f6, f7⟩ := f; rw [h6] at f2 l
  obtain ⟨e, -⟩ := e; dsimp only [St.get] at e; rw [h1, h3, h4] at c
  uc; xs
  refine .ret ⟨?_, ?_⟩
  · rw [h6, List.length_append, stretch_length]; dsimp only; omega
  · rw [h6]; exact h5.lits c f1 (by omega) f6

theorem loop : Aligned code (fun s t => Same [.bx] s t) (·.ax) (·.cx) (·.dx) (·.r8) .emit_lit_memmove_longlarge_forward_sse_loop_32 .emit_literal_end := by
  aligned (·.ax), (·.dx), (·.r8)
theorem long (_ : litB n = hs) (h : Mid W m D S n hs t) (f : Fits W D S n) (h1 : 64 ≤ n) : Run code W (Goal W m D S n) (code .memmove_long) t := by
  have c := h.cp f; have k := h.fin f
  have h3 := h.cx; have h4 := h.dx; have small := f.small; have src := f.src
  have ⟨lo, hi, n0, nw, _, off, top⟩ := c
  uc; xs; xj c1
  · refine loop t.m _ _ ?_ ?_ (c.start t.m) ?_ ?_ ?_ ?_ (fun _ _ => rfl) (fun _ _ => rfl) (fun _ _ => rfl) (fun _ _ => rfl) ?_
    · exact c
    · om
    · intro i h1 h2; dsimp only at h1 h2; omega
    · om
    · om
    · om
    · exact fun u e c => k u e c
  · omega

/-- The copies of up to 32 bytes, and of 17 to 64. -/
theorem one (_ : litB n = hs) (h : Mid W m D S n hs t) (f : Fits W D S n) :
    (n < 3 → Run code W (Goal W m D S n) (code .emit_lit_memmove_memmove_move_1or2) t) ∧
    (n = 3 → Run code W (Goal W m D S n) (code .emit_lit_memmove_memmove_move_3) t) ∧
    (3 < n → n ≤ 8 → Run code W (Goal W m D S n) (code .emit_lit_memmove_memmove_move_4through8) t) ∧
    (8 < n → n ≤ 16 → Run code W (Goal W m D S n) (code .emit_lit_memmove_memmove_move_8through16) t) ∧
    (16 < n → n ≤ 32 → Run code W (Goal W m D S n) (code .emit_lit_memmove_memmove_move_17through32) t) := by
  have c := h.cp f; have k := h.fin f; have h4 := h.dx; have small := f.small
  refine ⟨fun h1 => ?_, fun h1 => ?_, fun h1 h2 => ?_, fun h1 h2 => ?_, fun h1 h2 => ?_⟩ <;>
  each_goal
    uc; short_move t.m, c, k
theorem two (_ : litB n = hs) (h : Mid W m D S n hs t) (f : Fits W D S n) :
    (17 ≤ n → n ≤ 32 → Run code W (Goal W m D S n) (code .emit_lit_memmove_mid_memmove_move_17through32) t) ∧
    (32 < n → n ≤ 64 → Run code W (Goal W m D S n) (code .emit_lit_memmove_mid_memmove_move_33through64) t) := by
  have c := h.cp f; have k := h.fin f; have h4 := h.dx; have small := f.small
  refine ⟨fun h1 h2 => ?_, fun h1 h2 => ?_⟩ <;>
  each_goal
    uc; short_move t.m, c, k

/-- `Mid`, by running the stores of the header, whose bytes `e` gives. -/
macro "mid" e:term : tactic => `(tactic|
  (refine ⟨by simp only [bytesOf_length, List.length_append], by simp only [bytesOf_length, List.length_append], rfl, rfl, ⟨?_, by same_mem⟩, $e⟩
   repeat' refine Has.app ?_ ?_
   all_goals has))
/-- **`emitLiteral`** writes the `n` literals, with their header in its shortest form. -/
theorem run (s : St) (a0 : W.args 0 = D) (a3 : W.args 3 = S) (a4 : W.args 4 = n) (f : Fits W D S n) : Run code W (Goal W s.m D S n) (code .entry) s := by
  subst a0 a3 a4
  have ⟨lo, hi, src, pos, small, ap, top⟩ := f
  uc; xs; xj c0
  · omega
  xs; xj c
  · have hi' := hi; room hi' (litB_1 (by omega))
    uc; xs; xj c1
    · refine (one (litB_1 (by omega)) ?_ f).1 (by omega); mid (litB_1 (by omega))
    xj c2
    · refine (one (litB_1 (by omega)) ?_ f).2.1 (by omega); mid (litB_1 (by omega))
    xs; xj c3
    · refine (one (litB_1 (by omega)) ?_ f).2.2.1 (by omega) (by omega); mid (litB_1 (by omega))
    xs; xj c4
    · refine (one (litB_1 (by omega)) ?_ f).2.2.2.1 (by omega) (by omega); mid (litB_1 (by omega))
    xs; xj c5
    · refine (one (litB_1 (by omega)) ?_ f).2.2.2.2 (by omega) (by omega); mid (litB_1 (by omega))
    · omega
  xs; xj c1
  · have hi' := hi; room hi' (litB_2 (by omega) (by omega))
    uc; xs; xj c2
    · uc; xs; xj c3
      · refine (two (litB_2 (by omega) (by omega)) ?_ f).1 (by omega) (by omega); mid (litB_2 (by omega) (by omega))
      · refine .jmp ((two (litB_2 (by omega) (by omega)) ?_ f).2 (by omega) (by omega)); mid (litB_2 (by omega) (by omega))
    · refine .jmp (long (litB_2 (by omega) (by omega)) ?_ f (by omega)); mid (litB_2 (by omega) (by omega))
  xs; xj c2
  · have hi' := hi; room hi' (litB_3 (by omega) (by omega))
    uc; xs; refine .jmp (long (litB_3 (by omega) (by omega)) ?_ f (by omega)); mid (litB_3 (by omega) (by omega))
  · have hi' := hi; room hi' (litB_4' (by omega))
    xs; refine .jmp (long (litB_4' (by omega)) ?_ f (by omega)); mid (litB_4' (by omega))
/-- Without literals it writes nothing. -/
theorem none (s : St) (a4 : W.args 4 = 0) : Run code W (fun t => t.rt = 0 ∧ t.m = s.m) (code .entry) s := by
  uc; xs; rw [a4]; xj c
  · uc; xs; refine .jmp ?_; uc; xs; exact .ret ⟨rfl, rfl⟩
  · first | omega | exact absurd rfl c | simp at c
end EmitLiteral

namespace MatchLen
/-- Where the routine is in it, and with which registers. -/
def to : Encode.MatchLen.Lab → Lab
  | .start => .matchLen_1 | .matchlen_loopback_16 => .matchlen_loopback_16 | .matchlen_loop_16_entry => .matchlen_loop_16_entry | .matchlen_bsf_16 => .matchlen_bsf_16
  | .matchlen_match8 => .matchlen_match8 | .matchlen_bsf_8 => .matchlen_bsf_8 | .matchlen_match4 => .matchlen_match4 | .matchlen_match2 => .matchlen_match2
  | .matchlen_match1 => .matchlen_match1 | .exit => .gen_match_len_end
def ren : Ren := ⟨fun | .r9 => .ax | .si => .cx | .r8 => .dx | .r11 => .si | .r10 => .bx | .r12 => .di | .ax => .r9 | .cx => .r11 | .dx => .r8 | .bx => .r10 | .di => .r12 | r => r,
  fun | .ax => .r9 | .cx => .si | .dx => .r8 | .si => .r11 | .bx => .r10 | .di => .r12 | .r9 => .ax | .r11 => .cx | .r8 => .dx | .r10 => .bx | .r12 => .di | r => r, by intro r; cases r <;> rfl⟩
theorem emb : Emb (Encode.MatchLen.code .amd64) code to ren .exit := by emb
/-- **`matchLen`** gives the number of bytes, at most `n`, in which the buffers at `A` and at `B` agree from their start. -/
theorem run (s : St) {A B : Nat} (a0 : W.args 0 = A) (a1 : W.args 1 = n) (a3 : W.args 3 = B) (ra : Rds W A n) (rb : Rds W B n) (top : A + n < 281474976710656 ∧ B + n < 281474976710656)
    (small : n < 2147483648) : Run code W (fun t => t.m = s.m ∧ t.rt ≤ n ∧ (∀ i, i < t.rt → s.m (A + i) = s.m (B + i)) ∧ (t.rt < n → s.m (A + t.rt) ≠ s.m (B + t.rt))) (code .entry) s := by
  subst a0 a1 a3
  uc; xs
  refine .jmp (emb.call .start (fun h => nomatch h) _ (Encode.MatchLen.run .amd64 _ rfl rfl rfl ⟨ra, rb, top, small, Nat.zero_le _, fun i hi => absurd hi (Nat.not_lt_zero _)⟩
    (P := fun v => v.m = s.m ∧ Encode.MatchLen.At W s.m (W.args 0) (W.args 3) (W.args 1) v.r11 ∧
      Encode.MatchLen.Cap 1 (W.args 1 - v.r11) s.m (W.args 0 + v.r11) (W.args 3 + v.r11)) fun t _ h2 h3 h4 => ⟨h2, h3, h4⟩) fun u ⟨h1, h2, h3⟩ => ?_)
  have l : (u.ren ren.to).r11 = u.si := rfl
  rw [l] at h2 h3
  have := h2.le
  uc; xs
  refine .ret ⟨h1, h2.le, h2.eq, fun h => ?_⟩
  dsimp only at h ⊢
  rcases h3 with h3 | ⟨j, h3, h4⟩
  · omega
  · obtain rfl : j = 0 := by omega
    exact h4
end MatchLen
end Minlz.Encode.Helper
