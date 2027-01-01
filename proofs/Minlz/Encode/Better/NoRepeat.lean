import Minlz.Encode.Better.Found
/-! The better level: the search for a match of 4 bytes. -/
namespace Minlz.Encode.Better
open Minlz.Asm
set_option Elab.async false
set_option maxHeartbeats 16000000
-- Lean would unfold loads when it compares them.
variable {p : Par} {v : V} {a : Arch} {W : World} [NoBook W] {src : Bytes} {N N0 N1 B d e last : Nat}

/-- What was loaded at the two candidates for `cx`, `si` and `r8`. Where offsets are limited, `r10` is the limit. -/
def Cands (v : V) (src : Bytes) (s : St) : Prop := match v with
  | .b => s.r11 = le (at' src) s.si 8 ∧ s.r10 = le (at' src) s.r8 8
  | .x => s.r11 = le (at' src) s.si 8 ∧ s.r12 = le (at' src) s.r8 8 ∧ Back 2162685 s.cx s.r10 ∧ s.cx ≤ s.si + 2162685 ∧ s.cx ≤ s.r8 + 2162685
  | _ => s.r10 = le (at' src) s.si 8 ∧ s.r11 = le (at' src) s.r8 8

/-- `candidate` for 4 bytes at `cx` that are also at `si`. -/
theorem four (E : Env W src v.w (N0 + N1)) (h64 : Fits v W src) (T : Tabs p v N0 N1) (k : Next p v a W src (N0 + N1) d) (s : St) (R : Reg v a W src s last) (f2 : s.f2 = e)
    (H : Blk W src v.w (N0 + N1) s.m B s.ax e last) (hB : B ≤ s.cx + 4) (hd : d ≤ s.cx) (he : e ≤ s.cx) (l1 : s.cx + v.back ≤ src.length) (lt : s.si < s.cx)
    (o2 : s.cx < s.si + 2162688) (q : Rpt src s.cx (s.cx - s.si) 4)
    (n : s.get (nxt v a) < s.get (stop v a) ∧ e ≤ s.get (nxt v a) ∧ last ≤ s.get (nxt v a) ∧ d ≤ s.get (nxt v a) ∧ B ≤ s.get (nxt v a) + 1) (ax : s.ax ≤ s.get (lim a) + 6) :
    Runs p v a W src .candidate_match s :=
  candidate E h64 T k s (o := s.cx - s.si) ⟨R, f2, H, hB, by omega, he, ⟨Nat.le_refl _, by have h8 : 8 ≤ v.back := (by cases v <;> decide); omega⟩, l1, by omega, by omega, q.to rfl rfl (by omega), n, ax⟩

/-- No repeat, and neither candidate has 8 bytes: look for 4. -/
theorem no_repeat (E : Env W src v.w (N0 + N1)) (h64 : Fits v W src) (T : Tabs p v N0 N1) (k : Next p v a W src (N0 + N1) d) (s : St) (R : Reg v a W src s last) (f2 : s.f2 = e)
    (H : Blk W src v.w (N0 + N1) s.m B s.ax e last) (hB : B ≤ s.cx + 1) (hd : d ≤ s.cx) (he : e ≤ s.cx) (hl : last ≤ s.cx) (n : s.cx + 1 ≤ s.get (nxt v a) ∧ s.get (nxt v a) < s.get (stop v a))
    (bx : s.bx = W.tlo) (lt : s.si < s.cx ∧ s.r8 < s.cx) (cs : Cands v src s) (di : s.di = le (at' src) s.cx 8) (ax : s.ax ≤ s.get (lim a) + 6) :
    Runs p v a W src .no_repeat_found s := by
  obtain ⟨dx, li, f1, f3, look⟩ := R
  obtain ⟨hN0, hN1, ht⟩ := T
  have T : Tabs p v N0 N1 := ⟨hN0, hN1, ht⟩
  have := E.big
  facts E, H; have := E.tab
  have b8 := le_lt (at' src) s.cx 8
  have h64' := h64
  have ⟨look1, look2⟩ := look
  cases v
  case b =>
    rcases look1 with h0 | ⟨K, hK, hT, hR⟩
    · dsimp only [Fits] at h64; omega
    rcases look2 with h0 | ⟨K', hK', hT', hR'⟩
    · dsimp only [Fits] at h64; omega
    have hM : max W.s0 1 ≤ s.cx := by omega
    cases a <;> dsimp only [V.w, V.top, Fits, V.head, V.back, V.free, V.pad, lim, stop, nxt, St.get] at * <;> dsimp only [Cands] at cs <;>
    each_goal
      have c5 := cs.1; have c6 := cs.2
      have far := h64'.1
      uc; xt s.cx; xj c
      · rw [c5] at c
        exact four E h64' T k _ ⟨by og, by og, by og, by og, look.of (by om)⟩ (by og) H (by og) (by og) (by og) (by og) (by og) (by og) (by four_bytes di, c) (by og) (by og)
      xk s.cx; xj c1
      · exact four E h64' T k _ ⟨by og, by og, by og, by og, look.of (by om)⟩ (by og) H (by og) (by og) (by og) (by og) (by og) (by og) (by four_bytes di, c1) (by og) (by og)
      xk s.cx; xj c2
      · rw [c6] at c2
        uc; xt s.cx; xj c3
        · exact four E h64' T k _ ⟨by og, by og, by og, by og, look.of (by om)⟩ (by og) H (by og) (by og) (by og) (by og) (by og) (by og) (by four_bytes di, c3) (by og) (by og)
        · xt s.cx
          exact .jmp (four E h64' T k _ ⟨by og, by og, by og, by og, look.of (by om)⟩ (by og) H (by og) (by og) (by og) (by og) (by og) (by og) (by four_bytes di, c2) (by og) (by og))
      clear hK hT hR
      have hK := hK'; have hT := hT'; have hR := hR'
      xk s.cx; xj c4
      · exact four E h64' T k _ ⟨by og, by og, by og, by og, look.of (by om)⟩ (by og) H (by og) (by og) (by og) (by og) (by og) (by og) (by four_bytes di, c4) (by og) (by og)
      xk s.cx
      exact .jmp (k _ e last ⟨⟨by og, by og, by og, by og, look.of (by om)⟩, by og, H.up (by og), ⟨by og, by og, by og⟩, by og⟩ (by og))
  all_goals
  cases a <;> dsimp only [V.w, V.top, Fits, V.head, V.back, V.free, V.pad, lim, stop, nxt, St.get] at * <;> dsimp only [Cands] at cs <;>
  each_goal
    have c5 := cs.1
    first
    | (have c6 := cs.2.1; have hb := cs.2.2.1; have h5 := cs.2.2.2)
    | have c6 := cs.2
    uc; xt s.cx; xj c
    · rw [c5] at c
      exact four E h64' T k _ ⟨by og, by og, by og, by og, look.of (by om)⟩ (by og) H (by og) (by og) (by og) (by og) (by og) (by og) (by four_bytes di, c) (by og) (by og)
    xt s.cx; xj c1
    · rw [c6] at c1
      uc; xt s.cx; xj c2
      · exact four E h64' T k _ ⟨by og, by og, by og, by og, look.of (by om)⟩ (by og) H (by og) (by og) (by og) (by og) (by og) (by og) (by four_bytes di, c2) (by og) (by og)
      · xt s.cx
        exact .jmp (four E h64' T k _ ⟨by og, by og, by og, by og, look.of (by om)⟩ (by og) H (by og) (by og) (by og) (by og) (by og) (by og) (by four_bytes di, c1) (by og) (by og))
    xt s.cx
    exact .jmp (k _ e last ⟨⟨by og, by og, by og, by og, look.of (by om)⟩, by og, H.up (by og), ⟨by og, by og, by og⟩, by og⟩ (by og))
end Minlz.Encode.Better
