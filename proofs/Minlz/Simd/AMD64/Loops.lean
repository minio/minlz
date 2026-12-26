import Minlz.Simd.AMD64.Entry
import Minlz.Simd.AMD64.Whole
/-! The AVX2 loops that find out themselves whether there is room. -/
namespace Minlz.Simd.AMD64
open Minlz.Asm Minlz.Simd.Run
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {L : Lens} {C n k0 K : Nat} {m0 m1 : Nat → Byte} {f d e : Bool} {p : Pos}

theorem Tabs.cut (E : Run.Env W m0 A L C n k0) (h : Cut C m0 m1) (T : Tabs W m0) : Tabs W m1 :=
  ⟨T.toOffTab.cut E h, T.pat, fun r j a b => by rw [E.byte h (T.pat r a) b]; exact T.patv r j a b⟩
theorem chk : Chk (code true f d e) id f d e := fun l _ => by
  have : ∀ c : List (Ln Lab), c.map (.to id) = c := fun c => by
    induction c with
    | nil => rfl
    | cons x c ih => rw [List.map_cons, ih]; cases x <;> rfl
  rw [this]; rfl

theorem start_ok (E : Run.Env W m0 A L C n k0) (T : Tabs W m0) : Starts (code true f d e) id W A L C n k0 f d e m0 := by
  intro K m1 p u ⟨B, M, hk, hK, len, lit, _, ne, R, em⟩
  show Asm.Run (code true f d e) W _ startI u
  have T' := T.cut E M
  have H' := ({ A with tok := A.tok + k0 } : Adrs).has f d m1
  obtain ⟨t1, t2, t3⟩ := E.top; obtain ⟨t4, t5⟩ := E.record; have t6 := E.dst; have t7 := E.st; have t8 := E.apart; have t9 := E.sc; have t10 := E.dc
  obtain ⟨w1, w2, w3, w4, w5, w6⟩ := E.ends; have ln := E.len
  obtain ⟨c0, _⟩ := E.base
  obtain ⟨a0, a1, a3, a4, a6, a7, a8⟩ := E.args
  have rcd : (true = true) → Rec W { A with tok := A.tok + k0 } m1 C k0 := fun _ =>
    ⟨a6, ⟨by omega, by omega, by omega⟩, by omega, by omega, by omega, congrArg (· + k0) ((M.num (k := 0) (by decide)).trans c0)⟩
  have post : ∀ t, Post true W ({ A with tok := A.tok + k0 }.chunk f d m1) (K - k0) p m1 k0 t → Run.Final W (A.chunk f d m0) C n k0 m0 t.m t.rt := fun t h => by
    rw [h.2 rfl, Nat.add_sub_cancel' hk]; exact B.final _ h.1
  by_cases hr : (go ({ A with tok := A.tok + k0 }.chunk f d m1) 0 (K - k0) p).len + 64 ≤ W.hi - W.lo
  · refine (begin_ok (ρ := true) (B.env hr) H' T' (fun _ => a8) (by simpa using a8) a3 rcd B.sound rfl rfl (fun x => ?_) u R em).mono post
    have := ne x; have := (upto_le (c := A.chunk f d m0) hK).esc; have := (upto_le (c := A.chunk f d m0) hk).esc; rw [B.esc', B.esc]; omega
  · have z : K - k0 = 0 := by have := B.none hr; omega
    have S' := B.sound
    have ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ := R
    unfold startI
    dsimp only at dx r8
    x1; xj h
    · rw [z] at S' post r8
      refine Asm.Run.mono ?_ post
      exact done_ok (ρ := true) (f := f) (d := d) (e := e) (N := 0) (A := { A with tok := A.tok + k0 }) (p := p) t7 t8 ⟨t1, t2⟩ (by show W.lo + p.len ≤ W.hi; omega) (by show A.lit + p.lit < W64; omega) (by dsimp only; omega) (by simpa using a8) a3 rcd _
        ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ (em ▸ fun _ _ _ => rfl) S'.last.1 (em ▸ .nil)
    · omega

/-- **The loops run the operations that fit**, or none. What they need to know of the first operation and of `st` they find out themselves, but for the first
byte of `dst`: where a block begins, Go code has set it to 0. -/
theorem room_ok (E : Run.Env W m0 A L C n k0) (T : Tabs W m0) (counted : num m0 C 224 = 15 → Counted (A.chunk f d m0) n (num m0 C)) (zero : d = true → le m0 W.tlo 8 = 0 → m0 W.lo = 0)
    (hk : k0 < W64) (s : St) (hm : s.m = m0) : Asm.Run (code true f d e) W (fun t => Run.Final W (A.chunk f d m0) C n k0 m0 t.m t.rt) (code true f d e .entry) s :=
  check_ok chk (start_ok E T) E T.toOffTab counted zero hk s hm
end Minlz.Simd.AMD64
