import Minlz.Simd.ARM64.Split
/-! The NEON loops that find out themselves whether there is room: from the counts to the operations that fit. -/
namespace Minlz.Simd.ARM64
open Minlz.Asm Minlz.Simd.Run
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {L : Lens} {C n k0 : Nat} {m0 : Nat → Byte} {f d : Bool} {p : Pos} {c : Chunk} {Q : St → Prop}

theorem refuse_ok (s : St) (hm : s.m = m0) : Asm.Run (code true f d) W (fun t => Run.Final W c C n k0 m0 t.m t.rt) (code true f d .refuse) s := by
  show Asm.Run (code true f d) _ _ [.i (.mov .q .r15 (.i 18446744073709551615)), .i (.result (.r .r15)), .ret] s
  x1; x1
  exact .ret (.inl ⟨rfl, hm⟩)

/-- What a loop is given besides, which makes the operations sound. -/
structure Ok (W : World) (c : Chunk) (lits n k0 : Nat) (m0 : Nat → Byte) (p : Pos) : Prop where
  start : p = from_ W c k0 m0
  k : k0 ≤ n
  len : p.len ≤ W.hi - W.lo
  lit : p.lit ≤ lits
  last : p.last < W64 ∧ 0 < p.last
  first : p.len = 0 → 0 < n → (c.tok k0).toNat / 2 % 2 = 1
  zero : c.delta = true → p.len = 0 → m0 W.lo = 0
  flat : c.flat = true → 32 ≤ p.len

/-- From where it is known how much the operations before `k0` have read. -/
theorem headdone_ok (E : Run.Env W m0 A L C n k0) (T : Tabs W m0) {r : Nat → Nat} (S : Sums (A.chunk f d m0) n r) (Z : Fits W L (A.chunk f d m0) n) (O : Ok W (A.chunk f d m0) L.lit n k0 m0 p)
    (s : St) (X : Fx W A C k0 p s) (Y : Hd (upto (A.chunk f d m0) k0) s) (R : Tl (A.chunk f d m0) p k0 n s)
    (t2 : (upto (A.chunk f d m0) n).lit ≤ s.t2 + (upto (A.chunk f d m0) k0).lit) (t2' : s.t2 < 2305843009213693952) (hm : s.m = m0) :
    Asm.Run (code true f d) W (fun t => Run.Final W (A.chunk f d m0) C n k0 m0 t.m t.rt) (code true f d .headdone) s := by
  obtain ⟨o1, o2, o3, o8, o4, o5, o6, o7⟩ := O
  have H := A.has f d m0
  have len := S.len; have small := S.small
  generalize hc : A.chunk f d m0 = c at *
  obtain ⟨w1, w2, w3, w4, w5, w6⟩ := E.ends; have ln := E.len
  obtain ⟨t1, t3, t4⟩ := E.top; have t5 := E.dst; have rc := E.record
  have big : (upto c n).len < 2305843009213693952 := by omega
  have a4 := E.args.2.2.2.1
  have x5 := X.cx; have x8 := X.g3; have r6 := R.g2; have x1' := X.f2
  -- The operations that fit.
  have fit : ∀ K m1 s, k0 ≤ K → K ≤ n → p.lit + (upto c n).lit + 64 ≤ L.lit + (upto c k0).lit → (K = k0 ∨ (upto c K).len + p.len + 64 ≤ W.hi - W.lo + (upto c k0).len) → Cut C m0 m1 →
      (K < n → num m1 C 232 = (upto c K).ll ∧ num m1 C 240 = (upto c K).sym ∧ num m1 C 248 = (upto c K).esc ∧ num m1 C 256 = (upto c K).bit) →
      Fx W A C k0 p s → Hd (upto c k0) s → s.r8 = K → s.m = m1 → Asm.Run (code true f d) W (fun t => Run.Final W c C n k0 m0 t.m t.rt) (code true f d .fits) s := by
    intro K m1 s h1 h2 h3 h4 M cut X Y r8 hm
    subst hc
    have u := (upto_le (c := A.chunk f d m0) h2).lit
    refine fits_ok E T Z o1 h1 h2 o3 h4 (by omega) ?_ M cut s X Y r8 hm
    rw [o1] at o3 o4 o5 o6 o7 ⊢
    exact S.valid.sound h1 h2 (fun x y => o5 x (by omega)) o6 o4 o7
  show Asm.Run (code true f d) _ _ [.i (.arg .r15 (.p 4)), .i (.add .q .t2 .t2 (.r .cx)), .i (.add .q .t2 .t2 (.i 64)), .i (.cmp .q .t2 (.r .r15)), .jcc .a .refuse, .i (.cmp .q (.g 2) (.r (.g 3))),
    .jcc .gt .split, .jmp .fits] s
  x1; rw [a4]
  x1; x1; x1; xj h1
  · exact refuse_ok _ hm
  x1; xj h2
  · have k := split_ok (Q := fun t => Run.Final W c C n k0 m0 t.m t.rt) (f := f) (d := d) (p := p) E H T S.valid Z o3 big (fun K s h1 h2 h3 X Y R hm => ?_) n o2 (Nat.le_refl _)
    · obtain ⟨c0, c1, c2, c3, c4⟩ := E.base
      have ld : ∀ k v, num m0 C k = v → le s.m (s.f2 + k) 8 = v := fun k v h => by rw [hm, x1']; exact h
      show Asm.Run (code true f d) _ _ [.i (.ld 8 .r13 ⟨.f2, none, 24, 0, .x1⟩), .i (.ld 8 .r14 ⟨.f2, none, 72, 0, .x1⟩), .i (.ld 8 (.g 4) ⟨.f2, none, 48, 0, .x1⟩), .jmp .splitloop] _
      xc ld 24 _ c1
      xc ld 72 _ c3
      xc ld 48 _ c2
      exact .jmp (k _ ⟨X.f2, X.si, X.dx, X.r10, X.cx, X.r11, X.g1, X.g3⟩ ⟨Y.f3, Y.f0, Y.f1, Y.f4⟩ ⟨rfl, rfl, rfl⟩ ⟨R.r8, R.bx, R.g0, R.di, R.r12, R.g2⟩ hm)
    · -- What is left goes into the record.
      have x1' := X.f2
      have u := upto_le (c := c) h2; have u1 := u.ll; have u2 := u.sym; have u3 := u.esc; have u4 := u.bit
      have b := R.bx; have b2 := R.g0; have b3 := R.di; have b4 := R.r12
      show Asm.Run (code true f d) _ _ [.i (.st 8 ⟨.f2, none, 232, 0, .x1⟩ .bx), .i (.st 8 ⟨.f2, none, 240, 0, .x1⟩ (.g 0)), .i (.st 8 ⟨.f2, none, 248, 0, .x1⟩ .di), .i (.st 8 ⟨.f2, none, 256, 0, .x1⟩ .r12),
        .jmp .fits] _
      iterate 4 (refine Run.i (by run_ok; nw; exact .inr (.inr ⟨by omega, by omega, by omega⟩)) ?_; run_next; nw)
      rw [hm, x1', b, b2, b3, b4]
      refine .jmp (fit K _ _ h1 h2 (by omega) h3 (fun a ha => ?_) (fun _ => ⟨?_, ?_, ?_, ?_⟩) ⟨rfl, X.si, X.dx, X.r10, X.cx, X.r11, X.g1, X.g3⟩ ⟨Y.f3, Y.f0, Y.f1, Y.f4⟩ R.r8 rfl)
      · simp only [put]; rw [ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_right (by omega)]
      · rw [num, Count.le_off (by omega), Count.le_off (by omega), Count.le_off (by omega), Count.le_put8 (by omega)]
      · rw [num, Count.le_off (by omega), Count.le_off (by omega), Count.le_put8 (by omega)]
      · rw [num, Count.le_off (by omega), Count.le_put8 (by omega)]
      · rw [num, Count.le_put8 (by omega)]
  · refine .jmp (fit n m0 _ o2 (Nat.le_refl _) (by omega) (.inr (by omega)) (fun _ _ => rfl) (fun h => absurd h (Nat.lt_irrefl _)) ⟨X.f2, X.si, X.dx, X.r10, X.cx, X.r11, X.g1, X.g3⟩ ⟨Y.f3, Y.f0, Y.f1, Y.f4⟩ R.r8 hm)

end Minlz.Simd.ARM64
