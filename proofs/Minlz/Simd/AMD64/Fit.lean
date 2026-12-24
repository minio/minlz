import Minlz.Simd.AMD64.Split
/-! The check for room of the amd64 loops: from the counts to the operations that fit. -/
namespace Minlz.Simd.AMD64
open Minlz.Asm Minlz.Simd.Run
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {Lab' : Type} {κ : Lab' → List (Ln Lab')} {γ : Lab → Lab'} {W : World} {A : Adrs} {L : Lens} {C n k0 : Nat} {m0 : Nat → Byte} {f d e : Bool} {p : Pos} {c : Chunk} {Q : St → Prop}

theorem refuse_ok (G : Chk κ γ f d e) (s : St) (hm : s.m = m0) : Asm.Run κ W (fun t => Run.Final W c C n k0 m0 t.m t.rt) (κ (γ .refuse)) s := by
  blk
  show Asm.Run κ _ _ [.i (.result (.i 18446744073709551615)), .ret] s
  x1
  exact .ret (.inl ⟨rfl, hm⟩)

/-- The block that compares the sums with the room. In a loop that is not flat it is where the entry ends. -/
def roomL : Bool → Lab | true => .headdone | false => .firstok
def roomI {Lab' : Type} (γ : Lab → Lab') : List (Ln Lab') := [.i (.add .q .di .di (.i 64)), .i (.arg .bx (.p 4)), .i (.cmp .q .di (.r .bx)), .jcc .a (γ .refuse), .i (.arg .di (.p 1)), .i (.subs .di .di (.i 64)),
  .i (.cmp .q .r8 (.r .di)), .jcc .gt (γ .split), .jmp (γ .fits)]
theorem roomL_eq (G : Chk κ γ f d e) : κ (γ (roomL f)) = roomI γ := by
  rw [G _ (by cases f <;> rfl)]; cases f <;> cases d <;> cases e <;> rfl

/-- From where it is known how much the operations before `k0` have read. -/
theorem fit_ok (G : Chk κ γ f d e) (go : Starts κ γ W A L C n k0 f d e m0) (E : Run.Env W m0 A L C n k0) (T : OffTab W m0) (S : Sums (A.chunk f d m0) n (num m0 C)) (Z : Fits L (A.chunk f d m0) n) (O : Ok W (A.chunk f d m0) L.lit n k0 m0 p)
    (ne : e = false → (upto (A.chunk f d m0) n).esc = 0) (k0' : f = false → k0 = 0)
    (s : St) (X : Fx A C k0 s) (Y : f = true → Hd (upto (A.chunk f d m0) k0) s) (si : s.si = n) (r8 : s.r8 + (upto (A.chunk f d m0) k0).len = (upto (A.chunk f d m0) n).len + p.len)
    (di : (upto (A.chunk f d m0) n).lit + p.lit ≤ s.di + (upto (A.chunk f d m0) k0).lit) (di' : s.di < 4611686018427387904) (hm : s.m = m0) :
    Asm.Run κ W (fun t => Run.Final W (A.chunk f d m0) C n k0 m0 t.m t.rt) (κ (γ (roomL f))) s := by
  obtain ⟨o1, o2, o3, o8, o4, o5, o6, o7⟩ := O
  have H := A.has f d m0
  have len := S.len; have small := S.small
  have q1 := S.ll; have q2 := S.sym; have q3 := S.esc; have q4 := S.bit
  generalize hc : A.chunk f d m0 = c at *
  obtain ⟨w1, w2, w3, w4, w5, w6⟩ := E.ends; have ln := E.len
  obtain ⟨t1, t3, t4⟩ := E.top; have t5 := E.dst; have rc := E.record
  have big : (upto c n).len < 2305843009213693952 := by omega
  obtain ⟨_, a1, _, a4, _⟩ := E.args
  obtain ⟨x1', x2, x3⟩ := X
  -- The operations that fit.
  have fit : ∀ K m1 s, k0 ≤ K → K ≤ n → p.lit + (upto c n).lit + 64 ≤ L.lit + (upto c k0).lit → (K = k0 ∨ (upto c K).len + p.len + 64 ≤ W.hi - W.lo + (upto c k0).len) → Cut C m0 m1 →
      (K < n → num m1 C 232 = (upto c K).ll ∧ num m1 C 240 = (upto c K).sym ∧ num m1 C 248 = (upto c K).esc ∧ num m1 C 256 = (upto c K).bit) →
      Fx A C k0 s → (f = true → Hd (upto c k0) s) → s.si = K → s.m = m1 → Asm.Run κ W (fun t => Run.Final W c C n k0 m0 t.m t.rt) (κ (γ .fits)) s := by
    intro K m1 s h1 h2 h3 h4 M cut X Y si hm
    subst hc
    have u := (upto_le (c := A.chunk f d m0) h2).lit
    refine fits_ok G go E Z o1 h1 h2 o3 h4 (by omega) ?_ M cut ne k0' s X Y si hm
    rw [o1] at o3 o4 o5 o6 o7 ⊢
    exact S.valid.sound h1 h2 (fun x y => o5 x (by omega)) o6 o4 o7
  have lits : ∀ {l}, s.di + 64 ≤ l → p.lit + (upto c n).lit + 64 ≤ l + (upto c k0).lit := fun h => by omega
  have sp : s.di + 64 ≤ L.lit → ∀ s, Fx A C k0 s → (f = true → Sv (upto c k0) s) → Tl W c p k0 n s → s.m = m0 →
      Asm.Run κ W (fun t => Run.Final W c C n k0 m0 t.m t.rt) (κ (γ .splitloop)) s := fun hl s X Y R hm => by
    refine split_ok (p := p) G E H T S.valid Z o3 big (fun K s h1 h2 h3 X Y R hm => ?_) n o2 (Nat.le_refl _) s X Y R hm
    -- What is left goes into the record.
    obtain ⟨x1', x2, x3⟩ := X
    have u := upto_le (c := c) h2; have u1 := u.ll; have u2 := u.sym; have u3 := u.esc; have u4 := u.bit
    obtain ⟨b0, b1, b2, b3, b4, _, _⟩ := R
    have key := fun m1 s cu => fit K m1 s h1 h2 (lits hl) h3 cu
    cases f with
    | false =>
      blk
      show Asm.Run κ _ _ [.i (.st 8 ⟨.ax, none, 232, 0, .x1⟩ .r10), .i (.st 8 ⟨.ax, none, 240, 0, .x1⟩ .r11), .i (.st 8 ⟨.ax, none, 248, 0, .x1⟩ .r12), .i (.st 8 ⟨.ax, none, 256, 0, .x1⟩ .r13),
        .jmp (γ .fits)] _
      iterate 4 (refine Run.i (by run_ok; nw; exact .inr (.inr ⟨by omega, by omega, by omega⟩)) ?_; run_next; nw)
      rw [hm, x1', b1, b2, b3, b4]
      refine .jmp (key _ _ (fun a ha => ?_) (fun _ => ⟨?_, ?_, ?_, ?_⟩) ⟨rfl, x2, x3⟩ (fun h => by cases h) b0 rfl)
      · simp only [put]; rw [ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_right (by omega)]
      · rw [num, Count.le_off (by omega), Count.le_off (by omega), Count.le_off (by omega), Count.le_put8 (by omega)]
      · rw [num, Count.le_off (by omega), Count.le_off (by omega), Count.le_put8 (by omega)]
      · rw [num, Count.le_off (by omega), Count.le_put8 (by omega)]
      · rw [num, Count.le_put8 (by omega)]
    | true =>
      obtain ⟨y1, y2, y3, y4⟩ := Y rfl
      blk
      show Asm.Run κ _ _ [.i (.st 8 ⟨.ax, none, 232, 0, .x1⟩ .r10), .i (.st 8 ⟨.ax, none, 240, 0, .x1⟩ .r11), .i (.st 8 ⟨.ax, none, 248, 0, .x1⟩ .r12), .i (.st 8 ⟨.ax, none, 256, 0, .x1⟩ .r13),
        .i (.mov .q .r10 (.r .f0)), .i (.mov .q .r12 (.r .f1)), .i (.mov .q .r13 (.r .f2)), .i (.mov .q .r11 (.r .f3)), .jmp (γ .fits)] _
      iterate 4 (refine Run.i (by run_ok; nw; exact .inr (.inr ⟨by omega, by omega, by omega⟩)) ?_; run_next; nw)
      iterate 4 x1
      rw [hm, x1', b1, b2, b3, b4]
      refine .jmp (key _ _ (fun a ha => ?_) (fun _ => ⟨?_, ?_, ?_, ?_⟩) ⟨rfl, x2, x3⟩ (fun _ => ⟨y1, y2, y3, y4⟩) b0 rfl)
      · simp only [put]; rw [ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_right (by omega)]
      · rw [num, Count.le_off (by omega), Count.le_off (by omega), Count.le_off (by omega), Count.le_put8 (by omega)]
      · rw [num, Count.le_off (by omega), Count.le_off (by omega), Count.le_put8 (by omega)]
      · rw [num, Count.le_off (by omega), Count.le_put8 (by omega)]
      · rw [num, Count.le_put8 (by omega)]
  have ld : ∀ k v, num m0 C k = v → le s.m (s.ax + k) 8 = v := fun k v h => by rw [hm, x1']; exact h
  rw [roomL_eq G]; unfold roomI
  x1
  x1; rw [a4]
  x1; xj h1
  · exact refuse_ok G _ hm
  x1; rw [a1]
  x1; x1; xj h2
  · cases f with
    | false =>
      blk
      show Asm.Run κ _ _ [.i (.ld 8 .r10 ⟨.ax, none, 168, 0, .x1⟩), .i (.ld 8 .r11 ⟨.ax, none, 176, 0, .x1⟩), .i (.ld 8 .r12 ⟨.ax, none, 184, 0, .x1⟩), .i (.ld 8 .r13 ⟨.ax, none, 216, 0, .x1⟩),
        .jmp (γ .splitloop)] _
      xc ld 168 _ q1
      xc ld 176 _ q2
      xc ld 184 _ q3
      xc ld 216 _ q4
      exact .jmp (sp (by omega) _ ⟨x1', x2, x3⟩ (fun h => by cases h) ⟨si, rfl, rfl, rfl, rfl, r8, by dsimp only; omega⟩ hm)
    | true =>
      obtain ⟨y1, y2, y3, y4⟩ := Y rfl
      blk
      show Asm.Run κ _ _ [.i (.mov .q .f0 (.r .r10)), .i (.mov .q .f1 (.r .r12)), .i (.mov .q .f2 (.r .r13)), .i (.mov .q .f3 (.r .r11)),
        .i (.ld 8 .r10 ⟨.ax, none, 168, 0, .x1⟩), .i (.ld 8 .r11 ⟨.ax, none, 176, 0, .x1⟩), .i (.ld 8 .r12 ⟨.ax, none, 184, 0, .x1⟩), .i (.ld 8 .r13 ⟨.ax, none, 216, 0, .x1⟩), .jmp (γ .splitloop)] _
      iterate 4 x1
      xc ld 168 _ q1
      xc ld 176 _ q2
      xc ld 184 _ q3
      xc ld 216 _ q4
      exact .jmp (sp (by omega) _ ⟨x1', x2, x3⟩ (fun _ => ⟨y1, y2, y3, y4⟩) ⟨si, rfl, rfl, rfl, rfl, r8, by dsimp only; omega⟩ hm)
  · exact .jmp (fit n m0 _ o2 (Nat.le_refl _) (lits (by omega)) (.inr (by omega)) (fun _ _ => rfl) (fun h => absurd h (Nat.lt_irrefl _)) ⟨x1', x2, x3⟩ (fun h => ⟨(Y h).r10, (Y h).r12, (Y h).r13, (Y h).r11⟩) si hm)
end Minlz.Simd.AMD64
