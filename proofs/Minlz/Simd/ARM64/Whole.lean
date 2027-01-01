import Minlz.Simd.ARM64.Match
/-! The NEON loops of SIMD blocks, whole. -/
namespace Minlz.Simd.ARM64
open Minlz.Asm
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {N : Nat} {F : Pos} {m0 : Nat → Byte} {Q : St → Prop} {ρ f d : Bool} {c : Chunk} {o : O} {b : St}

/-- What an operation leaves of the registers that it does not own. -/
structure Aft (o : O) (b b' : St) : Prop where
  dx : b'.dx = b.dx
  bx : b'.bx = b.bx
  r8 : b'.r8 = b.r8
  f0 : b'.f0 = o.sh b.f0
  f1 : b'.f1 = o.sh b.f1
  f4 : b'.f4 = o.sh b.f4
  f3 : b'.f3 = b.f3
  g : b'.g = b.g

/-- One operation, up to where the length of its match is added. -/
theorem op_ok {k : Nat} {p : Pos} {s : St} (E : Env W A N F) (H : A.Has m0 c) (T : Tabs W m0) (hs : f = false → W.args 8 = W.tlo) (hf : c.flat = f) (hd : c.delta = d)
    (C : Cur c N F k p) (h32 : f = true → 32 ≤ p.len) (hc : Cst false f d W b) (S : At W A b m0 d p s) (hi : In N o k 0) (V : Win c N o k p b) (hr : Rw c o p.bit b.r9)
    (g : ∀ b' v, Aft o b b' → Rw' c o (adv c (c.tok k).toNat p).bit b'.r9 → Regs W A b' { offd c (c.tok k).toNat p with esc := (matchLen c (c.tok k).toNat p).2 } v →
      v.r13 / 2 ^ 2 = (matchLen c (c.tok k).toNat p).1 → Kept W m0 v.m → Opd W c (c.tok k).toNat p s.m v.m → Run (code ρ f d) W Q (code ρ f d (.next o)) v) :
    Run (code ρ f d) W Q (code ρ f d (.op o)) s := by
  have v0 := V.tok 0 hi; have v1 := V.ll 0 hi; have v2 := V.sym 0 hi
  simp only [Nat.add_zero, go] at v0 v1 v2
  refine start_ok E H T C rfl S hd hf h32 hc v0 v1 fun u R r13 r14 P => ?_
  rw [litback_eq]
  have l4 := C.le.len; have l3 := C.le.lit; simp only [adv] at l4 l3
  have room := E.room
  have top := E.top
  have K := S.K.trans (P.kept (by omega) (Nat.le_refl _))
  refine add_ok E l3 (by omega) ⟨rfl, rfl⟩ R r14 fun u2 R2 e13 e2 => ?_
  have r13 := e13.trans r13
  rw [← e2] at K P
  refine off_ok E H T C (C.offd rfl) rfl r13 R2 (E.still K) (by rw [R2.f4]; exact v2) (by rw [R2.r9]; exact hr) fun b' v X hr' R' v13 em => ?_
  refine match_ok E H T C rfl hs hf h32 S.last (Cst.to (b := b) hc X.f3 X.g) (fun w R2 w13 K' o' => ?_) v R' v13 (em ▸ P.litd (Nat.le_refl _)) (em ▸ K) (em ▸ E.bad P (by omega) (Nat.le_refl _))
  exact g b' w ⟨X.dx, X.bx, X.r8, X.f0, X.f1, X.f4, X.f3, X.g⟩ hr' R2 w13 K' o'

/-! ### Several operations -/
theorem run_add (c : Chunk) (k a n : Nat) (p : Pos) (out : Bytes) : Simd.run c k (a + n) p out = (Simd.run c k a p out).bind (Simd.run c (k + a) n (go c k a p)) := by
  induction a generalizing k p out with
  | zero => simp [go, Simd.run]
  | succ a ih =>
    rw [Nat.add_right_comm, Simd.run, Simd.run, go]
    cases step c (c.tok k).toNat p out with
    | none => rfl
    | some o => simp only [Option.bind_some]; rw [ih, show k + 1 + a = k + (a + 1) by omega]
theorem opds_add {k a n : Nat} {p : Pos} {m m1 m2 : Nat → Byte} (x : Opds W c k a p m m1) (y : Opds W c (k + a) n (go c k a p) m1 m2) : Opds W c k (a + n) p m m2 := by
  refine ⟨fun out h => ?_, fun h => y.keep (x.keep h)⟩
  have q := x.out out h
  rw [run_add, go_add]
  cases e : Simd.run c k a p out with
  | none => rw [e] at q; exact y.keep q
  | some o =>
    rw [e] at q
    have r := y.out o q.1
    simp only [Option.bind_some]
    cases e' : Simd.run c (k + a) n (go c k a p) o with
    | none => rw [e'] at r; exact r
    | some o' => rw [e'] at r; exact ⟨r.1, r.2.trans q.2⟩
theorem Goods.add {k a n : Nat} {p : Pos} (h : Goods c k (a + n) p) : Goods c (k + a) n (go c k a p) := fun i hi => by
  have := h (a + i) (by omega); rwa [go_add, ← Nat.add_assoc] at this
theorem Goods.low {k a n : Nat} {p : Pos} (h : Goods c k (a + n) p) : Goods c k a p := fun i hi => h i (by omega)

/-- What there is of the next operation. -/
theorem Byts.next {t l y : Nat → Nat} {o' : O} {k : Nat} {b' : St} (V : Byts N o k t l y b) (f0 : b'.f0 = o.sh b.f0) (f1 : b'.f1 = o.sh b.f1) (f4 : b'.f4 = o.sh b.f4)
    (h : o = .t ∧ o' = .t ∨ o ≠ .t ∧ o' ≠ .t ∧ o'.num = o.num + 1) : Byts N o' (k + 1) (fun j => t (j + 1)) (fun j => l (j + 1)) (fun j => y (j + 1)) b' := by
  have hin : ∀ j, In N o' (k + 1) j → In N o k (j + 1) := by
    intro j hj
    rcases h with ⟨rfl, rfl⟩ | ⟨h1, h2, h3⟩
    · simp only [In] at hj ⊢; omega
    · cases o <;> cases o' <;> simp only [In] at hj ⊢ <;> first | omega | exact absurd rfl h1 | exact absurd rfl h2
  have e : ∀ x j, bt (o.sh x) (o'.num + j) = bt x (o.num + (j + 1)) := by
    intro x j; rw [bt_sh]
    rcases h with ⟨rfl, rfl⟩ | ⟨h1, h2, h3⟩
    · rw [ite_eq_left rfl]; simp [O.num]
    · rw [ite_eq_right h1, h3]
  exact ⟨fun j hj => by rw [f0, e, V.tok _ (hin j hj)], fun j hj => by rw [f1, e, V.ll _ (hin j hj)], fun j hj => by rw [f4, e, V.sym _ (hin j hj)]⟩
theorem Win.next {o' : O} {k : Nat} {p : Pos} {b' : St} (V : Win c N o k p b) (X : Aft o b b') (h : o = .t ∧ o' = .t ∨ o ≠ .t ∧ o' ≠ .t ∧ o'.num = o.num + 1) :
    Win c N o' (k + 1) (adv c (c.tok k).toNat p) b' := by
  have Y := Byts.next V X.f0 X.f1 X.f4 h
  have e := fun j => show k + (j + 1) = k + 1 + j by omega
  exact ⟨fun j hj => by rw [← e j]; exact Y.tok j hj, fun j hj => by rw [← e j]; exact Y.ll j hj, fun j hj => by rw [← e j]; exact Y.sym j hj⟩

/-- With the length of the match added. -/
theorem next_regs {t : Nat} {p : Pos} {v : St} (R : Regs W A b { offd c t p with esc := (matchLen c t p).2 } v) {v' : St} (hv : v' = { v with r10 := W.lo + (adv c t p).len, zf := v'.zf, cf := v'.cf, lf := v'.lf }) :
    Regs W A b (adv c t p) v' := by
  obtain ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R
  rw [hv]
  exact ⟨ax, cx, si, di, rfl, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩

theorem next_regs8 {t x : Nat} {p : Pos} {v : St} (R : Regs W A b { offd c t p with esc := (matchLen c t p).2 } v) {v' : St}
    (hv : v' = { v with r10 := W.lo + (adv c t p).len, r8 := x, zf := v'.zf, cf := v'.cf, lf := v'.lf }) : Regs W A { b with r8 := x } (adv c t p) v' := by
  obtain ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R
  rw [hv]
  exact ⟨ax, cx, si, di, rfl, r11, r12, f2, f3, dx, bx, rfl, r9, f0, f1, f4, hg⟩

/-- `n + 1` operations of eight, up to the last. -/
theorem batch_ok (E : Env W A N F) (H : A.Has m0 c) (T : Tabs W m0) (hs : f = false → W.args 8 = W.tlo) (hf : c.flat = f) (hd : c.delta = d) (n : Nat) :
    ∀ (o : O) (k : Nat) (p : Pos) (b s : St), o ≠ .t → o.num + (n + 1) = 8 → k + (n + 1) ≤ N → Goods c k (n + 1) p → Le (go c k (n + 1) p) F → (f = true → 32 ≤ p.len) →
    Cst false f d W b → At W A b m0 d p s → Win c N o k p b → Rw c o p.bit b.r9 →
    (∀ b' v, b'.dx = b.dx → b'.bx = b.bx → b'.r8 = b.r8 → b'.f3 = b.f3 → b'.g = b.g → At W A b' m0 d (go c k (n + 1) p) v → Opds W c k (n + 1) p s.m v.m → Run (code ρ f d) W Q (code ρ f d .loop) v) →
    Run (code ρ f d) W Q (code ρ f d (.op o)) s := by
  have top := E.top; have room := E.room
  induction n with
  | zero =>
    intro o k p b s ho hn hk hg hF h32 hc S V hr g
    have g0 := hg 0 (by omega)
    have C : Cur c N F k p := ⟨by omega, g0.1, hF, g0.2⟩
    refine op_ok E H T hs hf hd C h32 hc S (by cases o <;> simp only [In] <;> first | omega | exact absurd rfl ho) V hr fun b' v X hr' R v13 K o' => ?_
    have l4 := C.le.len; simp only [adv] at l4
    have r10 := R.r10; dsimp only [offd, litd] at r10
    have lp : 0 < (adv c (c.tok k).toNat p).len := len_pos g0.1 g0.2
    match o, ho, hn with
    | .o i, _, hn =>
      have hi : i.val = 3 := by simp only [O.num] at hn; omega
      show Run _ _ _ [.i (.addr .r10 .r10 .r13 2), .jmp (O.after (.o i))] v
      x1
      rw [show (O.o i).after = .loop by simp only [O.after]; rw [dite_eq_right (by omega)]]
      exact .jmp (g b' _ X.dx X.bx X.r8 X.f3 X.g ⟨next_regs R (by rw [r10, v13]; simp only [adv]; simp only [Nat.add_assoc]), K, offset_lt C S.last, fun _ z => absurd z (Nat.ne_of_gt lp)⟩ (.cons o' .nil))
    | .e i, _, hn => simp only [O.num] at hn; omega
  | succ n ih =>
    intro o k p b s ho hn hk hg hF h32 hc S V hr g
    have g0 := hg 0 (by omega)
    have l' := go_le c (k + 1) (n + 1) (adv c (c.tok k).toNat p)
    have hF' : Le (go c (k + 1) (n + 1) (adv c (c.tok k).toNat p)) F := hF
    have C : Cur c N F k p := ⟨by omega, g0.1, ⟨Nat.le_trans l'.ll hF'.ll, Nat.le_trans l'.sym hF'.sym, Nat.le_trans l'.esc hF'.esc, Nat.le_trans l'.bit hF'.bit, Nat.le_trans l'.lit hF'.lit,
      Nat.le_trans l'.len hF'.len⟩, g0.2⟩
    refine op_ok E H T hs hf hd C h32 hc S (by cases o <;> simp only [In] <;> first | omega | exact absurd rfl ho) V hr fun b' v X hr' R v13 K o' => ?_
    have l4 := C.le.len; simp only [adv] at l4
    have r10 := R.r10; dsimp only [offd, litd] at r10
    have lp : 0 < (adv c (c.tok k).toNat p).len := len_pos g0.1 g0.2
    have l := adv_le c (c.tok k).toNat p
    have fin : ∀ (o1 : O) (v' : St), o1 ≠ .t → o1.num = o.num + 1 → Rw c o1 (adv c (c.tok k).toNat p).bit b'.r9 → Regs W A b' (adv c (c.tok k).toNat p) v' → v'.m = v.m →
        Run (code ρ f d) W Q (code ρ f d (.op o1)) v' := by
      intro o1 v' h1 h2 h3 R' em
      refine ih o1 (k + 1) _ b' v' h1 (by omega) (by omega) hg.tail hF' (fun x => Nat.le_trans (h32 x) l.len) (hc.to X.f3 X.g) ⟨R', em ▸ K, offset_lt C S.last, fun _ z => by omega⟩
        (V.next X (.inr ⟨ho, h1, h2⟩)) h3 fun b2 w w1 w2 w3 w5 w4 S' o2 => ?_
      exact g b2 w (w1.trans X.dx) (w2.trans X.bx) (w3.trans X.r8) (w5.trans X.f3) (w4.trans X.g) S' (.cons o' (em ▸ o2))
    match o, ho, hn with
    | .e i, _, hn =>
      show Run _ _ _ [.i (.addr .r10 .r10 .r13 2), .jmp (O.e i).after] v
      x1
      refine .jmp (fin (.o i) _ (by simp) rfl (fun j h => ?_) (next_regs R (by rw [r10, v13]; simp only [adv, Nat.add_assoc])) rfl)
      exact hr' i rfl
    | .o i, _, hn =>
      have hi : i.val < 3 := by simp only [O.num] at hn; omega
      show Run _ _ _ [.i (.addr .r10 .r10 .r13 2), .jmp (O.after (.o i))] v
      x1
      rw [show (O.o i).after = .op (.e ⟨i.val + 1, by omega⟩) by simp only [O.after]; rw [dite_eq_left hi]]
      exact .jmp (fin _ _ (by simp) (by simp only [O.num]; omega) (fun j h => by cases h) (next_regs R (by rw [r10, v13]; simp only [adv, Nat.add_assoc])) rfl)

/-- The last `n + 1` operations. -/
theorem tail_ok (E : Env W A N F) (H : A.Has m0 c) (T : Tabs W m0) (hs : f = false → W.args 8 = W.tlo) (hf : c.flat = f) (hd : c.delta = d) (n : Nat) :
    ∀ (k : Nat) (p : Pos) (b s : St), k + (n + 1) = N → Goods c k (n + 1) p → F = go c k (n + 1) p → (f = true → 32 ≤ p.len) →
    Cst false f d W b → b.r8 = n + 1 → n < 8 → At W A b m0 d p s → Win c N .t k p b →
    (∀ b' v, At W A b' m0 d F v → Opds W c k (n + 1) p s.m v.m → Run (code ρ f d) W Q (code ρ f d .done) v) →
    Run (code ρ f d) W Q (code ρ f d (.op .t)) s := by
  have top := E.top; have room := E.room
  induction n with
  | zero =>
    intro k p b s hk hg hF h32 hc h8 hn S V g
    have g0 := hg 0 (by omega)
    have C : Cur c N F k p := ⟨by omega, g0.1, hF ▸ go_le c (k + 1) 0 _, g0.2⟩
    refine op_ok E H T hs hf hd C h32 hc S (by simp only [In]; omega) V (fun _ h => by cases h) fun b' v X hr' R v13 K o' => ?_
    have l4 := C.le.len; simp only [adv] at l4
    have r10 := R.r10; dsimp only [offd, litd] at r10
    have lp : 0 < (adv c (c.tok k).toNat p).len := len_pos g0.1 g0.2
    have r8 := R.r8; have x8 := X.r8
    show Run _ _ _ [.i (.addr .r10 .r10 .r13 2), .i (.subs .r8 .r8 (.i 1)), .jcc .ne (Lab.op .t), .jmp Lab.done] v
    x1; x1; xj h
    · omega
    · refine .jmp (g { b' with r8 := b'.r8 - 1 } _ ⟨?_, K, by rw [hF]; exact offset_lt C S.last, fun _ z => by rw [hF] at z; exact absurd z (Nat.ne_of_gt lp)⟩ (.cons o' .nil))
      rw [hF]
      exact next_regs8 R (by rw [r10, v13, r8]; simp only [adv, Nat.add_assoc])
  | succ n ih =>
    intro k p b s hk hg hF h32 hc h8 hn S V g
    have g0 := hg 0 (by omega)
    have l := adv_le c (c.tok k).toNat p
    have C : Cur c N F k p := ⟨by omega, g0.1, hF ▸ go_le c (k + 1) (n + 1) _, g0.2⟩
    refine op_ok E H T hs hf hd C h32 hc S (by simp only [In]; omega) V (fun _ h => by cases h) fun b' v X hr' R v13 K o' => ?_
    have l4 := C.le.len; simp only [adv] at l4
    have r10 := R.r10; dsimp only [offd, litd] at r10
    have lp : 0 < (adv c (c.tok k).toNat p).len := len_pos g0.1 g0.2
    have r8 := R.r8; have x8 := X.r8
    show Run _ _ _ [.i (.addr .r10 .r10 .r13 2), .i (.subs .r8 .r8 (.i 1)), .jcc .ne (Lab.op .t), .jmp Lab.done] v
    x1; x1; xj h
    · refine ih (k + 1) _ { b' with r8 := b'.r8 - 1 } _ (by omega) hg.tail hF (fun x => Nat.le_trans (h32 x) l.len) (Cst.to (b := b) hc X.f3 X.g) (by dsimp only; omega) (by omega)
        ⟨next_regs8 R (by rw [r10, v13, r8]; simp only [adv, Nat.add_assoc]), K, offset_lt C S.last, fun _ z => absurd z (Nat.ne_of_gt lp)⟩ ?_ fun b2 w S' o2 => g b2 w S' (.cons o' o2)
      have V' := V.next X (.inl ⟨rfl, rfl⟩)
      exact ⟨V'.tok, V'.ll, V'.sym⟩
    · omega

/-- What the loop knows when it looks at how many operations are left. -/
structure Lp (W : World) (A : Adrs) (c : Chunk) (N : Nat) (f d : Bool) (m0 : Nat → Byte) (k : Nat) (p : Pos) (s : St) : Prop where
  at_ : At W A s m0 d p s
  dx : s.dx = A.tok + k
  r8 : s.r8 = N - k
  g3 : s.g 3 = ones
  cst : Cst false f d W s
  more : k < N → s.bx = A.ll + (go c k 8 p).ll ∧ s.g 0 = A.sym + (go c k 8 p).sym ∧ Exp c k p (s.g 1) (s.g 2)

theorem win_of {k : Nat} {p : Pos} {s : St} (h0 : ∀ j, j < 8 → bt s.f0 j = (c.tok (k + j)).toNat) (h1 : s.f1 = s.g 1) (h2 : s.f4 = s.g 2) (X : Exp c k p (s.g 1) (s.g 2))
    (ho : o = .e 0 ∨ o = .t ∧ N < k + 8) : Win c N o k p s := by
  have h8 : ∀ j, In N o k j → o.num + j < 8 ∧ o.num + j = j := by
    intro j hj
    rcases ho with rfl | ⟨rfl, h⟩
    · exact ⟨hj, by simp [O.num]⟩
    · simp only [In, O.num] at hj ⊢; omega
  refine ⟨fun j hj => ?_, fun j hj => ?_, fun j hj => ?_⟩ <;> have ⟨a, e⟩ := h8 j hj <;> rw [e]
  · exact h0 j (by omega)
  · rw [h1]; exact (X j (by omega)).1
  · rw [h2]; exact (X j (by omega)).2

theorem loop_ok (E : Env W A N F) (H : A.Has m0 c) (T : Tabs W m0) (hs : f = false → W.args 8 = W.tlo) (hf : c.flat = f) (hd : c.delta = d)
    (n : Nat) : ∀ (k : Nat) (p : Pos) (s : St), k + n = N → Goods c k n p → F = go c k n p → (f = true → 32 ≤ p.len) → Lp W A c N f d m0 k p s →
    (∀ b v, At W A b m0 d F v → Opds W c k n p s.m v.m → Run (code ρ f d) W Q (code ρ f d .done) v) →
    Run (code ρ f d) W Q (code ρ f d .loop) s := by
  have top := E.top; have room := E.room
  have bt' := E.bnd (E.tok (A.tok + N) 8 (by omega) (by omega)) (by decide)
  induction n using Nat.strongRecOn with
  | _ n ih =>
  intro k p s hk hg hF h32 ⟨S, dx, r8, g3, cst, more⟩ g
  have K := S.K
  have ⟨ax, cx, si, di, r10, r11, r12, f2, f3, _, _, _, _, _, _, _, _⟩ := S.R
  have tk : ∀ (a j : Nat), a ≤ N → j < 8 → bt (le s.m (A.tok + a) 8) j = (c.tok (a + j)).toNat := fun a j h hj => by
    rw [bt_le hj, E.byte K (E.tok (A.tok + a) 8 (by omega) (by omega)) hj, Nat.add_assoc, H.tok]
  show Run _ _ _ (.i (.cmp .q .r8 (.i 8)) :: .jcc .b Lab.tail :: .i (.ldp 8 .f0 .dx 8) :: .i (.mov .q .f1 (.r (.g 1))) :: .i (.mov .q .f4 (.r (.g 2))) :: .i (.subs .r8 .r8 (.i 8)) ::
    .jcc .e Lab.batch :: .i (.ld 8 .r15 ⟨.dx, none, 0, 0, .x1⟩) :: (expI ++ [.jmp Lab.batch])) s
  x1; xj h
  · show Run _ _ _ [.jcc (.z .r8) Lab.done, .i (.ld 8 .f0 ⟨.dx, none, 0, 0, .x1⟩), .i (.mov .q .f1 (.r (.g 1))), .i (.mov .q .f4 (.r (.g 2))), .jmp (Lab.op .t)] _
    xj h0
    · have : n = 0 := by omega
      subst this
      have hF : F = p := hF
      subst hF
      exact g s _ ⟨⟨ax, cx, si, di, r10, r11, r12, f2, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩, K, S.last, S.zero⟩ .nil
    · obtain ⟨n, rfl⟩ : ∃ n', n = n' + 1 := ⟨n - 1, by omega⟩
      obtain ⟨m1, m2, m3⟩ := more (by omega)
      xr (by rw [dx]; exact E.tok _ _ (by omega) (by omega))
      rw [dx]
      x1; x1
      refine .jmp (tail_ok (n := n) E H T hs hf hd k p _ _ hk hg hF h32 (by exact cst.to rfl rfl) (by dsimp only; omega) (by omega)
        ⟨⟨ax, cx, si, di, r10, r11, r12, f2, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩, K, S.last, S.zero⟩ (win_of (fun j hj => tk k j (by omega) hj) rfl rfl m3 (.inr ⟨rfl, by omega⟩)) fun b' v S' o' => g b' v S' o')
  · obtain ⟨a, rfl⟩ : ∃ a, n = 8 + a := ⟨n - 8, by omega⟩
    obtain ⟨m1, m2, m3⟩ := more (by omega)
    xr (by rw [dx]; exact E.tok _ _ (by omega) (by omega))
    rw [dx]
    iterate 3 x1
    have hle : Le (go c k 8 p) F := by rw [hF, go_add]; exact go_le ..
    have l8 := go_le c k 8 p
    -- The eight operations, with what the next eight need.
    have fin : ∀ u : St, Regs W A u p u → u.m = s.m → (∀ j, j < 8 → bt u.f0 j = (c.tok (k + j)).toNat) → u.f1 = s.g 1 → u.f4 = s.g 2 → Exp c k p u.f1 u.f4 →
        u.dx = A.tok + (k + 8) → u.r8 = N - (k + 8) → u.g 3 = ones → Cst false f d W u →
        (k + 8 < N → u.bx = A.ll + (go c (k + 8) 8 (go c k 8 p)).ll ∧ u.g 0 = A.sym + (go c (k + 8) 8 (go c k 8 p)).sym ∧ Exp c (k + 8) (go c k 8 p) (u.g 1) (u.g 2)) →
        Run (code ρ f d) W Q (code ρ f d .batch) u := by
      intro u R' em u0 u1 u4 X udx u8 ug3 ug4 um
      refine .jmp (batch_ok (n := 7) E H T hs hf hd (.e 0) k p u u (by simp) (by simp [O.num]) (by omega) (Goods.low hg) hle h32 ug4 ⟨R', em ▸ K, S.last, em ▸ S.zero⟩ ?_ (fun _ h => by cases h) fun b' v w1 w2 w3 w5 w4 S' o' => ?_)
      · refine ⟨fun j hj => ?_, fun j hj => ?_, fun j hj => ?_⟩ <;> simp only [In, O.num] at hj ⊢ <;> rw [show 2 * (0 : Fin 4).val + j = j from Nat.zero_add j] at *
        · exact u0 j hj
        · exact (X j hj).1
        · exact (X j hj).2
      · have R2 := S'.R
        have gg := R2.g.trans w4
        have g3' := R2.f3.trans w5
        refine ih a (by omega) (k + 8) _ v (by omega) (Goods.add hg) (hF.trans (go_add ..)) (fun x => Nat.le_trans (h32 x) l8.len)
          ⟨⟨⟨R2.ax, R2.cx, R2.si, R2.di, R2.r10, R2.r11, R2.r12, R2.f2, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩, S'.K, S'.last, S'.zero⟩, R2.dx.trans (w1.trans udx), R2.r8.trans (w3.trans u8),
            by rw [gg]; exact ug3, ug4.to g3' gg, by rw [gg, R2.bx, w2]; exact um⟩ fun b2 w S2 o2 => g b2 w S2 (opds_add (em ▸ o') o2)
    xj h1
    · exact fin _ ⟨ax, cx, si, di, r10, r11, r12, f2, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩ rfl (fun j hj => tk k j (by omega) hj) rfl rfl m3 (by dsimp only; omega) (by dsimp only; omega) g3 (by exact cst.to rfl rfl) (fun h => by omega)
    · xr (by exact E.tok _ _ (by omega) (by omega))
      refine expand_ok (k := k + 8) (p := go c k 8 p) E H hle.ll hle.sym m1 m2 (fun j hj => ?_) g3 K fun u X bx g0 X' => ?_
      · dsimp only; rw [Nat.add_assoc]; exact tk (k + 8) j (by omega) hj
      · refine .jmp (fin u ⟨X.ax.trans ax, X.cx.trans cx, X.si.trans si, X.di.trans di, X.r10.trans r10, X.r11.trans r11, X.r12.trans r12, X.f2.trans f2, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩ X.m
          (fun j hj => by rw [X.f0]; exact tk k j (by omega) hj) X.f1 X.f4 (by rw [X.f1, X.f4]; exact m3) (by rw [X.dx]; dsimp only; omega) (by rw [X.r8]; dsimp only; omega) (X.g3.trans g3) ⟨fun x => X.f3.trans (cst.f3 x), fun x y z => X.g4.trans (cst.g4 x y z)⟩
          fun _ => ⟨bx, g0, X'⟩)

/-- The end: `st` and the literals are arguments, in two places. -/
theorem done_ok {p : Pos} (hst : W.thi = W.tlo + 32) (ap : W.hi ≤ W.tlo ∨ W.thi ≤ W.lo) (top : W.hi < 281474976710656 ∧ W.thi < 281474976710656)
    (room : W.lo + (go c 0 N p).len ≤ W.hi) (bl : A.lit + (go c 0 N p).lit < W64) (a8 : W.args (if f && !ρ then 9 else 8) = W.tlo) (a1 : W.args (if ρ then 3 else 1) = A.lit)
    (s : St) (S : At W A b m0 d (go c 0 N p) s) (o : Opds W c 0 N p m0 s.m) : Run (code ρ f d) W (fun t => Final W c N p m0 t.m) (code ρ f d .done) s := by
  obtain ⟨⟨ax, cx, _, _, r10, r11, _⟩, K, ⟨hl, _⟩, _⟩ := S
  have fin := fun m => o.fin (m := m) hst ap room ⟨by omega, by omega⟩ K hl
  generalize hF : go c 0 N p = F at *
  rw [show code ρ f d .done = code ρ f false .done by cases ρ <;> cases f <;> cases d <;> rfl]
  cases ρ <;> cases f <;>
  each_goal
    simp only [Bool.false_eq_true, Bool.not_false, Bool.not_true, Bool.and_true, Bool.and_false, ite_false, ite_true] at a8 a1
    uc
    iterate 2 x1
    rw [a8]
    iterate 2 x1
    rw [a1]
    xs
    refine .ret (fin _ ?_)
    dsimp only
    rw [show s.r10 - s.ax = F.len by omega, show s.cx - A.lit = F.lit by omega, r11]

/-- From where the first tokens are read, with all registers set. -/
theorem begin_ok {p : Pos} (E : Env W A N (go c 0 N p)) (H : A.Has m0 c) (T : Tabs W m0) (hs : f = false → W.args 8 = W.tlo) (a8 : W.args (if f && !ρ then 9 else 8) = W.tlo)
    (a1 : W.args (if ρ then 3 else 1) = A.lit) (S : Sound c N p (m0 W.lo)) (hf : c.flat = f) (hd : c.delta = d)
    (u : St) (R : Regs W A u p u) (em : u.m = m0) (udx : u.dx = A.tok) (ubx : u.bx = A.ll + p.ll) (ug0 : u.g 0 = A.sym + p.sym) (u8 : u.r8 = N)
    (ug3 : u.g 3 = ones) (cst : Cst false f d W u) :
    Run (code ρ f d) W (fun t => Final W c N p m0 t.m) (.jcc (.z .r8) .done :: .i (.ld 8 .r15 ⟨.dx, none, 0, 0, .x1⟩) :: (expI ++ [.jmp .loop])) u := by
  have l := go_le c 0 N p
  have top := E.top; have room := E.room; have hst := E.st; have ap := E.apart
  have bl := E.bnd (E.lit (A.lit + (go c 0 N p).lit) 64 (by omega) (by omega)) (by decide)
  subst em
  have S' : At W A u u.m d p u := ⟨R, fun _ _ _ => rfl, S.last, fun x z => S.zero (hd.trans x) z⟩
  xj h
  · have : N = 0 := by omega
    subst this
    exact done_ok (b := u) hst ap top (by omega) (by omega) a8 a1 u S' .nil
  · have tr := E.tok A.tok 8 (by omega) (by omega)
    have bt' := E.bnd tr (by decide)
    xr (by rw [udx]; exact tr)
    refine expand_ok (k := 0) (p := p) E H l.ll l.sym (by exact ubx) (by exact ug0) (fun j hj => ?_) ug3 S'.K fun v X bx g0 X' => ?_
    · dsimp only; rw [bt_le hj, udx, Nat.zero_add, H.tok]
    · refine .jmp (loop_ok E H T hs hf hd N 0 p v (by omega) S.goods rfl (fun x => S.flat (hf.trans x))
        ⟨⟨⟨X.ax.trans R.ax, X.cx.trans R.cx, X.si.trans R.si, X.di.trans R.di, X.r10.trans R.r10, X.r11.trans R.r11, X.r12.trans R.r12, X.f2.trans R.f2, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩,
          X.m ▸ S'.K, S.last, by rw [X.m]; exact S'.zero⟩, X.dx.trans udx, X.r8.trans u8, X.g3.trans ug3, ⟨fun x => X.f3.trans (cst.f3 x), fun x y z => X.g4.trans (cst.g4 x y z)⟩, fun _ => ⟨bx, g0, X'⟩⟩
        fun b w S2 o => done_ok hst ap top (by omega) (by omega) a8 a1 w S2 (by rw [X.m] at o; exact o))

/-- Before the first tokens are read. -/
def headI (f d : Bool) : L := [.i (.arg .ax (.p 0)), .i (.arg .cx (.p 1)), .i (.arg .dx (.p 2)), .i (.arg .bx (.p 3)), .i (.arg (.g 0) (.p 4)), .i (.arg .si (.p 5)), .i (.saved .di),
  .i (.arg .r8 (.p 7)), .i (.mov .q .r12 (.i 0)), .i (.arg .r9 (.p (if f then 9 else 8)))] ++ (if f then [.i (.arg .r12 (.p 8))] else []) ++
  [.i (.ld 8 .r10 ⟨.r9, none, 0, 0, .x1⟩), .i (.add .q .r10 .r10 (.r .ax)), .i (.ld 8 .r15 ⟨.r9, none, 8, 0, .x1⟩), .i (.add .q .cx .cx (.r .r15)),
  .i (.ld 8 .r11 ⟨.r9, none, 16, 0, .x1⟩), .i (.glob .f2 0), .i (.glob .f3 1), .i (.mov .q (.g 3) (.i 72340172838076673))] ++ (if f && d then [.i (.mov .q (.g 4) (.i 32))] else [])
theorem entry_eq (f d) : code false f d .entry = headI f d ++ (.jcc (.z .r8) .done :: .i (.ld 8 .r15 ⟨.dx, none, 0, 0, .x1⟩) :: (expI ++ [.jmp .loop])) := by cases f <;> cases d <;> rfl

/-- **The loops do the operations.** -/
theorem run {bit : Nat} {p : Pos} (E : Env W A N (go c 0 N p)) (H : A.Has m0 c) (T : Tabs W m0) (G : Args W A N f bit) (S : Sound c N p (m0 W.lo)) (hf : c.flat = f) (hd : c.delta = d)
    (p0 : p.ll = 0 ∧ p.sym = 0 ∧ p.esc = 0) (hb : p.bit = bit) (b0 : f = false → bit = 0)
    (st : le m0 W.tlo 8 = p.len ∧ le m0 (W.tlo + 8) 8 = p.lit ∧ le m0 (W.tlo + 16) 8 = p.last)
    (s : St) (hm : s.m = m0) (hrt : s.rt = A.esc) : Run (code false f d) W (fun t => Final W c N p m0 t.m) (code false f d .entry) s := by
  have l := go_le c 0 N p
  obtain ⟨p1, p2, p3⟩ := p0; obtain ⟨st1, st2, st3⟩ := st
  have top := E.top; have room := E.room; have hst := E.st; have ap := E.apart
  have bl := E.bnd (E.lit (A.lit + (go c 0 N p).lit) 64 (by omega) (by omega)) (by decide)
  have bt' := E.bnd (E.tok (A.tok + N) 8 (by omega) (by omega)) (by decide)
  have l1 := l.lit; have l2 := l.len
  subst hm
  have fin := fun u => begin_ok (ρ := false) E H T (fun x => by have := G.st; rwa [x] at this) (by have := G.st; simpa using this) G.lit S hf hd u
  obtain ⟨g0, g1, g2, g3, g4, g5, g7, g8, g9⟩ := G
  rw [entry_eq]
  cases f with
  | false =>
    have b0 := b0 rfl
    simp only [Bool.false_eq_true, ite_false] at g8
    simp only [headI, Bool.false_eq_true, ite_false, Bool.false_and, List.append_nil, List.cons_append, List.nil_append]
    iterate 10 x1
    rw [g8]
    x1; rw [st1]
    iterate 2 x1
    rw [st2]
    iterate 2 x1
    rw [st3]
    iterate 3 x1
    rw [g0, g1, g2, g3, g4, g5, g7]
    refine fin _ ⟨rfl, ?_, rfl, ?_, ?_, rfl, ?_, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩ rfl rfl (by rw [p1]; rfl) (by rw [p2]; rfl) rfl rfl ⟨fun _ => rfl, fun _ h => by cases h⟩ <;> dsimp only <;> omega
  | true =>
    have g9 := g9 rfl
    simp only [ite_true] at g8
    cases d <;>
    each_goal
      simp only [headI, Bool.false_eq_true, ite_true, ite_false, Bool.and_false, Bool.and_true, List.append_nil, List.cons_append, List.nil_append]
      iterate 11 x1
      rw [g8]
      x1; rw [st1]
      iterate 2 x1
      rw [st2]
      iterate 2 x1
      rw [st3]
      xs
      rw [g0, g1, g2, g3, g4, g5, g7, g9]
      refine fin _ ⟨rfl, ?_, rfl, ?_, ?_, rfl, ?_, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩ rfl rfl (by rw [p1]; rfl) (by rw [p2]; rfl) rfl rfl ⟨fun _ => rfl, fun _ h h' => by first | (cases h'; done) | rfl⟩ <;> dsimp only <;> omega
end Minlz.Simd.ARM64
