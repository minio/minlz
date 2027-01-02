import Minlz.Simd.AMD64.EntParts
/-! The AVX2 loops for SIMD blocks with a phrase book, or with a content in a buffer of its own: long matches. A match copies from the content, or from `dst`, or it
begins in the content and goes on at the start of `dst`; then the code copies it byte by byte. -/
namespace Minlz.Simd.AMD64
open Minlz.Asm
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {N top lim bk dir cl ct B : Nat} {m0 : Nat → Byte} {Q : St → Prop} {rel f d : Bool} {c : Chunk} {F : Pos}
variable {k r n : Nat} {p : Pos} {mb : Nat → Byte}

/-! ### Copies -/
/-- A load of 32 bytes at `X`, and their store at `Y`. -/
theorem copy_ok {κ : Lab → L} {c' : L} {s : St} {X Y D q : Nat} {h : Prop} {G : Nat → Byte} (hP : Agb h mb s.m G D W.hi q) (ex : (s.ax + s.r15) % W64 = X) (ey : s.ax + s.bp = Y)
    (hi : W.hi < 281474976710656) (rd : Rd W X 32) (l : W.lo ≤ D) (h1 : D ≤ Y) (h2 : Y + 32 ≤ W.hi) (h3 : Y ≤ q) (v : h → Ag mb s.m G D W.hi q → ∀ j, j < 32 → s.m (X + j) = G (Y + j))
    (g : ∀ m x, Agb h mb m G D W.hi (max q (Y + 32)) → Run κ W Q c' { s with m := m, x0 := x }) :
    Run κ W Q (.i (.ldy .x0 ⟨.ax, some .r15, 0, 0, .x1⟩) :: .i (.sty ⟨.ax, some .bp, 0, 0, .x1⟩ .x0) :: c') s := by
  have e1 : ((((s.ax + s.r15 : Nat) : Int) - ((0 : Nat) : Int)) % 18446744073709551616).toNat = X := by omega
  refine Run.i ?_ ?_
  · run_ok; nw; rw [e1]; exact rd
  run_next
  nw
  rw [e1]
  x1
  have hP' : Agb h mb (put s.m (s.ax + s.bp) 32 fun j => s.m (X + j)) G D W.hi (max q (s.ax + s.bp + 32)) :=
    hP.st (by omega) (by omega) (by omega) fun a b j hj => by rw [ey]; exact v a b j hj
  exact g _ _ (by rw [← ey]; exact hP')

/-- After a match of `n` bytes, `q` of them written. `mb` is the memory from before, but for the word that says that a match is refused. -/
structure Midv (W : World) (A : Adrs) (N k : Nat) (p : Pos) (cl ct B r n q : Nat) (b : Prop) (mb : Nat → Byte) (s : St) : Prop where
  R : Regs (W.at B) A N k p s
  r12 : s.r12 = n
  P : Agb b mb s.m (copv W cl ct B p.len r mb) (B + p.len) W.hi (B + p.len + q)

/-- `X` is where the match copies from, for the first `n` bytes. -/
theorem ent_longloop {Z X : Nat} (E : Env W A N F) (C : Cont W rel cl ct B) (h2 : B + p.len + Z ≤ W.hi) (hr : 0 < r ∧ r ≤ p.len) (cD : cl ≤ p.len) (hX : From cl ct B p.len r 0 Z X)
    (g : ∀ u, (u.ax + u.r14) % W64 = X → Midv W A N k p cl ct B r n Z (32 ≤ r) mb u → Run (ent rel f d) W Q (ent rel f d .longlast) u) :
    ∀ (x q : Nat) (s : St), s.r13 = x → 0 < x → (s.ax + s.r14) % W64 = X → Midv W A N k p cl ct B r n q (32 ≤ r) mb s → 32 ≤ q → q + 32 * x = Z → (s.ax + s.r15) % W64 = X + q → s.bp = p.len + q →
      Run (ent rel f d) W Q (ent rel f d .longloop) s := by
  have Li := C.lies E; have base := C.base; have etop := E.top
  intro x
  induction x with
  | zero => intro _ _ _ h; omega
  | succ x ih =>
  intro q s h13 _ h14 L h32 hx h15 hbp
  obtain ⟨⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩, r12, hP⟩ := L
  have ea : s.ax = B := ax
  have hX' : From cl ct B p.len r q 32 (X + q) := by unfold From at hX ⊢; omega
  have rd := C.rd hX' (by decide) (by omega)
  have bX : X + q + 32 < 562949953421312 := by
    each_goal
      rcases hX' with ⟨_, h⟩ | ⟨_, h⟩
      · cases rel
        · have := C.none rfl; omega
        · have := (E.sep _ _ (C.ro rfl ct cl (Nat.le_refl _) (by omega)) (by omega)).1; omega
      · omega
  uc
  refine copy_ok hP h15 (Y := B + p.len + q) (by omega) etop.1 rd (by omega) (by omega) (by omega) (Nat.le_refl _) (fun h hA => src_ok Li base hr cD hA (by omega) (by omega) hX') fun m1 x1' hP1 => ?_
  xs; xj h
  · exact ih (q + 32) _ (by dsimp only; omega) (by omega) h14 ⟨⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩, r12, hP1.to (by omega)⟩ (by omega) (by omega) (by dsimp only; omega) (by dsimp only; omega)
  · exact .jmp (g _ h14 ⟨⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩, r12, hP1.to (by omega)⟩)

/-- The rest of a long match, 32 bytes at a time. -/
def restI : L := [.i (.mov .q .r13 (.r .r12)), .i (.subs .r13 .r13 (.i 33)), .i (.avx2 (.shr .r13 5)), .i (.lea .q .r15 ⟨.r14, none, 32, 0, .x1⟩), .i (.lea .q .bp ⟨.r10, none, 32, 0, .x1⟩),
  .jcc .e .longlast, .jmp .longloop]
theorem ent_rest {X : Nat} (E : Env W A N F) (C : Cont W rel cl ct B) (h2 : B + p.len + n ≤ W.hi) (hn : 33 ≤ n) (hr : 0 < r ∧ r ≤ p.len) (cD : cl ≤ p.len) (hX : From cl ct B p.len r 0 n X)
    (g : ∀ u, Midv W A N k p cl ct B r n n (32 ≤ r) mb u → Run (ent rel f d) W Q (ent rel f d .next) u)
    (s : St) (h14 : (s.ax + s.r14) % W64 = X) (M : Midv W A N k p cl ct B r n 32 (32 ≤ r) mb s) (b14 : s.r14 < W64) : Run (ent rel f d) W Q restI s := by
  have Li := C.lies E; have base := C.base; have etop := E.top
  have bX : X + n < 562949953421312 := by
    each_goal
      rcases hX with ⟨_, h⟩ | ⟨_, h⟩
      · cases rel
        · have := C.none rfl; omega
        · have := (E.sep _ _ (C.ro rfl ct cl (Nat.le_refl _) (by omega)) (by omega)).1; omega
      · omega
  have last : ∀ u : St, (u.ax + u.r14) % W64 = X → Midv W A N k p cl ct B r n (32 + 32 * ((n - 33) / 32)) (32 ≤ r) mb u → Run (ent rel f d) W Q (ent rel f d .longlast) u := by
    each_goal
      intro u u14 M
      obtain ⟨⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩, r12, hP⟩ := M
      have ea : u.ax = B := ax
      have e10 : u.r10 = p.len := r10
      have hX' : From cl ct B p.len r (n - 32) 32 (X + (n - 32)) := by unfold From at hX ⊢; omega
      uc
      x1; x1
      refine copy_ok hP (X := X + (n - 32)) (by dsimp only; omega) (Y := B + p.len + (n - 32)) (by dsimp only; omega) etop.1 (C.rd hX' (by decide) (by omega)) (by omega) (by omega) (by omega) (by omega)
        (fun h hA => src_ok Li base hr cD hA (by omega) (by omega) hX') fun m1 x1' hP1 => ?_
      exact .jmp (g _ ⟨⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩, r12, hP1.to (by omega)⟩)
  obtain ⟨⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩, r12, hP⟩ := M
  have ea : s.ax = B := ax
  have e10 : s.r10 = p.len := r10
  unfold restI
  xs; xj h'
  · exact last _ h14 ⟨⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩, r12, hP.to (by omega)⟩
  · refine .jmp (ent_longloop (n := n) (Z := 32 + 32 * ((n - 33) / 32)) E C (by omega) hr cD (by unfold From at hX ⊢; omega) last ((n - 33) / 32) 32 _ (by dsimp only; omega) (by omega) h14
      ⟨⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩, r12, hP⟩ (by omega) (by omega) ?_ ?_) <;> dsimp only <;> omega

/-! ### Across the end of the content -/
theorem ent_crossbytes {h : Prop} (hrel : rel = true) (E : Env W A N F) (C : Cont W rel cl ct B) (S : Slots W rel top lim bk dir cl ct B) (h2 : B + p.len + n ≤ W.hi) (hr : 0 < r ∧ r ≤ p.len) (cD : cl ≤ p.len)
    (hc : p.len - r < cl) (hn : cl - (p.len - r) ≤ n)
    (g : ∀ u, Regs (W.at B) A N k { p with len := p.len + n } u → Agb h mb u.m (copv W cl ct B p.len r mb) (B + p.len) W.hi (B + p.len + n) → Run (ent rel f d) W Q (ent rel f d .next2) u)
    (s : St) (R : Regs (W.at B) A N k p s) (h12 : s.r12 = n) (h14 : (s.ax + s.r14) % W64 = ct + (p.len - r)) (h15 : s.r15 = cl - 1 - (p.len - r))
    (hs : ∀ i, ¬ (B + p.len ≤ i ∧ i < W.hi) → s.m i = mb i) : Run (ent rel f d) W Q (ent rel f d .crossbytes) s := by
  subst hrel
  have Li := C.lies E; have base := C.base; have etop := E.top
  have cb := (E.sep _ _ (C.ro rfl ct cl (Nat.le_refl _) (by omega)) (by omega)).1
  -- From the start of `dst` on.
  have two : ∀ (x i : Nat) (u : St), i + x = n → cl - (p.len - r) ≤ i → Regs (W.at B) A N k p { u with r10 := p.len } → u.r12 = B + p.len + n → u.r10 = B + p.len + i → u.r14 = B + (p.len - r) + i →
      Ag mb u.m (copv W cl ct B p.len r mb) (B + p.len) W.hi (B + p.len + i) → Run (ent true f d) W Q (ent true f d .crossb2) u := by
    each_goal
      intro x
      induction x with
      | zero =>
        intro i u hi _ R h12 h10 h14 hP
        obtain ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ := R
        have ea : u.ax = B := ax
        uc
        x1; xj h
        · uc
          x1; x1
          exact .jmp (g _ ⟨ax, cx, dx, bx, si, di, r8, r9, by dsimp only; omega, r11, rt, kp⟩ ⟨hP.to (by omega), fun _ => hP.to (by omega)⟩)
        · omega
      | succ x ih =>
        intro i u hi lo R h12 h10 h14 hP
        obtain ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ := R
        uc
        x1; xj h
        · omega
        · x1
          x1
          refine Run.cutg (Ag.st hP ?_ ?_ ?_ ?_) ?_
          · omega
          · omega
          · omega
          · intro j hj
            rw [byte_le _ _ hj, h14, h10]
            exact src_ok (w := 1) Li base hr cD hP (by omega) (by omega) (.inr ⟨rfl, by omega⟩) j hj
          intro m1 hP1
          x1; x1
          exact .jmp (ih (i + 1) _ (by omega) (by omega) ⟨ax, cx, dx, bx, si, di, r8, r9, rfl, r11, rt, kp⟩ h12 (by dsimp only; omega) (by dsimp only; omega) (hP1.to (by omega)))
  -- From the content.
  have one : ∀ (x i : Nat) (u : St), i + (x + 1) = cl - (p.len - r) → Regs (W.at B) A N k p { u with r10 := p.len } → u.r12 = B + p.len + n → u.r10 = B + p.len + i → u.r14 = ct + (p.len - r) + i →
      u.r15 = x + 1 → Ag mb u.m (copv W cl ct B p.len r mb) (B + p.len) W.hi (B + p.len + i) → Run (ent true f d) W Q (ent true f d .crossb1) u := by
    each_goal
      intro x
      induction x with
      | zero =>
        intro i u hi R h12 h10 h14 h15 hP
        obtain ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ := R
        have ea : u.ax = B := ax
        have e1 := ((S.at kp).2.2.2.2 rfl).2.1
        have e1 : u.f1 = cl - 1 := e1
        uc
        xr (by rw [h14]; exact C.ro rfl _ _ (by omega) (by omega))
        x1
        refine Run.cutg (Ag.st hP ?_ ?_ ?_ ?_) ?_
        · omega
        · omega
        · omega
        · intro j hj
          rw [byte_le _ _ hj, h14, h10]
          exact src_ok (w := 1) Li base hr cD hP (by omega) (by omega) (.inl ⟨rfl, by omega⟩) j hj
        intro m1 hP1
        iterate 3 x1
        xj h
        · omega
        · x1; x1
          exact .jmp (two (n - (i + 1)) (i + 1) _ (by omega) (by omega) ⟨ax, cx, dx, bx, si, di, r8, r9, rfl, r11, rt, kp⟩ h12 (by dsimp only; omega) (by dsimp only; omega) (hP1.to (by omega)))
      | succ x ih =>
        intro i u hi R h12 h10 h14 h15 hP
        obtain ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ := R
        uc
        xr (by rw [h14]; exact C.ro rfl _ _ (by omega) (by omega))
        x1
        refine Run.cutg (Ag.st hP ?_ ?_ ?_ ?_) ?_
        · omega
        · omega
        · omega
        · intro j hj
          rw [byte_le _ _ hj, h14, h10]
          exact src_ok (w := 1) Li base hr cD hP (by omega) (by omega) (.inl ⟨rfl, by omega⟩) j hj
        intro m1 hP1
        iterate 3 x1
        xj h
        · exact ih (i + 1) _ (by omega) ⟨ax, cx, dx, bx, si, di, r8, r9, rfl, r11, rt, kp⟩ h12 (by dsimp only; omega) (by dsimp only; omega) (by dsimp only; omega) (hP1.to (by omega))
        · omega
  obtain ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ := R
  have ea : s.ax = B := ax
  uc
  iterate 4 x1
  exact .jmp (one (cl - 1 - (p.len - r)) 0 _ (by omega) ⟨ax, cx, dx, bx, si, di, r8, r9, rfl, r11, rt, kp⟩ (by dsimp only; omega) (by dsimp only; omega) (by dsimp only; omega) (by dsimp only; omega)
    ⟨fun _ _ _ => by omega, hs⟩)

/-! ### A long match -/
/-- Where a match copies from, as `r14` has it: counted from where the output would begin, modulo 2^64. -/
def At14 (cl ct B D r x : Nat) : Prop := (D - r < cl ∧ (B + x) % W64 = ct + (D - r) ∧ x < W64) ∨ (cl ≤ D - r ∧ x = D - r)

/-- The rest of a long match: the loop stops and reports an error if it ends after `top`. Its first 32 bytes are written, unless it goes over the end of the content. -/
theorem ent_longok {q0 : Nat} (E : Env W A N F) (H : A.Has m0 c) (S : Slots W rel top lim bk dir cl ct B) (C : Cont W rel cl ct B) (tb : top < 4611686018427387905) (h3 : p.esc < F.esc)
    (fit : p.len + (33 + (c.esc p.esc).toNat) ≤ top → B + p.len + (33 + (c.esc p.esc).toNat) ≤ W.hi) (h2 : B + p.len + 32 ≤ W.hi) (ks : Still W m0 mb) (hr : 0 < r ∧ r ≤ p.len) (cD : cl ≤ p.len)
    (gd : top < p.len + (33 + (c.esc p.esc).toNat) → ∀ u : St, bad W u.m = 1 → u.cx = A.lit + p.lit → u.dx = A.tok + k → W.keep u.slots u.f0 u.f1 → Run (ent rel f d) W Q (ent rel f d .done) u)
    (g : p.len + (33 + (c.esc p.esc).toNat) ≤ top → ∀ u, Regs (W.at B) A N k { p with esc := p.esc + 1, len := p.len + (33 + (c.esc p.esc).toNat) } u →
      Agb (32 ≤ r) mb u.m (copv W cl ct B p.len r mb) (B + p.len) W.hi (B + p.len + (33 + (c.esc p.esc).toNat)) → Run (ent rel f d) W Q (ent rel f d .next2) u)
    (s : St) (R : Regs (W.at B) A N k p s) (h13 : s.r13 = r) (h14 : At14 cl ct B p.len r s.r14) (h0 : q0 = 32 ∨ (p.len - r < cl ∧ cl - 1 - (p.len - r) < 33))
    (hP : Agb (32 ≤ r) mb s.m (copv W cl ct B p.len r mb) (B + p.len) W.hi (B + p.len + q0)) : Run (ent rel f d) W Q (ent rel f d .longok) s := by
  obtain ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ := R
  have etop := E.top; have st := E.st; have base := C.base
  have ge := E.esc (A.esc + p.esc) 1 (by omega) (by omega)
  have be := E.bnd ge (by decide)
  have b1 := (c.esc p.esc).isLt
  obtain ⟨s2, s3, s4, s5, sr⟩ := S.at kp; have lm := S.lim
  have ea : s.ax = B := ax
  have e10 : s.r10 = p.len := r10
  have esc : le s.m s.rt 1 = (c.esc p.esc).toNat := by rw [show s.rt = _ from rt, (ks.ag E hP.1 (by omega) (Nat.le_refl _)).le ge, le_one, H.esc]
  have past : top < p.len + (33 + (c.esc p.esc).toNat) → ∀ u : St, u.g 2 = W.tlo → u.cx = A.lit + p.lit → u.dx = A.tok + k → W.keep u.slots u.f0 u.f1 → Run (ent rel f d) W Q (ent rel f d .past) u := by
    each_goal
      intro h u e2 cx dx kp
      uc
      x1
      rw [e2]
      x1
      exact .jmp (gd h _ le_put cx dx kp)
  have rest : p.len + (33 + (c.esc p.esc).toNat) ≤ top → ¬ (p.len - r < cl ∧ cl - 1 - (p.len - r) < 33 + (c.esc p.esc).toNat) → ∀ u : St, Regs (W.at B) A N k { p with esc := p.esc + 1 } u →
      u.r12 = 33 + (c.esc p.esc).toNat → u.r14 = s.r14 → u.m = s.m → Run (ent rel f d) W Q restI u := by
    each_goal
      intro ht nc u R u12 u14 em
      have ft := fit ht
      obtain rfl : q0 = 32 := h0.resolve_right (by omega)
      have ua : u.ax = B := R.ax
      have hX : From cl ct B p.len r 0 (33 + (c.esc p.esc).toNat) ((B + s.r14) % W64) := by
        unfold From
        rcases h14 with ⟨a, b, c⟩ | ⟨a, b⟩
        · exact .inl ⟨by omega, by omega⟩
        · exact .inr ⟨by omega, by omega⟩
      refine ent_rest (p := { p with esc := p.esc + 1 }) (mb := mb) E C ft (by omega) hr cD hX (fun v M => ?_) u (by rw [ua, u14]) ⟨R, u12, em ▸ hP⟩ (by rcases h14 with ⟨_, _, c⟩ | ⟨_, b⟩ <;> omega)
      obtain ⟨⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩, v12, hP⟩ := M
      have e10 : v.r10 = p.len := r10
      uc
      x1
      exact .jmp (g ht _ ⟨ax, cx, dx, bx, si, di, r8, r9, by dsimp only; omega, r11, rt, kp⟩ hP)
  generalize hb : (c.esc p.esc).toNat = b at *
  cases rel with
  | false =>
    each_goal
      have c0 := C.none rfl
      show Run _ _ _ (.i (.saved .r12) :: .i (.ld 1 .r13 ⟨.r12, none, 0, 0, .x1⟩) :: .i (.inc .q .r12) :: .i (.result (.r .r12)) :: .i (.lea .q .r12 ⟨.r13, none, 33, 0, .x1⟩) ::
        .i (.lea .q .r13 ⟨.r10, some .r12, 0, 96, .x1⟩) :: .i (.cmp .q .r13 (.r (.g 5))) :: .jcc .gt .past :: restI) s
      x1
      xr (by rw [rt]; exact ge)
      rw [esc]
      xs
      xj h
      · exact past (by omega) _ s2 cx dx kp
      · exact rest (by omega) (by omega) _ ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, by dsimp only; omega, kp⟩ (by dsimp only; omega) rfl rfl
  | true =>
    each_goal
      have c0 := C.some rfl
      obtain ⟨f0, f1, t2⟩ := sr rfl
      have cb := (E.sep _ _ (C.ro rfl ct cl (Nat.le_refl _) (by omega)) (by omega)).1
      show Run _ _ _ (.i (.mov .q .r15 (.r .f1)) :: .i (.subs .r15 .r15 (.r .r10)) :: .i (.add .q .r15 .r15 (.r .r13)) :: .i (.saved .r12) :: .i (.ld 1 .r13 ⟨.r12, none, 0, 0, .x1⟩) :: .i (.inc .q .r12) ::
        .i (.result (.r .r12)) :: .i (.lea .q .r12 ⟨.r13, none, 33, 0, .x1⟩) :: .i (.lea .q .r13 ⟨.r10, some .r12, 0, 96, .x1⟩) :: .i (.cmp .q .r13 (.r (.g 5))) :: .jcc .gt .past ::
        .i (.cmp .q .r15 (.r .r12)) :: .jcc .b .crossbytes :: restI) s
      iterate 4 x1
      xr (by rw [rt]; exact ge)
      rw [esc]
      xs
      xj h
      · exact past (by omega) _ s2 cx dx kp
      · have ht : p.len + (33 + b) ≤ top := by omega
        have ft := fit ht
        x1; xj h'
        · have hc : p.len - r < cl ∧ cl - 1 - (p.len - r) < 33 + b := by omega
          refine ent_crossbytes (p := { p with esc := p.esc + 1 }) (mb := mb) (n := 33 + b) (h := 32 ≤ r) rfl E C S ft hr cD hc.1 (by dsimp only; omega) (fun u R P => g ht u R P) _
            ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, by dsimp only; omega, kp⟩ (by dsimp only; omega) ?_ (by dsimp only; omega) hP.1.same
          rcases h14 with ⟨_, b, _⟩ | ⟨a, _⟩
          · dsimp only; rw [ea]; exact b
          · omega
        · exact rest ht (by omega) _ ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, by dsimp only; omega, kp⟩ (by dsimp only; omega) rfl rfl
end Minlz.Simd.AMD64
