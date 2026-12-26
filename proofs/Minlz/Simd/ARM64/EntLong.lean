import Minlz.Simd.ARM64.EntParts
/-! The NEON loops for SIMD blocks with a phrase book, or with a content in a buffer of its own: long matches. A match copies from the content, or from `dst`, or it
begins in the content and goes on at the start of `dst`; then the code copies it byte by byte. -/
namespace Minlz.Simd.ARM64
open Minlz.Asm
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {N top bk dir cl ct B : Nat} {m0 : Nat → Byte} {Q : St → Prop} {rel f d : Bool} {c : Chunk} {F : Pos} {o : O} {r : St}
variable {z n : Nat} {p : Pos} {mb : Nat → Byte}

/-! ### Copies -/
/-- Where a match copies from is in `t1` in a loop with a content, and in `r15` in the others. -/
def srcr (rel : Bool) (s : St) : Nat := if rel then s.t1 else s.r15
/-- 32 bytes of a match, from byte `r14` on. -/
def copyI (rel : Bool) : L := [.i (.add .q .r13 (if rel then .t1 else .r15) (.r .r14)), .i (.ld2 .x2 .x3 ⟨.r13, none, 0, 0, .x1⟩), .i (.add .q .r13 .r10 (.r .r14)), .i (.st2 ⟨.r13, none, 0, 0, .x1⟩ .x2 .x3)]
theorem ent_longlast_eq : ent rel f d (.longlast o) = .i (.sub .r14 .t2 (.i 32)) :: (copyI rel ++ [.i (.shl .q .r13 .t2 2), .jmp (.next o)]) := by cases rel <;> rfl
theorem ent_longloop_eq : ent rel f d (.longloop o) = .i (.add .q .r13 .r14 (.i 32)) :: .i (.cmp .q .r13 (.r .t2)) :: .jcc .ae (.longlast o) :: (copyI rel ++ [.i (.add .q .r14 .r14 (.i 32)), .jmp (.longloop o)]) := by
  cases rel <;> rfl
theorem ent_copy {κ : Lab → L} {c' : L} {s : St} {X q q' D : Nat} {h : Prop} (E : Env W A N F) (C : Cont W rel cl ct B) (hr : 0 < z ∧ z ≤ D) (cD : cl ≤ D) (hP : Agb h mb s.m (copv W cl ct B D z mb) (B + D) W.hi (B + D + q'))
    (ex : srcr rel s = X) (e10 : s.r10 = B + D) (e14 : s.r14 = q) (hq : q ≤ q') (src : From cl ct B D z q 32 (X + q)) (top : B + D + q + 32 ≤ W.hi) (hh : h → q + 32 ≤ q' + z) (hq' : B + D + q' ≤ W.hi)
    (g : ∀ m x y, Agb h mb m (copv W cl ct B D z mb) (B + D) W.hi (B + D + max q' (q + 32)) → Run κ W Q c' { s with m := m, r13 := s.r10 + s.r14, x2 := x, x3 := y, zf := none, cf := none, lf := none }) : Run κ W Q (copyI rel ++ c') s := by
  have Li := C.lies E; have base := C.base; have etop := E.top
  have rd := C.rd src (by decide) (by omega)
  have bX : X + q < 562949953421312 := by
    rcases src with ⟨_, h⟩ | ⟨_, h⟩
    · cases rel
      · have := C.none rfl; omega
      · have := (E.sep _ _ (C.ro rfl ct cl (Nat.le_refl _) (by omega)) (by omega)).1; omega
    · omega
  have hP' : Agb h mb (put s.m (s.r10 + s.r14) 32 fun j => if j < 16 then s.m (X + q + j) else s.m (X + q + 16 + (j - 16))) (copv W cl ct B D z mb) (B + D) W.hi (max (B + D + q') (s.r10 + s.r14 + 32)) :=
    hP.st (by omega) (by omega) (by omega) fun a b j hj => by
      rw [ld2_eq, show s.r10 + s.r14 + j = B + D + q + j by omega]
      exact src_ok Li base hr cD b hq' (hh a) src j hj
  have hP' := hP'.to (q' := B + D + max q' (q + 32)) (by omega)
  cases rel with
  | true =>
    have e1 : s.t1 + s.r14 = X + q := by rw [e14]; exact congrArg (· + q) ex
    simp only [copyI, ite_true, List.cons_append, List.nil_append]
    x1
    refine Run.i ?_ ?_
    · run_ok; nw; rw [e1]; exact rd
    run_next
    nw
    rw [e1]
    x1; x1
    exact g _ _ _ hP'
  | false =>
    have e1 : s.r15 + s.r14 = X + q := by rw [e14]; exact congrArg (· + q) ex
    simp only [copyI, Bool.false_eq_true, ite_false, List.cons_append, List.nil_append]
    x1
    refine Run.i ?_ ?_
    · run_ok; nw; rw [e1]; exact rd
    run_next
    nw
    rw [e1]
    x1; x1
    exact g _ _ _ hP'

/-- After a match of `n` bytes. `mb` is the memory from before, but for the word that says that a match is refused. -/
structure Midv (W : World) (A : Adrs) (r : St) (p : Pos) (cl ct B z n : Nat) (h : Prop) (mb : Nat → Byte) (s : St) : Prop where
  R : Regs (W.at B) A r p s
  r13 : s.r13 / 2 ^ 2 = n
  P : Agb h mb s.m (copv W cl ct B p.len z mb) (B + p.len) W.hi (B + p.len + n)
/-- On to where the next operation begins. -/
theorem ent_next {s : St} (hb : B + p.len + n < W64) (R : Regs (W.at B) A r p s) (h13 : s.r13 / 2 ^ 2 = n)
    (g : ∀ v : St, Regs (W.at B) A r { p with len := p.len + n } v → v.m = s.m → Run (ent rel f d) W Q (ent rel f d (.nxt o)) v) : Run (ent rel f d) W Q (ent rel f d (.next o)) s := by
  obtain ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R
  have r10 : s.r10 = B + p.len := r10
  uc
  x1
  exact .jmp (g _ ⟨ax, cx, si, di, by dsimp only; omega, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ rfl)

/-- The last 32 bytes, and how long the match was. `X` is where it copies from. -/
theorem ent_longlast {q X : Nat} (E : Env W A N F) (C : Cont W rel cl ct B) (h2 : B + p.len + n ≤ W.hi) (hr : 0 < z ∧ z ≤ p.len) (cD : cl ≤ p.len) (h32 : 32 ≤ n) (hn : n ≤ q + 32) (hq : q ≤ n) (n64 : n < 65536)
    (hX : From cl ct B p.len z 0 n X) (g : ∀ u, Midv W A r p cl ct B z n (32 ≤ z) mb u → Run (ent rel f d) W Q (ent rel f d (.next o)) u)
    (s : St) (R : Regs (W.at B) A r p s) (ht2 : s.t2 = n) (ex : srcr rel s = X) (hP : Agb (32 ≤ z) mb s.m (copv W cl ct B p.len z mb) (B + p.len) W.hi (B + p.len + q)) :
    Run (ent rel f d) W Q (ent rel f d (.longlast o)) s := by
  obtain ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R
  have etop := E.top
  rw [ent_longlast_eq]
  x1
  refine ent_copy (X := X) (q := n - 32) E C hr cD hP ex r10 (by dsimp only; omega) (by omega) (by unfold From at hX ⊢; omega) (by omega) (fun h => by omega) (by omega) fun m x y hP' => ?_
  x1
  exact .jmp (g _ ⟨⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩, by dsimp only; omega, hP'.to (by omega)⟩)

theorem ent_longloop {X : Nat} (E : Env W A N F) (C : Cont W rel cl ct B) (h2 : B + p.len + n ≤ W.hi) (hr : 0 < z ∧ z ≤ p.len) (cD : cl ≤ p.len) (n64 : n < 65536) (hX : From cl ct B p.len z 0 n X)
    (g : ∀ u, Midv W A r p cl ct B z n (32 ≤ z) mb u → Run (ent rel f d) W Q (ent rel f d (.next o)) u) :
    ∀ (x q : Nat) (s : St), n ≤ q + x → 32 ≤ q → q ≤ n → Regs (W.at B) A r p s → s.t2 = n → s.r14 = q → srcr rel s = X →
      Agb (32 ≤ z) mb s.m (copv W cl ct B p.len z mb) (B + p.len) W.hi (B + p.len + q) → Run (ent rel f d) W Q (ent rel f d (.longloop o)) s := by
  intro x
  induction x using Nat.strongRecOn with
  | _ x ih =>
  intro q s hx h32 hq R ht2 h14 ex hP
  have ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R
  have etop := E.top
  rw [ent_longloop_eq]
  x1; x1; xj h
  · exact ent_longlast (q := q) E C h2 hr cD (by omega) (by omega) hq n64 hX g _ ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ ht2 ex hP
  · have ih := ih (x - 32) (by omega) (q + 32)
    refine ent_copy (X := X) (q := q) E C hr cD hP ex r10 h14 (Nat.le_refl _) (by unfold From at hX ⊢; omega) (by omega) (fun h => by omega) (by omega) fun m x y hP' => ?_
    x1
    exact .jmp (ih _ (by omega) (by omega) (by omega) ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ ht2 (by dsimp only; omega) ex (hP'.to (by omega)))

/-! ### Across the end of the content -/
/-- A store of one byte. -/
macro "xw" : tactic => `(tactic|
  (refine Run.i ?_ ?_
   · run_ok; dsimp only [Minlz.Asm.N.ok, Wr, St.get]; omega
   run_next
   dsimp only [Minlz.Asm.N.next, St.get, St.set]
   nw))
theorem ent_crossbytes {h : Prop} (hrel : rel = true) (E : Env W A N F) (C : Cont W rel cl ct B) (Hd : Hold W top rel ct B r) (h2 : B + p.len + n ≤ W.hi) (hr : 0 < z ∧ z ≤ p.len) (cD : cl ≤ p.len)
    (hc : p.len - z < cl) (hn : cl - (p.len - z) ≤ n)
    (g : ∀ u, Regs (W.at B) A r { p with len := p.len + n } u → Agb h mb u.m (copv W cl ct B p.len z mb) (B + p.len) W.hi (B + p.len + n) → Run (ent rel f d) W Q (ent rel f d (.nxt o)) u)
    (s : St) (R : Regs (W.at B) A r p s) (ht2 : s.t2 = n) (h15 : s.r15 = B + (p.len - z)) (hs : ∀ i, ¬ (B + p.len ≤ i ∧ i < W.hi) → s.m i = mb i) :
    Run (ent rel f d) W Q (ent rel f d (.crossbytes o)) s := by
  subst hrel
  have Li := C.lies E; have base := C.base; have etop := E.top
  have cb := (E.sep _ _ (C.ro rfl ct cl (Nat.le_refl _) (by omega)) (by omega)).1
  obtain ⟨h3, hg3⟩ := Hd.rel rfl
  -- From the start of `dst` on.
  have two : ∀ (x i : Nat) (u : St), i + x = n → cl - (p.len - z) ≤ i → Regs (W.at B) A r p u → u.t2 = B + p.len + n → u.r13 = B + p.len + i → u.t1 = B + (p.len - z) + i →
      Ag mb u.m (copv W cl ct B p.len z mb) (B + p.len) W.hi (B + p.len + i) → Run (ent true f d) W Q (ent true f d (.crosstwo o)) u := by
    intro x
    induction x with
    | zero =>
      intro i u hi _ R h2 h13 h1 hP
      obtain ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R
      uc
      x1; xj h
      · uc
        x1
        exact .jmp (g _ ⟨ax, cx, si, di, by dsimp only; omega, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ ⟨hP.to (by omega), fun _ => hP.to (by omega)⟩)
      · omega
    | succ x ih =>
      intro i u hi lo R h2 h13 h1 hP
      obtain ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R
      uc
      x1; xj h
      · omega
      · x1
        xw
        refine Run.cutg (Ag.st hP ?_ ?_ ?_ ?_) ?_
        · omega
        · omega
        · omega
        · intro j hj
          rw [byte_le _ _ hj, h1, h13]
          exact src_ok (w := 1) Li base hr cD hP (by omega) (by omega) (.inr ⟨rfl, by omega⟩) j hj
        intro m1 hP1
        exact .jmp (ih (i + 1) _ (by omega) (by omega) ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ h2 (by dsimp only; omega) (by dsimp only; omega) (hP1.to (by omega)))
  -- From the content.
  have one : ∀ (x i : Nat) (u : St), i + (x + 1) = cl - (p.len - z) → Regs (W.at B) A r p u → u.t2 = B + p.len + n → u.r13 = B + p.len + i → u.t1 = ct + (p.len - z) + i → u.r14 = x + 1 →
      Ag mb u.m (copv W cl ct B p.len z mb) (B + p.len) W.hi (B + p.len + i) → Run (ent true f d) W Q (ent true f d (.crossone o)) u := by
    intro x
    induction x with
    | zero =>
      intro i u hi R h2 h13 h1 h14 hP
      obtain ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R
      have eg : u.g 3 = W.lo := by rw [hg]; exact hg3
      uc
      xr (by rw [h1]; exact C.ro rfl _ _ (by omega) (by omega))
      xw
      refine Run.cutg (Ag.st hP ?_ ?_ ?_ ?_) ?_
      · omega
      · omega
      · omega
      · intro j hj
        rw [byte_le _ _ hj, h1, h13]
        exact src_ok (w := 1) Li base hr cD hP (by omega) (by omega) (.inl ⟨rfl, by omega⟩) j hj
      intro m1 hP1
      x1; xj h
      · omega
      · x1
        exact .jmp (two (n - (i + 1)) (i + 1) _ (by omega) (by omega) ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ h2 (by dsimp only; omega) (by dsimp only; omega) (hP1.to (by omega)))
    | succ x ih =>
      intro i u hi R h2 h13 h1 h14 hP
      obtain ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R
      uc
      xr (by rw [h1]; exact C.ro rfl _ _ (by omega) (by omega))
      xw
      refine Run.cutg (Ag.st hP ?_ ?_ ?_ ?_) ?_
      · omega
      · omega
      · omega
      · intro j hj
        rw [byte_le _ _ hj, h1, h13]
        exact src_ok (w := 1) Li base hr cD hP (by omega) (by omega) (.inl ⟨rfl, by omega⟩) j hj
      intro m1 hP1
      x1; xj h
      · exact ih (i + 1) _ (by omega) ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ h2 (by dsimp only; omega) (by dsimp only; omega) (by dsimp only; omega) (hP1.to (by omega))
      · omega
  obtain ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R
  have eg : s.g 3 = W.lo := by rw [hg]; exact hg3
  have ef : s.f3 = (ct + 18446744073709551616 - B) % 18446744073709551616 := f3.trans h3
  have e10 : s.r10 = B + p.len := r10
  uc
  iterate 4 x1
  exact .jmp (one (cl - 1 - (p.len - z)) 0 _ (by omega) ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ (by dsimp only; omega) (by dsimp only; omega) (by dsimp only; omega) (by dsimp only; omega)
    ⟨fun _ _ _ => by omega, hs⟩)

/-! ### A long match -/
theorem ent_longl_eq : ent rel f d (longl f o) = .i (.ldp 1 .t2 .di 1) :: .i (.add .q .t2 .t2 (.i 33)) :: .i (.add .q .r14 .r10 (.r .t2)) :: .i (.sub .r14 .r14 (.i 96)) :: .i (.cmp .q .r14 (.r (.g 4))) :: .jcc .a .past ::
    ((if rel then [.i (.sub .r14 (.g 3) (.r .r15)), .i (.sub .r14 .r14 (.i 1)), .i (.cmp .q .r14 (.r .t2)), .jcc .b (.crossbytes o)] else []) ++ [.i (.mov .q .r14 (.i 32)), .jmp (.longloop o)]) := by
  cases rel <;> cases f <;> cases d <;> rfl
/-- The rest of a long match: the loop stops and reports an error if it ends after `top`. Its first 32 bytes are written, unless it goes over the end of the content. -/
theorem ent_longok {q0 : Nat} (E : Env W A N F) (H : A.Has m0 c) (I : Again W A N bk dir rel B) (C : Cont W rel cl ct B) (Hd : Hold W top rel ct B r) (h3 : p.esc < F.esc)
    (fit : p.len + (33 + (c.esc p.esc).toNat) ≤ top → B + p.len + (33 + (c.esc p.esc).toNat) ≤ W.hi) (h2 : B + p.len + 32 ≤ W.hi) (ks : Still W m0 mb) (hr : 0 < z ∧ z ≤ p.len) (cD : cl ≤ p.len)
    (gd : top < p.len + (33 + (c.esc p.esc).toNat) → ∀ u : St, Regs (W.at B) A r { p with esc := p.esc + 1 } u → bad W u.m = 1 → Run (ent rel f d) W Q (ent rel f d .done) u)
    (g : p.len + (33 + (c.esc p.esc).toNat) ≤ top → ∀ u, Regs (W.at B) A r { p with esc := p.esc + 1, len := p.len + (33 + (c.esc p.esc).toNat) } u →
      Agb (32 ≤ z) mb u.m (copv W cl ct B p.len z mb) (B + p.len) W.hi (B + p.len + (33 + (c.esc p.esc).toNat)) → Run (ent rel f d) W Q (ent rel f d (.nxt o)) u)
    (s : St) (R : Regs (W.at B) A r p s) (h15 : s.r15 = B + (p.len - z))
    (h0 : (q0 = 32 ∧ Src cl ct B p.len z (srcr rel s)) ∨ (rel = true ∧ p.len - z < cl ∧ cl - 1 - (p.len - z) < 33))
    (hP : Agb (32 ≤ z) mb s.m (copv W cl ct B p.len z mb) (B + p.len) W.hi (B + p.len + q0)) : Run (ent rel f d) W Q (ent rel f d (longl f o)) s := by
  obtain ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R
  have etop := E.top; have st := E.st; have lo := I.lo; have base := C.base
  have ge := E.esc (A.esc + p.esc) 1 (by omega) (by omega)
  have be := E.bnd ge (by decide)
  have b1 := (c.esc p.esc).isLt
  have g4' : s.g 4 + 96 = B + top := by rw [hg]; exact Hd.g4
  have e10 : s.r10 = B + p.len := r10
  rw [ent_longl_eq]
  xr (by rw [di]; exact ge)
  rw [show le s.m s.di 1 = (c.esc p.esc).toNat by rw [di, (ks.ag E hP.1 (by omega) (Nat.le_refl _)).le ge, le_one, H.esc]]
  generalize (c.esc p.esc).toNat = b at *
  xs
  xj h
  · rw [show ent rel f d .past = ent false false false .past by cases rel <;> cases f <;> cases d <;> rfl]
    uc
    x1; x1
    rw [I.st]
    x1
    exact .jmp (gd (by omega) _ ⟨ax, cx, si, by dsimp only; omega, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ le_put)
  · have ht : p.len + (33 + b) ≤ top := by omega
    have ft := fit ht
    have rest : ¬ (p.len - z < cl ∧ cl - 1 - (p.len - z) < 33 + b) → ∀ u : St, Regs (W.at B) A r { p with esc := p.esc + 1 } u → u.t2 = 33 + b → srcr rel u = srcr rel s → u.m = s.m →
        Run (ent rel f d) W Q [.i (.mov .q .r14 (.i 32)), .jmp (.longloop o)] u := by
      intro nc u R u2 u1 em
      obtain ⟨rfl, hS⟩ : q0 = 32 ∧ Src cl ct B p.len z (srcr rel s) := h0.resolve_right (by omega)
      have ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R
      x1
      refine .jmp (ent_longloop (X := srcr rel s) (n := 33 + b) (z := z) (p := { p with esc := p.esc + 1 }) (mb := mb) E C ft hr cD (by omega) (hS.from (q := 0) (by omega)) (fun v M => ?_) (33 + b) 32 _ (by omega) (by omega) (by omega)
        ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ u2 rfl u1 (em ▸ hP))
      exact ent_next (p := { p with esc := p.esc + 1 }) (n := 33 + b) (by dsimp only; omega) M.R M.r13 fun w Rw ew => g ht w Rw (ew ▸ M.P)
    cases rel with
    | false =>
      have c0 := C.none rfl
      simp only [Bool.false_eq_true, ite_false, List.nil_append]
      exact rest (by omega) _ ⟨ax, cx, si, by dsimp only; omega, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ (by dsimp only; omega) rfl rfl
    | true =>
      have c0 := C.some rfl
      have eg : s.g 3 = W.lo := by rw [hg]; exact (Hd.rel rfl).2
      simp only [ite_true, List.cons_append, List.nil_append]
      iterate 3 x1
      xj h'
      · have hc : p.len - z < cl ∧ cl - 1 - (p.len - z) < 33 + b := by omega
        exact ent_crossbytes (p := { p with esc := p.esc + 1 }) (mb := mb) (n := 33 + b) (h := 32 ≤ z) rfl E C Hd ft hr cD hc.1 (by dsimp only; omega) (fun u R P => g ht u R P) _
          ⟨ax, cx, si, by dsimp only; omega, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ (by dsimp only; omega) h15 hP.1.same
      · exact rest (by omega) _ ⟨ax, cx, si, by dsimp only; omega, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ (by dsimp only; omega) rfl rfl
end Minlz.Simd.ARM64
