import Minlz.Simd.ARM64.Split
/-! The NEON loops that find out themselves whether there is room: the walk over the operations that are done already. -/
namespace Minlz.Simd.ARM64
open Minlz.Asm Minlz.Simd.Run
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {L : Lens} {C n k0 : Nat} {m0 : Nat → Byte} {f d : Bool} {p : Pos} {c : Chunk} {Q : St → Prop}

set_option maxHeartbeats 3000000 in
/-- One operation of those before `k0`. -/
theorem before_ok (E : Run.Env W m0 A L C n k0) (H : A.Has m0 c) (T : Tabs W m0) (v : Valid c n) (Z : Fits W L c n) (h' : k0 ≤ n) (hp : p.len ≤ W.hi - W.lo) (big : (upto c n).len < 2305843009213693952) {B i : Nat}
    (hB : (upto c n).lit ≤ B) (hB' : B < 2305843009213693952)
    (k : ∀ s, Fx W A C k0 p s → Hd (upto c k0) s → Tl c p k0 n s → s.t2 + (upto c k0).lit = B → s.m = m0 → Asm.Run (code true true d) W Q (code true true d .headdone) s) :
    i < k0 → (i + 1 < k0 → ∀ s, s.ax = i + 1 → Fx W A C k0 p s → Hd (upto c (i + 1)) s → Ptrs A s → Tl c p (i + 1) n s → s.t2 + (upto c (i + 1)).lit = B → s.m = m0 →
      Asm.Run (code true true d) W Q (code true true d .headloop) s) → ∀ s, s.ax = i → Fx W A C k0 p s → Hd (upto c i) s → Ptrs A s → Tl c p i n s → s.t2 + (upto c i).lit = B → s.m = m0 →
      Asm.Run (code true true d) W Q (code true true d .headloop) s := by
  obtain ⟨t1, t2, t3⟩ := E.top; obtain ⟨w1, w2, w3, w4, w5, w6⟩ := E.ends
  obtain ⟨z1, z2, z3, z4, z5⟩ := Z
  intro hi ih s ax X Y P R hB1 hm
  obtain ⟨x1', x2, x3, x4, x5, x6, x7, x8⟩ := X
  obtain ⟨y1, y2, y3, y4⟩ := Y
  obtain ⟨p1, p2, p3⟩ := P
  obtain ⟨r1, r2, r3, r4, r5, r6⟩ := R
  have g : Good c i (upto c i) := v.goods ⟨rfl, rfl, rfl, rfl⟩ (by omega)
  have gt := g.tok
  have u := upto_le (c := c) (show i + 1 ≤ n by omega)
  have u1 := u.ll; have u2 := u.sym; have u3 := u.esc; have u4 := u.bit; have u6 := u.len; have u7 := u.lit
  have lc := litLen_cases g; have mc := matchLen_cases (c := c) (q := upto c i) gt
  dsimp only at lc
  have hs := g.sym
  have e1 : (upto c (i + 1)).ll = (upto c i).ll + (c.tok i).toNat / 2 % 2 := by rw [upto_succ]; rfl
  have e2 : (upto c (i + 1)).sym = if (c.tok i).toNat % 2 = 1 then (upto c i).sym else (upto c i).sym + 1 := by rw [upto_succ]; rfl
  have e3 : (upto c (i + 1)).esc = (matchLen c (c.tok i).toNat (upto c i)).2 := by rw [upto_succ]; rfl
  have e4 : (upto c (i + 1)).bit = if (c.tok i).toNat % 2 = 1 then (upto c i).bit else (upto c i).bit + symBits (c.sym (upto c i).sym).toNat := by rw [upto_succ]; rfl
  have e5 : (upto c (i + 1)).len = (upto c i).len + (litLen c (c.tok i).toNat (upto c i)).1 + (matchLen c (c.tok i).toNat (upto c i)).1 := by rw [upto_succ]; rfl
  have e6 : (upto c (i + 1)).lit = (upto c i).lit + (litLen c (c.tok i).toNat (upto c i)).1 := by rw [upto_succ]; rfl
  generalize ht : (c.tok i).toNat = t at *
  have next : ∀ s, s.ax = i → Fx W A C k0 p s → Hd (upto c (i + 1)) s → Ptrs A s → Tl c p (i + 1) n s → s.t2 + (upto c (i + 1)).lit = B → s.m = m0 →
      Asm.Run (code true true d) W Q (code true true d .headnext) s := by
    intro s ax X Y P R hB hm
    have x7 := X.g1
    show Asm.Run (code true true d) _ _ [.i (.add .q .ax .ax (.i 1)), .i (.cmp .q .ax (.r (.g 1))), .jcc .b .headloop, .jmp .headdone] s
    x1; x1; xj h1
    · exact ih (by omega) _ (by dsimp only; omega) ⟨X.f2, X.si, X.dx, X.r10, X.cx, X.r11, X.g1, X.g3⟩ ⟨Y.f3, Y.f0, Y.f1, Y.f4⟩ ⟨P.r13, P.r14, P.g4⟩ ⟨R.r8, R.bx, R.g0, R.di, R.r12, R.g2⟩ hB hm
    · have e : i + 1 = k0 := by omega
      subst e
      exact .jmp (k _ ⟨X.f2, X.si, X.dx, X.r10, X.cx, X.r11, X.g1, X.g3⟩ ⟨Y.f3, Y.f0, Y.f1, Y.f4⟩ ⟨R.r8, R.bx, R.g0, R.di, R.r12, R.g2⟩ hB hm)
  have off : ∀ s, s.ax = i → Fx W A C k0 p s → Ptrs A s → Tl c p (i + 1) n s → s.r15 = t → s.f3 = (upto c (i + 1)).ll → s.f0 = (upto c i).sym → s.f1 = (upto c (i + 1)).esc → s.f4 = (upto c i).bit →
      s.t2 + (upto c (i + 1)).lit = B → s.m = m0 → Asm.Run (code true true d) W Q (code true true d .headoff) s := by
    intro s ax X P R r15 q1 q2 q3 q4 hB hm
    have g4 := P.g4; have si := X.si
    show Asm.Run (code true true d) _ _ (.jcc (.odd .r15) .headnext :: .i (.ld 1 .t1 ⟨(.g 4), some .f0, 0, 0, .x1⟩) :: .i (.add .q .f0 .f0 (.i 1)) :: .i (.ld 8 .t1 ⟨.si, some .t1, 0, 0, .x8⟩) ::
      .i (.bfx .t1 .t1 32 8) :: .i (.add .q .f4 .f4 (.r .t1)) :: [.jmp .headnext]) s
    xj h1
    · rw [ite_eq_left (by omega)] at e2 e4
      exact next _ ax ⟨X.f2, X.si, X.dx, X.r10, X.cx, X.r11, X.g1, X.g3⟩ ⟨q1, q2.trans e2.symm, q3, q4.trans e4.symm⟩ ⟨P.r13, P.r14, P.g4⟩ ⟨R.r8, R.bx, R.g0, R.di, R.r12, R.g2⟩ hB hm
    · rw [ite_eq_right (by omega)] at e2 e4
      have hs := hs (by omega)
      have sb := T.bits hs.1 hs.2
      have tr := T.off _ (show (c.sym (upto c i).sym).toNat < 256 by omega)
      have tb := (E.sep _ _ tr (by decide)).1
      xq (by exact E.sym _ _ (by omega) (by omega)), at_byte hm (show s.g 4 + s.f0 = A.sym + (upto c i).sym by omega) (H.sym _)
      x1
      xq (by rw [si, Nat.mul_comm]; exact tr), (show le s.m (s.si + (c.sym (upto c i).sym).toNat * 8) 8 = le m0 (W.glob 0 + 8 * (c.sym (upto c i).sym).toNat) 8 by rw [hm, si, Nat.mul_comm])
      x1; rw [sb]
      x1
      exact .jmp (next _ ax ⟨X.f2, X.si, X.dx, X.r10, X.cx, X.r11, X.g1, X.g3⟩ ⟨q1, by dsimp only; omega, q3, by dsimp only; omega⟩ ⟨P.r13, P.r14, P.g4⟩ ⟨R.r8, R.bx, R.g0, R.di, R.r12, R.g2⟩ hB hm)
  have lit : ∀ s, s.ax = i → Fx W A C k0 p s → Ptrs A s → s.r8 = n → s.bx = (upto c n).ll → s.g 0 = (upto c n).sym → s.di = (upto c n).esc → s.r12 = (upto c n).bit → s.r15 = t →
      s.f3 = (upto c (i + 1)).ll → s.f0 = (upto c i).sym → s.f1 = (litLen c t (upto c i)).2 → s.f4 = (upto c i).bit → s.g 2 + (upto c i).len + (litLen c t (upto c i)).1 = (upto c n).len + p.len →
      s.t2 + (upto c (i + 1)).lit = B → s.m = m0 → Asm.Run (code true true d) W Q (code true true d .headlit) s := by
    intro s ax X P r1 r2 r3 r4 r5 r15 q1 q2 q3 q4 r6 hB hm
    have r14 := P.r14
    show Asm.Run (code true true d) _ _ (.i (.subr (.g 2) (.g 2) .r15 2) :: .i (.cmp .q .r15 (.i 132)) :: .jcc .b .headoff :: .i (.ld 1 .t1 ⟨.r14, some .f1, 0, 0, .x1⟩) :: .i (.add .q .f1 .f1 (.i 1)) ::
      .i (.sub (.g 2) (.g 2) (.r .t1)) :: [.jmp .headoff]) s
    x1; x1; xj h1
    · rcases mc with ⟨a1, a2⟩ | ⟨a1, a2⟩
      · rw [a2] at e3 e5; dsimp only at e3 e5
        exact off _ ax ⟨X.f2, X.si, X.dx, X.r10, X.cx, X.r11, X.g1, X.g3⟩ ⟨P.r13, P.r14, P.g4⟩ ⟨r1, r2, r3, r4, r5, by dsimp only; simp; omega⟩ r15 q1 q2 (q3.trans e3.symm) q4 hB hm
      · omega
    · rcases mc with ⟨a1, a2⟩ | ⟨a1, a2⟩
      · omega
      · rw [a2] at e3 e5; dsimp only at e3 e5
        xq (by exact E.esc _ _ (by omega) (by omega)), at_byte hm (show s.r14 + s.f1 = A.esc + (litLen c t (upto c i)).2 by omega) (H.esc _)
        x1; x1
        exact .jmp (off _ ax ⟨X.f2, X.si, X.dx, X.r10, X.cx, X.r11, X.g1, X.g3⟩ ⟨P.r13, P.r14, P.g4⟩ ⟨r1, r2, r3, r4, r5, by dsimp only; simp; omega⟩ r15 q1 q2 (by dsimp only; omega) q4 hB hm)
  have le1 : (litLen c t (upto c i)).2 ≤ (upto c (i + 1)).esc := e3 ▸ length_le ..
  show Asm.Run (code true true d) _ _ (.i (.ld 1 .r15 ⟨.dx, some .ax, 0, 0, .x1⟩) :: .jcc (.bit false 1 .r15) .headlit :: .i (.ld 1 .t1 ⟨.r13, some .f3, 0, 0, .x1⟩) :: .i (.add .q .f3 .f3 (.i 1)) ::
    .i (.sub (.g 2) (.g 2) (.r .t1)) :: .i (.sub .t2 .t2 (.r .t1)) :: .i (.cmp .q .t1 (.i 33)) :: .jcc .ne .headlit :: .i (.ld 1 .t1 ⟨.r14, some .f1, 0, 0, .x1⟩) :: .i (.add .q .f1 .f1 (.i 1)) ::
    .i (.sub (.g 2) (.g 2) (.r .t1)) :: .i (.sub .t2 .t2 (.r .t1)) :: [.jmp .headlit]) s
  xq (by exact E.tok _ _ (by omega) (by omega)), at_byte hm (show s.dx + s.ax = A.tok + i by omega) (H.tok _)
  rw [ht]
  rcases lc with ⟨l1, l2⟩ | ⟨l1, l3, l2⟩ | ⟨l1, l3, l2⟩ <;> rw [l2] at lit le1 e5 e6 <;> dsimp only at lit le1 e5 e6
  · refine .taken (by simp only [holds, St.get]; simp; omega) ?_
    exact lit _ ax ⟨x1', x2, x3, x4, x5, x6, x7, x8⟩ ⟨p1, p2, p3⟩ r1 r2 r3 r4 r5 rfl (by dsimp only; omega) y2 y3 y4 (by dsimp only; omega) (by dsimp only; omega) hm
  all_goals
    refine .not (by simp only [holds, St.get]; simp; omega) ?_
    xq (by exact E.ll _ _ (by omega) (by omega)), at_byte hm (show s.r13 + s.f3 = A.ll + (upto c i).ll by omega) (H.ll _)
    iterate 4 x1
    xj h1
  · exact lit _ ax ⟨x1', x2, x3, x4, x5, x6, x7, x8⟩ ⟨p1, p2, p3⟩ r1 r2 r3 r4 r5 rfl (by dsimp only; omega) y2 y3 y4 (by dsimp only; simp; omega) (by dsimp only; omega) hm
  · omega
  · omega
  · xq (by exact E.esc _ _ (by omega) (by omega)), at_byte hm (show s.r14 + s.f1 = A.esc + (upto c i).esc by omega) (H.esc _)
    iterate 3 x1
    exact .jmp (lit _ ax ⟨x1', x2, x3, x4, x5, x6, x7, x8⟩ ⟨p1, p2, p3⟩ r1 r2 r3 r4 r5 rfl (by dsimp only; omega) y2 (by dsimp only; omega) y4 (by dsimp only; simp; omega) (by dsimp only; omega) hm)
/-- The operations before `k0`, from the first one on. -/
theorem head_ok (E : Run.Env W m0 A L C n k0) (H : A.Has m0 c) (T : Tabs W m0) (v : Valid c n) (Z : Fits W L c n) (h' : k0 ≤ n) (hp : p.len ≤ W.hi - W.lo) (big : (upto c n).len < 2305843009213693952) {B : Nat}
    (hB : (upto c n).lit ≤ B) (hB' : B < 2305843009213693952)
    (k : ∀ s, Fx W A C k0 p s → Hd (upto c k0) s → Tl c p k0 n s → s.t2 + (upto c k0).lit = B → s.m = m0 → Asm.Run (code true true d) W Q (code true true d .headdone) s) :
    ∀ j i, i + (j + 1) = k0 → ∀ s, s.ax = i → Fx W A C k0 p s → Hd (upto c i) s → Ptrs A s → Tl c p i n s → s.t2 + (upto c i).lit = B → s.m = m0 →
      Asm.Run (code true true d) W Q (code true true d .headloop) s
  | 0, _, hi => before_ok E H T v Z h' hp big hB hB' k (by omega) (fun h => by omega)
  | j + 1, _, hi => before_ok E H T v Z h' hp big hB hB' k (by omega) (fun _ => head_ok E H T v Z h' hp big hB hB' k j _ (by omega))

end Minlz.Simd.ARM64
