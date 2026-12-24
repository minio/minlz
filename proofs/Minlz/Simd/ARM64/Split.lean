import Minlz.Simd.ARM64.Run
/-! The NEON loops that find out themselves whether there is room: from the end of the output they walk back over the operations, to the last one that ends
early enough; and with the operations of a chunk partly done, they first walk over those. -/
namespace Minlz.Simd.ARM64
open Minlz.Asm Minlz.Simd.Run
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {L : Lens} {C n k0 : Nat} {m0 : Nat → Byte} {f d : Bool} {p : Pos} {c : Chunk} {Q : St → Prop}

/-- The registers that have where three of the streams begin. -/
structure Ptrs (A : Adrs) (s : St) : Prop where
  r13 : s.r13 = A.ll
  r14 : s.r14 = A.esc
  g4 : s.g 4 = A.sym
/-- How far operations up to `K` read, and where they end. -/
structure Tl (c : Chunk) (p : Pos) (k0 K : Nat) (s : St) : Prop where
  r8 : s.r8 = K
  bx : s.bx = (upto c K).ll
  g0 : s.g 0 = (upto c K).sym
  di : s.di = (upto c K).esc
  r12 : s.r12 = (upto c K).bit
  g2 : s.g 2 + (upto c k0).len = (upto c K).len + p.len

theorem at_byte {m : Nat → Byte} {a B i : Nat} {v : Byte} (hm : m = m0) (h : a = B + i) (hv : m0 (B + i) = v) : le m a 1 = v.toNat := by rw [hm, h, le_one, hv]
/-- The table has how many raw bits a symbol has. -/
theorem Tabs.bits (T : Tabs W m0) {s : Nat} (h : 1 ≤ s) (h' : s ≤ 175) : le m0 (W.glob 0 + 8 * s) 8 / 2 ^ 32 % 2 ^ 8 = symBits s := by
  have q1 := symBase_lt h'
  have q2 := Nat.pow_le_pow_right (show 2 > 0 by decide) q1.2
  have q3 := Nat.pow_pos (n := symBits s) (show 0 < 2 by decide)
  rw [T.offv s h h']; omega

/-- The load of a byte of a stream, or of a number of the table: the address is in a buffer, and `v` is what is there. -/
macro "xq" r:term "," v:term : tactic => `(tactic| (
  refine Run.i ?_ ?_
  · run_ok; try simp only [Fin.isValue, Fin.reduceEq, ite_true, ite_false]
    nw; exact .inr (.inr $r)
  run_next; try simp only [Fin.isValue, Fin.reduceEq, ite_true, ite_false]
  nw; rw [$v:term]))

theorem split_ok (E : Run.Env W m0 A L C n k0) (H : A.Has m0 c) (T : Tabs W m0) (v : Valid c n) (Z : Fits W L c n) (hp : p.len ≤ W.hi - W.lo) (big : (upto c n).len < 2305843009213693952)
    (k : ∀ K s, k0 ≤ K → K ≤ n → (K = k0 ∨ (upto c K).len + p.len + 64 ≤ W.hi - W.lo + (upto c k0).len) → Fx W A C k0 p s → Hd (upto c k0) s → Tl c p k0 K s → s.m = m0 →
      Asm.Run (code true f d) W Q (code true f d .splitdone) s) :
    ∀ K, k0 ≤ K → K ≤ n → ∀ s, Fx W A C k0 p s → Hd (upto c k0) s → Ptrs A s → Tl c p k0 K s → s.m = m0 → Asm.Run (code true f d) W Q (code true f d .splitloop) s := by
  obtain ⟨t1, t2, t3⟩ := E.top; obtain ⟨w1, w2, w3, w4, w5, w6⟩ := E.ends
  obtain ⟨z1, z2, z3, z4, z5⟩ := Z
  intro K
  induction K with
  | zero =>
    intro h h' s X Y P R hm
    have x7 := X.g1; have r8 := R.r8
    show Asm.Run (code true f d) _ _ (.i (.cmp .q .r8 (.r (.g 1))) :: .jcc .e .splitdone :: _) s
    x1; xj h0
    · exact k 0 _ h h' (.inl (by omega)) ⟨X.f2, X.si, X.dx, X.r10, X.cx, X.r11, X.g1, X.g3⟩ ⟨Y.f3, Y.f0, Y.f1, Y.f4⟩ ⟨R.r8, R.bx, R.g0, R.di, R.r12, R.g2⟩ hm
    · omega
  | succ i ih =>
    intro h h' s X Y P R hm
    obtain ⟨x1', x2, x3, x4, x5, x6, x7, x8⟩ := X
    obtain ⟨y1, y2, y3, y4⟩ := Y
    obtain ⟨p1, p2, p3⟩ := P
    obtain ⟨r1, r2, r3, r4, r5, r6⟩ := R
    show Asm.Run (code true f d) _ _ (.i (.cmp .q .r8 (.r (.g 1))) :: .jcc .e .splitdone :: .i (.sub .r8 .r8 (.i 1)) :: .i (.ld 1 .r15 ⟨.dx, some .r8, 0, 0, .x1⟩) :: .i (.subr (.g 2) (.g 2) .r15 2) ::
      .i (.cmp .q .r15 (.i 132)) :: .jcc .b .splitlit :: .i (.sub .di .di (.i 1)) :: .i (.ld 1 .t1 ⟨.r14, some .di, 0, 0, .x1⟩) :: .i (.sub (.g 2) (.g 2) (.r .t1)) :: [.jmp .splitlit]) s
    x1; xj h0
    · exact k (i + 1) _ h h' (.inl (by omega)) ⟨x1', x2, x3, x4, x5, x6, x7, x8⟩ ⟨y1, y2, y3, y4⟩ ⟨r1, r2, r3, r4, r5, r6⟩ hm
    have hi : k0 ≤ i := by omega
    have g : Good c i (upto c i) := v.goods ⟨rfl, rfl, rfl, rfl⟩ (by omega)
    have gt := g.tok
    have u := upto_le (c := c) h'; have u0 := (upto_le (c := c) hi).len; have ui := upto_le (c := c) (show i ≤ i + 1 by omega)
    have u1 := u.ll; have u2 := u.sym; have u3 := u.esc; have u4 := u.bit; have u6 := u.len
    have lc := litLen_cases g; have mc := matchLen_cases (c := c) (q := upto c i) gt
    dsimp only at lc
    have hs := g.sym
    have e1 : (upto c (i + 1)).ll = (upto c i).ll + (c.tok i).toNat / 2 % 2 := by rw [upto_succ]; rfl
    have e2 : (upto c (i + 1)).sym = if (c.tok i).toNat % 2 = 1 then (upto c i).sym else (upto c i).sym + 1 := by rw [upto_succ]; rfl
    have e3 : (upto c (i + 1)).esc = (matchLen c (c.tok i).toNat (upto c i)).2 := by rw [upto_succ]; rfl
    have e4 : (upto c (i + 1)).bit = if (c.tok i).toNat % 2 = 1 then (upto c i).bit else (upto c i).bit + symBits (c.sym (upto c i).sym).toNat := by rw [upto_succ]; rfl
    have e5 : (upto c (i + 1)).len = (upto c i).len + (litLen c (c.tok i).toNat (upto c i)).1 + (matchLen c (c.tok i).toNat (upto c i)).1 := by rw [upto_succ]; rfl
    replace ih := ih hi (by omega)
    generalize ht : (c.tok i).toNat = t at *
    have next : ∀ s, Fx W A C k0 p s → Hd (upto c k0) s → Ptrs A s → Tl c p k0 i s → s.m = m0 → Asm.Run (code true f d) W Q (code true f d .splitnext) s := by
      intro s X Y P R hm
      have x8 := X.g3; have r6 := R.g2
      show Asm.Run (code true f d) _ _ [.i (.cmp .q (.g 2) (.r (.g 3))), .jcc .gt .splitloop, .jmp .splitdone] s
      x1; xj h1
      · exact ih _ ⟨X.f2, X.si, X.dx, X.r10, X.cx, X.r11, X.g1, X.g3⟩ ⟨Y.f3, Y.f0, Y.f1, Y.f4⟩ ⟨P.r13, P.r14, P.g4⟩ ⟨R.r8, R.bx, R.g0, R.di, R.r12, R.g2⟩ hm
      · exact .jmp (k i _ hi (by omega) (.inr (by omega)) ⟨X.f2, X.si, X.dx, X.r10, X.cx, X.r11, X.g1, X.g3⟩ ⟨Y.f3, Y.f0, Y.f1, Y.f4⟩ ⟨R.r8, R.bx, R.g0, R.di, R.r12, R.g2⟩ hm)
    have off : ∀ s, Fx W A C k0 p s → Hd (upto c k0) s → Ptrs A s → s.r15 = t → s.r8 = i → s.bx = (upto c i).ll → s.g 0 = (upto c (i + 1)).sym → s.di = (upto c i).esc →
        s.r12 = (upto c (i + 1)).bit → s.g 2 + (upto c k0).len = (upto c i).len + p.len → s.m = m0 → Asm.Run (code true f d) W Q (code true f d .splitoff) s := by
      intro s X Y P r15 r1 r2 r3 r4 r5 r6 hm
      have g4 := P.g4; have si := X.si
      show Asm.Run (code true f d) _ _ (.jcc (.odd .r15) .splitnext :: .i (.sub (.g 0) (.g 0) (.i 1)) :: .i (.ld 1 .t1 ⟨(.g 4), some (.g 0), 0, 0, .x1⟩) :: .i (.ld 8 .t1 ⟨.si, some .t1, 0, 0, .x8⟩) ::
        .i (.bfx .t1 .t1 32 8) :: .i (.sub .r12 .r12 (.r .t1)) :: [.jmp .splitnext]) s
      xj h1
      · rw [ite_eq_left (by omega)] at e2 e4
        exact next _ ⟨X.f2, X.si, X.dx, X.r10, X.cx, X.r11, X.g1, X.g3⟩ ⟨Y.f3, Y.f0, Y.f1, Y.f4⟩ ⟨P.r13, P.r14, P.g4⟩ ⟨r1, r2, r3.trans e2, r4, r5.trans e4, r6⟩ hm
      · rw [ite_eq_right (by omega)] at e2 e4
        have hs := hs (by omega)
        have sb := T.bits hs.1 hs.2
        have tr := T.off _ (show (c.sym (upto c i).sym).toNat < 256 by omega)
        have tb := (E.sep _ _ tr (by decide)).1
        x1
        xq (by exact E.sym _ _ (by omega) (by omega)), at_byte hm (show s.g 4 + (s.g 0 - 1) = A.sym + (upto c i).sym by omega) (H.sym _)
        xq (by rw [si, Nat.mul_comm]; exact tr), (show le s.m (s.si + (c.sym (upto c i).sym).toNat * 8) 8 = le m0 (W.glob 0 + 8 * (c.sym (upto c i).sym).toNat) 8 by rw [hm, si, Nat.mul_comm])
        x1; rw [sb]
        x1
        exact .jmp (next _ ⟨X.f2, X.si, X.dx, X.r10, X.cx, X.r11, X.g1, X.g3⟩ ⟨Y.f3, Y.f0, Y.f1, Y.f4⟩ ⟨P.r13, P.r14, P.g4⟩ ⟨r1, r2, by dsimp only; simp; omega, r4, by dsimp only; omega, r6⟩ hm)
    have lit : ∀ s, Fx W A C k0 p s → Hd (upto c k0) s → Ptrs A s → s.r15 = t → s.r8 = i → s.bx = (upto c (i + 1)).ll → s.g 0 = (upto c (i + 1)).sym → s.di = (litLen c t (upto c i)).2 →
        s.r12 = (upto c (i + 1)).bit → s.g 2 + (upto c k0).len = (upto c i).len + (litLen c t (upto c i)).1 + p.len → s.m = m0 → Asm.Run (code true f d) W Q (code true f d .splitlit) s := by
      intro s X Y P r15 r1 r2 r3 r4 r5 r6 hm
      have r13 := P.r13; have r14 := P.r14
      have le1 : (litLen c t (upto c i)).2 ≤ (upto c (i + 1)).esc := e3 ▸ length_le ..
      show Asm.Run (code true f d) _ _ (.jcc (.bit false 1 .r15) .splitoff :: .i (.sub .bx .bx (.i 1)) :: .i (.ld 1 .t1 ⟨.r13, some .bx, 0, 0, .x1⟩) :: .i (.sub (.g 2) (.g 2) (.r .t1)) :: .i (.cmp .q .t1 (.i 33)) ::
        .jcc .ne .splitoff :: .i (.sub .di .di (.i 1)) :: .i (.ld 1 .t1 ⟨.r14, some .di, 0, 0, .x1⟩) :: .i (.sub (.g 2) (.g 2) (.r .t1)) :: [.jmp .splitoff]) s
      rcases lc with ⟨l1, l2⟩ | ⟨l1, l3, l2⟩ | ⟨l1, l3, l2⟩ <;> rw [l2] at r4 r6 le1 <;> dsimp only at r4 r6 le1
      · refine .taken (by simp only [holds, St.get, r15]; simp; omega) ?_
        exact off _ X Y P r15 r1 (by omega) r3 r4 r5 (by omega) hm
      all_goals
        refine .not (by simp only [holds, St.get, r15]; simp; omega) ?_
        x1
        xq (by exact E.ll _ _ (by omega) (by omega)), at_byte hm (show s.r13 + (s.bx - 1) = A.ll + (upto c i).ll by omega) (H.ll _)
        x1; x1; xj h1
      · exact off _ ⟨X.f2, X.si, X.dx, X.r10, X.cx, X.r11, X.g1, X.g3⟩ ⟨Y.f3, Y.f0, Y.f1, Y.f4⟩ ⟨P.r13, P.r14, P.g4⟩ r15 r1 (by dsimp only; omega) r3 r4 r5 (by dsimp only; simp; omega) hm
      · omega
      · omega
      · x1
        xq (by exact E.esc _ _ (by omega) (by omega)), at_byte hm (show s.r14 + (s.di - 1) = A.esc + (upto c i).esc by omega) (H.esc _)
        x1
        exact .jmp (off _ ⟨X.f2, X.si, X.dx, X.r10, X.cx, X.r11, X.g1, X.g3⟩ ⟨Y.f3, Y.f0, Y.f1, Y.f4⟩ ⟨P.r13, P.r14, P.g4⟩ r15 r1 (by dsimp only; omega) r3 (by dsimp only; omega) r5 (by dsimp only; simp; omega) hm)
    x1
    xq (by exact E.tok _ _ (by omega) (by omega)), at_byte hm (show s.dx + (s.r8 - 1) = A.tok + i by omega) (H.tok _)
    rw [ht]
    x1; x1; xj h1
    · rcases mc with ⟨a1, a2⟩ | ⟨a1, a2⟩
      · rw [a2] at e3 e5; dsimp only at e3 e5
        exact lit _ ⟨x1', x2, x3, x4, x5, x6, x7, x8⟩ ⟨y1, y2, y3, y4⟩ ⟨p1, p2, p3⟩ rfl (by dsimp only; omega) r2 r3 (by dsimp only; omega) r5 (by dsimp only; simp; omega) hm
      · omega
    · rcases mc with ⟨a1, a2⟩ | ⟨a1, a2⟩
      · omega
      · rw [a2] at e3 e5; dsimp only at e3 e5
        x1
        xq (by exact E.esc _ _ (by omega) (by omega)), at_byte hm (show s.r14 + (s.di - 1) = A.esc + (litLen c t (upto c i)).2 by omega) (H.esc _)
        x1
        exact .jmp (lit _ ⟨x1', x2, x3, x4, x5, x6, x7, x8⟩ ⟨y1, y2, y3, y4⟩ ⟨p1, p2, p3⟩ rfl (by dsimp only; omega) r2 r3 (by dsimp only; omega) r5 (by dsimp only; simp; omega) hm)
end Minlz.Simd.ARM64
