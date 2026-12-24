import Minlz.Simd.AMD64.Split
/-! The AVX2 loops that find out themselves whether there is room: the walk over the operations that are done already. -/
namespace Minlz.Simd.AMD64
open Minlz.Asm Minlz.Simd.Run
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {L : Lens} {C n k0 : Nat} {m0 : Nat → Byte} {d e : Bool} {p : Pos} {c : Chunk} {Q : St → Prop}

/-- What is left after `i` operations: the bytes that the others output, with those that are there already, and a limit `B` for all literals. -/
structure Lf (c : Chunk) (p : Pos) (n B i : Nat) (s : St) : Prop where
  si : s.si = n
  r8 : s.r8 + (upto c i).len = (upto c n).len + p.len
  di : s.di + (upto c i).lit = B

set_option maxHeartbeats 3000000 in
/-- One operation of those before `k0`. -/
theorem before_ok (E : Run.Env W m0 A L C n k0) (H : A.Has m0 c) (T : Tabs W m0) (v : Valid c n) (Z : Fits L c n) (h' : k0 ≤ n) (hp : p.len ≤ W.hi - W.lo) (big : (upto c n).len < 2305843009213693952) {B i : Nat}
    (hB : (upto c n).lit ≤ B) (hB' : B < 4611686018427387904)
    (k : ∀ s, Fx A C k0 s → Hd (upto c k0) s → Lf c p n B k0 s → s.m = m0 → Asm.Run (code true true d e) W Q (code true true d e .headdone) s) :
    i < k0 → (i + 1 < k0 → ∀ s, s.r14 = i + 1 → Fx A C k0 s → Hd (upto c (i + 1)) s → Lf c p n B (i + 1) s → s.m = m0 →
      Asm.Run (code true true d e) W Q (code true true d e .headloop) s) → ∀ s, s.r14 = i → Fx A C k0 s → Hd (upto c i) s → Lf c p n B i s → s.m = m0 →
      Asm.Run (code true true d e) W Q (code true true d e .headloop) s := by
  obtain ⟨t1, t2, t3⟩ := E.top; obtain ⟨w1, w2, w3, w4, w5, w6⟩ := E.ends; have rc := E.record
  obtain ⟨z1, z2, z3, z4, z5⟩ := Z
  obtain ⟨c0, c1, c2, c3, c4⟩ := E.base
  have ld : ∀ {s : St} {k v}, s.ax = C → s.m = m0 → num m0 C k = v → le s.m (s.ax + k) 8 = v := fun h h' h'' => by rw [h, h']; exact h''
  intro hi ih s r14 X Y R hm
  have g : Good c i (upto c i) := v.goods ⟨rfl, rfl, rfl, rfl⟩ (by omega)
  have gt := g.tok
  have u := upto_le (c := c) (show i + 1 ≤ n by omega)
  have u1 := u.ll; have u2 := u.sym; have u3 := u.esc; have u4 := u.bit; have u6 := u.len; have u7 := u.lit
  have lc := litLen_cases g; have mc := matchLen_cases (c := c) (q := upto c i) gt
  dsimp only at lc
  have hs := g.sym
  obtain ⟨e1, e2, e3, e4, e5, e6⟩ := upto_step c i
  generalize ht : (c.tok i).toNat = t at *
  have next : ∀ s, s.r14 = i → Fx A C k0 s → Hd (upto c (i + 1)) s → Lf c p n B (i + 1) s → s.m = m0 → Asm.Run (code true true d e) W Q (code true true d e .headnext) s := by
    intro s r14 X Y R hm
    have r9 := X.r9
    show Asm.Run (code true true d e) _ _ [.i (.inc .q .r14), .i (.cmp .q .r14 (.r .r9)), .jcc .b .headloop, .jmp .headdone] s
    x1; x1; xj h1
    · exact ih (by omega) _ (by dsimp only; omega) ⟨X.ax, X.dx, X.r9⟩ ⟨Y.r10, Y.r12, Y.r13, Y.r11⟩ ⟨R.si, R.r8, R.di⟩ hm
    · have e : i + 1 = k0 := by omega
      subst e
      exact .jmp (k _ ⟨X.ax, X.dx, X.r9⟩ ⟨Y.r10, Y.r12, Y.r13, Y.r11⟩ ⟨R.si, R.r8, R.di⟩ hm)
  have off : ∀ s, s.r14 = i → Fx A C k0 s → s.cx = t → s.r10 = (upto c (i + 1)).ll → s.r12 = (upto c i).sym → s.r13 = (upto c (i + 1)).esc → s.r11 = (upto c i).bit → Lf c p n B (i + 1) s → s.m = m0 →
      Asm.Run (code true true d e) W Q (code true true d e .headoff) s := by
    intro s r14 X cx y1 y2 y3 y4 R hm
    have ax := X.ax
    show Asm.Run (code true true d e) _ _ [.i (.tsti .cx 1), .jcc .ne .headnext, .i (.ld 8 .bx ⟨.ax, none, 48, 0, .x1⟩), .i (.ld 1 .cx ⟨.bx, some .r12, 0, 0, .x1⟩), .i (.glob .bx 0),
      .i (.ld 1 .bx ⟨.bx, some .cx, 3, 0, .x4⟩), .i (.inc .q .r12), .i (.add .q .r11 .r11 (.r .bx)), .jmp .headnext] s
    x1; xj h1 <;> rw [cx, and_one] at h1
    · rw [ite_eq_left (by omega)] at e2 e4
      exact next _ r14 ⟨X.ax, X.dx, X.r9⟩ ⟨y1, y2.trans e2.symm, y3, y4.trans e4.symm⟩ ⟨R.si, R.r8, R.di⟩ hm
    · rw [ite_eq_right (by omega)] at e2 e4
      have hs := hs (by omega)
      have sb := T.bits hs.1 hs.2
      have tr := T.off _ (show (c.sym (upto c i).sym).toNat < 256 by omega)
      have tb := (E.sep _ _ tr (by decide)).1
      xc ld ax hm c2
      xq (by exact E.sym _ _ (by omega) (by omega)), at_byte hm (show A.sym + s.r12 = A.sym + (upto c i).sym by omega) (H.sym _)
      x1
      refine Run.i ?_ ?_
      · run_ok; nw; exact .inr (.inr (Nat.mul_comm 4 _ ▸ T.top _ (show (c.sym (upto c i).sym).toNat < 256 by omega)))
      run_next; nw
      rw [show le s.m (W.glob 0 + (c.sym (upto c i).sym).toNat * 4 + 3) 1 = symBits (c.sym (upto c i).sym).toNat by rw [hm, ← sb, Nat.mul_comm]]
      x1; x1
      exact .jmp (next _ r14 ⟨X.ax, X.dx, X.r9⟩ ⟨y1, by dsimp only; omega, y3, by dsimp only; omega⟩ ⟨R.si, R.r8, R.di⟩ hm)
  have lit : ∀ s, s.r14 = i → Fx A C k0 s → s.cx = t → s.r10 = (upto c (i + 1)).ll → s.r12 = (upto c i).sym → s.r13 = (litLen c t (upto c i)).2 → s.r11 = (upto c i).bit → s.si = n →
      s.r8 + (upto c i).len + (litLen c t (upto c i)).1 = (upto c n).len + p.len → s.di + (upto c (i + 1)).lit = B → s.m = m0 → Asm.Run (code true true d e) W Q (code true true d e .headlit) s := by
    intro s r14 X cx y1 y2 y3 y4 si r8 di hm
    have ax := X.ax
    show Asm.Run (code true true d e) _ _ [.i (.mov .q .bx (.r .cx)), .i (.shr .q .bx .bx 2), .i (.subs .r8 .r8 (.r .bx)), .i (.cmp .q .cx (.i 132)), .jcc .b .headoff,
      .i (.ld 8 .bx ⟨.ax, none, 72, 0, .x1⟩), .i (.ld 1 .bx ⟨.bx, some .r13, 0, 0, .x1⟩), .i (.inc .q .r13), .i (.subs .r8 .r8 (.r .bx)), .jmp .headoff] s
    iterate 4 x1
    xj h1
    · rcases mc with ⟨a1, a2⟩ | ⟨a1, a2⟩
      · rw [a2] at e3 e5; dsimp only at e3 e5
        exact off _ r14 ⟨X.ax, X.dx, X.r9⟩ cx y1 y2 (y3.trans e3.symm) y4 ⟨si, by dsimp only; omega, di⟩ hm
      · omega
    · rcases mc with ⟨a1, a2⟩ | ⟨a1, a2⟩
      · omega
      · rw [a2] at e3 e5; dsimp only at e3 e5
        xc ld ax hm c3
        xq (by exact E.esc _ _ (by omega) (by omega)), at_byte hm (show A.esc + s.r13 = A.esc + (litLen c t (upto c i)).2 by omega) (H.esc _)
        x1; x1
        exact .jmp (off _ r14 ⟨X.ax, X.dx, X.r9⟩ cx y1 y2 (by dsimp only; omega) y4 ⟨si, by dsimp only; omega, di⟩ hm)
  have le1 : (litLen c t (upto c i)).2 ≤ (upto c (i + 1)).esc := e3 ▸ length_le ..
  obtain ⟨x1', x2, x3⟩ := X
  obtain ⟨y1, y2, y3, y4⟩ := Y
  obtain ⟨r1, r2, r3⟩ := R
  show Asm.Run (code true true d e) _ _ [.i (.ld 1 .cx ⟨.dx, some .r14, 0, 0, .x1⟩), .i (.tsti .cx 2), .jcc .e .headlit, .i (.ld 8 .bx ⟨.ax, none, 24, 0, .x1⟩), .i (.ld 1 .bx ⟨.bx, some .r10, 0, 0, .x1⟩),
    .i (.inc .q .r10), .i (.subs .r8 .r8 (.r .bx)), .i (.subs .di .di (.r .bx)), .i (.cmp .q .bx (.i 33)), .jcc .ne .headlit, .i (.ld 8 .bx ⟨.ax, none, 72, 0, .x1⟩),
    .i (.ld 1 .bx ⟨.bx, some .r13, 0, 0, .x1⟩), .i (.inc .q .r13), .i (.subs .r8 .r8 (.r .bx)), .i (.subs .di .di (.r .bx)), .jmp .headlit] s
  xq (by exact E.tok _ _ (by omega) (by omega)), at_byte hm (show s.dx + s.r14 = A.tok + i by omega) (H.tok _)
  rw [ht]
  x1
  rcases lc with ⟨l1, l2⟩ | ⟨l1, l3, l2⟩ | ⟨l1, l3, l2⟩ <;> rw [l2] at lit le1 e5 e6 <;> dsimp only at lit le1 e5 e6 <;> xj h0 <;> rw [and_two] at h0
  · exact lit _ r14 ⟨x1', x2, x3⟩ rfl (by dsimp only; omega) y2 y3 y4 r1 (by dsimp only; omega) (by dsimp only; omega) hm
  · omega
  · omega
  rotate_left
  · omega
  all_goals
    xc ld x1' hm c1
    xq (by exact E.ll _ _ (by omega) (by omega)), at_byte hm (show A.ll + s.r10 = A.ll + (upto c i).ll by omega) (H.ll _)
    iterate 4 x1
    xj h1
  · omega
  · xc ld x1' hm c3
    xq (by exact E.esc _ _ (by omega) (by omega)), at_byte hm (show A.esc + s.r13 = A.esc + (upto c i).esc by omega) (H.esc _)
    iterate 3 x1
    exact .jmp (lit _ r14 ⟨x1', x2, x3⟩ rfl (by dsimp only; omega) y2 (by dsimp only; omega) y4 r1 (by dsimp only; omega) (by dsimp only; omega) hm)
  · exact lit _ r14 ⟨x1', x2, x3⟩ rfl (by dsimp only; omega) y2 y3 y4 r1 (by dsimp only; omega) (by dsimp only; omega) hm
  · omega
/-- The operations before `k0`, from the first one on. -/
theorem head_ok (E : Run.Env W m0 A L C n k0) (H : A.Has m0 c) (T : Tabs W m0) (v : Valid c n) (Z : Fits L c n) (h' : k0 ≤ n) (hp : p.len ≤ W.hi - W.lo) (big : (upto c n).len < 2305843009213693952) {B : Nat}
    (hB : (upto c n).lit ≤ B) (hB' : B < 4611686018427387904)
    (k : ∀ s, Fx A C k0 s → Hd (upto c k0) s → Lf c p n B k0 s → s.m = m0 → Asm.Run (code true true d e) W Q (code true true d e .headdone) s) :
    ∀ j i, i + (j + 1) = k0 → ∀ s, s.r14 = i → Fx A C k0 s → Hd (upto c i) s → Lf c p n B i s → s.m = m0 → Asm.Run (code true true d e) W Q (code true true d e .headloop) s
  | 0, _, hi => before_ok E H T v Z h' hp big hB hB' k (by omega) (fun h => by omega)
  | j + 1, _, hi => before_ok E H T v Z h' hp big hB hB' k (by omega) (fun _ => head_ok E H T v Z h' hp big hB hB' k j _ (by omega))
end Minlz.Simd.AMD64
