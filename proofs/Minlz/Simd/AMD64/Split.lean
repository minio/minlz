import Minlz.Simd.AMD64.Run
/-! The check for room of the amd64 loops: from the end of the output they walk back over the operations, to the last one that ends
early enough. -/
namespace Minlz.Simd.AMD64
open Minlz.Asm Minlz.Simd.Run
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {Lab' : Type} {κ : Lab' → List (Ln Lab')} {γ : Lab → Lab'} {W : World} {A : Adrs} {L : Lens} {C n k0 : Nat} {m0 : Nat → Byte} {f d e : Bool} {p : Pos} {c : Chunk} {Q : St → Prop}

/-- What a flat loop saves of the operations before the first one. -/
structure Sv (q : Pos) (s : St) : Prop where
  f0 : s.f0 = q.ll
  f1 : s.f1 = q.sym
  f2 : s.f2 = q.esc
  f3 : s.f3 = q.bit
/-- How far operations up to `K` read, and where they end; and `dst`'s length less 64. -/
structure Tl (W : World) (c : Chunk) (p : Pos) (k0 K : Nat) (s : St) : Prop where
  si : s.si = K
  r10 : s.r10 = (upto c K).ll
  r11 : s.r11 = (upto c K).sym
  r12 : s.r12 = (upto c K).esc
  r13 : s.r13 = (upto c K).bit
  r8 : s.r8 + (upto c k0).len = (upto c K).len + p.len
  di : s.di = (W.hi - W.lo + 18446744073709551552) % W64

theorem and_two {t : Nat} : t &&& 2 = 0 ↔ t / 2 % 2 = 0 := by
  have h1 : (t &&& 2) / 2 = t / 2 % 2 := by rw [Nat.and_div_two, ← Nat.and_one_is_mod]
  have h2 : (t &&& 2) % 2 = 0 := by rw [← Nat.and_one_is_mod, Nat.and_assoc]; exact Nat.and_zero t
  omega
theorem and_one {t : Nat} : t &&& 1 = 0 ↔ t % 2 = 0 := by rw [Nat.and_one_is_mod]
/-- The table has how many raw bits a symbol has, in the top byte of its number. -/
theorem OffTab.bits (T : OffTab W m0) {s : Nat} (h : 1 ≤ s) (h' : s ≤ 175) : le m0 (W.glob 0 + 4 * s + 3) 1 = symBits s := by
  have q1 := symBase_lt h'
  have v := T.offv s h h'
  have := (m0 (W.glob 0 + 4 * s)).isLt; have := (m0 (W.glob 0 + 4 * s + 1)).isLt; have := (m0 (W.glob 0 + 4 * s + 1 + 1)).isLt
  rw [show W.glob 0 + 4 * s + 3 = W.glob 0 + 4 * s + 1 + 1 + 1 from rfl]
  simp only [le_succ, show ∀ m a, le m a 0 = 0 from fun m a => by simp [Asm.le]] at v ⊢
  omega

theorem split_ok (G : Chk κ γ f d e) (E : Run.Env W m0 A L C n k0) (H : A.Has m0 c) (T : OffTab W m0) (v : Valid c n) (Z : Fits L c n) (hp : p.len ≤ W.hi - W.lo) (big : (upto c n).len < 2305843009213693952)
    (k : ∀ K s, k0 ≤ K → K ≤ n → (K = k0 ∨ (upto c K).len + p.len + 64 ≤ W.hi - W.lo + (upto c k0).len) → Fx A C k0 s → (f = true → Sv (upto c k0) s) → Tl W c p k0 K s → s.m = m0 →
      Asm.Run κ W Q (κ (γ .splitdone)) s) :
    ∀ K, k0 ≤ K → K ≤ n → ∀ s, Fx A C k0 s → (f = true → Sv (upto c k0) s) → Tl W c p k0 K s → s.m = m0 → Asm.Run κ W Q (κ (γ .splitloop)) s := by
  obtain ⟨t1, t2, t3⟩ := E.top; obtain ⟨w1, w2, w3, w4, w5, w6⟩ := E.ends; have rc := E.record
  obtain ⟨z1, z2, z3, z4, z5⟩ := Z
  obtain ⟨c0, c1, c2, c3, c4⟩ := E.base
  have ld : ∀ {s : St} {k v}, s.ax = C → s.m = m0 → num m0 C k = v → le s.m (s.ax + k) 8 = v := fun h h' h'' => by rw [h, h']; exact h''
  intro K
  induction K with
  | zero =>
    intro h h' s X Y R hm
    have x9 := X.r9; have si := R.si
    blk
    show Asm.Run κ _ _ (.i (.cmp .q .si (.r .r9)) :: .jcc .e (γ .splitdone) :: _) s
    x1; xj h0
    · exact k 0 _ h h' (.inl (by omega)) ⟨X.ax, X.dx, X.r9⟩ (fun x => ⟨(Y x).f0, (Y x).f1, (Y x).f2, (Y x).f3⟩) ⟨R.si, R.r10, R.r11, R.r12, R.r13, R.r8, R.di⟩ hm
    · omega
  | succ i ih =>
    intro h h' s X Y R hm
    obtain ⟨x1', x2, x3⟩ := X
    obtain ⟨r1, r2, r3, r4, r5, r6, r7⟩ := R
    blk
    show Asm.Run κ _ _ [.i (.cmp .q .si (.r .r9)), .jcc .e (γ .splitdone), .i (.dec .q .si), .i (.ld 1 .cx ⟨.dx, some .si, 0, 0, .x1⟩), .i (.mov .q .bx (.r .cx)), .i (.shr .q .bx .bx 2),
      .i (.subs .r8 .r8 (.r .bx)), .i (.cmp .q .cx (.i 132)), .jcc .b (γ .splitlit), .i (.dec .q .r12), .i (.ld 8 .bx ⟨.ax, none, 72, 0, .x1⟩), .i (.ld 1 .bx ⟨.bx, some .r12, 0, 0, .x1⟩),
      .i (.subs .r8 .r8 (.r .bx)), .jmp (γ .splitlit)] s
    x1; xj h0
    · exact k (i + 1) _ h h' (.inl (by omega)) ⟨x1', x2, x3⟩ (fun x => ⟨(Y x).f0, (Y x).f1, (Y x).f2, (Y x).f3⟩) ⟨r1, r2, r3, r4, r5, r6, r7⟩ hm
    have hi : k0 ≤ i := by omega
    have g : Good c i (upto c i) := v.goods ⟨rfl, rfl, rfl, rfl⟩ (by omega)
    have gt := g.tok
    have u := upto_le (c := c) h'; have u0 := (upto_le (c := c) hi).len; have ui := upto_le (c := c) (show i ≤ i + 1 by omega)
    have u1 := u.ll; have u2 := u.sym; have u3 := u.esc; have u4 := u.bit; have u6 := u.len
    have lc := litLen_cases g; have mc := matchLen_cases (c := c) (q := upto c i) gt
    dsimp only at lc
    have hs := g.sym
    obtain ⟨e1, e2, e3, e4, e5, _⟩ := upto_step c i
    replace ih := ih hi (by omega)
    generalize ht : (c.tok i).toNat = t at *
    have next : ∀ s, Fx A C k0 s → (f = true → Sv (upto c k0) s) → Tl W c p k0 i s → s.m = m0 → Asm.Run κ W Q (κ (γ .splitnext)) s := by
      intro s X Y R hm
      clear lc mc -- `omega` would go through their cases each time.
      have r8 := R.r8; have di := R.di
      blk
      show Asm.Run κ _ _ [.i (.cmp .q .r8 (.r .di)), .jcc .gt (γ .splitloop), .jmp (γ .splitdone)] s
      x1; xj h1
      · exact ih _ ⟨X.ax, X.dx, X.r9⟩ (fun x => ⟨(Y x).f0, (Y x).f1, (Y x).f2, (Y x).f3⟩) ⟨R.si, R.r10, R.r11, R.r12, R.r13, R.r8, R.di⟩ hm
      · exact .jmp (k i _ hi (by omega) (.inr (by omega)) ⟨X.ax, X.dx, X.r9⟩ (fun x => ⟨(Y x).f0, (Y x).f1, (Y x).f2, (Y x).f3⟩) ⟨R.si, R.r10, R.r11, R.r12, R.r13, R.r8, R.di⟩ hm)
    have off : ∀ s, Fx A C k0 s → (f = true → Sv (upto c k0) s) → s.cx = t → s.si = i → s.r10 = (upto c i).ll → s.r11 = (upto c (i + 1)).sym → s.r12 = (upto c i).esc →
        s.r13 = (upto c (i + 1)).bit → s.r8 + (upto c k0).len = (upto c i).len + p.len → s.di = (W.hi - W.lo + 18446744073709551552) % W64 → s.m = m0 →
        Asm.Run κ W Q (κ (γ .splitoff)) s := by
      intro s X Y cx r1 r2 r3 r4 r5 r6 r7 hm
      clear lc mc
      have ax := X.ax
      blk
      show Asm.Run κ _ _ [.i (.tsti .cx 1), .jcc .ne (γ .splitnext), .i (.dec .q .r11), .i (.ld 8 .bx ⟨.ax, none, 48, 0, .x1⟩), .i (.ld 1 .cx ⟨.bx, some .r11, 0, 0, .x1⟩), .i (.glob .bx 0),
        .i (.ld 1 .bx ⟨.bx, some .cx, 3, 0, .x4⟩), .i (.subs .r13 .r13 (.r .bx)), .jmp (γ .splitnext)] s
      x1; xj h1 <;> rw [cx, and_one] at h1
      · rw [ite_eq_left (by omega)] at e2 e4
        exact next _ ⟨X.ax, X.dx, X.r9⟩ (fun x => ⟨(Y x).f0, (Y x).f1, (Y x).f2, (Y x).f3⟩) ⟨r1, r2, r3.trans e2, r4, r5.trans e4, r6, r7⟩ hm
      · rw [ite_eq_right (by omega)] at e2 e4
        have hs := hs (by omega)
        have sb := T.bits hs.1 hs.2
        have tr := T.off _ (show (c.sym (upto c i).sym).toNat < 256 by omega)
        have tb := (E.sep _ _ tr (by decide)).1
        x1
        xc ld ax hm c2
        xq (by exact E.sym _ _ (by omega) (by omega)), at_byte hm (show A.sym + (s.r11 - 1) = A.sym + (upto c i).sym by omega) (H.sym _)
        x1
        refine Run.i ?_ ?_
        · run_ok; nw; exact .inr (.inr (Nat.mul_comm 4 _ ▸ T.top _ (show (c.sym (upto c i).sym).toNat < 256 by omega)))
        run_next; nw
        rw [show le s.m (W.glob 0 + (c.sym (upto c i).sym).toNat * 4 + 3) 1 = symBits (c.sym (upto c i).sym).toNat by rw [hm, ← sb, Nat.mul_comm]]
        x1
        exact .jmp (next _ ⟨X.ax, X.dx, X.r9⟩ (fun x => ⟨(Y x).f0, (Y x).f1, (Y x).f2, (Y x).f3⟩) ⟨r1, r2, by dsimp only; omega, r4, by dsimp only; omega, r6, r7⟩ hm)
    have lit : ∀ s, Fx A C k0 s → (f = true → Sv (upto c k0) s) → s.cx = t → s.si = i → s.r10 = (upto c (i + 1)).ll → s.r11 = (upto c (i + 1)).sym → s.r12 = (litLen c t (upto c i)).2 →
        s.r13 = (upto c (i + 1)).bit → s.r8 + (upto c k0).len = (upto c i).len + (litLen c t (upto c i)).1 + p.len → s.di = (W.hi - W.lo + 18446744073709551552) % W64 → s.m = m0 →
        Asm.Run κ W Q (κ (γ .splitlit)) s := by
      intro s X Y cx r1 r2 r3 r4 r5 r6 r7 hm
      clear mc
      have ax := X.ax
      have le1 : (litLen c t (upto c i)).2 ≤ (upto c (i + 1)).esc := e3 ▸ length_le ..
      blk
      show Asm.Run κ _ _ [.i (.tsti .cx 2), .jcc .e (γ .splitoff), .i (.dec .q .r10), .i (.ld 8 .bx ⟨.ax, none, 24, 0, .x1⟩), .i (.ld 1 .bx ⟨.bx, some .r10, 0, 0, .x1⟩), .i (.subs .r8 .r8 (.r .bx)),
        .i (.cmp .q .bx (.i 33)), .jcc .ne (γ .splitoff), .i (.dec .q .r12), .i (.ld 8 .bx ⟨.ax, none, 72, 0, .x1⟩), .i (.ld 1 .bx ⟨.bx, some .r12, 0, 0, .x1⟩), .i (.subs .r8 .r8 (.r .bx)), .jmp (γ .splitoff)] s
      x1; xj h0 <;> rw [cx, and_two] at h0
      · rcases lc with ⟨l1, l2⟩ | ⟨l1, l3, l2⟩ | ⟨l1, l3, l2⟩
        · rw [l2] at r4 r6; dsimp only at r4 r6
          exact off _ ⟨X.ax, X.dx, X.r9⟩ (fun x => ⟨(Y x).f0, (Y x).f1, (Y x).f2, (Y x).f3⟩) cx r1 (by dsimp only; omega) r3 r4 r5 (by dsimp only; omega) r7 hm
        · omega
        · omega
      rcases lc with ⟨l1, l2⟩ | ⟨l1, l3, l2⟩ | ⟨l1, l3, l2⟩ <;> rw [l2] at r4 r6 le1 <;> dsimp only at r4 r6 le1
      · omega
      all_goals
        x1
        xc ld ax hm c1
        xq (by exact E.ll _ _ (by omega) (by omega)), at_byte hm (show A.ll + (s.r10 - 1) = A.ll + (upto c i).ll by omega) (H.ll _)
        x1; x1; xj h1
      · exact off _ ⟨X.ax, X.dx, X.r9⟩ (fun x => ⟨(Y x).f0, (Y x).f1, (Y x).f2, (Y x).f3⟩) cx r1 (by dsimp only; omega) r3 r4 r5 (by dsimp only; omega) r7 hm
      · omega
      · omega
      · x1
        xc ld ax hm c3
        xq (by exact E.esc _ _ (by omega) (by omega)), at_byte hm (show A.esc + (s.r12 - 1) = A.esc + (upto c i).esc by omega) (H.esc _)
        x1
        exact .jmp (off _ ⟨X.ax, X.dx, X.r9⟩ (fun x => ⟨(Y x).f0, (Y x).f1, (Y x).f2, (Y x).f3⟩) cx r1 (by dsimp only; omega) r3 (by dsimp only; omega) r5 (by dsimp only; omega) r7 hm)
    clear lc
    x1
    xq (by exact E.tok _ _ (by omega) (by omega)), at_byte hm (show s.dx + (s.si - 1) = A.tok + i by omega) (H.tok _)
    rw [ht]
    iterate 4 x1
    xj h1
    · rcases mc with ⟨a1, a2⟩ | ⟨a1, a2⟩
      · rw [a2] at e3 e5; dsimp only at e3 e5
        exact lit _ ⟨x1', x2, x3⟩ (fun x => ⟨(Y x).f0, (Y x).f1, (Y x).f2, (Y x).f3⟩) rfl (by dsimp only; omega) r2 r3 (by dsimp only; omega) r5 (by dsimp only; omega) r7 hm
      · omega
    · rcases mc with ⟨a1, a2⟩ | ⟨a1, a2⟩
      · omega
      · rw [a2] at e3 e5; dsimp only at e3 e5
        x1
        xc ld x1' hm c3
        xq (by exact E.esc _ _ (by omega) (by omega)), at_byte hm (show A.esc + (s.r12 - 1) = A.esc + (litLen c t (upto c i)).2 by omega) (H.esc _)
        x1
        exact .jmp (lit _ ⟨x1', x2, x3⟩ (fun x => ⟨(Y x).f0, (Y x).f1, (Y x).f2, (Y x).f3⟩) rfl (by dsimp only; omega) r2 r3 (by dsimp only; omega) r5 (by dsimp only; omega) r7 hm)
end Minlz.Simd.AMD64
