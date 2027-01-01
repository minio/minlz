import Minlz.Simd.AVX512.EntLits
/-! The AVX-512 loops for blocks with a phrase book: from the literals of an operation to the next one. -/
namespace Minlz.Simd.AVX512
open Minlz.Asm Minlz.AMD64
open Minlz.Simd.Ent (Book isE)
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {q : EPar} {m : Nat → Byte} {Q : St → Prop} {e : Pos} {rel f d cl big : Bool} {F : Pos} {x o t w top r n D Li S : Nat} {s : St}

/-! ### The listing -/
@[reducible] def nextE (d cl : Bool) : L := [.i (.add .q .di .di (.r (eM d))), .i (.shr .d (eG d) (eG d) 24), .i (.add .q .di .di (.r (eG d))), .i (.inc .q (eX d)), .i (.cmp .q (eX d) (.r .ax)), .jcc .b (cq cl .loop), .jmp .bend]
@[reducible] def matE (f d cl : Bool) : L := .i (.mov .q (eS f d) (.r .di)) :: .i (.subs (eS f d) (eS f d) (.r (eO f d))) :: .i (.avx (.lda 4 (eG d) (eX d) .x4 576)) :: .i (.mov .d (eM d) (.r (eG d))) :: .i (.lows .d (eM d) (eM d) 24) ::
  .i (.add .q (eM d) (eM d) (.r (eB d))) :: .i (.tst .d (eG d)) :: .i (.csel .ne .q (eS f d) (eM d) (eS f d)) :: .i (.avx (.lda 2 (eM d) (eX d) .x2 448)) :: .i (.cmp .q (eO f d) (.r (eM d))) :: .jcc .b (cq cl .slow) ::
  mvI 64 (a2 .cx (eS f d)) (a2 .cx .di) [.i (.cmp .q (eM d) (.i 64)), .jcc .a (cq cl .long), .jmp (cq cl .next)]
@[reducible] def boundE (f d cl : Bool) : L := if cl then [.i (.cmp .q (eO f d) (.r .di)), .jcc .a .c_clamp, .jmp .c_clamped] else matE f d cl
@[reducible] def litbackE (f d cl : Bool) : L := .i (.add .q .di .di (.r (eL f d))) :: .i (.add .q .dx .dx (.r (eL f d))) :: ((if d then [.i (.mov .q .si (.r (eO f d)))] else []) ++
  if f then [.i (.shr .q (eM d) (eM d) 2), .i (.cmp .q (eO f d) (.r (eM d))), .jcc .b (cq cl .raise), .jmp (cq cl .raised)] else boundE f d cl)
theorem ent_litback : ∀ rel f d cl, ent rel f d (cq cl .litback) = litbackE f d cl ∧ ent rel f d (cq cl .next) = nextE d cl ∧ ent rel f d .c_clamped = matE f d true ∧ ent rel f d .c_clamp = [.i (.mov .q (eO f d) (.r .di)), .jmp .c_clamped] := by
  intro rel f d cl; cases f <;> cases d <;> cases cl <;> exact ⟨rfl, rfl, rfl, rfl⟩
theorem ent_raise : ∀ rel d cl, ent rel true d (cq cl .raised) = boundE true d cl ∧ ent rel true d (cq cl .raiseml) = [.i (.mov .q (eO true d) (.r (eM d))), .jmp (cq cl .raised)] ∧
    ent rel true d (cq cl .raise) = [.i (.cmp .q (eM d) (.i 33)), .jcc .ne (cq cl .raiseml), .i (.cmp .q (eO true d) (.i 32)), .jcc .ae (cq cl .raised), .i (.mov .q (eO true d) (.i 32)), .jmp (cq cl .raised)] := by
  intro rel d cl; cases d <;> cases cl <;> exact ⟨rfl, rfl, rfl⟩
/-- What is left of a long match, in blocks of 64 bytes, or of 32 bytes for one that copies from less than its length back. The last block ends where the match does. -/
@[reducible] def lastl (big : Bool) : Lab := if big then .longlooplast else .slowlooplast
@[reducible] def bigE (f d cl big : Bool) : L := [.i (.lea .q (eO f d) ⟨.di, some (eM d), 0, 128, .x1⟩), .i (.cmp .q (eO f d) (.r (.g 7))), .jcc .gt .past, .i (.lea .q (eO f d) ⟨eM d, none, 0, if big then 65 else 1, .x1⟩),
  .i (.avx2 (.shr (eO f d) (if big then 6 else 5))), .i (.lea .q (sR d) ⟨eS f d, none, if big then 64 else 0, 0, .x1⟩), .i (.lea .q (dR d) ⟨.di, none, if big then 64 else 0, 0, .x1⟩), .jcc .e (cq cl (lastl big)), .jmp (cq cl (blockl big))]
@[reducible] def blocksE (f d cl big : Bool) : L := mvI (wd big) (a2 .cx (sR d)) (a2 .cx (dR d))
  [.i (.add .q (sR d) (sR d) (.i (wd big))), .i (.add .q (dR d) (dR d) (.i (wd big))), .i (.dec .q (eO f d)), .jcc .ne (cq cl (blockl big)), .jmp (cq cl (lastl big))]
@[reducible] def lastE (f d cl big : Bool) : L := .i (.lea .q (sR d) ⟨eS f d, some (eM d), 0, wd big, .x1⟩) :: .i (.lea .q (dR d) ⟨.di, some (eM d), 0, wd big, .x1⟩) :: mvI (wd big) (a2 .cx (sR d)) (a2 .cx (dR d)) [.jmp (cq cl .next)]
theorem ent_big : ∀ rel f d cl big, ent rel f d (cq cl (blockl big)) = blocksE f d cl big ∧ ent rel f d (cq cl (lastl big)) = lastE f d cl big ∧ ent rel f d (cq cl .long) = bigE f d cl true ∧
    ent rel f d (cq cl (if f then .slow else .longok)) = bigE f d cl false := by
  intro rel f d cl big; cases f <;> cases d <;> cases cl <;> cases big <;> exact ⟨rfl, rfl, rfl, rfl⟩
theorem ent_slow : ∀ rel d cl, ent rel false d (cq cl .slow) = [.i (.cmp .q (eM d) (.i 32)), .jcc .a (cq cl .slowlong), .i (.glob (sR d) 1), .i (.shl .q (eO false d) (eO false d) 5), .i (.avx (.ld 32 13 (a2 (sR d) (eO false d)))),
      .i (.avx (.permbm 13 13 (a2 .cx (eS false d)))), .i (.avx (.st 32 (a2 .cx .di) 13)), .jmp (cq cl .next)] ∧
    ent rel false d (cq cl .slowlong) = [.i (.cmp .q (eO false d) (.i 32)), .jcc .ae (cq cl .longok), .i (.mov .q (eO false d) (.r .f3)), .i (.stn (a1 (eO false d) 24) 1), .jmp (cq cl .longok)] := by
  intro rel d cl; cases d <;> cases cl <;> exact ⟨rfl, rfl⟩

/-! ### On to the next operation -/
theorem enext_ok {dv : Nat} (hi : q.i < q.n ∧ q.n ≤ 64) (bd : D + n + dv / 16777216 < 281474976710656) (dl : dv < 4294967296) (R : EgS d q Li D S s) (mr : s.get (eM d) = n) (gr : s.get (eG d) = dv)
    (g : ∀ v, EgS d { q with i := q.i + 1 } Li (D + n + dv / 16777216) S v → v.m = s.m → Asm.Run (ent rel f d) q.W Q (ent rel f d (if q.i + 1 < q.n then cq cl .loop else .bend)) v) :
    Asm.Run (ent rel f d) q.W Q (nextE d cl) s := by
  have ax := R.ax; have di := R.di; have ix' := R.ix
  cases d with
  | false =>
    have fin : EgS false { q with i := q.i + 1 } Li (D + n + dv / 16777216) S { s with di := D + n + dv / 16777216, si := q.i + 1, r13 := dv / 16777216 } :=
      ⟨R.ax, R.bx, R.cx, R.dx, rfl, rfl, R.bo, (fun h => by cases h), { R.sl with arr := R.sl.arr.at }⟩
    rne
    x1; x1; x1; x1; x1
    rw [show s.di + s.r10 + s.r13 / 16777216 = D + n + dv / 16777216 by rw [di, mr, gr], show s.si + 1 = q.i + 1 by omega, show s.r13 / 16777216 = dv / 16777216 by rw [gr]]
    xj h
    · rw [ite_eq_left (by omega)] at g; exact g _ fin rfl
    · rw [ite_eq_right (by omega)] at g; exact .jmp (g _ fin rfl)
  | true =>
    have fin : EgS true { q with i := q.i + 1 } Li (D + n + dv / 16777216) S { s with di := D + n + dv / 16777216, r9 := q.i + 1, r14 := dv / 16777216 } :=
      ⟨R.ax, R.bx, R.cx, R.dx, rfl, rfl, R.bo, R.si, { R.sl with arr := R.sl.arr.at }⟩
    rne
    x1; x1; x1; x1; x1
    rw [show s.di + s.r11 + s.r14 / 16777216 = D + n + dv / 16777216 by rw [di, mr, gr], show s.r9 + 1 = q.i + 1 by omega, show s.r14 / 16777216 = dv / 16777216 by rw [gr]]
    xj h
    · rw [ite_eq_left (by omega)] at g; exact g _ fin rfl
    · rw [ite_eq_right (by omega)] at g; exact .jmp (g _ fin rfl)

/-! ### The offset -/
theorem ebound_ok (R : EgS d q Li D S s) (hr : r = min o D) (ncl : cl = false → o ≤ D) (or : s.get (eO f d) = o)
    (g : ∀ u, EgS d q Li D S u → u.get (eO f d) = r → u.m = s.m → Asm.Run (ent rel f d) q.W Q (matE f d cl) u) : Asm.Run (ent rel f d) q.W Q (boundE f d cl) s := by
  cases cl with
  | false => exact g s R (by rw [hr, or]; have := ncl rfl; omega) rfl
  | true =>
    have di := R.di
    have c := ent_litback rel f d true
    simp only [boundE, ite_true]
    cases f <;> cases d <;>
    each_goal
      rne
      x1; xj h
      · rw [c.2.2.2]
        x1
        refine .jmp ?_
        rw [c.2.2.1]; exact g _ R (by oge) rfl
      · refine .jmp ?_
        rw [c.2.2.1]; exact g _ R (by oge) rfl

/-- From the literals, `x` of them, to the match. In flat blocks the token is at most 135 here, as it is 0 for an entry. -/
theorem elitback_ok (O : Enow q F top f d cl e t) (B : LitE f d q e m x o t w s) (hx : x = (litLen q.c t e).1) (ho : o = (Ent.adv q.b q.c t e).last) (hD : D = e.len + x)
    (hr : r = min (if f then max o (min (tkv t / 4) 32) else o) D)
    (g : ∀ u, EgS d q (e.lit + x) D o u → u.get (eO f d) = r → u.m = s.m → Asm.Run (ent rel f d) q.W Q (matE f d cl) u) : Asm.Run (ent rel f d) q.W Q (litbackE f d cl) s := by
  have E := O.E; have ls := O.lits; have top := E.top; have rm := E.room; have h32 := O.pos.2; have ncl := O.ncl
  have ft := O.fits e.len (by have := O.room; omega) (by omega)
  have lF : (Ent.cap q.W F).lit = F.lit := rfl
  have bl := E.bnd (E.lit (q.A.lit + F.lit) 64 (by omega) (by omega)) (by decide)
  have tk : tkv t / 4 ≤ 33 := by unfold tkv; split <;> omega
  obtain ⟨R, lr, or, mr, P⟩ := B
  have dx := R.dx; have di := R.di
  rw [← hx, ← ho] at ncl
  -- The offset is raised in flat blocks.
  have go : f = true → ∀ u, EgS d q (e.lit + x) D o u → u.get (eO f d) = o → u.get (eM d) = tkv t → u.m = s.m →
      Asm.Run (ent rel f d) q.W Q [.i (.shr .q (eM d) (eM d) 2), .i (.cmp .q (eO f d) (.r (eM d))), .jcc .b (cq cl .raise), .jmp (cq cl .raised)] u := by
    intro hf u R or mr em
    subst hf
    have h32 := h32 rfl
    simp only [ite_true] at hr
    have fin : ∀ u, EgS d q (e.lit + x) D o u → u.get (eO true d) = max o (min (tkv t / 4) 32) → u.m = s.m → Asm.Run (ent rel true d) q.W Q (ent rel true d (cq cl .raised)) u := by
      intro u R or em
      rw [(ent_raise rel d cl).1]
      exact ebound_ok R hr (fun h => by have := (ncl h).2; omega) or fun v a b c => g v a b (c.trans em)
    have c := ent_raise rel d cl
    generalize tkv t = tk' at *
    cases d <;>
    each_goal
      rne
      x1; x1; xj h
      · rw [c.2.2]
        x1; xj h1
        · rw [c.2.1]
          x1; exact .jmp (fin _ R (by oge) em)
        · x1; xj h2
          · exact fin _ R (by oge) em
          · x1; exact .jmp (fin _ R (by oge) em)
      · exact .jmp (fin _ R (by oge) em)
  cases f with
  | true =>
    have go := go rfl
    have mr := mr rfl
    cases d <;>
    each_goal
      simp only [litbackE, Bool.false_eq_true, ite_true, ite_false, List.cons_append, List.nil_append]
      rne
      first
      | (x1; x1; x1; exact go _ (R.to (by oge) (by oge) fun _ => or) or mr rfl)
      | (x1; x1; exact go _ (R.to (by oge) (by oge) fun h => nomatch h) or mr rfl)
  | false =>
    clear go
    simp only [Bool.false_eq_true, ite_false] at hr
    cases d <;>
    each_goal
      simp only [litbackE, Bool.false_eq_true, ite_true, ite_false, List.cons_append, List.nil_append]
      rne
      x1; x1; try x1
      exact ebound_ok (R.to (by oge) (by oge) (by first | exact fun _ => or | exact (fun h => by cases h))) hr (fun h => by have := (ncl h).2; omega) or fun v a b c => g v a b c

/-! ### The match -/
/-- `w` bytes of a match of `n` are written, if `b` holds. -/
structure MatS (f d : Bool) (q : EPar) (Li D S r n w : Nat) (b : Prop) (mb : Nat → Byte) (s : St) : Prop where
  R : EgS d q Li D S s
  mr : s.get (eM d) = n
  sr : s.get (eS f d) = D - r
  gr : s.get (eG d) = 0
  P : Agb b mb s.m (spec mb (q.W.lo + D) r) (q.W.lo + D) q.W.hi (q.W.lo + D + w)

theorem ebig_ok {b : Prop} {mb : Nat → Byte} (E : Env q.W q.A q.N F) (lim : q.lim + 128 = top) (tb : top < 4611686018427387905) (hr : 0 < r ∧ r ≤ D) (n3 : n ≤ 288) (hn : if big then 64 < n ∧ w = 64 else 32 < n ∧ w = 0) (hb : b → wd big ≤ r)
    (hD : D ≤ q.W.hi - q.W.lo) (ft : D + n ≤ top → D + n ≤ q.W.hi - q.W.lo) (M : MatS f d q Li D S r n w b mb s)
    (gp : top < D + n → ∀ u : St, u.f3 = q.W.tlo → u.bx = q.A.tok + q.k → Agb b mb u.m (spec mb (q.W.lo + D) r) (q.W.lo + D) q.W.hi (q.W.lo + D) → Asm.Run (ent rel f d) q.W Q (ent rel f d .past) u)
    (g : ∀ u, D + n ≤ q.W.hi - q.W.lo → MatS f d q Li D S r n n b mb u → Asm.Run (ent rel f d) q.W Q (ent rel f d (cq cl .next)) u) :
    Asm.Run (ent rel f d) q.W Q (bigE f d cl big) s := by
  have top' := E.top; have rm := E.room
  have last : D + n ≤ q.W.hi - q.W.lo → ∀ w' u, n ≤ w' + wd big → wd big ≤ n → MatS f d q Li D S r n w' b mb u → Asm.Run (ent rel f d) q.W Q (ent rel f d (cq cl (lastl big))) u := by
    intro fit w' u hw hn' ⟨R, mr, sr, gr, P⟩
    rw [(ent_big rel f d cl big).2.1]
    have cx := R.cx; have di := R.di
    obtain ⟨z, hz⟩ : ∃ z, z = n - wd big := ⟨_, rfl⟩
    cases big <;> cases f <;> cases d <;>
    each_goal
      simp only [lastE, wd, Bool.false_eq_true, ite_false, ite_true] at *
      rne
      x1; x1
      refine mv_ok (S := q.W.lo + (D - r) + z) (D' := q.W.lo + D + z) (g := _) (by ad) (by ad) (by decide) (Nat.le_refl _) (.inl (.inl (by omega))) P (by omega) (by omega) (by omega) (by omega)
        (back_src hr hb (by omega) rfl rfl) fun m1 y1 P => .jmp (g _ fit ⟨R.z13, mr, sr, gr, P.to (by omega)⟩)
  have loop := fun (fit : D + n ≤ q.W.hi - q.W.lo) (T : Nat) (hT : w + wd big * T < n) (hT' : n ≤ w + wd big * T + wd big) (hn' : wd big ≤ n) => rounds (code' := ent rel f d) (W := q.W) (Q := Q) (l := cq cl (blockl big)) (l' := cq cl (lastl big))
    (fun j s => MatS f d q Li D S r n (w + wd big * j) b mb s ∧ s.get (eO f d) = T - j ∧ s.get (sR d) = D - r + (w + wd big * j) ∧ s.get (dR d) = D + (w + wd big * j)) T (fun j s hj ⟨⟨R, mr, sr, gr, P⟩, h11, h12, h13⟩ g => by
      rw [(ent_big rel f d cl big).1]
      have cx := R.cx
      obtain ⟨z, hz⟩ : ∃ z, z = w + wd big * j := ⟨_, rfl⟩
      cases big <;> cases f <;> cases d <;>
      each_goal
        simp only [blocksE, wd, Bool.false_eq_true, ite_false, ite_true] at *
        rne
        refine mv_ok (S := q.W.lo + (D - r) + z) (D' := q.W.lo + D + z) (g := _) (by ad) (by ad) (by decide) (Nat.le_refl _) (.inl (.inl (by omega))) P (by omega) (by omega) (by omega) (by omega)
          (back_src hr hb (by omega) rfl rfl) fun m1 y1 P => ?_
        x1; x1; x1; xj h
        · rw [ite_eq_left (by omega)] at g
          exact g _ ⟨⟨R.z13, mr, sr, gr, P.to (by omega)⟩, by oge, by oge, by oge⟩
        · rw [ite_eq_right (by omega)] at g
          exact .jmp (g _ ⟨⟨R.z13, mr, sr, gr, P.to (by omega)⟩, by oge, by oge, by oge⟩))
    (fun u ⟨M, _⟩ => last fit _ u hT' hn' M)
  obtain ⟨R, mr, sr, gr, P⟩ := M
  have di := R.di; have g7 := R.sl.g7
  obtain ⟨T, hT⟩ : ∃ T, T = (n - (if big then 65 else 1)) / wd big := ⟨_, rfl⟩
  cases big <;> cases f <;> cases d <;>
  each_goal
    simp only [bigE, wd, Bool.false_eq_true, ite_false, ite_true] at *
    rne
    x1; x1; xj h
    · exact gp (by omega) _ R.sl.f3 R.bx (P.to (by omega))
    · have fit := ft (by omega)
      x1; x1; x1; x1; xj h1
      · exact last fit w _ (by omega) (by omega) ⟨R, mr, sr, gr, P⟩
      · exact .jmp (loop fit T (by omega) (by omega) (by omega) T 0 _ (Nat.zero_add _) (by omega) ⟨⟨R, mr, sr, gr, P.to (by omega)⟩, by oge, by oge, by oge⟩)

/-- By a row of the table. -/
theorem epat_ok (E : Env q.W q.A q.N F) (T : Tabs q.W q.m0) (K : Kept q.W q.m0 s.m) (hr : 0 < r ∧ r ≤ D) (hn : r ≤ 32 ∧ n ≤ 32) (room : q.W.lo + D + 64 ≤ q.W.hi) (or : s.get (eO false d) = r) (M : MatS false d q Li D S r n 0 True s.m s)
    (g : ∀ u, MatS false d q Li D S r n n True s.m u → Asm.Run (ent rel false d) q.W Q (ent rel false d (cq cl .next)) u) :
    Asm.Run (ent rel false d) q.W Q [.i (.glob (sR d) 1), .i (.shl .q (eO false d) (eO false d) 5), .i (.avx (.ld 32 13 (a2 (sR d) (eO false d)))), .i (.avx (.permbm 13 13 (a2 .cx (eS false d)))), .i (.avx (.st 32 (a2 .cx .di) 13)), .jmp (cq cl .next)] s := by
  obtain ⟨R, mr, sr, gr, P⟩ := M
  have top := E.top; have cx := R.cx; have di := R.di
  have gp := T.pat r hn.1
  have bp := E.bnd gp (by decide)
  cases d <;>
  each_goal
    rne
    x1; x1
    zl (by rw [or, Nat.mul_comm]; exact gp)
    z1
    refine st_ok (D' := q.W.lo + D) (g := n) (by ad) (by decide) hn.2 P (by omega) (by omega) (by omega) (by omega) (fun _ _ j hj => ?_) fun m1 P => .jmp (g _ ⟨R.z13.z13, mr, sr, gr, P⟩)
    rw [setz_same, el_pat (r := r) (by omega) hn.1 (by
      rw [setz_same, el_vec (by omega), ite_eq_left (by omega), or, Nat.mul_comm r, E.byte K gp (by omega)]; exact T.patv r j hn.1 (by omega))]
    rw [spec_mod hr.1 (by omega), Simd.ix, ite_eq_right (by omega)]
    congr 1; omega
end Minlz.Simd.AVX512
