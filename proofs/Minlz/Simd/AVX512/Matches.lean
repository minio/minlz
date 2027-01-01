import Minlz.Simd.AVX512.Clamp
/-! The copies of the loops with AVX-512: the matches. -/
namespace Minlz.Simd.AVX512
open Minlz.Asm Minlz.AMD64
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {q : Par} {m0 m : Nat → Byte} {Q : St → Prop} {p : Pos} {f d mn cl : Bool} {e : Esc} {ρ : Bool} {F : Pos} {D Li S X r t n : Nat} {s : St}

/-- What is `r` bytes before a copy is what it should leave. -/
theorem spec_src {m : Nat → Byte} {lo j : Nat} (hr : 0 < r ∧ r ≤ D) (hj : j < r) : m (lo + (D - r) + j) = spec m (lo + D) r (lo + D + j) := by
  rw [spec_mod hr.1 (by omega), Nat.mod_eq_of_lt hj]; congr 1; omega
/-- The code that copies by a row of the table. -/
@[reducible] def patI (d mn cl : Bool) (l : Lab) : L := [.i (.glob (TP d) 1), .i (.shl .q (OR d mn) (OR d mn) 5), .i (.avx (.ld 32 13 (a2 (TP d) (OR d mn)))), .i (.avx (.permbm 13 13 (a2 .cx (BR d mn)))),
  .i (.avx (.st 32 (a2 .cx .di) 13)), .jmp (cq cl l)]
theorem pat_ok {code' : Lab → L} {l : Lab} {w : Nat} (E : Env q.W q.A q.N F) (T : Tabs q.W m0) (K : Kept q.W m0 s.m) (R : RgS d mn q Li D S X s) (or : s.get (OR d mn) = r) (mr : s.get (MR d) = n)
    (br : s.get (BR d mn) = D - r) (hr : 0 < r ∧ r ≤ D) (hn : r ≤ 32 ∧ w ≤ 32) (room : q.W.lo + D + 64 ≤ q.W.hi)
    (g : ∀ u, RgS d mn q Li D S X u → u.get (MR d) = n → u.get (BR d mn) = D - r → Agb True s.m u.m (spec s.m (q.W.lo + D) r) (q.W.lo + D) q.W.hi (q.W.lo + D + w) → Asm.Run code' q.W Q (code' (cq cl l)) u) :
    Asm.Run code' q.W Q (patI d mn cl l) s := by
  have top := E.top; have cx := R.cx; have di := R.di
  have gp := T.pat r hn.1
  have bp := E.bnd gp (by decide)
  have P : Agb True s.m s.m (spec s.m (q.W.lo + D) r) (q.W.lo + D) q.W.hi (q.W.lo + D) := ⟨.start, fun _ => .start⟩
  cases d <;> cases mn <;>
  each_goal
    rn
    x1; x1
    zl (by rw [or, Nat.mul_comm]; exact gp)
    z1
    refine st_ok (D' := q.W.lo + D) (g := w) (by ad) (by decide) hn.2 P (by omega) (by omega) (by omega) (by omega) (fun _ _ j hj => ?_) fun m1 P => .jmp (g _ (R.z13.z13) mr br P)
    rw [setz_same, el_pat (r := r) (by omega) hn.1 (by
      rw [setz_same, el_vec (by omega), ite_eq_left (by omega), or, Nat.mul_comm r, E.byte K gp (by omega)]; exact T.patv r j hn.1 (by omega))]
    rw [spec_mod hr.1 (by omega), Simd.ix, ite_eq_right (by omega)]
    congr 1; omega

/-! ### After the first 32 bytes, with a long length in the stream of escapes -/
/-- In a copy from `r` back, `w` bytes that are not more than that, once what is before them is right. -/
theorem back_src {mb m : Nat → Byte} {b : Prop} {lo x y w o S' D' : Nat} (hr : 0 < r ∧ r ≤ D) (hb : b → w ≤ r) (hx : lo + D + o ≤ x) (hS : S' = lo + (D - r) + o) (hD : D' = lo + D + o) :
    b → Ag mb m (spec mb (lo + D) r) (lo + D) y x → ∀ j, j < w → m (S' + j) = spec mb (lo + D) r (D' + j) := fun h A j hj => by
  have := hb h
  subst hS hD
  exact (Ag.low A (by omega)).trans (spec_per hr.1 .one (by omega) (by omega))
@[reducible] def longloopF (d cl : Bool) : L := two (a2 .cx (BR d false) ·) (a2 .cx (TP d) ·)
  [.i (.add .q (BR d false) (BR d false) (.i 64)), .i (.add .q (TP d) (TP d) (.i 64)), .i (.subs .r10 .r10 (.i 64)), .jcc .a (cq cl .longloop), .jmp (cq cl .next)]
@[reducible] def longokF (d cl : Bool) : L :=
  [.i (.saved (MR d)), .i (.ld 1 .r10 (a1 (MR d))), .i (.inc .q (MR d)), .i (.result (.r (MR d))), .i (.lea .q (MR d) (a1 .r10 33)),
   .i (.lea .q (BR d false) (a1 (BR d false) 32)), .i (.lea .q (TP d) (a1 .di 32))] ++ two (a2 .cx (BR d false) ·) (a2 .cx (TP d) ·)
  [.i (.subs .r10 .r10 (.i 63)), .jcc .be (cq cl .next), .i (.add .q (BR d false) (BR d false) (.i 64)), .i (.add .q (TP d) (TP d) (.i 64)), .jmp (cq cl .longloop)]
/-- Where the rest of a long match begins. -/
@[reducible] def longl (f : Bool) : Lab := if f then .long else .longok
theorem code_longF : ∀ ρ f d cl, code ρ f d .few (cq cl (longl f)) = longokF d cl ∧ code ρ f d .few (cq cl .longloop) = longloopF d cl ∧
    code ρ false d .few (cq cl .long) = [.i (.mov .q (MR d) (.r .di)), .i (.subs (MR d) (MR d) (.r (BR d false))), .i (.cmp .q (MR d) (.i 32)), .jcc .ae (cq cl .longok), .i (.arg (MR d) (.p (stArg ρ false))),
      .i (.stn (a1 (MR d) 24) 1), .jmp (cq cl .longok)] := by
  intro ρ f d cl; cases ρ <;> cases f <;> cases d <;> cases cl <;> exact ⟨rfl, rfl, rfl⟩

/-- `w` bytes of a match of `n` are written, if `b` holds. -/
structure MatB (d mn : Bool) (q : Par) (Li D S X r n w : Nat) (b : Prop) (mb : Nat → Byte) (s : St) : Prop where
  R : RgS d mn q Li D S X s
  mr : s.get (MR d) = n
  P : Agb b mb s.m (spec mb (q.W.lo + D) r) (q.W.lo + D) q.W.hi (q.W.lo + D + w)
theorem longokF_ok {mb : Nat → Byte} (E : Env q.W q.A q.N F) (H : q.A.Has m0 q.c) (k1 : Kept q.W m0 mb) (h2 : D + (33 + (q.c.esc X).toNat) ≤ F.len) (h3 : X < F.esc) (hr : 0 < r ∧ r ≤ D)
    (R : RgS d false q Li D S X s) (br : s.get (BR d false) = D - r) (P : Agb (32 ≤ r) mb s.m (spec mb (q.W.lo + D) r) (q.W.lo + D) q.W.hi (q.W.lo + D + 32))
    (g : ∀ u, MatB d false q Li D S (X + 1) r (33 + (q.c.esc X).toNat) (33 + (q.c.esc X).toNat) (32 ≤ r) mb u → Asm.Run (code ρ f d .few) q.W Q (code ρ f d .few (cq cl .next)) u) :
    Asm.Run (code ρ f d .few) q.W Q (code ρ f d .few (cq cl (longl f))) s := by
  have top := E.top; have room := E.room
  have ge := E.esc (q.A.esc + X) 1 (by omega) (by omega)
  have be := E.bnd ge (by decide)
  have b1 := (q.c.esc X).isLt
  generalize hb : (q.c.esc X).toNat = b at *
  have L := rounds (code' := code ρ f d .few) (W := q.W) (Q := Q) (l := cq cl .longloop) (l' := cq cl .next) (fun j s => MatB d false q Li D S (X + 1) r (33 + b) (96 + 64 * j) (32 ≤ r) mb s ∧
    (j < b / 64 → s.r10 = b - 63 - 64 * j) ∧ s.get (BR d false) = D - r + (96 + 64 * j) ∧ s.get (TP d) = D + (96 + 64 * j)) (b / 64) (fun j s hj ⟨⟨R, mr, P⟩, h11, h12, h13⟩ g => ?_)
    (fun u ⟨⟨R, mr, P⟩, _⟩ => g u ⟨R, mr, P.to (by omega)⟩)
  rotate_left
  · rw [(code_longF ρ f d cl).2.1]
    have cx := R.cx
    have h11 := h11 hj
    cases d <;>
    each_goal
      rn
      refine mv_ok (S := q.W.lo + (D - r) + (96 + 64 * j)) (D' := q.W.lo + D + (96 + 64 * j)) (g := 32) (by ad) (by ad) (by decide) (by decide) (.inl (.inl (by omega))) P (by omega) (by omega) (by omega) (by omega)
        (back_src hr id (by omega) rfl rfl) fun m1 y1 P => ?_
      refine mv_ok (S := q.W.lo + (D - r) + (128 + 64 * j)) (D' := q.W.lo + D + (128 + 64 * j)) (g := 32) (by ad) (by ad) (by decide) (by decide) (.inl (.inl (by omega))) P (by omega) (by omega) (by omega) (by omega)
        (back_src hr id (by omega) rfl rfl) fun m2 y2 P => ?_
      x1; x1; x1; xj h
      · rw [ite_eq_left (by omega)] at g
        exact g _ ⟨⟨R.z13.z13, mr, P.to (by omega)⟩, fun _ => by og, by og, by og⟩
      · rw [ite_eq_right (by omega)] at g
        exact .jmp (g _ ⟨⟨R.z13.z13, mr, P.to (by omega)⟩, fun _ => by og, by og, by og⟩)
  rw [(code_longF ρ f d cl).1]
  have dx := R.dx; have di := R.di; have cx := R.cx; have si := R.si; have rt := R.rt
  simp only [Bool.false_eq_true, ite_false] at rt
  cases d <;>
  each_goal
    rn
    simp only [List.cons_append, List.nil_append]
    x1
    xr (by rw [rt]; exact ge)
    rw [rt, E.le (k1.trans (P.1.kept (by omega) (Nat.le_refl _))) ge, le_one, H.esc, hb]
    iterate 5 x1
    refine mv_ok (S := q.W.lo + (D - r) + 32) (D' := q.W.lo + D + 32) (g := 32) (by ad) (by ad) (by decide) (by decide) (.inl (.inl (by omega))) P (by omega) (by omega) (by omega) (by omega)
      (back_src hr id (by omega) rfl rfl) fun m1 y1 P => ?_
    refine mv_ok (S := q.W.lo + (D - r) + 64) (D' := q.W.lo + D + 64) (g := 32) (by ad) (by ad) (by decide) (by decide) (.inl (.inl (by omega))) P (by omega) (by omega) (by omega) (by omega)
      (back_src hr id (by omega) rfl rfl) fun m2 y2 P => ?_
    have rt' : q.A.esc + X + 1 = q.A.esc + if false = true then (go q.c q.k q.n q.p).esc else X + 1 := rfl
    x1; xj h
    · exact g _ ⟨R.z13.z13.to dx di si rt', by og, P.to (by omega)⟩
    · x1; x1
      exact .jmp (L (b / 64) 0 _ (by omega) (by omega) ⟨⟨R.z13.z13.to dx di si rt', by og, P.to (by omega)⟩, fun _ => by og, by og, by og⟩)

set_option maxRecDepth 20000 in
theorem code_next : ∀ ρ f d cl e, (e ≠ .no → code ρ f d e (cq cl .next) = stepI d cl) ∧ (many e = false → code ρ false d e (cq cl .check) = checkI d cl e ∧ code ρ false d e (cq cl .pattern) = patI d false cl .check) := by
  intro ρ f d cl e; cases ρ <;> cases e <;> cases f <;> cases d <;> cases cl <;>
    first | exact ⟨fun h => absurd rfl h, fun _ => ⟨rfl, rfl⟩⟩ | exact ⟨fun _ => rfl, fun _ => ⟨rfl, rfl⟩⟩ | exact ⟨fun _ => rfl, fun h => by cases h⟩

/-- What is left after the first 32 bytes, where the token has the length: nothing, or the rest of a long match, which is refused if it copies from less than 32 back. -/
theorem after_ok {X' : Nat} {m1 : Nat → Byte} (E : Env q.W q.A q.N F) (H : q.A.Has m0 q.c) (hs : f = false → q.W.args (stArg ρ false) = q.W.tlo) (he : many e = false) (k1 : Kept q.W m0 m1) (h2 : D + n ≤ F.len) (h3 : X' ≤ F.esc)
    (hr : 0 < r ∧ r ≤ D) (t4 : t ≤ 33) (short : t ≠ 33 → n = t ∧ X' = X) (long : t = 33 → n = 33 + (q.c.esc X).toNat ∧ X' = X + 1 ∧ e = .few) (hf : f = true → min n 32 ≤ r)
    (R : RgS d false q Li D S X s) (mr : s.get (MR d) = t) (br : s.get (BR d false) = D - r) (P : Agb True m1 s.m (spec m1 (q.W.lo + D) r) (q.W.lo + D) q.W.hi (q.W.lo + D + min t 32))
    (g : ∀ u, RgS d false q Li D S X' u → u.get (MR d) = n → Matd q.W (q.W.lo + D) n r m1 u.m → Asm.Run (code ρ f d e) q.W Q (stepI d cl) u) : Asm.Run (code ρ f d e) q.W Q (checkI d cl e) s := by
  have top := E.top; have room := E.room
  have sh : t ≠ 33 → ∀ u, RgS d false q Li D S X u → u.get (MR d) = t → u.m = s.m → Asm.Run (code ρ f d e) q.W Q (stepI d cl) u := by
    intro z u R' h1 em
    obtain ⟨rfl, rfl⟩ := short z
    refine g u R' h1 (em ▸ (P.to (by omega)).matd E (by omega) (fun _ _ _ => rfl) (fun x => ?_) fun _ => ⟨rfl, trivial⟩)
    simp only [Bad] at x; omega
  cases e with
  | many => cases he
  | no => exact sh (fun z => by have := (long z).2.2; cases this) s R mr rfl
  | few =>
    have fin : ∀ mb u, RgS d false q Li D S X u → u.get (BR d false) = D - r → Kept q.W m1 mb → (Bad n r → bad q.W mb = 1) → (¬ Bad n r → mb = m1) → t = 33 →
        Agb (32 ≤ r) mb u.m (spec mb (q.W.lo + D) r) (q.W.lo + D) q.W.hi (q.W.lo + D + 32) → Asm.Run (code ρ f d .few) q.W Q (code ρ f d .few (cq cl (longl f))) u := by
      intro mb u R' h1 kb b1 b2 z P'
      obtain ⟨rfl, rfl, -⟩ := long z
      refine longokF_ok E H (k1.trans kb) h2 (by omega) hr R' h1 P' fun v ⟨Rv, mv, Pv⟩ => ?_
      rw [(code_next ρ f d cl .few).1 (by decide)]
      refine g v Rv mv (Pv.matd E (by omega) kb b1 fun x => ⟨b2 x, ?_⟩)
      simp only [Bad] at x; omega
    have di := R.di
    cases d <;>
    each_goal
      rn
      x1; xj h
      · have w : ∀ b, Agb b m1 s.m (spec m1 (q.W.lo + D) r) (q.W.lo + D) q.W.hi (q.W.lo + D + 32) := fun b => ⟨P.1, fun _ => (P.2 trivial).to (by omega)⟩
        have n33 := (long (by omega)).1
        cases f with
        | true => exact fin m1 _ R br (fun _ _ _ => rfl) (fun x => by simp only [Bad] at x; have := hf rfl; omega) (fun _ => rfl) (by omega) (w _)
        | false =>
          have st := E.st
          rw [(code_longF ρ false _ cl).2.2]
          rn
          x1; x1; x1; xj h'
          · exact fin m1 _ R br (fun _ _ _ => rfl) (fun x => by simp only [Bad] at x; omega) (fun _ => rfl) (by omega) (w _)
          · x1
            rw [hs rfl]
            x1
            have ⟨r1, r2, r3⟩ := Agb.refuse E P.1 (h := 32 ≤ r) (by omega)
            exact .jmp (fin (put m1 (q.W.tlo + 24) 8 (byteOf 1)) _ R br r1 (fun _ => r2) (fun x => absurd (.inl ⟨by omega, by omega⟩) x) (by omega) (r3 _))
      · refine .jmp ?_
        rw [(code_next ρ f _ cl .few).1 (by decide)]
        exact sh (by omega) _ R (by og) rfl

/-- A match whose length is in the token, after it is known where it copies from. -/
theorem matF_ok {X' : Nat} (E : Env q.W q.A q.N F) (H : q.A.Has m0 q.c) (T : Tabs q.W m0) (hs : f = false → q.W.args (stArg ρ false) = q.W.tlo) (he : many e = false) (k1 : Kept q.W m0 s.m) (h2 : D + n ≤ F.len) (h3 : X' ≤ F.esc)
    (hr : 0 < r ∧ r ≤ D) (t4 : t / 4 ≤ 33) (short : t / 4 ≠ 33 → n = t / 4 ∧ X' = X) (long : t / 4 = 33 → n = 33 + (q.c.esc X).toNat ∧ X' = X + 1 ∧ e = .few) (hf : f = true → min n 32 ≤ r)
    (R : RgS d false q Li D S X s) (or : s.get (OR d false) = r) (mr : s.get (MR d) = if f && d then t / 4 else t)
    (g : ∀ u, RgS d false q Li D S X' u → u.get (MR d) = n → Matd q.W (q.W.lo + D) n r s.m u.m → Asm.Run (code ρ f d e) q.W Q (stepI d cl) u) : Asm.Run (code ρ f d e) q.W Q (matI f d cl e) s := by
  have top := E.top; have room := E.room
  have cx := R.cx; have di := R.di
  have fin : ∀ u, RgS d false q Li D S X u → u.get (MR d) = t / 4 → u.get (BR d false) = D - r → Agb True s.m u.m (spec s.m (q.W.lo + D) r) (q.W.lo + D) q.W.hi (q.W.lo + D + min (t / 4) 32) →
      Asm.Run (code ρ f d e) q.W Q (checkI d cl e) u := fun u R' h1 h2' P => after_ok E H hs he k1 h2 h3 hr t4 short long hf R' h1 h2' P g
  have P : Agb True s.m s.m (spec s.m (q.W.lo + D) r) (q.W.lo + D) q.W.hi (q.W.lo + D) := ⟨.start, fun _ => .start⟩
  have hn : min (t / 4) 32 ≤ min n 32 := by
    by_cases z : t / 4 = 33
    · have := (long z).1; omega
    · have := (short z).1; omega
  simp only [matI, copyI, he, Bool.false_eq_true, ite_false]
  cases f with
  | true =>
    have hf := hf rfl
    have mv : ∀ u, RgS d false q Li D S X u → u.get (MR d) = t / 4 → u.get (BR d false) = D - r → u.m = s.m → Asm.Run (code ρ true d e) q.W Q (mvI 32 (a2 .cx (BR d false)) (a2 .cx .di) (checkI d cl e)) u := by
      intro u R' h1 h2 em
      have cx := R'.cx; have di := R'.di
      rw [← em] at fin P
      cases d <;>
      each_goal
        rn
        refine mv_ok (S := q.W.lo + (D - r)) (D' := q.W.lo + D) (g := min (t / 4) 32) (by ad) (by ad) (by decide) (by omega) (.inl (.inl (by omega))) P (by omega) (by omega) (by omega) (by omega)
          (fun _ _ j hj => spec_src hr (by omega)) fun m1 y1 P => fin _ R'.z13 h1 h2 P
    cases d <;>
    each_goal
      simp only [Bool.true_and, Bool.false_eq_true, ite_false, ite_true, List.cons_append, List.nil_append] at mr ⊢
      rn
      xs
      exact mv _ R (by og) (by og) rfl
  | false =>
    simp only [Bool.false_and, Bool.false_eq_true, ite_false, List.cons_append, List.nil_append] at mr ⊢
    have ck : ∀ u, RgS d false q Li D S X u → u.get (MR d) = t / 4 → u.get (BR d false) = D - r → Agb True s.m u.m (spec s.m (q.W.lo + D) r) (q.W.lo + D) q.W.hi (q.W.lo + D + min (t / 4) 32) →
      Asm.Run (code ρ false d e) q.W Q (code ρ false d e (cq cl .check)) u := by rw [((code_next ρ false d cl e).2 he).1]; exact fin
    cases d <;>
    each_goal
      rn
      x1; x1; x1; x1; xj h
      · rw [((code_next ρ false _ cl e).2 he).2]
        refine pat_ok (n := t / 4) (w := min (t / 4) 32) E T k1 R (by og) (by og) (by og) hr (by omega) (by omega) ck
      · refine mv_ok (S := q.W.lo + (D - r)) (D' := q.W.lo + D) (g := min (t / 4) 32) (by ad) (by ad) (by decide) (by omega) (.inl (.inl (by omega))) P (by omega) (by omega) (by omega) (by omega)
          (fun _ _ j hj => spec_src hr (by omega)) fun m1 y1 P => .jmp (ck _ R.z13 (by og) (by og) P)

/-! ### Where the length is known -/
/-- Blocks of 64 bytes, for what is left of a long match, or of 32 bytes, for one that copies from less than its length back. -/
@[reducible] def wd (big : Bool) : Nat := if big then 64 else 32
@[reducible] def blockl (big : Bool) : Lab := if big then .longloop else .slowloop
@[reducible] def blocksI (d cl big : Bool) : L := mvI (wd big) (a1 (BR d true)) (a2 .cx (TP d))
  [.i (.add .q (BR d true) (BR d true) (.i (wd big))), .i (.add .q (TP d) (TP d) (.i (wd big))), .i (.dec .q (OR d true)), .jcc .ne (cq cl (blockl big)), .jmp (cq cl .next)]
@[reducible] def longokM (d cl : Bool) : L := [.i (.lea .q (OR d true) (a1 (MR d) 31)), .i (.shr .q (OR d true) (OR d true) 5), .i (.lea .q (BR d true) (a2 .cx (BR d true))), .i (.lea .q (TP d) (a1 .di)), .jmp (cq cl .slowloop)]
@[reducible] def longM (d cl : Bool) : L := [.i (.lea .q (OR d true) ⟨MR d, none, 0, 1, .x1⟩), .i (.shr .q (OR d true) (OR d true) 6), .i (.lea .q (BR d true) (a2 .cx (BR d true) 64)), .i (.lea .q (TP d) (a1 .di 64)),
  .jmp (cq cl .longloop)]
theorem code_longM : ∀ ρ f d cl big, code ρ f d .many (cq cl (blockl big)) = blocksI d cl big ∧ code ρ f d .many (cq cl .long) = longM d cl ∧ code ρ f d .many (cq cl (if f then .slow else .longok)) = longokM d cl ∧
    code ρ false d .many (cq cl .slow) = .i (.cmp .q (MR d) (.i 32)) :: .jcc .a (cq cl .slowlong) :: patI d true cl .next ∧
    code ρ false d .many (cq cl .slowlong) = [.i (.cmp .q (OR d true) (.i 32)), .jcc .ae (cq cl .longok), .i (.arg (OR d true) (.p (stArg ρ false))), .i (.stn (a1 (OR d true) 24) 1), .jmp (cq cl .longok)] := by
  intro ρ f d cl big; cases ρ <;> cases f <;> cases d <;> cases cl <;> cases big <;> exact ⟨rfl, rfl, rfl, rfl, rfl⟩

theorem blocks_ok {big : Bool} {o x : Nat} {b : Prop} {mb : Nat → Byte} (E : Env q.W q.A q.N F) (h2 : D + n ≤ F.len) (hr : 0 < r ∧ r ≤ D) (hx : 0 < x ∧ n ≤ o + wd big * x ∧ o + wd big * x ≤ n + 63) (hb : b → wd big ≤ r)
    (M : MatB d true q Li D S X r n o b mb s) (ct : s.get (OR d true) = x) (br : s.get (BR d true) = q.W.lo + (D - r) + o) (tp : s.get (TP d) = D + o)
    (g : ∀ u, MatB d true q Li D S X r n n b mb u → Asm.Run (code ρ f d .many) q.W Q (code ρ f d .many (cq cl .next)) u) :
    Asm.Run (code ρ f d .many) q.W Q (code ρ f d .many (cq cl (blockl big))) s := by
  have top := E.top; have room := E.room
  refine rounds (code' := code ρ f d .many) (W := q.W) (Q := Q) (l := cq cl (blockl big)) (l' := cq cl .next) (fun j s => MatB d true q Li D S X r n (o + wd big * j) b mb s ∧
    s.get (OR d true) = x - j ∧ s.get (BR d true) = q.W.lo + (D - r) + (o + wd big * j) ∧ s.get (TP d) = D + (o + wd big * j)) x (fun j s hj ⟨⟨R, mr, P⟩, h11, h12, h13⟩ g => ?_)
    (fun u ⟨⟨R, mr, P⟩, _⟩ => g u ⟨R, mr, P.to (by omega)⟩) x 0 s (by omega) hx.1 ⟨M, ct, br, tp⟩
  rw [(code_longM ρ f d cl big).1]
  have cx := R.cx
  cases big <;> cases d <;>
  each_goal
    simp only [blocksI, wd, Bool.false_eq_true, ite_false, ite_true] at *
    rn
    refine mv_ok (S := q.W.lo + (D - r) + (o + _ * j)) (D' := q.W.lo + D + (o + _ * j)) (g := _) (by ad) (by ad) (by decide) (Nat.le_refl _) (.inl (.inl (by omega))) P (by omega) (by omega) (by omega) (by omega)
      (back_src hr hb (by omega) rfl rfl) fun m1 y1 P => ?_
    x1; x1; x1; xj h
    · rw [ite_eq_left (by omega)] at g
      exact g _ ⟨⟨R.z13, mr, P.to (by omega)⟩, by og, by og, by og⟩
    · rw [ite_eq_right (by omega)] at g
      exact .jmp (g _ ⟨⟨R.z13, mr, P.to (by omega)⟩, by og, by og, by og⟩)

/-- A match in the loops for many escapes. -/
theorem matM_ok (E : Env q.W q.A q.N F) (T : Tabs q.W m0) (hs : f = false → q.W.args (stArg ρ false) = q.W.tlo) (harr : 576 ≤ 8 * q.W.arr) (hi : q.i < q.n ∧ q.n ≤ 64) (k1 : Kept q.W m0 s.m) (h2 : D + n ≤ F.len)
    (hr : 0 < r ∧ r ≤ D) (hn : (matchLen q.c (q.c.tok (q.k + q.i)).toNat (go q.c q.k q.i q.p)).1 = n) (n3 : n ≤ 288) (hf : f = true → min n 32 ≤ r)
    (R : RgS d true q Li D S X s) (or : s.get (OR d true) = r)
    (g : ∀ u, RgS d true q Li D S X u → u.get (MR d) = n → Matd q.W (q.W.lo + D) n r s.m u.m → Asm.Run (code ρ f d .many) q.W Q (stepI d cl) u) : Asm.Run (code ρ f d .many) q.W Q (matI f d cl .many) s := by
  have top := E.top; have room := E.room; have st := E.st
  have cx := R.cx; have di := R.di; have ix' := R.ix
  have ln := R.lens.mat rfl q.i hi.1; rw [hn] at ln
  have P : ∀ b, Agb b s.m s.m (spec s.m (q.W.lo + D) r) (q.W.lo + D) q.W.hi (q.W.lo + D) := fun _ => ⟨.start, fun _ => .start⟩
  have fin : ∀ b mb, Kept q.W s.m mb → (Bad n r → bad q.W mb = 1) → (¬ Bad n r → mb = s.m ∧ b) → ∀ u, MatB d true q Li D S X r n n b mb u →
      Asm.Run (code ρ f d .many) q.W Q (code ρ f d .many (cq cl .next)) u := by
    intro b mb kb b1 b2 u ⟨R', mr, P'⟩
    rw [(code_next ρ f d cl .many).1 (by decide)]
    exact g u R' mr (P'.matd E (by omega) kb b1 b2)
  have slow : ∀ b mb u, Kept q.W s.m mb → (Bad n r → bad q.W mb = 1) → (¬ Bad n r → mb = s.m ∧ b) → 32 < n → (b → 32 ≤ r) → RgS d true q Li D S X u → u.get (MR d) = n → u.get (BR d true) = D - r →
      Agb b mb u.m (spec mb (q.W.lo + D) r) (q.W.lo + D) q.W.hi (q.W.lo + D) → Asm.Run (code ρ f d .many) q.W Q (code ρ f d .many (cq cl (if f then .slow else .longok))) u := by
    intro b mb u kb b1 b2 n32 hb R' mr br P'
    have cx := R'.cx; have di := R'.di
    have B := fun s' => @blocks_ok q Q f d cl ρ F D Li S X r n s' false 0 ((n + 31) / 32) b mb
    rw [(code_longM ρ f d cl false).2.2.1]
    cases d <;>
    each_goal
      simp only [wd, Bool.false_eq_true, ite_false] at B
      rn
      xs
      exact .jmp (B _ E h2 hr (by omega) hb ⟨R', mr, P'⟩ (by og) (by og) (by og) (fin b mb kb b1 b2))
  have long : ∀ u, 64 < n → n ≤ r → RgS d true q Li D S X u → u.get (MR d) = n → u.get (BR d true) = D - r → Agb True s.m u.m (spec s.m (q.W.lo + D) r) (q.W.lo + D) q.W.hi (q.W.lo + D + 64) →
      Asm.Run (code ρ f d .many) q.W Q (code ρ f d .many (cq cl .long)) u := by
    intro u n64 nr R' mr br P'
    have cx := R'.cx; have di := R'.di
    have B := fun s' => @blocks_ok q Q f d cl ρ F D Li S X r n s' true 64 ((n - 1) / 64) True s.m
    rw [(code_longM ρ f d cl true).2.1]
    cases d <;>
    each_goal
      simp only [wd, ite_true] at B
      rn
      xs
      exact .jmp (B _ E h2 hr (by omega) (by omega) ⟨R', mr, P'⟩ (by og) (by og) (by og) (fin True s.m (fun _ _ _ => rfl) (fun x => by simp only [Bad] at x; omega) (fun _ => ⟨rfl, trivial⟩)))
  simp only [matI, copyI, many, ite_true]
  cases d <;>
  each_goal
    rn
    x1; x1; z1
    rw [show 448 + 2 * q.i = q.i * 2 + 448 by omega, ← ix'] at ln
    rw [ln]
    x1; xj h
    · cases f with
      | true => exact slow (32 ≤ r) s.m _ (fun _ _ _ => rfl) (fun x => by simp only [Bad] at x; have := hf rfl; omega) (fun _ => ⟨rfl, by have := hf rfl; omega⟩) (by have := hf rfl; omega) id R rfl (by og) (P _)
      | false =>
        rw [(code_longM ρ false _ cl false).2.2.2.1]
        rn
        x1; xj h1
        · rw [(code_longM ρ false _ cl false).2.2.2.2]
          rn
          x1; xj h2'
          · exact slow (32 ≤ r) s.m _ (fun _ _ _ => rfl) (fun x => by simp only [Bad] at x; omega) (fun _ => ⟨rfl, by omega⟩) (by omega) id R rfl (by og) (P _)
          · x1
            rw [hs rfl]
            x1
            have ⟨r1, r2, r3⟩ := Agb.refuse E (P True).1 (h := 32 ≤ r) (by omega)
            exact .jmp (slow (32 ≤ r) (put s.m (q.W.tlo + 24) 8 (byteOf 1)) _ r1 (fun _ => r2) (fun x => absurd (.inl ⟨by omega, by omega⟩) x) (by omega) id R rfl (by og) (r3 _))
        · refine pat_ok (n := n) (w := n) E T k1 R (by og) (by og) (by og) hr (by omega) (by omega) fun u R' h1 h2 P' => fin True s.m (fun _ _ _ => rfl) (fun x => ?_) (fun _ => ⟨rfl, trivial⟩) u ⟨R', h1, P'⟩
          simp only [Bad] at x; omega
    · refine mv_ok (S := q.W.lo + (D - r)) (D' := q.W.lo + D) (g := min n 64) (by ad) (by ad) (by decide) (by omega) (.inl (.inl (by omega))) (P True) (by omega) (by omega) (by omega) (by omega)
        (fun _ _ j hj => spec_src hr (by omega)) fun m1 y1 P' => ?_
      have fin' := fin True s.m (fun _ _ _ => rfl) (fun x => by simp only [Bad] at x; omega) (fun _ => ⟨rfl, trivial⟩)
      x1; xj h1
      · exact long _ (by omega) (by omega) R.z13 rfl (by og) (P'.to (by omega))
      · exact .jmp (fin' _ ⟨R.z13, rfl, P'.to (by omega)⟩)
end Minlz.Simd.AVX512
