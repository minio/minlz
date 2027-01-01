import Minlz.Simd.AVX512.EntOp
/-! The AVX-512 loops for blocks with a phrase book: a match or an entry. -/
namespace Minlz.Simd.AVX512
open Minlz.Asm Minlz.AMD64
open Minlz.Simd.Ent (Book isE)
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {q : EPar} {Q : St → Prop} {e : Pos} {rel f d cl : Bool} {F : Pos} {t top r n D Li S : Nat} {s : St}

/-- What the code finds of the match: where it copies from, and how long it is. -/
@[reducible] def cmpE (f d cl : Bool) : L := .i (.cmp .q (eO f d) (.r (eM d))) :: .jcc .b (cq cl .slow) :: mvI 64 (a2 .cx (eS f d)) (a2 .cx .di) [.i (.cmp .q (eM d) (.i 64)), .jcc .a (cq cl .long), .jmp (cq cl .next)]
theorem emat_head {code : Lab → L} {dv : Nat} (hi : q.i < q.n ∧ q.n ≤ 64) (harr : 1168 ≤ 8 * q.W.arr) (hr : r ≤ D) (bD : D < 281474976710656) (R : EgS d q Li D S s) (or : s.get (eO f d) = r)
    (dE : le s.zs.a (576 + 4 * q.i) 4 = dv) (mE : le s.zs.a (448 + 2 * q.i) 2 = n)
    (g : ∀ u, EgS d q Li D S u → u.m = s.m → u.get (eO f d) = r → u.get (eM d) = n → u.get (eG d) = dv →
      u.get (eS f d) = (if dv = 0 then D - r else (dv % 16777216 + (q.bk + 18446744073709551616 - q.W.lo) % 18446744073709551616) % 18446744073709551616) → Asm.Run code q.W Q (cmpE f d cl) u) :
    Asm.Run code q.W Q (matE f d cl) s := by
  have di := R.di; have ix' := R.ix; have bo := R.bo
  have dl : dv < 4294967296 := by have := le_lt s.zs.a (576 + 4 * q.i) 4; omega
  cases f <;> cases d <;>
  each_goal
    rne
    rw [show 576 + 4 * q.i = q.i * 4 + 576 by omega, ← ix'] at dE
    rw [show 448 + 2 * q.i = q.i * 2 + 448 by omega, ← ix'] at mE
    x1; x1; z1
    rw [dE]
    x1; x1; x1; x1; x1; z1
    rw [mE]
    refine g _ (R.to R.dx R.di R.si) rfl or rfl rfl ?_
    rne
    rw [di, or, bo]
    by_cases z : dv = 0
    · simp [holds, z]
    · simp [holds, z]

/-- A match, or an entry, from where the code finds which it is. -/
theorem emat_ok (O : Enow q F top f d cl e t) (K1 : Kept q.W q.m0 s.m) (hD : D = e.len + (litLen q.c t e).1) (h64 : D + 64 ≤ top) (hr : 0 < r ∧ r ≤ D)
    (hf : f = true → t < 136 → min (matchLen q.c t e).1 32 ≤ r) (R : EgS d q Li D S s) (or : s.get (eO f d) = r)
    (gp : ∀ u : St, t < 136 → top < D + (matchLen q.c t e).1 → u.f3 = q.W.tlo → u.bx = q.A.tok + q.k → Kept q.W q.m0 u.m → Asm.Run (ent rel f d) q.W Q (ent rel f d .past) u)
    (gm : ∀ u, t < 136 → D + (matchLen q.c t e).1 ≤ q.W.hi - q.W.lo → Matd q.W (q.W.lo + D) (matchLen q.c t e).1 r s.m u.m → EgS d { q with i := q.i + 1 } Li (D + (matchLen q.c t e).1) S u →
      Asm.Run (ent rel f d) q.W Q (ent rel f d (if q.i + 1 < q.n then cq cl .loop else .bend)) u)
    (ge : ∀ u, ¬ t < 136 → (q.b (Ent.num q.c t e)).length ≤ 64 → Ag s.m u.m (fun i => (q.b (Ent.num q.c t e)).getD (i - (q.W.lo + D)) 0) (q.W.lo + D) q.W.hi (q.W.lo + D + (q.b (Ent.num q.c t e)).length) →
      EgS d { q with i := q.i + 1 } Li (D + (q.b (Ent.num q.c t e)).length) S u → Asm.Run (ent rel f d) q.W Q (ent rel f d (if q.i + 1 < q.n then cq cl .loop else .bend)) u) :
    Asm.Run (ent rel f d) q.W Q (matE f d cl) s := by
  have E := O.E; have ls := O.lits; have top' := E.top; have rm := E.room; have hi := O.hi; have tb := O.tb
  have h1 := O.fits (D + 64) h64 (by omega)
  have dE := R.sl.arr.desc q.i hi.1; have mE := R.sl.arr.mat q.i hi.1
  rw [← O.ht, ← O.he] at mE
  unfold EPar.desc isE at dE
  rw [← O.ht, ← O.he] at dE
  refine emat_head hi O.arr hr.2 (by omega) R or dE mE fun u R em or mr gr sr => ?_
  rw [← em] at K1 gm ge
  clear dE mE em
  have cx := R.cx; have di := R.di
  have cs := ent_litback rel f d cl
  by_cases h : t < 136
  · -- A match.
    simp only [decide_eq_true_eq, show ¬ 136 ≤ t by omega, ite_false, h, ite_true] at gr sr mr
    have nx := O.nx.len
    have al : (Ent.adv q.b q.c t e).len = D + (matchLen q.c t e).1 := by rw [Ent.adv_plain h, hD]; rfl
    have n3 : (matchLen q.c t e).1 ≤ 288 := by
      have := (q.c.esc (litLen q.c t e).2).isLt
      rw [matchLen, length]; split <;> dsimp only <;> omega
    have hf := fun x => hf x h
    have gp := fun u => gp u h; have gm := fun u => gm u h
    clear ge
    generalize (matchLen q.c t e).1 = n at *
    have fit := O.fits (D + n)
    have M : ∀ b, MatS f d q Li D S r n 0 b u.m u := fun b => ⟨R, mr, sr, gr, .start, fun _ => .start⟩
    have fin : ∀ b mb, Kept q.W u.m mb → (Bad n r → bad q.W mb = 1) → (¬ Bad n r → mb = u.m ∧ b) → ∀ v, D + n ≤ q.W.hi - q.W.lo → MatS f d q Li D S r n n b mb v →
        Asm.Run (ent rel f d) q.W Q (ent rel f d (cq cl .next)) v := by
      intro b mb kb b1 b2 v ft ⟨R', mr, sr, gr, P'⟩
      rw [cs.2.1]
      exact enext_ok (dv := 0) hi (by omega) (by decide) R' mr gr fun w Rw ew => gm w ft (ew ▸ P'.matd E (by omega) kb b1 b2) Rw
    have past : ∀ b mb, Kept q.W u.m mb → top < D + n → ∀ v : St, v.f3 = q.W.tlo → v.bx = q.A.tok + q.k → Agb b mb v.m (spec mb (q.W.lo + D) r) (q.W.lo + D) q.W.hi (q.W.lo + D) → Asm.Run (ent rel f d) q.W Q (ent rel f d .past) v :=
      fun b mb kb ht v v1 v2 P => gp v ht v1 v2 (K1.trans (kb.trans (P.1.kept (by omega) (Nat.le_refl _))))
    have slow : ∀ b mb v, Kept q.W u.m mb → (Bad n r → bad q.W mb = 1) → (¬ Bad n r → mb = u.m ∧ b) → 32 < n → (b → 32 ≤ r) → MatS f d q Li D S r n 0 b mb v →
        Asm.Run (ent rel f d) q.W Q (ent rel f d (cq cl (if f then .slow else .longok))) v := by
      intro b mb v kb b1 b2 n32 hb M
      rw [(ent_big rel f d cl false).2.2.2]
      exact ebig_ok (big := false) E O.lim tb hr n3 (by simp only [Bool.false_eq_true, ite_false]; exact ⟨n32, trivial⟩) hb (by omega) (fun x => fit x (by omega)) M (past b mb kb) (fin b mb kb b1 b2)
    have long : ∀ v, 64 < n → n ≤ r → MatS f d q Li D S r n 64 True u.m v → Asm.Run (ent rel f d) q.W Q (ent rel f d (cq cl .long)) v := by
      intro v n64 nr M
      rw [(ent_big rel f d cl true).2.2.1]
      exact ebig_ok (big := true) E O.lim tb hr n3 (by simp only [ite_true]; exact ⟨n64, trivial⟩) (fun _ => by simp only [wd, ite_true]; omega) (by omega) (fun x => fit x (by omega)) M (past True u.m fun _ _ _ => rfl)
        (fin True u.m (fun _ _ _ => rfl) (fun x => by simp only [Bad] at x; omega) fun _ => ⟨rfl, trivial⟩)
    -- With 64 bytes at once.
    have quick : ∀ zf cf lf, r ≥ n → Asm.Run (ent rel f d) q.W Q (mvI 64 (a2 .cx (eS f d)) (a2 .cx .di) [.i (.cmp .q (eM d) (.i 64)), .jcc .a (cq cl .long), .jmp (cq cl .next)]) { u with zf := zf, cf := cf, lf := lf } := by
      intro zf cf lf nr
      have M := M True
      cases f <;> cases d <;>
      each_goal
        rne
        refine mv_ok (S := q.W.lo + (D - r)) (D' := q.W.lo + D) (g := min n 64) (by ad) (by ad) (by decide) (by omega) (.inl (.inl (by omega))) M.P (by omega) (by omega) (by omega) (by omega)
          (fun _ _ j hj => spec_src hr (by omega)) fun m1 y1 P' => ?_
        x1; xj h1
        · exact long _ (by omega) (by omega) ⟨R.z13, mr, sr, gr, P'.to (by omega)⟩
        · exact .jmp (fin True u.m (fun _ _ _ => rfl) (fun x => by simp only [Bad] at x; omega) (fun _ => ⟨rfl, trivial⟩) _ (by omega) ⟨R.z13, mr, sr, gr, P'.to (by omega)⟩)
    cases f with
    | true =>
      have hf := hf rfl
      cases d <;>
      each_goal
        rne
        x1; xj h1
        · exact slow (32 ≤ r) u.m _ (fun _ _ _ => rfl) (fun x => by simp only [Bad] at x; omega) (fun _ => ⟨rfl, by omega⟩) (by omega) id ⟨R, mr, sr, gr, (M _).P⟩
        · exact quick _ _ _ (by omega)
    | false =>
      have c := ent_slow rel d cl
      have pat := fun zf cf lf (n32 : n ≤ 32) (rn : r < n) => epat_ok (s := { u with zf := zf, cf := cf, lf := lf }) (rel := rel) (cl := cl) (Q := Q) (n := n) E O.T K1 hr ⟨by omega, n32⟩ (by omega) or ⟨R, mr, sr, gr, (M True).P⟩ fun v => fin True u.m (fun _ _ _ => rfl)
        (fun x => by simp only [Bad] at x; omega) (fun _ => ⟨rfl, trivial⟩) v (by omega)
      cases d <;>
      each_goal
        rne
        x1; xj h1
        · rw [c.1]
          rne
          x1; xj h2
          · rw [c.2]
            rne
            x1; xj h3
            · exact slow (32 ≤ r) u.m _ (fun _ _ _ => rfl) (fun x => by simp only [Bad] at x; omega) (fun _ => ⟨rfl, by omega⟩) (by omega) id ⟨R, mr, sr, gr, (M _).P⟩
            · have f3 := R.sl.f3
              have tl := E.st
              x1; rw [f3]; x1
              have ⟨r1, r2, r3⟩ := Agb.refuse E (M True).P.1 (h := 32 ≤ r) (by omega)
              exact .jmp (slow (32 ≤ r) (put u.m (q.W.tlo + 24) 8 (byteOf 1)) _ r1 (fun _ => r2) (fun x => absurd (.inl ⟨by omega, by omega⟩) x) (by omega) id ⟨{ R with sl := { R.sl with f3 := rfl } }, mr, sr, gr, r3 _⟩)
          · exact pat _ _ _ (by omega) (by omega)
        · exact quick _ _ _ (by omega)
  · -- An entry.
    simp only [decide_eq_true_eq, show 136 ≤ t by omega, ite_true, h, ite_false] at gr sr mr
    have lib := O.lib h
    have nl := Ent.num_lt (c := q.c) (p := e) ls.2.2.2
    obtain ⟨a1, a2⟩ := lib.len _ nl
    have re := fun a w => lib.ro _ a w nl
    have byt := fun j => lib.byte _ j nl
    have b3 := E.sep _ _ (re _ 64 (Nat.le_refl _) (Nat.le_refl _)) (by decide)
    have q32 := le_lt q.m0 (q.dir + 4 * Ent.num q.c t e) 4
    have ge := fun u => ge u h a2
    clear gm gp
    generalize q.b (Ent.num q.c t e) = bs at *
    generalize le q.m0 (q.dir + 4 * Ent.num q.c t e) 4 = dv at *
    -- Where the 64 bytes come from: if the directory has 0, the entry is empty.
    obtain ⟨X, eX, rX, vX⟩ : ∃ X, (q.W.lo + u.get (eS f d)) % 18446744073709551616 = X ∧ Rd q.W X 64 ∧ ∀ j, j < bs.length → u.m (X + j) = bs.getD j 0 := by
      by_cases z : dv = 0
      · rw [ite_eq_left z] at sr
        exact ⟨_, rfl, by rw [sr]; exact .inl (.inl (by omega)), fun j hj => by omega⟩
      · rw [ite_eq_right z] at sr
        refine ⟨q.bk + dv % 16777216, by rw [sr]; omega, .inr (.inr (re _ _ (by omega) (by omega))), fun j hj => ?_⟩
        rw [E.byte K1 (re _ 64 (by omega) (by omega)) (by omega)]; exact byt j hj
    have P : Agb True u.m u.m (fun i => bs.getD (i - (q.W.lo + D)) 0) (q.W.lo + D) q.W.hi (q.W.lo + D) := ⟨.start, fun _ => .start⟩
    cases f <;> cases d <;>
    each_goal
      rne
      x1; xj h1
      · omega
      · refine mv_ok (S := X) (D' := q.W.lo + D) (g := bs.length) (by dsimp only [St.ea, St.get, St.idx, Sc.mul]; nw; omega) (by ad) (by decide) (by omega) rX P (by omega) (by omega) (by omega) (by omega)
          (fun _ _ j hj => by rw [vX j hj]; congr 1; omega) fun m1 y1 P' => ?_
        x1; xj h2
        · omega
        · refine .jmp ?_
          rw [cs.2.1]
          exact enext_ok (dv := dv) (n := 0) hi (by omega) q32 R.z13 mr gr fun w Rw ew => ge w (ew ▸ P'.2 trivial) (by rw [a1]; exact Rw)
end Minlz.Simd.AVX512
