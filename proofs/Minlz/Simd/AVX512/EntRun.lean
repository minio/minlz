import Minlz.Simd.AVX512.EntMat
import Minlz.Simd.AVX512.Loops
/-! The AVX-512 loops for SIMD blocks with a phrase book, whole. -/
namespace Minlz.Simd.AVX512
open Minlz.Asm Minlz.AMD64
open Minlz.Simd.Ent (Book isE)
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {N top bk dir nr lim k n i : Nat} {m0 m : Nat → Byte} {b : Book} {c : Chunk} {p0 : Pos} {rel f d cl : Bool} {s : St}

/-! ### One operation -/
section
variable {q : EPar} {F : Pos} {Q : St → Prop} {e : Pos} {t : Nat}
theorem eop_ok (O : Enow q F top f d cl e t) (K : Kept q.W q.m0 s.m) (R : EgS d q e.lit e.len e.last s)
    (gs : top < (Ent.adv q.b q.c t e).len + 128 → ∀ u, EgS d q e.lit e.len e.last u → (∀ i, ¬ (q.W.lo + e.len ≤ i ∧ i < q.W.hi) → u.m i = s.m i) → Asm.Run (ent rel f d) q.W Q (ent rel f d (cq cl .stop)) u)
    (gp : ∀ u : St, top < (Ent.adv q.b q.c t e).len → u.f3 = q.W.tlo → u.bx = q.A.tok + q.k → Kept q.W q.m0 u.m → Asm.Run (ent rel f d) q.W Q (ent rel f d .past) u)
    (g : ∀ v, EgS d { q with i := q.i + 1 } (Ent.adv q.b q.c t e).lit (Ent.adv q.b q.c t e).len (Ent.adv q.b q.c t e).last v → Kept q.W q.m0 v.m → Ent.Opd q.W q.b q.c t e s.m v.m → (Ent.adv q.b q.c t e).len ≤ q.W.hi - q.W.lo →
      Asm.Run (ent rel f d) q.W Q (ent rel f d (if q.i + 1 < q.n then cq cl .loop else .bend)) v) : Asm.Run (ent rel f d) q.W Q (headE f d cl) s := by
  have E := O.E; have ls := O.lits; have rm := E.room; have room := O.room; have pos := O.pos; have la := O.lasts
  have st := E.st; have ap := E.apart
  have back : ∀ u, e.len + (litLen q.c t e).1 + 64 ≤ top → LitE f d q e s.m (litLen q.c t e).1 (Ent.adv q.b q.c t e).last t (litLen q.c t e).1 u → Asm.Run (ent rel f d) q.W Q (ent rel f d (cq cl .litback)) u := by
    intro u h64 B
    have h1 := O.fits _ h64 (by omega)
    rw [(ent_litback rel f d cl).1]
    have P := B.P.2 trivial
    have K1 := K.trans (P.kept (by omega) (Nat.le_refl _))
    have L1 := P.litd (Nat.le_refl _)
    have B1 := E.bad P (by omega) (Nat.le_refl _)
    refine elitback_ok (r := min (if f then max (Ent.adv q.b q.c t e).last (min (tkv t / 4) 32) else (Ent.adv q.b q.c t e).last) (e.len + (litLen q.c t e).1)) O B rfl rfl rfl rfl fun v Rv or em => ?_
    rw [← em] at K1 L1 B1
    refine emat_ok O K1 rfl h64 ⟨by cases f <;> simp <;> omega, Nat.min_le_right ..⟩ (fun hf ht => ?_) Rv or (fun u ht hp => ?_) (fun u ht ft M Ru => ?_) fun u ht a2 M Ru => ?_
    · have := pos.2 hf
      rw [hf, ite_eq_left rfl, tkv, ite_eq_left ht, matchLen, length]; split <;> dsimp only <;> omega
    · refine gp u ?_
      rw [Ent.adv_plain ht]; exact hp
    · have ad := Ent.adv_plain (b := q.b) (c := q.c) (p := e) ht
      rw [ad] at g M Ru
      refine g u Ru (K1.trans M.kept) ?_ ft
      refine Ent.Opd.plain ht ((show Matd q.W (q.W.lo + e.len + (litLen q.c t e).1) _ _ v.m u.m by rw [Nat.add_assoc]; exact M).opd rfl rfl ?_ L1 B1)
      rw [Simd.back, O.flat, tkv, ite_eq_left ht]
      congr 1
      cases f
      · rfl
      · simp only [ite_true]; congr 1
        rw [matchLen, length]; split <;> dsimp only <;> omega
    · have ad : Ent.adv q.b q.c t e = { litd q.c t e with bit := e.bit + Ent.numBits t, last := e.last, len := e.len + (litLen q.c t e).1 + (q.b (Ent.num q.c t e)).length } := by rw [Ent.adv, ite_eq_right ht]
      have l0 : (Ent.adv q.b q.c t e).len = e.len + (litLen q.c t e).1 + (q.b (Ent.num q.c t e)).length := by rw [ad]
      refine g u ?_ (K1.trans (M.kept (by omega) (Nat.le_refl _))) (Ent.Opd.entry ht L1 B1 (E.bad M (by omega) (Nat.le_refl _)) (fun i hi => M.same _ (by omega)) fun j hj => ?_) (by omega)
      · rw [l0, show (Ent.adv q.b q.c t e).lit = e.lit + (litLen q.c t e).1 by rw [ad]]; exact Ru
      · rw [M.new _ (by omega) (by omega)]; congr 1; omega
  exact ehead_ok O K (fun u x64 B si => elitlong_ok O K rfl x64 B si (fun h u R A => gs (by have := (Ent.litd_le q.b q.c t e).len; dsimp only [litd] at this; omega) u R A.same) back) (fun u x64 B => back u (by omega) B) R
end

/-! ### All of a call -/
/-- What the loops are given. -/
structure Eall (W : World) (A : Adrs) (N top : Nat) (m0 : Nat → Byte) (b : Book) (c : Chunk) (p0 : Pos) (bk dir nr lim : Nat) (f d : Bool) : Prop where
  G : Ent.Given W A N top m0 b c p0 bk dir
  T : Tabs W m0
  X : Tab W m0
  arr : 1168 ≤ 8 * W.arr
  flat : c.flat = f
  delta : c.delta = d
  args : W.args 0 = W.lo ∧ W.args 1 = A.lit ∧ W.args 2 = A.tok
  /-- The loops keep the last offset in 32 bits. -/
  rep : p0.last < W32
  lim : (128 ≤ top ∧ lim + 128 = top) ∨ (top < 128 ∧ lim + 128 = 18446744073709551616 + top)
  raw : (Ent.go b c 0 N p0).bit ≤ 8 * nr ∧ A.raw + nr < 281474976710656 ∧ ∀ a, A.raw ≤ a → a < A.raw + nr → W.ro a 1
abbrev Epost (W : World) (N top : Nat) (m0 : Nat → Byte) (b : Book) (c : Chunk) (p0 : Pos) (t : St) : Prop := Ent.Final W b c N top t.rt p0 m0 t.m
/-- The batch that begins with operation `k`. -/
@[reducible] def bat0 (W : World) (A : Adrs) (N : Nat) (m0 : Nat → Byte) (b : Book) (c : Chunk) (p0 : Pos) (bk dir nr lim k n i : Nat) : EPar := ⟨W, A, c, b, m0, N, k, n, Ent.go b c 0 k p0, nr, bk, dir, lim, i⟩
theorem go_at : Ent.go b c k i (Ent.go b c 0 k p0) = Ent.go b c 0 (k + i) p0 := by rw [Ent.go_add, Nat.zero_add]

/-- An operation has at most 64 literals or bytes of an entry and 32 bytes of a match, but for its escapes. -/
theorem adv_most {t : Nat} {p : Pos} (h : t ≤ 199) (l : t / 2 % 2 = 1 → (c.ll p.ll).toNat ≤ 33) (h' : ¬ t < 136 → (b (Ent.num c t p)).length ≤ 64) :
    (Ent.adv b c t p).len + 256 * p.esc ≤ p.len + 128 + 256 * (Ent.adv b c t p).esc := by
  have a : (litLen c t p).1 + 256 * p.esc ≤ 33 + 256 * (litLen c t p).2 := by
    have := (c.esc p.esc).isLt
    rw [litLen_eq, length]; unfold llc
    split <;> split at * <;> first | omega | (have := l (by assumption); omega)
  by_cases x : t < 136
  · rw [Ent.adv_plain x]
    have b' : (matchLen c t p).1 + 256 * (litLen c t p).2 ≤ 33 + 256 * (matchLen c t p).2 := by
      have := (c.esc (litLen c t p).2).isLt
      rw [matchLen, length]; split <;> dsimp only <;> omega
    simp only [Simd.adv]; omega
  · have := h' x
    unfold Ent.adv; rw [ite_eq_right x]; dsimp only; omega

section
variable (B : Eall W A N top m0 b c p0 bk dir nr lim f d)
include B
theorem Eall.most (hi : k + i ≤ N) : (Ent.go b c 0 (k + i) p0).len + 256 * (Ent.go b c 0 k p0).esc ≤ (Ent.go b c 0 k p0).len + 128 * i + 256 * (Ent.go b c 0 (k + i) p0).esc := by
  induction i with
  | zero => simp
  | succ i ih =>
    have ih := ih (by omega)
    have g := B.G.good (k + i) (by omega)
    have := adv_most (b := b) g.tok (fun x => (g.ll x).2) fun x => ((B.G.lib _ (by omega) x).len _ (Ent.num_lt g.tok)).2
    rw [← Nat.add_assoc, Ent.go_snoc]; omega
/-- An offset has at most 32 bits. -/
theorem Eall.small (hk : k ≤ N) : (Ent.go b c 0 k p0).last < W32 := by
  induction k with
  | zero => exact B.rep
  | succ k ih =>
    have ih := ih (by omega)
    rw [Ent.go_snoc]
    by_cases h : (c.tok k).toNat < 136
    · rw [Ent.adv_plain h]
      show offset _ _ _ < _
      unfold offset; split
      · exact ih
      · have g := (B.G.good k (by omega)).sym h (by omega)
        have a := symBase_lt g.2
        have := bits_lt c.raw (Ent.go b c 0 k p0).bit (symBits (c.sym (Ent.go b c 0 k p0).sym).toNat)
        have := Nat.pow_le_pow_right (show 2 > 0 by decide) a.2
        omega
    · unfold Ent.adv; rw [ite_eq_right h]; exact ih

/-! ### The end -/
theorem code_end : ∀ rel f d, ent rel f d .end = .i (.mov .q .ax (.r .f3)) :: .i (.st 8 (a1 .ax) .di) :: .i (.arg .cx (.p 1)) :: .i (.subs .dx .dx (.r .cx)) :: .i (.st 8 (a1 .ax 8) .dx) ::
    ((if d then [.i (.st 8 (a1 .ax 16) .si)] else [.i (.avx (.lds 4 .cx 1160)), .i (.st 8 (a1 .ax 16) .cx)]) ++ [.i (.arg .ax (.p 2)), .i (.subs .bx .bx (.r .ax)), .i (.result (.r .bx)), .i (.avx .vzero), .ret]) ∧
    ent rel f d .past = [.i (.mov .q .ax (.r .f3)), .i (.stn (a1 .ax 24) 1), .jmp .end] ∧
    ent rel f d (.stop) = (if d then [.i (.add .q .bx .bx (.r .r9)), .jmp .end] else [.i (.add .q .bx .bx (.r .si)), .i (.tst .q .si), .jcc .e .end, .i (.avx (.lda 4 .ax .si .x4 60)), .i (.avx (.sts 4 1160 .ax)), .jmp .end]) ∧
    ent rel f d .c_stop = ent rel f d .stop ∧
    ent rel f d .bend = .i (.add .q .bx .bx (.r .ax)) :: .i (.cmp .q .bx (.r .f4)) :: .jcc .b .batch :: (if d then [.jmp .end] else [.i (.avx (.stv 4 1160 0)), .jmp .end]) := by
  intro rel f d; cases d <;> exact ⟨rfl, rfl, rfl, rfl, rfl⟩
theorem eend_ok (hk : k ≤ N) (f3 : s.f3 = W.tlo) (bx : s.bx = A.tok + k)
    (g : ∀ y, y = (((s.dx : Int) - (A.lit : Nat)) % 18446744073709551616).toNat → Ent.Final W b c N top k p0 m0 (put (put (put s.m W.tlo 8 (byteOf s.di)) (W.tlo + 8) 8 (byteOf y)) (W.tlo + 16) 8 (byteOf (if d then s.si else le s.zs.a 1160 4)))) :
    Asm.Run (ent rel f d) W (Epost W N top m0 b c p0) (ent rel f d .end) s := by
  have E := B.G.env; have etop := E.top; have st := E.st; have harr := B.arr; have ha := B.args
  have bt := E.bnd (E.tok (A.tok + N) 8 (by omega) (by omega)) (by decide)
  rw [(code_end B rel f d).1]
  cases d
  · simp only [Bool.false_eq_true, ite_true, ite_false, List.cons_append, List.nil_append] at g ⊢
    x1; rw [f3]
    x1; x1; rw [ha.2.1]
    x1; x1; z1
    x1; x1; rw [ha.2.2]
    x1; x1; z1
    refine .ret ?_
    dsimp only [Epost]
    rw [show s.bx - A.tok = k by omega]
    exact g _ (by first | rfl | (nw; omega) | omega)
  · simp only [ite_true, List.cons_append, List.nil_append] at g ⊢
    x1; rw [f3]
    x1; x1; rw [ha.2.1]
    x1; x1
    x1; x1; rw [ha.2.2]
    x1; x1; z1
    refine .ret ?_
    dsimp only [Epost]
    rw [show s.bx - A.tok = k by omega]
    exact g _ (by first | rfl | (nw; omega) | omega)
/-- It ends where operation `k` begins. -/
theorem eend_at (hk : k ≤ N) (why : k = N ∨ top < (Ent.go b c 0 (k + 1) p0).len + 128) (f3 : s.f3 = W.tlo) (bx : s.bx = A.tok + k) (di : s.di = (Ent.go b c 0 k p0).len) (dx : s.dx = A.lit + (Ent.go b c 0 k p0).lit)
    (si : (if d then s.si else le s.zs.a 1160 4) = (Ent.go b c 0 k p0).last) (K : Kept W m0 s.m) (o : Ent.Opds W b c k p0 m0 s.m) (room : (Ent.go b c 0 k p0).len ≤ W.hi - W.lo) :
    Asm.Run (ent rel f d) W (Epost W N top m0 b c p0) (ent rel f d .end) s := by
  have E := B.G.env; have etop := E.top; have rm := E.room
  have l := (Ent.upto_le b c p0 hk).lit; have la := B.G.lasts hk
  have bl := E.bnd (E.lit (A.lit + (Ent.go b c 0 N p0).lit) 64 (by omega) (Nat.le_refl _)) (by decide)
  refine eend_ok B hk f3 bx fun y hy => ?_
  rw [si, di, show y = (Ent.go b c 0 k p0).lit by omega]
  exact o.fin rfl hk E.st E.apart (by omega) ⟨by omega, by omega, la.1⟩ K why rfl
/-- It reports an error because operation `j` ends after `top`. -/
theorem epast_ok {j : Nat} (hk : k ≤ N) (hj : j < N) (h : top < (Ent.go b c 0 (j + 1) p0).len) (f3 : s.f3 = W.tlo) (bx : s.bx = A.tok + k) (K : Kept W m0 s.m) :
    Asm.Run (ent rel f d) W (Epost W N top m0 b c p0) (ent rel f d .past) s := by
  have E := B.G.env; have st := E.st; have etop := E.top
  rw [(code_end B rel f d).2.1]
  x1; rw [f3]; x1
  refine .jmp (eend_ok B hk rfl bx fun y _ => Ent.Final.past (fun a x y => ?_) hk hj (.trans (le_congr (m' := put s.m (W.tlo + 24) 8 (byteOf 1)) (y := W.tlo + 24) fun j hj => ?_) (le_put (v := 1))) h)
  · simp only [put]; rw [ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_right (by omega)]; exact K a x y
  · simp only [put]; rw [ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_right (by omega)]
/-- It stops before operation `i` of a batch. -/
theorem estop_ok (hi : i < n) (hk : k + n ≤ N) (why : k + i = N ∨ top < (Ent.go b c 0 (k + i + 1) p0).len + 128) (n64 : n ≤ 64) (R : EgS d (bat0 W A N m0 b c p0 bk dir nr lim k n i) (Ent.go b c 0 (k + i) p0).lit (Ent.go b c 0 (k + i) p0).len (Ent.go b c 0 (k + i) p0).last s) (K : Kept W m0 s.m)
    (o : Ent.Opds W b c (k + i) p0 m0 s.m) (room : (Ent.go b c 0 (k + i) p0).len ≤ W.hi - W.lo) : Asm.Run (ent rel f d) W (Epost W N top m0 b c p0) (ent rel f d (cq cl .stop)) s := by
  have E := B.G.env; have harr := B.arr
  have bt := E.bnd (E.tok (A.tok + N) 8 (by omega) (by omega)) (by decide)
  have e : ent rel f d (cq cl .stop) = ent rel f d .stop := by cases cl; rfl; exact (code_end B rel f d).2.2.2.1
  rw [e, (code_end B rel f d).2.2.1]
  have bx := R.bx; have ix' := R.ix; have f3 := R.sl.f3; have di := R.di; have dx := R.dx; have si := R.si
  dsimp only at bx ix' f3
  cases d with
  | true =>
    simp only [ite_true]
    rne
    x1
    exact .jmp (eend_at B (k := k + i) (by omega) why f3 (by dsimp only; omega) di dx (by simpa using si) K o room)
  | false =>
    simp only [Bool.false_eq_true, ite_false]
    rne
    x1; x1; xj h
    · obtain rfl : i = 0 := by omega
      exact eend_at B (k := k + 0) (by omega) why f3 (by dsimp only; omega) di dx (by simpa using R.sl.arr.last rfl) K o room
    · have a := R.sl.arr.off (i - 1) (by dsimp only; omega)
      dsimp only at a
      rw [show i - 1 + 1 = i by omega, go_at, show 64 + 4 * (i - 1) = s.si * 4 + 60 by omega] at a
      z1; z1
      refine .jmp (eend_at B (k := k + i) (by omega) why f3 (by dsimp only; omega) di dx ?_ K o room)
      have := B.small (k := k + i) (by omega)
      simp only [Bool.false_eq_true, ite_false]
      rw [a, le_put]; exact Nat.mod_eq_of_lt this

/-! ### The operations of a batch -/
theorem Eall.now (hi : i < n) (hk : k + n ≤ N) (n64 : n ≤ 64) (room : (Ent.go b c 0 (k + i) p0).len + 128 ≤ top)
    (ncl : cl = false → ∀ i, i ≤ n → (Ent.go b c 0 (k + i) p0).last ≤ (Ent.go b c 0 k p0).len) :
    Enow (bat0 W A N m0 b c p0 bk dir nr lim k n i) (Ent.go b c 0 N p0) top f d cl (Ent.go b c 0 (k + i) p0) (c.tok (k + i)).toNat := by
  have G := B.G
  have s := Ent.go_snoc b c (k + i) p0
  have lk : ∀ i, (Ent.go b c 0 k p0).len ≤ (Ent.go b c 0 (k + i) p0).len := fun i => (Ent.upto_le b c p0 (Nat.le_add_right k i)).len
  refine ⟨G.env, G.has, B.T, G.lib (k + i) (by omega), G.good (k + i) (by omega), go_at.symm, rfl, G.next (by omega), ⟨hi, n64⟩, by dsimp only; omega, B.arr, B.flat, B.delta, ⟨(G.pos _).1, fun h => (G.pos _).2 (B.flat.trans h)⟩, G.lasts (by omega),
    s ▸ (G.lasts (by omega)).2, room, fun x h h' => G.fits h h', ?_, G.top, fun h => ⟨Nat.le_trans (ncl h i (by omega)) (lk i), ?_⟩⟩
  · have := B.lim; dsimp only; omega
  · rw [← s]; exact Nat.le_trans (ncl h (i + 1) (by omega)) (Nat.le_trans (lk i) (Nat.le_add_right ..))

theorem elot_ok (hk : k + n ≤ N) (n64 : n ≤ 64) (ncl : cl = false → (∀ i, i ≤ n → (Ent.go b c 0 (k + i) p0).last ≤ (Ent.go b c 0 k p0).len) ∧
      (Ent.go b c 0 k p0).len + 128 * n + 256 * ((Ent.go b c 0 (k + n) p0).esc - (Ent.go b c 0 k p0).esc) + 128 ≤ top)
    (g : ∀ v, EgS d (bat0 W A N m0 b c p0 bk dir nr lim k n n) (Ent.go b c 0 (k + n) p0).lit (Ent.go b c 0 (k + n) p0).len (Ent.go b c 0 (k + n) p0).last v → Kept W m0 v.m → Ent.Opds W b c (k + n) p0 m0 v.m →
      (Ent.go b c 0 (k + n) p0).len ≤ W.hi - W.lo → Asm.Run (ent rel f d) W (Epost W N top m0 b c p0) (ent rel f d .bend) v) :
    ∀ (x i : Nat) (s : St), i + x = n → 0 < x → EgS d (bat0 W A N m0 b c p0 bk dir nr lim k n i) (Ent.go b c 0 (k + i) p0).lit (Ent.go b c 0 (k + i) p0).len (Ent.go b c 0 (k + i) p0).last s → Kept W m0 s.m →
      Ent.Opds W b c (k + i) p0 m0 s.m → (Ent.go b c 0 (k + i) p0).len ≤ W.hi - W.lo → Asm.Run (ent rel f d) W (Epost W N top m0 b c p0) (ent rel f d (cq cl .loop)) s := by
  have E := B.G.env; have st := E.st; have ap := E.apart; have etop := E.top
  intro x
  induction x with
  | zero => intro i s _ h; omega
  | succ x ih =>
    intro i s hx _ R K o rm
    have go' : (Ent.go b c 0 (k + i) p0).len + 128 ≤ top → ∀ u, EgS d (bat0 W A N m0 b c p0 bk dir nr lim k n i) (Ent.go b c 0 (k + i) p0).lit (Ent.go b c 0 (k + i) p0).len (Ent.go b c 0 (k + i) p0).last u → u.m = s.m →
        Asm.Run (ent rel f d) W (Epost W N top m0 b c p0) (headE f d cl) u := by
      intro room u R em
      rw [← em] at K o
      refine eop_ok (q := bat0 W A N m0 b c p0 bk dir nr lim k n i) (B.now (by omega) hk n64 room fun h => (ncl h).1) K R (fun y v Rv ev => ?_) (fun v hp f3 bx Kv => ?_) fun v Rv Kv oo ft => ?_
      · refine estop_ok B (by omega) hk (.inr (by rw [Ent.go_snoc]; exact y)) n64 Rv (fun a x y => (ev a (by dsimp only at x ⊢; omega)).trans (K a x y)) (o.same (le_congr fun j hj => ev _ (by dsimp only; omega)) fun i hi => ev _ (by dsimp only; omega)) rm
      · refine epast_ok B (k := k) (j := k + i) (by omega) (by omega) ?_ f3 bx Kv
        rw [Ent.go_snoc]; exact hp
      · have s' := Ent.go_snoc b c (k + i) p0
        have os := o.snoc oo
        dsimp only at Rv ft ⊢
        rw [← s'] at Rv ft
        by_cases h : i + 1 < n
        · rw [ite_eq_left h]; exact ih (i + 1) v (by omega) (by omega) Rv Kv os ft
        · rw [ite_eq_right h]
          obtain rfl : i + 1 = n := by omega
          exact g v Rv Kv os ft
    cases cl with
    | false =>
      show Asm.Run _ _ _ (ent rel f d .loop) s
      rw [(ent_head rel f d).1]
      have h1 := (ncl rfl).2
      have h2 := B.most (k := k) (i := i) (by omega)
      have h3 := (Ent.upto_le b c p0 (show k + i ≤ k + n by omega)).esc
      have h4 := (Ent.upto_le b c p0 (show k ≤ k + i by omega)).esc
      exact go' (by omega) s R rfl
    | true =>
      show Asm.Run _ _ _ (ent rel f d .c_loop) s
      rw [(ent_head rel f d).2]
      have di := R.di; have g7 := R.sl.g7; have tb := B.G.top; have lm := B.lim
      dsimp only at g7
      x1; xj h
      · exact estop_ok (cl := true) B (by omega) hk (.inr (by have := (Ent.upto_le b c p0 (show k + i ≤ k + i + 1 by omega)).len; omega)) n64 R K o rm
      · exact go' (by omega) _ R rfl
end
end Minlz.Simd.AVX512
