import Minlz.Simd.AVX512.Starts
/-! The copies of the loops with AVX-512: one operation, and all of a batch. -/
namespace Minlz.Simd.AVX512
open Minlz.Asm Minlz.AMD64
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {q : Par} {m0 m : Nat → Byte} {Q : St → Prop} {p : Pos} {f d mn cl : Bool} {e : Esc} {ρ : Bool} {F : Pos} {S X t : Nat} {s : St}

theorem step_ok {Li D n X' : Nat} (hi : q.i < q.n ∧ q.n ≤ 64) (bd : D + n < 281474976710656) (R : RgS d mn q Li D S X s) (mr : s.get (MR d) = n) (hX : mn = false → X = X')
    (g : ∀ v, RgS d mn { q with i := q.i + 1 } Li (D + n) S X' v → v.m = s.m → Asm.Run (code ρ f d e) q.W Q (code ρ f d e (if q.i + 1 < q.n then cq cl .loop else .bend)) v) :
    Asm.Run (code ρ f d e) q.W Q (stepI d cl) s := by
  have ax := R.ax; have di := R.di; have ix' := R.ix; have rt := R.rt
  have rt' : s.rt = q.A.esc + if mn then (go q.c q.k q.n q.p).esc else X' := by cases mn <;> simp_all
  have fin : ∀ x, x = q.i + 1 → Rg d mn { q with i := q.i + 1 } Li (D + n) S X' s.ax s.bx s.cx s.dx (D + n) x s.si s.f4 s.rt s.g s.zs := fun x hx => { R with di := rfl, ix := hx, rt := rt' }
  cases d with
  | false =>
    have fin' : RgS false mn { q with i := q.i + 1 } Li (D + n) S X' { s with di := D + n, si := q.i + 1 } := { fin _ rfl with si := fun h => by cases h }
    clear fin
    rn
    have e1 : s.di + s.r8 = D + n := by omega
    have e2 : s.si + 1 = q.i + 1 := by omega
    x1; x1; x1
    rw [e1, e2]
    xj h
    · rw [ite_eq_left (by omega)] at g; exact g _ fin' rfl
    · rw [ite_eq_right (by omega)] at g; exact .jmp (g _ fin' rfl)
  | true =>
    have fin' : RgS true mn { q with i := q.i + 1 } Li (D + n) S X' { s with di := D + n, r8 := q.i + 1 } := fin _ rfl
    clear fin
    rn
    have e1 : s.di + s.r9 = D + n := by omega
    have e2 : s.r8 + 1 = q.i + 1 := by omega
    x1; x1; x1
    rw [e1, e2]
    xj h
    · rw [ite_eq_left (by omega)] at g; exact g _ fin' rfl
    · rw [ite_eq_right (by omega)] at g; exact .jmp (g _ fin' rfl)

/-- One operation. -/
theorem op_ok (O : Now ρ q F m0 f d cl e p t) (K : Kept q.W m0 s.m) (zero : d = true → p.len = 0 → s.m q.W.lo = 0) (R : RgS d (many e) q p.lit p.len p.last p.esc s)
    (g : ∀ v, RgS d (many e) { q with i := q.i + 1 } (adv q.c t p).lit (adv q.c t p).len (adv q.c t p).last (adv q.c t p).esc v → Kept q.W m0 v.m → Opd q.W q.c t p s.m v.m →
      Asm.Run (code ρ f d e) q.W Q (code ρ f d e (if q.i + 1 < q.n then cq cl .loop else .bend)) v) : Asm.Run (code ρ f d e) q.W Q (code ρ f d e (cq cl .loop)) s := by
  rw [code_loop]
  have E := O.E; have top := E.top; have room := E.room
  obtain ⟨n1, n2, n3, n4, n5, n6⟩ := O.lens
  have t4 : t / 4 ≤ 33 := by omega
  have bl := E.bnd (E.lit (q.A.lit + F.lit) 64 (by omega) (by omega)) (by decide)
  have hof : offv q.fl q.c q.k q.p q.i = if f && !d then max (min (t / 4) 32) (offset q.c t p) else offset q.c t p := by
    rw [offv, O.fl, go_snoc, O.hp, O.ht]; rfl
  have hp := back_pos O.C O.ht O.last (matchLen q.c t p).1
  have hle : back q.c (offset q.c t p) (matchLen q.c t p).1 (offd q.c t p).len ≤ (offd q.c t p).len := Nat.min_le_right ..
  have olt := (offset_lt O.C O.last).1; rw [O.ht] at olt
  obtain ⟨y1, y2⟩ := length_eq (c := q.c) (x := (litLen q.c t p).2) t4
  have b255 := (q.c.esc (litLen q.c t p).2).isLt
  have hme : matchLen q.c t p = length q.c (t / 4) (litLen q.c t p).2 := rfl
  have hn : min (matchLen q.c t p).1 32 = min (t / 4) 32 ∧ (matchLen q.c t p).1 ≤ 288 := by
    rw [hme]
    by_cases z : t / 4 = 33
    · rw [y2 z]; dsimp only; omega
    · rw [y1 z]; dsimp only; omega
  have hr : back q.c (offset q.c t p) (matchLen q.c t p).1 (offd q.c t p).len = min (if f then max (offset q.c t p) (min (t / 4) 32) else offset q.c t p) (offd q.c t p).len := by
    rw [back, O.flat, hn.1]
  have hD : p.len + (litLen q.c t p).1 = (offd q.c t p).len := rfl
  have go1 : ∀ u, LitB d (many e) (!many e || f && d) q p s.m (litLen q.c t p).1 (offv q.fl q.c q.k q.p q.i) t (litLen q.c t p).2 (litLen q.c t p).1 u → Asm.Run (code ρ f d e) q.W Q (litbackI f d cl e) u := by
    intro u ⟨Ru, lu, ou, mu, Pu⟩
    have L := (Pu.2 trivial).litd (Nat.le_refl _)
    have K1 := K.trans (Pu.1.kept (by omega) (Nat.le_refl _))
    have hb := E.bad Pu.1 (by omega) (Nat.le_refl _)
    refine litback_ok (off := offset q.c t p) Ru lu ou mu t4 hD rfl (by omega) (fun h => by have := O.h32 h; omega) (fun h => by have := (O.ncl h).2; omega) hof hr fun v Rv ov mv em => ?_
    have K2 : Kept q.W m0 v.m := em ▸ K1
    have fin : ∀ w X', (many e = false → X' = (matchLen q.c t p).2) → RgS d (many e) q (p.lit + (litLen q.c t p).1) (offd q.c t p).len (offset q.c t p) X' w → w.get (MR d) = (matchLen q.c t p).1 →
        Matd q.W (q.W.lo + (offd q.c t p).len) (matchLen q.c t p).1 (back q.c (offset q.c t p) (matchLen q.c t p).1 (offd q.c t p).len) v.m w.m → Asm.Run (code ρ f d e) q.W Q (stepI d cl) w := by
      intro w X' hX Rw mw M
      refine step_ok (n := (matchLen q.c t p).1) O.hi (by omega) Rw mw hX fun x Rx ex => ?_
      refine g x Rx (ex ▸ K2.trans M.kept) ?_
      rw [ex]
      rw [em] at M
      exact (show Matd q.W (q.W.lo + p.len + (litLen q.c t p).1) _ _ u.m w.m by rw [Nat.add_assoc]; exact M).opd rfl rfl rfl L hb
    have hf : f = true → min (matchLen q.c t p).1 32 ≤ back q.c (offset q.c t p) (matchLen q.c t p).1 (offd q.c t p).len := fun h => by
      have := O.h32 h; rw [hr, h, ite_eq_left rfl]; omega
    cases e with
    | many => exact matM_ok E O.T O.st O.arr O.hi K2 (by omega) ⟨hp, hle⟩ (by rw [O.hp, O.ht]) hn.2 hf Rv ov fun w Rw => fin w _ (fun h => by cases h) Rw
    | few =>
      refine matF_ok (t := t) E O.H O.T O.st rfl K2 (by omega) n3 ⟨hp, hle⟩ t4 (fun z => ?_) (fun z => ?_) hf Rv ov (mv rfl) fun w Rw => fin w _ (fun _ => rfl) Rw
      · rw [hme, y1 z]; exact ⟨rfl, rfl⟩
      · rw [hme, y2 z]; exact ⟨rfl, rfl, rfl⟩
    | no =>
      refine matF_ok (t := t) E O.H O.T O.st rfl K2 (by omega) n3 ⟨hp, hle⟩ t4 (fun z => ?_) (fun z => ?_) hf Rv ov (mv rfl) fun w Rw => fin w _ (fun _ => rfl) Rw
      · rw [hme, y1 z]; exact ⟨rfl, rfl⟩
      · have := O.ne rfl; rw [hme, y2 z] at n3; dsimp only at n3; omega
  cases hd : d with
  | false => subst hd; exact plain_ok O K go1 rfl R
  | true =>
    cases hf : f with
    | false => subst hd hf; exact delta_ok O K go1 rfl rfl (zero rfl) R
    | true => subst hd hf; exact flatd_ok O K go1 rfl rfl R

/-- What is known of a batch of `n` operations from `k` on, which begins at `p`. -/
structure Lot (ρ : Bool) (W : World) (A : Adrs) (c : Chunk) (N : Nat) (F : Pos) (m0 : Nat → Byte) (f d cl : Bool) (e : Esc) (k n : Nat) (p : Pos) : Prop where
  E : Env W A N F
  H : A.Has m0 c
  T : Tabs W m0
  good : Goods c k n p
  le : Le (go c k n p) F
  hk : k + n ≤ N
  n64 : n ≤ 64
  arr : (if many e then 576 else 320) ≤ 8 * W.arr
  st : f = false → W.args (stArg ρ false) = W.tlo
  flat : c.flat = f
  delta : c.delta = d
  h32 : f = true → 32 ≤ p.len
  last : p.last < W64 ∧ 0 < p.last
  ne : e = .no → F.esc = p.esc
  ncl : cl = false → ∀ i, i ≤ n → (go c k i p).last ≤ p.len
variable {W : World} {A : Adrs} {c : Chunk} {N k n nr : Nat}
theorem Lot.now (B : Lot ρ W A c N F m0 f d cl e k n p) {i : Nat} (hi : i < n) (hl : (go c k i p).last < W64 ∧ 0 < (go c k i p).last) :
    Now ρ ⟨fla f d, W, A, c, N, k, n, p, nr, i⟩ F m0 f d cl e (go c k i p) (c.tok (k + i)).toNat := by
  have g := B.good i hi
  have l := go_le c k i p
  have s := go_snoc c k i p
  have l2 : Le (go c k (i + 1) p) F := by
    have a := go_le c (k + (i + 1)) (n - (i + 1)) (go c k (i + 1) p)
    rw [← go_add, show i + 1 + (n - (i + 1)) = n by omega] at a
    have b := B.le
    exact ⟨Nat.le_trans a.ll b.ll, Nat.le_trans a.sym b.sym, Nat.le_trans a.esc b.esc, Nat.le_trans a.bit b.bit, Nat.le_trans a.lit b.lit, Nat.le_trans a.len b.len⟩
  have hk := B.hk
  refine ⟨B.E, B.H, B.T, ⟨by dsimp only; omega, g.1, s ▸ l2, g.2⟩, rfl, rfl, ⟨hi, B.n64⟩, B.arr, B.st, B.flat, B.delta, rfl, fun h => Nat.le_trans (B.h32 h) l.len, hl, fun h => ?_, fun h => ⟨?_, ?_⟩⟩
  · have a := B.ne h; have b := l.esc; have c' := l2.esc; have d' := adv_le c (c.tok (k + i)).toNat (go c k i p); rw [← s] at d'; have := d'.esc; omega
  · exact Nat.le_trans (B.ncl h i (by omega)) l.len
  · have := B.ncl h (i + 1) (by omega); rw [s] at this; exact Nat.le_trans this l.len

/-- All operations of a batch that are left. -/
theorem lot_ok (B : Lot ρ W A c N F m0 f d cl e k n p) : ∀ (x i : Nat) (s : St), i + x = n → 0 < x → (go c k i p).last < W64 ∧ 0 < (go c k i p).last → Kept W m0 s.m → (d = true → (go c k i p).len = 0 → s.m W.lo = 0) →
    RgS d (many e) ⟨fla f d, W, A, c, N, k, n, p, nr, i⟩ (go c k i p).lit (go c k i p).len (go c k i p).last (go c k i p).esc s →
    (∀ v, RgS d (many e) ⟨fla f d, W, A, c, N, k, n, p, nr, n⟩ (go c k n p).lit (go c k n p).len (go c k n p).last (go c k n p).esc v → Kept W m0 v.m → (go c k n p).last < W64 ∧ 0 < (go c k n p).last →
      Opds W c (k + i) x (go c k i p) s.m v.m → Asm.Run (code ρ f d e) W Q (code ρ f d e .bend) v) → Asm.Run (code ρ f d e) W Q (code ρ f d e (cq cl .loop)) s := by
  intro x
  induction x with
  | zero => intro i s _ h; omega
  | succ x ih =>
    intro i s hx _ hl K zero R g
    have O := B.now (nr := nr) (show i < n by omega) hl
    have s' := go_snoc c k i p
    refine op_ok O K zero R fun v Rv Kv o => ?_
    rw [← s'] at Rv
    have hl' : (go c k (i + 1) p).last < W64 ∧ 0 < (go c k (i + 1) p).last := by rw [s']; exact offset_lt O.C hl
    by_cases h : i + 1 < n
    · rw [ite_eq_left h]
      have gd := B.good i (by omega)
      have ps := len_pos gd.1 gd.2; rw [← s'] at ps
      refine ih (i + 1) v (by omega) (by omega) hl' Kv (fun _ z => by omega) Rv fun w Rw Kw lw os => g w Rw Kw lw (.cons o ?_)
      rw [← s']; exact os
    · rw [ite_eq_right h]
      obtain rfl : i + 1 = n := by omega
      obtain rfl : x = 0 := by omega
      exact g v Rv Kv hl' (.cons o .nil)

/-- The copies of a batch, from where its loop is chosen. -/
theorem copies_ok (B : Lot ρ W A c N F m0 f d cl e k n p) (n0 : 0 < n) (K : Kept W m0 s.m) (zero : d = true → p.len = 0 → s.m W.lo = 0) (C : Copy (many e) (fla f d) d W A c N k n p nr 0 s)
    (g : ∀ v, RgS d (many e) ⟨fla f d, W, A, c, N, k, n, p, nr, n⟩ (go c k n p).lit (go c k n p).len (go c k n p).last (go c k n p).esc v → Kept W m0 v.m → (go c k n p).last < W64 ∧ 0 < (go c k n p).last →
      Opds W c k n p s.m v.m → Asm.Run (code ρ f d e) W Q (code ρ f d e .bend) v) : Asm.Run (code ρ f d e) W Q (code ρ f d e (loopl cl)) s := by
  rw [loopl_eq]
  obtain ⟨c1, c2, c3, c4, c5, c6, c7, c8, c9, c10, c11, c12, c13, c14, c15, c16, c17, c18⟩ := C
  refine lot_ok B n 0 s (by omega) n0 B.last K zero ⟨c1, c2, c3, c4, c5, c6, c7, c8, c9, c10, c11, c12, c13, ?_, c15, c16, c17, c18⟩ g
  rw [c14]; cases many e <;> rfl
end Minlz.Simd.AVX512
