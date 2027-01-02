import Minlz.Decode.Step
import Minlz.Decode.Onward
/-! Copies that begin in the content of the dictionary, where that is in a buffer of its own, and go on at the start of the output. Both loops have the
routine, and it is proved once. The first piece comes from the content. The next ones are what is there of the output, over and over: its length is a multiple of
the offset from then on, and so it doubles until what is left is shorter. -/
namespace Minlz.Decode
open Minlz.Asm
set_option maxHeartbeats 1000000
variable {W : World} {Q : St → Prop} {a : Arch} {m0 G : Nat → Byte} {off n : Nat}

/-- How long the piece is, and what is left after it. -/
@[reducible] def pieceR : Arch → R | .amd64 => .r12 | .arm64 => .f4
@[reducible] def leftR : Arch → R | .amd64 => .f4 | .arm64 => .r12
abbrev keepC : List R := [.ax, .cx, .dx, .bx, .si, .di, .r8, .r9, .r12, .f0, .f1, .f2, .f3, .f4]

abbrev Pieces (a : Arch) (x y : Nat) (l : Cross) : Prop := CopiesTo (cross a) keepC (·.si) (·.r11) (·.get (pieceR a)) (·.get (pieceR a)) x y l .next
set_option hygiene false in
macro "pieces" : tactic => `(tactic|
  (intro W Q s c h1 h2 k
   cases a <;>
   each_goal
     have hP := c.start s.m
     have rd := c.rds
     obtain ⟨lo, hi, n0, nw, _, off, top⟩ := c
     dsimp only [pieceR, St.get] at *
     uc; xm
     refine .jmp (k _ (by same) (Cpd.of hP lo hi fun i a b => ?_))
     omega))
theorem cross_1 : Pieces a 1 2 .m1 := by pieces
theorem cross_3 : Pieces a 3 3 .m3 := by pieces
theorem cross_4 : Pieces a 4 8 .m4 := by pieces
theorem cross_8 : Pieces a 8 16 .m8 := by pieces
theorem cross_17 : Pieces a 17 32 .m17 := by pieces
theorem cross_33 : Pieces a 33 64 .m33 := by pieces
theorem cross_aligned : Aligned (cross .amd64) (Same keepC) (·.si) (·.r11) (·.r12) (·.r14) .sse .next := by aligned (·.si), (·.r12), (·.r14)
/-- arm64's loop of 32 bytes at a time. -/
theorem cross_by32 {S : Nat} (s : St) (c : Cp W s.si S s.f4 s.f4) (h1 : 32 ≤ s.f4) (hS : s.r11 = S)
    (hP : Ag m0 s.m (fun i => m0 (i - s.si + S)) s.si (s.si + s.f4) s.r13) (hD : s.si ≤ s.r13) (h2 : s.r10 + s.si = s.r13 + S) (h3 : s.r13 + s.r14 = s.si + s.f4)
    (h4 : 32 ≤ s.r14) (k : ∀ t, Same keepC s t → Cpd W m0 t.m s.si S s.f4 → Run (cross .arm64) W Q (cross .arm64 .next) t) :
    Run (cross .arm64) W Q (cross .arm64 .back) s := by
  generalize hj : s.r14 = j
  induction j using Nat.strongRecOn generalizing s with
  | _ j ih =>
  have rd := c.rds
  have ⟨lo, hi, n0, nw, _, off, top⟩ := c
  uc; xg apart; xj h
  · refine ih _ ?_ _ c h1 hS (hP.to ?_) ?_ ?_ ?_ ?_ k rfl <;> dsimp only <;> omega
  · xg apart
    exact .jmp (k _ (by same) ((hP.to (by omega)).cpd lo hi))

set_option hygiene false in
macro "ox" : tactic => `(tactic| first | omega | (dsimp only [pieceR, leftR, St.get]; done) | (dsimp only [pieceR, leftR, St.get]; omega))
set_option hygiene false in
/-- Of at most 64 bytes. -/
macro "piece_small" : tactic => `(tactic|
   (xs; xj h
    · exact cross_1 _ c (by ox) (by ox) k
    xj h
    · exact cross_3 _ c (by ox) (by ox) k
    xs; xj h
    · exact cross_4 _ c (by ox) (by ox) k
    xs; xj h
    · exact cross_8 _ c (by ox) (by ox) k
    xs; xj h
    · exact cross_17 _ c (by ox) (by ox) k
    · exact .jmp (cross_33 _ c (by ox) (by ox) k)))
/-- A piece of any length. -/
theorem piece_ok (s : St) (c : Cp W s.si s.r11 (s.get (pieceR a)) (s.get (pieceR a)))
    (k : ∀ t, Same keepC s t → Cpd W s.m t.m s.si s.r11 (s.get (pieceR a)) → Run (cross a) W Q (cross a .next) t) : Run (cross a) W Q (cross a .piece) s := by
  have rd := c.rds
  have ⟨lo, hi, n0, _, _, _, top⟩ := c
  cases a <;> dsimp only [pieceR, St.get] at * <;> uc <;> xs <;> xj h
  · uc; repeat x1s
    xj h
    · exact cross_aligned s.m _ _ c (by ox) (c.start s.m) (fun i h1 h2 => by dsimp only at h1 h2; omega) (by ox)
        (by ox) (by ox) (fun _ _ => rfl) (fun _ _ => rfl) (fun _ _ => by dsimp only) (fun _ _ => by dsimp only) k
    · omega
  · piece_small
  · uc; xs
    exact .jmp (cross_by32 (S := s.r11) _ c (by ox) (by ox) .start (Nat.le_refl _) (by ox) (by ox) (by ox) k)
  · piece_small

/-- Before a piece: `q` bytes of the output are right, which is to have `N` bytes, those of `G`. -/
structure CrossAt (a : Arch) (W : World) (m0 G : Nat → Byte) (off N q : Nat) (s : St) : Prop where
  si : s.si = W.lo + q
  di : s.di = q
  pos : 0 < s.get (pieceR a)
  all : q + s.get (pieceR a) + s.get (leftR a) = N
  fits : W.lo + N ≤ W.hi
  top : W.hi < 281474976710656 ∧ s.r11 + s.get (pieceR a) < 281474976710656
  done : ∀ i, i < q → s.m (W.lo + i) = G i
  keep : ∀ i, ¬ (W.lo ≤ i ∧ i < W.hi) → s.m i = m0 i
  src : ∀ j, j < s.get (pieceR a) → s.m (s.r11 + j) = G (q + j)
  rds : Rds W s.r11 (s.get (pieceR a))
  apart : s.r11 + s.get (pieceR a) ≤ s.si ∨ W.hi ≤ s.r11
  mul : s.get (leftR a) = 0 ∨ Mul off (q + s.get (pieceR a))
/-- After the last one. -/
structure Crossed (W : World) (m0 G : Nat → Byte) (N : Nat) (s t : St) : Prop where
  same : Same [.ax, .cx, .dx, .bx, .r8, .r9, .f0, .f1, .f2, .f3] s t
  si : t.si = W.lo + N
  di : t.di = N
  done : ∀ i, i < N → t.m (W.lo + i) = G i
  keep : ∀ i, ¬ (W.lo ≤ i ∧ i < W.hi) → t.m i = m0 i

theorem per_mul {N k : Nat} (per : ∀ i, off ≤ i → i < N → G i = G (i - off)) (h : Mul off k) : ∀ j, k + j < N → G (k + j) = G j := by
  obtain ⟨q, rfl⟩ := h
  induction q with
  | zero => intro j _; congr 1; omega
  | succ q ih =>
    intro j hj
    rw [Nat.add_mul, Nat.one_mul] at hj ⊢
    rw [per _ (by omega) hj, show q * off + off + j - off = q * off + j by omega]; exact ih j (by omega)

theorem cross_ok {N : Nat} (per : ∀ i, off ≤ i → i < N → G i = G (i - off)) : ∀ (q : Nat) (s : St), CrossAt a W m0 G off N q s →
    Run (cross a) W (Crossed W m0 G N s) (cross a .piece) s := by
  intro q s h
  generalize hj : N - q = j
  induction j using Nat.strongRecOn generalizing s q with
  | _ j ih =>
  obtain ⟨si, di, pos, all, fits, top, done, keep, src, rds, ap, mul⟩ := h
  refine piece_ok s ⟨by omega, by omega, pos, Nat.le_refl _, .inr (.inr rds), by omega, by omega⟩ fun t e c => ?_
  obtain ⟨ax, cx, dx, bx, si', di', r8, r9, r12, f0, f1, f2, f3, f4, _⟩ := e
  generalize hp : s.get (pieceR a) = p at *
  generalize hl : s.get (leftR a) = l at *
  have hp' : t.get (pieceR a) = p := by cases a <;> first | exact r12.trans hp | exact f4.trans hp
  have hl' : t.get (leftR a) = l := by cases a <;> first | exact f4.trans hl | exact r12.trans hl
  have done' : ∀ i, i < q + p → t.m (W.lo + i) = G i := fun i hi => by
    by_cases z : i < q
    · rw [c.old _ (by omega) (by omega)]; exact done i z
    · have := c.new (i - q) (by omega)
      rw [show s.si + (i - q) = W.lo + i by omega] at this
      rw [this, src _ (by omega)]; congr 1; omega
  have keep' : ∀ i, ¬ (W.lo ≤ i ∧ i < W.hi) → t.m i = m0 i := fun i hi => (c.keep i hi).trans (keep i hi)
  -- The state before the next piece, which is what is there of the output.
  have next : ∀ (u : St) (p' : Nat), 0 < p' → p' ≤ l → p' ≤ q + p → (p' = l ∨ p' = q + p) → u.m = t.m → Same [.ax, .cx, .dx, .bx, .r8, .r9, .f0, .f1, .f2, .f3] s u →
      u.si = s.si + p → u.di = s.di + p → u.r11 = W.lo → u.get (pieceR a) = p' → u.get (leftR a) = l - p' →
      Run (cross a) W (Crossed W m0 G N s) (cross a .piece) u := by
    intro u p' p0 p1 p2 p3 um e usi udi u11 up ul
    have ml : Mul off (q + p) := mul.resolve_left (by omega)
    refine (ih (N - (q + p)) (by omega) (q + p) u ⟨by omega, by omega, by omega, by omega, fits, ⟨top.1, by omega⟩, by rw [um]; exact done', by rw [um]; exact keep', ?_,
      ?_, by omega, ?_⟩ rfl).mono fun v ⟨e', a1, a2, a3, a4⟩ => ⟨e.trans e', a1, a2, a3, a4⟩
    · intro j hj'
      rw [u11, um, done' _ (by omega)]; exact (per_mul per ml j (by omega)).symm
    · intro x w h1 h2; exact .inl (.inl (by omega))
    · rcases p3 with p3 | p3
      · exact .inl (by omega)
      · exact .inr (by rw [up, p3]; exact ml.add ml)
  have hsz : W.lo + (q + p) + l ≤ W.hi := by omega
  cases a <;>
  each_goal
    dsimp only [pieceR, leftR, St.get] at *
    uc; xs; xj z
    · have z : l = 0 := by omega
      uc
      exact .ret ⟨by exact ⟨ax, cx, dx, bx, r8, r9, f0, f1, f2, f3, trivial⟩, by om, by om, fun i hi => done' i (by omega), keep'⟩
    xs; xj z2
    · uc; xs
      exact .jmp (next _ l (by omega) (Nat.le_refl _) (by omega) (.inl rfl) rfl (by exact ⟨ax, cx, dx, bx, r8, r9, f0, f1, f2, f3, trivial⟩) (by om) (by om) (by om) (by om) (by om))
    · xs; refine .jmp ?_; uc; xs
      exact .jmp (next _ (q + p) (by omega) (by omega) (Nat.le_refl _) (.inr rfl) rfl (by exact ⟨ax, cx, dx, bx, r8, r9, f0, f1, f2, f3, trivial⟩) (by om) (by om) (by om) (by om) (by om))

/-! ### In the two loops -/
/-- What the registers of the routine are in the exact loop. -/
def exactR : Ren := ⟨fun | .r12 => .dx | .r11 => .bx | .r13 => .r11 | .r14 => .r12 | .r15 => .r13 | .bx => .r14 | .dx => .r15 | r => r,
  fun | .dx => .r12 | .bx => .r11 | .r11 => .r13 | .r12 => .r14 | .r13 => .r15 | .r14 => .bx | .r15 => .dx | r => r, by ren_ok⟩
/-- What the piece is made of, before the first one: `off` reaches `off - out.length` bytes into the content, and that is less than `n`. -/
structure Far (dc : Dct) (off n : Nat) (out : Bytes) (S : Nat) : Prop where
  rel : dc.kind.rel = true
  over : out.length < off
  less : off < out.length + n + 1
  back : off ≤ dc.cont.length + out.length
  src : S + off = dc.cend + out.length
variable {dc : Dct} {M : Nat → Byte} {r out : Bytes} {s t : St}
/-- Before the first piece. -/
theorem Far.at (g : Far dc off n out t.r11) (h : Inv dc W M off r out s) (B : Bufs W) (K : ContOk dc a W M) (hs : s.si + n ≤ W.hi)
    (m : t.m = s.m) (si : t.si = s.si) (di : t.di = s.di) (h1 : t.get (pieceR a) = off - out.length) (h2 : t.get (leftR a) = out.length + n - off) :
    CrossAt a W s.m (fun i => (grow dc.dict off n out).getD i 0) off (out.length + n) out.length t := by
  obtain ⟨g0, g1, g2, g3, g4⟩ := g
  have hsi := h.si; have hdi := h.di; have k1 := K.lo; have k2 := K.off; have k3 := K.top; have hc := Dct.has_cont g0; have := B.hi
  refine ⟨by omega, by omega, by omega, by omega, by omega, by omega, fun i hi => ?_, fun _ _ => by rw [m], fun j hj => ?_, fun x w a b => K.rds x w (by omega) (by omega), by omega, .inr ?_⟩
  · rw [m, h.out i hi, grow_lt hi]
  · rw [m, h.keep _ (by omega), grow_cont (by rw [hc]; exact g3) (by omega) (by omega), hc, ← K.has _ (by omega)]; congr 1; omega
  · rw [h1, show out.length + (off - out.length) = off by omega]; exact .one
theorem Far.per (g : Far dc off n out t.r11) : ∀ i, off ≤ i → i < out.length + n →
    (fun i => (grow dc.dict off n out).getD i 0) i = (fun i => (grow dc.dict off n out).getD i 0) (i - off) := by
  obtain ⟨g0, g1, g2, g3, g4⟩ := g
  intro i h1 h2
  exact grow_ge (by omega) (by rw [Dct.has_cont g0]; exact g3) (by omega) h1 h2
theorem emb_fast {kd : Kind} : Emb (cross a) (code .fast kd a) Cross.fast ⟨id, id, fun _ => rfl⟩ .done := by cases a <;> emb
theorem emb_exact {kd : Kind} : Emb (cross a) (code .exact kd a) Cross.exact exactR .done := by cases a <;> emb
end Minlz.Decode
