import Minlz.Simd.AVX512.Matches
/-! The copies of the loops with AVX-512: from the beginning of an operation to the end of its literals. -/
namespace Minlz.Simd.AVX512
open Minlz.Asm Minlz.AMD64
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {q : Par} {m0 m : Nat → Byte} {Q : St → Prop} {p : Pos} {f d mn cl : Bool} {e : Esc} {ρ : Bool} {F : Pos} {S X t : Nat} {s : St}

/-- To the rest of the literals, if there are any after the first ones. -/
@[reducible] def restI (f d cl : Bool) (e : Esc) : L := match e with
  | .no => litbackI f d cl .no
  | .few => [.i (.cmp .q (LR d false) (.i 33)), .jcc .e (cq cl .litlong), .jmp (cq cl .litback)]
  | .many => [.i (.cmp .q (LR d true) (.i 64)), .jcc .a (cq cl .litlong), .jmp (cq cl .litback)]
/-- The first literals are written, and the numbers of the operation are read. -/
@[reducible] def firstI (f d cl : Bool) (e : Esc) : L := .i (.avx (.st (wd (many e)) (a2 .cx .di) 13)) ::
  .i (.avx (if many e then .lda 2 (LR d true) (XR d) .x2 320 else .lda 1 (LR d false) (XR d) .x1 0)) :: .i (.avx (.lda 4 (OR d (many e)) (XR d) .x4 64)) :: restI f d cl e
/-- The token, where it is needed. -/
@[reducible] def tokenI (f d mn : Bool) (c : L) : L := if !mn || (f && d) then .i (.ld 1 (MR d) (a2 .bx (XR d))) :: c else c

/-- What is true of operation `i` of a batch, that begins at `p`. -/
structure Now (ρ : Bool) (q : Par) (F : Pos) (m0 : Nat → Byte) (f d cl : Bool) (e : Esc) (p : Pos) (t : Nat) : Prop where
  E : Env q.W q.A q.N F
  H : q.A.Has m0 q.c
  T : Tabs q.W m0
  C : Cur q.c q.N F (q.k + q.i) p
  ht : (q.c.tok (q.k + q.i)).toNat = t
  hp : go q.c q.k q.i q.p = p
  hi : q.i < q.n ∧ q.n ≤ 64
  arr : (if many e then 576 else 320) ≤ 8 * q.W.arr
  st : f = false → q.W.args (stArg ρ false) = q.W.tlo
  flat : q.c.flat = f
  delta : q.c.delta = d
  fl : q.fl = fla f d
  h32 : f = true → 32 ≤ p.len
  last : p.last < W64 ∧ 0 < p.last
  ne : e = .no → F.esc = p.esc
  ncl : cl = false → p.last ≤ p.len ∧ offset q.c t p ≤ p.len

theorem length_eq {c : Chunk} {code x : Nat} (h : code ≤ 33) : (code ≠ 33 → length c code x = (code, x)) ∧ (code = 33 → length c code x = (33 + (c.esc x).toNat, x + 1)) :=
  ⟨fun z => by rw [length, ite_eq_left (by omega)], fun z => by rw [length, ite_eq_right (by omega)]⟩
theorem Now.llc (O : Now ρ q F m0 f d cl e p t) : llc q.c t p ≤ 33 := by
  unfold Simd.llc; split
  · next x => exact (O.C.good.ll (by rw [O.ht]; exact x)).2
  · omega
/-- The numbers of literals and matches: in range, and not with escapes in the loops for operations without them. -/
theorem Now.lens (O : Now ρ q F m0 f d cl e p t) : p.lit + (litLen q.c t p).1 ≤ F.lit ∧ p.len + (litLen q.c t p).1 + (matchLen q.c t p).1 ≤ F.len ∧ (matchLen q.c t p).2 ≤ F.esc ∧
    (litLen q.c t p).2 ≤ (matchLen q.c t p).2 ∧ p.esc ≤ (litLen q.c t p).2 ∧ t ≤ 135 := by
  have a := O.C.le.lit; have b := O.C.le.len; have c := O.C.le.esc; simp only [adv, O.ht] at a b c
  exact ⟨a, b, c, length_le .., litLen_le .., O.ht ▸ O.C.good.tok⟩

theorem first_ok (O : Now ρ q F m0 f d cl e p t) (K : Kept q.W m0 s.m) (R : RgS d (many e) q p.lit p.len S p.esc s) (mr : (!many e || f && d) = true → s.get (MR d) = t)
    (hz : ∀ j, j < wd (many e) → el 8 (s.zs.z 13) j = lit q.W q.c p s.m (q.W.lo + p.len + j))
    (g : ∀ u, LitB d (many e) (!many e || f && d) q p s.m (litLen q.c t p).1 (offv q.fl q.c q.k q.p q.i) t (litLen q.c t p).2 (litLen q.c t p).1 u → Asm.Run (code ρ f d e) q.W Q (litbackI f d cl e) u) :
    Asm.Run (code ρ f d e) q.W Q (firstI f d cl e) s := by
  obtain ⟨n1, n2, n3, n4, n5, n6⟩ := O.lens
  have l33 := O.llc
  have hi := O.hi; have ha := O.arr
  have top := O.E.top; have room := O.E.room
  have cx := R.cx; have di := R.di; have ix' := R.ix; have rt := R.rt
  have P : Agb True s.m s.m (lit q.W q.c p s.m) (q.W.lo + p.len) q.W.hi (q.W.lo + p.len) := ⟨.start, fun _ => .start⟩
  have ho := R.arr q.i hi.1
  have hm := litLen_eq q.c t p
  obtain ⟨y1, y2⟩ := length_eq (c := q.c) (x := p.esc) l33
  generalize hof : offv q.fl q.c q.k q.p q.i = o at *
  cases e with
  | many =>
    have hl := R.lens.lit rfl q.i hi.1; rw [O.hp, O.ht] at hl
    have x288 : (litLen q.c t p).1 ≤ 288 := by
      rw [hm]; have := (q.c.esc p.esc).isLt
      by_cases z : llc q.c t p = 33
      · rw [y2 z]; dsimp only; omega
      · rw [y1 z]; dsimp only; omega
    generalize (litLen q.c t p).1 = x at *
    simp only [many, ite_true] at ha
    have go' : ∀ u, LitB d true (f && d) q p s.m x o t (litLen q.c t p).2 64 u → Asm.Run (code ρ f d .many) q.W Q [.i (.cmp .q (LR d true) (.i 64)), .jcc .a (cq cl .litlong), .jmp (cq cl .litback)] u := by
      intro u B
      have g' : ∀ v, LitB d true (f && d) q p s.m x o t (litLen q.c t p).2 x v → Asm.Run (code ρ f d .many) q.W Q (code ρ f d .many (cq cl .litback)) v := fun v Bv => by
        rw [code_litback ρ f d cl .many (by decide)]; exact g v Bv
      obtain ⟨Ru, lu, ou, mu, Pu⟩ := B
      cases d <;>
      each_goal
        rn
        x1; xj h
        · exact litlongM_ok O.E O.H K n1 (by omega) (by omega) ⟨Ru, lu, ou, mu, Pu⟩ g'
        · exact .jmp (g' _ ⟨Ru, lu, ou, mu, Pu.to (by omega)⟩)
    simp only [firstI, restI, many, ite_true]
    refine st_ok (D' := q.W.lo + p.len) (g := 64) (by ad) (by decide) (by decide) P (by omega) (by omega) (by simp only [wd, ite_true]; omega) (by omega) (fun _ _ => hz) fun m1 P1 => ?_
    cases d <;>
    each_goal
      rn
      rw [show 320 + 2 * q.i = q.i * 2 + 320 by omega, ← ix'] at hl
      rw [show 64 + 4 * q.i = q.i * 4 + 64 by omega, ← ix'] at ho
      z1; z1
      rw [hl, ho]
      exact go' _ ⟨R.to R.dx di (fun h => by first | (cases h; done) | rfl) rt, rfl, rfl, by first | exact mr | (intro h; simp at h; done), P1⟩
  | no =>
    have hl := R.lens.code rfl q.i hi.1; rw [O.hp, O.ht] at hl
    have z : llc q.c t p ≠ 33 := fun z => by have := O.ne rfl; rw [hm, y2 z] at n4; dsimp only at n4; omega
    rw [hm, y1 z] at g n1 n2
    generalize llc q.c t p = x at *
    simp only [many, Bool.false_eq_true, ite_false] at ha
    simp only [firstI, restI, many, Bool.false_eq_true, ite_false]
    refine st_ok (D' := q.W.lo + p.len) (g := 32) (by ad) (by decide) (by decide) P (by omega) (by omega) (by simp only [wd, Bool.false_eq_true, ite_false]; omega) (by omega) (fun _ _ => hz) fun m1 P1 => ?_
    have mr := mr rfl
    cases d <;>
    each_goal
      rn
      rw [show 64 + 4 * q.i = q.i * 4 + 64 by omega, ← ix'] at ho
      rw [← ix'] at hl
      z1; z1
      rw [hl, ho]
      exact g _ ⟨R.to R.dx di (fun h => by first | (cases h; done) | rfl) rt, rfl, rfl, fun _ => mr, P1.to (by omega)⟩
  | few =>
    have hl := R.lens.code rfl q.i hi.1; rw [O.hp, O.ht] at hl
    have g' : ∀ v, LitB d false true q p s.m (litLen q.c t p).1 o t (litLen q.c t p).2 (litLen q.c t p).1 v → Asm.Run (code ρ f d .few) q.W Q (code ρ f d .few (cq cl .litback)) v := fun v Bv => by
      rw [code_litback ρ f d cl .few (by decide)]; exact g v Bv
    have go' : ∀ u, LitB d false true q p s.m (llc q.c t p) o t p.esc 32 u → Asm.Run (code ρ f d .few) q.W Q [.i (.cmp .q (LR d false) (.i 33)), .jcc .e (cq cl .litlong), .jmp (cq cl .litback)] u := by
      intro u ⟨Ru, lu, ou, mu, Pu⟩
      by_cases z : llc q.c t p = 33
      · rw [hm, y2 z] at g' n1 n2 n4
        rw [z] at Ru lu
        cases d <;>
        each_goal
          rn
          x1; xj h
          · exact litlongF_ok O.E O.H K n1 (by omega) (by omega) ⟨Ru, lu, ou, mu, Pu⟩ g'
          · omega
      · rw [hm, y1 z] at g' n1 n2
        cases d <;>
        each_goal
          rn
          x1; xj h
          · omega
          · exact .jmp (g' _ ⟨Ru, lu, ou, mu, Pu.to (by omega)⟩)
    clear g g'
    generalize llc q.c t p = x at *
    simp only [many, Bool.false_eq_true, ite_false] at ha
    simp only [firstI, restI, many, Bool.false_eq_true, ite_false]
    refine st_ok (D' := q.W.lo + p.len) (g := 32) (by ad) (by decide) (by decide) P (by omega) (by omega) (by simp only [wd, Bool.false_eq_true, ite_false]; omega) (by omega) (fun _ _ => hz) fun m1 P1 => ?_
    have mr := mr rfl
    cases d <;>
    each_goal
      rn
      rw [show 64 + 4 * q.i = q.i * 4 + 64 by omega, ← ix'] at ho
      rw [← ix'] at hl
      z1; z1
      rw [hl, ho]
      exact go' _ ⟨R.to R.dx di (fun h => by first | (cases h; done) | rfl) rt, rfl, rfl, fun _ => mr, P1.to (by omega)⟩
end Minlz.Simd.AVX512
