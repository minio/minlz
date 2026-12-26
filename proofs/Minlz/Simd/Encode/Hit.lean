import Minlz.Simd.Encode.Weigh
/-! What the two fastest levels do with a match that they have found. They have one table, and look for a match right behind another. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Match)
open Minlz.Encode (at')
set_option maxHeartbeats 100000000
variable {l : L} {v : V} {a : Arch} {W : World} {src : Bytes} {H : Nat → Byte} {B d : Nat} {z z0 : Streams}

/-- How many bytes a compare with a candidate looks at. -/
@[reducible] def L.min : L → Nat | .fast | .pfast => 8 | _ => 4
/-- What the slots have when a match is found at `x`: what the table for entries has for it, or a position that is none. -/
@[reducible] def Hat (l : L) (src : Bytes) (x : Nat) (s : St) : Prop := l.book = true → (s.g 13 = x ∧ s.g 12 < W64) ∨ src.length ≤ s.g 13
/-- The end of a match of which the bytes from `cx` to `bx` are known. The entries of the table are all before `y`, which is in the match. -/
theorem copy_ext (hl : l.top = false) (E : Env W src H (ew l v) (size l v)) (t : St) (I : Walk l v W src H z0 z B t) (tabs : t.si = W.tlo) (l1 : z.pos ≤ t.cx) (c1 : t.cx < t.bx) (le : t.bx ≤ src.length)
    {o y : Nat} (r8 : t.r8 = o) (o1 : 0 < o ∧ o ≤ t.cx) (hc : cand l t + o = t.bx) (r : Rp src o t.cx t.bx) (r' : Rp src o t.cx y) (hy : y ≤ t.bx ∨ y ≤ src.length - 7)
    (hB : B ≤ y) (h2 : 2 ≤ y) (hd : d < y) (h8 : t.cx + 8 ≤ src.length) (hat : l.book = true → t.g 13 = t.cx → B ≤ t.cx + 6 ∧ d < t.cx + 6 ∧ t.g 12 < W64) (k : Goes l v a W src H z0 d) :
    Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a (.ext .copy .start)) t := by
  have C := I.core
  refine ext_site (c := .copy) (by cases l <;> trivial) t (C.mm.srcd E) C.ax C.dx le hc fun u p1 p2 p3 p4 p5 p6 p7 => ?_
  have I' := I.on (u := u) (by simp only [Same, St.get, and_true] at p1 ⊢; simp only [p1, and_self]) (by rw [p2]; exact C.mm)
  simp only [Same, St.get, and_true] at p1
  have j := r.join p6
  have yu : y ≤ u.bx := hy.elim (fun h => by omega) fun h => p7.le r' (by omega) (by cases l <;> first | (cases hl; done) | (dsimp only [gap] <;> omega))
  have go : ∀ x, Same (.bx :: .cx :: .r8 :: .ax :: .dx :: .f1 :: held) u x → x.m = u.m → x.si = W.tlo → Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a (.fits .copy .start)) x := fun x x1 x2 x3 => by
    have I' := I'.on (u := x) (by simp only [Same, St.get, and_true] at x1 ⊢; simp only [x1, and_self]) (by rw [x2]; exact I'.core.mm)
    simp only [Same, St.get, and_true] at x1
    exact copy_ok E x I' (fun _ => x3) (by omega) (by omega) (by omega) k (by omega) (by
      rw [show x.cx = t.cx by omega, show x.r8 = o by omega, show x.bx = u.bx by omega]; exact j.mt rfl (by omega) (by omega) (by omega) p5)
  cases hb : l.book
  · have g := go u (by simp only [Same, and_self]) rfl (by omega)
    cases l <;> first | (cases hl; done) | (cases hb; done) | (cv v <;> cases a <;> exact .jmp g)
  · exact ended_ok (c := .copy) (x := t.cx) hb (by cases l <;> trivial) (fun e => nomatch e) E u I' (by cases l <;> first | (cases hl; done) | exact (p1.2.2.2.2.1.trans tabs)) (by omega) ⟨by omega, p5⟩ l1 h8 (fun e => by
      have := hat hb (by rcases e with e | e; (cases e); omega); omega) (fun e => nomatch hl.symm.trans e) k fun x x1 x2 _ x3 => by
      have g := go x x1 x2 (by cases l <;> first | (cases hl; done) | exact x3)
      cases l <;> first | (cases hl; done) | (cases hb; done) | (cv v <;> cases a <;> exact .jmp g)
theorem hit_fast (hf : l = .fast ∨ l = .pfast) (E : Env W src H (ew l v) (size l v)) (s : St) (I : Walk l v W src H z0 z B s) (tabs : s.si = W.tlo) (l1 : z.pos ≤ s.bx) (le : s.bx + 10 ≤ src.length)
    (lt : s.r9 < s.bx) (r : Rp src (s.bx - s.r9) s.bx (s.bx + 8)) (hB : B ≤ s.bx + 3) (hd : d < s.bx + 3) (hat : Hat l src s.bx s) (k : Goes l v a W src H z0 d) :
    Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .match) s := by
  have hl : l.top = false := by rcases hf with rfl | rfl <;> rfl
  have C := I.core; have M := C.mm; have S := M.srcd E
  core E, C
  rcases hf with rfl | rfl <;> cases v <;> cases a <;> dsimp only [ew, size] at E M <;>
  · uc; xs
    refine .jmp (copy_ext (y := s.bx + 8) (o := s.bx - s.r9) hl E _ (I.on (by same) M) (by exact tabs) (by om) (by om) (by om) (by om) (by dsimp only; omega) (by dsimp only [cand] <;> omega) (by exact r) (by exact r)
      (.inl (by om)) (by om) (by om) (by om) (by om) (fun hb e => by have := hat hb; dsimp only at e ⊢; omega) k)
theorem hit_mid (hl : l.top = false) (hf : l ≠ .fast ∧ l ≠ .pfast) (E : Env W src H (ew l v) (size l v)) (s : St) (I : Walk l v W src H z0 z B s) (tabs : s.si = W.tlo) (l1 : z.pos ≤ s.bx) (le : s.bx + 10 ≤ src.length)
    (lt : s.r9 < s.bx) (r : Rp src (s.bx - s.r9) s.bx (s.bx + l.min)) (hB : B ≤ s.bx + 3) (hd : d < s.bx + 3) (hat : Hat l src s.bx s) (k : Goes l v a W src H z0 d) :
    Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .match) s := by
  have C := I.core; have M := C.mm; have S := M.srcd E
  core E, C
  have hc : ∀ t : St, cand l t = t.r9 := fun t => by cases l <;> first | (cases hl; done) | rfl
  have l4 : l.min = 4 := by cases l <;> first | exact absurd rfl hf.1 | exact absurd rfl hf.2 | rfl
  rw [l4] at r
  have go : ∀ t : St, Same main s t → t.m = s.m → t.bx = s.bx → t.r9 = s.r9 → (a = .amd64 → t.cx = t.f1) →
      Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a (.mBack .copy .start)) t := fun t t1 t2 t3 t4 t5 => by
    simp only [Same, St.get, and_true] at t1
    refine mback_site (o := s.bx - s.r9) (y := s.bx + 4) (by cases l <;> first | (cases hl; done) | exact absurd rfl hf.1 | exact absurd rfl hf.2 | trivial) t (by rw [t2]; exact S) (by omega) (by omega) (by omega) t5 (by rw [hc]; omega) (by rw [t3]; exact r) fun u p1 p2 p3 p4 p5 p6 p7 => ?_
    have I' : Walk l v W src H z0 z B u := I.on (by simp only [Same, St.get, and_true] at p1 ⊢; omega) (by rw [p2, t2]; exact M)
    have C' := I'.core; have M' := C'.mm
    have ax' := C'.ax
    simp only [Same, St.get, and_true] at p1
    rw [hc] at p6
    cases l <;> first | (cases hl; done) | exact absurd rfl hf.1 | exact absurd rfl hf.2 | skip
    all_goals
      cv v <;> cases a <;> dsimp only [ew, size] at E M' <;>
      · uc; xs
        refine .jmp (copy_ext (y := s.bx + 3) (o := s.bx - s.r9) hl E _ (I'.on (by same) M') (by om) (by om) (by om) (by om) (by om) (by dsimp only; omega) (by dsimp only [cand] <;> omega)
          (by dsimp only; exact p7.cut (Nat.le_refl _) (by omega)) (by exact p7.cut (Nat.le_refl _) (by omega)) (.inr (by omega)) (by omega) (by omega) (by omega) (by om) (fun hb e => by have := hat hb; dsimp only at e ⊢; omega) k)
  cases l <;> first | (cases hl; done) | exact absurd rfl hf.1 | exact absurd rfl hf.2 | skip
  all_goals
    cv v <;> cases a <;>
    · uc; xs
      exact .jmp (go _ (by same) rfl rfl rfl (by first | (intro e; cases e; done) | (intro _; rfl)))
/-- The candidate in `r9` is right: the bytes that a compare looks at are the same. -/
theorem hit_ok (hl : l.top = false) (E : Env W src H (ew l v) (size l v)) (s : St) (I : Walk l v W src H z0 z B s) (tabs : s.si = W.tlo) (l1 : z.pos ≤ s.bx) (le : s.bx + 10 ≤ src.length)
    (lt : s.r9 < s.bx) (r : Rp src (s.bx - s.r9) s.bx (s.bx + l.min)) (hB : B ≤ s.bx + 3) (hd : d < s.bx + 3) (hat : Hat l src s.bx s) (k : Goes l v a W src H z0 d) :
    Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .match) s := by
  by_cases hf : l = .fast ∨ l = .pfast
  · exact hit_fast hf E s I tabs l1 le lt (by rcases hf with rfl | rfl <;> exact r) hB hd hat k
  · exact hit_mid hl ⟨fun e => hf (.inl e), fun e => hf (.inr e)⟩ E s I tabs l1 le lt r hB hd hat k
end Minlz.SimdEnc
