import Minlz.Simd.Encode.Look
/-! The search for an entry at one position: the number that the table proposes, the comparison, and what the entry would save. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Match)
open Minlz.Encode (at')
set_option maxHeartbeats 8000000
variable {l : L} {v : V} {a : Arch} {W : World} {Q : St → Prop} {src : Bytes} {H : Nat → Byte} {w N B d : Nat} {z z0 : Streams}

/-- The entry is kept, unless there is one already that saves more. -/
theorem keep_ok {p : P} (h : P.In l p) (s : St) {q n : Nat} (hq : s.get (P.num l p) = q) (hn : s.get (P.len l p) = n) (q16 : q < 65536)
    (k : ∀ u, Same (P.more l p ++ looks) s u → u.m = s.m → ((u.g 7 = q ∧ u.g 8 = n) ∨ (u.g 7 = s.g 7 ∧ u.g 8 = s.g 8)) → Run (code l v a) W Q (code l v a p.to) u) :
    Run (code l v a) W Q (code l v a (Cost.to l p .exit)) s := by
  cases l <;> cases p <;> first
  | exact h.elim
  | (cases h; done)
  | (simp only [P.num, P.len, St.get, reduceIte, Bool.false_eq_true] at hq hn
     simp only [P.more, looks, List.cons_append, List.nil_append, reduceIte, Bool.false_eq_true] at k
     cv v <;> cases a <;>
     · uc; ys
       first
       | exact .jmp (k _ (by same) rfl (.inl ⟨by gm, by gm⟩))
       | (xj c
          · uc; ys; exact .jmp (k _ (by same) rfl (.inl ⟨by gm, by gm⟩))
          ys; xj c
          · exact k _ (by same) rfl (.inr ⟨by gm, by gm⟩)
          refine .jmp ?_; uc; ys; exact .jmp (k _ (by same) rfl (.inl ⟨by gm, by gm⟩))))
/-- **The search at `x`.** Behind it, the slots have an entry that fits there, or none. -/
theorem look_ok {p : P} (h : P.In l p) (E : Env W src H (ew l v) (size l v)) (s : St) (M : Mm W src H (ew l v) (size l v) s.m B z) (gv : Booked l v W) (ax : s.ax = W.slo) {x : Nat} (hx : s.get (P.pos p) = x)
    (h8 : x + 8 ≤ src.length) (hr : s.get (P.raw l p) < 65536) (f : Fine W src x s)
    (k : ∀ u, Same (P.more l p ++ looks) s u → u.m = s.m → Fine W src x u → Run (code l v a) W Q (code l v a p.to) u) : Run (code l v a) W Q (code l v a (.look p .start)) s := by
  have ⟨_, _, _, _⟩ := E.top; have len := E.len; have a2 := E.args.2.2.1
  have r1 : s.get ((Phrase.ren l p a).to .si) = W.slo := by cases l <;> cases p <;> first | exact h.elim | (cases h; done) | (cases a <;> exact ax)
  have r2 : s.get ((Phrase.ren l p a).to .bx) = x := by cases l <;> cases p <;> first | exact h.elim | (cases h; done) | (cases a <;> exact hx)
  have r3 : s.get ((Phrase.ren l p a).to (Encode.Phrase.raw (Phrase.sh l p) a)) < 65536 := by cases l <;> cases p <;> first | exact h.elim | (cases h; done) | (cases a <;> exact hr)
  have ln : Encode.Phrase.Len W (Phrase.sh l p) := by
    have : W.args 2 = W.shi - W.slo := by omega
    cases l <;> cases p <;> first | exact h.elim | (cases h; done) | exact this
  have st : code l v a (Phrase.to l p .start) = code l v a (.look p .start) := by cases l <;> rfl
  have e0 : code l v a (Phrase.to l p .none) = code l v a p.to := by cases l <;> cases p <;> first | exact h.elim | (cases h; done) | rfl
  have e1 : code l v a (Phrase.to l p .eq) = code l v a (Cost.to l p .start) := by cases l <;> cases p <;> first | exact h.elim | (cases h; done) | rfl
  rw [← st]
  refine Encode.Phrase.uses (Phrase.at h) s (gv.book _ M.given) r1 (by omega) (by rw [r2]; omega) r3 ln (fun u h1 h2 h3 => ?_) (fun u h1 h2 h3 g => ?_)
  · rw [e0]
    have t := look_same h h1 h3
    exact k u t.2.2.2 h2 (by unfold Fine at f ⊢; rw [show u.g 7 = s.g 7 from t.1, show u.g 8 = s.g 8 from t.2.1]; exact f)
  · rw [e1]
    have t := look_same h h1 h3
    have g := g.simd E M
    rw [r2] at g
    refine Encode.Cost.calls (Cost.at h) u fun y y1 y2 y3 y4 => ?_
    have t' := cost_same h y1 y4
    have n1 : y.get (P.num l p) = u.get ((Phrase.ren l p a).to (Encode.Phrase.num a)) := by
      have y5 := y4
      cases l <;> cases p <;> first | exact h.elim | (cases h; done) | (cases a <;> exact y3)
    have n2 : u.get (P.len l p) = u.get ((Phrase.ren l p a).to .r10) := by cases l <;> cases p <;> first | exact h.elim | (cases h; done) | (cases a <;> rfl)
    refine keep_ok h y n1 (t'.1.trans n2) g.num fun r z1 z2 z3 => k r ?_ (z2.trans (y2.trans h2)) ?_
    · exact (t.2.2.2.trans t'.2.2.2.2).trans z1
    · unfold Fine at f ⊢
      rcases z3 with ⟨z4, z5⟩ | ⟨z4, z5⟩
      · rw [z4, z5]; exact .inr g
      · rw [z4, z5, show y.g 7 = u.g 7 from t'.2.1, show y.g 8 = u.g 8 from t'.2.2.1, show u.g 7 = s.g 7 from t.1, show u.g 8 = s.g 8 from t.2.1]; exact f

/-! ### Where there is no match, for the two fastest levels -/
theorem seek_ok (ht : l.top = false) (hb : l.book = true) (E : Env W src H (ew l v) (size l v)) (s : St) (I : Walk l v W src H z0 z B s) {x : Nat} (f : Fine W src x s) (g17 : s.g 17 = x) (l1 : z.pos ≤ x)
    (hB : B ≤ x + 3) (r8 : x + 4 ≤ s.r8 ∧ s.r8 + 8 ≤ src.length) (k : Goes l v a W src H z0 x) : Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .looked_search) s := by
  have C := I.core; have M := C.mm; have gv := I.bk hb
  core E, C
  have a4 := E.args.2.2.2; have dx := C.dx
  have lose : ∀ t : St, Same (.ax :: .dx :: .r8 :: .f1 :: .g 17 :: held) s t → t.m = s.m → Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .lose_search) t := fun t t1 t2 => by
    have I' := I.on (u := t) (by simp only [Same, St.get, and_true] at t1 ⊢; simp only [t1, and_self]) (by rw [t2]; exact M)
    have M := I'.core.mm; have ax' := I'.core.ax
    simp only [Same, St.get, and_true] at t1
    cases l <;> first
    | (cases hb; done)
    | (cases ht; done)
    | (cv v <;> cases a <;>
      · dsimp only [ew, size] at E M
        uc; xw
        exact .jmp (k.search _ B z ⟨I'.on (by same) M, by gm, ⟨by gm, by gm, by gm, by gm⟩, by (try dsimp only); congr 1; omega⟩ (by gm)))
  cases l <;> first
  | (cases hb; done)
  | (cases ht; done)
  | (cv v <;> cases a <;>
    · uc; ys; xj c
      · exact lose _ (by same) rfl
      ys; xj c1
      · exact lose _ (by same) rfl
      have e := f.resolve_left c
      ys
      exact .jmp (book_ok rfl E _ (I.on (by same) M) (by gm) (by exact e) l1 (by omega) (by omega) k))
theorem none_ok (ht : l.top = false) (hb : l.book = true) (E : Env W src H (ew l v) (size l v)) (s : St) (I : Walk l v W src H z0 z B s) {x : Nat} (f : Fine W src x s) (g17 : s.g 17 = x) (l1 : z.pos ≤ x)
    (hB : B ≤ x + 1) (le : x + 9 ≤ src.length) (k : Goes l v a W src H z0 x) : Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .looked_none) s := by
  have C := I.core; have M := C.mm; have gv := I.bk hb
  core E, C
  have a4 := E.args.2.2.2; have dx := C.dx
  have lose : ∀ t : St, Same (.ax :: .dx :: .f1 :: .g 17 :: held) s t → t.m = s.m → Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .lose_none) t := fun t t1 t2 => by
    have I' := I.on (u := t) (by simp only [Same, St.get, and_true] at t1 ⊢; simp only [t1, and_self]) (by rw [t2]; exact M)
    have M := I'.core.mm; have ax' := I'.core.ax
    simp only [Same, St.get, and_true] at t1
    cases l <;> first
    | (cases hb; done)
    | (cases ht; done)
    | (cv v <;> cases a <;>
      · dsimp only [ew, size] at E M
        uc; xw
        exact .jmp (k.search _ B z ⟨I'.on (by same) M, by gm, ⟨by gm, by gm, by gm, by gm⟩, by (try dsimp only); congr 1; omega⟩ (by gm)))
  cases l <;> first
  | (cases hb; done)
  | (cases ht; done)
  | (cv v <;> cases a <;>
    · uc; ys; xj c
      · exact lose _ (by same) rfl
      ys; xj c1
      · exact lose _ (by same) rfl
      have e := f.resolve_left c
      ys
      exact .jmp (book_ok rfl E _ (I.on (by same) M) (by gm) (by exact e) l1 (by omega) (by omega) k))

/-! ### The same for the highest levels, which have two numbers for each position -/
set_option hygiene false in
macro "highs" t:tacticSeq : tactic => `(tactic| (rcases l with _ | _ | _ | _ | _ | _ | _ | _ | zz | zz <;> first
  | (cases hb; done)
  | (cases ht; done)
  | ((first | have zt := zz.fit.2.2.2 | skip); cv v <;> cases a <;> ($t))))
theorem seek_top (ht : l.top = true) (hb : l.book = true) (E : Env W src H (ew l v) (size l v)) (s : St) (I : Walk l v W src H z0 z B s) {x : Nat} (f : Fine W src x s) (g17 : s.g 17 = x) (l1 : z.pos ≤ x)
    (r12 : x + 1 ≤ s.r12 ∧ B ≤ x + 1 ∧ s.r12 + 8 ≤ src.length) (k : Goes l v a W src H z0 x) : Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .looked_search2) s := by
  have C := I.core; have M := C.mm; have gv := I.bk hb
  core E, C
  have a4 := E.args.2.2.2; have dx := C.dx; have e7 := E.tab
  have lose : ∀ t : St, Same (.ax :: .dx :: .r12 :: .f1 :: .g 17 :: held) s t → t.m = s.m → Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .lose_search) t := fun t t1 t2 => by
    have I' := I.on (u := t) (by simp only [Same, St.get, and_true] at t1 ⊢; simp only [t1, and_self]) (by rw [t2]; exact M)
    have M := I'.core.mm; have ax' := I'.core.ax
    simp only [Same, St.get, and_true] at t1
    highs
      dsimp only [ew, size] at E M e7
      uc; xw
      exact .jmp (k.search _ B z ⟨I'.on (by same) M, by dsimp only [Tabs, second]; exact ⟨by gm, by gm⟩, ⟨by gm, by gm, by gm, by gm⟩, by (try dsimp only); congr 1; omega⟩ (by gm))
  highs
    uc; ys; xj c
    · exact lose _ (by same) rfl
    ys; xj c1
    · exact lose _ (by same) rfl
    have e := f.resolve_left c
    ys
    exact .jmp (book_ok rfl E _ (I.on (by same) M) (by gm) (by exact e) l1 (by omega) (by omega) k)
/-- Behind the first of the two. -/
theorem look2_ok (ht : l.top = true) (hb : l.book = true) (E : Env W src H (ew l v) (size l v)) (s : St) (I : Walk l v W src H z0 z B s) {x : Nat} (f : Fine W src x s) (g17 : s.g 17 = x) (bx : s.bx = x) (g14 : s.g 14 < W64) (l1 : z.pos ≤ x)
    (r12 : x + 1 ≤ s.r12 ∧ B ≤ x + 1 ∧ s.r12 + 8 ≤ src.length) (k : Goes l v a W src H z0 x) : Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .looked_search) s := by
  have C := I.core; have M := C.mm; have gv := I.bk hb
  core E, C
  have len := E.len
  have last : ∀ t : St, Same (.r12 :: .g 7 :: .g 8 :: .g 17 :: .ax :: .dx :: .f1 :: held) s t → t.m = s.m → Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .looked_search2) t := fun t t1 t2 => by
    have I' := I.on (u := t) (by simp only [Same, St.get, and_true] at t1 ⊢; simp only [t1, and_self]) (by rw [t2]; exact M)
    simp only [Same, St.get, and_true] at t1
    exact seek_top ht hb E t I' (by unfold Fine at f ⊢; rw [show t.g 7 = s.g 7 by omega, show t.g 8 = s.g 8 by omega]; exact f) (by omega) l1 (by omega) k
  have seen : ∀ t : St, Same (.bx :: .r12 :: .g 7 :: .g 8 :: .g 17 :: .ax :: .dx :: .f1 :: held) s t → t.m = s.m → t.cx < 65536 → Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a (.look .search2 .start)) t := fun t t1 t2 t3 => by
    simp only [Same, St.get, and_true] at t1
    refine look_ok (p := .search2) (x := x) (by cases l <;> first | (cases hb; done) | (cases ht; done) | trivial) E t (z := z) (B := B) (by rw [t2]; exact M) gv (by omega) (by dsimp only [P.pos, St.get]; omega) (by omega)
      (by cases l <;> first | (cases hb; done) | (cases ht; done) | exact t3) (by unfold Fine at f ⊢; rw [show t.g 7 = s.g 7 by omega, show t.g 8 = s.g 8 by omega]; exact f) fun u u1 u2 u3 => ?_
    simp only [Same, St.get, P.more, looks, List.cons_append, List.nil_append, and_true] at u1
    have I' := I.on (u := u) (by simp only [Same, St.get, and_true]; simp only [u1, t1, and_self]) (by rw [u2, t2]; exact M)
    exact seek_top ht hb E u I' u3 (by omega) l1 (by omega) k
  highs
    dsimp only [ew, size] at E M
    uc; xw; xj c
    · exact last _ (by same) rfl
    ys
    exact .jmp (seen _ (by same) rfl (by gm))
end Minlz.SimdEnc
