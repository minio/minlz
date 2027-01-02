import Minlz.Simd.Encode.Ended
import Minlz.Simd.Encode.Sites.Match
import Minlz.Simd.Encode.SeekTop
import Minlz.Simd.Encode.Repeats
import Minlz.Simd.Encode.Best.Five
/-! The highest of the levels: matches, and the steps of the search. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Match)
open Minlz.Encode (at')
set_option maxHeartbeats 100000000
variable {l : L} {v : V} {a : Arch} {W : World} {src : Bytes} {H : Nat → Byte} {B d : Nat} {z z0 : Streams}

theorem better_match (ht : l.top = true) (E : Env W src H (ew l v) (size l v)) (s : St) (I : Walk l v W src H z0 z B s) (tabs : s.r9 = W.tlo ∧ s.r10 = W.tlo + second l v) (l1 : z.pos ≤ s.bx) (le : s.bx + 8 ≤ src.length)
    (lt : s.r11 < s.bx) (r : Rp src (s.bx - s.r11) s.bx (s.bx + 4)) (hB : B ≤ s.bx + 2) (hd : d < s.bx + 1) (r12 : s.bx ≤ s.r12 ∧ B ≤ s.r12 + 1 ∧ d ≤ s.r12 ∧ s.r12 ≤ src.length) (hat : Hat2 l src s.bx s) (k : Goes l v a W src H z0 d) :
    Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .match) s := by
  have C := I.core; have M := C.mm; have S := M.srcd E
  core E, C
  obtain ⟨r9, r10⟩ := tabs
  have hc : ∀ t : St, cand l t = t.r11 := fun t => by cases l <;> first | (cases ht; done) | rfl
  have hg : gap l = 1 := by cases l <;> first | (cases ht; done) | rfl
  have go : ∀ t : St, Same main s t → t.m = s.m → t.bx = s.bx → t.r9 = s.r9 → t.r10 = s.r10 → t.r11 = s.r11 → t.r12 = s.r12 → (a = .amd64 → t.cx = t.f1) →
      Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a (.mBack .copy .start)) t := fun t t1 t2 t3 t4 t5 t6 t7 t8 => by
    simp only [Same, St.get, and_true] at t1
    refine mback_site (o := s.bx - s.r11) (y := s.bx + 4) (by cases l <;> first | (cases ht; done) | trivial) t (by rw [t2]; exact S) (by omega) (by omega) (by omega) t8 (by rw [hc]; omega) (by rw [t3]; exact r) fun u p1 p2 p3 p4 p5 p6 p7 => ?_
    have I' : Walk l v W src H z0 z B u := I.on (by simp only [Same, St.get, and_true] at p1 ⊢; omega) (by rw [p2, t2]; exact M)
    have p3 := p3 ht
    have ax' := I'.core.ax
    simp only [Same, St.get, and_true] at p1
    rw [hc] at p6
    have ext : ∀ x : St, Same main u x → x.m = u.m → x.r9 = u.r9 → x.r10 = u.r10 → x.r12 = u.r12 → x.cx = u.bx → x.r8 = s.bx - s.r11 → x.bx = u.bx + 4 → x.r11 = u.r11 + 4 →
        Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a (.ext .copy .start)) x := fun x x1 x2 x3 x4 x5 x6 x7 x8 x9 => by
      have I2 : Walk l v W src H z0 z B x := I'.on x1.sub (by rw [x2]; exact I'.core.mm)
      refine ext_site (c := .copy) (o := s.bx - s.r11) (by cases l <;> first | (cases ht; done) | trivial) x (I2.core.mm.srcd E) I2.core.ax I2.core.dx (by omega) (by rw [hc]; omega) fun y q1 q2 q3 q4 q5 q6 q7 => ?_
      have q3 := q3 ht
      have q8 := q3.2.2 rfl
      have I3 : Walk l v W src H z0 z B y := I2.on (show Same (.cx :: .r8 :: main) x y from q1).sub (by rw [q2]; exact I2.core.mm)
      simp only [Same, St.get, and_true] at q1
      have j : Rp src (s.bx - s.r11) u.bx y.bx := (p7.cut (Nat.le_refl _) (by omega)).join (x8 ▸ q6)
      have far : s.bx + 4 ≤ y.bx := q7.le (p7.cut (Nat.le_refl _) (by omega)) (by omega) (by rw [hg]; omega)
      have G : Got l v W src H z0 z B d false y := ⟨I3, ⟨by omega, by omega⟩, by omega, by
        simp only [Bool.false_eq_true, ite_false]
        rw [show y.cx = u.bx by omega, show y.r8 = s.bx - s.r11 by omega]; exact j.mt rfl (by omega) (by omega) (by omega) q5, fun h => (by cases h), by omega⟩
      have last : ∀ t : St, Same (.bx :: .cx :: .r8 :: .ax :: .dx :: .f1 :: held) y t → t.m = y.m → t.r12 = y.r12 → t.r9 = W.tlo ∧ t.r10 = W.tlo + second l v →
          Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a (if l.book then .closed_copy else .ext_end_copy)) t := fun t t1 t2 t3 t4 => by
        have ⟨t5, t6⟩ : t.r9 = y.r9 ∧ t.r10 = y.r10 := ⟨by omega, by omega⟩
        clear t4
        have G' := G.on t (by simp only [Same, St.get, and_true] at t1 ⊢; simp only [t1, t5, t6, and_self]) t2
        simp only [Same, St.get, and_true] at t1
        exact ended_match_ok ht E t G' (by omega) (by omega) k
      cases hb : l.book
      · have g := last y (by simp only [Same, and_self]) rfl rfl ⟨by omega, by omega⟩
        cases l <;> first | (cases ht; done) | (cases hb; done) | exact g
      · have hat := hat hb
        simp only [Same, St.get, and_true] at x1
        refine ended_ok (c := .copy) (x := u.bx) hb (by cases l <;> trivial) (fun e => nomatch e) E y I3 ?_ (by omega) ⟨by omega, q5⟩ (by omega) (by omega) (fun e => by
          have : y.g 13 = u.bx := by rcases e with e | e; (cases e); exact e
          omega) (fun _ e => by omega) k fun x x1 x2 x3 x4 => ?_
        · have : y.r9 = W.tlo ∧ y.r10 = W.tlo + second l v := ⟨by omega, by omega⟩
          cases l <;> first | (cases ht; done) | (cases hb; done) | exact this
        · have g := last x x1 x2 (x3 ht) (by cases l <;> first | (cases ht; done) | (cases hb; done) | exact x4)
          cases l <;> first | (cases ht; done) | (cases hb; done) | exact g
    tops
    · uc; xs
      exact .jmp (ext _ (by same) rfl rfl rfl rfl rfl (by om) rfl rfl)
  tops
  · uc; xs
    exact .jmp (go _ (by same) rfl rfl rfl rfl rfl rfl (by first | (intro e; cases e; done) | (intro _; rfl)))
set_option hygiene false in
/-- `xq`, with the choice of how far to skip, of which only the limit matters. -/
macro "xh" : tactic => `(tactic| repeat first
  | (refine Run.sel rfl ?_; intro v hv; dsimp only [St.set, St.get]
     simp only [Bool.not_eq_true', Bool.not_eq_false', Bool.or_eq_true, Bool.or_eq_false_iff, decide_eq_true_eq, decide_eq_false_iff_not, Sz.opd, St.get] at hv
     simp (disch := omega) only [slt_nw] at hv; replace hv : v ≤ 99 := by omega)
  | xq1)
/-- The search does its work, for one of these levels, one entry size and architecture. -/
def BetterOk (l : L) (v : V) (a : Arch) : Prop :=
  ∀ {W : World} {src : Bytes} {H : Nat → Byte} {B : Nat} {z z0 : Streams}, Env W src H (ew l v) (size l v) → ∀ s : St, Srch l v W src H z0 z B s → Goes l v a W src H z0 s.bx →
    Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .search) s

/-- The same offset as before fits one byte further on. -/
theorem better_rep (ht : l.top = true) (E : Env W src H (ew l v) (size l v)) {q : Nat} (t : St) (I : Walk l v W src H z0 z B t) (tabs : t.r9 = W.tlo ∧ t.r10 = W.tlo + second l v) (bx : t.bx = q) (l1 : z.pos ≤ q ∧ 1 ≤ q)
    (hB : B ≤ q + 1) (le : q + 9 ≤ src.length) (r : Rp src z.rep (q + 1) (q + 5)) (k : Goes l v a W src H z0 q) :
    Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .repeat) t := by
  subst bx
  refine repeat_ok E t I (by omega) r fun u p1 p2 p3 p4 p5 p6 p7 m => ?_
  have p3 := p3 ht
  simp only [Same, St.get, and_true] at p1
  have I' : Walk l v W src H z0 z B u := I.on (by simp only [Same, St.get, and_true]; omega) (by rw [p2]; exact I.core.mm)
  have G : Got l v W src H z0 z B t.bx true u := ⟨I', ⟨by omega, by omega⟩, p5, by simp only [ite_true]; exact m, fun _ => p7, by omega⟩
  have mle := m.le; have small := E.small
  tops
  · uc; xs; xi c
    · uc; xs
      exact .jmp (cut_rep_ok ht E _ (G.cut (by omega) c _ (by om) rfl (by same)) k)
    · exact .jmp (cut_rep_ok ht E _ ⟨I'.on (by same) I'.core.mm, G.tabs, G.l1, G.m, G.r8, G.b⟩ k)

set_option hygiene false in
/-- A candidate that a compare `h` says is right. With a phrase book, a block of its own keeps for which position the slots have what may be an entry. -/
macro "tophit" h:ident : tactic => `(tactic| first
  | exact better_match rfl E _ (I.on (by same) M) ⟨by exact r9, by exact r10⟩ (by om) (by om) (by om) (by dsimp only; found cx, $h) (by om) (by om) (by dsimp only; omega) (fun e => nomatch e) k
  | (uc; ys
     exact .jmp (better_match rfl E _ (I.on (by same) M) ⟨by exact r9, by exact r10⟩ (by gm) (by gm) (by gm) (by dsimp only; found cx, $h) (by gm) (by gm) (by gm) (by first | (intro e; cases e; done) | (intro _; dsimp only; (try gs); (try simp only [true_and]); omega)) k)))
set_option hygiene false in
/-- The search up to where the levels differ: a match of 8 bytes, a repeat, and one of 4. -/
macro "better_from" : tactic => `(tactic|
  (intro W src H B z z0 E s I k
   obtain ⟨I, ⟨r9, r10⟩, ⟨l1, l2, l3, l4⟩, cx⟩ := I
   first | have gv := I.bk rfl | skip
   have C := I.core; have M := C.mm.up l3; have R := C.room
   have dx := C.dx
   core E, C
   have e7 := E.tab
   have hx := le_lt (at' src) s.bx 8
   rw [← cx] at hx; simp only [Nat.reducePow] at hx
   dsimp only [ew, size, second] at E M e7 r10
   uc; xh; xi c1
   · exact done_ok E _ (C.on (by same) M) I.keep
   have h9 : s.bx + 9 ≤ src.length := by omega
   xh; xj c2
   · tophit c2
   clear c2
   xh; xj c3
   · exact better_rep rfl E _ (I.on (by same) M) ⟨by exact r9, by exact r10⟩ rfl ⟨l1, by omega⟩ (by om) h9 (by found cx, c3) k
   clear c3
   xh; xj c4
   · tophit c4
   clear c4))
set_option hygiene false in
/-- A match of the second table, unless the first has one at the next position. -/
macro "better_short" : tactic => `(tactic|
  (xh; xj c5
   · uc; xh; xj c6
     · uc; xh
       refine .jmp ?_
       tophit c5
     clear c5
     xh
     refine .jmp ?_
     exact better_match rfl E _ (I.on (by same) M) ⟨by exact r9, by exact r10⟩ (by gm) (by gm) (by gm) (by dsimp only; found cx, c6) (by gm) (by gm) (by gm) (by first | (intro e; cases e; done) | (intro _; dsimp only; (try gs); (try simp only [true_and]); omega)) k
   clear c5))
set_option hygiene false in
/-- It goes on at a later position. -/
macro "better_on" : tactic => `(tactic|
  (xh
   exact .jmp (k.search _ _ z ⟨I.on (by same) M, ⟨by exact r9, by exact r10⟩, ⟨by om, by om, by om, by om⟩, by (try dsimp only); congr 1; omega⟩ (by om))))
set_option hygiene false in
/-- With a phrase book, it looks for an entry at `bx` first, with two numbers. -/
macro "better_book" : tactic => `(tactic|
  (xh; (try gs); xw; xj c9
   · exact look2_ok rfl rfl E _ (I.on (by same) M) (.inl (by gm)) (by gm) (by gm) (by gm) l1 (by gm) k
   ys
   refine .jmp (look_ok (p := .search) (x := s.bx) rfl E _ (by exact M) gv (by gm) (by gm) (by omega) (by simp only [P.raw, L.top, Bool.false_eq_true, reduceIte, St.get] <;> gm) (.inl (by gm)) fun u u1 u2 u3 => ?_)
   simp only [Same, St.get, looks, P.more, List.cons_append, List.nil_append, Fin.isValue, Fin.reduceEq, reduceIte, Bool.false_eq_true, and_true] at u1
   refine look2_ok rfl rfl E u (I.on ?_ (by rw [u2]; exact M)) u3 (by omega) (by omega) (by omega) l1 (by omega) k
   simp only [Same, St.get, and_true]; omega))
set_option hygiene false in
/-- With a dictionary, it looks into its two tables too: into the first behind the matches of 4 bytes, and into the second last. -/
macro "better_dict" : tactic => `(tactic|
  (better_from
   obtain ⟨K, T⟩ := I.books
   have s0 := I.s0
   dsimp only [L.books, L.shift] at T
   xh; xj c7
   · tophit c7
   clear c7
   better_short
   xh; xj c8
   · tophit c8
   clear c8))
/-- One case of the search. The cases are in files of their own, as each one takes minutes and a gigabyte. -/
macro "better_case" : tactic => `(tactic| (better_from; better_short; better_on))
/-- One with a dictionary, one with a phrase book, and one with both. -/
macro "dbetter_case" : tactic => `(tactic| (better_dict; better_on))
macro "pbetter_case" : tactic => `(tactic| (better_from; better_short; better_book))
macro "pdbetter_case" : tactic => `(tactic| (better_dict; better_book))
end Minlz.SimdEnc
