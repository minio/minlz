import Minlz.Simd.Encode.Hit
import Minlz.Simd.Encode.Seek
import Minlz.Simd.Encode.Repeats
/-! The search for a match, for the two fastest levels. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Match)
open Minlz.Encode (at')
set_option maxHeartbeats 100000000
variable {l : L} {v : V} {a : Arch} {W : World} {src : Bytes} {H : Nat → Byte} {B d : Nat} {z z0 : Streams}

/-- The search does its work, for one level, entry size and architecture. -/
def SearchOk (l : L) (v : V) (a : Arch) : Prop :=
  ∀ {W : World} {src : Bytes} {H : Nat → Byte} {B : Nat} {z z0 : Streams}, Env W src H (ew l v) (size l v) → ∀ s : St, Srch l v W src H z0 z B s → Goes l v a W src H z0 s.bx →
    Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .search) s

/-- The same offset as before fits one byte further on. -/
theorem search_rep (hl : l.top = false) (E : Env W src H (ew l v) (size l v)) {q : Nat} (t : St) (I : Walk l v W src H z0 z B t) (si : t.si = W.tlo) (bx : t.bx = q) (l1 : z.pos ≤ q ∧ 1 ≤ q) (hB : B ≤ q + 2) (le : q + 12 ≤ src.length)
    (r : Rp src z.rep (q + 1) (q + 5)) (k : Goes l v a W src H z0 q) : Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .repeat) t := by
  subst bx
  refine repeat_ok E t I (by omega) r fun u p1 p2 p3 p4 p5 p6 p7 m => ?_
  simp only [Same, St.get, and_true] at p1
  have I' : Walk l v W src H z0 z B u := I.on (by simp only [Same, St.get, and_true]; omega) (by rw [p2]; exact I.core.mm)
  have go := rep_copy_ok E u I' (fun _ => by omega) (by omega) (by omega) (by omega) k p5 m p7
  cases l <;> first | (cases hl; done) | (cases v <;> cases a <;> exact .jmp go)

set_option hygiene false in
/-- A candidate that a compare `h` says is right. With a phrase book, a block of its own keeps what may be an entry for the same position. -/
macro "hits" h:ident : tactic => `(tactic| first
  | exact hit_ok rfl E _ (I.on (by same) M) (by om) (by om) (by om) (by om) (by dsimp only [L.min]; found cx, $h) (by om) (by om) (fun e => nomatch e) k
  | (uc; xw
     exact .jmp (hit_ok rfl E _ (I.on (by same) M) (by gm) (by gm) (by gm) (by gm) (by dsimp only [L.min]; found cx, $h) (by gm) (by gm) (by first | (intro e; cases e; done) | (intro _; dsimp only; (try gs); (try simp only [true_and]); omega)) k)))
set_option hygiene false in
/-- The search up to where the levels differ: at `bx`, one further on, and two. -/
macro "search_from" : tactic => `(tactic|
  (intro W src H B z z0 E s I k
   obtain ⟨I, tabs, ⟨l1, l2, l3, l4⟩, cx⟩ := I
   first | have gv := I.bk rfl | skip
   have C := I.core; have M := C.mm.up l3; have R := C.room
   have dx := C.dx
   core E, C
   have e7 := E.tab
   have hx := le_lt (at' src) s.bx 8
   rw [← cx] at hx; simp only [Nat.reducePow] at hx
   dsimp only [Tabs] at tabs
   dsimp only [ew, size] at E M e7
   uc; xq; xi c1
   · exact done_ok E _ (C.on (by same) M) I.keep
   have h12 : s.bx + 12 ≤ src.length := by omega
   xq; xj c2
   · exact search_rep rfl E _ (I.on (by same) M) (by exact tabs) rfl ⟨l1, by omega⟩ (by om) h12 (by found cx, c2) k
   clear c2
   xq; xj c3
   · hits c3
   clear c3
   xq; xj c4
   · hits c4
   clear c4
   xq; xj c5
   · hits c5
   clear c5))
set_option hygiene false in
/-- With a dictionary, it looks into its table at `bx`, and one further on. -/
macro "search_dict" : tactic => `(tactic|
  (obtain ⟨K, T⟩ := I.books
   have zf := zz.fit; have s0 := I.s0
   dsimp only [L.books, L.shift] at T
   xq; xj c6
   · hits c6
   clear c6
   xq; xj c7
   · hits c7
   clear c7))
set_option hygiene false in
/-- It goes on at a later position. -/
macro "search_on" : tactic => `(tactic|
  (xq
   exact .jmp (k.search _ _ z ⟨I.on (by same) M, by om, ⟨by om, by om, by om, by om⟩, by (try dsimp only); congr 1; omega⟩ (by om))))
set_option hygiene false in
/-- With a phrase book, it looks for an entry at `bx` first. -/
macro "search_book" : tactic => `(tactic|
  (xw; xj c8
   · exact seek_ok rfl rfl E _ (I.on (by same) M) (.inl (by gm)) (by gm) l1 (by omega) (by gm) k
   ys
   refine .jmp (look_ok (p := .search) (x := s.bx) rfl E _ (by exact M) gv (by gm) (by gm) (by omega) (by simp only [P.raw, L.top, Bool.false_eq_true, reduceIte, St.get] <;> gm) (.inl (by gm)) fun u u1 u2 u3 => ?_)
   simp only [Same, St.get, looks, P.more, List.cons_append, List.nil_append, Fin.isValue, Fin.reduceEq, reduceIte, Bool.false_eq_true, and_true] at u1
   refine seek_ok rfl rfl E u (I.on ?_ (by rw [u2]; exact M)) u3 (by omega) l1 (by omega) (by omega) k
   simp only [Same, St.get, and_true]; omega))
set_option hygiene false in
/-- One case of the search. The cases are in files of their own, as each one takes a minute and a gigabyte. -/
macro "search_case" : tactic => `(tactic| (search_from; search_on))
/-- One with a dictionary, one with a phrase book, and one with both. -/
macro "dsearch_case" : tactic => `(tactic| (search_from; search_dict; search_on))
macro "psearch_case" : tactic => `(tactic| (search_from; search_book))
macro "pdsearch_case" : tactic => `(tactic| (search_from; search_dict; search_book))
end Minlz.SimdEnc
