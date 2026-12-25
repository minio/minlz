import Minlz.Simd.Encode.Hit
/-! The search right behind a match, for the two fastest levels. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Match)
open Minlz.Encode (at')
set_option maxHeartbeats 100000000
variable {l : L} {v : V} {a : Arch} {W : World} {src : Bytes} {H : Nat → Byte} {B d : Nat} {z z0 : Streams}

/-- Right behind a match, at `bx`: it looks for one that begins there. -/
theorem post_ok (h : Here l .post) (E : Env W src H (ew l v) (size l v)) (s : St) (I : Behind l v W src H z0 z B s) (k : Goes l v a W src H z0 s.bx) :
    Run (code l v a) W (Post W src H (ew l v) (size l v) z0) (code l v a .post) s := by
  obtain ⟨I, tabs, ⟨l1, l2, l3⟩⟩ := I
  have C := I.core; have M := C.mm.up l3; have R := C.room
  have dx := C.dx
  core E, C
  have e7 := E.tab
  have go : ∀ (t : St) (B' o : Nat), Walk l v W src H z0 z B' t → t.si = W.tlo → B' ≤ s.bx + 1 → t.cx = s.bx → t.bx = s.bx + l.min → s.bx + 8 ≤ src.length → t.r8 = o → 0 < o → o ≤ s.bx → cand l t + o = t.bx →
      Rp src o s.bx (s.bx + l.min) → Run (code l v a) W (Post W src H (ew l v) (size l v) z0) (code l v a (.ext .post .start)) t := fun t B' o I' t1 t2 t3 t4 t5 t6 t7 t8 t9 r => by
    have lm : 4 ≤ l.min ∧ l.min ≤ 8 := by cases l <;> first | exact (show 4 ≤ 4 ∧ 4 ≤ 8 by decide) | exact (show 4 ≤ 8 ∧ 8 ≤ 8 by decide)
    have C' := I'.core
    refine ext_site (c := .post) h t (C'.mm.srcd E) C'.ax C'.dx (by omega) t9 fun u p1 p2 p3 p4 p5 p6 _ => ?_
    have I'' := I'.on (u := u) (by simp only [Same, St.get, and_true] at p1 ⊢; simp only [p1, and_self]) (by rw [p2]; exact C'.mm)
    simp only [Same, St.get, and_true] at p1
    have j := r.join (t4 ▸ p6)
    have go := post_copy_ok E u I'' (fun _ => by omega) (by omega) (by omega) (by omega) k h (by omega) (by
      rw [show u.cx = s.bx by omega, show u.r8 = o by omega]; exact j.mt rfl (by omega) (by omega) (by omega) p5)
    cases l <;> first | exact h.elim | (cases v <;> cases a <;> exact .jmp go)
  cases l
  case better => exact h.elim
  case dbetter => exact h.elim
  case dmid zz =>
    obtain ⟨K, T⟩ := I.books
    have zf := zz.fit; have s0 := I.s0
    dsimp only [L.books] at T
    dsimp only [L.min] at go
    have hit : ∀ (t : St) (B' : Nat), Walk (.dmid zz) v W src H z0 z B' t → t.si = W.tlo → B' ≤ s.bx + 1 → t.bx = s.bx → t.r9 < s.bx → s.bx + 8 ≤ src.length → Rp src (s.bx - t.r9) s.bx (s.bx + 4) →
        Run (code (.dmid zz) v a) W (Post W src H (ew (.dmid zz) v) (size (.dmid zz) v) z0) (code (.dmid zz) v a .post_found) t := fun t B' I' t1 t2 t3 t4 t5 r => by
      cv v <;> cases a <;>
      · uc; xs
        exact .jmp (go _ B' _ (I'.on (by same) I'.core.mm) (by om) (by om) (by om) (by om) (by om) rfl (by om) (by om) (by dsimp only [cand] <;> omega) (by dsimp only; rw [t3]; exact r))
    cv v <;> cases a <;> dsimp only [ew, size] at E M e7 <;>
    · uc; xs; xi c1
      · exact done_ok E _ (C.on (by same) M) I.keep
      have h8 : s.bx + 8 < src.length := by omega
      xq; xj c2
      · exact hit _ _ (I.on (by same) M) (by om) (by om) (by om) (by om) (by om) (by dsimp only; found cx, c2)
      clear c2
      xq; xj c3
      · uc; xq
        exact .jmp (k.search _ _ z ⟨I.on (by same) M, by om, ⟨by om, by om, by om, by om⟩, by (try dsimp only); congr 1; omega⟩ (by om))
      try simp only [Decidable.not_not] at c3
      exact .jmp (hit _ _ (I.on (by same) M) (by om) (by om) (by om) (by om) (by om) (by dsimp only; found cx, c3))
  all_goals
    dsimp only [L.min] at go
    cases v <;> cases a <;> dsimp only [ew, size] at E M e7
  all_goals
    uc; xs; xi c1
    · exact done_ok E _ (C.on (by same) M) I.keep
    have h8 : s.bx + 8 < src.length := by omega
    xq; xj c2
    · uc; xq
      exact .jmp (k.search _ _ z ⟨I.on (by same) M, by om, ⟨by om, by om, by om, by om⟩, by (try dsimp only); congr 1; omega⟩ (by om))
    try simp only [Decidable.not_not] at c2
    xq
    refine .jmp (go _ _ _ (I.on (by same) M) (by om) (by om) (by om) (by om) (by om) rfl (by om) (by om) (by dsimp only [cand] <;> omega) (by dsimp only; found cx, c2))
end Minlz.SimdEnc
