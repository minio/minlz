import Minlz.Simd.Encode.Best.Cut
/-! The highest of the levels: what becomes of a match for a new offset when its end is known. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Match)
open Minlz.Encode (at')
set_option maxHeartbeats 100000000
variable {l : L} {v : V} {a : Arch} {W : World} {src : Bytes} {H : Nat → Byte} {B d : Nat} {z z0 : Streams}

/-- A match may be of 5 bytes at least: a shorter one that is far away is dropped, and the search goes on. -/
theorem five_ok (ht : l.top = true) (E : Env W src H (ew l v) (size l v)) (t : St) (G : Got l v W src H z0 z B d false t) (h : B < t.bx ∧ 2 < t.bx ∧ d + 1 < t.bx)
    (r12 : z.pos ≤ t.r12 ∧ B ≤ t.r12 + 1 ∧ d ≤ t.r12 ∧ t.r12 ≤ src.length) (k : Goes l v a W src H z0 d) :
    Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .five) t := by
  have near' : ∀ x : St, Same (.ax :: .bx :: .dx :: .cx :: .r8 :: .r9 :: .r10 :: .f1 :: held) t x → x.m = t.m → Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .near) x := fun x x1 x2 =>
    near_ok ht E x (G.on x x1 x2) (by simp only [Same, St.get, and_true] at x1; omega) k
  have I4 := G.walk; have C := I4.core; have M := C.mm
  have dx := C.dx
  core E, C
  have a4 := E.args.2.2.2; have e7 := E.tab
  tops
    dsimp only [ew, size, second] at E M e7 <;>
    · uc; xs; xi c
      · exact near' _ (by same) rfl
      xs; xi c1
      · exact near' _ (by same) rfl
      xs; xi c2
      · exact done_ok E _ (C.on (by same) M) I4.keep
      have c2 : t.r12 + 9 < src.length := by omega
      xq
      refine .jmp (k.search _ _ z ⟨I4.on (by same) M, ⟨by exact a4, by exact congrArg (· + _) a4⟩, ⟨by om, by om, by om, by om⟩, by (try dsimp only); congr 1; omega⟩ (by om))
/-- The whole match is known. -/
theorem ended_match_ok (ht : l.top = true) (E : Env W src H (ew l v) (size l v)) (t : St) (G : Got l v W src H z0 z B d false t) (h : B < t.bx ∧ 2 < t.bx ∧ d + 1 < t.bx)
    (r12 : z.pos ≤ t.r12 ∧ B ≤ t.r12 + 1 ∧ d ≤ t.r12 ∧ t.r12 ≤ src.length) (k : Goes l v a W src H z0 d) :
    Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a (if l.book then .closed_copy else .ext_end_copy)) t := by
  have five : ∀ x : St, Same (.ax :: .bx :: .dx :: .cx :: .r8 :: .r9 :: .r10 :: .r12 :: .f1 :: held) t x → x.m = t.m → Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .five) x := fun x x1 x2 =>
    five_ok ht E x (G.on x (by simp only [Same, St.get, and_true] at x1 ⊢; simp only [x1, and_self]) x2) (by simp only [Same, St.get, and_true] at x1; omega) (by simp only [Same, St.get, and_true] at x1; omega) k
  have near : ∀ x : St, Same (.ax :: .bx :: .dx :: .cx :: .r8 :: .r9 :: .r10 :: .f1 :: held) t x → x.m = t.m → Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .near) x := fun x x1 x2 =>
    near_ok ht E x (G.on x x1 x2) (by simp only [Same, St.get, and_true] at x1; omega) k
  tops
  · uc; xs; xi c
    · uc; xs; xi c1
      · exact five _ (by same) rfl
      · xs; exact .jmp (five _ (by same) rfl)
    · exact .jmp (near _ (by same) rfl)
end Minlz.SimdEnc
