import Minlz.Simd.Encode.Best.Index
/-! The highest of the levels: from a match to its operation. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Match)
open Minlz.Encode (at')
set_option maxHeartbeats 100000000
variable {l : L} {v : V} {a : Arch} {W : World} {src : Bytes} {H : Nat → Byte} {B d : Nat} {z z0 : Streams}

/-- From a match to its operation, if it is not of 33 bytes. -/
theorem cut_copy_ok (ht : l.top = true) (E : Env W src H (ew l v) (size l v)) (s : St) (G : Got l v W src H z0 z B d false s) (k : Goes l v a W src H z0 d) :
    Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .cut_back_copy) s := by
  obtain ⟨I, ⟨r9, r10⟩, l1, m, _, b⟩ := G
  have C := I.core; have M := C.mm.up b.1; have R := C.room
  have dx := C.dx
  core E, C
  have e7 := E.tab
  have mle := m.le
  simp only [Bool.false_eq_true, ite_false] at m
  have mt := m
  have go : ∀ t : St, Same (.ax :: .bx :: .cx :: .dx :: .r8 :: .f1 :: held) s t → t.m = s.m → Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a (.fits .copy .start)) t := fun t t1 t2 => by
    have I' : Walk l v W src H z0 z B t := I.on (by simp only [Same, St.get, and_true] at t1 ⊢; simp only [t1, and_self]) (by rw [t2]; exact C.mm)
    simp only [Same, St.get, and_true] at t1
    exact copy_ok E t I' (fun h => nomatch ht.symm.trans h) (by omega) (by omega) (by omega) k (by omega) (by rw [t1.2.1, t1.2.2.1, t1.2.2.2.2.1]; exact m)
  tops
    dsimp only [ew, size, second] at E M e7 r10 <;>
    · uc; xs; xi c
      · uc; exact .jmp (go _ (by same) rfl)
      have c : s.bx + 8 < src.length := by omega
      xq
      exact .jmp (index_copy ht E _ (I.on (by same) M) (by exact r9) (by exact l1) (by exact mt) (by dsimp only; omega) (by dsimp only [low', high']; omega) k)
theorem cut_rep_ok (ht : l.top = true) (E : Env W src H (ew l v) (size l v)) (s : St) (G : Got l v W src H z0 z B d true s) (k : Goes l v a W src H z0 d) :
    Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .cut_back_rep) s := by
  obtain ⟨I, ⟨r9, r10⟩, l1, m, r8, b⟩ := G
  have C := I.core; have M := C.mm
  have dx := C.dx
  core E, C
  have mle := m.le
  simp only [ite_true] at m
  have r8 := r8 rfl
  have go : ∀ t : St, Same (.ax :: .bx :: .cx :: .dx :: l.rep :: .f1 :: held) s t → t.m = s.m → Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a (.fits .rep .start)) t := fun t t1 t2 => by
    have I' : Walk l v W src H z0 z B t := I.on (by simp only [Same, St.get, and_true] at t1 ⊢; simp only [t1, and_self]) (by rw [t2]; exact C.mm)
    have t8 : t.get l.rep = s.get l.rep := t1.2.2.2.2.1
    simp only [Same, St.get, and_true] at t1
    exact rep_copy_ok E t I' (fun h => nomatch ht.symm.trans h) (by omega) (by omega) (by omega) k (by omega) (by rw [t1.2.1, t1.2.2.1]; exact m) (t8.trans r8)
  tops
    dsimp only [second] at r10 <;>
    · uc; xs; xi c
      · uc; exact .jmp (go _ (by same) rfl)
      have c : s.bx + 8 < src.length := by omega
      xs
      exact .jmp (index_rep ht E _ (I.on (by same) M) ⟨by exact r9, by exact r10⟩ (by exact l1) (by exact m) (by exact r8) (by dsimp only; omega) (by dsimp only [cand']; omega) k)
/-- The same match without its last byte, where that makes it one operation of 32 bytes. -/
theorem Got.cut {rep : Bool} {s : St} (G : Got l v W src H z0 z B d rep s) (h : B < s.bx ∧ 2 < s.bx ∧ d + 1 < s.bx) (c : s.bx = s.cx + 33) (t : St) (hb : t.bx = s.bx - 1) (hm : t.m = s.m)
    (hs : Same (.ax :: .dx :: .cx :: l.rep :: .r8 :: .r9 :: .r10 :: .f1 :: held) s t) : Got l v W src H z0 z B d rep t := by
  have I := G.walk.on (u := t) (by simp only [Same, St.get, and_true] at hs ⊢; simp only [hs, and_self]) (by rw [hm]; exact G.walk.core.mm)
  obtain ⟨_, ⟨r9, r10⟩, l1, m, r8, b⟩ := G
  have t8 : t.get l.rep = s.get l.rep := hs.2.2.2.1
  simp only [Same, St.get, and_true] at hs
  refine ⟨I, ⟨by omega, by omega⟩, by omega, ?_, fun h => t8.trans (r8 h), by omega⟩
  rw [show t.cx = s.cx by omega, show t.r8 = s.r8 by omega]; exact m.first (by omega) (by omega)
/-- A match stays one when nothing it is about changes. -/
theorem Got.on {s : St} (G : Got l v W src H z0 z B d false s) (t : St) (hs : Same (.ax :: .bx :: .dx :: .cx :: .r8 :: .r9 :: .r10 :: .f1 :: held) s t) (hm : t.m = s.m) :
    Got l v W src H z0 z B d false t := by
  have I := G.walk.on (u := t) (by simp only [Same, St.get, and_true] at hs ⊢; simp only [hs, and_self]) (by rw [hm]; exact G.walk.core.mm)
  obtain ⟨_, ⟨r9, r10⟩, l1, m, r8, b⟩ := G
  simp only [Same, St.get, and_true] at hs
  refine ⟨I, ⟨by omega, by omega⟩, by omega, ?_, fun h => (by cases h), by omega⟩
  rw [show t.cx = s.cx by omega, show t.r8 = s.r8 by omega, show t.bx = s.bx by omega]; exact m
theorem near_ok (ht : l.top = true) (E : Env W src H (ew l v) (size l v)) (s : St) (G : Got l v W src H z0 z B d false s) (h : B < s.bx ∧ 2 < s.bx ∧ d + 1 < s.bx) (k : Goes l v a W src H z0 d) :
    Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .near) s := by
  have mle := G.m.le; have small := E.small; have b := G.b
  have go : ∀ t : St, Same (.ax :: .bx :: .dx :: .cx :: .r8 :: .r9 :: .r10 :: .f1 :: held) s t → t.m = s.m → Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .cut_back_copy) t := fun t t1 t2 =>
    cut_copy_ok ht E t (G.on t t1 t2) k
  tops
  · uc; xs; xi c
    · uc; xs
      exact .jmp (cut_copy_ok ht E _ (G.cut h c _ (by om) rfl (by same)) k)
    · exact .jmp (go _ (by same) rfl)

end Minlz.SimdEnc
