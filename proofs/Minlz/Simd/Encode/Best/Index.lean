import Minlz.Simd.Encode.Weigh
import Minlz.Simd.Encode.Repeats
/-! The highest of the levels, `encodeBetterBlockSIMDAsm`, without and with a dictionary: two tables, and positions inside each match go into them. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Match)
open Minlz.Encode (at')
set_option maxHeartbeats 100000000
variable {l : L} {v : V} {a : Arch} {W : World} {src : Bytes} {H : Nat → Byte} {B d : Nat} {z z0 : Streams}

set_option hygiene false in
/-- A goal for each of these levels, entry sizes and architectures. If there is a dictionary, `zf` is what its size `zz` says. -/
macro "tops" t:tacticSeq : tactic => `(tactic| (rcases l with _ | _ | _ | zz | zz | _ | _ | _ | zz | zz <;>
  first | (cases ht; done) | ((first | have zf := zz.fit | skip); (first | have zt := zf.2.2.2 | skip); cv v <;> cases a <;> ($t))))
/-- What the slots have when a match is found at `x`: what each of the two tables for entries has for it, or a position that is none. -/
@[reducible] def Hat2 (l : L) (src : Bytes) (x : Nat) (s : St) : Prop :=
  l.book = true → ((s.g 13 = x ∧ s.g 12 < W64) ∨ src.length ≤ s.g 13) ∧ ((s.g 15 = x ∧ s.g 14 < W64) ∨ src.length ≤ s.g 15)
/-- A match from `cx` to `bx`, before positions inside it go into the tables. -/
structure Got (l : L) (v : V) (W : World) (src : Bytes) (H : Nat → Byte) (z0 z : Streams) (B d : Nat) (rep : Bool) (s : St) : Prop where
  walk : Walk l v W src H z0 z B s
  tabs : s.r9 = W.tlo ∧ s.r10 = W.tlo + second l v
  l1 : z.pos ≤ s.cx
  m : Match src s.cx (s.bx - s.cx) (if rep then z.rep else s.r8)
  r8 : rep = true → s.get l.rep = z.rep
  b : B ≤ s.bx ∧ 2 ≤ s.bx ∧ d < s.bx ∧ s.cx + 4 ≤ s.bx

/-- The first position that goes into the table next, and where the positions from the middle on end. The levels with a phrase book have them in other registers. -/
@[reducible] def low' : L → St → Nat | .pbetter, s | .pdbetter _, s => s.r13 | _, s => s.r11
@[reducible] def high' : L → St → Nat | .pbetter, s | .pdbetter _, s => s.r11 | _, s => s.r12
/-- The indexing for a new offset: two positions at a time, from the beginning and from the middle. -/
theorem index_copy (ht : l.top = true) (E : Env W src H (ew l v) (size l v)) (s : St) (I : Walk l v W src H z0 z B s) (r9 : s.r9 = W.tlo) (l1 : z.pos ≤ s.cx) (m : Match src s.cx (s.bx - s.cx) s.r8)
    (b : B ≤ s.bx ∧ 2 ≤ s.bx ∧ d < s.bx) (h : low' l s ≤ s.r10 ∧ high' l s + 2 ≤ s.bx ∧ s.bx + 8 ≤ src.length ∧ s.r10 ≤ s.bx + 2) (k : Goes l v a W src H z0 d) :
    Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .index_loop_copy) s := by
  generalize hj : s.bx + 2 - s.r10 = j
  induction j using Nat.strongRecOn generalizing s B with
  | _ j ih =>
  have mt := m; have C := I.core; have M := C.mm.up b.1; have R := C.room
  core E, C
  have e7 := E.tab
  have go : ∀ t : St, Same (.ax :: .bx :: .cx :: .dx :: .r8 :: .f1 :: held) s t → t.m = s.m → Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a (.fits .copy .start)) t := fun t t1 t2 => by
    have I' : Walk l v W src H z0 z B t := I.on (by simp only [Same, St.get, and_true] at t1 ⊢; simp only [t1, and_self]) (by rw [t2]; exact C.mm)
    simp only [Same, St.get, and_true] at t1
    exact copy_ok E t I' (fun h => nomatch ht.symm.trans h) (by omega) (by omega) (by omega) k (by omega) (by rw [t1.2.1, t1.2.2.1, t1.2.2.2.2.1]; exact m)
  tops
    dsimp only [ew, size] at E M e7 <;> dsimp only [low', high'] at h ih <;>
    · uc; xs; xi c
      · exact .jmp (go _ (by same) rfl)
      xq
      exact .jmp (ih _ (by om) _ (I.on (by same) M) (by exact r9) (by exact l1) (by exact mt) (by dsimp only; omega) (by dsimp only [low', high']; omega) rfl)
/-- The indexing for a repeat, from both ends. -/
theorem index_rep (ht : l.top = true) (E : Env W src H (ew l v) (size l v)) (s : St) (I : Walk l v W src H z0 z B s) (tabs : s.r9 = W.tlo ∧ s.r10 = W.tlo + second l v) (l1 : z.pos ≤ s.cx) (m : Match src s.cx (s.bx - s.cx) z.rep)
    (r8 : s.get l.rep = z.rep) (b : B ≤ s.bx ∧ 2 ≤ s.bx ∧ d < s.bx) (h : 1 ≤ s.r11 ∧ cand' l s + 2 ≤ s.bx ∧ s.bx + 8 ≤ src.length ∧ s.r11 ≤ s.bx + 2) (k : Goes l v a W src H z0 d) :
    Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .index_loop_rep) s := by
  generalize hj : cand' l s = j
  induction j using Nat.strongRecOn generalizing s B with
  | _ j ih =>
  have mt := m; have C := I.core; have M := C.mm.up b.1; have R := C.room
  core E, C
  have e7 := E.tab
  obtain ⟨r9, r10⟩ := tabs
  have go : ∀ t : St, Same (.ax :: .bx :: .cx :: .dx :: l.rep :: .f1 :: held) s t → t.m = s.m → Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a (.fits .rep .start)) t := fun t t1 t2 => by
    have I' : Walk l v W src H z0 z B t := I.on (by simp only [Same, St.get, and_true] at t1 ⊢; simp only [t1, and_self]) (by rw [t2]; exact C.mm)
    have t8 : t.get l.rep = s.get l.rep := t1.2.2.2.2.1
    simp only [Same, St.get, and_true] at t1
    exact rep_copy_ok E t I' (fun h => nomatch ht.symm.trans h) (by omega) (by omega) (by omega) k (by omega) (by rw [t1.2.1, t1.2.2.1]; exact m) (t8.trans r8)
  tops
    dsimp only [ew, size, second] at E M e7 r10 <;> dsimp only [cand'] at h hj ih <;>
    · uc; xs; xi c
      · exact .jmp (go _ (by same) rfl)
      xq
      exact .jmp (ih _ (by om) _ (I.on (by same) M) ⟨by exact r9, by exact r10⟩ (by exact l1) (by exact mt) (by exact r8) (by dsimp only; omega) (by dsimp only [cand']; omega) rfl)

end Minlz.SimdEnc
