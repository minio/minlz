import Minlz.Encode.Mem
import Minlz.Loops
/-! What `emitLiteral` does after the header: copies of a fixed size, and the loops for more than 64 bytes. -/
namespace Minlz.Encode
open Minlz.Asm
open Minlz.Decode (Bytes)
set_option maxHeartbeats 1000000
variable {W : World} {P : St → Prop}

/-- `n` bytes of memory from `S`. -/
def stretch (m : Nat → Byte) (S n : Nat) : Bytes := (List.range n).map fun i => m (S + i)
theorem stretch_length {m S n} : (stretch m S n).length = n := by simp [stretch]
theorem stretch_getD {m S n i} (h : i < n) : (stretch m S n).getD i 0 = m (S + i) := by simp [stretch, List.getD_eq_getElem?_getD, h]

/-- The source of the `n` literals, and where they go: `w` bytes can be read, and written behind a header of up to `h` bytes. -/
structure Lits (W : World) (S D n w h : Nat) : Prop where
  lo : W.lo ≤ D
  hi : D + h + w ≤ W.hi
  head : (litB n).length ≤ h ∧ h ≤ 4
  src : W.slo ≤ S ∧ S + w ≤ W.shi
  pos : 1 ≤ n
  small : n < 16777216
  fit : n ≤ w
  apart : W.hi ≤ W.slo ∨ W.shi ≤ W.lo
  top : W.hi < 281474976710656 ∧ W.shi < 281474976710656

/-- The header `hs` is written, and then the literals. -/
theorem lits_wrote {m m1 m2 : Nat → Byte} {S D n w x : Nat} {hs : Bytes} (l : Lits W S D n w x) (h : Wrote W m m1 D hs) (hl : hs.length ≤ x)
    (c : Cpd W m1 m2 (D + hs.length) S n) : Wrote W m m2 D (hs ++ stretch m S n) := by
  obtain ⟨lo, hi, hx, src, pos, nn, w, ap, top⟩ := l
  refine ⟨(h.new.of fun i h1 h2 => c.old i (by omega) (by omega)).app fun j hj => ?_, fun i hi => ?_⟩
  · rw [stretch_length] at hj
    rw [c.new j hj, stretch_getD hj]; exact h.same _ (by omega)
  · by_cases q : W.lo ≤ i ∧ i < W.hi
    · rw [c.old i q.1 (by omega)]; exact h.same i (by omega)
    · rw [c.keep i q]; exact h.same i (by omega)

/-- What is wanted of `emitLiteral` at the end, when it leaves the registers `keep` alone. -/
def LitEnds (keep : List R) (P : St → Prop) (W : World) (S n : Nat) (s : St) : Prop :=
  ∀ t, Same keep s t → t.cx = s.cx + (litB n).length + n → Wrote W s.m t.m s.cx (litB n ++ stretch s.m S n) → P t

/-- After the header, whose bytes are `hs`: `s` is the state at the start. -/
structure Mid (keep : List R) (W : World) (S n : Nat) (s t : St) (hs : Bytes) : Prop where
  same : Same keep s t
  cx : t.cx = s.cx + hs.length
  wr : Wrote W s.m t.m s.cx hs
  eq : litB n = hs
theorem _root_.Minlz.Asm.Same.trans {keep : List R} {s t u : St} (h : Same keep s t) (h' : Same keep t u) : Same keep s u := by
  induction keep with
  | nil => trivial
  | cons r rs ih => exact ⟨h'.1.trans h.1, ih h.2 h'.2⟩
theorem Mid.hl {keep : List R} {S n w x : Nat} {s t : St} {hs : Bytes} (h : Mid keep W S n s t hs) (l : Lits W S s.cx n w x) : hs.length ≤ x := by
  have := l.head; rw [h.eq] at this; exact this.1
theorem Mid.ends {keep : List R} {S n w x : Nat} {s t u : St} {hs : Bytes} (h : Mid keep W S n s t hs) (l : Lits W S s.cx n w x)
    (k : LitEnds keep P W S n s) (e : Same keep t u) (c : Cpd W t.m u.m t.cx S n) (cx : u.cx = t.cx + n) : P u := by
  have hl := h.hl l
  obtain ⟨e1, h1, wr, rfl⟩ := h
  rw [h1] at c
  exact k u (e1.trans e) (by omega) (lits_wrote l wr hl c)
/-- `Mid`, by running the stores of the header, whose bytes `e` gives. -/
macro "mid" e:term : term => `(⟨by same, by simp only [bytesOf_length, List.length_append], ⟨by (repeat' refine Has.app ?_ ?_) <;> has, by same_mem⟩, $e⟩)

set_option hygiene false in
/-- Proves `CopiesTo` for a copy in a block of its own, which is as in one of two shapes. `base` says where the source is. -/
macro "moves" b:ident : tactic => `(tactic|
  (intro W Q s c h1 h2 k
   cases a <;> dsimp only [$b:ident, St.get] at * <;> rcases hC with hC | hC <;> (try exact hC.elim) <;> rw [hC] <;>
   · have hP := c.start s.m
     obtain ⟨lo, hi, n0, nw, src, off, top⟩ := c
     uc; xm
     refine .jmp (k _ (by same) (Cpd.of hP lo hi fun i a b => ?_))
     omega))
/-- A block of a shape is as in `s` or in `b`. -/
macro "blk" v:ident a:ident : term => `(by cases $v:ident <;> cases $a:ident <;> first | exact Or.inl rfl | exact Or.inr rfl)

/-- arm64's loop, in steps of 16 bytes: it reads at `p`, writes at `q`, and has `j` bytes left. `fin` is where the copy ends. -/
abbrev By16 {Lab : Type} (code : Lab → List (Ln Lab)) (keep : List R) (n p q j fin : St → Nat) (l l' : Lab) : Prop :=
  ∀ {W : World} {Q : St → Prop} (m0 : Nat → Byte) (s : St), Cp W s.cx s.f2 (n s) (n s) → 32 ≤ n s →
    Ag m0 s.m (fun i => m0 (i - s.cx + s.f2)) s.cx (s.cx + n s) (q s) → s.cx ≤ q s → p s + s.cx = q s + s.f2 →
    q s + j s = s.cx + n s → 16 ≤ j s → fin s = s.cx + n s →
    (∀ t, t.cx = s.cx + n s → Same keep s t → Cpd W m0 t.m s.cx s.f2 (n s) → Run code W Q (code l') t) → Run code W Q (code l) s
set_option hygiene false in
macro "by16" j:term : tactic => `(tactic|
  (intro W Q m0 s c h1 hP h2 h3 h4 h5 h6 k
   dsimp only at *
   generalize hj : $j s = j
   induction j using Nat.strongRecOn generalizing s with
   | _ j ih =>
   have ⟨lo, hi, n0, nw, src, off, top⟩ := c
   dsimp only at *
   rw [hC]; uc; xg apart; xj h
   · refine ih _ ?_ _ c h1 (hP.to ?_) ?_ ?_ ?_ ?_ h6 k rfl <;> om
   · xg apart
     refine .jmp (k _ (by om) (by same) ((hP.to (by om)).cpd (by om) (by om)))))

/-- The shapes whose header has room for lengths from 65566. -/
@[reducible] def Lit.Sh.big : Lit.Sh → Bool | .l | .c => true | _ => false
@[reducible] def LitEnd.Sh.big : LitEnd.Sh → Bool | .l | .c => true | _ => false
/-- The shapes that copy up to 16 bytes in two halves of 8. -/
@[reducible] def Lit.Sh.halves : Lit.Sh → Bool | .b | .c => true | _ => false
end Minlz.Encode
