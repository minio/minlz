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

/-- The source of the literals, and where they go: `w` bytes can be read, and `n + 19` written. -/
structure Lits (W : World) (S D n w : Nat) : Prop where
  lo : W.lo ≤ D
  hi : D + n + 19 ≤ W.hi
  src : W.slo ≤ S ∧ S + w ≤ W.shi
  pos : 1 ≤ n
  small : n < 65566
  fit : n ≤ w
  apart : W.hi ≤ W.slo ∨ W.shi ≤ W.lo
  top : W.hi < 281474976710656 ∧ W.shi < 281474976710656

/-- The header `hs` is written, and then the literals. -/
theorem lits_wrote {m m1 m2 : Nat → Byte} {S D n w : Nat} {hs : Bytes} (l : Lits W S D n w) (h : Wrote W m m1 D hs) (hl : hs.length ≤ 3)
    (c : Cpd W m1 m2 (D + hs.length) S n) : Wrote W m m2 D (hs ++ stretch m S n) := by
  obtain ⟨lo, hi, src, pos, nn, w, ap, top⟩ := l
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
  hl : hs.length ≤ 3
  eq : litB n = hs
theorem _root_.Minlz.Asm.Same.trans {keep : List R} {s t u : St} (h : Same keep s t) (h' : Same keep t u) : Same keep s u := by
  induction keep with
  | nil => trivial
  | cons r rs ih => exact ⟨h'.1.trans h.1, ih h.2 h'.2⟩
theorem Mid.ends {keep : List R} {S n w : Nat} {s t u : St} {hs : Bytes} (h : Mid keep W S n s t hs) (l : Lits W S s.cx n w)
    (k : LitEnds keep P W S n s) (e : Same keep t u) (c : Cpd W t.m u.m t.cx S n) (cx : u.cx = t.cx + n) : P u := by
  obtain ⟨e1, h1, wr, hl, rfl⟩ := h
  rw [h1] at c
  exact k u (e1.trans e) (by omega) (lits_wrote l wr hl c)
/-- `Mid`, by running the stores of the header, whose bytes `e` gives. -/
macro "mid" e:term : term => `(⟨by same, by simp only [bytesOf_length, List.length_append], ⟨by (repeat' refine Has.app ?_ ?_) <;> has, by same_mem⟩,
  by simp only [bytesOf_length, List.length_append]; omega, $e⟩)

set_option hygiene false in
/-- Proves `CopiesTo` for a copy in a block of its own. `base` says where the source is. -/
macro "moves" b:ident : tactic => `(tactic|
  (intro W Q s c h1 h2 k
   cases a <;> dsimp only [$b:ident, St.get] at * <;>
   · have hP := c.start s.m
     obtain ⟨lo, hi, n0, nw, src, off, top⟩ := c
     uc; xm
     refine .jmp (k _ (by same) (Cpd.of hP lo hi fun i a b => ?_))
     omega))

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
   uc; xg apart; xj h
   · refine ih _ ?_ _ c h1 (hP.to ?_) ?_ ?_ ?_ ?_ h6 k rfl <;> om
   · xg apart
     refine .jmp (k _ (by om) (by same) ((hP.to (by om)).cpd (by om) (by om)))))

namespace Lit
/-- Where the literals come from. -/
@[reducible] def base : Arch → R | .amd64 => .r8 | .arm64 => .f2
abbrev keep : Arch → List R
  | .amd64 => [.ax, .bx, .dx, .si, .di, .r8, .r14, .r15, .bp, .f0, .f1, .f2, .f3, .f4]
  | .arm64 => [.ax, .bx, .dx, .si, .di, .r8, .r15, .bp, .f0, .f1, .f2, .f3, .f4]
/-- A copy that ends at `l'`. -/
abbrev Moves (a : Arch) (n w : St → Nat) (x y : Nat) (l l' : Lab) : Prop :=
  CopiesTo (code a) (.r9 :: .cx :: keep a) (·.cx) (·.get (base a)) n w x y l l'
variable {a : Arch}
theorem move16 : Moves a (·.si) (fun _ => 16) 1 16 .emit_lit_memmove_memmove_move_8through16 .memmove_end_copy := by moves base
theorem move32 : Moves a (·.si) (·.si) 17 32 .emit_lit_memmove_memmove_move_17through32 .memmove_end_copy := by moves base
theorem move64 : Moves a (·.si) (·.si) 33 64 .emit_lit_memmove_memmove_move_33through64 .memmove_end_copy := by moves base
theorem mid32 : Moves a (·.si) (·.si) 17 32 .emit_lit_memmove_mid_memmove_move_17through32 .memmove_mid_end_copy := by moves base
theorem mid64 : Moves a (·.si) (·.si) 33 64 .emit_lit_memmove_mid_memmove_move_33through64 .memmove_mid_end_copy := by moves base
theorem loop : Aligned (code .amd64) (fun s t => t.cx = s.r9 ∧ Same (keep .amd64) s t) (·.cx) (·.r8) (·.si) (·.r12)
    .emit_lit_memmove_long_large_forward_sse_loop_32 .exit := by
  aligned (·.cx), (·.si), (·.r12)
theorem loop16 : By16 (code .arm64) (keep .arm64) (·.si) (·.r12) (·.r13) (·.r14) (·.r9) .emit_lit_memmove_long_large_big_loop_back .exit := by
  by16 (·.r14)

theorem long {S n w : Nat} {s t : St} {hs : Bytes} (h : Mid (keep a) W S n s t hs) (l : Lits W S s.cx n w) (k : LitEnds (keep a) P W S n s)
    (hS : t.get (base a) = S) (hn : t.si = n) (h1 : 64 ≤ n) : Run (code a) W P (code a .memmove_long) t := by
  have ⟨lo, hi, src, pos, nn, wn, ap, top⟩ := l
  have cx := h.cx; have hl := h.hl
  subst hn
  have c : Cp W t.cx S t.si t.si := ⟨by omega, by omega, by omega, by omega, by omega, by omega, by omega⟩
  cases a <;> dsimp only [base, St.get] at hS <;> subst hS
  · uc; xs; xj c1
    · refine loop t.m _ _ c (by om) (c.start t.m) (fun i h1 h2 => by dsimp only at h1 h2; omega) (by om) (by om) (by om)
        (fun _ _ => rfl) (fun _ _ => rfl) (fun _ _ => rfl) (fun _ _ => rfl) fun u ⟨e1, e2⟩ c => .ret (h.ends l k e2 c e1)
    · omega
  · uc; xs
    exact .jmp (loop16 t.m _ c (by om) .start (by om) (by om) (by om) (by om) (by om) fun u e1 e2 c => .ret (h.ends l k e2 c e1))
end Lit

namespace LitEnd
/-- Where the literals come from. -/
@[reducible] def base : Arch → R | .amd64 => .dx | .arm64 => .f2
abbrev keep : List R := [.ax, .r11, .r12, .r13, .r14, .r15, .bp, .f0, .f1, .f2, .f3]
/-- A copy that ends at `l'`. -/
abbrev Moves (a : Arch) (x y : Nat) (l l' : Lab) : Prop :=
  CopiesTo (code a) (.bx :: .cx :: keep) (·.cx) (·.get (base a)) (·.ax) (·.ax) x y l l'
variable {a : Arch}
theorem move2 : Moves a 1 2 .emit_lit_memmove_memmove_move_1or2 .memmove_end_copy := by moves base
theorem move3 : Moves a 3 3 .emit_lit_memmove_memmove_move_3 .memmove_end_copy := by moves base
theorem move8 : Moves a 4 8 .emit_lit_memmove_memmove_move_4through8 .memmove_end_copy := by moves base
theorem move16 : Moves a 8 16 .emit_lit_memmove_memmove_move_8through16 .memmove_end_copy := by moves base
theorem move32 : Moves a 17 32 .emit_lit_memmove_memmove_move_17through32 .memmove_end_copy := by moves base
theorem mid32 : Moves a 17 32 .emit_lit_memmove_mid_memmove_move_17through32 .memmove_mid_end_copy := by moves base
theorem mid64 : Moves a 33 64 .emit_lit_memmove_mid_memmove_move_33through64 .memmove_mid_end_copy := by moves base
theorem loop : Aligned (code .amd64) (fun s t => t.cx = s.bx ∧ Same keep s t) (·.cx) (·.dx) (·.ax) (·.r8)
    .emit_lit_memmove_long_large_forward_sse_loop_32 .exit := by
  aligned (·.cx), (·.ax), (·.r8)
theorem loop16 : By16 (code .arm64) keep (·.ax) (·.r8) (·.r9) (·.r10) (·.bx) .emit_lit_memmove_long_large_big_loop_back .exit := by
  by16 (·.r10)

theorem long {S n w : Nat} {s t : St} {hs : Bytes} (h : Mid keep W S n s t hs) (l : Lits W S s.cx n w) (k : LitEnds keep P W S n s)
    (hS : t.get (base a) = S) (hn : t.ax = n) (h1 : 64 ≤ n) : Run (code a) W P (code a .memmove_long) t := by
  have ⟨lo, hi, src, pos, nn, wn, ap, top⟩ := l
  have cx := h.cx; have hl := h.hl
  subst hn
  have c : Cp W t.cx S t.ax t.ax := ⟨by omega, by omega, by omega, by omega, by omega, by omega, by omega⟩
  cases a <;> dsimp only [base, St.get] at hS <;> subst hS
  · uc; xs; xj c1
    · refine loop t.m _ _ c (by om) (c.start t.m) (fun i h1 h2 => by dsimp only at h1 h2; omega) (by om) (by om) (by om)
        (fun _ _ => rfl) (fun _ _ => rfl) (fun _ _ => rfl) (fun _ _ => rfl) fun u ⟨e1, e2⟩ c => .ret (h.ends l k e2 c e1)
    · omega
  · uc; xs
    exact .jmp (loop16 t.m _ c (by om) .start (by om) (by om) (by om) (by om) (by om) fun u e1 e2 c => .ret (h.ends l k e2 c e1))
end LitEnd
end Minlz.Encode
