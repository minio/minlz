import Minlz.Decode.Onward
/-! The fast loop's copies that overlap: 1, 2 or 3 back, 4 to 15, and 16 or more. -/
namespace Minlz.Decode
open Minlz.Asm
set_option maxHeartbeats 1000000
variable {kd : Kind} {a : Arch} {W : World} {Q : St → Prop} {m0 : Nat → Byte} {D off n : Nat}

/-- What the code does after a copy in the fast loop, when it looks at the next tag. -/
abbrev After (kd : Kind) (a : Arch) (W : World) (Q : St → Prop) (m0 : Nat → Byte) (D off n : Nat) (s : St) : Prop :=
  ∀ t, Same [.ax, .cx, .dx, .bx, .r8, .r9, .r10, .di, .f0, .f1, .f2, .f3] s t → t.si = D + n → t.r11 = t.r10 / 4 → Mtd W m0 t.m D off n →
    (t.r8 < t.dx → Run (code .fast kd a) W Q (code .fast kd a .fast_loop_nofetch) t) ∧ (t.dx ≤ t.r8 → Run (code .fast kd a) W Q (code .fast kd a .fast_end_copy) t)

/-- `left` bytes to go. The copy began at `D`, and there is room for it. -/
structure Ov (W : World) (m0 : Nat → Byte) (D off n : Nat) (s : St) (left : Nat) : Prop where
  o : 0 < off
  lo : W.lo + off ≤ D
  hi : D + n ≤ W.hi
  top : W.hi < 281474976710656
  P : Ag m0 s.m (spec m0 D off) D (D + n) s.si
  d : D ≤ s.si
  left : s.si + left = D + n
  tag : s.r10 < 256

set_option hygiene false in
macro "after" : tactic => `(tactic|
  (xs; xj hf
   · exact (k _ (by same) (by dsimp only; omega) (by dsimp only) ((hP.to (by omega)).mtd (by omega) (by omega))).1 (by dsimp only; omega)
   · exact .jmp ((k _ (by same) (by dsimp only; omega) (by dsimp only) ((hP.to (by omega)).mtd (by omega) (by omega))).2 (by dsimp only; omega))))

theorem loop_1 (s : St) (h : Ov W m0 D 1 n s s.r12) (h0 : 0 < s.r12) (hv : ∀ x, D ≤ x + 1 → byteOf s.r11 0 = spec m0 D 1 x)
    (k : After kd a W Q m0 D 1 n s) : Run (code .fast kd a) W Q (code .fast kd a .fast_loop_overlap_1) s := by
  generalize hj : s.r12 = j
  induction j using Nat.strongRecOn generalizing s with
  | _ j ih =>
  have ⟨o0, lo, hi, top, hP, hD, hl, ht⟩ := h
  cases a <;>
  each_goal
    uc; xg (have z : j = 0 := by omega
            subst z; exact hv _ (by omega)); xj h'
    · refine ih _ ?_ _ ⟨o0, lo, hi, top, hP.to ?_, ?_, ?_, ht⟩ ?_ hv k rfl <;> dsimp only <;> omega
    · after

theorem loop_2 (s : St) (h : Ov W m0 D 2 n s s.r12) (h0 : 0 < s.r12) (he : s.r12 % 2 = 0)
    (hv : ∀ j, j < 2 → byteOf s.r13 j = spec m0 D 2 (s.si + j))
    (k : After kd a W Q m0 D 2 n s) : Run (code .fast kd a) W Q (code .fast kd a .fast_loop_overlap_2) s := by
  generalize hj : s.r12 = j
  induction j using Nat.strongRecOn generalizing s with
  | _ j ih =>
  have ⟨o0, lo, hi, top, hP, hD, hl, ht⟩ := h
  cases a <;>
  each_goal
    uc; xg (exact hv _ hj); xj h'
    · refine ih _ ?_ _ ⟨o0, lo, hi, top, hP.to ?_, ?_, ?_, ht⟩ ?_ ?_ (fun j hj => (hv j hj).trans ?_) k rfl <;> dsimp only <;> first
        | omega
        | exact spec_per o0 .one (by omega) (by omega)
    · after

theorem loop_4 (s : St) (h : Ov W m0 D off n s (s.r12 + 4)) (h0 : 0 < s.r12) (h4 : 4 ≤ off) (h1 : s.r11 + off = s.si)
    (k : After kd a W Q m0 D off n s) : Run (code .fast kd a) W Q (code .fast kd a .fast_loop_overlap_4) s := by
  generalize hj : s.r12 = j
  induction j using Nat.strongRecOn generalizing s with
  | _ j ih =>
  have ⟨o0, lo, hi, top, hP, hD, hl, ht⟩ := h
  have hk : Mul off off := .one
  cases a <;>
  each_goal
    uc; xg (back hk); xj h'
    · refine ih _ ?_ _ ⟨o0, lo, hi, top, hP.to ?_, ?_, ?_, ht⟩ ?_ ?_ k rfl <;> dsimp only <;> omega
    · xg (back hk); after

theorem loop_16 (s : St) (h : Ov W m0 D off n s (s.r12 + 16)) (h0 : 0 < s.r12) (h4 : 16 ≤ off) (h1 : s.r11 + off = s.si)
    (k : After kd a W Q m0 D off n s) : Run (code .fast kd a) W Q (code .fast kd a .fast_loop_overlap_16) s := by
  generalize hj : s.r12 = j
  induction j using Nat.strongRecOn generalizing s with
  | _ j ih =>
  have ⟨o0, lo, hi, top, hP, hD, hl, ht⟩ := h
  have hk : Mul off off := .one
  cases a <;>
  each_goal
    uc; xg (back hk); xj h'
    · refine ih _ ?_ _ ⟨o0, lo, hi, top, hP.to ?_, ?_, ?_, ht⟩ ?_ ?_ k rfl <;> dsimp only <;> omega
    · xg (back hk); after

/-- The last byte of each 4 stored is wrong until the next store. -/
theorem loop_3 (s : St) (z : Nat) (h : Ov W m0 D 3 n s (s.r12 + 3)) (h0 : 0 < s.r12) (h1 : s.r11 + 3 = D) (hz : s.si = D + z) (hm : Mul 3 z)
    (hv : ∀ j, j < 3 → byteOf s.r13 j = spec m0 D 3 (s.si + j))
    (k : After kd a W Q m0 D 3 n s) : Run (code .fast kd a) W Q (code .fast kd a .fast_loop_overlap_3) s := by
  generalize hj : s.r12 = j
  induction j using Nat.strongRecOn generalizing s z with
  | _ j ih =>
  have ⟨o0, lo, hi, top, hP, hD, hl, ht⟩ := h
  have hk : Mul 3 (z + 3) := hm.add .one
  cases a <;>
  each_goal
    uc; x1; refine Run.cutgg hP 3 rfl ?_ ?_ (by decide) hv ?_
    · omega
    · omega
    intro m hP; dsimp only
    xs; xj h'
    · refine ih _ ?_ _ (z + 3) ⟨o0, lo, hi, top, hP, ?_, ?_, ht⟩ ?_ h1 ?_ hk (fun j hj => (hv j hj).trans ?_) k rfl <;> dsimp only <;> first
        | omega
        | exact spec_per o0 .one (by omega) (by omega)
    · xg (back hk); after
end Minlz.Decode
