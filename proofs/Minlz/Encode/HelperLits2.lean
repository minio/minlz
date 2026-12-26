import Minlz.Encode.Helpers
/-! `emitCopyLits2` on its own. -/
namespace Minlz.Encode.Helper
open Minlz.Asm
set_option maxHeartbeats 8000000
variable {W : World} {D L n k off : Nat}

namespace EmitCopyLits2
/-- `k` literals and a copy of `n` bytes from `off` back: what is left after 11 is a repeat. -/
def bytes (k off n : Nat) (ls : Bytes) : Bytes := fuB k off (min n 11) ++ ls ++ if n - 11 = 0 then [] else repB (n - 11)
/-- After the literals: the repeat, if one is needed. -/
theorem fin {m : Nat → Byte} {t : St} {hs : Bytes} {j : Nat} (hj : t.di = j) (h2 : j < 16777216) (bx : t.bx + t.si = hs.length) (ax : t.ax + t.si = D + hs.length)
    (w : Wrote W m t.m D hs) (lo : W.lo ≤ D) (hi : D + (hs.length + (if j = 0 then [] else repB j).length + 1) ≤ W.hi) (top : W.hi < 281474976710656) :
    Run code W (Put W m D (hs ++ if j = 0 then [] else repB j)) (code .emitcopy2_lits_end) t := by
  subst hj
  have q : ∀ {u : St} {cs : Bytes}, cs = (if t.di = 0 then [] else repB t.di) → u.bx = hs.length + cs.length → Wrote W t.m u.m (t.ax + t.si) cs →
      Run code W (Put W m D (hs ++ if t.di = 0 then [] else repB t.di)) (code .emitcopy2_lits_done) u := by
    intro u cs e e1 w'
    rw [← e]; rw [ax] at w'
    uc; xs
    exact .ret ⟨by rw [List.length_append]; exact e1, w.app w' (by omega)⟩
  uc; xs; xj c
  · exact q (cs := []) (by rw [ite_eq_left (by omega)]) (by simp only [List.length_nil]; om) ⟨.nil, fun _ _ => rfl⟩
  rw [ite_eq_right (by omega)] at q hi ⊢
  xs; xj c1
  · room hi (repB_1 (by omega))
    uc; xs
    refine .jmp (q (repB_1 (by omega)).symm (by simp only [bytesOf_length]; omega) ⟨?_, by same_mem⟩); has
  xs; xj c2
  · room hi (repB_2 (by omega) (by omega))
    uc; xs
    refine .jmp (q (repB_2 (by omega) (by omega)).symm (by simp only [List.length_append, bytesOf_length]; omega) ⟨.app ?_ ?_, by same_mem⟩) <;> has
  xs; xj c3
  · room hi (repB_3 (by omega) (by omega))
    uc; xs
    refine .jmp (q (repB_3 (by omega) (by omega)).symm (by simp only [List.length_append, bytesOf_length]; omega) ⟨.app ?_ ?_, by same_mem⟩) <;> has
  · room hi (repB_4 (by omega))
    xs
    refine .jmp (q (repB_4 (by omega)).symm (by simp only [List.length_append, bytesOf_length]; omega) ⟨.app ?_ ?_, by same_mem⟩) <;> has
theorem fuB_length : (fuB k off n).length = 3 := by simp [fuB, bytesOf]
theorem bytes_length {ls : Bytes} : (bytes k off n ls).length = 3 + ls.length + (if n - 11 = 0 then [] else repB (n - 11)).length := by
  rw [bytes, List.length_append, List.length_append, fuB_length]
/-- **`emitCopyLits2`** writes `k` literals and a copy of `n` bytes from `off` back, as one operation, and a repeat if the copy is longer than that can hold. -/
theorem run (s : St) (a0 : W.args 0 = D) (a3 : W.args 3 = L) (a4 : W.args 4 = k) (a6 : W.args 6 = off) (a7 : W.args 7 = n) (k1 : 1 ≤ k) (k4 : k ≤ 4) (h1 : 4 ≤ n)
    (h2 : n < 16777216) (o1 : 64 ≤ off) (o2 : off < 65600) (lo : W.lo ≤ D) (hi : D + ((bytes k off n (stretch s.m L k)).length + 1) ≤ W.hi)
    (src : W.slo ≤ L ∧ L + k ≤ W.shi) (ap : L + k ≤ W.lo ∨ W.hi ≤ L) (top : W.hi < 281474976710656 ∧ W.shi < 281474976710656) :
    Run code W (Put W s.m D (bytes k off n (stretch s.m L k))) (code .entry) s := by
  subst a0 a3 a4 a6 a7
  rw [bytes_length, stretch_length] at hi
  have go : ∀ {t u : St}, t.di = W.args 7 - 11 → t.bx = 3 → t.ax = W.args 0 + 3 → t.si = W.args 4 → Wrote W s.m t.m (W.args 0) (fuB (W.args 4) (W.args 6) (min (W.args 7) 11)) →
      Same [.bx, .di, .ax, .si] t u → Cpd W t.m u.m t.ax (W.args 3) t.si →
      Run code W (Put W s.m (W.args 0) (bytes (W.args 4) (W.args 6) (W.args 7) (stretch s.m (W.args 3) (W.args 4)))) (code .emitcopy2_lits_end) u := by
    rintro t u e1 e2 e3 e4 w ⟨f1, f2, f3, f4, -⟩ c
    dsimp only [St.get] at f1 f2 f3 f4
    rw [e3, e4] at c
    have w' := w.lits (by rw [fuB_length]; exact c) lo (by rw [fuB_length]; omega) ap
    exact fin (f2.trans e1) (by omega) (by rw [List.length_append, fuB_length, stretch_length]; omega) (by rw [List.length_append, fuB_length, stretch_length]; omega) w' lo
      (by rw [List.length_append, fuB_length, stretch_length]; omega) top.1
  have c : ∀ {t : St}, t.ax = W.args 0 + 3 → t.si = W.args 4 → Cp W t.ax (W.args 3) t.si t.si := fun e1 e2 => ⟨by omega, by omega, by omega, by omega, by omega, by omega, by omega⟩
  -- The part up to the literals: the header, and in `di` what is left for a repeat.
  have q : ∀ t : St, t.di = W.args 7 - 11 → t.bx = 3 → t.ax = W.args 0 + 3 → t.si = W.args 4 → t.cx = W.args 3 → Wrote W s.m t.m (W.args 0) (fuB (W.args 4) (W.args 6) (min (W.args 7) 11)) →
      Run code W (Put W s.m (W.args 0) (bytes (W.args 4) (W.args 6) (W.args 7) (stretch s.m (W.args 3) (W.args 4)))) ((code .entry).drop 22) t := by
    intro t e1 e2 e3 e4 e5 w
    have c := c e3 e4
    have k := fun u f (c : Cpd W t.m u.m t.ax t.cx t.si) => go e1 e2 e3 e4 w (u := u) f (e5 ▸ c)
    clear go w
    rw [← e5] at c
    uc; xs; xj c1
    · uc; short_move t.m, c, k
    xj c2
    · uc; short_move t.m, c, k
    · short_move t.m, c, k
  uc
  iterate 12 x1
  refine Run.sel rfl fun v hv => ?_
  simp only [Bool.not_eq_true', Bool.not_eq_false', decide_eq_true_eq, decide_eq_false_iff_not, Sz.opd, St.get] at hv
  obtain rfl : v = W.args 7 - 11 := by omega
  clear hv; dsimp only [St.set, St.get]; x1
  refine Run.sel rfl fun v hv => ?_
  simp only [decide_eq_true_eq, decide_eq_false_iff_not, Sz.opd, St.get] at hv
  obtain rfl : v = min (W.args 7) 11 - 4 := by omega
  clear hv; dsimp only [St.set, St.get]
  iterate 7 x1
  refine q _ (by om) (by om) (by om) (by om) rfl ⟨?_, by same_mem⟩
  rw [fuB_1]; refine .app ?_ ?_ <;> has
end EmitCopyLits2
end Minlz.Encode.Helper
