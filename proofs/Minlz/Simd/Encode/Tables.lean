import Minlz.Simd.Encode.Emits
/-! Loads and stores of the tables, loads of the source, and the hashes: what the searches of all levels do. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams)
open Minlz.Encode (at' le_congr le_num)

/-- How many bytes an entry has, and how many entries there are. The highest level has two tables, the second right behind the first. -/
@[reducible] def V.w : V → Nat | .w4 => 4 | .w2 => 2
@[reducible] def size : L → V → Nat | .fast, _ => 8192 | .mid, .w4 => 32768 | .mid, .w2 => 16384 | .better, .w4 => 147456 | .better, .w2 => 73728

section
variable {W : World} {src : Bytes} {H : Nat → Byte} {w N B : Nat} {m : Nat → Byte} {z : Streams}
/-- A store of `v` in entry `x`. -/
theorem Mm.put_tab (E : Env W src H w N) (h : Mm W src H w N m B z) (R : Room src z) {x v B' : Nat} (hx : x < N) (hv : v < B') (hB : B ≤ B') :
    Mm W src H w N (Asm.put m (W.tlo + w * x) w (byteOf v)) B' z := by
  have ⟨e1, e2, e3, e4, e5, e6, e7, e8, e9, e10, e11, e12, e13, e14, _⟩ := E
  obtain ⟨r1, r2, r3, r4, r5, r6, r7⟩ := R
  have a1 : w * x + w ≤ w * N := by rw [← Nat.mul_succ]; exact Nat.mul_le_mul_left _ hx
  refine ⟨fun i hi => ?_, fun i hi => ?_, fun i hi => ?_, fun i hi => ?_, fun i hi => ?_, fun i hi => ?_, fun i hi => ?_, fun i hi => ?_, ?_, fun i h1 h2 => ?_⟩
  · rw [put_same (by omega)]; exact h.src i hi
  · by_cases c : i = x
    · subst c; rw [le_num (v := v) fun j hj => put_at hj]; exact Nat.lt_of_le_of_lt (Nat.mod_le _ _) hv
    · have : w * i + w ≤ w * x ∨ w * x + w ≤ w * i := by
        rcases Nat.lt_or_gt_of_ne c with h | h
        · left; rw [← Nat.mul_succ]; exact Nat.mul_le_mul_left _ h
        · right; rw [← Nat.mul_succ]; exact Nat.mul_le_mul_left _ h
      rw [le_congr (m' := m) (y := W.tlo + w * i) fun j hj => put_same (by omega)]; exact Nat.lt_of_lt_of_le (h.tab i hi) hB
  · rw [put_same (by omega)]; exact h.tok i hi
  · rw [put_same (by omega)]; exact h.ll i hi
  · rw [put_same (by omega)]; exact h.sym i hi
  · rw [put_same (by omega)]; exact h.esc i hi
  · rw [put_same (by omega)]; exact h.raw i hi
  · rw [put_same (by omega)]; exact h.lits i hi
  · rw [le_congr (m' := m) (y := W.lo + 24) fun j hj => put_same (by omega)]; exact h.nEsc
  · rw [put_same (by omega)]; exact h.hdr i h1 h2

variable {Lab : Type} {code : Lab → List (Ln Lab)} {Q : St → Prop} {c : List (Ln Lab)} {s : St}
theorem _root_.Minlz.Asm.Run.etld {d : R} {a : Adr} (E : Env W src H w N) (M : Mm W src H w N s.m B z) (hw : 0 < w) (hx : (s.ea a - W.tlo) / w < N)
    (ha : s.ea a = W.tlo + w * ((s.ea a - W.tlo) / w)) (g : ∀ v, v < B → Run code W Q c (s.set d v)) : Run code W Q (.i (.ld w d a) :: c) s := by
  have a1 : w * ((s.ea a - W.tlo) / w) + w ≤ w * N := by rw [← Nat.mul_succ]; exact Nat.mul_le_mul_left _ hx
  have := E.tab
  exact .i (.inl (.inr (.inl (by omega)))) (g _ (by rw [ha]; exact M.tab _ hx))
theorem _root_.Minlz.Asm.Run.etst {n : R} {a : Adr} (E : Env W src H w N) (M : Mm W src H w N s.m B z) (R : Room src z) (hw : 0 < w) (hx : (s.ea a - W.tlo) / w < N)
    (ha : s.ea a = W.tlo + w * ((s.ea a - W.tlo) / w)) (g : ∀ m, Mm W src H w N m (max B (s.get n + 1)) z → Run code W Q c { s with m := m }) :
    Run code W Q (.i (.st w a n) :: c) s := by
  have a1 : w * ((s.ea a - W.tlo) / w) + w ≤ w * N := by rw [← Nat.mul_succ]; exact Nat.mul_le_mul_left _ hx
  have := E.tab
  refine .i (.inr (.inl (by omega))) (g _ ?_)
  rw [ha]; exact M.put_tab E R hx (by omega) (by omega)
theorem _root_.Minlz.Asm.Run.esld {k : Nat} {d : R} {a : Adr} (E : Env W src H w N) (M : Mm W src H w N s.m B z) (ha : W.slo ≤ s.ea a) (hx : s.ea a + k ≤ W.slo + src.length)
    (g : Run code W Q c (s.set d (le (at' src) (s.ea a - W.slo) k))) : Run code W Q (.i (.ld k d a) :: c) s := by
  have := E.len
  have q := M.le (x := s.ea a - W.slo) (k := k) (by omega)
  rw [Nat.add_sub_cancel' ha] at q
  exact .i (.inr (.inl (by omega))) (by dsimp only [next]; rw [q]; exact g)
theorem _root_.Minlz.Asm.Run.escmp {k : Nat} {d : R} {a : Adr} (E : Env W src H w N) (M : Mm W src H w N s.m B z) (ha : W.slo ≤ s.ea a) (hx : s.ea a + k ≤ W.slo + src.length)
    (g : Run code W Q c (s.fl (some (decide (s.get d % 256 ^ k = le (at' src) (s.ea a - W.slo) k))) (some (decide (le (at' src) (s.ea a - W.slo) k < s.get d % 256 ^ k))))) :
    Run code W Q (.i (.cmpm k d a) :: c) s := by
  have := E.len
  have q := M.le (x := s.ea a - W.slo) (k := k) (by omega)
  rw [Nat.add_sub_cancel' ha] at q
  exact .i (.inr (.inl (by omega))) (by dsimp only [next]; rw [q]; exact g)
end
/-- What is shifted left goes only into a hash too. -/
theorem _root_.Minlz.Asm.Run.shl_any {Lab : Type} {code : Lab → List (Ln Lab)} {W : World} {Q : St → Prop} {c : List (Ln Lab)} {s : St} {d n : R} {k : Nat}
    (g : ∀ v, v < W64 → Run code W Q c ((s.set d v).fl none none)) : Run code W Q (.i (.shl .q d n k) :: c) s :=
  .i trivial (g _ (Nat.mod_lt _ (by decide)))
set_option hygiene false in
/-- One instruction of a search. `E` is its `Env`, `M` the `Mm` of the memory, and `R` the `Room`. The bound in `M` stays one number, if `omega` can tell which is the largest. -/
macro "xq1" : tactic => `(tactic|
  first
  | (refine Run.mul_any ?_; intro v hv; ds)
  | (refine Run.shl_any ?_; intro v hv; ds)
  | (refine Run.hash (N := 8192) (k := 51) (by decide) (by od) ?_; intro v hv; ds)
  | (refine Run.hash (N := 16384) (k := 50) (by decide) (by od) ?_; intro v hv; ds)
  | (refine Run.hash (N := 32768) (k := 49) (by decide) (by od) ?_; intro v hv; ds)
  | (refine Run.hash (N := 65536) (k := 48) (by decide) (by od) ?_; intro v hv; ds)
  | (refine Run.hash (N := 131072) (k := 47) (by decide) (by od) ?_; intro v hv; ds)
  | (refine Run.etld E M (by decide) (by od) (by od) ?_; intro v hv; ds)
  | (refine Run.etst E M R (by decide) (by od) (by od) ?_; intro m M; ds; (try dsimp only [St.get] at M); try simp (disch := omega) only [Nat.max_eq_left, Nat.max_eq_right] at M)
  | (refine Run.escmp E M (by od) (by od) ?_; ds)
  | (refine Run.esld E M (by od) (by od) ?_; ds)
  | x1)
macro "xq" : tactic => `(tactic| repeat xq1)

/-! ### Matches of a few bytes -/
theorem Rp.rpt {src : Bytes} {x o n y : Nat} (h : Encode.Rpt src x o n) (hy : y = x + n) : Rp src o x y := fun i a b => by
  have := h (i - x) (by omega); rwa [show x + (i - x) = i by omega] at this
theorem Rp.at {src : Bytes} {o x y X X' k : Nat} (h : le (at' src) x k = le (at' src) y k) (hx : x = X) (hy : y + o = X) (h' : X' = X + k) : Rp src o X X' := by
  subst hx; exact Rp.of h hy h'
/-- `Rp` from a compare `h` of the low 4 bytes of what was loaded, as `l` says, or of 8 bytes, on either side. Lean may not look into the loads to see whether a theorem fits: that takes minutes. -/
macro "found" l:term "," h:ident : tactic => `(tactic| (
  try rw [$l:term] at $h:ident
  try simp only [Encode.le_div16, Encode.le_div8, Encode.le_div7] at $h:ident
  first
  | (with_reducible refine Rp.at $h ?_ ?_ ?_) <;> om
  | (with_reducible refine Rp.at (Eq.symm $h) ?_ ?_ ?_) <;> om
  | (refine Rp.rpt (n := 4) ?_ (by om)
     first
     | (with_reducible refine Encode.Rpt.low $h (by decide) ?_ ?_) <;> om
     | (with_reducible refine Encode.Rpt.low (Eq.symm $h) (by decide) ?_ ?_) <;> om
     | (with_reducible refine Encode.Rpt.both $h (by decide) (by decide) ?_ ?_) <;> om
     | (with_reducible refine Encode.Rpt.both (Eq.symm $h) (by decide) (by decide) ?_ ?_) <;> om
     | (with_reducible refine Encode.Rpt.first (n := 8) (Encode.Rpt.of $h ?_ ?_) 4 (by decide)) <;> om
     | (with_reducible refine Encode.Rpt.first (n := 8) (Encode.Rpt.of (Eq.symm $h) ?_ ?_) 4 (by decide)) <;> om)))
end Minlz.SimdEnc
