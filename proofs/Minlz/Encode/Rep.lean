import Minlz.Encode.Mem
/-! A repeat, `emitRepeat`, and a copy from up to 65599 back, `emitCopy`. -/
namespace Minlz.Encode
open Minlz.Asm
open Minlz.Decode (Bytes)
set_option maxHeartbeats 1000000
variable {W : World} {P : St → Prop}

/-- The end of a routine that wrote `cs` where `cx` pointed. `k` is what is wanted then, and `e` the numbers in `cs`. -/
macro "wrote" k:term "," e:term : tactic => `(tactic|
  (have k := $k
   rw [$e:term] at k
   refine k _ (by same) (by simp only [bytesOf_length, List.length_append]) ⟨?_, by same_mem⟩
   repeat' refine Has.app ?_ ?_
   all_goals has))

namespace Rep
abbrev keep : List R := [.ax, .bx, .dx, .si, .r8, .r9, .r10, .r11, .r12, .r13, .r14, .r15, .bp, .f0, .f1, .f2, .f3, .f4]
/-- **`emitRepeat`** writes a repeat of `n` bytes, in its shortest form. -/
theorem run (a : Arch) {n : Nat} (s : St) (hn : s.si = n) (h1 : 1 ≤ n) (h2 : n < 16777216) (lo : W.lo ≤ s.cx) (hi : s.cx + 5 ≤ W.hi)
    (top : W.hi < 281474976710656) (k : ∀ t, Same keep s t → t.cx = s.cx + (repB n).length → Wrote W s.m t.m s.cx (repB n) → P t) :
    Run (code a) W P (code a .start) s := by
  subst hn
  cases a <;>
  · uc; xs; xj c
    · uc; xs; refine .jmp (.ret ?_)
      wrote k, repB_1 (by omega)
    xs; xj c1
    · uc; xs; refine .jmp (.ret ?_)
      wrote k, repB_2 (by omega) (by omega)
    xs; xj c2
    · uc; xs; refine .jmp (.ret ?_)
      wrote k, repB_3 (by omega) (by omega)
    · xs; refine .jmp (.ret ?_)
      wrote k, repB_4 (by omega)
end Rep

/-- A copy of `n` bytes from `off` back, `off` at most 65599, as `emitCopy` writes it: a long one from near is a Copy1 of 18 bytes
and a repeat. -/
def copyB (off n : Nat) : Bytes :=
  if 1024 < off then c2B off n else if n < 274 then c1B off n else c1B off 18 ++ repB (n - 18)
theorem Good.copy {src b : Bytes} {e last n off : Nat} (h : Good src b e last) (h1 : 4 ≤ n) (h2 : n < 16777216) (h3 : e + n ≤ src.length)
    (o0 : 0 < off) (o1 : off ≤ e) (o2 : off < 65600) (m : ∀ i, i < n → src.getD (e + i) 0 = src.getD (e + i - off) 0) :
    Good src (b ++ copyB off n) (e + n) off := by
  unfold copyB; split
  · exact h.c2 h1 h2 h3 (by omega) o1 o2 m
  · split
    · exact h.c1 h1 (by omega) h3 o0 o1 (by omega) m
    · rw [← List.append_assoc, show e + n = e + 18 + (n - 18) by omega]
      refine (h.c1 (n := 18) (by omega) (by omega) (by omega) o0 o1 (by omega) fun i hi => m i (by omega)).rep (by omega) (by omega) (by omega)
        (by omega) fun i hi => ?_
      have := m (18 + i) (by omega)
      rwa [← Nat.add_assoc] at this

namespace Copy12
/-- Where the offset is. -/
@[reducible] def off : Arch → R | .amd64 => .si | .arm64 => .f4
abbrev keep : List R := [.ax, .bx, .dx, .di, .r8, .r9, .r10, .r12, .r13, .r14, .r15, .bp, .f0, .f1, .f2, .f3]
/-- **`emitCopy`** for offsets that a Copy2 can hold. -/
theorem run (a : Arch) {n o : Nat} (s : St) (hn : s.r11 = n) (ho : s.get (off a) = o) (h1 : 4 ≤ n) (h2 : n < 16777216) (o1 : 1 ≤ o) (o2 : o < 65600)
    (lo : W.lo ≤ s.cx) (hi : s.cx + 7 ≤ W.hi) (top : W.hi < 281474976710656)
    (k : ∀ t, Same keep s t → t.cx = s.cx + (copyB o n).length → Wrote W s.m t.m s.cx (copyB o n) → P t) :
    Run (code a) W P (code a .start) s := by
  subst hn
  cases a <;> dsimp only [off, St.get] at ho <;> subst ho <;>
  · uc; xs; xj c
    · have k := k; rw [copyB, ite_eq_left (by omega)] at k
      uc; xs; xj c1
      · uc; xs; refine .jmp (.ret ?_)
        wrote k, c2B_1 (by omega)
      xs; xj c2
      · uc; xs; refine .jmp (.ret ?_)
        wrote k, c2B_2 (by omega) (by omega)
      xs; xj c3
      · uc; xs; refine .jmp (.ret ?_)
        wrote k, c2B_3 (by omega) (by omega)
      · xs; refine .jmp (.ret ?_)
        wrote k, c2B_4 (by omega)
    have k := k; rw [copyB, ite_eq_right (by omega)] at k
    xs; xj c1
    · uc; xs; xj c2
      · rw [ite_eq_right (by omega), c1B_1 (by omega) (by omega) (by omega) (by omega)] at k
        uc; xs; xj c3
        · uc; xs; refine .jmp (.ret ?_)
          wrote k, repB_2 (by omega) (by omega)
        xs; xj c4
        · uc; xs; refine .jmp (.ret ?_)
          wrote k, repB_3 (by omega) (by omega)
        · xs; refine .jmp (.ret ?_)
          wrote k, repB_4 (by omega)
      · rw [ite_eq_left (by omega)] at k
        xs; refine .jmp (.ret ?_)
        wrote k, c1B_2 (by omega) (by omega) (by omega)
    · rw [ite_eq_left (by omega)] at k
      xs; refine .jmp (.ret ?_)
      wrote k, c1B_1 (by omega) (by omega) (by omega) (by omega)
end Copy12
end Minlz.Encode
