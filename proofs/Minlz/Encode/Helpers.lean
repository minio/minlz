import Minlz.Embed
import Minlz.Encode.AMD64.HelperCode
import Minlz.Encode.Rep
import Minlz.Encode.MatchLen
/-! The functions of amd64 that write one operation, or compare two buffers, for the encoders in Go. avo prints them from the same templates as the routines in
the encoders, but they also count the bytes that they write, which is their result. -/
namespace Minlz.Encode.Helper
open Minlz.Asm
set_option maxHeartbeats 8000000
variable {W : World} {D L n k off : Nat}

theorem len_lit : (litB n).length ≤ 4 := by unfold litB lenX width; (repeat' split) <;> simp [bytesOf]
theorem len_c2 : 3 ≤ (c2B off n).length := by simp [c2B, bytesOf]
/-- What a function leaves that has written `cs`: how many bytes they are, and no other change in front of the end of `dst`. -/
def Put (W : World) (m : Nat → Byte) (D : Nat) (cs : Bytes) (t : St) : Prop := t.rt = cs.length ∧ Wrote W m t.m D cs
/-- The end of a function that has written the bytes that `e` gives. -/
macro "put" e:term : tactic => `(tactic|
  (rw [$e:term]; refine .jmp ?_; uc; xs
   refine .ret ⟨by simp only [List.length_append, bytesOf_length], ⟨?_, by same_mem⟩⟩
   repeat' refine Has.app ?_ ?_
   all_goals has))
/-- The room that is left, for the bytes that `e` gives. -/
macro "room" h:ident e:term : tactic => `(tactic| (rw [$e:term] at $h:ident; simp only [List.length_append, bytesOf_length] at $h:ident))

namespace EmitRepeat
/-- **`emitRepeat`** writes a repeat of `n` bytes, in its shortest form. -/
theorem run (s : St) (a0 : W.args 0 = D) (a3 : W.args 3 = n) (h1 : 1 ≤ n) (h2 : n < 16777216) (lo : W.lo ≤ D) (hi : D + ((repB n).length + 1) ≤ W.hi)
    (top : W.hi < 281474976710656) : Run code W (Put W s.m D (repB n)) (code .entry) s := by
  subst a0 a3
  uc; xs; xj c
  · room hi (repB_1 (by omega))
    uc; xs; put (repB_1 (by omega))
  xs; xj c1
  · room hi (repB_2 (by omega) (by omega))
    uc; xs; put (repB_2 (by omega) (by omega))
  xs; xj c2
  · room hi (repB_3 (by omega) (by omega))
    uc; xs; put (repB_3 (by omega) (by omega))
  · room hi (repB_4 (by omega))
    xs; put (repB_4 (by omega))
end EmitRepeat

namespace EmitCopy
/-- **`emitCopy`** writes a copy of `n` bytes from `off` back. -/
theorem run (s : St) (a0 : W.args 0 = D) (a3 : W.args 3 = off) (a4 : W.args 4 = n) (h1 : 4 ≤ n) (h2 : n < 16777216) (o1 : 1 ≤ off) (o2 : off < 2162688)
    (lo : W.lo ≤ D) (hi : D + ((copyB off n).length + 1) ≤ W.hi) (top : W.hi < 281474976710656) : Run code W (Put W s.m D (copyB off n)) (code .entry) s := by
  subst a0 a3 a4
  uc; xs; xj c
  · rw [copyB, ite_eq_right (by omega)] at hi ⊢
    uc; xs; xj c1
    · rw [ite_eq_left (by omega)] at hi ⊢
      have := len_c2 (off := W.args 3) (n := W.args 4)
      uc; xs; xj c2
      · room hi (c2B_1 (by omega))
        uc; xs; put (c2B_1 (by omega))
      xs; xj c3
      · room hi (c2B_2 (by omega) (by omega))
        uc; xs; put (c2B_2 (by omega) (by omega))
      xs; xj c4
      · room hi (c2B_3 (by omega) (by omega))
        uc; xs; put (c2B_3 (by omega) (by omega))
      · room hi (c2B_4 (by omega))
        xs; put (c2B_4 (by omega))
    rw [ite_eq_right (by omega)] at hi ⊢
    xs; xj c2
    · uc; xs; xj c3
      · rw [ite_eq_right (by omega), c1B_1 (by omega) (by omega) (by omega) (by omega)] at hi ⊢
        rw [List.length_append, bytesOf_length] at hi
        uc; xs; xj c4
        · room hi (repB_2 (by omega) (by omega))
          uc; xs; put (repB_2 (by omega) (by omega))
        xs; xj c5
        · room hi (repB_3 (by omega) (by omega))
          uc; xs; put (repB_3 (by omega) (by omega))
        · room hi (repB_4 (by omega))
          xs; put (repB_4 (by omega))
      · rw [ite_eq_left (by omega)] at hi ⊢
        room hi (c1B_2 (by omega) (by omega) (by omega))
        xs; put (c1B_2 (by omega) (by omega) (by omega))
    · rw [ite_eq_left (by omega)] at hi ⊢
      room hi (c1B_1 (by omega) (by omega) (by omega) (by omega))
      xs; put (c1B_1 (by omega) (by omega) (by omega) (by omega))
  · rw [copyB, ite_eq_left (by omega)] at hi ⊢
    xf hg; rw [← hg] at hi ⊢; xj c1
    · room hi (c3B_1 (by omega))
      uc; xs; rw [or_add (by omega) (by omega) (by omega)]; put (c3B_1 (by omega))
    xs; xj c2
    · room hi (c3B_2 (by omega) (by omega))
      uc; xs; put (c3B_2 (by omega) (by omega))
    xs; xj c3
    · room hi (c3B_3 (by omega) (by omega))
      uc; xs; put (c3B_3 (by omega) (by omega))
    · room hi (c3B_4 (by omega))
      xs; put (c3B_4 (by omega))
end EmitCopy

/-! ### With literals -/
/-- Literals after what is written. -/
theorem _root_.Minlz.Encode.Wrote.lits {m m1 m2 : Nat → Byte} {hs : Bytes} (h : Wrote W m m1 D hs) (c : Cpd W m1 m2 (D + hs.length) L n) (lo : W.lo ≤ D)
    (hi : D + hs.length + n ≤ W.hi) (ap : L + n ≤ W.lo ∨ W.hi ≤ L) : Wrote W m m2 D (hs ++ stretch m L n) := by
  refine h.app ⟨fun j hj => ?_, fun i hi => ?_⟩ (by omega)
  · rw [stretch_length] at hj; rw [c.new j hj, stretch_getD hj]; exact h.same _ (by omega)
  · by_cases q : W.lo ≤ i ∧ i < W.hi
    · exact c.old i q.1 (by omega)
    · exact c.keep i q
set_option hygiene false in
/-- The rest of a block that copies a few literals, whose `Cp` is `c`, with `m` as the memory in front. `k` is what is wanted then. -/
macro "short_move" m:term "," c:term "," k:term : tactic => `(tactic|
  (have c := $c; have k := $k
   have hP := c.start $m
   have rd := c.rds
   obtain ⟨lo, hi, n0, nw, _, off, top⟩ := c
   try dsimp only at *
   xm
   refine .jmp (k _ (by same) (Cpd.of hP lo hi fun i a b => ?_))
   omega))

namespace EmitCopyLits3
/-- After the literals: the result. -/
theorem fin {m : Nat → Byte} {t : St} {cs : Bytes} (bx : t.bx + t.si = cs.length) (small : cs.length < W64) (w : Wrote W m t.m D cs) :
    Run code W (Put W m D cs) (code .emitcopy3_lits_end) t := by
  uc; xs
  exact .ret ⟨by dsimp only; omega, w⟩
/-- The literals. -/
theorem lits {m : Nat → Byte} {t : St} {hs : Bytes} (a3 : W.args 3 = L) (hk : t.si = k) (k1 : 1 ≤ k) (k3 : k ≤ 3) (bx : t.bx = hs.length) (ax : t.ax = D + hs.length)
    (w : Wrote W m t.m D hs) (lo : W.lo ≤ D) (hi : D + hs.length + k ≤ W.hi) (src : W.slo ≤ L ∧ L + k ≤ W.shi) (ap : L + k ≤ W.lo ∨ W.hi ≤ L)
    (top : W.hi < 281474976710656 ∧ W.shi < 281474976710656) : Run code W (Put W m D (hs ++ stretch m L k)) (code .gen_emit_copy_lits_copylits) t := by
  subst a3 hk
  have q : ∀ u : St, Same [.bx, .si] t u → Cpd W t.m u.m t.ax (W.args 3) t.si → Run code W (Put W m D (hs ++ stretch m (W.args 3) t.si)) (code .emitcopy3_lits_end) u := by
    rintro u ⟨e1, e2, -⟩ c
    dsimp only [St.get] at e1 e2; rw [ax] at c
    exact fin (by rw [List.length_append, stretch_length]; omega) (by rw [List.length_append, stretch_length]; omega) (w.lits c lo hi ap)
  have c : Cp W t.ax (W.args 3) t.si t.si := ⟨by omega, by omega, by omega, by omega, by omega, by omega, by omega⟩
  uc; xs; xj c1
  · uc; short_move t.m, c, q
  · short_move t.m, c, q
/-- **`emitCopyLits3`** writes `k` literals and a copy of `n` bytes from `off` back, as one operation. -/
theorem run (s : St) (a0 : W.args 0 = D) (a3 : W.args 3 = L) (a4 : W.args 4 = k) (a6 : W.args 6 = off) (a7 : W.args 7 = n) (k1 : 1 ≤ k) (k3 : k ≤ 3) (h1 : 4 ≤ n)
    (h2 : n < 16777216) (o1 : 65536 ≤ off) (o2 : off < 2162688) (lo : W.lo ≤ D) (hi : D + ((c3B k off n).length + k + 1) ≤ W.hi)
    (src : W.slo ≤ L ∧ L + k ≤ W.shi) (ap : L + k ≤ W.lo ∨ W.hi ≤ L) (top : W.hi < 281474976710656 ∧ W.shi < 281474976710656) :
    Run code W (Put W s.m D (c3B k off n ++ stretch s.m L k)) (code .entry) s := by
  subst a0 a4 a6 a7
  have go : ∀ {t : St} {hs : Bytes}, c3B (W.args 4) (W.args 6) (W.args 7) = hs → t.si = W.args 4 → t.bx = hs.length → t.ax = W.args 0 + hs.length → Wrote W s.m t.m (W.args 0) hs →
      Run code W (Put W s.m (W.args 0) (c3B (W.args 4) (W.args 6) (W.args 7) ++ stretch s.m L (W.args 4))) (code .gen_emit_copy_lits_copylits) t := by
    intro t hs e e1 e2 e3 w
    rw [e] at hi ⊢
    exact lits a3 e1 k1 k3 e2 e3 w lo (by omega) src ap top
  uc; xf hg; rename_i g; rw [← hg] at hi go ⊢; xj c1
  · have e := c3B_1 (k := W.args 4) (g := g) (n := W.args 7) (by omega)
    have hi' := hi; room hi' e
    uc; xs; rw [or_add (by omega) (by omega) (by omega)]
    refine .jmp (go e rfl (by simp only [bytesOf_length]) (by simp only [bytesOf_length]) ⟨?_, by same_mem⟩); has
  xs; xj c2
  · have e := c3B_2 (k := W.args 4) (g := g) (n := W.args 7) (by omega) (by omega)
    have hi' := hi; room hi' e
    uc; xs
    refine .jmp (go e rfl (by simp only [List.length_append, bytesOf_length]) (by simp only [List.length_append, bytesOf_length]) ⟨.app ?_ ?_, by same_mem⟩) <;> has
  xs; xj c3
  · have e := c3B_3 (k := W.args 4) (g := g) (n := W.args 7) (by omega) (by omega)
    have hi' := hi; room hi' e
    uc; xs
    refine .jmp (go e rfl (by simp only [List.length_append, bytesOf_length]) (by simp only [List.length_append, bytesOf_length]) ⟨.app ?_ ?_, by same_mem⟩) <;> has
  · have e := c3B_4 (k := W.args 4) (g := g) (n := W.args 7) (by omega)
    have hi' := hi; room hi' e
    xs
    refine .jmp (go e rfl (by simp only [List.length_append, bytesOf_length]) (by simp only [List.length_append, bytesOf_length]) ⟨.app ?_ ?_, by same_mem⟩) <;> has
end EmitCopyLits3
end Minlz.Encode.Helper
