import Minlz.Simd.Env
/-! The output of a block whose dictionary's content is in a buffer of its own. Position `i` of the output is in the content if `i < cl`, and in `dst`
from there on. `vw` is memory by those positions, so that what is known of operations on an output in one piece holds of it. Without a content, `cl` is 0. -/
namespace Minlz.Simd
open Minlz.Asm

/-! ### What is only read -/
/-- The buffers that may only be read are as they were. -/
def Still (W : World) (m0 m : Nat → Byte) : Prop := ∀ a w i, W.ro a w → i < w → m (a + i) = m0 (a + i)
section
variable {W : World} {A : Adrs} {N : Nat} {F : Pos} {m0 m m1 : Nat → Byte}
theorem Env.still (E : Env W A N F) (k : Kept W m0 m) : Still W m0 m := fun _ _ _ h hi => E.byte k h hi
theorem Still.byte (k : Still W m0 m) {a w i : Nat} (h : W.ro a w) (hi : i < w) : m (a + i) = m0 (a + i) := k a w i h hi
theorem Still.le (k : Still W m0 m) {a w : Nat} (h : W.ro a w) : le m a w = le m0 a w := le_congr fun j hj => k a w j h hj
theorem Still.ag (k : Still W m0 m) (E : Env W A N F) {G : Nat → Byte} {D e q : Nat} (h : Ag m m1 G D e q) (l : W.lo ≤ D) (l' : e ≤ W.hi) : Still W m0 m1 := fun a w i r hi => by
  have := E.sep a w r (by omega); exact (h.same _ (by omega)).trans (k a w i r hi)
theorem Still.trans (k : Still W m0 m) (h : Still W m m1) : Still W m0 m1 := fun a w i r hi => (h a w i r hi).trans (k a w i r hi)
theorem Still.start : Still W m0 m0 := fun _ _ _ _ _ => rfl
/-- What a load of literals from `x` on has, for `a`. Nothing is added to them after the first 32. -/
theorem lit_at {c : Chunk} {p : Pos} {B x a j q : Nat} {m m1 G : Nat → Byte} (E : Env W A N F) (H : A.Has m0 c) (ks : Still W m0 m) (far : ∀ j, 32 ≤ j → G (B + p.len + j) = c.lits (p.lit + j))
    (hP : Ag m m1 G (B + p.len) W.hi q) (l : W.lo ≤ B + p.len) (hj : j < 32) (h1 : A.lit + p.lit + 32 ≤ x) (h2 : x + 32 ≤ A.lit + F.lit + 64) (h3 : a + (A.lit + p.lit) = x + (B + p.len)) :
    m1 (x + j) = G (a + j) := by
  obtain ⟨i, rfl⟩ : ∃ i, x = A.lit + p.lit + i := ⟨x - (A.lit + p.lit), by omega⟩
  rw [(ks.ag E hP l (Nat.le_refl _)).byte (E.lit _ 32 (by omega) h2) hj, show a + j = B + p.len + (i + j) by omega, far _ (by omega), show A.lit + p.lit + i + j = A.lit + (p.lit + (i + j)) by omega, H.lit]
end

/-- The same world, but with the output from `B` on. If the output begins with a content that is elsewhere, that is where `dst` would begin with it. -/
@[reducible] def _root_.Minlz.Asm.World.at (W : World) (B : Nat) : World := { W with lo := B }
/-- The world by positions. After the output comes `st`. -/
@[reducible] def _root_.Minlz.Asm.World.virt (W : World) (cl : Nat) : World :=
  { W with lo := 0, hi := W.hi - W.lo + cl, tlo := W.hi - W.lo + cl, thi := W.hi - W.lo + cl + 32 }
/-- Memory by positions: the content is at `ct`. -/
def vw (W : World) (cl ct : Nat) (m : Nat → Byte) (a : Nat) : Byte :=
  if a < cl then m (ct + a) else if a < W.hi - W.lo + cl then m (W.lo + (a - cl)) else
  if a < W.hi - W.lo + cl + 32 then m (W.tlo + (a - (W.hi - W.lo + cl))) else 0

/-- Where things are: `st` is apart from `dst`, and the content from both. -/
structure Lies (W : World) (cl ct : Nat) : Prop where
  st : W.thi = W.tlo + 32
  dst : W.lo ≤ W.hi
  apart : W.hi ≤ W.tlo ∨ W.thi ≤ W.lo
  cd : cl = 0 ∨ ct + cl ≤ W.lo ∨ W.hi ≤ ct
  cs : cl = 0 ∨ ct + cl ≤ W.tlo ∨ W.thi ≤ ct

variable {W : World} {cl ct B : Nat} {m m1 m2 : Nat → Byte}

theorem vw_cont {i : Nat} (h : i < cl) : vw W cl ct m i = m (ct + i) := ite_eq_left h
theorem vw_dst {i : Nat} (hB : B + cl = W.lo) (h : cl ≤ i) (h' : B + i < W.hi) : vw W cl ct m i = m (B + i) := by
  unfold vw; rw [ite_eq_right (by omega), ite_eq_left (by omega)]; congr 1; omega
theorem vw_st {i : Nat} (h : i < 32) : vw W cl ct m (W.hi - W.lo + cl + i) = m (W.tlo + i) := by
  unfold vw; rw [ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_left (by omega)]; congr 1; omega
theorem vw_le {k w : Nat} (h : k + w ≤ 32) : le (vw W cl ct m) ((W.virt cl).tlo + k) w = le m (W.tlo + k) w :=
  le_congr fun j hj => by rw [Nat.add_assoc, vw_st (by omega), Nat.add_assoc]
theorem vw_bad : bad (W.virt cl) (vw W cl ct m) = bad W m := vw_le (by decide)

/-- Memory that is the same but in `dst` from position `p` on. -/
theorem vw_same {p : Nat} (L : Lies W cl ct) (hB : B + cl = W.lo) (hp : cl ≤ p) (h : ∀ i, ¬ (B + p ≤ i ∧ i < W.hi) → m1 i = m i) {i : Nat} (hi : i < p ∨ W.hi - W.lo + cl ≤ i) :
    vw W cl ct m1 i = vw W cl ct m i := by
  obtain ⟨st, d, a, c, s⟩ := L
  unfold vw
  split
  · exact h _ (by omega)
  · split
    · exact h _ (by omega)
    · split
      · exact h _ (by omega)
      · rfl
theorem _root_.Minlz.Asm.Ag.vw {G G' : Nat → Byte} {p q : Nat} (h : Ag m m1 G (B + p) W.hi q) (L : Lies W cl ct) (hB : B + cl = W.lo) (hp : cl ≤ p) (hq : q ≤ W.hi)
    (hG : ∀ i, p ≤ i → B + i < q → G (B + i) = G' i) : Ag (vw W cl ct m) (vw W cl ct m1) G' (0 + p) (W.virt cl).hi (q - B) := by
  have := L.dst
  refine ⟨fun i a b => ?_, fun i hi => vw_same L hB hp h.same (by dsimp only at hi; omega)⟩
  rw [vw_dst hB (by omega) (by omega), h.new _ (by omega) (by omega)]; exact hG i (by omega) (by omega)
theorem Agb.vw {b : Prop} {G G' : Nat → Byte} {p q : Nat} (h : Agb b m m1 G (B + p) W.hi q) (L : Lies W cl ct) (hB : B + cl = W.lo) (hp : cl ≤ p) (h0 : B + p ≤ W.hi) (hq : q ≤ W.hi)
    (hG : ∀ i, p ≤ i → B + i < q → G (B + i) = G' i) : Agb b (vw W cl ct m) (vw W cl ct m1) G' (0 + p) (W.virt cl).hi (q - B) := by
  refine ⟨?_, fun x => (h.2 x).vw L hB hp hq hG⟩
  have := h.1.vw (G' := G') L hB hp h0 fun i a b => by omega
  exact this.to (by omega)

/-- A store to `st`. -/
theorem vw_put {k : Nat} {v : Nat → Byte} (L : Lies W cl ct) (h : k + 8 ≤ 32) : vw W cl ct (put m (W.tlo + k) 8 v) = put (vw W cl ct m) ((W.virt cl).tlo + k) 8 v := by
  obtain ⟨st, d, a, c, s⟩ := L
  funext i
  simp only [vw, put]
  by_cases h1 : i < cl
  · rw [ite_eq_left h1, ite_eq_left h1, ite_eq_right (by omega), ite_eq_right (by omega)]
  · rw [ite_eq_right h1, ite_eq_right h1]
    by_cases h2 : i < W.hi - W.lo + cl
    · rw [ite_eq_left h2, ite_eq_left h2, ite_eq_right (by omega), ite_eq_right (by omega)]
    · rw [ite_eq_right h2, ite_eq_right h2]
      by_cases h3 : i < W.hi - W.lo + cl + 32
      · rw [ite_eq_left h3, ite_eq_left h3]
        by_cases h4 : W.hi - W.lo + cl + k ≤ i ∧ i < W.hi - W.lo + cl + k + 8
        · rw [ite_eq_left (by omega), ite_eq_left h4]; congr 1; omega
        · rw [ite_eq_right (by omega), ite_eq_right h4]
      · rw [ite_eq_right h3, ite_eq_right h3, ite_eq_right (by omega)]

/-- By positions, nothing outside the output and `st` can change. -/
theorem vw_kept : Kept (W.virt cl) (vw W cl ct m) (vw W cl ct m1) := fun a x y => by
  dsimp only at x y
  unfold vw; rw [ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_right (by omega)]

/-! ### What is read before a copy -/
/-- `w` bytes of the output from position `i` on, that are all in the content. -/
theorem vw_in {i w j : Nat} (h : i + w ≤ cl) (hj : j < w) : m (ct + i + j) = vw W cl ct m (i + j) := by rw [vw_cont (by omega), Nat.add_assoc]
/-- 32 bytes that begin in the content and go on in `dst`, as the code puts them together. -/
theorem vw_cross {i n j : Nat} (hc : i + n = cl) (hd : W.lo + 32 ≤ W.hi) (hj : j < 32) :
    (if n ≤ j then m (W.lo + (j - n)) else m (ct + i + j)) = vw W cl ct m (i + j) := by
  split
  · unfold vw; rw [ite_eq_right (by omega), ite_eq_left (by omega)]; congr 2; omega
  · rw [vw_cont (by omega), Nat.add_assoc]
/-- What the literals should be, by address. -/
abbrev litv (W : World) (cl ct B : Nat) (c : Chunk) (p : Pos) (m : Nat → Byte) (a : Nat) : Byte := lit (W.virt cl) c p (vw W cl ct m) (a - B)
/-- And the match of an operation, that begins at `D` and copies from `r` back. -/
abbrev copv (W : World) (cl ct B D r : Nat) (m : Nat → Byte) (a : Nat) : Byte := spec (vw W cl ct m) (0 + D) r (a - B)
theorem litv_far {c : Chunk} {p : Pos} {j : Nat} (h : 32 ≤ j) : litv W cl ct B c p m (B + p.len + j) = c.lits (p.lit + j) := by
  show lit (W.virt cl) c p _ _ = _
  rw [lit_far (by dsimp only; omega)]; congr 2; dsimp only; omega
/-- Byte `j` of a copy, by where it is in the output before. -/
theorem copv_mod {D r j : Nat} (h0 : 0 < r) (h : r ≤ D) : copv W cl ct B D r m (B + D + j) = vw W cl ct m (D - r + j % r) := by
  show spec _ _ _ _ = _
  rw [show B + D + j - B = 0 + D + j by omega, spec_mod h0 (by omega), Nat.zero_add]
/-- With all of the output in `dst`, it is the copy in memory. -/
theorem copv_dst {D r j : Nat} (hB : B + cl = W.lo) (h0 : 0 < r) (h : r ≤ D) (hc : cl ≤ D - r) (hD : B + D ≤ W.hi) : copv W cl ct B D r m (B + D + j) = spec m (B + D) r (B + D + j) := by
  have := Nat.mod_lt j h0
  rw [copv_mod h0 h, vw_dst hB (by omega) (by omega), spec_mod h0 (by omega)]; congr 1; omega
end Minlz.Simd
