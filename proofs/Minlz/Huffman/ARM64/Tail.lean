import Minlz.Huffman.Env
import Minlz.Huffman.ARM64.Code
/-! The Huffman decoder: the last bytes of a step, fewer than 16, and the copy. -/
namespace Minlz.Huffman.ARM64
open Minlz.Asm
set_option linter.unusedSimpArgs false

/-- One instruction, of which `h` says that it is allowed. -/
macro "xo" h:term : tactic => `(tactic|
  (refine Run.i ?_ ?_
   · run_ok; nw; exact $h
   run_next
   try dsimp only [N.next, St.ldm, St.set, St.get, St.setx, St.getx, List.length_cons, List.length_nil]
   nw))

/-- A jump on a bit of a register, as two goals. -/
macro "xb" h:ident : tactic => `(tactic| (xj $h <;> simp only [Nat.reducePow, beq_iff_eq, beq_false, Bool.not_eq_true', Bool.not_eq_false', decide_eq_false_iff_not, decide_eq_true_eq] at $h:ident))

variable {W : World} {A : Adrs} {P : Prog} {n k : Nat} {m : Nat → Byte} {Q : St → Prop} {a c z : Nat} {f : Nat → Byte}

/-- What comes after a step that leaves `z` bytes at `a`. -/
abbrev Goes (W : World) (Q : St → Prop) (A : Adrs) (P : Prog) (n k : Nat) (m' : Nat → Byte) : Prop :=
  ∀ u, Fixed A P n k u → u.m = m' → Run code W Q (code .advance) u

/-- The bytes `f` are stored up to `c`, where `r` are left, of which the next ones are in `r8`. -/
structure Left (A : Adrs) (P : Prog) (n k : Nat) (m : Nat → Byte) (a c z w : Nat) (f : Nat → Byte) (s : St) : Prop where
  F : Fixed A P n k s
  ax : s.ax = a + c
  g0 : c + s.g 0 % w = z
  r8 : ∀ j, j < s.g 0 % w → byteOf s.r8 j = f (c + j)
  m : s.m = put m a c f

theorem byteOf_shr {v i j : Nat} : byteOf (v / 256 ^ i) j = byteOf v (i + j) := by
  simp only [byteOf, Nat.div_div_eq_div_mul, ← Nat.pow_add]

theorem tailst1_ok (O : Out W a z) (hi : a + z < 281474976710656) (g : Goes W Q A P n k (put m a z f)) {s : St} (L : Left A P n k m a c z 2 f s) : Run code W Q (code .tailst1) s := by
  obtain ⟨F, ax, g0, r8, hm⟩ := L
  uc; xj h
  · exact g _ F (by rw [hm, show c = z by omega])
  · xo (O.wr (a := s.ax) (w := 1) (by omega) (by omega) (by decide))
    refine .jmp (g _ ⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩ ?_)
    rw [hm, ax, put_app fun x hx => r8 x (by omega), show c + 1 = z by omega]
theorem tailst2_ok (O : Out W a z) (hi : a + z < 281474976710656) (g : Goes W Q A P n k (put m a z f)) {s : St} (L : Left A P n k m a c z 4 f s) : Run code W Q (code .tailst2) s := by
  obtain ⟨F, ax, g0, r8, hm⟩ := L
  uc; xb h
  · exact tailst1_ok O hi g ⟨F, ax, by omega, fun j hj => r8 j (by omega), hm⟩
  · xo (O.wr (a := s.ax) (w := 2) (by omega) (by omega) (by decide))
    x1
    refine .jmp (tailst1_ok (c := c + 2) O hi g ⟨⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩, by dsimp only; omega, by dsimp only; omega, fun j hj => ?_, ?_⟩)
    · dsimp only at hj ⊢; rw [show 65536 = 256 ^ 2 from rfl, byteOf_shr, r8 _ (by omega), Nat.add_assoc]
    · dsimp only; rw [hm, ax, put_app fun x hx => r8 x (by omega)]
theorem tailst4_ok (O : Out W a z) (hi : a + z < 281474976710656) (g : Goes W Q A P n k (put m a z f)) {s : St} (L : Left A P n k m a c z 8 f s) : Run code W Q (code .tailst4) s := by
  obtain ⟨F, ax, g0, r8, hm⟩ := L
  uc; xb h
  · exact tailst2_ok O hi g ⟨F, ax, by omega, fun j hj => r8 j (by omega), hm⟩
  · xo (O.wr (a := s.ax) (w := 4) (by omega) (by omega) (by decide))
    x1
    refine .jmp (tailst2_ok (c := c + 4) O hi g ⟨⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩, by dsimp only; omega, by dsimp only; omega, fun j hj => ?_, ?_⟩)
    · dsimp only at hj ⊢; rw [show 4294967296 = 256 ^ 4 from rfl, byteOf_shr, r8 _ (by omega), Nat.add_assoc]
    · dsimp only; rw [hm, ax, put_app fun x hx => r8 x (by omega)]
/-- The last values of a step, which are in `x3`. -/
theorem tailstore_ok (O : Out W a z) (hi : a + z < 281474976710656) (g : Goes W Q A P n k (put m a z f)) {s : St} (F : Fixed A P n k s) (ax : s.ax = a + c)
    (g0 : c + s.g 0 = z) (lt : s.g 0 < 16) (x3 : ∀ j, j < s.g 0 → s.x3 j = f (c + j)) (hm : s.m = put m a c f) : Run code W Q (code .tailstore) s := by
  have l0 : ∀ j, j < 8 → byteOf (lane 8 s.x3 0) j = s.x3 j := fun j hj => by rw [lane, byte_le _ _ hj]; congr 1; omega
  have l1 : ∀ j, j < 8 → byteOf (lane 8 s.x3 1) j = s.x3 (8 + j) := fun j hj => by rw [lane, byte_le _ _ hj]
  uc; x1; xb h
  · exact tailst4_ok O hi g ⟨⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩, ax, by dsimp only; omega, fun j hj => (l0 j (by omega)).trans (x3 j (by dsimp only at hj; omega)), hm⟩
  · xo (O.wr (a := s.ax) (w := 8) (by omega) (by omega) (by decide))
    x1
    refine .jmp (tailst4_ok (c := c + 8) O hi g ⟨⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩, by dsimp only; omega, by dsimp only; omega, fun j hj => ?_, ?_⟩)
    · dsimp only at hj ⊢; rw [l1 j (by omega), x3 _ (by omega), Nat.add_assoc]
    · dsimp only; rw [hm, ax, put_app fun x hx => (l0 x hx).trans (x3 x (by omega))]
end Minlz.Huffman.ARM64
