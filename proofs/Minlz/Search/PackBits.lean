import Minlz.Embed
import Minlz.Search.Code
import Minlz.TCB.SearchTable
import Minlz.Huffman.ARM64.Partition
import Minlz.Huffman.AMD64.Tac
/-! `packBits`, which makes a bit of each byte of a table. The bitmap is the one that the Huffman encoder's splits make for the threshold 0. -/
namespace Minlz.Search
open Minlz.Asm Minlz.Huffman
set_option linter.unusedSimpArgs false
variable {W : World} {m m0 : Nat → Byte} {D S n k z : Nat}

/-- What each of the three is given: `n` entries at `S`, a multiple of `w`, and `n / 8` bytes at `D`. -/
structure In (W : World) (m0 : Nat → Byte) (D S n w : Nat) : Prop where
  arg : W.args 0 = D ∧ W.args 3 = S ∧ W.args 4 = n
  dst : W.lo = D ∧ W.hi = D + n / 8
  top : D + n / 8 < 281474976710656 ∧ S + n < 281474976710656
  src : ∀ a w, S ≤ a → a + w ≤ S + n → W.ro a w
  apart : D + n / 8 ≤ S ∨ S + n ≤ D
  whole : n % w = 0
  val : Entries (fun i => m0 (S + i)) n
abbrev Left (m0 : Nat → Byte) (D S n : Nat) (m : Nat → Byte) : Prop := Bits (fun i => m0 (S + i)) (fun i => m (D + i)) n

/-- The first `k` entries are packed. -/
structure Upto (m0 : Nat → Byte) (D S n k : Nat) (m : Nat → Byte) : Prop where
  bits : Marked 0 (fun i => m0 (S + i)) D m k
  src : ∀ j, j < n → m (S + j) = m0 (S + j)
  k8 : k % 8 = 0
theorem Upto.zero : Upto m0 D S n 0 m0 := ⟨fun _ h => absurd h (Nat.not_lt_zero _), fun _ _ => rfl, rfl⟩
theorem Upto.more (U : Upto m0 D S n k m) (ap : D + n / 8 ≤ S ∨ S + n ≤ D) (hz : z % 8 = 0) (hk : k + z ≤ n) {a k' : Nat} (ha : a = D + k / 8) (hk' : k' = k + z) {V : Nat → Byte}
    (v : ∀ i, i < z / 8 → V i = marks 0 (fun i => m0 (S + i)) (k / 8 + i)) : Upto m0 D S n k' (put m a (z / 8) V) := by
  subst ha hk'
  have k8 := U.k8
  exact ⟨put_vals v ▸ U.bits.more k8 hz, fun j hj => by rw [put_out (by omega)]; exact U.src j hj, by omega⟩
theorem Upto.done (U : Upto m0 D S n n m) (val : Entries (fun i => m0 (S + i)) n) : Left m0 D S n m := fun i hi => by
  have k8 := U.k8
  have b := marks_bit (thr := 0) (r := fun i => m0 (S + i)) (j := i)
  unfold bit at b
  dsimp only; rw [U.bits (i / 8) (by omega), b]
  have e : ∀ y : Byte, y = 0 ∨ y = 255 → (if 0 < y.toNat then 1 else 0) = if y = 255 then 1 else 0 := by rintro _ (rfl | rfl) <;> decide
  exact e _ (val i hi)

/-! ### amd64: the top bits of a vector -/
/-- The top bits of `z` entries are what the bitmap has for them. -/
theorem tops {y r : Nat → Byte} : ∀ {z : Nat}, (∀ j, j < z → y j = r (k + j)) → (∀ j, j < z → r (k + j) = 0 ∨ r (k + j) = 255) → sum (fun i => (y i).toNat / 128 * 2 ^ i) z = group 0 r k z
  | 0, _, _ => rfl
  | z + 1, h, v => by
    have i := tops (z := z) (fun j hj => h j (by omega)) fun j hj => v j (by omega)
    unfold group at i ⊢
    rw [sum, sum, i, h z (by omega)]
    rcases v z (by omega) with e | e <;> rw [e]
    · simp
    · simp
section
variable {Lab : Type} {code : Lab → List (Ln Lab)} {Q : St → Prop} {c : List (Ln Lab)} {s : St} {x : X} {d : R} {a : Adr} {w : Nat}
/-! A load, the top bits of what was loaded, and their store. What each leaves is a new name with what is known of it, so that the state stays small. -/
theorem ldx_ok (U : Upto m0 D S n k s.m) (src : ∀ a w, S ≤ a → a + w ≤ S + n → W.ro a w) (i : Nat) (h : s.ea a = S + i) (hi : i + 16 ≤ n)
    (g : ∀ Y : Nat → Byte, (∀ j, j < 16 → Y j = m0 (S + (i + j))) → Run code W Q c (s.setx x Y)) : Run code W Q (.i (.ldx x a) :: c) s :=
  .i (.inr (.inr (src _ _ (by omega) (by omega)))) (g _ fun j hj => by rw [h, Nat.add_assoc]; exact U.src _ (by omega))
theorem ldy_ok (U : Upto m0 D S n k s.m) (src : ∀ a w, S ≤ a → a + w ≤ S + n → W.ro a w) (i : Nat) (h : s.ea a = S + i) (hi : i + 32 ≤ n)
    (g : ∀ Y : Nat → Byte, (∀ j, j < 32 → Y j = m0 (S + (i + j))) → Run code W Q c (s.setx x Y)) : Run code W Q (.i (.ldy x a) :: c) s :=
  .i (.inr (.inr (src _ _ (by omega) (by omega)))) (g _ fun j hj => by rw [h, Nat.add_assoc]; exact U.src _ (by omega))
theorem maskx_ok (val : Entries (fun i => m0 (S + i)) n) (i : Nat) (h : ∀ j, j < 16 → s.getx x j = m0 (S + (i + j))) (hi : i + 16 ≤ n)
    (g : ∀ v, v = group 0 (fun i => m0 (S + i)) i 16 → Run code W Q c (s.set d v)) : Run code W Q (.i (.avx2 (.mask d x)) :: c) s :=
  .i trivial (g _ (tops (r := fun i => m0 (S + i)) h fun j hj => val _ (by omega)))
theorem masky_ok (val : Entries (fun i => m0 (S + i)) n) (i : Nat) (h : ∀ j, j < 32 → s.getx x j = m0 (S + (i + j))) (hi : i + 32 ≤ n)
    (g : ∀ v, v = group 0 (fun i => m0 (S + i)) i 32 → Run code W Q c (s.set d v)) : Run code W Q (.i (.mask d x) :: c) s :=
  .i trivial (g _ (tops (r := fun i => m0 (S + i)) h fun j hj => val _ (by omega)))
theorem st_ok (U : Upto m0 D S n k s.m) (ap : D + n / 8 ≤ S ∨ S + n ≤ D) (hw : W.lo = D ∧ W.hi = D + n / 8) (i : Nat) (h : s.get d = group 0 (fun i => m0 (S + i)) i (8 * w)) (hi : i = k)
    (ha : s.ea a = D + k / 8) (hk : k + 8 * w ≤ n) (g : ∀ m, Upto m0 D S n (k + 8 * w) m → Run code W Q c { s with m := m }) : Run code W Q (.i (.st w a d) :: c) s := by
  have k8 := U.k8
  refine .i (.inl (by omega)) (g _ ?_)
  have q := U.more ap (z := 8 * w) (by omega) hk ha rfl (V := byteOf (s.get d)) fun j hj => by rw [h, hi]; exact group_byte k8 (by omega)
  rwa [show 8 * w / 8 = w by omega] at q
end
theorem Upto.at (U : Upto m0 D S n k m) {k' : Nat} (h : k = k') : Upto m0 D S n k' m := h ▸ U

set_option hygiene false in
/-- Three passes over 8 vectors of `z` entries, from entry `k + b` on. -/
macro "ld" i:term : tactic => `(tactic| (
  first
  | refine ldx_ok U src ($i) (by dsimp only [St.ea, St.idx, Sc.mul, St.get]; omega) (by omega) ?_
  | refine ldy_ok U src ($i) (by dsimp only [St.ea, St.idx, Sc.mul, St.get]; omega) (by omega) ?_
  intro Y hY; dsimp only [St.setx]))
set_option hygiene false in
macro "mk" i:term : tactic => `(tactic| (
  first
  | refine maskx_ok val ($i) (by assumption) (by omega) ?_
  | refine masky_ok val ($i) (by assumption) (by omega) ?_
  intro v hv; dsimp only [St.set]))
set_option hygiene false in
macro "pk" i:term : tactic => `(tactic| (
  refine st_ok U ap lohi ($i) (by assumption) (by omega) (by dsimp only [St.ea, St.idx, Sc.mul, St.get]; omega) (by omega) ?_
  intro m' U'; clear U; have U := U'; clear U'; dsimp only))
set_option hygiene false in
macro "pack8" b:num "," z:num : tactic => `(tactic| (
  ld k + ($b + 0 * $z); ld k + ($b + 1 * $z); ld k + ($b + 2 * $z); ld k + ($b + 3 * $z); ld k + ($b + 4 * $z); ld k + ($b + 5 * $z); ld k + ($b + 6 * $z); ld k + ($b + 7 * $z)
  mk k + ($b + 0 * $z); mk k + ($b + 1 * $z); mk k + ($b + 2 * $z); mk k + ($b + 3 * $z); mk k + ($b + 4 * $z); mk k + ($b + 5 * $z); mk k + ($b + 6 * $z); mk k + ($b + 7 * $z)
  pk k + ($b + 0 * $z); pk k + ($b + 1 * $z); pk k + ($b + 2 * $z); pk k + ($b + 3 * $z); pk k + ($b + 4 * $z); pk k + ($b + 5 * $z); pk k + ($b + 6 * $z); pk k + ($b + 7 * $z)))

set_option maxHeartbeats 400000 in
theorem sse2_loop (I : In W m0 D S n 256) : ∀ (μ : Nat) {k : Nat} {s : St}, s.cx = μ → s.di = D + k / 8 → s.si = S + k → k + 256 * s.cx = n → 0 < s.cx → Upto m0 D S n k s.m →
    Run SSE2.code W (fun t => Left m0 D S n t.m) (SSE2.code .sse2loop) s := by
  intro μ
  induction μ with
  | zero => intro k s h _ _ _ p; omega
  | succ μ ih =>
  intro k s hμ di si hk p U
  obtain ⟨-, lohi, top, src, ap, whole, val⟩ := I
  have k8 := U.k8
  uc
  pack8 0, 16
  pack8 128, 16
  iterate 3 y1
  xj c
  · exact ih (k := k + 256) (by dsimp only; omega) (by dsimp only; omega) (by dsimp only; omega) (by dsimp only; omega) (by dsimp only; omega) (U.at (by omega))
  · uc; exact .jmp (.ret ((U.at (by omega)).done val))
theorem sse2_ok (I : In W m0 D S n 256) {s : St} (hs : s.m = m0) : Run SSE2.code W (fun t => Left m0 D S n t.m) (SSE2.code .entry) s := by
  obtain ⟨a0, a3, a4⟩ := I.arg
  have top := I.top; have whole := I.whole
  subst hs
  uc
  iterate 5 y1
  simp only [a0, a3, a4]
  xj c
  · obtain rfl : n = 0 := by omega
    exact .ret (Upto.zero.done I.val)
  · exact .jmp (sse2_loop I _ (k := 0) rfl rfl rfl (by dsimp only; omega) (by dsimp only; omega) .zero)

theorem avx2_loop (I : In W m0 D S n 256) : ∀ (μ : Nat) {k : Nat} {s : St}, s.cx = μ → s.di = D + k / 8 → s.si = S + k → k + 256 * s.cx = n → 0 < s.cx → Upto m0 D S n k s.m →
    Run AVX2.code W (fun t => Left m0 D S n t.m) (AVX2.code .loop) s := by
  intro μ
  induction μ with
  | zero => intro k s h _ _ _ p; omega
  | succ μ ih =>
  intro k s hμ di si hk p U
  obtain ⟨-, lohi, top, src, ap, whole, val⟩ := I
  have k8 := U.k8
  uc
  pack8 0, 32
  iterate 3 y1
  xj c
  · exact ih (k := k + 256) (by dsimp only; omega) (by dsimp only; omega) (by dsimp only; omega) (by dsimp only; omega) (by dsimp only; omega) (U.at (by omega))
  · uc; exact .jmp (.i trivial (.ret ((U.at (by omega)).done val)))
theorem avx2_ok (I : In W m0 D S n 256) {s : St} (hs : s.m = m0) : Run AVX2.code W (fun t => Left m0 D S n t.m) (AVX2.code .entry) s := by
  obtain ⟨a0, a3, a4⟩ := I.arg
  have top := I.top; have whole := I.whole
  subst hs
  uc
  iterate 5 y1
  simp only [a0, a3, a4]
  xj c
  · obtain rfl : n = 0 := by omega
    exact .i trivial (.ret (Upto.zero.done I.val))
  · exact .jmp (avx2_loop I _ (k := 0) rfl rfl rfl (by dsimp only; omega) (by dsimp only; omega) .zero)

/-! ### arm64: sums of neighbouring bytes, of which each has kept one bit -/
open Huffman.ARM64.Partition (addp addp_st addp3 one marks_eq)
/-- The constant with the bits. -/
theorem lit8 {j : Nat} : byteOf 9241421688590303745 (j % 8) = BitVec.ofNat 8 (2 ^ (j % 8)) := by
  have : ∀ t, t < 8 → byteOf 9241421688590303745 t = BitVec.ofNat 8 (2 ^ t) := by decide
  exact this _ (Nat.mod_lt _ (by decide))
/-- One vector at `a`, with the bits. -/
def kept (m v : Nat → Byte) (a j : Nat) : Byte := if j < 16 then Vop.op (fun j => m (a + j)) v .and j else 0
theorem kept_ok {v r : Nat → Byte} {a i j : Nat} (hv : ∀ j, v j = BitVec.ofNat 8 (2 ^ (j % 8))) (hj : j < 16) (e : m (a + j) = r (i + j)) (i8 : i % 8 = 0) (val : r (i + j) = 0 ∨ r (i + j) = 255) :
    kept m v a j = one 0 r (i + j) := by
  unfold kept one; rw [ite_eq_left hj]; dsimp only [Vop.op]
  rw [e, hv, show (i + j) % 8 = j % 8 by omega]
  rcases val with h | h <;> rw [h]
  · exact BitVec.zero_and
  · exact BitVec.allOnes_and
theorem neon_loop (I : In W m0 D S n 128) : ∀ (μ : Nat) {k : Nat} {s : St}, s.dx = μ → s.ax = D + k / 8 → s.cx = S + k → k + 128 * s.dx = n → 0 < s.dx → (∀ j, s.v 25 j = BitVec.ofNat 8 (2 ^ (j % 8))) →
    Upto m0 D S n k s.m → Run NEON.code W (fun t => Left m0 D S n t.m) (NEON.code .loop) s := by
  intro μ
  induction μ with
  | zero => intro k s h _ _ _ p; omega
  | succ μ ih =>
  intro k s hμ ax cx hk p v25 U
  obtain ⟨-, ⟨lo, hi⟩, top, src, ap, whole, val⟩ := I
  have k8 := U.k8
  uc
  xo (.inr (.inr (src _ 64 (by dsimp only [St.get]; omega) (by dsimp only [St.get]; omega))))
  xo (.inr (.inr (src _ 64 (by dsimp only [St.get]; omega) (by dsimp only [St.get]; omega))))
  iterate 8 refine .i trivial ?_
  dsimp only [next, N.next, St.set, St.get, St.setx, St.getx]
  iterate 7 (refine addp_st ?_; dsimp only [St.setx, St.getx])
  simp only [Fin.isValue, Fin.reduceEq, ite_true, ite_false]
  have L : ∀ a, (fun j => if j < 16 then Vop.op (fun j => s.m (a + j)) (s.v 25) .and j else 0) = kept s.m (s.v 25) a := fun _ => rfl
  simp only [L]
  have q : ∀ o a, a = s.cx + o → o % 16 = 0 → o + 16 ≤ 128 → ∀ j, j < 16 → kept s.m (s.v 25) a j = one 0 (fun i => m0 (S + i)) (k + (o + j)) := fun o a ha o16 ho j hj => by
    rw [← Nat.add_assoc]; refine kept_ok v25 hj ?_ (by omega) (val _ (by omega))
    rw [ha, show s.cx + o + j = S + (k + o + j) by omega]; exact U.src _ (by omega)
  refine st1_ok (.inl (by dsimp only [St.get]; omega)) ?_
  dsimp only [St.set, St.get, St.getx]
  generalize hX : addp (addp (addp (kept _ _ _) _) _) _ = X
  have x : ∀ i, i < 128 / 8 → X i = marks 0 (fun i => m0 (S + i)) (k / 8 + i) := fun i hi => by
    have hi : i < 16 := hi
    rw [← hX, marks_eq, show 8 * (k / 8 + i) = k + 8 * i by omega]
    by_cases c : i < 8
    · refine (addp3 (G := fun i => one 0 (fun i => m0 (S + i)) (k + i)) (fun j hj => (q 0 _ rfl rfl (by decide) j hj).trans (by rw [Nat.zero_add])) (q 16 _ (by omega) rfl (by decide)) (q 32 _ (by omega) rfl (by decide)) (q 48 _ (by omega) rfl (by decide)) c).trans ?_
      simp only [Nat.add_assoc]
    · obtain ⟨t, rfl⟩ : ∃ t, i = 8 + t := ⟨i - 8, by omega⟩
      have hi : ∀ X Y : Nat → Byte, addp X Y (8 + t) = addp Y Y t := fun X Y => by
        unfold addp; rw [ite_eq_right (by omega), ite_eq_left (by omega), show 8 + t - 8 = t by omega]
      rw [hi]
      refine (addp3 (G := fun i => one 0 (fun i => m0 (S + i)) (k + (64 + i))) (fun j hj => (q 64 _ (by omega) rfl (by decide) j hj)) (fun j hj => (q 80 _ (by omega) rfl (by decide) j hj).trans (by congr 1; omega))
        (fun j hj => (q 96 _ (by omega) rfl (by decide) j hj).trans (by congr 1; omega)) (fun j hj => (q 112 _ (by omega) rfl (by decide) j hj).trans (by congr 1; omega)) (by omega)).trans ?_
      simp only [Nat.mul_add, Nat.add_assoc, Nat.reduceMul]
  have U9 := U.more ap (z := 128) (by decide) (by omega) (a := s.ax) (k' := k + 128) (by omega) rfl x
  simp only [show 128 / 8 = 16 from rfl] at U9
  clear hX x q L
  generalize put s.m s.ax 16 X = m2 at *
  refine .i trivial ?_
  dsimp only [next, St.set, St.get, St.src, St.fl]
  nw
  xj c
  · exact ih (k := k + 128) (by dsimp only; omega) (by dsimp only; omega) (by dsimp only; omega) (by dsimp only; omega) (by dsimp only; omega) v25 U9
  · obtain rfl : n = k + 128 := by omega
    uc; exact .jmp (.ret (U9.done val))
theorem neon_ok (I : In W m0 D S n 128) {s : St} (hs : s.m = m0) : Run NEON.code W (fun t => Left m0 D S n t.m) (NEON.code .entry) s := by
  obtain ⟨a0, a3, a4⟩ := I.arg
  have top := I.top; have whole := I.whole
  subst hs
  uc
  iterate 4 x1
  simp only [a0, a3, a4]
  xj c
  · obtain rfl : n = 0 := by omega
    exact .ret (Upto.zero.done I.val)
  · refine .i trivial (.i trivial (.jmp ?_))
    exact neon_loop I _ (k := 0) rfl rfl rfl (by dsimp only; omega) (by dsimp only; omega) (fun j => lit8) .zero
end Minlz.Search
