import Minlz.Embed
import Minlz.Huffman.ARM64.EncodeCode
import Minlz.Huffman.Part
/-! The Huffman encoder: the bitmap of 64 or 8 ranks, which the three functions that split ranks have in common. -/
namespace Minlz.Huffman.ARM64.Partition
open Minlz.Asm
set_option linter.unusedSimpArgs false
variable {Lab : Type} {code : Lab → List (Ln Lab)} {W : World} {Q : St → Prop} {r : Nat → Byte} {thr k : Nat}

/-- One vector is the sums of neighbouring bytes of two. -/
def addp (a b : Nat → Byte) (j : Nat) : Byte := if j < 8 then a (2 * j) + a (2 * j + 1) else b (2 * (j - 8)) + b (2 * (j - 8) + 1)
theorem addp_st {d n m : X} {c' : List (Ln Lab)} {s : St} (g : Run code W Q c' (s.setx d (addp (s.getx n) (s.getx m)))) : Run code W Q (.i (.neon (.addp d n m)) :: c') s := .i trivial g
theorem addp3 {f0 f1 f2 f3 y G : Nat → Byte} (h0 : ∀ j, j < 16 → f0 j = G j) (h1 : ∀ j, j < 16 → f1 j = G (16 + j)) (h2 : ∀ j, j < 16 → f2 j = G (32 + j)) (h3 : ∀ j, j < 16 → f3 j = G (48 + j)) {j : Nat} (hj : j < 8) :
    addp (addp (addp f0 f1) (addp f2 f3)) y j = G (8 * j) + G (8 * j + 1) + (G (8 * j + 2) + G (8 * j + 3)) + (G (8 * j + 4) + G (8 * j + 5) + (G (8 * j + 6) + G (8 * j + 7))) := by
  obtain rfl | rfl | rfl | rfl | rfl | rfl | rfl | rfl : j = 0 ∨ j = 1 ∨ j = 2 ∨ j = 3 ∨ j = 4 ∨ j = 5 ∨ j = 6 ∨ j = 7 := by omega
  all_goals
    simp only [addp, Nat.reduceMul, Nat.reduceAdd, Nat.reduceSub, Nat.reduceLT, ite_true, ite_false]
    first
    | (rw [h0 _ (by decide), h0 _ (by decide), h0 _ (by decide), h0 _ (by decide), h0 _ (by decide), h0 _ (by decide), h0 _ (by decide), h0 _ (by decide)]; done)
    | (rw [h1 _ (by decide), h1 _ (by decide), h1 _ (by decide), h1 _ (by decide), h1 _ (by decide), h1 _ (by decide), h1 _ (by decide), h1 _ (by decide)]; done)
    | (rw [h2 _ (by decide), h2 _ (by decide), h2 _ (by decide), h2 _ (by decide), h2 _ (by decide), h2 _ (by decide), h2 _ (by decide), h2 _ (by decide)]; done)
    | (rw [h3 _ (by decide), h3 _ (by decide), h3 _ (by decide), h3 _ (by decide), h3 _ (by decide), h3 _ (by decide), h3 _ (by decide), h3 _ (by decide)]; done)
/-- What a rank adds to its byte of the bitmap. -/
def one (thr : Nat) (r : Nat → Byte) (i : Nat) : Byte := BitVec.ofNat 8 (if thr < (r i).toNat then 2 ^ (i % 8) else 0)
theorem one_eq {t x b : Byte} {i : Nat} (ht : t = BitVec.ofNat 8 thr) (lt : thr < 256) (hx : x = r i) (hb : b = BitVec.ofNat 8 (2 ^ (i % 8))) : (if t.toNat < x.toNat then 255 else 0) &&& b = one thr r i := by
  rw [ht, hx, hb, BitVec.toNat_ofNat, Nat.mod_eq_of_lt lt]; unfold one; split
  · exact BitVec.allOnes_and
  · exact BitVec.zero_and
theorem marks_eq {i : Nat} : marks thr r i = one thr r (8 * i) + one thr r (8 * i + 1) + (one thr r (8 * i + 2) + one thr r (8 * i + 3)) + (one thr r (8 * i + 4) + one thr r (8 * i + 5) + (one thr r (8 * i + 6) + one thr r (8 * i + 7))) := by
  have e : ∀ t, t < 8 → (8 * i + t) % 8 = t := fun t h => by omega
  have e0 := e 0 (by decide); rw [Nat.add_zero] at e0
  unfold one marks; rw [e0, e 1 (by decide), e 2 (by decide), e 3 (by decide), e 4 (by decide), e 5 (by decide), e 6 (by decide), e 7 (by decide)]
  simp only [← BitVec.ofNat_add, sum, Nat.zero_add, Nat.add_zero, Nat.add_assoc]

/-- The constant with the bits, and the threshold in all places. -/
theorem lit_bits : ∀ j, j < 16 → (if j < 8 then byteOf 9241421688590303745 j else byteOf 9241421688590303745 (j - 8)) = BitVec.ofNat 8 (2 ^ (j % 8)) := by decide
theorem dup_thr {a t j : Nat} (h : a % 256 = t) : byteOf (a / 256 ^ 0 % 256) (j % 1) = BitVec.ofNat 8 t := by
  exact dup_arg (by rw [Nat.pow_zero, Nat.div_one]; exact h)
/-- What it is of one vector, at `a`. -/
def lane (s : St) (a j : Nat) : Byte := if j < 16 then Vop.op (fun j => if (s.v 25 j).toNat < (s.m (a + j)).toNat then 255 else 0) (s.v 9) .and j else 0
/-- The bitmap of 64 ranks, in `x4` and `r10`, and stored; and how many ones each of its bytes has, in `x5`. -/
def maskI : List (Ln Lab) := [.i (.neon (.ldm [.x0, .x1, .x2, .x3] .ax 64)), .i (.neon (.gtu .x4 .x0 (.v 25))), .i (.neon (.gtu .x5 .x1 (.v 25))), .i (.neon (.gtu (.v 0) .x2 (.v 25))),
  .i (.neon (.gtu (.v 1) .x3 (.v 25))), .i (.vop .and 16 .x4 .x4 (.v 9)), .i (.vop .and 16 .x5 .x5 (.v 9)), .i (.vop .and 16 (.v 0) (.v 0) (.v 9)), .i (.vop .and 16 (.v 1) (.v 1) (.v 9)),
  .i (.neon (.addp .x4 .x4 .x5)), .i (.neon (.addp (.v 0) (.v 0) (.v 1))), .i (.neon (.addp .x4 .x4 (.v 0))), .i (.neon (.addp .x4 .x4 .x4)), .i (.movrx .r10 .x4), .i (.neon (.st 8 .r10 .dx 8)), .i (.neon (.cnt .x5 .x4))]
theorem mask_ok {c' : List (Ln Lab)} {s : St} (k8 : k % 8 = 0) (h25 : ∀ j, s.v 25 j = BitVec.ofNat 8 thr) (lt : thr < 256) (h9 : ∀ j, j < 16 → s.v 9 j = BitVec.ofNat 8 (2 ^ (j % 8)))
    (rd : Rd W s.ax 64) (wr : Wr W s.dx 8) (top : s.ax + 64 < 281474976710656 ∧ s.dx + 8 < 281474976710656) (src : ∀ j, j < 64 → s.m (s.ax + j) = r (k + j))
    (g : ∀ X0 X1 X2 X3 X4 X5 V, (∀ j, j < 16 → X0 j = r (k + j)) → (∀ j, j < 16 → X1 j = r (k + 16 + j)) → (∀ j, j < 16 → X2 j = r (k + 32 + j)) → (∀ j, j < 16 → X3 j = r (k + 48 + j)) →
      (∀ j, j < 8 → X4 j = marks thr r (k / 8 + j)) → (∀ j, j < 8 → X5 j = BitVec.ofNat 8 (pop 8 (X4 j).toNat)) → (∀ i, i ≠ 0 → i ≠ 1 → V i = s.v i) →
      Run code W Q c' { s with ax := s.ax + 64, dx := s.dx + 8, r10 := le X4 0 8, x0 := X0, x1 := X1, x2 := X2, x3 := X3, x4 := X4, x5 := X5, v := V, m := put s.m s.dx 8 fun i => marks thr r (k / 8 + i) }) :
    Run code W Q (maskI ++ c') s := by
  unfold maskI; simp only [List.cons_append, List.nil_append]
  xo rd
  iterate 8 refine .i trivial ?_
  dsimp only [next, N.next, St.set, St.get, St.setx, St.getx]
  iterate 4 (refine addp_st ?_; dsimp only [St.setx, St.getx])
  refine .i trivial (.i wr (.i trivial ?_))
  dsimp only [next, N.next, St.set, St.get, St.setx, St.getx]
  simp only [Fin.isValue, Fin.reduceEq, ite_true, ite_false, mod64 (show s.dx + 8 < W64 by omega)]
  have L : ∀ a, (fun j => if j < 16 then Vop.op (fun j => if (s.v 25 j).toNat < (s.m (a + j)).toNat then 255 else 0) (s.v 9) .and j else 0) = lane s a := fun _ => rfl
  simp only [L]
  have x4 : ∀ j, j < 8 → addp (addp (addp (lane s s.ax) (lane s (s.ax + 16))) (addp (lane s (s.ax + 16 + 16)) (lane s (s.ax + 16 + 16 + 16)))) (addp (addp (lane s s.ax) (lane s (s.ax + 16))) (addp (lane s (s.ax + 16 + 16)) (lane s (s.ax + 16 + 16 + 16)))) j = marks thr r (k / 8 + j) := fun j hj => by
    have q : ∀ o a, a = s.ax + o → o % 16 = 0 → o < 64 → ∀ j, j < 16 → lane s a j = one thr r (k + (o + j)) := fun o a ha ho h64 j hj => by
      unfold lane; rw [ite_eq_left hj]; exact one_eq (h25 j) lt (by rw [ha, Nat.add_assoc]; exact src _ (by omega)) ((h9 j hj).trans (congrArg (fun x => BitVec.ofNat 8 (2 ^ x)) (by omega)))
    rw [addp3 (G := fun i => one thr r (k + i)) (fun j hj => (q 0 s.ax rfl rfl (by decide) j hj).trans (congrArg (fun x => one thr r (k + x)) (Nat.zero_add j))) (q 16 _ rfl rfl (by decide)) (q 32 (s.ax + 16 + 16) rfl rfl (by decide)) (q 48 (s.ax + 16 + 16 + 16) rfl rfl (by decide)) hj,
      marks_eq, show 8 * (k / 8 + j) = k + 8 * j by omega]
    simp only [Nat.add_assoc]
  have e : ∀ X : Nat → Byte, (∀ j, j < 8 → X j = marks thr r (k / 8 + j)) → put s.m s.dx 8 (byteOf (le X 0 8)) = put s.m s.dx 8 fun i => marks thr r (k / 8 + i) := fun X h =>
    put_vals fun j hj => by rw [byte_le _ _ hj, Nat.zero_add, h j hj]
  have c : ∀ o a o', a = s.ax + o → o' = k + o → o < 49 → ∀ j, j < 16 → s.m (a + j) = r (o' + j) := fun o a o' ha ho h j hj => by rw [ha, ho, Nat.add_assoc, Nat.add_assoc]; exact src _ (by omega)
  rw [e _ x4]
  exact g _ _ _ _ _ _ _ (c 0 _ _ rfl rfl (by decide)) (c 16 _ _ rfl rfl (by decide)) (c 32 _ _ rfl rfl (by decide)) (c 48 _ _ rfl rfl (by decide)) x4 (fun j hj => ite_eq_left hj) fun i h0 h1 => by
    simp only [ite_eq_right h1, ite_eq_right h0]
/-- The bitmap of 8 ranks, in `x4` and `r10`, and stored. -/
def mask8I : List (Ln Lab) := [.i (.neon (.ldd .x0 .ax 8)), .i (.neon (.gtu .x4 .x0 (.v 25))), .i (.vop .and 16 .x4 .x4 (.v 9)), .i (.neon (.sumb .x4 .x4)), .i (.neon (.low .r10 .x4)), .i (.neon (.st 1 .r10 .dx 1))]
theorem mask8_ok {c' : List (Ln Lab)} {s : St} (k8 : k % 8 = 0) (h25 : ∀ j, s.v 25 j = BitVec.ofNat 8 thr) (lt : thr < 256) (h9 : ∀ j, j < 16 → s.v 9 j = BitVec.ofNat 8 (2 ^ (j % 8)))
    (rd : Rd W s.ax 8) (wr : Wr W s.dx 1) (top : s.ax + 8 < 281474976710656 ∧ s.dx + 1 < 281474976710656) (src : ∀ j, j < 8 → s.m (s.ax + j) = r (k + j))
    (g : ∀ X0 X4, (∀ j, j < 8 → X0 j = r (k + j)) → X4 0 = marks thr r (k / 8) → (∀ j, 0 < j → X4 j = 0) →
      Run code W Q c' { s with ax := s.ax + 8, dx := s.dx + 1, r10 := (marks thr r (k / 8)).toNat, x0 := X0, x4 := X4, m := put s.m s.dx (8 / 8) fun i => marks thr r (k / 8 + i) }) :
    Run code W Q (mask8I ++ c') s := by
  unfold mask8I; simp only [List.cons_append, List.nil_append]
  xo rd
  iterate 4 refine .i trivial ?_
  refine .i wr ?_
  dsimp only [next, N.next, St.set, St.get, St.setx, St.getx]
  rw [mod64 (show s.dx + 1 < W64 by omega)]
  have x : ∀ j, j < 8 → (if j < 16 then Vop.op (fun j => if (s.v 25 j).toNat < (if j < 8 then s.m (s.ax + j) else 0).toNat then 255 else 0) (s.v 9) .and j else 0) = one thr r (k + j) := fun j hj => by
    rw [ite_eq_left (by omega)]; exact one_eq (h25 j) lt (by rw [ite_eq_left hj]; exact src j hj) ((h9 j (by omega)).trans (congrArg (fun x => BitVec.ofNat 8 (2 ^ x)) (by omega)))
  have x4 : byteOf (sum (fun i => (if i < 16 then Vop.op (fun j => if (s.v 25 j).toNat < (if j < 8 then s.m (s.ax + j) else 0).toNat then 255 else 0) (s.v 9) .and i else 0).toNat) 8) 0 = marks thr r (k / 8) := by
    have o : ∀ t, t < 8 → (one thr r (k + t)).toNat = if thr < (r (8 * (k / 8) + t)).toNat then 2 ^ t else 0 := fun t ht => by
      have p : ∀ t, t < 8 → 2 ^ t % 256 = 2 ^ t := by decide
      rw [one, BitVec.toNat_ofNat, show (k + t) % 8 = t by omega, show 8 * (k / 8) + t = k + t by omega]; split
      · exact p t ht
      · rfl
    simp only [sum, x 0 (by decide), x 1 (by decide), x 2 (by decide), x 3 (by decide), x 4 (by decide), x 5 (by decide), x 6 (by decide), x 7 (by decide),
      o 0 (by decide), o 1 (by decide), o 2 (by decide), o 3 (by decide), o 4 (by decide), o 5 (by decide), o 6 (by decide), o 7 (by decide), marks, byteOf, Nat.pow_zero, Nat.div_one]
  generalize byteOf (sum _ 8) = Y at *
  have h := g (fun j => if j < 8 then s.m (s.ax + j) else 0) (fun j => if j < 1 then Y j else 0) (fun j hj => (ite_eq_left hj).trans (src j hj)) x4 fun j hj => ite_eq_right (by omega)
  have l : le (fun j => if j < 1 then Y j else 0) 0 4 = (marks thr r (k / 8)).toNat := (le_byte fun j _ hj => ite_eq_right (by omega)).trans (congrArg BitVec.toNat x4)
  rw [l, put_vals (v' := fun i => marks thr r (k / 8 + i)) fun j hj => ?_]
  · exact h
  · rw [show j = 0 by omega]; simp [byteOf]
end Minlz.Huffman.ARM64.Partition
