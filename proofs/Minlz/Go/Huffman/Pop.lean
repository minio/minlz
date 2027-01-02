import Minlz.Go.Huffman.Place
/-! # The nodes that a chunk completes

`popCopy` has the loop of `Table.build` that takes them off the stack and writes their records. -/
open Go2Lean Std.WP Minlz.Huffman.Build
namespace internal.pivco.tree
/-! ## What a chunk completes comes off the stack -/
theorem placed.top {t : Table} {f : Slice «open»} {sp r k : Int64} {l : Slice chunk} {j nc : Int64} (C : placed t f sp r k l j) (P : planned l nc) (h : j.toInt < nc.toInt) (z : 0 < sp.toInt) :
    f.data.size = 11 ∧ sp.toInt ≤ 11 ∧ sp.toInt ≤ l.data[j.toInt.toNat]!.depth.toNat ∧ 0 ≤ r.toInt ∧ 0 ≤ k.toInt ∧ 0 ≤ j.toInt := by
  obtain ⟨a, b, c, d, e, C⟩ := C
  have E := P.at e h
  have L : sp.toInt.toNat ≤ l.data[j.toInt.toNat]!.depth.toNat := C.le
  exact ⟨a.1, by omega, by omega, c, d, e⟩
/-- The last frame, with its number `q`, if its right child is done. -/
theorem placed.frame {t : Table} {f : Slice «open»} {sp r k : Int64} {l : Slice chunk} {j nc : Int64} (C : placed t f sp r k l j) (P : planned l nc) (h : j.toInt < nc.toInt) (z : 0 < sp.toInt) {q : Nat} (e : q = (sp.toInt - 1).toNat) (g : f.data[q]!.right = true) :
    (0 ≤ f.data[q]!.self.toInt ∧ f.data[q]!.self.toInt < 254) ∧ (0 ≤ f.data[q]!.lrank.toInt ∧ f.data[q]!.lrank.toInt < f.data[q]!.rrank.toInt) ∧ f.data[q]!.rrank.toInt ≤ 255 ∧
      f.data[q]!.self.toInt + 1 ≤ f.data[q]!.rrec.toInt ∧ f.data[q]!.rrec.toInt ≤ f.data[q]!.self.toInt + 255 ∧
      (f.data[q]!.self.toInt + 1).bmod (2 ^ 64) = f.data[q]!.self.toInt + 1 ∧ (f.data[q]!.lrank.toInt + 1).bmod (2 ^ 64) = f.data[q]!.lrank.toInt + 1 := by
  obtain ⟨a, b, c, d, e', C⟩ := C
  have n := a.2 q (by omega)
  rw [show sp.toInt.toNat = q + 1 by omega] at C
  have := C.top P.2.2.2 (by omega) g
  dsimp only at this
  have u := bmod_eq (x := f.data[q]!.self.toInt + 1) (by omega) (by omega)
  have v := bmod_eq (x := f.data[q]!.lrank.toInt + 1) (by omega) (by omega)
  omega
theorem placed.flip {t : Table} {f f1 f2 f3 : Slice «open»} {sp r k : Int64} {l : Slice chunk} {j nc : Int64} (C : placed t f sp r k l j) (P : planned l nc) (h : j.toInt < nc.toInt) (z : 0 < sp.toInt) {q : Nat} (e : q = (sp.toInt - 1).toNat) (g : f.data[q]!.right = false)
    (s1 : f1.data.size = f.data.size) (w1 : ∀ i : Nat, f1.data[i]! = if i = q then { f.data[q]! with right := true } else f.data[i]!)
    (s2 : f2.data.size = f1.data.size) (w2 : ∀ i : Nat, f2.data[i]! = if i = q then { f1.data[q]! with rrec := r } else f1.data[i]!)
    (s3 : f3.data.size = f2.data.size) (w3 : ∀ i : Nat, f3.data[i]! = if i = q then { f2.data[q]! with rrank := k } else f2.data[i]!) : ready t f3 sp r k (f.data[q]!.depth + 1) l j 1 := by
  obtain ⟨a, b, c, d, e', C⟩ := C
  have E := P.at e' h
  have L : sp.toInt.toNat ≤ l.data[j.toInt.toNat]!.depth.toNat := C.le
  have top : f3.data[q]! = { f.data[q]! with right := true, rrec := r, rrank := k } := by simp only [w3, w2, w1, ite_true]
  have low : ∀ i, i ≠ q → f3.data[i]! = f.data[i]! := fun i hi => by simp only [w3, w2, w1, hi, ite_false]
  have D := C.depths q (by omega)
  refine ⟨⟨by omega, fun i hi => ?_⟩, b, c, d, e', ?_⟩
  · by_cases x : i = q
    · subst x; rw [top]; exact ⟨(a.2 _ hi).1, (a.2 _ hi).2.1, c, d⟩
    · rw [low i x]; exact a.2 i hi
  · rw [show sp.toInt.toNat = q + 1 by omega] at C ⊢
    rw [succ_byte (by omega)]
    refine C.flip g ?_ ?_ fun i hi => ?_
    · simp only [top]
    · simp only [top]
    · simp only [low i (by omega), and_self]
theorem placed.pop {t : Table} {f : Slice «open»} {sp r k : Int64} {l : Slice chunk} {j nc : Int64} {a : Slice kernel.Rec} {op : UInt8} (C : placed t f sp r k l j) (P : planned l nc) (h : j.toInt < nc.toInt) (z : 0 < sp.toInt) {q : Nat} (e : q = (sp.toInt - 1).toNat) (g : f.data[q]!.right = true)
    (o : op.toNat = if f.data[q]!.rrec.toInt = f.data[q]!.self.toInt + 1 ∧ f.data[q]!.rrank.toInt = f.data[q]!.lrank.toInt + 1 then 3 else 0)
    (w : ∀ i : Nat, a.data[i]! = if i = f.data[q]!.self.toInt.toNat then { Op := op, Param := conv (f.data[q]!.rrank - 1), Right := conv (f.data[q]!.rrec - f.data[q]!.self) } else t.sched.data[i]!) : placed { t with sched := a } f (sp - 1) r k l j := by
  have B := C.frame P h z e g
  obtain ⟨n, b, c, d, e', C⟩ := C
  have m := pred_toInt z
  refine ⟨⟨n.1, fun i hi => n.2 i (by omega)⟩, by omega, c, d, e', ?_⟩
  rw [show (sp - 1).toInt.toNat = q by omega]
  rw [show sp.toInt.toNat = q + 1 by omega] at C
  refine C.pop g ?_ fun i hi => ?_
  · have x := byte_conv (x := f.data[q]!.rrank - 1) (by rw [pred_toInt (by omega)]; omega) (by rw [pred_toInt (by omega)]; omega)
    have s : (f.data[q]!.rrec - f.data[q]!.self).toInt = f.data[q]!.rrec.toInt - f.data[q]!.self.toInt := by rw [Int64.toInt_sub, bmod_eq (by omega) (by omega)]
    have y := byte_conv (x := f.data[q]!.rrec - f.data[q]!.self) (by omega) (by omega)
    rw [pred_toInt (by omega)] at x
    simp only [w, ite_true, closed, o, Node.mk.injEq]
    refine ⟨?_, by omega, by omega⟩
    split <;> split <;> first | rfl | omega
  · simp only [w, hi, ite_false]
set_option maxHeartbeats 2000000 in
theorem popCopy.correct : popCopy.spec := by
  intro t stack sp nrec rank depth chunks nc j
  refine go_given fun p => ?_
  obtain ⟨⟨⟨⟨⟨T, P⟩, C⟩, h⟩, R⟩, K⟩ := p
  vcgen [popCopy]
  all_goals go_norm
  all_goals go_split_ands
  all_goals try (have := (by assumption : ‹Option (Slice «open» × Int64 × UInt8 × Option Table)› = none → _) (by assumption); go_split_ands)
  all_goals try subst_vars
  all_goals try simp only [Option.getD_some] at *
  all_goals try (have := (by assumption : placed _ _ _ nrec rank chunks j).top P h (by assumption))
  all_goals try simp only [bmod_eq (show 0 ≤ (‹Int64› : Int64).toInt - 1 by omega) (by omega)] at *
  all_goals try simp only [Bool.not_eq_true', Bool.not_eq_false'] at *
  all_goals try (have B := placed.frame (by assumption) P h (by assumption) rfl (by assumption); have S := (by assumption : ranked _ rank 0).2.1)
  all_goals first
    | with_reducible assumption
    | omega
    | assumption
    | exact (by assumption : 0 < Int64.toInt _ → ready _ _ _ _ _ _ _ _ _) (by assumption)
    | exact (by assumption : Int64.toInt _ = 0 → placed _ _ _ _ _ _ _) (by assumption)
    | exact (by assumption : placed _ _ _ _ _ _ _).2.1
    | exact ranked.recs (by assumption) (by assumption)
    | exact placed.flip (by assumption) P h (by assumption) rfl (by assumption) (by assumption) (by assumption) (by assumption) (by assumption) (by assumption) (by assumption)
    | (refine placed.pop (by assumption) P h (by assumption) rfl (by assumption) ?_ (by assumption); split <;> first | rfl | omega)
go_spec popCopy.correct
end internal.pivco.tree
