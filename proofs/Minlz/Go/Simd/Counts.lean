import Minlz.Go.Simd.Ints
/-! # What the operations of a chunk use and output

The counts that contract_lean.go defines, before and after one operation. -/
open Go2Lean Std.WP
namespace minlz
section
variable (d : simdChunk) (i : Nat)
/-- What the first `i` operations use and output, as in contract_lean.go. -/
def tk : Nat := (d.tok.data[i]!).toNat
def Ls : Nat := (List.range i).countP fun k => (d.tok.data[k]!).toNat / 2 % 2 = 1
def Os : Nat := (List.range i).countP fun k => (d.tok.data[k]!).toNat % 2 = 0 ∧ (d.tok.data[k]!).toNat < 136
def Es : Nat := (List.range i).countP fun k => 32 < (d.ll.data[k]!).toNat
def Gs : Nat := (List.range i).countP (fun k => (d.tok.data[k]!).toNat / 4 = 33) + Es d (Ls d i)
def sm (f : Nat → Nat) (n : Nat) : Nat := ((List.range n).map f).sum
def Bs : Int := ((List.range (Os d i)).map fun k => offBits (d.offc.data[k]!)).sum + (sm (fun k => if 136 ≤ (d.tok.data[k]!).toNat then (d.tok.data[k]!).toNat / 4 - 34 else 0) i : Nat)
def Ns : Nat := sm (fun k => if (d.tok.data[k]!).toNat < 136 then (d.tok.data[k]!).toNat / 4 else 0) i + sm (fun k => (d.ll.data[k]!).toNat) (Ls d i) + sm (fun k => (d.esc.data[k]!).toNat) (Gs d i)
end
theorem countP_succ (p : Nat → Bool) (n : Nat) : (List.range (n + 1)).countP p = (List.range n).countP p + if p n then 1 else 0 := by
  rw [List.range_succ, List.countP_append]; simp [List.countP_cons]
theorem sm_succ (f : Nat → Nat) (n : Nat) : sm f (n + 1) = sm f n + f n := by simp [sm, List.range_succ]
theorem sm_le {f : Nat → Nat} {b : Nat} (h : ∀ k, f k ≤ b) (n : Nat) : sm f n ≤ b * n := by
  induction n with
  | zero => simp [sm]
  | succ n ih => rw [sm_succ, Nat.mul_succ]; have := h n; omega
variable {d : simdChunk} {i : Nat}
theorem Ls_succ : Ls d (i + 1) = Ls d i + if (d.tok.data[i]!).toNat / 2 % 2 = 1 then 1 else 0 := by simp only [Ls, countP_succ, decide_eq_true_eq]
theorem Os_succ : Os d (i + 1) = Os d i + if (d.tok.data[i]!).toNat % 2 = 0 ∧ (d.tok.data[i]!).toNat < 136 then 1 else 0 := by simp only [Os, countP_succ, decide_eq_true_eq]
theorem Es_succ : Es d (i + 1) = Es d i + if 32 < (d.ll.data[i]!).toNat then 1 else 0 := by simp only [Es, countP_succ, decide_eq_true_eq]
theorem Gs_succ : Gs d (i + 1) = Gs d i + (if (d.tok.data[i]!).toNat / 4 = 33 then 1 else 0) + if (d.tok.data[i]!).toNat / 2 % 2 = 1 ∧ 32 < (d.ll.data[Ls d i]!).toNat then 1 else 0 := by
  simp only [Gs, countP_succ, decide_eq_true_eq, Ls_succ]
  by_cases h : (d.tok.data[i]!).toNat / 2 % 2 = 1
  · simp only [h, ite_true, true_and, Es_succ]; omega
  · simp only [h, ite_false, false_and, Nat.add_zero]; omega
theorem Bs_succ : Bs d (i + 1) = Bs d i + (if (d.tok.data[i]!).toNat % 2 = 0 ∧ (d.tok.data[i]!).toNat < 136 then offBits (d.offc.data[Os d i]!) else 0) +
    ((if 136 ≤ (d.tok.data[i]!).toNat then (d.tok.data[i]!).toNat / 4 - 34 else 0 : Nat) : Int) := by
  simp only [Bs, Os_succ, sm_succ, Int.natCast_add]
  by_cases h : (d.tok.data[i]!).toNat % 2 = 0 ∧ (d.tok.data[i]!).toNat < 136
  · rw [ite_eq_left h, ite_eq_left h, List.range_succ, List.map_append, List.sum_append]; simp only [List.map_cons, List.map_nil, List.sum_cons, List.sum_nil]; omega
  · rw [ite_eq_right h, ite_eq_right h, Nat.add_zero]; omega
theorem mono {f : Nat → Nat} (h : ∀ i, f i ≤ f (i + 1)) {i j : Nat} (l : i ≤ j) : f i ≤ f j := by
  induction l with
  | refl => exact Nat.le_refl _
  | step _ ih => exact Nat.le_trans ih (h _)
theorem Ls_mono {j : Nat} (l : i ≤ j) : Ls d i ≤ Ls d j := mono (fun i => by rw [Ls_succ]; omega) l
theorem Os_mono {j : Nat} (l : i ≤ j) : Os d i ≤ Os d j := mono (fun i => by rw [Os_succ]; omega) l
theorem Gs_mono {j : Nat} (l : i ≤ j) : Gs d i ≤ Gs d j := mono (fun i => by rw [Gs_succ]; omega) l
theorem offBits_le (s : UInt8) : 0 ≤ offBits s ∧ offBits s ≤ 20 := by unfold offBits; split <;> omega
theorem Bs_nonneg : 0 ≤ Bs d i := by
  induction i with
  | zero => simp [Bs, Os, sm]
  | succ i ih => rw [Bs_succ]; have := offBits_le (d.offc.data[Os d i]!); split <;> omega
/-- The length grows by what the operation outputs: its literals and its match. -/
theorem Ns_succ : Ns d (i + 1) = Ns d i + (if (d.tok.data[i]!).toNat < 136 then (d.tok.data[i]!).toNat / 4 else 0) + (if (d.tok.data[i]!).toNat / 2 % 2 = 1 then (d.ll.data[Ls d i]!).toNat else 0) +
    ((if (d.tok.data[i]!).toNat / 4 = 33 then (d.esc.data[Gs d (i + 1) - 1]!).toNat else 0) +
      if (d.tok.data[i]!).toNat / 2 % 2 = 1 ∧ 32 < (d.ll.data[Ls d i]!).toNat then (d.esc.data[Gs d i]!).toNat else 0) := by
  simp only [Ns, sm_succ]
  have a : sm (fun k => (d.ll.data[k]!).toNat) (Ls d (i + 1)) = sm (fun k => (d.ll.data[k]!).toNat) (Ls d i) + if (d.tok.data[i]!).toNat / 2 % 2 = 1 then (d.ll.data[Ls d i]!).toNat else 0 := by
    rw [Ls_succ]; split
    · exact sm_succ ..
    · rfl
  have g := Gs_succ (d := d) (i := i)
  rw [a]
  by_cases h3 : (d.tok.data[i]!).toNat / 2 % 2 = 1 <;> by_cases h1 : (d.tok.data[i]!).toNat / 4 = 33 <;> by_cases h2 : 32 < (d.ll.data[Ls d i]!).toNat <;>
    simp only [h1, h2, h3, ite_true, ite_false, true_and, false_and, and_false, and_true, Nat.add_zero] at g ⊢ <;> rw [g]
  all_goals first
    | (rw [sm_succ, sm_succ, Nat.add_sub_cancel]; omega)
    | (rw [sm_succ, Nat.add_sub_cancel]; omega)
    | (rw [sm_succ]; omega)
    | omega

theorem litsTo_eq {k : Int64} : litsTo (some d) k = (Ls d k.toInt.toNat : Nat) := rfl
theorem offsTo_eq {k : Int64} : offsTo (some d) k = (Os d k.toInt.toNat : Nat) := rfl
theorem escsTo_eq {k : Int64} : escsTo (some d) k = (Gs d k.toInt.toNat : Nat) := by
  simp only [escsTo, escsIn, litsIn, Int.toNat_natCast, Gs, Es, Ls, Int.natCast_add]
theorem bitsTo_eq {k : Int64} : bitsTo (some d) k = Bs d k.toInt.toNat := by simp only [bitsTo, offsIn, entBitsIn, Int.toNat_natCast, Bs, Os, sm]
theorem lenTo_eq {k : Int64} : lenTo (some d) k = (Ns d k.toInt.toNat : Nat) := by
  simp only [lenTo, matchIn, litsIn, escsTo_eq, Int.toNat_natCast, Ns, Ls, sm, Int.natCast_add]; omega
theorem plain_at (pl : plain (some d)) (q : i < d.tok.data.size) : (d.tok.data[i]!).toNat < 136 := by obtain ⟨_, h, H⟩ := pl; cases h; exact H i q
theorem Ns_mono {j : Nat} (l : i ≤ j) : Ns d i ≤ Ns d j := mono (fun i => by rw [Ns_succ]; omega) l
theorem Bs_mono {j : Nat} (l : i ≤ j) : Bs d i ≤ Bs d j := by
  induction l with
  | refl => exact Int.le_refl _
  | @step m _ ih => rw [Bs_succ]; have := offBits_le (d.offc.data[Os d m]!); split <;> omega
set_option maxRecDepth 100000 in
theorem and1 : ∀ t : UInt8, t &&& 1 = 0 ↔ t.toNat % 2 = 0 := by
  have h : ∀ n : Nat, n < 256 → (UInt8.ofNat n &&& 1 = 0 ↔ n % 2 = 0) := by decide
  intro t; have := h t.toNat (UInt8.toNat_lt t); rwa [UInt8.ofNat_toNat] at this
set_option maxRecDepth 100000 in
theorem and2 : ∀ t : UInt8, t &&& 2 = 0 ↔ t.toNat / 2 % 2 = 0 := by
  have h : ∀ n : Nat, n < 256 → (UInt8.ofNat n &&& 2 = 0 ↔ n / 2 % 2 = 0) := by decide
  intro t; have := h t.toNat (UInt8.toNat_lt t); rwa [UInt8.ofNat_toNat] at this
/-- How many bits the entries' numbers of the first `i` operations have. -/
def Vs (d : simdChunk) (i : Nat) : Nat := sm (fun k => if 136 ≤ (d.tok.data[k]!).toNat then (d.tok.data[k]!).toNat / 4 - 34 else 0) i
theorem Vs_plain (pl : plain (some d)) : ∀ i, i ≤ d.tok.data.size → Vs d i = 0
  | 0, _ => rfl
  | i + 1, h => by rw [Vs, sm_succ, ite_eq_right (by have := plain_at pl (show i < d.tok.data.size by omega); omega)]; exact Vs_plain pl i (by omega)
theorem Bs_le : Bs d i ≤ 49 * i := by
  induction i with
  | zero => simp [Bs, Os, sm]
  | succ i ih => rw [Bs_succ]; have := offBits_le (d.offc.data[Os d i]!); have := UInt8.toNat_lt (d.tok.data[i]!); split <;> split <;> omega
/-- What `counted` says of the chunk's own counts. -/
theorem ends (c : counted (some d)) (z : d.tok.data.size < 2 ^ 63) : d.nLL.toInt = Ls d d.tok.data.size ∧ d.nOff.toInt = Os d d.tok.data.size ∧ d.nEsc.toInt = Gs d d.tok.data.size ∧
    d.bits.toInt = Bs d d.tok.data.size - (Vs d d.tok.data.size : Nat) ∧ Ls d d.tok.data.size ≤ d.ll.data.size ∧ Os d d.tok.data.size ≤ d.offc.data.size ∧ Gs d d.tok.data.size ≤ d.esc.data.size ∧
    lenAll (some d) = Ns d d.tok.data.size := by
  obtain ⟨_, h, H⟩ := c; cases h; obtain ⟨h1, h2, h3, h4, h5, h6, h7⟩ := H
  have e : (Int64.ofNat d.tok.data.size).toInt.toNat = d.tok.data.size := by rw [Int64.toInt_ofNat_of_lt z, Int.toNat_natCast]
  simp only [litsTo_eq, offsTo_eq, escsTo_eq, bitsTo_eq, entBitsIn, e] at h1 h2 h3 h4 h5 h6 h7
  exact ⟨h1, h2, h3, h4, by omega, by omega, by omega, by simp only [lenAll, lenTo_eq, e]⟩
/-- One step back: how the counts before operation `k - 1` differ from those before operation `k`. -/
theorem back {k li oi gi pos end' e : Int64} (l : li.toInt = litsTo (some d) k) (o : oi.toInt = offsTo (some d) k) (g : gi.toInt = escsTo (some d) k)
    (_ : pos.toInt = bitsTo (some d) k) (_ : end'.toInt = e.toInt - lenAll (some d) + lenTo (some d) k) (k1 : k.toInt ≤ d.tok.data.size) (q : 0 < k.toInt)
    (c : counted (some d)) (pl : plain (some d)) (z : d.tok.data.size < 2 ^ 63) (z1 : d.ll.data.size < 2 ^ 63) (z2 : d.offc.data.size < 2 ^ 63) (z3 : d.esc.data.size < 2 ^ 63) :
    ((li.toInt - 1).bmod (2 ^ 64) = li.toInt - 1 ∧ (oi.toInt - 1).bmod (2 ^ 64) = oi.toInt - 1 ∧ (gi.toInt - 1).bmod (2 ^ 64) = gi.toInt - 1 ∧ (gi.toInt - 1 - 1).bmod (2 ^ 64) = gi.toInt - 1 - 1) ∧
    (litsTo (some d) k = litsTo (some d) (k - 1) + (if (d.tok.data[(k.toInt - 1).toNat]!).toNat / 2 % 2 = 1 then 1 else 0) ∧ 0 ≤ litsTo (some d) (k - 1) ∧ litsTo (some d) k ≤ d.ll.data.size) ∧
    (offsTo (some d) k = offsTo (some d) (k - 1) + (if (d.tok.data[(k.toInt - 1).toNat]!).toNat % 2 = 0 then 1 else 0) ∧ 0 ≤ offsTo (some d) (k - 1) ∧ offsTo (some d) k ≤ d.offc.data.size) ∧
    (bitsTo (some d) k = bitsTo (some d) (k - 1) + (if (d.tok.data[(k.toInt - 1).toNat]!).toNat % 2 = 0 then offBits (d.offc.data[(oi.toInt - 1).toNat]!) else 0) ∧ 0 ≤ bitsTo (some d) (k - 1) ∧
      0 ≤ offBits (d.offc.data[(oi.toInt - 1).toNat]!)) ∧
    (escsTo (some d) k = escsTo (some d) (k - 1) + (if 32 < (d.tok.data[(k.toInt - 1).toNat]!).toNat / 4 then 1 else 0) +
        (if (d.tok.data[(k.toInt - 1).toNat]!).toNat / 2 % 2 = 1 ∧ 32 < (d.ll.data[(li.toInt - 1).toNat]!).toNat then 1 else 0) ∧ 0 ≤ escsTo (some d) (k - 1) ∧ escsTo (some d) k ≤ d.esc.data.size) ∧
    lenTo (some d) k = lenTo (some d) (k - 1) + (d.tok.data[(k.toInt - 1).toNat]!).toNat / 4 + (if (d.tok.data[(k.toInt - 1).toNat]!).toNat / 2 % 2 = 1 then ((d.ll.data[(li.toInt - 1).toNat]!).toNat : Int) else 0) +
      (if 32 < (d.tok.data[(k.toInt - 1).toNat]!).toNat / 4 then ((d.esc.data[(gi.toInt - 1).toNat]!).toNat : Int) else 0) +
      (if (d.tok.data[(k.toInt - 1).toNat]!).toNat / 2 % 2 = 1 ∧ 32 < (d.ll.data[(li.toInt - 1).toNat]!).toNat then
        (if 32 < (d.tok.data[(k.toInt - 1).toNat]!).toNat / 4 then ((d.esc.data[(gi.toInt - 1 - 1).toNat]!).toNat : Int) else ((d.esc.data[(gi.toInt - 1).toNat]!).toNat : Int)) else 0) ∧
    0 ≤ lenTo (some d) (k - 1) ∧ lenTo (some d) k ≤ lenAll (some d) := by
  obtain ⟨i, hi⟩ : ∃ i : Nat, k.toInt = i + 1 := ⟨(k.toInt - 1).toNat, by omega⟩
  have e0 : k.toInt.toNat = i + 1 := by omega
  have e1 : (k.toInt - 1).toNat = i := by omega
  have e2 : (k - 1).toInt.toNat = i := by rw [Int64.toInt_sub, show (1 : Int64).toInt = 1 from rfl, bm (by omega) (by omega)]; exact e1
  obtain ⟨-, -, -, -, n1, n2, n3, n4⟩ := ends c z
  have m1 := Ls_mono (d := d) (show i + 1 ≤ d.tok.data.size by omega)
  have m2 := Os_mono (d := d) (show i + 1 ≤ d.tok.data.size by omega)
  have m3 := Gs_mono (d := d) (show i + 1 ≤ d.tok.data.size by omega)
  have m4 := Ns_mono (d := d) (show i + 1 ≤ d.tok.data.size by omega)
  simp only [litsTo_eq, offsTo_eq, escsTo_eq, bitsTo_eq, lenTo_eq, n4, e0, e1, e2] at l o g ⊢
  have s1 := Ls_succ (d := d) (i := i); have s2 := Os_succ (d := d) (i := i); have s3 := Gs_succ (d := d) (i := i); have s4 := Bs_succ (d := d) (i := i); have s5 := Ns_succ (d := d) (i := i)
  have pi := plain_at pl (show i < d.tok.data.size by omega)
  have q33 : ((d.tok.data[i]!).toNat / 4 = 33) = (32 < (d.tok.data[i]!).toNat / 4) := propext (by omega)
  simp only [pi, and_true, ite_true, q33, show ¬ 136 ≤ (d.tok.data[i]!).toNat by omega, ite_false, Int.natCast_zero, Int.add_zero] at s2 s3 s4 s5
  refine ⟨⟨bm (by omega) (by omega), bm (by omega) (by omega), bm (by omega) (by omega), bm (by omega) (by omega)⟩, ⟨?_, by omega, by omega⟩, ⟨?_, by omega, by omega⟩, ⟨?_, Bs_nonneg, (offBits_le _).1⟩, ⟨?_, by omega, by omega⟩, ?_, by omega, by omega⟩
  · rw [s1]; split <;> omega
  · rw [s2]; split <;> omega
  · rw [s4]; by_cases h : (d.tok.data[i]!).toNat % 2 = 0
    · rw [ite_eq_left h] at s2 ⊢; rw [ite_eq_left h, show (oi.toInt - 1).toNat = Os d i by omega]
    · rw [ite_eq_right h, ite_eq_right h]
  all_goals
    by_cases h : (d.tok.data[i]!).toNat / 2 % 2 = 1
    · rw [ite_eq_left h] at s1; rw [show (li.toInt - 1).toNat = Ls d i by omega]
      simp only [h, true_and, ite_true] at s3 s5 ⊢
      by_cases h1 : 32 < (d.tok.data[i]!).toNat / 4 <;> by_cases h2 : 32 < (d.ll.data[Ls d i]!).toNat <;> simp only [h1, h2, ite_true, ite_false] at s3 s5 ⊢
      · first | omega | (rw [show (gi.toInt - 1 - 1).toNat = Gs d i by omega, show (gi.toInt - 1).toNat = Gs d (i + 1) - 1 by omega]; omega)
      · first | omega | (rw [show (gi.toInt - 1).toNat = Gs d (i + 1) - 1 by omega]; omega)
      · first | omega | (rw [show (gi.toInt - 1).toNat = Gs d i by omega]; omega)
      · omega
    · simp only [h, false_and, ite_false] at s3 s5 ⊢
      by_cases h1 : 32 < (d.tok.data[i]!).toNat / 4 <;> simp only [h1, ite_true, ite_false] at s3 s5 ⊢
      · first | omega | (rw [show (gi.toInt - 1).toNat = Gs d (i + 1) - 1 by omega]; omega)
      · omega
theorem Ls_le : Ls d i ≤ i := by
  induction i with
  | zero => simp [Ls]
  | succ i ih => rw [Ls_succ]; split <;> omega
theorem Os_le : Os d i ≤ i := by
  induction i with
  | zero => simp [Os]
  | succ i ih => rw [Os_succ]; split <;> omega
/-- One step forward: how the counts after operation `n` differ from those before it. -/
theorem next {n li oi gi : Int64} (l : li.toInt = litsTo (some d) n) (o : oi.toInt = offsTo (some d) n) (g : gi.toInt = escsTo (some d) n) (n0 : 0 ≤ n.toInt) (q : n.toInt < d.tok.data.size)
    (c : counted (some d)) (pl : plain (some d)) (z : d.tok.data.size < 2 ^ 63) (z1 : d.ll.data.size < 2 ^ 63) (z2 : d.offc.data.size < 2 ^ 63) (z3 : d.esc.data.size < 2 ^ 63) :
    ((li.toInt + 1).bmod (2 ^ 64) = li.toInt + 1 ∧ (oi.toInt + 1).bmod (2 ^ 64) = oi.toInt + 1 ∧ (n.toInt + 1).bmod (2 ^ 64) = n.toInt + 1) ∧
    (litsTo (some d) (n + 1) = litsTo (some d) n + (if (d.tok.data[n.toInt.toNat]!).toNat / 2 % 2 = 1 then 1 else 0) ∧ 0 ≤ litsTo (some d) n ∧ litsTo (some d) (n + 1) ≤ d.ll.data.size) ∧
    (offsTo (some d) (n + 1) = offsTo (some d) n + (if (d.tok.data[n.toInt.toNat]!).toNat % 2 = 0 then 1 else 0) ∧ 0 ≤ offsTo (some d) n ∧ offsTo (some d) (n + 1) ≤ d.offc.data.size) ∧
    (bitsTo (some d) (n + 1) = bitsTo (some d) n + (if (d.tok.data[n.toInt.toNat]!).toNat % 2 = 0 then offBits (d.offc.data[oi.toInt.toNat]!) else 0) ∧ 0 ≤ bitsTo (some d) n ∧ bitsTo (some d) (n + 1) < 9223372036854775808 ∧
      0 ≤ offBits (d.offc.data[oi.toInt.toNat]!) ∧ offBits (d.offc.data[oi.toInt.toNat]!) ≤ 20) ∧
    (escsTo (some d) (n + 1) = escsTo (some d) n + (if 32 < (d.tok.data[n.toInt.toNat]!).toNat / 4 then 1 else 0) +
        (if (d.tok.data[n.toInt.toNat]!).toNat / 2 % 2 = 1 ∧ 32 < (d.ll.data[li.toInt.toNat]!).toNat then 1 else 0) ∧ 0 ≤ escsTo (some d) n ∧ escsTo (some d) (n + 1) ≤ d.esc.data.size ∧ d.esc.data.size < 9223372036854775808) ∧
    lenTo (some d) (n + 1) = lenTo (some d) n + (d.tok.data[n.toInt.toNat]!).toNat / 4 + (if (d.tok.data[n.toInt.toNat]!).toNat / 2 % 2 = 1 then ((d.ll.data[li.toInt.toNat]!).toNat : Int) else 0) +
      (if (d.tok.data[n.toInt.toNat]!).toNat / 2 % 2 = 1 ∧ 32 < (d.ll.data[li.toInt.toNat]!).toNat then ((d.esc.data[gi.toInt.toNat]!).toNat : Int) else 0) +
      (if 32 < (d.tok.data[n.toInt.toNat]!).toNat / 4 then (if (d.tok.data[n.toInt.toNat]!).toNat / 2 % 2 = 1 ∧ 32 < (d.ll.data[li.toInt.toNat]!).toNat then ((d.esc.data[(gi.toInt + 1).toNat]!).toNat : Int) else ((d.esc.data[gi.toInt.toNat]!).toNat : Int)) else 0) ∧
    0 ≤ lenTo (some d) n ∧ lenTo (some d) (n + 1) ≤ lenAll (some d) := by
  obtain ⟨i, hi⟩ : ∃ i : Nat, n.toInt = i := ⟨n.toInt.toNat, by omega⟩
  have e0 : n.toInt.toNat = i := by omega
  have e2 : (n + 1).toInt.toNat = i + 1 := by rw [Int64.toInt_add, show (1 : Int64).toInt = 1 from rfl, bm (by omega) (by omega)]; omega
  obtain ⟨-, -, -, n0', n1, n2, n3, n4⟩ := ends c z
  have n5 : d.bits.toInt < 9223372036854775808 := Int64.toInt_lt _
  rw [Vs_plain pl _ (Nat.le_refl _)] at n0'
  have m5 := Bs_mono (d := d) (show i + 1 ≤ d.tok.data.size by omega)
  have m1 := Ls_mono (d := d) (show i + 1 ≤ d.tok.data.size by omega)
  have m2 := Os_mono (d := d) (show i + 1 ≤ d.tok.data.size by omega)
  have m3 := Gs_mono (d := d) (show i + 1 ≤ d.tok.data.size by omega)
  have m4 := Ns_mono (d := d) (show i + 1 ≤ d.tok.data.size by omega)
  simp only [litsTo_eq, offsTo_eq, escsTo_eq, bitsTo_eq, lenTo_eq, n4, e0, e2] at l o g ⊢
  have b1 := Ls_le (d := d) (i := i); have b2 := Os_le (d := d) (i := i)
  have s1 := Ls_succ (d := d) (i := i); have s2 := Os_succ (d := d) (i := i); have s3 := Gs_succ (d := d) (i := i); have s4 := Bs_succ (d := d) (i := i); have s5 := Ns_succ (d := d) (i := i)
  have pi := plain_at pl (show i < d.tok.data.size by omega)
  have q33 : ((d.tok.data[i]!).toNat / 4 = 33) = (32 < (d.tok.data[i]!).toNat / 4) := propext (by omega)
  simp only [pi, and_true, ite_true, q33, show ¬ 136 ≤ (d.tok.data[i]!).toNat by omega, ite_false, Int.natCast_zero, Int.add_zero] at s2 s3 s4 s5
  have x1 : li.toInt.toNat = Ls d i := by omega
  have x2 : oi.toInt.toNat = Os d i := by omega
  have x3 : gi.toInt.toNat = Gs d i := by omega
  have x4 : (gi.toInt + 1).toNat = Gs d i + 1 := by omega
  rw [x1, x2, x3, x4]
  refine ⟨⟨bm (by omega) (by omega), bm (by omega) (by omega), bm (by omega) (by omega)⟩, ⟨?_, by omega, by omega⟩, ⟨?_, by omega, by omega⟩, ⟨s4, Bs_nonneg, by omega, offBits_le _⟩, ⟨?_, by omega, by omega, by omega⟩, ?_, by omega, by omega⟩
  · rw [s1]; split <;> omega
  · rw [s2]; split <;> omega
  all_goals
    by_cases h : (d.tok.data[i]!).toNat / 2 % 2 = 1
    · simp only [h, true_and, ite_true] at s3 s5 ⊢
      by_cases h1 : 32 < (d.tok.data[i]!).toNat / 4 <;> by_cases h2 : 32 < (d.ll.data[Ls d i]!).toNat <;> simp only [h1, h2, ite_true, ite_false] at s3 s5 ⊢
      · first | omega | (rw [show Gs d (i + 1) - 1 = Gs d i + 1 by omega] at s5; omega)
      · first | omega | (rw [show Gs d (i + 1) - 1 = Gs d i by omega] at s5; omega)
      all_goals omega
    · simp only [h, false_and, ite_false] at s3 s5 ⊢
      by_cases h1 : 32 < (d.tok.data[i]!).toNat / 4 <;> simp only [h1, ite_true, ite_false] at s3 s5 ⊢
      · first | omega | (rw [show Gs d (i + 1) - 1 = Gs d i by omega] at s5; omega)
      · omega
theorem size_len {α} (s : Slice α) (z : s.data.size < 2 ^ 63) : s.len.toInt.toNat = s.data.size := by
  show (Int64.ofNat s.data.size).toInt.toNat = _; rw [Int64.toInt_ofNat_of_lt z, Int.toNat_natCast]
end minlz
