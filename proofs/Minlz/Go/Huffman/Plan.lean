import Minlz.Go.Huffman.Place
/-! # The chunks of a table of codes

`splitCopy` and `sortCopy` have the parts of `Table.build` that make its chunks from the number of codes of each length, and sort them. -/
open Go2Lean Std.WP Minlz.Huffman.Build
namespace internal.pivco.tree
abbrev itemAt (l : Slice chunk) (i : Nat) : Nat := l.data[i]!.idx.toNat
abbrev countAt (k : Slice UInt16) (i : Nat) : Nat := k.data[i]!.toNat
/-! ## Splitting -/
set_option maxRecDepth 20000 in
theorem len_ok : ∀ n : Nat, n < 257 → n ≠ 0 → (Go2Lean.Bits.Len16 (UInt16.ofNat n)).toOption = some (Int64.ofNat (n.log2 + 1)) := by decide
set_option maxRecDepth 20000 in
theorem mask_ok : ∀ n : Nat, n < 257 → n ≠ 0 → (UInt16.ofNat n &&& ~~~((1 : UInt16) <<< UInt16.ofNat n.log2)).toNat = n - 2 ^ n.log2 := by decide
/-- go2lean's contract only bounds the result. -/
theorem len16 (x : UInt16) : ⦃ True ⦄ Go2Lean.Bits.Len16 x ⦃ fun r => x ≠ 0 → x.toNat ≤ 256 → r.toInt = (x.toNat.log2 : Int) + 1 ⦄ := by
  refine Std.triple_of fun _ => ?_
  obtain ⟨r, e, _⟩ := GoM.ok_of_triple (Go2Lean.Bits.Len16.correct x) trivial
  refine ⟨r, e, fun z h => ?_⟩
  have z : x.toNat ≠ 0 := fun q => z (UInt16.toNat_inj.1 q)
  have a := len_ok x.toNat (by omega) z
  rw [UInt16.ofNat_toNat, e] at a
  have a : r = Int64.ofNat (x.toNat.log2 + 1) := Option.some.inj a
  have : x.toNat.log2 ≤ 8 := (Nat.pow_le_pow_iff_right (a := 2) (by decide)).1 (Nat.le_trans (Nat.log2_self_le z) (show _ ≤ 2 ^ 8 by omega))
  rw [a, Int64.toInt_ofNat_of_lt (by omega)]; rfl
theorem len_byte {r : Int64} {c : UInt16} (h : c ≠ 0 → c.toNat ≤ 256 → r.toInt = (c.toNat.log2 : Int) + 1) : c ≠ 0 → c.toNat ≤ 256 → (conv (r - 1) : UInt8).toNat = c.toNat.log2 := fun z g => by
  have h := h z g
  have z : c.toNat ≠ 0 := fun q => z (UInt16.toNat_inj.1 q)
  have : c.toNat.log2 ≤ 8 := (Nat.pow_le_pow_iff_right (a := 2) (by decide)).1 (Nat.le_trans (Nat.log2_self_le z) (show _ ≤ 2 ^ 8 by omega))
  have a := pred_toInt (x := r) (by omega)
  have := byte_conv (x := r - 1) (by omega) (by omega)
  omega
theorem splitUpTo.start {k : Slice UInt16} : splitUpTo k (Slice.ofList (List.replicate 88 {})) 0 0 1 := ⟨rfl, by decide, by decide, .start⟩
theorem splitUpTo.enter {k : Slice UInt16} {l : Slice chunk} {n t : Int64} {ln : UInt8} (S : splitUpTo k l n t ln) (W : whole k) (a : 1 ≤ (ln.toNat : Int)) (b : ln.toNat ≤ 11) : splitting k l n t ln k.data[ln.toNat]! := by
  obtain ⟨s, n0, t0, S⟩ := S
  have := S.next (by omega) W.2.2
  rw [show ln.toNat - 1 + 1 = ln.toNat by omega] at this
  exact ⟨s, n0, t0, this⟩
theorem splitting.leave {k : Slice UInt16} {l : Slice chunk} {n t : Int64} {ln : UInt8} {c : UInt16} (S : splitting k l n t ln c) (z : c = 0) (b : ln.toNat ≤ 11) : splitUpTo k l n t (ln + 1) := by
  subst z
  obtain ⟨s, n0, t0, S⟩ := S
  refine ⟨s, n0, t0, ?_⟩
  rw [succ_byte (by omega), Nat.add_sub_cancel]; exact S
theorem splitting.facts {k : Slice UInt16} {l : Slice chunk} {n t : Int64} {ln : UInt8} {c : UInt16} (S : splitting k l n t ln c) (W : whole k) (b : ln.toNat ≤ 11) (z : ¬ c = 0) :
    (l.data.size = 88 ∧ 0 ≤ n.toInt ∧ n.toInt + 1 ≤ 8 * ln.toNat) ∧ (0 ≤ t.toInt ∧ t.toInt.toNat + 2 ^ c.toNat.log2 ≤ 256) ∧ c.toNat ≤ 256 ∧ c.toNat ≠ 0 ∧ c.toNat.log2 ≤ ln.toNat ∧ c.toNat.log2 ≤ 8 := by
  obtain ⟨s, n0, t0, S⟩ := S
  have z : c.toNat ≠ 0 := fun q => z (UInt16.toNat_inj.1 q)
  have := S.bounds b W.2.1 W.2.2 z
  omega
theorem mask {c : UInt16} {b : UInt8} (h : c.toNat ≤ 256) (z : c.toNat ≠ 0) (e : b.toNat = c.toNat.log2) (g : c.toNat.log2 ≤ 8) :
    (c &&& ~~~(if b.toNat < 16 then ((1 : UInt16) <<< UInt16.ofNat b.toNat) else 0)).toNat = c.toNat - 2 ^ c.toNat.log2 := by
  have := mask_ok c.toNat (by omega) z
  rw [UInt16.ofNat_toNat] at this
  rw [ite_eq_left (by omega), e, this]
theorem splitting.less {k : Slice UInt16} {l : Slice chunk} {n t : Int64} {ln b : UInt8} {c : UInt16} (S : splitting k l n t ln c) (W : whole k) (o : ln.toNat ≤ 11) (z : ¬ c = 0) (e : b.toNat = c.toNat.log2) :
    (c &&& ~~~(if b.toNat < 16 then ((1 : UInt16) <<< UInt16.ofNat b.toNat) else 0)).toNat < c.toNat := by
  have F := S.facts W o z
  rw [mask F.2.2.1 F.2.2.2.1 e F.2.2.2.2.2]
  have := Nat.two_pow_pos c.toNat.log2; omega
theorem splitting.step {k : Slice UInt16} {l l' : Slice chunk} {n t : Int64} {ln b d : UInt8} {c : UInt16} (S : splitting k l n t ln c) (W : whole k) (a : 1 ≤ (ln.toNat : Int)) (o : ln.toNat ≤ 11) (z : ¬ c = 0) (e : b.toNat = c.toNat.log2)
    (f : d.toNat = ln.toNat - b.toNat) (s : l'.data.size = l.data.size) (w : ∀ i : Nat, l'.data[i]! = if i = n.toInt.toNat then { depth := d, bit := b, idx := conv t } else l.data[i]!) :
    splitting k l' (n + 1) (t + (if b.toNat < 64 then ((1 : Int64) <<< Int64.ofNat b.toNat) else 0)) ln (c &&& ~~~(if b.toNat < 16 then ((1 : UInt16) <<< UInt16.ofNat b.toNat) else 0)) := by
  have F := S.facts W o z
  have S := S.2.2.2
  have p := Nat.two_pow_pos c.toNat.log2
  have P : ((2 ^ c.toNat.log2 : Nat) : Int) = 2 ^ c.toNat.log2 := by simp
  have y : ((1 : Int64) <<< Int64.ofNat b.toNat).toInt = 2 ^ c.toNat.log2 := by rw [e]; exact size_ok _ (by omega)
  have u := add_toInt (a := t) (b := (1 : Int64) <<< Int64.ofNat b.toNat) (by omega) (by omega)
  have v := succ_toInt F.1.2.1 (by omega)
  have q := byte_conv (x := t) F.2.1.1 (by omega)
  rw [ite_eq_left (by omega)]
  refine ⟨s.trans F.1.1, by omega, by omega, ?_⟩
  rw [mask F.2.2.1 F.2.2.2.1 e F.2.2.2.2.2, u, v, show (n.toInt + 1).toNat = n.toInt.toNat + 1 by omega, show (t.toInt + ((1 : Int64) <<< Int64.ofNat b.toNat).toInt).toNat = t.toInt.toNat + 2 ^ c.toNat.log2 by omega]
  refine S.step o W.2.1 W.2.2 F.2.2.2.1 (by omega) ?_ ?_ fun i hi => ?_
  · simp only [w, ite_true, f, e]
  · simp only [w, ite_true]; omega
  · simp only [w, show ¬ i = n.toInt.toNat by omega, ite_false, and_self]
theorem splitUpTo.done {k : Slice UInt16} {l : Slice chunk} {n t : Int64} {ln : UInt8} (S : splitUpTo k l n t ln) (W : whole k) (e : ln.toNat = 12) : sorting l n 1 := by
  obtain ⟨s, n0, t0, S⟩ := S
  rw [e] at S
  have := S.done W.2.1 W.2.2
  exact ⟨s, n0, by omega, by decide, this.1⟩
set_option maxHeartbeats 2000000 in
theorem splitCopy.correct : splitCopy.spec := by
  intro count
  refine go_given fun W => ?_
  vcgen [splitCopy, len16]
  all_goals try (have e := len_byte (by assumption); change _ → _ → b.toNat = _ at e; clear_value b)
  all_goals go_norm
  all_goals go_split_ands
  all_goals try (have F := splitting.facts (by assumption) W (by omega) (by assumption); have e := e (by assumption) F.2.2.1)
  all_goals try have s := W.1
  all_goals first
    | with_reducible assumption
    | omega
    | assumption
    | exact splitUpTo.start
    | exact splitUpTo.done (by assumption) W (by omega)
    | exact splitUpTo.enter (by assumption) W (by assumption) (by omega)
    | exact splitting.leave (by assumption) (by assumption) (by omega)
    | (refine splitting.step (by assumption) W (by assumption) (by omega) (by assumption) e ?_ (by assumption) (by assumption); first | omega | exact UInt8.toNat_sub_of_le _ _ (UInt8.le_iff_toNat_le.2 (by omega)))
    | (have := splitting.less (by assumption) W (by omega) (by assumption) e; omega)
    | (rw [succ_byte (by omega)]; omega)
go_spec splitCopy.correct
/-! ## Sorting -/
theorem sorting.begin {l : Slice chunk} {n i : Int64} (S : sorting l n i) (h : i.toInt < n.toInt) : shifting l l.data[i.toInt.toNat]! n i i :=
  ⟨l, S, h, S.2.2.2.1, Int.le_refl _, rfl, S.1, fun a => by rw [ite_eq_right (by omega)], fun a b c => absurd b (by omega)⟩
theorem shifting.facts {l : Slice chunk} {x : chunk} {n i j : Int64} (S : shifting l x n i j) : l.data.size = 88 ∧ 0 ≤ j.toInt ∧ j.toInt ≤ i.toInt ∧ i.toInt < n.toInt ∧ n.toInt ≤ 88 := by
  obtain ⟨f, S, a, b, c, d, e, _⟩ := S
  exact ⟨e, b, c, a, S.2.2.1⟩
theorem shifting.down {l l' : Slice chunk} {x : chunk} {n i j : Int64} (S : shifting l x n i j) (z : 0 < j.toInt) {q : Nat} (e : q = (j.toInt - 1).toNat) (g : x.depth.toNat < l.data[q]!.depth.toNat)
    (s : l'.data.size = l.data.size) (w : ∀ a : Nat, l'.data[a]! = if a = j.toInt.toNat then l.data[q]! else l.data[a]!) : shifting l' x n i (j - 1) := by
  obtain ⟨f, S, a, b, c, d, u, v, o⟩ := S
  have m := pred_toInt z
  have r : l.data[q]! = f.data[q]! := by rw [v, ite_eq_right (by omega)]
  refine ⟨f, S, a, by omega, by omega, d, s.trans u, fun k => ?_, fun k h h' => ?_⟩
  · rw [w, m]
    by_cases y : k = j.toInt.toNat
    · rw [ite_eq_left y, ite_eq_left (by omega), r, show k - 1 = q by omega]
    · rw [ite_eq_right y, v]
      by_cases y' : j.toInt.toNat < k ∧ k ≤ i.toInt.toNat
      · rw [ite_eq_left y', ite_eq_left (by omega)]
      · rw [ite_eq_right y', ite_eq_right (by omega)]
  · by_cases y : k = q
    · rw [y, ← r]; exact g
    · exact o k (by omega) h'
theorem shifting.done {l l' : Slice chunk} {x : chunk} {n i j : Int64} (S : shifting l x n i j) {q : Nat} (e : 0 < j.toInt → q = (j.toInt - 1).toNat) (g : 0 < j.toInt → l.data[q]!.depth.toNat ≤ x.depth.toNat)
    (s : l'.data.size = l.data.size) (w : ∀ a : Nat, l'.data[a]! = if a = j.toInt.toNat then x else l.data[a]!) : sorting l' n (i + 1) := by
  obtain ⟨f, S, a, b, c, d, u, v, o⟩ := S
  obtain ⟨S1, S2, S3, S4, S⟩ := S
  have m := succ_toInt S4 (by omega)
  have T : ∀ k : Nat, l'.data[k]! = moved (fun k => f.data[k]!) j.toInt.toNat i.toInt.toNat k := fun k => by rw [w, v, moved, d]
  refine ⟨s.trans u, S2, S3, by omega, ?_⟩
  rw [m, show (i.toInt + 1).toNat = i.toInt.toNat + 1 by omega]
  have := S.insert (j := j.toInt.toNat) (by omega) (by omega) (fun k h => ?_) fun k h h' => ?_
  · have A : (fun k => (⟨l'.data[k]!.depth.toNat, l'.data[k]!.bit.toNat⟩ : Chunk)) = moved (chunkAt f) j.toInt.toNat i.toInt.toNat := by
      funext k; rw [T]; unfold moved; split
      · rfl
      · split <;> rfl
    have B : (fun k => l'.data[k]!.idx.toNat) = moved (itemAt f) j.toInt.toNat i.toInt.toNat := by
      funext k; rw [T]; unfold moved; split
      · rfl
      · split <;> rfl
    rw [A, B]; exact this
  · have := g (by omega)
    have e := e (by omega)
    rw [v, ite_eq_right (by omega), d, show q = k by omega] at this
    exact this
  · have := o k h h'
    rw [d] at this; exact this
theorem sorting.done {l : Slice chunk} {n i : Int64} (S : sorting l n i) (h : n.toInt ≤ i.toInt) : planned l n := by
  obtain ⟨a, b, c, d, S⟩ := S
  have := S.le
  rw [show i.toInt.toNat = n.toInt.toNat by omega] at S
  exact ⟨a, b, c, S.planned⟩
theorem sorting.facts {l : Slice chunk} {n i : Int64} (S : sorting l n i) : l.data.size = 88 ∧ 0 ≤ i.toInt ∧ i.toInt ≤ n.toInt ∧ n.toInt ≤ 88 := by
  obtain ⟨a, b, c, d, S⟩ := S
  have := S.le
  omega
set_option maxHeartbeats 2000000 in
theorem sortCopy.correct : sortCopy.spec := by
  intro chunks nc
  refine go_given fun p => ?_
  have F := p.facts
  vcgen [sortCopy]
  all_goals go_norm
  all_goals go_split_ands
  all_goals try have G := (by assumption : sorting _ nc i).facts
  all_goals try have H := (by assumption : shifting _ _ _ _ _).facts
  all_goals try simp only [bmod_eq (show 0 ≤ (‹Int64› : Int64).toInt - 1 by omega) (by omega)] at *
  all_goals first
    | with_reducible assumption
    | omega
    | assumption
    | exact sorting.done (by assumption) (by omega)
    | exact sorting.begin (by assumption) (by omega)
    | exact shifting.down (by assumption) (by assumption) rfl (by assumption) (by assumption) (by assumption)
    | (have w := (by assumption : ¬(0 < Int64.toInt j ∧ _))
       exact shifting.done (by assumption) (fun z => by rw [bmod_eq (by omega) (by omega)]) (fun z => Nat.le_of_not_lt fun h => w ⟨z, h⟩) (by assumption) (by assumption))
go_spec sortCopy.correct
/-! ## Counting -/
theorem upTo_congr {f g : Nat → Nat} : ∀ {n : Nat}, (∀ i, i < n → f i = g i) → upTo f n = upTo g n
  | 0, _ => rfl
  | n + 1, h => by rw [upTo, upTo, upTo_congr fun i hi => h i (by omega), h n (by omega)]
theorem shl_small {c : Int64} (a : 0 ≤ c.toInt) (b : c.toInt < 2 ^ 20) {k : Nat} (h : k < 11) : (c <<< Int64.ofNat k).toInt = c.toInt * 2 ^ k := by
  have m : ∀ k : Nat, k < 11 → ((Int64.ofNat k).toBitVec.smod 64).toNat = k := by decide
  have e : (c <<< Int64.ofNat k).toBitVec = c.toBitVec <<< k := by
    rw [Int64.toBitVec_shiftLeft, BitVec.shiftLeft_eq', m k h]
  have t : c.toInt = c.toBitVec.toInt := rfl
  have u : c.toBitVec.toInt = c.toBitVec.toNat := by have := BitVec.toInt_eq_toNat_cond c.toBitVec; have := c.toBitVec.isLt; split at * <;> omega
  have p : 2 ^ k ≤ 2 ^ 10 := Nat.pow_le_pow_right (by decide) (by omega)
  have q : c.toBitVec.toNat * 2 ^ k ≤ 2 ^ 20 * 2 ^ 10 := Nat.mul_le_mul (by omega) p
  show (c <<< Int64.ofNat k).toBitVec.toInt = _
  rw [e, BitVec.toInt_shiftLeft, Nat.shiftLeft_eq, bmod_eq (by omega) (by omega), t, u]; simp
theorem byte_int (a : UInt8) : (conv a : Int64).toInt = a.toNat := by
  show (Int64.ofInt a.toNat).toInt = _
  have := a.toNat_lt
  rw [Int64.toInt_ofInt, show Int64.size = 2 ^ 64 from rfl, bmod_eq (by omega) (by omega)]
theorem add_byte {c : Int64} {k : Int} (h : 0 ≤ c.toInt ∧ c.toInt ≤ k) (g : k ≤ 2000) (a : UInt8) : 0 ≤ (c + conv a).toInt ∧ (c + conv a).toInt ≤ k + 255 := by
  have := a.toNat_lt; have b := byte_int a
  rw [add_toInt (by omega) (by omega)]; omega
theorem sum_bytes (a b c d e f g h : UInt8) : let s := ((((((conv a : Int64) + conv b) + conv c) + conv d) + conv e) + conv f) + conv g + conv h; 0 ≤ s.toInt ∧ s.toInt ≤ 2040 := by
  have z : 0 ≤ (conv a : Int64).toInt ∧ (conv a : Int64).toInt ≤ 255 := by have := a.toNat_lt; have := byte_int a; omega
  exact add_byte (add_byte (add_byte (add_byte (add_byte (add_byte (add_byte z (by decide) b) (by decide) c) (by decide) d) (by decide) e) (by decide) f) (by decide) g) (by decide) h
theorem word_conv {x : Int64} (a : 0 ≤ x.toInt) (b : x.toInt < 65536) : (conv x : UInt16).toNat = x.toInt.toNat := by
  have : ((conv x : UInt16).toNat : Int) = x.toInt := by
    show ((UInt16.ofInt x.toInt).toNat : Int) = _
    simp [UInt16.ofInt]; omega
  omega
theorem counted.start : counted (Slice.ofList (List.replicate 12 0)) 0 0 1 := ⟨rfl, by decide, by decide, rfl, rfl⟩
theorem counted.step {k k' : Slice UInt16} {n q ln c : Int64} (S : counted k n q ln) (a : 1 ≤ ln.toInt) (b : ln.toInt ≤ 11) (C : 0 ≤ c.toInt ∧ c.toInt ≤ 2040) (s : k'.data.size = k.data.size)
    (w : ∀ i : Nat, k'.data[i]! = if i = ln.toInt.toNat then conv c else k.data[i]!) : counted k' (n + c) (q + if (11 - ln.toInt).toNat < 64 then c <<< Int64.ofNat (11 - ln.toInt).toNat else 0) (ln + 1) := by
  obtain ⟨s', N, Q, e, f⟩ := S
  have m := succ_toInt (x := ln) (by omega) (by omega)
  have x := shl_small C.1 (by omega) (show (11 - ln.toInt).toNat < 11 by omega)
  have p : 2 ^ (11 - ln.toInt).toNat ≤ 2 ^ 10 := Nat.pow_le_pow_right (by decide) (by omega)
  obtain ⟨u, hu⟩ : ∃ u : Nat, c.toInt = u := ⟨c.toInt.toNat, by omega⟩
  have r : u * 2 ^ (11 - ln.toInt).toNat ≤ 2040 * 2 ^ 10 := Nat.mul_le_mul (by omega) p
  have x : (c <<< Int64.ofNat (11 - ln.toInt).toNat).toInt = ((u * 2 ^ (11 - ln.toInt).toNat : Nat) : Int) := by rw [x, hu]; simp
  rw [ite_eq_left (by omega)]
  have y := add_toInt (a := n) (b := c) (by omega) (by omega)
  have z := add_toInt (a := q) (b := c <<< Int64.ofNat (11 - ln.toInt).toNat) (by omega) (by omega)
  have o : (ln + 1).toInt.toNat - 1 = (ln.toInt.toNat - 1) + 1 := by omega
  have t : ln.toInt.toNat - 1 + 1 = ln.toInt.toNat := by omega
  have g : ∀ i, i < ln.toInt.toNat - 1 → k'.data[i + 1]! = k.data[i + 1]! := fun i hi => by rw [w, ite_eq_right (by omega)]
  have h : k'.data[ln.toInt.toNat - 1 + 1]!.toNat = u := by rw [t, w, ite_eq_left rfl, word_conv C.1 (by omega)]; omega
  refine ⟨s.trans s', by omega, by omega, ?_, ?_⟩
  · rw [o, upTo, upTo_congr fun i hi => by rw [g i hi], ← e]; rw [h]; omega
  · rw [o, upTo, upTo_congr fun i hi => by rw [g i hi], ← f]; rw [h, show 10 - (ln.toInt.toNat - 1) = (11 - ln.toInt).toNat by omega]; omega
set_option maxHeartbeats 2000000 in
theorem countCopy.correct : countCopy.spec := by
  intro h
  vcgen [countCopy]
  all_goals go_norm
  all_goals go_split_ands
  all_goals try have H := (by assumption : grid _)
  all_goals try have S := (by assumption : counted _ _ _ _).1
  all_goals first
    | with_reducible assumption
    | omega
    | assumption
    | (rw [H.1]; decide)
    | (rw [H.2 _ (by decide)]; omega)
    | exact counted.start
    | (rw [show (12 : Int64) = ln from Int64.toInt_inj.1 (by show 12 = _; omega)]; assumption)
    | exact counted.step (by assumption) (by assumption) (by assumption) (sum_bytes _ _ _ _ _ _ _ _) (by assumption) (by assumption)
go_spec countCopy.correct
end internal.pivco.tree
