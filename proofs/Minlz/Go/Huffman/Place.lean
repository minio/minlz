import internal.pivco.tree.tree_gen
import Minlz.Huffman.Split
/-! # A chunk of a table of codes

The parts of `Table.build` that put nodes on its stack, and give a chunk its record and its ranks. -/
open Go2Lean Std.WP Minlz.Huffman.Build
namespace internal.pivco.tree
theorem byte_conv {x : Int64} (a : 0 ≤ x.toInt) (b : x.toInt < 256) : ((conv x : UInt8).toNat : Int) = x.toInt := by
  show ((UInt8.ofInt x.toInt).toNat : Int) = _
  simp [UInt8.ofInt]; omega
theorem add_toInt {a b : Int64} (h : -2 ^ 63 ≤ a.toInt + b.toInt) (g : a.toInt + b.toInt < 2 ^ 63) : (a + b).toInt = a.toInt + b.toInt := by
  rw [Int64.toInt_add]; exact Int.bmod_eq_of_le (by omega) (by omega)
theorem bmod_eq {x : Int} (a : 0 ≤ x) (b : x < 2 ^ 63) : x.bmod (2 ^ 64) = x := Int.bmod_eq_of_le (by omega) (by omega)
theorem pred_toInt {x : Int64} (h : 0 < x.toInt) : (x - 1).toInt = x.toInt - 1 := by
  have := x.toInt_lt
  rw [Int64.toInt_sub, show (1 : Int64).toInt = 1 from rfl, bmod_eq (by omega) (by omega)]
/-- A condition can be taken before the function is read. -/
theorem go_given {α : Type} {x : GoM α} {P : Prop} {Q : α → Prop} (h : P → ⦃ True ⦄ x ⦃ fun r => Q r ⦄) : ⦃ P ⦄ x ⦃ fun r => Q r ⦄ :=
  Triple.intro fun p => (h p).le_wp trivial
/-- One more symbol has its rank. -/
theorem ranked.set {t : Table} {l : Slice UInt8} {s : UInt8} {r i : Int64} (R : ranked t r i) (r0 : 0 ≤ r.toInt) (i0 : 0 ≤ i.toInt) (h : r.toInt + i.toInt < 256)
    (e : l.data.size = t.s2r.data.size) (g : ∀ k : Nat, l.data[k]! = if k = s.toNat then conv (r + i) else t.s2r.data[k]!) : ranked { t with s2r := l } r (i + 1) := by
  refine ⟨e.trans R.1, R.2.1, fun k hk => ?_⟩
  show (l.data[k]!.toNat : Int) < _ ∨ l.data[k]!.toNat = 255
  have o : (1 : Int64).toInt = 1 := rfl
  rw [g, add_toInt (by omega) (by omega), o]
  have a := add_toInt (a := r) (b := i) (by omega) (by omega)
  split
  · rw [byte_conv (by omega) (by omega)]; omega
  · have := R.2.2 k hk; omega
set_option maxHeartbeats 1000000 in
theorem rankCopy.correct : rankCopy.spec := by
  intro t items idx n rank
  vcgen [rankCopy]
  all_goals go_norm
  all_goals go_split_ands
  all_goals first
    | with_reducible assumption
    | omega
    | assumption
    | exact rfl
    | (have e : n = ‹Int64› := Int64.toInt_inj.1 (by omega); rw [e]; assumption)
    | (rw [show items.data.size = 256 by assumption]; omega)
    | (rw [(by assumption : ranked _ _ _).1]; omega)
    | exact ranked.set (by assumption) (by omega) (by omega) (by omega) (by assumption) (by assumption)
go_spec rankCopy.correct
/-! ## The model's arrays as functions -/
abbrev nodeAt (t : Table) (i : Nat) : Node := ⟨t.sched.data[i]!.Op.toNat, t.sched.data[i]!.Param.toNat, t.sched.data[i]!.Right.toNat⟩
abbrev frameAt (f : Slice «open») (i : Nat) : Frame := ⟨f.data[i]!.self.toInt.toNat, f.data[i]!.lrank.toInt.toNat, f.data[i]!.rrec.toInt.toNat, f.data[i]!.rrank.toInt.toNat, f.data[i]!.right⟩
abbrev depthAt (f : Slice «open») (i : Nat) : Nat := f.data[i]!.depth.toNat
abbrev chunkAt (l : Slice chunk) (i : Nat) : Chunk := ⟨l.data[i]!.depth.toNat, l.data[i]!.bit.toNat⟩
theorem succ_toInt {x : Int64} (a : 0 ≤ x.toInt) (b : x.toInt < 1000) : (x + 1).toInt = x.toInt + 1 := add_toInt (b := 1) (by have : (1 : Int64).toInt = 1 := rfl; omega) (by have : (1 : Int64).toInt = 1 := rfl; omega)
theorem succ_byte {x : UInt8} (a : x.toNat < 255) : (x + 1).toNat = x.toNat + 1 := by
  rw [UInt8.toNat_add, show (1 : UInt8).toNat = 1 from rfl]; omega
theorem ready.facts {t : Table} {f : Slice «open»} {sp r k : Int64} {d : UInt8} {l : Slice chunk} {j a nc : Int64} (R : ready t f sp r k d l j a) (P : planned l nc) (h : j.toInt.toNat + a.toInt.toNat ≤ nc.toInt.toNat) :
    f.data.size = 11 ∧ (0 ≤ sp.toInt ∧ sp.toInt ≤ 11) ∧ (0 ≤ r.toInt ∧ r.toInt ≤ 267) ∧ (0 ≤ k.toInt ∧ k.toInt ≤ 256) ∧ 0 ≤ j.toInt ∧ (d.toNat : Int) = sp.toInt := by
  obtain ⟨⟨a, _⟩, b, c, e, g, R⟩ := R
  have := R.small P.2.2.2 h
  have := R.same
  omega
theorem ready.now {t : Table} {f : Slice «open»} {sp r k : Int64} {d : UInt8} {l : Slice chunk} {j nc : Int64} (R : ready t f sp r k d l j 0) (P : planned l nc) (h : j.toInt < nc.toInt) :
    f.data.size = 11 ∧ (0 ≤ sp.toInt ∧ sp.toInt ≤ 11) ∧ (0 ≤ r.toInt ∧ r.toInt ≤ 267) ∧ (0 ≤ k.toInt ∧ k.toInt ≤ 256) ∧ 0 ≤ j.toInt ∧ (d.toNat : Int) = sp.toInt :=
  R.facts P (by have : (0 : Int64).toInt = 0 := rfl; have := R.2.2.2.2.1; omega)
theorem planned.at {l : Slice chunk} {nc j : Int64} (P : planned l nc) (a : 0 ≤ j.toInt) (b : j.toInt < nc.toInt) :
    l.data[j.toInt.toNat]!.depth.toNat ≤ 11 ∧ l.data[j.toInt.toNat]!.bit.toNat ≤ 8 ∧ l.data[j.toInt.toNat]!.idx.toNat + 2 ^ l.data[j.toInt.toNat]!.bit.toNat ≤ 256 ∧ l.data.size = 88 ∧ nc.toInt ≤ 88 := by
  have := P.2.2.2.each j.toInt.toNat (by omega)
  exact ⟨this.1, this.2.1, this.2.2.2, P.1, P.2.2.1⟩
theorem ready.push {t : Table} {f g : Slice «open»} {sp r k : Int64} {d : UInt8} {l : Slice chunk} {j nc : Int64} (R : ready t f sp r k d l j 0) (P : planned l nc) (h : j.toInt < nc.toInt) (q : sp.toInt < 11)
    (e : g.data.size = f.data.size) (w : ∀ i : Nat, g.data[i]! = if i = sp.toInt.toNat then { self := r, lrank := k, depth := d } else f.data[i]!) : ready t g (sp + 1) (r + 1) k (d + 1) l j 0 := by
  have F := R.now P h
  have a := succ_toInt F.2.1.1 (by omega)
  have b := succ_toInt F.2.2.1.1 (by omega)
  have c : (d + 1).toNat = d.toNat + 1 := succ_byte (by omega)
  refine ⟨⟨e.trans F.1, fun i hi => ?_⟩, by omega, by omega, F.2.2.2.1.1, F.2.2.2.2.1, ?_⟩
  · rw [w]; split
    · exact ⟨F.2.2.1.1, F.2.2.2.1.1, Int.le_refl 0, Int.le_refl 0⟩
    · exact R.1.2 i (by omega)
  rw [a, b, c, Int.toNat_add F.2.1.1 (by decide), Int.toNat_add F.2.2.1.1 (by decide)]
  refine Ready.push R.2.2.2.2.2 (by omega) (a := 0) (b := 0) ?_ ?_ fun i hi => ?_
  · simp only [w, ite_true]; rfl
  · simp only [w, ite_true]
  · have : ¬ i = sp.toInt.toNat := by omega
    simp only [w, this, ite_false, and_self]
set_option maxHeartbeats 2000000 in
theorem pushCopy.correct : pushCopy.spec := by
  intro t stack sp nrec rank depth chunks nc j
  refine go_given fun p => ?_
  have P := p.1.1.2
  have F := p.1.1.1.now P p.1.2
  have E := P.at F.2.2.2.2.1 p.1.2
  vcgen [pushCopy]
  all_goals go_norm
  all_goals go_split_ands
  all_goals try (have G := (by assumption : ready t _ _ _ rank _ chunks j 0).now P (by assumption))
  all_goals first
    | with_reducible assumption
    | omega
    | assumption
    | (rw [succ_byte (by omega)]; omega)
    | exact ready.push (by assumption) P (by assumption) (by omega) (by assumption) (by assumption)
go_spec pushCopy.correct
/-! ## A chunk gets its ranks -/
theorem op_ok : ∀ b : Nat, b < 9 → 1 < b → ((1 : UInt8) ||| (UInt8.ofNat b <<< 2)).toNat = 1 + 4 * b := by decide
theorem size_ok : ∀ b : Nat, b < 9 → ((1 : Int64) <<< Int64.ofNat b).toInt = 2 ^ b := by decide
theorem get_ok {α : Type} [Inhabited α] {l : Slice α} {j : Int64} (a : 0 ≤ j.toInt) (b : j.toInt < l.data.size) : l.get j = pure l.data[j.toInt.toNat]! := by
  have h : ⦃ True ⦄ l.get j ⦃ fun r => r = l.data[j.toInt.toNat]! ⦄ := by vcgen <;> assumption
  obtain ⟨r, e, rfl⟩ := GoM.ok_of_triple h trivial
  exact e
theorem ranked.sum {t : Table} {r n : Int64} (R : ranked t r n) (a : 0 ≤ r.toInt) (b : 0 ≤ n.toInt) (h : r.toInt + n.toInt ≤ 256) : ranked t (r + n) 0 := by
  refine ⟨R.1, R.2.1, fun i hi => ?_⟩
  rw [add_toInt (by omega) (by omega), show (0 : Int64).toInt = 0 from rfl, Int.add_zero]
  exact R.2.2 i hi
theorem ranked.leaf {t : Table} {l : Slice UInt8} {s : UInt8} {r : Int64} (R : ranked t r 0) (r0 : 0 ≤ r.toInt) (h : r.toInt < 256)
    (e : l.data.size = t.s2r.data.size) (g : ∀ k : Nat, l.data[k]! = if k = s.toNat then conv r else t.s2r.data[k]!) : ranked { t with s2r := l } (r + 1) 0 :=
  (ranked.set R r0 (by decide) (by have : (0 : Int64).toInt = 0 := rfl; omega) e (by simpa using g)).sum r0 (by decide) (by have : ((0 : Int64) + 1).toInt = 1 := rfl; omega)
theorem ranked.recs {t : Table} {a : Slice kernel.Rec} {r n : Int64} (R : ranked t r n) (e : a.data.size = t.sched.data.size) : ranked { t with sched := a } r n := ⟨R.1, e.trans R.2.1, R.2.2⟩
theorem op_flat {b : UInt8} (h : b.toNat ≤ 8) (g : 1 < b.toNat) : ((1 : UInt8) ||| (b <<< 2)).toNat = if b.toNat = 1 then 2 else 1 + 4 * b.toNat := by
  have := op_ok b.toNat (by omega) g
  rw [ite_eq_right (by omega), ← this]; simp
theorem op_both {b : UInt8} (h : ¬ 1 < b.toNat) (g : ¬ b = 0) : (2 : UInt8).toNat = if b.toNat = 1 then 2 else 1 + 4 * b.toNat := by
  have : b.toNat ≠ 0 := fun e => g (UInt8.toNat_inj.1 e)
  rw [ite_eq_left (by omega)]; rfl
theorem ready.leaf {t t' : Table} {f : Slice «open»} {sp r k : Int64} {d : UInt8} {l : Slice chunk} {j nc : Int64} (R : ready t f sp r k d l j 0) (P : planned l nc) (h : j.toInt < nc.toInt)
    (e : sp.toInt = l.data[j.toInt.toNat]!.depth.toNat) (b : l.data[j.toInt.toNat]!.bit = 0) (S : t'.sched = t.sched) : placed t' f sp r (k + 1) l j ∧ k.toInt < 256 := by
  have F := R.now P h
  have X := R.2.2.2.2.2; have Z : j.toInt.toNat + (0 : Int64).toInt.toNat = j.toInt.toNat := rfl
  rw [Z] at X
  have a := Ready.leaf X P.2.2.2 (by omega) (by show _ = l.data[j.toInt.toNat]!.depth.toNat; omega) (show (chunkAt l j.toInt.toNat).bit = 0 by rw [chunkAt, b]; rfl)
  have g := (a.room P.2.2.2 (by omega)).1
  refine ⟨⟨R.1, F.2.1.1, F.2.2.1.1, by rw [succ_toInt F.2.2.2.1.1 (by omega)]; omega, F.2.2.2.2.1, ?_⟩, by omega⟩
  rw [succ_toInt F.2.2.2.1.1 (by omega), Int.toNat_add F.2.2.2.1.1 (by decide), S]
  exact a
theorem ready.fits {t : Table} {f : Slice «open»} {sp r k : Int64} {d : UInt8} {l : Slice chunk} {j nc : Int64} (R : ready t f sp r k d l j 0) (P : planned l nc) (h : j.toInt < nc.toInt)
    (e : sp.toInt = l.data[j.toInt.toNat]!.depth.toNat) (b : ¬ l.data[j.toInt.toNat]!.bit = 0) : r.toInt < 255 ∧ k.toInt + 2 ^ l.data[j.toInt.toNat]!.bit.toNat ≤ 256 := by
  have F := R.now P h
  have X := R.2.2.2.2.2; have Z : j.toInt.toNat + (0 : Int64).toInt.toNat = j.toInt.toNat := rfl
  rw [Z] at X
  have := Ready.room X P.2.2.2 (by omega) (by show _ = l.data[j.toInt.toNat]!.depth.toNat; omega) (show (chunkAt l j.toInt.toNat).bit ≠ 0 from fun q => b (UInt8.toNat_inj.1 q))
  have p : ((2 ^ l.data[j.toInt.toNat]!.bit.toNat : Nat) : Int) = 2 ^ l.data[j.toInt.toNat]!.bit.toNat := by simp
  dsimp only at this; omega
theorem ready.place {t t' : Table} {f : Slice «open»} {sp r k n : Int64} {d op : UInt8} {l : Slice chunk} {j nc : Int64} {a : Slice kernel.Rec} (R : ready t f sp r k d l j 0) (P : planned l nc) (h : j.toInt < nc.toInt)
    (e : sp.toInt = l.data[j.toInt.toNat]!.depth.toNat) (b : ¬ l.data[j.toInt.toNat]!.bit = 0) (N : n.toInt = 2 ^ l.data[j.toInt.toNat]!.bit.toNat)
    (o : op.toNat = if l.data[j.toInt.toNat]!.bit.toNat = 1 then 2 else 1 + 4 * l.data[j.toInt.toNat]!.bit.toNat)
    (S : t'.sched = a) (w : ∀ i : Nat, a.data[i]! = if i = r.toInt.toNat then { Op := op, Param := conv k } else t.sched.data[i]!) : placed t' f sp (r + 1) (k + n) l j := by
  have F := R.now P h
  have G := R.fits P h e b
  have p : ((2 ^ l.data[j.toInt.toNat]!.bit.toNat : Nat) : Int) = 2 ^ l.data[j.toInt.toNat]!.bit.toNat := by simp
  have q := Nat.two_pow_pos l.data[j.toInt.toNat]!.bit.toNat
  have x := succ_toInt F.2.2.1.1 (by omega)
  have y := add_toInt (a := k) (b := n) (by omega) (by omega)
  refine ⟨R.1, F.2.1.1, by omega, by omega, F.2.2.2.2.1, ?_⟩
  rw [x, y, show (r.toInt + 1).toNat = r.toInt.toNat + 1 by omega, show (k.toInt + n.toInt).toNat = k.toInt.toNat + 2 ^ l.data[j.toInt.toNat]!.bit.toNat by omega]
  have X := R.2.2.2.2.2; have Z : j.toInt.toNat + (0 : Int64).toInt.toNat = j.toInt.toNat := rfl
  rw [Z] at X
  refine Ready.place X (by show _ = l.data[j.toInt.toNat]!.depth.toNat; omega) (show (chunkAt l j.toInt.toNat).bit ≠ 0 from fun q => b (UInt8.toNat_inj.1 q)) ?_ fun i hi => ?_
  · have z := byte_conv (x := k) F.2.2.2.1.1 (by omega)
    simp only [S, w, ite_true, record, o]
    rw [show (conv k : UInt8).toNat = k.toInt.toNat by omega]; rfl
  · simp only [S, w, hi, ite_false]
set_option maxHeartbeats 2000000 in
theorem placeCopy.correct : placeCopy.spec := by
  intro t stack sp nrec rank depth chunks nc j items
  refine go_given fun p => ?_
  rcases t with _ | t
  · exact absurd rfl p.1.1.1.1.1.1
  obtain ⟨⟨⟨⟨⟨⟨_, I⟩, P⟩, R⟩, h⟩, e⟩, T⟩ := p
  simp only [Option.getD_some] at *
  have F := R.now P h
  have E := P.at F.2.2.2.2.1 h
  have I : items.data.size = 256 := I
  have G := fun b => R.fits P h e b
  have L := fun b t' S => R.leaf (t' := t') P h e b S
  have M := fun b n op t' a N o S w => R.place (n := n) (op := op) (t' := t') (a := a) P h e b N o S w
  have q := Nat.two_pow_pos chunks.data[j.toInt.toNat]!.bit.toNat
  have p : ((2 ^ chunks.data[j.toInt.toNat]!.bit.toNat : Nat) : Int) = 2 ^ chunks.data[j.toInt.toNat]!.bit.toNat := by simp
  obtain ⟨n, hn, N⟩ : ∃ n : Int64, (if chunks.data[j.toInt.toNat]!.bit.toNat < 64 then (1 : Int64) <<< Int64.ofNat chunks.data[j.toInt.toNat]!.bit.toNat else 0) = n ∧ n.toInt = 2 ^ chunks.data[j.toInt.toNat]!.bit.toNat :=
    ⟨_, rfl, by rw [ite_eq_left (by omega)]; exact size_ok _ (by omega)⟩
  unfold placeCopy
  simp only [get_ok F.2.2.2.2.1 (show j.toInt < chunks.data.size by omega), pure_bind, hn]
  generalize chunks.data[j.toInt.toNat]! = c at *
  by_cases b : c.bit = 0
  · obtain ⟨L, k⟩ := L b { t with s2r := default } rfl
    simp only [b, ite_true]
    vcgen
    all_goals go_norm
    all_goals go_split_ands
    all_goals first
      | with_reducible assumption
      | omega
      | assumption
      | (rw [T.1]; omega)
      | exact ranked.leaf T (by omega) (by omega) (by assumption) (by assumption)
  · have G := G b
    simp only [b, ite_false]
    vcgen
    all_goals go_norm
    all_goals go_split_ands
    all_goals first
      | with_reducible assumption
      | omega
      | assumption
      | (rw [T.2.1]; omega)
      | exact ranked.recs T (by assumption)
      | exact ranked.sum (by assumption) (by omega) (by omega) (by omega)
      | exact M b _ _ _ _ N (op_flat (by omega) (by omega)) (by assumption) (by assumption)
      | exact M b _ _ _ _ N (op_both (by omega) b) (by assumption) (by assumption)
go_spec placeCopy.correct
end internal.pivco.tree
