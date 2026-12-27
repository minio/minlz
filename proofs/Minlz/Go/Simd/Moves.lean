import Minlz.Go.Simd.Counts
/-! # What the operations of a chunk move

How far a run of operations moves the positions in the output and in the literals, and what of a chunk these facts depend on. -/
open Go2Lean Std.WP
namespace minlz
variable {d d0 : simdChunk} {i j : Nat} {c c0 : Option simdChunk} {st st0 : Option (Slice Int64)}
/-- A slice stays the same when a part of it is put back as it was. -/
theorem splice_same {r a c : Slice UInt8} {lo hi : Int} (z : r.data.size = a.data.size) (hr : ∀ k : Nat, r.data[k]! = if lo.toNat ≤ k ∧ k < hi.toNat then c.data[k - lo.toNat]! else a.data[k]!) (hc : ∀ k : Nat, k < c.data.size → c.data[k]! = a.data[lo.toNat + k]!)
    (q : (c.data.size : Int) = hi - lo) (l0 : 0 ≤ lo) (l1 : lo ≤ hi) : r = a := by
  cases r with | mk r _ =>
  cases a with | mk a _ =>
  simp only [Slice.mk.injEq]
  refine Array.ext z fun i h1 h2 => ?_
  have := hr i
  dsimp only at this h1 h2 hc
  rw [getElem!_pos r i h1, getElem!_pos a i h2] at this
  rw [this]
  split
  · rename_i h; rw [hc _ (by omega), show lo.toNat + (i - lo.toNat) = i by omega, getElem!_pos a i h2]
  · rfl
/-- How many literals the first `i` operations read. -/
def Rs (d : simdChunk) (i : Nat) : Nat := sm (fun k => if (d.tok.data[k]!).toNat / 2 % 2 = 1 then
  (if 32 < (d.ll.data[Ls d k]!).toNat then (d.ll.data[Ls d k]!).toNat + (d.esc.data[Gs d k]!).toNat else (d.ll.data[Ls d k]!).toNat) else 0) i
theorem readTo_eq {k : Int64} : readTo (some d) k = (Rs d k.toInt.toNat : Nat) := by
  have := Int64.toInt_lt k
  simp only [readTo, Rs, sm]
  congr 2
  refine List.map_congr_left fun x hx => ?_
  have hx := List.mem_range.1 hx
  have e : (Int64.ofNat x).toInt.toNat = x := by rw [Int64.toInt_ofNat_of_lt (by omega), Int.toNat_natCast]
  simp only [litsTo_eq, escsTo_eq, Int.toNat_natCast, e]
theorem Rs_mono (l : i ≤ j) : Rs d i ≤ Rs d j := mono (fun i => by simp only [Rs, sm_succ]; omega) l
theorem Rs_le : Rs d i ≤ Ns d i := by
  induction i with
  | zero => simp [Rs, sm]
  | succ i ih =>
    rw [Ns_succ, Rs, sm_succ]; change Rs d i + _ ≤ _
    by_cases h : (d.tok.data[i]!).toNat / 2 % 2 = 1 <;> by_cases h2 : 32 < (d.ll.data[Ls d i]!).toNat <;> simp only [h, h2, ite_true, ite_false, true_and, and_true, and_false, false_and] <;> omega
theorem read_le {k n : Int64} (l : k.toInt ≤ n.toInt) : 0 ≤ readTo c k ∧ readTo c k ≤ readTo c n ∧ 0 ≤ lenTo c k ∧ lenTo c k ≤ lenTo c n ∧ readTo c n ≤ lenTo c n := by
  cases c with
  | none => simp [readTo, lenTo]
  | some d =>
    simp only [readTo_eq, lenTo_eq]
    have := Rs_mono (d := d) (show k.toInt.toNat ≤ n.toInt.toNat by omega); have := Ns_mono (d := d) (show k.toInt.toNat ≤ n.toInt.toNat by omega); have := Rs_le (d := d) (i := n.toInt.toNat)
    omega
theorem all_eq {n : Int64} (h : n = Int64.ofNat ((c.getD default).tok).data.size) : lenAll c = lenTo c n ∧ readAll c = readTo c n := by
  subst h; cases c <;> simp [lenAll, readAll, lenTo, readTo]
theorem to_zero (c : Option simdChunk) : lenTo c 0 = 0 ∧ readTo c 0 = 0 := by
  cases c with
  | none => exact ⟨rfl, rfl⟩
  | some d => simp only [lenTo_eq, readTo_eq, show (0 : Int64).toInt.toNat = 0 from rfl]; simp [Ns, Rs, sm, Ls, Gs, Es]

/-- What of a chunk is the same when only `cut` differs. -/
theorem recut.same (h : recut c c0) : (counted c ↔ counted c0) ∧ (valid c ↔ valid c0) ∧ (plain c ↔ plain c0) ∧ (padded c ↔ padded c0) ∧ (tallied c ↔ tallied c0) ∧
    lenTo c = lenTo c0 ∧ readTo c = readTo c0 ∧ (∀ k v, «at» c k v ↔ «at» c0 k v) ∧ (c.getD default).tok = (c0.getD default).tok ∧ (c.getD default).flat = (c0.getD default).flat ∧
    lenAll c = lenAll c0 ∧ readAll c = readAll c0 := by
  obtain ⟨d, d0, rfl, rfl, h⟩ := h
  rw [h]
  refine ⟨?_, ?_, ?_, ?_, ?_, rfl, rfl, fun _ _ => Iff.rfl, rfl, rfl, rfl, rfl⟩ <;>
    exact ⟨fun ⟨_, a, b⟩ => ⟨_, rfl, by cases a; exact b⟩, fun ⟨_, a, b⟩ => ⟨_, rfl, by cases a; exact b⟩⟩
theorem recut.some (h : recut c c0) : c ≠ none := by obtain ⟨_, _, rfl, _⟩ := h; exact fun h => nomatch h
/-- What a run of operations says about the positions, and how far they are from those after all operations. -/
theorem moved.facts {k n : Int64} (h : moved st st0 (some d) k n) :
    (st.getD default).data[0]!.toInt = (st0.getD default).data[0]!.toInt + lenTo (some d) n - lenTo (some d) k ∧ (st.getD default).data[1]!.toInt = (st0.getD default).data[1]!.toInt + readTo (some d) n - readTo (some d) k ∧
    (k.toInt ≤ n.toInt → lenTo (some d) k ≤ lenTo (some d) n ∧ readTo (some d) k ≤ readTo (some d) n) ∧ (n.toInt ≤ d.tok.data.size → lenTo (some d) n ≤ lenAll (some d) ∧ readTo (some d) n ≤ readAll (some d)) ∧
    (d.tok.data.size ≤ n.toInt → lenAll (some d) ≤ lenTo (some d) n ∧ readAll (some d) ≤ readTo (some d) n) ∧ 0 ≤ lenTo (some d) k ∧ 0 ≤ readTo (some d) k ∧ lenTo (some d) 0 = 0 ∧ readTo (some d) 0 = 0 := by
  obtain ⟨s, s0, rfl, rfl, h⟩ := h
  have z : d.tok.len.toInt = d.tok.data.size := Int64.toInt_ofNat_of_lt d.tok.size_lt
  have l := all_eq (c := some d) (n := d.tok.len) rfl
  rw [l.1, l.2, ← z]
  refine ⟨h.1, h.2, fun q => ?_, fun q => ?_, fun q => ?_, ?_, ?_, to_zero _⟩
  · have := read_le (c := some d) q; omega
  · have := read_le (c := some d) q; omega
  · have := read_le (c := some d) q; omega
  · exact (read_le (c := some d) (Int.le_refl k.toInt)).2.2.1
  · exact (read_le (c := some d) (Int.le_refl k.toInt)).1
theorem at_facts {k : Int64} {v : Slice Int64} (_ : «at» (some d) k v) : (k.toInt ≤ d.tok.data.size → lenTo (some d) k ≤ lenAll (some d) ∧ readTo (some d) k ≤ readAll (some d)) ∧
    (d.tok.data.size ≤ k.toInt → lenAll (some d) ≤ lenTo (some d) k ∧ readAll (some d) ≤ readTo (some d) k) ∧ 0 ≤ lenTo (some d) k ∧ 0 ≤ readTo (some d) k ∧ lenTo (some d) 0 = 0 ∧ readTo (some d) 0 = 0 := by
  have z : d.tok.len.toInt = d.tok.data.size := Int64.toInt_ofNat_of_lt d.tok.size_lt
  have l := all_eq (c := some d) (n := d.tok.len) rfl
  rw [l.1, l.2, ← z]
  have := read_le (c := some d) (Int.le_refl k.toInt)
  refine ⟨fun q => ?_, fun q => ?_, this.2.2.1, this.1, to_zero _⟩
  · have := read_le (c := some d) q; omega
  · have := read_le (c := some d) q; omega
theorem movedAll.of (a : lastOk st) (b : lastOk st0) (h : (st.getD default).data[0]!.toInt = (st0.getD default).data[0]!.toInt + lenAll c ∧ (st.getD default).data[1]!.toInt = (st0.getD default).data[1]!.toInt + readAll c) :
    movedAll st st0 c := by
  obtain ⟨s, rfl, _⟩ := a; obtain ⟨s0, rfl, _⟩ := b; exact ⟨s, s0, rfl, rfl, h⟩
theorem len_all : lenTo (some d) d.tok.len = lenAll (some d) ∧ readTo (some d) d.tok.len = readAll (some d) := ⟨rfl, rfl⟩
theorem at_zero {p} : «at» (some d) 0 (Slice.ofList (List.replicate 4 0) p) := by
  have e : (0 : Int64).toInt.toNat = 0 := rfl
  refine ⟨rfl, ?_, ?_, ?_, ?_⟩ <;> simp only [litsTo_eq, offsTo_eq, escsTo_eq, bitsTo_eq, e] <;> simp [Ls, Os, Es, Gs, Bs, sm, Slice.ofList]
theorem lastOk.some (h : lastOk st) : st ≠ none := by obtain ⟨_, rfl, _⟩ := h; exact fun h => nomatch h
theorem lastOk.size {s : Slice Int64} (h : lastOk (Option.some s)) : s.data.size = 4 := by obtain ⟨_, h, k, _⟩ := h; cases h; exact k
/-- Every goal about the positions in the output and the literals follows from what the runs before it say. -/
macro "moves" : tactic => `(tactic| (
  (try (rename _ ∨ (((_ ∧ _) ∧ _) ∧ moved _ _ _ _ _) ∧ _ => D; rcases D with ⟨_, _⟩ | ⟨⟨⟨⟨_, _⟩, _⟩, _⟩, _⟩)) <;>
  ((repeat (rename moved _ _ _ _ _ => M; replace M := moved.facts M; obtain ⟨_, _, _, _, _, _, _, _, _⟩ := M))
   (repeat (rename «at» _ _ _ => A; replace A := at_facts A; obtain ⟨_, _, _, _, _, _⟩ := A))
   (try (rename recut _ _ => R; obtain ⟨-, -, -, -, -, r1, r2, -, r3, -, r4, r5⟩ := recut.same R; clear R; simp only [Option.getD_some] at r3; simp only [r1, r2, r3, r4, r5] at *))
   (simp only [len_all.1, len_all.2, Option.getD_some, show Int.toNat 0 = 0 from rfl, show Int.toNat 1 = 1 from rfl, show (0 : Int64).toInt = 0 from rfl] at *)
   omega)))
end minlz
